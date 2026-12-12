//! A failed checkpoint must leave its published tree generation readable.
use reddb_server::storage::engine::{BTree, PageType, Pager, PagerConfig, HEADER_SIZE, PAGE_SIZE};
use reddb_server::storage::{EntityId, UnifiedEntity, UnifiedStore, UnifiedStoreConfig};
use reddb_server::{
    PhysicalMetadataFile, RedDBOptions, RedDBRuntime, RuntimeQueryResult, StorageDeployPreset,
};
use reddb_types::Value;
use std::{path::Path, sync::Arc};

fn open(path: &Path) -> UnifiedStore {
    UnifiedStore::open_with_config(path, UnifiedStoreConfig::default().with_page_cache_slots(4))
        .unwrap()
}

fn preset_options(path: &Path, preset: StorageDeployPreset) -> RedDBOptions {
    RedDBOptions::persistent(path)
        .with_storage_profile(preset.selection())
        .expect("storage profile")
}

fn paged_runtime(path: &Path) -> RedDBRuntime {
    RedDBRuntime::with_options(preset_options(path, StorageDeployPreset::Serverless))
        .expect("runtime")
}

fn exec(rt: &RedDBRuntime, sql: &str) -> RuntimeQueryResult {
    rt.execute_query(sql).expect(sql)
}

fn spawn_self(test_name: &str, env_key: &str, path: &Path) -> std::process::ExitStatus {
    std::process::Command::new(std::env::current_exe().expect("test binary"))
        .args(["--exact", test_name, "--nocapture"])
        .env(env_key, path)
        .status()
        .expect("crash child")
}

fn published_file_bytes(store: &UnifiedStore) -> Vec<u8> {
    use reddb_file::VfsFile;
    use std::io::SeekFrom;
    store
        .pager()
        .unwrap()
        .with_file(|file| {
            let pos = file.seek(SeekFrom::Current(0)).unwrap();
            let len = usize::try_from(file.file_len().unwrap()).unwrap();
            let mut bytes = vec![0; len];
            file.seek(SeekFrom::Start(0)).unwrap();
            file.read_exact(&mut bytes).unwrap();
            file.seek(SeekFrom::Start(pos)).unwrap();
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

fn bump_row1(store: &UnifiedStore) {
    let manager = store.get_collection("rows").expect("rows");
    let mut entity = manager.get(EntityId::new(1)).expect("seeded row");
    entity.updated_at += 1;
    manager.update(entity).expect("same-sized update");
}

#[test]
fn unchanged_checkpoint_reuses_the_published_tree_without_growing_the_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data.rdb");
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
    let dir = tempfile::tempdir().expect("temporary database");
    let path = dir.path().join("data.rdb");
    seed(&path);
    let store = open(&path);
    let initial_bytes = std::fs::metadata(&path).expect("database file").len();
    for revision in 1..=24 {
        bump_row1(&store);
        store.persist().expect("changed checkpoint");
        let bytes = std::fs::metadata(&path).expect("database file").len();
        assert!(
            bytes <= initial_bytes * 4,
            "checkpoint {revision} grew from {initial_bytes} to {bytes} bytes"
        );
    }
    drop(store);
    assert_eq!(open(&path).get_collection("rows").unwrap().count(), 400);
}

#[test]
fn retired_generations_are_reused_across_restarts() {
    let dir = tempfile::tempdir().expect("temporary database");
    let path = dir.path().join("data.rdb");
    seed(&path);
    let initial_bytes = std::fs::metadata(&path).expect("database file").len();
    for _ in 0..12 {
        let store = open(&path);
        bump_row1(&store);
        store.persist().expect("checkpoint before restart");
        assert!(std::fs::metadata(&path).unwrap().len() <= initial_bytes * 4);
        assert_eq!(store.get_collection("rows").unwrap().count(), 400);
    }
}

#[test]
fn checkpoint_retains_the_previously_published_tree_generation() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data.rdb");
    seed(&path);
    let store = open(&path);
    let pager = Arc::clone(store.pager().unwrap());
    let old_root = root(&store);
    let old_bytes = pager.read_page(old_root).unwrap().as_bytes().to_vec();
    insert_unpublished_row(&store);
    store.persist().unwrap();
    assert_ne!(root(&store), old_root, "must publish a replacement tree");
    assert_eq!(
        pager.read_page(old_root).unwrap().as_bytes().as_slice(),
        old_bytes.as_slice()
    );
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
    let dir = tempfile::tempdir().expect("temporary database");
    let rt = paged_runtime(&dir.path().join("data.rdb"));
    exec(&rt, "CREATE TABLE checkpoint_rows (value INT)");
    exec(&rt, "INSERT INTO checkpoint_rows (value) VALUES (1)");
    rt.checkpoint().expect("initial checkpoint");
    let physical_root = || {
        rt.db()
            .physical_metadata()
            .unwrap()
            .superblock
            .collection_roots["checkpoint_rows"]
    };
    let before = physical_root();
    rt.checkpoint().expect("reuse fingerprint");
    assert_eq!(physical_root(), before);

    let manager = rt.db().store().get_collection("checkpoint_rows").unwrap();
    let mut entity = manager.query_all(|_| true).remove(0);
    entity.updated_at += 1;
    manager.update(entity).expect("same-sized mutation");
    rt.checkpoint().expect("invalidate fingerprint");
    assert_ne!(physical_root(), before, "cached root must not hide update");
    let after = physical_root();
    rt.checkpoint().expect("reuse updated fingerprint");
    assert_eq!(physical_root(), after);
}

#[test]
fn physical_metadata_inspection_does_not_publish_native_ahead_metadata() {
    let dir = tempfile::tempdir().expect("temporary database");
    let path = dir.path().join("data.rdb");
    let rt = paged_runtime(&path);
    exec(&rt, "CREATE TABLE inspection_rows (value INT)");
    exec(&rt, "INSERT INTO inspection_rows (value) VALUES (1)");
    rt.checkpoint().expect("initial checkpoint");
    assert!(!PhysicalMetadataFile::metadata_binary_path_for(&path).exists());

    let metadata_before = rt
        .db()
        .store()
        .try_get_storage_metadata("physical")
        .unwrap();
    let store = rt.db().store();
    let pager = store.pager().expect("paged store");
    let mut physical = pager.header().unwrap().physical;
    physical.sequence += 1;
    pager.update_physical_header(physical).unwrap();
    pager.sync().unwrap();
    let before = published_file_bytes(&store);
    for _ in 0..3 {
        let md = rt.db().physical_metadata().expect("native metadata view");
        assert!(md
            .superblock
            .collection_roots
            .contains_key("inspection_rows"));
        let (_i, _e) = (rt.db().physical_indexes(), rt.db().exports());
        assert_eq!(
            rt.db()
                .store()
                .try_get_storage_metadata("physical")
                .unwrap(),
            metadata_before
        );
        assert_eq!(published_file_bytes(&store), before);
    }

    rt.db().run_maintenance().expect("explicit maintenance");
    assert_ne!(
        rt.db()
            .store()
            .try_get_storage_metadata("physical")
            .unwrap(),
        metadata_before
    );
}

#[test]
fn metadata_inspection_reads_a_journal_without_healing_the_primary() {
    let dir = tempfile::tempdir().expect("temporary database");
    let path = dir.path().join("data.rdb");
    let rt = paged_runtime(&path);
    exec(&rt, "CREATE TABLE journal_rows (value INT)");
    rt.checkpoint().expect("checkpoint");
    let metadata = rt.db().physical_metadata().expect("metadata");
    let primary = PhysicalMetadataFile::metadata_binary_path_for(&path);
    let journal =
        PhysicalMetadataFile::metadata_journal_path_for(&path, metadata.superblock.sequence);
    rt.db()
        .delete_kv("red.storage.metadata", "physical")
        .unwrap();
    metadata.save_to_binary_path(&journal).unwrap();
    let bytes = std::fs::read(&journal).unwrap();
    std::fs::write(&primary, b"damaged primary").unwrap();
    let before = published_file_bytes(&rt.db().store());

    for _ in 0..3 {
        assert_eq!(
            rt.db().physical_metadata().unwrap().superblock.sequence,
            metadata.superblock.sequence
        );
        let (_h, _a) = (rt.db().health(), rt.db().physical_authority_status());
        assert_eq!(std::fs::read(&primary).unwrap(), b"damaged primary");
        assert_eq!(std::fs::read(&journal).unwrap(), bytes);
        assert_eq!(published_file_bytes(&rt.db().store()), before);
    }
    rt.db().run_maintenance().expect("explicit repair");
    assert!(!primary.exists() && !journal.exists());
    assert!(rt
        .db()
        .store()
        .try_get_storage_metadata("physical")
        .unwrap()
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
        std::process::exit(if store.persist().is_err() { 0 } else { 91 });
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data.rdb");
    seed(&path);
    let result = spawn_self(
        "failed_checkpoint_preserves_all_previously_committed_rows",
        CHILD,
        &path,
    );
    assert!(
        result.success(),
        "child must hit checkpoint I/O failure: {result}"
    );
    let recovered = open(&path);
    let rows = recovered.get_collection("rows").unwrap();
    assert_eq!(rows.count(), 400);
    for id in 1..=400 {
        let entity = rows.get(EntityId::new(id)).unwrap();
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
        Pager::open(
            path,
            PagerConfig {
                cache_size: 1,
                ..Default::default()
            },
        )
        .expect("pager")
    };
    if let Some(path) = std::env::var_os(CHILD) {
        let pager = open_pager(Path::new(&path));
        for _ in 0..2048 {
            pager.allocate_page(PageType::BTreeLeaf).expect("reuse");
        }
        std::process::exit(0);
    }
    let dir = tempfile::tempdir().expect("temporary database");
    let path = dir.path().join("data.rdb");
    let pager = open_pager(&path);
    let pages: Vec<_> = (0..32)
        .map(|_| pager.allocate_page(PageType::BTreeLeaf).unwrap().page_id())
        .collect();
    pager.sync().expect("seed");
    for id in pages {
        pager.free_page(id).expect("free");
    }
    pager.sync().expect("publish free list");
    drop(pager);
    assert!(spawn_self(
        "crash_during_freelist_reuse_preserves_allocator",
        CHILD,
        &path
    )
    .success());
    open_pager(&path)
        .allocate_page(PageType::BTreeLeaf)
        .expect("crash during page reuse must not destroy allocator");
}

#[test]
fn document_indexes_survive_reused_checkpoints_and_uncheckpointed_wal_recovery() {
    const CHILD: &str = "REDDB_TEST_INDEX_RECOVERY_PATH";
    let names = |result: RuntimeQueryResult| -> Vec<String> {
        result
            .result
            .records
            .iter()
            .map(|row| match row.get("name") {
                Some(Value::Text(name)) => name.to_string(),
                other => panic!("expected document name, got {other:?}"),
            })
            .collect()
    };
    if let Some(path) = std::env::var_os(CHILD) {
        let rt = paged_runtime(Path::new(&path));
        for revision in 1..=12 {
            exec(
                &rt,
                &format!(
                    "UPDATE indexed_docs SET score = {} WHERE name = 'bob'",
                    100 + revision
                ),
            );
            rt.checkpoint().expect("changed checkpoint");
            assert_eq!(
                names(exec(
                    &rt,
                    "SELECT name FROM indexed_docs WHERE score > 40 ORDER BY score ASC"
                )),
                vec!["carol", "bob"]
            );
        }
        exec(
            &rt,
            "UPDATE indexed_docs SET score = 200 WHERE name = 'alice'",
        );
        std::process::exit(0);
    }

    let dir = tempfile::tempdir().expect("temporary database");
    let path = dir.path().join("indexes.rdb");
    {
        let rt = paged_runtime(&path);
        exec(&rt, "CREATE DOCUMENT indexed_docs");
        for (name, score) in [("alice", 30), ("bob", 10), ("carol", 50), ("dave", 20)] {
            exec(
                &rt,
                &format!("INSERT INTO indexed_docs DOCUMENT VALUES ({{\"name\":\"{name}\",\"score\":{score}}})"),
            );
        }
        exec(
            &rt,
            "CREATE INDEX idx_score ON indexed_docs (score) USING BTREE",
        );
        exec(
            &rt,
            "CREATE INDEX idx_name ON indexed_docs (name) USING HASH",
        );
        rt.checkpoint().expect("seed checkpoint");
    }
    assert!(spawn_self(
        "document_indexes_survive_reused_checkpoints_and_uncheckpointed_wal_recovery",
        CHILD,
        &path
    )
    .success());

    let rt = paged_runtime(&path);
    assert!(rt
        .index_store_ref()
        .sorted
        .has_index("indexed_docs", "score"));
    assert_eq!(
        names(exec(
            &rt,
            "SELECT name FROM indexed_docs WHERE name = 'alice' AND score = 200"
        )),
        vec!["alice"]
    );
    assert_eq!(
        names(exec(
            &rt,
            "SELECT name FROM indexed_docs WHERE score > 40 ORDER BY score ASC"
        )),
        vec!["carol", "bob", "alice"]
    );
    assert_eq!(
        names(exec(
            &rt,
            "SELECT name FROM indexed_docs ORDER BY score DESC LIMIT 2"
        )),
        vec!["alice", "bob"]
    );
}

#[test]
fn malformed_entity_payload_fails_open_instead_of_silently_losing_the_row() {
    let dir = tempfile::tempdir().expect("temporary database");
    let path = dir.path().join("payload.rdb");
    seed(&path);
    let root_page = root(&open(&path));
    let pager = Arc::new(Pager::open(&path, PagerConfig::default()).expect("pager"));
    let tree = BTree::with_root(Arc::clone(&pager), root_page);
    tree.upsert(&1_u64.to_be_bytes(), &[0xff]).unwrap();
    pager.sync().unwrap();
    drop((tree, pager));

    let damaged = std::fs::read(&path).unwrap();
    let error = UnifiedStore::open(&path)
        .err()
        .expect("invalid payload must fail");
    assert!(error.to_string().contains("rows"), "{error}");
    assert_eq!(std::fs::read(&path).unwrap(), damaged);
}

#[test]
fn embedded_options_preserve_document_contracts_when_opening_an_existing_paged_store() {
    let dir = tempfile::tempdir().expect("temporary database");
    let path = dir.path().join("existing.rdb");
    {
        paged_runtime(&path)
            .checkpoint()
            .expect("initial paged checkpoint");
    }
    {
        let rt = RedDBRuntime::with_options(preset_options(&path, StorageDeployPreset::Embedded))
            .expect("open existing paged database");
        assert!(rt.db().is_paged());
        exec(&rt, "CREATE DOCUMENT reopened_docs");
        exec(
            &rt,
            "INSERT INTO reopened_docs DOCUMENT VALUES ({\"name\":\"alice\",\"score\":1})",
        );
        exec(
            &rt,
            "CREATE INDEX idx_reopened_name ON reopened_docs (name) USING HASH",
        );
        rt.checkpoint().expect("checkpoint document contract");
    }
    let rt = RedDBRuntime::with_options(preset_options(&path, StorageDeployPreset::Embedded))
        .expect("reopen");
    assert!(rt.db().is_paged());
    assert_eq!(
        rt.db()
            .collection_contract("reopened_docs")
            .unwrap()
            .declared_model,
        reddb_server::catalog::CollectionModel::Document
    );
    assert!(rt
        .index_store_ref()
        .list_indices("reopened_docs")
        .iter()
        .any(|i| i.name == "idx_reopened_name"));
    exec(
        &rt,
        "UPDATE reopened_docs SET score = 2 WHERE name = 'alice'",
    );
    assert_eq!(
        exec(&rt, "SELECT score FROM reopened_docs WHERE name = 'alice'")
            .result
            .records[0]
            .get("score"),
        Some(&Value::Integer(2))
    );
    rt.db()
        .remove_collection_contract("reopened_docs")
        .unwrap()
        .unwrap();
    rt.checkpoint().expect("checkpoint removal");
    drop(rt);
    let rt = RedDBRuntime::with_options(preset_options(&path, StorageDeployPreset::Embedded))
        .expect("reopen after removal");
    assert!(rt.db().collection_contract("reopened_docs").is_none());
}

#[test]
fn legacy_paged_document_definition_survives_exit_without_checkpoint() {
    const CHILD: &str = "REDDB_LEGACY_PAGED_CONTRACT_CHILD";
    if let Some(path) = std::env::var_os(CHILD) {
        let rt = RedDBRuntime::with_options(preset_options(
            Path::new(&path),
            StorageDeployPreset::Embedded,
        ))
        .expect("legacy paged child");
        assert!(rt.db().is_paged());
        exec(&rt, "CREATE DOCUMENT acknowledged_docs");
        exec(
            &rt,
            "INSERT INTO acknowledged_docs DOCUMENT VALUES ({\"score\":7})",
        );
        std::process::exit(0);
    }
    let dir = tempfile::tempdir().expect("temporary database");
    let path = dir.path().join("legacy.rdb");
    paged_runtime(&path)
        .checkpoint()
        .expect("initial paged checkpoint");
    assert!(spawn_self(
        "legacy_paged_document_definition_survives_exit_without_checkpoint",
        CHILD,
        &path
    )
    .success());
    let rt = RedDBRuntime::with_options(preset_options(&path, StorageDeployPreset::Embedded))
        .expect("recover");
    assert_eq!(
        rt.db()
            .collection_contract("acknowledged_docs")
            .unwrap()
            .declared_model,
        reddb_server::catalog::CollectionModel::Document
    );
    assert_eq!(
        exec(&rt, "SELECT score FROM acknowledged_docs")
            .result
            .records[0]
            .get("score"),
        Some(&Value::Integer(7))
    );
}

#[test]
fn malformed_collection_name_fails_open_instead_of_truncating_the_catalog() {
    let dir = tempfile::tempdir().expect("temporary database");
    let path = dir.path().join("catalog.rdb");
    seed(&path);
    let pager = Pager::open(&path, PagerConfig::default()).expect("pager");
    let mut page = pager.read_manifest_page().expect("catalog page");
    let name = reddb_file::METADATA_HEADER_BYTES + 4;
    assert_eq!(&page.content()[name..name + 4], b"rows");
    page.content_mut()[name] = 0xff;
    page.update_checksum();
    let reference = reddb_file::page_proof::PageReference {
        page_id: page.page_id(),
        digest: reddb_file::page_proof::page_digest(page.as_bytes()),
    };
    pager.write_page(reference.page_id, page).unwrap();
    pager.sync().unwrap();
    pager.publish_manifest_reference(reference).unwrap();
    drop(pager);

    let damaged = std::fs::read(&path).unwrap();
    let error = UnifiedStore::open(&path)
        .err()
        .expect("malformed root must fail");
    assert!(error.to_string().contains("utf-8"), "{error}");
    assert_eq!(std::fs::read(&path).unwrap(), damaged);
}

#[test]
fn existing_unique_index_if_not_exists_does_not_revalidate_legacy_duplicates() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    exec(&rt, "CREATE TABLE lease_rows (id TEXT, holder TEXT)");
    exec(
        &rt,
        "INSERT INTO lease_rows (id,holder) VALUES ('worker','first')",
    );
    exec(
        &rt,
        "CREATE UNIQUE INDEX idx_lease_rows_id ON lease_rows (id)",
    );
    let store = rt.db().store();
    let manager = store.get_collection("lease_rows").unwrap();
    let mut duplicate = manager.query_all(|_| true).remove(0);
    duplicate.id = EntityId::new(100_000);
    duplicate.set_logical_id(duplicate.id);
    manager.insert(duplicate).unwrap();
    let registry = store.get_collection("red_index_registry").unwrap();
    let before = registry.count();
    for _ in 0..3 {
        exec(
            &rt,
            "CREATE UNIQUE INDEX IF NOT EXISTS idx_lease_rows_id ON lease_rows (id)",
        );
    }
    assert_eq!(registry.count(), before);
    assert_eq!(manager.count(), 2);
    assert!(rt
        .execute_query("CREATE UNIQUE INDEX another_lease_id ON lease_rows (id)")
        .is_err());
}

#[test]
fn catalog_observation_does_not_publish_missing_metadata() {
    let dir = tempfile::tempdir().expect("temporary database");
    let path = dir.path().join("catalog.rdb");
    let rt = paged_runtime(&path);
    exec(&rt, "CREATE TABLE observed_rows (id INT)");
    exec(&rt, "INSERT INTO observed_rows (id) VALUES (1)");
    rt.checkpoint().expect("checkpoint");
    let metadata_paths = [
        PhysicalMetadataFile::metadata_path_for(&path),
        PhysicalMetadataFile::metadata_binary_path_for(&path),
    ];
    for p in &metadata_paths {
        if p.exists() {
            std::fs::remove_file(p).unwrap();
        }
    }
    let before = published_file_bytes(&rt.db().store());
    assert!(rt
        .catalog()
        .collections
        .iter()
        .any(|c| c.name == "observed_rows"));
    assert!(metadata_paths.iter().all(|p| !p.exists()));
    assert_eq!(published_file_bytes(&rt.db().store()), before);
}

#[test]
fn metadata_only_health_detects_artifact_descriptor_drift() {
    let dir = tempfile::tempdir().expect("temporary database");
    let rt = RedDBRuntime::with_options(
        preset_options(
            &dir.path().join("health.rdb"),
            StorageDeployPreset::Serverless,
        )
        .with_capability(reddb_server::api::Capability::FullText),
    )
    .expect("runtime");
    exec(&rt, "CREATE TABLE artifact_rows (body TEXT)");
    exec(
        &rt,
        "INSERT INTO artifact_rows (body) VALUES ('searchable text')",
    );
    rt.checkpoint().expect("checkpoint");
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
        .any(|i| i.component == "native_vector_artifacts"));
    let store = db.store();
    let mut header = store.physical_file_header().unwrap();
    let mut registry = store
        .read_native_registry_summary(header.registry_page)
        .unwrap();
    assert!(!registry.vector_artifacts.is_empty());
    registry.vector_artifacts[0].checksum ^= 1;
    let (page, checksum) = store
        .write_native_registry_summary(&registry, Some(header.registry_page))
        .unwrap();
    header.registry_page = page;
    header.registry_checksum = checksum;
    store.update_physical_file_header(header).unwrap();
    assert!(db.health().issues.iter().any(|i| {
        i.component == "native_vector_artifacts" && i.message.contains("descriptors diverge")
    }));
}
