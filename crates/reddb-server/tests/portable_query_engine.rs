#[path = "support/runtime_ext.rs"]
mod runtime_ext;
use runtime_ext::RuntimeTestExt;
#[path = "../../reddb-engine/tests/support/metadata_corpus.rs"]
mod metadata_corpus;
#[path = "../../reddb-engine/tests/support/snapshot.rs"]
mod snapshot;

#[test]
fn shared_snapshot_version_conformance() {
    for (_, run) in snapshot::CASES {
        run();
    }
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("snapshot.rdb");
    std::fs::write(
        &path,
        include_bytes!("../../reddb-engine/tests/fixtures/native-store-v12.rdst"),
    )
    .expect("");
    let store = reddb_server::storage::UnifiedStore::load_from_file(&path).expect("");
    assert!(store.get_collection("empty").is_some());
    assert_eq!(store.aux_metadata(), b"opaque catalog");
    for entity in codec_corpus::entities() {
        let manager = store
            .get_collection(&format!("codec_{}", entity.id.raw()))
            .expect("");
        assert_eq!(manager.count(), 1);
        assert_eq!(manager.get(entity.id).expect("").kind, entity.kind);
        assert_eq!(
            manager.get_metadata(entity.id).expect("").fields,
            metadata_corpus::metadata().fields
        );
    }
    store.save_to_file(&path).expect("");
    snapshot::verify_native_snapshot(&std::fs::read(&path).expect(""));
}

#[path = "../../reddb-engine/tests/support/codec_corpus.rs"]
mod codec_corpus;

use reddb_engine::query::scalar;
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::{json, Value};

#[test]
fn native_storage_error_paths_keep_shared_type_authority() {
    use reddb_engine::storage::error::{StorageIntegrityError, StoreError};
    let detail = StorageIntegrityError::new("wal", "42", Some("rows".into()), "checksum");
    let native: reddb_server::api::StorageIntegrityError = detail.clone();
    assert_eq!(native, detail);
    let native: reddb_server::storage::StoreError = StoreError::StorageIntegrity(native);
    assert!(matches!(native, StoreError::StorageIntegrity(value) if value == detail));
}

#[test]
fn native_parameter_paths_keep_shared_types_and_execution() {
    use reddb_engine::query::{local_database::LocalDatabase, parameters, planning::shape};
    use reddb_file::{OpenMode, StdVfs, Vfs};
    use reddb_server::storage::query::user_params as native;
    let parsed = reddb_rql::parse_frontend("SELECT id FROM bindings WHERE id = $1")
        .expect("")
        .into_query_expr();
    let parameter: parameters::ParameterRef = native::scan_parameters(&parsed)[0];
    assert_eq!(parameter.index, 0);
    let error: parameters::BindError = native::bind(&parsed, &[]).expect_err("missing argument");
    assert!(matches!(
        error,
        parameters::UserParamError::Arity {
            expected: 1,
            got: 0
        }
    ));
    let _: shape::ParameterizedQuery =
        reddb_server::storage::query::planner::shape::parameterize_query_expr(&parsed).expect("");
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("parameters.rdb");
    let file = StdVfs.open(&path, OpenMode::create_keep()).expect("");
    let mut local = LocalDatabase::create(file, &path, 1000).expect("");
    let runtime = RedDBRuntime::in_memory().expect("");
    let create = "CREATE TABLE bindings (id INTEGER PRIMARY KEY, body TEXT)";
    runtime.exec(create);
    local.query(create, 1000).expect("");
    let text = "O'Reilly'); DELETE FROM bindings; --\0🦊";
    for (sql, values) in [
        (
            "INSERT INTO bindings (id, body) VALUES ($1, $2), ($3, $4)",
            vec![
                Value::Integer(1),
                Value::text("before"),
                Value::Integer(2),
                Value::text("delete"),
            ],
        ),
        (
            "UPDATE bindings SET body = $1 WHERE id = $2",
            vec![Value::text(text), Value::Integer(1)],
        ),
        (
            "DELETE FROM bindings WHERE id = $1",
            vec![Value::Integer(2)],
        ),
    ] {
        runtime.execute_query_with_params(sql, &values).expect(sql);
        local.query_with_params(sql, &values, 2000).expect(sql);
    }
    let sql = "SELECT $1 AS label, id, body FROM bindings WHERE id = $2 LIMIT $3 OFFSET $4";
    let values = [
        Value::text("bound"),
        Value::Integer(1),
        Value::Integer(10),
        Value::Integer(0),
    ];
    let native = runtime.exec_params(sql, &values).result;
    let portable = local.query_with_params(sql, &values, 2000).expect("");
    assert_eq!(native.columns, portable.columns);
    let native_rows: Vec<Vec<Value>> = native
        .records
        .iter()
        .map(|record| {
            native
                .columns
                .iter()
                .map(|column| record.get(column).cloned().unwrap_or(Value::Null))
                .collect()
        })
        .collect();
    assert_eq!(native_rows, portable.rows);
    assert_eq!(
        portable.rows,
        [vec![
            Value::text("bound"),
            Value::Integer(1),
            Value::text(text)
        ]]
    );
}

#[test]
fn portable_scalar_corpus_matches_the_native_runtime() {
    let runtime = RedDBRuntime::in_memory().expect("");
    let cases: json::Value =
        json::from_str(include_str!("../../reddb-engine/tests/scalar-cases.json")).expect("");
    for case in cases.as_array().expect("") {
        let sql = case["sql"].as_str().expect("");
        let portable = scalar::execute(sql).expect(sql);
        let native = runtime.execute_query(sql).expect(sql).result;
        assert_eq!(native.columns, portable.columns);
        let native_rows: Vec<Vec<json::Value>> = native
            .records
            .iter()
            .map(|record| {
                native
                    .columns
                    .iter()
                    .map(|column| record.get(column).unwrap_or(&Value::Null).to_json())
                    .collect()
            })
            .collect();
        let portable_rows: Vec<Vec<json::Value>> = portable
            .rows
            .iter()
            .map(|row| row.iter().map(Value::to_json).collect())
            .collect();
        assert_eq!(native_rows, portable_rows);
    }
}

#[test]
fn native_collection_paths_keep_the_shared_lifecycle_type() {
    use reddb_engine::storage::manager::{ManagerConfig, SegmentManager};
    use reddb_server::storage as native;
    let manager: native::SegmentManager =
        SegmentManager::with_config("shared", ManagerConfig::default());
    let _: native::ManagerStats = manager.stats();
    let store = native::UnifiedStore::new();
    store.create_collection("shared").expect("");
    let _: std::sync::Arc<SegmentManager> = store.get_collection("shared").expect("");
}

#[test]
fn native_public_operator_paths_keep_the_same_types() {
    use reddb_engine::query::{engine::binding, executor, filter};
    use reddb_server::storage::query as native;
    let _: native::QueryPlan = executor::QueryPlan::new("people");
    let _: native::Filter = filter::Filter::ge("age", Value::Integer(18));
    let _: native::Binding = binding::Binding::empty();
}

#[test]
fn shared_pages_round_trip_through_the_native_pager() {
    use reddb_engine::storage::page::{Page, PageType};
    use reddb_server::storage::engine::{pager::Pager, FreeList, PageCache};
    let _: FreeList = reddb_engine::storage::freelist::FreeList::new();
    let _: PageCache = reddb_engine::storage::page_cache::PageCache::new(16);
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("shared-pages.rdb");
    let id = {
        let pager = Pager::open_default(&path).expect("");
        let mut page: Page = pager.allocate_page(PageType::BTreeLeaf).expect("");
        page.insert_cell(b"key", b"portable value").expect("");
        let id = page.page_id();
        pager.write_page(id, page).expect("");
        pager.sync().expect("");
        id
    };
    let pager = Pager::open_default(&path).expect("");
    let page: Page = pager.read_page(id).expect("");
    page.verify_checksum().expect("");
    assert_eq!(
        page.read_cell(0).expect(""),
        (b"key".to_vec(), b"portable value".to_vec())
    );
}

#[test]
fn portable_page_io_updates_a_native_pager_file() {
    use reddb_engine::storage::{page::PageType, pager_io};
    use reddb_file::BorrowedStdFile;
    use reddb_server::storage::engine::pager::Pager;
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("portable-pager.rdb");
    let id = {
        let pager = Pager::open_default(&path).expect("");
        let mut page = pager.allocate_page(PageType::BTreeLeaf).expect("");
        page.insert_cell(b"key", b"before").expect("");
        let id = page.page_id();
        pager.write_page(id, page).expect("");
        pager.sync().expect("");
        id
    };
    {
        let mut file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .expect("");
        let mut file = BorrowedStdFile(&mut file);
        let mut page = pager_io::read_page(&mut file, id, true).expect("");
        assert_eq!(page.read_cell(0).expect("").1, b"before");
        page = reddb_engine::storage::page::Page::new(PageType::BTreeLeaf, id);
        page.insert_cell(b"key", b"after").expect("");
        page.update_checksum();
        pager_io::write_pages(&mut file, &[(id, page)], true).expect("");
    }
    let pager = Pager::open_default(&path).expect("");
    assert_eq!(
        pager.read_page(id).expect("").read_cell(0).expect("").1,
        b"after"
    );
}

#[test]
fn native_pager_recovers_the_shared_dwb_frame_after_a_torn_home_write() {
    use reddb_engine::storage::{page::PageType, page::PAGE_SIZE, pager_io};
    use reddb_file::{BorrowedStdFile, VfsFile};
    use reddb_server::storage::engine::pager::Pager;
    use std::io::SeekFrom;
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("portable-torn-page.rdb");
    let id = {
        let pager = Pager::open_default(&path).expect("");
        let mut page = pager.allocate_page(PageType::BTreeLeaf).expect("");
        page.insert_cell(b"key", b"before").expect("");
        let id = page.page_id();
        pager.write_page(id, page).expect("");
        pager.sync().expect("");
        id
    };
    let mut page = reddb_engine::storage::page::Page::new(PageType::BTreeLeaf, id);
    page.insert_cell(b"key", b"after").expect("");
    page.update_checksum();
    {
        let mut file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .expect("");
        let mut file = BorrowedStdFile(&mut file);
        let frame = reddb_file::encode_paged_dwb_frame([(id, page.as_bytes())]);
        file.seek(SeekFrom::Start(pager_io::dwb_zone_offset()))
            .expect("");
        file.write_all(&frame).expect("");
        file.sync_all().expect("");
        file.seek(SeekFrom::Start(u64::from(id) * PAGE_SIZE as u64))
            .expect("");
        file.write_all(&page.as_bytes()[..PAGE_SIZE / 2]).expect("");
        file.sync_all().expect("");
        assert!(pager_io::read_page(&mut file, id, true).is_err());
    }
    let pager = Pager::open_default(&path).expect("");
    assert_eq!(pager.read_page(id).expect("").as_bytes(), page.as_bytes());
}

#[test]
fn shared_page_io_preserves_opaque_crypto_envelopes_and_authentication() {
    use reddb_engine::storage::{page::Page, page::PAGE_SIZE, pager_io};
    use reddb_file::BorrowedStdFile;
    use reddb_server::storage::encryption::{page_encryptor::OVERHEAD, PageEncryptor, SecureKey};
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("cipher-pages.rdb");
    let id = pager_io::FIRST_ALLOCATABLE_PAGE;
    let encryptor = PageEncryptor::new(SecureKey::new(&[0x42; 32]));
    let plaintext = vec![0x5a; PAGE_SIZE - OVERHEAD];
    let ciphertext = encryptor.encrypt(id, &plaintext);
    let page = Page::from_slice(&ciphertext).expect("");
    {
        let mut file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)
            .expect("");
        pager_io::write_pages(&mut BorrowedStdFile(&mut file), &[(id, page)], true).expect("");
    }
    let mut file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .expect("");
    let mut file = BorrowedStdFile(&mut file);
    let mut page = pager_io::read_page(&mut file, id, false).expect("");
    assert_eq!(page.as_bytes().as_slice(), ciphertext);
    assert_eq!(encryptor.decrypt(id, page.as_bytes()).expect(""), plaintext);
    page.as_bytes_mut()[200] ^= 1;
    pager_io::write_pages(&mut file, &[(id, page)], true).expect("");
    let page = pager_io::read_page(&mut file, id, false).expect("");
    assert!(encryptor.decrypt(id, page.as_bytes()).is_err());
}

#[test]
fn native_and_portable_pagers_share_allocation_and_checkpoint_state() {
    use reddb_engine::storage::{
        page::PageType,
        pager::{NoWal, Pager as PortablePager, PagerConfig as PortableConfig},
    };
    use reddb_file::{OpenMode, StdVfs, Vfs};
    use reddb_server::storage::engine::pager::Pager;
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("shared-orchestration.rdb");
    let id = {
        let pager = Pager::open_default(&path).expect("");
        let mut page = pager.allocate_page(PageType::BTreeLeaf).expect("");
        let id = page.page_id();
        page.insert_cell(b"native", b"before").expect("");
        pager.write_page(id, page).expect("");
        pager.sync().expect("");
        pager.set_checkpoint_in_progress(true, 42).expect("");
        id
    };
    let portable_id = {
        let file = StdVfs.open(&path, OpenMode::create_keep()).expect("");
        let pager =
            PortablePager::open_owned(file, path.clone(), PortableConfig::default(), NoWal, false)
                .expect("");
        assert!(pager.header().expect("").checkpoint_in_progress);
        assert_eq!(
            pager.read_page(id).expect("").read_cell(0).expect("").1,
            b"before"
        );
        pager.enable_deferred_reclamation().expect("");
        pager.free_page(id).expect("");
        pager.complete_deferred_publication(&[], &[id]).expect("");
        pager.sync().expect("");
        let mut page = pager.allocate_page(PageType::BTreeLeaf).expect("");
        let portable_id = page.page_id();
        page.insert_cell(b"portable", b"after").expect("");
        pager.write_page(portable_id, page).expect("");
        pager.sync().expect("");
        pager.complete_checkpoint(42).expect("");
        portable_id
    };
    let pager = Pager::open_default(&path).expect("");
    assert_eq!(
        pager
            .read_page(portable_id)
            .expect("")
            .read_cell(0)
            .expect("")
            .1,
        b"after"
    );
    assert_eq!(pager.header().expect("").checkpoint_lsn, 42);
    assert!(!pager.header().expect("").checkpoint_in_progress);
    assert_ne!(
        pager
            .allocate_page(PageType::BTreeLeaf)
            .expect("")
            .page_id(),
        portable_id
    );
}

#[path = "../../reddb-engine/tests/support/btree_restart.rs"]
mod btree_fixture;

#[test]
fn native_and_portable_btrees_share_records_splits_overflow_and_reclamation() {
    use reddb_file::{OpenMode, StdVfs, Vfs};
    use reddb_server::storage::engine::{BTree, Pager, PagerConfig};
    use std::sync::Arc;
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("portable-tree.rdb");
    {
        let pager = Arc::new(
            Pager::open(
                &path,
                PagerConfig {
                    cache_size: 2,
                    ..PagerConfig::default()
                },
            )
            .expect(""),
        );
        let tree = BTree::new(Arc::clone(&pager));
        let _: &reddb_engine::storage::btree::BTree<Pager> = &tree;
        btree_fixture::seed(&tree).expect("");
        btree_fixture::verify(&tree, false).expect("");
        pager.sync().expect("");
        btree_fixture::publish_root(pager.as_ref(), tree.root_page_id()).expect("");
        pager.sync().expect("");
    }
    let file = StdVfs.open(&path, OpenMode::create_keep()).expect("");
    btree_fixture::run(file, 1).expect("");
    let pager = Arc::new(Pager::open_default(&path).expect(""));
    let root = btree_fixture::read_root(pager.as_ref()).expect("");
    let tree = BTree::with_root(pager, root);
    btree_fixture::verify(&tree, true).expect("");
}

#[test]
fn native_mvcc_paths_use_the_shared_manager_and_entity_identity() {
    use reddb_engine::transaction::{state::TransactionState, IsolationLevel, SnapshotManager};
    use reddb_server::storage::{transaction as native, EntityId};
    let id: EntityId = reddb_engine::storage::entity_id::EntityId::new(1024);
    assert_eq!(id.raw(), 1024);
    assert_eq!(id.to_string(), "e1024");
    let _: native::SnapshotManager = SnapshotManager::new();
    let isolation: native::IsolationLevel = IsolationLevel::Serializable;
    let state = TransactionState::new();
    let writer: native::Xid = state.begin(1, isolation);
    let manager: std::sync::Arc<native::SnapshotManager> = state.snapshot_manager();
    manager.record_serializable_read(writer, "records", id);
    let captured: native::Snapshot = manager.fresh_read_snapshot();
    assert!(!native::is_visible(
        writer,
        0,
        captured.xid,
        &captured.in_progress,
        &std::collections::HashSet::new()
    ));
    state.commit(1, |_| Ok::<_, ()>(())).expect("");
    let committed = manager.fresh_read_snapshot();
    assert!(native::is_visible(
        writer,
        0,
        committed.xid,
        &committed.in_progress,
        &std::collections::HashSet::new()
    ));
    assert!(!captured.sees(writer, 0));
}

#[test]
fn shared_entity_reads_use_native_persisted_rows_and_timestamps() {
    use reddb_engine::storage::entity::UnifiedEntity;
    use reddb_engine::transaction::read::{resolve_logical_id, visibility_check, SnapshotContext};
    use reddb_server::storage::StorageDeployPreset;
    use std::collections::HashSet;
    for paged in [false, true] {
        let directory = tempfile::tempdir().expect("");
        let mut options = RedDBOptions::persistent(directory.path().join("entities.rdb"))
            .with_bounded_disk_residency(false);
        if paged {
            options = options
                .with_storage_profile(StorageDeployPreset::Serverless.selection())
                .expect("");
        }
        let (logical_id, physical_id, created_at, updated_at) = {
            let runtime = RedDBRuntime::with_options(options.clone()).expect("");
            for sql in [
                "CREATE TABLE entity_rows (id INTEGER, n INTEGER)",
                "INSERT INTO entity_rows (id,n) VALUES (1,7)",
                "BEGIN",
                "UPDATE entity_rows SET n = 8 WHERE id = 1",
                "COMMIT",
            ] {
                runtime.exec(sql);
            }
            runtime.checkpoint().expect("");
            let rows = runtime
                .db()
                .store()
                .get_collection("entity_rows")
                .expect("")
                .query_all(|entity| entity.xmax == 0);
            let entity: &UnifiedEntity = rows.first().expect("");
            assert_eq!(rows.len(), 1);
            assert!(entity.has_explicit_logical_id());
            (
                entity.logical_id(),
                entity.id,
                entity.created_at,
                entity.updated_at,
            )
        };
        let runtime = RedDBRuntime::with_options(options).expect("");
        let context: reddb_server::runtime::mvcc::SnapshotContext = SnapshotContext {
            branch: None,
            snapshot: runtime.current_snapshot(),
            manager: runtime.snapshot_manager(),
            own_xids: HashSet::new(),
            requires_index_fallback: false,
            hidden_writers_only: false,
            is_as_of: false,
            serializable_reader: None,
            hlc_read: None,
        };
        let store = runtime.db().store();
        for history in [false, true] {
            let entity: reddb_server::storage::UnifiedEntity = resolve_logical_id(
                store.as_ref(),
                "entity_rows",
                logical_id,
                history,
                |entity| visibility_check(&context, entity.xmin, entity.xmax),
            )
            .expect("");
            assert_eq!(entity.id, physical_id);
            assert_eq!(entity.created_at, created_at);
            assert_eq!(entity.updated_at, updated_at);
            assert_eq!(
                entity.data.as_row().expect("").get_field("n"),
                Some(&Value::Integer(8))
            );
            assert!(reddb_server::runtime::mvcc::entity_visible_with_context(
                Some(&context),
                &entity
            ));
        }
        let result = runtime.exec("SELECT n FROM entity_rows WHERE id = 1");
        assert_eq!(result.result.records[0].get("n"), Some(&Value::Integer(8)));
    }
}

#[test]
fn native_moderation_gate_stays_ahead_of_shared_mvcc_reads() {
    use reddb_engine::storage::entity::{EntityData, EntityId, RowData, UnifiedEntity};
    use reddb_engine::transaction::read::{visibility_check, SnapshotContext};
    use std::collections::HashSet;
    let runtime = RedDBRuntime::in_memory().expect("");
    let context = SnapshotContext {
        branch: None,
        snapshot: runtime.current_snapshot(),
        manager: runtime.snapshot_manager(),
        own_xids: HashSet::new(),
        requires_index_fallback: false,
        hidden_writers_only: false,
        is_as_of: false,
        serializable_reader: None,
        hlc_read: None,
    };
    for status in ["pending", "rejected", ""] {
        let mut row = UnifiedEntity::table_row(EntityId::new(1024), "moderated", 1, vec![]);
        row.data = EntityData::Row(RowData::with_names(
            vec![Value::text(status)],
            vec!["__moderation_status".into()],
        ));
        assert!(visibility_check(&context, row.xmin, row.xmax));
        assert_eq!(
            reddb_server::runtime::mvcc::entity_visible_with_context(Some(&context), &row),
            status.is_empty()
        );
        assert_eq!(
            reddb_server::runtime::mvcc::entity_visible_with_context(None, &row),
            status.is_empty()
        );
    }
}

#[test]
fn shared_entity_codec_preserves_native_dump_payloads_and_metadata() {
    use reddb_engine::storage::entity::EntityData;
    use reddb_engine::storage::entity_codec::write_entity_binary;
    use reddb_server::storage::UnifiedStore;
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("codec.rdb");
    let store = UnifiedStore::new();
    let metadata = metadata_corpus::metadata();
    store.create_collection("empty").expect("");
    store.set_aux_metadata(b"opaque catalog".to_vec());
    let mut expected = vec![];
    for mut entity in codec_corpus::entities() {
        if let EntityData::Row(row) = &mut entity.data {
            for value in &mut row.columns {
                match value {
                    Value::Secret(bytes) => *bytes = vec![7; 40],
                    Value::Password(hash) => *hash = "argon2id$0a0b$0c0d".into(),
                    _ => {}
                }
            }
        }
        let collection = format!("codec_{}", entity.id.raw());
        let id = store.insert_auto(&collection, entity).expect("");
        let manager = store.get_collection(&collection).expect("");
        manager.set_metadata(id, metadata.clone()).expect("");
        let stored = manager.get(id).expect("");
        let mut encoded = vec![];
        write_entity_binary(&mut encoded, &stored, reddb_file::STORE_VERSION_CURRENT);
        expected.push((collection, id, encoded));
    }
    store.save_to_file(&path).expect("");
    drop(store);
    let mut restored = snapshot::Restored::default();
    let dump = std::fs::read(&path).expect("");
    assert_eq!(
        reddb_engine::storage::snapshot::visit_snapshot(&dump, &mut restored).expect(""),
        reddb_file::decode_native_store_header(&dump).expect(""),
    );
    assert!(restored.collections["empty"].is_empty());
    assert_eq!(restored.auxiliary, b"opaque catalog");
    let reopened = UnifiedStore::load_from_file(&path).expect("");
    assert!(reopened.get_collection("empty").is_some());
    assert_eq!(reopened.aux_metadata(), b"opaque catalog");
    for (collection, id, bytes) in expected {
        let (shared_entity, shared_metadata) = &restored.collections[&collection][0];
        let mut encoded = vec![];
        write_entity_binary(
            &mut encoded,
            shared_entity,
            reddb_file::STORE_VERSION_CURRENT,
        );
        assert_eq!(encoded, bytes);
        assert_eq!(shared_metadata.as_ref().expect("").fields, metadata.fields);
        let manager = reopened.get_collection(&collection).expect("");
        let entity = manager.get(id).expect("");
        let mut encoded = vec![];
        write_entity_binary(&mut encoded, &entity, reddb_file::STORE_VERSION_CURRENT);
        assert_eq!(encoded, bytes);
        assert_eq!(manager.get_metadata(id).expect("").fields, metadata.fields);
    }
}

#[test]
fn shared_records_materialize_native_persisted_query_rows() {
    use reddb_engine::query::{
        records::runtime_table_record_from_entity_ref_with_schema, unified::UnifiedResult,
    };
    use reddb_server::storage::StorageDeployPreset;
    for paged in [false, true] {
        let directory = tempfile::tempdir().expect("");
        let mut options = RedDBOptions::persistent(directory.path().join("records.rdb"))
            .with_bounded_disk_residency(false);
        if paged {
            options = options
                .with_storage_profile(StorageDeployPreset::Serverless.selection())
                .expect("");
        }
        {
            let runtime = RedDBRuntime::with_options(options.clone()).expect("");
            runtime.exec("CREATE TABLE portable_records (id INTEGER, answer INTEGER)");
            runtime.exec("INSERT INTO portable_records (id,answer) VALUES (1,42)");
            runtime.checkpoint().expect("");
        }
        let runtime = RedDBRuntime::with_options(options).expect("");
        let result: UnifiedResult = runtime
            .exec("SELECT * FROM portable_records WHERE id = 1")
            .result;
        assert_eq!(result.records.len(), 1);
        let manager = runtime
            .db()
            .store()
            .get_collection("portable_records")
            .expect("");
        let schema = manager.column_schema();
        let rows = manager.query_all(|entity| entity.xmax == 0);
        assert_eq!(rows.len(), 1);
        let record =
            runtime_table_record_from_entity_ref_with_schema(&rows[0], schema.as_ref()).expect("");
        for column in ["id", "answer", "rid"] {
            assert_eq!(record.get(column), result.records[0].get(column));
        }
    }
}

#[test]
fn native_store_read_indexes_keep_the_shared_types() {
    use reddb_engine::storage::{
        context_index::ContextIndex,
        entity::{EntityData, EntityId, RowData, UnifiedEntity},
        entity_cache::EntityCacheStats,
    };
    let store = reddb_server::storage::UnifiedStore::new();
    store.create_collection("documents").expect("");
    let index: &ContextIndex = store.context_index();
    index.set_collection_enabled("documents", true);
    let mut bytes = Vec::new();
    reddb_types::document_body_codec::encode(&[("name", &Value::text("Alice"))], &mut bytes)
        .expect("");
    let mut entity = UnifiedEntity::table_row(EntityId::new(1024), "documents", 1, vec![]);
    entity.data = EntityData::Row(RowData::with_names(
        vec![Value::Json(bytes)],
        vec!["body".into()],
    ));
    store.insert_auto("documents", entity).expect("");
    assert_eq!(index.search("alice", 10, None)[0].entity_id.raw(), 1024);
    assert!(store.get_any(EntityId::new(1024)).is_some());
    let cached: EntityCacheStats = store.entity_cache_stats();
    assert_eq!(cached.entries, 1);
    store.drop_collection("documents").expect("");
    assert!(index.search("alice", 10, None).is_empty());
    assert_eq!(store.entity_cache_stats().entries, 0);
}

#[test]
fn native_table_planning_keeps_catalog_estimates_and_shared_type_authority() {
    use reddb_engine::query::logical_plan::{CanonicalLogicalPlan, CardinalityEstimate};
    use reddb_server::storage::query::planner::build_canonical_plan;
    let runtime = RedDBRuntime::in_memory().expect("");
    for sql in [
        "CREATE TABLE shared_plan (id INT, total INT)",
        "INSERT INTO shared_plan (id, total) VALUES (1, 10), (2, 20), (3, 30)",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    let expression = reddb_rql::parse_frontend(
        "SELECT total FROM shared_plan WHERE total >= 10 ORDER BY total DESC LIMIT 1 OFFSET 1",
    )
    .expect("")
    .into_query_expr();
    let plan: CanonicalLogicalPlan = build_canonical_plan(&runtime.db(), &expression);
    let mut node = &plan.root;
    let mut operators = Vec::new();
    loop {
        operators.push(node.operator.as_str());
        let Some(child) = node.children.first() else {
            break;
        };
        node = child;
    }
    assert_eq!(
        operators,
        [
            "projection",
            "limit",
            "offset",
            "sort",
            "filter",
            "table_scan"
        ]
    );
    assert_eq!(node.estimated_rows, 3.0);
    assert_eq!(node.estimated_confidence, 0.85);
    assert_eq!(node.source.as_deref(), Some("shared_plan"));
    assert_eq!(node.details["access_path"], "table_scan");
    assert_eq!(node.details["universal"], "false");
    let native: reddb_server::storage::query::planner::CardinalityEstimate =
        CardinalityEstimate::full_scan(3.0);
    assert_eq!(native.rows, 3.0);
    let result = runtime
        .exec(
            "SELECT total FROM shared_plan WHERE total >= 10 ORDER BY -CAST(JSON_EXTRACT_TEXT(JSON_OBJECT('total', total), '$.total') AS BIGINT) ASC LIMIT 1 OFFSET 1",
        );
    assert_eq!(result.result.records.len(), 1);
    assert_eq!(
        result.result.records[0].get("total"),
        Some(&Value::Integer(20))
    );
}
