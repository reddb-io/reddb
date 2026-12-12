#[path = "../../reddb-engine/tests/support/btree_restart.rs"]
mod btree_fixture;
#[path = "../../reddb-engine/tests/support/codec_corpus.rs"]
mod codec_corpus;
#[path = "../../reddb-engine/tests/support/metadata_corpus.rs"]
mod metadata_corpus;
#[path = "../../reddb-engine/tests/support/snapshot.rs"]
mod snapshot;

use reddb_engine::query::scalar;
use reddb_engine::storage::page::PageType;
use reddb_server::storage::engine::pager::Pager;
use reddb_server::storage::StorageDeployPreset;
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::{json, Value};
use std::path::Path;

fn seed_native_leaf(path: &Path, key: &[u8], val: &[u8]) -> u32 {
    let pager = Pager::open_default(path).expect("native pager opens");
    let mut page = pager
        .allocate_page(PageType::BTreeLeaf)
        .expect("allocate page");
    let id = page.page_id();
    page.insert_cell(key, val).expect("cell fits");
    pager.write_page(id, page).expect("write page");
    pager.sync().expect("sync page and allocation");
    id
}

fn persistent_opts(path: &Path, paged: bool) -> RedDBOptions {
    let opts = RedDBOptions::persistent(path);
    if paged {
        opts.with_storage_profile(StorageDeployPreset::Serverless.selection())
            .expect("paged profile")
    } else {
        opts
    }
}

fn encode_entity(entity: &reddb_engine::storage::entity::UnifiedEntity) -> Vec<u8> {
    let mut out = Vec::new();
    reddb_engine::storage::entity_codec::write_entity_binary(
        &mut out,
        entity,
        reddb_file::STORE_VERSION_CURRENT,
    );
    out
}

#[test]
fn shared_snapshot_version_conformance() {
    for (_, run) in snapshot::CASES {
        run();
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("snapshot.rdb");
    std::fs::write(
        &path,
        include_bytes!("../../reddb-engine/tests/fixtures/native-store-v12.rdst"),
    )
    .unwrap();
    let store = reddb_server::storage::UnifiedStore::load_from_file(&path).unwrap();
    assert!(store.get_collection("empty").is_some());
    assert_eq!(store.aux_metadata(), b"opaque catalog");
    for entity in codec_corpus::entities() {
        let manager = store
            .get_collection(&format!("codec_{}", entity.id.raw()))
            .unwrap();
        assert_eq!(manager.count(), 1);
        assert_eq!(manager.get(entity.id).unwrap().kind, entity.kind);
        assert_eq!(
            manager.get_metadata(entity.id).unwrap().fields,
            metadata_corpus::metadata().fields
        );
    }
    store.save_to_file(&path).unwrap();
    snapshot::verify_native_snapshot(&std::fs::read(&path).unwrap());
}

#[test]
fn native_storage_error_paths_keep_shared_type_authority() {
    use reddb_engine::storage::error::{StorageIntegrityError, StoreError};
    let detail = StorageIntegrityError::new("wal", "42", Some("rows".into()), "checksum");
    let native: reddb_server::api::StorageIntegrityError = detail.clone();
    assert_eq!(native, detail);
    let native: reddb_server::storage::StoreError = StoreError::StorageIntegrity(native);
    assert!(matches!(native, StoreError::StorageIntegrity(v) if v == detail));
}

#[test]
fn native_parameter_paths_keep_shared_types_and_execution() {
    use reddb_engine::query::{local_database::LocalDatabase, parameters, planning::shape};
    use reddb_file::{OpenMode, StdVfs, Vfs};
    use reddb_server::storage::query::user_params as native;

    let parsed = reddb_rql::parse_frontend("SELECT id FROM bindings WHERE id = $1")
        .unwrap()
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
        reddb_server::storage::query::planner::shape::parameterize_query_expr(&parsed).unwrap();

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("parameters.rdb");
    let file = StdVfs.open(&path, OpenMode::create_keep()).unwrap();
    let mut local = LocalDatabase::create(file, &path, 1000).unwrap();
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    let create = "CREATE TABLE bindings (id INTEGER PRIMARY KEY, body TEXT)";
    runtime.execute_query(create).unwrap();
    local.query(create, 1000).unwrap();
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
    let native = runtime
        .execute_query_with_params(sql, &values)
        .unwrap()
        .result;
    let portable = local.query_with_params(sql, &values, 2000).unwrap();
    assert_eq!(native.columns, portable.columns);
    let native_rows: Vec<Vec<Value>> = native
        .records
        .iter()
        .map(|r| {
            native
                .columns
                .iter()
                .map(|c| r.get(c).cloned().unwrap_or(Value::Null))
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
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    let cases: json::Value =
        json::from_str(include_str!("../../reddb-engine/tests/scalar-cases.json")).unwrap();
    for case in cases.as_array().unwrap() {
        let sql = case["sql"].as_str().unwrap();
        let portable = scalar::execute(sql).expect(sql);
        let native = runtime.execute_query(sql).expect(sql).result;
        assert_eq!(native.columns, portable.columns, "{sql}");
        let native_rows: Vec<Vec<json::Value>> = native
            .records
            .iter()
            .map(|r| {
                native
                    .columns
                    .iter()
                    .map(|c| r.get(c).unwrap_or(&Value::Null).to_json())
                    .collect()
            })
            .collect();
        let portable_rows: Vec<Vec<json::Value>> = portable
            .rows
            .iter()
            .map(|row| row.iter().map(Value::to_json).collect())
            .collect();
        assert_eq!(native_rows, portable_rows, "{sql}");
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
    store.create_collection("shared").unwrap();
    let _: std::sync::Arc<SegmentManager> = store.get_collection("shared").unwrap();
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
    use reddb_engine::storage::page::Page;
    use reddb_server::storage::engine::{FreeList, PageCache};
    let _: FreeList = reddb_engine::storage::freelist::FreeList::new();
    let _: PageCache = reddb_engine::storage::page_cache::PageCache::new(16);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("shared-pages.rdb");
    let id = seed_native_leaf(&path, b"key", b"portable value");
    let pager = Pager::open_default(&path).unwrap();
    let page: Page = pager.read_page(id).unwrap();
    page.verify_checksum().unwrap();
    assert_eq!(
        page.read_cell(0).unwrap(),
        (b"key".to_vec(), b"portable value".to_vec())
    );
}

#[test]
fn portable_page_io_updates_a_native_pager_file() {
    use reddb_engine::storage::{page::Page, pager_io};
    use reddb_file::BorrowedStdFile;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("portable-pager.rdb");
    let id = seed_native_leaf(&path, b"key", b"before");
    {
        let mut raw = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        let mut file = BorrowedStdFile(&mut raw);
        assert_eq!(
            pager_io::read_page(&mut file, id, true)
                .unwrap()
                .read_cell(0)
                .unwrap()
                .1,
            b"before"
        );
        let mut page = Page::new(PageType::BTreeLeaf, id);
        page.insert_cell(b"key", b"after").unwrap();
        page.update_checksum();
        pager_io::write_pages(&mut file, &[(id, page)], true).unwrap();
    }
    let pager = Pager::open_default(&path).unwrap();
    assert_eq!(
        pager.read_page(id).unwrap().read_cell(0).unwrap().1,
        b"after"
    );
}

#[test]
fn native_pager_recovers_the_shared_dwb_frame_after_a_torn_home_write() {
    use reddb_engine::storage::{page::Page, page::PAGE_SIZE, pager_io};
    use reddb_file::{BorrowedStdFile, VfsFile};
    use std::io::SeekFrom;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("portable-torn-page.rdb");
    let id = seed_native_leaf(&path, b"key", b"before");
    let mut page = Page::new(PageType::BTreeLeaf, id);
    page.insert_cell(b"key", b"after").unwrap();
    page.update_checksum();
    {
        let mut raw = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        let mut file = BorrowedStdFile(&mut raw);
        let frame = reddb_file::encode_paged_dwb_frame([(id, page.as_bytes())]);
        file.seek(SeekFrom::Start(pager_io::dwb_zone_offset()))
            .unwrap();
        file.write_all(&frame).unwrap();
        file.sync_all().unwrap();
        file.seek(SeekFrom::Start(u64::from(id) * PAGE_SIZE as u64))
            .unwrap();
        file.write_all(&page.as_bytes()[..PAGE_SIZE / 2]).unwrap();
        file.sync_all().unwrap();
        assert!(pager_io::read_page(&mut file, id, true).is_err());
    }
    let pager = Pager::open_default(&path).unwrap();
    assert_eq!(pager.read_page(id).unwrap().as_bytes(), page.as_bytes());
}

#[test]
fn shared_page_io_preserves_opaque_crypto_envelopes_and_authentication() {
    use reddb_engine::storage::{page::Page, page::PAGE_SIZE, pager_io};
    use reddb_file::BorrowedStdFile;
    use reddb_server::storage::encryption::{page_encryptor::OVERHEAD, PageEncryptor, SecureKey};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cipher-pages.rdb");
    let id = pager_io::FIRST_ALLOCATABLE_PAGE;
    let encryptor = PageEncryptor::new(SecureKey::new(&[0x42; 32]));
    let plaintext = vec![0x5a; PAGE_SIZE - OVERHEAD];
    let ciphertext = encryptor.encrypt(id, &plaintext);
    let page = Page::from_slice(&ciphertext).unwrap();
    {
        let mut raw = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)
            .unwrap();
        pager_io::write_pages(&mut BorrowedStdFile(&mut raw), &[(id, page)], true).unwrap();
    }
    let mut raw = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .unwrap();
    let mut file = BorrowedStdFile(&mut raw);
    let mut page = pager_io::read_page(&mut file, id, false).unwrap();
    assert_eq!(page.as_bytes().as_slice(), ciphertext);
    assert_eq!(encryptor.decrypt(id, page.as_bytes()).unwrap(), plaintext);
    page.as_bytes_mut()[200] ^= 1;
    pager_io::write_pages(&mut file, &[(id, page)], true).unwrap();
    let page = pager_io::read_page(&mut file, id, false).unwrap();
    assert!(encryptor.decrypt(id, page.as_bytes()).is_err());
}

#[test]
fn native_and_portable_pagers_share_allocation_and_checkpoint_state() {
    use reddb_engine::storage::pager::{
        NoWal, Pager as PortablePager, PagerConfig as PortableConfig,
    };
    use reddb_file::{OpenMode, StdVfs, Vfs};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("shared-orchestration.rdb");
    let id = {
        let id = seed_native_leaf(&path, b"native", b"before");
        Pager::open_default(&path)
            .unwrap()
            .set_checkpoint_in_progress(true, 42)
            .unwrap();
        id
    };
    let portable_id = {
        let file = StdVfs.open(&path, OpenMode::create_keep()).unwrap();
        let pager =
            PortablePager::open_owned(file, path.clone(), PortableConfig::default(), NoWal, false)
                .unwrap();
        assert!(pager.header().unwrap().checkpoint_in_progress);
        assert_eq!(
            pager.read_page(id).unwrap().read_cell(0).unwrap().1,
            b"before"
        );
        pager.enable_deferred_reclamation().unwrap();
        pager.free_page(id).unwrap();
        pager.complete_deferred_publication(&[], &[id]).unwrap();
        pager.sync().unwrap();
        let mut page = pager.allocate_page(PageType::BTreeLeaf).unwrap();
        let pid = page.page_id();
        page.insert_cell(b"portable", b"after").unwrap();
        pager.write_page(pid, page).unwrap();
        pager.sync().unwrap();
        pager.complete_checkpoint(42).unwrap();
        pid
    };
    let pager = Pager::open_default(&path).unwrap();
    assert_eq!(
        pager
            .read_page(portable_id)
            .unwrap()
            .read_cell(0)
            .unwrap()
            .1,
        b"after"
    );
    let hdr = pager.header().unwrap();
    assert_eq!(
        (hdr.checkpoint_lsn, hdr.checkpoint_in_progress),
        (42, false)
    );
    assert_ne!(
        pager.allocate_page(PageType::BTreeLeaf).unwrap().page_id(),
        portable_id
    );
}

#[test]
fn native_and_portable_btrees_share_records_splits_overflow_and_reclamation() {
    use reddb_file::{OpenMode, StdVfs, Vfs};
    use reddb_server::storage::engine::{BTree, PagerConfig};
    use std::sync::Arc;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("portable-tree.rdb");
    {
        let pager = Arc::new(
            Pager::open(
                &path,
                PagerConfig {
                    cache_size: 2,
                    ..PagerConfig::default()
                },
            )
            .unwrap(),
        );
        let tree = BTree::new(Arc::clone(&pager));
        let _: &reddb_engine::storage::btree::BTree<Pager> = &tree;
        btree_fixture::seed(&tree).unwrap();
        btree_fixture::verify(&tree, false).unwrap();
        pager.sync().unwrap();
        btree_fixture::publish_root(pager.as_ref(), tree.root_page_id()).unwrap();
        pager.sync().unwrap();
    }
    btree_fixture::run(StdVfs.open(&path, OpenMode::create_keep()).unwrap(), 1).unwrap();
    let pager = Arc::new(Pager::open_default(&path).unwrap());
    let root = btree_fixture::read_root(pager.as_ref()).unwrap();
    btree_fixture::verify(&BTree::with_root(pager, root), true).unwrap();
}

#[test]
fn native_mvcc_paths_use_the_shared_manager_and_entity_identity() {
    use reddb_engine::transaction::{state::TransactionState, IsolationLevel, SnapshotManager};
    use reddb_server::storage::{transaction as native, EntityId};
    let id: EntityId = reddb_engine::storage::entity_id::EntityId::new(1024);
    assert_eq!((id.raw(), id.to_string()), (1024, "e1024".to_string()));
    let _: native::SnapshotManager = SnapshotManager::new();
    let isolation: native::IsolationLevel = IsolationLevel::Serializable;
    let state = TransactionState::new();
    let writer: native::Xid = state.begin(1, isolation);
    let manager: std::sync::Arc<native::SnapshotManager> = state.snapshot_manager();
    manager.record_serializable_read(writer, "records", id);
    let captured: native::Snapshot = manager.fresh_read_snapshot();
    let empty = std::collections::HashSet::new();
    assert!(!native::is_visible(
        writer,
        0,
        captured.xid,
        &captured.in_progress,
        &empty
    ));
    state.commit(1, |_| Ok::<_, ()>(())).unwrap();
    let committed = manager.fresh_read_snapshot();
    assert!(native::is_visible(
        writer,
        0,
        committed.xid,
        &committed.in_progress,
        &empty
    ));
    assert!(!captured.sees(writer, 0));
}

#[test]
fn shared_entity_reads_use_native_persisted_rows_and_timestamps() {
    use reddb_engine::storage::entity::UnifiedEntity;
    use reddb_engine::transaction::read::{resolve_logical_id, visibility_check, SnapshotContext};
    use std::collections::HashSet;

    for paged in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let options = persistent_opts(&dir.path().join("entities.rdb"), paged);
        let (logical_id, physical_id, created_at, updated_at) = {
            let rt = RedDBRuntime::with_options(options.clone()).unwrap();
            for sql in [
                "CREATE TABLE entity_rows (id INTEGER, n INTEGER)",
                "INSERT INTO entity_rows (id,n) VALUES (1,7)",
                "BEGIN",
                "UPDATE entity_rows SET n = 8 WHERE id = 1",
                "COMMIT",
            ] {
                rt.execute_query(sql).unwrap();
            }
            rt.checkpoint().unwrap();
            let rows = rt
                .db()
                .store()
                .get_collection("entity_rows")
                .unwrap()
                .query_all(|e| e.xmax == 0);
            let entity: &UnifiedEntity = rows.first().unwrap();
            assert_eq!(rows.len(), 1);
            assert!(entity.has_explicit_logical_id());
            (
                entity.logical_id(),
                entity.id,
                entity.created_at,
                entity.updated_at,
            )
        };
        let rt = RedDBRuntime::with_options(options).unwrap();
        let ctx: reddb_server::runtime::mvcc::SnapshotContext = SnapshotContext {
            branch: None,
            snapshot: rt.current_snapshot(),
            manager: rt.snapshot_manager(),
            own_xids: HashSet::new(),
            requires_index_fallback: false,
            hidden_writers_only: false,
            serializable_reader: None,
        };
        let store = rt.db().store();
        for history in [false, true] {
            let entity: reddb_server::storage::UnifiedEntity =
                resolve_logical_id(store.as_ref(), "entity_rows", logical_id, history, |e| {
                    visibility_check(&ctx, e.xmin, e.xmax)
                })
                .unwrap();
            assert_eq!(
                (entity.id, entity.created_at, entity.updated_at),
                (physical_id, created_at, updated_at)
            );
            assert_eq!(
                entity.data.as_row().unwrap().get_field("n"),
                Some(&Value::Integer(8))
            );
            assert!(reddb_server::runtime::mvcc::entity_visible_with_context(
                Some(&ctx),
                &entity
            ));
        }
        assert_eq!(
            rt.execute_query("SELECT n FROM entity_rows WHERE id = 1")
                .unwrap()
                .result
                .records[0]
                .get("n"),
            Some(&Value::Integer(8))
        );
    }
}

#[test]
fn native_moderation_gate_stays_ahead_of_shared_mvcc_reads() {
    use reddb_engine::storage::entity::{EntityData, EntityId, RowData, UnifiedEntity};
    use reddb_engine::transaction::read::{visibility_check, SnapshotContext};
    use std::collections::HashSet;
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    let ctx = SnapshotContext {
        branch: None,
        snapshot: rt.current_snapshot(),
        manager: rt.snapshot_manager(),
        own_xids: HashSet::new(),
        requires_index_fallback: false,
        hidden_writers_only: false,
        serializable_reader: None,
    };
    for status in ["pending", "rejected", ""] {
        let mut row = UnifiedEntity::table_row(EntityId::new(1024), "moderated", 1, vec![]);
        row.data = EntityData::Row(RowData::with_names(
            vec![Value::text(status)],
            vec!["__moderation_status".into()],
        ));
        assert!(visibility_check(&ctx, row.xmin, row.xmax));
        assert_eq!(
            reddb_server::runtime::mvcc::entity_visible_with_context(Some(&ctx), &row),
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
    use reddb_server::storage::UnifiedStore;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("codec.rdb");
    let store = UnifiedStore::new();
    let metadata = metadata_corpus::metadata();
    store.create_collection("empty").unwrap();
    store.set_aux_metadata(b"opaque catalog".to_vec());
    let mut expected = vec![];
    for entity in codec_corpus::entities() {
        let collection = format!("codec_{}", entity.id.raw());
        let id = store.insert_auto(&collection, entity).unwrap();
        let manager = store.get_collection(&collection).unwrap();
        manager.set_metadata(id, metadata.clone()).unwrap();
        expected.push((collection, id, encode_entity(&manager.get(id).unwrap())));
    }
    store.save_to_file(&path).unwrap();
    drop(store);
    let mut restored = snapshot::Restored::default();
    let dump = std::fs::read(&path).unwrap();
    assert_eq!(
        reddb_engine::storage::snapshot::visit_snapshot(&dump, &mut restored).unwrap(),
        reddb_file::decode_native_store_header(&dump).unwrap(),
    );
    assert!(restored.collections["empty"].is_empty());
    assert_eq!(restored.auxiliary, b"opaque catalog");
    let reopened = UnifiedStore::load_from_file(&path).unwrap();
    assert!(reopened.get_collection("empty").is_some());
    assert_eq!(reopened.aux_metadata(), b"opaque catalog");
    for (collection, id, bytes) in expected {
        let (shared_entity, shared_md) = &restored.collections[&collection][0];
        assert_eq!(
            encode_entity(shared_entity),
            bytes,
            "shared snapshot for {collection}"
        );
        assert_eq!(shared_md.as_ref().unwrap().fields, metadata.fields);
        let manager = reopened.get_collection(&collection).unwrap();
        assert_eq!(
            encode_entity(&manager.get(id).unwrap()),
            bytes,
            "payload for {collection}"
        );
        assert_eq!(manager.get_metadata(id).unwrap().fields, metadata.fields);
    }
}

#[test]
fn shared_records_materialize_native_persisted_query_rows() {
    use reddb_engine::query::{
        records::runtime_table_record_from_entity_ref_with_schema, unified::UnifiedResult,
    };
    for paged in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let options = persistent_opts(&dir.path().join("records.rdb"), paged);
        {
            let rt = RedDBRuntime::with_options(options.clone()).unwrap();
            rt.execute_query("CREATE TABLE portable_records (id INTEGER, answer INTEGER)")
                .unwrap();
            rt.execute_query("INSERT INTO portable_records (id,answer) VALUES (1,42)")
                .unwrap();
            rt.checkpoint().unwrap();
        }
        let rt = RedDBRuntime::with_options(options).unwrap();
        let result: UnifiedResult = rt
            .execute_query("SELECT * FROM portable_records WHERE id = 1")
            .unwrap()
            .result;
        assert_eq!(result.records.len(), 1);
        let manager = rt.db().store().get_collection("portable_records").unwrap();
        let rows = manager.query_all(|e| e.xmax == 0);
        assert_eq!(rows.len(), 1);
        let record = runtime_table_record_from_entity_ref_with_schema(
            &rows[0],
            manager.column_schema().as_ref(),
        )
        .unwrap();
        for column in ["id", "answer", "rid"] {
            assert_eq!(
                record.get(column),
                result.records[0].get(column),
                "{column}, paged={paged}"
            );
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
    store.create_collection("documents").unwrap();
    let index: &ContextIndex = store.context_index();
    index.set_collection_enabled("documents", true);
    let mut bytes = Vec::new();
    reddb_types::document_body_codec::encode(&[("name", &Value::text("Alice"))], &mut bytes)
        .unwrap();
    let mut entity = UnifiedEntity::table_row(EntityId::new(1024), "documents", 1, vec![]);
    entity.data = EntityData::Row(RowData::with_names(
        vec![Value::Json(bytes)],
        vec!["body".into()],
    ));
    store.insert_auto("documents", entity).unwrap();
    assert_eq!(index.search("alice", 10, None)[0].entity_id.raw(), 1024);
    assert!(store.get_any(EntityId::new(1024)).is_some());
    let cached: EntityCacheStats = store.entity_cache_stats();
    assert_eq!(cached.entries, 1);
    store.drop_collection("documents").unwrap();
    assert!(index.search("alice", 10, None).is_empty());
    assert_eq!(store.entity_cache_stats().entries, 0);
}

#[test]
fn native_table_planning_keeps_catalog_estimates_and_shared_type_authority() {
    use reddb_engine::query::logical_plan::{CanonicalLogicalPlan, CardinalityEstimate};
    use reddb_server::storage::query::planner::build_canonical_plan;
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    rt.execute_query("CREATE TABLE shared_plan (id INT, total INT)")
        .unwrap();
    rt.execute_query("INSERT INTO shared_plan (id, total) VALUES (1, 10), (2, 20), (3, 30)")
        .unwrap();
    let expr = reddb_rql::parse_frontend(
        "SELECT total FROM shared_plan WHERE total >= 10 ORDER BY total DESC LIMIT 1 OFFSET 1",
    )
    .unwrap()
    .into_query_expr();
    let plan: CanonicalLogicalPlan = build_canonical_plan(&rt.db(), &expr);
    let mut node = &plan.root;
    let mut ops = Vec::new();
    loop {
        ops.push(node.operator.as_str());
        let Some(child) = node.children.first() else {
            break;
        };
        node = child;
    }
    assert_eq!(
        ops,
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
    let result = rt
        .execute_query("SELECT total FROM shared_plan WHERE total >= 10 ORDER BY -CAST(JSON_EXTRACT_TEXT(JSON_OBJECT('total', total), '$.total') AS BIGINT) ASC LIMIT 1 OFFSET 1")
        .unwrap();
    assert_eq!(result.result.records.len(), 1);
    assert_eq!(
        result.result.records[0].get("total"),
        Some(&Value::Integer(20))
    );
}
