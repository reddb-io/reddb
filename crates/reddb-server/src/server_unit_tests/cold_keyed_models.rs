use crate::api::{RedDBError, RedDBOptions, RedDBResult};
use crate::json::Value as JsonValue;
use crate::runtime::blockchain_kind::{
    persist_integrity_flag, try_is_integrity_broken_persisted, try_persist_integrity_flag,
};
use crate::runtime::dml_target_scan::DmlTargetScan;
use crate::runtime::integrity_tombstone::{
    record_rid, serialize_ranges, TombstoneRange, VerifyMode, TOMBSTONE_KEY,
};
use crate::runtime::signed_writes_kind;
use crate::runtime::*;
use crate::serde_json::json;
use crate::server::output_stream::{open_stream, StreamConfig, SystemClock};
use crate::storage::engine::{BTree, PAGE_SIZE};
use crate::storage::memory_pools::MemoryPool;
use crate::storage::profile::StorageDeployPreset;
use crate::storage::query::unified::UnifiedRecord;
use crate::storage::unified::store::secondary_index;
use crate::storage::{
    EntityData, EntityId, EntityKind, RedDB, RowData, StoreError, UnifiedEntity, UnifiedStore,
};
use reddb_engine::storage::collection_read::{
    CollectionCursor, CollectionRead, EncodedRecord, PagedCollection,
};
use reddb_engine::storage::segment_key_lookup::SegmentKeyLookup;
use reddb_rql::ast::{CompareOp, FieldRef, Filter};
use reddb_types::Value;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrd};
use std::sync::Arc;
use std::time::Duration;

const DML_T: &str = "cold_dml_probe";
const DML_DEL2: &str = "DELETE FROM cold_dml_probe WHERE id = 2";
const DML_ID2: &str = "SELECT id FROM cold_dml_probe WHERE id = 2";
const DML_IDS: &str = "SELECT id FROM cold_dml_probe ORDER BY id";
const DML_ALL: &str = "SELECT id, score FROM cold_dml_probe ORDER BY id";

fn stop_bg(rt: &RedDBRuntime) {
    rt.background_tasks.as_ref().expect("").shutdown();
}

fn cold_opts(path: impl Into<std::path::PathBuf>, mb: u64) -> RedDBOptions {
    RedDBOptions::persistent(path.into())
        .with_memory_budget(mb * 1024 * 1024)
        .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
        .expect("")
}

fn temp_opts(file: &str, mb: u64) -> (tempfile::TempDir, RedDBOptions) {
    let dir = tempfile::tempdir().expect("");
    let opts = cold_opts(dir.path().join(file), mb);
    (dir, opts)
}

fn open_warm(opts: &RedDBOptions) -> RedDBRuntime {
    RedDBRuntime::with_options(opts.clone()).expect("")
}

fn open_cold(opts: &RedDBOptions) -> RedDBRuntime {
    RedDB::with_disk_residency_for_qualification(|| RedDBRuntime::with_options(opts.clone()))
        .expect("")
}

fn runtime() -> (tempfile::TempDir, RedDBRuntime) {
    let (dir, opts) = temp_opts("models.rdb", 128);
    (dir, open_warm(&opts))
}

fn err(rt: &RedDBRuntime, sql: &str) {
    assert!(rt.execute_query(sql).is_err(), "{sql}");
}

fn err_has(rt: &RedDBRuntime, sql: &str, needle: &str) {
    assert!(rt.exec_err(sql).to_string().contains(needle));
}

fn unique_err(rt: &RedDBRuntime, sql: &str) {
    assert!(rt
        .exec_err(sql)
        .to_string()
        .to_lowercase()
        .contains("unique"));
}

fn aff(rt: &RedDBRuntime, sql: &str, n: u64) {
    assert_eq!(rt.exec(sql).affected_rows, n);
}

fn cnt(rt: &RedDBRuntime, table: &str, n: i64) {
    let rows = rt.rows(&format!("SELECT COUNT(*) AS n FROM {table}"));
    assert_eq!(rows[0].get("n"), Some(&Value::Integer(n)));
}

fn col_len(rt: &RedDBRuntime, col: &str) -> usize {
    rt.db().store().get_collection(col).expect("").count()
}

fn one_eq(rt: &RedDBRuntime, sql: &str, field: &str, val: Value) {
    let rows = rt.rows(sql);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get(field), Some(&val));
}

fn rows_p(rt: &RedDBRuntime, sql: &str, p: &[Value]) -> Vec<UnifiedRecord> {
    rt.exec_params(sql, p).result.records
}

fn aff_p(rt: &RedDBRuntime, sql: &str, p: &[Value]) -> u64 {
    rt.exec_params(sql, p).affected_rows
}

fn btree_ready(rt: &RedDBRuntime, col: &str) {
    let statuses = rt.index_statuses();
    let s = statuses
        .iter()
        .find(|s| s.collection.as_deref() == Some(col) && s.kind == "btree")
        .expect("");
    assert_eq!(s.lifecycle_state, "ready");
    assert!(s.queryable);
}

fn clean_idx(rt: &RedDBRuntime, col: &str) {
    assert!(rt.verify_persisted_indexes(col).expect("").is_empty());
}

fn no_snaps(rt: &RedDBRuntime) {
    assert_eq!(rt.snapshot_manager().oldest_active_xid(), None);
    assert_eq!(rt.snapshot_manager().oldest_required_xid(), None);
}

fn check_res(rt: &RedDBRuntime, pending: bool) {
    let r = rt.inner.memory_reservations.lock();
    assert!(if pending {
        r.reserved_bytes > r.completed_bytes
    } else {
        r.reserved_bytes == r.completed_bytes
    });
}

fn resident(rt: &RedDBRuntime, col: &str) -> usize {
    let mut n = 0;
    rt.db()
        .store()
        .get_collection(col)
        .expect("")
        .for_each_entity(|_| {
            n += 1;
            true
        });
    n
}

fn observe(rt: &RedDBRuntime, query: &str) -> Vec<BTreeMap<String, Value>> {
    rt.invalidate_result_cache();
    rt.exec(query)
        .result
        .records
        .iter()
        .map(|r| {
            r.iter_fields()
                .map(|(k, v)| (k.to_string(), v.clone()))
                .collect()
        })
        .collect()
}

fn observe_all(rt: &RedDBRuntime, qs: &[&str]) -> Vec<Vec<BTreeMap<String, Value>>> {
    qs.iter().map(|q| observe(rt, q)).collect()
}

fn check_all(rt: &RedDBRuntime, qs: &[&str], exp: &[Vec<BTreeMap<String, Value>>]) {
    for (q, e) in qs.iter().zip(exp) {
        assert_eq!(&observe(rt, q), e);
    }
}

fn err_all(rt: &RedDBRuntime, qs: &[&str]) {
    for q in qs {
        rt.invalidate_result_cache();
        err(rt, q);
    }
}

fn field0(rt: &RedDBRuntime, sql: &str, field: &str) -> Option<Value> {
    observe(rt, sql)[0].get(field).cloned()
}

fn qlen(rt: &RedDBRuntime, q: &str) -> Option<Value> {
    field0(rt, &format!("QUEUE LEN {q}"), "len")
}

fn fail_wal(rt: &RedDBRuntime) {
    rt.db()
        .store()
        .test_fail_deferred_wal_append
        .store(true, AtomicOrd::SeqCst);
}

fn vault_auth(rt: &RedDBRuntime, ensure_key: bool) {
    let store = rt.db().store();
    let auth = Arc::new(
        crate::auth::AuthStore::with_vault_certificate(
            crate::auth::AuthConfig::default(),
            Arc::clone(store.pager().expect("")),
            "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
        )
        .expect(""),
    );
    if ensure_key {
        auth.ensure_vault_secret_key();
    }
    rt.set_auth_store(auth);
}

fn install_backing(rt: &RedDBRuntime, col: &str, indexed: bool, max_bytes: usize) {
    let store = rt.db().store();
    let mgr = store.get_collection(col).expect("");
    let pager = Arc::clone(store.pager().expect(""));
    let root = store.collection_root_page(col).expect("");
    let (new_root, backing): (_, Arc<dyn CollectionRead + Send + Sync>) = if indexed {
        let keys = Arc::new(BTree::new(Arc::clone(&pager)));
        let data = Arc::new(BTree::new(Arc::clone(&pager)));
        let mut cursor = PagedCollection::new(Arc::new(BTree::with_root(pager, root)))
            .scan()
            .expect("");
        while let Some(rec) = cursor.next_record(usize::MAX).expect("") {
            let (ent, _) = rec.decode(store.format_version()).expect("");
            if let Some(k) = SegmentKeyLookup::key(&ent) {
                let fp = reddb_file::native_key_index::fingerprint(k);
                keys.insert(
                    &reddb_file::native_key_index::encode_candidate(&fp, ent.id.raw()),
                    &[],
                )
                .expect("");
            }
            data.insert(&rec.id.raw().to_be_bytes(), &rec.bytes)
                .expect("");
        }
        (
            data.root_page_id(),
            Arc::new(PagedCollection::with_key_index(data, keys)),
        )
    } else {
        (
            root,
            Arc::new(PagedCollection::new(Arc::new(BTree::with_root(
                pager, root,
            )))),
        )
    };
    mgr.install_backing(
        backing,
        new_root,
        store.format_version(),
        max_bytes,
        mgr.count() as u64,
    );
}

fn persist_cold(rt: &RedDBRuntime, col: &str, max_bytes: usize) {
    rt.db().store().persist().expect("");
    install_backing(rt, col, true, max_bytes);
}

fn persist_plain(rt: &RedDBRuntime, col: &str, max_bytes: usize) {
    rt.db().store().persist().expect("");
    install_backing(rt, col, false, max_bytes);
}

fn cfg_cold(rt: &RedDBRuntime, entries: &[(&str, JsonValue)], bytes: usize) {
    let store = rt.db().store();
    for (k, v) in entries {
        store.try_set_config_tree(k, v).expect("");
    }
    persist_cold(rt, "red.config", bytes);
}

fn child_test(
    name: &str,
    path_k: &str,
    path: &std::path::Path,
    envs: &[(&str, &str)],
) -> std::process::Output {
    let mut cmd = std::process::Command::new(std::env::current_exe().expect(""));
    cmd.args([
        "--exact",
        &format!("server_unit_tests::cold_keyed_models::{name}"),
        "--nocapture",
    ])
    .env(path_k, path);
    for (k, v) in envs {
        cmd.env(k, v);
    }
    cmd.output().expect("")
}

struct FailingRead {
    source: Arc<dyn CollectionRead + Send + Sync>,
    count: AtomicUsize,
    fail_at: AtomicUsize,
    on_cursor: bool,
    message: &'static str,
}

impl CollectionRead for FailingRead {
    fn get_record(&self, id: EntityId, limit: usize) -> Result<Option<EncodedRecord>, StoreError> {
        if !self.on_cursor
            && self.count.fetch_add(1, AtomicOrd::SeqCst) + 1
                == self.fail_at.load(AtomicOrd::SeqCst)
        {
            return Err(StoreError::Io(std::io::Error::other(self.message)));
        }
        self.source.get_record(id, limit)
    }
    fn cursor(&self) -> Result<Box<dyn CollectionCursor + '_>, StoreError> {
        if self.on_cursor
            && self.count.fetch_add(1, AtomicOrd::SeqCst) + 1
                == self.fail_at.load(AtomicOrd::SeqCst)
        {
            return Err(StoreError::Io(std::io::Error::other(self.message)));
        }
        self.source.cursor()
    }
    fn owned_cursor(&self) -> Result<Box<dyn CollectionCursor>, StoreError> {
        self.source.owned_cursor()
    }
}

fn install_failing(
    rt: &RedDBRuntime,
    col: &str,
    copy: bool,
    max_bytes: usize,
    fail_at: usize,
    on_cursor: bool,
    message: &'static str,
) -> Arc<FailingRead> {
    let store = rt.db().store();
    let pager = Arc::clone(store.pager().expect(""));
    let pub_root = store.collection_root_page(col).expect("");
    let published = PagedCollection::new(Arc::new(BTree::with_root(Arc::clone(&pager), pub_root)));
    let (root, inner): (_, Arc<dyn CollectionRead + Send + Sync>) = if copy {
        let data = Arc::new(BTree::new(pager));
        let mut cursor = published.scan().expect("");
        while let Some(rec) = cursor.next_record(usize::MAX).expect("") {
            data.insert(&rec.id.raw().to_be_bytes(), &rec.bytes)
                .expect("");
        }
        (data.root_page_id(), Arc::new(PagedCollection::new(data)))
    } else {
        (pub_root, Arc::new(published))
    };
    let source = Arc::new(FailingRead {
        source: inner,
        count: AtomicUsize::new(0),
        fail_at: AtomicUsize::new(fail_at),
        on_cursor,
        message,
    });
    let mgr = store.get_collection(col).expect("");
    mgr.install_backing(
        source.clone(),
        root,
        store.format_version(),
        max_bytes,
        mgr.count() as u64,
    );
    source
}

fn expire_rows_after(rt: &RedDBRuntime, name: &str, skip: usize) {
    let mgr = rt.db().store().get_collection(name).unwrap();
    let mut entities = mgr.query_all(|_| true);
    if skip > 0 {
        entities.sort_unstable_by_key(|e| e.id);
    }
    for mut entity in entities.into_iter().skip(skip) {
        entity.created_at = 1;
        if let EntityData::Row(row) = &mut entity.data {
            if let Some(named) = &mut row.named {
                named.insert("created_at".into(), Value::UnsignedInteger(1));
            }
            if let Some(schema) = &row.schema {
                let idx = schema.iter().position(|f| f == "created_at").unwrap();
                row.columns[idx] = Value::UnsignedInteger(1);
            }
            assert_eq!(
                row.get_field("created_at"),
                Some(&Value::UnsignedInteger(1))
            );
        }
        mgr.update(entity).unwrap();
    }
}

fn sweep_until(
    rt: &RedDBRuntime,
    table: &str,
    ret: &str,
    batch: usize,
    start: usize,
    target: usize,
) {
    let mut rem = start;
    for _ in 0..10 {
        rt.sweep_retention_tick(batch);
        rt.exec(&format!("ALTER COLLECTION {table} UNSET RETENTION"));
        let next = rt.rows(&format!("SELECT id FROM {table}")).len();
        assert!(next <= rem && rem - next <= batch);
        rem = next;
        if rem <= target {
            break;
        }
        rt.exec(&format!("ALTER COLLECTION {table} SET RETENTION {ret}"));
    }
    assert_eq!(rem, target);
}

#[test]
fn mutable_retention_ties_are_bounded_and_resume_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("retention.rdb");
    let open = || {
        let mut rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
        rt.stop_background_tasks_for_test();
        rt
    };
    {
        let rt = open();
        rt.exec("CREATE TABLE events (id INTEGER) WITH timestamps = true");
        rt.exec("INSERT INTO events (id) VALUES (1), (2), (3), (4), (5)");
        expire_rows_after(&rt, "events", 0);
        rt.flush().unwrap();
        rt.exec("ALTER COLLECTION events SET RETENTION 1 s");
        rt.sweep_retention_tick(2);
        rt.exec("ALTER COLLECTION events UNSET RETENTION");
        assert_eq!(rt.rows("SELECT id FROM events").len(), 3);
        rt.exec("ALTER COLLECTION events SET RETENTION 1 s");
    }
    {
        let rt = open();
        sweep_until(&rt, "events", "1 s", 2, 3, 1);
        rt.exec("ALTER COLLECTION events SET RETENTION 1 s");
    }
    {
        let rt = open();
        for _ in 0..10 {
            rt.sweep_retention_tick(2);
        }
        rt.exec("ALTER COLLECTION events UNSET RETENTION");
        assert!(rt.rows("SELECT id FROM events").is_empty());
    }
}

#[test]
fn mutable_scan_budget_is_shared_and_rotates_between_collections() {
    let rt = RedDBRuntime::mem();
    stop_bg(&rt);
    for name in ["events", "logs"] {
        rt.exec(&format!(
            "CREATE TABLE {name} (id INTEGER) WITH timestamps = true"
        ));
        rt.exec(&format!("INSERT INTO {name} (id) VALUES (1), (2)"));
        expire_rows_after(&rt, name, 0);
        rt.exec(&format!("ALTER COLLECTION {name} SET RETENTION 1 d"));
    }
    for expected in [[1, 2], [1, 1]] {
        rt.sweep_retention_tick(1);
        for n in ["events", "logs"] {
            rt.exec(&format!("ALTER COLLECTION {n} UNSET RETENTION"));
        }
        assert_eq!(
            ["events", "logs"].map(|n| rt.rows(&format!("SELECT id FROM {n}")).len()),
            expected
        );
        for n in ["events", "logs"] {
            rt.exec(&format!("ALTER COLLECTION {n} SET RETENTION 1 d"));
        }
    }
}

#[test]
fn retention_scan_advances_past_live_rows_in_bounded_ticks() {
    let rt = RedDBRuntime::mem();
    stop_bg(&rt);
    rt.exec("SET CONFIG control_events.retention = 'off'");
    rt.exec("CREATE TABLE events (id INTEGER) WITH timestamps = true");
    rt.exec("INSERT INTO events (id) VALUES (1), (2), (3), (4), (5), (6)");
    expire_rows_after(&rt, "events", 4);
    rt.exec("ALTER COLLECTION events SET RETENTION 1 d");
    for expected in [6, 6, 4] {
        rt.sweep_retention_tick(2);
        rt.exec("ALTER COLLECTION events UNSET RETENTION");
        assert_eq!(rt.rows("SELECT id FROM events").len(), expected);
        rt.exec("ALTER COLLECTION events SET RETENTION 1 d");
    }
}

#[test]
fn cold_retention_sweeps_persisted_rows_in_bounded_batches() {
    for append_only in ["", "APPEND ONLY"] {
        let (_dir, opts) = temp_opts("retention.rdb", 64);
        {
            let rt = open_warm(&opts);
            stop_bg(&rt);
            rt.exec(&format!(
                "CREATE TABLE events (id INTEGER) WITH timestamps = true {append_only}"
            ));
            rt.exec("INSERT INTO events (id) VALUES (1), (2), (3), (4), (5)");
            expire_rows_after(&rt, "events", 0);
            rt.flush().unwrap();
        }
        for (prev, exp) in [(5, 3), (3, 1), (1, 0)] {
            let rt = open_cold(&opts);
            stop_bg(&rt);
            assert!(rt
                .db()
                .store()
                .get_collection("events")
                .unwrap()
                .has_backing());
            assert_eq!(rt.rows("SELECT id FROM events").len(), prev);
            rt.exec("ALTER COLLECTION events SET RETENTION 1 s");
            sweep_until(&rt, "events", "1 s", 2, prev, exp);
            rt.flush().unwrap();
        }
    }
}

#[test]
fn complete_runtime_reopens_cold_tables_and_preserves_committed_crud() {
    let (_dir, opts) = temp_opts("runtime.rdb", 64);
    let rows = |rt: &RedDBRuntime| -> Vec<_> {
        rt.invalidate_result_cache();
        rt.rows("SELECT id, payload FROM cold_boot_rows ORDER BY id")
            .iter()
            .map(|r| {
                (
                    r.get("id").expect("").clone(),
                    r.get("payload").expect("").clone(),
                )
            })
            .collect()
    };
    let seed = open_warm(&opts);
    seed.exec("CREATE TABLE cold_boot_rows (id INTEGER, payload TEXT)");
    for id in 1..=64 {
        seed.exec_params(
            "INSERT INTO cold_boot_rows (id, payload) VALUES ($1, $2)",
            &[Value::Integer(id), Value::text("x".repeat(2048))],
        );
    }
    let expected = rows(&seed);
    seed.flush().expect("");
    drop(seed);
    let cold = open_cold(&opts);
    let store = cold.db().store();
    assert!(store.config().resident_memory_bytes_max.is_some());
    assert!(store
        .get_collection("cold_boot_rows")
        .expect("")
        .has_backing());
    let actual = rows(&cold);
    assert_eq!(actual.len(), expected.len());
    assert_eq!(actual, expected);
    drop(store);
    aff(
        &cold,
        "UPDATE cold_boot_rows SET payload = 'changed' WHERE id = 64",
        1,
    );
    aff(&cold, "DELETE FROM cold_boot_rows WHERE id = 1", 1);
    aff(
        &cold,
        "INSERT INTO cold_boot_rows (id, payload) VALUES (65, 'next')",
        1,
    );
    let mut changed = expected[1..].to_vec();
    changed.last_mut().expect("").1 = Value::text("changed");
    changed.push((Value::Integer(65), Value::text("next")));
    assert_eq!(rows(&cold), changed);
    cold.flush().expect("");
    drop(cold);
    let reopened = open_cold(&opts);
    assert!(reopened
        .db()
        .store()
        .startup_xid_high_water_mark()
        .is_some());
    assert_eq!(rows(&reopened), changed);
    cnt(&reopened, "cold_boot_rows", 64);
}

#[test]
fn cold_indexed_table_drop_completes_before_a_follow_up_lookup() {
    let (_dir, opts) = temp_opts("drop.rdb", 64);
    let seed = open_warm(&opts);
    seed.exec("CREATE TABLE dropped_rows (id INTEGER PRIMARY KEY, payload TEXT)");
    seed.exec("CREATE INDEX dropped_rows_payload ON dropped_rows (payload)");
    seed.exec_params(
        "INSERT INTO dropped_rows (id, payload) VALUES ($1, $2)",
        &[Value::Integer(1), Value::text("x".repeat(16 * 1024))],
    );
    seed.exec("CREATE TABLE unrelated_rows (id INTEGER PRIMARY KEY, payload TEXT)");
    for id in 1..=64 {
        seed.exec_params(
            "INSERT INTO unrelated_rows (id, payload) VALUES ($1, $2)",
            &[Value::Integer(id), Value::text("unrelated")],
        );
    }
    seed.flush().expect("");
    drop(seed);
    let rt = open_cold(&opts);
    assert!(rt
        .db()
        .store()
        .get_collection("dropped_rows")
        .expect("")
        .has_backing());
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    let worker = std::thread::spawn(move || {
        let d = rt.execute_query("DROP TABLE dropped_rows");
        let l = rt.execute_query("SELECT id FROM dropped_rows LIMIT 1");
        let _ = tx.send((d, l));
    });
    let (drop_res, lookup_res) = rx.recv_timeout(Duration::from_secs(10)).expect("");
    drop_res.expect("");
    let msg = lookup_res
        .expect_err("dropped table must be missing")
        .to_string();
    assert!(msg.contains("dropped_rows") && msg.to_ascii_lowercase().contains("not found"));
    worker.join().expect("");
    let reopened = open_cold(&opts);
    err(&reopened, "SELECT id FROM dropped_rows LIMIT 1");
    cnt(&reopened, "unrelated_rows", 64);
}

#[test]
fn complete_runtime_cold_reopen_restores_unique_secondary_indexes() {
    let (_dir, opts) = temp_opts("indexes.rdb", 64);
    let seed = open_warm(&opts);
    seed.exec("CREATE TABLE cold_indexed_rows (id INTEGER, email TEXT)");
    seed.exec("CREATE UNIQUE INDEX cold_email_unique ON cold_indexed_rows (email) USING HASH");
    seed.exec("INSERT INTO cold_indexed_rows (id, email) VALUES (1, 'first@example.test')");
    seed.exec("INSERT INTO cold_indexed_rows (id, email) VALUES (2, 'second@example.test')");
    let dup = "INSERT INTO cold_indexed_rows (id, email) VALUES (3, 'first@example.test')";
    err(&seed, dup);
    seed.flush().expect("");
    drop(seed);
    let cold = open_cold(&opts);
    let names = cold.db().store().list_collections();
    assert!(names.iter().any(|n| n == "red.index.registry"));
    assert!(names.iter().all(|n| n != "red_index_registry"));
    let reg = cold
        .db()
        .store()
        .get_collection("red.index.registry")
        .expect("");
    let mut persisted = false;
    reg.try_for_each_entity(64 * 1024, |ent| {
        if let EntityData::Row(row) = &ent.data {
            if let Some(n) = &row.named {
                if n.get("name") == Some(&Value::text("cold_email_unique")) {
                    assert_eq!(n.get("collection"), Some(&Value::text("cold_indexed_rows")));
                    assert_eq!(n.get("columns"), Some(&Value::text("email")));
                    assert_eq!(n.get("method"), Some(&Value::text("hash")));
                    assert_eq!(n.get("unique"), Some(&Value::Boolean(true)));
                    persisted = true;
                }
            }
        }
        true
    })
    .expect("");
    assert!(persisted);
    let has_u = || {
        cold.index_store_ref()
            .list_indices("cold_indexed_rows")
            .iter()
            .any(|i| i.name == "cold_email_unique" && i.unique)
    };
    assert!(has_u());
    unique_err(&cold, dup);
    assert!(has_u());
    btree_ready(&cold, "cold_indexed_rows");
    cnt(&cold, "cold_indexed_rows", 2);
}

#[test]
fn cold_mvcc_indexes_restore_visible_heads_before_and_after_vacuum() {
    let (_dir, opts) = temp_opts("mvcc-indexes.rdb", 64);
    let seed = open_warm(&opts);
    seed.exec("CREATE TABLE mvcc_indexed_rows (id TEXT, org_id TEXT, payload TEXT)");
    seed.exec("CREATE UNIQUE INDEX mvcc_by_id ON mvcc_indexed_rows (id) USING HASH");
    seed.exec("CREATE INDEX mvcc_by_org ON mvcc_indexed_rows (org_id) USING BTREE");
    seed.exec("INSERT INTO mvcc_indexed_rows (id, org_id, payload) VALUES ('db-1', 'org-a', 'v0')");
    for v in 1..=3 {
        seed.exec("BEGIN");
        seed.exec(&format!(
            "UPDATE mvcc_indexed_rows SET payload = 'v{v}' WHERE id = 'db-1'"
        ));
        seed.exec("COMMIT");
    }
    let mgr = seed
        .db()
        .store()
        .get_collection("mvcc_indexed_rows")
        .expect("");
    assert_eq!(
        mgr.query_all(|e| e.logical_id() != e.id || e.xmax != 0)
            .len(),
        4
    );
    seed.flush().expect("");
    drop(seed);
    let assert_reads = |rt: &RedDBRuntime| {
        rt.invalidate_result_cache();
        for sql in [
            "SELECT payload FROM mvcc_indexed_rows WHERE id = 'db-1'",
            "SELECT payload FROM mvcc_indexed_rows WHERE org_id >= 'org-a'",
            "SELECT payload FROM mvcc_indexed_rows WHERE payload = 'v3'",
        ] {
            one_eq(rt, sql, "payload", Value::text("v3"));
        }
    };
    let cold = open_cold(&opts);
    assert!(cold
        .index_store_ref()
        .hash
        .is_paged("mvcc_indexed_rows", "mvcc_by_id"));
    let f = Filter::Compare {
        field: FieldRef::column("mvcc_indexed_rows", "org_id"),
        op: CompareOp::Ge,
        value: Value::text("org-a"),
    };
    assert!(cold
        .index_store_ref()
        .paged_btree_lookup("mvcc_indexed_rows", &f)
        .expect("")
        .is_some());
    assert_reads(&cold);
    cold.exec("VACUUM mvcc_indexed_rows");
    cold.flush().expect("");
    drop(cold);
    assert_reads(&open_cold(&opts));
}

#[test]
fn long_engine_rollout_id_survives_crash_during_checkpoint_publication() {
    const CHILD_PATH: &str = "REDDB_LONG_INDEX_CRASH_PATH";
    const CHILD_HOOK: &str = "REDDB_LONG_INDEX_CRASH_HOOK";
    const AID: &str = "er_68bcf520c3287be18076c5cd39a1572c680005faa6b290cb43c6f3db94e33dcd";
    const Q_P: &str = "SELECT id,status FROM database_engine_rollouts WHERE id = $1";
    let open = |path: std::path::PathBuf| open_cold(&cold_opts(path, 64));
    if let Some(path) = std::env::var_os(CHILD_PATH) {
        let rt = open(path.into());
        rt.exec("SET CONFIG runtime.mvcc.autovacuum.enabled = false");
        rt.exec("BEGIN");
        rt.exec_params(
            "UPDATE database_engine_rollouts SET status = 'failed' WHERE id = $1",
            &[Value::text(AID)],
        );
        rt.exec("COMMIT");
        std::env::set_var(std::env::var(CHILD_HOOK).expect(""), "1");
        rt.checkpoint().expect("");
        panic!();
    }
    for (hook, code) in [
        ("REDDB_TEST_EXIT_AFTER_SECONDARY_INDEX_BUILD", 196),
        ("REDDB_TEST_EXIT_AFTER_UNDO_CATALOG_PUBLICATION", 195),
    ] {
        let dir = tempfile::tempdir().expect("");
        let path = dir.path().join("index-crash.rdb");
        {
            let rt = open(path.clone());
            rt.exec("SET CONFIG runtime.mvcc.autovacuum.enabled = false");
            rt.exec("CREATE TABLE database_engine_rollouts (id TEXT, status TEXT, org_id TEXT, hash_key TEXT)");
            rt.exec(
                "CREATE UNIQUE INDEX database_engine_rollouts_id ON database_engine_rollouts (id)",
            );
            rt.exec("CREATE UNIQUE INDEX database_engine_rollouts_hash ON database_engine_rollouts (hash_key) USING HASH");
            rt.exec("CREATE INDEX database_engine_rollouts_org ON database_engine_rollouts (org_id) USING BTREE");
            for ord in 0..9 {
                rt.exec_params(
                    "INSERT INTO database_engine_rollouts (id,status,org_id,hash_key) VALUES ($1,'complete','org-other',$2)",
                    &[Value::text(format!("er_{ord:064x}")), Value::text(format!("hash-{ord}"))],
                );
            }
            rt.exec_params(
                "INSERT INTO database_engine_rollouts (id,status,org_id,hash_key) VALUES ($1,'running','org-a','hash-affected')",
                &[Value::text(AID)],
            );
            rt.checkpoint().expect("");
        }
        let out = child_test(
            "long_engine_rollout_id_survives_crash_during_checkpoint_publication",
            CHILD_PATH,
            &path,
            &[(CHILD_HOOK, hook)],
        );
        assert_eq!(out.status.code(), Some(code));
        for _ in 0..2 {
            let rt = open(path.clone());
            assert_eq!(rt.rows("SELECT id,status FROM database_engine_rollouts WHERE id >= 'er_' AND id < 'es_' ORDER BY id").len(), 10);
            assert_eq!(rt.rows("SELECT id,status FROM database_engine_rollouts WHERE org_id >= 'org-a' AND org_id < 'org-b'").len(), 1);
            assert_eq!(rt.rows("SELECT id,status FROM database_engine_rollouts WHERE hash_key = 'hash-affected'").len(), 1);
            one_eq(
                &rt,
                &format!("SELECT id,status FROM database_engine_rollouts WHERE id = '{AID}'"),
                "status",
                Value::text("failed"),
            );
            let p = rows_p(&rt, Q_P, &[Value::text(AID)]);
            assert_eq!(p.len(), 1);
            assert_eq!(p[0].get("status"), Some(&Value::text("failed")));
            assert_eq!(
                rt.rows("SELECT id,status FROM database_engine_rollouts")
                    .len(),
                10
            );
            rt.checkpoint().expect("");
        }
    }
}

#[test]
fn cold_open_rebuilds_incomplete_legacy_runtime_indexes_before_queries() {
    use crate::storage::compact::scrub_paged;
    use crate::storage::engine::{Pager, PagerConfig};
    const T: &str = "database_engine_rollouts";
    const IDX: &str = "database_engine_rollouts_id";
    const AID: &str = "er_68bcf520c3287be18076c5cd39a1572c680005faa6b290cb43c6f3db94e33dcd";
    const LIT_Q: &str = "SELECT id,status FROM database_engine_rollouts WHERE id = 'er_68bcf520c3287be18076c5cd39a1572c680005faa6b290cb43c6f3db94e33dcd'";
    const L2_Q: &str = "SELECT status,id FROM database_engine_rollouts WHERE id = 'er_68bcf520c3287be18076c5cd39a1572c680005faa6b290cb43c6f3db94e33dcd'";
    const Q_P: &str = "SELECT id,status FROM database_engine_rollouts WHERE id = $1";
    const Q_RNG: &str = "SELECT id,status FROM database_engine_rollouts WHERE id >= 'er_' AND id < 'es_' ORDER BY id";
    let dir = tempfile::tempdir().expect("");
    let path = dir.path().join("platform.rdb");
    let opts = cold_opts(path.clone(), 64);
    let legacy = secondary_index::use_legacy_runtime_secondary_index_identity();
    let target_id = {
        let rt = open_warm(&opts);
        rt.exec("CREATE TABLE database_engine_rollouts (id TEXT, status TEXT)");
        rt.exec("CREATE UNIQUE INDEX database_engine_rollouts_id ON database_engine_rollouts (id) USING BTREE");
        for ord in 0..9 {
            rt.exec_params(
                "INSERT INTO database_engine_rollouts (id,status) VALUES ($1,'complete')",
                &[Value::text(format!("er_{ord:064x}"))],
            );
        }
        rt.exec_params(
            "INSERT INTO database_engine_rollouts (id,status) VALUES ($1,'running')",
            &[Value::text(AID)],
        );
        let target = rt.db().store().get_collection(T).expect("").query_all(|e| {
            crate::application::ports::entity_row_fields_snapshot(e)
                .iter()
                .any(|(n, v)| n == "id" && v.as_text() == Some(AID))
        })[0]
            .id
            .raw();
        rt.flush().expect("");
        target
    };
    {
        let rt = open_cold(&opts);
        btree_ready(&rt, T);
        let eq = crate::runtime::paged_btree_index::equality_storage_name(IDX);
        rt.db()
            .store()
            .rebuild_secondary_indices_on_next_checkpoint(T, &[IDX, eq.as_str()]);
        let _skip = secondary_index::checkpoint_secondary_indices_without_entity(T, target_id);
        rt.checkpoint().expect("");
        rt.graceful_shutdown(false).expect("");
    }
    let phys = scrub_paged(&path).expect("");
    assert!(phys.trees.findings.is_empty() && phys.assets_verified);
    {
        let mut rt = open_cold(&opts);
        rt.stop_background_tasks_for_test();
        btree_ready(&rt, T);
        let findings = rt.verify_persisted_indexes(T).expect("");
        assert_eq!(findings.len(), 2);
        assert!(findings
            .iter()
            .all(|f| f.index == IDX && f.reason.contains("missing or invalid posting")));
        assert_eq!(rt.rows(LIT_Q).len(), 0);
        assert_eq!(rows_p(&rt, Q_P, &[Value::text(AID)]).len(), 0);
        assert_eq!(rt.rows(Q_RNG).len(), 9);
        assert_eq!(
            aff_p(
                &rt,
                "UPDATE database_engine_rollouts SET status = 'missed-v2' WHERE id = $1",
                &[Value::text(AID)]
            ),
            0
        );
        for q in [LIT_Q, L2_Q] {
            assert!(rt.rows(q).is_empty());
        }
        let before_c = rt.result_cache_metrics();
        assert!(rt.rows(LIT_Q).is_empty());
        assert_eq!(rt.result_cache_metrics().0, before_c.0 + 1);
        rt.inner.result_blob_entries.write().5 = Some(std::time::Instant::now());
        rt.promote_volatile_result_cache_entry();
        rt.promote_volatile_result_cache_entry();
        {
            let mut c = rt.inner.result_blob_entries.write();
            let lit_k =
                c.0.iter()
                    .find_map(|(k, e)| (e.result.query == LIT_Q).then(|| k.clone()))
                    .expect("");
            let l2_k =
                c.0.iter()
                    .find_map(|(k, e)| (e.result.query == L2_Q).then(|| k.clone()))
                    .expect("");
            assert!(!c.4.contains(&l2_k));
            c.4.insert(lit_k);
            assert!(c.0.remove(&l2_k).is_some());
            c.1.retain(|k| k != &l2_k);
            c.4.remove(&l2_k);
        }
        rt.index_store_ref().mark_collection_non_queryable(T);
        let before_fb = rt.result_cache_metrics();
        for q in [LIT_Q, L2_Q] {
            assert_eq!(rt.rows(q).len(), 1);
        }
        let after_fb = rt.result_cache_metrics();
        assert_eq!(after_fb.0, before_fb.0);
        assert_eq!(after_fb.1, before_fb.1 + 2);
        rt.graceful_shutdown(false).expect("");
    }
    drop(legacy);
    let rt = open_cold(&opts);
    for q in [LIT_Q, L2_Q] {
        assert_eq!(rt.rows(q).len(), 1);
    }
    rt.checkpoint().expect("");
    rt.invalidate_result_cache();
    clean_idx(&rt, T);
    assert_eq!(rt.rows(Q_RNG).len(), 10);
    assert_eq!(rt.rows(LIT_Q).len(), 1);
    assert_eq!(rows_p(&rt, Q_P, &[Value::text(AID)]).len(), 1);
    assert_eq!(
        aff_p(
            &rt,
            "UPDATE database_engine_rollouts SET status = 'failed' WHERE id = $1",
            &[Value::text(AID)]
        ),
        1
    );
    rt.graceful_shutdown(false).expect("");
    drop(rt);
    let pager = Pager::open(
        &path,
        PagerConfig {
            read_only: true,
            create: false,
            ..PagerConfig::default()
        },
    )
    .expect("");
    let manifest = pager.read_manifest_page().expect("");
    let resume = reddb_file::native_resume::decode_catalog_resume(manifest.content())
        .expect("")
        .expect("");
    let col = &resume.collections[T];
    let eq = crate::runtime::paged_btree_index::equality_storage_name(IDX);
    for name in [IDX, eq.as_str()] {
        assert_eq!(
            col.secondary_indices[name].codec_version,
            secondary_index::RUNTIME_SECONDARY_INDEX_CODEC_VERSION
        );
    }
}

#[test]
fn non_queryable_index_lifecycle_invalidates_cached_candidates_and_falls_back_to_scan() {
    const T: &str = "lifecycle_gate_rows";
    const IDX: &str = "lifecycle_gate_rows_id";
    const TGT: &str = "row-target";
    const Q: &str = "SELECT id,status FROM lifecycle_gate_rows WHERE id = 'row-target'";
    const RNG: &str =
        "SELECT id,status FROM lifecycle_gate_rows WHERE id >= 'row-target' AND id <= 'row-target'";
    const Q_P: &str = "SELECT id,status FROM lifecycle_gate_rows WHERE id = $1";
    const U_P: &str = "UPDATE lifecycle_gate_rows SET status = 'failed' WHERE id = $1";
    #[derive(Clone, Copy)]
    enum Work {
        Query(&'static str),
        Param,
        Update,
        Close,
    }
    let (_dir, opts) = temp_opts("lifecycle-gate.rdb", 64);
    let rt = open_cold(&opts);
    rt.exec("CREATE TABLE lifecycle_gate_rows (id TEXT, status TEXT)");
    rt.exec("CREATE INDEX lifecycle_gate_rows_id ON lifecycle_gate_rows (id) USING BTREE");
    rt.exec("INSERT INTO lifecycle_gate_rows (id,status) VALUES ('row-other','complete')");
    rt.exec("INSERT INTO lifecycle_gate_rows (id,status) VALUES ('row-target','running')");
    rt.exec("SET CONFIG runtime.result_cache.enabled = true");
    rt.flush().expect("");
    rt.graceful_shutdown(false).expect("");
    drop(rt);
    let rt = open_cold(&opts);
    let queryable = |r: &RedDBRuntime| {
        crate::runtime::query_exec::runtime_indexes_queryable(T, r.index_store_ref())
    };
    assert!(rt
        .index_store_ref()
        .list_indices(T)
        .iter()
        .any(|i| i.name == IDX));
    assert!(queryable(&rt));
    assert_eq!(rt.rows(Q).len(), 1);
    let before_c = rt.result_cache_metrics();
    assert_eq!(rt.rows(Q).len(), 1);
    assert_eq!(rt.result_cache_metrics().0, before_c.0 + 1);
    let epoch = rt.ddl_epoch();
    rt.close_runtime_index_collection_gate(T);
    assert!(rt.ddl_epoch() > epoch && !queryable(&rt));
    let before_fb = rt.result_cache_metrics();
    assert_eq!(rt.rows(Q).len(), 1);
    let after_fb = rt.result_cache_metrics();
    assert_eq!((after_fb.0, after_fb.1), (before_fb.0, before_fb.1 + 1));
    assert_eq!(rows_p(&rt, Q_P, &[Value::text(TGT)]).len(), 1);
    assert_eq!(rt.rows(RNG).len(), 1);
    let rt = Arc::new(rt);
    let start = Arc::new(std::sync::Barrier::new(7));
    let (tx, rx) = std::sync::mpsc::channel();
    let workers: Vec<_> = [
        ("literal", Work::Query(Q)),
        ("range", Work::Query(RNG)),
        ("parameterized", Work::Param),
        ("update", Work::Update),
        ("stale", Work::Close),
        ("building", Work::Close),
    ]
    .into_iter()
    .map(|(name, work)| {
        let (rt, start, tx) = (Arc::clone(&rt), Arc::clone(&start), tx.clone());
        std::thread::spawn(move || {
            start.wait();
            let res = match work {
                Work::Query(s) => rt
                    .execute_query(s)
                    .map(|v| v.result.records.len())
                    .map_err(|e| e.to_string()),
                Work::Param => rt
                    .execute_query_with_params(Q_P, &[Value::text(TGT)])
                    .map(|v| v.result.records.len())
                    .map_err(|e| e.to_string()),
                Work::Update => rt
                    .execute_query_with_params(U_P, &[Value::text(TGT)])
                    .map(|v| usize::try_from(v.affected_rows).expect(""))
                    .map_err(|e| e.to_string()),
                Work::Close => {
                    rt.close_runtime_index_collection_gate(T);
                    Ok(1)
                }
            };
            tx.send((name, res)).expect("");
        })
    })
    .collect();
    drop(tx);
    start.wait();
    for _ in 0..6 {
        let (op, res) = rx.recv_timeout(Duration::from_secs(10)).expect("");
        assert_eq!(res.unwrap_or_else(|e| panic!("{op}: {e}")), 1);
    }
    for w in workers {
        w.join().expect("");
    }
    assert!(!queryable(&rt));
    let upd = rows_p(&rt, Q_P, &[Value::text(TGT)]);
    assert_eq!(upd.len(), 1);
    assert_eq!(upd[0].get("status"), Some(&Value::text("failed")));
    rt.rebuild_runtime_indexes_for_table(T).expect("");
    rt.refresh_runtime_index_queryability();
    assert!(queryable(&rt));
    one_eq(&rt, Q, "status", Value::text("failed"));
    rt.graceful_shutdown(false).expect("");
}

#[test]
fn unique_indexes_survive_process_death_during_private_rebuild() {
    const CHILD_PATH: &str = "REDDB_UNIQUE_REBUILD_CRASH_PATH";
    const CHILD_HOOK: &str = "REDDB_TEST_EXIT_DURING_UNIQUE_INDEX_REBUILD";
    let open = |path: std::path::PathBuf| {
        open_warm(
            &RedDBOptions::persistent(path)
                .with_bounded_disk_residency(false)
                .with_memory_budget(128 * 1024 * 1024),
        )
    };
    if let Some(path) = std::env::var_os(CHILD_PATH) {
        let rt = open(path.into());
        stop_bg(&rt);
        assert_eq!(
            rt.index_store_ref()
                .list_indices("unique_rebuild_rows")
                .len(),
            2
        );
        std::env::set_var(CHILD_HOOK, "unique_rebuild_rows");
        rt.rebuild_runtime_indexes_for_table("unique_rebuild_rows")
            .expect("");
        panic!("unique rebuild crash hook was not reached");
    }
    let dir = tempfile::tempdir().expect("");
    let path = dir.path().join("unique-rebuild.rdb");
    {
        let rt = open(path.clone());
        rt.exec("CREATE TABLE unique_rebuild_rows (id INTEGER, email TEXT, payload TEXT)");
        rt.exec("CREATE UNIQUE INDEX unique_rebuild_id ON unique_rebuild_rows (id) USING HASH");
        rt.exec(
            "CREATE UNIQUE INDEX unique_rebuild_email ON unique_rebuild_rows (email) USING BTREE",
        );
        rt.exec("INSERT INTO unique_rebuild_rows (id,email,payload) VALUES (1,'alpha','one'),(2,'beta','two'),(3,'gamma','three')");
        rt.checkpoint().expect("");
    }
    let out = child_test(
        "unique_indexes_survive_process_death_during_private_rebuild",
        CHILD_PATH,
        &path,
        &[],
    );
    assert_eq!(out.status.code(), Some(215));
    for (phase, rows_before, new_id, new_email) in [
        ("recovery", 3, 4, "delta"),
        ("second reopen", 4, 5, "epsilon"),
    ] {
        let rt = open(path.clone());
        one_eq(
            &rt,
            "SELECT payload FROM unique_rebuild_rows WHERE id = 2",
            "payload",
            Value::text("two"),
        );
        one_eq(
            &rt,
            "SELECT payload FROM unique_rebuild_rows WHERE email = 'gamma'",
            "payload",
            Value::text("three"),
        );
        if phase == "second reopen" {
            one_eq(
                &rt,
                "SELECT payload FROM unique_rebuild_rows WHERE email = 'delta'",
                "payload",
                Value::text("after-recovery"),
            );
        }
        unique_err(&rt, &format!("INSERT INTO unique_rebuild_rows (id,email,payload) VALUES (2,'{new_email}-id-probe','duplicate-id')"));
        unique_err(&rt, &format!("INSERT INTO unique_rebuild_rows (id,email,payload) VALUES ({},'beta','duplicate-email')", new_id + 100));
        cnt(&rt, "unique_rebuild_rows", rows_before);
        rt.exec(&format!("INSERT INTO unique_rebuild_rows (id,email,payload) VALUES ({new_id},'{new_email}','after-recovery')"));
        cnt(&rt, "unique_rebuild_rows", rows_before + 1);
        rt.rebuild_runtime_indexes_for_table("unique_rebuild_rows")
            .expect("");
        rt.checkpoint().expect("");
    }
}

#[test]
fn disk_full_wal_recovers_committed_rows_and_indexes_before_accepting_retry() {
    use crate::api::DurabilityMode;
    const CHILD_PATH: &str = "REDDB_DISK_FULL_PATH";
    const CHILD_MODE: &str = "REDDB_DISK_FULL_MODE";
    const CHILD_BYTES: &str = "REDDB_DISK_FULL_BYTES";
    const CHILD_BATCH: &str = "REDDB_DISK_FULL_BATCH";
    const CHILD_BOUNDED: &str = "REDDB_DISK_FULL_BOUNDED";
    const CHILD_KILLED: &str = "REDDB_DISK_FULL_KILLED";
    let open = |path: std::path::PathBuf, mode, bounded| {
        let opts = cold_opts(path, 64).with_durability_mode(mode);
        let rt = if bounded {
            open_cold(&opts)
        } else {
            open_warm(&opts)
        };
        stop_bg(&rt);
        rt
    };
    let assert_rows = |rt: &RedDBRuntime, retried: bool| {
        for pred in [
            "id = 1",
            "org_id >= 'org-a' AND org_id < 'org-b'",
            "payload = 'committed'",
        ] {
            one_eq(
                rt,
                &format!("SELECT id,payload FROM disk_full_rows WHERE {pred}"),
                "payload",
                Value::text("committed"),
            );
        }
        for pred in ["id = 2", "org_id >= 'org-b'"] {
            let rows = rt.rows(&format!(
                "SELECT id,payload FROM disk_full_rows WHERE {pred}"
            ));
            assert_eq!(rows.len(), usize::from(retried));
            if retried {
                assert_eq!(rows[0].get("payload"), Some(&Value::text("retry")));
            }
        }
        assert!(rt
            .rows("SELECT payload FROM disk_full_rows WHERE id = 3")
            .is_empty());
        assert_eq!(
            rt.rows("SELECT id FROM disk_full_rows").len(),
            if retried { 2 } else { 1 }
        );
    };
    if let Some(path) = std::env::var_os(CHILD_PATH) {
        let mode = if std::env::var(CHILD_MODE).expect("") == "strict" {
            DurabilityMode::Strict
        } else {
            DurabilityMode::WalDurableGrouped
        };
        let rt = open(
            path.into(),
            mode,
            std::env::var(CHILD_BOUNDED).expect("") == "true",
        );
        rt.exec("BEGIN");
        rt.exec("UPDATE disk_full_rows SET payload = 'committed' WHERE id = 1");
        rt.exec("COMMIT");
        rt.db()
            .store()
            .test_fail_wal_flush_after(std::env::var(CHILD_BYTES).expect("").parse().expect(""));
        let sql = if std::env::var(CHILD_BATCH).expect("") == "true" {
            "INSERT INTO disk_full_rows (id,org_id,payload) VALUES (2,'org-b','retry'),(3,'org-c','rejected')"
        } else {
            "INSERT INTO disk_full_rows (id,org_id,payload) VALUES (2,'org-b','retry')"
        };
        err_has(&rt, sql, "disk full");
        assert_rows(&rt, false);
        err(&rt, sql);
        assert!(rt.checkpoint().is_err());
        assert_rows(&rt, false);
        if std::env::var(CHILD_KILLED).expect("") == "true" {
            std::process::abort();
        }
        drop(rt);
        std::process::exit(197);
    }
    for (mode_name, mode) in [
        ("strict", DurabilityMode::Strict),
        ("grouped", DurabilityMode::WalDurableGrouped),
    ] {
        for (bytes, batch, killed, bounded) in [false, true].into_iter().flat_map(|bd| {
            [
                (0, false, false),
                (17, false, false),
                (0, true, false),
                (17, true, false),
                (17, false, true),
                (50, true, true),
            ]
            .map(|(b, ba, k)| (b, ba, k, bd))
        }) {
            let dir = tempfile::tempdir().expect("");
            let path = dir.path().join("disk-full.rdb");
            {
                let rt = open(path.clone(), mode, bounded);
                rt.exec("SET CONFIG runtime.mvcc.autovacuum.enabled = false");
                rt.exec("CREATE TABLE disk_full_rows (id INT, org_id TEXT, payload TEXT)");
                rt.exec("CREATE UNIQUE INDEX disk_full_id ON disk_full_rows (id) USING HASH");
                rt.exec("CREATE INDEX disk_full_org ON disk_full_rows (org_id) USING BTREE");
                rt.exec(
                    "INSERT INTO disk_full_rows (id,org_id,payload) VALUES (1,'org-a','original')",
                );
                rt.checkpoint().expect("");
            }
            let (b_s, ba_s, bo_s, k_s) = (
                bytes.to_string(),
                batch.to_string(),
                bounded.to_string(),
                killed.to_string(),
            );
            let out = child_test(
                "disk_full_wal_recovers_committed_rows_and_indexes_before_accepting_retry",
                CHILD_PATH,
                &path,
                &[
                    (CHILD_MODE, mode_name),
                    (CHILD_BYTES, &b_s),
                    (CHILD_BATCH, &ba_s),
                    (CHILD_BOUNDED, &bo_s),
                    (CHILD_KILLED, &k_s),
                ],
            );
            assert!(
                matches!(out.status.code(), Some(197) if !killed)
                    || (!matches!(out.status.code(), Some(0 | 101 | 197)) && killed)
            );
            {
                let rt = open(path.clone(), mode, bounded);
                assert_rows(&rt, false);
                rt.exec(
                    "INSERT INTO disk_full_rows (id,org_id,payload) VALUES (2,'org-b','retry')",
                );
                assert_rows(&rt, true);
                rt.checkpoint().expect("");
                if bounded {
                    clean_idx(&rt, "disk_full_rows");
                }
            }
            assert_rows(&open(path, mode, bounded), true);
        }
    }
}

#[test]
fn disk_full_checkpoint_recovers_pages_catalog_and_indexes() {
    const CHILD_PATH: &str = "REDDB_CHECKPOINT_FULL_PATH";
    const CHILD_TARGET: &str = "REDDB_CHECKPOINT_FULL_TARGET";
    const CHILD_PREFIX: &str = "REDDB_CHECKPOINT_FULL_PREFIX";
    let open = |path: std::path::PathBuf| {
        let rt = open_cold(&cold_opts(path, 64));
        stop_bg(&rt);
        rt
    };
    let assert_rows = |rt: &RedDBRuntime| {
        one_eq(
            rt,
            "SELECT payload FROM checkpoint_full_rows WHERE id = 1",
            "payload",
            Value::text("committed"),
        );
        let by_org = rt.execute_query(
            "SELECT id FROM checkpoint_full_rows WHERE org_id >= 'org-a' AND org_id < 'org-d'",
        );
        if std::env::var(CHILD_TARGET).as_deref() == Ok("seal") {
            assert!(by_org
                .expect_err("must not read through a failed proof seal")
                .to_string()
                .contains("proof mutation failed"));
            return;
        }
        assert_eq!(by_org.expect("").result.records.len(), 3);
        assert!(rt
            .rows("SELECT id FROM checkpoint_full_rows WHERE id = 4")
            .is_empty());
        assert_eq!(rt.rows("SELECT id FROM checkpoint_full_rows").len(), 3);
    };
    if let Some(path) = std::env::var_os(CHILD_PATH) {
        let rt = open(path.into());
        rt.exec("BEGIN");
        rt.exec("UPDATE checkpoint_full_rows SET payload = 'committed' WHERE id = 1");
        rt.exec("INSERT INTO checkpoint_full_rows (id,org_id,payload) VALUES (3,'org-c','new')");
        rt.exec("COMMIT");
        let prefix = std::env::var(CHILD_PREFIX).expect("");
        let faults = rt.db().store().pager().expect("").faults.clone();
        match std::env::var(CHILD_TARGET).expect("").as_str() {
            "catalog" => std::env::set_var("REDDB_TEST_CATALOG_HOME_IO_PREFIX", &prefix),
            "page" => {
                let leaf = rt
                    .db()
                    .store()
                    .get_collection("checkpoint_full_rows")
                    .expect("")
                    .backing_root_page()
                    .expect("");
                faults.fail_next_write(
                    Some(u64::from(leaf) * PAGE_SIZE as u64),
                    prefix.parse().expect(""),
                );
            }
            "seal" => faults.fail_next_write(None, prefix.parse().expect("")),
            t => panic!("unknown checkpoint target {t}"),
        }
        assert!(rt
            .checkpoint()
            .expect_err("disk full")
            .to_string()
            .contains("injected pager disk full"));
        std::env::remove_var("REDDB_TEST_CATALOG_HOME_IO_PREFIX");
        assert!(rt
            .checkpoint()
            .expect_err("fenced")
            .to_string()
            .contains("reopen"));
        err_has(
            &rt,
            "INSERT INTO checkpoint_full_rows (id,org_id,payload) VALUES (4,'org-d','rejected')",
            "reopen",
        );
        assert_rows(&rt);
        drop(rt);
        std::process::exit(198);
    }
    for target in ["page", "catalog", "seal"] {
        for prefix in [0, 17] {
            let dir = tempfile::tempdir().expect("");
            let path = dir.path().join("checkpoint-full.rdb");
            {
                let rt = open(path.clone());
                rt.exec("SET CONFIG runtime.mvcc.autovacuum.enabled = false");
                rt.exec("CREATE TABLE checkpoint_full_rows (id INT, org_id TEXT, payload TEXT)");
                rt.exec("CREATE UNIQUE INDEX checkpoint_full_id ON checkpoint_full_rows (id) USING HASH");
                rt.exec(
                    "CREATE INDEX checkpoint_full_org ON checkpoint_full_rows (org_id) USING BTREE",
                );
                rt.exec("INSERT INTO checkpoint_full_rows (id,org_id,payload) VALUES (1,'org-a','original'),(2,'org-b','keep')");
                rt.checkpoint().expect("");
            }
            let p_s = prefix.to_string();
            let out = child_test(
                "disk_full_checkpoint_recovers_pages_catalog_and_indexes",
                CHILD_PATH,
                &path,
                &[(CHILD_TARGET, target), (CHILD_PREFIX, &p_s)],
            );
            assert_eq!(out.status.code(), Some(198));
            {
                let rt = open(path.clone());
                assert_rows(&rt);
                rt.checkpoint().expect("");
                clean_idx(&rt, "checkpoint_full_rows");
            }
            assert_rows(&open(path));
        }
    }
}

#[test]
fn a_torn_home_write_of_a_rewritten_page_is_undone_by_recovery() {
    const CHILD_PATH: &str = "REDDB_TORN_REWRITE_PATH";
    const CHILD_PAGE: &str = "REDDB_TORN_REWRITE_PAGE";
    let open = |path: std::path::PathBuf| {
        let rt = open_cold(&cold_opts(path, 64));
        stop_bg(&rt);
        rt
    };
    let payloads = |rt: &RedDBRuntime| -> Vec<String> {
        let found = (1..=3)
            .map(|id| {
                let rows = rt.rows(&format!("SELECT payload FROM torn_rows WHERE id = {id}"));
                assert_eq!(rows.len(), 1);
                rows[0].get("payload").expect("").display_string()
            })
            .collect();
        assert_eq!(rt.rows("SELECT id FROM torn_rows").len(), 3);
        found
    };
    if let Some(path) = std::env::var_os(CHILD_PATH) {
        let rt = open(path.into());
        rt.exec("UPDATE torn_rows SET payload = 'second' WHERE id = 1");
        rt.exec("INSERT INTO torn_rows (id,payload) VALUES (3,'third')");
        let page: u64 = std::env::var(CHILD_PAGE).expect("").parse().expect("");
        rt.db()
            .store()
            .pager()
            .expect("")
            .faults
            .fail_next_write(Some(page * PAGE_SIZE as u64), 17);
        assert!(rt
            .checkpoint()
            .expect_err("torn")
            .to_string()
            .contains("injected pager disk full"));
        drop(rt);
        std::process::exit(197);
    }
    let dir = tempfile::tempdir().expect("");
    let path = dir.path().join("torn-rewrite.rdb");
    let page = {
        let rt = open(path.clone());
        rt.exec("SET CONFIG runtime.mvcc.autovacuum.enabled = false");
        rt.exec("CREATE TABLE torn_rows (id INT, payload TEXT)");
        rt.exec("CREATE UNIQUE INDEX torn_rows_id ON torn_rows (id) USING HASH");
        rt.exec("INSERT INTO torn_rows (id,payload) VALUES (1,'first'),(2,'keep')");
        rt.checkpoint().expect("");
        rt.db()
            .store()
            .get_collection("torn_rows")
            .expect("")
            .backing_root_page()
            .expect("")
    };
    let page_s = page.to_string();
    let out = child_test(
        "a_torn_home_write_of_a_rewritten_page_is_undone_by_recovery",
        CHILD_PATH,
        &path,
        &[(CHILD_PAGE, &page_s)],
    );
    assert_eq!(out.status.code(), Some(197));
    {
        use std::io::{Read, Seek, SeekFrom};
        let mut file = std::fs::File::open(&path).expect("");
        let mut image = [0_u8; PAGE_SIZE];
        file.seek(SeekFrom::Start(u64::from(page) * PAGE_SIZE as u64))
            .expect("");
        file.read_exact(&mut image).expect("");
        assert!(crate::storage::engine::Page::from_bytes(image)
            .verify_checksum()
            .is_err());
    }
    {
        let rt = open(path.clone());
        assert_eq!(payloads(&rt), ["'second'", "'keep'", "'third'"]);
        rt.checkpoint().expect("");
        clean_idx(&rt, "torn_rows");
    }
    assert_eq!(payloads(&open(path)), ["'second'", "'keep'", "'third'"]);
}

#[test]
fn repeated_cold_boot_reuses_published_index_pages() {
    let dir = tempfile::tempdir().expect("");
    let path = dir.path().join("cold-growth.rdb");
    let opts = cold_opts(path.clone(), 64);
    let seed = open_warm(&opts);
    seed.exec("CREATE TABLE cold_growth_rows (id INTEGER, email TEXT)");
    seed.exec("CREATE UNIQUE INDEX cold_growth_email ON cold_growth_rows (email) USING HASH");
    for id in 0..512 {
        seed.exec_params(
            "INSERT INTO cold_growth_rows (id, email) VALUES ($1, $2)",
            &[
                Value::Integer(id),
                Value::text(format!("cold-growth-{id:04}@example.test")),
            ],
        );
    }
    seed.flush().expect("");
    drop(seed);
    let (mut warmed_pages, mut warmed_bytes) = (0, 0);
    for boot in 0..8 {
        let rt = open_cold(&opts);
        cnt(&rt, "cold_growth_rows", 512);
        rt.flush().expect("");
        let pages = rt.db().store().pager().expect("").page_count().expect("");
        let bytes = std::fs::metadata(&path).expect("").len();
        if boot == 2 {
            warmed_pages = pages;
            warmed_bytes = bytes;
        } else if boot > 2 {
            assert!(pages <= warmed_pages + 32);
            assert!(bytes <= warmed_bytes + 32 * PAGE_SIZE as u64);
        }
    }
}

#[test]
fn cold_hash_indexes_do_not_retain_a_posting_map_on_reopen() {
    let (_dir, opts) = temp_opts("hash.rdb", 64);
    let seed = open_warm(&opts);
    seed.exec("CREATE TABLE paged_hash_rows (id INTEGER, email TEXT)");
    seed.exec("CREATE UNIQUE INDEX paged_email ON paged_hash_rows (email) USING HASH");
    for id in 1..=128 {
        seed.exec_params(
            "INSERT INTO paged_hash_rows (id, email) VALUES ($1, $2)",
            &[
                Value::Integer(id),
                Value::text(format!("{id}-{}", "x".repeat(256))),
            ],
        );
    }
    seed.flush().expect("");
    drop(seed);
    for _ in 0..2 {
        let rt = open_cold(&opts);
        let bytes = rt.index_store_ref().hash.memory_bytes();
        eprintln!("cold HASH metadata bytes: {bytes}");
        assert!(bytes < 8192);
        let r = rows_p(
            &rt,
            "SELECT id FROM paged_hash_rows WHERE email = $1",
            &[Value::text(format!("128-{}", "x".repeat(256)))],
        );
        assert_eq!(r.len(), 1);
        assert_eq!(r[0].get("id"), Some(&Value::Integer(128)));
        rt.flush().expect("");
    }
}

#[test]
fn cold_secondary_index_history_and_null_keys_survive_reopen() {
    for method in ["HASH", "BTREE"] {
        let (_dir, opts) = temp_opts("history.rdb", 64);
        let seed = open_warm(&opts);
        seed.exec("CREATE TABLE cold_index_history (id INTEGER, tenant_id INTEGER, email TEXT)");
        seed.exec("CREATE INDEX reused_index ON cold_index_history (tenant_id) USING HASH");
        seed.exec("DROP INDEX reused_index ON cold_index_history");
        seed.exec("INSERT INTO cold_index_history (id, tenant_id, email) VALUES (1, 10, 'one')");
        seed.exec("INSERT INTO cold_index_history (id, tenant_id, email) VALUES (2, 20, 'one')");
        seed.exec("INSERT INTO cold_index_history (id, tenant_id, email) VALUES (3, 10, NULL)");
        seed.exec("INSERT INTO cold_index_history (id, tenant_id, email) VALUES (4, 10, NULL)");
        seed.exec(&format!("CREATE UNIQUE INDEX reused_index ON cold_index_history (tenant_id, email) USING {method}"));
        seed.flush().expect("");
        drop(seed);
        let cold = open_cold(&opts);
        let reg = cold.index_store_ref().list_indices("cold_index_history");
        let idx = reg.iter().find(|i| i.name == "reused_index").expect("");
        assert_eq!(idx.columns, ["tenant_id", "email"]);
        assert!(idx.unique);
        err(
            &cold,
            "INSERT INTO cold_index_history (id, tenant_id, email) VALUES (5, 10, 'one')",
        );
        cold.exec("INSERT INTO cold_index_history (id, tenant_id, email) VALUES (6, 10, NULL)");
        cold.exec("INSERT INTO cold_index_history (id, tenant_id, email) VALUES (7, 30, 'one')");
        cold.exec("BEGIN");
        cold.exec("UPDATE cold_index_history SET email = 'pending' WHERE id = 7");
        cold.exec("ROLLBACK");
        cold.exec("UPDATE cold_index_history SET email = 'changed' WHERE id = 1");
        cold.exec("DELETE FROM cold_index_history WHERE id = 2");
        cold.exec("INSERT INTO cold_index_history (id, tenant_id, email) VALUES (8, 20, 'one')");
        cold.exec("INSERT INTO cold_index_history (id, tenant_id, email) VALUES (9, 10, 'one')");
        cold.flush().expect("");
        drop(cold);
        let reopened = open_cold(&opts);
        for (t, e) in [(10, "one"), (20, "one"), (30, "one"), (10, "changed")] {
            unique_err(&reopened, &format!("INSERT INTO cold_index_history (id, tenant_id, email) VALUES (100, {t}, '{e}')"));
        }
        cnt(&reopened, "cold_index_history", 7);
    }
}

#[test]
fn cold_index_backfill_failure_preserves_complete_indexes_and_is_retryable() {
    for method in ["HASH", "BTREE", "BITMAP"] {
        let (_dir, rt) = runtime();
        rt.exec("CREATE TABLE cold_index_retry (id INTEGER, score INTEGER)");
        rt.exec("INSERT INTO cold_index_retry (id, score) VALUES (1, 10)");
        rt.exec("INSERT INTO cold_index_retry (id, score) VALUES (2, 20)");
        rt.exec(&format!(
            "CREATE INDEX retry_index ON cold_index_retry (score) USING {method}"
        ));
        rt.flush().expect("");
        let src = install_failing(
            &rt,
            "cold_index_retry",
            false,
            1024 * 1024,
            2,
            true,
            "injected index backfill failure",
        );
        let before = rt.index_store_ref().memory_bytes();
        assert!(rt
            .rebuild_runtime_indexes_for_table("cold_index_retry")
            .expect_err("2nd pass")
            .to_string()
            .contains("injected index backfill failure"));
        assert_eq!(rt.index_store_ref().memory_bytes(), before);
        assert!(rt
            .index_store_ref()
            .list_indices("cold_index_retry")
            .iter()
            .any(|i| i.name == "retry_index"));
        rt.rebuild_runtime_indexes_for_table("cold_index_retry")
            .expect("");
        one_eq(
            &rt,
            "SELECT id FROM cold_index_retry WHERE score = 20",
            "id",
            Value::Integer(2),
        );
        rt.refresh_memory_accounting();
        let avail = rt
            .memory_accounting()
            .budget()
            .resolved_bytes
            .saturating_sub(rt.memory_accounting().total_used_bytes());
        let guard = rt
            .admit_non_evictable_growth(
                MemoryPool::IndexMemory,
                "test index workspace denial",
                avail.saturating_sub(1024),
            )
            .expect("");
        let before = rt.index_store_ref().memory_bytes();
        let opened = src.count.load(AtomicOrd::SeqCst);
        assert!(rt
            .rebuild_runtime_indexes_for_table("cold_index_retry")
            .expect_err("budget")
            .to_string()
            .contains("memory budget"));
        assert_eq!(src.count.load(AtomicOrd::SeqCst), opened);
        assert_eq!(rt.index_store_ref().memory_bytes(), before);
        drop(guard);
        rt.rebuild_runtime_indexes_for_table("cold_index_retry")
            .expect("");
    }
}

fn insert_unrelated_overlay(rt: &RedDBRuntime, col: &str) {
    let mut ent = UnifiedEntity::table_row(EntityId::new(0), col, 0, vec![]);
    ent.data = EntityData::Row(RowData::with_names(
        vec![
            Value::text("unrelated-overlay"),
            Value::text("x".repeat(32 * 1024)),
        ],
        vec!["key".into(), "value".into()],
    ));
    rt.db().store().insert_auto(col, ent).expect("");
}

#[test]
fn cold_indexed_config_history_skips_unrelated_base_and_dirty_payloads() {
    let (_dir, rt) = runtime();
    rt.exec(&format!(
        "PUT CONFIG settings unrelated = '{}'",
        "x".repeat(32 * 1024)
    ));
    rt.exec("PUT CONFIG settings wanted = 'first'");
    rt.exec("ROTATE CONFIG settings wanted = 'second'");
    let expected = observe(&rt, "HISTORY CONFIG settings wanted");
    assert_eq!(expected.len(), 2);
    persist_cold(&rt, "settings", 8192);
    insert_unrelated_overlay(&rt, "settings");
    assert_eq!(observe(&rt, "HISTORY CONFIG settings wanted"), expected);
    rt.exec("PUT CONFIG settings wanted = 'third'");
    assert_eq!(observe(&rt, "HISTORY CONFIG settings wanted").len(), 3);
    rt.invalidate_result_cache();
    err(&rt, "GET CONFIG settings unrelated");
}

#[test]
fn cold_indexed_store_config_reads_and_replaces_only_the_target_key() {
    let (_dir, rt) = runtime();
    let store = rt.db().store();
    cfg_cold(
        &rt,
        &[(
            "fixture",
            json!({"unrelated": "x".repeat(32 * 1024), "wanted": "first"}),
        )],
        4096,
    );
    insert_unrelated_overlay(&rt, "red.config");
    assert_eq!(
        store.try_get_config("fixture.wanted").expect(""),
        Some(Value::text("first"))
    );
    assert_eq!(store.try_get_config("fixture.absent").expect(""), None);
    store
        .try_set_config_tree("fixture.wanted", &json!("second"))
        .expect("");
    assert_eq!(
        store.try_get_config("fixture.wanted").expect(""),
        Some(Value::text("second"))
    );
    assert!(store.try_get_config("fixture.unrelated").is_err());
}

#[test]
fn cold_indexed_vault_history_retains_metadata_and_tenant_scope() {
    let (_dir, rt) = runtime();
    vault_auth(&rt, false);
    let alphabet = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut state = 0x1234_5678_u32;
    let large: String = (0..32 * 1024)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            alphabet[(state & 63) as usize] as char
        })
        .collect();
    rt.exec("CREATE VAULT secrets WITH OWN MASTER KEY");
    rt.exec(&format!("VAULT PUT secrets.unrelated = '{large}'"));
    rt.exec("VAULT PUT secrets.wanted = 'first' TAGS [scope:prod]");
    rt.exec("ROTATE VAULT secrets.wanted = 'second' TAGS [scope:prod]");
    rt.exec("WITHIN TENANT 'another' VAULT PUT secrets.wanted = 'tenant-only'");
    let qs = [
        "VAULT HISTORY secrets.wanted",
        "VAULT GET secrets.wanted",
        "VAULT REVEAL secrets.wanted",
        "WITHIN TENANT 'another' VAULT HISTORY secrets.wanted",
    ];
    let exp = observe_all(&rt, &qs);
    assert_eq!((exp[0].len(), exp[3].len()), (2, 1));
    persist_cold(&rt, "secrets", 4096);
    insert_unrelated_overlay(&rt, "secrets");
    let mgr = rt.db().store().get_collection("secrets").expect("");
    assert!(mgr
        .try_paged_key_physical_cursor("unrelated")
        .expect("")
        .expect("")
        .next()
        .expect("")
        .is_err());
    rt.invalidate_result_cache();
    err(&rt, "VAULT REVEAL secrets.unrelated");
    check_all(&rt, &qs, &exp);
    rt.exec("ROTATE VAULT secrets.wanted = 'third' TAGS [scope:prod]");
    assert_eq!(observe(&rt, "VAULT HISTORY secrets.wanted").len(), 3);
    rt.invalidate_result_cache();
    assert!(mgr.has_backing());
    err(&rt, "VAULT REVEAL secrets.unrelated");
}

#[test]
fn cold_vault_compressed_plaintext_must_fit_the_read_allowance() {
    let (_dir, rt) = runtime();
    vault_auth(&rt, false);
    rt.exec("CREATE VAULT packed WITH OWN MASTER KEY");
    rt.exec(&format!(
        "VAULT PUT packed.large = '{}'",
        "x".repeat(32 * 1024)
    ));
    let exp = observe(&rt, "VAULT REVEAL packed.large");
    assert_eq!(
        exp[0].get("value"),
        Some(&Value::text("x".repeat(32 * 1024)))
    );
    persist_cold(&rt, "packed", 4096);
    let mgr = rt.db().store().get_collection("packed").expect("");
    let rec = mgr
        .try_paged_key_physical_cursor("large")
        .expect("")
        .expect("")
        .next()
        .expect("")
        .expect("");
    assert!(
        matches!(rec.0.data.as_row().and_then(|r| r.get_field("value")), Some(Value::Secret(b)) if b.len() < 512)
    );
    rt.invalidate_result_cache();
    err_has(&rt, "VAULT REVEAL packed.large", "read memory limit");
    install_backing(&rt, "packed", true, 128 * 1024);
    assert_eq!(observe(&rt, "VAULT REVEAL packed.large"), exp);
}

#[test]
fn cold_config_reads_preserve_history_tombstones_and_failures() {
    let (_dir, rt) = runtime();
    rt.exec("PUT CONFIG cold_settings theme = 'dark'");
    rt.exec("PUT CONFIG cold_settings theme = 'light'");
    rt.exec("ROTATE CONFIG cold_settings theme = 'blue'");
    rt.exec("PUT CONFIG cold_settings removed = 'old'");
    rt.exec("DELETE CONFIG cold_settings removed");
    let qs = [
        "GET CONFIG cold_settings theme",
        "HISTORY CONFIG cold_settings theme",
        "LIST CONFIG cold_settings",
        "LIST CONFIG cold_settings PREFIX 'th'",
        "LIST CONFIG cold_settings PREFIX 'absent'",
        "GET CONFIG cold_settings removed",
    ];
    let exp = observe_all(&rt, &qs);
    assert_eq!(exp[1].len(), 3);
    persist_plain(&rt, "cold_settings", 128 * 1024);
    check_all(&rt, &qs, &exp);
    install_backing(&rt, "cold_settings", false, 1);
    err_all(&rt, &qs);
    err(&rt, "PUT CONFIG cold_settings theme = 'lost-history'");
    assert_eq!(col_len(&rt, "cold_settings"), 5);
}

#[test]
fn cold_vault_reads_preserve_encrypted_history_and_export() {
    let (_dir, rt) = runtime();
    vault_auth(&rt, false);
    rt.exec("CREATE VAULT cold_secrets WITH OWN MASTER KEY");
    rt.exec("VAULT PUT cold_secrets.api_key = 'synthetic-first' TAGS [scope:prod]");
    rt.exec("ROTATE VAULT cold_secrets.api_key = 'synthetic-second' TAGS [scope:prod]");
    rt.exec("VAULT PUT cold_secrets.removed = 'synthetic-removed'");
    rt.exec("VAULT DELETE cold_secrets.removed");
    let qs = [
        "VAULT GET cold_secrets.api_key",
        "VAULT HISTORY cold_secrets.api_key",
        "LIST VAULT cold_secrets",
        "LIST VAULT cold_secrets PREFIX 'api'",
        "VAULT REVEAL cold_secrets.api_key",
    ];
    let exp = observe_all(&rt, &qs);
    assert_eq!(exp[1].len(), 2);
    let enc = rt
        .export_vault_collection_records("cold_secrets")
        .expect("");
    assert_eq!(enc.len(), 4);
    persist_plain(&rt, "cold_secrets", 128 * 1024);
    check_all(&rt, &qs, &exp);
    assert_eq!(
        rt.export_vault_collection_records("cold_secrets")
            .expect(""),
        enc
    );
    install_backing(&rt, "cold_secrets", false, 1);
    err_all(&rt, &qs);
    assert!(rt.export_vault_collection_records("cold_secrets").is_err());
    err(&rt, "VAULT PUT cold_secrets.api_key = 'lost-history'");
    assert_eq!(col_len(&rt, "cold_secrets"), 4);
}

#[test]
fn cold_store_config_reads_and_idempotent_boot_reseed() {
    let (_dir, rt) = runtime();
    let store = rt.db().store();
    let k = "system.bootstrap.completed";
    let marker = json!(true);
    assert_eq!(store.set_config_tree(k, &marker), 1);
    assert_eq!(store.get_config(k), Some(Value::Boolean(true)));
    persist_plain(&rt, "red.config", 128 * 1024);
    assert_eq!(store.get_config(k), Some(Value::Boolean(true)));
    let count = col_len(&rt, "red.config");
    assert_eq!(store.set_config_tree(k, &marker), 1);
    assert_eq!(col_len(&rt, "red.config"), count);
    install_backing(&rt, "red.config", false, 1);
    assert!(store.try_get_config(k).is_err());
    assert!(store.try_set_config_tree(k, &marker).is_err());
    assert_eq!(col_len(&rt, "red.config"), count);
}

#[test]
fn cold_vcs_settings_keep_listing_opt_out_and_idempotent_reenable() {
    let (_dir, rt) = runtime();
    for c in ["first_history", "second_history"] {
        rt.vcs_set_versioned(c, true).expect("");
    }
    let col = crate::application::vcs_collections::SETTINGS;
    persist_plain(&rt, col, 128 * 1024);
    assert_eq!(
        rt.vcs_list_versioned().expect(""),
        vec!["first_history", "second_history"]
    );
    rt.vcs_set_versioned("first_history", false).expect("");
    assert!(!rt.vcs_is_versioned("first_history").expect(""));
    rt.vcs_set_versioned("first_history", true).expect("");
    rt.vcs_set_versioned("first_history", true).expect("");
    assert_eq!(col_len(&rt, col), 2);
    persist_plain(&rt, col, 1);
    assert!(rt.vcs_list_versioned().is_err());
    assert!(rt.vcs_set_versioned("first_history", false).is_err());
    assert_eq!(col_len(&rt, col), 2);
}

#[test]
fn cold_counter_mutations_keep_ttl_and_tags() {
    let (_dir, rt) = runtime();
    rt.exec("KV PUT cold_counters.item = 1 EXPIRE 10m TAGS [scope:prod]");
    persist_plain(&rt, "cold_counters", 128 * 1024);
    rt.exec("KV INCR cold_counters.item BY 1");
    assert_eq!(
        rt.rows("KV CAS cold_counters.item EXPECT 2 SET 3")[0].get("ok"),
        Some(&Value::Boolean(true))
    );
    let id = match rt.rows("KV GET cold_counters.item")[0].get("rid") {
        Some(Value::UnsignedInteger(id)) => EntityId::new(*id),
        other => panic!("{other:?}"),
    };
    let mgr = rt.db().store().get_collection("cold_counters").expect("");
    let meta = mgr.try_get_metadata(id, 128 * 1024).expect("").expect("");
    assert_eq!(
        meta.get("_ttl_ms"),
        Some(&crate::storage::MetadataValue::Int(600_000))
    );
    assert_eq!(
        rt.inner.kv_tag_index.tags_for_key("cold_counters", "item"),
        vec!["scope:prod"]
    );
    persist_plain(&rt, "cold_counters", 1);
    let ops = crate::runtime::impl_kv::KvAtomicOps::new(&rt);
    assert!(ops.try_tags_for_key("cold_counters", "item").is_err());
    assert_eq!(ops.invalidate_tags("cold_counters", &[]).expect(""), 0);
    assert!(ops
        .invalidate_tags("cold_counters", &["scope:prod".into()])
        .is_err());
}

#[test]
fn cold_signed_write_registry_preserves_allowed_signers() {
    let (_dir, rt) = runtime();
    let store = rt.db().store();
    rt.exec("CREATE TABLE signed_events (id INTEGER)");
    signed_writes_kind::install(&store, "signed_events", &[[7; 32]], "fixture");
    assert_eq!(
        signed_writes_kind::registry(&store, "signed_events").allowed_len(),
        1
    );
    persist_plain(&rt, "red.config", 128 * 1024);
    assert_eq!(
        signed_writes_kind::registry(&store, "signed_events").allowed_len(),
        1
    );
}

#[test]
fn cold_unreadable_signature_policy_blocks_an_unsigned_insert() {
    let (_dir, rt) = runtime();
    let store = rt.db().store();
    rt.exec("CREATE TABLE signed_events (id INTEGER)");
    signed_writes_kind::install(&store, "signed_events", &[[7; 32]], "fixture");
    err(&rt, "INSERT INTO signed_events (id) VALUES (1)");
    persist_plain(&rt, "red.config", 1);
    err_has(
        &rt,
        "INSERT INTO signed_events (id) VALUES (2)",
        "read memory limit",
    );
    assert!(signed_writes_kind::try_is_signed(&store, "signed_events").is_err());
    assert!(signed_writes_kind::try_registry(&store, "signed_events").is_err());
    assert!(signed_writes_kind::is_signed(&store, "signed_events"));
    assert_eq!(col_len(&rt, "signed_events"), 0);
}

#[test]
fn cold_vault_listing_keeps_own_pending_version_over_newer_committed_versions() {
    use crate::runtime::execution_context::{
        clear_current_connection_id, set_current_connection_id,
    };
    struct Scope;
    impl Drop for Scope {
        fn drop(&mut self) {
            clear_current_connection_id();
        }
    }
    let _scope = Scope;
    let (_dir, rt) = runtime();
    vault_auth(&rt, false);
    rt.exec("CREATE VAULT shadow WITH OWN MASTER KEY");
    rt.exec("VAULT PUT shadow.token = 'initial'");
    persist_cold(&rt, "shadow", 128 * 1024);
    set_current_connection_id(6001);
    rt.exec("BEGIN ISOLATION LEVEL READ COMMITTED");
    rt.exec("ROTATE VAULT shadow.token = 'pending'");
    set_current_connection_id(6002);
    rt.exec("ROTATE VAULT shadow.token = 'committed'");
    rt.exec("ROTATE VAULT shadow.token = 'committed-newer'");
    set_current_connection_id(6001);
    assert_eq!(
        field0(&rt, "VAULT REVEAL shadow.token VERSION 3", "value"),
        Some(Value::text("committed-newer"))
    );
    assert_eq!(
        field0(&rt, "LIST VAULT shadow PREFIX 'tok'", "version"),
        Some(Value::Integer(2))
    );
    assert_eq!(
        field0(&rt, "VAULT REVEAL shadow.token", "value"),
        Some(Value::text("pending"))
    );
    rt.exec("ROLLBACK");
    assert_eq!(
        field0(&rt, "LIST VAULT shadow", "version"),
        Some(Value::Integer(3))
    );
}

#[test]
fn cold_integrity_tombstones_filter_persisted_rows() {
    let (_dir, rt) = runtime();
    rt.exec("CREATE TABLE cold_ingest (value INT)");
    rt.exec("INSERT INTO cold_ingest (value) VALUES (1), (2), (3)");
    let hidden = record_rid(&rt.rows("SELECT * FROM cold_ingest ORDER BY value")[1]).expect("");
    let ranges = vec![TombstoneRange::new("cold_ingest", hidden, hidden)];
    cfg_cold(
        &rt,
        &[(TOMBSTONE_KEY, JsonValue::String(serialize_ranges(&ranges)))],
        128 * 1024,
    );
    rt.inner
        .integrity_tombstones_state
        .store(0, AtomicOrd::Relaxed);
    rt.invalidate_result_cache();
    let vis = rt.rows("SELECT * FROM cold_ingest ORDER BY value");
    assert_eq!(vis.len(), 2);
    assert_eq!(
        (vis[0].get("value"), vis[1].get("value")),
        (Some(&Value::Integer(1)), Some(&Value::Integer(3)))
    );
}

#[test]
fn cold_integrity_read_failure_is_not_cached_as_an_empty_list() {
    let (_dir, rt) = runtime();
    rt.exec("CREATE TABLE cold_ingest (value INT)");
    rt.exec("INSERT INTO cold_ingest (value) VALUES (1)");
    cfg_cold(&rt, &[(TOMBSTONE_KEY, JsonValue::String("[]".into()))], 1);
    rt.inner
        .integrity_tombstones_state
        .store(0, AtomicOrd::Relaxed);
    for _ in 0..2 {
        rt.invalidate_result_cache();
        err(&rt, "SELECT * FROM cold_ingest");
        assert_eq!(
            rt.inner.integrity_tombstones_state.load(AtomicOrd::Relaxed),
            0
        );
    }
    install_backing(&rt, "red.config", true, 128 * 1024);
    rt.invalidate_result_cache();
    assert_eq!(rt.rows("SELECT * FROM cold_ingest").len(), 1);
}

#[test]
fn cold_integrity_malformed_persisted_list_refuses_reads() {
    for bad in [
        JsonValue::String("not JSON".into()),
        JsonValue::String("[{\"table\":\"cold_ingest\",\"lo\":10}]".into()),
        JsonValue::Bool(false),
    ] {
        let (_dir, rt) = runtime();
        rt.exec("CREATE TABLE cold_ingest (value INT)");
        cfg_cold(&rt, &[(TOMBSTONE_KEY, bad)], 128 * 1024);
        rt.inner
            .integrity_tombstones_state
            .store(0, AtomicOrd::Relaxed);
        err(&rt, "SELECT * FROM cold_ingest");
    }
}

#[test]
fn cold_integrity_persist_failure_is_reported_and_keeps_local_quarantine() {
    let (_dir, rt) = runtime();
    rt.exec("CREATE TABLE cold_ingest (value INT)");
    rt.exec("INSERT INTO cold_ingest (value) VALUES (1)");
    let id = record_rid(&rt.rows("SELECT * FROM cold_ingest")[0]).expect("");
    cfg_cold(&rt, &[(TOMBSTONE_KEY, JsonValue::String("[]".into()))], 1);
    assert!(rt
        .record_integrity_tombstone("cold_ingest", id, id)
        .is_err());
    rt.invalidate_result_cache();
    assert!(rt.rows("SELECT * FROM cold_ingest").is_empty());
    assert_eq!(
        rt.integrity_tombstone_ranges().expect(""),
        vec![TombstoneRange::new("cold_ingest", id, id)]
    );
}

#[test]
fn cold_stream_config_keeps_persisted_limits_and_integrity_mode() {
    let (_dir, rt) = runtime();
    cfg_cold(
        &rt,
        &[
            ("stream.snapshot.ttl_ms", json!(1234)),
            ("stream.chunk.max_rows", json!(7)),
            ("stream.max_global", json!(3)),
            ("stream.max_per_principal", json!(2)),
            ("stream.integrity.default_verify", json!("sha256")),
        ],
        128 * 1024,
    );
    let cfg = StreamConfig::load(&rt).expect("");
    assert_eq!(cfg.default_verify, VerifyMode::Sha256);
    assert_eq!(
        (
            cfg.snapshot_ttl_ms,
            cfg.chunk_max_rows,
            cfg.max_global_streams,
            cfg.max_per_principal_streams
        ),
        (1234, 7, 3, 2)
    );
    let lease = open_stream(cfg, 0, false, &SystemClock).expect("");
    rt.db()
        .store()
        .try_set_config_tree("stream.chunk.max_rows", &JsonValue::Integer(1))
        .expect("");
    assert_eq!(lease.config.chunk_max_rows, 7);
    assert_eq!(StreamConfig::load(&rt).expect("").chunk_max_rows, 1);
}

#[test]
fn cold_stream_config_read_failure_remains_retryable() {
    let (_dir, rt) = runtime();
    cfg_cold(
        &rt,
        &[(
            "stream.integrity.default_verify",
            JsonValue::String("sha256".into()),
        )],
        1,
    );
    assert!(StreamConfig::load(&rt).is_err());
    install_backing(&rt, "red.config", true, 128 * 1024);
    assert_eq!(
        StreamConfig::load(&rt).expect("").default_verify,
        VerifyMode::Sha256
    );
}

#[test]
fn cold_stream_config_rejects_invalid_limits_and_verification_modes() {
    for (k, v) in [
        ("stream.max_global", JsonValue::Bool(true)),
        ("stream.chunk.max_rows", JsonValue::Integer(-1)),
        (
            "stream.snapshot.ttl_ms",
            JsonValue::String("not-a-number".into()),
        ),
        (
            "stream.integrity.default_verify",
            JsonValue::String("unknown".into()),
        ),
        ("stream.integrity.default_verify", JsonValue::Bool(false)),
    ] {
        let (_dir, rt) = runtime();
        cfg_cold(&rt, &[(k, v)], 128 * 1024);
        assert!(StreamConfig::load(&rt)
            .expect_err("no fallback")
            .to_string()
            .contains(k));
    }
}

#[tokio::test]
async fn cold_stream_config_redwire_refuses_before_open_ack() {
    use crate::wire::redwire::output_stream::{parse_open_stream, run_output_stream, FrameTx};
    let (_dir, rt) = runtime();
    cfg_cold(
        &rt,
        &[(
            "stream.integrity.default_verify",
            JsonValue::String("sha256".into()),
        )],
        1,
    );
    let (send, mut recv) = tokio::sync::mpsc::channel(8);
    let (_cancel, cancel) = tokio::sync::oneshot::channel();
    let rt = Arc::new(rt);
    run_output_stream(
        Arc::clone(&rt),
        37,
        11,
        parse_open_stream(br#"{"sql":"SELECT 1"}"#).expect(""),
        false,
        cancel,
        FrameTx::new(send, rt),
        crate::application::OperationContext::read_only("fixture"),
        crate::auth::Role::Read,
    )
    .await;
    let bytes = recv.recv().await.expect("");
    let (frame, consumed) = reddb_wire::redwire::decode_frame(&bytes).expect("");
    assert_eq!(
        (consumed, frame.kind, frame.correlation_id, frame.stream_id),
        (
            bytes.len(),
            reddb_wire::redwire::MessageKind::StreamError,
            37,
            11
        )
    );
    assert!(String::from_utf8_lossy(&frame.payload).contains("stream_config_unavailable"));
    assert!(recv.recv().await.is_none());
}

fn chain_rt(insert_first: bool) -> (tempfile::TempDir, RedDBRuntime) {
    let (dir, rt) = runtime();
    rt.exec("CREATE COLLECTION cold_chain KIND blockchain");
    if insert_first {
        rt.exec("INSERT INTO cold_chain (actor) VALUES ('first')");
    }
    (dir, rt)
}

#[test]
fn cold_chain_tip_does_not_disappear_with_persisted_rows() {
    let (_dir, rt) = chain_rt(true);
    let exp = rt.chain_tip_for_collection("cold_chain").expect("");
    persist_cold(&rt, "cold_chain", 128 * 1024);
    rt.inner.chain_tip_cache.lock().clear();
    assert_eq!(rt.chain_tip_for_collection("cold_chain"), Some(exp));
}

#[test]
fn cold_chain_verification_cannot_verify_an_empty_resident_subset() {
    let (_dir, rt) = chain_rt(true);
    let exp = rt.verify_chain_for_collection("cold_chain").expect("");
    assert_eq!(exp.checked, 2);
    persist_cold(&rt, "cold_chain", 128 * 1024);
    assert_eq!(rt.verify_chain_for_collection("cold_chain"), Some(exp));
}

#[test]
fn cold_chain_broken_integrity_flag_must_keep_blocking_appends() {
    let (_dir, rt) = chain_rt(false);
    persist_integrity_flag(&rt.db().store(), "cold_chain", true);
    rt.inner.chain_integrity_broken.lock().clear();
    persist_cold(&rt, "red.config", 128 * 1024);
    err_has(
        &rt,
        "INSERT INTO cold_chain (actor) VALUES ('must-remain-blocked')",
        "ChainIntegrityBroken",
    );
}

fn install_chain_native_rows(rt: &RedDBRuntime, mut transform: impl FnMut(&mut UnifiedEntity)) {
    let store = rt.db().store();
    let mgr = store.get_collection("cold_chain").expect("");
    let data = Arc::new(BTree::new(Arc::clone(store.pager().expect(""))));
    mgr.try_for_each_entity(usize::MAX, |e| {
        let mut e = e.clone();
        transform(&mut e);
        let bytes = reddb_engine::storage::metadata_codec::serialize_entity_record(
            &e,
            None,
            store.format_version(),
        );
        data.insert(&e.id.raw().to_be_bytes(), &bytes).expect("");
        true
    })
    .expect("");
    let root = data.root_page_id();
    mgr.install_backing(
        Arc::new(PagedCollection::new(data)),
        root,
        store.format_version(),
        128 * 1024,
        mgr.count() as u64,
    );
    rt.inner.chain_tip_cache.lock().clear();
}

#[test]
fn cold_chain_positional_rows_preserve_nullable_payload_hashes() {
    let (_dir, rt) = chain_rt(false);
    rt.exec("INSERT INTO cold_chain (actor, note) VALUES ('first', NULL), ('second', 'present')");
    let exp = rt
        .try_verify_chain_for_collection("cold_chain")
        .expect("")
        .expect("");
    assert!(exp.ok && exp.checked == 3);
    let tip = rt.try_chain_tip_for_collection("cold_chain").expect("");
    install_chain_native_rows(&rt, |e| {
        let EntityData::Row(row) = &mut e.data else {
            panic!()
        };
        let (names, values): (Vec<_>, Vec<_>) = row
            .iter_fields()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .unzip();
        *row = RowData {
            columns: values,
            named: None,
            schema: Some(Arc::new(names)),
        };
    });
    assert_eq!(
        rt.try_chain_tip_for_collection("cold_chain").expect(""),
        tip
    );
    assert_eq!(
        rt.try_verify_chain_for_collection("cold_chain").expect(""),
        Some(exp)
    );
}

#[test]
fn cold_chain_failed_reads_leave_tip_and_integrity_caches_retryable() {
    let (_dir, rt) = chain_rt(false);
    let store = rt.db().store();
    persist_cold(&rt, "cold_chain", 1);
    rt.inner.chain_tip_cache.lock().clear();
    assert!(rt.try_chain_tip_for_collection("cold_chain").is_err());
    assert!(rt.try_verify_chain_for_collection("cold_chain").is_err());
    assert!(!rt.inner.chain_tip_cache.lock().contains_key("cold_chain"));
    install_backing(&rt, "cold_chain", true, 128 * 1024);
    assert!(rt
        .try_chain_tip_for_collection("cold_chain")
        .expect("")
        .is_some());
    try_persist_integrity_flag(&store, "cold_chain", true).expect("");
    rt.inner
        .chain_integrity_broken
        .lock()
        .insert("cold_chain".into(), true);
    persist_cold(&rt, "red.config", 1);
    assert!(rt.try_clear_chain_integrity_flag("cold_chain").is_err());
    assert_eq!(
        rt.inner.chain_integrity_broken.lock().get("cold_chain"),
        Some(&true)
    );
    install_backing(&rt, "red.config", true, 128 * 1024);
    assert_eq!(
        try_is_integrity_broken_persisted(&store, "cold_chain").expect(""),
        Some(true)
    );
}

#[test]
fn cold_chain_malformed_blocks_are_errors_instead_of_skipped_rows() {
    for field in ["hash", "prev_hash", "block_height", "timestamp"] {
        let (_dir, rt) = chain_rt(false);
        install_chain_native_rows(&rt, |e| {
            let EntityData::Row(row) = &mut e.data else {
                panic!()
            };
            let mut fields: HashMap<String, Value> = row
                .iter_fields()
                .map(|(k, v)| (k.to_string(), v.clone()))
                .collect();
            fields.remove(field);
            *row = RowData {
                named: Some(Box::new(fields)),
                ..Default::default()
            };
        });
        assert!(rt.try_verify_chain_for_collection("cold_chain").is_err());
    }
}

#[test]
fn cold_chain_verification_obeys_work_budget_and_recovers_after_cancellation() {
    let (_dir, rt) = chain_rt(true);
    persist_cold(&rt, "cold_chain", 128 * 1024);
    let scope = crate::runtime::function_budget::Scope::enter(1, 60_000).expect("");
    assert!(rt
        .try_verify_chain_for_collection("cold_chain")
        .expect_err("budget")
        .to_string()
        .contains("work_max"));
    drop(scope);
    let out = rt
        .try_verify_chain_for_collection("cold_chain")
        .expect("")
        .expect("");
    assert!(out.ok && out.checked == 2);
}

fn expr_rt(extra_vals: Option<&str>) -> (tempfile::TempDir, RedDBRuntime) {
    let (dir, rt) = runtime();
    rt.exec("CREATE TABLE expression_probe (id INTEGER)");
    rt.exec("INSERT INTO expression_probe (id) VALUES (1)");
    rt.exec("SET CONFIG fixture.flag = 'ready'");
    if let Some(vals) = extra_vals {
        rt.exec(&format!("INSERT INTO expression_probe (id) VALUES {vals}"));
    }
    (dir, rt)
}

fn expression_probe_ids(rt: &RedDBRuntime) -> Vec<Value> {
    let mut ids: Vec<_> = observe(rt, "SELECT id FROM expression_probe")
        .into_iter()
        .map(|r| r.get("id").cloned().expect(""))
        .collect();
    ids.sort_by_key(|v| match v {
        Value::Integer(id) => *id,
        other => panic!("expected integer candidate id, got {other:?}"),
    });
    ids
}

fn verify_expr_fail_retry(extra_vals: Option<&str>, queries: &[&str]) {
    let (_dir, rt) = expr_rt(extra_vals);
    let exp = observe_all(&rt, queries);
    persist_cold(&rt, "red.config", 1);
    assert!(rt.db().store().try_get_config("fixture.flag").is_err());
    err_all(&rt, queries);
    install_backing(&rt, "red.config", true, 4096);
    check_all(&rt, queries, &exp);
}

#[test]
fn cold_config_expressions_retain_the_published_value() {
    let (_dir, rt) = expr_rt(None);
    let q = "SELECT CONFIG('fixture.flag', 'fallback') AS v FROM expression_probe";
    let exp = observe(&rt, q);
    assert_eq!(exp.len(), 1);
    assert!(exp[0]
        .get("v")
        .is_some_and(|v| !v.is_null() && v != &Value::text("fallback")));
    persist_cold(&rt, "red.config", 4096);
    assert_eq!(observe(&rt, q), exp);
}

#[test]
fn unreadable_config_expressions_return_errors_instead_of_defaults() {
    let (_dir, rt) = expr_rt(None);
    let q = "SELECT CONFIG('fixture.flag', 'fallback') AS v FROM expression_probe";
    rt.exec(q);
    persist_cold(&rt, "red.config", 1);
    rt.invalidate_result_cache();
    assert!(rt.db().store().try_get_config("fixture.flag").is_err());
    err(&rt, q);
}

#[test]
fn cold_config_expressions_preserve_aliases_nested_calls_and_predicates() {
    let (_dir, rt) = expr_rt(None);
    let qs = [
        "SELECT $config.fixture.flag AS v FROM expression_probe",
        "SELECT CONFIG(fixture.flag, 'fallback') AS v FROM expression_probe",
        "SELECT KV('red.config', 'fixture.flag', 'fallback') AS v FROM expression_probe",
        "SELECT LENGTH(CONFIG('fixture.flag')) AS v FROM expression_probe",
        "SELECT CASE WHEN CONFIG('fixture.flag') = 'ready' THEN 7 ELSE 8 END AS v FROM expression_probe",
        "SELECT id FROM expression_probe WHERE CONFIG('fixture.flag') = 'ready'",
    ];
    let exp = observe_all(&rt, &qs);
    assert!(exp.iter().all(|r| r.len() == 1));
    persist_cold(&rt, "red.config", 4096);
    check_all(&rt, &qs, &exp);
}

#[test]
fn unreadable_config_expressions_propagate_nested_and_predicate_errors_and_retry() {
    verify_expr_fail_retry(
        None,
        &[
            "SELECT KV('red.config', 'fixture.flag', 'fallback') AS v FROM expression_probe",
            "SELECT LENGTH(CONFIG('fixture.flag')) AS v FROM expression_probe",
            "SELECT CONFIG('fixture.flag') IS NULL AS v FROM expression_probe",
            "SELECT CASE WHEN CONFIG('fixture.flag') = 'ready' THEN 7 ELSE 8 END AS v FROM expression_probe",
            "SELECT id FROM expression_probe WHERE CONFIG('fixture.flag') = 'ready'",
        ],
    );
}

#[test]
fn denied_config_expressions_do_not_load_an_unreadable_snapshot() {
    let (_dir, rt) = expr_rt(None);
    persist_cold(&rt, "red.config", 1);
    for q in [
        "SELECT CONFIG('red.config.private') AS v FROM expression_probe",
        "SELECT KV('red.config', 'red.config.private') AS v FROM expression_probe",
    ] {
        let r = observe(&rt, q);
        assert_eq!(r.len(), 1);
        assert_eq!(r[0].get("v"), Some(&Value::Null));
    }
}

#[test]
fn unreadable_vault_expressions_propagate_errors_and_remain_retryable() {
    let (_dir, rt) = runtime();
    vault_auth(&rt, true);
    rt.exec("CREATE VAULT expression_secrets");
    rt.exec("VAULT PUT expression_secrets.token = 'synthetic-value'");
    rt.exec("CREATE TABLE expression_probe (id INTEGER)");
    rt.exec("INSERT INTO expression_probe (id) VALUES (1)");
    let qs = [
        "SELECT $secrets.expression_secrets.token AS v FROM expression_probe",
        "SELECT LENGTH($secrets.expression_secrets.token) AS v FROM expression_probe",
        "SELECT id FROM expression_probe WHERE $secrets.expression_secrets.token = 'synthetic-value'",
    ];
    persist_cold(&rt, "expression_secrets", 1);
    err_all(&rt, &qs);
    install_backing(&rt, "expression_secrets", true, 8192);
    for q in qs {
        let rows = observe(&rt, q);
        assert_eq!(rows.len(), 1);
        if let Some(v) = rows[0].get("v") {
            assert!(matches!(v, Value::Secret(_)) && v.display_string() == "***");
        } else {
            assert_eq!(rows[0].get("id"), Some(&Value::Integer(1)));
        }
    }
}

#[test]
fn unreadable_config_update_expressions_do_not_publish_fallback_values() {
    for (q, exp) in [
        ("UPDATE expression_probe SET id = id + LENGTH(CONFIG('fixture.flag', 'fallback')) ORDER BY id LIMIT 2", [6, 7]),
        ("UPDATE expression_probe SET id = CASE WHEN id = 1 THEN 11 ELSE LENGTH(CONFIG('fixture.flag', 'fallback')) END ORDER BY id LIMIT 2", [5, 11]),
        ("UPDATE expression_probe SET id += LENGTH(CONFIG('fixture.flag', 'fallback')) ORDER BY id LIMIT 2", [6, 7]),
    ] {
        let (_dir, rt) = expr_rt(Some("(2)"));
        persist_cold(&rt, "red.config", 1);
        rt.invalidate_result_cache();
        assert!(rt.db().store().try_get_config("fixture.flag").is_err());
        err(&rt, q);
        assert_eq!(expression_probe_ids(&rt), [1, 2].map(Value::Integer));
        install_backing(&rt, "red.config", true, 4096);
        rt.exec(q);
        assert_eq!(expression_probe_ids(&rt), exp.map(Value::Integer));
    }
}

#[test]
fn unreadable_config_ordering_expressions_propagate_errors_and_retry() {
    verify_expr_fail_retry(
        Some("(2), (3), (4), (5)"),
        &[
            "SELECT id FROM expression_probe ORDER BY CONFIG('fixture.flag'), id",
            "SELECT id FROM expression_probe ORDER BY LENGTH(CONFIG('fixture.flag', 'fallback')) + id LIMIT 1",
            "SELECT id FROM expression_probe ORDER BY LENGTH(CONFIG('fixture.flag')) + id LIMIT 1 OFFSET 1",
            "SELECT id FROM expression_probe ORDER BY CASE WHEN id > 3 THEN CONFIG('fixture.flag') ELSE '0' END, id",
            "SELECT id, COUNT(*) AS n FROM expression_probe GROUP BY id ORDER BY CONFIG('fixture.flag'), id",
        ],
    );
}

#[test]
fn unreadable_config_window_expressions_propagate_errors_and_retry() {
    verify_expr_fail_retry(
        Some("(2), (3), (4), (5)"),
        &[
            "SELECT id, ROW_NUMBER() OVER (ORDER BY CONFIG('fixture.flag'), id) AS n FROM expression_probe ORDER BY id",
            "SELECT id, ROW_NUMBER() OVER (PARTITION BY CONFIG('fixture.flag') ORDER BY id) AS n FROM expression_probe ORDER BY id",
            "SELECT id, LAG(id, 1, LENGTH(CONFIG('fixture.flag', 'fallback'))) OVER (ORDER BY id) AS previous FROM expression_probe ORDER BY id",
            "SELECT id, SUM(LENGTH(CONFIG('fixture.flag'))) OVER (ORDER BY id) AS total FROM expression_probe ORDER BY id",
        ],
    );
}

#[test]
fn unreadable_config_blocks_materialization_even_with_unvisited_expression_branches() {
    let (_dir, rt) = expr_rt(Some("(2), (3)"));
    let qs = [
        "SELECT id FROM expression_probe ORDER BY CASE WHEN id > 0 THEN id ELSE LENGTH(CONFIG('fixture.flag')) END",
        "SELECT id, ROW_NUMBER() OVER (ORDER BY CASE WHEN id > 0 THEN id ELSE LENGTH(CONFIG('fixture.flag')) END) AS n FROM expression_probe ORDER BY id",
        "SELECT id, SUM(CASE WHEN id > 0 THEN id ELSE LENGTH(CONFIG('fixture.flag')) END) OVER (ORDER BY id) AS total FROM expression_probe ORDER BY id",
    ];
    let exp = observe_all(&rt, &qs);
    rt.exec("SET CONFIG stream.executor.max_materialized_rows = 1000");
    persist_cold(&rt, "red.config", 1);
    assert!(rt.db().store().try_get_config("fixture.flag").is_err());
    let mut lazy = observe(&rt, "SELECT CASE WHEN id > 0 THEN id ELSE LENGTH(CONFIG('fixture.flag')) END AS id FROM expression_probe");
    lazy.sort_by_key(|r| match &r["id"] {
        Value::Integer(id) => *id,
        other => panic!("{other:?}"),
    });
    assert_eq!(
        lazy.iter().map(|r| r["id"].clone()).collect::<Vec<_>>(),
        expression_probe_ids(&rt)
    );
    for q in qs {
        rt.invalidate_result_cache();
        err_has(&rt, q, "read memory limit");
    }
    install_backing(&rt, "red.config", true, 4096);
    check_all(&rt, &qs, &exp);
}

#[test]
fn unreadable_config_dml_predicates_fail_before_publication_and_retry() {
    for index in [None, Some("HASH"), Some("BTREE")] {
        for (stmt, pred, exp) in [
            (
                "UPDATE expression_probe SET id = id + 10",
                "id = 2 AND CONFIG('fixture.flag') = 'ready'",
                vec![1, 3, 12],
            ),
            (
                "DELETE FROM expression_probe",
                "id = 2 AND CONFIG('fixture.flag') = 'ready'",
                vec![1, 3],
            ),
            (
                "UPDATE expression_probe SET id = id + 10",
                "id >= 1 AND (rid = {first} OR CONFIG('fixture.flag') = 'ready')",
                vec![11, 12, 13],
            ),
            (
                "DELETE FROM expression_probe",
                "id >= 1 AND (rid = {first} OR CONFIG('fixture.flag') = 'ready')",
                vec![],
            ),
        ] {
            let (_dir, rt) = expr_rt(Some("(2), (3)"));
            if let Some(k) = index {
                rt.exec(&format!(
                    "CREATE INDEX expression_id ON expression_probe (id) USING {k}"
                ));
            }
            let eligible = Filter::Compare {
                field: FieldRef::TableColumn {
                    table: String::new(),
                    column: "id".into(),
                },
                op: CompareOp::Ge,
                value: Value::Integer(1),
            };
            let cands = DmlTargetScan::new(&rt, "expression_probe", Some(&eligible), None)
                .find_target_ids()
                .expect("");
            assert_eq!(cands.len(), 3);
            let q = format!(
                "{stmt} WHERE {}",
                pred.replace("{first}", &cands[0].raw().to_string())
            );
            persist_cold(&rt, "red.config", 1);
            assert!(rt.db().store().try_get_config("fixture.flag").is_err());
            rt.invalidate_result_cache();
            err(&rt, &q);
            assert_eq!(expression_probe_ids(&rt), [1, 2, 3].map(Value::Integer));
            install_backing(&rt, "red.config", true, 4096);
            rt.exec(&q);
            assert_eq!(
                expression_probe_ids(&rt),
                exp.into_iter().map(Value::Integer).collect::<Vec<_>>()
            );
        }
    }
}

#[test]
fn dml_identity_candidates_recheck_the_entire_predicate() {
    for stmt in [
        "UPDATE expression_probe SET id = 99",
        "DELETE FROM expression_probe",
    ] {
        let (_dir, rt) = expr_rt(None);
        let rid = field0(&rt, "SELECT rid FROM expression_probe", "rid")
            .expect("")
            .display_string();
        aff(&rt, &format!("{stmt} WHERE rid = {rid} AND id = 999"), 0);
        assert_eq!(
            field0(&rt, "SELECT id FROM expression_probe", "id"),
            Some(Value::Integer(1))
        );
        persist_cold(&rt, "red.config", 1);
        let q = format!("{stmt} WHERE rid = {rid} AND CONFIG('fixture.flag') = 'ready'");
        err(&rt, &q);
        assert_eq!(
            field0(&rt, "SELECT id FROM expression_probe", "id"),
            Some(Value::Integer(1))
        );
        install_backing(&rt, "red.config", true, 4096);
        aff(&rt, &q, 1);
        let rem = observe(&rt, "SELECT id FROM expression_probe");
        if stmt.starts_with("UPDATE") {
            assert_eq!(rem[0].get("id"), Some(&Value::Integer(99)));
        } else {
            assert!(rem.is_empty());
        }
    }
}

#[test]
fn unreadable_config_dml_predicates_preserve_lazy_branches_and_limit() {
    let (_dir, rt) = expr_rt(Some("(2), (3)"));
    persist_cold(&rt, "red.config", 1);
    aff(
        &rt,
        "UPDATE expression_probe SET id = 99 WHERE id < 0 AND CONFIG('fixture.flag') = 'ready'",
        0,
    );
    aff(
        &rt,
        "DELETE FROM expression_probe WHERE id < 0 AND CONFIG('fixture.flag') = 'ready'",
        0,
    );
    let cands = DmlTargetScan::new(&rt, "expression_probe", None, Some(1))
        .find_target_ids()
        .expect("");
    let first = rt.db().store().get("expression_probe", cands[0]).expect("");
    let prev = first
        .data
        .as_row()
        .expect("")
        .get_field("id")
        .cloned()
        .expect("");
    aff(&rt, &format!("UPDATE expression_probe SET id = 11 WHERE rid = {} OR CONFIG('fixture.flag') = 'ready' LIMIT 1", first.logical_id().raw()), 1);
    let mut exp: Vec<_> = (1..=3).map(Value::Integer).filter(|v| v != &prev).collect();
    exp.push(Value::Integer(11));
    assert_eq!(expression_probe_ids(&rt), exp);
}

fn cold_dml_fixture(index: Option<&str>) -> (tempfile::TempDir, RedDBRuntime) {
    let (dir, rt) = runtime();
    rt.exec("CREATE TABLE cold_dml_probe (id INTEGER, score INTEGER)");
    rt.exec("INSERT INTO cold_dml_probe (id, score) VALUES (1, 10), (2, 20), (3, 30)");
    if let Some(k) = index {
        rt.exec(&format!(
            "CREATE INDEX cold_dml_id ON cold_dml_probe (id) USING {k}"
        ));
    }
    (dir, rt)
}

fn cold_dml_ready(index: Option<&str>) -> (tempfile::TempDir, RedDBRuntime) {
    let (dir, rt) = cold_dml_fixture(index);
    persist_cold(&rt, DML_T, 4096);
    (dir, rt)
}

#[test]
fn cold_dml_delete_event_snapshots_follow_actual_ids_and_keep_admission() {
    let (_dir, rt) = cold_dml_fixture(None);
    let target = rt
        .db()
        .store()
        .get_collection(DML_T)
        .expect("")
        .query_all(|e| e.data.as_row().and_then(|r| r.get_field("id")) == Some(&Value::Integer(2)))
        [0]
    .id;
    persist_cold(&rt, DML_T, 4096);
    let topo = rt.index_store_ref().collection_topology_lock(DML_T);
    let del = rt
        .delete_entities_batch(
            DML_T,
            &[EntityId::new(u64::MAX - 1), target],
            topo.read(),
            None,
            true,
            false,
        )
        .expect("");
    assert_eq!(
        (
            del.affected,
            del.changes.len(),
            del.changes[0].0,
            del.pre_images.len()
        ),
        (1, 1, target, 1)
    );
    let before = del
        .pre_images
        .get(&target.raw())
        .map(crate::runtime::mutation::entity_row_json)
        .expect("");
    assert_eq!(
        (
            before.get("id").and_then(crate::json::Value::as_i64),
            before.get("score").and_then(crate::json::Value::as_i64)
        ),
        (Some(2), Some(20))
    );
    check_res(&rt, true);
    drop(del);
    check_res(&rt, false);
}

#[test]
fn cold_dml_deletes_base_rows_and_preserves_transaction_rollback() {
    for index in [None, Some("HASH"), Some("BTREE")] {
        let (_dir, rt) = cold_dml_ready(index);
        aff(&rt, DML_DEL2, 1);
        let rem = || {
            observe(&rt, DML_IDS)
                .into_iter()
                .map(|r| r.get("id").cloned().expect(""))
                .collect::<Vec<_>>()
        };
        assert_eq!(rem(), [Value::Integer(1), Value::Integer(3)]);
        rt.exec("BEGIN");
        aff(&rt, "DELETE FROM cold_dml_probe WHERE id = 1", 1);
        assert_eq!(rem(), [Value::Integer(3)]);
        rt.exec("ROLLBACK");
        assert_eq!(rem(), [Value::Integer(1), Value::Integer(3)]);
        rt.exec("BEGIN");
        aff(&rt, "DELETE FROM cold_dml_probe WHERE id = 3", 1);
        rt.exec("COMMIT");
        assert_eq!(rem(), [Value::Integer(1)]);
    }
}

#[test]
fn cold_dml_delete_late_point_failure_preserves_preimages_and_writer_horizon() {
    for failure_at in 1..=9 {
        let (_dir, rt) = cold_dml_fixture(None);
        let exp = observe(&rt, DML_ALL);
        let ids = DmlTargetScan::new(&rt, DML_T, None, None)
            .find_target_ids()
            .expect("");
        rt.db().store().persist().expect("");
        let src = install_failing(
            &rt,
            DML_T,
            true,
            4096,
            failure_at,
            false,
            "injected delete point failure",
        );
        let topo = rt.index_store_ref().collection_topology_lock(DML_T);
        let e = rt
            .delete_entities_batch(DML_T, &ids, topo.read(), None, false, false)
            .err()
            .expect("");
        assert!(e.to_string().contains("injected delete point failure"));
        no_snaps(&rt);
        src.fail_at.store(0, AtomicOrd::SeqCst);
        assert_eq!(observe(&rt, DML_ALL), exp);
        assert_eq!(
            rt.delete_entities_batch(DML_T, &ids, topo.read(), None, false, false)
                .expect("")
                .affected,
            3
        );
        assert!(observe(&rt, "SELECT id FROM cold_dml_probe").is_empty());
    }
}

#[test]
fn cold_dml_deferred_delete_abort_preserves_indexes_and_releases_admission() {
    for index in [None, Some("HASH"), Some("BTREE")] {
        let (dir, rt) = cold_dml_fixture(index);
        stop_bg(&rt);
        persist_cold(&rt, DML_T, 4096);
        let vis = || {
            observe(&rt, DML_ID2)
                .into_iter()
                .map(|mut r| r.remove("id"))
                .collect::<Vec<_>>()
        };
        let exp = vis();
        let scope = crate::runtime::delete_publication::DeletePublicationScope::begin();
        UnifiedStore::begin_deferred_store_wal_capture();
        aff(&rt, DML_DEL2, 1);
        assert!(rt.snapshot_manager().oldest_active_xid().is_some());
        check_res(&rt, true);
        assert_eq!(vis(), exp);
        let cap = UnifiedStore::take_deferred_store_wal_capture();
        assert!(!cap.is_empty());
        drop(cap);
        drop(scope);
        no_snaps(&rt);
        rt.invalidate_result_cache();
        assert_eq!(vis(), exp);
        check_res(&rt, false);
        for _ in 0..100 {
            fail_wal(&rt);
            let e = rt
                .with_deferred_store_wal_for_dml(true, || rt.execute_query(DML_DEL2))
                .err()
                .expect("");
            assert!(e
                .to_string()
                .contains("injected deferred WAL append failure"));
            assert!(!UnifiedStore::deferred_store_wal_capture_active());
            no_snaps(&rt);
            rt.invalidate_result_cache();
            assert_eq!(vis(), exp);
            check_res(&rt, false);
        }
        let del = rt
            .with_deferred_store_wal_for_dml(true, || {
                let r = rt.execute_query(DML_DEL2)?;
                assert!(rt.snapshot_manager().oldest_active_xid().is_some());
                assert_eq!(vis(), exp);
                Ok(r)
            })
            .expect("");
        assert_eq!(del.affected_rows, 1);
        assert_eq!(rt.snapshot_manager().oldest_active_xid(), None);
        assert!(vis().is_empty());
        rt.checkpoint().expect("");
        drop(rt);
        let reopened = open_warm(&cold_opts(dir.path().join("models.rdb"), 128));
        assert!(observe(&reopened, DML_ID2).is_empty());
        let rem = observe(&reopened, DML_IDS);
        assert_eq!(rem.len(), 2);
        assert_eq!(
            (rem[0].get("id"), rem[1].get("id")),
            (Some(&Value::Integer(1)), Some(&Value::Integer(3)))
        );
    }
}

#[test]
fn cold_dml_deferred_delete_unwind_clears_capture_and_allows_retry() {
    let (_dir, rt) = cold_dml_ready(Some("HASH"));
    let exp = observe(&rt, DML_IDS);
    let fail = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _: RedDBResult<()> = rt.with_deferred_store_wal_for_dml(true, || {
            assert_eq!(rt.execute_query(DML_DEL2)?.affected_rows, 1);
            panic!();
        });
    }));
    assert!(fail.is_err() && !UnifiedStore::deferred_store_wal_capture_active());
    no_snaps(&rt);
    rt.invalidate_result_cache();
    assert_eq!(observe(&rt, DML_IDS), exp);
    let retried = rt
        .with_deferred_store_wal_for_dml(true, || rt.execute_query(DML_DEL2))
        .expect("");
    assert_eq!(retried.affected_rows, 1);
    assert_eq!(observe(&rt, DML_IDS).len(), 2);
}

#[test]
fn cold_dml_candidate_reads_include_base_rows_without_hydration() {
    for index in [None, Some("HASH"), Some("BTREE")] {
        let (_dir, rt) = cold_dml_fixture(index);
        let first = field0(&rt, "SELECT rid FROM cold_dml_probe WHERE id = 1", "rid").expect("");
        let eq_f = |col: &str, value: Value| {
            Some(Filter::Compare {
                field: FieldRef::TableColumn {
                    table: String::new(),
                    column: col.into(),
                },
                op: CompareOp::Eq,
                value,
            })
        };
        let filters = [None, eq_f("id", Value::Integer(2)), eq_f("rid", first)];
        let targets = |f: Option<&Filter>| -> BTreeSet<_> {
            DmlTargetScan::new(&rt, DML_T, f, None)
                .find_target_ids()
                .expect("")
                .into_iter()
                .map(|id| id.raw())
                .collect()
        };
        let exp: Vec<_> = filters.iter().map(|f| targets(f.as_ref())).collect();
        assert_eq!((exp[0].len(), exp[1].len(), exp[2].len()), (3, 1, 1));
        persist_cold(&rt, DML_T, 4096);
        for (f, e) in filters.iter().zip(exp) {
            assert_eq!(targets(f.as_ref()), e);
        }
        assert_eq!(resident(&rt, DML_T), 0);
    }
}

#[test]
fn unreadable_cold_dml_source_returns_an_error_and_preserves_rows() {
    for index in [None, Some("HASH"), Some("BTREE")] {
        for q in [
            "UPDATE cold_dml_probe SET score = score + 1",
            "UPDATE cold_dml_probe SET score = score + 1 WHERE id = 2",
            "DELETE FROM cold_dml_probe",
            DML_DEL2,
        ] {
            let (_dir, rt) = cold_dml_fixture(index);
            let exp = observe(&rt, DML_ALL);
            persist_cold(&rt, DML_T, 1);
            rt.invalidate_result_cache();
            err(&rt, q);
            install_backing(&rt, DML_T, true, 4096);
            assert_eq!(observe(&rt, DML_ALL), exp);
        }
    }
}

#[test]
fn cold_dml_updates_read_base_preimages_and_return_exact_postimages() {
    for index in [None, Some("HASH"), Some("BTREE")] {
        let (_dir, rt) = cold_dml_ready(index);
        let r =
            rt.exec("UPDATE cold_dml_probe SET score = score + 2 WHERE id = 2 RETURNING id, score");
        assert_eq!(
            (
                r.affected_rows,
                r.result.records[0].get("id"),
                r.result.records[0].get("score")
            ),
            (1, Some(&Value::Integer(2)), Some(&Value::Integer(22)))
        );
        let rows = observe(&rt, DML_ALL);
        assert_eq!(rows.len(), 3);
        for (row, exp) in rows.iter().zip([10, 22, 30]) {
            assert_eq!(row.get("score"), Some(&Value::Integer(exp)));
        }
        let ord = rt.exec("UPDATE cold_dml_probe SET score = score + 3 ORDER BY id DESC LIMIT 1 RETURNING id, score");
        assert_eq!(
            (
                ord.affected_rows,
                ord.result.records[0].get("id"),
                ord.result.records[0].get("score")
            ),
            (1, Some(&Value::Integer(3)), Some(&Value::Integer(33)))
        );
        let rep =
            rt.exec("UPDATE cold_dml_probe SET score = score + 1 WHERE id = 2 RETURNING score");
        assert_eq!(
            (rep.affected_rows, rep.result.records[0].get("score")),
            (1, Some(&Value::Integer(23)))
        );
    }
}

#[test]
fn cold_dml_updates_preserve_transaction_and_savepoint_visibility() {
    let (_dir, rt) = cold_dml_ready(None);
    let score = || {
        field0(
            &rt,
            "SELECT score FROM cold_dml_probe WHERE id = 2",
            "score",
        )
        .expect("")
    };
    rt.exec("BEGIN");
    aff(
        &rt,
        "UPDATE cold_dml_probe SET score = score + 1 WHERE id = 2",
        1,
    );
    assert_eq!(score(), Value::Integer(21));
    rt.exec("SAVEPOINT cold_child");
    aff(
        &rt,
        "UPDATE cold_dml_probe SET score = score + 2 WHERE id = 2",
        1,
    );
    assert_eq!(score(), Value::Integer(23));
    rt.exec("ROLLBACK TO SAVEPOINT cold_child");
    assert_eq!(score(), Value::Integer(21));
    rt.exec("ROLLBACK");
    assert_eq!(score(), Value::Integer(20));
    rt.exec("BEGIN");
    aff(&rt, "UPDATE cold_dml_probe SET score = 25 WHERE id = 2", 1);
    assert_eq!(score(), Value::Integer(25));
    rt.exec("ROLLBACK");
    assert_eq!(score(), Value::Integer(20));
    aff(
        &rt,
        "UPDATE cold_dml_probe SET score = score + 2 WHERE id = 2",
        1,
    );
    assert_eq!(score(), Value::Integer(22));
}

#[test]
fn cold_dml_late_io_failure_discards_prepared_updates_and_remains_retryable() {
    let (_dir, rt) = cold_dml_fixture(None);
    rt.exec("SET CONFIG control_events.retention = 'off'");
    let exp = observe(&rt, DML_ALL);
    rt.db().store().persist().expect("");
    let src = install_failing(
        &rt,
        DML_T,
        true,
        4096,
        3,
        false,
        "injected late DML cursor failure",
    );
    let q = "UPDATE cold_dml_probe SET score = score + 1";
    assert_eq!(rt.snapshot_manager().oldest_required_xid(), None);
    for _ in 0..100 {
        rt.invalidate_result_cache();
        let opened = src.count.load(AtomicOrd::SeqCst);
        src.fail_at.store(opened + 2, AtomicOrd::SeqCst);
        err_has(&rt, q, "injected late DML cursor failure");
        assert_eq!(src.count.load(AtomicOrd::SeqCst), opened + 2);
        no_snaps(&rt);
        assert_eq!(resident(&rt, DML_T), 0);
    }
    src.fail_at.store(0, AtomicOrd::SeqCst);
    assert_eq!(observe(&rt, DML_ALL), exp);
    aff(&rt, q, 3);
    for (row, v) in observe(&rt, "SELECT score FROM cold_dml_probe ORDER BY id")
        .iter()
        .zip([11, 21, 31])
    {
        assert_eq!(row.get("score"), Some(&Value::Integer(v)));
    }
}

#[test]
fn cold_dml_delete_row_lock_table_releases_distinct_completed_keys() {
    let table = crate::runtime::RmwLockTable::new();
    for id in 0..10_000 {
        let key = format!("row:{id}");
        let (a, b) = (
            table.lock_for("lock_retention", &key),
            table.lock_for("lock_retention", &key),
        );
        assert!(Arc::ptr_eq(&a, &b));
        drop(a.lock());
        drop(a);
        let c = table.lock_for("lock_retention", &key);
        assert!(Arc::ptr_eq(&b, &c));
        drop((b, c));
    }
    assert_eq!(
        table.shards.iter().map(|s| s.lock().len()).sum::<usize>(),
        0
    );
}

#[test]
fn cold_dml_delete_row_lock_cleanup_preserves_mutual_exclusion() {
    let table = crate::runtime::RmwLockTable::new();
    let value = AtomicUsize::new(0);
    std::thread::scope(|s| {
        for _ in 0..4 {
            s.spawn(|| {
                for _ in 0..500 {
                    let lock = table.lock_for("lock_race", "row:7");
                    let _g = lock.lock();
                    let prev = value.load(AtomicOrd::Relaxed);
                    std::thread::yield_now();
                    value.store(prev + 1, AtomicOrd::Relaxed);
                }
            });
        }
    });
    assert_eq!(value.load(AtomicOrd::Relaxed), 2000);
    assert_eq!(
        table.shards.iter().map(|s| s.lock().len()).sum::<usize>(),
        0
    );
}

#[test]
fn cold_dml_delete_serializes_same_row_until_captured_wal_commits() {
    use std::sync::mpsc;
    const TIMEOUT: Duration = Duration::from_secs(10);
    for index in [None, Some("HASH"), Some("BTREE")] {
        for first_fails in [false, true] {
            let (_dir, rt) = cold_dml_ready(index);
            let rt = Arc::new(rt);
            let spawn_del = |attempt: Option<mpsc::Sender<()>>| {
                let (ready_tx, ready_rx) = mpsc::channel();
                let (rel_tx, rel_rx) = mpsc::channel();
                let r = Arc::clone(&rt);
                let h = std::thread::spawn(move || {
                    let locks = r.locks_before_keys(DML_T);
                    let _g = locks.lock();
                    r.with_deferred_store_wal_for_dml(true, || {
                        if let Some(tx) = attempt {
                            tx.send(()).expect("");
                        }
                        let del = r.execute_query(DML_DEL2)?;
                        ready_tx.send(del.affected_rows).expect("");
                        rel_rx.recv_timeout(TIMEOUT).expect("");
                        Ok(del)
                    })
                });
                (h, ready_rx, rel_tx)
            };
            let (first, first_ready, release_first) = spawn_del(None);
            assert_eq!(first_ready.recv_timeout(TIMEOUT).expect(""), 1);
            let (att_tx, att_rx) = mpsc::channel();
            let (second, second_ready, release_second) = spawn_del(Some(att_tx));
            att_rx.recv_timeout(TIMEOUT).expect("");
            let early = second_ready.recv_timeout(Duration::from_millis(500)).ok();
            let topo = rt.index_store_ref().collection_topology_lock(DML_T);
            let ((ddl_s_tx, ddl_s_rx), (ddl_d_tx, ddl_d_rx)) = (mpsc::channel(), mpsc::channel());
            let ddl = std::thread::spawn(move || {
                ddl_s_tx.send(()).expect("");
                let g = topo.try_write_for(Duration::from_secs(2));
                let ok = g.is_some();
                drop(g);
                ddl_d_tx.send(ok).expect("");
            });
            ddl_s_rx.recv_timeout(TIMEOUT).expect("");
            let early_ddl = ddl_d_rx.recv_timeout(Duration::from_millis(100)).ok();
            if first_fails {
                fail_wal(&rt);
            }
            release_first.send(()).expect("");
            let first_res = first.join().expect("");
            let second_prep =
                early.unwrap_or_else(|| second_ready.recv_timeout(TIMEOUT).expect(""));
            let vis_after_first = observe(&rt, DML_ID2);
            release_second.send(()).expect("");
            let second_res = second.join().expect("").expect("");
            let ddl_ok = early_ddl.unwrap_or_else(|| ddl_d_rx.recv_timeout(TIMEOUT).expect(""));
            ddl.join().expect("");
            assert!(early.is_none() && ddl_ok);
            let exp_second = u64::from(first_fails);
            if first_fails {
                assert!(first_res
                    .err()
                    .expect("")
                    .to_string()
                    .contains("injected deferred WAL append failure"));
                assert_eq!(vis_after_first.len(), 1);
            } else {
                assert_eq!(first_res.expect("").affected_rows, 1);
                assert!(vis_after_first.is_empty());
            }
            assert_eq!(
                (second_prep, second_res.affected_rows),
                (exp_second, exp_second)
            );
            assert!(observe(&rt, DML_ID2).is_empty());
            assert_eq!(rt.snapshot_manager().oldest_active_xid(), None);
        }
    }
}

#[test]
fn cold_dml_delete_captured_wal_holds_checkpoint_publication_fence() {
    let (_dir, rt) = cold_dml_ready(None);
    rt.db()
        .store()
        .test_require_deferred_publication_fence
        .store(true, AtomicOrd::SeqCst);
    let del = rt
        .with_deferred_store_wal_for_dml(true, || rt.execute_query(DML_DEL2))
        .expect("");
    assert_eq!(del.affected_rows, 1);
}

#[test]
fn cold_dml_delete_events_abort_with_the_source() {
    for paged in [false, true] {
        for bounded in [false, true] {
            let dir = tempfile::tempdir().expect("");
            let opts = || {
                let o = RedDBOptions::persistent(dir.path().join("models.rdb"))
                    .with_bounded_disk_residency(false)
                    .with_memory_budget(128 * 1024 * 1024);
                if paged {
                    o.with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
                        .expect("")
                } else {
                    o
                }
            };
            let rt = open_warm(&opts());
            stop_bg(&rt);
            if bounded {
                rt.exec("CREATE QUEUE delete_events_outbox MAX_SIZE 1");
            }
            rt.exec("CREATE TABLE delete_events_probe (id INT) WITH EVENTS (DELETE) TO delete_events_outbox");
            rt.exec("INSERT INTO delete_events_probe (id) VALUES (1), (2), (3)");
            rt.checkpoint().expect("");
            if paged {
                install_backing(&rt, "delete_events_probe", true, 4096);
            }
            let orig = observe(&rt, "SELECT id FROM delete_events_probe");
            for cycle in 0..100 {
                fail_wal(&rt);
                let e = rt
                    .execute_query("DELETE FROM delete_events_probe")
                    .expect_err("wal fail");
                assert!(e
                    .to_string()
                    .contains("injected deferred WAL append failure"));
                rt.invalidate_result_cache();
                assert_eq!(observe(&rt, "SELECT id FROM delete_events_probe"), orig);
                assert_eq!(
                    qlen(&rt, "delete_events_outbox"),
                    Some(Value::UnsignedInteger(0))
                );
                if bounded {
                    assert_eq!(
                        qlen(&rt, "delete_events_outbox_outbox_dlq"),
                        Some(Value::UnsignedInteger(0))
                    );
                }
                if cycle % 25 == 24 {
                    rt.checkpoint().expect("");
                }
            }
            aff(&rt, "DELETE FROM delete_events_probe", 3);
            let exp_msgs = if bounded { 1 } else { 3 };
            let assert_final = |r: &RedDBRuntime| {
                assert!(observe(r, "SELECT id FROM delete_events_probe").is_empty());
                assert_eq!(
                    qlen(r, "delete_events_outbox"),
                    Some(Value::UnsignedInteger(exp_msgs))
                );
                if bounded {
                    assert_eq!(
                        qlen(r, "delete_events_outbox_outbox_dlq"),
                        Some(Value::UnsignedInteger(2))
                    );
                }
            };
            assert_final(&rt);
            let queue = rt
                .db()
                .store()
                .get_collection("delete_events_outbox")
                .expect("");
            let pos: HashSet<_> = queue
                .query_all(|e| !rt.snapshot_manager().is_aborted(e.xmin))
                .into_iter()
                .filter_map(|e| match e.kind {
                    EntityKind::QueueMessage { position, .. } => Some(position),
                    _ => None,
                })
                .collect();
            assert_eq!(pos.len(), usize::try_from(exp_msgs).expect(""));
            rt.checkpoint().expect("");
            drop((queue, rt));
            assert_final(&open_warm(&opts()));
        }
    }
}

#[test]
fn cold_dml_delete_conflicting_explicit_update_preserves_serializability() {
    use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
    for index in [None, Some("HASH"), Some("BTREE")] {
        for update_commits_first in [false, true] {
            let (_dir, rt) = cold_dml_ready(index);
            let concurrent = rt.clone();
            let deletion = rt.with_deferred_store_wal_for_dml(true, || {
                let del = rt.execute_query(DML_DEL2)?;
                assert_eq!(del.affected_rows, 1);
                std::thread::spawn(move || {
                    set_current_connection_id(873);
                    concurrent.exec("BEGIN");
                    aff(
                        &concurrent,
                        "UPDATE cold_dml_probe SET score = 99 WHERE id = 2",
                        1,
                    );
                    if update_commits_first {
                        concurrent.exec("COMMIT");
                    }
                    clear_current_connection_id();
                })
                .join()
                .expect("");
                Ok(del)
            });
            let score_99 = || {
                assert_eq!(
                    field0(
                        &rt,
                        "SELECT score FROM cold_dml_probe WHERE id = 2",
                        "score"
                    ),
                    Some(Value::Integer(99))
                )
            };
            if update_commits_first {
                assert!(deletion
                    .expect_err("conflict")
                    .to_string()
                    .contains("serialization conflict"));
                score_99();
            } else {
                let acked = match deletion {
                    Ok(r) => {
                        assert_eq!(r.affected_rows, 1);
                        true
                    }
                    Err(e) => {
                        assert!(e.to_string().contains("serialization conflict"));
                        false
                    }
                };
                let vis = observe(&rt, DML_ID2);
                set_current_connection_id(873);
                let commit = rt.execute_query("COMMIT");
                clear_current_connection_id();
                if acked {
                    assert!(commit
                        .expect_err("conflict")
                        .to_string()
                        .contains("serialization conflict"));
                    assert!(vis.is_empty() && observe(&rt, DML_ID2).is_empty());
                } else {
                    commit.expect("");
                    score_99();
                }
            }
            assert_eq!(rt.snapshot_manager().oldest_active_xid(), None);
        }
    }
}

#[test]
fn cold_dml_delete_callback_error_does_not_publish_a_partial_statement() {
    let (_dir, rt) = cold_dml_ready(None);
    let orig = observe(&rt, DML_IDS);
    let res: RedDBResult<()> = rt.with_deferred_store_wal_for_dml(true, || {
        assert_eq!(rt.execute_query(DML_DEL2)?.affected_rows, 1);
        Err(RedDBError::query("injected DELETE event callback failure"))
    });
    assert!(res
        .expect_err("cb")
        .to_string()
        .contains("injected DELETE event callback failure"));
    assert_eq!(observe(&rt, DML_IDS), orig);
    assert_eq!(rt.snapshot_manager().oldest_active_xid(), None);
}

#[test]
fn cold_queue_position_reads_fail_before_enqueue_and_retry_preserves_order() {
    let (_dir, rt) = runtime();
    rt.exec("CREATE QUEUE cold_position_probe");
    for payload in [Value::text("first"), Value::text("x".repeat(32 * 1024))] {
        rt.enqueue_event_payload("cold_position_probe", payload)
            .expect("");
    }
    let mgr = rt
        .db()
        .store()
        .get_collection("cold_position_probe")
        .expect("");
    let max_pos = mgr
        .query_all(|_| true)
        .into_iter()
        .filter_map(|e| match e.kind {
            EntityKind::QueueMessage { position, .. } => Some(position),
            _ => None,
        })
        .max()
        .expect("");
    persist_cold(&rt, "cold_position_probe", 4096);
    rt.queue_hot_index()
        .invalidate_messages("cold_position_probe");
    assert!(rt
        .enqueue_event_payload("cold_position_probe", Value::text("must not publish"))
        .is_err());
    assert_eq!(mgr.count(), 2);
    install_backing(&rt, "cold_position_probe", true, 128 * 1024);
    let id = rt
        .enqueue_event_payload("cold_position_probe", Value::text("retry"))
        .expect("");
    let ins = mgr.try_get(id, 4096).expect("").expect("");
    assert!(
        matches!(ins.kind, EntityKind::QueueMessage { position, .. } if position == max_pos + 1)
    );
}

#[test]
fn cold_queue_group_and_wait_cap_survive_checkpoint() {
    let dir = tempfile::tempdir().expect("");
    let rt = open_warm(
        &RedDBOptions::persistent(dir.path().join("queue.rdb"))
            .with_memory_budget(32 * 1024 * 1024)
            .with_bounded_disk_residency(true),
    );
    rt.exec("CREATE QUEUE cold_queue_metadata");
    rt.exec("QUEUE GROUP CREATE cold_queue_metadata workers");
    rt.exec("SET CONFIG queue.max_wait_ms = 1");
    rt.checkpoint().expect("");
    let e = rt
        .exec_err("QUEUE READ cold_queue_metadata GROUP workers CONSUMER probe COUNT 1 WAIT 5ms")
        .to_string();
    assert!(e.contains("server cap") && e.contains("= 1ms"));
    assert!(rt
        .rows("QUEUE READ cold_queue_metadata GROUP workers CONSUMER probe COUNT 1 WAIT 1ms")
        .is_empty());
}

#[test]
fn cold_queue_projection_reads_backing_and_propagates_read_limits() {
    let (_dir, rt) = runtime();
    rt.exec("CREATE QUEUE cold_projection");
    for payload in [Value::text("first"), Value::text("x".repeat(32 * 1024))] {
        rt.enqueue_event_payload("cold_projection", payload)
            .expect("");
    }
    persist_cold(&rt, "cold_projection", 4096);
    err(&rt, "SELECT payload FROM QUEUE cold_projection LIMIT 10");
    install_backing(&rt, "cold_projection", true, 128 * 1024);
    let rows = rt.rows("SELECT payload FROM QUEUE cold_projection LIMIT 10");
    assert_eq!(rows.len(), 2);
    assert_eq!(
        (rows[0].get("payload"), rows[1].get("payload")),
        (
            Some(&Value::text("first")),
            Some(&Value::text("x".repeat(32 * 1024)))
        )
    );
}
