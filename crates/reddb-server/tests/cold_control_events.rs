use reddb_server::runtime::control_events::{
    ActorRef, ControlEvent, ControlEventCtx, ControlEventLedger, EventKind, Outcome, RuntimeLedger,
    Sensitivity,
};
use reddb_server::runtime::mvcc::{clear_current_tenant, set_current_tenant};
use reddb_server::storage::memory_pools::MemoryPool;
use reddb_server::{RedDBError, RedDBOptions, RedDBRuntime, RuntimeQueryResult};
use reddb_types::Value;
use std::{borrow::Cow, collections::HashMap, path::Path};

struct TenantScope;
impl Drop for TenantScope {
    fn drop(&mut self) {
        clear_current_tenant();
    }
}

fn cold_opts(path: &Path) -> RedDBOptions {
    RedDBOptions::persistent(path)
        .with_memory_budget(32 * 1024 * 1024)
        .with_bounded_disk_residency(true)
}

fn exec(rt: &RedDBRuntime, sql: &str) -> RuntimeQueryResult {
    rt.execute_query(sql).expect(sql)
}

fn emit(rt: &RedDBRuntime, action: String, scope: Option<&str>, payload_bytes: usize) {
    RuntimeLedger::new(rt.db().store().clone())
        .emit(
            &ControlEventCtx {
                actor: ActorRef::Anonymous,
                scope: scope.map(Cow::Borrowed),
                request_id: None,
                trace_id: None,
            },
            ControlEvent {
                kind: EventKind::PolicyCreate,
                outcome: Outcome::Allowed,
                action: Cow::Owned(action),
                resource: None,
                reason: None,
                matched_policy_id: None,
                fields: HashMap::from([(
                    "fixture".into(),
                    Sensitivity::Raw("x".repeat(payload_bytes)),
                )]),
            },
        )
        .expect("durable event");
}

fn cold_fixture(rows: usize, payload_bytes: usize) -> (tempfile::TempDir, RedDBRuntime) {
    let dir = tempfile::tempdir().expect("fixture");
    let opts = cold_opts(&dir.path().join("audit.rdb"));
    {
        let rt = RedDBRuntime::with_options(opts.clone()).expect("create");
        assert_eq!(
            rt.db().store().set_config_tree(
                "runtime.mvcc.autovacuum.enabled",
                &reddb_server::serde_json::Value::Bool(false),
            ),
            1
        );
        for i in 0..rows {
            emit(&rt, format!("cold.{i:04}"), Some("tenant-a"), payload_bytes);
        }
        emit(&rt, "other-tenant".into(), Some("tenant-b"), 0);
        emit(&rt, "global".into(), None, 0);
        rt.checkpoint().expect("checkpoint");
    }
    let rt = RedDBRuntime::with_options(opts).expect("cold reopen");
    (dir, rt)
}

fn assert_no_query_buffers(rt: &RedDBRuntime) {
    assert_eq!(
        rt.memory_accounting().used_bytes(MemoryPool::QueryBuffers),
        0
    );
}

#[test]
fn audit_view_reads_cold_and_new_events_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let opts = cold_opts(&dir.path().join("audit.rdb"));
    {
        let rt = RedDBRuntime::with_options(opts.clone()).unwrap();
        for i in 0..4 {
            emit(&rt, format!("cold.{i}"), Some("tenant-a"), 128);
        }
        rt.checkpoint().unwrap();
    }
    let rt = RedDBRuntime::with_options(opts).unwrap();
    assert_eq!(
        exec(
            &rt,
            "SELECT action FROM red.control_events WHERE action LIKE 'cold.%' ORDER BY action"
        )
        .result
        .records
        .len(),
        4
    );
    emit(&rt, "cold.4".into(), Some("tenant-a"), 128);
    let actual: Vec<_> = exec(
        &rt,
        "SELECT e.action AS event FROM red.control_events AS e WHERE e.action LIKE 'cold.%' ORDER BY e.action DESC LIMIT 2 OFFSET 1",
    )
    .result
    .records
    .iter()
    .map(|r| r.get("event").cloned())
    .collect();
    assert_eq!(
        actual,
        vec![Some(Value::text("cold.3")), Some(Value::text("cold.2"))]
    );
}

#[test]
fn cold_audit_scope_filters_before_limit() {
    let (_dir, rt) = cold_fixture(3, 128);
    let _scope = TenantScope;
    set_current_tenant("tenant-a".into());
    let res = exec(
        &rt,
        "SELECT scope, action FROM red.control_events ORDER BY action DESC LIMIT 10",
    );
    assert_eq!(res.result.records.len(), 3);
    for row in &res.result.records {
        assert_eq!(row.get("scope"), Some(&Value::text("tenant-a")));
    }
    set_current_tenant("tenant-b".into());
    let res = exec(&rt, "SELECT action FROM red.control_events LIMIT 1");
    assert_eq!(res.result.records.len(), 1);
    assert_eq!(
        res.result.records[0].get("action"),
        Some(&Value::text("other-tenant"))
    );
    set_current_tenant("tenant-empty".into());
    assert!(exec(&rt, "SELECT * FROM red.control_events")
        .result
        .records
        .is_empty());
    assert_no_query_buffers(&rt);
}

#[test]
fn cold_audit_top_window_is_bounded_and_unlimited_reads_obey_cap() {
    let (_dir, rt) = cold_fixture(1024, 16384);
    exec(&rt, "SET CONFIG stream.executor.max_materialized_rows = 32");
    let expected: Vec<_> = (1012..=1016)
        .rev()
        .map(|i| Some(Value::text(format!("cold.{i:04}"))))
        .collect();
    for _ in 0..3 {
        let actual: Vec<_> = exec(
            &rt,
            "SELECT action FROM red.control_events WHERE action LIKE 'cold.%' ORDER BY action DESC LIMIT 5 OFFSET 7",
        )
        .result
        .records
        .iter()
        .map(|r| r.get("action").cloned())
        .collect();
        assert_eq!(actual, expected);
        assert_no_query_buffers(&rt);
    }
    let err = rt
        .execute_query("SELECT action FROM red.control_events ORDER BY action")
        .unwrap_err();
    assert!(
        matches!(
            err,
            RedDBError::MaterializationLimitExceeded {
                executor: "control_events",
                limit: 32,
                ..
            }
        ),
        "{err:?}"
    );
    assert_no_query_buffers(&rt);
    assert_eq!(
        exec(
            &rt,
            "SELECT action FROM red.control_events WHERE action LIKE 'cold.%' LIMIT 4 OFFSET 1000"
        )
        .result
        .records
        .len(),
        4
    );
    assert!(exec(&rt, "SELECT * FROM red.control_events LIMIT 0")
        .result
        .records
        .is_empty());
    assert!(exec(
        &rt,
        "SELECT * FROM red.control_events LIMIT 1 OFFSET 100000"
    )
    .result
    .records
    .is_empty());
    assert_no_query_buffers(&rt);

    exec(&rt, "SET CONFIG stream.executor.max_materialized_rows = 0");
    let err = rt
        .execute_query("SELECT * FROM red.control_events ORDER BY action")
        .unwrap_err();
    assert!(
        matches!(
            err,
            RedDBError::MaterializationLimitExceeded {
                executor: "control_events",
                limit: 33_554_432,
                ..
            }
        ),
        "{err:?}"
    );
    assert_no_query_buffers(&rt);
    assert_eq!(
        exec(
            &rt,
            "SELECT action FROM red.control_events ORDER BY action LIMIT 1"
        )
        .result
        .records
        .len(),
        1
    );
    assert_no_query_buffers(&rt);
}

#[test]
fn cold_audit_rejects_oversized_decode_and_releases_scratch() {
    let (_dir, rt) = cold_fixture(1, 3 * 1024 * 1024);
    let msg = rt
        .execute_query("SELECT * FROM red.control_events")
        .unwrap_err()
        .to_string();
    assert!(msg.contains("budget") || msg.contains("limit"), "{msg}");
    assert_no_query_buffers(&rt);
    assert!(exec(&rt, "SELECT * FROM red.control_events LIMIT 0")
        .result
        .records
        .is_empty());
}

#[test]
fn cold_audit_does_not_hide_corrupt_backing_pages() {
    use reddb_engine::storage::page::{Page, PageType};
    let (_dir, rt) = cold_fixture(3, 128);
    let root = rt
        .db()
        .store()
        .get_collection("red.control_events")
        .unwrap()
        .backing_root_page()
        .unwrap();
    let pager = rt.db().store().pager().cloned().unwrap();
    let original = pager.read_page(root).unwrap();
    pager
        .write_page(root, Page::new(PageType::Overflow, root))
        .unwrap();
    let result = rt.execute_query("SELECT * FROM red.control_events");
    pager.write_page(root, original).unwrap();
    assert!(result
        .unwrap_err()
        .to_string()
        .to_lowercase()
        .contains("page"));
    assert_no_query_buffers(&rt);
    let options = rt.db().options().clone();
    drop((pager, rt));
    let reopened = RedDBRuntime::with_options(options).expect("revalidate repaired audit pages");
    assert_eq!(
        exec(&reopened, "SELECT * FROM red.control_events")
            .result
            .records
            .len(),
        5
    );
}

#[test]
fn cold_audit_shares_admission_with_other_queries() {
    let (_dir, rt) = cold_fixture(3, 128);
    let accounting = rt.memory_accounting();
    let occupied = rt.memory_budget().resolved_bytes;
    accounting.charge(MemoryPool::QueryBuffers, occupied);
    let result = rt.execute_query("SELECT * FROM red.control_events");
    assert_eq!(accounting.used_bytes(MemoryPool::QueryBuffers), occupied);
    accounting.release(MemoryPool::QueryBuffers, occupied);
    assert!(matches!(
        result.unwrap_err(),
        RedDBError::MaterializationLimitExceeded { .. }
    ));
    assert_eq!(
        exec(&rt, "SELECT * FROM red.control_events")
            .result
            .records
            .len(),
        5
    );
    assert_no_query_buffers(&rt);
}

#[test]
fn newest_audit_page_reads_only_its_index_candidates() {
    use reddb_engine::storage::collection_read::{
        CollectionCursor, CollectionRead, EncodedRecord, PagedCollection,
    };
    use reddb_server::storage::{EntityId, StoreError};
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };
    struct NoScan {
        inner: Arc<dyn CollectionRead + Send + Sync>,
        reads: Arc<AtomicUsize>,
    }
    impl CollectionRead for NoScan {
        fn get_record(
            &self,
            id: EntityId,
            limit: usize,
        ) -> Result<Option<EncodedRecord>, StoreError> {
            self.reads.fetch_add(1, Ordering::Relaxed);
            self.inner.get_record(id, limit)
        }
        fn cursor(&self) -> Result<Box<dyn CollectionCursor + '_>, StoreError> {
            Err(StoreError::Serialization(
                "audit page must not scan the whole ledger".into(),
            ))
        }
        fn owned_cursor(&self) -> Result<Box<dyn CollectionCursor>, StoreError> {
            Err(StoreError::Serialization(
                "audit page must not scan the whole ledger".into(),
            ))
        }
    }
    let (_dir, rt) = cold_fixture(128, 128);
    let reference = exec(&rt, "SELECT id, ts, action FROM red.control_events ORDER BY ts DESC, id DESC, action DESC LIMIT 7 OFFSET 3");
    let store = rt.db().store();
    let manager = store.get_collection("red.control_events").unwrap();
    let root = manager.backing_root_page().unwrap();
    let reads = Arc::new(AtomicUsize::new(0));
    manager.install_backing(
        Arc::new(NoScan {
            inner: Arc::new(PagedCollection::new(Arc::new(
                reddb_server::storage::engine::BTree::with_root(
                    Arc::clone(store.pager().unwrap()),
                    root,
                ),
            ))),
            reads: Arc::clone(&reads),
        }),
        root,
        store.format_version(),
        2 * 1024 * 1024,
        130,
    );
    let result = exec(
        &rt,
        "SELECT id, ts, action FROM red.control_events ORDER BY ts DESC, id DESC LIMIT 7 OFFSET 3",
    );
    assert_eq!(result.result.records.len(), reference.result.records.len());
    for (a, e) in result.result.records.iter().zip(&reference.result.records) {
        for col in ["id", "ts", "action"] {
            assert_eq!(a.get(col), e.get(col));
        }
    }
    assert!(reads.load(Ordering::Relaxed) <= 10);
    emit(&rt, "hot.after-reopen".into(), Some("tenant-a"), 128);
    reads.store(0, Ordering::Relaxed);
    let hot = exec(&rt, "SELECT e.action AS action FROM red.control_events AS e ORDER BY e.ts DESC, e.id DESC LIMIT 1");
    assert_eq!(
        hot.result.records[0].get("action"),
        Some(&Value::text("hot.after-reopen"))
    );
    assert!(reads.load(Ordering::Relaxed) <= 1);
    assert_no_query_buffers(&rt);
}

fn assert_latest_matches_scan(rt: &RedDBRuntime) {
    let _scope = TenantScope;
    for tenant in [None, Some("tenant-a"), Some("tenant-b"), Some("empty")] {
        clear_current_tenant();
        if let Some(t) = tenant {
            set_current_tenant(t.into());
        }
        for filter in [
            "",
            "WHERE action LIKE 'cold.%'",
            "WHERE ts > 0 AND action = 'other-tenant'",
        ] {
            let prefix = format!(
                "SELECT id, ts, action FROM red.control_events {filter} ORDER BY ts DESC, id DESC"
            );
            let expected = exec(rt, &format!("{prefix}, action DESC LIMIT 7 OFFSET 1"));
            let actual = exec(rt, &format!("{prefix} LIMIT 7 OFFSET 1"));
            assert_eq!(actual.result.records.len(), expected.result.records.len());
            for (a, e) in actual.result.records.iter().zip(&expected.result.records) {
                for k in ["id", "ts", "action"] {
                    assert_eq!(a.get(k), e.get(k));
                }
            }
        }
    }
    assert_no_query_buffers(rt);
}

#[test]
fn audit_index_keeps_overlay_deletes_filters_and_checkpoint_reopens() {
    let (dir, rt) = cold_fixture(96, 128);
    let opts = cold_opts(&dir.path().join("audit.rdb"));
    let store = rt.db().store();
    let manager = store.get_collection("red.control_events").unwrap();
    let mut removed = None;
    manager
        .try_scan_for_each(None, 2 * 1024 * 1024, |row| {
            removed = Some(row.id);
            false
        })
        .unwrap();
    store
        .delete("red.control_events", removed.unwrap())
        .unwrap();
    emit(&rt, "cold.new-after-delete".into(), Some("tenant-a"), 128);
    assert_latest_matches_scan(&rt);
    rt.checkpoint().unwrap();
    drop((manager, store, rt));
    for round in 0..3 {
        let rt = RedDBRuntime::with_options(opts.clone()).unwrap();
        assert_latest_matches_scan(&rt);
        emit(&rt, format!("cold.sparse-{round}"), Some("tenant-b"), 128);
        assert_latest_matches_scan(&rt);
        rt.checkpoint().unwrap();
    }
}

#[test]
fn audit_index_falls_back_for_legacy_ids_in_overlay_and_on_disk() {
    use reddb_server::storage::{EntityData, EntityId};
    let (dir, rt) = cold_fixture(8, 128);
    let store = rt.db().store();
    let manager = store.get_collection("red.control_events").unwrap();
    let mut legacy = None;
    manager
        .try_scan_for_each(None, 2 * 1024 * 1024, |row| {
            legacy = Some(row.clone());
            false
        })
        .unwrap();
    let mut legacy = legacy.unwrap();
    legacy.id = EntityId::new(0);
    let EntityData::Row(row) = &mut legacy.data else {
        panic!("row")
    };
    let fields = row.named.as_mut().unwrap();
    fields.insert("id".into(), Value::text("legacy-short-id"));
    fields.insert("ts".into(), Value::Integer(i64::MAX));
    store.insert_auto("red.control_events", legacy).unwrap();
    let sql = "SELECT id FROM red.control_events ORDER BY ts DESC, id DESC LIMIT 1";
    assert_eq!(
        exec(&rt, sql).result.records[0].get("id"),
        Some(&Value::text("legacy-short-id"))
    );
    rt.checkpoint().unwrap();
    drop((manager, store, rt));
    let rt = RedDBRuntime::with_options(cold_opts(&dir.path().join("audit.rdb"))).unwrap();
    assert_eq!(
        exec(&rt, sql).result.records[0].get("id"),
        Some(&Value::text("legacy-short-id"))
    );
    assert_no_query_buffers(&rt);
}

#[test]
fn crash_reopen_with_new_collection_keeps_prepared_audit_roots() {
    const CHILD: &str = "REDDB_AUDIT_NEW_COLLECTION_CRASH_PATH";
    if let Some(path) = std::env::var_os(CHILD) {
        let rt = RedDBRuntime::with_options(cold_opts(Path::new(&path))).unwrap();
        exec(&rt, "CREATE KV audit_recovery_pending_count");
        exec(
            &rt,
            "KV PUT audit_recovery_pending_count.marker = 'acknowledged'",
        );
        emit(&rt, "cold.after-crash".into(), Some("tenant-a"), 128);
        std::process::exit(71);
    }
    let (dir, rt) = cold_fixture(2048, 2048);
    exec(&rt, "CREATE TABLE audit_boot_catalog (id INT, bucket INT)");
    exec(
        &rt,
        "CREATE INDEX audit_boot_bucket ON audit_boot_catalog (bucket) USING BTREE",
    );
    rt.checkpoint().unwrap();
    let root = rt
        .db()
        .store()
        .get_collection("red.control_events")
        .unwrap()
        .backing_root_page()
        .unwrap();
    drop(rt);
    let path = dir.path().join("audit.rdb");
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "crash_reopen_with_new_collection_keeps_prepared_audit_roots",
            "--nocapture",
        ])
        .env(CHILD, &path)
        .output()
        .unwrap();
    assert_eq!(
        child.status.code(),
        Some(71),
        "{}",
        String::from_utf8_lossy(&child.stderr)
    );
    let rt = RedDBRuntime::with_options(cold_opts(&path)).unwrap();
    assert_eq!(
        rt.db()
            .store()
            .get_collection("red.control_events")
            .unwrap()
            .backing_root_page()
            .unwrap(),
        root
    );
    assert_eq!(
        exec(&rt, "KV GET audit_recovery_pending_count.marker")
            .result
            .records[0]
            .get("value"),
        Some(&Value::text("acknowledged"))
    );
    assert_eq!(
        exec(&rt, "SELECT action FROM red.control_events WHERE action = 'cold.after-crash' ORDER BY ts DESC,id DESC LIMIT 1")
            .result
            .records
            .len(),
        1
    );
}
