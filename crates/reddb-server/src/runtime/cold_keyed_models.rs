//! Runtime regressions over real published generations, without enabling the
//! unfinished managed profile in the runtime factory.
use super::*;
use crate::storage::engine::BTree;
use crate::storage::RowData;
use reddb_engine::storage::collection_read::{
    CollectionCursor, CollectionRead, EncodedRecord, PagedCollection,
};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

const TEST_VAULT_CERT: &str = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";

fn cold_opts(path: std::path::PathBuf, budget_mb: u64) -> RedDBOptions {
    RedDBOptions::persistent(path)
        .with_memory_budget(budget_mb * 1024 * 1024)
        .with_storage_profile(
            crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
        )
        .expect("profile")
}

fn open_cold(options: &RedDBOptions) -> RedDBRuntime {
    crate::storage::RedDB::with_disk_residency_for_qualification(|| {
        RedDBRuntime::with_options(options.clone())
    })
    .expect("cold runtime")
}

fn open_cold_quiet(path: std::path::PathBuf) -> RedDBRuntime {
    let rt = open_cold(&cold_opts(path, 64));
    rt.background_tasks.as_ref().expect("workers").shutdown();
    rt
}

fn runtime() -> (tempfile::TempDir, RedDBRuntime) {
    let dir = tempfile::tempdir().expect("cold model fixture");
    let rt =
        RedDBRuntime::with_options(cold_opts(dir.path().join("models.rdb"), 128)).expect("runtime");
    (dir, rt)
}

fn runtime_with_vault(ensure_key: bool) -> (tempfile::TempDir, RedDBRuntime) {
    let (dir, rt) = runtime();
    let auth = Arc::new(
        crate::auth::AuthStore::with_vault_certificate(
            crate::auth::AuthConfig::default(),
            Arc::clone(rt.db().store().pager().expect("pager")),
            TEST_VAULT_CERT,
        )
        .expect("vault certificate"),
    );
    if ensure_key {
        auth.ensure_vault_secret_key();
    }
    rt.set_auth_store(auth);
    (dir, rt)
}

fn exec(rt: &RedDBRuntime, sql: &str) -> RuntimeQueryResult {
    rt.execute_query(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

fn exec_all(rt: &RedDBRuntime, stmts: &[&str]) {
    for sql in stmts {
        exec(rt, sql);
    }
}

fn exec_p(rt: &RedDBRuntime, sql: &str, params: &[Value]) -> RuntimeQueryResult {
    rt.execute_query_with_params(sql, params)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

fn q_len(rt: &RedDBRuntime, sql: &str) -> usize {
    exec(rt, sql).result.records.len()
}

fn q_count(rt: &RedDBRuntime, table: &str) -> Option<Value> {
    exec(rt, &format!("SELECT COUNT(*) AS n FROM {table}"))
        .result
        .records[0]
        .get("n")
        .cloned()
}

fn assert_affected(rt: &RedDBRuntime, sql: &str, expected: u64) {
    assert_eq!(exec(rt, sql).affected_rows, expected, "{sql}");
}

fn run_child(test_fn: &str, envs: &[(&str, &std::ffi::OsStr)], expected_code: i32, ctx: &str) {
    let mut cmd = std::process::Command::new(std::env::current_exe().expect("test binary"));
    cmd.args([
        "--exact",
        &format!("runtime::cold_keyed_models::{test_fn}"),
        "--nocapture",
    ]);
    for (k, v) in envs {
        cmd.env(k, v);
    }
    let out = cmd.output().expect("run child test");
    assert_eq!(
        out.status.code(),
        Some(expected_code),
        "{ctx}: {}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

fn age_rows_created_at_one(rt: &RedDBRuntime, table: &str, skip: usize, check_field: bool) {
    let manager = rt.db().store().get_collection(table).unwrap();
    let mut entities = manager.query_all(|_| true);
    if skip > 0 {
        entities.sort_by_key(|e| e.id);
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
            if check_field {
                assert_eq!(
                    row.get_field("created_at"),
                    Some(&Value::UnsignedInteger(1))
                );
            }
        }
        manager.update(entity).unwrap();
    }
}

struct FailingPointRead {
    source: Arc<dyn CollectionRead + Send + Sync>,
    reads: AtomicUsize,
    fail_at: AtomicUsize,
    message: &'static str,
}

impl CollectionRead for FailingPointRead {
    fn get_record(
        &self,
        id: EntityId,
        limit: usize,
    ) -> Result<Option<EncodedRecord>, crate::storage::StoreError> {
        let read = self.reads.fetch_add(1, Ordering::SeqCst) + 1;
        if read == self.fail_at.load(Ordering::SeqCst) {
            return Err(crate::storage::StoreError::Io(std::io::Error::other(
                self.message,
            )));
        }
        self.source.get_record(id, limit)
    }
    fn cursor(&self) -> Result<Box<dyn CollectionCursor + '_>, crate::storage::StoreError> {
        self.source.cursor()
    }
    fn owned_cursor(&self) -> Result<Box<dyn CollectionCursor>, crate::storage::StoreError> {
        self.source.owned_cursor()
    }
}

fn install_private_failing_point(
    rt: &RedDBRuntime,
    collection: &str,
    fail_at: usize,
    message: &'static str,
) -> Arc<FailingPointRead> {
    let store = rt.db().store();
    store.persist().expect("publish source");
    let pager = Arc::clone(store.pager().expect("pager"));
    let published = PagedCollection::new(Arc::new(BTree::with_root(
        Arc::clone(&pager),
        store.collection_root_page(collection).expect("root"),
    )));
    let data = Arc::new(BTree::new(pager));
    let mut cursor = published.scan().expect("source cursor");
    while let Some(record) = cursor.next_record(usize::MAX).expect("source record") {
        data.insert(&record.id.raw().to_be_bytes(), &record.bytes)
            .expect("private base");
    }
    let root = data.root_page_id();
    let source = Arc::new(FailingPointRead {
        source: Arc::new(PagedCollection::new(data)),
        reads: AtomicUsize::new(0),
        fail_at: AtomicUsize::new(fail_at),
        message,
    });
    let manager = store.get_collection(collection).expect("collection");
    manager.install_backing(
        source.clone(),
        root,
        store.format_version(),
        4096,
        manager.count() as u64,
    );
    source
}

fn resident_entity_count(manager: &crate::storage::SegmentManager) -> usize {
    let mut resident = 0;
    manager.for_each_entity(|_| {
        resident += 1;
        true
    });
    resident
}

#[test]
fn mutable_scan_budget_is_shared_and_rotates_between_collections() {
    let rt = RedDBRuntime::in_memory().unwrap();
    rt.background_tasks.as_ref().unwrap().shutdown();
    for name in ["events", "logs"] {
        exec(
            &rt,
            &format!("CREATE TABLE {name} (id INTEGER) WITH timestamps = true"),
        );
        exec(&rt, &format!("INSERT INTO {name} (id) VALUES (1), (2)"));
        age_rows_created_at_one(&rt, name, 0, false);
        exec(&rt, &format!("ALTER COLLECTION {name} SET RETENTION 1 d"));
    }
    for expected in [[1, 2], [1, 1]] {
        rt.sweep_retention_tick(1);
        for name in ["events", "logs"] {
            exec(&rt, &format!("ALTER COLLECTION {name} UNSET RETENTION"));
        }
        assert_eq!(
            ["events", "logs"].map(|n| q_len(&rt, &format!("SELECT id FROM {n}"))),
            expected
        );
        for name in ["events", "logs"] {
            exec(&rt, &format!("ALTER COLLECTION {name} SET RETENTION 1 d"));
        }
    }
}

#[test]
fn retention_scan_advances_past_live_rows_in_bounded_ticks() {
    let rt = RedDBRuntime::in_memory().unwrap();
    rt.background_tasks.as_ref().unwrap().shutdown();
    // The tick budget below is exact; keep the ledger's default policy out of it.
    exec_all(
        &rt,
        &[
            "SET CONFIG control_events.retention = 'off'",
            "CREATE TABLE events (id INTEGER) WITH timestamps = true",
            "INSERT INTO events (id) VALUES (1), (2), (3), (4), (5), (6)",
        ],
    );
    age_rows_created_at_one(&rt, "events", 4, false);
    exec(&rt, "ALTER COLLECTION events SET RETENTION 1 d");
    for expected in [6, 6, 4] {
        rt.sweep_retention_tick(2);
        exec(&rt, "ALTER COLLECTION events UNSET RETENTION");
        assert_eq!(q_len(&rt, "SELECT id FROM events"), expected);
        exec(&rt, "ALTER COLLECTION events SET RETENTION 1 d");
    }
}

#[test]
fn cold_retention_sweeps_persisted_rows_in_bounded_batches() {
    for append_only in ["", "APPEND ONLY"] {
        let dir = tempfile::tempdir().unwrap();
        let options = cold_opts(dir.path().join("retention.rdb"), 64);
        {
            let rt = RedDBRuntime::with_options(options.clone()).unwrap();
            rt.background_tasks.as_ref().unwrap().shutdown();
            exec(
                &rt,
                &format!("CREATE TABLE events (id INTEGER) WITH timestamps = true {append_only}"),
            );
            exec(
                &rt,
                "INSERT INTO events (id) VALUES (1), (2), (3), (4), (5)",
            );
            age_rows_created_at_one(&rt, "events", 0, true);
            rt.flush().unwrap();
        }
        for (previous, expected) in [(5, 3), (3, 1), (1, 0)] {
            let rt = open_cold(&options);
            rt.background_tasks.as_ref().unwrap().shutdown();
            assert!(rt
                .db()
                .store()
                .get_collection("events")
                .unwrap()
                .has_backing());
            assert_eq!(
                q_len(&rt, "SELECT id FROM events"),
                previous,
                "before sweep"
            );
            exec(&rt, "ALTER COLLECTION events SET RETENTION 1 s");
            let mut remaining = previous;
            for _ in 0..10 {
                rt.sweep_retention_tick(2);
                exec(&rt, "ALTER COLLECTION events UNSET RETENTION");
                let next = q_len(&rt, "SELECT id FROM events");
                assert!(next <= remaining && remaining - next <= 2);
                remaining = next;
                if remaining <= expected {
                    break;
                }
                exec(&rt, "ALTER COLLECTION events SET RETENTION 1 s");
            }
            assert_eq!(
                remaining, expected,
                "cold cursor must advance past deleted versions"
            );
            rt.flush().unwrap();
        }
    }
}

#[test]
fn complete_runtime_reopens_cold_tables_and_preserves_committed_crud() {
    let dir = tempfile::tempdir().expect("cold boot fixture");
    let options = cold_opts(dir.path().join("runtime.rdb"), 64);
    let rows = |rt: &RedDBRuntime| {
        rt.invalidate_result_cache();
        exec(rt, "SELECT id, payload FROM cold_boot_rows ORDER BY id")
            .result
            .records
            .iter()
            .map(|r| {
                (
                    r.get("id").expect("id").clone(),
                    r.get("payload").expect("payload").clone(),
                )
            })
            .collect::<Vec<_>>()
    };
    let seed = RedDBRuntime::with_options(options.clone()).expect("seed");
    exec(
        &seed,
        "CREATE TABLE cold_boot_rows (id INTEGER, payload TEXT)",
    );
    for id in 1..=64 {
        exec_p(
            &seed,
            "INSERT INTO cold_boot_rows (id, payload) VALUES ($1, $2)",
            &[Value::Integer(id), Value::text("x".repeat(2048))],
        );
    }
    let expected = rows(&seed);
    seed.flush().expect("durable source");
    drop(seed);

    let cold = open_cold(&options);
    let store = cold.db().store();
    assert!(store.config().resident_memory_bytes_max.is_some());
    assert!(store
        .get_collection("cold_boot_rows")
        .expect("table")
        .has_backing());
    let actual = rows(&cold);
    assert_eq!(actual.len(), expected.len(), "cold SQL row count");
    assert_eq!(actual, expected);
    drop(store);
    for sql in [
        "UPDATE cold_boot_rows SET payload = 'changed' WHERE id = 64",
        "DELETE FROM cold_boot_rows WHERE id = 1",
        "INSERT INTO cold_boot_rows (id, payload) VALUES (65, 'next')",
    ] {
        assert_affected(&cold, sql, 1);
    }
    let mut changed = expected[1..].to_vec();
    changed.last_mut().expect("updated row").1 = Value::text("changed");
    changed.push((Value::Integer(65), Value::text("next")));
    assert_eq!(rows(&cold), changed, "all committed mutations are visible");
    cold.flush().expect("cold checkpoint");
    drop(cold);
    let reopened = open_cold(&options);
    assert!(reopened
        .db()
        .store()
        .startup_xid_high_water_mark()
        .is_some());
    assert_eq!(
        rows(&reopened),
        changed,
        "checkpoint preserves complete SQL values"
    );
    assert_eq!(
        q_count(&reopened, "cold_boot_rows"),
        Some(Value::Integer(64))
    );
}

#[test]
fn cold_indexed_table_drop_completes_before_a_follow_up_lookup() {
    let dir = tempfile::tempdir().expect("cold drop fixture");
    let options = cold_opts(dir.path().join("drop.rdb"), 64);
    let seed = RedDBRuntime::with_options(options.clone()).expect("seed");
    exec_all(
        &seed,
        &[
            "CREATE TABLE dropped_rows (id INTEGER PRIMARY KEY, payload TEXT)",
            "CREATE INDEX dropped_rows_payload ON dropped_rows (payload)",
            "CREATE TABLE unrelated_rows (id INTEGER PRIMARY KEY, payload TEXT)",
        ],
    );
    exec_p(
        &seed,
        "INSERT INTO dropped_rows (id, payload) VALUES ($1, $2)",
        &[Value::Integer(1), Value::text("x".repeat(16 * 1024))],
    );
    for id in 1..=64 {
        exec_p(
            &seed,
            "INSERT INTO unrelated_rows (id, payload) VALUES ($1, $2)",
            &[Value::Integer(id), Value::text("unrelated")],
        );
    }
    seed.flush().expect("durable source");
    drop(seed);

    let rt = open_cold(&options);
    assert!(rt
        .db()
        .store()
        .get_collection("dropped_rows")
        .expect("cold table")
        .has_backing());
    let (done_tx, done_rx) = std::sync::mpsc::sync_channel(1);
    let worker = std::thread::spawn(move || {
        rt.db().reset_physical_root_row_scans_for_test();
        let drop_res = rt.execute_query("DROP TABLE dropped_rows");
        let lookup_res = rt.execute_query("SELECT id FROM dropped_rows LIMIT 1");
        let _ = done_tx.send((
            drop_res,
            lookup_res,
            rt.db().physical_root_row_scans_for_test(),
        ));
    });
    let (drop_res, lookup_res, root_scans) = done_rx
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("cold DROP and missing-table lookup must complete within ten seconds");
    drop_res.expect("cold drop");
    assert!(
        root_scans.is_empty(),
        "dropping one cold table must not fingerprint collection rows: {root_scans:?}"
    );
    let err = lookup_res.expect_err("dropped table must be missing");
    assert!(
        err.to_string().contains("dropped_rows")
            && err.to_string().to_ascii_lowercase().contains("not found"),
        "unexpected missing-table error: {err}"
    );
    worker.join().expect("cold drop worker");

    let reopened = open_cold(&options);
    assert!(
        reopened
            .execute_query("SELECT id FROM dropped_rows LIMIT 1")
            .is_err(),
        "targeted metadata publication must preserve drop across reopen"
    );
    assert_eq!(
        q_count(&reopened, "unrelated_rows"),
        Some(Value::Integer(64))
    );
}

#[test]
fn complete_runtime_cold_reopen_restores_unique_secondary_indexes() {
    let dir = tempfile::tempdir().expect("indexed cold boot fixture");
    let options = cold_opts(dir.path().join("indexes.rdb"), 64);
    let seed = RedDBRuntime::with_options(options.clone()).expect("seed");
    exec_all(
        &seed,
        &[
            "CREATE TABLE cold_indexed_rows (id INTEGER, email TEXT)",
            "CREATE UNIQUE INDEX cold_email_unique ON cold_indexed_rows (email) USING HASH",
            "INSERT INTO cold_indexed_rows (id, email) VALUES (1, 'first@example.test')",
            "INSERT INTO cold_indexed_rows (id, email) VALUES (2, 'second@example.test')",
        ],
    );
    let dup = "INSERT INTO cold_indexed_rows (id, email) VALUES (3, 'first@example.test')";
    assert!(
        seed.execute_query(dup).is_err(),
        "source enforces uniqueness"
    );
    seed.flush().expect("indexed checkpoint");
    drop(seed);
    let cold = open_cold(&options);
    let names = cold.db().store().list_collections();
    assert!(
        names.iter().any(|n| n == "red.index.registry"),
        "canonical registry missing: {names:?}"
    );
    assert!(
        names.iter().all(|n| n != "red_index_registry"),
        "legacy registry alias present: {names:?}"
    );
    let mut persisted = false;
    cold.db()
        .store()
        .get_collection("red.index.registry")
        .expect("registry")
        .try_for_each_entity(64 * 1024, |entity| {
            if let EntityData::Row(row) = &entity.data {
                if let Some(named) = &row.named {
                    if named.get("name") == Some(&Value::text("cold_email_unique")) {
                        assert_eq!(
                            named.get("collection"),
                            Some(&Value::text("cold_indexed_rows"))
                        );
                        assert_eq!(named.get("columns"), Some(&Value::text("email")));
                        assert_eq!(named.get("method"), Some(&Value::text("hash")));
                        assert_eq!(named.get("unique"), Some(&Value::Boolean(true)));
                        persisted = true;
                    }
                }
            }
            true
        })
        .expect("physical descriptor read");
    assert!(persisted, "the original unique descriptor must be durable");
    let has_unique = || {
        cold.index_store_ref()
            .list_indices("cold_indexed_rows")
            .iter()
            .any(|i| i.name == "cold_email_unique" && i.unique)
    };
    assert!(
        has_unique(),
        "cold runtime must restore the durable descriptor"
    );
    let err = cold
        .execute_query(dup)
        .err()
        .expect("cold boot must retain unique admission");
    assert!(err.to_string().to_lowercase().contains("unique"), "{err}");
    assert!(has_unique());
    let status = cold
        .index_statuses()
        .into_iter()
        .find(|s| s.collection.as_deref() == Some("cold_indexed_rows") && s.kind == "btree")
        .expect("reopened physical B-tree status");
    assert_eq!(status.lifecycle_state, "ready");
    assert!(
        status.queryable,
        "reopened physical index must remain queryable"
    );
    assert_eq!(q_count(&cold, "cold_indexed_rows"), Some(Value::Integer(2)));
}

#[test]
fn cold_mvcc_indexes_restore_visible_heads_before_and_after_vacuum() {
    let dir = tempfile::tempdir().expect("MVCC index restart fixture");
    let options = cold_opts(dir.path().join("mvcc-indexes.rdb"), 64);
    let seed = RedDBRuntime::with_options(options.clone()).expect("seed");
    exec_all(
        &seed,
        &[
            "CREATE TABLE mvcc_indexed_rows (id TEXT, org_id TEXT, payload TEXT)",
            "CREATE UNIQUE INDEX mvcc_by_id ON mvcc_indexed_rows (id) USING HASH",
            "CREATE INDEX mvcc_by_org ON mvcc_indexed_rows (org_id) USING BTREE",
            "INSERT INTO mvcc_indexed_rows (id, org_id, payload) VALUES ('db-1', 'org-a', 'v0')",
        ],
    );
    for version in 1..=3 {
        exec_all(
            &seed,
            &[
                "BEGIN",
                &format!("UPDATE mvcc_indexed_rows SET payload = 'v{version}' WHERE id = 'db-1'"),
                "COMMIT",
            ],
        );
    }
    let manager = seed
        .db()
        .store()
        .get_collection("mvcc_indexed_rows")
        .expect("seed table");
    assert_eq!(
        manager
            .query_all(|e| e.logical_id() != e.id || e.xmax != 0)
            .len(),
        4,
        "fixture must retain the full physical MVCC chain"
    );
    seed.flush().expect("MVCC checkpoint");
    drop(seed);

    let assert_reads = |rt: &RedDBRuntime, phase: &str| {
        rt.invalidate_result_cache();
        for sql in [
            "SELECT payload FROM mvcc_indexed_rows WHERE id = 'db-1'",
            "SELECT payload FROM mvcc_indexed_rows WHERE org_id >= 'org-a'",
            "SELECT payload FROM mvcc_indexed_rows WHERE payload = 'v3'",
        ] {
            let res = rt
                .execute_query(sql)
                .unwrap_or_else(|e| panic!("{phase}: {sql}: {e}"));
            assert_eq!(res.result.records.len(), 1, "{phase}: {sql}");
            assert_eq!(
                res.result.records[0].get("payload"),
                Some(&Value::text("v3")),
                "{phase}: {sql}"
            );
        }
    };

    let cold = open_cold(&options);
    assert!(cold
        .index_store_ref()
        .hash
        .is_paged("mvcc_indexed_rows", "mvcc_by_id"));
    assert!(cold
        .index_store_ref()
        .paged_btree_lookup(
            "mvcc_indexed_rows",
            &reddb_rql::ast::Filter::Compare {
                field: reddb_rql::ast::FieldRef::column("mvcc_indexed_rows", "org_id"),
                op: reddb_rql::ast::CompareOp::Ge,
                value: Value::text("org-a"),
            }
        )
        .expect("cold BTREE probe")
        .is_some());
    assert_reads(&cold, "cold before scan");
    exec(&cold, "VACUUM mvcc_indexed_rows");
    cold.flush().expect("post-vacuum checkpoint");
    drop(cold);
    assert_reads(&open_cold(&options), "cold after vacuum and reopen");
}

#[test]
fn long_engine_rollout_id_survives_crash_during_checkpoint_publication() {
    const CHILD_PATH: &str = "REDDB_LONG_INDEX_CRASH_PATH";
    const CHILD_HOOK: &str = "REDDB_LONG_INDEX_CRASH_HOOK";
    const AFFECTED_ID: &str = "er_68bcf520c3287be18076c5cd39a1572c680005faa6b290cb43c6f3db94e33dcd";
    let open = |path| open_cold(&cold_opts(path, 64));
    if let Some(path) = std::env::var_os(CHILD_PATH) {
        let rt = open(path.into());
        exec_all(
            &rt,
            &[
                "SET CONFIG runtime.mvcc.autovacuum.enabled = false",
                "BEGIN",
            ],
        );
        exec_p(
            &rt,
            "UPDATE database_engine_rollouts SET status = 'failed' WHERE id = $1",
            &[Value::text(AFFECTED_ID)],
        );
        exec(&rt, "COMMIT");
        std::env::set_var(std::env::var(CHILD_HOOK).expect("child crash hook"), "1");
        rt.checkpoint().expect("checkpoint reaches crash hook");
        panic!("checkpoint crash hook was not reached");
    }

    for (hook, exit_code) in [
        ("REDDB_TEST_EXIT_AFTER_SECONDARY_INDEX_BUILD", 196),
        ("REDDB_TEST_EXIT_AFTER_UNDO_CATALOG_PUBLICATION", 195),
    ] {
        let dir = tempfile::tempdir().expect("crash fixture");
        let path = dir.path().join("index-crash.rdb");
        {
            let rt = open(path.clone());
            exec_all(&rt, &[
                "SET CONFIG runtime.mvcc.autovacuum.enabled = false",
                "CREATE TABLE database_engine_rollouts (id TEXT, status TEXT, org_id TEXT, hash_key TEXT)",
                "CREATE UNIQUE INDEX database_engine_rollouts_id ON database_engine_rollouts (id)",
                "CREATE UNIQUE INDEX database_engine_rollouts_hash ON database_engine_rollouts (hash_key) USING HASH",
                "CREATE INDEX database_engine_rollouts_org ON database_engine_rollouts (org_id) USING BTREE",
            ]);
            for ordinal in 0..9 {
                exec_p(&rt, "INSERT INTO database_engine_rollouts (id,status,org_id,hash_key) VALUES ($1,'complete','org-other',$2)",
                    &[Value::text(format!("er_{ordinal:064x}")), Value::text(format!("hash-{ordinal}"))]);
            }
            exec_p(&rt, "INSERT INTO database_engine_rollouts (id,status,org_id,hash_key) VALUES ($1,'running','org-a','hash-affected')", &[Value::text(AFFECTED_ID)]);
            rt.checkpoint().expect("baseline checkpoint");
        }
        run_child(
            "long_engine_rollout_id_survives_crash_during_checkpoint_publication",
            &[
                (CHILD_PATH, path.as_os_str()),
                (CHILD_HOOK, std::ffi::OsStr::new(hook)),
            ],
            exit_code,
            hook,
        );
        for phase in ["recovery", "second reopen"] {
            let rt = open(path.clone());
            for (label, sql, expected) in [
                ("range", "SELECT id,status FROM database_engine_rollouts WHERE id >= 'er_' AND id < 'es_' ORDER BY id", 10),
                ("secondary BTREE", "SELECT id,status FROM database_engine_rollouts WHERE org_id >= 'org-a' AND org_id < 'org-b'", 1),
                ("HASH", "SELECT id,status FROM database_engine_rollouts WHERE hash_key = 'hash-affected'", 1),
            ] {
                assert_eq!(q_len(&rt, sql), expected, "{hook}: {phase}: {label}");
            }
            let lit = exec(
                &rt,
                &format!(
                    "SELECT id,status FROM database_engine_rollouts WHERE id = '{AFFECTED_ID}'"
                ),
            );
            assert_eq!(lit.result.records.len(), 1, "{hook}: {phase}: literal");
            assert_eq!(
                lit.result.records[0].get("status"),
                Some(&Value::text("failed")),
                "{hook}: {phase}: literal"
            );
            let par = exec_p(
                &rt,
                "SELECT id,status FROM database_engine_rollouts WHERE id = $1",
                &[Value::text(AFFECTED_ID)],
            );
            assert_eq!(
                par.result.records.len(),
                1,
                "{hook}: {phase}: parameterized"
            );
            assert_eq!(
                par.result.records[0].get("status"),
                Some(&Value::text("failed")),
                "{hook}: {phase}: parameterized"
            );
            assert_eq!(
                q_len(&rt, "SELECT id,status FROM database_engine_rollouts"),
                10,
                "{hook}: {phase}: scan"
            );
            rt.checkpoint().expect("checkpoint recovered state");
        }
    }
}

#[test]
fn cold_open_rejects_incomplete_legacy_indexes_until_checkpoint_rebuilds_them() {
    use crate::storage::compact::scrub_paged;
    use crate::storage::engine::{Pager, PagerConfig};

    const INDEX: &str = "database_engine_rollouts_id";
    const AFFECTED_ID: &str = "er_68bcf520c3287be18076c5cd39a1572c680005faa6b290cb43c6f3db94e33dcd";
    const LITERAL_QUERY: &str = "SELECT id,status FROM database_engine_rollouts WHERE id = 'er_68bcf520c3287be18076c5cd39a1572c680005faa6b290cb43c6f3db94e33dcd'";
    const L2_QUERY: &str = "SELECT status,id FROM database_engine_rollouts WHERE id = 'er_68bcf520c3287be18076c5cd39a1572c680005faa6b290cb43c6f3db94e33dcd'";

    let dir = tempfile::tempdir().expect("legacy index fixture");
    let path = dir.path().join("platform.rdb");
    let options = cold_opts(path.clone(), 64);
    let legacy = crate::storage::unified::store::secondary_index::use_legacy_runtime_secondary_index_identity();
    let target_entity_id = {
        let rt = RedDBRuntime::with_options(options.clone()).expect("seed");
        exec_all(&rt, &[
            "CREATE TABLE database_engine_rollouts (id TEXT, status TEXT)",
            "CREATE UNIQUE INDEX database_engine_rollouts_id ON database_engine_rollouts (id) USING BTREE",
        ]);
        for ordinal in 0..9 {
            exec_p(
                &rt,
                "INSERT INTO database_engine_rollouts (id,status) VALUES ($1,'complete')",
                &[Value::text(format!("er_{ordinal:064x}"))],
            );
        }
        exec_p(
            &rt,
            "INSERT INTO database_engine_rollouts (id,status) VALUES ($1,'running')",
            &[Value::text(AFFECTED_ID)],
        );
        let target = rt
            .db()
            .store()
            .get_collection("database_engine_rollouts")
            .expect("rollouts")
            .query_all(|e| {
                crate::application::ports::entity_row_fields_snapshot(e)
                    .iter()
                    .any(|(n, v)| n == "id" && v.as_text() == Some(AFFECTED_ID))
            })
            .into_iter()
            .next()
            .expect("affected rollout");
        rt.flush().expect("publish seed checkpoint");
        target.id.raw()
    };

    let btree_status = |rt: &RedDBRuntime| {
        rt.index_statuses()
            .into_iter()
            .find(|s| {
                s.collection.as_deref() == Some("database_engine_rollouts") && s.kind == "btree"
            })
            .expect("legacy index status")
    };
    {
        let rt = open_cold(&options);
        let st = btree_status(&rt);
        assert_eq!(st.lifecycle_state, "ready");
        assert!(st.queryable, "legacy v2 fixture must be queryable");
        let eq_name = super::paged_btree_index::equality_storage_name(INDEX);
        rt.db()
            .store()
            .rebuild_secondary_indices_on_next_checkpoint(
                "database_engine_rollouts",
                &[INDEX, eq_name.as_str()],
            );
        let _skip = crate::storage::unified::store::secondary_index::checkpoint_secondary_indices_without_entity("database_engine_rollouts", target_entity_id);
        rt.checkpoint()
            .expect("publish physically valid incomplete v2 indexes");
        rt.graceful_shutdown(false)
            .expect("close incomplete v2 fixture");
    }

    let physical = scrub_paged(&path).expect("physical scrub");
    assert!(
        physical.trees.findings.is_empty(),
        "missing postings must retain valid trees: {:?}",
        physical.trees.findings
    );
    assert!(
        physical.assets_verified,
        "missing postings must leave physical assets valid"
    );

    {
        let rt = open_cold(&options);
        let st = btree_status(&rt);
        assert_eq!(st.lifecycle_state, "ready");
        assert!(
            st.queryable,
            "incomplete v2 artifact remained falsely queryable"
        );
        let findings = rt
            .verify_persisted_indexes("database_engine_rollouts")
            .expect("verify v2");
        assert_eq!(findings.len(), 2, "{findings:?}");
        assert!(findings
            .iter()
            .all(|f| f.index == INDEX && f.reason.contains("missing or invalid posting")));
        assert_eq!(
            q_len(&rt, LITERAL_QUERY),
            0,
            "v2 ordered candidates remained authoritative for literal equality"
        );
        assert_eq!(
            exec_p(
                &rt,
                "SELECT id,status FROM database_engine_rollouts WHERE id = $1",
                &[Value::text(AFFECTED_ID)]
            )
            .result
            .records
            .len(),
            0
        );
        assert_eq!(q_len(&rt, "SELECT id,status FROM database_engine_rollouts WHERE id >= 'er_' AND id < 'es_' ORDER BY id"), 9);
        assert_eq!(
            exec_p(
                &rt,
                "UPDATE database_engine_rollouts SET status = 'missed-v2' WHERE id = $1",
                &[Value::text(AFFECTED_ID)]
            )
            .affected_rows,
            0
        );

        for q in [LITERAL_QUERY, L2_QUERY] {
            assert!(exec(&rt, q).result.records.is_empty(), "{q}");
        }
        let before = rt.result_cache_metrics();
        assert!(exec(&rt, LITERAL_QUERY).result.records.is_empty());
        assert_eq!(
            rt.result_cache_metrics().0,
            before.0 + 1,
            "legacy miss must be cached before lifecycle gate closes"
        );

        // Reads populate L1 only. Drive the sweeper through the pending entries
        // before dropping the L2 fixture from L1.
        let pending = rt.inner.result_blob_entries.read().4.len();
        rt.inner.result_blob_entries.write().5 = Some(std::time::Instant::now());
        for _ in 0..pending {
            rt.promote_volatile_result_cache_entry();
        }
        {
            let mut cache = rt.inner.result_blob_entries.write();
            let lit_key = cache
                .0
                .iter()
                .find_map(|(k, e)| (e.result.query == LITERAL_QUERY).then(|| k.clone()))
                .expect("L1 entry");
            let l2_key = cache
                .0
                .iter()
                .find_map(|(k, e)| (e.result.query == L2_QUERY).then(|| k.clone()))
                .expect("L2 entry");
            assert!(
                !cache.4.contains(&l2_key),
                "L2 fixture must be durably published"
            );
            cache.4.insert(lit_key);
            assert!(cache.0.remove(&l2_key).is_some());
            cache.1.retain(|k| k != &l2_key);
            cache.4.remove(&l2_key);
        }

        rt.index_store_ref()
            .mark_collection_non_queryable("database_engine_rollouts");
        let before_fb = rt.result_cache_metrics();
        for q in [LITERAL_QUERY, L2_QUERY] {
            assert_eq!(q_len(&rt, q), 1, "{q}");
        }
        let after_fb = rt.result_cache_metrics();
        assert_eq!((after_fb.0, after_fb.1), (before_fb.0, before_fb.1 + 2));
        rt.graceful_shutdown(false)
            .expect("close incomplete v2 fixture without repair");
    }
    drop(legacy);

    let rt = open_cold(&options);
    // Opening does not checkpoint for optional indexes. Neither v2 tree
    // can serve reads until a checkpoint publishes its replacement.
    let findings = rt
        .verify_persisted_indexes("database_engine_rollouts")
        .expect("verify incompatible indexes");
    assert_eq!(findings.len(), 2, "{findings:?}");
    assert!(findings
        .iter()
        .all(|f| f.index == INDEX && f.reason.contains("missing or incompatible persisted index")));
    for q in [LITERAL_QUERY, L2_QUERY] {
        assert_eq!(q_len(&rt, q), 1, "{q}");
    }
    assert_eq!(q_len(&rt, "SELECT id,status FROM database_engine_rollouts WHERE id >= 'er_' AND id < 'es_' ORDER BY id"), 10);
    assert_eq!(
        q_len(
            &rt,
            &format!("SELECT id,status FROM database_engine_rollouts WHERE id = '{AFFECTED_ID}'")
        ),
        1
    );
    assert_eq!(
        exec_p(
            &rt,
            "SELECT id,status FROM database_engine_rollouts WHERE id = $1",
            &[Value::text(AFFECTED_ID)]
        )
        .result
        .records
        .len(),
        1
    );
    rt.checkpoint().expect("publish compatible indexes");
    let findings = rt
        .verify_persisted_indexes("database_engine_rollouts")
        .expect("verify rebuilt");
    assert!(findings.is_empty(), "{findings:?}");
    assert_eq!(q_len(&rt, LITERAL_QUERY), 1);
    assert_eq!(
        exec_p(
            &rt,
            "UPDATE database_engine_rollouts SET status = 'failed' WHERE id = $1",
            &[Value::text(AFFECTED_ID)]
        )
        .affected_rows,
        1
    );
    rt.graceful_shutdown(false)
        .expect("publish current indexes");
    drop(rt);

    let pager = Pager::open(
        &path,
        PagerConfig {
            read_only: true,
            create: false,
            ..PagerConfig::default()
        },
    )
    .expect("pager");
    let resume = reddb_file::native_resume::decode_catalog_resume(
        pager.read_manifest_page().expect("manifest").content(),
    )
    .expect("decode")
    .expect("catalog");
    let coll = &resume.collections["database_engine_rollouts"];
    let eq_name = super::paged_btree_index::equality_storage_name(INDEX);
    for name in [INDEX, eq_name.as_str()] {
        assert_eq!(
            coll.secondary_indices[name].codec_version,
            crate::storage::unified::store::secondary_index::RUNTIME_SECONDARY_INDEX_CODEC_VERSION,
            "{name}: current generation"
        );
    }
}

#[test]
fn non_queryable_index_lifecycle_invalidates_cached_candidates_and_falls_back_to_scan() {
    const TABLE: &str = "lifecycle_gate_rows";
    const INDEX: &str = "lifecycle_gate_rows_id";
    const TARGET: &str = "row-target";
    const QUERY: &str = "SELECT id,status FROM lifecycle_gate_rows WHERE id = 'row-target'";
    const RANGE_QUERY: &str =
        "SELECT id,status FROM lifecycle_gate_rows WHERE id >= 'row-target' AND id <= 'row-target'";

    let dir = tempfile::tempdir().expect("lifecycle gate directory");
    let options = cold_opts(dir.path().join("lifecycle-gate.rdb"), 64);
    let rt = open_cold(&options);
    exec_all(
        &rt,
        &[
            "CREATE TABLE lifecycle_gate_rows (id TEXT, status TEXT)",
            "CREATE INDEX lifecycle_gate_rows_id ON lifecycle_gate_rows (id) USING BTREE",
            "INSERT INTO lifecycle_gate_rows (id,status) VALUES ('row-other','complete')",
            "INSERT INTO lifecycle_gate_rows (id,status) VALUES ('row-target','running')",
            "SET CONFIG runtime.result_cache.enabled = true",
        ],
    );
    rt.flush().expect("publish lifecycle gate fixture");
    rt.graceful_shutdown(false)
        .expect("close lifecycle gate fixture");
    drop(rt);

    let rt = open_cold(&options);
    assert!(rt
        .index_store_ref()
        .list_indices(TABLE)
        .iter()
        .any(|i| i.name == INDEX));
    assert!(super::query_exec::runtime_indexes_queryable(
        TABLE,
        rt.index_store_ref()
    ));
    assert_eq!(q_len(&rt, QUERY), 1);
    let before = rt.result_cache_metrics();
    assert_eq!(q_len(&rt, QUERY), 1);
    assert_eq!(
        rt.result_cache_metrics().0,
        before.0 + 1,
        "second result must come from result cache"
    );

    let ddl_epoch = rt.ddl_epoch();
    rt.close_runtime_index_collection_gate(TABLE);
    assert!(rt.ddl_epoch() > ddl_epoch, "plan cache was not invalidated");
    assert!(!super::query_exec::runtime_indexes_queryable(
        TABLE,
        rt.index_store_ref()
    ));
    let before_fb = rt.result_cache_metrics();
    assert_eq!(q_len(&rt, QUERY), 1);
    let after_fb = rt.result_cache_metrics();
    assert_eq!((after_fb.0, after_fb.1), (before_fb.0, before_fb.1 + 1));
    assert_eq!(
        exec_p(
            &rt,
            "SELECT id,status FROM lifecycle_gate_rows WHERE id = $1",
            &[Value::text(TARGET)]
        )
        .result
        .records
        .len(),
        1
    );
    assert_eq!(q_len(&rt, RANGE_QUERY), 1);

    let rt = Arc::new(rt);
    let start = Arc::new(std::sync::Barrier::new(7));
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let spawn_op =
        |name: &'static str, op: Box<dyn FnOnce(&RedDBRuntime) -> Result<usize, String> + Send>| {
            let (rt, start, done) = (Arc::clone(&rt), Arc::clone(&start), done_tx.clone());
            std::thread::spawn(move || {
                start.wait();
                done.send((name, op(&rt))).expect("report op result");
            })
        };
    let workers = vec![
        spawn_op(
            "literal",
            Box::new(|r| {
                r.execute_query(QUERY)
                    .map(|v| v.result.records.len())
                    .map_err(|e| e.to_string())
            }),
        ),
        spawn_op(
            "range",
            Box::new(|r| {
                r.execute_query(RANGE_QUERY)
                    .map(|v| v.result.records.len())
                    .map_err(|e| e.to_string())
            }),
        ),
        spawn_op(
            "parameterized",
            Box::new(|r| {
                r.execute_query_with_params(
                    "SELECT id,status FROM lifecycle_gate_rows WHERE id = $1",
                    &[Value::text(TARGET)],
                )
                .map(|v| v.result.records.len())
                .map_err(|e| e.to_string())
            }),
        ),
        spawn_op(
            "update",
            Box::new(|r| {
                r.execute_query_with_params(
                    "UPDATE lifecycle_gate_rows SET status = 'failed' WHERE id = $1",
                    &[Value::text(TARGET)],
                )
                .map(|v| usize::try_from(v.affected_rows).expect("affected"))
                .map_err(|e| e.to_string())
            }),
        ),
        spawn_op(
            "stale",
            Box::new(|r| {
                r.close_runtime_index_collection_gate(TABLE);
                Ok(1)
            }),
        ),
        spawn_op(
            "building",
            Box::new(|r| {
                r.close_runtime_index_collection_gate(TABLE);
                Ok(1)
            }),
        ),
    ];
    drop(done_tx);
    start.wait();
    for _ in 0..6 {
        let (op, res) = done_rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("lifecycle/query race deadlock");
        assert_eq!(res.unwrap_or_else(|e| panic!("{op}: {e}")), 1);
    }
    for w in workers {
        w.join().expect("race worker");
    }
    assert!(!super::query_exec::runtime_indexes_queryable(
        TABLE,
        rt.index_store_ref()
    ));

    let updated = exec_p(
        &rt,
        "SELECT id,status FROM lifecycle_gate_rows WHERE id = $1",
        &[Value::text(TARGET)],
    );
    assert_eq!(updated.result.records.len(), 1);
    assert_eq!(
        updated.result.records[0].get("status"),
        Some(&Value::text("failed"))
    );

    rt.rebuild_runtime_indexes_for_table(TABLE)
        .expect("repair runtime indexes");
    rt.refresh_runtime_index_queryability();
    assert!(super::query_exec::runtime_indexes_queryable(
        TABLE,
        rt.index_store_ref()
    ));
    let repaired = exec(&rt, QUERY);
    assert_eq!(repaired.result.records.len(), 1);
    assert_eq!(
        repaired.result.records[0].get("status"),
        Some(&Value::text("failed"))
    );
    rt.graceful_shutdown(false)
        .expect("close lifecycle gate runtime");
}

#[test]
fn unique_indexes_survive_process_death_during_private_rebuild() {
    const CHILD_PATH: &str = "REDDB_UNIQUE_REBUILD_CRASH_PATH";
    const CHILD_HOOK: &str = "REDDB_TEST_EXIT_DURING_UNIQUE_INDEX_REBUILD";
    const CRASH_EXIT: i32 = 215;
    let open = |path| {
        RedDBRuntime::with_options(
            RedDBOptions::persistent(path).with_memory_budget(128 * 1024 * 1024),
        )
        .expect("open")
    };

    if let Some(path) = std::env::var_os(CHILD_PATH) {
        let rt = open(path.into());
        rt.background_tasks
            .as_ref()
            .expect("background tasks")
            .shutdown();
        assert_eq!(
            rt.index_store_ref()
                .list_indices("unique_rebuild_rows")
                .len(),
            2
        );
        std::env::set_var(CHILD_HOOK, "unique_rebuild_rows");
        rt.rebuild_runtime_indexes_for_table("unique_rebuild_rows")
            .expect("rebuild reaches crash hook");
        panic!("unique rebuild crash hook was not reached");
    }

    let dir = tempfile::tempdir().expect("unique rebuild crash fixture");
    let path = dir.path().join("unique-rebuild.rdb");
    {
        let rt = open(path.clone());
        exec_all(&rt, &[
            "CREATE TABLE unique_rebuild_rows (id INTEGER, email TEXT, payload TEXT)",
            "CREATE UNIQUE INDEX unique_rebuild_id ON unique_rebuild_rows (id) USING HASH",
            "CREATE UNIQUE INDEX unique_rebuild_email ON unique_rebuild_rows (email) USING BTREE",
            "INSERT INTO unique_rebuild_rows (id,email,payload) VALUES (1,'alpha','one'),(2,'beta','two'),(3,'gamma','three')",
        ]);
        rt.checkpoint().expect("baseline checkpoint");
    }
    run_child(
        "unique_indexes_survive_process_death_during_private_rebuild",
        &[(CHILD_PATH, path.as_os_str())],
        CRASH_EXIT,
        "unique rebuild",
    );

    for (phase, rows_before, new_id, new_email) in [
        ("recovery", 3, 4, "delta"),
        ("second reopen", 4, 5, "epsilon"),
    ] {
        let rt = open(path.clone());
        for (sql, payload) in [
            (
                "SELECT payload FROM unique_rebuild_rows WHERE id = 2",
                "two",
            ),
            (
                "SELECT payload FROM unique_rebuild_rows WHERE email = 'gamma'",
                "three",
            ),
        ] {
            let res = exec(&rt, sql);
            assert_eq!(res.result.records.len(), 1, "{phase}: {sql}");
            assert_eq!(
                res.result.records[0].get("payload"),
                Some(&Value::text(payload)),
                "{phase}: {sql}"
            );
        }
        if phase == "second reopen" {
            let res = exec(
                &rt,
                "SELECT payload FROM unique_rebuild_rows WHERE email = 'delta'",
            );
            assert_eq!(res.result.records.len(), 1);
            assert_eq!(
                res.result.records[0].get("payload"),
                Some(&Value::text("after-recovery"))
            );
        }
        for dup in [
            format!("INSERT INTO unique_rebuild_rows (id,email,payload) VALUES (2,'{new_email}-id-probe','duplicate-id')"),
            format!("INSERT INTO unique_rebuild_rows (id,email,payload) VALUES ({},'beta','duplicate-email')", new_id + 100),
        ] {
            let err = rt.execute_query(&dup).err().expect("UNIQUE must reject duplicate after crash");
            assert!(err.to_string().to_lowercase().contains("unique"), "{phase}: {err}");
        }
        assert_eq!(
            q_count(&rt, "unique_rebuild_rows"),
            Some(Value::Integer(rows_before)),
            "{phase}"
        );
        exec(&rt, &format!("INSERT INTO unique_rebuild_rows (id,email,payload) VALUES ({new_id},'{new_email}','after-recovery')"));
        assert_eq!(
            q_count(&rt, "unique_rebuild_rows"),
            Some(Value::Integer(rows_before + 1)),
            "{phase}"
        );
        rt.rebuild_runtime_indexes_for_table("unique_rebuild_rows")
            .expect("rebuild retryable");
        rt.checkpoint().expect("checkpoint recovered indexes");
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
    let open = |path: std::path::PathBuf, mode, bounded| {
        let create = || RedDBRuntime::with_options(cold_opts(path, 64).with_durability_mode(mode));
        let rt = if bounded {
            crate::storage::RedDB::with_disk_residency_for_qualification(create)
        } else {
            create()
        }
        .expect("open runtime");
        rt.background_tasks.as_ref().expect("workers").shutdown();
        rt
    };
    let assert_rows = |rt: &RedDBRuntime, retried: bool| {
        for pred in [
            "id = 1",
            "org_id >= 'org-a' AND org_id < 'org-b'",
            "payload = 'committed'",
        ] {
            let res = exec(
                rt,
                &format!("SELECT id,payload FROM disk_full_rows WHERE {pred}"),
            );
            assert_eq!(res.result.records.len(), 1, "{pred}");
            assert_eq!(
                res.result.records[0].get("payload"),
                Some(&Value::text("committed"))
            );
        }
        assert_eq!(
            q_len(rt, "SELECT id FROM disk_full_rows"),
            if retried { 2 } else { 1 }
        );
        for pred in ["id = 2", "org_id >= 'org-b'"] {
            let res = exec(
                rt,
                &format!("SELECT id,payload FROM disk_full_rows WHERE {pred}"),
            );
            assert_eq!(res.result.records.len(), usize::from(retried));
            if retried {
                assert_eq!(
                    res.result.records[0].get("payload"),
                    Some(&Value::text("retry"))
                );
            }
        }
    };
    if let Some(path) = std::env::var_os(CHILD_PATH) {
        let mode = if std::env::var(CHILD_MODE).expect("mode") == "strict" {
            DurabilityMode::Strict
        } else {
            DurabilityMode::WalDurableGrouped
        };
        let bounded = std::env::var(CHILD_BOUNDED).expect("residency") == "true";
        let rt = open(path.into(), mode, bounded);
        exec_all(
            &rt,
            &[
                "BEGIN",
                "UPDATE disk_full_rows SET payload = 'committed' WHERE id = 1",
                "COMMIT",
            ],
        );
        rt.db().store().test_fail_wal_flush_after(
            std::env::var(CHILD_BYTES)
                .expect("prefix")
                .parse()
                .expect("bytes"),
        );
        let sql = if std::env::var(CHILD_BATCH).expect("batch") == "true" {
            "INSERT INTO disk_full_rows (id,org_id,payload) VALUES (2,'org-b','retry'),(3,'org-c','rejected')"
        } else {
            "INSERT INTO disk_full_rows (id,org_id,payload) VALUES (2,'org-b','retry')"
        };
        let err = rt
            .execute_query(sql)
            .err()
            .expect("disk full must reject INSERT");
        assert!(err.to_string().contains("disk full"), "{err}");
        assert_rows(&rt, false);
        assert!(rt.execute_query(sql).is_err());
        assert!(rt.checkpoint().is_err());
        assert_rows(&rt, false);
        drop(rt);
        std::process::exit(197);
    }

    for (mode_name, mode) in [
        ("strict", DurabilityMode::Strict),
        ("grouped", DurabilityMode::WalDurableGrouped),
    ] {
        for (bytes, batch, bounded) in [false, true].into_iter().flat_map(|b| {
            [(0, false), (17, false), (0, true), (17, true)].map(|(n, ba)| (n, ba, b))
        }) {
            let dir = tempfile::tempdir().expect("disk full fixture");
            let path = dir.path().join("disk-full.rdb");
            {
                let rt = open(path.clone(), mode, bounded);
                exec_all(&rt, &[
                    "SET CONFIG runtime.mvcc.autovacuum.enabled = false",
                    "CREATE TABLE disk_full_rows (id INT, org_id TEXT, payload TEXT)",
                    "CREATE UNIQUE INDEX disk_full_id ON disk_full_rows (id) USING HASH",
                    "CREATE INDEX disk_full_org ON disk_full_rows (org_id) USING BTREE",
                    "INSERT INTO disk_full_rows (id,org_id,payload) VALUES (1,'org-a','original')",
                ]);
                rt.checkpoint().expect("baseline checkpoint");
            }
            let (bs, bat, bnd) = (bytes.to_string(), batch.to_string(), bounded.to_string());
            run_child(
                "disk_full_wal_recovers_committed_rows_and_indexes_before_accepting_retry",
                &[
                    (CHILD_PATH, path.as_os_str()),
                    (CHILD_MODE, std::ffi::OsStr::new(mode_name)),
                    (CHILD_BYTES, std::ffi::OsStr::new(&bs)),
                    (CHILD_BATCH, std::ffi::OsStr::new(&bat)),
                    (CHILD_BOUNDED, std::ffi::OsStr::new(&bnd)),
                ],
                197,
                &format!("{mode_name}/{bytes}/batch={batch}/bounded={bounded}"),
            );
            {
                let rt = open(path.clone(), mode, bounded);
                assert_rows(&rt, false);
                exec(
                    &rt,
                    "INSERT INTO disk_full_rows (id,org_id,payload) VALUES (2,'org-b','retry')",
                );
                assert_rows(&rt, true);
                rt.checkpoint().expect("checkpoint recovered state");
                if bounded {
                    assert!(rt
                        .verify_persisted_indexes("disk_full_rows")
                        .expect("index integrity")
                        .is_empty());
                }
            }
            assert_rows(&open(path.clone(), mode, bounded), true);
        }
    }
}

#[test]
fn disk_full_checkpoint_recovers_pages_catalog_and_indexes() {
    const CHILD_PATH: &str = "REDDB_CHECKPOINT_FULL_PATH";
    const CHILD_TARGET: &str = "REDDB_CHECKPOINT_FULL_TARGET";
    const CHILD_PREFIX: &str = "REDDB_CHECKPOINT_FULL_PREFIX";
    const BY_ORG: &str =
        "SELECT id FROM checkpoint_full_rows WHERE org_id >= 'org-a' AND org_id < 'org-d'";
    let assert_rows = |rt: &RedDBRuntime, failed_page: bool| {
        let by_id = exec(rt, "SELECT payload FROM checkpoint_full_rows WHERE id = 1");
        assert_eq!(by_id.result.records.len(), 1);
        assert_eq!(
            by_id.result.records[0].get("payload"),
            Some(&Value::text("committed"))
        );
        if failed_page {
            // A failed proof mutation fences the damaged generation until recovery.
            let err = rt
                .execute_query(BY_ORG)
                .expect_err("failed page must stay fenced");
            assert!(
                err.to_string()
                    .contains("proof mutation failed; reopen before further access"),
                "{err}"
            );
            return;
        }
        assert_eq!(q_len(rt, BY_ORG), 3);
        assert_eq!(
            q_len(rt, "SELECT id FROM checkpoint_full_rows WHERE id = 4"),
            0
        );
        assert_eq!(q_len(rt, "SELECT id FROM checkpoint_full_rows"), 3);
    };

    if let Some(path) = std::env::var_os(CHILD_PATH) {
        let rt = open_cold_quiet(path.into());
        exec_all(
            &rt,
            &[
                "BEGIN",
                "UPDATE checkpoint_full_rows SET payload = 'committed' WHERE id = 1",
                "INSERT INTO checkpoint_full_rows (id,org_id,payload) VALUES (3,'org-c','new')",
                "COMMIT",
            ],
        );
        let prefix = std::env::var(CHILD_PREFIX).expect("prefix");
        let target = std::env::var(CHILD_TARGET).expect("target");
        match target.as_str() {
            "catalog" => std::env::set_var("REDDB_TEST_CATALOG_HOME_IO_PREFIX", &prefix),
            "page" => crate::storage::engine::pager::test_fail_next_pager_write(
                None,
                prefix.parse().expect("prefix bytes"),
            ),
            target => panic!("unknown checkpoint target {target}"),
        }
        let err = rt.checkpoint().expect_err("disk full must fail checkpoint");
        assert!(
            err.to_string().contains("injected pager disk full"),
            "{err}"
        );
        std::env::remove_var("REDDB_TEST_CATALOG_HOME_IO_PREFIX");
        assert!(rt
            .checkpoint()
            .expect_err("requires reopen")
            .to_string()
            .contains("reopen"));
        assert!(rt.execute_query("INSERT INTO checkpoint_full_rows (id,org_id,payload) VALUES (4,'org-d','rejected')").expect_err("fenced").to_string().contains("reopen"));
        assert_rows(&rt, target == "page");
        drop(rt);
        std::process::exit(198);
    }

    for target in ["page", "catalog"] {
        for prefix_bytes in [0, 17] {
            let dir = tempfile::tempdir().expect("checkpoint full fixture");
            let path = dir.path().join("checkpoint-full.rdb");
            {
                let rt = open_cold_quiet(path.clone());
                exec_all(&rt, &[
                    "SET CONFIG runtime.mvcc.autovacuum.enabled = false",
                    "CREATE TABLE checkpoint_full_rows (id INT, org_id TEXT, payload TEXT)",
                    "CREATE UNIQUE INDEX checkpoint_full_id ON checkpoint_full_rows (id) USING HASH",
                    "CREATE INDEX checkpoint_full_org ON checkpoint_full_rows (org_id) USING BTREE",
                    "INSERT INTO checkpoint_full_rows (id,org_id,payload) VALUES (1,'org-a','original'),(2,'org-b','keep')",
                ]);
                rt.checkpoint().expect("baseline checkpoint");
            }
            let ps = prefix_bytes.to_string();
            run_child(
                "disk_full_checkpoint_recovers_pages_catalog_and_indexes",
                &[
                    (CHILD_PATH, path.as_os_str()),
                    (CHILD_TARGET, std::ffi::OsStr::new(target)),
                    (CHILD_PREFIX, std::ffi::OsStr::new(&ps)),
                ],
                198,
                &format!("target={target} prefix={prefix_bytes}"),
            );
            {
                let rt = open_cold_quiet(path.clone());
                assert_rows(&rt, false);
                rt.checkpoint().expect("checkpoint after space returns");
                assert!(rt
                    .verify_persisted_indexes("checkpoint_full_rows")
                    .expect("index integrity")
                    .is_empty());
            }
            assert_rows(&open_cold_quiet(path.clone()), false);
        }
    }
}

/// A published page a delta rewrites in place goes home without a
/// double-write frame: its first image is in the WAL before the file is
/// touched. Tear that home write and stop. Recovery must put the first image
/// back, and replay the rows the checkpoint was writing.
#[test]
fn a_torn_home_write_of_a_rewritten_page_is_undone_by_recovery() {
    const CHILD_PATH: &str = "REDDB_TORN_REWRITE_PATH";
    const CHILD_PAGE: &str = "REDDB_TORN_REWRITE_PAGE";
    let payloads = |rt: &RedDBRuntime| -> Vec<String> {
        let found = (1..=3)
            .map(|id| {
                let rows = exec(
                    rt,
                    &format!("SELECT payload FROM torn_rows WHERE id = {id}"),
                )
                .result
                .records;
                assert_eq!(rows.len(), 1, "id {id}");
                rows[0].get("payload").expect("payload").display_string()
            })
            .collect();
        assert_eq!(q_len(rt, "SELECT id FROM torn_rows"), 3);
        found
    };

    if let Some(path) = std::env::var_os(CHILD_PATH) {
        let rt = open_cold_quiet(path.into());
        exec_all(
            &rt,
            &[
                "UPDATE torn_rows SET payload = 'second' WHERE id = 1",
                "INSERT INTO torn_rows (id,payload) VALUES (3,'third')",
            ],
        );
        let page: u64 = std::env::var(CHILD_PAGE)
            .expect("page")
            .parse()
            .expect("page id");
        crate::storage::engine::pager::test_fail_next_pager_write(
            Some(page * crate::storage::engine::PAGE_SIZE as u64),
            17,
        );
        let err = rt
            .checkpoint()
            .expect_err("torn write must fail checkpoint");
        assert!(
            err.to_string().contains("injected pager disk full"),
            "{err}"
        );
        drop(rt);
        std::process::exit(197);
    }

    let dir = tempfile::tempdir().expect("torn rewrite fixture");
    let path = dir.path().join("torn-rewrite.rdb");
    let page = {
        let rt = open_cold_quiet(path.clone());
        exec_all(
            &rt,
            &[
                "SET CONFIG runtime.mvcc.autovacuum.enabled = false",
                "CREATE TABLE torn_rows (id INT, payload TEXT)",
                "CREATE UNIQUE INDEX torn_rows_id ON torn_rows (id) USING HASH",
                "INSERT INTO torn_rows (id,payload) VALUES (1,'first'),(2,'keep')",
            ],
        );
        rt.checkpoint().expect("baseline checkpoint");
        rt.db()
            .store()
            .get_collection("torn_rows")
            .expect("collection")
            .backing_root_page()
            .expect("rows on disk")
    };
    let ps = page.to_string();
    run_child(
        "a_torn_home_write_of_a_rewritten_page_is_undone_by_recovery",
        &[
            (CHILD_PATH, path.as_os_str()),
            (CHILD_PAGE, std::ffi::OsStr::new(&ps)),
        ],
        197,
        "torn rewrite",
    );
    {
        use std::io::{Read, Seek, SeekFrom};
        let mut file = std::fs::File::open(&path).expect("database file");
        let mut image = [0_u8; crate::storage::engine::PAGE_SIZE];
        file.seek(SeekFrom::Start(
            u64::from(page) * crate::storage::engine::PAGE_SIZE as u64,
        ))
        .expect("seek");
        file.read_exact(&mut image).expect("page");
        assert!(
            crate::storage::engine::Page::from_bytes(image)
                .verify_checksum()
                .is_err(),
            "the home write was not torn"
        );
    }
    {
        let rt = open_cold_quiet(path.clone());
        assert_eq!(payloads(&rt), ["'second'", "'keep'", "'third'"]);
        rt.checkpoint().expect("checkpoint after recovery");
        assert!(rt
            .verify_persisted_indexes("torn_rows")
            .expect("index integrity")
            .is_empty());
    }
    assert_eq!(
        payloads(&open_cold_quiet(path.clone())),
        ["'second'", "'keep'", "'third'"]
    );
}

#[test]
fn repeated_cold_boot_reuses_published_index_pages() {
    let dir = tempfile::tempdir().expect("cold growth fixture");
    let path = dir.path().join("cold-growth.rdb");
    let options = cold_opts(path.clone(), 64);
    let seed = RedDBRuntime::with_options(options.clone()).expect("seed");
    exec_all(
        &seed,
        &[
            "CREATE TABLE cold_growth_rows (id INTEGER, email TEXT)",
            "CREATE UNIQUE INDEX cold_growth_email ON cold_growth_rows (email) USING HASH",
        ],
    );
    for id in 0..512 {
        exec_p(
            &seed,
            "INSERT INTO cold_growth_rows (id, email) VALUES ($1, $2)",
            &[
                Value::Integer(id),
                Value::text(format!("cold-growth-{id:04}@example.test")),
            ],
        );
    }
    seed.flush().expect("seed checkpoint");
    drop(seed);

    let (mut warmed_pages, mut warmed_bytes) = (0, 0);
    for boot in 0..8 {
        let rt = open_cold(&options);
        assert_eq!(q_count(&rt, "cold_growth_rows"), Some(Value::Integer(512)));
        rt.flush().expect("cold checkpoint");
        let pages = rt
            .db()
            .store()
            .pager()
            .expect("paged store")
            .page_count()
            .expect("page count");
        let bytes = std::fs::metadata(&path).expect("database file").len();
        if boot == 2 {
            (warmed_pages, warmed_bytes) = (pages, bytes);
        } else if boot > 2 {
            assert!(
                pages <= warmed_pages + 32,
                "grew from {warmed_pages} to {pages} pages at boot {boot}"
            );
            assert!(
                bytes <= warmed_bytes + 32 * crate::storage::engine::PAGE_SIZE as u64,
                "grew from {warmed_bytes} to {bytes} bytes at boot {boot}"
            );
        }
    }
}

#[test]
fn cold_hash_indexes_do_not_retain_a_posting_map_on_reopen() {
    let dir = tempfile::tempdir().expect("paged hash fixture");
    let options = cold_opts(dir.path().join("hash.rdb"), 64);
    let seed = RedDBRuntime::with_options(options.clone()).expect("seed");
    exec_all(
        &seed,
        &[
            "CREATE TABLE paged_hash_rows (id INTEGER, email TEXT)",
            "CREATE UNIQUE INDEX paged_email ON paged_hash_rows (email) USING HASH",
        ],
    );
    for id in 1..=128 {
        exec_p(
            &seed,
            "INSERT INTO paged_hash_rows (id, email) VALUES ($1, $2)",
            &[
                Value::Integer(id),
                Value::text(format!("{id}-{}", "x".repeat(256))),
            ],
        );
    }
    seed.flush().expect("seed checkpoint");
    drop(seed);
    for _ in 0..2 {
        let rt = open_cold(&options);
        let bytes = rt.index_store_ref().hash.memory_bytes();
        eprintln!("cold HASH metadata bytes: {bytes}");
        assert!(
            bytes < 8192,
            "cold HASH retains {bytes} bytes for 128 postings"
        );
        let res = exec_p(
            &rt,
            "SELECT id FROM paged_hash_rows WHERE email = $1",
            &[Value::text(format!("128-{}", "x".repeat(256)))],
        );
        assert_eq!(res.result.records.len(), 1);
        assert_eq!(res.result.records[0].get("id"), Some(&Value::Integer(128)));
        rt.flush().expect("checkpoint");
    }
}

#[test]
fn cold_secondary_index_history_and_null_keys_survive_reopen() {
    for method in ["HASH", "BTREE"] {
        let dir = tempfile::tempdir().expect("cold index history");
        let options = cold_opts(dir.path().join("history.rdb"), 64);
        let seed = RedDBRuntime::with_options(options.clone()).expect("seed");
        exec_all(
            &seed,
            &[
                "CREATE TABLE cold_index_history (id INTEGER, tenant_id INTEGER, email TEXT)",
                "CREATE INDEX reused_index ON cold_index_history (tenant_id) USING HASH",
                "DROP INDEX reused_index ON cold_index_history",
                "INSERT INTO cold_index_history (id, tenant_id, email) VALUES (1, 10, 'one')",
                "INSERT INTO cold_index_history (id, tenant_id, email) VALUES (2, 20, 'one')",
                "INSERT INTO cold_index_history (id, tenant_id, email) VALUES (3, 10, NULL)",
                "INSERT INTO cold_index_history (id, tenant_id, email) VALUES (4, 10, NULL)",
            ],
        );
        exec(&seed, &format!("CREATE UNIQUE INDEX reused_index ON cold_index_history (tenant_id, email) USING {method}"));
        seed.flush().expect("checkpoint");
        drop(seed);
        let cold = open_cold(&options);
        let registered = cold.index_store_ref().list_indices("cold_index_history");
        let index = registered
            .iter()
            .find(|i| i.name == "reused_index")
            .expect("latest descriptor");
        assert_eq!(index.columns, ["tenant_id", "email"]);
        assert!(index.unique);
        assert!(cold
            .execute_query(
                "INSERT INTO cold_index_history (id, tenant_id, email) VALUES (5, 10, 'one')"
            )
            .is_err());
        exec_all(
            &cold,
            &[
                "INSERT INTO cold_index_history (id, tenant_id, email) VALUES (6, 10, NULL)",
                "INSERT INTO cold_index_history (id, tenant_id, email) VALUES (7, 30, 'one')",
                "BEGIN",
                "UPDATE cold_index_history SET email = 'pending' WHERE id = 7",
                "ROLLBACK",
                "UPDATE cold_index_history SET email = 'changed' WHERE id = 1",
                "DELETE FROM cold_index_history WHERE id = 2",
                "INSERT INTO cold_index_history (id, tenant_id, email) VALUES (8, 20, 'one')",
                "INSERT INTO cold_index_history (id, tenant_id, email) VALUES (9, 10, 'one')",
            ],
        );
        cold.flush().expect("checkpoint");
        drop(cold);
        let reopened = open_cold(&options);
        for (tenant, email) in [(10, "one"), (20, "one"), (30, "one"), (10, "changed")] {
            let dup = format!("INSERT INTO cold_index_history (id, tenant_id, email) VALUES (100, {tenant}, '{email}')");
            let err = reopened
                .execute_query(&dup)
                .err()
                .expect("restored UNIQUE must reject duplicate");
            assert!(
                err.to_string().to_lowercase().contains("unique"),
                "{method}: {err}"
            );
        }
        assert_eq!(
            q_count(&reopened, "cold_index_history"),
            Some(Value::Integer(7))
        );
    }
}

#[test]
fn cold_index_backfill_failure_preserves_complete_indexes_and_is_retryable() {
    struct FailSecondPass {
        source: Arc<dyn CollectionRead + Send + Sync>,
        opened: AtomicUsize,
    }
    impl CollectionRead for FailSecondPass {
        fn get_record(
            &self,
            id: EntityId,
            limit: usize,
        ) -> Result<Option<EncodedRecord>, crate::storage::StoreError> {
            self.source.get_record(id, limit)
        }
        fn cursor(&self) -> Result<Box<dyn CollectionCursor + '_>, crate::storage::StoreError> {
            if self.opened.fetch_add(1, Ordering::SeqCst) == 1 {
                return Err(crate::storage::StoreError::Io(std::io::Error::other(
                    "injected index backfill failure",
                )));
            }
            self.source.cursor()
        }
        fn owned_cursor(&self) -> Result<Box<dyn CollectionCursor>, crate::storage::StoreError> {
            self.source.owned_cursor()
        }
    }
    for method in ["HASH", "BTREE", "BITMAP"] {
        let (_dir, rt) = runtime();
        exec_all(
            &rt,
            &[
                "CREATE TABLE cold_index_retry (id INTEGER, score INTEGER)",
                "INSERT INTO cold_index_retry (id, score) VALUES (1, 10)",
                "INSERT INTO cold_index_retry (id, score) VALUES (2, 20)",
            ],
        );
        exec(
            &rt,
            &format!("CREATE INDEX retry_index ON cold_index_retry (score) USING {method}"),
        );
        rt.flush().expect("checkpoint");
        let store = rt.db().store();
        let root = store
            .collection_root_page("cold_index_retry")
            .expect("root");
        let source = Arc::new(FailSecondPass {
            source: Arc::new(PagedCollection::new(Arc::new(BTree::with_root(
                Arc::clone(store.pager().expect("pager")),
                root,
            )))),
            opened: AtomicUsize::new(0),
        });
        store
            .get_collection("cold_index_retry")
            .expect("table")
            .install_backing(source.clone(), root, store.format_version(), 1024 * 1024, 2);
        let before = rt.index_store_ref().memory_bytes();
        let err = rt
            .rebuild_runtime_indexes_for_table("cold_index_retry")
            .expect_err("second pass fails");
        assert!(
            err.to_string().contains("injected index backfill failure"),
            "{err}"
        );
        assert_eq!(
            rt.index_store_ref().memory_bytes(),
            before,
            "old physical indexes survive"
        );
        assert!(rt
            .index_store_ref()
            .list_indices("cold_index_retry")
            .iter()
            .any(|i| i.name == "retry_index"));
        rt.rebuild_runtime_indexes_for_table("cold_index_retry")
            .expect("retry backfill");
        let res = exec(&rt, "SELECT id FROM cold_index_retry WHERE score = 20");
        assert_eq!(res.result.records.len(), 1);
        assert_eq!(res.result.records[0].get("id"), Some(&Value::Integer(2)));
        rt.refresh_memory_accounting();
        let avail = rt
            .memory_accounting()
            .budget()
            .resolved_bytes
            .saturating_sub(rt.memory_accounting().total_used_bytes());
        let reservation = rt
            .admit_non_evictable_growth(
                crate::storage::memory_pools::MemoryPool::IndexMemory,
                "test index workspace denial",
                avail.saturating_sub(1024),
            )
            .expect("occupy headroom");
        let (before, opened) = (
            rt.index_store_ref().memory_bytes(),
            source.opened.load(Ordering::SeqCst),
        );
        let err = rt
            .rebuild_runtime_indexes_for_table("cold_index_retry")
            .expect_err("workspace denied");
        assert!(err.to_string().contains("memory budget"), "{err}");
        assert_eq!(source.opened.load(Ordering::SeqCst), opened);
        assert_eq!(rt.index_store_ref().memory_bytes(), before);
        drop(reservation);
        rt.rebuild_runtime_indexes_for_table("cold_index_retry")
            .expect("retry after headroom release");
    }
}

fn install_cold(rt: &RedDBRuntime, collection: &str, read_bytes_max: usize) {
    let store = rt.db().store();
    let manager = store.get_collection(collection).expect("collection");
    let root = store
        .collection_root_page(collection)
        .expect("published root");
    let tree = BTree::with_root(Arc::clone(store.pager().expect("pager")), root);
    manager.install_backing(
        Arc::new(PagedCollection::new(Arc::new(tree))),
        root,
        store.format_version(),
        read_bytes_max,
        manager.count() as u64,
    );
}

fn install_indexed_cold(rt: &RedDBRuntime, collection: &str, read_bytes_max: usize) {
    let store = rt.db().store();
    let manager = store.get_collection(collection).expect("collection");
    let pager = Arc::clone(store.pager().expect("pager"));
    let (keys, data) = (
        Arc::new(BTree::new(Arc::clone(&pager))),
        Arc::new(BTree::new(Arc::clone(&pager))),
    );
    let root = store
        .collection_root_page(collection)
        .expect("published root");
    let published = PagedCollection::new(Arc::new(BTree::with_root(pager, root)));
    let mut cursor = published.scan().expect("published cursor");
    while let Some(record) = cursor.next_record(usize::MAX).expect("published record") {
        let (entity, _) = record
            .decode(store.format_version())
            .expect("native record");
        if let Some(key) = reddb_engine::storage::segment_key_lookup::SegmentKeyLookup::key(&entity)
        {
            let fp = reddb_file::native_key_index::fingerprint(key);
            keys.insert(
                &reddb_file::native_key_index::encode_candidate(&fp, entity.id.raw()),
                &[],
            )
            .expect("key candidate");
        }
        data.insert(&record.id.raw().to_be_bytes(), &record.bytes)
            .expect("private base");
    }
    let root = data.root_page_id();
    manager.install_backing(
        Arc::new(PagedCollection::with_key_index(data, keys)),
        root,
        store.format_version(),
        read_bytes_max,
        manager.count() as u64,
    );
}

fn insert_unrelated_overlay(rt: &RedDBRuntime, collection: &str) {
    let mut entity = UnifiedEntity::table_row(EntityId::new(0), collection, 0, vec![]);
    entity.data = EntityData::Row(RowData::with_names(
        vec![
            Value::text("unrelated-overlay"),
            Value::text("x".repeat(32 * 1024)),
        ],
        vec!["key".into(), "value".into()],
    ));
    rt.db()
        .store()
        .insert_auto(collection, entity)
        .expect("dirty unrelated row");
}

fn observe(rt: &RedDBRuntime, query: &str) -> Vec<BTreeMap<String, Value>> {
    rt.invalidate_result_cache();
    exec(rt, query)
        .result
        .records
        .iter()
        .map(|row| {
            row.iter_fields()
                .map(|(k, v)| (k.to_string(), v.clone()))
                .collect()
        })
        .collect()
}

fn assert_all_err(rt: &RedDBRuntime, queries: &[&str], msg: &str) {
    for &sql in queries {
        rt.invalidate_result_cache();
        assert!(rt.execute_query(sql).is_err(), "{msg}: {sql}");
    }
}

fn assert_all_observe(
    rt: &RedDBRuntime,
    queries: &[&str],
    expected: &[Vec<BTreeMap<String, Value>>],
    msg: &str,
) {
    for (&sql, exp) in queries.iter().zip(expected) {
        assert_eq!(&observe(rt, sql), exp, "{msg}: {sql}");
    }
}

#[test]
fn cold_indexed_config_history_skips_unrelated_base_and_dirty_payloads() {
    let (_dir, rt) = runtime();
    exec_all(
        &rt,
        &[
            &format!(
                "PUT CONFIG settings unrelated = '{}'",
                "x".repeat(32 * 1024)
            ),
            "PUT CONFIG settings wanted = 'first'",
            "ROTATE CONFIG settings wanted = 'second'",
        ],
    );
    let expected = observe(&rt, "HISTORY CONFIG settings wanted");
    assert_eq!(expected.len(), 2);
    rt.db().store().persist().expect("publish config");
    install_indexed_cold(&rt, "settings", 8192);
    insert_unrelated_overlay(&rt, "settings");
    assert_eq!(observe(&rt, "HISTORY CONFIG settings wanted"), expected);
    exec(&rt, "PUT CONFIG settings wanted = 'third'");
    assert_eq!(observe(&rt, "HISTORY CONFIG settings wanted").len(), 3);
    rt.invalidate_result_cache();
    assert!(rt.execute_query("GET CONFIG settings unrelated").is_err());
}

#[test]
fn cold_indexed_store_config_reads_and_replaces_only_the_target_key() {
    let (_dir, rt) = runtime();
    let store = rt.db().store();
    store
        .try_set_config_tree(
            "fixture",
            &crate::serde_json::json!({ "unrelated": "x".repeat(32 * 1024), "wanted": "first" }),
        )
        .expect("seed");
    store.persist().expect("publish");
    install_indexed_cold(&rt, "red.config", 4096);
    insert_unrelated_overlay(&rt, "red.config");
    assert_eq!(
        store.try_get_config("fixture.wanted").expect("small"),
        Some(Value::text("first"))
    );
    assert_eq!(
        store.try_get_config("fixture.absent").expect("absent"),
        None
    );
    store
        .try_set_config_tree("fixture.wanted", &crate::serde_json::json!("second"))
        .expect("replace");
    assert_eq!(
        store.try_get_config("fixture.wanted").expect("new"),
        Some(Value::text("second"))
    );
    assert!(store.try_get_config("fixture.unrelated").is_err());
}

#[test]
fn cold_indexed_vault_history_retains_metadata_and_tenant_scope() {
    let (_dir, rt) = runtime_with_vault(false);
    let store = rt.db().store();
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
    exec_all(
        &rt,
        &[
            "CREATE VAULT secrets WITH OWN MASTER KEY",
            &format!("VAULT PUT secrets.unrelated = '{large}'"),
            "VAULT PUT secrets.wanted = 'first' TAGS [scope:prod]",
            "ROTATE VAULT secrets.wanted = 'second' TAGS [scope:prod]",
            "WITHIN TENANT 'another' VAULT PUT secrets.wanted = 'tenant-only'",
        ],
    );
    let queries = [
        "VAULT HISTORY secrets.wanted",
        "VAULT GET secrets.wanted",
        "VAULT REVEAL secrets.wanted",
        "WITHIN TENANT 'another' VAULT HISTORY secrets.wanted",
    ];
    let expected: Vec<_> = queries.iter().map(|sql| observe(&rt, sql)).collect();
    assert_eq!((expected[0].len(), expected[3].len()), (2, 1));
    store.persist().expect("publish encrypted vault");
    install_indexed_cold(&rt, "secrets", 4096);
    insert_unrelated_overlay(&rt, "secrets");
    let manager = store.get_collection("secrets").expect("secrets");
    assert!(manager
        .try_paged_key_physical_cursor("unrelated")
        .expect("cursor")
        .expect("cold")
        .next()
        .expect("row")
        .is_err());
    rt.invalidate_result_cache();
    assert!(
        rt.execute_query("VAULT REVEAL secrets.unrelated").is_err(),
        "before rotation"
    );
    assert_all_observe(&rt, &queries, &expected, "indexed vault");
    exec(
        &rt,
        "ROTATE VAULT secrets.wanted = 'third' TAGS [scope:prod]",
    );
    assert_eq!(observe(&rt, "VAULT HISTORY secrets.wanted").len(), 3);
    rt.invalidate_result_cache();
    assert!(manager.has_backing(), "rotation must retain cold backing");
    assert!(
        rt.execute_query("VAULT REVEAL secrets.unrelated").is_err(),
        "after rotation"
    );
}

#[test]
fn cold_vault_compressed_plaintext_must_fit_the_read_allowance() {
    let (_dir, rt) = runtime_with_vault(false);
    let store = rt.db().store();
    exec(&rt, "CREATE VAULT packed WITH OWN MASTER KEY");
    exec(
        &rt,
        &format!("VAULT PUT packed.large = '{}'", "x".repeat(32 * 1024)),
    );
    let expected = observe(&rt, "VAULT REVEAL packed.large");
    assert_eq!(
        expected[0].get("value"),
        Some(&Value::text("x".repeat(32 * 1024)))
    );
    store.persist().expect("publish sealed value");
    install_indexed_cold(&rt, "packed", 4096);
    let record = store
        .get_collection("packed")
        .expect("packed")
        .try_paged_key_physical_cursor("large")
        .expect("cursor")
        .expect("cold")
        .next()
        .expect("sealed")
        .expect("fits 4 KiB");
    assert!(
        matches!(record.0.data.as_row().and_then(|r| r.get_field("value")), Some(Value::Secret(b)) if b.len() < 512)
    );
    rt.invalidate_result_cache();
    let err = rt
        .execute_query("VAULT REVEAL packed.large")
        .err()
        .expect("32 KiB must not expand within 4 KiB");
    assert!(err.to_string().contains("read memory limit"), "{err}");
    install_indexed_cold(&rt, "packed", 128 * 1024);
    assert_eq!(observe(&rt, "VAULT REVEAL packed.large"), expected);
}

#[test]
fn cold_config_reads_preserve_history_tombstones_and_failures() {
    let (_dir, rt) = runtime();
    exec_all(
        &rt,
        &[
            "PUT CONFIG cold_settings theme = 'dark'",
            "PUT CONFIG cold_settings theme = 'light'",
            "ROTATE CONFIG cold_settings theme = 'blue'",
            "PUT CONFIG cold_settings removed = 'old'",
            "DELETE CONFIG cold_settings removed",
        ],
    );
    let queries = [
        "GET CONFIG cold_settings theme",
        "HISTORY CONFIG cold_settings theme",
        "LIST CONFIG cold_settings",
        "LIST CONFIG cold_settings PREFIX 'th'",
        "LIST CONFIG cold_settings PREFIX 'absent'",
        "GET CONFIG cold_settings removed",
    ];
    let expected: Vec<_> = queries.iter().map(|sql| observe(&rt, sql)).collect();
    assert_eq!(expected[1].len(), 3);
    rt.db().store().persist().expect("publish config history");
    install_cold(&rt, "cold_settings", 128 * 1024);
    assert_all_observe(&rt, &queries, &expected, "cold config");
    install_cold(&rt, "cold_settings", 1);
    assert_all_err(&rt, &queries, "failed reads must not return empty history");
    assert!(rt
        .execute_query("PUT CONFIG cold_settings theme = 'lost-history'")
        .is_err());
    assert_eq!(
        rt.db()
            .store()
            .get_collection("cold_settings")
            .expect("settings")
            .count(),
        5
    );
}

#[test]
fn cold_vault_reads_preserve_encrypted_history_and_export() {
    let (_dir, rt) = runtime_with_vault(false);
    let store = rt.db().store();
    exec_all(
        &rt,
        &[
            "CREATE VAULT cold_secrets WITH OWN MASTER KEY",
            "VAULT PUT cold_secrets.api_key = 'synthetic-first' TAGS [scope:prod]",
            "ROTATE VAULT cold_secrets.api_key = 'synthetic-second' TAGS [scope:prod]",
            "VAULT PUT cold_secrets.removed = 'synthetic-removed'",
            "VAULT DELETE cold_secrets.removed",
        ],
    );
    let queries = [
        "VAULT GET cold_secrets.api_key",
        "VAULT HISTORY cold_secrets.api_key",
        "LIST VAULT cold_secrets",
        "LIST VAULT cold_secrets PREFIX 'api'",
        "VAULT REVEAL cold_secrets.api_key",
    ];
    let expected: Vec<_> = queries.iter().map(|sql| observe(&rt, sql)).collect();
    assert_eq!(expected[1].len(), 2);
    let encrypted = rt
        .export_vault_collection_records("cold_secrets")
        .expect("resident export");
    assert_eq!(encrypted.len(), 4);
    store.persist().expect("publish vault history");
    install_cold(&rt, "cold_secrets", 128 * 1024);
    assert_all_observe(&rt, &queries, &expected, "cold vault");
    assert_eq!(
        rt.export_vault_collection_records("cold_secrets")
            .expect("cold export"),
        encrypted
    );
    install_cold(&rt, "cold_secrets", 1);
    assert_all_err(&rt, &queries, "failed reads must not return absent secrets");
    assert!(rt.export_vault_collection_records("cold_secrets").is_err());
    assert!(rt
        .execute_query("VAULT PUT cold_secrets.api_key = 'lost-history'")
        .is_err());
    assert_eq!(
        store
            .get_collection("cold_secrets")
            .expect("secrets")
            .count(),
        4
    );
}

#[test]
fn cold_store_config_reads_and_idempotent_boot_reseed() {
    let (_dir, rt) = runtime();
    let store = rt.db().store();
    let marker = crate::serde_json::json!(true);
    assert_eq!(
        store.set_config_tree("system.bootstrap.completed", &marker),
        1
    );
    assert_eq!(
        store.get_config("system.bootstrap.completed"),
        Some(Value::Boolean(true))
    );
    store.persist().expect("publish");
    install_cold(&rt, "red.config", 128 * 1024);
    assert_eq!(
        store.get_config("system.bootstrap.completed"),
        Some(Value::Boolean(true))
    );
    let manager = store.get_collection("red.config").expect("config");
    let count = manager.count();
    assert_eq!(
        store.set_config_tree("system.bootstrap.completed", &marker),
        1
    );
    assert_eq!(
        manager.count(),
        count,
        "boot reseeding must not duplicate paged config"
    );
    install_cold(&rt, "red.config", 1);
    assert!(store.try_get_config("system.bootstrap.completed").is_err());
    assert!(store
        .try_set_config_tree("system.bootstrap.completed", &marker)
        .is_err());
    assert_eq!(
        manager.count(),
        count,
        "failed config scans must not mutate boot state"
    );
}

#[test]
fn cold_vcs_settings_keep_listing_opt_out_and_idempotent_reenable() {
    let (_dir, rt) = runtime();
    for coll in ["first_history", "second_history"] {
        rt.vcs_set_versioned(coll, true).expect("opt in");
    }
    let store = rt.db().store();
    store.persist().expect("publish VCS settings");
    let coll = crate::application::vcs_collections::SETTINGS;
    install_cold(&rt, coll, 128 * 1024);
    assert_eq!(
        rt.vcs_list_versioned().expect("list"),
        vec!["first_history", "second_history"]
    );
    rt.vcs_set_versioned("first_history", false)
        .expect("opt out");
    assert!(!rt.vcs_is_versioned("first_history").expect("opt out check"));
    rt.vcs_set_versioned("first_history", true)
        .expect("reenable");
    rt.vcs_set_versioned("first_history", true)
        .expect("idempotent");
    assert_eq!(store.get_collection(coll).expect("settings").count(), 2);
    store.persist().expect("publish changed settings");
    install_cold(&rt, coll, 1);
    assert!(rt.vcs_list_versioned().is_err());
    assert!(rt.vcs_set_versioned("first_history", false).is_err());
    assert_eq!(store.get_collection(coll).expect("settings").count(), 2);
}

#[test]
fn cold_counter_mutations_keep_ttl_and_tags() {
    let (_dir, rt) = runtime();
    exec(
        &rt,
        "KV PUT cold_counters.item = 1 EXPIRE 10m TAGS [scope:prod]",
    );
    let store = rt.db().store();
    store.persist().expect("publish counter");
    install_cold(&rt, "cold_counters", 128 * 1024);
    exec(&rt, "KV INCR cold_counters.item BY 1");
    assert_eq!(
        exec(&rt, "KV CAS cold_counters.item EXPECT 2 SET 3")
            .result
            .records[0]
            .get("ok"),
        Some(&Value::Boolean(true))
    );
    let id = match exec(&rt, "KV GET cold_counters.item").result.records[0].get("rid") {
        Some(Value::UnsignedInteger(id)) => EntityId::new(*id),
        other => panic!("counter identity: {other:?}"),
    };
    let metadata = store
        .get_collection("cold_counters")
        .expect("counter")
        .try_get_metadata(id, 128 * 1024)
        .expect("read")
        .expect("metadata");
    assert_eq!(
        metadata.get("_ttl_ms"),
        Some(&crate::storage::MetadataValue::Int(600_000))
    );
    assert_eq!(
        rt.inner.kv_tag_index.tags_for_key("cold_counters", "item"),
        vec!["scope:prod"]
    );
    store.persist().expect("publish tagged counter");
    install_cold(&rt, "cold_counters", 1);
    let ops = super::impl_kv::KvAtomicOps::new(&rt);
    assert!(ops.try_tags_for_key("cold_counters", "item").is_err());
    assert_eq!(ops.invalidate_tags("cold_counters", &[]).expect("no-op"), 0);
    assert!(ops
        .invalidate_tags("cold_counters", &["scope:prod".into()])
        .is_err());
}

#[test]
fn cold_signed_write_registry_preserves_allowed_signers() {
    let (_dir, rt) = runtime();
    let store = rt.db().store();
    exec(&rt, "CREATE TABLE signed_events (id INTEGER)");
    super::signed_writes_kind::install(&store, "signed_events", &[[7; 32]], "fixture");
    assert_eq!(
        super::signed_writes_kind::registry(&store, "signed_events").allowed_len(),
        1
    );
    store.persist().expect("publish");
    install_cold(&rt, "red.config", 128 * 1024);
    assert_eq!(
        super::signed_writes_kind::registry(&store, "signed_events").allowed_len(),
        1
    );
}

#[test]
fn cold_unreadable_signature_policy_blocks_an_unsigned_insert() {
    let (_dir, rt) = runtime();
    let store = rt.db().store();
    exec(&rt, "CREATE TABLE signed_events (id INTEGER)");
    super::signed_writes_kind::install(&store, "signed_events", &[[7; 32]], "fixture");
    assert!(rt
        .execute_query("INSERT INTO signed_events (id) VALUES (1)")
        .is_err());
    store.persist().expect("publish");
    install_cold(&rt, "red.config", 1);
    let err = rt
        .execute_query("INSERT INTO signed_events (id) VALUES (2)")
        .expect_err("unreadable policy");
    assert!(err.to_string().contains("read memory limit"), "{err}");
    assert!(super::signed_writes_kind::try_is_signed(&store, "signed_events").is_err());
    assert!(super::signed_writes_kind::try_registry(&store, "signed_events").is_err());
    assert!(super::signed_writes_kind::is_signed(
        &store,
        "signed_events"
    ));
    assert_eq!(
        store
            .get_collection("signed_events")
            .expect("events")
            .count(),
        0
    );
}

#[test]
fn cold_vault_listing_keeps_own_pending_version_over_newer_committed_versions() {
    use super::execution_context::{clear_current_connection_id, set_current_connection_id};
    struct Scope;
    impl Drop for Scope {
        fn drop(&mut self) {
            clear_current_connection_id();
        }
    }
    let _scope = Scope;
    let (_dir, rt) = runtime_with_vault(false);
    exec_all(
        &rt,
        &[
            "CREATE VAULT shadow WITH OWN MASTER KEY",
            "VAULT PUT shadow.token = 'initial'",
        ],
    );
    rt.db().store().persist().expect("publish");
    install_indexed_cold(&rt, "shadow", 128 * 1024);
    set_current_connection_id(6001);
    exec_all(
        &rt,
        &[
            "BEGIN ISOLATION LEVEL READ COMMITTED",
            "ROTATE VAULT shadow.token = 'pending'",
        ],
    );
    set_current_connection_id(6002);
    exec_all(
        &rt,
        &[
            "ROTATE VAULT shadow.token = 'committed'",
            "ROTATE VAULT shadow.token = 'committed-newer'",
        ],
    );
    set_current_connection_id(6001);
    assert_eq!(
        observe(&rt, "VAULT REVEAL shadow.token VERSION 3")[0].get("value"),
        Some(&Value::text("committed-newer"))
    );
    assert_eq!(
        observe(&rt, "LIST VAULT shadow PREFIX 'tok'")[0].get("version"),
        Some(&Value::Integer(2))
    );
    assert_eq!(
        observe(&rt, "VAULT REVEAL shadow.token")[0].get("value"),
        Some(&Value::text("pending"))
    );
    exec(&rt, "ROLLBACK");
    assert_eq!(
        observe(&rt, "LIST VAULT shadow")[0].get("version"),
        Some(&Value::Integer(3))
    );
}

#[test]
fn cold_integrity_tombstones_filter_persisted_rows() {
    let (_dir, rt) = runtime();
    exec_all(
        &rt,
        &[
            "CREATE TABLE cold_ingest (value INT)",
            "INSERT INTO cold_ingest (value) VALUES (1), (2), (3)",
        ],
    );
    let rows = exec(&rt, "SELECT * FROM cold_ingest ORDER BY value");
    let hidden = super::integrity_tombstone::record_rid(&rows.result.records[1]).expect("row id");
    let store = rt.db().store();
    let ranges = vec![super::integrity_tombstone::TombstoneRange::new(
        "cold_ingest",
        hidden,
        hidden,
    )];
    store
        .try_set_config_tree(
            super::integrity_tombstone::TOMBSTONE_KEY,
            &crate::serde_json::Value::String(super::integrity_tombstone::serialize_ranges(
                &ranges,
            )),
        )
        .expect("tombstones");
    store.persist().expect("publish");
    install_indexed_cold(&rt, "red.config", 128 * 1024);
    rt.inner
        .integrity_tombstones_state
        .store(0, Ordering::Relaxed);
    rt.invalidate_result_cache();
    let visible = exec(&rt, "SELECT * FROM cold_ingest ORDER BY value");
    assert_eq!(visible.result.records.len(), 2);
    assert_eq!(
        visible.result.records[0].get("value"),
        Some(&Value::Integer(1))
    );
    assert_eq!(
        visible.result.records[1].get("value"),
        Some(&Value::Integer(3))
    );
}

#[test]
fn cold_integrity_read_failure_is_not_cached_as_an_empty_list() {
    let (_dir, rt) = runtime();
    exec_all(
        &rt,
        &[
            "CREATE TABLE cold_ingest (value INT)",
            "INSERT INTO cold_ingest (value) VALUES (1)",
        ],
    );
    let store = rt.db().store();
    store
        .try_set_config_tree(
            super::integrity_tombstone::TOMBSTONE_KEY,
            &crate::serde_json::Value::String("[]".into()),
        )
        .expect("tombstones");
    store.persist().expect("publish");
    install_indexed_cold(&rt, "red.config", 1);
    rt.inner
        .integrity_tombstones_state
        .store(0, Ordering::Relaxed);
    for _ in 0..2 {
        rt.invalidate_result_cache();
        assert!(rt.execute_query("SELECT * FROM cold_ingest").is_err());
        assert_eq!(
            rt.inner.integrity_tombstones_state.load(Ordering::Relaxed),
            0
        );
    }
    install_indexed_cold(&rt, "red.config", 128 * 1024);
    rt.invalidate_result_cache();
    assert_eq!(q_len(&rt, "SELECT * FROM cold_ingest"), 1);
}

#[test]
fn cold_integrity_malformed_persisted_list_refuses_reads() {
    for invalid in [
        crate::serde_json::Value::String("not JSON".into()),
        crate::serde_json::Value::String("[{\"table\":\"cold_ingest\",\"lo\":10}]".into()),
        crate::serde_json::Value::Bool(false),
    ] {
        let (_dir, rt) = runtime();
        exec(&rt, "CREATE TABLE cold_ingest (value INT)");
        let store = rt.db().store();
        store
            .try_set_config_tree(super::integrity_tombstone::TOMBSTONE_KEY, &invalid)
            .expect("seed");
        store.persist().expect("publish");
        install_indexed_cold(&rt, "red.config", 128 * 1024);
        rt.inner
            .integrity_tombstones_state
            .store(0, Ordering::Relaxed);
        assert!(rt.execute_query("SELECT * FROM cold_ingest").is_err());
    }
}

#[test]
fn cold_integrity_persist_failure_is_reported_and_keeps_local_quarantine() {
    let (_dir, rt) = runtime();
    exec_all(
        &rt,
        &[
            "CREATE TABLE cold_ingest (value INT)",
            "INSERT INTO cold_ingest (value) VALUES (1)",
        ],
    );
    let id = super::integrity_tombstone::record_rid(
        &exec(&rt, "SELECT * FROM cold_ingest").result.records[0],
    )
    .expect("id");
    let store = rt.db().store();
    store
        .try_set_config_tree(
            super::integrity_tombstone::TOMBSTONE_KEY,
            &crate::serde_json::Value::String("[]".into()),
        )
        .expect("seed");
    store.persist().expect("publish");
    install_indexed_cold(&rt, "red.config", 1);
    assert!(rt
        .record_integrity_tombstone("cold_ingest", id, id)
        .is_err());
    rt.invalidate_result_cache();
    assert_eq!(q_len(&rt, "SELECT * FROM cold_ingest"), 0);
    assert_eq!(
        rt.integrity_tombstone_ranges().expect("local ranges"),
        vec![super::integrity_tombstone::TombstoneRange::new(
            "cold_ingest",
            id,
            id
        )]
    );
}

#[test]
fn cold_stream_config_keeps_persisted_limits_and_integrity_mode() {
    let (_dir, rt) = runtime();
    let store = rt.db().store();
    for (k, v) in [
        ("stream.snapshot.ttl_ms", crate::serde_json::json!(1234)),
        ("stream.chunk.max_rows", crate::serde_json::json!(7)),
        ("stream.max_global", crate::serde_json::json!(3)),
        ("stream.max_per_principal", crate::serde_json::json!(2)),
        (
            "stream.integrity.default_verify",
            crate::serde_json::json!("sha256"),
        ),
    ] {
        store.try_set_config_tree(k, &v).expect("stream setting");
    }
    store.persist().expect("publish");
    install_indexed_cold(&rt, "red.config", 128 * 1024);
    let config = crate::server::output_stream::StreamConfig::load(&rt).expect("cold stream config");
    assert_eq!(
        config.default_verify,
        super::integrity_tombstone::VerifyMode::Sha256
    );
    assert_eq!(
        (
            config.snapshot_ttl_ms,
            config.chunk_max_rows,
            config.max_global_streams,
            config.max_per_principal_streams
        ),
        (1234, 7, 3, 2)
    );
    let lease = crate::server::output_stream::open_stream(
        config,
        0,
        false,
        &crate::server::output_stream::SystemClock,
    )
    .expect("lease");
    store
        .try_set_config_tree(
            "stream.chunk.max_rows",
            &crate::serde_json::Value::Integer(1),
        )
        .expect("update");
    assert_eq!(lease.config.chunk_max_rows, 7);
    assert_eq!(
        crate::server::output_stream::StreamConfig::load(&rt)
            .expect("next")
            .chunk_max_rows,
        1
    );
}

#[test]
fn cold_stream_config_read_failure_remains_retryable() {
    let (_dir, rt) = runtime();
    let store = rt.db().store();
    store
        .try_set_config_tree(
            "stream.integrity.default_verify",
            &crate::serde_json::Value::String("sha256".into()),
        )
        .expect("seed");
    store.persist().expect("publish");
    install_indexed_cold(&rt, "red.config", 1);
    assert!(crate::server::output_stream::StreamConfig::load(&rt).is_err());
    install_indexed_cold(&rt, "red.config", 128 * 1024);
    assert_eq!(
        crate::server::output_stream::StreamConfig::load(&rt)
            .expect("recover")
            .default_verify,
        super::integrity_tombstone::VerifyMode::Sha256
    );
}

#[test]
fn cold_stream_config_rejects_invalid_limits_and_verification_modes() {
    for (key, value) in [
        ("stream.max_global", crate::serde_json::Value::Bool(true)),
        (
            "stream.chunk.max_rows",
            crate::serde_json::Value::Integer(-1),
        ),
        (
            "stream.snapshot.ttl_ms",
            crate::serde_json::Value::String("not-a-number".into()),
        ),
        (
            "stream.integrity.default_verify",
            crate::serde_json::Value::String("unknown".into()),
        ),
        (
            "stream.integrity.default_verify",
            crate::serde_json::Value::Bool(false),
        ),
    ] {
        let (_dir, rt) = runtime();
        let store = rt.db().store();
        store.try_set_config_tree(key, &value).expect("seed");
        store.persist().expect("publish");
        install_indexed_cold(&rt, "red.config", 128 * 1024);
        let err =
            crate::server::output_stream::StreamConfig::load(&rt).expect_err("must reject invalid");
        assert!(err.to_string().contains(key), "{err}");
    }
}

#[tokio::test]
async fn cold_stream_config_redwire_refuses_before_open_ack() {
    use crate::wire::redwire::output_stream::{parse_open_stream, run_output_stream, FrameTx};
    let (_dir, rt) = runtime();
    let store = rt.db().store();
    store
        .try_set_config_tree(
            "stream.integrity.default_verify",
            &crate::serde_json::Value::String("sha256".into()),
        )
        .expect("seed");
    store.persist().expect("publish");
    install_indexed_cold(&rt, "red.config", 1);
    let (send, mut receive) = tokio::sync::mpsc::channel(8);
    let (_cancel, cancel) = tokio::sync::oneshot::channel();
    let rt = Arc::new(rt);
    run_output_stream(
        Arc::clone(&rt),
        37,
        11,
        parse_open_stream(br#"{"sql":"SELECT 1"}"#).expect("open request"),
        false,
        cancel,
        FrameTx::new(send, rt),
        crate::application::OperationContext::read_only("fixture"),
        crate::auth::Role::Read,
    )
    .await;
    let bytes = receive.recv().await.expect("error frame");
    let (frame, consumed) = reddb_wire::redwire::decode_frame(&bytes).expect("decode");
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
    assert!(receive.recv().await.is_none());
}

#[test]
fn cold_chain_tip_does_not_disappear_with_persisted_rows() {
    let (_dir, rt) = runtime();
    exec_all(
        &rt,
        &[
            "CREATE COLLECTION cold_chain KIND blockchain",
            "INSERT INTO cold_chain (actor) VALUES ('first')",
        ],
    );
    let expected = rt
        .chain_tip_for_collection("cold_chain")
        .expect("resident tip");
    rt.db().store().persist().expect("publish");
    install_indexed_cold(&rt, "cold_chain", 128 * 1024);
    rt.inner.chain_tip_cache.lock().clear();
    assert_eq!(rt.chain_tip_for_collection("cold_chain"), Some(expected));
}

#[test]
fn cold_chain_verification_cannot_verify_an_empty_resident_subset() {
    let (_dir, rt) = runtime();
    exec_all(
        &rt,
        &[
            "CREATE COLLECTION cold_chain KIND blockchain",
            "INSERT INTO cold_chain (actor) VALUES ('first')",
        ],
    );
    let expected = rt
        .verify_chain_for_collection("cold_chain")
        .expect("resident verification");
    assert_eq!(expected.checked, 2);
    rt.db().store().persist().expect("publish");
    install_indexed_cold(&rt, "cold_chain", 128 * 1024);
    assert_eq!(rt.verify_chain_for_collection("cold_chain"), Some(expected));
}

#[test]
fn cold_chain_broken_integrity_flag_must_keep_blocking_appends() {
    let (_dir, rt) = runtime();
    exec(&rt, "CREATE COLLECTION cold_chain KIND blockchain");
    let store = rt.db().store();
    super::blockchain_kind::persist_integrity_flag(&store, "cold_chain", true);
    rt.inner.chain_integrity_broken.lock().clear();
    store.persist().expect("publish");
    install_indexed_cold(&rt, "red.config", 128 * 1024);
    let err = rt
        .execute_query("INSERT INTO cold_chain (actor) VALUES ('must-remain-blocked')")
        .expect_err("broken chain");
    assert!(err.to_string().contains("ChainIntegrityBroken"), "{err}");
}

fn install_chain_native_rows(rt: &RedDBRuntime, mut transform: impl FnMut(&mut UnifiedEntity)) {
    let store = rt.db().store();
    let manager = store.get_collection("cold_chain").expect("chain");
    let data = Arc::new(BTree::new(Arc::clone(store.pager().expect("pager"))));
    manager
        .try_for_each_entity(usize::MAX, |entity| {
            let mut entity = entity.clone();
            transform(&mut entity);
            data.insert(
                &entity.id.raw().to_be_bytes(),
                &reddb_engine::storage::metadata_codec::serialize_entity_record(
                    &entity,
                    None,
                    store.format_version(),
                ),
            )
            .expect("private native chain");
            true
        })
        .expect("copy physical chain");
    let root = data.root_page_id();
    manager.install_backing(
        Arc::new(PagedCollection::new(data)),
        root,
        store.format_version(),
        128 * 1024,
        manager.count() as u64,
    );
    rt.inner.chain_tip_cache.lock().clear();
}

#[test]
fn cold_chain_positional_rows_preserve_nullable_payload_hashes() {
    let (_dir, rt) = runtime();
    exec_all(
        &rt,
        &[
            "CREATE COLLECTION cold_chain KIND blockchain",
            "INSERT INTO cold_chain (actor, note) VALUES ('first', NULL), ('second', 'present')",
        ],
    );
    let expected = rt
        .try_verify_chain_for_collection("cold_chain")
        .expect("read")
        .expect("verification");
    assert!(expected.ok && expected.checked == 3);
    let tip = rt.try_chain_tip_for_collection("cold_chain").expect("read");
    install_chain_native_rows(&rt, |entity| {
        let EntityData::Row(row) = &mut entity.data else {
            panic!("chain row");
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
        rt.try_chain_tip_for_collection("cold_chain")
            .expect("cold tip"),
        tip
    );
    assert_eq!(
        rt.try_verify_chain_for_collection("cold_chain")
            .expect("cold verify"),
        Some(expected)
    );
}

#[test]
fn cold_chain_failed_reads_leave_tip_and_integrity_caches_retryable() {
    let (_dir, rt) = runtime();
    exec(&rt, "CREATE COLLECTION cold_chain KIND blockchain");
    let store = rt.db().store();
    store.persist().expect("publish");
    install_indexed_cold(&rt, "cold_chain", 1);
    rt.inner.chain_tip_cache.lock().clear();
    assert!(rt.try_chain_tip_for_collection("cold_chain").is_err());
    assert!(rt.try_verify_chain_for_collection("cold_chain").is_err());
    assert!(!rt.inner.chain_tip_cache.lock().contains_key("cold_chain"));
    install_indexed_cold(&rt, "cold_chain", 128 * 1024);
    assert!(rt
        .try_chain_tip_for_collection("cold_chain")
        .expect("recovered tip")
        .is_some());
    super::blockchain_kind::try_persist_integrity_flag(&store, "cold_chain", true)
        .expect("broken flag");
    rt.inner
        .chain_integrity_broken
        .lock()
        .insert("cold_chain".into(), true);
    store.persist().expect("publish flag");
    install_indexed_cold(&rt, "red.config", 1);
    assert!(rt.try_clear_chain_integrity_flag("cold_chain").is_err());
    assert_eq!(
        rt.inner.chain_integrity_broken.lock().get("cold_chain"),
        Some(&true)
    );
    install_indexed_cold(&rt, "red.config", 128 * 1024);
    assert_eq!(
        super::blockchain_kind::try_is_integrity_broken_persisted(&store, "cold_chain")
            .expect("recover flag"),
        Some(true)
    );
}

#[test]
fn cold_chain_malformed_blocks_are_errors_instead_of_skipped_rows() {
    for field in ["hash", "prev_hash", "block_height", "timestamp"] {
        let (_dir, rt) = runtime();
        exec(&rt, "CREATE COLLECTION cold_chain KIND blockchain");
        install_chain_native_rows(&rt, |entity| {
            let EntityData::Row(row) = &mut entity.data else {
                panic!("chain row");
            };
            let mut fields: std::collections::HashMap<String, Value> = row
                .iter_fields()
                .map(|(k, v)| (k.to_string(), v.clone()))
                .collect();
            fields.remove(field);
            *row = RowData {
                columns: Vec::new(),
                named: Some(Box::new(fields)),
                schema: None,
            };
        });
        assert!(
            rt.try_verify_chain_for_collection("cold_chain").is_err(),
            "missing {field}"
        );
    }
}

#[test]
fn cold_chain_verification_obeys_work_budget_and_recovers_after_cancellation() {
    let (_dir, rt) = runtime();
    exec_all(
        &rt,
        &[
            "CREATE COLLECTION cold_chain KIND blockchain",
            "INSERT INTO cold_chain (actor) VALUES ('first')",
        ],
    );
    rt.db().store().persist().expect("publish");
    install_indexed_cold(&rt, "cold_chain", 128 * 1024);
    let scope = super::function_budget::Scope::enter(1, 60_000).expect("bounded work");
    let err = rt
        .try_verify_chain_for_collection("cold_chain")
        .expect_err("exceeds work_max");
    assert!(err.to_string().contains("work_max"), "{err}");
    drop(scope);
    let outcome = rt
        .try_verify_chain_for_collection("cold_chain")
        .expect("retry")
        .expect("outcome");
    assert!(outcome.ok && outcome.checked == 2);
}

fn seed_expression_config(rt: &RedDBRuntime) {
    exec_all(
        rt,
        &[
            "CREATE TABLE expression_probe (id INTEGER)",
            "INSERT INTO expression_probe (id) VALUES (1)",
            "SET CONFIG fixture.flag = 'ready'",
        ],
    );
}

fn expression_probe_ids(rt: &RedDBRuntime) -> Vec<Value> {
    let mut ids: Vec<_> = observe(rt, "SELECT id FROM expression_probe")
        .into_iter()
        .map(|r| r.get("id").cloned().expect("id"))
        .collect();
    ids.sort_by_key(|v| match v {
        Value::Integer(id) => *id,
        other => panic!("expected integer, got {other:?}"),
    });
    ids
}

#[test]
fn cold_config_expressions_retain_the_published_value() {
    let (_dir, rt) = runtime();
    seed_expression_config(&rt);
    let q = "SELECT CONFIG('fixture.flag', 'fallback') AS v FROM expression_probe";
    let expected = observe(&rt, q);
    assert_eq!(expected.len(), 1);
    assert!(expected[0]
        .get("v")
        .is_some_and(|v| !v.is_null() && v != &Value::text("fallback")));
    rt.db().store().persist().expect("publish");
    install_indexed_cold(&rt, "red.config", 4096);
    assert_eq!(observe(&rt, q), expected);
}

#[test]
fn unreadable_config_expressions_return_errors_instead_of_defaults() {
    let (_dir, rt) = runtime();
    seed_expression_config(&rt);
    let q = "SELECT CONFIG('fixture.flag', 'fallback') AS v FROM expression_probe";
    exec(&rt, q);
    rt.db().store().persist().expect("publish");
    install_indexed_cold(&rt, "red.config", 1);
    rt.invalidate_result_cache();
    assert!(rt.db().store().try_get_config("fixture.flag").is_err());
    assert!(rt.execute_query(q).is_err());
}

#[test]
fn cold_config_expressions_preserve_aliases_nested_calls_and_predicates() {
    let (_dir, rt) = runtime();
    seed_expression_config(&rt);
    let queries = [
        "SELECT $config.fixture.flag AS v FROM expression_probe",
        "SELECT CONFIG(fixture.flag, 'fallback') AS v FROM expression_probe",
        "SELECT KV('red.config', 'fixture.flag', 'fallback') AS v FROM expression_probe",
        "SELECT LENGTH(CONFIG('fixture.flag')) AS v FROM expression_probe",
        "SELECT CASE WHEN CONFIG('fixture.flag') = 'ready' THEN 7 ELSE 8 END AS v FROM expression_probe",
        "SELECT id FROM expression_probe WHERE CONFIG('fixture.flag') = 'ready'",
    ];
    let expected: Vec<_> = queries.iter().map(|q| observe(&rt, q)).collect();
    assert!(expected.iter().all(|rows| rows.len() == 1));
    rt.db().store().persist().expect("publish");
    install_indexed_cold(&rt, "red.config", 4096);
    assert_all_observe(&rt, &queries, &expected, "cold config expr");
}

#[test]
fn unreadable_config_expressions_propagate_nested_and_predicate_errors_and_retry() {
    let (_dir, rt) = runtime();
    seed_expression_config(&rt);
    let queries = [
        "SELECT KV('red.config', 'fixture.flag', 'fallback') AS v FROM expression_probe",
        "SELECT LENGTH(CONFIG('fixture.flag')) AS v FROM expression_probe",
        "SELECT CONFIG('fixture.flag') IS NULL AS v FROM expression_probe",
        "SELECT CASE WHEN CONFIG('fixture.flag') = 'ready' THEN 7 ELSE 8 END AS v FROM expression_probe",
        "SELECT id FROM expression_probe WHERE CONFIG('fixture.flag') = 'ready'",
    ];
    let expected: Vec<_> = queries.iter().map(|q| observe(&rt, q)).collect();
    rt.db().store().persist().expect("publish");
    install_indexed_cold(&rt, "red.config", 1);
    assert_all_err(&rt, &queries, "read failure became success");
    install_indexed_cold(&rt, "red.config", 4096);
    assert_all_observe(&rt, &queries, &expected, "retry after read error");
}

#[test]
fn denied_config_expressions_do_not_load_an_unreadable_snapshot() {
    let (_dir, rt) = runtime();
    seed_expression_config(&rt);
    rt.db().store().persist().expect("publish");
    install_indexed_cold(&rt, "red.config", 1);
    for q in [
        "SELECT CONFIG('red.config.private') AS v FROM expression_probe",
        "SELECT KV('red.config', 'red.config.private') AS v FROM expression_probe",
    ] {
        let res = observe(&rt, q);
        assert_eq!(res.len(), 1);
        assert_eq!(res[0].get("v"), Some(&Value::Null));
    }
}

#[test]
fn unreadable_vault_expressions_propagate_errors_and_remain_retryable() {
    let (_dir, rt) = runtime_with_vault(true);
    exec_all(
        &rt,
        &[
            "CREATE VAULT expression_secrets",
            "VAULT PUT expression_secrets.token = 'synthetic-value'",
            "CREATE TABLE expression_probe (id INTEGER)",
            "INSERT INTO expression_probe (id) VALUES (1)",
        ],
    );
    let queries = [
        "SELECT $secrets.expression_secrets.token AS v FROM expression_probe",
        "SELECT LENGTH($secrets.expression_secrets.token) AS v FROM expression_probe",
        "SELECT id FROM expression_probe WHERE $secrets.expression_secrets.token = 'synthetic-value'",
    ];
    rt.db().store().persist().expect("publish vault");
    install_indexed_cold(&rt, "expression_secrets", 1);
    assert_all_err(&rt, &queries, "unreadable authorized secret");
    install_indexed_cold(&rt, "expression_secrets", 8192);
    for q in queries {
        let rows = observe(&rt, q);
        assert_eq!(rows.len(), 1, "retryable: {q}");
        if let Some(v) = rows[0].get("v") {
            assert!(matches!(v, Value::Secret(_)), "{q}: {v:?}");
            assert_eq!(v.display_string(), "***");
        } else {
            assert_eq!(rows[0].get("id"), Some(&Value::Integer(1)));
        }
    }
}

#[test]
fn unreadable_config_update_expressions_do_not_publish_fallback_values() {
    for (query, expected) in [
        ("UPDATE expression_probe SET id = id + LENGTH(CONFIG('fixture.flag', 'fallback')) ORDER BY id LIMIT 2", [6, 7]),
        ("UPDATE expression_probe SET id = CASE WHEN id = 1 THEN 11 ELSE LENGTH(CONFIG('fixture.flag', 'fallback')) END ORDER BY id LIMIT 2", [5, 11]),
        ("UPDATE expression_probe SET id += LENGTH(CONFIG('fixture.flag', 'fallback')) ORDER BY id LIMIT 2", [6, 7]),
    ] {
        let (_dir, rt) = runtime();
        seed_expression_config(&rt);
        exec(&rt, "INSERT INTO expression_probe (id) VALUES (2)");
        rt.db().store().persist().expect("publish");
        install_indexed_cold(&rt, "red.config", 1);
        rt.invalidate_result_cache();
        assert!(rt.db().store().try_get_config("fixture.flag").is_err());
        assert!(rt.execute_query(query).is_err(), "published fallback UPDATE: {query}");
        assert_eq!(expression_probe_ids(&rt), vec![Value::Integer(1), Value::Integer(2)]);
        install_indexed_cold(&rt, "red.config", 4096);
        exec(&rt, query);
        assert_eq!(expression_probe_ids(&rt), expected.map(Value::Integer));
    }
}

fn verify_config_expression_read_failure_and_retry(queries: &[&str]) {
    let (_dir, rt) = runtime();
    seed_expression_config(&rt);
    exec(
        &rt,
        "INSERT INTO expression_probe (id) VALUES (2), (3), (4), (5)",
    );
    let expected: Vec<_> = queries.iter().map(|q| observe(&rt, q)).collect();
    rt.db().store().persist().expect("publish");
    install_indexed_cold(&rt, "red.config", 1);
    assert!(rt.db().store().try_get_config("fixture.flag").is_err());
    assert_all_err(&rt, queries, "ordered read failure");
    install_indexed_cold(&rt, "red.config", 4096);
    assert_all_observe(&rt, queries, &expected, "retry");
}

#[test]
fn unreadable_config_ordering_expressions_propagate_errors_and_retry() {
    verify_config_expression_read_failure_and_retry(&[
        "SELECT id FROM expression_probe ORDER BY CONFIG('fixture.flag'), id",
        "SELECT id FROM expression_probe ORDER BY LENGTH(CONFIG('fixture.flag', 'fallback')) + id LIMIT 1",
        "SELECT id FROM expression_probe ORDER BY LENGTH(CONFIG('fixture.flag')) + id LIMIT 1 OFFSET 1",
        "SELECT id FROM expression_probe ORDER BY CASE WHEN id > 3 THEN CONFIG('fixture.flag') ELSE '0' END, id",
        "SELECT id, COUNT(*) AS n FROM expression_probe GROUP BY id ORDER BY CONFIG('fixture.flag'), id",
    ]);
}

#[test]
fn unreadable_config_window_expressions_propagate_errors_and_retry() {
    verify_config_expression_read_failure_and_retry(&[
        "SELECT id, ROW_NUMBER() OVER (ORDER BY CONFIG('fixture.flag'), id) AS n FROM expression_probe ORDER BY id",
        "SELECT id, ROW_NUMBER() OVER (PARTITION BY CONFIG('fixture.flag') ORDER BY id) AS n FROM expression_probe ORDER BY id",
        "SELECT id, LAG(id, 1, LENGTH(CONFIG('fixture.flag', 'fallback'))) OVER (ORDER BY id) AS previous FROM expression_probe ORDER BY id",
        "SELECT id, SUM(LENGTH(CONFIG('fixture.flag'))) OVER (ORDER BY id) AS total FROM expression_probe ORDER BY id",
    ]);
}

#[test]
fn unreadable_config_blocks_materialization_even_with_unvisited_expression_branches() {
    let (_dir, rt) = runtime();
    seed_expression_config(&rt);
    exec(&rt, "INSERT INTO expression_probe (id) VALUES (2), (3)");
    let queries = [
        "SELECT id FROM expression_probe ORDER BY CASE WHEN id > 0 THEN id ELSE LENGTH(CONFIG('fixture.flag')) END",
        "SELECT id, ROW_NUMBER() OVER (ORDER BY CASE WHEN id > 0 THEN id ELSE LENGTH(CONFIG('fixture.flag')) END) AS n FROM expression_probe ORDER BY id",
        "SELECT id, SUM(CASE WHEN id > 0 THEN id ELSE LENGTH(CONFIG('fixture.flag')) END) OVER (ORDER BY id) AS total FROM expression_probe ORDER BY id",
    ];
    let expected: Vec<_> = queries.iter().map(|q| observe(&rt, q)).collect();
    rt.db().store().persist().expect("publish");
    install_indexed_cold(&rt, "red.config", 1);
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
    for q in queries {
        rt.invalidate_result_cache();
        let err = rt.execute_query(q).expect_err("unreadable ceiling");
        assert!(err.to_string().contains("read memory limit"), "{q}: {err}");
    }
    install_indexed_cold(&rt, "red.config", 4096);
    assert_all_observe(&rt, &queries, &expected, "restored admission");
}

#[test]
fn unreadable_config_dml_predicates_fail_before_publication_and_retry() {
    use reddb_rql::ast::{CompareOp, FieldRef, Filter};
    for index in [None, Some("HASH"), Some("BTREE")] {
        for (stmt, pred, expected) in [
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
            let (_dir, rt) = runtime();
            seed_expression_config(&rt);
            exec(&rt, "INSERT INTO expression_probe (id) VALUES (2), (3)");
            if let Some(kind) = index {
                exec(
                    &rt,
                    &format!("CREATE INDEX expression_id ON expression_probe (id) USING {kind}"),
                );
            }
            let eligible = Filter::Compare {
                field: FieldRef::TableColumn {
                    table: String::new(),
                    column: "id".into(),
                },
                op: CompareOp::Ge,
                value: Value::Integer(1),
            };
            let candidates = super::dml_target_scan::DmlTargetScan::new(
                &rt,
                "expression_probe",
                Some(&eligible),
                None,
            )
            .find_target_ids()
            .expect("candidates");
            assert_eq!(candidates.len(), 3);
            let pred = pred.replace("{first}", &candidates[0].raw().to_string());
            rt.db().store().persist().expect("publish");
            install_indexed_cold(&rt, "red.config", 1);
            assert!(rt.db().store().try_get_config("fixture.flag").is_err());
            let query = format!("{stmt} WHERE {pred}");
            rt.invalidate_result_cache();
            assert!(
                rt.execute_query(&query).is_err(),
                "unreadable DML ({index:?}): {query}"
            );
            assert_eq!(
                expression_probe_ids(&rt),
                [1, 2, 3].map(Value::Integer),
                "failed predicate mutated: {query}"
            );
            install_indexed_cold(&rt, "red.config", 4096);
            exec(&rt, &query);
            assert_eq!(
                expression_probe_ids(&rt),
                expected.into_iter().map(Value::Integer).collect::<Vec<_>>(),
                "retry: {query}"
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
        let (_dir, rt) = runtime();
        seed_expression_config(&rt);
        let rid = observe(&rt, "SELECT rid FROM expression_probe")[0]
            .get("rid")
            .expect("rid")
            .display_string();
        assert_affected(&rt, &format!("{stmt} WHERE rid = {rid} AND id = 999"), 0);
        assert_eq!(
            observe(&rt, "SELECT id FROM expression_probe")[0].get("id"),
            Some(&Value::Integer(1))
        );
        rt.db().store().persist().expect("publish");
        install_indexed_cold(&rt, "red.config", 1);
        let query = format!("{stmt} WHERE rid = {rid} AND CONFIG('fixture.flag') = 'ready'");
        assert!(
            rt.execute_query(&query).is_err(),
            "hid read failure: {query}"
        );
        assert_eq!(
            observe(&rt, "SELECT id FROM expression_probe")[0].get("id"),
            Some(&Value::Integer(1))
        );
        install_indexed_cold(&rt, "red.config", 4096);
        assert_affected(&rt, &query, 1);
        let remaining = observe(&rt, "SELECT id FROM expression_probe");
        if stmt.starts_with("UPDATE") {
            assert_eq!(remaining[0].get("id"), Some(&Value::Integer(99)));
        } else {
            assert!(remaining.is_empty());
        }
    }
}

#[test]
fn unreadable_config_dml_predicates_preserve_lazy_branches_and_limit() {
    let (_dir, rt) = runtime();
    seed_expression_config(&rt);
    exec(&rt, "INSERT INTO expression_probe (id) VALUES (2), (3)");
    rt.db().store().persist().expect("publish");
    install_indexed_cold(&rt, "red.config", 1);
    for q in [
        "UPDATE expression_probe SET id = 99 WHERE id < 0 AND CONFIG('fixture.flag') = 'ready'",
        "DELETE FROM expression_probe WHERE id < 0 AND CONFIG('fixture.flag') = 'ready'",
    ] {
        assert_affected(&rt, q, 0);
    }
    let candidates =
        super::dml_target_scan::DmlTargetScan::new(&rt, "expression_probe", None, Some(1))
            .find_target_ids()
            .expect("first");
    let first = rt
        .db()
        .store()
        .get("expression_probe", candidates[0])
        .expect("candidate");
    let previous = first
        .data
        .as_row()
        .expect("row")
        .get_field("id")
        .cloned()
        .expect("id");
    assert_affected(&rt, &format!("UPDATE expression_probe SET id = 11 WHERE rid = {} OR CONFIG('fixture.flag') = 'ready' LIMIT 1", first.logical_id().raw()), 1);
    let mut expected: Vec<_> = (1..=3)
        .map(Value::Integer)
        .filter(|v| v != &previous)
        .collect();
    expected.push(Value::Integer(11));
    assert_eq!(expression_probe_ids(&rt), expected);
}

fn cold_dml_fixture(index: Option<&str>) -> (tempfile::TempDir, RedDBRuntime) {
    let (dir, rt) = runtime();
    exec_all(
        &rt,
        &[
            "CREATE TABLE cold_dml_probe (id INTEGER, score INTEGER)",
            "INSERT INTO cold_dml_probe (id, score) VALUES (1, 10), (2, 20), (3, 30)",
        ],
    );
    if let Some(kind) = index {
        exec(
            &rt,
            &format!("CREATE INDEX cold_dml_id ON cold_dml_probe (id) USING {kind}"),
        );
    }
    (dir, rt)
}

fn cold_dml_indexed(index: Option<&str>) -> (tempfile::TempDir, RedDBRuntime) {
    let (dir, rt) = cold_dml_fixture(index);
    rt.db().store().persist().expect("publish DML source");
    install_indexed_cold(&rt, "cold_dml_probe", 4096);
    (dir, rt)
}

fn assert_no_snapshots(rt: &RedDBRuntime, ctx: &str) {
    assert_eq!(rt.snapshot_manager().oldest_active_xid(), None, "{ctx}");
    assert_eq!(rt.snapshot_manager().oldest_required_xid(), None, "{ctx}");
}

fn assert_reservations_balanced(rt: &RedDBRuntime) {
    let r = rt.inner.memory_reservations.lock();
    assert_eq!(r.reserved_bytes, r.completed_bytes);
}

#[test]
fn cold_dml_delete_event_snapshots_follow_actual_ids_and_keep_admission() {
    let (_dir, rt) = cold_dml_fixture(None);
    let store = rt.db().store();
    let target = store
        .get_collection("cold_dml_probe")
        .expect("source")
        .query_all(|e| e.data.as_row().and_then(|r| r.get_field("id")) == Some(&Value::Integer(2)))
        [0]
    .id;
    store.persist().expect("publish");
    install_indexed_cold(&rt, "cold_dml_probe", 4096);
    let ids = [EntityId::new(u64::MAX - 1), target];
    let topology = rt
        .index_store_ref()
        .collection_topology_lock("cold_dml_probe");
    let deleted = rt
        .delete_entities_batch("cold_dml_probe", &ids, topology.read(), None, true, false)
        .expect("delete");
    assert_eq!(
        (
            deleted.affected,
            deleted.changes.len(),
            deleted.changes[0].0,
            deleted.pre_images.len()
        ),
        (1, 1, target, 1)
    );
    let before = deleted.pre_images.get(&target.raw()).expect("preimage");
    assert_eq!(
        before.get("id").and_then(crate::json::Value::as_i64),
        Some(2)
    );
    assert_eq!(
        before.get("score").and_then(crate::json::Value::as_i64),
        Some(20)
    );
    {
        let r = rt.inner.memory_reservations.lock();
        assert!(
            r.reserved_bytes > r.completed_bytes,
            "event snapshots must retain admission"
        );
    }
    drop(deleted);
    assert_reservations_balanced(&rt);
}

#[test]
fn cold_dml_deletes_base_rows_and_preserves_transaction_rollback() {
    for index in [None, Some("HASH"), Some("BTREE")] {
        let (_dir, rt) = cold_dml_indexed(index);
        assert_affected(&rt, "DELETE FROM cold_dml_probe WHERE id = 2", 1);
        let remaining = || {
            observe(&rt, "SELECT id FROM cold_dml_probe ORDER BY id")
                .into_iter()
                .map(|r| r["id"].clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(remaining(), [Value::Integer(1), Value::Integer(3)]);
        exec(&rt, "BEGIN");
        assert_affected(&rt, "DELETE FROM cold_dml_probe WHERE id = 1", 1);
        assert_eq!(remaining(), [Value::Integer(3)]);
        exec(&rt, "ROLLBACK");
        assert_eq!(remaining(), [Value::Integer(1), Value::Integer(3)]);
        exec(&rt, "BEGIN");
        assert_affected(&rt, "DELETE FROM cold_dml_probe WHERE id = 3", 1);
        exec(&rt, "COMMIT");
        assert_eq!(remaining(), [Value::Integer(1)]);
    }
}

#[test]
fn cold_dml_delete_late_point_failure_preserves_preimages_and_writer_horizon() {
    for failure_at in 1..=9 {
        let (_dir, rt) = cold_dml_fixture(None);
        let expected = observe(&rt, "SELECT id, score FROM cold_dml_probe ORDER BY id");
        let ids = super::dml_target_scan::DmlTargetScan::new(&rt, "cold_dml_probe", None, None)
            .find_target_ids()
            .expect("ids");
        let source = install_private_failing_point(
            &rt,
            "cold_dml_probe",
            failure_at,
            "injected delete point failure",
        );
        let topology = rt
            .index_store_ref()
            .collection_topology_lock("cold_dml_probe");
        let err = rt
            .delete_entities_batch("cold_dml_probe", &ids, topology.read(), None, false, false)
            .err()
            .expect("must fail");
        assert!(
            err.to_string().contains("injected delete point failure"),
            "{err}"
        );
        assert_no_snapshots(&rt, "late point failure");
        source.fail_at.store(0, Ordering::SeqCst);
        assert_eq!(
            observe(&rt, "SELECT id, score FROM cold_dml_probe ORDER BY id"),
            expected
        );
        assert_eq!(
            rt.delete_entities_batch("cold_dml_probe", &ids, topology.read(), None, false, false)
                .expect("retry")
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
        rt.background_tasks.as_ref().expect("workers").shutdown();
        rt.db().store().persist().expect("publish");
        install_indexed_cold(&rt, "cold_dml_probe", 4096);
        let visible = || observe(&rt, "SELECT id FROM cold_dml_probe WHERE id = 2");
        let expected = visible();
        let scope = super::delete_publication::DeletePublicationScope::begin();
        UnifiedStore::begin_deferred_store_wal_capture();
        assert_affected(&rt, "DELETE FROM cold_dml_probe WHERE id = 2", 1);
        assert!(rt.snapshot_manager().oldest_active_xid().is_some());
        {
            let r = rt.inner.memory_reservations.lock();
            assert!(
                r.reserved_bytes > r.completed_bytes,
                "rollback owner must stay charged"
            );
        }
        assert_eq!(
            visible(),
            expected,
            "unpublished delete must remain visible"
        );
        let captured = UnifiedStore::take_deferred_store_wal_capture();
        assert!(!captured.is_empty());
        drop(captured);
        drop(scope);
        assert_no_snapshots(&rt, "aborted capture");
        assert_eq!(
            visible(),
            expected,
            "aborted capture must preserve indexed reads"
        );
        assert_reservations_balanced(&rt);
        for cycle in 0..100 {
            rt.db()
                .store()
                .test_fail_deferred_wal_append
                .store(true, Ordering::SeqCst);
            let failed = rt
                .with_deferred_store_wal_for_dml(true, || {
                    rt.execute_query("DELETE FROM cold_dml_probe WHERE id = 2")
                })
                .err()
                .expect("must fail");
            assert!(
                failed
                    .to_string()
                    .contains("injected deferred WAL append failure"),
                "cycle {cycle}: {failed}"
            );
            assert!(!UnifiedStore::deferred_store_wal_capture_active());
            assert_no_snapshots(&rt, "wal failure");
            assert_eq!(
                visible(),
                expected,
                "WAL failure changed preimages at cycle {cycle}"
            );
            assert_reservations_balanced(&rt);
        }
        let deleted = rt
            .with_deferred_store_wal_for_dml(true, || {
                let res = rt.execute_query("DELETE FROM cold_dml_probe WHERE id = 2")?;
                assert!(rt.snapshot_manager().oldest_active_xid().is_some());
                assert_eq!(
                    visible(),
                    expected,
                    "retry stays invisible until actual WAL append"
                );
                Ok(res)
            })
            .expect("durable captured retry");
        assert_eq!(deleted.affected_rows, 1);
        assert_eq!(rt.snapshot_manager().oldest_active_xid(), None);
        assert!(visible().is_empty());
        rt.checkpoint().expect("publish cold delete");
        drop(rt);
        let reopened = RedDBRuntime::with_options(cold_opts(dir.path().join("models.rdb"), 128))
            .expect("reopen");
        assert!(observe(&reopened, "SELECT id FROM cold_dml_probe WHERE id = 2").is_empty());
        let remaining = observe(&reopened, "SELECT id FROM cold_dml_probe ORDER BY id");
        assert_eq!(remaining.len(), 2);
        assert_eq!(
            (remaining[0].get("id"), remaining[1].get("id")),
            (Some(&Value::Integer(1)), Some(&Value::Integer(3)))
        );
    }
}

#[test]
fn cold_dml_deferred_delete_unwind_clears_capture_and_allows_retry() {
    let (_dir, rt) = cold_dml_indexed(Some("HASH"));
    let expected = observe(&rt, "SELECT id FROM cold_dml_probe ORDER BY id");
    let failure = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _: RedDBResult<()> = rt.with_deferred_store_wal_for_dml(true, || {
            assert_eq!(
                rt.execute_query("DELETE FROM cold_dml_probe WHERE id = 2")?
                    .affected_rows,
                1
            );
            panic!("injected unwind before captured delete WAL publication");
        });
    }));
    assert!(failure.is_err());
    assert!(!UnifiedStore::deferred_store_wal_capture_active());
    assert_no_snapshots(&rt, "unwind");
    assert_eq!(
        observe(&rt, "SELECT id FROM cold_dml_probe ORDER BY id"),
        expected
    );
    assert_eq!(
        rt.with_deferred_store_wal_for_dml(true, || rt
            .execute_query("DELETE FROM cold_dml_probe WHERE id = 2"))
            .expect("retry")
            .affected_rows,
        1
    );
    assert_eq!(
        observe(&rt, "SELECT id FROM cold_dml_probe ORDER BY id").len(),
        2
    );
}

#[test]
fn cold_dml_candidate_reads_include_base_rows_without_hydration() {
    use reddb_rql::ast::{CompareOp, FieldRef, Filter};
    for index in [None, Some("HASH"), Some("BTREE")] {
        let (_dir, rt) = cold_dml_fixture(index);
        let first = observe(&rt, "SELECT rid FROM cold_dml_probe WHERE id = 1")[0]["rid"].clone();
        let filters = [
            None,
            Some(Filter::Compare {
                field: FieldRef::TableColumn {
                    table: String::new(),
                    column: "id".into(),
                },
                op: CompareOp::Eq,
                value: Value::Integer(2),
            }),
            Some(Filter::Compare {
                field: FieldRef::TableColumn {
                    table: String::new(),
                    column: "rid".into(),
                },
                op: CompareOp::Eq,
                value: first,
            }),
        ];
        let targets = |f: Option<&Filter>| {
            super::dml_target_scan::DmlTargetScan::new(&rt, "cold_dml_probe", f, None)
                .find_target_ids()
                .expect("targets")
                .into_iter()
                .map(|id| id.raw())
                .collect::<std::collections::BTreeSet<_>>()
        };
        let expected: Vec<_> = filters.iter().map(|f| targets(f.as_ref())).collect();
        assert_eq!(
            (expected[0].len(), expected[1].len(), expected[2].len()),
            (3, 1, 1)
        );
        rt.db().store().persist().expect("publish");
        install_indexed_cold(&rt, "cold_dml_probe", 4096);
        for (f, exp) in filters.iter().zip(expected) {
            assert_eq!(targets(f.as_ref()), exp, "cold target scan: {index:?}");
        }
        assert_eq!(
            resident_entity_count(
                &rt.db()
                    .store()
                    .get_collection("cold_dml_probe")
                    .expect("source")
            ),
            0,
            "must not hydrate base"
        );
    }
}

#[test]
fn unreadable_cold_dml_source_returns_an_error_and_preserves_rows() {
    for index in [None, Some("HASH"), Some("BTREE")] {
        for query in [
            "UPDATE cold_dml_probe SET score = score + 1",
            "UPDATE cold_dml_probe SET score = score + 1 WHERE id = 2",
            "DELETE FROM cold_dml_probe",
            "DELETE FROM cold_dml_probe WHERE id = 2",
        ] {
            let (_dir, rt) = cold_dml_fixture(index);
            let expected = observe(&rt, "SELECT id, score FROM cold_dml_probe ORDER BY id");
            rt.db().store().persist().expect("publish");
            install_indexed_cold(&rt, "cold_dml_probe", 1);
            rt.invalidate_result_cache();
            assert!(
                rt.execute_query(query).is_err(),
                "unreadable source succeeded: {index:?} {query}"
            );
            install_indexed_cold(&rt, "cold_dml_probe", 4096);
            assert_eq!(
                observe(&rt, "SELECT id, score FROM cold_dml_probe ORDER BY id"),
                expected
            );
        }
    }
}

#[test]
fn cold_dml_updates_read_base_preimages_and_return_exact_postimages() {
    for index in [None, Some("HASH"), Some("BTREE")] {
        let (_dir, rt) = cold_dml_indexed(index);
        let res = exec(
            &rt,
            "UPDATE cold_dml_probe SET score = score + 2 WHERE id = 2 RETURNING id, score",
        );
        assert_eq!(res.affected_rows, 1, "cold preimage missed: {index:?}");
        assert_eq!(
            (
                res.result.records[0].get("id"),
                res.result.records[0].get("score")
            ),
            (Some(&Value::Integer(2)), Some(&Value::Integer(22)))
        );
        let rows = observe(&rt, "SELECT id, score FROM cold_dml_probe ORDER BY id");
        assert_eq!(
            rows.iter().map(|r| &r["score"]).collect::<Vec<_>>(),
            [
                &Value::Integer(10),
                &Value::Integer(22),
                &Value::Integer(30)
            ]
        );
        let ordered = exec(&rt, "UPDATE cold_dml_probe SET score = score + 3 ORDER BY id DESC LIMIT 1 RETURNING id, score");
        assert_eq!(ordered.affected_rows, 1);
        assert_eq!(
            (
                ordered.result.records[0].get("id"),
                ordered.result.records[0].get("score")
            ),
            (Some(&Value::Integer(3)), Some(&Value::Integer(33)))
        );
        let repeated = exec(
            &rt,
            "UPDATE cold_dml_probe SET score = score + 1 WHERE id = 2 RETURNING score",
        );
        assert_eq!(repeated.affected_rows, 1);
        assert_eq!(
            repeated.result.records[0].get("score"),
            Some(&Value::Integer(23))
        );
    }
}

#[test]
fn cold_dml_updates_preserve_transaction_and_savepoint_visibility() {
    let (_dir, rt) = cold_dml_indexed(None);
    let score =
        || observe(&rt, "SELECT score FROM cold_dml_probe WHERE id = 2")[0]["score"].clone();
    exec(&rt, "BEGIN");
    assert_affected(
        &rt,
        "UPDATE cold_dml_probe SET score = score + 1 WHERE id = 2",
        1,
    );
    assert_eq!(score(), Value::Integer(21));
    exec(&rt, "SAVEPOINT cold_child");
    assert_affected(
        &rt,
        "UPDATE cold_dml_probe SET score = score + 2 WHERE id = 2",
        1,
    );
    assert_eq!(score(), Value::Integer(23));
    exec(&rt, "ROLLBACK TO SAVEPOINT cold_child");
    assert_eq!(score(), Value::Integer(21));
    exec(&rt, "ROLLBACK");
    assert_eq!(score(), Value::Integer(20));
    exec(&rt, "BEGIN");
    assert_affected(&rt, "UPDATE cold_dml_probe SET score = 25 WHERE id = 2", 1);
    assert_eq!(score(), Value::Integer(25));
    exec(&rt, "ROLLBACK");
    assert_eq!(score(), Value::Integer(20));
    assert_affected(
        &rt,
        "UPDATE cold_dml_probe SET score = score + 2 WHERE id = 2",
        1,
    );
    assert_eq!(score(), Value::Integer(22));
}

#[test]
fn cold_dml_late_io_failure_discards_prepared_updates_and_remains_retryable() {
    let (_dir, rt) = cold_dml_fixture(None);
    exec(&rt, "SET CONFIG control_events.retention = 'off'");
    let expected = observe(&rt, "SELECT id, score FROM cold_dml_probe ORDER BY id");
    let source =
        install_private_failing_point(&rt, "cold_dml_probe", 3, "injected late DML cursor failure");
    let manager = rt
        .db()
        .store()
        .get_collection("cold_dml_probe")
        .expect("source");
    let query = "UPDATE cold_dml_probe SET score = score + 1";
    assert_eq!(rt.snapshot_manager().oldest_required_xid(), None);
    for cycle in 0..100 {
        rt.invalidate_result_cache();
        let opened = source.reads.load(Ordering::SeqCst);
        source.fail_at.store(opened + 2, Ordering::SeqCst);
        let err = rt
            .execute_query(query)
            .err()
            .expect("later preimage read must fail");
        assert!(
            err.to_string().contains("injected late DML cursor failure"),
            "cycle {cycle}: {err}"
        );
        assert_eq!(source.reads.load(Ordering::SeqCst), opened + 2);
        assert_no_snapshots(&rt, &format!("cycle {cycle}"));
        assert_eq!(resident_entity_count(&manager), 0, "cycle {cycle}");
    }
    source.fail_at.store(0, Ordering::SeqCst);
    assert_eq!(
        observe(&rt, "SELECT id, score FROM cold_dml_probe ORDER BY id"),
        expected
    );
    assert_affected(&rt, query, 3);
    let rows = observe(&rt, "SELECT score FROM cold_dml_probe ORDER BY id");
    for (row, exp) in rows.iter().zip([11, 21, 31]) {
        assert_eq!(row.get("score"), Some(&Value::Integer(exp)));
    }
}

#[test]
fn cold_dml_delete_row_lock_table_releases_distinct_completed_keys() {
    let table = super::RmwLockTable::new();
    for id in 0..10_000 {
        let key = format!("row:{id}");
        let (first, second) = (
            table.lock_for("lock_retention", &key),
            table.lock_for("lock_retention", &key),
        );
        assert!(Arc::ptr_eq(&first, &second));
        let _ = first.lock();
        drop(first);
        let third = table.lock_for("lock_retention", &key);
        assert!(Arc::ptr_eq(&second, &third));
        drop((second, third));
    }
    assert_eq!(
        table.shards.iter().map(|s| s.lock().len()).sum::<usize>(),
        0
    );
}

#[test]
fn cold_dml_delete_row_lock_cleanup_preserves_mutual_exclusion() {
    let table = super::RmwLockTable::new();
    let value = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                for _ in 0..500 {
                    let lock = table.lock_for("lock_race", "row:7");
                    let _guard = lock.lock();
                    let prev = value.load(Ordering::Relaxed);
                    std::thread::yield_now();
                    value.store(prev + 1, Ordering::Relaxed);
                }
            });
        }
    });
    assert_eq!(value.load(Ordering::Relaxed), 2000);
    assert_eq!(
        table.shards.iter().map(|s| s.lock().len()).sum::<usize>(),
        0
    );
}

#[test]
fn cold_dml_delete_serializes_same_row_until_captured_wal_commits() {
    use std::sync::mpsc;
    use std::time::Duration;
    const TIMEOUT: Duration = Duration::from_secs(10);
    for index in [None, Some("HASH"), Some("BTREE")] {
        for first_fails in [false, true] {
            let (_dir, rt) = cold_dml_indexed(index);
            let rt = Arc::new(rt);
            let (first_ready_tx, first_ready_rx) = mpsc::channel();
            let (release_first_tx, release_first_rx) = mpsc::channel();
            let r1 = Arc::clone(&rt);
            let first = std::thread::spawn(move || {
                r1.with_deferred_store_wal_for_dml(true, || {
                    let deleted = r1.execute_query("DELETE FROM cold_dml_probe WHERE id = 2")?;
                    first_ready_tx
                        .send(deleted.affected_rows)
                        .expect("first ready");
                    release_first_rx
                        .recv_timeout(TIMEOUT)
                        .expect("release first");
                    Ok(deleted)
                })
            });
            assert_eq!(
                first_ready_rx
                    .recv_timeout(TIMEOUT)
                    .expect("first prepared"),
                1
            );
            let (second_attempt_tx, second_attempt_rx) = mpsc::channel();
            let (second_ready_tx, second_ready_rx) = mpsc::channel();
            let (release_second_tx, release_second_rx) = mpsc::channel();
            let r2 = Arc::clone(&rt);
            let second = std::thread::spawn(move || {
                r2.with_deferred_store_wal_for_dml(true, || {
                    second_attempt_tx.send(()).expect("second attempt");
                    let deleted = r2.execute_query("DELETE FROM cold_dml_probe WHERE id = 2")?;
                    second_ready_tx
                        .send(deleted.affected_rows)
                        .expect("second ready");
                    release_second_rx
                        .recv_timeout(TIMEOUT)
                        .expect("release second");
                    Ok(deleted)
                })
            });
            second_attempt_rx
                .recv_timeout(TIMEOUT)
                .expect("second started");
            let early = second_ready_rx
                .recv_timeout(Duration::from_millis(500))
                .ok();
            let topology = rt
                .index_store_ref()
                .collection_topology_lock("cold_dml_probe");
            let (ddl_started_tx, ddl_started_rx) = mpsc::channel();
            let (ddl_done_tx, ddl_done_rx) = mpsc::channel();
            let ddl = std::thread::spawn(move || {
                ddl_started_tx.send(()).expect("DDL attempt");
                let guard = topology.try_write_for(Duration::from_secs(2));
                ddl_done_tx.send(guard.is_some()).expect("DDL done");
            });
            ddl_started_rx.recv_timeout(TIMEOUT).expect("DDL started");
            let early_ddl = ddl_done_rx.recv_timeout(Duration::from_millis(100)).ok();
            if first_fails {
                rt.db()
                    .store()
                    .test_fail_deferred_wal_append
                    .store(true, Ordering::SeqCst);
            }
            release_first_tx.send(()).expect("release first");
            let first_result = first.join().expect("first worker");
            let second_prepared = early.unwrap_or_else(|| {
                second_ready_rx
                    .recv_timeout(TIMEOUT)
                    .expect("second proceeds")
            });
            let visible_after_first = observe(&rt, "SELECT id FROM cold_dml_probe WHERE id = 2");
            release_second_tx.send(()).expect("release second");
            let second_result = second.join().expect("second worker").expect("second done");
            let ddl_acquired = early_ddl
                .unwrap_or_else(|| ddl_done_rx.recv_timeout(TIMEOUT).expect("DDL completes"));
            ddl.join().expect("DDL worker");
            assert!(
                early.is_none(),
                "second writer bypassed first WAL commit: {index:?}"
            );
            assert!(ddl_acquired, "queued DDL caused wait cycle");
            let expected_second = if first_fails { 1 } else { 0 };
            if first_fails {
                assert!(first_result
                    .err()
                    .expect("WAL fail")
                    .to_string()
                    .contains("injected deferred WAL append failure"));
                assert_eq!(visible_after_first.len(), 1);
            } else {
                assert_eq!(first_result.expect("first commit").affected_rows, 1);
                assert!(visible_after_first.is_empty());
            }
            assert_eq!(
                (second_prepared, second_result.affected_rows),
                (expected_second, expected_second)
            );
            assert!(observe(&rt, "SELECT id FROM cold_dml_probe WHERE id = 2").is_empty());
            assert_eq!(rt.snapshot_manager().oldest_active_xid(), None);
        }
    }
}

#[test]
fn cold_dml_delete_captured_wal_holds_checkpoint_publication_fence() {
    let (_dir, rt) = cold_dml_indexed(None);
    rt.db()
        .store()
        .test_require_deferred_publication_fence
        .store(true, Ordering::SeqCst);
    assert_eq!(
        rt.with_deferred_store_wal_for_dml(true, || rt
            .execute_query("DELETE FROM cold_dml_probe WHERE id = 2"))
            .expect("fence")
            .affected_rows,
        1
    );
}

#[test]
fn cold_dml_delete_events_abort_with_the_source() {
    for paged in [false, true] {
        for bounded in [false, true] {
            let dir = tempfile::tempdir().expect("event fixture");
            let opts = || {
                let o = RedDBOptions::persistent(dir.path().join("models.rdb"))
                    .with_memory_budget(128 * 1024 * 1024);
                if paged {
                    o.with_storage_profile(
                        crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
                    )
                    .expect("profile")
                } else {
                    o
                }
            };
            let rt = RedDBRuntime::with_options(opts()).expect("event runtime");
            rt.background_tasks.as_ref().unwrap().shutdown();
            if bounded {
                exec(&rt, "CREATE QUEUE delete_events_outbox MAX_SIZE 1");
            }
            exec_all(&rt, &[
                "CREATE TABLE delete_events_probe (id INT) WITH EVENTS (DELETE) TO delete_events_outbox",
                "INSERT INTO delete_events_probe (id) VALUES (1), (2), (3)",
            ]);
            rt.checkpoint().expect("publish");
            if paged {
                install_indexed_cold(&rt, "delete_events_probe", 4096);
            }
            let original = observe(&rt, "SELECT id FROM delete_events_probe");
            for cycle in 0..100 {
                rt.db()
                    .store()
                    .test_fail_deferred_wal_append
                    .store(true, Ordering::SeqCst);
                let err = rt
                    .execute_query("DELETE FROM delete_events_probe")
                    .expect_err("WAL append must fail");
                assert!(err
                    .to_string()
                    .contains("injected deferred WAL append failure"));
                assert_eq!(observe(&rt, "SELECT id FROM delete_events_probe"), original);
                assert_eq!(
                    observe(&rt, "QUEUE LEN delete_events_outbox")[0].get("len"),
                    Some(&Value::UnsignedInteger(0))
                );
                if bounded {
                    assert_eq!(
                        observe(&rt, "QUEUE LEN delete_events_outbox_outbox_dlq")[0].get("len"),
                        Some(&Value::UnsignedInteger(0))
                    );
                }
                if cycle % 25 == 24 {
                    rt.checkpoint().expect("checkpoint failed attempts");
                }
            }
            assert_affected(&rt, "DELETE FROM delete_events_probe", 3);
            assert!(observe(&rt, "SELECT id FROM delete_events_probe").is_empty());
            let expected_messages = if bounded { 1 } else { 3 };
            assert_eq!(
                observe(&rt, "QUEUE LEN delete_events_outbox")[0].get("len"),
                Some(&Value::UnsignedInteger(expected_messages))
            );
            if bounded {
                assert_eq!(
                    observe(&rt, "QUEUE LEN delete_events_outbox_outbox_dlq")[0].get("len"),
                    Some(&Value::UnsignedInteger(2))
                );
            }
            let queue = rt
                .db()
                .store()
                .get_collection("delete_events_outbox")
                .expect("outbox");
            let positions: std::collections::HashSet<_> = queue
                .query_all(|e| !rt.snapshot_manager().is_aborted(e.xmin))
                .into_iter()
                .filter_map(|e| match e.kind {
                    EntityKind::QueueMessage { position, .. } => Some(position),
                    _ => None,
                })
                .collect();
            assert_eq!(positions.len(), usize::try_from(expected_messages).unwrap());
            rt.checkpoint().expect("checkpoint");
            drop(rt);
            let reopened = RedDBRuntime::with_options(opts()).expect("reopen");
            assert!(observe(&reopened, "SELECT id FROM delete_events_probe").is_empty());
            assert_eq!(
                observe(&reopened, "QUEUE LEN delete_events_outbox")[0].get("len"),
                Some(&Value::UnsignedInteger(expected_messages))
            );
            if bounded {
                assert_eq!(
                    observe(&reopened, "QUEUE LEN delete_events_outbox_outbox_dlq")[0].get("len"),
                    Some(&Value::UnsignedInteger(2))
                );
            }
        }
    }
}

#[test]
fn cold_dml_delete_conflicting_explicit_update_preserves_serializability() {
    use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
    for index in [None, Some("HASH"), Some("BTREE")] {
        for update_commits_first in [false, true] {
            let (_dir, rt) = cold_dml_indexed(index);
            let concurrent = rt.clone();
            let deletion = rt.with_deferred_store_wal_for_dml(true, || {
                let deleted = rt.execute_query("DELETE FROM cold_dml_probe WHERE id = 2")?;
                assert_eq!(deleted.affected_rows, 1);
                std::thread::spawn(move || {
                    set_current_connection_id(873);
                    exec(&concurrent, "BEGIN");
                    assert_affected(
                        &concurrent,
                        "UPDATE cold_dml_probe SET score = 99 WHERE id = 2",
                        1,
                    );
                    if update_commits_first {
                        exec(&concurrent, "COMMIT");
                    }
                    clear_current_connection_id();
                })
                .join()
                .expect("updater");
                Ok(deleted)
            });
            if update_commits_first {
                assert!(deletion
                    .expect_err("conflict")
                    .to_string()
                    .contains("serialization conflict"));
                assert_eq!(
                    observe(&rt, "SELECT score FROM cold_dml_probe WHERE id = 2")[0].get("score"),
                    Some(&Value::Integer(99))
                );
            } else {
                let ack = match deletion {
                    Ok(r) => {
                        assert_eq!(r.affected_rows, 1);
                        true
                    }
                    Err(e) => {
                        assert!(e.to_string().contains("serialization conflict"), "{e}");
                        false
                    }
                };
                let vis = observe(&rt, "SELECT id FROM cold_dml_probe WHERE id = 2");
                set_current_connection_id(873);
                let update_commit = rt.execute_query("COMMIT");
                clear_current_connection_id();
                if ack {
                    assert!(update_commit
                        .expect_err("conflict")
                        .to_string()
                        .contains("serialization conflict"));
                    assert!(vis.is_empty(), "resurrected row: {index:?}");
                    assert!(observe(&rt, "SELECT id FROM cold_dml_probe WHERE id = 2").is_empty());
                } else {
                    update_commit.expect("UPDATE survives");
                    assert_eq!(
                        observe(&rt, "SELECT score FROM cold_dml_probe WHERE id = 2")[0]
                            .get("score"),
                        Some(&Value::Integer(99))
                    );
                }
            }
            assert_eq!(rt.snapshot_manager().oldest_active_xid(), None);
        }
    }
}

#[test]
fn cold_dml_delete_callback_error_does_not_publish_a_partial_statement() {
    let (_dir, rt) = cold_dml_indexed(None);
    let original = observe(&rt, "SELECT id FROM cold_dml_probe ORDER BY id");
    let res: RedDBResult<()> = rt.with_deferred_store_wal_for_dml(true, || {
        assert_eq!(
            rt.execute_query("DELETE FROM cold_dml_probe WHERE id = 2")?
                .affected_rows,
            1
        );
        Err(RedDBError::Query(
            "injected DELETE event callback failure".into(),
        ))
    });
    assert!(res
        .expect_err("callback fails")
        .to_string()
        .contains("injected DELETE event callback failure"));
    assert_eq!(
        observe(&rt, "SELECT id FROM cold_dml_probe ORDER BY id"),
        original
    );
    assert_eq!(rt.snapshot_manager().oldest_active_xid(), None);
}

#[test]
fn cold_queue_position_reads_fail_before_enqueue_and_retry_preserves_order() {
    let (_dir, rt) = runtime();
    exec(&rt, "CREATE QUEUE cold_position_probe");
    for payload in [Value::text("first"), Value::text("x".repeat(32 * 1024))] {
        rt.enqueue_event_payload("cold_position_probe", payload)
            .expect("seed");
    }
    let manager = rt
        .db()
        .store()
        .get_collection("cold_position_probe")
        .expect("queue");
    let expected_max = manager
        .query_all(|_| true)
        .into_iter()
        .filter_map(|e| match e.kind {
            EntityKind::QueueMessage { position, .. } => Some(position),
            _ => None,
        })
        .max()
        .expect("tail");
    rt.db().store().persist().expect("publish");
    install_indexed_cold(&rt, "cold_position_probe", 4096);
    assert!(rt
        .enqueue_event_payload("cold_position_probe", Value::text("must not publish"))
        .is_err());
    assert_eq!(manager.count(), 2);
    install_indexed_cold(&rt, "cold_position_probe", 128 * 1024);
    let id = rt
        .enqueue_event_payload("cold_position_probe", Value::text("retry"))
        .expect("retry");
    let inserted = manager.try_get(id, 4096).expect("read").expect("message");
    assert!(
        matches!(inserted.kind, EntityKind::QueueMessage { position, .. } if position == expected_max + 1)
    );
}

#[test]
fn cold_queue_group_and_wait_cap_survive_checkpoint() {
    let dir = tempfile::tempdir().expect("cold queue fixture");
    let rt = RedDBRuntime::with_options(
        RedDBOptions::persistent(dir.path().join("queue.rdb"))
            .with_memory_budget(32 * 1024 * 1024)
            .with_bounded_disk_residency(true),
    )
    .expect("runtime");
    exec_all(
        &rt,
        &[
            "CREATE QUEUE cold_queue_metadata",
            "QUEUE GROUP CREATE cold_queue_metadata workers",
            "SET CONFIG queue.max_wait_ms = 1",
        ],
    );
    rt.checkpoint().expect("publish");
    let err = rt
        .execute_query(
            "QUEUE READ cold_queue_metadata GROUP workers CONSUMER probe COUNT 1 WAIT 5ms",
        )
        .expect_err("wait cap");
    assert!(
        err.to_string().contains("server cap") && err.to_string().contains("= 1ms"),
        "{err}"
    );
    assert_eq!(
        q_len(
            &rt,
            "QUEUE READ cold_queue_metadata GROUP workers CONSUMER probe COUNT 1 WAIT 1ms"
        ),
        0
    );
}

#[test]
fn cold_queue_projection_reads_backing_and_propagates_read_limits() {
    let (_dir, rt) = runtime();
    exec(&rt, "CREATE QUEUE cold_projection");
    for payload in [Value::text("first"), Value::text("x".repeat(32 * 1024))] {
        rt.enqueue_event_payload("cold_projection", payload)
            .expect("seed");
    }
    rt.db().store().persist().expect("checkpoint");
    install_indexed_cold(&rt, "cold_projection", 4096);
    assert!(rt
        .execute_query("SELECT payload FROM QUEUE cold_projection LIMIT 10")
        .is_err());
    install_indexed_cold(&rt, "cold_projection", 128 * 1024);
    let res = exec(&rt, "SELECT payload FROM QUEUE cold_projection LIMIT 10");
    assert_eq!(res.result.records.len(), 2);
    assert_eq!(
        res.result.records[0].get("payload"),
        Some(&Value::text("first"))
    );
    assert_eq!(
        res.result.records[1].get("payload"),
        Some(&Value::text("x".repeat(32 * 1024)))
    );
}
