use super::*;
use std::sync::{mpsc, Mutex};
use std::time::Duration;

const TIMEOUT: Duration = Duration::from_secs(10);
const PROBE: Duration = Duration::from_millis(100);

fn exec(rt: &crate::RedDBRuntime, sql: &str) -> crate::RuntimeQueryResult {
    rt.execute_query(sql).expect(sql)
}

fn row(id: i64) -> MutationRow {
    MutationRow {
        fields: vec![("record_key".to_string(), Value::Integer(id))],
        metadata: Vec::new(),
        node_links: Vec::new(),
        vector_links: Vec::new(),
    }
}

fn pause_before_build(rt: &crate::RedDBRuntime) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
    let (snap_tx, snap_rx) = mpsc::channel();
    let (rel_tx, rel_rx) = mpsc::channel();
    let rel_rx = Mutex::new(rel_rx);
    *rt.index_store_ref().before_build.lock() = Some(Arc::new(move || {
        snap_tx.send(()).expect("builder paused");
        rel_rx
            .lock()
            .expect("rx")
            .recv_timeout(TIMEOUT)
            .expect("resume builder");
    }));
    (snap_rx, rel_tx)
}

fn assert_hash_indexed(rt: &crate::RedDBRuntime, index: &str, keys: impl IntoIterator<Item = i64>) {
    for id in keys {
        assert_eq!(
            rt.index_store_ref()
                .hash_lookup("topology_records", index, &id.to_le_bytes())
                .expect("lookup")
                .len(),
            1
        );
    }
}

#[test]
fn admitted_rows_keep_their_index_topology_until_maintenance_finishes() {
    for batch_size in [1, 3] {
        for op in [
            "create",
            "drop",
            "rebuild",
            "tenant",
            "tenant_drop",
            "rehydrate",
            "drop_table",
        ] {
            let rt = crate::RedDBRuntime::in_memory().expect("runtime");
            exec(
                &rt,
                "CREATE TABLE topology_records (record_key INT, tenant_key INT)",
            );
            if op != "create" {
                exec(
                    &rt,
                    "CREATE INDEX record_lookup ON topology_records (record_key) USING HASH",
                );
            }
            if op == "tenant_drop" {
                rt.register_tenant_table("topology_records", "tenant_key");
            }
            if op == "rehydrate" {
                rt.index_store_ref()
                    .drop_index("record_lookup", "topology_records");
            }
            let (adm_tx, adm_rx) = mpsc::channel();
            let (rel_tx, rel_rx) = mpsc::channel();
            let rel_rx = Mutex::new(rel_rx);
            let hook = || {
                adm_tx.send(()).expect("announce admission");
                rel_rx
                    .lock()
                    .expect("rx")
                    .recv_timeout(TIMEOUT)
                    .expect("release writer");
            };
            let early = std::thread::scope(|scope| {
                let writer = scope.spawn(|| {
                    let mut engine = MutationEngine::new(&rt).with_suppress_events();
                    engine.after_admission = Some(&hook);
                    let rows = (0..batch_size)
                        .map(|id| {
                            let mut r = row(id);
                            if op == "tenant_drop" {
                                r.fields
                                    .push(("tenant_key".into(), Value::text("tenant-a")));
                            }
                            r
                        })
                        .collect();
                    engine.apply("topology_records".into(), rows)
                });
                adm_rx.recv_timeout(TIMEOUT).expect("writer admitted");
                let (start_tx, start_rx) = mpsc::channel();
                let (done_tx, done_rx) = mpsc::channel();
                let rt_ref = &rt;
                let ddl = scope.spawn(move || {
                    start_tx.send(()).expect("DDL started");
                    let res = match op {
                        "create" => rt_ref.execute_query("CREATE INDEX record_lookup ON topology_records (record_key) USING HASH").map(|_| ()),
                        "drop" => rt_ref.execute_query("DROP INDEX record_lookup ON topology_records").map(|_| ()),
                        "rebuild" => rt_ref.rebuild_runtime_indexes_for_table("topology_records"),
                        "tenant" => { rt_ref.register_tenant_table("topology_records", "tenant_key"); Ok(()) }
                        "tenant_drop" => { rt_ref.unregister_tenant_table("topology_records"); Ok(()) }
                        "rehydrate" => rt_ref.rehydrate_runtime_index_registry(),
                        "drop_table" => rt_ref.execute_query("DROP TABLE topology_records").map(|_| ()),
                        _ => unreachable!(),
                    };
                    done_tx.send(()).expect("DDL completed");
                    res
                });
                start_rx.recv_timeout(TIMEOUT).expect("DDL attempted");
                let early = done_rx.recv_timeout(PROBE).is_ok();
                rel_tx.send(()).expect("resume writer");
                writer.join().expect("writer").expect("insert");
                ddl.join().expect("DDL").expect("DDL");
                early
            });
            assert!(
                !early,
                "{op} changed topology before {batch_size}-row write finished"
            );
            if matches!(op, "create" | "rebuild" | "rehydrate") {
                assert_hash_indexed(&rt, "record_lookup", 0..batch_size);
            }
        }
    }
}

#[test]
fn index_backfill_keeps_rows_stable_until_registration() {
    for batch_size in [1, 3] {
        let rt = crate::RedDBRuntime::in_memory().expect("runtime");
        exec(&rt, "CREATE TABLE topology_records (record_key INT)");
        let (snap_rx, rel_tx) = pause_before_build(&rt);
        let early = std::thread::scope(|scope| {
            let ddl = scope.spawn(|| {
                rt.execute_query(
                    "CREATE INDEX record_lookup ON topology_records (record_key) USING HASH",
                )
            });
            snap_rx.recv_timeout(TIMEOUT).expect("snapshot taken");
            let (start_tx, start_rx) = mpsc::channel();
            let (done_tx, done_rx) = mpsc::channel();
            let rt_ref = &rt;
            let writer = scope.spawn(move || {
                start_tx.send(()).expect("writer started");
                let res = MutationEngine::new(rt_ref).with_suppress_events().apply(
                    "topology_records".into(),
                    (0..batch_size).map(row).collect(),
                );
                done_tx.send(()).expect("writer completed");
                res
            });
            start_rx.recv_timeout(TIMEOUT).expect("writer attempted");
            let early = done_rx.recv_timeout(PROBE).is_ok();
            rel_tx.send(()).expect("resume backfill");
            ddl.join().expect("DDL").expect("create index");
            writer.join().expect("writer").expect("insert");
            early
        });
        assert_hash_indexed(&rt, "record_lookup", 0..batch_size);
        assert!(
            !early,
            "row publication waits for the index snapshot to be installed"
        );
    }
}

#[test]
fn admitted_writer_allows_other_row_writers_and_unrelated_ddl() {
    let rt = crate::RedDBRuntime::in_memory().expect("runtime");
    exec(&rt, "CREATE TABLE topology_records (record_key INT)");
    exec(&rt, "CREATE TABLE other_records (record_key INT)");
    let (adm_tx, adm_rx) = mpsc::channel();
    let (rel_tx, rel_rx) = mpsc::channel();
    let rel_rx = Mutex::new(rel_rx);
    let hook = || {
        adm_tx.send(()).expect("admitted");
        rel_rx
            .lock()
            .expect("rx")
            .recv_timeout(TIMEOUT)
            .expect("resume writer");
    };
    std::thread::scope(|scope| {
        let first = scope.spawn(|| {
            let mut engine = MutationEngine::new(&rt).with_suppress_events();
            engine.after_admission = Some(&hook);
            engine.apply("topology_records".into(), vec![row(1)])
        });
        adm_rx.recv_timeout(TIMEOUT).expect("writer paused");
        MutationEngine::new(&rt)
            .with_suppress_events()
            .apply("topology_records".into(), vec![row(2)])
            .expect("parallel row writer");
        exec(
            &rt,
            "CREATE INDEX other_lookup ON other_records (record_key) USING HASH",
        );
        rel_tx.send(()).expect("release first writer");
        first.join().expect("first").expect("first insert");
    });
    assert_eq!(
        rt.db()
            .store()
            .get_collection("topology_records")
            .expect("coll")
            .query_all(|_| true)
            .len(),
        2
    );
}

#[test]
fn concurrent_first_id_inserts_share_one_complete_automatic_index() {
    for batch_size in [1, 3] {
        let rt = crate::RedDBRuntime::in_memory().expect("runtime");
        exec(&rt, "CREATE TABLE topology_records (id INT)");
        let start = std::sync::Barrier::new(8);
        std::thread::scope(|scope| {
            for worker in 0..8 {
                let (rt, start) = (&rt, &start);
                scope.spawn(move || {
                    start.wait();
                    let rows = (0..batch_size)
                        .map(|off| {
                            let mut r = row(worker * batch_size + off);
                            r.fields[0].0 = "id".into();
                            r
                        })
                        .collect();
                    MutationEngine::new(rt)
                        .with_suppress_events()
                        .apply("topology_records".into(), rows)
                        .expect("concurrent first insert");
                });
            }
        });
        assert_eq!(
            rt.index_store_ref().list_indices("topology_records").len(),
            1
        );
        assert_hash_indexed(&rt, "idx_id", 0..8 * batch_size);
    }
}

#[test]
fn denied_admission_releases_topology_for_ddl_and_retry() {
    let rt = crate::RedDBRuntime::with_options(
        crate::RedDBOptions::in_memory().with_memory_budget(128 * 1024),
    )
    .expect("runtime");
    exec(&rt, "CREATE TABLE topology_records (id INT)");
    rt.refresh_memory_accounting();
    let remaining = rt.memory_budget().resolved_bytes - rt.memory_accounting().total_used_bytes();
    let res = rt
        .admit_non_evictable_growth(
            crate::storage::memory_pools::MemoryPool::SegmentArena,
            "test pressure",
            remaining,
        )
        .expect("reserve");
    assert!(rt
        .execute_query("INSERT INTO topology_records (id) VALUES (1)")
        .is_err());
    assert!(rt
        .index_store_ref()
        .collection_topology_lock("topology_records")
        .try_write()
        .is_some());
    assert!(rt
        .index_store_ref()
        .list_indices("topology_records")
        .is_empty());
    drop(res);
    exec(
        &rt,
        "CREATE INDEX record_lookup ON topology_records (id) USING HASH",
    );
    exec(&rt, "INSERT INTO topology_records (id) VALUES (1)");
}

#[test]
fn newly_published_unique_index_serializes_waiting_writers_before_storage() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let rt = crate::RedDBRuntime::in_memory().expect("runtime");
    exec(&rt, "CREATE TABLE topology_records (record_key INT)");
    let (snap_rx, build_rel_tx) = pause_before_build(&rt);
    let admitted = AtomicUsize::new(0);
    let (adm_tx, adm_rx) = mpsc::channel();
    let release = (Mutex::new(false), std::sync::Condvar::new());
    let hook = || {
        admitted.fetch_add(1, Ordering::SeqCst);
        adm_tx.send(()).expect("writer admitted");
        let (guard, timeout) = release
            .1
            .wait_timeout_while(release.0.lock().expect("flag"), TIMEOUT, |r| !*r)
            .expect("wait");
        drop(guard);
        assert!(!timeout.timed_out(), "resume admitted writer");
    };
    let successes = std::thread::scope(|scope| {
        let ddl = scope.spawn(|| {
            rt.execute_query(
                "CREATE UNIQUE INDEX record_lookup ON topology_records (record_key) USING HASH",
            )
        });
        snap_rx
            .recv_timeout(TIMEOUT)
            .expect("unique snapshot taken");
        let (start_tx, start_rx) = mpsc::channel();
        let writers: Vec<_> = (0..8)
            .map(|_| {
                let (rt, hook, start_tx) = (&rt, &hook, start_tx.clone());
                scope.spawn(move || {
                    start_tx.send(()).expect("writer started");
                    let mut engine = MutationEngine::new(rt).with_suppress_events();
                    engine.after_admission = Some(hook);
                    engine.apply("topology_records".into(), vec![row(42)])
                })
            })
            .collect();
        for _ in 0..8 {
            start_rx.recv_timeout(TIMEOUT).expect("writers attempting");
        }
        let before_pub = adm_rx.recv_timeout(PROBE).is_ok();
        build_rel_tx.send(()).expect("publish unique index");
        ddl.join().expect("DDL").expect("unique index built");
        if !before_pub {
            adm_rx.recv_timeout(TIMEOUT).expect("first admitted writer");
        }
        let second = adm_rx.recv_timeout(PROBE).is_ok();
        *release.0.lock().expect("flag") = true;
        release.1.notify_all();
        let ok = writers
            .into_iter()
            .map(|w| w.join().expect("writer"))
            .filter(Result::is_ok)
            .count();
        assert!(!before_pub, "writers wait for unique publication");
        assert!(
            !second,
            "only one equal key reaches admission before storage"
        );
        ok
    });
    assert_eq!(successes, 1);
    assert_eq!(admitted.load(Ordering::SeqCst), 1);
    assert_eq!(
        rt.db()
            .store()
            .get_collection("topology_records")
            .expect("coll")
            .query_all(|_| true)
            .len(),
        1
    );
    assert_hash_indexed(&rt, "record_lookup", [42]);
}
