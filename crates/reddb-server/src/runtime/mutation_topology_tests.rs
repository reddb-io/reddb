use super::*;
use std::sync::mpsc;
use std::time::Duration;

fn row(id: i64) -> MutationRow {
    MutationRow {
        fields: vec![("record_key".to_string(), Value::Integer(id))],
        metadata: Vec::new(),
        node_links: Vec::new(),
        vector_links: Vec::new(),
    }
}

#[test]
fn admitted_rows_keep_their_index_topology_until_maintenance_finishes() {
    for batch_size in [1, 3] {
        for operation in [
            "create",
            "drop",
            "rebuild",
            "tenant",
            "tenant_drop",
            "rehydrate",
            "drop_table",
        ] {
            let runtime = crate::RedDBRuntime::in_memory().expect("");
            runtime.exec("CREATE TABLE topology_records (record_key INT, tenant_key INT)");
            if operation != "create" {
                runtime
                    .exec("CREATE INDEX record_lookup ON topology_records (record_key) USING HASH");
            }
            if operation == "tenant_drop" {
                runtime.register_tenant_table("topology_records", "tenant_key");
            }
            if operation == "rehydrate" {
                runtime
                    .index_store_ref()
                    .drop_index("record_lookup", "topology_records");
            }
            let (admitted_send, admitted_receive) = mpsc::channel();
            let (release_send, release_receive) = mpsc::channel();
            let release_receive = std::sync::Mutex::new(release_receive);
            let hook = || {
                admitted_send.send(()).expect("");
                release_receive
                    .lock()
                    .expect("")
                    .recv_timeout(Duration::from_secs(10))
                    .expect("");
            };
            let completed_early = std::thread::scope(|scope| {
                let writer = scope.spawn(|| {
                    let mut engine = MutationEngine::new(&runtime).with_suppress_events();
                    engine.after_admission = Some(&hook);
                    let rows = (0..batch_size)
                        .map(|id| {
                            let mut row = row(id);
                            if operation == "tenant_drop" {
                                row.fields
                                    .push(("tenant_key".to_string(), Value::text("tenant-a")));
                            }
                            row
                        })
                        .collect();
                    engine.apply("topology_records".to_string(), rows)
                });
                admitted_receive
                    .recv_timeout(Duration::from_secs(10))
                    .expect("");
                let (started_send, started_receive) = mpsc::channel();
                let (done_send, done_receive) = mpsc::channel();
                let runtime = &runtime;
                let ddl = scope.spawn(move || {
                    started_send.send(()).expect("");
                    let result = match operation {
                        "create" => runtime.execute_query(
                            "CREATE INDEX record_lookup ON topology_records (record_key) USING HASH"
                        ).map(|_| ()),
                        "drop" => runtime.execute_query(
                            "DROP INDEX record_lookup ON topology_records"
                        ).map(|_| ()),
                        "rebuild" => runtime.rebuild_runtime_indexes_for_table("topology_records"),
                        "tenant" => {
                            runtime.register_tenant_table("topology_records", "tenant_key");
                            Ok(())
                        }
                        "tenant_drop" => {
                            runtime.unregister_tenant_table("topology_records");
                            Ok(())
                        }
                        "rehydrate" => runtime.rehydrate_runtime_index_registry(),
                        "drop_table" => runtime.execute_query("DROP TABLE topology_records").map(|_| ()),
                        _ => unreachable!(),
                    };
                    done_send.send(()).expect("");
                    result
                });
                started_receive
                    .recv_timeout(Duration::from_secs(10))
                    .expect("");
                let completed_early = done_receive
                    .recv_timeout(Duration::from_millis(100))
                    .is_ok();
                release_send.send(()).expect("");
                writer.join().expect("").expect("");
                ddl.join().expect("").expect("");
                completed_early
            });
            assert!(!completed_early);
            if matches!(operation, "create" | "rebuild" | "rehydrate") {
                for id in 0..batch_size {
                    assert_eq!(
                        runtime
                            .index_store_ref()
                            .hash_lookup("topology_records", "record_lookup", &id.to_le_bytes())
                            .expect("")
                            .len(),
                        1
                    );
                }
            }
        }
    }
}

#[test]
fn index_backfill_keeps_rows_stable_until_registration() {
    for batch_size in [1, 3] {
        let runtime = crate::RedDBRuntime::in_memory().expect("");
        runtime.exec("CREATE TABLE topology_records (record_key INT)");
        let (snapshot_send, snapshot_receive) = mpsc::channel();
        let (release_send, release_receive) = mpsc::channel();
        let release_receive = std::sync::Mutex::new(release_receive);
        *runtime.index_store_ref().before_build.lock() = Some(Arc::new(move || {
            snapshot_send.send(()).expect("");
            release_receive
                .lock()
                .expect("")
                .recv_timeout(Duration::from_secs(10))
                .expect("");
        }));
        let published_early = std::thread::scope(|scope| {
            let ddl = scope.spawn(|| {
                runtime.execute_query(
                    "CREATE INDEX record_lookup ON topology_records (record_key) USING HASH",
                )
            });
            snapshot_receive
                .recv_timeout(Duration::from_secs(10))
                .expect("");
            let (started_send, started_receive) = mpsc::channel();
            let (done_send, done_receive) = mpsc::channel();
            let runtime = &runtime;
            let writer = scope.spawn(move || {
                started_send.send(()).expect("");
                let result = MutationEngine::new(runtime).with_suppress_events().apply(
                    "topology_records".to_string(),
                    (0..batch_size).map(row).collect(),
                );
                done_send.send(()).expect("");
                result
            });
            started_receive
                .recv_timeout(Duration::from_secs(10))
                .expect("");
            let published_early = done_receive
                .recv_timeout(Duration::from_millis(100))
                .is_ok();
            release_send.send(()).expect("");
            ddl.join().expect("").expect("");
            writer.join().expect("").expect("");
            published_early
        });
        for id in 0..batch_size {
            assert_eq!(
                runtime
                    .index_store_ref()
                    .hash_lookup("topology_records", "record_lookup", &id.to_le_bytes())
                    .expect("")
                    .len(),
                1
            );
        }
        assert!(!published_early);
    }
}

#[test]
fn admitted_writer_allows_other_row_writers_and_unrelated_ddl() {
    let runtime = crate::RedDBRuntime::in_memory().expect("");
    runtime.exec("CREATE TABLE topology_records (record_key INT)");
    runtime.exec("CREATE TABLE other_records (record_key INT)");
    let (admitted_send, admitted_receive) = mpsc::channel();
    let (release_send, release_receive) = mpsc::channel();
    let release_receive = std::sync::Mutex::new(release_receive);
    let hook = || {
        admitted_send.send(()).expect("");
        release_receive
            .lock()
            .expect("")
            .recv_timeout(Duration::from_secs(10))
            .expect("");
    };
    std::thread::scope(|scope| {
        let first = scope.spawn(|| {
            let mut engine = MutationEngine::new(&runtime).with_suppress_events();
            engine.after_admission = Some(&hook);
            engine.apply("topology_records".to_string(), vec![row(1)])
        });
        admitted_receive
            .recv_timeout(Duration::from_secs(10))
            .expect("");
        MutationEngine::new(&runtime)
            .with_suppress_events()
            .apply("topology_records".to_string(), vec![row(2)])
            .expect("");
        runtime.exec("CREATE INDEX other_lookup ON other_records (record_key) USING HASH");
        release_send.send(()).expect("");
        first.join().expect("").expect("");
    });
    assert_eq!(
        runtime
            .db()
            .store()
            .get_collection("topology_records")
            .expect("")
            .query_all(|_| true)
            .len(),
        2
    );
}

#[test]
fn concurrent_first_id_inserts_share_one_complete_automatic_index() {
    for batch_size in [1, 3] {
        let runtime = crate::RedDBRuntime::in_memory().expect("");
        runtime.exec("CREATE TABLE topology_records (id INT)");
        let start = std::sync::Barrier::new(8);
        std::thread::scope(|scope| {
            for worker in 0..8 {
                let runtime = &runtime;
                let start = &start;
                scope.spawn(move || {
                    start.wait();
                    let rows = (0..batch_size)
                        .map(|offset| {
                            let mut row = row(worker * batch_size + offset);
                            row.fields[0].0 = "id".to_string();
                            row
                        })
                        .collect();
                    MutationEngine::new(runtime)
                        .with_suppress_events()
                        .apply("topology_records".to_string(), rows)
                        .expect("");
                });
            }
        });
        assert_eq!(
            runtime
                .index_store_ref()
                .list_indices("topology_records")
                .len(),
            1
        );
        for id in 0..8 * batch_size {
            assert_eq!(
                runtime
                    .index_store_ref()
                    .hash_lookup("topology_records", "idx_id", &id.to_le_bytes())
                    .expect("")
                    .len(),
                1
            );
        }
    }
}

#[test]
fn denied_admission_releases_topology_for_ddl_and_retry() {
    let runtime = crate::RedDBRuntime::with_options(
        crate::RedDBOptions::in_memory().with_memory_budget(128 * 1024),
    )
    .expect("");
    runtime.exec("CREATE TABLE topology_records (id INT)");
    runtime.refresh_memory_accounting();
    let remaining =
        runtime.memory_budget().resolved_bytes - runtime.memory_accounting().total_used_bytes();
    let reservation = runtime
        .admit_non_evictable_growth(
            crate::storage::memory_pools::MemoryPool::SegmentArena,
            "test pressure",
            remaining,
        )
        .expect("");
    assert!(runtime
        .execute_query("INSERT INTO topology_records (id) VALUES (1)")
        .is_err());
    let lock = runtime
        .index_store_ref()
        .collection_topology_lock("topology_records");
    assert!(lock.try_write().is_some());
    assert!(runtime
        .index_store_ref()
        .list_indices("topology_records")
        .is_empty());
    drop(reservation);
    runtime.exec("CREATE INDEX record_lookup ON topology_records (id) USING HASH");
    runtime.exec("INSERT INTO topology_records (id) VALUES (1)");
}

#[test]
fn newly_published_unique_index_serializes_waiting_writers_before_storage() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let runtime = crate::RedDBRuntime::in_memory().expect("");
    runtime.exec("CREATE TABLE topology_records (record_key INT)");
    let (snapshot_send, snapshot_receive) = mpsc::channel();
    let (build_release_send, build_release_receive) = mpsc::channel();
    let build_release_receive = std::sync::Mutex::new(build_release_receive);
    *runtime.index_store_ref().before_build.lock() = Some(Arc::new(move || {
        snapshot_send.send(()).expect("");
        build_release_receive
            .lock()
            .expect("")
            .recv_timeout(Duration::from_secs(10))
            .expect("");
    }));
    let admitted = AtomicUsize::new(0);
    let (admitted_send, admitted_receive) = mpsc::channel();
    let release = (std::sync::Mutex::new(false), std::sync::Condvar::new());
    let hook = || {
        admitted.fetch_add(1, Ordering::SeqCst);
        admitted_send.send(()).expect("");
        let (_release_guard, timeout) = release
            .1
            .wait_timeout_while(
                release.0.lock().expect(""),
                Duration::from_secs(10),
                |released| !*released,
            )
            .expect("");
        assert!(!timeout.timed_out());
    };
    let successes = std::thread::scope(|scope| {
        let ddl = scope.spawn(|| {
            runtime.execute_query(
                "CREATE UNIQUE INDEX record_lookup ON topology_records (record_key) USING HASH",
            )
        });
        snapshot_receive
            .recv_timeout(Duration::from_secs(10))
            .expect("");
        let (started_send, started_receive) = mpsc::channel();
        let mut writers = Vec::new();
        for _ in 0..8 {
            let runtime = &runtime;
            let hook = &hook;
            let started_send = started_send.clone();
            writers.push(scope.spawn(move || {
                started_send.send(()).expect("");
                let mut engine = MutationEngine::new(runtime).with_suppress_events();
                engine.after_admission = Some(hook);
                engine.apply("topology_records".to_string(), vec![row(42)])
            }));
        }
        for _ in 0..8 {
            started_receive
                .recv_timeout(Duration::from_secs(10))
                .expect("");
        }
        let admitted_before_publication = admitted_receive
            .recv_timeout(Duration::from_millis(100))
            .is_ok();
        build_release_send.send(()).expect("");
        ddl.join().expect("").expect("");
        if !admitted_before_publication {
            admitted_receive
                .recv_timeout(Duration::from_secs(10))
                .expect("");
        }
        let second_admitted = admitted_receive
            .recv_timeout(Duration::from_millis(100))
            .is_ok();
        *release.0.lock().expect("") = true;
        release.1.notify_all();
        let successes = writers
            .into_iter()
            .map(|writer| writer.join().expect(""))
            .filter(Result::is_ok)
            .count();
        assert!(!admitted_before_publication);
        assert!(!second_admitted);
        successes
    });
    assert_eq!(successes, 1);
    assert_eq!(admitted.load(Ordering::SeqCst), 1);
    assert_eq!(
        runtime
            .db()
            .store()
            .get_collection("topology_records")
            .expect("")
            .query_all(|_| true)
            .len(),
        1
    );
    assert_eq!(
        runtime
            .index_store_ref()
            .hash_lookup("topology_records", "record_lookup", &42i64.to_le_bytes())
            .expect("")
            .len(),
        1
    );
}
