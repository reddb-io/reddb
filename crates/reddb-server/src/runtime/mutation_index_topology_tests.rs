use super::index_store::MutationTestPhase;
use crate::application::entity::{
    CreateDocumentInput, CreateNodeInput, CreateRowInput, DeleteEntityInput, PatchEntityInput,
    PatchEntityOperation, PatchEntityOperationType,
};
use crate::application::ports::RuntimeEntityPort;
use crate::storage::EntityId;
use crate::{RedDBResult, RedDBRuntime};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

const COLLECTION: &str = "mutation_records";
const TIMEOUT: Duration = Duration::from_secs(10);
const BLOCKING_PROBE: Duration = Duration::from_millis(100);

#[test]
fn graph_autocommit_snapshot_excludes_insert_before_wal_publication() {
    use crate::application::vcs::{Author, CreateCommitInput};
    use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};

    let runtime = RedDBRuntime::in_memory().unwrap();
    set_current_connection_id(89001);
    runtime.exec("CREATE GRAPH graph_publication");
    runtime
        .vcs_set_versioned("graph_publication", true)
        .unwrap();
    let (published_send, published_receive) = mpsc::channel();
    let (release_send, release_receive) = mpsc::channel();
    std::thread::scope(|scope| {
        let writer_runtime = &runtime;
        let writer = scope.spawn(move || {
            let runtime = writer_runtime;
            set_current_connection_id(89002);
            let result = runtime.with_versioned_graph_insert(|| {
                let result = runtime.execute_query(
                    "INSERT INTO graph_publication NODE (label, node_type, score) VALUES ('later', 'person', 2)",
                )?;
                assert!(runtime.snapshot_manager().is_active(runtime.graph_insert_xid().unwrap()));
                published_send.send(()).unwrap();
                release_receive.recv_timeout(TIMEOUT).unwrap();
                Ok(result)
            });
            clear_current_connection_id();
            result
        });
        published_receive.recv_timeout(TIMEOUT).unwrap();
        let snapshot = runtime
            .vcs_commit(CreateCommitInput {
                connection_id: 89001,
                message: "during insert".into(),
                author: Author {
                    name: "test".into(),
                    email: "test@reddb.io".into(),
                },
                allow_empty: true,
                ..Default::default()
            })
            .unwrap();
        release_send.send(()).unwrap();
        writer.join().unwrap().unwrap();
        let result = runtime.exec(&format!(
            "SELECT score FROM graph_publication AS OF COMMIT '{}' WHERE label = 'later'",
            snapshot.hash
        ));
        assert!(result.result.records.is_empty());
        assert_eq!(
            runtime
                .exec("SELECT score FROM graph_publication WHERE label = 'later'")
                .result
                .records
                .len(),
            1
        );
    });
    clear_current_connection_id();
}

#[test]
fn graph_autocommit_wal_failure_hides_insert_after_recovery() {
    use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
    use crate::RedDBOptions;

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("graph-failed-insert.rdb");
    {
        let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
        set_current_connection_id(89003);
        runtime.exec("CREATE GRAPH graph_failed_insert");
        runtime
            .vcs_set_versioned("graph_failed_insert", true)
            .unwrap();
        runtime
            .db()
            .store()
            .test_fail_deferred_wal_append
            .store(true, Ordering::SeqCst);
        let error = runtime.exec_err(
            "INSERT INTO graph_failed_insert NODE (label, node_type) VALUES ('failed', 'person')",
        );
        assert!(error
            .to_string()
            .contains("injected deferred WAL append failure"));
        assert!(runtime
            .exec("SELECT * FROM graph_failed_insert WHERE label = 'failed'")
            .result
            .records
            .is_empty());
        assert_eq!(runtime.snapshot_manager().oldest_active_xid(), None);
        runtime.checkpoint().unwrap();
        clear_current_connection_id();
    }
    let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
    set_current_connection_id(89003);
    assert!(runtime
        .exec("SELECT * FROM graph_failed_insert WHERE label = 'failed'")
        .result
        .records
        .is_empty());
    clear_current_connection_id();
}

#[test]
fn graph_autocommit_joins_existing_wal_capture() {
    let runtime = RedDBRuntime::in_memory().unwrap();
    runtime.exec("CREATE GRAPH graph_nested_capture");
    runtime
        .vcs_set_versioned("graph_nested_capture", true)
        .unwrap();
    runtime.exec("SET CONFIG runtime.result_cache.enabled = true");
    let query = "SELECT * FROM graph_nested_capture WHERE label = 'nested'";
    assert!(runtime.exec(query).result.records.is_empty());
    assert!(runtime.exec(query).result.records.is_empty());
    runtime
        .with_deferred_store_wal_for_dml(true, || {
            let result = runtime.execute_query(
                "INSERT INTO graph_nested_capture NODE (label, node_type) VALUES ('nested', 'person')",
            );
            let xid = runtime.graph_insert_xid().expect("");
            assert!(runtime.snapshot_manager().is_active(xid));
            assert_eq!(
                runtime.exec(query).result.records.len(),
                1);
            result
        })
        .unwrap();
    assert!(runtime.graph_insert_xid().is_none());
    assert_eq!(runtime.exec(query).result.records.len(), 1);
}

#[test]
fn graph_autocommit_outer_wal_failure_rolls_back_graph_writer() {
    let runtime = RedDBRuntime::in_memory().unwrap();
    runtime.exec("CREATE GRAPH graph_outer_failure");
    runtime
        .vcs_set_versioned("graph_outer_failure", true)
        .unwrap();
    runtime
        .db()
        .store()
        .test_fail_deferred_wal_append
        .store(true, Ordering::SeqCst);
    let error = runtime
        .with_deferred_store_wal_for_dml(true, || {
            runtime.execute_query(
            "INSERT INTO graph_outer_failure NODE (label, node_type) VALUES ('failed', 'person')",
        )
        })
        .expect_err("outer WAL failure must roll back the graph writer");
    assert!(error
        .to_string()
        .contains("injected deferred WAL append failure"));
    assert!(runtime.graph_insert_xid().is_none());
    assert_eq!(runtime.snapshot_manager().oldest_active_xid(), None);
    assert!(runtime
        .exec("SELECT * FROM graph_outer_failure WHERE label = 'failed'")
        .result
        .records
        .is_empty());
    runtime
        .exec("INSERT INTO graph_outer_failure NODE (label, node_type) VALUES ('retry', 'person')");
    assert_eq!(
        runtime
            .exec("SELECT * FROM graph_outer_failure WHERE label = 'retry'")
            .result
            .records
            .len(),
        1
    );
}

#[test]
fn graph_autocommit_rejects_another_connections_wal_capture() {
    use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
    let runtime = RedDBRuntime::in_memory().unwrap();
    set_current_connection_id(89004);
    runtime.exec("CREATE GRAPH graph_other_connection");
    runtime
        .vcs_set_versioned("graph_other_connection", true)
        .unwrap();
    let error = runtime
        .with_deferred_store_wal_for_dml(true, || {
            set_current_connection_id(89005);
            let result = runtime.execute_query(
            "INSERT INTO graph_other_connection NODE (label, node_type) VALUES ('other', 'person')",
        );
            set_current_connection_id(89004);
            result
        })
        .expect_err("a connection must not use another connection's WAL capture");
    assert!(error.to_string().contains("unrelated WAL capture"));
    assert!(runtime
        .exec("SELECT * FROM graph_other_connection WHERE label = 'other'")
        .result
        .records
        .is_empty());
    clear_current_connection_id();
}

#[test]
fn graph_transaction_can_join_existing_wal_capture() {
    let runtime = RedDBRuntime::in_memory().unwrap();
    runtime.exec("CREATE GRAPH graph_nested_transaction");
    runtime
        .vcs_set_versioned("graph_nested_transaction", true)
        .unwrap();
    runtime.exec("BEGIN");
    runtime.with_deferred_store_wal_for_dml(true, || {
        runtime.execute_query(
            "INSERT INTO graph_nested_transaction NODE (label, node_type) VALUES ('nested', 'person')",
        )
    }).unwrap();
    runtime.exec("COMMIT");
    assert_eq!(
        runtime
            .exec("SELECT * FROM graph_nested_transaction WHERE label = 'nested'")
            .result
            .records
            .len(),
        1
    );
}

#[test]
fn autocommit_update_preserves_row_during_version_publication() {
    let runtime = RedDBRuntime::in_memory().expect("");
    runtime.exec("SET CONFIG runtime.result_cache.enabled = false");
    seed(&runtime, "table");
    let (paused_tx, paused_rx) = mpsc::channel();
    let (resume_tx, resume_rx) = mpsc::channel();
    let resume_rx = Mutex::new(resume_rx);
    *runtime.db().store().test_versioned_update_after_old.lock() = Some(Arc::new(move || {
        paused_tx.send(()).expect("");
        resume_rx.lock().expect("").recv_timeout(TIMEOUT).expect("");
    }));

    std::thread::scope(|scope| {
        let writer = scope.spawn(|| {
            runtime.execute_query("UPDATE mutation_records SET record_key = 1 WHERE record_key = 1")
        });
        paused_rx.recv_timeout(TIMEOUT).expect("");
        let (read_tx, read_rx) = mpsc::channel();
        let reader_runtime = &runtime;
        scope.spawn(move || {
            let result =
                reader_runtime.execute_query("SELECT * FROM mutation_records WHERE record_key = 1");
            read_tx
                .send(result.map(|result| result.result.records.len()))
                .expect("");
        });
        let observed = read_rx.recv_timeout(TIMEOUT);
        resume_tx.send(()).expect("");
        writer.join().expect("").expect("");
        assert_eq!(observed.expect("").expect(""), 1);
    });
}

#[test]
fn deferred_update_wal_failure_preserves_indexed_preimage() {
    let runtime = RedDBRuntime::in_memory().expect("");
    runtime.exec("SET CONFIG runtime.result_cache.enabled = false");
    seed(&runtime, "table");
    create_index(&runtime, COLLECTION, "mutation_lookup", true).expect("");
    runtime
        .db()
        .store()
        .test_fail_deferred_wal_append
        .store(true, Ordering::SeqCst);
    let failure = runtime.with_deferred_store_wal_for_dml(true, || {
        runtime.execute_query("UPDATE mutation_records SET record_key = 2 WHERE record_key = 1")?;
        let visible =
            runtime.execute_query("SELECT * FROM mutation_records WHERE record_key = 1")?;
        assert_eq!(visible.result.records.len(), 1);
        Ok(())
    });
    assert!(failure.is_err());
    assert_eq!(runtime.snapshot_manager().oldest_active_xid(), None);
    let old = runtime.exec("SELECT * FROM mutation_records WHERE record_key = 1");
    let new = runtime.exec("SELECT * FROM mutation_records WHERE record_key = 2");
    assert_eq!(old.result.records.len(), 1);
    assert_eq!(new.result.records.len(), 0);
}

#[test]
fn incomplete_autocommit_update_restores_indexed_preimage() {
    for phase in [1, 2] {
        let runtime = RedDBRuntime::in_memory().expect("");
        runtime.exec("SET CONFIG runtime.result_cache.enabled = false");
        seed(&runtime, "table");
        create_index(&runtime, COLLECTION, "mutation_lookup", true).expect("");
        runtime
            .db()
            .store()
            .test_fail_versioned_update_phase
            .store(phase, Ordering::SeqCst);
        assert!(runtime
            .execute_query("UPDATE mutation_records SET record_key = 2 WHERE record_key = 1")
            .is_err());
        assert_eq!(runtime.snapshot_manager().oldest_active_xid(), None);
        assert_eq!(
            runtime
                .exec("SELECT * FROM mutation_records WHERE record_key = 1")
                .result
                .records
                .len(),
            1
        );
        assert_eq!(
            runtime
                .exec("SELECT * FROM mutation_records WHERE record_key = 2")
                .result
                .records
                .len(),
            0
        );
    }
}

#[test]
fn a_fast_update_that_is_not_stored_ends() {
    use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};

    for phase in [1, 2] {
        let directory = tempfile::tempdir().expect("");
        let runtime = RedDBRuntime::with_options(crate::RedDBOptions::persistent(
            directory.path().join("fast-update.rdb"),
        ))
        .expect("");
        let run = |sql: &str| {
            set_current_connection_id(89_200);
            let result = runtime.execute_query(sql);
            clear_current_connection_id();
            result
        };
        for sql in [
            "SET CONFIG runtime.result_cache.enabled = false",
            "CREATE TABLE counted (id INTEGER PRIMARY KEY, code INTEGER, n INTEGER)",
            "CREATE INDEX counted_code ON counted (code)",
            "INSERT INTO counted (id, code, n) VALUES (1, 10, 0), (2, 20, 0)",
        ] {
            run(sql).expect(sql);
        }
        let update = "UPDATE counted SET n = n + 1 WHERE id = 1";
        assert_eq!(run(update).expect(update).engine, "runtime-dml-fast");
        let store = runtime.db().store();
        store
            .test_fail_versioned_update_phase
            .store(phase, Ordering::SeqCst);
        assert!(run(update).is_err());
        assert_eq!(
            store
                .test_fail_versioned_update_phase
                .load(Ordering::SeqCst),
            0
        );
        assert_eq!(runtime.snapshot_manager().oldest_active_xid(), None);

        for _ in 0..20 {
            assert_eq!(run(update).expect(update).engine, "runtime-dml-fast");
        }
        let manager = store.get_collection("counted").expect("");
        for round in 0..200 {
            if manager.count() == 2 {
                break;
            }
            if round % 10 == 0 {
                runtime.checkpoint().expect("");
            }
            runtime.try_reclaim_history_tick();
        }
        assert_eq!(manager.count(), 2);
        let by_index = Arc::new(AtomicBool::new(false));
        let seen = Arc::clone(&by_index);
        runtime
            .index_store_ref()
            .set_mutation_test_hook(Some(Arc::new(move |table: &str, phase| {
                if table == "counted" && phase == MutationTestPhase::IndexedReadChecked {
                    seen.store(true, Ordering::SeqCst);
                }
            })));
        run("BEGIN").expect("");
        let query = "SELECT n FROM counted WHERE code = 10";
        let found = run(query).expect(query).result.records;
        run("COMMIT").expect("");
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].get("n"), Some(&reddb_types::Value::Integer(21)));
        assert!(by_index.load(Ordering::SeqCst));
    }
}

#[test]
fn independent_primary_key_updates_prepare_concurrently() {
    let directory = tempfile::tempdir().expect("");
    let runtime = RedDBRuntime::with_options(
        crate::RedDBOptions::persistent(directory.path().join("point-updates.rdb"))
            .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped)
            .with_auto_checkpoint(0)
            .with_bounded_disk_residency(true)
            .with_memory_budget(1 << 30),
    )
    .expect("");
    runtime.exec("CREATE TABLE point_updates (id INTEGER PRIMARY KEY, n INTEGER)");
    runtime.exec("INSERT INTO point_updates (id, n) VALUES (1, 0), (2, 0)");
    runtime.checkpoint().expect("");

    let (ready_send, ready) = mpsc::channel();
    let release = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
    let hook_release = Arc::clone(&release);
    runtime
        .index_store_ref()
        .set_mutation_test_hook(Some(Arc::new(move |collection, phase| {
            if collection == "point_updates" && phase == MutationTestPhase::DmlPostImageCandidate {
                ready_send.send(()).expect("");
                let (lock, changed) = &*hook_release;
                let _guard = changed
                    .wait_while(lock.lock().unwrap(), |released| !*released)
                    .unwrap();
            }
        })));
    std::thread::scope(|scope| {
        let writers = [1, 2].map(|id| {
            let runtime = &runtime;
            scope.spawn(move || {
                crate::runtime::mvcc::set_current_connection_id(52_000 + id);
                runtime.execute_query(&format!(
                    "UPDATE point_updates SET n = n + 1 WHERE id = {id}"
                ))
            })
        });
        let overlapped = ready.recv_timeout(TIMEOUT).is_ok() && ready.recv_timeout(TIMEOUT).is_ok();
        let (inserted_send, inserted) = mpsc::channel();
        let database = &runtime;
        let duplicate = scope.spawn(move || {
            crate::runtime::mvcc::set_current_connection_id(52_003);
            let result = database.execute_query("INSERT INTO point_updates (id, n) VALUES (1, 9)");
            inserted_send.send(()).expect("");
            result
        });
        let insert_finished_early = inserted.recv_timeout(BLOCKING_PROBE).is_ok();
        let (lock, changed) = &*release;
        *lock.lock().unwrap() = true;
        changed.notify_all();
        for writer in writers {
            assert_eq!(writer.join().unwrap().expect("").affected_rows, 1);
        }
        assert!(overlapped);
        assert!(!insert_finished_early);
        assert!(duplicate.join().expect("").is_err());
    });
    runtime.index_store_ref().set_mutation_test_hook(None);
    let result = runtime.exec("SELECT id FROM point_updates WHERE n = 1");
    assert_eq!(result.result.records.len(), 2);
}

#[test]
fn failed_autocommit_update_preserves_preimage_after_restart() {
    for phase in [1, 2, 3, 4] {
        let directory = tempfile::tempdir().expect("");
        let path = directory.path().join("update-recovery.rdb");
        let mut options = crate::RedDBOptions::persistent(&path);
        if phase == 4 {
            options = options
                .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped)
                .with_group_commit_window_ms(1)
                .with_bounded_disk_residency(true)
                .with_memory_budget(1 << 30);
        }
        let runtime = RedDBRuntime::with_options(options.clone()).expect("");
        runtime.exec("SET CONFIG runtime.result_cache.enabled = false");
        seed(&runtime, "table");
        create_index(&runtime, COLLECTION, "mutation_lookup", true).expect("");
        runtime.checkpoint().expect("");
        let result = if phase < 3 {
            runtime
                .db()
                .store()
                .test_fail_versioned_update_phase
                .store(phase, Ordering::SeqCst);
            runtime
                .execute_query("UPDATE mutation_records SET record_key = 2 WHERE record_key = 1")
                .map(|_| ())
        } else {
            runtime
                .db()
                .store()
                .test_fail_deferred_wal_append
                .store(true, Ordering::SeqCst);
            let update = || {
                runtime
                    .execute_query(
                        "UPDATE mutation_records SET record_key = 2 WHERE record_key = 1",
                    )
                    .map(|_| ())
            };
            if phase == 3 {
                runtime.with_deferred_store_wal_for_dml(true, update)
            } else {
                update()
            }
        };
        assert!(result.is_err());
        if phase == 4 {
            assert!(result
                .unwrap_err()
                .to_string()
                .contains("injected row publication failure"));
            assert_eq!(
                runtime
                    .exec("SELECT * FROM mutation_records WHERE record_key = 1")
                    .result
                    .records
                    .len(),
                1
            );
            assert_eq!(
                runtime
                    .exec("SELECT * FROM mutation_records WHERE record_key = 2")
                    .result
                    .records
                    .len(),
                0
            );
        }
        drop(runtime);
        let reopened = RedDBRuntime::with_options(options).expect("");
        assert_eq!(
            reopened
                .exec("SELECT * FROM mutation_records WHERE record_key = 1")
                .result
                .records
                .len(),
            1
        );
        assert_eq!(
            reopened
                .exec("SELECT * FROM mutation_records WHERE record_key = 2")
                .result
                .records
                .len(),
            0
        );
    }
}

#[test]
fn deferred_update_rejects_competing_publication() {
    let runtime = RedDBRuntime::in_memory().expect("");
    runtime.exec("SET CONFIG runtime.result_cache.enabled = false");
    seed(&runtime, "table");
    create_index(&runtime, COLLECTION, "mutation_lookup", true).expect("");
    let mut competing_committed = false;
    let first = runtime.with_deferred_store_wal_for_dml(true, || {
        assert_eq!(
            runtime
                .execute_query("UPDATE mutation_records SET record_key = 2 WHERE record_key = 1")?
                .affected_rows,
            1
        );
        let competitor = runtime.clone();
        let competing = std::thread::spawn(move || {
            competitor
                .execute_query("UPDATE mutation_records SET record_key = 3 WHERE record_key = 1")
        })
        .join()
        .expect("");
        competing_committed = competing.is_ok_and(|result| result.affected_rows == 1);
        Ok(())
    });
    let rows = runtime.exec("SELECT * FROM mutation_records");
    assert_eq!(rows.result.records.len(), 1);
    assert_ne!(first.is_ok(), competing_committed);
    if first.is_err() {
        assert_eq!(
            runtime
                .exec("SELECT * FROM mutation_records WHERE record_key = 3")
                .result
                .records
                .len(),
            1
        );
    }
}

#[test]
fn native_insert_keeps_indexed_reads_visible_during_publication() {
    let runtime = RedDBRuntime::in_memory().expect("");
    seed(&runtime, "table");
    create_index(&runtime, COLLECTION, "mutation_lookup", true).expect("");
    let (published_send, published_receive) = mpsc::channel();
    let (release_send, release_receive) = mpsc::channel();
    let release_receive = Mutex::new(release_receive);
    *runtime.index_store_ref().mutation_hook.lock() = Some(Arc::new(move |collection, phase| {
        if collection == COLLECTION && phase == MutationTestPhase::StoragePublished {
            published_send.send(()).expect("");
            release_receive
                .lock()
                .expect("")
                .recv_timeout(TIMEOUT)
                .expect("");
        }
    }));
    std::thread::scope(|scope| {
        let writer = scope.spawn(|| {
            runtime.create_row(CreateRowInput {
                collection: COLLECTION.to_string(),
                fields: vec![("record_key".to_string(), reddb_types::Value::Integer(2))],
                ..Default::default()
            })
        });
        published_receive.recv_timeout(TIMEOUT).expect("");
        let observed = runtime
            .exec("SELECT * FROM mutation_records WHERE record_key = 2")
            .result
            .records
            .len();
        release_send.send(()).expect("");
        writer.join().expect("").expect("");
        assert_eq!(observed, 1);
    });
}

#[test]
fn native_patch_keeps_indexed_reads_visible_during_publication() {
    let runtime = RedDBRuntime::in_memory().expect("");
    let id = seed(&runtime, "table");
    create_index(&runtime, COLLECTION, "mutation_lookup", true).expect("");
    let (published_send, published_receive) = mpsc::channel();
    let (release_send, release_receive) = mpsc::channel();
    let release_receive = Mutex::new(release_receive);
    *runtime.index_store_ref().mutation_hook.lock() = Some(Arc::new(move |collection, phase| {
        if collection == COLLECTION && phase == MutationTestPhase::StoragePublished {
            published_send.send(()).expect("");
            release_receive
                .lock()
                .expect("")
                .recv_timeout(TIMEOUT)
                .expect("");
        }
    }));
    std::thread::scope(|scope| {
        let writer = scope.spawn(|| mutate(&runtime, "native_patch", id));
        published_receive.recv_timeout(TIMEOUT).expect("");
        let observed = runtime
            .exec("SELECT * FROM mutation_records WHERE record_key = 2")
            .result
            .records
            .len();
        release_send.send(()).expect("");
        writer.join().expect("").expect("");
        assert_eq!(observed, 1);
    });
}

#[test]
fn native_patch_marks_the_storage_index_publication_window() {
    let runtime = RedDBRuntime::in_memory().expect("");
    let id = seed(&runtime, "table");
    create_index(&runtime, COLLECTION, "mutation_lookup", true).expect("");
    let seen = Arc::new(AtomicBool::new(false));
    let marked = Arc::clone(&seen);
    let probe = runtime.clone();
    *runtime.index_store_ref().mutation_hook.lock() = Some(Arc::new(move |collection, phase| {
        if collection == COLLECTION && phase == MutationTestPhase::StoragePublished {
            marked.store(
                probe.index_store_ref().indexed_mutation_active(),
                Ordering::SeqCst,
            );
        }
    }));
    mutate(&runtime, "native_patch", id).expect("");
    *runtime.index_store_ref().mutation_hook.lock() = None;
    assert!(seen.load(Ordering::SeqCst));
}

#[test]
fn native_delete_marks_the_storage_index_publication_window() {
    let runtime = RedDBRuntime::in_memory().expect("");
    let id = seed(&runtime, "table");
    create_index(&runtime, COLLECTION, "mutation_lookup", true).expect("");
    let seen = Arc::new(AtomicBool::new(false));
    let marked = Arc::clone(&seen);
    let probe = runtime.clone();
    *runtime.index_store_ref().mutation_hook.lock() = Some(Arc::new(move |collection, phase| {
        if collection == COLLECTION && phase == MutationTestPhase::StoragePublished {
            marked.store(
                probe.index_store_ref().indexed_mutation_active(),
                Ordering::SeqCst,
            );
        }
    }));
    mutate(&runtime, "native_delete", id).expect("");
    *runtime.index_store_ref().mutation_hook.lock() = None;
    assert!(seen.load(Ordering::SeqCst));
}

#[test]
fn index_publication_guard_is_scoped_to_one_database() {
    let first = RedDBRuntime::in_memory().expect("");
    let second = RedDBRuntime::in_memory().expect("");
    let first_index = first.index_store_ref();
    let second_index = second.index_store_ref();
    let initial_generation = second_index.indexed_mutation_generation();
    {
        let _guard = first_index.begin_unscoped_indexed_mutation();
        assert!(first_index.indexed_mutation_active());
        assert!(!second_index.indexed_mutation_active());
        assert_eq!(
            second_index.indexed_mutation_generation(),
            initial_generation
        );
    }
    assert!(!first_index.indexed_mutation_active());
    assert_eq!(
        second_index.indexed_mutation_generation(),
        initial_generation
    );
}

#[test]
fn index_publication_guard_is_scoped_to_one_collection() {
    let runtime = RedDBRuntime::in_memory().expect("");
    let index = runtime.index_store_ref();
    let other_generation = index.indexed_mutation_generation_for("other");
    {
        let _guard = index.begin_indexed_mutation("busy");
        assert!(index.indexed_mutation_active());
        assert!(index.indexed_mutation_active_for("busy"));
        assert!(!index.indexed_mutation_active_for("other"));
        assert_eq!(
            index.indexed_mutation_generation_for("other"),
            other_generation
        );
    }
    assert!(!index.indexed_mutation_active_for("busy"));
    assert_ne!(index.indexed_mutation_generation_for("busy"), 0);
    assert_eq!(
        index.indexed_mutation_generation_for("other"),
        other_generation
    );
    {
        let _guard = index.begin_unscoped_indexed_mutation();
        assert!(index.indexed_mutation_active_for("busy"));
        assert!(index.indexed_mutation_active_for("other"));
    }
    assert!(!index.indexed_mutation_active_for("other"));
    assert_ne!(
        index.indexed_mutation_generation_for("other"),
        other_generation
    );
}

#[test]
fn index_rebuild_and_drop_guard_partial_topology_publication() {
    let runtime = RedDBRuntime::in_memory().expect("");
    seed(&runtime, "table");
    create_index(&runtime, COLLECTION, "mutation_lookup", true).expect("");
    let rebuild_seen = Arc::new(AtomicBool::new(false));
    let drop_seen = Arc::new(AtomicBool::new(false));
    let rebuilding = Arc::clone(&rebuild_seen);
    let dropping = Arc::clone(&drop_seen);
    let probe = runtime.clone();
    *runtime.index_store_ref().mutation_hook.lock() = Some(Arc::new(move |collection, phase| {
        if collection == COLLECTION && phase == MutationTestPhase::IndexTopologyPublishing {
            rebuilding.store(
                probe.index_store_ref().indexed_mutation_active(),
                Ordering::SeqCst,
            );
        }
        if collection == COLLECTION && phase == MutationTestPhase::IndexTopologyDropping {
            dropping.store(
                probe.index_store_ref().indexed_mutation_active(),
                Ordering::SeqCst,
            );
        }
    }));
    runtime
        .rebuild_runtime_indexes_for_table(COLLECTION)
        .expect("");
    assert!(runtime
        .index_store_ref()
        .drop_index("mutation_lookup", COLLECTION));
    *runtime.index_store_ref().mutation_hook.lock() = None;
    assert!(rebuild_seen.load(Ordering::SeqCst));
    assert!(drop_seen.load(Ordering::SeqCst));
}

#[test]
fn rollback_guards_the_index_undo_window() {
    let runtime = RedDBRuntime::in_memory().expect("");
    let id = seed(&runtime, "table");
    create_index(&runtime, COLLECTION, "mutation_lookup", true).expect("");
    runtime.exec("BEGIN");
    mutate(&runtime, "sql_update", id).expect("");
    let seen = Arc::new(AtomicBool::new(false));
    let marked = Arc::clone(&seen);
    let probe = runtime.clone();
    *runtime.index_store_ref().mutation_hook.lock() = Some(Arc::new(move |collection, phase| {
        if collection == COLLECTION && phase == MutationTestPhase::UndoIndexRemoved {
            marked.store(
                probe.index_store_ref().indexed_mutation_active(),
                Ordering::SeqCst,
            );
        }
    }));
    runtime.exec("ROLLBACK");
    *runtime.index_store_ref().mutation_hook.lock() = None;
    assert!(seen.load(Ordering::SeqCst));
}

#[test]
fn deferred_delete_guards_commit_and_index_publication() {
    let runtime = RedDBRuntime::in_memory().expect("");
    seed(&runtime, "table");
    create_index(&runtime, COLLECTION, "mutation_lookup", true).expect("");
    let seen = Arc::new(AtomicBool::new(false));
    let marked = Arc::clone(&seen);
    let probe = runtime.clone();
    *runtime.index_store_ref().mutation_hook.lock() = Some(Arc::new(move |collection, phase| {
        if collection == COLLECTION && phase == MutationTestPhase::DeleteVisibilityCommitted {
            marked.store(
                probe.index_store_ref().indexed_mutation_active(),
                Ordering::SeqCst,
            );
        }
    }));
    runtime
        .with_deferred_store_wal_for_dml(true, || {
            runtime.execute_query("DELETE FROM mutation_records WHERE record_key = 1")
        })
        .expect("");
    *runtime.index_store_ref().mutation_hook.lock() = None;
    assert!(seen.load(Ordering::SeqCst));
}

fn seed(runtime: &RedDBRuntime, model: &str) -> EntityId {
    match model {
        "table" => {
            runtime.exec("CREATE TABLE mutation_records (record_key INT)");
            runtime.exec("INSERT INTO mutation_records (record_key) VALUES (1)");
            runtime
                .db()
                .store()
                .get_collection(COLLECTION)
                .expect("")
                .query_all(|_| true)[0]
                .id
        }
        "document" => {
            runtime.exec("CREATE DOCUMENT mutation_records");
            runtime
                .create_document(CreateDocumentInput {
                    collection: COLLECTION.to_string(),
                    body: crate::json::json!({"record_key": 1}),
                    ..Default::default()
                })
                .expect("")
                .id
        }
        "node" => {
            runtime.exec("CREATE GRAPH mutation_records");
            runtime
                .create_node(CreateNodeInput {
                    collection: COLLECTION.to_string(),
                    label: "seed".to_string(),
                    properties: vec![("record_key".to_string(), reddb_types::Value::Integer(1))],
                    ..Default::default()
                })
                .expect("")
                .id
        }
        _ => unreachable!(),
    }
}

fn create_index(
    runtime: &RedDBRuntime,
    collection: &str,
    name: &str,
    native: bool,
) -> RedDBResult<()> {
    let sql = format!("CREATE INDEX {name} ON {collection} (record_key) USING HASH");
    if native {
        runtime
            .execute_create_index(
                &sql,
                &reddb_rql::ast::CreateIndexQuery {
                    concurrently: false,
                    name: name.to_string(),
                    table: collection.to_string(),
                    columns: vec!["record_key".to_string()],
                    keyword_columns: Vec::new(),
                    method: reddb_rql::ast::IndexMethod::Hash,
                    unique: false,
                    if_not_exists: false,
                },
            )
            .map(|_| ())
    } else {
        runtime.execute_query(&sql).map(|_| ())
    }
}

fn mutate(runtime: &RedDBRuntime, operation: &str, id: EntityId) -> RedDBResult<()> {
    match operation {
        "sql_update" => runtime
            .execute_query("UPDATE mutation_records SET record_key = 2 WHERE record_key = 1")
            .map(|_| ()),
        "sql_rmw" => runtime
            .execute_query(
                "UPDATE mutation_records SET record_key = record_key + 1 WHERE record_key = 1",
            )
            .map(|_| ()),
        "native_patch" => runtime
            .patch_entity(PatchEntityInput {
                collection: COLLECTION.to_string(),
                id,
                payload: crate::json::Value::Null,
                operations: vec![PatchEntityOperation {
                    op: PatchEntityOperationType::Set,
                    path: vec!["fields".to_string(), "record_key".to_string()],
                    value: Some(crate::json::json!(2)),
                }],
            })
            .map(|_| ()),
        "sql_delete" => runtime
            .execute_query("DELETE FROM mutation_records WHERE record_key = 1")
            .map(|_| ()),
        "native_delete" => runtime
            .delete_entity(DeleteEntityInput {
                collection: COLLECTION.to_string(),
                id,
            })
            .map(|_| ()),
        "rollback" => runtime.execute_query("ROLLBACK").map(|_| ()),
        _ => unreachable!(),
    }
}

fn assert_new_key(runtime: &RedDBRuntime, name: &str) {
    assert_eq!(
        runtime
            .db()
            .store()
            .get_collection(COLLECTION)
            .expect("")
            .query_all(
                |entity| crate::application::ports::entity_row_fields_snapshot(entity)
                    .contains(&("record_key".to_string(), reddb_types::Value::Integer(2)))
            )
            .len(),
        1
    );
    assert_eq!(
        runtime
            .index_store_ref()
            .hash_lookup(COLLECTION, name, &2i64.to_le_bytes())
            .expect("")
            .len(),
        1
    );
}

#[test]
fn index_backfill_cannot_miss_update_or_delete() {
    for native_ddl in [true, false] {
        for model in ["table", "document", "node"] {
            let operations: &[&str] = if model == "node" {
                &["native_patch", "native_delete"]
            } else {
                &[
                    "sql_update",
                    "sql_rmw",
                    "native_patch",
                    "sql_delete",
                    "native_delete",
                ]
            };
            for &operation in operations {
                let runtime = RedDBRuntime::in_memory().expect("");
                let id = seed(&runtime, model);
                eprintln!("backfill: {model}/{operation}, native DDL={native_ddl}");
                let (snapshot_send, snapshot_receive) = mpsc::channel();
                let (release_send, release_receive) = mpsc::channel();
                let release_receive = Mutex::new(release_receive);
                *runtime.index_store_ref().before_build.lock() = Some(Arc::new(move || {
                    snapshot_send.send(()).expect("");
                    release_receive
                        .lock()
                        .expect("")
                        .recv_timeout(TIMEOUT)
                        .expect("");
                }));
                let completed_early = std::thread::scope(|scope| {
                    let ddl = scope.spawn(|| {
                        create_index(&runtime, COLLECTION, "mutation_lookup", native_ddl)
                    });
                    snapshot_receive.recv_timeout(TIMEOUT).expect("");
                    let (started_send, started_receive) = mpsc::channel();
                    let (done_send, done_receive) = mpsc::channel();
                    let runtime = &runtime;
                    let writer = scope.spawn(move || {
                        started_send.send(()).expect("");
                        let result = mutate(runtime, operation, id);
                        done_send.send(()).expect("");
                        result
                    });
                    started_receive.recv_timeout(TIMEOUT).expect("");
                    let completed_early = done_receive.recv_timeout(BLOCKING_PROBE).is_ok();
                    release_send.send(()).expect("");
                    ddl.join().expect("").expect("");
                    writer.join().expect("").expect("");
                    completed_early
                });
                if !operation.ends_with("delete") {
                    assert_new_key(&runtime, "mutation_lookup");
                    if model != "node" {
                        assert_eq!(
                            runtime
                                .exec("SELECT * FROM mutation_records WHERE record_key = 2")
                                .result
                                .records
                                .len(),
                            1
                        );
                    }
                } else if operation == "native_delete" {
                    assert!(runtime
                        .index_store_ref()
                        .hash_lookup(COLLECTION, "mutation_lookup", &1i64.to_le_bytes())
                        .expect("")
                        .is_empty());
                } else {
                    assert!(runtime
                        .exec("SELECT * FROM mutation_records WHERE record_key = 1")
                        .result
                        .records
                        .is_empty());
                }
                assert!(!completed_early);
            }
        }
    }
}

#[test]
fn topology_changes_wait_between_mutation_storage_and_index_maintenance() {
    for operation in [
        "sql_update",
        "sql_rmw",
        "native_patch",
        "sql_delete",
        "native_delete",
    ] {
        for ddl_operation in ["create", "drop", "rebuild"] {
            let runtime = RedDBRuntime::in_memory().expect("");
            let id = seed(&runtime, "table");
            create_index(&runtime, COLLECTION, "mutation_lookup", true).expect("");
            let (published_send, published_receive) = mpsc::channel();
            let (release_send, release_receive) = mpsc::channel();
            let release_receive = Mutex::new(release_receive);
            *runtime.index_store_ref().mutation_hook.lock() =
                Some(Arc::new(move |collection, phase| {
                    if collection == COLLECTION && phase == MutationTestPhase::StoragePublished {
                        published_send.send(()).expect("");
                        release_receive
                            .lock()
                            .expect("")
                            .recv_timeout(TIMEOUT)
                            .expect("");
                    }
                }));
            let completed_early = std::thread::scope(|scope| {
                let writer = scope.spawn(|| mutate(&runtime, operation, id));
                published_receive.recv_timeout(TIMEOUT).expect("");
                let (started_send, started_receive) = mpsc::channel();
                let (done_send, done_receive) = mpsc::channel();
                let runtime = &runtime;
                let ddl = scope.spawn(move || {
                    started_send.send(()).expect("");
                    let result = match ddl_operation {
                        "create" => create_index(runtime, COLLECTION, "second_lookup", true),
                        "drop" => runtime
                            .execute_drop_index(
                                "DROP INDEX mutation_lookup ON mutation_records",
                                &reddb_rql::ast::DropIndexQuery {
                                    name: "mutation_lookup".to_string(),
                                    table: COLLECTION.to_string(),
                                    if_exists: false,
                                },
                            )
                            .map(|_| ()),
                        "rebuild" => runtime.rebuild_runtime_indexes_for_table(COLLECTION),
                        _ => unreachable!(),
                    };
                    done_send.send(()).expect("");
                    result
                });
                started_receive.recv_timeout(TIMEOUT).expect("");
                let completed_early = done_receive.recv_timeout(BLOCKING_PROBE).is_ok();
                release_send.send(()).expect("");
                writer.join().expect("").expect("");
                ddl.join().expect("").expect("");
                completed_early
            });
            assert!(!completed_early);
            if !operation.ends_with("delete") && ddl_operation != "drop" {
                assert_new_key(
                    &runtime,
                    if ddl_operation == "create" {
                        "second_lookup"
                    } else {
                        "mutation_lookup"
                    },
                );
            }
        }
    }
}

#[test]
fn mutation_releases_topology_before_event_boundary() {
    for operation in [
        "sql_update",
        "sql_rmw",
        "native_patch",
        "sql_delete",
        "native_delete",
    ] {
        let runtime = Arc::new(RedDBRuntime::in_memory().expect(""));
        let id = seed(&runtime, "table");
        let weak_runtime = Arc::downgrade(&runtime);
        let fired = Arc::new(AtomicBool::new(false));
        let hook_fired = Arc::clone(&fired);
        *runtime.index_store_ref().mutation_hook.lock() =
            Some(Arc::new(move |collection, phase| {
                if collection == COLLECTION && phase == MutationTestPhase::BeforeEvents {
                    let runtime = weak_runtime.upgrade().expect("");
                    let lock = runtime
                        .index_store_ref()
                        .collection_topology_lock(COLLECTION);
                    assert!(lock.try_write().is_some());
                    create_index(&runtime, COLLECTION, "callback_lookup", true).expect("");
                    hook_fired.store(true, Ordering::SeqCst);
                }
            }));
        mutate(&runtime, operation, id).expect("");
        assert!(fired.load(Ordering::SeqCst));
        if !operation.ends_with("delete") {
            assert_new_key(&runtime, "callback_lookup");
        }
    }
}

#[test]
fn native_patch_error_releases_topology_without_modifying_indexes() {
    let runtime = RedDBRuntime::in_memory().expect("");
    let id = seed(&runtime, "table");
    create_index(&runtime, COLLECTION, "mutation_lookup", true).expect("");
    assert!(runtime
        .patch_entity(PatchEntityInput {
            collection: COLLECTION.to_string(),
            id,
            payload: crate::json::Value::Null,
            operations: vec![PatchEntityOperation {
                op: PatchEntityOperationType::Set,
                path: Vec::new(),
                value: Some(crate::json::json!(2)),
            }],
        })
        .is_err());
    let lock = runtime
        .index_store_ref()
        .collection_topology_lock(COLLECTION);
    assert!(lock.try_write().is_some());
    assert_eq!(
        runtime
            .index_store_ref()
            .hash_lookup(COLLECTION, "mutation_lookup", &1i64.to_le_bytes())
            .expect(""),
        vec![id]
    );
    mutate(&runtime, "native_patch", id).expect("");
    assert_new_key(&runtime, "mutation_lookup");
}

#[test]
fn shared_mutation_guard_allows_other_writers_and_unrelated_ddl() {
    let runtime = RedDBRuntime::in_memory().expect("");
    let id = seed(&runtime, "table");
    runtime.exec("INSERT INTO mutation_records (record_key) VALUES (3)");
    runtime.exec("CREATE TABLE other_records (record_key INT)");
    let second_id = runtime
        .db()
        .store()
        .get_collection(COLLECTION)
        .expect("")
        .query_all(|entity| entity.id != id)[0]
        .id;
    create_index(&runtime, COLLECTION, "mutation_lookup", true).expect("");
    let (published_send, published_receive) = mpsc::channel();
    let (release_send, release_receive) = mpsc::channel();
    let release_receive = Mutex::new(release_receive);
    let first = AtomicBool::new(true);
    *runtime.index_store_ref().mutation_hook.lock() = Some(Arc::new(move |collection, phase| {
        if collection == COLLECTION
            && phase == MutationTestPhase::StoragePublished
            && first.swap(false, Ordering::SeqCst)
        {
            published_send.send(()).expect("");
            release_receive
                .lock()
                .expect("")
                .recv_timeout(TIMEOUT)
                .expect("");
        }
    }));
    std::thread::scope(|scope| {
        let writer = scope.spawn(|| mutate(&runtime, "native_patch", id));
        published_receive.recv_timeout(TIMEOUT).expect("");
        runtime
            .patch_entity(PatchEntityInput {
                collection: COLLECTION.to_string(),
                id: second_id,
                payload: crate::json::json!({"fields": crate::json::json!({"record_key": 4})}),
                operations: Vec::new(),
            })
            .expect("");
        create_index(&runtime, "other_records", "other_lookup", true).expect("");
        release_send.send(()).expect("");
        writer.join().expect("").expect("");
    });
    assert_new_key(&runtime, "mutation_lookup");
    let found: Vec<_> = runtime
        .index_store_ref()
        .hash_lookup(COLLECTION, "mutation_lookup", &4i64.to_le_bytes())
        .expect("")
        .into_iter()
        .map(|id| {
            let row = runtime.db().store().get(COLLECTION, id);
            row.expect("").logical_id()
        })
        .collect();
    assert_eq!(found, vec![second_id]);
}

#[test]
fn rollback_restores_indexes_after_waiting_for_backfill() {
    rollback_backfill_with_gc(false);
}

#[test]
fn savepoint_rollback_restores_indexes_after_waiting_for_backfill() {
    rollback_backfill_with_gc(true);
}

fn rollback_backfill_with_gc(savepoint: bool) {
    let mut runtime = RedDBRuntime::in_memory().expect("");
    drop(runtime.background_tasks.take());
    let id = seed(&runtime, "table");
    runtime.exec("BEGIN");
    if savepoint {
        runtime.exec("SAVEPOINT before_update");
    }
    mutate(&runtime, "sql_update", id).expect("");
    let (undo_send, undo_receive) = mpsc::channel();
    let (collect_send, collect_receive) = mpsc::channel();
    let collect_receive = Mutex::new(collect_receive);
    *runtime.index_store_ref().mutation_hook.lock() = Some(Arc::new(move |collection, phase| {
        if collection == COLLECTION && phase == MutationTestPhase::BeforeUndoTopology {
            undo_send.send(()).expect("");
            collect_receive
                .lock()
                .expect("")
                .recv_timeout(TIMEOUT)
                .expect("");
        }
    }));
    let (snapshot_send, snapshot_receive) = mpsc::channel();
    let (release_send, release_receive) = mpsc::channel();
    let release_receive = Mutex::new(release_receive);
    *runtime.index_store_ref().before_build.lock() = Some(Arc::new(move || {
        snapshot_send.send(()).expect("");
        release_receive
            .lock()
            .expect("")
            .recv_timeout(TIMEOUT)
            .expect("");
    }));
    let (completed_early, reclaimed) = std::thread::scope(|scope| {
        let ddl = scope.spawn(|| {
            super::mvcc::set_current_connection_id(89006);
            let result = create_index(&runtime, COLLECTION, "mutation_lookup", true);
            super::mvcc::clear_current_connection_id();
            result
        });
        snapshot_receive.recv_timeout(TIMEOUT).expect("");
        let (started_send, started_receive) = mpsc::channel();
        let (done_send, done_receive) = mpsc::channel();
        let runtime = &runtime;
        let rollback = scope.spawn(move || {
            started_send.send(()).expect("");
            let result = if savepoint {
                runtime
                    .execute_query("ROLLBACK TO SAVEPOINT before_update")
                    .map(|_| ())
            } else {
                mutate(runtime, "rollback", id)
            };
            done_send.send(()).expect("");
            result
        });
        started_receive.recv_timeout(TIMEOUT).expect("");
        undo_receive.recv_timeout(TIMEOUT).expect("");
        let store = runtime.db().store();
        let mut cursor = store.mvcc_reclaim_cursor(COLLECTION.into()).expect("");
        let reclaimed = store
            .reclaim_mvcc_tick(
                &mut cursor,
                &runtime.snapshot_manager(),
                runtime.mvcc_vacuum_cutoff_xid(),
                4096,
                256,
            )
            .expect("");
        assert!(cursor.finished());
        collect_send.send(()).expect("");
        let completed_early = done_receive.recv_timeout(BLOCKING_PROBE).is_ok();
        release_send.send(()).expect("");
        ddl.join().expect("").expect("");
        rollback.join().expect("").expect("");
        (completed_early, reclaimed)
    });
    assert_eq!(reclaimed, 0);
    assert!(!completed_early);
    assert!(runtime
        .index_store_ref()
        .hash_lookup(COLLECTION, "mutation_lookup", &2i64.to_le_bytes())
        .expect("")
        .is_empty());
    assert_eq!(
        runtime
            .exec("SELECT * FROM mutation_records WHERE record_key = 1")
            .result
            .records
            .len(),
        1
    );
}

#[test]
fn savepoint_undo_does_not_hold_pending_journal_while_waiting_for_topology() {
    assert_savepoint_journal_available(false);
}

#[test]
fn savepoint_undo_does_not_hold_pending_journal_while_waiting_for_publication() {
    assert_savepoint_journal_available(true);
}

fn assert_savepoint_journal_available(block_publication: bool) {
    let runtime = RedDBRuntime::in_memory().expect("");
    let id = seed(&runtime, "table");
    create_index(&runtime, COLLECTION, "mutation_lookup", true).expect("");
    runtime.exec("BEGIN");
    runtime.exec("SAVEPOINT before_update");
    mutate(&runtime, "sql_update", id).expect("");
    let topology_lock = runtime
        .index_store_ref()
        .collection_topology_lock(COLLECTION);
    let store = runtime.db().store();
    let (completed_early, journal_available) = std::thread::scope(|scope| {
        let (started_send, started_receive) = mpsc::channel();
        let (resume, waiting) = mpsc::channel();
        let waiting = Mutex::new(waiting);
        runtime
            .index_store_ref()
            .set_mutation_test_hook(Some(Arc::new(move |table, phase| {
                if table == COLLECTION && phase == MutationTestPhase::BeforeUndoTopology {
                    started_send.send(()).expect("");
                    waiting.lock().unwrap().recv_timeout(TIMEOUT).expect("");
                }
            })));
        let (done_send, done_receive) = mpsc::channel();
        let runtime = &runtime;
        let rollback = scope.spawn(move || {
            let result = runtime.execute_query("ROLLBACK TO SAVEPOINT before_update");
            done_send.send(()).expect("");
            result
        });
        started_receive.recv_timeout(TIMEOUT).expect("");
        let topology_guard = (!block_publication).then(|| topology_lock.write());
        let publication_guard = block_publication.then(|| store.vault_publication_lock.lock());
        resume.send(()).expect("");
        let completed_early = done_receive.recv_timeout(BLOCKING_PROBE).is_ok();
        let journal_available = runtime
            .inner
            .pending_versioned_updates
            .try_write()
            .is_some();
        drop(topology_guard);
        drop(publication_guard);
        rollback.join().expect("").expect("");
        (completed_early, journal_available)
    });
    assert!(!completed_early);
    assert!(journal_available);
    assert!(runtime
        .index_store_ref()
        .hash_lookup(COLLECTION, "mutation_lookup", &2i64.to_le_bytes())
        .expect("")
        .is_empty());
    assert_eq!(
        runtime
            .exec("SELECT * FROM mutation_records WHERE record_key = 1")
            .result
            .records
            .len(),
        1
    );
    runtime.exec("COMMIT");
}

#[test]
fn concurrent_btree_backfill_admits_sql_writes_and_survives_reopen() {
    use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
    use crate::RedDBOptions;

    let directory = tempfile::tempdir().expect("");
    let options = RedDBOptions::persistent(directory.path().join("online.rdb"));
    let sql = "CREATE INDEX CONCURRENTLY IF NOT EXISTS by_score ON scores (score)";
    let runtime = RedDBRuntime::with_options(options.clone()).expect("");
    set_current_connection_id(94001);
    for statement in [
        "CREATE TABLE scores (id INTEGER PRIMARY KEY, score INTEGER)",
        "INSERT INTO scores (id, score) VALUES (1, 10), (2, 20), (3, 30)",
    ] {
        runtime.execute_query(statement).expect(statement);
    }
    let (started, paused) = mpsc::channel();
    let (resume, release) = mpsc::channel();
    let release = Mutex::new(release);
    *runtime.index_store_ref().before_build.lock() = Some(Arc::new(move || {
        started.send(()).expect("");
        release.lock().expect("").recv_timeout(TIMEOUT).expect("");
    }));
    std::thread::scope(|scope| {
        let build = scope.spawn(|| {
            set_current_connection_id(94002);
            let result = runtime.execute_query(sql);
            clear_current_connection_id();
            result
        });
        paused.recv_timeout(TIMEOUT).expect("");
        assert!(!runtime
            .index_store_ref()
            .list_indices("scores")
            .iter()
            .any(|idx| idx.name == "by_score"));
        for statement in [
            "BEGIN",
            "INSERT INTO scores (id, score) VALUES (4, 40)",
            "UPDATE scores SET score = 99 WHERE id = 1",
            "DELETE FROM scores WHERE id = 2",
            "COMMIT",
        ] {
            runtime.execute_query(statement).expect(statement);
        }
        resume.send(()).expect("");
        build.join().expect("").expect("");
    });
    *runtime.index_store_ref().before_build.lock() = None;
    runtime.exec(sql);
    for key in [30i64, 40, 99] {
        assert_eq!(
            runtime
                .index_store_ref()
                .hash_lookup("scores", "by_score_hash", &key.to_le_bytes())
                .expect("")
                .len(),
            1
        );
    }
    let verify = |db: &RedDBRuntime| {
        for (key, count) in [(10, 0), (20, 0), (30, 1), (40, 1), (99, 1)] {
            assert_eq!(
                db.exec(&format!("SELECT * FROM scores WHERE score = {key}"))
                    .result
                    .records
                    .len(),
                count
            );
        }
    };
    verify(&runtime);
    runtime.exec("BEGIN");
    assert!(runtime
        .exec_err(sql)
        .to_string()
        .contains("cannot run inside a transaction block"));
    runtime.exec("ROLLBACK");
    runtime.checkpoint().expect("");
    drop(runtime);
    let reopened = RedDBRuntime::with_options(options).expect("");
    assert!(reopened
        .index_store_ref()
        .list_indices("scores")
        .iter()
        .any(|idx| idx.name == "by_score"));
    verify(&reopened);
    clear_current_connection_id();
}

#[test]
fn concurrent_primary_key_inserts_coalesce_paged_wal_fsyncs_and_stay_durable() {
    use std::sync::Barrier;

    let dir = tempfile::tempdir().expect("");
    let db_path = dir.path().join("grouped_pk.rdb");
    let options = crate::RedDBOptions::persistent(&db_path)
        .with_storage_profile(crate::StorageDeployPreset::Cluster.selection())
        .expect("")
        .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped);
    let runtime = Arc::new(RedDBRuntime::with_options(options.clone()).expect(""));
    runtime.exec("CREATE TABLE items (id BIGINT PRIMARY KEY, val TEXT)");

    let before_fsyncs = runtime.db().store().wal_fsync_count();
    let workers = 8usize;
    let per_worker = 16usize;
    let total_rows = workers * per_worker;
    let start = Arc::new(Barrier::new(workers));

    std::thread::scope(|scope| {
        for w in 0..workers {
            let rt = Arc::clone(&runtime);
            let barrier = Arc::clone(&start);
            scope.spawn(move || {
                barrier.wait();
                for i in 0..per_worker {
                    let id = (w * 1000 + i + 1) as i64;
                    rt.exec(&format!(
                        "INSERT INTO items (id, val) VALUES ({id}, 'v-{id}')"
                    ));
                }
            });
        }
    });

    let after_fsyncs = runtime.db().store().wal_fsync_count();
    let issued_fsyncs = after_fsyncs.saturating_sub(before_fsyncs);
    assert!(issued_fsyncs > 0 && issued_fsyncs < total_rows as u64);
    let dup_barrier = Arc::new(Barrier::new(4));
    let mut dup_ok = 0usize;
    let mut dup_err = 0usize;
    let dup_results: Vec<bool> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..4)
            .map(|_| {
                let rt = Arc::clone(&runtime);
                let b = Arc::clone(&dup_barrier);
                scope.spawn(move || {
                    b.wait();
                    rt.execute_query("INSERT INTO items (id, val) VALUES (999999, 'race')")
                        .is_ok()
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });
    for ok in dup_results {
        if ok {
            dup_ok += 1;
        } else {
            dup_err += 1;
        }
    }
    assert_eq!(dup_ok, 1);
    assert_eq!(dup_err, 3);
    drop(runtime);
    let reopened = RedDBRuntime::with_options(options).expect("");
    let count = reopened.exec("SELECT COUNT(*) FROM items");
    let total = match count.result.records[0].iter_fields().next().map(|(_, v)| v) {
        Some(reddb_types::Value::Integer(n) | reddb_types::Value::BigInt(n)) => *n as usize,
        Some(reddb_types::Value::UnsignedInteger(n)) => *n as usize,
        other => panic!("{other:?}"),
    };
    assert_eq!(total, total_rows + 1);
}
