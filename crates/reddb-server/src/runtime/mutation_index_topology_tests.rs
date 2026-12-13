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

fn exec(rt: &RedDBRuntime, sql: &str) -> crate::RuntimeQueryResult {
    rt.execute_query(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

fn exec_all(rt: &RedDBRuntime, stmts: &[&str]) {
    for sql in stmts {
        exec(rt, sql);
    }
}

fn q_len(rt: &RedDBRuntime, sql: &str) -> usize {
    exec(rt, sql).result.records.len()
}

fn setup_versioned_graph(name: &str) -> RedDBRuntime {
    let rt = RedDBRuntime::in_memory().unwrap();
    exec(&rt, &format!("CREATE GRAPH {name}"));
    rt.vcs_set_versioned(name, true).unwrap();
    rt
}

fn setup_nocache_indexed_table() -> (RedDBRuntime, EntityId) {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    exec(&rt, "SET CONFIG runtime.result_cache.enabled = false");
    let id = seed(&rt, "table");
    create_index(&rt, COLLECTION, "mutation_lookup", true).expect("index");
    (rt, id)
}

fn pause_on_phase(
    rt: &RedDBRuntime,
    target_coll: &'static str,
    target_phase: MutationTestPhase,
) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
    let (paused_tx, paused_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let release_rx = Mutex::new(release_rx);
    *rt.index_store_ref().mutation_hook.lock() = Some(Arc::new(move |coll, phase| {
        if coll == target_coll && phase == target_phase {
            paused_tx.send(()).expect("paused");
            release_rx
                .lock()
                .unwrap()
                .recv_timeout(TIMEOUT)
                .expect("resume");
        }
    }));
    (paused_rx, release_tx)
}

fn pause_before_build(rt: &RedDBRuntime) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
    let (paused_tx, paused_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let release_rx = Mutex::new(release_rx);
    *rt.index_store_ref().before_build.lock() = Some(Arc::new(move || {
        paused_tx.send(()).expect("paused");
        release_rx
            .lock()
            .unwrap()
            .recv_timeout(TIMEOUT)
            .expect("resume");
    }));
    (paused_rx, release_tx)
}

fn assert_guarded_at_phase(
    rt: &RedDBRuntime,
    target_phase: MutationTestPhase,
    msg: &str,
    action: impl FnOnce(),
) {
    let seen = Arc::new(AtomicBool::new(false));
    let marked = Arc::clone(&seen);
    let probe = rt.clone();
    *rt.index_store_ref().mutation_hook.lock() = Some(Arc::new(move |coll, phase| {
        if coll == COLLECTION && phase == target_phase {
            marked.store(
                probe.index_store_ref().indexed_mutation_active(),
                Ordering::SeqCst,
            );
        }
    }));
    action();
    *rt.index_store_ref().mutation_hook.lock() = None;
    assert!(seen.load(Ordering::SeqCst), "{msg}");
}

fn assert_preimage_retained(rt: &RedDBRuntime) {
    assert_eq!(
        q_len(rt, "SELECT * FROM mutation_records WHERE record_key = 1"),
        1
    );
    assert_eq!(
        q_len(rt, "SELECT * FROM mutation_records WHERE record_key = 2"),
        0
    );
}

#[test]
fn graph_autocommit_snapshot_excludes_insert_before_wal_publication() {
    use crate::application::vcs::{Author, CreateCommitInput};
    use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};

    let rt = RedDBRuntime::in_memory().unwrap();
    set_current_connection_id(89001);
    exec(&rt, "CREATE GRAPH graph_publication");
    rt.vcs_set_versioned("graph_publication", true).unwrap();
    let (pub_tx, pub_rx) = mpsc::channel();
    let (rel_tx, rel_rx) = mpsc::channel();
    std::thread::scope(|scope| {
        let writer_rt = &rt;
        let writer = scope.spawn(move || {
            set_current_connection_id(89002);
            let res = writer_rt.with_versioned_graph_insert(|| {
                let r = writer_rt.execute_query("INSERT INTO graph_publication NODE (label, node_type, score) VALUES ('later', 'person', 2)")?;
                assert!(writer_rt.snapshot_manager().is_active(writer_rt.graph_insert_xid().unwrap()));
                pub_tx.send(()).unwrap();
                rel_rx.recv_timeout(TIMEOUT).unwrap();
                Ok(r)
            });
            clear_current_connection_id();
            res
        });
        pub_rx.recv_timeout(TIMEOUT).unwrap();
        let snapshot = rt
            .vcs_commit(CreateCommitInput {
                connection_id: 89001,
                message: "during insert".into(),
                author: Author {
                    name: "test".into(),
                    email: "test@reddb.io".into(),
                },
                committer: None,
                amend: false,
                allow_empty: true,
            })
            .unwrap();
        rel_tx.send(()).unwrap();
        writer.join().unwrap().unwrap();
        assert_eq!(
            q_len(
                &rt,
                &format!(
                    "SELECT score FROM graph_publication AS OF COMMIT '{}' WHERE label = 'later'",
                    snapshot.hash
                )
            ),
            0
        );
        assert_eq!(
            q_len(
                &rt,
                "SELECT score FROM graph_publication WHERE label = 'later'"
            ),
            1
        );
    });
    clear_current_connection_id();
}

#[test]
fn graph_autocommit_wal_failure_hides_insert_after_recovery() {
    use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
    use crate::RedDBOptions;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("graph-failed-insert.rdb");
    {
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
        set_current_connection_id(89003);
        exec(&rt, "CREATE GRAPH graph_failed_insert");
        rt.vcs_set_versioned("graph_failed_insert", true).unwrap();
        rt.db()
            .store()
            .test_fail_deferred_wal_append
            .store(true, Ordering::SeqCst);
        let err = rt.execute_query("INSERT INTO graph_failed_insert NODE (label, node_type) VALUES ('failed', 'person')").expect_err("WAL failure");
        assert!(err
            .to_string()
            .contains("injected deferred WAL append failure"));
        assert_eq!(
            q_len(
                &rt,
                "SELECT * FROM graph_failed_insert WHERE label = 'failed'"
            ),
            0
        );
        assert_eq!(rt.snapshot_manager().oldest_active_xid(), None);
        rt.checkpoint().unwrap();
        clear_current_connection_id();
    }
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
    set_current_connection_id(89003);
    assert_eq!(
        q_len(
            &rt,
            "SELECT * FROM graph_failed_insert WHERE label = 'failed'"
        ),
        0
    );
    clear_current_connection_id();
}

#[test]
fn graph_autocommit_joins_existing_wal_capture() {
    let rt = setup_versioned_graph("graph_nested_capture");
    exec(&rt, "SET CONFIG runtime.result_cache.enabled = true");
    let query = "SELECT * FROM graph_nested_capture WHERE label = 'nested'";
    assert_eq!(q_len(&rt, query), 0);
    assert_eq!(q_len(&rt, query), 0);
    rt.with_deferred_store_wal_for_dml(true, || {
        let res = rt.execute_query(
            "INSERT INTO graph_nested_capture NODE (label, node_type) VALUES ('nested', 'person')",
        );
        let xid = rt
            .graph_insert_xid()
            .expect("graph writer joins outer capture");
        assert!(rt.snapshot_manager().is_active(xid));
        assert_eq!(
            q_len(&rt, query),
            1,
            "owning statement reads graph insertion before publication"
        );
        res
    })
    .unwrap();
    assert!(rt.graph_insert_xid().is_none());
    assert_eq!(q_len(&rt, query), 1);
}

#[test]
fn graph_autocommit_outer_wal_failure_rolls_back_graph_writer() {
    let rt = setup_versioned_graph("graph_outer_failure");
    rt.db()
        .store()
        .test_fail_deferred_wal_append
        .store(true, Ordering::SeqCst);
    let err = rt.with_deferred_store_wal_for_dml(true, || {
        rt.execute_query("INSERT INTO graph_outer_failure NODE (label, node_type) VALUES ('failed', 'person')")
    }).expect_err("outer WAL failure must roll back");
    assert!(err
        .to_string()
        .contains("injected deferred WAL append failure"));
    assert!(rt.graph_insert_xid().is_none());
    assert_eq!(rt.snapshot_manager().oldest_active_xid(), None);
    assert_eq!(
        q_len(
            &rt,
            "SELECT * FROM graph_outer_failure WHERE label = 'failed'"
        ),
        0
    );
    exec(
        &rt,
        "INSERT INTO graph_outer_failure NODE (label, node_type) VALUES ('retry', 'person')",
    );
    assert_eq!(
        q_len(
            &rt,
            "SELECT * FROM graph_outer_failure WHERE label = 'retry'"
        ),
        1
    );
}

#[test]
fn graph_autocommit_rejects_another_connections_wal_capture() {
    use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
    let rt = RedDBRuntime::in_memory().unwrap();
    set_current_connection_id(89004);
    exec(&rt, "CREATE GRAPH graph_other_connection");
    rt.vcs_set_versioned("graph_other_connection", true)
        .unwrap();
    let err = rt.with_deferred_store_wal_for_dml(true, || {
        set_current_connection_id(89005);
        let res = rt.execute_query("INSERT INTO graph_other_connection NODE (label, node_type) VALUES ('other', 'person')");
        set_current_connection_id(89004);
        res
    }).expect_err("must reject another connection's capture");
    assert!(err.to_string().contains("unrelated WAL capture"));
    assert_eq!(
        q_len(
            &rt,
            "SELECT * FROM graph_other_connection WHERE label = 'other'"
        ),
        0
    );
    clear_current_connection_id();
}

#[test]
fn graph_transaction_can_join_existing_wal_capture() {
    let rt = setup_versioned_graph("graph_nested_transaction");
    exec(&rt, "BEGIN");
    rt.with_deferred_store_wal_for_dml(true, || {
        rt.execute_query("INSERT INTO graph_nested_transaction NODE (label, node_type) VALUES ('nested', 'person')")
    }).unwrap();
    exec(&rt, "COMMIT");
    assert_eq!(
        q_len(
            &rt,
            "SELECT * FROM graph_nested_transaction WHERE label = 'nested'"
        ),
        1
    );
}

#[test]
fn autocommit_update_preserves_row_during_version_publication() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    exec(&rt, "SET CONFIG runtime.result_cache.enabled = false");
    seed(&rt, "table");
    let (paused_tx, paused_rx) = mpsc::channel();
    let (resume_tx, resume_rx) = mpsc::channel();
    let resume_rx = Mutex::new(resume_rx);
    *rt.db().store().test_versioned_update_after_old.lock() = Some(Arc::new(move || {
        paused_tx.send(()).expect("writer paused");
        resume_rx
            .lock()
            .unwrap()
            .recv_timeout(TIMEOUT)
            .expect("resume writer");
    }));
    std::thread::scope(|scope| {
        let writer = scope.spawn(|| {
            rt.execute_query("UPDATE mutation_records SET record_key = 1 WHERE record_key = 1")
        });
        paused_rx
            .recv_timeout(TIMEOUT)
            .expect("writer reached publication");
        let (read_tx, read_rx) = mpsc::channel();
        let reader_rt = &rt;
        scope.spawn(move || {
            read_tx
                .send(
                    reader_rt
                        .execute_query("SELECT * FROM mutation_records WHERE record_key = 1")
                        .map(|r| r.result.records.len()),
                )
                .expect("reader");
        });
        let observed = read_rx.recv_timeout(TIMEOUT);
        resume_tx.send(()).expect("resume writer");
        writer.join().unwrap().expect("update");
        assert_eq!(observed.expect("read completed").expect("query"), 1);
    });
}

#[test]
fn deferred_update_wal_failure_preserves_indexed_preimage() {
    let (rt, _) = setup_nocache_indexed_table();
    rt.db()
        .store()
        .test_fail_deferred_wal_append
        .store(true, Ordering::SeqCst);
    let failure = rt.with_deferred_store_wal_for_dml(true, || {
        rt.execute_query("UPDATE mutation_records SET record_key = 2 WHERE record_key = 1")?;
        assert_eq!(
            q_len(&rt, "SELECT * FROM mutation_records WHERE record_key = 1"),
            1,
            "pending update must retain preimage"
        );
        Ok(())
    });
    assert!(failure.is_err(), "injected WAL failure");
    assert_eq!(rt.snapshot_manager().oldest_active_xid(), None);
    assert_preimage_retained(&rt);
}

#[test]
fn incomplete_autocommit_update_restores_indexed_preimage() {
    for phase in [1, 2] {
        let (rt, _) = setup_nocache_indexed_table();
        rt.db()
            .store()
            .test_fail_versioned_update_phase
            .store(phase, Ordering::SeqCst);
        assert!(rt
            .execute_query("UPDATE mutation_records SET record_key = 2 WHERE record_key = 1")
            .is_err());
        assert_eq!(rt.snapshot_manager().oldest_active_xid(), None);
        assert_preimage_retained(&rt);
    }
}

#[test]
fn independent_primary_key_updates_prepare_concurrently() {
    let dir = tempfile::tempdir().expect("tempdir");
    let rt = RedDBRuntime::with_options(
        crate::RedDBOptions::persistent(dir.path().join("point-updates.rdb"))
            .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped)
            .with_auto_checkpoint(0)
            .with_bounded_disk_residency(true)
            .with_memory_budget(1 << 30),
    )
    .expect("file-backed runtime");
    exec_all(
        &rt,
        &[
            "CREATE TABLE point_updates (id INTEGER PRIMARY KEY, n INTEGER)",
            "INSERT INTO point_updates (id, n) VALUES (1, 0), (2, 0)",
        ],
    );
    rt.checkpoint().expect("checkpoint fixture");

    let (ready_tx, ready) = mpsc::channel();
    let release = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
    let hook_release = Arc::clone(&release);
    rt.index_store_ref()
        .set_mutation_test_hook(Some(Arc::new(move |coll, phase| {
            if coll == "point_updates" && phase == MutationTestPhase::DmlPostImageCandidate {
                ready_tx.send(()).expect("arrived");
                let (lock, cv) = &*hook_release;
                let _g = cv.wait_while(lock.lock().unwrap(), |r| !*r).unwrap();
            }
        })));
    std::thread::scope(|scope| {
        let writers = [1, 2].map(|id| {
            let rt = &rt;
            scope.spawn(move || {
                crate::runtime::mvcc::set_current_connection_id(52_000 + id);
                rt.execute_query(&format!(
                    "UPDATE point_updates SET n = n + 1 WHERE id = {id}"
                ))
            })
        });
        let overlapped = ready.recv_timeout(TIMEOUT).is_ok() && ready.recv_timeout(TIMEOUT).is_ok();
        let (ins_tx, ins_rx) = mpsc::channel();
        let db = &rt;
        let dup = scope.spawn(move || {
            crate::runtime::mvcc::set_current_connection_id(52_003);
            let res = db.execute_query("INSERT INTO point_updates (id, n) VALUES (1, 9)");
            ins_tx.send(()).expect("insert done");
            res
        });
        let early = ins_rx.recv_timeout(BLOCKING_PROBE).is_ok();
        let (lock, cv) = &*release;
        *lock.lock().unwrap() = true;
        cv.notify_all();
        for w in writers {
            assert_eq!(w.join().unwrap().expect("update").affected_rows, 1);
        }
        assert!(
            overlapped,
            "independent rows must reach preparation together"
        );
        assert!(!early, "constraint writer must wait for both point updates");
        assert!(dup.join().unwrap().is_err());
    });
    rt.index_store_ref().set_mutation_test_hook(None);
    assert_eq!(q_len(&rt, "SELECT id FROM point_updates WHERE n = 1"), 2);
}

#[test]
fn failed_autocommit_update_preserves_preimage_after_restart() {
    for phase in [1, 2, 3, 4] {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut options = crate::RedDBOptions::persistent(dir.path().join("update-recovery.rdb"));
        if phase == 4 {
            options = options
                .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped)
                .with_bounded_disk_residency(true)
                .with_memory_budget(1 << 30);
        }
        let rt = RedDBRuntime::with_options(options.clone()).expect("runtime");
        exec(&rt, "SET CONFIG runtime.result_cache.enabled = false");
        let original = seed(&rt, "table");
        create_index(&rt, COLLECTION, "mutation_lookup", true).expect("index");
        rt.checkpoint().expect("checkpoint preimage");
        let update = || {
            rt.execute_query("UPDATE mutation_records SET record_key = 2 WHERE record_key = 1")
                .map(|_| ())
        };
        let res = if phase < 3 {
            rt.db()
                .store()
                .test_fail_versioned_update_phase
                .store(phase, Ordering::SeqCst);
            update()
        } else {
            rt.db()
                .store()
                .test_fail_deferred_wal_append
                .store(true, Ordering::SeqCst);
            if phase == 3 {
                rt.with_deferred_store_wal_for_dml(true, update)
            } else {
                update()
            }
        };
        assert!(res.is_err(), "failure injection {phase}");
        if phase == 4 {
            assert!(res
                .unwrap_err()
                .to_string()
                .contains("injected row publication failure"));
            let row = rt.db().store().get(COLLECTION, original).expect("preimage");
            assert_eq!(row.xmax, 0, "failed update left the original row retired");
            assert_preimage_retained(&rt);
        }
        drop(rt);
        assert_preimage_retained(&RedDBRuntime::with_options(options).expect("reopen"));
    }
}

#[test]
fn deferred_update_rejects_competing_publication() {
    let (rt, _) = setup_nocache_indexed_table();
    let mut competing_committed = false;
    let first = rt.with_deferred_store_wal_for_dml(true, || {
        assert_eq!(
            rt.execute_query("UPDATE mutation_records SET record_key = 2 WHERE record_key = 1")?
                .affected_rows,
            1
        );
        let comp = rt.clone();
        let res = std::thread::spawn(move || {
            comp.execute_query("UPDATE mutation_records SET record_key = 3 WHERE record_key = 1")
        })
        .join()
        .unwrap();
        competing_committed = res.is_ok_and(|r| r.affected_rows == 1);
        Ok(())
    });
    assert_eq!(
        q_len(&rt, "SELECT * FROM mutation_records"),
        1,
        "only one row version visible"
    );
    assert_ne!(
        first.is_ok(),
        competing_committed,
        "exactly one competing update commits"
    );
    if first.is_err() {
        assert_eq!(
            q_len(&rt, "SELECT * FROM mutation_records WHERE record_key = 3"),
            1
        );
    }
}

fn assert_indexed_read_visible_during_publication(
    action: impl FnOnce(&RedDBRuntime, EntityId) -> RedDBResult<()> + Send,
) {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    let id = seed(&rt, "table");
    create_index(&rt, COLLECTION, "mutation_lookup", true).expect("index");
    let (pub_rx, rel_tx) = pause_on_phase(&rt, COLLECTION, MutationTestPhase::StoragePublished);
    std::thread::scope(|scope| {
        let writer = scope.spawn(|| action(&rt, id));
        pub_rx.recv_timeout(TIMEOUT).expect("writer paused");
        let observed = q_len(&rt, "SELECT * FROM mutation_records WHERE record_key = 2");
        rel_tx.send(()).expect("resume writer");
        writer.join().unwrap().expect("mutation");
        assert_eq!(
            observed, 1,
            "published row must not disappear behind stale index"
        );
    });
}

#[test]
fn native_insert_keeps_indexed_reads_visible_during_publication() {
    assert_indexed_read_visible_during_publication(|rt, _| {
        rt.create_row(CreateRowInput {
            collection: COLLECTION.to_string(),
            fields: vec![("record_key".to_string(), reddb_types::Value::Integer(2))],
            metadata: Vec::new(),
            node_links: Vec::new(),
            vector_links: Vec::new(),
        })
        .map(|_| ())
    });
}

#[test]
fn native_patch_keeps_indexed_reads_visible_during_publication() {
    assert_indexed_read_visible_during_publication(|rt, id| mutate(rt, "native_patch", id));
}

#[test]
fn native_patch_marks_the_storage_index_publication_window() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    let id = seed(&rt, "table");
    create_index(&rt, COLLECTION, "mutation_lookup", true).expect("index");
    assert_guarded_at_phase(
        &rt,
        MutationTestPhase::StoragePublished,
        "native patch publication must be guarded",
        || {
            mutate(&rt, "native_patch", id).expect("patch");
        },
    );
}

#[test]
fn native_delete_marks_the_storage_index_publication_window() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    let id = seed(&rt, "table");
    create_index(&rt, COLLECTION, "mutation_lookup", true).expect("index");
    assert_guarded_at_phase(
        &rt,
        MutationTestPhase::StoragePublished,
        "native delete publication must be guarded",
        || {
            mutate(&rt, "native_delete", id).expect("delete");
        },
    );
}

#[test]
fn index_publication_guard_is_scoped_to_one_database() {
    let (first, second) = (
        RedDBRuntime::in_memory().expect("first"),
        RedDBRuntime::in_memory().expect("second"),
    );
    let (fi, si) = (first.index_store_ref(), second.index_store_ref());
    let init_gen = si.indexed_mutation_generation();
    {
        let _g = fi.begin_unscoped_indexed_mutation();
        assert!(fi.indexed_mutation_active() && !si.indexed_mutation_active());
        assert_eq!(si.indexed_mutation_generation(), init_gen);
    }
    assert!(!fi.indexed_mutation_active());
    assert_eq!(si.indexed_mutation_generation(), init_gen);
}

#[test]
fn index_publication_guard_is_scoped_to_one_collection() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    let idx = rt.index_store_ref();
    let other_gen = idx.indexed_mutation_generation_for("other");
    {
        let _g = idx.begin_indexed_mutation("busy");
        assert!(
            idx.indexed_mutation_active()
                && idx.indexed_mutation_active_for("busy")
                && !idx.indexed_mutation_active_for("other")
        );
        assert_eq!(idx.indexed_mutation_generation_for("other"), other_gen);
    }
    assert!(!idx.indexed_mutation_active_for("busy"));
    assert_ne!(idx.indexed_mutation_generation_for("busy"), 0);
    assert_eq!(idx.indexed_mutation_generation_for("other"), other_gen);
    {
        let _g = idx.begin_unscoped_indexed_mutation();
        assert!(
            idx.indexed_mutation_active_for("busy") && idx.indexed_mutation_active_for("other")
        );
    }
    assert!(!idx.indexed_mutation_active_for("other"));
    assert_ne!(idx.indexed_mutation_generation_for("other"), other_gen);
}

#[test]
fn index_rebuild_and_drop_guard_partial_topology_publication() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    seed(&rt, "table");
    create_index(&rt, COLLECTION, "mutation_lookup", true).expect("index");
    let (rebuild_seen, drop_seen) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    let (rebuilding, dropping, probe) = (
        Arc::clone(&rebuild_seen),
        Arc::clone(&drop_seen),
        rt.clone(),
    );
    *rt.index_store_ref().mutation_hook.lock() = Some(Arc::new(move |coll, phase| {
        if coll == COLLECTION && phase == MutationTestPhase::IndexTopologyPublishing {
            rebuilding.store(
                probe.index_store_ref().indexed_mutation_active(),
                Ordering::SeqCst,
            );
        }
        if coll == COLLECTION && phase == MutationTestPhase::IndexTopologyDropping {
            dropping.store(
                probe.index_store_ref().indexed_mutation_active(),
                Ordering::SeqCst,
            );
        }
    }));
    rt.rebuild_runtime_indexes_for_table(COLLECTION)
        .expect("rebuild");
    assert!(rt
        .index_store_ref()
        .drop_index("mutation_lookup", COLLECTION));
    *rt.index_store_ref().mutation_hook.lock() = None;
    assert!(
        rebuild_seen.load(Ordering::SeqCst),
        "index rebuild publication must be guarded"
    );
    assert!(
        drop_seen.load(Ordering::SeqCst),
        "index drop publication must be guarded"
    );
}

#[test]
fn rollback_guards_the_index_undo_window() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    let id = seed(&rt, "table");
    create_index(&rt, COLLECTION, "mutation_lookup", true).expect("index");
    exec(&rt, "BEGIN");
    mutate(&rt, "sql_update", id).expect("update");
    assert_guarded_at_phase(
        &rt,
        MutationTestPhase::UndoIndexRemoved,
        "rollback index undo must be guarded",
        || {
            exec(&rt, "ROLLBACK");
        },
    );
}

#[test]
fn deferred_delete_guards_commit_and_index_publication() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    seed(&rt, "table");
    create_index(&rt, COLLECTION, "mutation_lookup", true).expect("index");
    assert_guarded_at_phase(
        &rt,
        MutationTestPhase::DeleteVisibilityCommitted,
        "deferred delete commit must be guarded",
        || {
            rt.with_deferred_store_wal_for_dml(true, || {
                rt.execute_query("DELETE FROM mutation_records WHERE record_key = 1")
            })
            .expect("deferred delete");
        },
    );
}

fn seed(rt: &RedDBRuntime, model: &str) -> EntityId {
    match model {
        "table" => {
            exec_all(
                rt,
                &[
                    "CREATE TABLE mutation_records (record_key INT)",
                    "INSERT INTO mutation_records (record_key) VALUES (1)",
                ],
            );
            rt.db()
                .store()
                .get_collection(COLLECTION)
                .expect("collection")
                .query_all(|_| true)[0]
                .id
        }
        "document" => {
            exec(rt, "CREATE DOCUMENT mutation_records");
            rt.create_document(CreateDocumentInput {
                collection: COLLECTION.to_string(),
                body: crate::json::json!({"record_key": 1}),
                metadata: Vec::new(),
                node_links: Vec::new(),
                vector_links: Vec::new(),
            })
            .expect("document")
            .id
        }
        "node" => {
            exec(rt, "CREATE GRAPH mutation_records");
            rt.create_node(CreateNodeInput {
                collection: COLLECTION.to_string(),
                label: "seed".to_string(),
                node_type: None,
                properties: vec![("record_key".to_string(), reddb_types::Value::Integer(1))],
                metadata: Vec::new(),
                embeddings: Vec::new(),
                table_links: Vec::new(),
                node_links: Vec::new(),
            })
            .expect("node")
            .id
        }
        _ => unreachable!(),
    }
}

fn create_index(rt: &RedDBRuntime, collection: &str, name: &str, native: bool) -> RedDBResult<()> {
    let sql = format!("CREATE INDEX {name} ON {collection} (record_key) USING HASH");
    if native {
        rt.execute_create_index(
            &sql,
            &reddb_rql::ast::CreateIndexQuery {
                concurrently: false,
                name: name.to_string(),
                table: collection.to_string(),
                columns: vec!["record_key".to_string()],
                method: reddb_rql::ast::IndexMethod::Hash,
                unique: false,
                if_not_exists: false,
            },
        )
        .map(|_| ())
    } else {
        rt.execute_query(&sql).map(|_| ())
    }
}

fn mutate(rt: &RedDBRuntime, operation: &str, id: EntityId) -> RedDBResult<()> {
    match operation {
        "sql_update" => rt
            .execute_query("UPDATE mutation_records SET record_key = 2 WHERE record_key = 1")
            .map(|_| ()),
        "sql_rmw" => rt
            .execute_query(
                "UPDATE mutation_records SET record_key = record_key + 1 WHERE record_key = 1",
            )
            .map(|_| ()),
        "native_patch" => rt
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
        "sql_delete" => rt
            .execute_query("DELETE FROM mutation_records WHERE record_key = 1")
            .map(|_| ()),
        "native_delete" => rt
            .delete_entity(DeleteEntityInput {
                collection: COLLECTION.to_string(),
                id,
            })
            .map(|_| ()),
        "rollback" => rt.execute_query("ROLLBACK").map(|_| ()),
        _ => unreachable!(),
    }
}

fn assert_new_key(rt: &RedDBRuntime, name: &str) {
    assert_eq!(
        rt.db()
            .store()
            .get_collection(COLLECTION)
            .expect("collection")
            .query_all(|e| crate::application::ports::entity_row_fields_snapshot(e)
                .contains(&("record_key".to_string(), reddb_types::Value::Integer(2))))
            .len(),
        1,
        "mutation must store new value"
    );
    assert_eq!(
        rt.index_store_ref()
            .hash_lookup(COLLECTION, name, &2i64.to_le_bytes())
            .expect("new key")
            .len(),
        1
    );
}

#[test]
fn index_backfill_cannot_miss_update_or_delete() {
    for native_ddl in [true, false] {
        for model in ["table", "document", "node"] {
            let ops: &[&str] = if model == "node" {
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
            for &op in ops {
                let rt = RedDBRuntime::in_memory().expect("runtime");
                let id = seed(&rt, model);
                eprintln!("backfill: {model}/{op}, native DDL={native_ddl}");
                let (snap_rx, rel_tx) = pause_before_build(&rt);
                let early = std::thread::scope(|scope| {
                    let ddl = scope
                        .spawn(|| create_index(&rt, COLLECTION, "mutation_lookup", native_ddl));
                    snap_rx.recv_timeout(TIMEOUT).expect("builder paused");
                    let (start_tx, start_rx) = mpsc::channel();
                    let (done_tx, done_rx) = mpsc::channel();
                    let rt_ref = &rt;
                    let writer = scope.spawn(move || {
                        start_tx.send(()).unwrap();
                        let r = mutate(rt_ref, op, id);
                        done_tx.send(()).unwrap();
                        r
                    });
                    start_rx.recv_timeout(TIMEOUT).expect("mutation attempted");
                    let early = done_rx.recv_timeout(BLOCKING_PROBE).is_ok();
                    rel_tx.send(()).expect("resume builder");
                    ddl.join().unwrap().expect("create index");
                    writer.join().unwrap().expect("mutation");
                    early
                });
                if !op.ends_with("delete") {
                    assert_new_key(&rt, "mutation_lookup");
                    if model != "node" {
                        assert_eq!(
                            q_len(&rt, "SELECT * FROM mutation_records WHERE record_key = 2"),
                            1
                        );
                    }
                } else if op == "native_delete" {
                    assert!(rt
                        .index_store_ref()
                        .hash_lookup(COLLECTION, "mutation_lookup", &1i64.to_le_bytes())
                        .expect("old key")
                        .is_empty());
                } else {
                    assert_eq!(
                        q_len(&rt, "SELECT * FROM mutation_records WHERE record_key = 1"),
                        0
                    );
                }
                assert!(
                    !early,
                    "{model}/{op}: publication raced index snapshot (native={native_ddl})"
                );
            }
        }
    }
}

#[test]
fn topology_changes_wait_between_mutation_storage_and_index_maintenance() {
    for op in [
        "sql_update",
        "sql_rmw",
        "native_patch",
        "sql_delete",
        "native_delete",
    ] {
        for ddl_op in ["create", "drop", "rebuild"] {
            let rt = RedDBRuntime::in_memory().expect("runtime");
            let id = seed(&rt, "table");
            create_index(&rt, COLLECTION, "mutation_lookup", true).expect("initial index");
            let (pub_rx, rel_tx) =
                pause_on_phase(&rt, COLLECTION, MutationTestPhase::StoragePublished);
            let early = std::thread::scope(|scope| {
                let writer = scope.spawn(|| mutate(&rt, op, id));
                pub_rx.recv_timeout(TIMEOUT).expect("writer paused");
                let (start_tx, start_rx) = mpsc::channel();
                let (done_tx, done_rx) = mpsc::channel();
                let rt_ref = &rt;
                let ddl = scope.spawn(move || {
                    start_tx.send(()).unwrap();
                    let r = match ddl_op {
                        "create" => create_index(rt_ref, COLLECTION, "second_lookup", true),
                        "drop" => rt_ref
                            .execute_drop_index(
                                "DROP INDEX mutation_lookup ON mutation_records",
                                &reddb_rql::ast::DropIndexQuery {
                                    name: "mutation_lookup".to_string(),
                                    table: COLLECTION.to_string(),
                                    if_exists: false,
                                },
                            )
                            .map(|_| ()),
                        "rebuild" => rt_ref.rebuild_runtime_indexes_for_table(COLLECTION),
                        _ => unreachable!(),
                    };
                    done_tx.send(()).unwrap();
                    r
                });
                start_rx.recv_timeout(TIMEOUT).expect("DDL attempted");
                let early = done_rx.recv_timeout(BLOCKING_PROBE).is_ok();
                rel_tx.send(()).expect("resume writer");
                writer.join().unwrap().expect("mutation");
                ddl.join().unwrap().expect("DDL");
                early
            });
            assert!(!early, "{ddl_op} ran during {op} index maintenance");
            if !op.ends_with("delete") && ddl_op != "drop" {
                assert_new_key(
                    &rt,
                    if ddl_op == "create" {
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
    for op in [
        "sql_update",
        "sql_rmw",
        "native_patch",
        "sql_delete",
        "native_delete",
    ] {
        let rt = Arc::new(RedDBRuntime::in_memory().expect("runtime"));
        let id = seed(&rt, "table");
        let (weak_rt, fired) = (Arc::downgrade(&rt), Arc::new(AtomicBool::new(false)));
        let hook_fired = Arc::clone(&fired);
        *rt.index_store_ref().mutation_hook.lock() = Some(Arc::new(move |coll, phase| {
            if coll == COLLECTION && phase == MutationTestPhase::BeforeEvents {
                let rt = weak_rt.upgrade().expect("runtime alive");
                assert!(
                    rt.index_store_ref()
                        .collection_topology_lock(COLLECTION)
                        .try_write()
                        .is_some(),
                    "events retained topology guard"
                );
                create_index(&rt, COLLECTION, "callback_lookup", true).expect("reentrant DDL");
                hook_fired.store(true, Ordering::SeqCst);
            }
        }));
        mutate(&rt, op, id).expect("mutation");
        assert!(fired.load(Ordering::SeqCst));
        if !op.ends_with("delete") {
            assert_new_key(&rt, "callback_lookup");
        }
    }
}

#[test]
fn native_patch_error_releases_topology_without_modifying_indexes() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    let id = seed(&rt, "table");
    create_index(&rt, COLLECTION, "mutation_lookup", true).expect("index");
    assert!(rt
        .patch_entity(PatchEntityInput {
            collection: COLLECTION.to_string(),
            id,
            payload: crate::json::Value::Null,
            operations: vec![PatchEntityOperation {
                op: PatchEntityOperationType::Set,
                path: Vec::new(),
                value: Some(crate::json::json!(2))
            }],
        })
        .is_err());
    assert!(rt
        .index_store_ref()
        .collection_topology_lock(COLLECTION)
        .try_write()
        .is_some());
    assert_eq!(
        rt.index_store_ref()
            .hash_lookup(COLLECTION, "mutation_lookup", &1i64.to_le_bytes())
            .expect("unchanged"),
        vec![id]
    );
    mutate(&rt, "native_patch", id).expect("retry");
    assert_new_key(&rt, "mutation_lookup");
}

#[test]
fn shared_mutation_guard_allows_other_writers_and_unrelated_ddl() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    let id = seed(&rt, "table");
    exec_all(
        &rt,
        &[
            "INSERT INTO mutation_records (record_key) VALUES (3)",
            "CREATE TABLE other_records (record_key INT)",
        ],
    );
    let second_id = rt
        .db()
        .store()
        .get_collection(COLLECTION)
        .expect("collection")
        .query_all(|e| e.id != id)[0]
        .id;
    create_index(&rt, COLLECTION, "mutation_lookup", true).expect("index");
    let (pub_tx, pub_rx) = mpsc::channel();
    let (rel_tx, rel_rx) = mpsc::channel();
    let (rel_rx, first) = (Mutex::new(rel_rx), AtomicBool::new(true));
    *rt.index_store_ref().mutation_hook.lock() = Some(Arc::new(move |coll, phase| {
        if coll == COLLECTION
            && phase == MutationTestPhase::StoragePublished
            && first.swap(false, Ordering::SeqCst)
        {
            pub_tx.send(()).unwrap();
            rel_rx.lock().unwrap().recv_timeout(TIMEOUT).unwrap();
        }
    }));
    std::thread::scope(|scope| {
        let writer = scope.spawn(|| mutate(&rt, "native_patch", id));
        pub_rx.recv_timeout(TIMEOUT).expect("storage published");
        rt.patch_entity(PatchEntityInput {
            collection: COLLECTION.to_string(),
            id: second_id,
            payload: crate::json::json!({"fields": crate::json::json!({"record_key": 4})}),
            operations: Vec::new(),
        })
        .expect("independent writer");
        create_index(&rt, "other_records", "other_lookup", true).expect("unrelated DDL");
        rel_tx.send(()).unwrap();
        writer.join().unwrap().expect("first mutation");
    });
    assert_new_key(&rt, "mutation_lookup");
    assert_eq!(
        rt.index_store_ref()
            .hash_lookup(COLLECTION, "mutation_lookup", &4i64.to_le_bytes())
            .expect("second key"),
        vec![second_id]
    );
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
    let mut rt = RedDBRuntime::in_memory().expect("runtime");
    drop(rt.background_tasks.take());
    let id = seed(&rt, "table");
    exec(&rt, "BEGIN");
    if savepoint {
        exec(&rt, "SAVEPOINT before_update");
    }
    mutate(&rt, "sql_update", id).expect("pending update");
    let (undo_rx, collect_tx) =
        pause_on_phase(&rt, COLLECTION, MutationTestPhase::BeforeUndoTopology);
    let (snap_rx, rel_tx) = pause_before_build(&rt);
    let (early, reclaimed) = std::thread::scope(|scope| {
        let ddl = scope.spawn(|| create_index(&rt, COLLECTION, "mutation_lookup", true));
        snap_rx.recv_timeout(TIMEOUT).expect("builder paused");
        let (start_tx, start_rx) = mpsc::channel();
        let (done_tx, done_rx) = mpsc::channel();
        let rt_ref = &rt;
        let rollback = scope.spawn(move || {
            start_tx.send(()).unwrap();
            let r = if savepoint {
                rt_ref
                    .execute_query("ROLLBACK TO SAVEPOINT before_update")
                    .map(|_| ())
            } else {
                mutate(rt_ref, "rollback", id)
            };
            done_tx.send(()).unwrap();
            r
        });
        start_rx.recv_timeout(TIMEOUT).expect("rollback attempted");
        undo_rx.recv_timeout(TIMEOUT).expect("undo paused");
        let store = rt.db().store();
        let mut cursor = store
            .mvcc_reclaim_cursor(COLLECTION.into())
            .expect("GC cursor");
        let reclaimed = store
            .reclaim_mvcc_tick(
                &mut cursor,
                &rt.snapshot_manager(),
                rt.mvcc_vacuum_cutoff_xid(),
                4096,
                256,
            )
            .expect("GC");
        assert!(cursor.finished());
        collect_tx.send(()).unwrap();
        let early = done_rx.recv_timeout(BLOCKING_PROBE).is_ok();
        rel_tx.send(()).unwrap();
        ddl.join().unwrap().expect("index");
        rollback.join().unwrap().expect("rollback");
        (early, reclaimed)
    });
    assert_eq!(
        reclaimed, 0,
        "GC cannot reclaim row fields needed by pending index undo"
    );
    assert!(!early, "undo must not race index backfill");
    assert!(rt
        .index_store_ref()
        .hash_lookup(COLLECTION, "mutation_lookup", &2i64.to_le_bytes())
        .expect("undone")
        .is_empty());
    assert_eq!(
        q_len(&rt, "SELECT * FROM mutation_records WHERE record_key = 1"),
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
    let rt = RedDBRuntime::in_memory().expect("runtime");
    let id = seed(&rt, "table");
    create_index(&rt, COLLECTION, "mutation_lookup", true).expect("index");
    exec_all(&rt, &["BEGIN", "SAVEPOINT before_update"]);
    mutate(&rt, "sql_update", id).expect("pending update");
    let topology_lock = rt.index_store_ref().collection_topology_lock(COLLECTION);
    let store = rt.db().store();
    let (early, journal_available) = std::thread::scope(|scope| {
        let (start_rx, resume_tx) =
            pause_on_phase(&rt, COLLECTION, MutationTestPhase::BeforeUndoTopology);
        let (done_tx, done_rx) = mpsc::channel();
        let rt_ref = &rt;
        let rollback = scope.spawn(move || {
            let r = rt_ref.execute_query("ROLLBACK TO SAVEPOINT before_update");
            done_tx.send(()).unwrap();
            r
        });
        start_rx.recv_timeout(TIMEOUT).expect("rollback attempted");
        let topology_guard = (!block_publication).then(|| topology_lock.write());
        let publication_guard = block_publication.then(|| store.vault_publication_lock.lock());
        resume_tx.send(()).unwrap();
        let early = done_rx.recv_timeout(BLOCKING_PROBE).is_ok();
        let journal_available = rt.inner.pending_versioned_updates.try_write().is_some();
        drop((topology_guard, publication_guard));
        rollback.join().unwrap().expect("savepoint rollback");
        (early, journal_available)
    });
    assert!(!early, "savepoint undo must wait for held lock");
    assert!(
        journal_available,
        "savepoint undo must leave pending journal available"
    );
    assert!(rt
        .index_store_ref()
        .hash_lookup(COLLECTION, "mutation_lookup", &2i64.to_le_bytes())
        .expect("undone")
        .is_empty());
    assert_eq!(
        q_len(&rt, "SELECT * FROM mutation_records WHERE record_key = 1"),
        1
    );
    exec(&rt, "COMMIT");
}

#[test]
fn concurrent_btree_backfill_admits_sql_writes_and_survives_reopen() {
    use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
    use crate::RedDBOptions;

    let dir = tempfile::tempdir().expect("tempdir");
    let options = RedDBOptions::persistent(dir.path().join("online.rdb"));
    let sql = "CREATE INDEX CONCURRENTLY IF NOT EXISTS by_score ON scores (score)";
    let rt = RedDBRuntime::with_options(options.clone()).expect("runtime");
    set_current_connection_id(94001);
    exec_all(
        &rt,
        &[
            "CREATE TABLE scores (id INTEGER PRIMARY KEY, score INTEGER)",
            "INSERT INTO scores (id, score) VALUES (1, 10), (2, 20), (3, 30)",
        ],
    );
    let (paused, resume) = pause_before_build(&rt);
    std::thread::scope(|scope| {
        let build = scope.spawn(|| {
            set_current_connection_id(94002);
            let res = rt.execute_query(sql);
            clear_current_connection_id();
            res
        });
        paused.recv_timeout(TIMEOUT).expect("builder paused");
        assert!(!rt
            .index_store_ref()
            .list_indices("scores")
            .iter()
            .any(|idx| idx.name == "by_score"));
        exec_all(
            &rt,
            &[
                "BEGIN",
                "INSERT INTO scores (id, score) VALUES (4, 40)",
                "UPDATE scores SET score = 99 WHERE id = 1",
                "DELETE FROM scores WHERE id = 2",
                "COMMIT",
            ],
        );
        resume.send(()).unwrap();
        build.join().unwrap().expect("publish");
    });
    *rt.index_store_ref().before_build.lock() = None;
    exec(&rt, sql);
    for key in [30i64, 40, 99] {
        assert_eq!(
            rt.index_store_ref()
                .hash_lookup("scores", "by_score_hash", &key.to_le_bytes())
                .expect("index")
                .len(),
            1
        );
    }
    let verify = |db: &RedDBRuntime| {
        for (key, count) in [(10, 0), (20, 0), (30, 1), (40, 1), (99, 1)] {
            assert_eq!(
                q_len(db, &format!("SELECT * FROM scores WHERE score = {key}")),
                count,
                "score {key}"
            );
        }
    };
    verify(&rt);
    exec(&rt, "BEGIN");
    assert!(rt
        .execute_query(sql)
        .expect_err("autocommit required")
        .to_string()
        .contains("cannot run inside a transaction block"));
    exec(&rt, "ROLLBACK");
    rt.checkpoint().expect("checkpoint");
    drop(rt);
    let reopened = RedDBRuntime::with_options(options).expect("reopen");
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

    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("grouped_pk.rdb");
    let options = crate::RedDBOptions::persistent(&db_path)
        .with_storage_profile(crate::StorageDeployPreset::Cluster.selection())
        .expect("cluster preset")
        .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped);
    let runtime = Arc::new(RedDBRuntime::with_options(options.clone()).expect("open runtime"));
    runtime
        .execute_query("CREATE TABLE items (id BIGINT PRIMARY KEY, val TEXT)")
        .expect("create pk table");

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
                    rt.execute_query(&format!(
                        "INSERT INTO items (id, val) VALUES ({id}, 'v-{id}')"
                    ))
                    .expect("concurrent pk insert");
                }
            });
        }
    });

    let after_fsyncs = runtime.db().store().wal_fsync_count();
    let issued_fsyncs = after_fsyncs.saturating_sub(before_fsyncs);
    assert!(
        issued_fsyncs > 0 && issued_fsyncs < total_rows as u64,
        "expected paged WAL group commit to coalesce fsyncs under 8 concurrent PK writers (issued {issued_fsyncs} fsyncs for {total_rows} commits)"
    );

    // Uniqueness must remain strictly enforced under concurrent duplicate PKs.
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
    assert_eq!(dup_ok, 1, "exactly one duplicate PK insert may succeed");
    assert_eq!(dup_err, 3, "all competing duplicate PK inserts must fail");

    // Drop without checkpointing and reopen from WAL to prove 100% durability.
    drop(runtime);
    let reopened = RedDBRuntime::with_options(options).expect("reopen from WAL");
    let count = reopened
        .execute_query("SELECT COUNT(*) FROM items")
        .expect("count after reopen");
    let total = match count.result.records[0].iter_fields().next().map(|(_, v)| v) {
        Some(reddb_types::Value::Integer(n) | reddb_types::Value::BigInt(n)) => *n as usize,
        Some(reddb_types::Value::UnsignedInteger(n)) => *n as usize,
        other => panic!("unexpected count value: {other:?}"),
    };
    assert_eq!(
        total,
        total_rows + 1,
        "every grouped commit must survive reopen"
    );
}
