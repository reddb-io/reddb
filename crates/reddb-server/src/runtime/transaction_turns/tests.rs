use super::*;
use crate::replication::ReplicationConfig;
use crate::runtime::execution_context::{clear_current_connection_id, set_current_connection_id};
use crate::runtime::index_store::MutationTestPhase;
use crate::storage::StorageDeployPreset;
use crate::RedDBOptions;
use reddb_types::Value;
use std::path::Path;
use std::sync::mpsc;

const PRIMARY: &str = "127.0.0.1:1";

fn options(path: &Path, replication: ReplicationConfig) -> RedDBOptions {
    RedDBOptions::persistent(path)
        .with_storage_profile(StorageDeployPreset::PrimaryReplicaProductionHa.selection())
        .expect("replication profile")
        .with_replication(replication)
        .with_replica_loop_enabled(true)
}

fn primary(path: &Path, enable_pull: bool) -> RedDBRuntime {
    let rt = RedDBRuntime::with_options(
        options(path, ReplicationConfig::primary()).with_replica_loop_enabled(enable_pull),
    )
    .expect("primary");
    rt.execute_query("CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)")
        .expect("create t");
    let seeded = rt
        .execute_query("INSERT INTO t (id, n) VALUES (1, 0), (2, 0)")
        .expect("seed committed rows");
    assert_eq!(seeded.affected_rows, 2, "seed committed rows");
    rt
}

fn update(rt: &RedDBRuntime, client: u64) {
    set_current_connection_id(client);
    rt.execute_query("BEGIN").expect("open transaction");
    let staged = rt
        .execute_query(&format!("UPDATE t SET n = 1 WHERE id = {client}"))
        .expect("stage update");
    clear_current_connection_id();
    assert_eq!(staged.affected_rows, 1, "stage update for client {client}");
}

fn fail_first_undo(rt: &RedDBRuntime) {
    rt.inner
        .transaction_turns
        .fail_next_version_undo
        .store(true, Ordering::SeqCst);
}

fn assert_committed_rows(rt: &RedDBRuntime, context: &str) {
    let result = rt
        .execute_query("SELECT id, n FROM t")
        .expect("read all rows");
    let mut rows: Vec<_> = result
        .result
        .records
        .iter()
        .map(|row| {
            let integer = |column| match row.get(column) {
                Some(Value::Integer(value)) => *value,
                other => panic!("{context}: expected INTEGER for {column}, got {other:?}"),
            };
            (integer("id"), integer("n"))
        })
        .collect();
    rows.sort_unstable();
    assert_eq!(rows, [(1, 0), (2, 0)], "{context}");
}

fn reopened_replica(path: &Path, cursor: u64) {
    let replica = RedDBRuntime::with_options(
        options(path, ReplicationConfig::replica(PRIMARY)).with_replica_loop_enabled(false),
    )
    .expect("reopen replica");
    assert!(replica.is_replica());
    assert_eq!(replica.current_durable_logical_lsn(), cursor);
    assert_committed_rows(&replica, "reopened replica");
}

fn refuse_reopen(path: &Path) {
    for role in [
        ReplicationConfig::replica(PRIMARY),
        ReplicationConfig::primary(),
    ] {
        match RedDBRuntime::with_options(options(path, role)) {
            Ok(_) => panic!("reopened after failed undo"),
            Err(error) => assert!(
                error.to_string().contains("incomplete primary demotion"),
                "{error}"
            ),
        }
    }
}

fn assert_fenced(rt: &RedDBRuntime, cursor: u64, reason: &str) {
    assert!(rt.is_replica());
    assert!(rt.primary_replication().is_none());
    assert!(rt.quorum_coordinator().is_none());
    let refusal = rt
        .execute_query("INSERT INTO t (id, n) VALUES (3, 0)")
        .expect_err("a fenced replica must refuse the insert");
    assert!(
        matches!(&refusal, RedDBError::ReadOnly(message) if message.starts_with("instance is a replica")),
        "expected a replica write refusal, got {refusal:?}"
    );
    for error in [
        rt.repoint_replica_primary("127.0.0.1:2".into())
            .expect_err("repoint"),
        rt.promote_to_primary_in_process("former", 7, cursor)
            .expect_err("promote"),
        rt.demote_to_replica_in_process(PRIMARY.into(), 6)
            .expect_err("retry"),
    ] {
        assert!(
            matches!(&error, RedDBError::Internal(_)) && error.to_string().contains(reason),
            "{error}"
        );
    }
    assert_eq!(rt.config_u64("replication.last_applied_lsn", 0), cursor);
    assert!(rt.inner.replication_state.replica_loop.lock().is_none());
}

#[test]
fn a_failed_higher_term_cannot_be_bypassed_by_a_new_address() {
    let dir = tempfile::tempdir().expect("database directory");
    let path = dir.path().join("former.rdb");
    let rt = primary(&path, true);
    let cursor = rt.config_u64("replication.last_applied_lsn", 0);
    let term = rt.current_replication_term();
    update(&rt, 1);
    let file = reddb_file::layout::replication_term_path(&path);
    let saved = dir.path().join("previous-term");
    if file.exists() {
        std::fs::rename(&file, &saved).expect("save term");
    }
    std::fs::create_dir_all(&file).expect("block atomic replacement");
    let error = rt
        .demote_to_replica_in_process(PRIMARY.into(), term + 1)
        .expect_err("term write must fail");
    assert!(
        error.to_string().contains("persist replication term"),
        "{error}"
    );
    std::fs::remove_dir(&file).expect("unblock term");
    if saved.exists() {
        std::fs::rename(saved, file).expect("restore term");
    }
    assert_eq!(rt.current_replication_term(), term);
    assert_fenced(&rt, cursor, "persist replication term");
    drop(rt);
    refuse_reopen(&path);
}

fn fail_first_publication(rt: &RedDBRuntime) {
    let cursor = rt.config_u64("replication.last_applied_lsn", 0);
    let watermark = rt.inner.replica_watermark_signal.current();
    let term = rt.current_replication_term();
    rt.index_store_ref()
        .set_mutation_test_hook(Some(Arc::new(|_, phase| {
            assert!(
                !matches!(
                    phase,
                    MutationTestPhase::BeforeUndoTopology | MutationTestPhase::BeforeUndoVersion
                ),
                "unmarked undo reached {phase:?}"
            );
        })));
    rt.db()
        .store()
        .test_fail_deferred_wal_append
        .store(true, Ordering::SeqCst);
    let error = rt
        .demote_to_replica_in_process(PRIMARY.into(), term)
        .expect_err("first control write must fail");
    let rollback = rt.rollback_connection(1).expect_err("unmarked rollback");
    for failure in [error, rollback] {
        assert!(
            matches!(&failure, RedDBError::Internal(message)
                if message.starts_with("failed to persist primary demotion:")
                    && message.contains("injected row publication failure")),
            "expected failure to publish the pending marker, got {failure:?}"
        );
    }
    rt.index_store_ref().set_mutation_test_hook(None);
    assert!(rt.inner.pending_versioned_updates.read().contains_key(&1));
    assert!(rt
        .db()
        .store()
        .try_get_config("replication.demotion_pending")
        .expect("rolled back control write")
        .is_none());
    assert_fenced(rt, cursor, "injected row publication failure");
    assert_eq!(rt.inner.replica_watermark_signal.current(), watermark);
}

#[test]
fn an_in_flight_rollback_marks_the_copy_before_undo() {
    concurrent_rollback(MutationTestPhase::BeforeUndoTopology);
}

#[test]
fn an_undo_admitted_before_the_fence_reports_failure_before_releasing_its_turn() {
    concurrent_rollback(MutationTestPhase::BeforeUndoVersion);
}

fn concurrent_rollback(pause: MutationTestPhase) {
    let dir = tempfile::tempdir().expect("database directory");
    let path = dir.path().join("former.rdb");
    let rt = primary(&path, true);
    update(&rt, 1);
    race_client_undo(&rt, pause, false);
    drop(rt);
    refuse_reopen(&path);
}

fn race_client_undo(rt: &RedDBRuntime, pause: MutationTestPhase, exit_before_undo: bool) {
    let cursor = rt.config_u64("replication.last_applied_lsn", 0);
    fail_first_undo(rt);
    let timeout = Duration::from_secs(10);
    let (taken, journal) = mpsc::channel();
    let (fenced, resume) = mpsc::channel();
    let resume = parking_lot::Mutex::new(resume);
    let (rolled_back, finished) = mpsc::channel();
    let finished = parking_lot::Mutex::new(finished);
    let store = rt.db().store();
    rt.index_store_ref()
        .set_mutation_test_hook(Some(Arc::new(move |_, phase| {
            if phase == pause {
                taken.send(()).expect("rollback started");
                resume.lock().recv_timeout(timeout).expect("wait for fence");
            }
            if phase == MutationTestPhase::DemotionFenced {
                fenced.send(()).expect("release client");
                finished
                    .lock()
                    .recv_timeout(timeout)
                    .expect("wait for client");
            }
            if phase == MutationTestPhase::DemotionFenced
                || (phase == MutationTestPhase::BeforeUndoVersion && phase != pause)
            {
                assert_eq!(
                    store
                        .try_get_config("replication.demotion_pending")
                        .expect("read control"),
                    Some(reddb_types::Value::Boolean(true)),
                    "{phase:?}"
                );
                if phase == MutationTestPhase::BeforeUndoVersion {
                    assert!(UnifiedStore::deferred_store_wal_capture_active());
                    assert_eq!(UnifiedStore::deferred_fsync_count_for_test(), Some(0));
                    if exit_before_undo {
                        std::process::exit(73);
                    }
                }
            }
        })));
    let client = RedDBRuntime::clone(rt);
    let rollback = std::thread::spawn(move || {
        let store = client.db().store();
        let scope = store.begin_deferred_fsync_scope();
        UnifiedStore::begin_deferred_store_wal_capture();
        let error = client.rollback_connection(1).expect_err("client undo");
        assert!(UnifiedStore::deferred_store_wal_capture_active());
        assert!(UnifiedStore::take_deferred_store_wal_capture().is_empty());
        assert_eq!(UnifiedStore::deferred_fsync_count_for_test(), Some(0));
        assert_eq!(scope.finish().len(), 0);
        rolled_back.send(()).expect("resume demotion");
        error.to_string()
    });
    journal.recv_timeout(timeout).expect("client took journal");
    let term = rt.current_replication_term();
    let error = rt
        .demote_to_replica_in_process(PRIMARY.into(), term)
        .expect_err("client's failed undo must stop demotion");
    rt.index_store_ref().set_mutation_test_hook(None);
    assert!(rollback
        .join()
        .expect("rollback thread")
        .contains("injected version undo failure"));
    assert!(
        error.to_string().contains("injected version undo failure"),
        "{error}"
    );
    assert!(rt.inner.transaction_turns.turns.read().is_empty());
    assert_fenced(rt, cursor, "injected version undo failure");
}

#[test]
fn failed_undo_keeps_the_former_primary_fenced_after_clients_leave() {
    let dir = tempfile::tempdir().expect("database directory");
    let path = dir.path().join("former.rdb");
    let rt = primary(&path, true);
    let cursor = rt.config_u64("replication.last_applied_lsn", 0);
    let watermark = rt.inner.replica_watermark_signal.current();
    assert!(rt.primary_logical_head_lsn() > cursor);
    let turns = &rt.inner.transaction_turns;
    update(&rt, 1);
    update(&rt, 2);
    assert_eq!(rt.inner.pending_versioned_updates.read().len(), 2);

    let (taken, first) = mpsc::channel();
    let (waiting, resume) = mpsc::channel();
    let resume = parking_lot::Mutex::new(resume);
    let pause = AtomicBool::new(true);
    let timeout = Duration::from_secs(10);
    rt.index_store_ref()
        .set_mutation_test_hook(Some(Arc::new(move |_, phase| {
            if phase == MutationTestPhase::BeforeUndoTopology && pause.swap(false, Ordering::SeqCst)
            {
                taken.send(()).expect("notify client");
                resume
                    .lock()
                    .recv_timeout(timeout)
                    .expect("client tried rollback");
            }
        })));
    fail_first_undo(&rt);
    let (finished, done) = mpsc::channel();
    let client = rt.clone();
    let waiter = std::thread::spawn(move || {
        first
            .recv_timeout(timeout)
            .expect("first journal was taken");
        assert_eq!(
            client
                .db()
                .store()
                .try_get_config("replication.demotion_pending")
                .expect("read control"),
            Some(reddb_types::Value::Boolean(true))
        );
        let id = if client
            .inner
            .pending_versioned_updates
            .read()
            .contains_key(&1)
        {
            2
        } else {
            1
        };
        let turn = client.inner.transaction_turns.get(id).expect("failed turn");
        assert!(client.run_turn(id, turn, true).is_none());
        waiting.send(()).expect("resume undo");
        client.rollback_connection(id).expect("release failed turn");
        finished.send(id).expect("report rollback");
    });
    let demote = |term| rt.demote_to_replica_in_process(PRIMARY.into(), term);
    let failure = demote(5).expect_err("must refuse replay").to_string();
    assert!(
        failure.contains("injected version undo failure"),
        "{failure}"
    );
    let failed = done.recv_timeout(timeout).expect("rollback must not hang");
    waiter.join().expect("rollback thread");
    rt.index_store_ref().set_mutation_test_hook(None);
    assert!(rt.inner.pending_versioned_updates.read().is_empty());
    let other = 3 - failed;
    let turn = turns.get(other).expect("other client");
    assert!(turn.undo_finished.load(Ordering::SeqCst));
    rt.rollback_connection(other).expect("release other client");
    assert!(turns.turns.read().is_empty());

    assert_fenced(&rt, cursor, &failure);
    assert_eq!(rt.inner.replica_watermark_signal.current(), watermark);
    let report = rt.graceful_shutdown(false).expect("graceful shutdown");
    assert!(report.flushed_wal && report.final_checkpoint);
    drop(rt);
    refuse_reopen(&path);
}

#[test]
fn failed_undo_survives_process_exit_before_checkpoint() {
    const CHILD: &str = "REDDB_TEST_FAILED_DEMOTION";
    const STEP: &str = "REDDB_TEST_DEMOTION_STEP";
    if let Some(path) = std::env::var_os(CHILD) {
        let rt = primary(Path::new(&path), true);
        rt.checkpoint().expect("checkpoint before update");
        update(&rt, 1);
        match std::env::var(STEP).expect("crash point").as_str() {
            "ordinary" => {}
            "first-write" => fail_first_publication(&rt),
            "marked" => {
                race_client_undo(&rt, MutationTestPhase::BeforeUndoTopology, true);
                panic!("undo not reached");
            }
            "undo" => {
                fail_first_undo(&rt);
                let error = rt
                    .demote_to_replica_in_process(PRIMARY.into(), 5)
                    .expect_err("failed undo");
                assert!(
                    error.to_string().contains("injected version undo failure"),
                    "{error}"
                );
            }
            step => panic!("unexpected crash point {step}"),
        }
        std::process::exit(73);
    }
    for step in ["ordinary", "first-write", "marked", "undo"] {
        let dir = tempfile::tempdir().expect("database directory");
        let path = dir.path().join("former.rdb");
        let child = std::process::Command::new(std::env::current_exe().expect("test binary"))
            .args([
                "--exact",
                "runtime::transaction_turns::tests::failed_undo_survives_process_exit_before_checkpoint",
                "--nocapture",
            ])
            .env(CHILD, &path)
            .env(STEP, step)
            .output()
            .expect("start primary");
        assert_eq!(
            child.status.code(),
            Some(73),
            "{step}: {}",
            String::from_utf8_lossy(&child.stderr)
        );
        if matches!(step, "ordinary" | "first-write") {
            let recovered =
                RedDBRuntime::with_options(options(&path, ReplicationConfig::primary()))
                    .expect("recover before any undo");
            assert_committed_rows(&recovered, step);
        } else {
            refuse_reopen(&path);
        }
    }
}

#[test]
fn failing_to_publish_the_cursor_keeps_the_marker() {
    let dir = tempfile::tempdir().expect("database directory");
    let path = dir.path().join("former.rdb");
    let rt = primary(&path, true);
    let cursor = rt.config_u64("replication.last_applied_lsn", 0);
    update(&rt, 1);
    let store = rt.db().store();
    rt.index_store_ref()
        .set_mutation_test_hook(Some(Arc::new(move |_, phase| {
            if phase == MutationTestPhase::UndoVersionRemoved {
                store
                    .test_fail_deferred_wal_append
                    .store(true, Ordering::SeqCst);
            }
        })));
    let error = rt
        .demote_to_replica_in_process(PRIMARY.into(), 5)
        .expect_err("cursor");
    rt.index_store_ref().set_mutation_test_hook(None);
    assert!(
        error
            .to_string()
            .contains("injected row publication failure"),
        "{error}"
    );
    assert_fenced(&rt, cursor, "injected row publication failure");
    drop(rt);
    refuse_reopen(&path);
}

#[test]
fn a_verified_copy_rejoins_without_clearing_the_failed_copy() {
    let dir = tempfile::tempdir().expect("database directory");
    let path = dir.path().join("former.rdb");
    let old = primary(&path, true);
    update(&old, 1);
    fail_first_undo(&old);
    old.demote_to_replica_in_process(PRIMARY.into(), 5)
        .expect_err("failed undo");
    drop(old);
    let source = primary(&dir.path().join("source.rdb"), false);
    let backup = source
        .create_primary_replica_basebackup(64 * 1024)
        .expect("backup")
        .expect("manifest");
    let parts = source
        .primary_replica_file_plan()
        .expect("file plan")
        .basebackup_dir();
    let fresh = dir.path().join("fresh.rdb");
    let cursor = source
        .materialize_primary_replica_basebackup_snapshot(&backup, parts, &fresh)
        .expect("verified snapshot");
    reopened_replica(&fresh, cursor);
    refuse_reopen(&path);
}

#[test]
fn successful_undo_reopens_at_the_committed_cursor() {
    let dir = tempfile::tempdir().expect("database directory");
    let path = dir.path().join("former.rdb");
    let rt = primary(&path, false);
    let cursor = rt.primary_logical_head_lsn();
    update(&rt, 1);
    rt.demote_to_replica_in_process(PRIMARY.into(), 5)
        .expect("demote");
    drop(rt);
    reopened_replica(&path, cursor);
}

#[test]
fn an_ordinary_rollback_error_is_not_a_failed_demotion() {
    let dir = tempfile::tempdir().expect("database directory");
    let rt = primary(&dir.path().join("primary.rdb"), false);
    update(&rt, 1);
    let turns = &rt.inner.transaction_turns;
    fail_first_undo(&rt);
    let error = rt.rollback_connection(1).expect_err("injected failure");
    assert!(
        error.to_string().contains("injected version undo failure"),
        "{error}"
    );
    assert!(turns.failed_demotion.get().is_none());
    assert!(rt
        .db()
        .store()
        .try_get_config("replication.demotion_pending")
        .expect("read control")
        .is_none());
}
