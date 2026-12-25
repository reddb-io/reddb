use super::UnifiedStore;
use crate::{api::DurabilityMode, RedDBOptions, RedDBRuntime};
use std::{cell::RefCell, path::Path, sync::mpsc, sync::Arc, thread, time::Duration};

thread_local! {
    static PAUSE: RefCell<Option<(u32, mpsc::Sender<()>, mpsc::Receiver<()>)>> = const { RefCell::new(None) };
}

pub(super) fn after_primary_batch(records: &[(Vec<u8>, Vec<u8>)]) {
    PAUSE.with_borrow_mut(|slot| {
        let Some((version, _, _)) = slot.as_ref() else {
            return;
        };
        let Some((_, bytes)) = records.first() else {
            return;
        };
        let (row, _) = UnifiedStore::deserialize_entity_record(bytes, *version).unwrap();
        if row.kind.collection() == "checkpoint_a" {
            let (_, ready, resume) = slot.take().unwrap();
            ready.send(()).unwrap();
            resume
                .recv_timeout(Duration::from_secs(60))
                .expect("resume checkpoint");
        }
    });
}

fn open(path: &Path) -> RedDBRuntime {
    open_with_budget(path, 64 * 1024 * 1024)
}

fn open_with_budget(path: &Path, bytes: u64) -> RedDBRuntime {
    RedDBRuntime::with_options(
        RedDBOptions::persistent(path.to_owned())
            .with_bounded_disk_residency(true)
            .with_memory_budget(bytes)
            .with_durability_mode(DurabilityMode::Strict),
    )
    .unwrap()
}

#[test]
fn checkpoint_publishes_data_and_metadata_in_one_catalog() {
    let directory = tempfile::tempdir().expect("temporary database");
    let db = open(&directory.path().join("catalog-count.rdb"));
    db.execute_query("CREATE TABLE catalog_count (v INTEGER)")
        .expect("create table");
    db.checkpoint().expect("initialize data and metadata");
    db.execute_query("INSERT INTO catalog_count (v) VALUES (42)")
        .expect("commit row");
    let store = db.db().store();
    let _publication = store.vault_publication_lock.lock();
    let before = store
        .published_ownership_epoch()
        .expect("read initial catalog");
    db.checkpoint()
        .expect("checkpoint row and physical metadata");
    assert_eq!(
        store
            .published_ownership_epoch()
            .expect("read final catalog"),
        before + 1
    );
}

#[test]
fn cold_primary_cut_preserves_later_sql_rows_and_recovers() {
    use reddb_engine::storage::collection_read::PagedCollection;
    const CHILD: &str = "REDDB_TEST_COLD_PRIMARY_CUT_PATH";
    const CHECKPOINT: &str = "REDDB_TEST_COLD_PRIMARY_CUT_FINISH";
    let values = |db: &RedDBRuntime| -> Vec<_> {
        db.execute_query("SELECT v FROM cut_rows ORDER BY v")
            .unwrap()
            .result
            .records
            .iter()
            .map(|r| r.get("v").unwrap().clone())
            .collect()
    };
    let expected = [20, 30].map(reddb_types::Value::Integer);
    if let Some(path) = std::env::var_os(CHILD) {
        let db = open(Path::new(&path));
        let store = db.db().store();
        let manager = store.get_collection("cut_rows").unwrap();
        let (cut, tree, source, limit) = {
            let _publication = store.vault_publication_lock.lock();
            let cut = manager.clean_backing_cut().expect("clean primary");
            let tree = store.btree_indices.read()["cut_rows"].clone();
            let keys = store.key_indices.read();
            let index = &keys["cut_rows"];
            let source = if index.indexed {
                PagedCollection::with_key_index(tree.clone(), index.tree.clone())
            } else {
                PagedCollection::new(tree.clone())
            };
            (cut, tree, source, manager.backing_read_bytes_max().unwrap())
        };
        for sql in [
            "INSERT INTO cut_rows (v) VALUES (30)",
            "UPDATE cut_rows SET v = 20 WHERE v = 2",
            "DELETE FROM cut_rows WHERE v = 1",
        ] {
            assert_eq!(db.execute_query(sql).unwrap().affected_rows, 1);
        }
        {
            let _publication = store.vault_publication_lock.lock();
            let revisions = manager.checkpoint_revisions();
            assert!(!revisions.is_empty());
            assert!(manager
                .publish_checkpoint_backing(
                    Some(&cut),
                    source,
                    tree.root_page_id(),
                    store.format_version(),
                    limit
                )
                .is_none());
            assert_eq!(manager.checkpoint_revisions(), revisions);
        }
        drop((cut, tree));
        assert_eq!(values(&db), expected);
        if std::env::var_os(CHECKPOINT).is_some() {
            db.checkpoint().unwrap();
        }
        std::process::exit(72);
    }
    for finished in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("cut.rdb");
        {
            let db = open(&path);
            db.execute_query("CREATE TABLE cut_rows (v INTEGER)")
                .unwrap();
            db.execute_query("INSERT INTO cut_rows (v) VALUES (1),(2)")
                .unwrap();
            db.checkpoint().unwrap();
        }
        let mut child = std::process::Command::new(std::env::current_exe().unwrap());
        child
            .args([
                "--exact",
                &format!(
                    "{}::cold_primary_cut_preserves_later_sql_rows_and_recovers",
                    module_path!().split_once("::").unwrap().1
                ),
                "--nocapture",
            ])
            .env(CHILD, &path)
            .env_remove(CHECKPOINT);
        if finished {
            child.env(CHECKPOINT, "1");
        }
        let result = child.output().unwrap();
        assert_eq!(
            result.status.code(),
            Some(72),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        assert_eq!(values(&open(&path)), expected);
    }
}

#[test]
fn checkpoint_keeps_the_read_source_of_an_untouched_cold_table() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("table-b.rdb");
    let db = open(&path);
    for sql in [
        "CREATE TABLE changed_table (v INTEGER)",
        "CREATE TABLE untouched_table (v INTEGER)",
        "INSERT INTO changed_table (v) VALUES (1)",
        "INSERT INTO untouched_table (v) VALUES (42)",
    ] {
        db.execute_query(sql).unwrap();
    }
    db.checkpoint().unwrap();
    let manager = db.db().store().get_collection("untouched_table").unwrap();
    let (before, overlay) = manager.current_backing_overlay().unwrap();
    assert!(overlay.is_empty());
    db.execute_query("UPDATE changed_table SET v = 2 WHERE v = 1")
        .unwrap();
    // Hold B's base read guard on an actual row until A finishes. A regression
    // reaches the timeout, then releases the reader so the threads can join.
    thread::scope(|scope| {
        let (ready, reading) = mpsc::channel();
        let (resume, released) = mpsc::channel();
        let reader = Arc::clone(&manager);
        scope.spawn(move || {
            reader
                .try_for_each_entity_unordered(1024 * 1024, |_| {
                    ready.send(()).unwrap();
                    released.recv().unwrap();
                    false
                })
                .unwrap();
        });
        reading.recv_timeout(Duration::from_secs(30)).unwrap();
        let (done, finished) = mpsc::channel();
        let checkpoint = &db;
        scope.spawn(move || done.send(checkpoint.checkpoint()).unwrap());
        let result = finished.recv_timeout(Duration::from_secs(30));
        resume.send(()).unwrap();
        result
            .expect("checkpoint waited for an unchanged table's reader")
            .unwrap();
    });
    let (after, overlay) = manager.current_backing_overlay().unwrap();
    assert!(overlay.is_empty());
    assert!(
        Arc::ptr_eq(&before, &after),
        "checkpoint replaced table B's read source"
    );
    drop((before, after, manager, db));
    let db = open(&path);
    for (table, expected) in [("untouched_table", 42), ("changed_table", 2)] {
        let rows = db
            .execute_query(&format!("SELECT v FROM {table}"))
            .unwrap()
            .result
            .records;
        assert_eq!(rows.len(), 1);
        assert_eq!(
            rows[0].get("v"),
            Some(&reddb_types::Value::Integer(expected))
        );
    }
}

#[test]
fn unrelated_insert_commits_and_recovers_during_primary_checkpoint() {
    const CHILD: &str = "REDDB_TEST_PAUSED_PRIMARY_DATABASE";
    const ACKNOWLEDGED: i32 = 72;
    const BLOCKED: i32 = 73;
    // The checkpoint copies table A in staged batches, as after more changes
    // than the journal holds, and with a budget whose staging share holds them.
    const ROWS: usize = crate::storage::unified::segment::CHECKPOINT_ROWS_PLANNED + 1024;
    let open = |path: &Path| open_with_budget(path, 256 * 1024 * 1024);
    if let Some(path) = std::env::var_os(CHILD) {
        let db = Arc::new(open(Path::new(&path)));
        let mode = std::env::var("REDDB_TEST_PAUSED_PRIMARY_MODE").unwrap();
        let values = (0..ROWS).map(|i| format!("({i})")).collect::<Vec<_>>();
        for chunk in values.chunks(1024) {
            db.execute_query(&format!(
                "INSERT INTO checkpoint_a (v) VALUES {}",
                chunk.join(",")
            ))
            .unwrap();
        }
        db.db()
            .store()
            .get_collection("checkpoint_a")
            .unwrap()
            .forget_checkpoint_mutations();
        let (ready, paused) = mpsc::channel();
        let (resume, can_resume) = mpsc::channel();
        let checkpoint = Arc::clone(&db);
        let builder = thread::spawn(move || {
            let version = checkpoint.db().store().format_version();
            PAUSE.with_borrow_mut(|slot| *slot = Some((version, ready, can_resume)));
            checkpoint.checkpoint().unwrap();
        });
        paused
            .recv_timeout(Duration::from_secs(60))
            .expect("checkpoint did not write table A");
        let (committed, ack) = mpsc::channel();
        let mutate_a = mode == "changed";
        thread::spawn(move || {
            let result = db
                .execute_query("INSERT INTO checkpoint_b (v) VALUES (42)")
                .unwrap();
            assert_eq!(result.affected_rows, 1);
            if mutate_a {
                assert_eq!(
                    db.execute_query("UPDATE checkpoint_a SET v = -2 WHERE v = -1")
                        .unwrap()
                        .affected_rows,
                    1
                );
            }
            committed.send(()).unwrap();
        });
        match ack.recv_timeout(Duration::from_secs(5)) {
            Ok(()) => {
                if mode != "interrupted" {
                    resume.send(()).unwrap();
                    builder.join().unwrap();
                }
                std::process::exit(ACKNOWLEDGED);
            }
            Err(mpsc::RecvTimeoutError::Timeout) => std::process::exit(BLOCKED),
            Err(error) => panic!("writer failed: {error}"),
        }
    }
    for mode in ["interrupted", "completed", "changed"] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("concurrent.rdb");
        {
            let db = open(&path);
            db.execute_query("CREATE TABLE checkpoint_a (v INTEGER)")
                .unwrap();
            db.execute_query("CREATE TABLE checkpoint_b (v INTEGER)")
                .unwrap();
            if mode != "interrupted" {
                db.execute_query("INSERT INTO checkpoint_a (v) VALUES (-1)")
                    .unwrap();
            }
            db.checkpoint().unwrap();
        }
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                &format!(
                    "{}::unrelated_insert_commits_and_recovers_during_primary_checkpoint",
                    module_path!().split_once("::").unwrap().1
                ),
                "--nocapture",
            ])
            .env(CHILD, &path)
            .env("REDDB_TEST_PAUSED_PRIMARY_MODE", mode)
            .output()
            .unwrap();
        assert_ne!(
            child.status.code(),
            Some(BLOCKED),
            "table B waited for the paused checkpoint on A"
        );
        assert_eq!(
            child.status.code(),
            Some(ACKNOWLEDGED),
            "{}",
            String::from_utf8_lossy(&child.stderr)
        );
        let db = open(&path);
        let rows = db
            .execute_query("SELECT v FROM checkpoint_b")
            .unwrap()
            .result
            .records;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get("v"), Some(&reddb_types::Value::Integer(42)));
        let mut expected: Vec<i64> = (0..ROWS as i64).collect();
        if mode != "interrupted" {
            expected.insert(0, if mode == "changed" { -2 } else { -1 });
        }
        let rows = db
            .execute_query("SELECT v FROM checkpoint_a ORDER BY v LIMIT 20000")
            .unwrap()
            .result
            .records;
        let actual: Vec<_> = rows
            .iter()
            .map(|row| row.get("v").unwrap().clone())
            .collect();
        assert_eq!(
            actual,
            expected
                .into_iter()
                .map(reddb_types::Value::Integer)
                .collect::<Vec<_>>(),
            "{mode}"
        );
        db.graceful_shutdown(false)
            .expect("quiesce workers before offline scrub");
        drop(db);
        let scrub = crate::storage::compact::scrub_paged(&path).expect("offline verification");
        assert!(
            scrub.trees.findings.is_empty(),
            "{mode}: {:?}",
            scrub.trees.findings
        );
        assert!(scrub.assets_verified);
        assert_eq!(scrub.unclassified_pages, 0, "{mode}: leaked pages");
    }
}

thread_local! {
    static PAUSE_CATALOG: RefCell<Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>> = const { RefCell::new(None) };
}

pub(super) fn pause_catalog_publication() {
    if let Some((ready, resume)) = PAUSE_CATALOG.take() {
        ready.send(()).unwrap();
        // Goes on when the test asks for it or has failed.
        let _ = resume.recv();
    }
}

thread_local! {
    static PAUSE_AT: RefCell<Option<(&'static str, mpsc::Sender<()>, mpsc::Receiver<()>)>> = const { RefCell::new(None) };
}

/// Stop this thread once at `point`, if its test asked for it.
pub(super) fn pause_at(point: &str) {
    let asked = PAUSE_AT.with_borrow_mut(|slot| slot.take_if(|(at, _, _)| *at == point));
    if let Some((_, ready, resume)) = asked {
        ready.send(()).unwrap();
        // Goes on when the test asks for it or has failed.
        let _ = resume.recv();
    }
}

const LIMIT: Duration = Duration::from_secs(60);

/// A table with `rows` rows, all of them 0, in its base.
fn open_late(path: &Path, rows: usize) -> RedDBRuntime {
    let db = open_with_budget(path, 256 * 1024 * 1024);
    for sql in [
        "CREATE TABLE late (id INTEGER PRIMARY KEY, n INTEGER)",
        "CREATE INDEX late_n ON late (n) USING BTREE",
    ] {
        db.execute_query(sql).unwrap();
    }
    for start in (0..rows).step_by(1_000) {
        let values = (start..start + 1_000)
            .map(|id| format!("({id}, 0)"))
            .collect::<Vec<_>>()
            .join(",");
        db.execute_query(&format!("INSERT INTO late (id, n) VALUES {values}"))
            .unwrap();
    }
    db.checkpoint().unwrap();
    db
}

fn count_late(db: &RedDBRuntime, condition: &str) -> usize {
    db.execute_query(&format!("SELECT id FROM late WHERE {condition}"))
        .unwrap()
        .result
        .records
        .len()
}

/// An export is a copy of the file without its WAL. A checkpoint that went on
/// during the copy left pages of two states in it.
#[test]
fn no_checkpoint_changes_the_file_while_an_export_copies_it() {
    let directory = tempfile::tempdir().unwrap();
    let db = open_late(&directory.path().join("late.rdb"), 8_000);
    db.execute_query("UPDATE late SET n = 1 WHERE id < 2000")
        .unwrap();
    let (copying, copies) = mpsc::channel();
    let (go_on_copying, copy) = mpsc::channel();
    let (written, writes) = mpsc::channel();
    let (go_on_writing, write) = mpsc::channel();
    let (export, early) = thread::scope(|scope| {
        // Owned here, so that a failed assertion lets both threads finish.
        let (go_on_copying, go_on_writing) = (go_on_copying, go_on_writing);
        let db = &db;
        let exporting = scope.spawn(move || {
            PAUSE_AT.set(Some(("export", copying, copy)));
            db.create_export("beside").expect("export")
        });
        copies.recv_timeout(LIMIT).expect("the export copies");
        let saving = scope.spawn(move || {
            db.execute_query("UPDATE late SET n = 2 WHERE id < 4000")
                .unwrap();
            db.execute_query("DELETE FROM late WHERE id >= 7000")
                .unwrap();
            // Its pages are in the file, and its catalog is not.
            PAUSE_CATALOG.set(Some((written, write)));
            db.checkpoint_for_volume_delta(|| {}).expect("checkpoint");
        });
        let early = writes.recv_timeout(Duration::from_secs(3)).is_ok();
        go_on_copying.send(()).unwrap();
        if early {
            // After the copy the export waits for the checkpoint.
            thread::sleep(Duration::from_secs(1));
        } else {
            writes.recv_timeout(LIMIT).expect("the checkpoint goes on");
        }
        go_on_writing.send(()).unwrap();
        let export = exporting.join().expect("export");
        saving.join().expect("checkpoint");
        (export, early)
    });
    let alone = tempfile::tempdir().unwrap();
    let path = alone.path().join("late.rdb");
    std::fs::copy(&export.data_path, &path).unwrap();
    let copy = open_with_budget(&path, 256 * 1024 * 1024);
    let found = ["n = 0", "n = 1", "n = 2", "id >= 7000"].map(|which| count_late(&copy, which));
    assert_eq!(found, [6_000, 2_000, 0, 1_000]);
    let findings = copy.verify_persisted_indexes("late").unwrap();
    assert!(findings.is_empty(), "{findings:?}");
    assert!(!early, "a checkpoint wrote its pages during the copy");
    let found = ["n = 0", "n = 1", "n = 2", "id >= 7000"].map(|which| count_late(&db, which));
    assert_eq!(found, [3_000, 0, 4_000, 0]);
}

/// A definition that waited for the pages of a checkpoint goes on before that
/// checkpoint cuts the WAL, and leaves a finished ownership epoch in it. The
/// cut took it for one that needs a recovery: the checkpoint failed.
#[test]
fn a_definition_before_the_cut_does_not_fail_the_checkpoint() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("late.rdb");
    let db = open_late(&path, 8_000);
    db.execute_query("UPDATE late SET n = 1 WHERE id < 400")
        .unwrap();
    let (ready, paused) = mpsc::channel();
    let (go_on, resume) = mpsc::channel();
    let uncut = thread::scope(|scope| {
        let go_on = go_on;
        let db = &db;
        let saving = scope.spawn(move || {
            PAUSE_AT.set(Some(("cut", ready, resume)));
            db.checkpoint_for_volume_delta(|| {})
        });
        paused.recv_timeout(LIMIT).expect("the cut comes next");
        db.execute_query("CREATE TABLE beside (id INTEGER PRIMARY KEY)")
            .unwrap();
        db.execute_query("INSERT INTO beside (id) VALUES (7)")
            .unwrap();
        db.execute_query("UPDATE late SET n = 2 WHERE id < 10")
            .unwrap();
        let uncut = db.db().store().wal_bytes();
        go_on.send(()).unwrap();
        saving.join().unwrap().expect("checkpoint");
        uncut
    });
    let cut = db.db().store().wal_bytes();
    assert!(cut < uncut / 2, "{cut} of {uncut} bytes");
    let check = |db: &RedDBRuntime, when: &str| {
        let found = ["n = 0", "n = 1", "n = 2"].map(|which| count_late(db, which));
        assert_eq!(found, [7_600, 390, 10], "{when}");
        let beside = db.execute_query("SELECT id FROM beside").unwrap();
        assert_eq!(beside.result.records.len(), 1, "{when}");
        let findings = db.verify_persisted_indexes("late").unwrap();
        assert!(findings.is_empty(), "{when}: {findings:?}");
    };
    check(&db, "after the cut");
    let kill = |name: &str| {
        let copy = directory.path().join(name);
        std::fs::create_dir(&copy).unwrap();
        for file in std::fs::read_dir(directory.path()).unwrap() {
            let file = file.unwrap();
            if file.file_type().unwrap().is_file() {
                std::fs::copy(file.path(), copy.join(file.file_name())).unwrap();
            }
        }
        check(
            &open_with_budget(&copy.join("late.rdb"), 256 * 1024 * 1024),
            name,
        );
    };
    kill("killed-after-the-cut");
    db.checkpoint_for_volume_delta(|| {})
        .expect("next checkpoint");
    check(&db, "after the next checkpoint");
    kill("killed-later");
}

/// An SQL statement is admitted after a checkpoint and appends under its
/// publication fence: with the publication paused it waits, and a process
/// that dies then recovers without its row.
#[test]
fn an_sql_insert_waits_for_a_paused_sparse_publication_and_recovery_drops_it() {
    sparse_catalog_recovery(
        "an_sql_insert_waits_for_a_paused_sparse_publication_and_recovery_drops_it",
        true,
        |db| {
            let result = db
                .execute_query("INSERT INTO sparse_b (v) VALUES (42)")
                .unwrap();
            assert_eq!(result.affected_rows, 1);
        },
    );
}

#[test]
fn unrelated_wal_commit_recovers_while_sparse_catalog_publication_is_paused() {
    sparse_catalog_recovery(
        "unrelated_wal_commit_recovers_while_sparse_catalog_publication_is_paused",
        false,
        |db| {
            use super::{EntityId, StoreWalAction, UnifiedEntity};
            let store = db.db().store();
            // Exercise the actual strict WAL barrier independently of SQL admission.
            // Only recovery can make this row visible to the subsequent SQL SELECT.
            let row = UnifiedEntity::table_row(
                EntityId::new(4_000_000),
                "sparse_b",
                1,
                vec![reddb_types::Value::Integer(42)],
            );
            let action =
                StoreWalAction::upsert_entity("sparse_b", &row, None, store.format_version());
            store
                .commit
                .as_ref()
                .unwrap()
                .append_actions(&[action])
                .unwrap();
        },
    );
}

fn sparse_catalog_recovery(
    test_name: &str,
    sql_waits_for_publication: bool,
    write: fn(&RedDBRuntime),
) {
    const CHILD: &str = "REDDB_TEST_SPARSE_CATALOG_DATABASE";
    if let Some(path) = std::env::var_os(CHILD) {
        let db = Arc::new(open(Path::new(&path)));
        for i in 0..8 {
            let updated = db
                .execute_query(&format!("UPDATE sparse_a SET v = v + 100 WHERE v = {i}"))
                .unwrap();
            assert_eq!(updated.affected_rows, 1);
        }
        let (ready, paused) = mpsc::channel();
        let (_never, resume) = mpsc::channel();
        let checkpoint = Arc::clone(&db);
        thread::spawn(move || {
            PAUSE_CATALOG.set(Some((ready, resume)));
            checkpoint.checkpoint().unwrap();
        });
        paused
            .recv_timeout(Duration::from_secs(60))
            .expect("catalog never reached publication");
        let (committed, ack) = mpsc::channel();
        thread::spawn(move || {
            write(&db);
            committed.send(()).unwrap();
        });
        match ack.recv_timeout(Duration::from_secs(5)) {
            Ok(()) => std::process::exit(72),
            Err(mpsc::RecvTimeoutError::Timeout) => std::process::exit(73),
            Err(error) => panic!("writer failed: {error}"),
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sparse.rdb");
    {
        let db = open(&path);
        db.execute_query("CREATE TABLE sparse_a (v INTEGER)")
            .unwrap();
        db.execute_query("CREATE TABLE sparse_b (v INTEGER)")
            .unwrap();
        db.execute_query("INSERT INTO sparse_a (v) VALUES (0),(1),(2),(3),(4),(5),(6),(7)")
            .unwrap();
        db.checkpoint().unwrap();
    }
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            &format!(
                "{}::{test_name}",
                module_path!().split_once("::").unwrap().1
            ),
            "--nocapture",
        ])
        .env(CHILD, &path)
        .output()
        .unwrap();
    // A strict WAL append does not wait for the publication; an SQL
    // statement does, by design: it is admitted after the checkpoint
    // (`admit_checkpoint`) and appends under the publication fence
    // (`insert_auto`). What matters here is recovery after the process dies
    // with the publication half done: the row is there if and only if its
    // statement returned.
    let committed = match child.status.code() {
        Some(72) if !sql_waits_for_publication => true,
        Some(73) if sql_waits_for_publication => false,
        _ => panic!(
            "{test_name}: {:?}: {}",
            child.status,
            String::from_utf8_lossy(&child.stderr)
        ),
    };
    let db = open(&path);
    let written = db
        .execute_query("SELECT v FROM sparse_b")
        .unwrap()
        .result
        .records;
    if committed {
        assert_eq!(
            written.first().and_then(|row| row.get("v")),
            Some(&reddb_types::Value::Integer(42))
        );
    } else {
        assert!(
            written.is_empty(),
            "{test_name}: an unreturned write recovered"
        );
    }
    let rows = db
        .execute_query("SELECT v FROM sparse_a ORDER BY v")
        .unwrap()
        .result
        .records;
    let actual: Vec<_> = rows
        .iter()
        .map(|row| row.get("v").unwrap().clone())
        .collect();
    assert_eq!(
        actual,
        (100..108)
            .map(reddb_types::Value::Integer)
            .collect::<Vec<_>>()
    );
}

/// Writing the pages of a checkpoint held every writer until the last one was
/// on disk. What they change meanwhile belongs to the next checkpoint: it
/// survives a kill at any moment, and the WAL records of those rows are still
/// known after the cut has moved them.
#[test]
fn writers_go_on_while_a_checkpoint_writes_its_pages() {
    writers_go_on(Meanwhile::Writes);
}

/// The next checkpoint waits for those pages without holding the writers.
#[test]
fn writers_go_on_while_the_next_checkpoint_waits() {
    writers_go_on(Meanwhile::NextCheckpoint);
}

/// It found no pages to wait for, and they began before it closed the gate.
#[test]
fn writers_go_on_when_the_next_checkpoint_comes_to_the_gate_too_late() {
    writers_go_on(Meanwhile::NextAtTheGate);
}

/// The WAL is cut last. As long as it is uncut, its length asked for one more
/// checkpoint, taken by a statement that then held every other writer.
#[test]
fn a_long_log_asks_for_no_second_checkpoint_while_the_first_one_ends() {
    writers_go_on(Meanwhile::LongLog);
}

#[derive(Clone, Copy, PartialEq)]
enum Meanwhile {
    Writes,
    NextCheckpoint,
    NextAtTheGate,
    LongLog,
}

fn writers_go_on(meanwhile: Meanwhile) {
    const ROWS: usize = 40_000;
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("late.rdb");
    let db = open_with_budget(&path, 256 * 1024 * 1024);
    for sql in [
        "CREATE TABLE late (id INTEGER PRIMARY KEY, n INTEGER)",
        "CREATE INDEX late_n ON late (n) USING BTREE",
    ] {
        db.execute_query(sql).unwrap();
    }
    for start in (0..ROWS).step_by(1_000) {
        let values = (start..start + 1_000)
            .map(|id| format!("({id}, 0)"))
            .collect::<Vec<_>>()
            .join(",");
        db.execute_query(&format!("INSERT INTO late (id, n) VALUES {values}"))
            .unwrap();
    }
    db.checkpoint().unwrap();
    let update = |id: usize, n: usize| {
        let sql = format!("UPDATE late SET n = {n} WHERE id = {id}");
        assert_eq!(db.execute_query(&sql).unwrap().affected_rows, 1);
    };
    let check = |db: &RedDBRuntime, when: &str, expected: &[(usize, Option<usize>)]| {
        let ids = |sql: &str| -> Vec<i64> {
            let found = db.execute_query(sql).unwrap().result.records;
            found
                .iter()
                .map(|row| match row.get("id").unwrap() {
                    reddb_types::Value::Integer(id) => *id,
                    other => panic!("{when}: {other:?}"),
                })
                .collect()
        };
        for &(id, n) in expected {
            let wanted: Vec<i64> = n.map(|_| id as i64).into_iter().collect();
            assert_eq!(
                ids(&format!("SELECT id FROM late WHERE id = {id}")),
                wanted,
                "{when}: {id} by key"
            );
            if let Some(n) = n {
                assert_eq!(
                    ids(&format!("SELECT id FROM late WHERE n = {n}")),
                    wanted,
                    "{when}: {id} by value"
                );
            }
        }
    };
    let kill = |name: &str, expected: &[(usize, Option<usize>)]| {
        let copy = directory.path().join(name);
        std::fs::create_dir(&copy).unwrap();
        for file in std::fs::read_dir(directory.path()).unwrap() {
            let file = file.unwrap();
            if file.file_type().unwrap().is_file() {
                std::fs::copy(file.path(), copy.join(file.file_name())).unwrap();
            }
        }
        let killed = open_with_budget(&copy.join("late.rdb"), 256 * 1024 * 1024);
        check(&killed, name, expected);
        let findings = killed.verify_persisted_indexes("late").unwrap();
        assert!(findings.is_empty(), "{name}: {findings:?}");
    };

    for id in 0..100 {
        update(id, 1_000 + id);
    }
    let (ready, paused) = mpsc::channel();
    let (go_on, resume) = mpsc::channel();
    // Saved by this checkpoint and changed again, only changed after it,
    // inserted, and deleted.
    let expected = [
        (0, Some(5_000)),
        (1, Some(1_001)),
        (200, Some(5_200)),
        (ROWS, Some(5_300)),
        (2, None),
        (300, None),
    ];
    let keyed = &expected[..];
    thread::scope(|scope| {
        // Owned here, so that a failed assertion lets the checkpoint finish.
        let go_on = go_on;
        let (update, db) = (&update, &db);
        let (at_the_gate, gate) = mpsc::channel();
        let (go_through, through) = mpsc::channel();
        if meanwhile == Meanwhile::NextAtTheGate {
            scope.spawn(move || {
                PAUSE_AT.set(Some(("gate", at_the_gate, through)));
                db.checkpoint_for_volume_delta(|| {}).expect("next");
            });
            gate.recv_timeout(LIMIT).expect("the gate comes next");
        }
        let saving = scope.spawn(move || {
            PAUSE_CATALOG.set(Some((ready, resume)));
            db.checkpoint_for_volume_delta(|| {})
        });
        paused
            .recv_timeout(LIMIT)
            .expect("the checkpoint writes its pages");
        if meanwhile == Meanwhile::NextAtTheGate {
            go_through.send(()).unwrap();
            thread::sleep(Duration::from_millis(500));
        }
        if meanwhile == Meanwhile::NextCheckpoint {
            scope.spawn(move || db.checkpoint_for_volume_delta(|| {}).expect("next"));
            thread::sleep(Duration::from_millis(500));
        }
        let (written, answered) = mpsc::channel();
        scope.spawn(move || {
            if meanwhile == Meanwhile::LongLog {
                let store = db.db().store();
                let log = store.wal_bytes();
                assert!(log > 4_096, "{log} bytes");
                super::checkpoint_delta::set_reader_deferral_wal_bytes_max_for_test(log / 2);
                store.reset_delta_sample_clock_for_test();
            }
            update(0, 5_000);
            update(200, 5_200);
            db.execute_query(&format!("INSERT INTO late (id, n) VALUES ({ROWS}, 5300)"))
                .unwrap();
            db.execute_query("DELETE FROM late WHERE id = 2").unwrap();
            db.execute_query("DELETE FROM late WHERE id = 300").unwrap();
            written.send(()).unwrap();
        });
        answered
            .recv_timeout(Duration::from_secs(20))
            .expect("writers wait until the pages are on disk");
        check(db, "while the pages are written", keyed);
        kill("killed-before", keyed);
        go_on.send(()).unwrap();
        saving.join().unwrap().expect("checkpoint");
    });
    check(&db, "after the cut", keyed);
    kill("killed-after", keyed);
    let _ = super::take_republished_collections();
    db.checkpoint_for_volume_delta(|| {})
        .expect("next checkpoint");
    assert_eq!(super::take_republished_collections(), Vec::<String>::new());
    check(&db, "after the next checkpoint", keyed);
    kill("killed-later", keyed);
    let findings = db.verify_persisted_indexes("late").unwrap();
    assert!(findings.is_empty(), "{findings:?}");
}
