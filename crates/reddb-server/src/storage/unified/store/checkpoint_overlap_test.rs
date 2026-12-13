use super::UnifiedStore;
use crate::{api::DurabilityMode, RedDBOptions, RedDBRuntime};
use std::{cell::RefCell, path::Path, sync::mpsc, sync::Arc, thread, time::Duration};

thread_local! {
    static PAUSE: RefCell<Option<(u32, mpsc::Sender<()>, mpsc::Receiver<()>)>> = const { RefCell::new(None) };
    static PAUSE_CATALOG: RefCell<Option<mpsc::Sender<()>>> = const { RefCell::new(None) };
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

pub(super) fn pause_catalog_publication() {
    PAUSE_CATALOG.with_borrow_mut(|slot| {
        if let Some(ready) = slot.take() {
            ready.send(()).unwrap();
            loop {
                thread::park();
            }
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

fn query_v(db: &RedDBRuntime, sql: &str) -> Vec<reddb_types::Value> {
    db.execute_query(sql)
        .unwrap()
        .result
        .records
        .iter()
        .map(|r| r.get("v").unwrap().clone())
        .collect()
}

fn run_self_test(test_name: &str, envs: &[(&str, &std::ffi::OsStr)]) -> std::process::Output {
    let mut cmd = std::process::Command::new(std::env::current_exe().unwrap());
    cmd.args([
        "--exact",
        &format!(
            "{}::{test_name}",
            module_path!().split_once("::").unwrap().1
        ),
        "--nocapture",
    ]);
    for (k, v) in envs {
        cmd.env(k, v);
    }
    cmd.output().unwrap()
}

#[test]
fn checkpoint_publishes_data_and_metadata_in_one_catalog() {
    let dir = tempfile::tempdir().expect("temporary database");
    let db = open(&dir.path().join("catalog-count.rdb"));
    db.execute_query("CREATE TABLE catalog_count (v INTEGER)")
        .unwrap();
    db.checkpoint().unwrap();
    db.execute_query("INSERT INTO catalog_count (v) VALUES (42)")
        .unwrap();
    let store = db.db().store();
    let _publication = store.vault_publication_lock.lock();
    let before = store.published_ownership_epoch().unwrap();
    db.checkpoint().unwrap();
    assert_eq!(store.published_ownership_epoch().unwrap(), before + 1);
}

#[test]
fn cold_primary_cut_preserves_later_sql_rows_and_recovers() {
    use reddb_engine::storage::collection_read::PagedCollection;
    const CHILD: &str = "REDDB_TEST_COLD_PRIMARY_CUT_PATH";
    const CHECKPOINT: &str = "REDDB_TEST_COLD_PRIMARY_CUT_FINISH";
    let expected = [20, 30].map(reddb_types::Value::Integer);
    if let Some(path) = std::env::var_os(CHILD) {
        let db = open(Path::new(&path));
        let store = db.db().store();
        let manager = store.get_collection("cut_rows").unwrap();
        let (cut, tree, source, limit) = {
            let _pub = store.vault_publication_lock.lock();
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
            let _pub = store.vault_publication_lock.lock();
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
        assert_eq!(query_v(&db, "SELECT v FROM cut_rows ORDER BY v"), expected);
        if std::env::var_os(CHECKPOINT).is_some() {
            db.checkpoint().unwrap();
        }
        std::process::exit(72);
    }
    for finished in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cut.rdb");
        {
            let db = open(&path);
            db.execute_query("CREATE TABLE cut_rows (v INTEGER)")
                .unwrap();
            db.execute_query("INSERT INTO cut_rows (v) VALUES (1),(2)")
                .unwrap();
            db.checkpoint().unwrap();
        }
        let mut cmd = std::process::Command::new(std::env::current_exe().unwrap());
        cmd.args([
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
            cmd.env(CHECKPOINT, "1");
        }
        let result = cmd.output().unwrap();
        assert_eq!(
            result.status.code(),
            Some(72),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        assert_eq!(
            query_v(&open(&path), "SELECT v FROM cut_rows ORDER BY v"),
            expected
        );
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
    assert!(overlay.is_empty() && Arc::ptr_eq(&before, &after));
    drop((before, after, manager, db));
    let db = open(&path);
    for (table, expected) in [("untouched_table", 42), ("changed_table", 2)] {
        assert_eq!(
            query_v(&db, &format!("SELECT v FROM {table}")),
            vec![reddb_types::Value::Integer(expected)]
        );
    }
}

#[test]
fn unrelated_insert_commits_and_recovers_during_primary_checkpoint() {
    const CHILD: &str = "REDDB_TEST_PAUSED_PRIMARY_DATABASE";
    const ACKNOWLEDGED: i32 = 72;
    const BLOCKED: i32 = 73;
    const ROWS: usize = crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX + 1024;
    let open = |path: &Path| open_with_budget(path, 256 * 1024 * 1024);
    if let Some(path) = std::env::var_os(CHILD) {
        let db = Arc::new(open(Path::new(&path)));
        let mode = std::env::var("REDDB_TEST_PAUSED_PRIMARY_MODE").unwrap();
        let values: Vec<_> = (0..ROWS).map(|i| format!("({i})")).collect();
        for chunk in values.chunks(1024) {
            db.execute_query(&format!(
                "INSERT INTO checkpoint_a (v) VALUES {}",
                chunk.join(",")
            ))
            .unwrap();
        }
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
            assert_eq!(
                db.execute_query("INSERT INTO checkpoint_b (v) VALUES (42)")
                    .unwrap()
                    .affected_rows,
                1
            );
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
            Err(e) => panic!("writer failed: {e}"),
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
        let child = run_self_test(
            "unrelated_insert_commits_and_recovers_during_primary_checkpoint",
            &[
                (CHILD, path.as_os_str()),
                ("REDDB_TEST_PAUSED_PRIMARY_MODE", std::ffi::OsStr::new(mode)),
            ],
        );
        assert_ne!(
            child.status.code(),
            Some(BLOCKED),
            "table B waited for paused checkpoint on A"
        );
        assert_eq!(
            child.status.code(),
            Some(ACKNOWLEDGED),
            "{}",
            String::from_utf8_lossy(&child.stderr)
        );
        let db = open(&path);
        assert_eq!(
            query_v(&db, "SELECT v FROM checkpoint_b"),
            vec![reddb_types::Value::Integer(42)]
        );
        let mut expected: Vec<i64> = (0..ROWS as i64).collect();
        if mode != "interrupted" {
            expected.insert(0, if mode == "changed" { -2 } else { -1 });
        }
        assert_eq!(
            query_v(&db, "SELECT v FROM checkpoint_a ORDER BY v LIMIT 20000"),
            expected
                .into_iter()
                .map(reddb_types::Value::Integer)
                .collect::<Vec<_>>(),
            "{mode}"
        );
        db.graceful_shutdown(false).expect("quiesce workers");
        drop(db);
        let scrub = crate::storage::compact::scrub_paged(&path).expect("offline verification");
        assert!(
            scrub.trees.findings.is_empty(),
            "{mode}: {:?}",
            scrub.trees.findings
        );
        assert!(
            scrub.assets_verified && scrub.unclassified_pages == 0,
            "{mode}: leaked pages"
        );
    }
}

#[test]
fn an_sql_insert_waits_for_a_paused_sparse_publication_and_recovery_drops_it() {
    sparse_catalog_recovery(
        "an_sql_insert_waits_for_a_paused_sparse_publication_and_recovery_drops_it",
        true,
        |db| {
            assert_eq!(
                db.execute_query("INSERT INTO sparse_b (v) VALUES (42)")
                    .unwrap()
                    .affected_rows,
                1
            );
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
            assert_eq!(
                db.execute_query(&format!("UPDATE sparse_a SET v = v + 100 WHERE v = {i}"))
                    .unwrap()
                    .affected_rows,
                1
            );
        }
        let (ready, paused) = mpsc::channel();
        let checkpoint = Arc::clone(&db);
        thread::spawn(move || {
            PAUSE_CATALOG.with_borrow_mut(|slot| *slot = Some(ready));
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
            Err(e) => panic!("writer failed: {e}"),
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sparse.rdb");
    {
        let db = open(&path);
        for sql in [
            "CREATE TABLE sparse_a (v INTEGER)",
            "CREATE TABLE sparse_b (v INTEGER)",
            "INSERT INTO sparse_a (v) VALUES (0),(1),(2),(3),(4),(5),(6),(7)",
        ] {
            db.execute_query(sql).unwrap();
        }
        db.checkpoint().unwrap();
    }
    let child = run_self_test(test_name, &[(CHILD, path.as_os_str())]);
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
    let written = query_v(&db, "SELECT v FROM sparse_b");
    if committed {
        assert_eq!(written.first(), Some(&reddb_types::Value::Integer(42)));
    } else {
        assert!(
            written.is_empty(),
            "{test_name}: an unreturned write recovered"
        );
    }
    assert_eq!(
        query_v(&db, "SELECT v FROM sparse_a ORDER BY v"),
        (100..108)
            .map(reddb_types::Value::Integer)
            .collect::<Vec<_>>()
    );
}
