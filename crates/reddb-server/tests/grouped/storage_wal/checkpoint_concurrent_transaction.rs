use crate::runtime_ext;
use runtime_ext::RuntimeTestExt;
use std::path::Path;
use std::process::{Child, Command};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use reddb_server::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use reddb_server::{RedDBOptions, RedDBRuntime, StorageDeployPreset};

const CHILD_PATH: &str = "REDDB_TEST_CONCURRENT_CHECKPOINT_PATH";

fn open(path: &Path) -> RedDBRuntime {
    RedDBRuntime::with_options(
        RedDBOptions::persistent(path).with_memory_budget(2 * 1024 * 1024 * 1024),
    )
    .expect("")
}

fn sql(runtime: &RedDBRuntime, query: &str) {
    runtime.exec(query);
}

fn checkpoint_child(path: &Path, explicit: bool, insert_batch: bool) {
    let runtime = RedDBRuntime::with_options(
        RedDBOptions::persistent(path)
            .with_storage_profile(StorageDeployPreset::Serverless.selection())
            .expect(""),
    )
    .expect("");
    runtime.checkpoint().expect("");
    drop(runtime);
    let runtime = Arc::new(open(path));
    sql(
        &runtime,
        "SET CONFIG runtime.mvcc.autovacuum.enabled = false",
    );
    let payload = "x".repeat(131072);
    for table in 0..8 {
        sql(
            &runtime,
            &format!("CREATE TABLE pad_{table} (id INTEGER,n INTEGER,payload TEXT)"),
        );
        for id in 0..16 {
            sql(
                &runtime,
                &format!("INSERT INTO pad_{table} (id,n,payload) VALUES ({id},0,'{payload}')"),
            );
        }
    }
    for table in 0..16 {
        sql(
            &runtime,
            &format!("CREATE TABLE target_{table} (id INTEGER,n INTEGER)"),
        );
        sql(
            &runtime,
            &format!("INSERT INTO target_{table} (id,n) VALUES (1,0)"),
        );
    }
    runtime.checkpoint().expect("");
    for table in 0..8 {
        sql(&runtime, &format!("UPDATE pad_{table} SET n=1"));
        let store = runtime.db().store();
        let manager = store.get_collection(&format!("pad_{table}")).expect("");
        let mut entity = manager.query_all(|_| true).into_iter().next().expect("");
        entity.updated_at += 1;
        manager.update(entity).expect("");
    }
    let pager = Arc::clone(runtime.db().store().pager().expect(""));
    let pages = pager.page_count().expect("");
    let free = pager.free_page_count().expect("");
    let finished = Arc::new(AtomicBool::new(false));
    let checkpoint = {
        let runtime = Arc::clone(&runtime);
        let finished = Arc::clone(&finished);
        thread::spawn(move || {
            runtime.checkpoint().expect("");
            finished.store(true, Ordering::SeqCst);
        })
    };
    let deadline = Instant::now() + Duration::from_secs(30);
    while pager.page_count().expect("") <= pages && pager.free_page_count().expect("") == free {
        assert!(!finished.load(Ordering::SeqCst));
        assert!(Instant::now() < deadline);
        thread::yield_now();
    }
    set_current_connection_id(42);
    if explicit {
        sql(&runtime, "BEGIN");
    }
    for table in 0..16 {
        sql(
            &runtime,
            &if insert_batch {
                format!("INSERT INTO target_{table} (id,n) VALUES (2,9),(3,10)")
            } else {
                format!("UPDATE target_{table} SET n=9 WHERE id=1")
            },
        );
    }
    clear_current_connection_id();
    checkpoint.join().expect("");
    std::fs::write(path.with_extension("ready"), b"ready").expect("");
    loop {
        thread::sleep(Duration::from_secs(1));
    }
}

struct CrashChild(Child);
impl Drop for CrashChild {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn crash_case(name: &str, explicit: bool, insert_batch: bool) {
    if let Some(path) = std::env::var_os(CHILD_PATH) {
        checkpoint_child(Path::new(&path), explicit, insert_batch);
        unreachable!();
    }
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("data.rdb");
    let mut child = CrashChild(
        Command::new(std::env::current_exe().expect(""))
            .args([
                "--exact",
                &format!("checkpoint_concurrent_transaction::{name}"),
                "--nocapture",
            ])
            .env(CHILD_PATH, &path)
            .spawn()
            .expect(""),
    );
    let deadline = Instant::now() + Duration::from_secs(60);
    while !path.with_extension("ready").exists() {
        assert!(child.0.try_wait().expect("").is_none());
        assert!(Instant::now() < deadline);
        thread::sleep(Duration::from_millis(10));
    }
    child.0.kill().expect("");
    assert!(!child.0.wait().expect("").success());
    let restored = open(&path);
    let expected = if explicit { "0" } else { "9" };
    for table in 0..16 {
        if insert_batch {
            let result = restored.exec(&format!("SELECT id,n FROM target_{table} ORDER BY id"));
            let expected = if explicit {
                vec![(1, 0)]
            } else {
                vec![(1, 0), (2, 9), (3, 10)]
            };
            assert_eq!(result.result.records.len(), expected.len());
            for (row, (id, n)) in result.result.records.iter().zip(expected) {
                assert_eq!(row.get("id").expect("").to_string(), id.to_string());
                assert_eq!(row.get("n").expect("").to_string(), n.to_string());
            }
            continue;
        }
        let result = restored.exec(&format!("SELECT n FROM target_{table} WHERE id=1"));
        assert_eq!(result.result.records.len(), 1);
        assert_eq!(
            result.result.records[0].get("n").expect("").to_string(),
            expected
        );
    }
}

#[test]
fn transactions_started_during_checkpoint_do_not_become_committed_after_crash() {
    crash_case(
        "transactions_started_during_checkpoint_do_not_become_committed_after_crash",
        true,
        false,
    );
}

#[test]
fn autocommit_updates_started_during_checkpoint_survive_crash() {
    crash_case(
        "autocommit_updates_started_during_checkpoint_survive_crash",
        false,
        false,
    );
}

#[test]
fn unfinished_bulk_inserts_started_during_checkpoint_do_not_survive_crash() {
    crash_case(
        "unfinished_bulk_inserts_started_during_checkpoint_do_not_survive_crash",
        true,
        true,
    );
}

#[test]
fn autocommit_bulk_inserts_started_during_checkpoint_survive_crash() {
    crash_case(
        "autocommit_bulk_inserts_started_during_checkpoint_survive_crash",
        false,
        true,
    );
}
