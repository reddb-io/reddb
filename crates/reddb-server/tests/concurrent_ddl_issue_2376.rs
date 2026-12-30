#[path = "support/runtime_ext.rs"]
mod runtime_ext;
use runtime_ext::RuntimeTestExt;
use std::path::Path;
use std::sync::{Arc, Barrier};

use reddb_server::storage::{DeployProfile, StoragePackaging, StorageProfileSelection};
use reddb_server::{RedDBOptions, RedDBRuntime};

const TABLE_COUNT: usize = 35;
const ALTER_COUNT: usize = 17;
const WORKER_COUNT: usize = 4;
const ROUND_DEADLINE: std::time::Duration = std::time::Duration::from_secs(300);

fn open_paged(path: &Path) -> RedDBRuntime {
    let profile = StorageProfileSelection {
        deploy_profile: DeployProfile::Embedded,
        packaging: StoragePackaging::OperationalDirectory,
        replica_count: 0,
        managed_backup: false,
        wal_retention: false,
    };
    let options = RedDBOptions::persistent(path)
        .with_storage_profile(profile)
        .expect("");
    RedDBRuntime::with_options(options).expect("")
}

fn migration() -> Vec<String> {
    let mut statements = Vec::new();
    for i in 0..TABLE_COUNT {
        statements.push(format!(
            "CREATE TABLE IF NOT EXISTS t{i} (id TEXT, a TEXT, b TEXT, c TEXT)"
        ));
    }
    for i in 0..ALTER_COUNT {
        statements.push(format!("ALTER TABLE t{i} ADD COLUMN d TEXT"));
    }
    for i in 0..TABLE_COUNT {
        statements.push(format!(
            "CREATE UNIQUE INDEX IF NOT EXISTS t{i}_id ON t{i} (id)"
        ));
    }
    for i in 0..TABLE_COUNT {
        statements.push(format!("CREATE INDEX IF NOT EXISTS t{i}_a ON t{i} (a)"));
    }
    statements
}

fn replay_concurrently(runtime: &RedDBRuntime) -> Vec<String> {
    let statements = Arc::new(migration());
    let barrier = Arc::new(Barrier::new(WORKER_COUNT));
    let workers: Vec<_> = (0..WORKER_COUNT)
        .map(|_| {
            let runtime = runtime.clone();
            let statements = Arc::clone(&statements);
            let barrier = Arc::clone(&barrier);
            std::thread::spawn(move || {
                barrier.wait();
                let mut errors = Vec::new();
                for statement in statements.iter() {
                    if let Err(err) = runtime.execute_query(statement) {
                        let message = err.to_string();
                        let duplicate_column = statement.starts_with("ALTER TABLE")
                            && message.contains("already exists");
                        if !duplicate_column {
                            errors.push(format!("{statement}: {message}"));
                        }
                    }
                }
                errors
            })
        })
        .collect();
    workers
        .into_iter()
        .flat_map(|worker| worker.join().expect(""))
        .collect()
}

fn assert_ddl_and_reads_work(runtime: &RedDBRuntime, new_column: &str, label: &str) {
    for statement in [
        "CREATE TABLE IF NOT EXISTS after_race (id TEXT)".to_string(),
        format!("ALTER TABLE t20 ADD COLUMN {new_column} TEXT"),
        "CREATE INDEX IF NOT EXISTS after_race_id ON after_race (id)".to_string(),
        "DROP TABLE IF EXISTS after_race".to_string(),
        "SELECT * FROM t0".to_string(),
    ] {
        runtime
            .execute_query(&statement)
            .unwrap_or_else(|err| panic!("{label} {statement} {err}"));
    }
}

fn insert_one_row_per_table(runtime: &RedDBRuntime, label: &str) {
    for i in 0..TABLE_COUNT {
        runtime
            .execute_query(&format!(
                "INSERT INTO t{i} (id, a, b, c) VALUES ('row{i}', 'a', 'b', 'c')"
            ))
            .unwrap_or_else(|err| panic!("{label} {i} {err}"));
    }
}

fn assert_rows_intact(runtime: &RedDBRuntime, label: &str) {
    for i in 0..TABLE_COUNT {
        let rows = runtime
            .execute_query(&format!("SELECT id FROM t{i} WHERE id = 'row{i}'"))
            .unwrap_or_else(|err| panic!("{label} {i} {err}"));
        assert_eq!(rows.result.records.len(), 1);
    }
}

fn replay_round(round: u32) {
    let dir = tempfile::tempdir().expect("");
    let db_path = dir.path().join("data.rdb");
    {
        let runtime = open_paged(&db_path);
        assert_eq!(
            runtime.lock_manager().config().default_timeout,
            ROUND_DEADLINE
        );
        let errors = replay_concurrently(&runtime);
        assert!(errors.is_empty());
        assert_ddl_and_reads_work(&runtime, "e", &format!("round {round} after race"));
        insert_one_row_per_table(&runtime, &format!("round {round} after race"));
        runtime.checkpoint().expect("");
    }
    let runtime = open_paged(&db_path);
    assert_rows_intact(&runtime, &format!("round {round} after reopen"));
    assert_ddl_and_reads_work(&runtime, "f", &format!("round {round} after reopen"));
}

#[test]
fn concurrent_migration_replay_keeps_system_trees_and_ddl_healthy() {
    const KEY: &str = "REDDB_CONCURRENCY_LOCKING_DEADLOCK_TIMEOUT_MS";
    let budget = ROUND_DEADLINE.as_millis().to_string();
    if std::env::var(KEY).as_ref() != Ok(&budget) {
        let output = std::process::Command::new(std::env::current_exe().expect(""))
            .args(["--exact", std::thread::current().name().expect("")])
            .env(KEY, budget)
            .output()
            .expect("");
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(output.status.success() && stdout.contains("1 passed"));
        return;
    }
    for round in 0..2 {
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            replay_round(round);
            let _ = done_tx.send(());
        });
        match done_rx.recv_timeout(ROUND_DEADLINE) {
            Ok(()) => worker.join().expect(""),
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                if let Err(panic) = worker.join() {
                    std::panic::resume_unwind(panic);
                }
            }
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                panic!("{round} {ROUND_DEADLINE:?}")
            }
        }
    }
}

#[test]
fn rejected_migration_keeps_existing_rows_and_subsequent_ddl_healthy() {
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("data.rdb");
    {
        let runtime = open_paged(&path);
        runtime.exec("CREATE TABLE accounts (id TEXT, balance INT)");
        runtime.exec("INSERT INTO accounts (id, balance) VALUES ('kept', 42)");
        for statement in [
            "ALTER TABLE missing_accounts ADD COLUMN balance TEXT",
            "CREATE TABLE accounts (id TEXT)",
        ] {
            assert!(runtime.execute_query(statement).is_err());
            let result = runtime.exec("SELECT balance FROM accounts WHERE id = 'kept'");
            assert_eq!(result.result.records.len(), 1);
        }
        runtime.exec("ALTER TABLE accounts ADD COLUMN label TEXT");
        runtime.exec("INSERT INTO accounts (id, balance) VALUES ('after', 7)");
        runtime.checkpoint().expect("");
    }
    let runtime = open_paged(&path);
    let result = runtime.exec("SELECT * FROM accounts");
    assert_eq!(result.result.records.len(), 2);
    runtime.exec("CREATE INDEX accounts_id ON accounts (id)");
}

#[test]
fn migration_lock_timeout_rejects_the_statement_without_creating_its_table() {
    use reddb_server::runtime::lock_manager::LockMode;
    use reddb_server::runtime::locking::{LockerGuard, Resource};

    let directory = tempfile::tempdir().expect("");
    let runtime = open_paged(&directory.path().join("data.rdb"));
    let mut blocker = LockerGuard::new(runtime.lock_manager());
    blocker
        .acquire(Resource::Collection("blocked".into()), LockMode::Exclusive)
        .expect("");
    let error = runtime.exec_err("CREATE TABLE blocked (id TEXT)");
    assert!(error.to_string().contains("retry the statement"));
    runtime.exec("CREATE TABLE unrelated (id TEXT)");
    drop(blocker);
    runtime.exec("CREATE TABLE blocked (id TEXT)");
    runtime.exec("INSERT INTO blocked (id) VALUES ('after')");
    runtime.checkpoint().expect("");
}

#[test]
fn create_if_not_exists_does_not_block_on_active_dml() {
    use reddb_server::runtime::lock_manager::LockMode;
    use reddb_server::runtime::locking::{LockerGuard, Resource};
    use std::sync::mpsc;
    use std::time::Duration;

    let directory = tempfile::tempdir().expect("");
    let runtime = open_paged(&directory.path().join("data.rdb"));
    runtime.exec("CREATE TABLE busy_table (id TEXT, payload TEXT)");
    runtime.exec("CREATE UNIQUE INDEX busy_table_id ON busy_table (id)");
    runtime.exec("CREATE INDEX busy_table_payload ON busy_table (payload)");

    let (ready_tx, ready_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let blocker_rt = runtime.clone();
    let blocker = std::thread::spawn(move || {
        let _fast_dml = blocker_rt
            .lock_manager()
            .try_acquire_fast_intent(2)
            .expect("");
        let mut collection_dml = LockerGuard::new(blocker_rt.lock_manager());
        collection_dml
            .acquire(
                Resource::Collection("busy_table".into()),
                LockMode::IntentExclusive,
            )
            .expect("");
        ready_tx.send(()).expect("");
        let _ = release_rx.recv_timeout(Duration::from_secs(30));
    });
    ready_rx.recv_timeout(Duration::from_secs(5)).expect("");
    for sql in [
        "CREATE TABLE IF NOT EXISTS busy_table (id TEXT, payload TEXT)",
        "CREATE UNIQUE INDEX IF NOT EXISTS busy_table_id ON busy_table (id)",
        "CREATE INDEX IF NOT EXISTS busy_table_payload ON busy_table (payload)",
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS busy_table_payload ON busy_table (payload)",
    ] {
        let res = runtime.exec(sql);
        assert!(res
            .result
            .records
            .first()
            .and_then(|r| r.get("message"))
            .is_some_and(|m| m.to_string().contains("already exists")));
    }
    assert!(runtime
        .execute_query("CREATE TABLE IF NOT EXISTS busy_table (id NOT_A_REAL_TYPE)")
        .is_err());
    assert!(runtime
        .execute_query("CREATE TABLE IF NOT EXISTS busy_table (rid TEXT)")
        .is_err());
    runtime.write_gate().set_read_only(true);
    assert!(runtime
        .execute_query("CREATE TABLE IF NOT EXISTS busy_table (id TEXT)")
        .is_err());
    assert!(runtime
        .execute_query("CREATE INDEX IF NOT EXISTS busy_table_payload ON busy_table (payload)")
        .is_err());
    runtime.write_gate().set_read_only(false);

    let _ = release_tx.send(());
    blocker.join().expect("");
}

#[test]
fn create_if_not_exists_waits_for_concurrent_catalog_ddl() {
    use reddb_server::runtime::lock_manager::LockMode;
    use reddb_server::runtime::locking::{LockerGuard, Resource};
    use std::sync::mpsc;
    use std::time::Duration;

    let directory = tempfile::tempdir().expect("");
    let runtime = open_paged(&directory.path().join("data.rdb"));
    runtime.exec("CREATE TABLE catalog_wait (id TEXT)");

    let mut catalog_guard = LockerGuard::new(runtime.lock_manager());
    catalog_guard
        .acquire(Resource::Catalog, LockMode::Exclusive)
        .expect("");

    let (done_tx, done_rx) = mpsc::channel();
    let worker_rt = runtime.clone();
    let worker = std::thread::spawn(move || {
        let res = worker_rt.execute_query("CREATE TABLE IF NOT EXISTS catalog_wait (id TEXT)");
        let _ = done_tx.send(res.map(|_| ()));
    });

    assert!(done_rx.recv_timeout(Duration::from_millis(150)).is_err());

    drop(catalog_guard);
    done_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("")
        .expect("");
    worker.join().expect("");
}

#[test]
fn interleaved_key_ranges_survive_split_delete_and_reinsert() {
    use reddb_server::storage::engine::{BTree, Pager};
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("tree.rdb");
    let pager = Arc::new(Pager::open_default(&path).expect(""));
    let tree = BTree::new(pager);
    let value = vec![7u8; 96];
    let mut next = [0u32; 4];
    let mut state = 1u64;
    for step in 0..8_000 {
        state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
        let writer = usize::try_from((state >> 33) % 4).expect("");
        let key_number = next[writer] * 4 + u32::try_from(writer).expect("");
        next[writer] += 1;
        let key = key_number.to_be_bytes();
        tree.insert(&key, &value).expect("");
        assert_eq!(tree.get(&key).expect(""), Some(value.clone()));
        if next[writer] % 4 == 1 {
            assert!(tree.delete(&key).expect(""));
            tree.upsert(&key, &value).expect("");
        }
    }
    for (writer, count) in next.into_iter().enumerate() {
        for index in 0..count {
            let key = (index * 4 + u32::try_from(writer).expect("")).to_be_bytes();
            assert_eq!(tree.get(&key).expect(""), Some(value.clone()));
        }
    }
}

#[test]
fn cyclic_leaf_chain_returns_corruption_instead_of_growing_a_scan_forever() {
    use reddb_server::storage::engine::page::HEADER_SIZE;
    use reddb_server::storage::engine::{BTree, PageType, Pager};

    let directory = tempfile::tempdir().expect("");
    let pager = Arc::new(Pager::open_default(directory.path().join("tree.rdb")).expect(""));
    let tree = BTree::new(Arc::clone(&pager));
    for key in 0u32..2_000 {
        tree.insert(&key.to_be_bytes(), &[7; 96]).expect("");
    }
    let mut first = 0;
    let mut last = 0;
    for id in 1..pager.page_count().expect("") {
        let page = pager.read_page(id).expect("");
        if page.page_type().expect("") != PageType::BTreeLeaf {
            continue;
        }
        let links = &page.as_bytes()[HEADER_SIZE..HEADER_SIZE + 8];
        if links[..4] == [0; 4] {
            first = id;
        }
        if links[4..] == [0; 4] {
            last = id;
        }
    }
    assert_ne!(first, 0);
    assert_ne!(last, first);
    let mut tail = pager.read_page(last).expect("");
    tail.as_bytes_mut()[HEADER_SIZE + 4..HEADER_SIZE + 8].copy_from_slice(&first.to_le_bytes());
    pager.write_page(last, tail).expect("");
    let mut cursor = tree.cursor_first().expect("");
    for _ in 0..=2_000 {
        match cursor.next() {
            Err(error) => {
                assert!(error.to_string().contains("leaf"));
                return;
            }
            Ok(Some(_)) => {}
            Ok(None) => panic!(),
        }
    }
    panic!();
}
