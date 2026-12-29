use crate::runtime_ext::RuntimeTestExt;
use reddb::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use reddb::{RedDBOptions, RedDBRuntime};

struct Connection;
impl Connection {
    fn use_id(id: u64) -> Self {
        set_current_connection_id(id);
        Self
    }
}
impl Drop for Connection {
    fn drop(&mut self) {
        clear_current_connection_id();
    }
}

fn schema(runtime: &RedDBRuntime) {
    runtime.exec("CREATE TABLE records (id INT PRIMARY KEY, email TEXT UNIQUE, payload TEXT)");
}
fn insert(runtime: &RedDBRuntime, id: i64) -> reddb::RedDBResult<reddb::RuntimeQueryResult> {
    runtime.execute_query(&format!(
        "INSERT INTO records (id,email,payload) VALUES ({id},'email-{id}','value')"
    ))
}

#[test]
fn mvcc_releases_committed_update_and_delete_keys() {
    let _connection = Connection::use_id(227801);
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    schema(&runtime);
    insert(&runtime, 1).expect("initial row");
    runtime.exec("UPDATE records SET id=2,email='email-2' WHERE id=1");
    insert(&runtime, 1).expect("old primary and unique keys released");
    assert!(insert(&runtime, 2).is_err());
    assert!(runtime
        .execute_query("INSERT INTO records (id,email) VALUES (3,'email-2')")
        .is_err());
    runtime.exec("DELETE FROM records WHERE id=2");
    insert(&runtime, 2).expect("deleted keys released");
    assert_eq!(
        runtime.exec("SELECT * FROM records").result.records.len(),
        2
    );
}

#[test]
fn mvcc_releases_aborted_and_own_superseded_keys() {
    let _connection = Connection::use_id(227802);
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    schema(&runtime);
    runtime.exec("BEGIN");
    insert(&runtime, 1).expect("pending insert");
    runtime.exec("ROLLBACK");
    insert(&runtime, 1).expect("aborted insert releases key");
    runtime.exec("BEGIN");
    runtime.exec("UPDATE records SET id=2,email='email-2' WHERE id=1");
    insert(&runtime, 1).expect("own superseded key reusable");
    runtime.exec("ROLLBACK");
    assert!(insert(&runtime, 1).is_err(), "old key restored");
    insert(&runtime, 2).expect("aborted replacement releases key");
}

#[test]
fn mvcc_savepoint_key_release_preserves_parent_writes() {
    let _connection = Connection::use_id(227803);
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    schema(&runtime);
    runtime.exec("BEGIN");
    insert(&runtime, 1).expect("parent insert");
    runtime.exec("SAVEPOINT s");
    runtime.exec("UPDATE records SET id=2,email='email-2' WHERE id=1");
    insert(&runtime, 1).expect("own parent key released by child");
    runtime.exec("ROLLBACK TO SAVEPOINT s");
    assert!(insert(&runtime, 1).is_err());
    runtime.exec("SAVEPOINT released");
    insert(&runtime, 2).expect("child key released");
    runtime.exec("RELEASE SAVEPOINT released");
    runtime.exec("COMMIT");
    assert!(insert(&runtime, 1).is_err());
    assert!(insert(&runtime, 2).is_err());
}

#[test]
fn mvcc_key_conflicts_include_invisible_writers_and_future_commits() {
    let _connection = Connection::use_id(227804);
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    schema(&runtime);
    runtime.exec("BEGIN");
    insert(&runtime, 1).expect("writer reserves key");
    set_current_connection_id(227805);
    runtime.exec("BEGIN");
    assert!(runtime
        .exec("SELECT * FROM records")
        .result
        .records
        .is_empty());
    assert!(
        insert(&runtime, 1).is_err(),
        "active invisible writer conflicts"
    );
    set_current_connection_id(227804);
    runtime.exec("ROLLBACK");
    insert(&runtime, 2).expect("commit newer than reader snapshot");
    set_current_connection_id(227805);
    assert!(
        insert(&runtime, 2).is_err(),
        "new committed key conflicts despite old snapshot"
    );
    insert(&runtime, 1).expect("aborted writer no longer conflicts");
    runtime.exec("COMMIT");
    set_current_connection_id(227804);
    runtime.exec("BEGIN");
    runtime.exec("DELETE FROM records WHERE id=1");
    set_current_connection_id(227805);
    assert!(
        insert(&runtime, 1).is_err(),
        "another writer's pending deletion does not release key"
    );
    set_current_connection_id(227804);
    runtime.exec("COMMIT");
    set_current_connection_id(227805);
    insert(&runtime, 1).expect("committed deletion releases key");
}

#[test]
fn mvcc_concurrent_key_admission_has_one_winner() {
    let _connection = Connection::use_id(227806);
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    schema(&runtime);
    for key in 1..=32 {
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
        let outcomes: Vec<bool> = std::thread::scope(|scope| {
            let workers: Vec<_> = (0..2)
                .map(|worker| {
                    let runtime = &runtime;
                    let barrier = barrier.clone();
                    scope.spawn(move || {
                        let _connection = Connection::use_id(227807 + worker);
                        barrier.wait();
                        insert(runtime, key).is_ok()
                    })
                })
                .collect();
            workers
                .into_iter()
                .map(|worker| worker.join().expect("writer thread"))
                .collect()
        });
        assert_eq!(
            outcomes.iter().filter(|success| **success).count(),
            1,
            "one admitted writer for key {key}"
        );
    }
    assert_eq!(
        runtime.exec("SELECT * FROM records").result.records.len(),
        32
    );
}

#[test]
fn mvcc_reused_keys_survive_reopen() {
    let _connection = Connection::use_id(227810);
    let directory = tempfile::tempdir().expect("temp directory");
    let path = directory.path().join("keys.rdb");
    {
        let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("runtime");
        schema(&runtime);
        insert(&runtime, 1).expect("first");
        runtime.exec("UPDATE records SET id=2,email='email-2' WHERE id=1");
        insert(&runtime, 1).expect("reuse");
        runtime.exec("BEGIN");
        insert(&runtime, 3).expect("pending");
        runtime.exec("ROLLBACK");
        runtime.exec("BEGIN");
        runtime.exec("UPDATE records SET id=4,email='email-4' WHERE id=1");
        runtime.exec("DELETE FROM records WHERE id=2");
        runtime.exec("ROLLBACK");
        runtime
            .db()
            .flush()
            .expect("flush excludes aborted versions");
    }
    let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("reopen");
    assert!(insert(&runtime, 1).is_err());
    assert!(insert(&runtime, 2).is_err());
    insert(&runtime, 3).expect("aborted key free after reopen");
    insert(&runtime, 4).expect("aborted replacement key free after reopen");
    assert_eq!(
        runtime.exec("SELECT * FROM records").result.records.len(),
        4
    );
}

#[test]
fn mvcc_concurrent_unique_update_and_insert_have_one_winner() {
    let _connection = Connection::use_id(227811);
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    schema(&runtime);
    for key in 1..=32 {
        insert(&runtime, key).expect("initial row");
        let barrier = std::sync::Barrier::new(2);
        let successes = std::thread::scope(|scope| {
            let update = scope.spawn(|| {
                let _connection = Connection::use_id(227812);
                barrier.wait();
                runtime
                    .execute_query(&format!(
                        "UPDATE records SET email='shared-{key}' WHERE id={key}"
                    ))
                    .is_ok()
            });
            let insert = scope.spawn(|| {
                let _connection = Connection::use_id(227813);
                barrier.wait();
                runtime
                    .execute_query(&format!(
                        "INSERT INTO records (id,email) VALUES ({},'shared-{key}')",
                        key + 100
                    ))
                    .is_ok()
            });
            usize::from(update.join().expect("update writer"))
                + usize::from(insert.join().expect("insert writer"))
        });
        assert_eq!(successes, 1, "one writer owns unique email for key {key}");
        assert_eq!(
            runtime
                .exec(&format!("SELECT * FROM records WHERE email='shared-{key}'"))
                .result
                .records
                .len(),
            1
        );
    }
}

#[test]
fn mvcc_on_conflict_reuses_history_and_rejects_active_writer() {
    let _connection = Connection::use_id(227814);
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    schema(&runtime);
    insert(&runtime, 1).expect("initial row");
    runtime.exec("UPDATE records SET id=2,email='email-2' WHERE id=1");
    let query = "INSERT INTO records (id,email) VALUES (1,'email-1') ON CONFLICT (id) DO NOTHING";
    assert_eq!(runtime.exec(query).affected_rows, 1);
    assert_eq!(runtime.exec(query).affected_rows, 0);
    runtime.exec("BEGIN");
    insert(&runtime, 3).expect("pending key");
    runtime.exec("SAVEPOINT nested");
    runtime.exec("INSERT INTO records (id,email) VALUES (3,'email-3') ON CONFLICT (id) DO UPDATE SET payload='own update'");
    set_current_connection_id(227815);
    let pending = "INSERT INTO records (id,email) VALUES (3,'email-3') ON CONFLICT (id) DO UPDATE SET payload='replacement'";
    assert!(
        runtime.execute_query(pending).is_err(),
        "cannot update invisible writer"
    );
    set_current_connection_id(227814);
    runtime.exec("ROLLBACK");
    set_current_connection_id(227815);
    assert_eq!(runtime.exec(pending).affected_rows, 1);
    assert_eq!(
        runtime.exec("SELECT * FROM records").result.records.len(),
        3
    );
}

#[test]
fn mvcc_typed_single_and_batch_share_unique_admission() {
    use reddb::application::{CreateRowInput, CreateRowsBatchInput, RuntimeEntityPort};
    use reddb_types::Value;
    let _connection = Connection::use_id(227816);
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    schema(&runtime);
    for key in 1..=32 {
        let barrier = std::sync::Barrier::new(2);
        let outcomes = std::thread::scope(|scope| {
            let workers: Vec<_> = (0..2)
                .map(|worker| {
                    let barrier = &barrier;
                    let runtime = &runtime;
                    scope.spawn(move || {
                        let _connection = Connection::use_id(227817 + worker);
                        let row = CreateRowInput {
                            collection: "records".into(),
                            fields: vec![
                                ("id".into(), Value::Integer(key + worker as i64 * 100)),
                                ("email".into(), Value::text(format!("shared-{key}"))),
                            ],
                            ..Default::default()
                        };
                        barrier.wait();
                        if worker == 0 {
                            runtime.create_row(row).is_ok()
                        } else {
                            runtime
                                .create_rows_batch(CreateRowsBatchInput {
                                    collection: "records".into(),
                                    rows: vec![row],
                                    suppress_events: false,
                                })
                                .is_ok()
                        }
                    })
                })
                .collect();
            workers
                .into_iter()
                .map(|worker| worker.join().expect("typed writer"))
                .collect::<Vec<_>>()
        });
        assert_eq!(outcomes.iter().filter(|success| **success).count(), 1);
    }
    assert_eq!(
        runtime.exec("SELECT * FROM records").result.records.len(),
        32
    );
}
