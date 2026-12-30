use std::sync::Arc;
use std::time::{Duration, Instant};

use reddb_server::runtime::lock_manager::LockMode;
use reddb_server::runtime::locking::{LockerGuard, Resource};
use reddb_server::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use reddb_server::{RedDBRuntime, RuntimeQueryResult};

fn execute(runtime: &RedDBRuntime, connection: u64, query: &str) -> RuntimeQueryResult {
    set_current_connection_id(connection);
    let result = runtime.execute_query(query);
    clear_current_connection_id();
    result.expect("")
}

fn verify_waiting_statement_retains_history(delete: bool) {
    let runtime = Arc::new(RedDBRuntime::in_memory().expect(""));
    execute(&runtime, 1, "CREATE TABLE frame_rows (id TEXT, n INTEGER)");
    execute(&runtime, 1, "CREATE TABLE frame_gate (id TEXT)");
    execute(
        &runtime,
        1,
        "INSERT INTO frame_rows (id, n) VALUES ('row', 1)",
    );
    execute(&runtime, 1, "INSERT INTO frame_gate (id) VALUES ('row')");
    execute(&runtime, 2, "BEGIN");

    let locks = runtime.lock_manager();
    let mut gate = LockerGuard::new(locks.clone());
    gate.acquire(
        Resource::Collection("frame_gate".to_string()),
        LockMode::Exclusive,
    )
    .expect("");
    let reader_runtime = runtime.clone();
    let reader = std::thread::spawn(move || {
        execute(
        &reader_runtime, 3,
        "SELECT frame_rows.id AS id, frame_rows.n AS n FROM frame_rows JOIN frame_gate ON frame_rows.id = frame_gate.id",
    )
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    while locks.stats().waiting == 0 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    let waited = locks.stats().waiting > 0;
    if waited {
        execute(
            &runtime,
            2,
            if delete {
                "DELETE FROM frame_rows WHERE id = 'row'"
            } else {
                "UPDATE frame_rows SET n = 2 WHERE id = 'row'"
            },
        );
        execute(&runtime, 2, "COMMIT");
        execute(&runtime, 1, "VACUUM frame_rows");
    }
    drop(gate);
    let result = reader.join().expect("");
    assert!(waited);
    assert_eq!(result.result.records.len(), 1);
    assert_eq!(
        result.result.records[0].get("n").expect("").to_string(),
        "1"
    );
    execute(&runtime, 1, "VACUUM frame_rows");
    let physical = runtime
        .db()
        .store()
        .get_collection("frame_rows")
        .expect("")
        .query_all(|_| true)
        .len();
    assert_eq!(physical, usize::from(!delete));
}

#[test]
fn waiting_autocommit_query_retains_updated_version() {
    verify_waiting_statement_retains_history(false);
}

#[test]
fn waiting_autocommit_query_retains_deleted_version() {
    verify_waiting_statement_retains_history(true);
}
