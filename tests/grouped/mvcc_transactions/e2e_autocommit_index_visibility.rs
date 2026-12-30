use crate::runtime_ext::RuntimeTestExt;
use reddb::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use reddb::RedDBRuntime;
use std::sync::{Arc, Barrier};

#[test]
fn indexed_reads_keep_row_visible_during_autocommit_updates() {
    let runtime = Arc::new(RedDBRuntime::in_memory().expect("runtime"));
    runtime.exec(
        "CREATE TABLE concurrent_snapshot_read (id TEXT PRIMARY KEY, revision BIGINT NOT NULL)",
    );
    runtime.exec("INSERT INTO concurrent_snapshot_read (id, revision) VALUES ('routing', 0)");
    let start = Arc::new(Barrier::new(4));
    let mut workers = Vec::new();
    for worker in 0..4 {
        let runtime = Arc::clone(&runtime);
        let start = Arc::clone(&start);
        workers.push(std::thread::spawn(move || {
            set_current_connection_id(90000 + worker);
            start.wait();
            for _ in 0..120 {
                if worker < 2 {
                    let result = runtime.exec("SELECT revision FROM concurrent_snapshot_read WHERE id = 'routing'");
                    assert_eq!(result.result.records.len(), 1, "a committed row became invisible");
                } else {
                    runtime.exec("UPDATE concurrent_snapshot_read SET revision = revision + 1 WHERE id = 'routing'");
                }
            }
            clear_current_connection_id();
        }));
    }
    for worker in workers {
        worker.join().expect("worker");
    }
    let final_read =
        runtime.exec("SELECT revision FROM concurrent_snapshot_read WHERE id = 'routing'");
    assert_eq!(final_read.result.records.len(), 1);
}
