//! Two writers store the same key, and a checkpoint moves the rows of the
//! first one out of memory. The key must still be there only once.
use reddb_server::runtime::mvcc::set_current_connection_id;
use reddb_server::{RedDBOptions, RedDBRuntime};

const FIRST: u64 = 1;
const SECOND: u64 = 2;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Save {
    Never,
    /// After the other writer has finished, before this one stores the key.
    Before,
    /// After this one has stored the key, before its `COMMIT`.
    After,
}

fn on(runtime: &RedDBRuntime, client: u64, sql: &str) -> Result<usize, String> {
    set_current_connection_id(client);
    runtime
        .execute_query(sql)
        .map(|answer| answer.result.records.len())
        .map_err(|error| error.to_string())
}

fn on_disk(directory: &tempfile::TempDir) -> RedDBRuntime {
    let options = RedDBOptions::persistent(directory.path().join("data.rdb"))
        .with_memory_budget(64 * 1024 * 1024)
        .with_bounded_disk_residency(true);
    RedDBRuntime::with_options(options).expect("runtime")
}

/// `write` in a transaction of the second client that began before the first
/// client did the same. The answers of the second write and of its `COMMIT`.
fn both(
    runtime: &RedDBRuntime,
    write: impl Fn(&str) -> String,
    look: &str,
    transaction: bool,
    save: Save,
) -> [Result<usize, String>; 2] {
    let save_now = |moment| {
        if save == moment {
            runtime.checkpoint().expect("checkpoint");
        }
    };
    on(runtime, SECOND, "BEGIN").expect("BEGIN");
    on(runtime, SECOND, look).expect(look);
    if transaction {
        on(runtime, FIRST, "BEGIN").expect("BEGIN");
    }
    on(runtime, FIRST, &write("first")).expect("first write");
    if transaction {
        on(runtime, FIRST, "COMMIT").expect("COMMIT");
    }
    save_now(Save::Before);
    let written = on(runtime, SECOND, &write("second"));
    save_now(Save::After);
    let committed = on(
        runtime,
        SECOND,
        if written.is_ok() {
            "COMMIT"
        } else {
            "ROLLBACK"
        },
    );
    [written, committed]
}

#[test]
fn a_message_with_a_key_is_stored_once() {
    let mut wrong = Vec::new();
    for transaction in [false, true] {
        for save in [Save::Never, Save::Before, Save::After] {
            let directory = tempfile::tempdir().expect("directory");
            let runtime = on_disk(&directory);
            on(&runtime, FIRST, "CREATE QUEUE jobs DEDUP_WINDOW 3600 s").expect("queue");
            let answers = both(
                &runtime,
                |text| format!("QUEUE PUSH jobs '{text}' DEDUP 'k'"),
                "QUEUE PEEK jobs 10",
                transaction,
                save,
            );
            let messages = on(&runtime, FIRST, "QUEUE PEEK jobs 10").expect("messages");
            let case = format!(
                "first in a transaction: {transaction}, checkpoint: {save:?}, \
                 {messages} messages, second push and COMMIT: {answers:?}"
            );
            println!("RESULT {case}");
            if messages != 1 {
                wrong.push(case);
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn a_message_with_a_key_of_a_finished_push_is_stored_once() {
    for save in [false, true] {
        let directory = tempfile::tempdir().expect("directory");
        let runtime = on_disk(&directory);
        on(&runtime, FIRST, "CREATE QUEUE jobs DEDUP_WINDOW 3600 s").expect("queue");
        on(&runtime, FIRST, "QUEUE PUSH jobs 'first' DEDUP 'k'").expect("first push");
        if save {
            runtime.checkpoint().expect("checkpoint");
        }
        for sql in ["BEGIN", "QUEUE PUSH jobs 'second' DEDUP 'k'", "COMMIT"] {
            on(&runtime, SECOND, sql).expect(sql);
        }
        let messages = on(&runtime, FIRST, "QUEUE PEEK jobs 10").expect("messages");
        assert_eq!(messages, 1, "checkpoint: {save}");
    }
}

#[test]
fn a_kv_key_is_stored_once() {
    let mut wrong = Vec::new();
    for transaction in [false, true] {
        for save in [Save::Never, Save::Before, Save::After] {
            let directory = tempfile::tempdir().expect("directory");
            let runtime = on_disk(&directory);
            on(&runtime, FIRST, "CREATE KV cache").expect("KV");
            // Saved once already, like any collection that is not new.
            on(&runtime, FIRST, "KV PUT cache.other = 'kept'").expect("other key");
            runtime.checkpoint().expect("checkpoint");
            let answers = both(
                &runtime,
                |text| format!("KV PUT cache.k = '{text}'"),
                "SELECT key FROM cache",
                transaction,
                save,
            );
            let rows = on(&runtime, FIRST, "SELECT value FROM cache WHERE key = 'k'");
            let case = format!(
                "first in a transaction: {transaction}, checkpoint: {save:?}, \
                 rows: {rows:?}, second write and COMMIT: {answers:?}"
            );
            println!("RESULT {case}");
            // Both began before the other had finished: one of them must fail.
            if rows != Ok(1) || answers.iter().all(Result::is_ok) {
                wrong.push(case);
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}
