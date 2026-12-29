//! Two writers store the same key, and a checkpoint moves the rows of the
//! first one out of memory. The key must still be there only once.
use reddb_server::replication::ReplicationConfig;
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

/// The server, whether the first writer uses a transaction, and the checkpoint.
fn cases() -> impl Iterator<Item = (&'static str, bool, Save)> {
    SERVERS.into_iter().flat_map(|server| {
        [false, true].into_iter().flat_map(move |transaction| {
            [Save::Never, Save::Before, Save::After].map(|save| (server, transaction, save))
        })
    })
}

fn on(runtime: &RedDBRuntime, client: u64, sql: &str) -> Result<usize, String> {
    set_current_connection_id(client);
    runtime
        .execute_query(sql)
        .map(|answer| answer.result.records.len())
        .map_err(|error| error.to_string())
}

/// Where the rows of a server are after a checkpoint.
const SERVERS: [&str; 4] = ["default", "rows on disk", "rows in memory", "primary"];

fn open(directory: &tempfile::TempDir, server: &str) -> RedDBRuntime {
    let options = RedDBOptions::persistent(directory.path().join("data.rdb"));
    let options = match server {
        "rows on disk" => options
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true),
        "rows in memory" => options.with_bounded_disk_residency(false),
        "primary" => options.with_replication(ReplicationConfig::primary()),
        _ => options,
    };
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
fn a_kv_key_is_stored_once() {
    let mut wrong = Vec::new();
    for (server, transaction, save) in cases() {
        let directory = tempfile::tempdir().expect("directory");
        let runtime = open(&directory, server);
        on(&runtime, FIRST, "CREATE KV cache").expect("KV");
        // Saved once already, like any collection that is not new.
        on(&runtime, FIRST, "KV PUT cache.other = 'kept'").expect("other key");
        runtime.checkpoint().expect("checkpoint");
        let answers = both(
            &runtime,
            |text| format!("KV PUT cache.session_1 = '{text}'"),
            "SELECT key FROM cache",
            transaction,
            save,
        );
        let rows = on(
            &runtime,
            FIRST,
            "SELECT value FROM cache WHERE key = 'session_1'",
        );
        let case = format!(
            "{server}, first in a transaction: {transaction}, checkpoint: {save:?}, \
             rows: {rows:?}, second write and COMMIT: {answers:?}"
        );
        println!("RESULT {case}");
        // Both began before the other had finished: one of them must fail.
        if rows != Ok(1) || answers.iter().all(Result::is_ok) {
            wrong.push(case);
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}
