//! Two clients push a message with the same `DEDUP` key at the same time, one of
//! them in a transaction. One message may stay, wherever the rows are.
use reddb_server::replication::ReplicationConfig;
use reddb_server::runtime::mvcc::set_current_connection_id;
use reddb_server::{RedDBOptions, RedDBRuntime};

const FIRST: u64 = 1;
const SECOND: u64 = 2;
/// Where the rows of a server are after a checkpoint: on disk, or in memory.
const SERVERS: [&str; 3] = ["default", "rows in memory", "primary"];

fn open(directory: &tempfile::TempDir, server: &str, versioned: bool) -> RedDBRuntime {
    let options = RedDBOptions::persistent(directory.path().join("data.rdb"));
    let options = match server {
        "rows in memory" => options.with_bounded_disk_residency(false),
        "primary" => options.with_replication(ReplicationConfig::primary()),
        _ => options,
    };
    let runtime = RedDBRuntime::with_options(options).expect("runtime");
    on(&runtime, FIRST, "CREATE QUEUE jobs DEDUP_WINDOW 3600 s").expect("queue");
    if versioned {
        let sql = "ALTER TABLE jobs SET VERSIONED = true";
        on(&runtime, FIRST, sql).expect(sql);
    }
    runtime
}

fn on(runtime: &RedDBRuntime, client: u64, sql: &str) -> Result<usize, String> {
    set_current_connection_id(client);
    runtime
        .execute_query(sql)
        .map(|answer| answer.result.records.len())
        .map_err(|error| error.to_string())
}

fn push(text: &str, key: &str) -> String {
    format!("QUEUE PUSH jobs '{text}' DEDUP '{key}'")
}

#[test]
fn the_push_that_commits_first_stays() {
    one_message_stays(false);
}

#[test]
fn the_push_that_commits_first_stays_in_a_versioned_queue() {
    one_message_stays(true);
}

fn one_message_stays(versioned: bool) {
    let mut wrong = Vec::new();
    let mut cases = 0;
    for server in SERVERS {
        // Whether the first client uses a transaction too, whether the second
        // one has pushed before the first one commits, and the checkpoint.
        for transaction in [false, true] {
            for crossed in [false, true] {
                for save in ["never", "after the first COMMIT", "before the last COMMIT"] {
                    cases += 1;
                    let directory = tempfile::tempdir().expect("directory");
                    let runtime = open(&directory, server, versioned);
                    let save_now = |moment| {
                        if save == moment {
                            runtime.checkpoint().expect("checkpoint");
                        }
                    };
                    on(&runtime, SECOND, "BEGIN").expect("BEGIN");
                    on(&runtime, SECOND, "QUEUE PEEK jobs 10").expect("look");
                    let early = crossed.then(|| on(&runtime, SECOND, &push("second", "k")));
                    if transaction {
                        on(&runtime, FIRST, "BEGIN").expect("BEGIN");
                    }
                    on(&runtime, FIRST, &push("first", "k")).expect("first push");
                    if transaction {
                        on(&runtime, FIRST, "COMMIT").expect("COMMIT");
                    }
                    save_now("after the first COMMIT");
                    let second =
                        early.unwrap_or_else(|| on(&runtime, SECOND, &push("second", "k")));
                    save_now("before the last COMMIT");
                    let end = if second.is_ok() { "COMMIT" } else { "ROLLBACK" };
                    let end = on(&runtime, SECOND, end);
                    let messages = on(&runtime, FIRST, "QUEUE PEEK jobs 10").expect("messages");
                    let case = format!(
                        "{server}|versioned {versioned}|first in a transaction {transaction}|\
                         crossed {crossed}|{save}|{messages} messages|{second:?} {end:?}"
                    );
                    println!("RESULT {case}");
                    if messages != 1 {
                        wrong.push(case);
                    }
                }
            }
        }
    }
    assert_eq!(cases, 36);
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// Keys that nobody else has pushed, or that were taken back.
#[test]
fn other_pushes_are_not_refused() {
    for server in SERVERS {
        for (save, versioned) in [(false, false), (true, false), (false, true), (true, true)] {
            let directory = tempfile::tempdir().expect("directory");
            let runtime = open(&directory, server, versioned);
            let ok = |client: u64, sql: &str| {
                on(&runtime, client, sql)
                    .unwrap_or_else(|error| panic!("{server}, {save}, {versioned}: {sql}: {error}"))
            };
            ok(FIRST, "CREATE QUEUE others DEDUP_WINDOW 3600 s");
            ok(SECOND, "BEGIN");
            ok(SECOND, "QUEUE PEEK jobs 10");
            // Another key, another queue, and pushes that were undone.
            ok(FIRST, &push("one", "other"));
            ok(FIRST, "QUEUE PUSH others 'two' DEDUP 'k'");
            ok(FIRST, "BEGIN");
            ok(FIRST, &push("three", "k"));
            ok(FIRST, "ROLLBACK");
            ok(FIRST, "BEGIN");
            ok(FIRST, &push("four", "f"));
            ok(FIRST, "SAVEPOINT s");
            ok(FIRST, &push("five", "k"));
            ok(FIRST, "ROLLBACK TO SAVEPOINT s");
            ok(FIRST, "COMMIT");
            if save {
                runtime.checkpoint().expect("checkpoint");
            }
            ok(SECOND, &push("six", "k"));
            ok(SECOND, "COMMIT");
            assert_eq!(
                ok(FIRST, "QUEUE PEEK jobs 10"),
                3,
                "{server}, {save}, {versioned}"
            );
            // A transaction that begins later finds the key.
            for sql in ["BEGIN", &push("seven", "k"), "COMMIT"] {
                ok(SECOND, sql);
            }
            assert_eq!(
                ok(FIRST, "QUEUE PEEK jobs 10"),
                3,
                "{server}, {save}, {versioned}"
            );
        }
    }
}
