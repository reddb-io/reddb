//! B-584: a message that a committed transaction took out of a queue stays out
//! after the process dies. The messages of a transaction that was rolled back,
//! or was still open, stay in.
//!
//! B-619: the same for a message that is only on disk, after a checkpoint or a
//! restart, and with several consumers at the same time.

use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use reddb_server::replication::ReplicationConfig;
use reddb_server::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

const CHILD_PATH: &str = "REDDB_QUEUE_TRANSACTION_CRASH_PATH";
const WAYS: [&str; 6] = ["ack", "nack", "pop", "purge", "truncate", "move"];
const ENDS: [&str; 3] = ["rollback", "open", "commit"];

fn open(path: &Path, primary: bool) -> RedDBRuntime {
    let mut options = RedDBOptions::persistent(path).with_auto_checkpoint(0);
    if primary {
        options = options.with_replication(ReplicationConfig::primary());
    }
    RedDBRuntime::with_options(options).expect("runtime")
}

fn exec(rt: &RedDBRuntime, sql: &str) -> reddb_server::runtime::RuntimeQueryResult {
    rt.execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
}

fn queue(way: &str, end: &str) -> String {
    format!("q_{way}_{end}")
}

fn seed(rt: &RedDBRuntime) {
    exec(rt, "SET CONFIG runtime.mvcc.autovacuum.enabled = false");
    exec(rt, "CREATE TABLE results (name TEXT)");
    for end in ENDS {
        for way in WAYS {
            let name = queue(way, end);
            exec(rt, &format!("CREATE QUEUE {name}_to"));
            exec(
                rt,
                &format!("CREATE QUEUE {name} MAX_ATTEMPTS 1 LOCK_DEADLINE_MS 900000"),
            );
            exec(rt, &format!("QUEUE GROUP CREATE {name} workers"));
            for message in 0..4 {
                exec(rt, &format!("QUEUE PUSH {name} 'm{message}'"));
            }
        }
    }
    rt.checkpoint().expect("baseline checkpoint");
}

/// Take the first two messages out (PURGE and TRUNCATE: all) and store a row,
/// both in one transaction.
fn change(rt: &RedDBRuntime, way: &str, name: &str) {
    let taken = if matches!(way, "ack" | "nack") {
        let read = exec(
            rt,
            &format!("QUEUE READ {name} GROUP workers CONSUMER c COUNT 2"),
        );
        let ids: Vec<_> = read
            .result
            .records
            .iter()
            .map(|record| match record.get("message_id") {
                Some(Value::Text(id)) => id.to_string(),
                other => panic!("message_id: {other:?}"),
            })
            .collect();
        assert_eq!(ids.len(), 2, "{name}");
        ids
    } else {
        Vec::new()
    };
    exec(rt, "BEGIN");
    exec(rt, &format!("INSERT INTO results (name) VALUES ('{name}')"));
    match way {
        "ack" | "nack" => {
            for id in taken {
                let verb = way.to_uppercase();
                exec(rt, &format!("QUEUE {verb} {name} GROUP workers '{id}'"));
            }
        }
        "pop" => {
            exec(rt, &format!("QUEUE POP {name} COUNT 2"));
        }
        "purge" => {
            exec(rt, &format!("QUEUE PURGE {name}"));
        }
        "truncate" => {
            exec(rt, &format!("TRUNCATE QUEUE {name}"));
        }
        "move" => {
            exec(rt, &format!("QUEUE MOVE FROM {name} TO {name}_to LIMIT 2"));
        }
        other => unreachable!("{other}"),
    }
}

fn child(path: &Path, primary: bool) -> ! {
    let rt = open(path, primary);
    // One connection per transaction. The committed ones come last, so that
    // nothing is written between them and the end of the process.
    for (number, (end, way)) in ENDS
        .iter()
        .flat_map(|end| WAYS.iter().map(move |way| (*end, *way)))
        .enumerate()
    {
        set_current_connection_id(8000 + number as u64);
        change(&rt, way, &queue(way, end));
        match end {
            "rollback" => {
                exec(&rt, "ROLLBACK");
            }
            "commit" => {
                exec(&rt, "COMMIT");
            }
            _ => {}
        }
    }
    std::fs::write(path.with_extension("ready"), b"committed").expect("publish readiness");
    loop {
        std::thread::park();
    }
}

fn run_and_kill(test: &str, path: &Path) {
    let ready = path.with_extension("ready");
    let mut process = Command::new(std::env::current_exe().expect("test executable"))
        .args(["--exact", test, "--nocapture"])
        .env(CHILD_PATH, path)
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("writer");
    let deadline = Instant::now() + Duration::from_secs(60);
    while !ready.exists() {
        assert!(
            process.try_wait().expect("writer status").is_none(),
            "the writer stopped before its last COMMIT"
        );
        if Instant::now() >= deadline {
            process.kill().expect("stop stuck writer");
            panic!("the writer did not finish within 60 seconds");
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    process.kill().expect("kill writer");
    assert!(!process.wait().expect("reap writer").success());
}

fn payloads(rt: &RedDBRuntime, sql: &str) -> Vec<String> {
    let mut found: Vec<_> = exec(rt, sql)
        .result
        .records
        .iter()
        .map(|record| match record.get("payload") {
            Some(Value::Text(text)) => text.to_string(),
            other => panic!("{sql}: payload {other:?}"),
        })
        .collect();
    found.sort();
    found
}

/// The messages that wait for a consumer. Those in work aren't among them.
fn messages(rt: &RedDBRuntime, name: &str) -> Vec<String> {
    payloads(rt, &format!("QUEUE PEEK {name} 10"))
}

fn in_work(rt: &RedDBRuntime, name: &str) -> usize {
    exec(rt, &format!("QUEUE PENDING {name} GROUP workers"))
        .result
        .records
        .len()
}

fn length(rt: &RedDBRuntime, name: &str) -> u64 {
    let answer = exec(rt, &format!("QUEUE LEN {name}"));
    match answer.result.records[0].get("len") {
        Some(Value::UnsignedInteger(length)) => *length,
        other => panic!("{name}: length {other:?}"),
    }
}

fn verify(rt: &RedDBRuntime, when: &str) {
    let all = ["m0", "m1", "m2", "m3"];
    let mut wrong = Vec::new();
    for end in ENDS {
        for way in WAYS {
            let name = queue(way, end);
            let committed = end == "commit";
            // READ took two messages of `ack` and `nack` before the transaction.
            let working = if !committed && matches!(way, "ack" | "nack") {
                2
            } else {
                0
            };
            let left: &[&str] = match way {
                _ if !committed => &all[working..],
                "purge" | "truncate" => &[],
                _ => &all[2..],
            };
            let moved: &[&str] = if committed && way == "move" {
                &all[..2]
            } else {
                &[]
            };
            let rows = exec(
                rt,
                &format!("SELECT name FROM results WHERE name = '{name}'"),
            )
            .result
            .records
            .len();
            let found = messages(rt, &name);
            if found != left {
                wrong.push(format!("{name}: {found:?}, expected {left:?}"));
            }
            let found = in_work(rt, &name);
            if found != working {
                wrong.push(format!("{name}: {found} in work, expected {working}"));
            }
            let found = messages(rt, &format!("{name}_to"));
            if found != moved {
                wrong.push(format!("{name}_to: {found:?}, expected {moved:?}"));
            }
            if rows != usize::from(committed) {
                wrong.push(format!("{name}: {rows} rows of its transaction"));
            }
        }
    }
    assert!(wrong.is_empty(), "{when}:\n{}", wrong.join("\n"));
}

fn survives_a_kill(test: &str, primary: bool) {
    if let Some(path) = std::env::var_os(CHILD_PATH) {
        child(Path::new(&path), primary);
    }
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("queues.rdb");
    {
        let rt = open(&path, primary);
        seed(&rt);
        rt.graceful_shutdown(false).expect("shutdown");
    }
    run_and_kill(test, &path);
    for when in ["after the kill", "after a checkpoint and a second start"] {
        let rt = open(&path, primary);
        set_current_connection_id(9000);
        verify(&rt, when);
        rt.checkpoint().expect("checkpoint");
        clear_current_connection_id();
        rt.graceful_shutdown(false).expect("shutdown");
    }
}

#[test]
fn committed_queue_removals_survive_a_kill() {
    survives_a_kill("committed_queue_removals_survive_a_kill", false);
}

#[test]
fn committed_queue_removals_survive_a_kill_of_a_primary() {
    survives_a_kill("committed_queue_removals_survive_a_kill_of_a_primary", true);
}

/// The server closes its files, so that every message is only on disk.
fn restart(rt: RedDBRuntime, path: &Path, primary: bool) -> RedDBRuntime {
    rt.graceful_shutdown(false).expect("shutdown");
    drop(rt);
    open(path, primary)
}

fn fill(rt: &RedDBRuntime, name: &str, kind: &str) {
    let mode = if kind == "fanout" { "FANOUT" } else { "" };
    for queue in [name.to_string(), format!("{name}_to")] {
        exec(
            rt,
            &format!("CREATE QUEUE {queue} {mode} MAX_ATTEMPTS 1 LOCK_DEADLINE_MS 900000"),
        );
        if kind == "versioned" {
            exec(rt, &format!("ALTER TABLE {queue} SET VERSIONED = true"));
        }
        exec(rt, &format!("QUEUE GROUP CREATE {queue} workers"));
    }
    for message in 0..4 {
        exec(rt, &format!("QUEUE PUSH {name} 'm{message}'"));
    }
}

fn rollback_puts_messages_on_disk_back(primary: bool) {
    let mut wrong = Vec::new();
    for place in ["memory", "checkpoint", "restart"] {
        let directory = tempfile::tempdir().expect("directory");
        let path = directory.path().join("queues.rdb");
        let mut rt = open(&path, primary);
        set_current_connection_id(8100);
        exec(&rt, "CREATE TABLE results (name TEXT)");
        let cases: Vec<_> = ["work", "fanout", "versioned"]
            .iter()
            .flat_map(|kind| WAYS.iter().map(move |way| (*kind, *way)))
            // ACK and NACK of a FANOUT queue are refused in a transaction.
            .filter(|(kind, way)| *kind != "fanout" || !matches!(*way, "ack" | "nack"))
            .collect();
        for (kind, way) in &cases {
            fill(&rt, &format!("{kind}_{way}"), kind);
        }
        if place != "memory" {
            rt.checkpoint().expect("checkpoint");
        }
        if place == "restart" {
            rt = restart(rt, &path, primary);
        }
        for (kind, way) in &cases {
            let name = format!("{kind}_{way}");
            change(&rt, way, &name);
            set_current_connection_id(8200);
            // Another connection sees nothing of the open transaction.
            let copies = length(&rt, &format!("{name}_to"));
            let during = length(&rt, &name);
            set_current_connection_id(8100);
            exec(&rt, "ROLLBACK");
            let working = if matches!(*way, "ack" | "nack") { 2 } else { 0 };
            let after = (
                messages(&rt, &name).len(),
                in_work(&rt, &name),
                length(&rt, &name),
                length(&rt, &format!("{name}_to")),
            );
            if (copies, during) != (0, 4) || after != (4 - working, working, 4, 0) {
                wrong.push(format!(
                    "{place} {name}: during {during} and {copies} copies, after {after:?}"
                ));
            }
        }
        clear_current_connection_id();
        rt.graceful_shutdown(false).expect("shutdown");
    }
    assert!(wrong.is_empty(), "primary {primary}:\n{}", wrong.join("\n"));
}

#[test]
fn rollback_puts_queue_messages_back_after_a_checkpoint_and_a_restart() {
    rollback_puts_messages_on_disk_back(false);
}

#[test]
fn rollback_puts_queue_messages_back_after_a_checkpoint_and_a_restart_of_a_primary() {
    rollback_puts_messages_on_disk_back(true);
}

#[test]
fn queue_move_takes_messages_that_are_only_on_disk() {
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("queues.rdb");
    let rt = open(&path, false);
    for kind in ["work", "fanout", "versioned"] {
        fill(&rt, kind, kind);
    }
    rt.checkpoint().expect("checkpoint");
    let rt = restart(rt, &path, false);
    for kind in ["work", "fanout", "versioned"] {
        exec(&rt, &format!("QUEUE MOVE FROM {kind} TO {kind}_to LIMIT 2"));
        assert_eq!(messages(&rt, kind), ["m2", "m3"], "{kind}");
        assert_eq!(messages(&rt, &format!("{kind}_to")), ["m0", "m1"], "{kind}");
    }
    rt.graceful_shutdown(false).expect("shutdown");
}

/// The message that one open transaction took isn't given to anybody else. Its
/// ROLLBACK puts it back, its COMMIT removes it once.
#[test]
fn a_queue_message_goes_to_one_consumer_while_a_transaction_is_open() {
    for on_disk in [false, true] {
        let directory = tempfile::tempdir().expect("directory");
        let path = directory.path().join("queues.rdb");
        let mut rt = open(&path, false);
        for name in ["both", "pop", "read", "moved"] {
            fill(&rt, name, "work");
        }
        if on_disk {
            rt.checkpoint().expect("checkpoint");
            rt = restart(rt, &path, false);
        }
        let first = |name: &str| {
            set_current_connection_id(8301);
            exec(&rt, "BEGIN");
            assert_eq!(
                payloads(&rt, &format!("QUEUE POP {name} COUNT 2")),
                ["m0", "m1"],
                "{name}"
            );
            set_current_connection_id(8302);
        };
        let end_first = |how: &str| {
            set_current_connection_id(8301);
            exec(&rt, how);
            set_current_connection_id(8302);
        };

        first("both");
        exec(&rt, "BEGIN");
        assert_eq!(payloads(&rt, "QUEUE POP both COUNT 4"), ["m2", "m3"]);
        exec(&rt, "ROLLBACK");
        end_first("ROLLBACK");
        assert_eq!(messages(&rt, "both"), ["m0", "m1", "m2", "m3"]);

        first("pop");
        assert_eq!(payloads(&rt, "QUEUE POP pop COUNT 4"), ["m2", "m3"]);
        end_first("COMMIT");
        assert_eq!(length(&rt, "pop"), 0);

        let read = "QUEUE READ read GROUP workers CONSUMER c COUNT 4";
        first("read");
        assert_eq!(payloads(&rt, read), ["m2", "m3"]);
        assert!(payloads(&rt, read).is_empty());
        end_first("ROLLBACK");
        assert_eq!(payloads(&rt, read), ["m0", "m1"]);

        first("moved");
        exec(&rt, "QUEUE MOVE FROM moved TO moved_to LIMIT 4");
        assert_eq!(messages(&rt, "moved_to"), ["m2", "m3"]);
        end_first("ROLLBACK");
        assert_eq!(messages(&rt, "moved"), ["m0", "m1"]);

        clear_current_connection_id();
        rt.graceful_shutdown(false).expect("shutdown");
    }
}
