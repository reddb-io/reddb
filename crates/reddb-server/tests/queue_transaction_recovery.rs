//! B-584: a message that a committed transaction took out of a queue stays out
//! after the process dies. The messages of a transaction that was rolled back,
//! or was still open, stay in.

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
fn change(rt: &RedDBRuntime, way: &str, end: &str) {
    let name = queue(way, end);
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
        change(&rt, way, end);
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

fn messages(rt: &RedDBRuntime, name: &str) -> Vec<String> {
    let mut found: Vec<_> = exec(rt, &format!("QUEUE PEEK {name} 10"))
        .result
        .records
        .iter()
        .map(|record| match record.get("payload") {
            Some(Value::Text(text)) => text.to_string(),
            other => panic!("payload: {other:?}"),
        })
        .collect();
    found.sort();
    found
}

fn verify(rt: &RedDBRuntime, when: &str) {
    let all = ["m0", "m1", "m2", "m3"];
    let mut wrong = Vec::new();
    for end in ENDS {
        for way in WAYS {
            let name = queue(way, end);
            let committed = end == "commit";
            let left: &[&str] = match way {
                _ if !committed => &all,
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
