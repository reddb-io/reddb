//! A message goes to its consumers `MAX_ATTEMPTS` times and then to the dead
//! letter queue, also when the server dies while it stores a failed delivery.
//!
//! The writer process runs one command and is killed. The log is then cut after
//! each record of that command, as if the kill had come right there, and every
//! copy must still hand the message out the right number of times.

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use reddb_server::storage::wal::WalReader;
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

const CHILD_PATH: &str = "REDDB_QUEUE_FAILED_DELIVERY_PATH";
const MAX_ATTEMPTS: usize = 4;
const LOCK_MS: u64 = 200;

#[derive(Clone, Copy)]
struct Case {
    mode: &'static str,
    /// Deliveries that `workers` got from the writer process.
    delivered: usize,
    last: Last,
}

/// The command that the kill interrupts.
#[derive(Clone, Copy, PartialEq)]
enum Last {
    Nack,
    DelayedNack,
    /// A READ of another group takes back the expired delivery of `workers`.
    Expiry,
}

fn open(path: &Path) -> RedDBRuntime {
    RedDBRuntime::with_options(RedDBOptions::persistent(path).with_auto_checkpoint(0))
        .expect("runtime")
}

fn exec(rt: &RedDBRuntime, sql: &str) -> reddb_server::runtime::RuntimeQueryResult {
    rt.execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
}

fn read(rt: &RedDBRuntime, group: &str) -> Option<String> {
    let answer = exec(
        rt,
        &format!("QUEUE READ jobs GROUP {group} CONSUMER c COUNT 1"),
    );
    answer
        .result
        .records
        .first()
        .map(|record| match record.get("delivery_id") {
            Some(Value::Text(id)) => id.to_string(),
            other => panic!("delivery_id: {other:?}"),
        })
}

fn nack(rt: &RedDBRuntime, delivery: &str, delay: &str) {
    exec(
        rt,
        &format!("QUEUE NACK jobs WITH delivery_id = '{delivery}' {delay}"),
    );
}

fn wal(path: &Path) -> PathBuf {
    reddb_file::layout::unified_wal_path(path)
}

/// Where each record of the log starts, and where the last one ends.
fn record_starts(path: &Path) -> Vec<u64> {
    let mut records = WalReader::open(wal(path)).expect("log").iter();
    let mut starts = Vec::new();
    for record in records.by_ref() {
        starts.push(record.expect("record").0);
    }
    starts.push(records.next_record_lsn());
    starts
}

fn child(path: &Path, case: Case) -> ! {
    let rt = open(path);
    exec(&rt, "SET CONFIG runtime.mvcc.autovacuum.enabled = false");
    exec(&rt, "CREATE QUEUE dead");
    exec(
        &rt,
        &format!(
            "CREATE QUEUE jobs {} MAX_ATTEMPTS {MAX_ATTEMPTS} LOCK_DEADLINE_MS {LOCK_MS} WITH DLQ dead",
            case.mode
        ),
    );
    for group in ["workers", "observers"] {
        exec(&rt, &format!("QUEUE GROUP CREATE jobs {group}"));
    }
    exec(&rt, "QUEUE PUSH jobs 'job'");
    rt.checkpoint().expect("checkpoint");

    let mut delivery = read(&rt, "workers").expect("delivery 1");
    for number in 2..=case.delivered {
        nack(&rt, &delivery, "");
        delivery = read(&rt, "workers").unwrap_or_else(|| panic!("delivery {number}"));
    }
    if case.last == Last::Expiry {
        std::thread::sleep(Duration::from_millis(LOCK_MS + 50));
    }
    let before = *record_starts(path).last().expect("end of the log");
    match case.last {
        Last::Nack => nack(&rt, &delivery, ""),
        Last::DelayedNack => nack(&rt, &delivery, "WITH DELAY 100ms"),
        Last::Expiry => {
            read(&rt, "observers").expect("the other group has its own delivery");
        }
    }
    let ready = path.with_extension("ready");
    let unfinished = path.with_extension("unfinished");
    std::fs::write(&unfinished, before.to_string()).expect("position");
    std::fs::rename(unfinished, ready).expect("publish readiness");
    loop {
        std::thread::park();
    }
}

/// Returns the end of the log before the last command.
fn run_and_kill(test: &str, path: &Path) -> u64 {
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
            "the writer stopped before its last command"
        );
        if Instant::now() >= deadline {
            process.kill().expect("stop stuck writer");
            panic!("the writer did not finish within 60 seconds");
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    process.kill().expect("kill writer");
    assert!(!process.wait().expect("reap writer").success());
    let before = std::fs::read_to_string(&ready).expect("position");
    std::fs::remove_file(ready).expect("remove marker");
    before.parse().expect("position")
}

fn copy_directory(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).expect("directory");
    for entry in std::fs::read_dir(from).expect("read directory") {
        let entry = entry.expect("entry");
        let target = to.join(entry.file_name());
        if entry.file_type().expect("type").is_dir() {
            copy_directory(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).expect("copy");
        }
    }
}

/// Fail every further delivery until the message is in the dead letter queue.
fn remaining_deliveries(rt: &RedDBRuntime) -> usize {
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut deliveries = 0;
    loop {
        let dead = exec(rt, "QUEUE LEN dead");
        match dead.result.records[0].get("len") {
            Some(Value::UnsignedInteger(0)) => {}
            Some(Value::UnsignedInteger(1)) => return deliveries,
            other => panic!("dead letter queue: {other:?}"),
        }
        assert!(
            Instant::now() < deadline,
            "not in the dead letter queue after {deliveries} more deliveries"
        );
        match read(rt, "workers") {
            Some(delivery) => {
                deliveries += 1;
                nack(rt, &delivery, "");
            }
            // The interrupted delivery still has to expire.
            None => std::thread::sleep(Duration::from_millis(10)),
        }
    }
}

fn counts_every_delivery_once(test: &str, case: Case) {
    if let Some(path) = std::env::var_os(CHILD_PATH) {
        child(Path::new(&path), case);
    }
    let directory = tempfile::tempdir().expect("directory");
    let original = directory.path().join("original");
    std::fs::create_dir(&original).expect("directory");
    let path = original.join("queues.rdb");
    let before = run_and_kill(test, &path);

    let cuts: Vec<_> = record_starts(&path)
        .into_iter()
        .filter(|start| *start >= before)
        .collect();
    assert!(cuts.len() > 1, "the last command wrote nothing to the log");
    let mut wrong = Vec::new();
    for (written, cut) in cuts.iter().enumerate() {
        let copy = directory.path().join(format!("cut-{written}"));
        copy_directory(&original, &copy);
        let path = copy.join("queues.rdb");
        std::fs::OpenOptions::new()
            .write(true)
            .open(wal(&path))
            .and_then(|log| log.set_len(*cut))
            .expect("cut the log");
        let rt = open(&path);
        let total = case.delivered + remaining_deliveries(&rt);
        if total != MAX_ATTEMPTS {
            wrong.push(format!(
                "killed after {written} of {} records: {total} deliveries",
                cuts.len() - 1
            ));
        }
    }
    assert!(
        wrong.is_empty(),
        "MAX_ATTEMPTS {MAX_ATTEMPTS}, but\n{}",
        wrong.join("\n")
    );
}

#[test]
fn a_kill_during_a_fanout_nack_counts_the_delivery_once() {
    counts_every_delivery_once(
        "a_kill_during_a_fanout_nack_counts_the_delivery_once",
        Case {
            mode: "FANOUT",
            delivered: 2,
            last: Last::Nack,
        },
    );
}

#[test]
fn a_kill_while_a_fanout_delivery_expires_counts_it_once() {
    counts_every_delivery_once(
        "a_kill_while_a_fanout_delivery_expires_counts_it_once",
        Case {
            mode: "FANOUT",
            delivered: 2,
            last: Last::Expiry,
        },
    );
}

/// The count of a first delivery is only in the row that the delay replaces.
#[test]
fn a_kill_during_a_delayed_nack_keeps_the_count() {
    counts_every_delivery_once(
        "a_kill_during_a_delayed_nack_keeps_the_count",
        Case {
            mode: "WORK",
            delivered: 1,
            last: Last::DelayedNack,
        },
    );
}

/// The same check on a command whose writes may be separated: the count is in
/// the row of the delivery until the last of them.
#[test]
fn a_kill_during_a_work_nack_keeps_the_count() {
    counts_every_delivery_once(
        "a_kill_during_a_work_nack_keeps_the_count",
        Case {
            mode: "WORK",
            delivered: 2,
            last: Last::Nack,
        },
    );
}
