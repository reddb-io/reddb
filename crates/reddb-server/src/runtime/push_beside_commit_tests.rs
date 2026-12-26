//! A push starts while the first transaction is still invisible.

use super::mvcc::{
    capture_current_snapshot, clear_current_connection_id, set_current_connection_id,
};
use super::{MutationTestPhase, RuntimeQueryResult};
use crate::{RedDBOptions, RedDBRuntime};
use std::path::Path;
use std::sync::mpsc::channel;
use std::sync::Arc;
use std::time::Duration;

const LONG: Duration = Duration::from_secs(30);

fn run(rt: &RedDBRuntime, connection: u64, sql: &str) -> crate::RedDBResult<RuntimeQueryResult> {
    set_current_connection_id(connection);
    let result = rt.execute_query(sql);
    clear_current_connection_id();
    result
}

fn message_id(answer: RuntimeQueryResult) -> String {
    assert_eq!(answer.affected_rows, 1);
    assert_eq!(answer.result.records.len(), 1);
    let row = &answer.result.records[0];
    assert_eq!(row.get("queue").unwrap().as_text(), Some("jobs"));
    let id = row.get("message_id").unwrap().as_text().unwrap();
    id.parse::<u64>().expect("message ID");
    id.to_owned()
}

fn messages(rt: &RedDBRuntime) -> Vec<(String, String)> {
    let answer = run(rt, 1, "QUEUE PEEK jobs 10").expect("messages");
    answer
        .result
        .records
        .iter()
        .map(|row| {
            let text = |key| row.get(key).unwrap().as_text().unwrap().to_owned();
            (text("message_id"), text("payload"))
        })
        .collect()
}

enum Reply {
    Same,
    New,
    Full,
}

fn beside_the_commit(test: &str, setup: &[&str], first: &str, second: &str, reply: Reply) {
    const CHILD: &str = "REDDB_TEST_QUEUE_COMMIT_DIR";
    let open = |dir: &Path| {
        RedDBRuntime::with_options(RedDBOptions::persistent(dir.join("data.rdb"))).expect("open")
    };
    let Some(dir) = std::env::var_os(CHILD) else {
        let dir = tempfile::tempdir().unwrap();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                &format!("runtime::push_beside_commit_tests::{test}"),
                "--nocapture",
            ])
            .env(CHILD, dir.path())
            .status()
            .unwrap();
        assert_eq!(
            status.code(),
            Some(72),
            "{test}: missing reply or comparison"
        );
        let expected: Vec<(String, String)> =
            serde_json::from_slice(&std::fs::read(dir.path().join("replies.json")).unwrap())
                .unwrap();
        assert_eq!(messages(&open(dir.path())), expected, "{test}");
        eprintln!(
            "\nreopen-ok {test} child={} rows={}",
            status.code().unwrap(),
            expected.len()
        );
        return;
    };
    let dir = Path::new(&dir);
    let rt = open(dir);
    for sql in setup {
        run(&rt, 1, sql).expect(sql);
    }
    run(&rt, 2, "BEGIN").unwrap();
    let first_id = message_id(run(&rt, 2, first).unwrap());
    let xid = rt.inner.transaction_state.writer_xid(2).unwrap();
    let (reached, in_commit) = channel();
    let (go_on, wait) = channel::<()>();
    let (started, snapshot) = channel();
    let hook = parking_lot::Mutex::new(Some(wait));
    rt.index_store_ref()
        .set_mutation_test_hook(Some(Arc::new(move |_, phase| {
            if phase == MutationTestPhase::TransactionWalCommitted {
                let wait = hook.lock().take();
                if let Some(wait) = wait {
                    reached.send(()).unwrap();
                    wait.recv_timeout(LONG).expect("resume commit");
                }
            } else if phase == MutationTestPhase::QueuePushStarted {
                let ctx = capture_current_snapshot().expect("push snapshot");
                started
                    .send(ctx.snapshot.in_progress.contains(&xid))
                    .unwrap();
            }
        })));
    let push = std::thread::scope(|scope| {
        let commit = scope.spawn(|| run(&rt, 2, "COMMIT"));
        in_commit.recv_timeout(LONG).expect("inside the COMMIT");
        let push = scope.spawn(|| run(&rt, 3, second));
        let overlapping = snapshot.recv_timeout(Duration::from_secs(10));
        go_on.send(()).expect("go on");
        assert!(
            overlapping.expect("second push started"),
            "first transaction must still be open"
        );
        commit.join().expect("COMMIT").expect("committed");
        push.join().expect("QUEUE PUSH")
    });
    let mut expected = vec![(first_id.clone(), "first".to_owned())];
    match reply {
        Reply::Same => assert_eq!(message_id(push.unwrap()), first_id),
        Reply::New => {
            let id = message_id(push.unwrap());
            assert_ne!(id, first_id);
            expected.push((id, "second".to_owned()));
        }
        Reply::Full => {
            let error = push.expect_err("queue full");
            assert!(
                matches!(&error, crate::RedDBError::Query(reason) if reason.contains("queue 'jobs' is full (max_size=1)")),
                "{error:?}"
            );
        }
    }
    assert_eq!(messages(&rt), expected);
    std::fs::write(
        dir.join("replies.json"),
        serde_json::to_vec(&expected).unwrap(),
    )
    .unwrap();
    eprintln!("\nwriter-ok {test}");
    std::process::exit(72);
}

const PLAIN: &[&str] = &["CREATE QUEUE jobs"];
const VERSIONED: &[&str] = &["CREATE QUEUE jobs", "ALTER TABLE jobs SET VERSIONED = true"];
const FIRST: &str = "QUEUE PUSH jobs 'first' DEDUP 'k'";
const SAME: &str = "QUEUE PUSH jobs 'second' DEDUP 'k'";
const OTHER: &str = "QUEUE PUSH jobs 'second' DEDUP 'other'";

macro_rules! restart_case {
    ($name:ident, $setup:expr, $first:expr, $second:expr, $reply:expr) => {
        #[test]
        fn $name() {
            beside_the_commit(stringify!($name), $setup, $first, $second, $reply);
        }
    };
}

restart_case!(same_key_stored_once, PLAIN, FIRST, SAME, Reply::Same);
restart_case!(
    different_keys_stored_once_each,
    PLAIN,
    FIRST,
    OTHER,
    Reply::New
);
restart_case!(
    versioned_same_key_stored_once,
    VERSIONED,
    FIRST,
    SAME,
    Reply::Same
);
restart_case!(
    versioned_different_keys_stored_once_each,
    VERSIONED,
    FIRST,
    OTHER,
    Reply::New
);
restart_case!(
    full_queue_refuses_second_push,
    &["CREATE QUEUE jobs MAX_SIZE 1"],
    "QUEUE PUSH jobs 'first'",
    "QUEUE PUSH jobs 'second'",
    Reply::Full
);
restart_case!(
    room_for_both_pushes,
    &["CREATE QUEUE jobs MAX_SIZE 2"],
    "QUEUE PUSH jobs 'first'",
    "QUEUE PUSH jobs 'second'",
    Reply::New
);
