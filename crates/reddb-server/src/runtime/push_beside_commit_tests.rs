//! A push starts while the first transaction is still invisible.

use super::mvcc::{
    capture_current_snapshot, clear_current_connection_id, set_current_connection_id,
};
use super::{MutationTestPhase, RuntimeQueryResult};
use crate::{RedDBOptions, RedDBRuntime};
use std::path::Path;
use std::sync::mpsc::channel;
use std::sync::Arc;
use std::time::{Duration, Instant};

const PHASE: Duration = Duration::from_secs(10);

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

fn beside_the_commit(test: &str, setup: &[&str], first: &str, second: &'static str, reply: Reply) {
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
    let store = rt.db().store();
    let cold = !store.result_cache_format_fenced();
    let (started, ready) = channel();
    let (logged, in_commit) = channel();
    let (resume, wait) = channel();
    let (observed, proof) = channel();
    let in_commit = parking_lot::Mutex::new(in_commit);
    let wait = parking_lot::Mutex::new(wait);
    rt.index_store_ref()
        .set_mutation_test_hook(Some(Arc::new(move |_, phase| {
            let fence = &store.vault_publication_lock;
            if phase == MutationTestPhase::QueuePushStarted {
                let _ = started.send(store.result_cache_format_fenced());
                if in_commit.lock().recv_timeout(PHASE).is_ok() {
                    let hidden = capture_current_snapshot()
                        .is_some_and(|ctx| ctx.snapshot.in_progress.contains(&xid));
                    let blocked = !fence.is_owned_by_current_thread() && fence.try_lock().is_none();
                    let _ = resume.send((hidden, blocked));
                }
            } else if phase == MutationTestPhase::TransactionWalCommitted {
                let exclusive = fence.is_exclusively_owned_by_current_thread();
                let _ = logged.send(());
                let probe = wait.lock().recv_timeout(PHASE);
                let _ = observed.send((exclusive, probe));
            }
        })));
    let issue = |connection, sql: &'static str| {
        let rt = rt.clone();
        let (send, reply) = channel();
        std::thread::spawn(move || {
            let _ = send.send(run(&rt, connection, sql));
        });
        reply
    };
    let push = issue(3, second);
    let framed = ready.recv_timeout(PHASE);
    let commit = issue(2, "COMMIT");
    let deadline = Instant::now() + Duration::from_secs(30);
    let commit = commit.recv_timeout(deadline.saturating_duration_since(Instant::now()));
    let push = push.recv_timeout(deadline.saturating_duration_since(Instant::now()));
    let overlap = proof.try_recv();
    eprintln!("\n{test} xid={xid} first={first_id} cold={cold} fenced_at_push={framed:?}");
    eprintln!("COMMIT={commit:?} PUSH={push:?}");
    framed.expect("second push did not reach its snapshot hook");
    let (exclusive, probe) = overlap.expect("COMMIT did not reach the WAL hook");
    let (hidden, blocked) = probe.expect("no snapshot probe while COMMIT held the fence");
    eprintln!("exclusive={exclusive} xid_in_progress={hidden} contended={blocked}");
    assert!(exclusive && hidden && blocked, "missing overlap");
    commit.expect("COMMIT reply").expect("committed");
    let push = push.expect("QUEUE PUSH reply");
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
