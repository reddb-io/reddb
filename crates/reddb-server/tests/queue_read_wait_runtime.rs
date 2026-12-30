#[path = "support/runtime_ext.rs"]
mod runtime_ext;
use reddb_server::RedDBRuntime;
use runtime_ext::RuntimeTestExt;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

fn runtime() -> RedDBRuntime {
    RedDBRuntime::in_memory().expect("")
}

fn exec(rt: &RedDBRuntime, sql: &str) {
    rt.exec(sql);
}

#[test]
fn wait_returns_immediately_when_message_already_present() {
    let rt = runtime();
    exec(&rt, "CREATE QUEUE qwait_imm");
    exec(&rt, "QUEUE GROUP CREATE qwait_imm workers");
    exec(&rt, "QUEUE PUSH qwait_imm 'ready'");

    let started = Instant::now();
    let read = rt.exec("QUEUE READ qwait_imm GROUP workers CONSUMER c1 COUNT 1 WAIT 5s");
    let elapsed = started.elapsed();

    assert_eq!(read.result.records.len(), 1);
    assert!(elapsed < Duration::from_millis(500));
}

#[test]
fn wait_returns_empty_after_budget_when_queue_stays_empty() {
    let rt = runtime();
    exec(&rt, "CREATE QUEUE qwait_empty");
    exec(&rt, "QUEUE GROUP CREATE qwait_empty workers");

    let started = Instant::now();
    let read = rt.exec("QUEUE READ qwait_empty GROUP workers CONSUMER c1 COUNT 1 WAIT 200ms");
    let elapsed = started.elapsed();

    assert!(read.result.records.is_empty());
    assert!(elapsed >= Duration::from_millis(180));
    assert!(elapsed < Duration::from_secs(2));
}

#[test]
fn commit_during_wait_wakes_reader_but_rollback_does_not() {
    let rt = Arc::new(runtime());
    exec(&rt, "CREATE QUEUE qwait_commit");
    exec(&rt, "QUEUE GROUP CREATE qwait_commit workers");
    let producer_rt = rt.clone();
    let producer = thread::spawn(move || {
        thread::sleep(Duration::from_millis(60));
        producer_rt.exec("BEGIN");
        producer_rt.exec("QUEUE PUSH qwait_commit 'doomed'");
        producer_rt.exec("ROLLBACK");
    });
    let started = Instant::now();
    let read = rt.exec("QUEUE READ qwait_commit GROUP workers CONSUMER c1 COUNT 1 WAIT 400ms");
    let elapsed = started.elapsed();
    producer.join().unwrap();
    assert!(read.result.records.is_empty());
    assert!(elapsed >= Duration::from_millis(380));
    let producer_rt = rt.clone();
    let producer = thread::spawn(move || {
        thread::sleep(Duration::from_millis(80));
        producer_rt.exec("BEGIN");
        producer_rt.exec("QUEUE PUSH qwait_commit 'live'");
        producer_rt.exec("COMMIT");
    });
    let started = Instant::now();
    let read = rt.exec("QUEUE READ qwait_commit GROUP workers CONSUMER c1 COUNT 1 WAIT 5s");
    let elapsed = started.elapsed();
    producer.join().unwrap();
    assert_eq!(read.result.records.len(), 1);
    assert!(elapsed < Duration::from_secs(2));
}

#[test]
fn concurrent_waiters_single_enqueue_lets_arbitration_pick_one_winner() {
    let rt = Arc::new(runtime());
    exec(&rt, "CREATE QUEUE qwait_arb");
    exec(&rt, "QUEUE GROUP CREATE qwait_arb workers");

    let mut handles = Vec::new();
    for i in 0..5 {
        let rt = rt.clone();
        handles.push(thread::spawn(move || {
            let sql = format!("QUEUE READ qwait_arb GROUP workers CONSUMER c{i} COUNT 1 WAIT 2s");
            rt.exec(&sql)
        }));
    }
    thread::sleep(Duration::from_millis(150));
    let pusher = rt.clone();
    thread::spawn(move || exec(&pusher, "QUEUE PUSH qwait_arb 'one'"))
        .join()
        .unwrap();

    let mut got = 0usize;
    for h in handles {
        let res = h.join().expect("");
        got += res.result.records.len();
    }
    assert_eq!(got, 1);
}

#[test]
fn shutdown_during_wait_returns_explicit_cancellation_error() {
    let rt = Arc::new(runtime());
    exec(&rt, "CREATE QUEUE qwait_cancel");
    exec(&rt, "QUEUE GROUP CREATE qwait_cancel workers");

    let canceler_rt = rt.clone();
    let registry = canceler_rt.queue_wait_registry();
    let canceler = thread::spawn(move || {
        thread::sleep(Duration::from_millis(60));
        registry.cancel_all();
    });

    let err = rt.exec_err("QUEUE READ qwait_cancel GROUP workers CONSUMER c1 COUNT 1 WAIT 5s");
    canceler.join().unwrap();

    let msg = format!("{err}");
    assert!(msg.contains("WAIT cancelled") || msg.contains("shutting down"));
    rt.queue_wait_registry().reset_cancelled();
}
