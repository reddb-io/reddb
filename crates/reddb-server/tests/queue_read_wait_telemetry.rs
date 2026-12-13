//! Slice D of PRD #718 — issue #729 queue wait telemetry.

use reddb_server::{RedDBOptions, RedDBRuntime};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

fn setup(queue: &str) -> Arc<RedDBRuntime> {
    let rt =
        Arc::new(RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots"));
    exec(&rt, &format!("CREATE QUEUE {queue}"));
    exec(&rt, &format!("QUEUE GROUP CREATE {queue} workers"));
    rt
}

fn exec(rt: &RedDBRuntime, sql: &str) {
    rt.execute_query(sql)
        .unwrap_or_else(|err| panic!("{sql}: {err:?}"));
}

fn count_for(samples: &[((String, String), u64)], queue: &str) -> u64 {
    samples
        .iter()
        .filter(|((_, q), _)| q == queue)
        .map(|(_, n)| *n)
        .sum()
}

fn assert_wait_counts(rt: &RedDBRuntime, queue: &str, expected: (u64, u64, u64, u64)) {
    let snap = rt.queue_telemetry_snapshot();
    assert_eq!(
        (
            count_for(&snap.wait_started, queue),
            count_for(&snap.wait_woken, queue),
            count_for(&snap.wait_timed_out, queue),
            count_for(&snap.wait_cancelled, queue),
        ),
        expected,
        "wait counts for {queue}"
    );
}

#[test]
fn timeout_path_increments_started_and_timed_out_with_histogram_sample() {
    let rt = setup("qwt_timeout");
    let read = rt
        .execute_query("QUEUE READ qwt_timeout GROUP workers CONSUMER c1 COUNT 1 WAIT 120ms")
        .expect("read");
    assert!(read.result.records.is_empty());
    assert_wait_counts(&rt, "qwt_timeout", (1, 0, 1, 0));

    let snap = rt.queue_telemetry_snapshot();
    let h = snap
        .wait_duration
        .iter()
        .find(|((_, q), _)| q == "qwt_timeout")
        .map(|(_, h)| h)
        .expect("histogram bucket present");
    assert_eq!(h.count, 1);
    assert_eq!(h.bucket_counts[0], 0, "buckets={:?}", h.bucket_counts);
    assert_eq!(h.bucket_counts[3], 1, "buckets={:?}", h.bucket_counts);
    assert!(h.sum_ms >= 100 && h.sum_ms < 5_000, "sum_ms={}", h.sum_ms);
}

#[test]
fn wake_path_increments_woken_counter_and_histogram() {
    let rt = setup("qwt_wake");
    let producer_rt = rt.clone();
    let producer = thread::spawn(move || {
        thread::sleep(Duration::from_millis(80));
        exec(&producer_rt, "QUEUE PUSH qwt_wake 'hi'");
    });
    let read = rt
        .execute_query("QUEUE READ qwt_wake GROUP workers CONSUMER c1 COUNT 1 WAIT 5s")
        .expect("read");
    producer.join().unwrap();
    assert_eq!(read.result.records.len(), 1);
    assert_wait_counts(&rt, "qwt_wake", (1, 1, 0, 0));

    let snap = rt.queue_telemetry_snapshot();
    let h = snap
        .wait_duration
        .iter()
        .find(|((_, q), _)| q == "qwt_wake")
        .expect("histogram present");
    assert_eq!(h.1.count, 1);
}

#[test]
fn cancellation_path_increments_cancelled_counter() {
    let rt = setup("qwt_cancel");
    let registry = rt.queue_wait_registry();
    let canceler = thread::spawn(move || {
        thread::sleep(Duration::from_millis(80));
        registry.cancel_all();
    });
    let err = rt
        .execute_query("QUEUE READ qwt_cancel GROUP workers CONSUMER c1 COUNT 1 WAIT 5s")
        .expect_err("cancellation surfaces as Err");
    canceler.join().unwrap();
    assert!(format!("{err}").to_lowercase().contains("wait"));
    assert_wait_counts(&rt, "qwt_cancel", (1, 0, 0, 1));

    let snap = rt.queue_telemetry_snapshot();
    let h = snap
        .wait_duration
        .iter()
        .find(|((_, q), _)| q == "qwt_cancel")
        .expect("histogram present");
    assert_eq!(h.1.count, 1);
    rt.queue_wait_registry().reset_cancelled();
}

#[test]
fn immediate_read_does_not_increment_wait_counters() {
    let rt = setup("qwt_imm");
    exec(&rt, "QUEUE PUSH qwt_imm 'ready'");
    let read = rt
        .execute_query("QUEUE READ qwt_imm GROUP workers CONSUMER c1 COUNT 1 WAIT 5s")
        .expect("read");
    assert_eq!(read.result.records.len(), 1);
    assert_wait_counts(&rt, "qwt_imm", (0, 0, 0, 0));
}

#[test]
fn normal_wait_outcomes_do_not_emit_operator_events() {
    let path = std::path::Path::new(&std::env::var("CARGO_MANIFEST_DIR").unwrap())
        .join("src/runtime/impl_queue.rs");
    let source = std::fs::read_to_string(&path).unwrap();
    let after_sig = &source[source.find("fn group_read_with_optional_wait").unwrap()..];
    let open = after_sig.find('{').unwrap();
    let (mut depth, mut end) = (0i32, open);
    for (i, ch) in after_sig[open..].char_indices() {
        match ch {
            '{' => depth += 1,
            '}' => {
                depth -= 1;
                if depth == 0 {
                    end = open + i + 1;
                    break;
                }
            }
            _ => {}
        }
    }
    let body = &after_sig[..end];
    for forbidden in ["OperatorEvent", "emit_global", "AuditValue"] {
        assert!(!body.contains(forbidden), "must not reference {forbidden}");
    }

    let rt = setup("qwt_audit");
    let _ = rt
        .execute_query("QUEUE READ qwt_audit GROUP workers CONSUMER c1 COUNT 1 WAIT 80ms")
        .expect("timeout read");

    let producer_rt = rt.clone();
    let producer = thread::spawn(move || {
        thread::sleep(Duration::from_millis(40));
        exec(&producer_rt, "QUEUE PUSH qwt_audit 'go'");
    });
    let _ = rt
        .execute_query("QUEUE READ qwt_audit GROUP workers CONSUMER c1 COUNT 1 WAIT 5s")
        .expect("wake read");
    producer.join().unwrap();

    exec(&rt, "CREATE QUEUE qwt_audit_cancel");
    exec(&rt, "QUEUE GROUP CREATE qwt_audit_cancel workers");
    let canceler_rt = rt.clone();
    let canceler = thread::spawn(move || {
        thread::sleep(Duration::from_millis(40));
        canceler_rt.queue_wait_registry().cancel_all();
    });
    let _ = rt
        .execute_query("QUEUE READ qwt_audit_cancel GROUP workers CONSUMER c1 COUNT 1 WAIT 5s")
        .expect_err("cancellation surfaces as Err");
    canceler.join().unwrap();
    rt.queue_wait_registry().reset_cancelled();
}
