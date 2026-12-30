#[path = "support/runtime_ext.rs"]
mod runtime_ext;
use reddb_server::RedDBRuntime;
use runtime_ext::RuntimeTestExt;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

fn runtime() -> RedDBRuntime {
    RedDBRuntime::in_memory().expect("")
}

fn exec(rt: &RedDBRuntime, sql: &str) {
    rt.exec(sql);
}

fn count_for(samples: &[((String, String), u64)], queue: &str) -> u64 {
    samples
        .iter()
        .filter(|((_, q), _)| q == queue)
        .map(|(_, n)| *n)
        .sum()
}

#[test]
fn timeout_path_increments_started_and_timed_out_with_histogram_sample() {
    let rt = runtime();
    exec(&rt, "CREATE QUEUE qwt_timeout");
    exec(&rt, "QUEUE GROUP CREATE qwt_timeout workers");
    let read = rt.exec("QUEUE READ qwt_timeout GROUP workers CONSUMER c1 COUNT 1 WAIT 120ms");
    assert!(read.result.records.is_empty());

    let snap = rt.queue_telemetry_snapshot();
    assert_eq!(count_for(&snap.wait_started, "qwt_timeout"), 1);
    assert_eq!(count_for(&snap.wait_timed_out, "qwt_timeout"), 1);
    assert_eq!(count_for(&snap.wait_woken, "qwt_timeout"), 0);
    assert_eq!(count_for(&snap.wait_cancelled, "qwt_timeout"), 0);

    let hist: BTreeMap<_, _> = snap
        .wait_duration
        .iter()
        .map(|((s, q), h)| ((s.clone(), q.clone()), h.clone()))
        .collect();
    let h = hist
        .iter()
        .find(|((_, q), _)| q == "qwt_timeout")
        .map(|(_, h)| h)
        .expect("");
    assert_eq!(h.count, 1);
    assert_eq!(h.bucket_counts[0], 0);
    assert_eq!(h.bucket_counts[3], 1);
    assert!(h.sum_ms >= 100 && h.sum_ms < 5_000);
}

#[test]
fn wake_path_increments_woken_counter_and_histogram() {
    let rt = Arc::new(runtime());
    exec(&rt, "CREATE QUEUE qwt_wake");
    exec(&rt, "QUEUE GROUP CREATE qwt_wake workers");

    let producer_rt = rt.clone();
    let producer = thread::spawn(move || {
        thread::sleep(Duration::from_millis(80));
        exec(&producer_rt, "QUEUE PUSH qwt_wake 'hi'");
    });

    let read = rt.exec("QUEUE READ qwt_wake GROUP workers CONSUMER c1 COUNT 1 WAIT 5s");
    producer.join().unwrap();
    assert_eq!(read.result.records.len(), 1);

    let snap = rt.queue_telemetry_snapshot();
    assert_eq!(count_for(&snap.wait_started, "qwt_wake"), 1);
    assert_eq!(count_for(&snap.wait_woken, "qwt_wake"), 1);
    assert_eq!(count_for(&snap.wait_timed_out, "qwt_wake"), 0);
    assert_eq!(count_for(&snap.wait_cancelled, "qwt_wake"), 0);

    let h = snap
        .wait_duration
        .iter()
        .find(|((_, q), _)| q == "qwt_wake")
        .map(|(_, h)| h.clone())
        .expect("");
    assert_eq!(h.count, 1);
}

#[test]
fn cancellation_path_increments_cancelled_counter() {
    let rt = Arc::new(runtime());
    exec(&rt, "CREATE QUEUE qwt_cancel");
    exec(&rt, "QUEUE GROUP CREATE qwt_cancel workers");

    let canceler_rt = rt.clone();
    let registry = canceler_rt.queue_wait_registry();
    let canceler = thread::spawn(move || {
        thread::sleep(Duration::from_millis(80));
        registry.cancel_all();
    });

    let err = rt.exec_err("QUEUE READ qwt_cancel GROUP workers CONSUMER c1 COUNT 1 WAIT 5s");
    canceler.join().unwrap();
    assert!(format!("{err}").to_lowercase().contains("wait"));

    let snap = rt.queue_telemetry_snapshot();
    assert_eq!(count_for(&snap.wait_started, "qwt_cancel"), 1);
    assert_eq!(count_for(&snap.wait_cancelled, "qwt_cancel"), 1);
    assert_eq!(count_for(&snap.wait_woken, "qwt_cancel"), 0);
    assert_eq!(count_for(&snap.wait_timed_out, "qwt_cancel"), 0);

    let h = snap
        .wait_duration
        .iter()
        .find(|((_, q), _)| q == "qwt_cancel")
        .map(|(_, h)| h.clone())
        .expect("");
    assert_eq!(h.count, 1);
    rt.queue_wait_registry().reset_cancelled();
}

#[test]
fn immediate_read_does_not_increment_wait_counters() {
    let rt = runtime();
    exec(&rt, "CREATE QUEUE qwt_imm");
    exec(&rt, "QUEUE GROUP CREATE qwt_imm workers");
    exec(&rt, "QUEUE PUSH qwt_imm 'ready'");
    let read = rt.exec("QUEUE READ qwt_imm GROUP workers CONSUMER c1 COUNT 1 WAIT 5s");
    assert_eq!(read.result.records.len(), 1);

    let snap = rt.queue_telemetry_snapshot();
    assert_eq!(count_for(&snap.wait_started, "qwt_imm"), 0);
    assert_eq!(count_for(&snap.wait_woken, "qwt_imm"), 0);
    assert_eq!(count_for(&snap.wait_timed_out, "qwt_imm"), 0);
    assert_eq!(count_for(&snap.wait_cancelled, "qwt_imm"), 0);
}

#[test]
fn normal_wait_outcomes_do_not_emit_operator_events() {
    let wait_fn_source = read_wait_function_source();
    assert!(!wait_fn_source.contains("OperatorEvent"));
    assert!(!wait_fn_source.contains("emit_global"));
    assert!(!wait_fn_source.contains("AuditValue"));
    let rt = Arc::new(runtime());
    exec(&rt, "CREATE QUEUE qwt_audit");
    exec(&rt, "QUEUE GROUP CREATE qwt_audit workers");

    let _ = rt.exec("QUEUE READ qwt_audit GROUP workers CONSUMER c1 COUNT 1 WAIT 80ms");

    let producer_rt = rt.clone();
    let producer = thread::spawn(move || {
        thread::sleep(Duration::from_millis(40));
        exec(&producer_rt, "QUEUE PUSH qwt_audit 'go'");
    });
    let _ = rt.exec("QUEUE READ qwt_audit GROUP workers CONSUMER c1 COUNT 1 WAIT 5s");
    producer.join().unwrap();
    exec(&rt, "CREATE QUEUE qwt_audit_cancel");
    exec(&rt, "QUEUE GROUP CREATE qwt_audit_cancel workers");
    let canceler_rt = rt.clone();
    let canceler = thread::spawn(move || {
        thread::sleep(Duration::from_millis(40));
        canceler_rt.queue_wait_registry().cancel_all();
    });
    let _ = rt.exec_err("QUEUE READ qwt_audit_cancel GROUP workers CONSUMER c1 COUNT 1 WAIT 5s");
    canceler.join().unwrap();
    rt.queue_wait_registry().reset_cancelled();
}

fn read_wait_function_source() -> String {
    let manifest = std::env::var("CARGO_MANIFEST_DIR").expect("");
    let path = std::path::Path::new(&manifest).join("src/runtime/impl_queue.rs");
    let source =
        std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {}: {}", path.display(), e));
    let needle = "fn group_read_with_optional_wait";
    let start = source.find(needle).unwrap_or_else(|| panic!("{needle}"));
    let after_sig = &source[start..];
    let open = after_sig.find('{').expect("");
    let mut depth = 0i32;
    let mut end = open;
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
    after_sig[..end].to_string()
}
