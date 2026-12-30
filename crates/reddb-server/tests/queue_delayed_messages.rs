#[path = "support/runtime_ext.rs"]
mod runtime_ext;
use reddb_server::RedDBRuntime;
use reddb_types::Value;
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
fn delayed_message_is_not_returned_by_read_before_due() {
    let rt = runtime();
    exec(&rt, "CREATE QUEUE qdelay_read");
    exec(&rt, "QUEUE GROUP CREATE qdelay_read workers");
    exec(&rt, "QUEUE PUSH qdelay_read 'late' DELAY 5s");
    let read = rt.exec("QUEUE READ qdelay_read GROUP workers CONSUMER c1 COUNT 1");
    assert!(read.result.records.is_empty());
}

#[test]
fn delayed_message_is_not_returned_by_pop_before_due() {
    let rt = runtime();
    exec(&rt, "CREATE QUEUE qdelay_pop");
    exec(&rt, "QUEUE PUSH qdelay_pop 'late' DELAY 5s");

    let pop = rt.exec("QUEUE POP qdelay_pop");
    assert!(pop.result.records.is_empty());
}

#[test]
fn immediate_message_is_still_deliverable_alongside_delayed_one() {
    let rt = runtime();
    exec(&rt, "CREATE QUEUE qdelay_mix");
    exec(&rt, "QUEUE GROUP CREATE qdelay_mix workers");
    exec(&rt, "QUEUE PUSH qdelay_mix 'now'");
    exec(&rt, "QUEUE PUSH qdelay_mix 'later' DELAY 10s");
    let read = rt.exec("QUEUE READ qdelay_mix GROUP workers CONSUMER c1 COUNT 10");
    assert_eq!(read.result.records.len(), 1);
}

#[test]
fn delayed_messages_do_not_hide_the_ones_behind_them() {
    let mut wrong = Vec::new();
    for create in [
        "CREATE QUEUE q",
        "CREATE QUEUE q LEASE_DURABILITY VOLATILE",
        "CREATE QUEUE q FANOUT",
        "CREATE QUEUE q FANOUT LEASE_DURABILITY VOLATILE",
    ] {
        for (delayed, count) in [(1, 1), (2, 1), (3, 1), (40, 1), (40, 3), (3000, 2)] {
            let rt = runtime();
            exec(&rt, create);
            exec(&rt, "QUEUE GROUP CREATE q workers");
            for _ in 0..delayed {
                exec(&rt, "QUEUE PUSH q 'late' DELAY 1h");
            }
            for message in ["a", "b", "c", "d"] {
                exec(&rt, &format!("QUEUE PUSH q '{message}'"));
            }
            let mut read = Vec::new();
            loop {
                let answer = rt.exec(&format!(
                    "QUEUE READ q GROUP workers CONSUMER c1 COUNT {count}"
                ));
                if answer.result.records.is_empty() {
                    break;
                }
                assert!(answer.result.records.len() <= count);
                read.extend(answer.result.records.iter().map(|record| {
                    record
                        .get("payload")
                        .and_then(|value| value.as_text())
                        .expect("")
                        .to_string()
                }));
            }
            if read != ["a", "b", "c", "d"] {
                wrong.push(format!(
                    "{create}, {delayed} delayed, COUNT {count}: {read:?}"
                ));
            }
        }
    }
    assert!(wrong.is_empty());
}

#[test]
fn delayed_message_becomes_deliverable_after_due() {
    let rt = runtime();
    exec(&rt, "CREATE QUEUE qdelay_due");
    exec(&rt, "QUEUE GROUP CREATE qdelay_due workers");
    exec(&rt, "QUEUE PUSH qdelay_due 'soon' DELAY 150ms");
    let read = rt.exec("QUEUE READ qdelay_due GROUP workers CONSUMER c1 COUNT 1");
    assert!(read.result.records.is_empty());

    thread::sleep(Duration::from_millis(220));
    let read = rt.exec("QUEUE READ qdelay_due GROUP workers CONSUMER c1 COUNT 1");
    assert_eq!(read.result.records.len(), 1);
}

#[test]
fn absolute_available_at_in_the_past_delivers_immediately() {
    let rt = runtime();
    exec(&rt, "CREATE QUEUE qdelay_past");
    exec(&rt, "QUEUE GROUP CREATE qdelay_past workers");
    exec(&rt, "QUEUE PUSH qdelay_past 'historic' AVAILABLE AT 1");
    let read = rt.exec("QUEUE READ qdelay_past GROUP workers CONSUMER c1 COUNT 1");
    assert_eq!(read.result.records.len(), 1);
}

#[test]
fn wait_wakes_when_delayed_message_becomes_due() {
    let rt = Arc::new(runtime());
    exec(&rt, "CREATE QUEUE qdelay_wait");
    exec(&rt, "QUEUE GROUP CREATE qdelay_wait workers");
    exec(&rt, "QUEUE PUSH qdelay_wait 'pending' DELAY 200ms");

    let started = Instant::now();
    let read = rt.exec("QUEUE READ qdelay_wait GROUP workers CONSUMER c1 COUNT 1 WAIT 5s");
    let elapsed = started.elapsed();

    assert_eq!(read.result.records.len(), 1);
    assert!(elapsed >= Duration::from_millis(180));
    assert!(elapsed < Duration::from_secs(2));
}

#[test]
fn projection_exposes_available_at_for_delayed_message() {
    let rt = runtime();
    exec(&rt, "CREATE QUEUE qdelay_proj");
    exec(&rt, "QUEUE PUSH qdelay_proj 'visible' DELAY 30s");
    let select = rt.exec("SELECT id, available_at, enqueued_at FROM QUEUE qdelay_proj");
    assert_eq!(select.result.records.len(), 1);
    let record = &select.result.records[0];
    let enqueued_at = record_field(record, "enqueued_at");
    let available_at = record_field(record, "available_at");
    assert!(available_at > enqueued_at);
}

fn record_field(
    record: &reddb_server::storage::query::unified::UnifiedRecord,
    column: &str,
) -> u64 {
    let value = record.get(column).unwrap_or_else(|| panic!("{column}"));
    match value {
        Value::UnsignedInteger(v) => *v,
        Value::Integer(v) => *v as u64,
        other => panic!("{column} {other:?}"),
    }
}
