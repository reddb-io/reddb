use reddb_server::runtime::impl_queue::TUPLE_DEPRECATION_EMITS;
use reddb_server::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;
use std::sync::atomic::{AtomicU64, Ordering};

static EMISSION_GUARD: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn fresh_connection_id() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(0x7170_0001);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

fn runtime() -> RedDBRuntime {
    RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots")
}

fn exec(rt: &RedDBRuntime, sql: &str) {
    rt.execute_query(sql)
        .unwrap_or_else(|err| panic!("{sql}: {err:?}"));
}

fn enqueue_and_deliver(
    rt: &RedDBRuntime,
    queue: &str,
    group: &str,
    consumer: &str,
    payload: &str,
) -> (String, String) {
    exec(rt, &format!("QUEUE PUSH {queue} '{payload}'"));
    let read = rt
        .execute_query(&format!(
            "QUEUE READ {queue} GROUP {group} CONSUMER {consumer} COUNT 1"
        ))
        .expect("read")
        .result;
    assert_eq!(read.records.len(), 1, "read returned a delivery");
    let message_id = match read.records[0].get("message_id") {
        Some(Value::Text(s)) => s.to_string(),
        other => panic!("expected message_id text, got {other:?}"),
    };

    let delivery_id = lookup_delivery_id(rt, queue, &message_id, group);
    (message_id, delivery_id)
}

fn lookup_delivery_id(rt: &RedDBRuntime, queue: &str, message_id: &str, _group: &str) -> String {
    let meta = rt
        .execute_query("SELECT * FROM red_queue_meta")
        .expect("scan red_queue_meta")
        .result;
    for row in &meta.records {
        let row_queue = match row.get("queue") {
            Some(Value::Text(s)) => s.to_string(),
            _ => continue,
        };
        let row_mid = match row.get("message_id") {
            Some(Value::UnsignedInteger(u)) => u.to_string(),
            Some(Value::Integer(i)) => i.to_string(),
            Some(Value::Text(s)) => s.to_string(),
            _ => continue,
        };
        if row_queue == queue && row_mid == message_id {
            if let Some(Value::Text(d)) = row.get("delivery_id") {
                return d.to_string();
            }
        }
    }
    panic!("no lifecycle pending row with delivery_id found for ({queue}, {message_id})")
}

#[test]
fn ack_legacy_tuple_only_succeeds_and_emits_deprecation() {
    let conn = fresh_connection_id();
    set_current_connection_id(conn);
    let rt = runtime();
    exec(&rt, "CREATE QUEUE q_tuple");
    exec(&rt, "QUEUE GROUP CREATE q_tuple workers");
    let (message_id, _delivery_id) =
        enqueue_and_deliver(&rt, "q_tuple", "workers", "worker1", "job-1");

    let _guard = EMISSION_GUARD.lock().unwrap_or_else(|e| e.into_inner());
    let before = TUPLE_DEPRECATION_EMITS.load(Ordering::Relaxed);
    let res = rt
        .execute_query(&format!("QUEUE ACK q_tuple GROUP workers '{message_id}'"))
        .expect("tuple ACK succeeds");
    assert_eq!(res.affected_rows, 0);
    let after = TUPLE_DEPRECATION_EMITS.load(Ordering::Relaxed);
    assert_eq!(
        after - before,
        1,
        "tuple ACK must emit one deprecation log line"
    );

    let (message_id_2, _) = enqueue_and_deliver(&rt, "q_tuple", "workers", "worker1", "job-2");
    rt.execute_query(&format!("QUEUE ACK q_tuple GROUP workers '{message_id_2}'"))
        .expect("second tuple ACK succeeds");
    let after_2 = TUPLE_DEPRECATION_EMITS.load(Ordering::Relaxed);
    assert_eq!(
        after_2 - after,
        0,
        "rate-limited cooldown suppresses second emission in same (conn, queue)"
    );

    clear_current_connection_id();
}

#[test]
fn ack_delivery_id_only_succeeds_and_does_not_emit_deprecation() {
    let conn = fresh_connection_id();
    set_current_connection_id(conn);
    let rt = runtime();
    exec(&rt, "CREATE QUEUE q_did");
    exec(&rt, "QUEUE GROUP CREATE q_did workers");
    let (_message_id, delivery_id) =
        enqueue_and_deliver(&rt, "q_did", "workers", "worker1", "job-1");

    let _guard = EMISSION_GUARD.lock().unwrap_or_else(|e| e.into_inner());
    let before = TUPLE_DEPRECATION_EMITS.load(Ordering::Relaxed);
    rt.execute_query(&format!(
        "QUEUE ACK q_did WITH delivery_id = '{delivery_id}'"
    ))
    .expect("delivery_id ACK succeeds");
    let after = TUPLE_DEPRECATION_EMITS.load(Ordering::Relaxed);
    assert_eq!(
        after - before,
        0,
        "delivery_id-only path must NOT emit deprecation"
    );

    clear_current_connection_id();
}

#[test]
fn ack_with_both_handles_resolves_via_delivery_id_and_ignores_tuple() {
    let conn = fresh_connection_id();
    set_current_connection_id(conn);
    let rt = runtime();
    exec(&rt, "CREATE QUEUE q_both");
    exec(&rt, "QUEUE GROUP CREATE q_both workers");
    let (_message_id, delivery_id) =
        enqueue_and_deliver(&rt, "q_both", "workers", "worker1", "job-1");

    rt.execute_query(&format!(
        "QUEUE ACK q_both GROUP bogus_group '9999999999' WITH delivery_id = '{delivery_id}'"
    ))
    .expect("delivery_id wins over the supplied tuple");

    let meta = rt
        .execute_query("SELECT * FROM red_queue_meta")
        .expect("scan meta")
        .result;
    let still_pending = meta.records.iter().any(|row| {
        matches!(row.get("delivery_id"), Some(Value::Text(d)) if d.as_ref() == delivery_id.as_str())
    });
    assert!(!still_pending, "ACKed delivery must leave the pending set");

    clear_current_connection_id();
}

#[test]
fn ack_stale_delivery_id_errors_instead_of_falling_back_to_tuple() {
    let conn = fresh_connection_id();
    set_current_connection_id(conn);
    let rt = runtime();
    exec(&rt, "CREATE QUEUE q_stale");
    exec(&rt, "QUEUE GROUP CREATE q_stale workers");
    let (message_id, delivery_id) =
        enqueue_and_deliver(&rt, "q_stale", "workers", "worker1", "job-1");

    rt.execute_query(&format!(
        "QUEUE ACK q_stale WITH delivery_id = '{delivery_id}'"
    ))
    .expect("first ACK clears delivery");

    let err = rt
        .execute_query(&format!(
            "QUEUE ACK q_stale GROUP workers '{message_id}' WITH delivery_id = '{delivery_id}'"
        ))
        .expect_err("stale delivery_id must reject");
    let msg = err.to_string();
    assert!(
        msg.contains("delivery") && msg.contains(&delivery_id),
        "expected delivery error mentioning the stale id, got: {msg}"
    );

    clear_current_connection_id();
}

#[test]
fn nack_legacy_tuple_only_succeeds_and_emits_deprecation() {
    let conn = fresh_connection_id();
    set_current_connection_id(conn);
    let rt = runtime();
    exec(&rt, "CREATE QUEUE q_nack_tuple MAX_ATTEMPTS 5");
    exec(&rt, "QUEUE GROUP CREATE q_nack_tuple workers");
    let (message_id, _) = enqueue_and_deliver(&rt, "q_nack_tuple", "workers", "worker1", "job-1");

    let _guard = EMISSION_GUARD.lock().unwrap_or_else(|e| e.into_inner());
    let before = TUPLE_DEPRECATION_EMITS.load(Ordering::Relaxed);
    rt.execute_query(&format!(
        "QUEUE NACK q_nack_tuple GROUP workers '{message_id}'"
    ))
    .expect("tuple NACK succeeds");
    let after = TUPLE_DEPRECATION_EMITS.load(Ordering::Relaxed);
    assert_eq!(
        after - before,
        1,
        "tuple NACK must emit one deprecation log line"
    );

    clear_current_connection_id();
}

#[test]
fn nack_delivery_id_only_succeeds_and_does_not_emit_deprecation() {
    let conn = fresh_connection_id();
    set_current_connection_id(conn);
    let rt = runtime();
    exec(&rt, "CREATE QUEUE q_nack_did MAX_ATTEMPTS 5");
    exec(&rt, "QUEUE GROUP CREATE q_nack_did workers");
    let (_message_id, delivery_id) =
        enqueue_and_deliver(&rt, "q_nack_did", "workers", "worker1", "job-1");

    let _guard = EMISSION_GUARD.lock().unwrap_or_else(|e| e.into_inner());
    let before = TUPLE_DEPRECATION_EMITS.load(Ordering::Relaxed);
    rt.execute_query(&format!(
        "QUEUE NACK q_nack_did WITH delivery_id = '{delivery_id}'"
    ))
    .expect("delivery_id NACK succeeds");
    let after = TUPLE_DEPRECATION_EMITS.load(Ordering::Relaxed);
    assert_eq!(after - before, 0, "delivery_id-only NACK must not emit");

    clear_current_connection_id();
}

#[test]
fn nack_stale_delivery_id_errors() {
    let conn = fresh_connection_id();
    set_current_connection_id(conn);
    let rt = runtime();
    exec(&rt, "CREATE QUEUE q_nack_stale MAX_ATTEMPTS 5");
    exec(&rt, "QUEUE GROUP CREATE q_nack_stale workers");
    let (_message_id, delivery_id) =
        enqueue_and_deliver(&rt, "q_nack_stale", "workers", "worker1", "job-1");

    rt.execute_query(&format!(
        "QUEUE ACK q_nack_stale WITH delivery_id = '{delivery_id}'"
    ))
    .expect("clear the delivery via ACK first");

    let err = rt
        .execute_query(&format!(
            "QUEUE NACK q_nack_stale WITH delivery_id = '{delivery_id}'"
        ))
        .expect_err("stale delivery_id NACK must reject");
    assert!(
        err.to_string().contains("delivery"),
        "expected delivery error, got: {err:?}"
    );

    clear_current_connection_id();
}

#[test]
fn ack_nack_refuses_when_neither_handle_supplied() {
    let conn = fresh_connection_id();
    set_current_connection_id(conn);
    let rt = runtime();
    exec(&rt, "CREATE QUEUE q_refuse");
    exec(&rt, "QUEUE GROUP CREATE q_refuse workers");

    assert!(rt.execute_query("QUEUE ACK q_refuse").is_err());
    assert!(rt.execute_query("QUEUE NACK q_refuse").is_err());

    clear_current_connection_id();
}
