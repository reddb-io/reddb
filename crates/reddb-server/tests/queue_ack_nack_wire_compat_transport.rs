//! Issue #717 — QueueLifecycle wire-compat bridge for ACK/NACK (tuple + delivery_id).

use reddb_server::runtime::impl_queue::TUPLE_DEPRECATION_EMITS;
use reddb_server::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;
use std::sync::atomic::{AtomicU64, Ordering};

fn with_queue(ddl: &str, queue: &str, f: impl FnOnce(&RedDBRuntime)) {
    static NEXT: AtomicU64 = AtomicU64::new(0x7170_0001);
    set_current_connection_id(NEXT.fetch_add(1, Ordering::Relaxed));
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots");
    rt.execute_query(ddl).expect(ddl);
    let grp = format!("QUEUE GROUP CREATE {queue} workers");
    rt.execute_query(&grp).expect(&grp);
    f(&rt);
    clear_current_connection_id();
}

fn enqueue_and_deliver(rt: &RedDBRuntime, queue: &str, payload: &str) -> (String, String) {
    rt.execute_query(&format!("QUEUE PUSH {queue} '{payload}'"))
        .expect("push");
    let read = rt
        .execute_query(&format!(
            "QUEUE READ {queue} GROUP workers CONSUMER worker1 COUNT 1"
        ))
        .expect("read")
        .result;
    assert_eq!(read.records.len(), 1);
    let message_id = match read.records[0].get("message_id") {
        Some(Value::Text(s)) => s.to_string(),
        other => panic!("expected message_id text, got {other:?}"),
    };
    let meta = rt
        .execute_query("SELECT * FROM red_queue_meta")
        .unwrap()
        .result;
    let delivery_id = meta
        .records
        .iter()
        .find_map(|row| {
            let rq = match row.get("queue") {
                Some(Value::Text(s)) => s.as_ref(),
                _ => return None,
            };
            let rm = match row.get("message_id") {
                Some(Value::UnsignedInteger(u)) => u.to_string(),
                Some(Value::Integer(i)) => i.to_string(),
                Some(Value::Text(s)) => s.to_string(),
                _ => return None,
            };
            (rq == queue && rm == message_id)
                .then(|| match row.get("delivery_id") {
                    Some(Value::Text(d)) => Some(d.to_string()),
                    _ => None,
                })
                .flatten()
        })
        .unwrap_or_else(|| panic!("missing delivery_id for ({queue}, {message_id})"));
    (message_id, delivery_id)
}

#[test]
fn ack_legacy_tuple_only_succeeds_and_emits_deprecation() {
    with_queue("CREATE QUEUE q_tuple", "q_tuple", |rt| {
        let (mid1, _) = enqueue_and_deliver(rt, "q_tuple", "job-1");
        let before = TUPLE_DEPRECATION_EMITS.load(Ordering::Relaxed);
        let res = rt
            .execute_query(&format!("QUEUE ACK q_tuple GROUP workers '{mid1}'"))
            .expect("tuple ACK succeeds");
        assert_eq!(res.affected_rows, 0);
        let after = TUPLE_DEPRECATION_EMITS.load(Ordering::Relaxed);
        assert_eq!(after - before, 1);

        let (mid2, _) = enqueue_and_deliver(rt, "q_tuple", "job-2");
        rt.execute_query(&format!("QUEUE ACK q_tuple GROUP workers '{mid2}'"))
            .expect("second tuple ACK succeeds");
        assert_eq!(TUPLE_DEPRECATION_EMITS.load(Ordering::Relaxed) - after, 0);
    });
}

#[test]
fn ack_delivery_id_only_succeeds_and_does_not_emit_deprecation() {
    with_queue("CREATE QUEUE q_did", "q_did", |rt| {
        let (_, did) = enqueue_and_deliver(rt, "q_did", "job-1");
        let before = TUPLE_DEPRECATION_EMITS.load(Ordering::Relaxed);
        rt.execute_query(&format!("QUEUE ACK q_did WITH delivery_id = '{did}'"))
            .expect("delivery_id ACK succeeds");
        assert_eq!(TUPLE_DEPRECATION_EMITS.load(Ordering::Relaxed) - before, 0);
    });
}

#[test]
fn ack_with_both_handles_resolves_via_delivery_id_and_ignores_tuple() {
    with_queue("CREATE QUEUE q_both", "q_both", |rt| {
        let (_, did) = enqueue_and_deliver(rt, "q_both", "job-1");
        rt.execute_query(&format!(
            "QUEUE ACK q_both GROUP bogus_group '9999999999' WITH delivery_id = '{did}'"
        ))
        .expect("delivery_id wins over the supplied tuple");
        let meta = rt
            .execute_query("SELECT * FROM red_queue_meta")
            .unwrap()
            .result;
        let still_pending = meta.records.iter().any(|row| {
            matches!(row.get("delivery_id"), Some(Value::Text(d)) if d.as_ref() == did.as_str())
        });
        assert!(!still_pending, "ACKed delivery must leave the pending set");
    });
}

#[test]
fn ack_stale_delivery_id_errors_instead_of_falling_back_to_tuple() {
    with_queue("CREATE QUEUE q_stale", "q_stale", |rt| {
        let (mid, did) = enqueue_and_deliver(rt, "q_stale", "job-1");
        rt.execute_query(&format!("QUEUE ACK q_stale WITH delivery_id = '{did}'"))
            .expect("first ACK clears delivery");
        let err = rt
            .execute_query(&format!(
                "QUEUE ACK q_stale GROUP workers '{mid}' WITH delivery_id = '{did}'"
            ))
            .expect_err("stale delivery_id must reject")
            .to_string();
        assert!(err.contains("delivery") && err.contains(&did), "got: {err}");
    });
}

#[test]
fn nack_legacy_tuple_only_succeeds_and_emits_deprecation() {
    with_queue(
        "CREATE QUEUE q_nack_tuple MAX_ATTEMPTS 5",
        "q_nack_tuple",
        |rt| {
            let (mid, _) = enqueue_and_deliver(rt, "q_nack_tuple", "job-1");
            let before = TUPLE_DEPRECATION_EMITS.load(Ordering::Relaxed);
            rt.execute_query(&format!("QUEUE NACK q_nack_tuple GROUP workers '{mid}'"))
                .expect("tuple NACK succeeds");
            assert_eq!(TUPLE_DEPRECATION_EMITS.load(Ordering::Relaxed) - before, 1);
        },
    );
}

#[test]
fn nack_delivery_id_only_succeeds_and_does_not_emit_deprecation() {
    with_queue(
        "CREATE QUEUE q_nack_did MAX_ATTEMPTS 5",
        "q_nack_did",
        |rt| {
            let (_, did) = enqueue_and_deliver(rt, "q_nack_did", "job-1");
            let before = TUPLE_DEPRECATION_EMITS.load(Ordering::Relaxed);
            rt.execute_query(&format!("QUEUE NACK q_nack_did WITH delivery_id = '{did}'"))
                .expect("delivery_id NACK succeeds");
            assert_eq!(TUPLE_DEPRECATION_EMITS.load(Ordering::Relaxed) - before, 0);
        },
    );
}

#[test]
fn nack_stale_delivery_id_errors() {
    with_queue(
        "CREATE QUEUE q_nack_stale MAX_ATTEMPTS 5",
        "q_nack_stale",
        |rt| {
            let (_, did) = enqueue_and_deliver(rt, "q_nack_stale", "job-1");
            rt.execute_query(&format!(
                "QUEUE ACK q_nack_stale WITH delivery_id = '{did}'"
            ))
            .expect("clear the delivery via ACK first");
            let err = rt
                .execute_query(&format!(
                    "QUEUE NACK q_nack_stale WITH delivery_id = '{did}'"
                ))
                .expect_err("stale delivery_id NACK must reject");
            assert!(err.to_string().contains("delivery"), "got: {err:?}");
        },
    );
}

#[test]
fn ack_nack_refuses_when_neither_handle_supplied() {
    with_queue("CREATE QUEUE q_refuse", "q_refuse", |rt| {
        assert!(rt.execute_query("QUEUE ACK q_refuse").is_err());
        assert!(rt.execute_query("QUEUE NACK q_refuse").is_err());
    });
}
