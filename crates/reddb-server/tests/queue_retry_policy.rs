//! Issue #723 — Queue retry policy and NACK delay override.
//!
//! Acceptance through the runtime so all transports inherit the
//! behaviour by construction:
//!
//! - `CREATE QUEUE ... RETRY_DELAY <duration>` persists a default
//!   retry delay applied to NACK-requeued messages.
//! - `ALTER QUEUE ... SET RETRY_DELAY <duration>` updates the default.
//! - `QUEUE NACK ... WITH DELAY <duration>` overrides per-failure.
//! - The override requires a write-capable role; `Role::Read` is rejected.
//! - Max-attempts → DLQ / drop semantics are preserved.
//! - The default retry delay survives a save-then-reload cycle.

use reddb_server::auth::Role;
use reddb_server::runtime::mvcc::{clear_current_auth_identity, set_current_auth_identity};
use reddb_server::{RedDBOptions, RedDBRuntime};
use std::thread;
use std::time::Duration;

fn runtime() -> RedDBRuntime {
    RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots")
}

fn exec(rt: &RedDBRuntime, sql: &str) {
    rt.execute_query(sql)
        .unwrap_or_else(|err| panic!("{sql}: {err:?}"));
}

fn read_one_message_id(rt: &RedDBRuntime, sql: &str) -> Option<String> {
    let result = rt
        .execute_query(sql)
        .unwrap_or_else(|err| panic!("{sql}: {err:?}"));
    result
        .result
        .records
        .first()
        .and_then(|rec| rec.get("message_id"))
        .map(|v| format!("{v:?}"))
}

fn text_value(record: &reddb_server::storage::query::UnifiedRecord, column: &str) -> String {
    match record.get(column) {
        Some(reddb_types::Value::Text(value)) => value.to_string(),
        Some(reddb_types::Value::UnsignedInteger(value)) => value.to_string(),
        Some(reddb_types::Value::Integer(value)) => value.to_string(),
        other => panic!("expected text-like value for {column}, got {other:?}"),
    }
}

/// Pull the `message_id` of a single delivered record as the textual
/// form the wire serializer would produce. The runtime stores message
/// ids as `EntityId`; we only need a stable handle to NACK against.
fn delivered_message_id(rt: &RedDBRuntime, queue: &str, group: &str) -> String {
    let sql = format!("QUEUE READ {queue} GROUP {group} CONSUMER c1 COUNT 1");
    let result = rt
        .execute_query(&sql)
        .unwrap_or_else(|err| panic!("{sql}: {err:?}"));
    let record = result
        .result
        .records
        .first()
        .unwrap_or_else(|| panic!("expected a delivery from {sql}"));
    let value = record
        .get("message_id")
        .unwrap_or_else(|| panic!("delivered record missing 'message_id': {record:?}"));
    match value {
        reddb_types::Value::Text(s) => s.to_string(),
        reddb_types::Value::UnsignedInteger(v) => v.to_string(),
        reddb_types::Value::Integer(v) => v.to_string(),
        other => panic!("unexpected message_id value: {other:?}"),
    }
}

#[test]
fn a_work_queue_counts_each_delivery_once_even_after_nack() {
    for limit in [1, 3, 5] {
        for with_dlq in [false, true] {
            for (durability, restart) in [
                ("", false),
                ("LEASE_DURABILITY VOLATILE", false),
                ("", true),
            ] {
                let dir = tempfile::tempdir().expect("queue directory");
                let open = || {
                    RedDBRuntime::with_options(RedDBOptions::persistent(
                        dir.path().join("jobs.rdb"),
                    ))
                    .expect("open persistent queue")
                };
                let mut rt = if restart { open() } else { runtime() };
                let target = if with_dlq { "WITH DLQ failed_jobs" } else { "" };
                let create =
                    format!("CREATE QUEUE jobs WORK {durability} MAX_ATTEMPTS {limit} {target}");
                exec(&rt, &create);
                exec(&rt, "QUEUE GROUP CREATE jobs workers");
                exec(&rt, "QUEUE PUSH jobs 'job'");
                let read = "QUEUE READ jobs GROUP workers CONSUMER w COUNT 1";
                for attempt in 1..=limit {
                    let result = rt.execute_query(read).expect("read");
                    let rows = result.result.records;
                    assert_eq!(rows.len(), 1, "{create}, delivery {attempt}");
                    assert_eq!(
                        text_value(&rows[0], "delivery_count"),
                        attempt.to_string(),
                        "{create}"
                    );
                    assert_eq!(text_value(&rows[0], "payload"), "job");
                    let id = text_value(&rows[0], "delivery_id");
                    exec(&rt, &format!("QUEUE NACK jobs WITH delivery_id = '{id}'"));
                    if restart {
                        rt.flush().expect("flush after NACK");
                        drop(rt);
                        rt = open();
                    }
                    if with_dlq {
                        let dead = rt
                            .execute_query("QUEUE PEEK failed_jobs 2")
                            .expect("peek DLQ");
                        assert_eq!(
                            dead.result.records.len(),
                            usize::from(attempt == limit),
                            "{create}, after {attempt}, restart={restart}"
                        );
                        if attempt == limit {
                            assert_eq!(text_value(&dead.result.records[0], "payload"), "job");
                        }
                    }
                }
                assert!(
                    rt.execute_query(read)
                        .expect("exhausted")
                        .result
                        .records
                        .is_empty(),
                    "{create}"
                );
                let len = rt.execute_query("QUEUE LEN jobs").expect("length");
                assert_eq!(text_value(&len.result.records[0], "len"), "0", "{create}");
            }
        }
    }
}

#[test]
fn default_retry_delay_defers_requeue_after_nack() {
    let rt = runtime();
    exec(
        &rt,
        "CREATE QUEUE qretry_default RETRY_DELAY 500ms MAX_ATTEMPTS 5",
    );
    exec(&rt, "QUEUE GROUP CREATE qretry_default workers");
    exec(&rt, "QUEUE PUSH qretry_default 'payload-1'");

    let mid = delivered_message_id(&rt, "qretry_default", "workers");
    exec(
        &rt,
        &format!("QUEUE NACK qretry_default GROUP workers '{mid}'"),
    );

    // Immediately after NACK the message must not be redeliverable —
    // the default RETRY_DELAY pushed its availability into the future.
    let after = rt
        .execute_query("QUEUE READ qretry_default GROUP workers CONSUMER c1 COUNT 1")
        .expect("read");
    assert!(
        after.result.records.is_empty(),
        "default RETRY_DELAY should defer requeued message, got {:?}",
        after.result.records
    );

    // After the delay elapses the message is delivered again.
    thread::sleep(Duration::from_millis(650));
    let later = rt
        .execute_query("QUEUE READ qretry_default GROUP workers CONSUMER c1 COUNT 1")
        .expect("read");
    assert_eq!(
        later.result.records.len(),
        1,
        "message should be re-delivered after RETRY_DELAY elapses, got {:?}",
        later.result.records
    );
}

#[test]
fn retry_delay_keeps_ordering_key_blocked_after_nack() {
    let rt = runtime();
    exec(
        &rt,
        "CREATE QUEUE qretry_keyed RETRY_DELAY 500ms MAX_ATTEMPTS 5",
    );
    exec(&rt, "QUEUE GROUP CREATE qretry_keyed workers");
    exec(&rt, "QUEUE PUSH qretry_keyed 'payload-1' KEY 'account-7'");
    exec(&rt, "QUEUE PUSH qretry_keyed 'payload-2' KEY 'account-7'");

    let mid = delivered_message_id(&rt, "qretry_keyed", "workers");
    exec(
        &rt,
        &format!("QUEUE NACK qretry_keyed GROUP workers '{mid}'"),
    );

    let early = rt
        .execute_query("QUEUE READ qretry_keyed GROUP workers CONSUMER c1 COUNT 1")
        .expect("read");
    assert!(
        early.result.records.is_empty(),
        "same-key message must not overtake delayed retry, got {:?}",
        early.result.records
    );

    thread::sleep(Duration::from_millis(650));
    let later = rt
        .execute_query("QUEUE READ qretry_keyed GROUP workers CONSUMER c1 COUNT 1")
        .expect("read");
    assert_eq!(
        later.result.records.len(),
        1,
        "failed message should be re-delivered after RETRY_DELAY elapses",
    );
}

#[test]
fn nack_delay_override_takes_precedence_over_queue_default() {
    let rt = runtime();
    exec(
        &rt,
        "CREATE QUEUE qretry_override RETRY_DELAY 10ms MAX_ATTEMPTS 5",
    );
    exec(&rt, "QUEUE GROUP CREATE qretry_override workers");
    exec(&rt, "QUEUE PUSH qretry_override 'payload-1'");

    let mid = delivered_message_id(&rt, "qretry_override", "workers");
    // Override with a much larger delay than the queue default. The
    // override must win: the queue default would let the next read
    // succeed within ~50ms, but a 1s override must keep it pending.
    exec(
        &rt,
        &format!("QUEUE NACK qretry_override GROUP workers '{mid}' WITH DELAY 1s"),
    );

    thread::sleep(Duration::from_millis(150));
    let early = rt
        .execute_query("QUEUE READ qretry_override GROUP workers CONSUMER c1 COUNT 1")
        .expect("read");
    assert!(
        early.result.records.is_empty(),
        "NACK WITH DELAY 1s must override queue default 10ms, got {:?}",
        early.result.records
    );
}

#[test]
fn nack_delay_override_is_rejected_for_read_only_identity() {
    let rt = runtime();
    exec(&rt, "CREATE QUEUE qretry_unauth");
    exec(&rt, "QUEUE GROUP CREATE qretry_unauth workers");
    exec(&rt, "QUEUE PUSH qretry_unauth 'payload-1'");

    let mid = delivered_message_id(&rt, "qretry_unauth", "workers");

    set_current_auth_identity("alice".to_string(), Role::Read);
    let err = rt
        .execute_query(&format!(
            "QUEUE NACK qretry_unauth GROUP workers '{mid}' WITH DELAY 30s"
        ))
        .expect_err("Read role must not be allowed to override NACK delay");
    clear_current_auth_identity();
    let msg = format!("{err:?}");
    assert!(
        msg.contains("not authorized"),
        "expected unauthorized error, got: {msg}"
    );

    // Write role succeeds.
    set_current_auth_identity("bob".to_string(), Role::Write);
    let ok = rt.execute_query(&format!(
        "QUEUE NACK qretry_unauth GROUP workers '{mid}' WITH DELAY 30s"
    ));
    clear_current_auth_identity();
    ok.expect("Write role must be allowed to override NACK delay");
}

#[test]
fn nack_promotes_to_dlq_once_max_attempts_reached() {
    let rt = runtime();
    // MAX_ATTEMPTS counts deliveries: read→nack→read→nack uses up two.
    exec(
        &rt,
        "CREATE QUEUE qretry_dlq WITH DLQ qretry_dlq_dead MAX_ATTEMPTS 2 RETRY_DELAY 10ms",
    );
    exec(&rt, "QUEUE GROUP CREATE qretry_dlq workers");
    exec(&rt, "QUEUE PUSH qretry_dlq 'payload-1'");

    // First NACK — requeued with the configured retry delay.
    let mid1 = delivered_message_id(&rt, "qretry_dlq", "workers");
    exec(
        &rt,
        &format!("QUEUE NACK qretry_dlq GROUP workers '{mid1}'"),
    );
    thread::sleep(Duration::from_millis(50));

    // Second NACK — both deliveries are used up, must move to DLQ.
    let mid2 = delivered_message_id(&rt, "qretry_dlq", "workers");
    assert_eq!(mid1, mid2, "same message must be re-delivered");
    let nack_result = rt
        .execute_query(&format!("QUEUE NACK qretry_dlq GROUP workers '{mid2}'"))
        .expect("nack");
    let nack_msg = format!("{:?}", nack_result.result);
    assert!(
        nack_msg.contains("dead-letter"),
        "second NACK should report DLQ promotion, got: {nack_msg}"
    );

    // Source queue empty after DLQ promotion — no available rows.
    let after = rt
        .execute_query("SELECT * FROM QUEUE qretry_dlq")
        .expect("select");
    assert!(
        after.result.records.is_empty(),
        "source queue should be empty after DLQ promotion, got {:?}",
        after.result.records
    );
    let _ = read_one_message_id;
}

#[test]
fn terminal_nack_carries_ordering_key_to_dlq_and_unblocks_successor() {
    let rt = runtime();
    exec(
        &rt,
        "CREATE QUEUE qretry_keyed_dlq WITH DLQ qretry_keyed_dead MAX_ATTEMPTS 1",
    );
    exec(&rt, "QUEUE GROUP CREATE qretry_keyed_dlq workers");
    exec(
        &rt,
        "QUEUE PUSH qretry_keyed_dlq 'payload-1' KEY 'account-7'",
    );
    exec(
        &rt,
        "QUEUE PUSH qretry_keyed_dlq 'payload-2' KEY 'account-7'",
    );

    let mid = delivered_message_id(&rt, "qretry_keyed_dlq", "workers");
    exec(
        &rt,
        &format!("QUEUE NACK qretry_keyed_dlq GROUP workers '{mid}'"),
    );

    let dlq = rt
        .execute_query("SELECT payload, key FROM QUEUE qretry_keyed_dead")
        .expect("select dlq");
    assert_eq!(dlq.result.records.len(), 1);
    assert_eq!(text_value(&dlq.result.records[0], "payload"), "payload-1");
    assert_eq!(text_value(&dlq.result.records[0], "key"), "account-7");

    let successor = rt
        .execute_query("QUEUE READ qretry_keyed_dlq GROUP workers CONSUMER c1 COUNT 1")
        .expect("read successor");
    assert_eq!(
        successor.result.records.len(),
        1,
        "DLQ retirement must unblock the same ordering key"
    );
    assert_eq!(
        text_value(&successor.result.records[0], "payload"),
        "payload-2"
    );
}

#[test]
fn nack_drop_when_no_dlq_configured_at_max_attempts() {
    let rt = runtime();
    exec(
        &rt,
        "CREATE QUEUE qretry_drop MAX_ATTEMPTS 1 RETRY_DELAY 5ms",
    );
    exec(&rt, "QUEUE GROUP CREATE qretry_drop workers");
    exec(&rt, "QUEUE PUSH qretry_drop 'payload-1'");

    let mid = delivered_message_id(&rt, "qretry_drop", "workers");
    let nack = rt
        .execute_query(&format!("QUEUE NACK qretry_drop GROUP workers '{mid}'"))
        .expect("nack");
    let nack_msg = format!("{:?}", nack.result);
    assert!(
        nack_msg.contains("dropped"),
        "first-and-only NACK must drop without DLQ, got: {nack_msg}"
    );
}

#[test]
fn alter_queue_set_retry_delay_persists_to_config() {
    let rt = runtime();
    exec(&rt, "CREATE QUEUE qretry_alter MAX_ATTEMPTS 5");
    exec(&rt, "ALTER QUEUE qretry_alter SET RETRY_DELAY 250ms");
    exec(&rt, "QUEUE GROUP CREATE qretry_alter workers");
    exec(&rt, "QUEUE PUSH qretry_alter 'payload-1'");

    let mid = delivered_message_id(&rt, "qretry_alter", "workers");
    exec(
        &rt,
        &format!("QUEUE NACK qretry_alter GROUP workers '{mid}'"),
    );

    // ALTER must have taken effect — requeue is deferred.
    let early = rt
        .execute_query("QUEUE READ qretry_alter GROUP workers CONSUMER c1 COUNT 1")
        .expect("read");
    assert!(
        early.result.records.is_empty(),
        "ALTER SET RETRY_DELAY 250ms should defer requeue, got {:?}",
        early.result.records
    );
}
