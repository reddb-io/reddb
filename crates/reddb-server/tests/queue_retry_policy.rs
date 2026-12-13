//! Issue #723 — Queue retry policy and NACK delay override.

use reddb_server::auth::Role;
use reddb_server::runtime::mvcc::{clear_current_auth_identity, set_current_auth_identity};
use reddb_server::{RedDBOptions, RedDBRuntime, RuntimeQueryResult};
use std::thread;
use std::time::Duration;

fn runtime() -> RedDBRuntime {
    RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots")
}

fn exec(rt: &RedDBRuntime, sql: &str) -> RuntimeQueryResult {
    rt.execute_query(sql)
        .unwrap_or_else(|err| panic!("{sql}: {err:?}"))
}

fn setup(ddl: &str, queue: &str, pushes: &[&str]) -> RedDBRuntime {
    let rt = runtime();
    exec(&rt, ddl);
    exec(&rt, &format!("QUEUE GROUP CREATE {queue} workers"));
    for push in pushes {
        exec(&rt, push);
    }
    rt
}

fn text_value(record: &reddb_server::storage::query::UnifiedRecord, column: &str) -> String {
    match record.get(column) {
        Some(reddb_types::Value::Text(v)) => v.to_string(),
        Some(reddb_types::Value::UnsignedInteger(v)) => v.to_string(),
        Some(reddb_types::Value::Integer(v)) => v.to_string(),
        other => panic!("expected text-like value for {column}, got {other:?}"),
    }
}

fn read_one(rt: &RedDBRuntime, queue: &str) -> RuntimeQueryResult {
    exec(
        rt,
        &format!("QUEUE READ {queue} GROUP workers CONSUMER c1 COUNT 1"),
    )
}

fn delivered_message_id(rt: &RedDBRuntime, queue: &str) -> String {
    let res = read_one(rt, queue);
    let rec = res.result.records.first().expect("expected a delivery");
    text_value(rec, "message_id")
}

#[test]
fn default_retry_delay_defers_requeue_after_nack() {
    let rt = setup(
        "CREATE QUEUE qretry_default RETRY_DELAY 500ms MAX_ATTEMPTS 5",
        "qretry_default",
        &["QUEUE PUSH qretry_default 'payload-1'"],
    );
    let mid = delivered_message_id(&rt, "qretry_default");
    exec(
        &rt,
        &format!("QUEUE NACK qretry_default GROUP workers '{mid}'"),
    );
    assert!(read_one(&rt, "qretry_default").result.records.is_empty());
    thread::sleep(Duration::from_millis(650));
    assert_eq!(read_one(&rt, "qretry_default").result.records.len(), 1);
}

#[test]
fn retry_delay_keeps_ordering_key_blocked_after_nack() {
    let rt = setup(
        "CREATE QUEUE qretry_keyed RETRY_DELAY 500ms MAX_ATTEMPTS 5",
        "qretry_keyed",
        &[
            "QUEUE PUSH qretry_keyed 'payload-1' KEY 'account-7'",
            "QUEUE PUSH qretry_keyed 'payload-2' KEY 'account-7'",
        ],
    );
    let mid = delivered_message_id(&rt, "qretry_keyed");
    exec(
        &rt,
        &format!("QUEUE NACK qretry_keyed GROUP workers '{mid}'"),
    );
    assert!(read_one(&rt, "qretry_keyed").result.records.is_empty());
    thread::sleep(Duration::from_millis(650));
    assert_eq!(read_one(&rt, "qretry_keyed").result.records.len(), 1);
}

#[test]
fn nack_delay_override_takes_precedence_over_queue_default() {
    let rt = setup(
        "CREATE QUEUE qretry_override RETRY_DELAY 10ms MAX_ATTEMPTS 5",
        "qretry_override",
        &["QUEUE PUSH qretry_override 'payload-1'"],
    );
    let mid = delivered_message_id(&rt, "qretry_override");
    exec(
        &rt,
        &format!("QUEUE NACK qretry_override GROUP workers '{mid}' WITH DELAY 1s"),
    );
    thread::sleep(Duration::from_millis(150));
    assert!(read_one(&rt, "qretry_override").result.records.is_empty());
}

#[test]
fn nack_delay_override_is_rejected_for_read_only_identity() {
    let rt = setup(
        "CREATE QUEUE qretry_unauth",
        "qretry_unauth",
        &["QUEUE PUSH qretry_unauth 'payload-1'"],
    );
    let mid = delivered_message_id(&rt, "qretry_unauth");
    let sql = format!("QUEUE NACK qretry_unauth GROUP workers '{mid}' WITH DELAY 30s");

    set_current_auth_identity("alice".to_string(), Role::Read);
    let err = rt
        .execute_query(&sql)
        .expect_err("Read role must be denied");
    clear_current_auth_identity();
    assert!(format!("{err:?}").contains("not authorized"), "got {err:?}");

    set_current_auth_identity("bob".to_string(), Role::Write);
    let ok = rt.execute_query(&sql);
    clear_current_auth_identity();
    ok.expect("Write role must be allowed to override NACK delay");
}

#[test]
fn nack_promotes_to_dlq_once_max_attempts_reached() {
    let rt = setup(
        "CREATE QUEUE qretry_dlq WITH DLQ qretry_dlq_dead MAX_ATTEMPTS 4 RETRY_DELAY 10ms",
        "qretry_dlq",
        &["QUEUE PUSH qretry_dlq 'payload-1'"],
    );
    let mid1 = delivered_message_id(&rt, "qretry_dlq");
    exec(
        &rt,
        &format!("QUEUE NACK qretry_dlq GROUP workers '{mid1}'"),
    );
    thread::sleep(Duration::from_millis(50));

    let mid2 = delivered_message_id(&rt, "qretry_dlq");
    assert_eq!(mid1, mid2, "same message must be re-delivered");
    let nack = exec(
        &rt,
        &format!("QUEUE NACK qretry_dlq GROUP workers '{mid2}'"),
    );
    assert!(format!("{:?}", nack.result).contains("dead-letter"));
    assert!(exec(&rt, "SELECT * FROM QUEUE qretry_dlq")
        .result
        .records
        .is_empty());
}

#[test]
fn terminal_nack_carries_ordering_key_to_dlq_and_unblocks_successor() {
    let rt = setup(
        "CREATE QUEUE qretry_keyed_dlq WITH DLQ qretry_keyed_dead MAX_ATTEMPTS 2",
        "qretry_keyed_dlq",
        &[
            "QUEUE PUSH qretry_keyed_dlq 'payload-1' KEY 'account-7'",
            "QUEUE PUSH qretry_keyed_dlq 'payload-2' KEY 'account-7'",
        ],
    );
    let mid = delivered_message_id(&rt, "qretry_keyed_dlq");
    exec(
        &rt,
        &format!("QUEUE NACK qretry_keyed_dlq GROUP workers '{mid}'"),
    );

    let dlq = exec(&rt, "SELECT payload, key FROM QUEUE qretry_keyed_dead");
    assert_eq!(dlq.result.records.len(), 1);
    assert_eq!(text_value(&dlq.result.records[0], "payload"), "payload-1");
    assert_eq!(text_value(&dlq.result.records[0], "key"), "account-7");

    let successor = read_one(&rt, "qretry_keyed_dlq");
    assert_eq!(successor.result.records.len(), 1);
    assert_eq!(
        text_value(&successor.result.records[0], "payload"),
        "payload-2"
    );
}

#[test]
fn nack_drop_when_no_dlq_configured_at_max_attempts() {
    let rt = setup(
        "CREATE QUEUE qretry_drop MAX_ATTEMPTS 1 RETRY_DELAY 5ms",
        "qretry_drop",
        &["QUEUE PUSH qretry_drop 'payload-1'"],
    );
    let mid = delivered_message_id(&rt, "qretry_drop");
    let nack = exec(
        &rt,
        &format!("QUEUE NACK qretry_drop GROUP workers '{mid}'"),
    );
    assert!(format!("{:?}", nack.result).contains("dropped"));
}

#[test]
fn alter_queue_set_retry_delay_persists_to_config() {
    let rt = runtime();
    exec(&rt, "CREATE QUEUE qretry_alter MAX_ATTEMPTS 5");
    exec(&rt, "ALTER QUEUE qretry_alter SET RETRY_DELAY 250ms");
    exec(&rt, "QUEUE GROUP CREATE qretry_alter workers");
    exec(&rt, "QUEUE PUSH qretry_alter 'payload-1'");

    let mid = delivered_message_id(&rt, "qretry_alter");
    exec(
        &rt,
        &format!("QUEUE NACK qretry_alter GROUP workers '{mid}'"),
    );
    assert!(read_one(&rt, "qretry_alter").result.records.is_empty());
}
