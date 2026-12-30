use crate::runtime_ext::exec;
#[path = "../../support/mod.rs"]
mod support;

use std::time::Duration;

use reddb::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

use support::prometheus::get;

fn rt(tag: &str) -> support::PersistentRuntime {
    support::persistent_test_runtime(tag)
}

fn message_id_of(result: &reddb::runtime::RuntimeQueryResult) -> String {
    match result.result.records[0].get("message_id") {
        Some(Value::Text(value)) => value.to_string(),
        Some(Value::UnsignedInteger(value)) => value.to_string(),
        other => panic!("{other:?}"),
    }
}

#[test]
fn nack_to_dlq_emits_audit_event_and_increments_prom_counters() {
    let _global_sink_owner = rt("queue-lifecycle-global-sink");
    let rt = rt("queue-lifecycle-audit");
    exec(
        &rt,
        "CREATE QUEUE tasks WITH DLQ failed_tasks MAX_ATTEMPTS 2",
    );
    exec(&rt, "QUEUE GROUP CREATE tasks workers");
    exec(&rt, "QUEUE PUSH tasks 'job-dlq'");
    let first = exec(
        &rt,
        "QUEUE READ tasks GROUP workers CONSUMER worker1 COUNT 1",
    );
    let message_id = message_id_of(&first);
    let (status, inflight_body) = get(rt.clone_runtime(), "/metrics");
    assert_eq!(status, 200);
    assert!(inflight_body.contains("queue_pending_gauge{queue=\"tasks\",group=\"workers\"} 1"));
    exec(
        &rt,
        &format!("QUEUE NACK tasks GROUP workers '{}'", message_id),
    );
    let (status, after_nack1) = get(rt.clone_runtime(), "/metrics");
    assert_eq!(status, 200);
    assert!(!after_nack1
        .lines()
        .any(|line| line.starts_with("queue_pending_gauge{queue=\"tasks\",group=\"workers\"}")));
    let _ = exec(
        &rt,
        "QUEUE READ tasks GROUP workers CONSUMER worker1 COUNT 1",
    );
    let (status, inflight2_body) = get(rt.clone_runtime(), "/metrics");
    assert_eq!(status, 200);
    assert!(inflight2_body.contains("queue_pending_gauge{queue=\"tasks\",group=\"workers\"} 1"));
    exec(
        &rt,
        &format!("QUEUE NACK tasks GROUP workers '{}'", message_id),
    );
    let audit_path = rt.audit_log().path().to_path_buf();
    assert!(rt.audit_log().wait_idle(Duration::from_secs(2)));
    let audit_body =
        std::fs::read_to_string(&audit_path).unwrap_or_else(|err| panic!("{audit_path:?} {err}"));
    let promotion_line = audit_body
        .lines()
        .find(|line| {
            line.contains("operator/queue_dlq_promoted")
                && line.contains("\"queue\":\"tasks\"")
                && line.contains("\"group\":\"workers\"")
                && line.contains("\"dlq\":\"failed_tasks\"")
        })
        .unwrap_or_else(|| panic!("{audit_body}"));
    assert!(promotion_line.contains("\"queue\":\"tasks\""));
    assert!(promotion_line.contains("\"group\":\"workers\""));
    assert!(promotion_line.contains("\"dlq\":\"failed_tasks\""));
    let (status, body) = get(rt.clone_runtime(), "/metrics");
    assert_eq!(status, 200);
    assert!(
        body.contains("queue_delivered_total{queue=\"tasks\",group=\"workers\",mode=\"work\"} 2")
    );
    assert!(body.contains(
        "queue_nacked_total{queue=\"tasks\",group=\"workers\",mode=\"work\",outcome=\"retry\"} 1"
    ));
    assert!(body.contains(
        "queue_nacked_total{queue=\"tasks\",group=\"workers\",mode=\"work\",outcome=\"dlq\"} 1"
    ));
    assert!(!body
        .lines()
        .any(|line| line.starts_with("queue_pending_gauge{queue=\"tasks\",group=\"workers\"}")));
}

#[test]
fn pending_gauge_tracks_read_cold_reopen_and_ack_end_to_end() {
    let db_file = support::temp_db_file("queue-pending-gauge-e2e");
    let message_id = {
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(db_file.path())).expect("");
        exec(&rt, "CREATE QUEUE jobs");
        exec(&rt, "QUEUE GROUP CREATE jobs runners");
        exec(&rt, "QUEUE PUSH jobs 'item-1'");

        let (status, before_read) = get(rt.clone(), "/metrics");
        assert_eq!(status, 200);
        assert!(!before_read
            .lines()
            .any(|line| line.starts_with("queue_pending_gauge{queue=\"jobs\",group=\"runners\"}")));

        let delivered = exec(&rt, "QUEUE READ jobs GROUP runners CONSUMER r1 COUNT 1");
        let id = message_id_of(&delivered);

        let (status, inflight) = get(rt.clone(), "/metrics");
        assert_eq!(status, 200);
        assert!(inflight.contains("queue_pending_gauge{queue=\"jobs\",group=\"runners\"} 1"));

        rt.checkpoint().expect("");
        id
    };
    let reopened = RedDBRuntime::with_options(RedDBOptions::persistent(db_file.path())).expect("");
    let (status, after_reopen) = get(reopened.clone(), "/metrics");
    assert_eq!(status, 200);
    assert!(after_reopen.contains("queue_pending_gauge{queue=\"jobs\",group=\"runners\"} 1"));

    exec(
        &reopened,
        &format!("QUEUE ACK jobs GROUP runners '{}'", message_id),
    );
    let (status, after_ack) = get(reopened, "/metrics");
    assert_eq!(status, 200);
    assert!(!after_ack
        .lines()
        .any(|line| line.starts_with("queue_pending_gauge{queue=\"jobs\",group=\"runners\"}")));
}
