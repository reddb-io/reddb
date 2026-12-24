//! Slice 10 of issue #527 — QueueLifecycle telemetry.
//!
//! Drives a NACK→DLQ scenario through the user-facing
//! `QUEUE PUSH / READ / NACK` surface and asserts both the
//! Prometheus exposition (`queue_*_total`, `queue_pending_gauge`)
//! and the audit log (`operator/queue_dlq_promoted`) reflect the
//! promotion.

#[path = "../../support/mod.rs"]
mod support;

use std::time::Duration;

use reddb::application::ExecuteQueryInput;
use reddb::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

use support::prometheus::get;

fn rt(tag: &str) -> support::PersistentRuntime {
    support::persistent_test_runtime(tag)
}

fn exec(rt: &RedDBRuntime, sql: &str) -> reddb::runtime::RuntimeQueryResult {
    rt.execute(ExecuteQueryInput {
        query: sql.to_string(),
    })
    .unwrap_or_else(|err| panic!("query should succeed: {sql}\nerror: {err:?}"))
}

fn message_id_of(result: &reddb::runtime::RuntimeQueryResult) -> String {
    match result.result.records[0].get("message_id") {
        Some(Value::Text(value)) => value.to_string(),
        Some(Value::UnsignedInteger(value)) => value.to_string(),
        other => panic!("unexpected message_id: {other:?}"),
    }
}

#[test]
fn nack_to_dlq_emits_audit_event_and_increments_prom_counters() {
    // The operator event sink is process-global and first-runtime-wins.
    // Queue DLQ promotion must still persist to the runtime that performed
    // the NACK, not whichever runtime first installed the global sink.
    let _global_sink_owner = rt("queue-lifecycle-global-sink");
    let rt = rt("queue-lifecycle-audit");

    // Build a queue with a DLQ target + a low max_attempts so the
    // second NACK promotes immediately.
    exec(
        &rt,
        "CREATE QUEUE tasks WITH DLQ failed_tasks MAX_ATTEMPTS 2",
    );
    exec(&rt, "QUEUE GROUP CREATE tasks workers");
    exec(&rt, "QUEUE PUSH tasks 'job-dlq'");

    // Read 1 → pending gauge must report 1 while in-flight, then clear after NACK 1.
    let first = exec(
        &rt,
        "QUEUE READ tasks GROUP workers CONSUMER worker1 COUNT 1",
    );
    let message_id = message_id_of(&first);
    let (status, inflight_body) = get(rt.clone_runtime(), "/metrics");
    assert_eq!(status, 200, "metrics endpoint should return 200");
    assert!(
        inflight_body.contains("queue_pending_gauge{queue=\"tasks\",group=\"workers\"} 1"),
        "expected pending gauge = 1 while Read 1 is in-flight. body:\n{inflight_body}"
    );
    exec(
        &rt,
        &format!("QUEUE NACK tasks GROUP workers '{}'", message_id),
    );
    let (status, after_nack1) = get(rt.clone_runtime(), "/metrics");
    assert_eq!(status, 200, "metrics endpoint should return 200");
    assert!(
        !after_nack1
            .lines()
            .any(|line| line.starts_with("queue_pending_gauge{queue=\"tasks\",group=\"workers\"}")),
        "expected pending gauge to clear after NACK 1. body:\n{after_nack1}"
    );

    // Read 2 → pending gauge returns to 1, then NACK 2 promotes to DLQ.
    let _ = exec(
        &rt,
        "QUEUE READ tasks GROUP workers CONSUMER worker1 COUNT 1",
    );
    let (status, inflight2_body) = get(rt.clone_runtime(), "/metrics");
    assert_eq!(status, 200, "metrics endpoint should return 200");
    assert!(
        inflight2_body.contains("queue_pending_gauge{queue=\"tasks\",group=\"workers\"} 1"),
        "expected pending gauge = 1 while Read 2 is in-flight. body:\n{inflight2_body}"
    );
    exec(
        &rt,
        &format!("QUEUE NACK tasks GROUP workers '{}'", message_id),
    );

    // -------------------------------------------------------------
    // Audit log assertion — DLQ promotion is forensic, must persist.
    // -------------------------------------------------------------
    let audit_path = rt.audit_log().path().to_path_buf();
    assert!(
        rt.audit_log().wait_idle(Duration::from_secs(2)),
        "audit logger drain timed out"
    );
    let audit_body = std::fs::read_to_string(&audit_path)
        .unwrap_or_else(|err| panic!("audit log read at {audit_path:?}: {err}"));
    let promotion_line = audit_body
        .lines()
        .find(|line| {
            line.contains("operator/queue_dlq_promoted")
                && line.contains("\"queue\":\"tasks\"")
                && line.contains("\"group\":\"workers\"")
                && line.contains("\"dlq\":\"failed_tasks\"")
        })
        .unwrap_or_else(|| {
            panic!("audit log did not include operator/queue_dlq_promoted. body:\n{audit_body}")
        });
    assert!(
        promotion_line.contains("\"queue\":\"tasks\""),
        "audit line missing queue field: {promotion_line}"
    );
    assert!(
        promotion_line.contains("\"group\":\"workers\""),
        "audit line missing group field: {promotion_line}"
    );
    assert!(
        promotion_line.contains("\"dlq\":\"failed_tasks\""),
        "audit line missing dlq field: {promotion_line}"
    );

    // -------------------------------------------------------------
    // Prometheus assertion — scrape via the public /metrics endpoint
    // -------------------------------------------------------------
    let (status, body) = get(rt.clone_runtime(), "/metrics");
    assert_eq!(status, 200, "metrics endpoint should return 200");

    // deliver fired twice (one per READ).
    assert!(
        body.contains("queue_delivered_total{queue=\"tasks\",group=\"workers\",mode=\"work\"} 2"),
        "missing delivered counter line. body:\n{body}"
    );
    // First NACK was a retry.
    assert!(
        body.contains(
            "queue_nacked_total{queue=\"tasks\",group=\"workers\",mode=\"work\",outcome=\"retry\"} 1"
        ),
        "missing retry-nack counter line. body:\n{body}"
    );
    // Second NACK promoted to DLQ.
    assert!(
        body.contains(
            "queue_nacked_total{queue=\"tasks\",group=\"workers\",mode=\"work\",outcome=\"dlq\"} 1"
        ),
        "missing dlq-nack counter line. body:\n{body}"
    );
    // After both NACKs the pending row is gone, so no active
    // queue_pending_gauge sample remains for (tasks, workers).
    assert!(
        !body
            .lines()
            .any(|line| line.starts_with("queue_pending_gauge{queue=\"tasks\",group=\"workers\"}")),
        "expected pending gauge to clear after DLQ promotion. body:\n{body}"
    );
}

#[test]
fn pending_gauge_tracks_read_cold_reopen_and_ack_end_to_end() {
    let db_file = support::temp_db_file("queue-pending-gauge-e2e");
    let message_id =
        {
            let rt = RedDBRuntime::with_options(RedDBOptions::persistent(db_file.path()))
                .expect("open persistent runtime");
            exec(&rt, "CREATE QUEUE jobs");
            exec(&rt, "QUEUE GROUP CREATE jobs runners");
            exec(&rt, "QUEUE PUSH jobs 'item-1'");

            let (status, before_read) = get(rt.clone(), "/metrics");
            assert_eq!(status, 200);
            assert!(
                !before_read.lines().any(|line| line
                    .starts_with("queue_pending_gauge{queue=\"jobs\",group=\"runners\"}")),
                "pending gauge must be empty before READ. body:\n{before_read}"
            );

            let delivered = exec(&rt, "QUEUE READ jobs GROUP runners CONSUMER r1 COUNT 1");
            let id = message_id_of(&delivered);

            let (status, inflight) = get(rt.clone(), "/metrics");
            assert_eq!(status, 200);
            assert!(
                inflight.contains("queue_pending_gauge{queue=\"jobs\",group=\"runners\"} 1"),
                "expected queue_pending_gauge = 1 after READ. body:\n{inflight}"
            );

            rt.checkpoint().expect("checkpoint");
            id
        };

    // Cold reopen forces red.queue.meta to be backed by paged storage.
    let reopened = RedDBRuntime::with_options(RedDBOptions::persistent(db_file.path()))
        .expect("reopen persistent runtime");
    let (status, after_reopen) = get(reopened.clone(), "/metrics");
    assert_eq!(status, 200);
    assert!(
        after_reopen.contains("queue_pending_gauge{queue=\"jobs\",group=\"runners\"} 1"),
        "expected queue_pending_gauge = 1 after checkpoint + cold reopen. body:\n{after_reopen}"
    );

    exec(
        &reopened,
        &format!("QUEUE ACK jobs GROUP runners '{}'", message_id),
    );
    let (status, after_ack) = get(reopened, "/metrics");
    assert_eq!(status, 200);
    assert!(
        !after_ack
            .lines()
            .any(|line| line.starts_with("queue_pending_gauge{queue=\"jobs\",group=\"runners\"}")),
        "expected queue_pending_gauge to clear after ACK. body:\n{after_ack}"
    );
}
