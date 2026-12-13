use std::collections::{HashMap, HashSet};
use std::thread::sleep;
use std::time::Duration;

use crate::support::{
    self, checkpoint_and_reopen, exec, float, in_memory_runtime as rt, only_record, text, uint,
    PersistentDbPath,
};
use reddb::application::ExecuteQueryInput;
use reddb::catalog::CollectionModel;
use reddb::storage::queue::QueueMode;
use reddb::storage::{
    EntityData, EntityId, EntityKind, TimeSeriesData, TimeSeriesPointKind, UnifiedEntity,
};
use reddb::RedDBRuntime;
use reddb_types::Value;

fn exec_err(rt: &RedDBRuntime, sql: &str) -> String {
    rt.execute(ExecuteQueryInput {
        query: sql.to_string(),
    })
    .expect_err("query should fail")
    .to_string()
}

fn exec_all(rt: &RedDBRuntime, stmts: &[&str]) {
    for sql in stmts {
        exec(rt, sql);
    }
}

fn qlen(rt: &RedDBRuntime, q: &str) -> u64 {
    uint(only_record(&exec(rt, &format!("QUEUE LEN {q}"))), "len")
}

fn payloads(result: &reddb::runtime::RuntimeQueryResult) -> Vec<String> {
    result
        .result
        .records
        .iter()
        .map(|record| match record.get("payload") {
            Some(Value::Text(v)) => v.to_string(),
            Some(Value::Json(b)) => reddb::json::from_slice::<reddb::json::Value>(b)
                .expect("payload json")
                .to_string(),
            other => panic!("expected payload value, got {other:?}"),
        })
        .collect()
}

fn decode_json_col(record: &reddb::storage::query::UnifiedRecord, col: &str) -> reddb::json::Value {
    match record.get(col) {
        Some(Value::Json(b)) => reddb::json::from_slice(b).expect("json col should decode"),
        other => panic!("expected json for {col}, got {other:?}"),
    }
}

#[test]
fn test_queue_group_pending_claim_and_ack_flow() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "CREATE QUEUE tasks WITH DLQ failed_tasks MAX_ATTEMPTS 3 LOCK_DEADLINE_MS 1",
            "QUEUE GROUP CREATE tasks workers",
        ],
    );
    let message_id = text(
        only_record(&exec(&rt, "QUEUE PUSH tasks 'job-1'")),
        "message_id",
    );

    let read = exec(
        &rt,
        "QUEUE READ tasks GROUP workers CONSUMER worker1 COUNT 1",
    );
    let r0 = only_record(&read);
    assert_eq!(
        (
            text(r0, "message_id"),
            text(r0, "payload"),
            text(r0, "consumer")
        ),
        (message_id.clone(), "job-1".into(), "worker1".into())
    );
    assert_eq!(
        text(
            only_record(&exec(&rt, "QUEUE PENDING tasks GROUP workers")),
            "consumer"
        ),
        "worker1"
    );

    sleep(Duration::from_millis(5));
    let claimed = exec(
        &rt,
        "QUEUE CLAIM tasks GROUP workers CONSUMER worker2 MIN_IDLE 0",
    );
    let c0 = only_record(&claimed);
    assert_eq!(
        (text(c0, "message_id"), text(c0, "consumer")),
        (message_id, "worker2".into())
    );
    let delivery_id = text(c0, "delivery_id");
    assert!(!delivery_id.is_empty());
    assert_eq!(
        text(
            only_record(&exec(&rt, "QUEUE PENDING tasks GROUP workers")),
            "consumer"
        ),
        "worker2"
    );

    exec(
        &rt,
        &format!("QUEUE ACK tasks WITH delivery_id = '{delivery_id}'"),
    );
    assert!(exec(&rt, "QUEUE PENDING tasks GROUP workers")
        .result
        .records
        .is_empty());
    assert_eq!(qlen(&rt, "tasks"), 0);
}

#[test]
fn test_queue_claim_delivery_id_nack_routes_retry_budget_to_dlq() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "CREATE QUEUE tasks WITH DLQ failed_tasks MAX_ATTEMPTS 3 LOCK_DEADLINE_MS 1",
            "QUEUE GROUP CREATE tasks workers",
            "QUEUE PUSH tasks 'job-claim-dlq'",
        ],
    );
    assert_eq!(
        exec(
            &rt,
            "QUEUE READ tasks GROUP workers CONSUMER worker1 COUNT 1"
        )
        .result
        .records
        .len(),
        1
    );
    sleep(Duration::from_millis(5));
    let claimed = exec(
        &rt,
        "QUEUE CLAIM tasks GROUP workers CONSUMER worker2 MIN_IDLE 0",
    );
    let c0 = only_record(&claimed);
    assert_eq!(uint(c0, "delivery_count"), 2);
    let delivery_id = text(c0, "delivery_id");

    exec(
        &rt,
        &format!("QUEUE NACK tasks WITH delivery_id = '{delivery_id}'"),
    );
    assert!(exec(&rt, "QUEUE PENDING tasks GROUP workers")
        .result
        .records
        .is_empty());
    assert_eq!((qlen(&rt, "tasks"), qlen(&rt, "failed_tasks")), (0, 1));
    assert_eq!(
        text(
            only_record(&exec(&rt, "QUEUE PEEK failed_tasks")),
            "payload"
        ),
        "job-claim-dlq"
    );
}

#[test]
fn test_queue_nack_moves_message_to_dlq_after_max_attempts() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "CREATE QUEUE tasks WITH DLQ failed_tasks MAX_ATTEMPTS 4",
            "QUEUE GROUP CREATE tasks workers",
            "QUEUE PUSH tasks 'job-dlq'",
        ],
    );
    let message_id = text(
        only_record(&exec(
            &rt,
            "QUEUE READ tasks GROUP workers CONSUMER worker1 COUNT 1",
        )),
        "message_id",
    );
    exec(
        &rt,
        &format!("QUEUE NACK tasks GROUP workers '{message_id}'"),
    );
    let second = exec(
        &rt,
        "QUEUE READ tasks GROUP workers CONSUMER worker1 COUNT 1",
    );
    assert_eq!(text(only_record(&second), "message_id"), message_id);
    assert!(exec(
        &rt,
        &format!("QUEUE NACK tasks GROUP workers '{message_id}'")
    )
    .query
    .contains("QUEUE NACK"));
    assert_eq!((qlen(&rt, "tasks"), qlen(&rt, "failed_tasks")), (0, 1));
    assert_eq!(
        text(
            only_record(&exec(&rt, "QUEUE PEEK failed_tasks")),
            "payload"
        ),
        "job-dlq"
    );
}

#[test]
fn test_select_from_queue_projects_without_consuming_or_leasing() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "CREATE QUEUE failed_jobs",
            "QUEUE PUSH failed_jobs 'fresh'",
            "QUEUE PUSH failed_jobs 'retried'",
        ],
    );
    let leased_id = text(
        only_record(&exec(
            &rt,
            "QUEUE READ failed_jobs CONSUMER worker1 COUNT 1",
        )),
        "message_id",
    );
    exec(
        &rt,
        &format!("QUEUE NACK failed_jobs GROUP _work_default '{leased_id}'"),
    );

    let proj = exec(&rt, "SELECT id, payload, attempts, last_error, enqueued_at FROM QUEUE failed_jobs WHERE attempts >= 1 LIMIT 50");
    let r = only_record(&proj);
    assert_eq!(
        (text(r, "payload"), uint(r, "attempts")),
        ("fresh".into(), 2)
    );
    assert!(r.contains_column("last_error") && uint(r, "enqueued_at") > 0);
    assert!(exec(&rt, "QUEUE PENDING failed_jobs GROUP _work_default")
        .result
        .records
        .is_empty());
    assert_eq!(qlen(&rt, "failed_jobs"), 2);
}

#[test]
fn test_queue_move_filters_limits_and_keeps_peek_compatible() {
    let rt = support::persistent_test_runtime("queue-move-audit");
    exec_all(
        &rt,
        &[
            "CREATE QUEUE failed_jobs",
            "CREATE QUEUE jobs",
            "QUEUE PUSH failed_jobs 'first'",
            "QUEUE PUSH failed_jobs 'second'",
            "QUEUE PUSH failed_jobs 'third'",
        ],
    );
    let first_id = text(
        only_record(&exec(
            &rt,
            "QUEUE READ failed_jobs CONSUMER worker1 COUNT 1",
        )),
        "message_id",
    );
    exec(
        &rt,
        &format!("QUEUE NACK failed_jobs GROUP _work_default '{first_id}'"),
    );

    let moved = exec(
        &rt,
        "QUEUE MOVE FROM failed_jobs TO jobs WHERE attempts >= 1 LIMIT 1",
    );
    let m0 = only_record(&moved);
    assert_eq!(
        (
            moved.affected_rows,
            uint(m0, "selected"),
            uint(m0, "committed")
        ),
        (1, 1, 1)
    );
    assert!(rt.audit_log().wait_idle(Duration::from_secs(2)));
    let audit = std::fs::read_to_string(rt.audit_log().path()).unwrap_or_default();
    for needle in [
        "queue/move",
        "\"source\":\"failed_jobs\"",
        "\"destination\":\"jobs\"",
        "\"selected\":1",
        "\"committed\":1",
    ] {
        assert!(audit.contains(needle), "missing {needle} in {audit}");
    }
    assert_eq!(
        payloads(&exec(&rt, "QUEUE PEEK failed_jobs 10")),
        vec!["second", "third"]
    );
    assert_eq!(payloads(&exec(&rt, "QUEUE PEEK jobs 10")), vec!["first"]);
}

#[test]
fn test_queue_move_limit_rules_and_destination_append_atomicity() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "CREATE QUEUE failed_jobs",
            "CREATE QUEUE jobs MAX_SIZE 1",
            "QUEUE PUSH failed_jobs 'first'",
            "QUEUE PUSH failed_jobs 'second'",
            "QUEUE PUSH jobs 'already-full'",
        ],
    );
    assert!(exec_err(
        &rt,
        "QUEUE MOVE FROM failed_jobs TO jobs WHERE attempts >= 0"
    )
    .contains("LIMIT"));
    exec(&rt, "CREATE QUEUE failed_jobs_copy");
    assert!(exec(&rt, "QUEUE MOVE FROM failed_jobs TO failed_jobs_copy")
        .query
        .contains("QUEUE MOVE"));
    exec(&rt, "QUEUE PUSH failed_jobs 'third'");
    assert!(exec_err(&rt, "QUEUE MOVE FROM failed_jobs TO jobs LIMIT 2").contains("full"));
    assert_eq!(
        payloads(&exec(&rt, "QUEUE PEEK failed_jobs 10")),
        vec!["second", "third"]
    );
    assert_eq!(
        payloads(&exec(&rt, "QUEUE PEEK jobs 10")),
        vec!["already-full"]
    );
}

#[test]
fn test_queue_aliases_preserve_deque_sides() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "CREATE QUEUE tasks",
            "QUEUE RPUSH tasks 'tail-a'",
            "QUEUE LPUSH tasks 'head'",
            "QUEUE RPUSH tasks 'tail-b'",
        ],
    );
    assert_eq!(
        payloads(&exec(&rt, "QUEUE PEEK tasks 3")),
        vec!["head", "tail-a", "tail-b"]
    );
    assert_eq!(payloads(&exec(&rt, "QUEUE LPOP tasks")), vec!["head"]);
    assert_eq!(payloads(&exec(&rt, "QUEUE RPOP tasks")), vec!["tail-b"]);
}

#[test]
fn test_queue_push_accepts_inline_json_literal() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "CREATE QUEUE tasks",
            "QUEUE PUSH tasks {job: 'process', retries: 3}",
        ],
    );
    let json = decode_json_col(only_record(&exec(&rt, "QUEUE PEEK tasks")), "payload");
    assert_eq!(
        json.get("job").and_then(reddb::json::Value::as_str),
        Some("process")
    );
    assert_eq!(
        json.get("retries").and_then(reddb::json::Value::as_i64),
        Some(3)
    );
}

#[test]
fn test_queue_ttl_expires_messages_after_retention() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "CREATE QUEUE tasks WITH TTL 1 ms",
            "QUEUE PUSH tasks 'ttl-test'",
        ],
    );
    sleep(Duration::from_millis(10));
    rt.apply_retention_policy().expect("retention");
    assert_eq!(qlen(&rt, "tasks"), 0);
}

#[test]
fn test_queue_persistent_reopen_retains_messages_and_pending_ownership() {
    let path = PersistentDbPath::new("queue_reopen");
    let rt = path.open_runtime();
    exec_all(&rt, &[
        "CREATE QUEUE tasks PRIORITY WITH DLQ failed_tasks MAX_ATTEMPTS 5 LOCK_DEADLINE_MS 600000",
        "QUEUE GROUP CREATE tasks workers",
        "QUEUE PUSH tasks 'job-1' PRIORITY 10",
    ]);
    let first_read = exec(
        &rt,
        "QUEUE READ tasks GROUP workers CONSUMER worker1 COUNT 1",
    );
    assert_eq!(payloads(&first_read), vec!["job-1"]);
    let pending_before = exec(&rt, "QUEUE PENDING tasks GROUP workers");
    assert_eq!(pending_before.result.len(), 1);

    let rt = checkpoint_and_reopen(&path, rt);
    let tasks = rt.db().store().get_collection("tasks").expect("tasks");
    let msgs = tasks.query_all(|e| matches!(e.kind, EntityKind::QueueMessage { .. }));
    assert_eq!(msgs.len(), 1);
    let EntityData::QueueMessage(m) = &msgs[0].data else {
        panic!("expected queue message");
    };
    assert_eq!((m.priority, m.attempts, m.max_attempts), (Some(10), 1, 5));

    assert_eq!(qlen(&rt, "tasks"), 1);
    let pending_after = exec(&rt, "QUEUE PENDING tasks GROUP workers");
    assert_eq!(pending_after.result.len(), 1);
    for field in [
        "message_id",
        "consumer",
        "delivered_at_ns",
        "delivery_count",
    ] {
        let expected = pending_before.result.records[0].get(field);
        assert!(
            expected.is_some() && pending_after.result.records[0].get(field) == expected,
            "{field}"
        );
    }
    assert!(exec(
        &rt,
        "QUEUE READ tasks GROUP workers CONSUMER worker2 COUNT 1"
    )
    .result
    .is_empty());
    let message_id = text(&first_read.result.records[0], "message_id");
    exec(
        &rt,
        &format!("QUEUE ACK tasks GROUP workers '{message_id}'"),
    );
    assert!(exec(&rt, "QUEUE PENDING tasks GROUP workers")
        .result
        .is_empty());
    assert_eq!(qlen(&rt, "tasks"), 0);
}

#[test]
fn test_queue_push_dedup_suppresses_retry_until_window_expires() {
    let rt = rt();
    exec(&rt, "CREATE QUEUE dedup_jobs DEDUP_WINDOW 1 s");
    let first_id = text(
        only_record(&exec(&rt, "QUEUE PUSH dedup_jobs 'first' DEDUP 'retry-1'")),
        "message_id",
    );
    assert_eq!(
        text(
            only_record(&exec(
                &rt,
                "QUEUE PUSH dedup_jobs 'duplicate' DEDUP 'retry-1'"
            )),
            "message_id"
        ),
        first_id
    );
    assert_eq!(qlen(&rt, "dedup_jobs"), 1);

    assert_eq!(
        payloads(&exec(&rt, "QUEUE POP dedup_jobs COUNT 1")),
        vec!["first"]
    );
    assert_eq!(
        text(
            only_record(&exec(&rt, "QUEUE PUSH dedup_jobs 'after' DEDUP 'retry-1'")),
            "message_id"
        ),
        first_id
    );
    assert_eq!(qlen(&rt, "dedup_jobs"), 0);

    exec(&rt, "ALTER QUEUE dedup_jobs SET DEDUP_WINDOW 50 ms");
    let second_id = text(
        only_record(&exec(&rt, "QUEUE PUSH dedup_jobs 'second' DEDUP 'retry-2'")),
        "message_id",
    );
    assert_eq!(
        text(
            only_record(&exec(
                &rt,
                "QUEUE PUSH dedup_jobs 'second-dup' DEDUP 'retry-2'"
            )),
            "message_id"
        ),
        second_id
    );
    sleep(Duration::from_millis(80));
    assert_ne!(
        text(
            only_record(&exec(
                &rt,
                "QUEUE PUSH dedup_jobs 'new-window' DEDUP 'retry-2'"
            )),
            "message_id"
        ),
        second_id
    );
    assert_eq!(qlen(&rt, "dedup_jobs"), 2);
}

#[test]
fn test_queue_push_dedup_survives_persistent_reopen() {
    let path = PersistentDbPath::new("queue_dedup_reopen");
    let rt = path.open_runtime();
    exec(&rt, "CREATE QUEUE durable_dedup DEDUP_WINDOW 300 s");
    let first_id = text(
        only_record(&exec(
            &rt,
            "QUEUE PUSH durable_dedup 'first' DEDUP 'retry-1'",
        )),
        "message_id",
    );
    let rt = checkpoint_and_reopen(&path, rt);
    assert_eq!(
        text(
            only_record(&exec(
                &rt,
                "QUEUE PUSH durable_dedup 'duplicate' DEDUP 'retry-1'"
            )),
            "message_id"
        ),
        first_id
    );
    assert_eq!(qlen(&rt, "durable_dedup"), 1);
}

#[test]
fn test_queue_move_bypasses_push_dedup_but_preserves_producer_guard() {
    let rt = rt();
    exec(
        &rt,
        "CREATE QUEUE jobs WITH DLQ failed_jobs MAX_ATTEMPTS 1 DEDUP_WINDOW 1 s",
    );
    let original_id = text(
        only_record(&exec(&rt, "QUEUE PUSH jobs 'first' DEDUP 'push-key'")),
        "message_id",
    );
    let delivery_id = text(
        only_record(&exec(&rt, "QUEUE READ jobs CONSUMER worker1 COUNT 1")),
        "message_id",
    );
    exec(
        &rt,
        &format!("QUEUE NACK jobs GROUP _work_default '{delivery_id}'"),
    );
    assert_eq!(
        payloads(&exec(&rt, "QUEUE PEEK failed_jobs 10")),
        vec!["first"]
    );

    assert_eq!(
        uint(
            only_record(&exec(&rt, "QUEUE MOVE FROM failed_jobs TO jobs LIMIT 1")),
            "committed"
        ),
        1
    );
    assert_eq!(payloads(&exec(&rt, "QUEUE PEEK jobs 10")), vec!["first"]);
    assert_eq!(
        text(
            only_record(&exec(&rt, "QUEUE PUSH jobs 'duplicate' DEDUP 'push-key'")),
            "message_id"
        ),
        original_id
    );
    assert_eq!(payloads(&exec(&rt, "QUEUE PEEK jobs 10")), vec!["first"]);
}

#[test]
fn test_queue_move_preserves_ordering_key_and_replays_tail_of_key() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "CREATE QUEUE jobs WITH DLQ failed_jobs MAX_ATTEMPTS 1",
            "QUEUE GROUP CREATE jobs workers",
            "QUEUE PUSH jobs 'a-dead' KEY 'account-a'",
            "QUEUE PUSH jobs 'b-dead' KEY 'account-b'",
        ],
    );
    let failed = exec(&rt, "QUEUE READ jobs GROUP workers CONSUMER reaper COUNT 2");
    assert_eq!(payloads(&failed), vec!["a-dead", "b-dead"]);
    for row in &failed.result.records {
        exec(
            &rt,
            &format!(
                "QUEUE NACK jobs GROUP workers '{}'",
                text(row, "message_id")
            ),
        );
    }

    let dlq_a = exec(
        &rt,
        "SELECT payload, key FROM QUEUE failed_jobs WHERE key = 'account-a' LIMIT 10",
    );
    assert_eq!(
        (payloads(&dlq_a), text(only_record(&dlq_a), "key")),
        (vec!["a-dead".into()], "account-a".into())
    );

    exec_all(
        &rt,
        &[
            "QUEUE PUSH jobs 'a-live' KEY 'account-a'",
            "QUEUE PUSH jobs 'b-live' KEY 'account-b'",
        ],
    );
    assert_eq!(
        uint(
            only_record(&exec(
                &rt,
                "QUEUE MOVE FROM failed_jobs TO jobs WHERE key = 'account-a' LIMIT 10"
            )),
            "committed"
        ),
        1
    );
    assert_eq!(
        payloads(&exec(&rt, "SELECT payload FROM QUEUE failed_jobs")),
        vec!["b-dead"]
    );

    let jobs_a = exec(
        &rt,
        "SELECT payload, key FROM QUEUE jobs WHERE key = 'account-a' LIMIT 10",
    );
    assert_eq!(payloads(&jobs_a), vec!["a-live", "a-dead"]);
    assert!(jobs_a
        .result
        .records
        .iter()
        .all(|r| text(r, "key") == "account-a"));

    let first_redelivery = exec(
        &rt,
        "QUEUE READ jobs GROUP workers CONSUMER worker1 COUNT 3",
    );
    assert_eq!(payloads(&first_redelivery), vec!["a-live", "b-live"]);
    exec(
        &rt,
        &format!(
            "QUEUE ACK jobs GROUP workers '{}'",
            text(&first_redelivery.result.records[0], "message_id")
        ),
    );
    assert_eq!(
        payloads(&exec(
            &rt,
            "QUEUE READ jobs GROUP workers CONSUMER worker2 COUNT 1"
        )),
        vec!["a-dead"]
    );
}

#[test]
fn test_dlq_promotion_bypasses_target_push_dedup_index() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "CREATE QUEUE failed_consult DEDUP_WINDOW 1 s",
            "CREATE QUEUE source_consult WITH DLQ failed_consult MAX_ATTEMPTS 1 DEDUP_WINDOW 1 s",
            "QUEUE PUSH failed_consult 'target-original' DEDUP 'shared-key'",
            "QUEUE PUSH source_consult 'source-job' DEDUP 'shared-key'",
        ],
    );
    let id1 = text(
        only_record(&exec(
            &rt,
            "QUEUE READ source_consult CONSUMER worker1 COUNT 1",
        )),
        "message_id",
    );
    exec(
        &rt,
        &format!("QUEUE NACK source_consult GROUP _work_default '{id1}'"),
    );
    assert_eq!(
        payloads(&exec(&rt, "QUEUE PEEK failed_consult 10")),
        vec!["target-original", "source-job"]
    );

    exec_all(
        &rt,
        &[
            "CREATE QUEUE failed_write DEDUP_WINDOW 1 s",
            "CREATE QUEUE source_write WITH DLQ failed_write MAX_ATTEMPTS 1 DEDUP_WINDOW 1 s",
            "QUEUE PUSH source_write 'source-only' DEDUP 'source-only-key'",
        ],
    );
    let id2 = text(
        only_record(&exec(
            &rt,
            "QUEUE READ source_write CONSUMER worker1 COUNT 1",
        )),
        "message_id",
    );
    exec(
        &rt,
        &format!("QUEUE NACK source_write GROUP _work_default '{id2}'"),
    );
    exec(
        &rt,
        "QUEUE PUSH failed_write 'target-producer' DEDUP 'source-only-key'",
    );
    assert_eq!(
        payloads(&exec(&rt, "QUEUE PEEK failed_write 10")),
        vec!["source-only", "target-producer"]
    );
}

#[test]
fn test_retry_retiming_does_not_rearm_push_dedup() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "CREATE QUEUE retry_dedup RETRY_DELAY 500ms MAX_ATTEMPTS 5 DEDUP_WINDOW 50 ms",
            "QUEUE GROUP CREATE retry_dedup workers",
        ],
    );
    let original_id = text(
        only_record(&exec(
            &rt,
            "QUEUE PUSH retry_dedup 'original' DEDUP 'retry-key'",
        )),
        "message_id",
    );
    let delivery_id = text(
        only_record(&exec(
            &rt,
            "QUEUE READ retry_dedup GROUP workers CONSUMER worker1 COUNT 1",
        )),
        "message_id",
    );
    sleep(Duration::from_millis(80));
    exec(
        &rt,
        &format!("QUEUE NACK retry_dedup GROUP workers '{delivery_id}'"),
    );
    assert_ne!(
        text(
            only_record(&exec(
                &rt,
                "QUEUE PUSH retry_dedup 'after-window' DEDUP 'retry-key'"
            )),
            "message_id"
        ),
        original_id
    );
}

#[test]
fn test_queue_mode_persists_and_defaults_to_work() {
    let path = PersistentDbPath::new("queue_mode_catalog");
    let rt = path.open_runtime();
    exec_all(
        &rt,
        &[
            "CREATE QUEUE fanout_tasks FANOUT",
            "CREATE QUEUE work_tasks WORK",
            "CREATE QUEUE default_tasks",
            "ALTER QUEUE default_tasks SET MODE FANOUT",
        ],
    );
    let rt = checkpoint_and_reopen(&path, rt);
    let catalog = rt.catalog();
    let mode = |name: &str| {
        catalog
            .collections
            .iter()
            .find(|c| c.name == name)
            .and_then(|c| c.queue_mode)
    };
    assert_eq!(
        (
            mode("fanout_tasks"),
            mode("work_tasks"),
            mode("default_tasks")
        ),
        (
            Some(QueueMode::Fanout),
            Some(QueueMode::Work),
            Some(QueueMode::Fanout)
        )
    );
}

#[test]
fn test_alter_queue_work_to_fanout_transition() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "CREATE QUEUE alerts WORK",
            "QUEUE PUSH alerts 'pre-1'",
            "QUEUE PUSH alerts 'pre-2'",
        ],
    );
    let read = exec(&rt, "QUEUE READ alerts CONSUMER alice COUNT 1");
    let pre_msg_id = text(only_record(&read), "message_id");
    assert!(text(
        only_record(&exec(&rt, "ALTER QUEUE alerts SET MODE FANOUT")),
        "message"
    )
    .contains("fanout"));
    exec(&rt, "QUEUE PUSH alerts 'post-1'");

    let mut bob_reads = Vec::new();
    loop {
        let r = exec(&rt, "QUEUE READ alerts CONSUMER bob COUNT 10");
        if r.result.records.is_empty() {
            break;
        }
        bob_reads.extend(r.result.records.iter().map(|rec| text(rec, "payload")));
    }
    assert!(
        bob_reads.contains(&"pre-2".to_string()),
        "bob should get pre-2 (not yet acked) after FANOUT switch"
    );
    assert!(
        bob_reads.contains(&"post-1".to_string()),
        "bob should get post-1 pushed after FANOUT switch"
    );
    exec(
        &rt,
        &format!("QUEUE ACK alerts GROUP _work_default '{pre_msg_id}'"),
    );
}

#[test]
fn test_work_queue_implicit_consumers_share_default_group() {
    let rt = rt();
    exec(&rt, "CREATE QUEUE work_tasks WORK");
    for i in 0..100 {
        exec(&rt, &format!("QUEUE PUSH work_tasks 'job-{i}'"));
    }
    let consumers = ["alice", "bob", "carol"];
    let mut counts: HashMap<&str, usize> = HashMap::new();
    let mut seen = HashSet::new();
    for i in 0.. {
        let consumer = consumers[i % consumers.len()];
        let read = exec(
            &rt,
            &format!("QUEUE READ work_tasks CONSUMER {consumer} COUNT 1"),
        );
        if read.result.records.is_empty() {
            break;
        }
        let rec = only_record(&read);
        assert_eq!(text(rec, "consumer"), consumer);
        assert!(seen.insert(text(rec, "message_id")));
        *counts.entry(consumer).or_default() += 1;
    }
    assert_eq!(
        (
            seen.len(),
            counts.get("alice"),
            counts.get("bob"),
            counts.get("carol")
        ),
        (100, Some(&34), Some(&33), Some(&33))
    );
    assert_eq!(
        exec(&rt, "QUEUE PENDING work_tasks GROUP _work_default")
            .result
            .records
            .len(),
        100
    );
}

#[test]
fn test_fanout_queue_broadcast_all_consumers_get_all_messages() {
    let rt = rt();
    exec(&rt, "CREATE QUEUE notifications FANOUT");
    for i in 0..100 {
        exec(&rt, &format!("QUEUE PUSH notifications 'msg-{i}'"));
    }
    let consumers = ["alice", "bob", "carol"];
    let mut per_consumer_ids: HashMap<&str, HashSet<String>> = HashMap::new();
    for consumer in &consumers {
        let mut seen = HashSet::new();
        loop {
            let read = exec(
                &rt,
                &format!("QUEUE READ notifications CONSUMER {consumer} COUNT 10"),
            );
            if read.result.records.is_empty() {
                break;
            }
            for rec in &read.result.records {
                let msg_id = text(rec, "message_id");
                exec(
                    &rt,
                    &format!("QUEUE ACK notifications GROUP _fanout_{consumer} '{msg_id}'"),
                );
                seen.insert(text(rec, "payload"));
            }
        }
        per_consumer_ids.insert(consumer, seen);
    }
    for consumer in &consumers {
        assert_eq!(
            per_consumer_ids[consumer].len(),
            100,
            "consumer {consumer} should receive all 100 messages in FANOUT mode"
        );
    }
}

#[test]
fn test_fanout_queue_ack_isolation() {
    let rt = rt();
    exec_all(
        &rt,
        &["CREATE QUEUE events FANOUT", "QUEUE PUSH events 'hello'"],
    );
    let msg_id = text(
        only_record(&exec(&rt, "QUEUE READ events CONSUMER alice COUNT 1")),
        "message_id",
    );
    exec(
        &rt,
        &format!("QUEUE ACK events GROUP _fanout_alice '{msg_id}'"),
    );
    let read_bob = exec(&rt, "QUEUE READ events CONSUMER bob COUNT 1");
    assert_eq!(
        read_bob.result.records.len(),
        1,
        "bob must still see the message after alice acked it"
    );
    assert_eq!(msg_id, text(&read_bob.result.records[0], "message_id"));
}

#[test]
fn test_ordering_key_serializes_grouped_delivery_and_exposes_key() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "CREATE QUEUE keyed WORK",
            "QUEUE GROUP CREATE keyed workers",
            "QUEUE PUSH keyed 'a1' KEY 'account-a'",
            "QUEUE PUSH keyed 'a2' KEY 'account-a'",
            "QUEUE PUSH keyed 'b1' KEY 'account-b'",
        ],
    );
    let first = exec(&rt, "QUEUE READ keyed GROUP workers CONSUMER alice COUNT 1");
    let f0 = only_record(&first);
    assert_eq!(text(f0, "payload"), "a1");
    let first_id = text(f0, "message_id");

    assert_eq!(
        text(
            only_record(&exec(
                &rt,
                "QUEUE READ keyed GROUP workers CONSUMER bob COUNT 2"
            )),
            "payload"
        ),
        "b1"
    );
    let rows: Vec<_> = exec(&rt, "SELECT id, payload, key FROM QUEUE keyed")
        .result
        .records
        .iter()
        .map(|r| (text(r, "payload"), text(r, "key")))
        .collect();
    assert_eq!(
        rows,
        vec![
            ("a1".into(), "account-a".into()),
            ("a2".into(), "account-a".into()),
            ("b1".into(), "account-b".into())
        ]
    );

    exec(&rt, &format!("QUEUE ACK keyed GROUP workers '{first_id}'"));
    assert_eq!(
        text(
            only_record(&exec(
                &rt,
                "QUEUE READ keyed GROUP workers CONSUMER carol COUNT 1"
            )),
            "payload"
        ),
        "a2"
    );
}

#[test]
fn test_fanout_ordering_key_is_independent_per_consumer_group() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "CREATE QUEUE fanout_keyed FANOUT",
            "QUEUE PUSH fanout_keyed 'first' KEY 'tenant-1'",
            "QUEUE PUSH fanout_keyed 'second' KEY 'tenant-1'",
        ],
    );
    assert_eq!(
        text(
            only_record(&exec(&rt, "QUEUE READ fanout_keyed CONSUMER alice COUNT 1")),
            "payload"
        ),
        "first"
    );
    assert_eq!(
        text(
            only_record(&exec(&rt, "QUEUE READ fanout_keyed CONSUMER bob COUNT 1")),
            "payload"
        ),
        "first"
    );
    assert!(exec(&rt, "QUEUE READ fanout_keyed CONSUMER alice COUNT 1")
        .result
        .records
        .is_empty());
}

#[test]
fn test_ordering_key_rejects_priority_queue_push() {
    let rt = rt();
    exec(&rt, "CREATE QUEUE urgent_keyed PRIORITY");
    let err = rt
        .execute_query("QUEUE PUSH urgent_keyed 'job' KEY 'account-a'")
        .expect_err("must fail");
    assert!(format!("{err:?}").contains("ordering key"));
}

#[test]
fn test_fanout_queue_dlq_per_consumer() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "CREATE QUEUE alerts FANOUT WITH DLQ alerts_dlq MAX_ATTEMPTS 1",
            "QUEUE PUSH alerts 'critical'",
        ],
    );
    let msg_id = text(
        only_record(&exec(&rt, "QUEUE READ alerts CONSUMER alice COUNT 1")),
        "message_id",
    );
    exec(
        &rt,
        &format!("QUEUE NACK alerts GROUP _fanout_alice '{msg_id}'"),
    );
    let read_bob = exec(&rt, "QUEUE READ alerts CONSUMER bob COUNT 1");
    assert_eq!(
        read_bob.result.records.len(),
        1,
        "bob must not be affected by alice's DLQ move"
    );
}

#[test]
fn test_timeseries_persistent_reopen_retains_tags() {
    let path = PersistentDbPath::new("timeseries_reopen_tags");
    let rt = path.open_runtime();
    exec_all(&rt, &[
        "CREATE TIMESERIES cpu_metrics RETENTION 7 d",
        "INSERT INTO cpu_metrics (metric, value, tags, timestamp) VALUES ('cpu.idle', 94.8, {host: 'srv1', region: 'us-east'}, 1704067200000000000)",
    ]);
    let rt = checkpoint_and_reopen(&path, rt);
    let sel = exec(
        &rt,
        "SELECT metric, value, timestamp, tags FROM cpu_metrics WHERE metric = 'cpu.idle'",
    );
    let r = only_record(&sel);
    assert_eq!(
        (text(r, "metric"), uint(r, "timestamp")),
        ("cpu.idle".into(), 1_704_067_200_000_000_000)
    );
    let tags = decode_json_col(r, "tags");
    assert_eq!(
        tags.get("host").and_then(reddb::json::Value::as_str),
        Some("srv1")
    );
    assert_eq!(
        tags.get("region").and_then(reddb::json::Value::as_str),
        Some("us-east")
    );

    let entities = rt
        .db()
        .store()
        .get_collection("cpu_metrics")
        .expect("cpu_metrics")
        .query_all(|e| matches!(e.data, EntityData::TimeSeries(_)));
    assert_eq!(entities.len(), 1);
    let EntityData::TimeSeries(ts) = &entities[0].data else {
        panic!("expected ts");
    };
    assert_eq!(ts.series_id, Some(0));
    assert!(ts.tags.is_empty());
}

#[test]
fn test_create_timeseries_persists_contract_and_downsample_metadata() {
    let rt = rt();
    exec(
        &rt,
        "CREATE TIMESERIES cpu_metrics RETENTION 90 d DOWNSAMPLE 1h:5m:avg, 1d:1h:max",
    );
    let contract = rt
        .db()
        .collection_contract("cpu_metrics")
        .expect("contract");
    assert_eq!(
        (contract.declared_model, contract.default_ttl_ms),
        (CollectionModel::TimeSeries, Some(90 * 86_400_000))
    );

    let rows = rt.db().store().get_collection("red.timeseries.meta").expect("meta").query_all(|e| {
        e.data.as_row().is_some_and(|r| matches!(r.get_field("series"), Some(Value::Text(s)) if s.as_ref() == "cpu_metrics"))
    });
    assert_eq!(rows.len(), 1);
    let Some(Value::Array(vals)) = rows[0]
        .data
        .as_row()
        .expect("row")
        .get_field("downsample_policies")
    else {
        panic!("expected downsample policy array");
    };
    let rendered: Vec<String> = vals
        .iter()
        .map(|v| match v {
            Value::Text(t) => t.to_string(),
            other => panic!("unexpected policy: {other:?}"),
        })
        .collect();
    assert_eq!(rendered, vec!["1h:5m:avg", "1d:1h:max"]);
}

#[test]
fn test_insert_into_timeseries_uses_native_point_entities() {
    let rt = rt();
    let ts0 = 1_704_067_200_000_000_000u64;
    exec_all(&rt, &[
        "CREATE TIMESERIES cpu_metrics RETENTION 7 d",
        "INSERT INTO cpu_metrics (metric, value, tags, timestamp) VALUES ('cpu.idle', 94.8, {host: 'srv1', region: 'us-east'}, 1704067200000000000)",
        "INSERT INTO cpu_metrics (metric, value, tags) VALUES ('cpu.idle', 95.2, '{\"host\":\"srv2\"}')",
    ]);
    let sel = exec(&rt, "SELECT metric, value, timestamp, tags FROM cpu_metrics WHERE metric = 'cpu.idle' ORDER BY timestamp ASC");
    assert_eq!(sel.result.records.len(), 2);
    assert_eq!(
        (
            text(&sel.result.records[0], "metric"),
            uint(&sel.result.records[0], "timestamp")
        ),
        ("cpu.idle".into(), ts0)
    );
    let tags = decode_json_col(&sel.result.records[0], "tags");
    assert_eq!(
        (
            tags.get("host").and_then(reddb::json::Value::as_str),
            tags.get("region").and_then(reddb::json::Value::as_str)
        ),
        (Some("srv1"), Some("us-east"))
    );
    assert!(uint(&sel.result.records[1], "timestamp") > ts0);

    let filt = exec(&rt, "SELECT metric, value, tags FROM cpu_metrics WHERE tags.host = 'srv1' ORDER BY timestamp ASC");
    let f0 = only_record(&filt);
    assert_eq!(text(f0, "metric"), "cpu.idle");
    assert!((float(f0, "value") - 94.8).abs() < 0.0001);

    let mut entities = rt
        .db()
        .store()
        .get_collection("cpu_metrics")
        .expect("cpu_metrics")
        .query_all(|_| true);
    entities.sort_by_key(|e| e.id.raw());
    assert_eq!(entities.len(), 2);
    assert!(entities
        .iter()
        .all(|e| matches!(e.data, EntityData::TimeSeries(_))));
    let EntityData::TimeSeries(ts) = &entities[0].data else {
        panic!("expected ts");
    };
    assert_eq!(
        (
            ts.metric.as_str(),
            ts.series_id,
            ts.timestamp_ns,
            ts.value,
            ts.tags.is_empty()
        ),
        ("cpu.idle", Some(0), ts0, 94.8, true)
    );
}

#[test]
fn test_timeseries_series_dictionary_interns_canonical_tags() {
    let path = PersistentDbPath::new("timeseries_series_dictionary");
    let rt = path.open_runtime();
    exec_all(&rt, &[
        "CREATE TIMESERIES cpu_metrics RETENTION 7 d",
        "INSERT INTO cpu_metrics (metric, value, tags, timestamp) VALUES ('cpu.idle', 94.8, {region: 'us-east', host: 'srv1'}, 1)",
        "INSERT INTO cpu_metrics (metric, value, tags, timestamp) VALUES ('cpu.idle', 95.2, '{\"host\":\"srv1\",\"region\":\"us-east\"}', 2)",
        "INSERT INTO cpu_metrics (metric, value, tags, timestamp) VALUES ('cpu.idle', 96.0, '{\"host\":\"old\",\"host\":\"srv1\",\"region\":\"us-east\"}', 3)",
    ]);
    let sel = exec(&rt, "SELECT metric, value, timestamp, tags FROM cpu_metrics WHERE tags.host = 'srv1' ORDER BY timestamp ASC");
    assert_eq!(
        (
            sel.result.records.len(),
            uint(&sel.result.records[0], "timestamp")
        ),
        (3, 1)
    );
    let tags = decode_json_col(&sel.result.records[0], "tags");
    let keys: Vec<_> = tags.as_object().expect("obj").keys().cloned().collect();
    assert_eq!(keys, vec!["host", "region"]);
    assert_eq!(
        tags.get("host").and_then(reddb::json::Value::as_str),
        Some("srv1")
    );

    {
        let store = rt.db().store();
        let dict_rows = store.get_collection("red.timeseries.series").expect("dict").query_all(|e| {
            e.data.as_row().is_some_and(|r| matches!(r.get_field("collection"), Some(Value::Text(n)) if &**n == "cpu_metrics"))
        });
        assert_eq!(dict_rows.len(), 1);
        let points = store
            .get_collection("cpu_metrics")
            .expect("cpu_metrics")
            .query_all(|e| matches!(e.data, EntityData::TimeSeries(_)));
        assert_eq!(points.len(), 3);
        for pt in points {
            let EntityData::TimeSeries(ts) = pt.data else {
                panic!("expected ts");
            };
            assert_eq!((ts.series_id, ts.tags.is_empty()), (Some(0), true));
        }
    }

    let rt = checkpoint_and_reopen(&path, rt);
    assert_eq!(exec(&rt, "SELECT timestamp, tags FROM cpu_metrics WHERE tags.region = 'us-east' ORDER BY timestamp ASC").result.records.len(), 3);
}

#[test]
fn test_timeseries_tag_index_filters_series_for_equality_and_in_after_reopen() {
    let path = PersistentDbPath::new("timeseries_tag_index");
    let rt = path.open_runtime();
    exec_all(&rt, &[
        "CREATE TIMESERIES cpu_metrics RETENTION 7 d",
        "INSERT INTO cpu_metrics (metric, value, tags, timestamp) VALUES ('cpu.idle', 94.8, {host: 'srv1', region: 'us-east'}, 1)",
        "INSERT INTO cpu_metrics (metric, value, tags, timestamp) VALUES ('cpu.idle', 95.2, {host: 'srv2', region: 'us-west'}, 2)",
        "INSERT INTO cpu_metrics (metric, value, tags, timestamp) VALUES ('cpu.idle', 96.0, {host: 'srv3', region: 'us-east'}, 3)",
        "INSERT INTO cpu_metrics (metric, value, tags, timestamp) VALUES ('cpu.idle', 97.0, {host: 'srv1', region: 'us-east'}, 4)",
    ]);
    let host_rows = rt
        .db()
        .store()
        .get_collection("red.timeseries.tag_index")
        .expect("tag_index")
        .query_all(|e| {
            e.data.as_row().is_some_and(|r| {
                matches!(r.get_field("collection"), Some(Value::Text(n)) if &**n == "cpu_metrics")
                    && matches!(r.get_field("tag_key"), Some(Value::Text(k)) if &**k == "host")
            })
        });
    assert_eq!(host_rows.len(), 3);

    let timestamps = |rt: &RedDBRuntime, sql: &str| -> Vec<u64> {
        exec(rt, sql)
            .result
            .records
            .iter()
            .map(|r| uint(r, "timestamp"))
            .collect()
    };
    assert_eq!(
        timestamps(
            &rt,
            "SELECT timestamp FROM cpu_metrics WHERE tags.host = 'srv1' ORDER BY timestamp ASC"
        ),
        vec![1, 4]
    );
    reddb::runtime::reset_timeseries_tag_index_observability();
    assert_eq!(timestamps(&rt, "SELECT timestamp FROM cpu_metrics WHERE tags.host IN ('srv1', 'srv3') ORDER BY timestamp ASC"), vec![1, 3, 4]);
    assert_eq!(reddb::runtime::timeseries_tag_index_observed_points(), 3);

    let rt = checkpoint_and_reopen(&path, rt);
    assert_eq!(timestamps(&rt, "SELECT timestamp FROM cpu_metrics WHERE tags.region = 'us-east' ORDER BY timestamp ASC"), vec![1, 3, 4]);
}

#[test]
fn test_timeseries_time_bucket_aggregate_query() {
    let rt = rt();
    exec(&rt, "CREATE TIMESERIES cpu_metrics RETENTION 7 d");
    let store = rt.db().store();
    let five_min = 300_000_000_000u64;
    for (timestamp_ns, value) in [(0, 10.0), (60_000_000_000, 20.0), (five_min, 30.0)] {
        let entity = UnifiedEntity::new(
            EntityId::new(0),
            EntityKind::TimeSeriesPoint(Box::new(TimeSeriesPointKind {
                series: "cpu_metrics".into(),
                metric: "cpu.usage".into(),
            })),
            EntityData::TimeSeries(Box::new(TimeSeriesData {
                metric: "cpu.usage".into(),
                series_id: None,
                timestamp_ns,
                value,
                tags: HashMap::new(),
                fields: HashMap::new(),
            })),
        );
        store.insert_auto("cpu_metrics", entity).expect("insert ts");
    }
    assert_eq!(
        exec(
            &rt,
            "SELECT metric, value FROM cpu_metrics WHERE metric = 'cpu.usage'"
        )
        .result
        .records
        .len(),
        3
    );
    let res = exec(&rt, "SELECT time_bucket(5m) AS bucket, avg(value) AS avg_value, count(*) AS samples FROM cpu_metrics WHERE metric = 'cpu.usage' GROUP BY time_bucket(5m)");
    let mut rows: Vec<(u64, f64, u64)> = res
        .result
        .records
        .iter()
        .map(|r| (uint(r, "bucket"), float(r, "avg_value"), uint(r, "samples")))
        .collect();
    rows.sort_by_key(|(b, _, _)| *b);
    assert_eq!(rows, vec![(0, 15.0, 2), (five_min, 30.0, 1)]);
}

#[test]
fn test_queue_mode_visible_in_red_collections() {
    let rt = rt();
    exec_all(
        &rt,
        &[
            "CREATE QUEUE notifications FANOUT",
            "CREATE QUEUE tasks WORK",
            "CREATE QUEUE standard_tasks STANDARD",
            "CREATE QUEUE fifo_tasks FIFO",
        ],
    );
    let modes: HashMap<String, String> = exec(
        &rt,
        "SELECT name, queue_mode FROM red.collections WHERE model = 'queue'",
    )
    .result
    .records
    .iter()
    .filter(|r| r.get("queue_mode") != Some(&Value::Null))
    .map(|r| (text(r, "name"), text(r, "queue_mode")))
    .collect();
    for (name, expected) in [
        ("notifications", "fanout"),
        ("tasks", "work"),
        ("standard_tasks", "work"),
        ("fifo_tasks", "work"),
    ] {
        assert_eq!(modes.get(name).map(String::as_str), Some(expected));
    }
}

#[test]
fn test_non_queue_collections_have_null_queue_mode() {
    let rt = rt();
    exec(
        &rt,
        "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)",
    );
    assert_eq!(
        only_record(&exec(
            &rt,
            "SELECT name, queue_mode FROM red.collections WHERE name = 'users'"
        ))
        .get("queue_mode"),
        Some(&Value::Null)
    );
}
