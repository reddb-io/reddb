//! Parser hardening test suite for the Queue DSL (issue #103).

mod support {
    pub mod parser_hardening;
}

use proptest::prelude::*;
use reddb_rql::ast::{
    AlterQueueQuery, CreateQueueQuery, QueryExpr, QueueCommand, QueueSide,
    DEFAULT_QUEUE_IN_FLIGHT_CAP_PER_GROUP, DEFAULT_QUEUE_LOCK_DEADLINE_MS,
    DEFAULT_QUEUE_MAX_ATTEMPTS,
};
use reddb_server::storage::queue::QueueMode;
use support::parser_hardening::{
    self as harness, assert_corpus_no_panic, assert_oversized_err, assert_rql_roundtrips,
    corpus::queue_adversarial_inputs, one_of_static, parse_query, queue_grammar, RqlParser,
};

#[test]
fn queue_parser_does_not_panic_on_adversarial_corpus() {
    assert_corpus_no_panic::<RqlParser>("queue", queue_adversarial_inputs());
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 256, max_shrink_iters: 64, ..ProptestConfig::default() })]

    #[test]
    fn proptest_create_queue_roundtrips(s in queue_grammar::create_queue_stmt()) {
        assert_rql_roundtrips(&s, "create queue")?;
    }

    #[test]
    fn proptest_queue_push_roundtrips(s in queue_grammar::queue_push_stmt()) {
        assert_rql_roundtrips(&s, "queue push")?;
    }

    #[test]
    fn proptest_queue_pop_roundtrips(s in queue_grammar::queue_pop_stmt()) {
        assert_rql_roundtrips(&s, "queue pop")?;
    }

    #[test]
    fn proptest_priority_modifier_roundtrips(s in queue_grammar::priority_modifier_stmt()) {
        assert_rql_roundtrips(&s, "priority modifier")?;
    }

    #[test]
    fn proptest_consumer_group_roundtrips(s in queue_grammar::consumer_group_stmt()) {
        assert_rql_roundtrips(&s, "consumer group syntax")?;
    }

    #[test]
    fn proptest_queue_arbitrary_suffix_no_panic(
        prefix in one_of_static(&[
            "CREATE QUEUE ", "DROP QUEUE ", "QUEUE PUSH ", "QUEUE POP ",
            "QUEUE GROUP CREATE ", "QUEUE READ ", "QUEUE CLAIM ",
        ]),
        suffix in ".{0,512}",
    ) {
        harness::roundtrip_property::<RqlParser>(&format!("{prefix}{suffix}"));
    }

    #[test]
    fn proptest_queue_push_input_size_limit_enforced(len in 200usize..2000) {
        assert_oversized_err(&format!("QUEUE PUSH q '{}'", "x".repeat(len)), "oversized push payload")?;
    }
}

fn parse_create_queue(input: &str) -> CreateQueueQuery {
    match parse_query(input) {
        QueryExpr::CreateQueue(cq) => cq,
        other => panic!("expected CreateQueue, got {other:?}"),
    }
}

fn parse_alter_queue(input: &str) -> AlterQueueQuery {
    match parse_query(input) {
        QueryExpr::AlterQueue(aq) => aq,
        other => panic!("expected AlterQueue, got {other:?}"),
    }
}

fn parse_queue_cmd(input: &str) -> QueueCommand {
    match parse_query(input) {
        QueryExpr::QueueCommand(cmd) => cmd,
        other => panic!("expected QueueCommand, got {other:?}"),
    }
}

#[test]
fn create_queue_with_max_size_and_priority_parses() {
    let cq = parse_create_queue("CREATE QUEUE tasks MAX_SIZE 1000 PRIORITY");
    assert_eq!(
        (
            cq.name.as_str(),
            cq.mode,
            cq.max_size,
            cq.priority,
            cq.max_attempts,
            cq.dlq
        ),
        ("tasks", QueueMode::Work, Some(1000), true, 3, None)
    );
}

#[test]
fn create_and_alter_queue_mode_parse() {
    let cq = parse_create_queue("CREATE QUEUE tasks FANOUT");
    assert_eq!((cq.name.as_str(), cq.mode), ("tasks", QueueMode::Fanout));
    let aq = parse_alter_queue("ALTER QUEUE tasks SET MODE WORK");
    assert_eq!(
        (aq.name.as_str(), aq.mode),
        ("tasks", Some(QueueMode::Work))
    );
}

#[test]
fn create_queue_with_dlq_and_max_attempts_parses() {
    let cq = parse_create_queue("CREATE QUEUE tasks WITH DLQ failed MAX_ATTEMPTS 5");
    assert_eq!(
        (cq.name.as_str(), cq.dlq.as_deref(), cq.max_attempts),
        ("tasks", Some("failed"), 5)
    );
}

#[test]
fn create_queue_with_lock_deadline_and_in_flight_cap_parses() {
    let cq =
        parse_create_queue("CREATE QUEUE tasks LOCK_DEADLINE_MS 45000 IN_FLIGHT_CAP_PER_GROUP 250");
    assert_eq!(
        (
            cq.name.as_str(),
            cq.lock_deadline_ms,
            cq.in_flight_cap_per_group
        ),
        ("tasks", 45_000, 250)
    );
}

#[test]
fn create_queue_defaults_for_policy_clauses() {
    let cq = parse_create_queue("CREATE QUEUE tasks");
    assert_eq!(
        (
            cq.max_attempts,
            cq.lock_deadline_ms,
            cq.in_flight_cap_per_group,
            cq.dlq
        ),
        (
            DEFAULT_QUEUE_MAX_ATTEMPTS,
            DEFAULT_QUEUE_LOCK_DEADLINE_MS,
            DEFAULT_QUEUE_IN_FLIGHT_CAP_PER_GROUP,
            None
        )
    );
}

#[test]
fn alter_queue_set_max_attempts_parses() {
    let aq = parse_alter_queue("ALTER QUEUE tasks SET MAX_ATTEMPTS 7");
    assert_eq!(
        (
            aq.name.as_str(),
            aq.max_attempts,
            aq.mode,
            aq.lock_deadline_ms
        ),
        ("tasks", Some(7), None, None)
    );
}

#[test]
fn alter_queue_set_lock_deadline_parses() {
    assert_eq!(
        parse_alter_queue("ALTER QUEUE tasks SET LOCK_DEADLINE_MS 60000").lock_deadline_ms,
        Some(60_000)
    );
}

#[test]
fn alter_queue_set_in_flight_cap_parses() {
    assert_eq!(
        parse_alter_queue("ALTER QUEUE tasks SET IN_FLIGHT_CAP_PER_GROUP 42")
            .in_flight_cap_per_group,
        Some(42)
    );
}

#[test]
fn alter_queue_set_dlq_parses() {
    assert_eq!(
        parse_alter_queue("ALTER QUEUE tasks SET DLQ failed")
            .dlq
            .as_deref(),
        Some("failed")
    );
}

#[test]
fn create_queue_if_not_exists_sets_flag() {
    let cq = parse_create_queue("CREATE QUEUE IF NOT EXISTS tasks");
    assert!(cq.if_not_exists, "IF NOT EXISTS flag must be set");
    assert_eq!(cq.name, "tasks");
}

#[test]
fn queue_push_string_payload_parses() {
    match parse_queue_cmd("QUEUE PUSH tasks 'hello world'") {
        QueueCommand::Push {
            queue,
            side,
            priority,
            ..
        } => {
            assert_eq!(
                (queue.as_str(), side, priority),
                ("tasks", QueueSide::Right, None)
            );
        }
        other => panic!("expected QueueCommand::Push, got {other:?}"),
    }
}

#[test]
fn queue_push_with_priority_modifier_parses() {
    match parse_queue_cmd("QUEUE PUSH tasks 'x' PRIORITY 7") {
        QueueCommand::Push { priority, .. } => assert_eq!(priority, Some(7)),
        other => panic!("expected QueueCommand::Push, got {other:?}"),
    }
}

#[test]
fn queue_pop_with_count_parses() {
    match parse_queue_cmd("QUEUE POP tasks COUNT 5") {
        QueueCommand::Pop { queue, count, side } => {
            assert_eq!((queue.as_str(), count, side), ("tasks", 5, QueueSide::Left));
        }
        other => panic!("expected QueueCommand::Pop, got {other:?}"),
    }
}

#[test]
fn queue_lpush_rpop_aliases_set_side() {
    match parse_queue_cmd("QUEUE LPUSH tasks 'left'") {
        QueueCommand::Push { side, .. } => assert_eq!(side, QueueSide::Left),
        other => panic!("expected Push, got {other:?}"),
    }
    match parse_queue_cmd("QUEUE RPOP tasks") {
        QueueCommand::Pop { side, .. } => assert_eq!(side, QueueSide::Right),
        other => panic!("expected Pop, got {other:?}"),
    }
}

#[test]
fn queue_group_create_parses() {
    match parse_queue_cmd("QUEUE GROUP CREATE tasks workers") {
        QueueCommand::GroupCreate { queue, group } => {
            assert_eq!((queue, group), ("tasks".into(), "workers".into()))
        }
        other => panic!("expected GroupCreate, got {other:?}"),
    }
}

#[test]
fn queue_claim_full_shape_parses() {
    match parse_queue_cmd("QUEUE CLAIM tasks GROUP workers CONSUMER worker2 MIN_IDLE 60000") {
        QueueCommand::Claim {
            queue,
            group,
            consumer,
            min_idle_ms,
        } => {
            assert_eq!(
                (
                    queue.as_str(),
                    group.as_str(),
                    consumer.as_str(),
                    min_idle_ms
                ),
                ("tasks", "workers", "worker2", 60_000)
            );
        }
        other => panic!("expected Claim, got {other:?}"),
    }
}

#[test]
fn queue_extend_delivery_lease_parses() {
    match parse_queue_cmd("QUEUE EXTEND tasks WITH delivery_id = 'opaque-delivery'") {
        QueueCommand::Extend { queue, delivery_id } => {
            assert_eq!(
                (queue.as_str(), delivery_id.as_str()),
                ("tasks", "opaque-delivery")
            );
        }
        other => panic!("expected Extend, got {other:?}"),
    }
}

#[test]
fn drop_queue_if_exists_parses() {
    match parse_query("DROP QUEUE IF EXISTS tasks") {
        QueryExpr::DropQueue(dq) => assert_eq!((dq.name.as_str(), dq.if_exists), ("tasks", true)),
        other => panic!("expected DropQueue, got {other:?}"),
    }
}
