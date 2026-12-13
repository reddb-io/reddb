use crate::support::{exec, in_memory_runtime as rt, text, uint};
use reddb::catalog::{CollectionModel, SubscriptionOperation};
use reddb::runtime::mvcc::{clear_current_tenant, set_current_tenant};
use reddb::storage::query::unified::UnifiedRecord;
use reddb::RedDBRuntime;
use reddb_types::Value;

fn exec_err(rt: &RedDBRuntime, sql: &str) -> String {
    rt.execute_query(sql)
        .expect_err(&format!("expected error for {sql}"))
        .to_string()
}

fn read_event_payload(rt: &RedDBRuntime, queue: &str) -> serde_json::Value {
    let result = exec(
        rt,
        &format!("QUEUE READ {queue} GROUP evt_readers CONSUMER c1 COUNT 1"),
    );
    let record = result
        .result
        .records
        .into_iter()
        .next()
        .unwrap_or_else(|| panic!("no event in queue {queue}"));
    match record.get("payload") {
        Some(Value::Json(bytes)) => {
            serde_json::from_slice(bytes).expect("valid JSON event payload")
        }
        other => panic!("expected Json payload, got {other:?}"),
    }
}

fn setup_event_queue_group(rt: &RedDBRuntime, queue: &str) {
    exec(rt, &format!("QUEUE GROUP CREATE {queue} evt_readers"));
}

fn is_fanout_queue(rt: &RedDBRuntime, queue: &str) -> bool {
    rt.db()
        .store()
        .get_config(&format!("queue.{queue}.mode"))
        .is_some_and(|v| format!("{v:?}").contains("fanout"))
}

fn text_array(record: &UnifiedRecord, field: &str) -> Vec<String> {
    match record.get(field) {
        Some(Value::Array(values)) => values
            .iter()
            .map(|v| match v {
                Value::Text(t) => t.to_string(),
                other => panic!("expected text array item in {field}, got {other:?}"),
            })
            .collect(),
        other => panic!("expected array field {field}, got {other:?}"),
    }
}

#[test]
fn red_subscriptions_lists_event_subscription_status() {
    let rt = rt();
    exec(
        &rt,
        "CREATE TABLE users (id INT, email TEXT, status TEXT) WITH EVENTS (INSERT, UPDATE) REDACT (email) WHERE status = 'active'",
    );
    let result = exec(
        &rt,
        "SELECT name, collection, target_queue, mode, ops_filter, where_filter, redact_fields, enabled, outbox_lag_ms, dlq_count, created_at FROM red.subscriptions",
    );
    assert_eq!(result.result.records.len(), 1);
    let row = &result.result.records[0];
    assert_eq!(text(row, "collection"), "users");
    assert_eq!(text(row, "target_queue"), "users_events");
    assert_eq!(text(row, "mode"), "FANOUT");
    assert_eq!(text_array(row, "ops_filter"), vec!["INSERT", "UPDATE"]);
    assert_eq!(text(row, "where_filter"), "status = 'active'");
    assert_eq!(text_array(row, "redact_fields"), vec!["email"]);
    assert_eq!(row.get("enabled"), Some(&Value::Boolean(true)));
    assert_eq!(uint(row, "outbox_lag_ms"), 0);
    assert_eq!(uint(row, "dlq_count"), 0);
    assert!(matches!(row.get("created_at"), Some(Value::TimestampMs(_))));
}

#[test]
fn events_status_filters_subscriptions_by_collection() {
    let rt = rt();
    exec(
        &rt,
        "CREATE TABLE users (id INT) WITH EVENTS TO users_audit",
    );
    exec(
        &rt,
        "CREATE TABLE orders (id INT) WITH EVENTS TO orders_audit",
    );
    let result = exec(&rt, "EVENTS STATUS users");
    assert_eq!(result.result.records.len(), 1);
    assert_eq!(text(&result.result.records[0], "collection"), "users");
    assert_eq!(
        text(&result.result.records[0], "target_queue"),
        "users_audit"
    );
}

#[test]
fn events_status_reports_outbox_dlq_count() {
    let rt = rt();
    exec(&rt, "CREATE QUEUE audit_events FANOUT MAX_SIZE 1");
    exec(
        &rt,
        "CREATE TABLE users (id INT) WITH EVENTS TO audit_events",
    );
    exec(&rt, "INSERT INTO users (id) VALUES (1)");
    exec(&rt, "INSERT INTO users (id) VALUES (2)");
    let result = exec(&rt, "EVENTS STATUS users");
    assert_eq!(result.result.records.len(), 1);
    assert_eq!(uint(&result.result.records[0], "dlq_count"), 1);
}

#[test]
fn create_table_with_events_persists_subscription_and_auto_queue() {
    let rt = rt();
    exec(
        &rt,
        "CREATE TABLE users (id INT, email TEXT, phone TEXT, status TEXT) WITH EVENTS (INSERT, UPDATE) REDACT (email, phone) WHERE status = 'active'",
    );
    let users = rt
        .db()
        .collection_contract("users")
        .expect("users contract");
    assert_eq!(users.subscriptions.len(), 1);
    let sub = &users.subscriptions[0];
    assert_eq!(sub.source, "users");
    assert_eq!(sub.target_queue, "users_events");
    assert_eq!(
        sub.ops_filter,
        vec![SubscriptionOperation::Insert, SubscriptionOperation::Update]
    );
    assert_eq!(sub.redact_fields, vec!["email", "phone"]);
    assert_eq!(sub.where_filter.as_deref(), Some("status = 'active'"));

    let queue = rt
        .db()
        .collection_contract("users_events")
        .expect("auto-created event queue");
    assert_eq!(queue.declared_model, CollectionModel::Queue);
    assert!(
        is_fanout_queue(&rt, "users_events"),
        "auto-created queue should be marked fanout"
    );
}

#[test]
fn explicit_event_queue_is_created_and_alter_can_disable_events() {
    let rt = rt();
    exec(&rt, "CREATE TABLE users (id INT) WITH EVENTS TO audit_log");
    assert!(rt.db().collection_contract("audit_log").is_some());
    exec(&rt, "ALTER TABLE users DISABLE EVENTS");
    assert!(
        !rt.db()
            .collection_contract("users")
            .expect("users")
            .subscriptions[0]
            .enabled
    );
}

#[test]
fn event_subscription_cycle_is_rejected() {
    let rt = rt();
    exec(&rt, "CREATE TABLE users (id INT)");
    exec(&rt, "CREATE TABLE audit (id INT) WITH EVENTS TO users");
    let err = exec_err(&rt, "ALTER TABLE users ENABLE EVENTS TO audit");
    assert!(
        err.contains("subscription would create cycle"),
        "unexpected error: {err}"
    );
}

// ── REDACT conformance ─────────────────────────────────────────────────────

#[test]
fn redact_flat_field_removed_from_insert_event() {
    let rt = rt();
    exec(
        &rt,
        "CREATE TABLE users (id INT, email TEXT, name TEXT) WITH EVENTS (INSERT) REDACT (email)",
    );
    setup_event_queue_group(&rt, "users_events");
    exec(
        &rt,
        "INSERT INTO users (id, email, name) VALUES (1, 'alice@example.com', 'Alice')",
    );
    let after = &read_event_payload(&rt, "users_events")["after"];
    assert_eq!(after["email"].as_str(), Some("[REDACTED]"));
    assert_eq!(after["name"].as_str(), Some("Alice"));
}

#[test]
fn redact_multiple_fields_all_removed() {
    let rt = rt();
    exec(&rt, "CREATE TABLE accounts (id INT, email TEXT, phone TEXT, ssn TEXT, label TEXT) WITH EVENTS (INSERT) REDACT (email, phone, ssn)");
    setup_event_queue_group(&rt, "accounts_events");
    exec(&rt, "INSERT INTO accounts (id, email, phone, ssn, label) VALUES (1, 'x@x.com', '555', '123-45-6789', 'main')");
    let after = &read_event_payload(&rt, "accounts_events")["after"];
    for field in ["email", "phone", "ssn"] {
        assert_eq!(after[field].as_str(), Some("[REDACTED]"), "{field}");
    }
    assert_eq!(after["label"].as_str(), Some("main"));
}

#[test]
fn redact_nested_dotted_path() {
    let rt = rt();
    exec(
        &rt,
        "CREATE TABLE docs (id INT, body JSON) WITH EVENTS (INSERT) REDACT (body.user.email)",
    );
    setup_event_queue_group(&rt, "docs_events");
    exec(
        &rt,
        r#"INSERT INTO docs (id, body) VALUES (1, {"user":{"email":"secret@example.com","name":"Bob"},"title":"hello"})"#,
    );
    let user = &read_event_payload(&rt, "docs_events")["after"]["body"]["user"];
    assert_eq!(user["email"].as_str(), Some("[REDACTED]"));
    assert_eq!(user["name"].as_str(), Some("Bob"));
}

#[test]
fn redact_wildcard_nested_path() {
    let rt = rt();
    exec(
        &rt,
        "CREATE TABLE events_log (id INT, body JSON) WITH EVENTS (INSERT) REDACT (body.*.email)",
    );
    setup_event_queue_group(&rt, "events_log_events");
    exec(
        &rt,
        r#"INSERT INTO events_log (id, body) VALUES (1, {"sender":{"email":"a@x.com","name":"A"},"recipient":{"email":"b@x.com","name":"B"}})"#,
    );
    let body = &read_event_payload(&rt, "events_log_events")["after"]["body"];
    assert_eq!(body["sender"]["email"].as_str(), Some("[REDACTED]"));
    assert_eq!(body["recipient"]["email"].as_str(), Some("[REDACTED]"));
    assert_eq!(body["sender"]["name"].as_str(), Some("A"));
}

#[test]
fn redact_applied_to_before_in_delete_event() {
    let rt = rt();
    exec(&rt, "CREATE TABLE profiles (id INT, email TEXT, role TEXT) WITH EVENTS (INSERT, DELETE) REDACT (email)");
    setup_event_queue_group(&rt, "profiles_events");
    exec(
        &rt,
        "INSERT INTO profiles (id, email, role) VALUES (42, 'del@example.com', 'admin')",
    );
    read_event_payload(&rt, "profiles_events");

    exec(&rt, "DELETE FROM profiles WHERE id = 42");
    let payload = read_event_payload(&rt, "profiles_events");
    assert_eq!(payload["op"].as_str(), Some("delete"));
    assert_eq!(payload["before"]["email"].as_str(), Some("[REDACTED]"));
    assert_eq!(payload["before"]["role"].as_str(), Some("admin"));
}

// ── Tenant isolation conformance ───────────────────────────────────────────

#[test]
fn tenant_insert_routes_to_tenant_scoped_queue() {
    let rt = rt();
    exec(&rt, "CREATE TABLE users (id INT, name TEXT) WITH EVENTS");
    set_current_tenant("acme".to_string());
    exec(&rt, "INSERT INTO users (id, name) VALUES (1, 'Alice')");
    clear_current_tenant();

    setup_event_queue_group(&rt, "acme__users_events");
    let payload = read_event_payload(&rt, "acme__users_events");
    assert_eq!(payload["tenant"].as_str(), Some("acme"));
    assert_eq!(payload["op"].as_str(), Some("insert"));
    assert!(rt
        .db()
        .collection_contract("globex__users_events")
        .is_none());
}

#[test]
fn cross_tenant_subscription_rejected_without_capability() {
    let rt = rt();
    exec(&rt, "CREATE TABLE users (id INT) WITH EVENTS");
    set_current_tenant("acme".to_string());
    let err = exec_err(
        &rt,
        "ALTER TABLE users ENABLE EVENTS TO global_audit ON ALL TENANTS",
    );
    clear_current_tenant();
    assert!(
        err.contains("cross-tenant") || err.contains("cluster-admin"),
        "unexpected error: {err}"
    );
}

#[test]
fn cross_tenant_subscription_allowed_for_cluster_admin() {
    let rt = rt();
    exec(&rt, "CREATE TABLE users (id INT) WITH EVENTS");
    exec(
        &rt,
        "ALTER TABLE users ENABLE EVENTS TO global_audit ON ALL TENANTS",
    );
    let contract = rt
        .db()
        .collection_contract("users")
        .expect("users contract");
    let sub = contract
        .subscriptions
        .iter()
        .find(|s| s.target_queue == "global_audit")
        .expect("global_audit subscription should exist");
    assert!(sub.all_tenants, "subscription must be all_tenants");
}

// ── Issue #296: multi-subscription per collection ──────────────────────────

#[test]
fn add_two_subscriptions_both_receive_insert_event() {
    let rt = rt();
    exec(
        &rt,
        "CREATE TABLE orders (id INT, customer TEXT, amount INT)",
    );
    exec(&rt, "ALTER TABLE orders ADD SUBSCRIPTION s1 TO q1");
    exec(&rt, "ALTER TABLE orders ADD SUBSCRIPTION s2 TO q2");

    let contract = rt
        .db()
        .collection_contract("orders")
        .expect("orders contract");
    assert_eq!(contract.subscriptions.len(), 2);
    for (name, q) in [("s1", "q1"), ("s2", "q2")] {
        assert!(contract
            .subscriptions
            .iter()
            .any(|s| s.name == name && s.target_queue == q));
        assert!(
            is_fanout_queue(&rt, q),
            "{q} should be a fanout event queue"
        );
        setup_event_queue_group(&rt, q);
    }

    exec(
        &rt,
        "INSERT INTO orders (id, customer, amount) VALUES (1, 'alice', 100)",
    );
    for q in ["q1", "q2"] {
        let ev = read_event_payload(&rt, q);
        assert_eq!(ev["op"], "insert");
        assert_eq!(ev["collection"], "orders");
    }
}

#[test]
fn redact_applied_per_subscription_independently() {
    let rt = rt();
    exec(&rt, "CREATE TABLE users2 (id INT, email TEXT, phone TEXT)");
    exec(
        &rt,
        "ALTER TABLE users2 ADD SUBSCRIPTION masked TO q_masked REDACT (email)",
    );
    exec(
        &rt,
        "ALTER TABLE users2 ADD SUBSCRIPTION unredacted TO q_unredacted",
    );
    setup_event_queue_group(&rt, "q_masked");
    setup_event_queue_group(&rt, "q_unredacted");
    exec(
        &rt,
        "INSERT INTO users2 (id, email, phone) VALUES (1, 'a@b.com', '555')",
    );

    assert_eq!(
        read_event_payload(&rt, "q_masked")["after"]["email"],
        "[REDACTED]"
    );
    assert_eq!(
        read_event_payload(&rt, "q_unredacted")["after"]["email"],
        "a@b.com"
    );
}

#[test]
fn drop_subscription_stops_events_to_that_queue() {
    let rt = rt();
    exec(&rt, "CREATE TABLE events3 (id INT, val TEXT)");
    exec(&rt, "ALTER TABLE events3 ADD SUBSCRIPTION s1 TO e3_q1");
    exec(&rt, "ALTER TABLE events3 ADD SUBSCRIPTION s2 TO e3_q2");
    exec(&rt, "ALTER TABLE events3 DROP SUBSCRIPTION s1");

    let contract = rt
        .db()
        .collection_contract("events3")
        .expect("events3 contract");
    assert_eq!(contract.subscriptions.len(), 1);
    assert_eq!(contract.subscriptions[0].name, "s2");

    setup_event_queue_group(&rt, "e3_q2");
    exec(&rt, "INSERT INTO events3 (id, val) VALUES (1, 'x')");
    assert_eq!(read_event_payload(&rt, "e3_q2")["op"], "insert");

    setup_event_queue_group(&rt, "e3_q1");
    let result = exec(
        &rt,
        "QUEUE READ e3_q1 GROUP evt_readers CONSUMER c1 COUNT 1",
    );
    assert!(
        result.result.records.is_empty(),
        "e3_q1 should be empty after s1 was dropped"
    );
}
