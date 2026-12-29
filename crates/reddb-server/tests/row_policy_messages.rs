//! Row policies and tenancy on queues and on graph inserts. A message that the
//! caller may not see stays in the queue, and no command shows it or acts on it.
use reddb_server::auth::{Role, UserId};
use reddb_server::runtime::mvcc::{
    clear_current_auth_identity, clear_current_connection_id, clear_current_tenant,
    set_current_auth_principal, set_current_connection_id, set_current_tenant,
};
use reddb_server::runtime::RuntimeQueryResult;
use reddb_server::{RedDBOptions, RedDBResult, RedDBRuntime};
use reddb_types::Value;

const TENANCY: &[&str] = &["ALTER TABLE jobs ENABLE TENANCY ON (payload.org)"];
const POLICY: &[&str] = &[
    "CREATE POLICY own ON MESSAGES OF jobs USING (payload.org = CURRENT_TENANT())",
    "ALTER TABLE jobs ENABLE ROW LEVEL SECURITY",
];
/// The clerk of acme sees every message and may remove those of acme.
const REMOVE_OWN: &[&str] = &[
    "CREATE POLICY see ON MESSAGES OF jobs FOR SELECT USING (true)",
    "CREATE POLICY remove ON MESSAGES OF jobs FOR DELETE USING (payload.org = 'acme')",
    "ALTER TABLE jobs ENABLE ROW LEVEL SECURITY",
];

/// The queue `jobs` with a message of globex and then one of acme.
fn jobs(options: &str, protection: &[&str]) -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    root(
        &runtime,
        &[
            &format!("CREATE QUEUE jobs {options}"),
            "QUEUE GROUP CREATE jobs workers",
            "QUEUE PUSH jobs {org: 'globex', n: 1}",
            "QUEUE PUSH jobs {org: 'acme', n: 2}",
        ],
    );
    root(&runtime, protection);
    runtime
}

/// Without an identity, as an embedded caller, which policies don't limit.
fn root(runtime: &RedDBRuntime, statements: &[&str]) {
    for sql in statements {
        runtime.execute_query(sql).expect(sql);
    }
}

fn acting<T>(role: Role, tenant: Option<&str>, run: impl FnOnce() -> T) -> T {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            clear_current_auth_identity();
            clear_current_tenant();
        }
    }
    let _reset = Reset;
    set_current_auth_principal(UserId::from_parts(tenant, "clerk"), role);
    if let Some(tenant) = tenant {
        set_current_tenant(tenant.into());
    }
    run()
}

fn as_tenant(runtime: &RedDBRuntime, tenant: &str, sql: &str) -> RedDBResult<RuntimeQueryResult> {
    acting(Role::Write, Some(tenant), || runtime.execute_query(sql))
}

/// The owners of the messages in a result, in order.
fn owners(result: RedDBResult<RuntimeQueryResult>) -> Vec<&'static str> {
    let result = result.expect("messages");
    result
        .result
        .records
        .iter()
        .map(|row| {
            let payload = match row.get("payload") {
                Some(Value::Json(json)) => String::from_utf8_lossy(json).into_owned(),
                other => format!("{other:?}"),
            };
            match (payload.contains("globex"), payload.contains("acme")) {
                (true, false) => "globex",
                (false, true) => "acme",
                _ => panic!("message without an owner: {payload}"),
            }
        })
        .collect()
}

/// Everything that is available in a queue, whoever owns it.
fn stored(runtime: &RedDBRuntime, queue: &str) -> Vec<&'static str> {
    owners(runtime.execute_query(&format!("QUEUE PEEK {queue} 100")))
}

fn field(result: &RuntimeQueryResult, name: &str) -> String {
    match result.result.records[0].get(name) {
        Some(Value::Text(text)) => text.to_string(),
        other => panic!("{name}: {other:?}"),
    }
}

/// Globex reads its message, so that a delivery is pending. Returns the
/// message id and the delivery id.
fn delivered_to_globex(runtime: &RedDBRuntime) -> (String, String) {
    let read = as_tenant(
        runtime,
        "globex",
        "QUEUE READ jobs GROUP workers CONSUMER g COUNT 5",
    )
    .expect("read");
    assert_eq!(read.result.records.len(), 1);
    (field(&read, "message_id"), field(&read, "delivery_id"))
}

fn assert_denied<T: std::fmt::Debug>(result: RedDBResult<T>, verb: &str, target: &str) {
    let error = result.expect_err(target).to_string();
    assert!(
        error.contains(&format!("{verb} '{target}' denied by row-level security")),
        "{error}"
    );
}

#[test]
fn reads_skip_the_messages_of_another_tenant() {
    for protection in [TENANCY, POLICY] {
        let runtime = jobs("MAX_ATTEMPTS 50", protection);
        assert_eq!(
            owners(as_tenant(&runtime, "acme", "QUEUE PEEK jobs 10")),
            ["acme"]
        );
        // The limit counts visible messages, or acme would get nothing here.
        assert_eq!(
            owners(as_tenant(&runtime, "acme", "QUEUE PEEK jobs 1")),
            ["acme"]
        );
        let read = "QUEUE READ jobs GROUP workers CONSUMER c COUNT 1";
        assert_eq!(owners(as_tenant(&runtime, "acme", read)), ["acme"]);
        assert!(owners(as_tenant(&runtime, "acme", read)).is_empty());
        assert_eq!(owners(as_tenant(&runtime, "globex", read)), ["globex"]);

        let runtime = jobs("MAX_ATTEMPTS 50", protection);
        assert_eq!(
            owners(as_tenant(
                &runtime,
                "acme",
                "UPDATE jobs SET status = 'x' CLAIM LIMIT 5 ORDER BY enqueued_at ASC",
            )),
            ["acme"]
        );
        assert_eq!(stored(&runtime, "jobs"), ["globex"]);
    }
}

#[test]
fn a_fanout_group_keeps_the_messages_that_one_consumer_may_not_see() {
    let runtime = jobs("FANOUT", TENANCY);
    let read = "QUEUE READ jobs GROUP workers CONSUMER c COUNT 5";
    let own = as_tenant(&runtime, "acme", read).expect("read");
    let delivery = field(&own, "delivery_id");
    assert_eq!(owners(Ok(own)), ["acme"]);
    as_tenant(
        &runtime,
        "acme",
        &format!("QUEUE ACK jobs WITH delivery_id = '{delivery}'"),
    )
    .expect("ack");
    assert_eq!(owners(as_tenant(&runtime, "globex", read)), ["globex"]);
}

#[test]
fn removing_leaves_the_messages_of_another_tenant() {
    for protection in [TENANCY, POLICY, REMOVE_OWN] {
        let runtime = jobs("MAX_ATTEMPTS 50", protection);
        assert_eq!(
            owners(as_tenant(&runtime, "acme", "QUEUE POP jobs COUNT 5")),
            ["acme"]
        );
        assert_eq!(stored(&runtime, "jobs"), ["globex"]);

        let runtime = jobs("MAX_ATTEMPTS 50", protection);
        let purged = as_tenant(&runtime, "acme", "QUEUE PURGE jobs").expect("purge");
        assert_eq!(
            field(&purged, "message"),
            "1 messages purged from queue 'jobs'"
        );
        assert_eq!(stored(&runtime, "jobs"), ["globex"]);

        let runtime = jobs("MAX_ATTEMPTS 50", protection);
        root(&runtime, &["CREATE QUEUE archive"]);
        as_tenant(&runtime, "acme", "QUEUE MOVE FROM jobs TO archive LIMIT 10").expect("move");
        assert_eq!(stored(&runtime, "archive"), ["acme"]);
        assert_eq!(stored(&runtime, "jobs"), ["globex"]);
    }
}

#[test]
fn a_purge_keeps_the_delivery_of_a_hidden_message() {
    let runtime = jobs("MAX_ATTEMPTS 50", TENANCY);
    let (_, delivery) = delivered_to_globex(&runtime);
    as_tenant(&runtime, "acme", "QUEUE PURGE jobs").expect("purge");
    as_tenant(
        &runtime,
        "globex",
        &format!("QUEUE ACK jobs WITH delivery_id = '{delivery}'"),
    )
    .expect("the delivery is still pending");
    assert!(stored(&runtime, "jobs").is_empty());
}

/// The answer must not tell a hidden delivery from one that does not exist.
#[test]
fn a_hidden_delivery_answers_like_an_unknown_one() {
    for protection in [TENANCY, POLICY] {
        let runtime = jobs("MAX_ATTEMPTS 50", protection);
        let (message, delivery) = delivered_to_globex(&runtime);
        for (statement, hidden, unknown) in [
            ("QUEUE ACK jobs WITH delivery_id = '?'", &delivery, "nope"),
            ("QUEUE NACK jobs WITH delivery_id = '?'", &delivery, "nope"),
            (
                "QUEUE EXTEND jobs WITH delivery_id = '?'",
                &delivery,
                "nope",
            ),
            ("QUEUE ACK jobs GROUP workers '?'", &message, "987654"),
            ("QUEUE NACK jobs GROUP workers '?'", &message, "987654"),
            (
                "QUEUE ACK jobs BATCH GROUP workers ('?')",
                &message,
                "987654",
            ),
        ] {
            let answer = |handle: &str| {
                as_tenant(&runtime, "acme", &statement.replace('?', handle))
                    .expect_err(statement)
                    .to_string()
                    .replace(handle, "?")
            };
            assert_eq!(answer(hidden), answer(unknown), "{statement}");
        }
        let pending = "QUEUE PENDING jobs GROUP workers";
        let count = |tenant: &str| {
            as_tenant(&runtime, tenant, pending)
                .expect("pending")
                .result
                .records
                .len()
        };
        assert_eq!((count("acme"), count("globex")), (0, 1));
        let listed = as_tenant(&runtime, "acme", "SELECT * FROM red.queue_pending");
        assert_eq!(listed.expect("view").result.records.len(), 0);
        for statement in [
            format!("QUEUE EXTEND jobs WITH delivery_id = '{delivery}'"),
            format!("QUEUE ACK jobs WITH delivery_id = '{delivery}'"),
        ] {
            as_tenant(&runtime, "globex", &statement).expect("the owner may");
        }
    }
}

#[test]
fn claim_takes_over_only_visible_deliveries() {
    for protection in [TENANCY, POLICY] {
        let runtime = jobs("MAX_ATTEMPTS 50 LOCK_DEADLINE_MS 1", protection);
        delivered_to_globex(&runtime);
        std::thread::sleep(std::time::Duration::from_millis(50));
        let claim = "QUEUE CLAIM jobs GROUP workers CONSUMER c MIN_IDLE 0";
        assert!(owners(as_tenant(&runtime, "acme", claim)).is_empty());
        assert_eq!(owners(as_tenant(&runtime, "globex", claim)), ["globex"]);
    }
}

#[test]
fn a_visible_message_that_may_not_be_removed_is_not_acknowledged() {
    let runtime = jobs("MAX_ATTEMPTS 50", REMOVE_OWN);
    let read = as_tenant(
        &runtime,
        "acme",
        "QUEUE READ jobs GROUP workers CONSUMER c COUNT 1",
    )
    .expect("read");
    let (message, delivery) = (field(&read, "message_id"), field(&read, "delivery_id"));
    assert_eq!(owners(Ok(read)), ["globex"]);
    for statement in [
        format!("QUEUE ACK jobs WITH delivery_id = '{delivery}'"),
        format!("QUEUE ACK jobs GROUP workers '{message}'"),
        format!("QUEUE ACK jobs BATCH GROUP workers ('{message}')"),
    ] {
        assert_denied(
            as_tenant(&runtime, "acme", &statement),
            "delete from queue",
            "jobs",
        );
    }
    as_tenant(
        &runtime,
        "acme",
        &format!("QUEUE NACK jobs WITH delivery_id = '{delivery}'"),
    )
    .expect("a nack removes nothing");
    assert_eq!(stored(&runtime, "jobs"), ["globex", "acme"]);
}

#[test]
fn a_push_must_satisfy_the_policy() {
    for protection in [TENANCY, POLICY] {
        let runtime = jobs("MAX_ATTEMPTS 50", protection);
        for refused in [
            "QUEUE PUSH jobs {org: 'globex', n: 3}",
            "QUEUE PUSH jobs 'text'",
            "QUEUE PUSH jobs BATCH ({org: 'acme', n: 3}, {org: 'globex', n: 4})",
        ] {
            assert_denied(
                as_tenant(&runtime, "acme", refused),
                "insert into collection",
                "jobs",
            );
        }
        assert_eq!(stored(&runtime, "jobs"), ["globex", "acme"]);
        for accepted in [
            "QUEUE PUSH jobs {org: 'acme', n: 3}",
            "QUEUE PUSH jobs BATCH ({org: 'acme', n: 4}, {org: 'acme', n: 5})",
        ] {
            as_tenant(&runtime, "acme", accepted).expect(accepted);
        }
        assert_eq!(stored(&runtime, "jobs").len(), 5);
    }
}

/// As INSERT does for a table. A policy alone has no column to fill.
#[test]
fn a_push_without_the_tenant_field_gets_the_tenant_of_the_caller() {
    let runtime = jobs("MAX_ATTEMPTS 50", TENANCY);
    for sql in [
        "QUEUE PUSH jobs {n: 3}",
        "QUEUE PUSH jobs BATCH ({n: 4}, {org: 'acme', n: 5})",
    ] {
        as_tenant(&runtime, "acme", sql).expect(sql);
    }
    assert_eq!(
        stored(&runtime, "jobs"),
        ["globex", "acme", "acme", "acme", "acme"]
    );
    let error = as_tenant(&runtime, "acme", "QUEUE PUSH jobs 'text'").expect_err("text");
    assert!(error.to_string().contains("'payload.org'"), "{error}");
    let policy = jobs("MAX_ATTEMPTS 50", POLICY);
    as_tenant(&policy, "acme", "QUEUE PUSH jobs {n: 3}").expect_err("no owner");
}

#[test]
fn a_refused_move_leaves_every_message_in_the_source() {
    let runtime = jobs("MAX_ATTEMPTS 50", &[]);
    root(
        &runtime,
        &[
            "CREATE QUEUE archive",
            "CREATE POLICY small ON MESSAGES OF archive FOR INSERT USING (payload.n < 2)",
            "ALTER TABLE archive ENABLE ROW LEVEL SECURITY",
        ],
    );
    assert_denied(
        as_tenant(&runtime, "acme", "QUEUE MOVE FROM jobs TO archive LIMIT 10"),
        "insert into collection",
        "archive",
    );
    assert_eq!(stored(&runtime, "jobs"), ["globex", "acme"]);
    assert!(stored(&runtime, "archive").is_empty());
    as_tenant(&runtime, "acme", "QUEUE MOVE FROM jobs TO archive LIMIT 1").expect("move");
    assert_eq!(stored(&runtime, "archive"), ["globex"]);
}

#[test]
fn a_repeated_key_of_another_tenant_neither_blocks_nor_shows() {
    for protection in [TENANCY, POLICY] {
        for consumed in [false, true] {
            let runtime = jobs("MAX_ATTEMPTS 50", protection);
            let push = |tenant: &str| {
                let sql = format!("QUEUE PUSH jobs {{org: '{tenant}', n: 3}} DEDUP 'k'");
                field(
                    &as_tenant(&runtime, tenant, &sql).expect("push"),
                    "message_id",
                )
            };
            let globex = push("globex");
            if consumed {
                let popped = as_tenant(&runtime, "globex", "QUEUE POP jobs COUNT 5");
                assert_eq!(owners(popped), ["globex", "globex"]);
            }
            let acme = push("acme");
            assert_ne!(acme, globex);
            assert_eq!(push("acme"), acme, "consumed: {consumed}");
            assert_eq!(push("globex"), globex, "consumed: {consumed}");
            let expected = if consumed { 2 } else { 4 };
            assert_eq!(stored(&runtime, "jobs").len(), expected);
        }
    }
}

#[test]
fn transactions_of_two_tenants_may_use_the_same_key() {
    let on = |connection: u64, run: &dyn Fn()| {
        set_current_connection_id(connection);
        run();
        clear_current_connection_id();
    };
    for (second, commits) in [("globex", true), ("acme", false)] {
        let runtime = jobs("MAX_ATTEMPTS 50", TENANCY);
        let run = |tenant: &str, sql: &str| as_tenant(&runtime, tenant, sql);
        for (connection, tenant) in [(71, "acme"), (72, second)] {
            on(connection, &|| {
                run(tenant, "BEGIN").expect("begin");
                let push = format!("QUEUE PUSH jobs {{org: '{tenant}', n: 3}} DEDUP 'k'");
                run(tenant, &push).expect("push");
            });
        }
        on(71, &|| {
            run("acme", "COMMIT").expect("first commit");
        });
        on(72, &|| {
            assert_eq!(run(second, "COMMIT").is_ok(), commits, "{second}");
        });
    }
}

#[test]
fn seek_on_a_protected_queue_needs_an_administrator_without_a_tenant() {
    let seek = "QUEUE GROUP SEEK jobs workers TO LATEST";
    let runtime = jobs("FANOUT", TENANCY);
    for (role, tenant) in [
        (Role::Write, Some("acme")),
        (Role::Write, None),
        (Role::Admin, Some("acme")),
    ] {
        let error = acting(role, tenant, || runtime.execute_query(seek))
            .expect_err("refused")
            .to_string();
        assert!(error.contains("needs an administrator"), "{error}");
    }
    let read = "QUEUE READ jobs GROUP workers CONSUMER c COUNT 5";
    assert_eq!(owners(as_tenant(&runtime, "globex", read)), ["globex"]);
    acting(Role::Admin, None, || runtime.execute_query(seek)).expect("administrator");
    root(&runtime, &[seek]);

    let open = jobs("FANOUT", &[]);
    as_tenant(&open, "acme", seek).expect("a queue without policies");
}

#[test]
fn truncate_removes_every_message() {
    for protection in [TENANCY, POLICY] {
        let runtime = jobs("MAX_ATTEMPTS 50", protection);
        acting(Role::Admin, None, || {
            runtime.execute_query("TRUNCATE QUEUE jobs")
        })
        .expect("truncate");
        assert!(stored(&runtime, "jobs").is_empty());
    }
}

/// The server moves an exhausted message by itself, also when the caller may
/// not write to the dead-letter queue or see the message.
#[test]
fn dead_letters_do_not_depend_on_the_policies_of_the_caller() {
    let setup = [
        TENANCY[0],
        "CREATE POLICY none ON MESSAGES OF dead USING (false)",
        "ALTER TABLE dead ENABLE ROW LEVEL SECURITY",
    ];
    let options = "WITH DLQ dead MAX_ATTEMPTS 1";
    let runtime = jobs(options, &setup);
    let (_, delivery) = delivered_to_globex(&runtime);
    as_tenant(
        &runtime,
        "globex",
        &format!("QUEUE NACK jobs WITH delivery_id = '{delivery}'"),
    )
    .expect("nack");
    assert_eq!(stored(&runtime, "dead"), ["globex"]);

    let runtime = jobs(&format!("{options} LOCK_DEADLINE_MS 1"), &setup);
    delivered_to_globex(&runtime);
    std::thread::sleep(std::time::Duration::from_millis(50));
    let read = "QUEUE READ jobs GROUP workers CONSUMER c COUNT 5";
    assert_eq!(owners(as_tenant(&runtime, "acme", read)), ["acme"]);
    assert_eq!(stored(&runtime, "dead"), ["globex"]);
}

#[test]
fn a_policy_with_a_subquery_protects_messages() {
    let runtime = jobs(
        "MAX_ATTEMPTS 50",
        &[
            "CREATE TABLE block (b_id INT)",
            "INSERT INTO block (b_id) VALUES (1)",
            "CREATE POLICY p ON MESSAGES OF jobs USING (payload.n NOT IN (SELECT b_id FROM block))",
            "ALTER TABLE jobs ENABLE ROW LEVEL SECURITY",
        ],
    );
    assert_eq!(
        owners(as_tenant(&runtime, "acme", "QUEUE PEEK jobs 10")),
        ["acme"]
    );
    assert_denied(
        as_tenant(&runtime, "acme", "QUEUE PUSH jobs {org: 'acme', n: 1}"),
        "insert into collection",
        "jobs",
    );
    as_tenant(&runtime, "acme", "QUEUE PUSH jobs {org: 'acme', n: 3}").expect("push");
    assert_eq!(
        owners(as_tenant(
            &runtime,
            "acme",
            "QUEUE READ jobs GROUP workers CONSUMER c COUNT 1",
        )),
        ["acme"]
    );
    assert_eq!(
        owners(as_tenant(&runtime, "acme", "QUEUE POP jobs COUNT 5")),
        ["acme"]
    );
    assert_eq!(stored(&runtime, "jobs"), ["globex"]);
}

#[test]
fn a_queue_without_policies_serves_every_message() {
    let runtime = jobs("MAX_ATTEMPTS 50", &[]);
    let all = ["globex", "acme"];
    assert_eq!(
        owners(as_tenant(&runtime, "acme", "QUEUE PEEK jobs 10")),
        all
    );
    let read = as_tenant(
        &runtime,
        "acme",
        "QUEUE READ jobs GROUP workers CONSUMER c COUNT 1",
    )
    .expect("read");
    let delivery = field(&read, "delivery_id");
    as_tenant(
        &runtime,
        "globex",
        &format!("QUEUE ACK jobs WITH delivery_id = '{delivery}'"),
    )
    .expect("ack");
    let push = |tenant: &str| {
        let sql = format!("QUEUE PUSH jobs {{org: '{tenant}', n: 3}} DEDUP 'k'");
        field(
            &as_tenant(&runtime, tenant, &sql).expect("push"),
            "message_id",
        )
    };
    assert_eq!(push("globex"), push("acme"));
    assert_eq!(
        owners(as_tenant(&runtime, "acme", "QUEUE POP jobs COUNT 5")),
        ["acme", "globex"]
    );
}

/// A node with edges to `targets`, in the graph `net`.
fn node_with_edges(
    runtime: &RedDBRuntime,
    label: &str,
    org: Option<&str>,
    targets: &[reddb_server::storage::EntityId],
) -> RedDBResult<reddb_server::storage::EntityId> {
    let org = org.map(|org| ("org", Value::text(org)));
    node_with_property(runtime, label, org, targets)
}

fn node_with_property(
    runtime: &RedDBRuntime,
    label: &str,
    property: Option<(&str, Value)>,
    targets: &[reddb_server::storage::EntityId],
) -> RedDBResult<reddb_server::storage::EntityId> {
    use reddb_server::application::{CreateNodeGraphLinkInput, CreateNodeInput, EntityUseCases};
    let links = targets.iter().map(|target| CreateNodeGraphLinkInput {
        target: *target,
        edge_label: "knows".into(),
        weight: 1.0,
    });
    let input = CreateNodeInput {
        collection: "net".into(),
        label: label.into(),
        node_type: None,
        properties: property
            .map(|(name, value)| (name.to_string(), value))
            .into_iter()
            .collect(),
        metadata: Vec::new(),
        embeddings: Vec::new(),
        table_links: Vec::new(),
        node_links: links.collect(),
    };
    Ok(EntityUseCases::new(runtime).create_node(input)?.id)
}

fn count(runtime: &RedDBRuntime, collection: &str) -> usize {
    let store = runtime.db().store();
    let collection = store.get_collection(collection).expect("collection");
    collection.count()
}

fn edges_seen(runtime: &RedDBRuntime) -> usize {
    let sql = "MATCH (a)-[e:knows]->(b) RETURN e.org AS org";
    let found = runtime.execute_query(sql).expect(sql);
    found.result.records.len()
}

/// An edge that comes with a new node is a row like any other: its policy
/// decides, and if it is refused the node is not stored either.
#[test]
fn an_edge_of_a_new_node_must_satisfy_the_policy() {
    for versioned in [false, true] {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        root(&runtime, &["CREATE GRAPH net"]);
        if versioned {
            root(&runtime, &["ALTER TABLE net SET VERSIONED = true"]);
        }
        let first = node_with_edges(&runtime, "a", None, &[]).expect("node");
        root(
            &runtime,
            &[
                "CREATE POLICY nodes ON NODES OF net USING (true)",
                "CREATE POLICY edges ON EDGES OF net USING (org = CURRENT_TENANT())",
                "ALTER TABLE net ENABLE ROW LEVEL SECURITY",
            ],
        );
        let as_acme = |targets: &[_]| {
            acting(Role::Write, Some("acme"), || {
                node_with_edges(&runtime, "b", Some("acme"), targets)
            })
        };
        // The graph has no tenancy, so nothing gives the edge its `org`.
        let error = as_acme(&[first]).expect_err("edge").to_string();
        assert!(error.contains("denied by row-level security"), "{error}");
        assert_eq!(count(&runtime, "net"), 1, "versioned: {versioned}");
        as_acme(&[]).expect("a node without edges");
        assert_eq!(count(&runtime, "net"), 2, "versioned: {versioned}");
    }
}

#[test]
fn an_edge_of_a_new_node_belongs_to_its_tenant() {
    for versioned in [false, true] {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        root(
            &runtime,
            &[
                "CREATE GRAPH net",
                "ALTER TABLE net ENABLE TENANCY ON (org)",
            ],
        );
        if versioned {
            root(&runtime, &["ALTER TABLE net SET VERSIONED = true"]);
        }
        let in_tenant = |tenant: &str, label: &str, targets: &[_]| {
            acting(Role::Write, Some(tenant), || {
                node_with_edges(&runtime, label, None, targets)
            })
            .expect("node")
        };
        let first = in_tenant("acme", "a", &[]);
        let second = in_tenant("acme", "b", &[first]);
        in_tenant("acme", "c", &[first, second]);
        // Without a tenant of its own, the caller names the one of the node.
        node_with_edges(&runtime, "d", Some("acme"), &[first]).expect("node");
        for (tenant, expected) in [("acme", 4), ("globex", 0)] {
            let seen = acting(Role::Read, Some(tenant), || edges_seen(&runtime));
            assert_eq!(seen, expected, "{tenant}, versioned: {versioned}");
        }
    }
}

/// The tenant can be one value inside of a property. The edge gets this value
/// only, not what else the property of the node holds.
#[test]
fn an_edge_of_a_new_node_gets_only_the_tenant_of_a_nested_property() {
    use reddb_server::storage::EntityData;
    for versioned in [false, true] {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        root(
            &runtime,
            &[
                "CREATE GRAPH net",
                "ALTER TABLE net ENABLE TENANCY ON (meta.org)",
            ],
        );
        if versioned {
            root(&runtime, &["ALTER TABLE net SET VERSIONED = true"]);
        }
        let node = |json: &str, targets: &[_]| {
            let meta = Value::Json(json.as_bytes().to_vec());
            node_with_property(&runtime, "a", Some(("meta", meta)), targets).expect("node")
        };
        // Once from the connection, once from the node itself.
        let first = acting(Role::Write, Some("acme"), || node(r#"{"note": "n"}"#, &[]));
        acting(Role::Write, Some("acme"), || {
            node(r#"{"note": "n"}"#, &[first])
        });
        node(r#"{"note": "n", "org": "acme"}"#, &[first]);
        let store = runtime.db().store();
        let graph = store.get_collection("net").expect("graph");
        let mut edges = 0;
        for entity in graph.query_all(|_| true) {
            let EntityData::Edge(edge) = &entity.data else {
                continue;
            };
            edges += 1;
            let Some(Value::Json(meta)) = edge.properties.get("meta") else {
                panic!("versioned: {versioned}: {:?}", edge.properties);
            };
            let meta: serde_json::Value = serde_json::from_slice(meta).expect("json");
            assert_eq!(meta, serde_json::json!({"org": "acme"}));
            assert_eq!(edge.properties.len(), 1, "{:?}", edge.properties);
        }
        assert_eq!(edges, 2, "versioned: {versioned}");
    }
}

/// Nobody stores a node or an edge for another tenant.
#[test]
fn a_new_node_with_edges_cannot_name_another_tenant() {
    for versioned in [false, true] {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        root(
            &runtime,
            &[
                "CREATE GRAPH net",
                "ALTER TABLE net ENABLE TENANCY ON (org)",
            ],
        );
        if versioned {
            root(&runtime, &["ALTER TABLE net SET VERSIONED = true"]);
        }
        let as_acme = |org: Option<&str>, targets: &[_]| {
            acting(Role::Write, Some("acme"), || {
                node_with_edges(&runtime, "a", org, targets)
            })
        };
        let first = as_acme(None, &[]).expect("node");
        as_acme(Some("globex"), &[first]).expect_err("another tenant");
        assert_eq!(count(&runtime, "net"), 1, "versioned: {versioned}");
    }
}

#[test]
fn a_node_without_policies_keeps_its_edges() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    root(&runtime, &["CREATE GRAPH net"]);
    let first = node_with_edges(&runtime, "a", None, &[]).expect("node");
    let second = node_with_edges(&runtime, "b", None, &[first]).expect("node");
    node_with_edges(&runtime, "c", None, &[first, second]).expect("node");
    assert_eq!(edges_seen(&runtime), 3);
}

#[test]
fn a_graph_insert_must_satisfy_the_policy() {
    for protection in [
        &["ALTER TABLE net ENABLE TENANCY ON (org)"][..],
        &[
            "CREATE POLICY own_nodes ON NODES OF net USING (org = CURRENT_TENANT())",
            "CREATE POLICY own_edges ON EDGES OF net USING (org = CURRENT_TENANT())",
            "ALTER TABLE net ENABLE ROW LEVEL SECURITY",
        ],
    ] {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        root(&runtime, &["CREATE GRAPH net"]);
        root(&runtime, protection);
        let nodes = "INSERT INTO net NODE (label, node_type, org) VALUES";
        let edge = "INSERT INTO net EDGE (label, from, to, org) VALUES ('knows', 'a', 'b',";
        as_tenant(
            &runtime,
            "acme",
            &format!("{nodes} ('a', 'Item', 'acme'), ('b', 'Item', 'acme')"),
        )
        .expect("own nodes");
        as_tenant(&runtime, "acme", &format!("{edge} 'acme')")).expect("own edge");
        for refused in [
            format!("{nodes} ('c', 'Item', 'globex')"),
            format!("{nodes} ('d', 'Item', 'acme'), ('e', 'Item', 'globex')"),
            format!("{edge} 'globex')"),
        ] {
            let error = as_tenant(&runtime, "acme", &refused)
                .expect_err(&refused)
                .to_string();
            assert!(
                error.contains("insert into collection 'net' denied by row-level security")
                    || error.contains("must match active tenant"),
                "{error}"
            );
        }
        let stored = runtime
            .db()
            .store()
            .get_collection("net")
            .expect("graph")
            .count();
        assert_eq!(stored, 3, "two nodes and one edge");
    }
}
