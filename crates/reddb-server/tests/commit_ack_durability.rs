use reddb_server::replication::{AwaitOutcome, CommitPolicy, ReplicationConfig};
use reddb_server::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use reddb_server::runtime::query_request::{PreparedRegistry, QueryRequest, QueryRequestExecutor};
use reddb_server::{RedDBError, RedDBOptions, RedDBRuntime};
use reddb_wire::redwire::{Frame, MessageKind};
use std::sync::Mutex;

static ENV: Mutex<()> = Mutex::new(());

struct EnvGuard(&'static str, Option<String>);
impl EnvGuard {
    fn set(key: &'static str, value: Option<&str>) -> Self {
        let old = std::env::var(key).ok();
        match value {
            Some(value) => std::env::set_var(key, value),
            None => std::env::remove_var(key),
        }
        Self(key, old)
    }
}
impl Drop for EnvGuard {
    fn drop(&mut self) {
        match &self.1 {
            Some(value) => std::env::set_var(self.0, value),
            None => std::env::remove_var(self.0),
        }
        clear_current_connection_id();
    }
}

fn primary() -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(
        RedDBOptions::in_memory().with_replication(ReplicationConfig::primary()),
    )
    .expect("valid primary setup or SQL statement");
    create_commits(&runtime);
    runtime
}

fn create_commits(runtime: &RedDBRuntime) {
    runtime
        .execute_query("CREATE TABLE commits (id INT)")
        .expect("valid primary setup or SQL statement");
}

/// The server reads the commit policy when it starts, so `setup` runs before a
/// restart with `policy`.
fn primary_restarted_with(
    folder: &tempfile::TempDir,
    policy: Option<&str>,
    setup: impl FnOnce(&RedDBRuntime),
) -> RedDBRuntime {
    let open = || {
        RedDBRuntime::with_options(
            RedDBOptions::persistent(folder.path().join("data.rdb"))
                .with_replication(ReplicationConfig::primary()),
        )
        .expect("open the primary")
    };
    {
        let _policy = EnvGuard::set("RED_PRIMARY_COMMIT_POLICY", None);
        let runtime = open();
        create_commits(&runtime);
        setup(&runtime);
        runtime.checkpoint().expect("checkpoint");
    }
    let _policy = EnvGuard::set("RED_PRIMARY_COMMIT_POLICY", policy);
    open()
}

#[test]
fn ack_timeout_is_uncertain_even_without_the_old_opt_in_flag() {
    let _lock = ENV.lock().expect("environment lock");
    let _policy = EnvGuard::set("RED_PRIMARY_COMMIT_POLICY", None);
    let _timeout = EnvGuard::set("RED_REPLICATION_ACK_TIMEOUT_MS", Some("1"));
    for flag in [None, Some("false"), Some("true")] {
        let _flag = EnvGuard::set("RED_COMMIT_FAIL_ON_TIMEOUT", flag);
        let runtime = primary();
        runtime
            .execute_query("INSERT INTO commits (id) VALUES (1)")
            .expect("valid primary setup or SQL statement");
        let lsn = runtime.primary_logical_head_lsn();
        let error = runtime
            .enforce_commit_policy_for_request(lsn, Some(CommitPolicy::AckN(1)))
            .expect_err("policy must reject this operation");
        assert!(matches!(error, RedDBError::CommitUncertain { lsn: actual, .. } if actual == lsn));
        assert!(error.to_string().contains("is stored on this server"));
        assert_eq!(
            runtime
                .execute_query("SELECT id FROM commits")
                .expect("valid primary setup or SQL statement")
                .result
                .records
                .len(),
            1
        );
    }
}

#[test]
fn distinct_replicas_must_ack_the_actual_commit_position() {
    let _lock = ENV.lock().expect("environment lock");
    let _policy = EnvGuard::set("RED_PRIMARY_COMMIT_POLICY", None);
    let _timeout = EnvGuard::set("RED_REPLICATION_ACK_TIMEOUT_MS", Some("1"));
    let runtime = primary();
    runtime
        .execute_query("INSERT INTO commits (id) VALUES (1)")
        .expect("valid primary setup or SQL statement");
    runtime
        .execute_query("INSERT INTO commits (id) VALUES (2)")
        .expect("valid primary setup or SQL statement");
    let lsn = runtime.primary_logical_head_lsn();
    runtime
        .ack_primary_replica_lsn_and_prune("replica-a", lsn, lsn, 0, 0)
        .expect("valid primary setup or SQL statement");
    runtime
        .ack_primary_replica_lsn_and_prune("replica-a", lsn, lsn, 0, 0)
        .expect("valid primary setup or SQL statement");
    runtime
        .ack_primary_replica_lsn_and_prune("replica-b", lsn - 1, lsn - 1, 0, 0)
        .expect("valid primary setup or SQL statement");
    assert!(runtime
        .enforce_commit_policy_for_request(lsn, Some(CommitPolicy::AckN(2)))
        .is_err());
    runtime
        .ack_primary_replica_lsn_and_prune("replica-b", lsn, lsn, 0, 0)
        .expect("valid primary setup or SQL statement");
    assert!(matches!(
        runtime
            .enforce_commit_policy_for_request(lsn, Some(CommitPolicy::AckN(2)))
            .expect("valid primary setup or SQL statement"),
        AwaitOutcome::Reached(2)
    ));
}

#[test]
fn queue_ack_claims_no_replica_while_the_replication_log_fails() {
    let _lock = ENV.lock().expect("environment lock");
    let _policy = EnvGuard::set("RED_PRIMARY_COMMIT_POLICY", None);
    let _timeout = EnvGuard::set("RED_REPLICATION_ACK_TIMEOUT_MS", Some("1"));
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join("primary.rdb");
    let runtime = RedDBRuntime::with_options(
        RedDBOptions::persistent(&path).with_replication(ReplicationConfig::primary()),
    )
    .expect("primary");
    for sql in [
        "CREATE QUEUE jobs WORK",
        "QUEUE GROUP CREATE jobs workers",
        "QUEUE PUSH jobs BATCH ('one', 'two')",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    let spool = reddb_server::replication::primary::LogicalWalSpool::path_for(&path);
    runtime
        .primary_replication()
        .expect("primary replication")
        .logical_wal_spool
        .as_ref()
        .expect("logical WAL spool")
        .close_writer();
    std::fs::rename(&spool, directory.path().join("saved.spool")).expect("move the spool");
    std::fs::create_dir(&spool).expect("make spool append fail");

    let registry = PreparedRegistry::new();
    let executor = QueryRequestExecutor::new(&runtime, &registry);
    let delivered = executor
        .execute(
            QueryRequest::sql(
                "QUEUE READ jobs GROUP workers CONSUMER w COUNT 2",
                Vec::new(),
            )
            .with_commit_policy(CommitPolicy::AckN(1)),
        )
        .expect("the messages are handed over under every policy");
    let ids: Vec<String> = delivered
        .result
        .records
        .iter()
        .map(|record| {
            let id = record.get("message_id").and_then(|value| value.as_text());
            id.expect("message id").to_string()
        })
        .collect();
    assert_eq!(ids.len(), 2);
    let ack =
        |id: &str| QueryRequest::sql(format!("QUEUE ACK jobs GROUP workers '{id}'"), Vec::new());
    let error = executor
        .execute(ack(&ids[0]).with_commit_policy(CommitPolicy::AckN(1)))
        .expect_err("no replica has confirmed the acknowledgement");
    assert!(matches!(error, RedDBError::CommitUncertain { .. }));
    executor
        .execute(ack(&ids[1]))
        .expect("stored on this server, as the default policy asks");
}

/// Send the frames over a RedWire connection and return the reply to the last one.
fn redwire_reply(runtime: &RedDBRuntime, frames: &[Frame]) -> Frame {
    use reddb_wire::redwire::{
        build_auth_response_anonymous_payload, build_client_hello_frame, build_request_frame,
        encode_frame, read_frame_async, REDWIRE_MAGIC,
    };
    use tokio::io::AsyncWriteExt;

    let runtime = std::sync::Arc::new(runtime.clone());
    tokio::runtime::Runtime::new()
        .expect("tokio runtime")
        .block_on(async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind");
            let address = listener.local_addr().expect("address");
            let server = tokio::spawn(async move {
                let _ =
                    reddb_server::wire::redwire::start_redwire_listener_on(listener, runtime).await;
            });
            let mut client = tokio::net::TcpStream::connect(address)
                .await
                .expect("connect");
            client
                .write_all(&[REDWIRE_MAGIC, 0x01])
                .await
                .expect("magic");
            let hello = build_client_hello_frame(1, ["anonymous"], 0, None).expect("hello");
            let login = build_request_frame(
                2,
                MessageKind::AuthResponse,
                build_auth_response_anonymous_payload(),
            )
            .expect("login");
            for (frame, expected) in [
                (&hello, MessageKind::HelloAck),
                (&login, MessageKind::AuthOk),
            ] {
                client.write_all(&encode_frame(frame)).await.expect("send");
                let reply = read_frame_async(&mut client).await.expect("reply");
                assert_eq!(reply.kind, expected);
            }
            for frame in frames {
                client.write_all(&encode_frame(frame)).await.expect("send");
            }
            let last = frames.last().expect("a frame").correlation_id;
            loop {
                let reply = read_frame_async(&mut client).await.expect("reply");
                if reply.correlation_id == last {
                    server.abort();
                    return reply;
                }
            }
        })
}

/// A primary with the queue `jobs`, its group `workers` and two messages.
fn primary_with_jobs() -> RedDBRuntime {
    let runtime = primary();
    create_jobs(&runtime);
    runtime
}

fn create_jobs(runtime: &RedDBRuntime) {
    for sql in [
        "CREATE QUEUE jobs WORK",
        "QUEUE GROUP CREATE jobs workers",
        "QUEUE PUSH jobs BATCH ('one', 'two')",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
}

/// Read one message and build the binary acknowledgement for it.
fn ack_frame(runtime: &RedDBRuntime) -> Frame {
    let delivered = runtime
        .execute_query("QUEUE READ jobs GROUP workers CONSUMER w COUNT 1")
        .expect("read the message");
    let id = delivered.result.records[0]
        .get("message_id")
        .and_then(|value| value.as_text())
        .expect("message id");
    let id = id.strip_prefix("msg_").unwrap_or(id);
    let payload = reddb_wire::redwire::encode_queue_ack(&reddb_wire::redwire::QueueAckRequest {
        queue: "jobs".into(),
        group: "workers".into(),
        message_ids: vec![id.parse().expect("numeric message id")],
        auto_refill_credits: false,
    })
    .expect("acknowledgement");
    reddb_wire::redwire::build_request_frame(3, MessageKind::QueueAck, payload).expect("frame")
}

/// The binary commands that write, except those that `QueryRequestExecutor` runs.
fn binary_writes(runtime: &RedDBRuntime) -> Vec<(&'static str, Vec<Frame>)> {
    use reddb_wire::legacy::WireValue;
    use reddb_wire::redwire::{
        build_request_frame, encode_bulk_stream_rows_payload, encode_bulk_stream_start_payload,
        encode_queue_push, BinaryQueuePayload, BinaryQueueSide, FrameBuilder, QueuePushRequest,
    };

    let frame = |id, kind, payload: Vec<u8>| build_request_frame(id, kind, payload).expect("frame");
    let insert = |json: &str| {
        let payload = json.as_bytes().to_vec();
        vec![frame(3, MessageKind::BulkInsert, payload)]
    };
    let stream = |id, kind, json: &str| {
        FrameBuilder::request(id)
            .kind(kind)
            .stream_id(5)
            .payload(json.as_bytes().to_vec())
            .build()
            .expect("stream frame")
    };
    let inserted = runtime
        .execute_query("INSERT INTO commits (id) VALUES (9) RETURNING rid")
        .expect("a row to delete");
    let rid = match inserted.result.records[0].get("rid") {
        Some(reddb_types::Value::UnsignedInteger(rid)) => rid.to_string(),
        Some(reddb_types::Value::Integer(rid)) => rid.to_string(),
        other => panic!("no rid: {other:?}"),
    };
    let delete = format!(r#"{{"collection":"commits","id":"{rid}"}}"#);
    let push = encode_queue_push(&QueuePushRequest {
        queue: "jobs".into(),
        side: BinaryQueueSide::Right,
        payloads: vec![BinaryQueuePayload::Text("three".into())],
    })
    .expect("push");
    vec![
        ("QueueAck", vec![ack_frame(runtime)]),
        ("QueuePush", vec![frame(3, MessageKind::QueuePush, push)]),
        (
            "BulkInsert of one row",
            insert(r#"{"collection":"commits","payload":{"id":2}}"#),
        ),
        (
            "BulkInsert of two rows",
            insert(r#"{"collection":"commits","payloads":[{"id":3},{"id":4}]}"#),
        ),
        (
            "BulkInsert as a batch",
            insert(r#"{"collection":"commits","payloads":[{"fields":{"id":5}}],"batch":true}"#),
        ),
        (
            "Delete",
            vec![frame(3, MessageKind::Delete, delete.into_bytes())],
        ),
        (
            "BulkStream",
            vec![
                frame(
                    3,
                    MessageKind::BulkStreamStart,
                    encode_bulk_stream_start_payload("commits", &["id"]).expect("start"),
                ),
                frame(
                    4,
                    MessageKind::BulkStreamRows,
                    encode_bulk_stream_rows_payload(&[vec![WireValue::I64(6)]], 1).expect("rows"),
                ),
                frame(5, MessageKind::BulkStreamCommit, Vec::new()),
            ],
        ),
        (
            "input stream",
            vec![
                stream(
                    3,
                    MessageKind::OpenStream,
                    r#"{"direction":"in","target":"commits","columns":["id"]}"#,
                ),
                stream(
                    4,
                    MessageKind::StreamChunk,
                    r#"{"seq":0,"rows":[{"id":7}],"terminal":true}"#,
                ),
            ],
        ),
    ]
}

#[test]
fn binary_writes_wait_for_the_replicas_that_the_policy_asks_for() {
    let _lock = ENV.lock().expect("environment lock");
    let _timeout = EnvGuard::set("RED_REPLICATION_ACK_TIMEOUT_MS", Some("1"));
    for policy in [None, Some("ack_n=1")] {
        let folder = tempfile::tempdir().expect("folder");
        let runtime = primary_restarted_with(&folder, policy, create_jobs);
        for (name, frames) in binary_writes(&runtime) {
            let reply = redwire_reply(&runtime, &frames);
            let text = String::from_utf8_lossy(&reply.payload);
            let failed = matches!(reply.kind, MessageKind::Error | MessageKind::StreamError);
            assert_eq!(failed, policy.is_some(), "{name}: {text}");
            assert_eq!(
                text.contains("commit_uncertain"),
                policy.is_some(),
                "{name}: {text}"
            );
        }
    }
}

#[test]
fn binary_writes_store_nothing_when_the_policy_cannot_be_met() {
    let _lock = ENV.lock().expect("environment lock");
    let folder = tempfile::tempdir().expect("folder");
    let runtime = primary_restarted_with(&folder, Some("remote_wal"), |_| {});
    let insert = reddb_wire::redwire::build_request_frame(
        3,
        MessageKind::BulkInsert,
        br#"{"collection":"commits","payload":{"id":2}}"#.to_vec(),
    )
    .expect("frame");
    let reply = redwire_reply(&runtime, &[insert]);
    assert_eq!(reply.kind, MessageKind::Error);
    let rows = runtime
        .execute_query("SELECT id FROM commits")
        .expect("read the table");
    assert!(rows.result.records.is_empty());
}

#[test]
fn explicit_transaction_defers_ack_and_retains_its_strongest_policy_until_commit() {
    let _lock = ENV.lock().expect("environment lock");
    let _policy = EnvGuard::set("RED_PRIMARY_COMMIT_POLICY", None);
    let _timeout = EnvGuard::set("RED_REPLICATION_ACK_TIMEOUT_MS", Some("1"));
    let runtime = primary();
    // Creating the table is replicated too.
    let start = runtime.primary_logical_head_lsn();
    let registry = PreparedRegistry::new();
    let executor = QueryRequestExecutor::new(&runtime, &registry);
    set_current_connection_id(9101);
    executor
        .execute(QueryRequest::sql("BEGIN", vec![]))
        .expect("valid primary setup or SQL statement");
    let staged = executor
        .execute(
            QueryRequest::sql("INSERT INTO commits (id) VALUES (1), (2), (3)", vec![])
                .with_commit_policy(CommitPolicy::AckN(1)),
        )
        .expect("valid primary setup or SQL statement");
    assert!(staged.bookmark.is_none());
    assert_eq!(runtime.primary_logical_head_lsn(), start);
    let error = executor
        .execute(QueryRequest::sql("COMMIT", vec![]))
        .expect_err("policy must reject this operation");
    assert!(matches!(error, RedDBError::CommitUncertain { lsn, .. } if lsn == start + 1));
    assert!(!runtime.connection_in_transaction(9101));
    assert_eq!(
        runtime
            .execute_query("SELECT id FROM commits")
            .expect("valid primary setup or SQL statement")
            .result
            .records
            .len(),
        3
    );
    // The completed transaction's override must not leak to the next write.
    executor
        .execute(QueryRequest::sql(
            "INSERT INTO commits (id) VALUES (4)",
            vec![],
        ))
        .expect("valid primary setup or SQL statement");
}

#[test]
fn rollback_discards_the_transaction_ack_requirement() {
    let _lock = ENV.lock().expect("environment lock");
    let _policy = EnvGuard::set("RED_PRIMARY_COMMIT_POLICY", None);
    let runtime = primary();
    // Creating the table is replicated too.
    let start = runtime.primary_logical_head_lsn();
    let registry = PreparedRegistry::new();
    let executor = QueryRequestExecutor::new(&runtime, &registry);
    set_current_connection_id(9102);
    executor
        .execute(QueryRequest::sql("BEGIN", vec![]))
        .expect("valid primary setup or SQL statement");
    executor
        .execute(
            QueryRequest::sql("INSERT INTO commits (id) VALUES (1)", vec![])
                .with_commit_policy(CommitPolicy::AckN(1)),
        )
        .expect("valid primary setup or SQL statement");
    executor
        .execute(QueryRequest::sql("ROLLBACK", vec![]))
        .expect("valid primary setup or SQL statement");
    executor
        .execute(QueryRequest::sql(
            "INSERT INTO commits (id) VALUES (2)",
            vec![],
        ))
        .expect("valid primary setup or SQL statement");
    assert_eq!(runtime.primary_logical_head_lsn(), start + 1);
}

#[test]
fn unsupported_or_invalid_durability_is_rejected_before_mutation() {
    let _lock = ENV.lock().expect("environment lock");
    let _policy = EnvGuard::set("RED_PRIMARY_COMMIT_POLICY", None);
    let runtime = primary();
    // Creating the table is replicated too.
    let start = runtime.primary_logical_head_lsn();
    let registry = PreparedRegistry::new();
    let executor = QueryRequestExecutor::new(&runtime, &registry);
    for policy in [
        CommitPolicy::RemoteWal,
        CommitPolicy::Quorum,
        CommitPolicy::AckN(u32::MAX),
    ] {
        assert!(executor
            .execute(
                QueryRequest::sql("INSERT INTO commits (id) VALUES (1)", vec![])
                    .with_commit_policy(policy)
            )
            .is_err());
    }
    let is_unchanged = |runtime: &RedDBRuntime, start: u64| {
        let rows = runtime
            .execute_query("SELECT id FROM commits")
            .expect("read the table");
        assert!(rows.result.records.is_empty());
        assert_eq!(runtime.primary_logical_head_lsn(), start);
    };
    is_unchanged(&runtime, start);

    let folder = tempfile::tempdir().expect("folder");
    let runtime = primary_restarted_with(&folder, Some("ak_n=1"), |_| {});
    let start = runtime.primary_logical_head_lsn();
    let executor = QueryRequestExecutor::new(&runtime, &registry);
    assert!(executor
        .execute(QueryRequest::sql(
            "INSERT INTO commits (id) VALUES (1)",
            vec![]
        ))
        .is_err());
    is_unchanged(&runtime, start);
}

#[test]
fn sql_prefixes_and_prepared_writes_cannot_skip_ack_policy() {
    let _lock = ENV.lock().expect("environment lock");
    let _policy = EnvGuard::set("RED_PRIMARY_COMMIT_POLICY", None);
    let _timeout = EnvGuard::set("RED_REPLICATION_ACK_TIMEOUT_MS", Some("1"));
    let runtime = primary();
    let registry = PreparedRegistry::new();
    let executor = QueryRequestExecutor::new(&runtime, &registry);
    for sql in [
        "WITHIN TENANT 'acme' INSERT INTO commits (id) VALUES (1)",
        "WITHIN TENANT 'acme' INSERT INTO commits (id) VALUES (2)",
    ] {
        let error = executor
            .execute(QueryRequest::sql(sql, vec![]).with_commit_policy(CommitPolicy::AckN(1)))
            .expect_err("policy must reject this operation");
        assert!(
            matches!(error, RedDBError::CommitUncertain { .. }),
            "{error}"
        );
        assert!(executor
            .execute(QueryRequest::sql(sql, vec![]).with_commit_policy(CommitPolicy::RemoteWal))
            .is_err());
    }
    let prepared = registry
        .prepare(&runtime, "INSERT INTO commits (id) VALUES ($1)")
        .expect("valid primary setup or SQL statement");
    let error = executor
        .execute(
            QueryRequest::prepared(
                prepared.id,
                vec![reddb_server::runtime::query_request::ParamValue::Int64(3)],
            )
            .with_commit_policy(CommitPolicy::AckN(1)),
        )
        .expect_err("policy must reject this operation");
    assert!(
        matches!(error, RedDBError::CommitUncertain { .. }),
        "{error}"
    );
    assert_eq!(
        runtime
            .execute_query("SELECT id FROM commits")
            .expect("valid primary setup or SQL statement")
            .result
            .records
            .len(),
        3
    );
}

#[test]
fn commit_cannot_downgrade_the_transaction_policy() {
    let _lock = ENV.lock().expect("environment lock");
    let _policy = EnvGuard::set("RED_PRIMARY_COMMIT_POLICY", None);
    let runtime = primary();
    // Creating the table is replicated too.
    let start = runtime.primary_logical_head_lsn();
    let registry = PreparedRegistry::new();
    let executor = QueryRequestExecutor::new(&runtime, &registry);
    set_current_connection_id(9103);
    executor
        .execute(QueryRequest::sql("BEGIN", vec![]))
        .expect("valid primary setup or SQL statement");
    executor
        .execute(
            QueryRequest::sql(
                "WITHIN TENANT 'acme' INSERT INTO commits (id) VALUES (1)",
                vec![],
            )
            .with_commit_policy(CommitPolicy::AckN(1)),
        )
        .expect("valid primary setup or SQL statement");
    assert!(executor
        .execute(QueryRequest::sql("COMMIT", vec![]).with_commit_policy(CommitPolicy::Local))
        .is_err());
    assert!(runtime.connection_in_transaction(9103));
    assert_eq!(runtime.primary_logical_head_lsn(), start);
    executor
        .execute(QueryRequest::sql("ROLLBACK", vec![]))
        .expect("valid primary setup or SQL statement");
}

#[test]
fn transaction_cannot_replace_ack_count_with_a_smaller_quorum() {
    let _lock = ENV.lock().expect("environment lock");
    let _policy = EnvGuard::set("RED_PRIMARY_COMMIT_POLICY", None);
    let _timeout = EnvGuard::set("RED_REPLICATION_ACK_TIMEOUT_MS", Some("1"));
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory().with_replication(
        ReplicationConfig::primary().with_quorum(reddb_server::replication::QuorumConfig::sync(1)),
    ))
    .expect("valid primary setup or SQL statement");
    runtime
        .execute_query("CREATE TABLE commits (id INT)")
        .expect("valid primary setup or SQL statement");
    // Creating the table is replicated too.
    let start = runtime.primary_logical_head_lsn();
    let registry = PreparedRegistry::new();
    let executor = QueryRequestExecutor::new(&runtime, &registry);
    set_current_connection_id(9104);
    executor
        .execute(QueryRequest::sql("BEGIN", vec![]))
        .expect("valid primary setup or SQL statement");
    executor
        .execute(
            QueryRequest::sql("INSERT INTO commits (id) VALUES (1)", vec![])
                .with_commit_policy(CommitPolicy::AckN(2)),
        )
        .expect("valid primary setup or SQL statement");
    for sql in ["INSERT INTO commits (id) VALUES (2)", "COMMIT"] {
        let error = executor
            .execute(QueryRequest::sql(sql, vec![]).with_commit_policy(CommitPolicy::Quorum))
            .expect_err("policy must reject this operation");
        assert!(error.to_string().contains("cannot mix"), "{error}");
        assert!(runtime.connection_in_transaction(9104));
        assert_eq!(runtime.primary_logical_head_lsn(), start);
    }
    // One durable replica cannot satisfy the retained AckN(2) requirement.
    runtime
        .ack_primary_replica_lsn_and_prune("replica-a", start + 1, start + 1, 0, 0)
        .expect("valid primary setup or SQL statement");
    let error = executor
        .execute(QueryRequest::sql("WITHIN TENANT 'acme' COMMIT", vec![]))
        .expect_err("policy must reject this operation");
    assert!(
        matches!(error, RedDBError::CommitUncertain { lsn, .. } if lsn == start + 1),
        "{error}"
    );
    assert_eq!(
        runtime
            .execute_query("SELECT id FROM commits")
            .expect("valid primary setup or SQL statement")
            .result
            .records
            .len(),
        1
    );
}

#[test]
fn cte_reads_do_not_acquire_a_write_commit_policy() {
    let _lock = ENV.lock().expect("environment lock");
    let folder = tempfile::tempdir().expect("folder");
    let runtime = primary_restarted_with(&folder, Some("ack_n=1"), |_| {});
    let start = runtime.primary_logical_head_lsn();
    let registry = PreparedRegistry::new();
    let executor = QueryRequestExecutor::new(&runtime, &registry);
    let result = executor
        .execute(
            QueryRequest::sql(
                "WITH q AS (SELECT id FROM commits) SELECT id FROM q",
                vec![],
            )
            .with_commit_policy(CommitPolicy::Local),
        )
        .expect("valid primary setup or SQL statement");
    assert!(result.result.records.is_empty());
    assert_eq!(runtime.primary_logical_head_lsn(), start);
}
