use reddb_grpc_proto::{self as proto, red_db_client::RedDbClient};
use reddb_server::replication::{AwaitOutcome, CommitPolicy, QuorumConfig, ReplicationConfig};
use reddb_server::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use reddb_server::runtime::query_request::{PreparedRegistry, QueryRequest, QueryRequestExecutor};
use reddb_server::wire::postgres::{start_pg_wire_listener_on, PgWireConfig};
use reddb_server::wire::redwire::start_redwire_listener_on;
use reddb_server::{RedDBError, RedDBGrpcServer, RedDBOptions, RedDBRuntime, RedDBServer};
use reddb_wire::legacy::WireValue;
use reddb_wire::query_with_params::ParamValue;
use reddb_wire::redwire::{self, Frame, MessageKind};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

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
    restarted_with(ReplicationConfig::primary(), folder, policy, setup)
}

fn restarted_with(
    replication: ReplicationConfig,
    folder: &tempfile::TempDir,
    policy: Option<&str>,
    setup: impl FnOnce(&RedDBRuntime),
) -> RedDBRuntime {
    let open = || {
        RedDBRuntime::with_options(
            RedDBOptions::persistent(folder.path().join("data.rdb"))
                .with_replication(replication.clone()),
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
    let replication = runtime.primary_replication().expect("primary replication");
    // Records still on their way would open the file again.
    replication
        .sync_durable_projections()
        .expect("the records reach the files");
    replication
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
        read_frame_async, write_frame_async, REDWIRE_MAGIC,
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
                write_frame_async(&mut client, frame).await.expect("send");
                let reply = read_frame_async(&mut client).await.expect("reply");
                assert_eq!(reply.kind, expected);
            }
            for frame in frames {
                write_frame_async(&mut client, frame).await.expect("send");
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
        build_request_frame, build_stream_frame, encode_bulk_stream_rows_payload,
        encode_bulk_stream_start_payload, encode_queue_push, BinaryQueuePayload, BinaryQueueSide,
        QueuePushRequest,
    };

    let frame = |id, kind, payload: Vec<u8>| build_request_frame(id, kind, payload).expect("frame");
    let insert = |json: &str| {
        let payload = json.as_bytes().to_vec();
        vec![frame(3, MessageKind::BulkInsert, payload)]
    };
    let stream = |id, kind, json: &str| {
        build_stream_frame(id, 5, kind, json.as_bytes().to_vec()).expect("stream frame")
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

fn primary_with_quorum(quorum: QuorumConfig) -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(
        RedDBOptions::in_memory()
            .with_replication(ReplicationConfig::primary().with_quorum(quorum)),
    )
    .expect("quorum primary");
    runtime
        .execute_query("CREATE TABLE commits (id BIGINT)")
        .expect("create table");
    runtime
}

#[test]
fn b208_quorum_needs_enough_replicas_at_the_commit() {
    let _lock = ENV.lock().expect("environment lock");
    let _policy = EnvGuard::set("RED_PRIMARY_COMMIT_POLICY", None);
    let runtime =
        primary_with_quorum(QuorumConfig::sync(2).with_timeout(Duration::from_millis(50)));
    let replicas = runtime.primary_replication().expect("primary");
    let insert = || {
        runtime
            .execute_query("INSERT INTO commits (id) VALUES (1)")
            .expect("insert");
        runtime.primary_logical_head_lsn()
    };
    let commit = |lsn| runtime.enforce_commit_policy_for_request(lsn, Some(CommitPolicy::Quorum));
    let assert_uncertain = |lsn, case: &str| match commit(lsn) {
        Err(RedDBError::CommitUncertain { lsn: actual, .. }) => assert_eq!(actual, lsn, "{case}"),
        other => panic!("{case}: {other:?}"),
    };

    let first = insert();
    assert_uncertain(first, "no replicas");
    for id in ["replica-a", "replica-b"] {
        replicas.ensure_replica_registered(id, 0);
    }
    assert_uncertain(first, "connected, nothing confirmed");
    replicas.ack_replica_lsn("replica-a", first, first);
    assert_uncertain(first, "one of two");
    replicas.ack_replica_lsn("replica-b", first, first - 1);
    assert_uncertain(first, "applied but not durable");
    replicas.ack_replica_lsn("replica-b", first, first);
    commit(first).expect("two of two");

    let second = insert();
    replicas.ack_replica_lsn("replica-a", second, second);
    assert_uncertain(second, "one replica stopped");
    commit(first).expect("the earlier commit stays confirmed");
}

/// Replicas that confirm every commit until dropped.
struct LiveReplicas {
    running: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl LiveReplicas {
    fn start(runtime: &RedDBRuntime, ids: &'static [&'static str]) -> Self {
        let primary = runtime.primary_replication().expect("primary");
        for id in ids {
            primary.ensure_replica_registered(id, 0);
        }
        let running = Arc::new(AtomicBool::new(true));
        let keep_running = Arc::clone(&running);
        let thread = std::thread::spawn(move || {
            while keep_running.load(Ordering::Acquire) {
                let lsn = primary.current_logical_lsn();
                for id in ids {
                    primary.ack_replica_lsn(id, lsn, lsn);
                }
                std::thread::sleep(Duration::from_millis(1));
            }
        });
        Self {
            running,
            thread: Some(thread),
        }
    }
}

impl Drop for LiveReplicas {
    fn drop(&mut self) {
        self.running.store(false, Ordering::Release);
        self.thread
            .take()
            .expect("replica thread")
            .join()
            .expect("replicas");
    }
}

async fn http_insert(address: SocketAddr, id: usize) -> Result<(), String> {
    let mut stream = TcpStream::connect(address).await.expect("connect HTTP");
    let body = format!(r#"{{"query":"INSERT INTO commits (id) VALUES ({id})"}}"#);
    let request = format!(
        "POST /query HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).await.expect("send");
    let mut response = String::new();
    stream.read_to_string(&mut response).await.expect("read");
    if response.starts_with("HTTP/1.1 200") {
        return Ok(());
    }
    assert!(response.starts_with("HTTP/1.1 504"), "{response}");
    Err(response)
}

fn grpc_result<T>(reply: Result<T, tonic::Status>) -> Result<(), String> {
    reply.map(|_| ()).map_err(|status| {
        assert_eq!(status.code(), tonic::Code::DeadlineExceeded, "{status}");
        status.message().to_string()
    })
}

async fn redwire_send(stream: &mut TcpStream, kind: MessageKind, payload: Vec<u8>) -> Frame {
    let frame = redwire::build_request_frame(1, kind, payload).expect("frame");
    redwire::write_frame_async(stream, &frame)
        .await
        .expect("send frame");
    redwire::read_frame_async(stream).await.expect("read frame")
}

async fn redwire_connect(address: SocketAddr) -> TcpStream {
    let mut stream = TcpStream::connect(address).await.expect("connect RedWire");
    stream
        .write_all(&[redwire::REDWIRE_MAGIC, 1])
        .await
        .expect("preface");
    let hello = redwire::handshake::Hello {
        versions: vec![1],
        auth_methods: vec!["anonymous".into()],
        features: redwire::FEATURE_TYPED_MUTATIONS,
        client_name: None,
        read_only: false,
    };
    let reply = redwire_send(&mut stream, MessageKind::Hello, hello.to_payload()).await;
    assert_eq!(reply.kind, MessageKind::HelloAck);
    let reply = redwire_send(&mut stream, MessageKind::AuthResponse, b"{}".to_vec()).await;
    assert_eq!(reply.kind, MessageKind::AuthOk);
    stream
}

fn redwire_result(reply: Frame) -> Result<(), String> {
    match reply.kind {
        MessageKind::Error => Err(String::from_utf8_lossy(&reply.payload).into_owned()),
        MessageKind::Result | MessageKind::BulkOk => Ok(()),
        other => panic!("unexpected reply {other:?}"),
    }
}

/// Reads PostgreSQL messages until the server is ready and returns the error.
async fn postgres_result(stream: &mut TcpStream) -> Result<(), String> {
    let mut result = Ok(());
    loop {
        let kind = stream.read_u8().await.expect("message kind");
        let length = stream.read_u32().await.expect("message length") as usize;
        let mut body = vec![0; length - 4];
        stream.read_exact(&mut body).await.expect("message body");
        match kind {
            b'E' => result = Err(String::from_utf8_lossy(&body).into_owned()),
            b'Z' => return result,
            _ => {}
        }
    }
}

async fn postgres_insert(address: SocketAddr, id: usize) -> Result<(), String> {
    let mut stream = TcpStream::connect(address).await.expect("connect PGWire");
    let mut startup = 196_608u32.to_be_bytes().to_vec();
    startup.extend_from_slice(b"user\0postgres\0database\0reddb\0\0");
    stream
        .write_u32(startup.len() as u32 + 4)
        .await
        .expect("startup length");
    stream.write_all(&startup).await.expect("startup");
    postgres_result(&mut stream).await.expect("session");
    // Parse, bind, execute and sync an unnamed statement.
    let parse = format!("\0INSERT INTO commits (id) VALUES ({id})\0\0\0");
    let messages: [(u8, &[u8]); 4] = [
        (b'P', parse.as_bytes()),
        (b'B', &[0; 8]),
        (b'E', &[0; 5]),
        (b'S', &[]),
    ];
    for (kind, body) in messages {
        stream.write_u8(kind).await.expect("message kind");
        stream
            .write_u32(body.len() as u32 + 4)
            .await
            .expect("message length");
        stream.write_all(body).await.expect("message body");
    }
    postgres_result(&mut stream).await
}

/// Starts every server and writes one row through each kind of write.
async fn insert_on_every_protocol(
    runtime: &RedDBRuntime,
) -> Vec<(&'static str, Result<(), String>)> {
    let bind = || {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let address = listener.local_addr().expect("address");
        (listener, address)
    };
    let shared = Arc::new(runtime.clone());

    let (listener, http) = bind();
    RedDBServer::new(runtime.clone()).serve_in_background_on(listener);
    let (listener, grpc) = bind();
    let server = RedDBGrpcServer::new(runtime.clone());
    tokio::spawn(async move { server.serve_on(listener).await.expect("gRPC server") });
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let redwire = listener.local_addr().expect("address");
    let redwire_runtime = Arc::clone(&shared);
    tokio::spawn(async move {
        start_redwire_listener_on(listener, redwire_runtime)
            .await
            .expect("RedWire server")
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let postgres = listener.local_addr().expect("address");
    let config = PgWireConfig {
        bind_addr: postgres.to_string(),
        ..PgWireConfig::default()
    };
    tokio::spawn(async move {
        start_pg_wire_listener_on(listener, config, shared)
            .await
            .expect("PGWire server")
    });

    let mut grpc = RedDbClient::connect(format!("http://{grpc}"))
        .await
        .expect("connect gRPC");
    let mut wire = redwire_connect(redwire).await;
    let typed = redwire::encode_typed_insert(&redwire::TypedInsertRequest {
        collection: "commits".into(),
        fields: vec![redwire::TypedInsertField {
            name: "id".into(),
            value: ParamValue::Int(5),
        }],
    })
    .expect("typed insert");
    let bulk = redwire::encode_bulk_binary_payload("commits", &["id"], &[vec![WireValue::I64(6)]])
        .expect("binary insert");
    vec![
        ("HTTP query", http_insert(http, 1).await),
        (
            "gRPC query",
            grpc_result(
                grpc.query(proto::QueryRequest {
                    query: "INSERT INTO commits (id) VALUES (2)".into(),
                    ..Default::default()
                })
                .await,
            ),
        ),
        (
            "gRPC row",
            grpc_result(
                grpc.create_row(proto::JsonCreateRequest {
                    collection: "commits".into(),
                    payload_json: r#"{"fields":{"id":3}}"#.into(),
                })
                .await,
            ),
        ),
        (
            "RedWire query",
            redwire_result(
                redwire_send(
                    &mut wire,
                    MessageKind::Query,
                    b"INSERT INTO commits (id) VALUES (4)".to_vec(),
                )
                .await,
            ),
        ),
        (
            "RedWire typed insert",
            redwire_result(redwire_send(&mut wire, MessageKind::TypedInsert, typed).await),
        ),
        (
            "RedWire binary insert",
            redwire_result(redwire_send(&mut wire, MessageKind::BulkInsertBinary, bulk).await),
        ),
        ("PGWire statement", postgres_insert(postgres, 7).await),
    ]
}

/// Runs one write per protocol and checks every answer. The server started
/// with `policy`.
fn check_every_protocol(policy: &str, runtime: &RedDBRuntime, confirmed: bool) {
    let servers = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("server runtime");
    let results = servers.block_on(insert_on_every_protocol(runtime));
    servers.shutdown_background();
    for (protocol, result) in &results {
        match result {
            Ok(()) => assert!(confirmed, "{policy}, {protocol}: reported success"),
            Err(error) => assert!(
                !confirmed && error.contains("is stored on this server"),
                "{policy}, {protocol}: {error}"
            ),
        }
    }
    // An unconfirmed write is still committed on the primary.
    let rows = runtime
        .execute_query("SELECT id FROM commits")
        .expect("read rows");
    assert_eq!(rows.result.records.len(), results.len(), "{policy}");
}

#[test]
fn b208_every_protocol_reports_a_commit_without_replicas_as_uncertain() {
    let _lock = ENV.lock().expect("environment lock");
    let _timeout = EnvGuard::set("RED_REPLICATION_ACK_TIMEOUT_MS", Some("50"));
    for policy in ["quorum", "ack_n=1"] {
        let folder = tempfile::tempdir().expect("folder");
        let quorum = QuorumConfig::sync(1).with_timeout(Duration::from_millis(50));
        let replication = ReplicationConfig::primary().with_quorum(quorum);
        let runtime = restarted_with(replication, &folder, Some(policy), |_| {});
        check_every_protocol(policy, &runtime, false);
    }
}

#[test]
fn b208_every_protocol_confirms_a_commit_on_a_live_majority() {
    let _lock = ENV.lock().expect("environment lock");
    let _timeout = EnvGuard::set("RED_REPLICATION_ACK_TIMEOUT_MS", Some("20000"));
    for policy in ["quorum", "ack_n=2"] {
        let folder = tempfile::tempdir().expect("folder");
        let quorum = QuorumConfig::sync(2).with_timeout(Duration::from_secs(20));
        let replication = ReplicationConfig::primary().with_quorum(quorum);
        let runtime = restarted_with(replication, &folder, Some(policy), |_| {});
        runtime
            .primary_replication()
            .expect("primary")
            .ensure_replica_registered("stopped", 0);
        let _replicas = LiveReplicas::start(&runtime, &["replica-a", "replica-b"]);
        check_every_protocol(policy, &runtime, true);
    }
}
