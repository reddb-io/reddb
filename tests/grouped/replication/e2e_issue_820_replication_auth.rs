//! Issue #820 — replication stream/ack capabilities and ack identity binding.

use std::time::Duration;

use reddb::auth::Role;
use reddb::grpc::proto::Empty;
use reddb::replication::ReplicationConfig;
use reddb::runtime::RedDBRuntime;
use reddb::RedDBOptions;
use tonic::Code;

use crate::repl_helpers::{
    ack_request, add_replica_user, auth_store, bearer_request, connect_grpc, install_policy,
    pull_request, spawn_grpc_server,
};

const REPL_ACTIONS: &[&str] = &["cluster:replication:stream", "cluster:replication:ack"];

fn replica_acked_lsn(runtime: &RedDBRuntime, id: &str) -> u64 {
    runtime
        .primary_replica_snapshots()
        .into_iter()
        .find(|r| r.id == id)
        .expect("replica registered")
        .last_acked_lsn
}

#[tokio::test]
async fn replication_stream_and_ack_require_capabilities_and_bind_ack_identity() {
    let runtime = RedDBRuntime::with_options(
        RedDBOptions::in_memory().with_replication(ReplicationConfig::primary()),
    )
    .expect("runtime");

    let store = auth_store(true);
    store
        .create_user("reader", "p", Role::Read)
        .expect("reader user");
    let reader_key = store
        .create_api_key("reader", "read-only", Role::Read)
        .expect("reader key")
        .key;
    install_policy(
        &store,
        "reader",
        "p_reader_data_read",
        &["select"],
        "table:*",
    );
    let replica_a_key = add_replica_user(&store, "replica_a", REPL_ACTIONS);
    let replica_b_key = add_replica_user(&store, "replica_b", REPL_ACTIONS);

    let (port, h) = spawn_grpc_server(runtime.clone(), store).await;
    let mut client = connect_grpc(port).await;

    assert_eq!(
        client
            .pull_wal_records(pull_request("reader", 0, 10, None, Some(&reader_key)))
            .await
            .expect_err("read-only pull")
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        client
            .replication_snapshot(bearer_request(Empty {}, &reader_key))
            .await
            .expect_err("read-only snapshot")
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        client
            .ack_replica_lsn(ack_request("reader", 10, 10, Some(&reader_key)))
            .await
            .expect_err("read-only ack")
            .code(),
        Code::PermissionDenied
    );

    client
        .pull_wal_records(pull_request("replica_a", 0, 10, None, Some(&replica_a_key)))
        .await
        .expect("replica_a pull");
    client
        .replication_snapshot(bearer_request(Empty {}, &replica_a_key))
        .await
        .expect("replica_a snapshot");
    client
        .pull_wal_records(pull_request("replica_b", 0, 10, None, Some(&replica_b_key)))
        .await
        .expect("replica_b pull");

    let forged = client
        .ack_replica_lsn(ack_request("replica_b", 100, 100, Some(&replica_a_key)))
        .await
        .expect_err("replica_a token must not ack as replica_b");
    assert_eq!(forged.code(), Code::PermissionDenied);
    assert_eq!(
        replica_acked_lsn(&runtime, "replica_b"),
        0,
        "forged ack must not advance replica_b"
    );

    let ack = client
        .ack_replica_lsn(ack_request("replica_a", 10, 10, Some(&replica_a_key)))
        .await
        .expect("replica_a can ack as itself")
        .into_inner();
    let body: serde_json::Value = serde_json::from_str(&ack.payload).expect("ack reply is JSON");
    assert_eq!(body["replica_id"], "replica_a");
    assert_eq!(replica_acked_lsn(&runtime, "replica_a"), 10);
    h.abort();
}

#[tokio::test]
async fn explicit_no_auth_mode_supports_the_replica_protocol() {
    let runtime = RedDBRuntime::with_options(
        RedDBOptions::in_memory().with_replication(ReplicationConfig::primary()),
    )
    .expect("runtime");
    let (port, handle) = spawn_grpc_server(runtime.clone(), auth_store(false)).await;
    let mut client = connect_grpc(port).await;

    let pull = client
        .pull_wal_records(pull_request("replica_no_auth", 0, 10, None, None))
        .await
        .expect("anonymous pull")
        .into_inner();
    let current_lsn = serde_json::from_str::<serde_json::Value>(&pull.payload).expect("pull JSON")
        ["current_lsn"]
        .as_u64()
        .expect("current_lsn");

    let ack = client
        .ack_replica_lsn(ack_request(
            "replica_no_auth",
            current_lsn,
            current_lsn,
            None,
        ))
        .await
        .expect("anonymous ack")
        .into_inner();
    let ack_body: serde_json::Value = serde_json::from_str(&ack.payload).expect("ack JSON");
    assert_eq!(ack_body["replica_id"], "replica_no_auth");

    assert_eq!(
        client
            .replication_snapshot(tonic::Request::new(Empty {}))
            .await
            .expect_err("missing id")
            .code(),
        Code::InvalidArgument
    );

    let mut snap_req = tonic::Request::new(Empty {});
    snap_req.metadata_mut().insert(
        "x-reddb-replica-id",
        "replica_no_auth".parse().expect("metadata"),
    );
    client
        .replication_snapshot(snap_req)
        .await
        .expect("anonymous snapshot with stable id");
    assert_eq!(replica_acked_lsn(&runtime, "replica_no_auth"), current_lsn);
    handle.abort();
}

/// Exercise the engine's own bootstrap and background follower, rather than
/// hand-built requests that accidentally supply headers the follower omits.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn configured_replica_bootstraps_and_follows_authenticated_primary() {
    let dir = tempfile::tempdir().expect("test directory");
    let primary = RedDBRuntime::with_options(
        RedDBOptions::persistent(dir.path().join("primary.rdb"))
            .with_replication(ReplicationConfig::primary()),
    )
    .expect("primary runtime");
    for sql in [
        "CREATE TABLE replication_probe (id TEXT, value INTEGER)",
        "INSERT INTO replication_probe (id, value) VALUES ('before', 1)",
        "CREATE TABLE snapshot_payload (id TEXT, body TEXT)",
    ] {
        primary.execute_query(sql).expect("seed");
    }
    // Hex encoding pushes this snapshot beyond tonic's 4 MiB client default.
    for index in 0..5 {
        primary
            .execute_query(&format!(
                "INSERT INTO snapshot_payload (id, body) VALUES ('large-{index}', '{}')",
                "x".repeat(450_000)
            ))
            .expect("payload seed");
    }

    let store = auth_store(true);
    let key = add_replica_user(&store, "follower", REPL_ACTIONS);
    let (port, server_task) = spawn_grpc_server(primary.clone(), store).await;

    struct EnvironmentGuard(Vec<(&'static str, Option<std::ffi::OsString>)>);
    impl Drop for EnvironmentGuard {
        fn drop(&mut self) {
            for (name, value) in &self.0 {
                unsafe {
                    match value {
                        Some(v) => std::env::set_var(name, v),
                        None => std::env::remove_var(name),
                    }
                }
            }
        }
    }
    let names = [
        "REDDB_REPLICATION_USERNAME",
        "REDDB_REPLICATION_API_KEY",
        "REDDB_REPLICATION_USERNAME_FILE",
        "REDDB_REPLICATION_API_KEY_FILE",
    ];
    let _env = EnvironmentGuard(
        names
            .into_iter()
            .map(|n| (n, std::env::var_os(n)))
            .collect(),
    );
    unsafe {
        std::env::set_var("REDDB_REPLICATION_USERNAME", "follower");
        std::env::set_var("REDDB_REPLICATION_API_KEY", "rejected-test-key");
        std::env::remove_var("REDDB_REPLICATION_USERNAME_FILE");
        std::env::remove_var("REDDB_REPLICATION_API_KEY_FILE");
    }

    let rejected_path = dir.path().join("rejected.rdb");
    let rejected_clone = rejected_path.clone();
    let rejected = tokio::task::spawn_blocking(move || {
        RedDBRuntime::with_options(RedDBOptions::persistent(rejected_clone).with_replication(
            ReplicationConfig::replica(format!("http://127.0.0.1:{port}")),
        ))
        .err()
        .map(|e| e.to_string())
    })
    .await
    .expect("rejected task")
    .expect("bad credentials must fail startup");
    assert!(rejected.contains("authenticated replica snapshot bootstrap failed"));
    assert!(!rejected.contains("rejected-test-key"));
    assert!(!rejected_path.exists());

    unsafe {
        std::env::set_var("REDDB_REPLICATION_API_KEY", &key);
    }
    let replica_path = dir.path().join("replica.rdb");
    let replica = tokio::task::spawn_blocking(move || {
        RedDBRuntime::with_options(RedDBOptions::persistent(replica_path).with_replication(
            ReplicationConfig::replica(format!("http://127.0.0.1:{port}")),
        ))
        .expect("authenticated snapshot bootstrap")
    })
    .await
    .expect("bootstrap task");
    assert_eq!(
        replica
            .execute_query("SELECT id FROM replication_probe")
            .expect("rows")
            .result
            .records
            .len(),
        1
    );
    assert_eq!(
        replica
            .execute_query("SELECT id FROM snapshot_payload")
            .expect("large")
            .result
            .records
            .len(),
        5
    );
    assert!(replica
        .execute_query("INSERT INTO replication_probe (id, value) VALUES ('forbidden', 9)")
        .is_err());

    for sql in [
        "INSERT INTO replication_probe (id, value) VALUES ('after', 2)",
        "UPDATE replication_probe SET value = 3 WHERE id = 'after'",
        "DELETE FROM replication_probe WHERE id = 'before'",
    ] {
        primary.execute_query(sql).expect("mutation");
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(12);
    loop {
        let found = replica
            .execute_query("SELECT id FROM replication_probe WHERE id = 'after' AND value = 3")
            .expect("q")
            .result
            .records
            .len();
        let total = replica
            .execute_query("SELECT id FROM replication_probe")
            .expect("t")
            .result
            .records
            .len();
        let acked = primary
            .primary_replica_snapshots()
            .into_iter()
            .any(|s| s.id == "follower" && s.last_acked_lsn > 0);
        if found == 1 && total == 1 && acked {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "native replica must apply mutations and acknowledge as its credential identity"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    server_task.abort();
}
