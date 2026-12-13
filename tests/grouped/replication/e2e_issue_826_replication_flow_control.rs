//! Issue #826 — replication flow control throttles the primary when an
//! in-quorum replica lags past a soft target, and releases as it recovers.

use reddb::replication::{QuorumConfig, ReplicationConfig};
use reddb::{RedDBOptions, RedDBRuntime};

use crate::repl_helpers::{
    ack_request, add_replica_user, auth_store, connect_grpc, metric_value, pull_request,
    spawn_grpc_server,
};
use crate::support::prometheus::get;

const REPL_ACTIONS: &[&str] = &["cluster:replication:stream", "cluster:replication:ack"];

#[tokio::test]
async fn flow_control_throttles_on_in_quorum_lag_and_releases_on_recovery() {
    let runtime = RedDBRuntime::with_options(
        RedDBOptions::in_memory()
            .with_replication(ReplicationConfig::primary().with_quorum(QuorumConfig::sync(1))),
    )
    .expect("runtime");
    runtime.write_gate().flow_control().configure_soft_target(2);

    let store = auth_store(true);
    let key = add_replica_user(&store, "replica_a", REPL_ACTIONS);
    let (port, handle) = spawn_grpc_server(runtime.clone(), store).await;
    let mut client = connect_grpc(port).await;

    client
        .pull_wal_records(pull_request("replica_a", 0, 100, None, Some(&key)))
        .await
        .expect("replica_a registers");

    runtime
        .execute_query("CREATE TABLE issue_826_flow (id INTEGER, name TEXT)")
        .expect("create table");
    let (_, metrics) = get(runtime.clone(), "/metrics");
    assert_eq!(
        metric_value(&metrics, "reddb_replication_flow_control_soft_target_lsn "),
        2
    );

    for id in 1..=8 {
        runtime
            .execute_query(&format!(
                "INSERT INTO issue_826_flow (id, name) VALUES ({id}, 'r{id}')"
            ))
            .expect("insert row");
        if runtime.refresh_replication_flow_control() {
            break;
        }
    }

    let (status, metrics) = get(runtime.clone(), "/metrics");
    assert_eq!(status, 200, "unexpected /metrics response: {metrics}");
    assert_eq!(
        metric_value(&metrics, "reddb_replication_flow_control_throttled "),
        1,
        "in-quorum replica lag should engage throttle:\n{metrics}"
    );
    assert!(
        metric_value(
            &metrics,
            "reddb_replication_flow_control_in_quorum_lag_lsn "
        ) > 2,
        "observed in-quorum lag should exceed soft target:\n{metrics}"
    );

    let throttled = runtime.execute_query("INSERT INTO issue_826_flow (id, name) VALUES (99, 'x')");
    assert!(
        throttled.is_err(),
        "write must be throttled while in-quorum replica lags: {throttled:?}"
    );

    let pull = client
        .pull_wal_records(pull_request("replica_a", 0, 100, None, Some(&key)))
        .await
        .expect("replica_a pulls WAL")
        .into_inner();
    let current_lsn = serde_json::from_str::<serde_json::Value>(&pull.payload).expect("pull JSON")
        ["current_lsn"]
        .as_u64()
        .expect("current_lsn");
    client
        .ack_replica_lsn(ack_request(
            "replica_a",
            current_lsn,
            current_lsn,
            Some(&key),
        ))
        .await
        .expect("replica_a acks current LSN");

    assert!(
        !runtime.write_gate().is_flow_throttled(),
        "throttle must release after recovery"
    );
    let (_, metrics) = get(runtime.clone(), "/metrics");
    assert_eq!(
        metric_value(&metrics, "reddb_replication_flow_control_throttled "),
        0
    );

    runtime
        .execute_query("INSERT INTO issue_826_flow (id, name) VALUES (100, 'ok')")
        .expect("write admitted after recovery");
    handle.abort();
}
