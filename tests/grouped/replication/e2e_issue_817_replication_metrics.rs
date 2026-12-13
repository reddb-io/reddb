//! Issue #817 — primary /metrics exports per-replica replication progress.

use reddb::replication::ReplicationConfig;
use reddb::{RedDBOptions, RedDBRuntime};

use crate::repl_helpers::{
    add_replica_user, auth_store, connect_grpc, json_request, metric_value, pull_request,
    spawn_grpc_server,
};
use crate::support::prometheus::get;

const REPL_ACTIONS: &[&str] = &["cluster:replication:stream", "cluster:replication:ack"];

#[tokio::test]
async fn metrics_endpoint_exports_registered_replica_progress_and_errors() {
    let runtime = RedDBRuntime::with_options(
        RedDBOptions::in_memory().with_replication(ReplicationConfig::primary()),
    )
    .expect("runtime");

    let store = auth_store(true);
    let replica_a_key = add_replica_user(&store, "replica_a", REPL_ACTIONS);
    let replica_b_key = add_replica_user(&store, "replica_b", REPL_ACTIONS);
    let (port, handle) = spawn_grpc_server(runtime.clone(), store).await;
    let mut client = connect_grpc(port).await;

    for (id, key) in [("replica_a", &replica_a_key), ("replica_b", &replica_b_key)] {
        client
            .pull_wal_records(pull_request(id, 0, 10, None, Some(key)))
            .await
            .expect("replica registers");
    }

    runtime
        .execute_query("CREATE TABLE issue_817_replication_metrics (id INTEGER, name TEXT)")
        .expect("create table");
    for id in 1..=3 {
        runtime
            .execute_query(&format!(
                "INSERT INTO issue_817_replication_metrics (id, name) VALUES ({id}, 'r{id}')"
            ))
            .expect("insert row");
    }

    let pull = client
        .pull_wal_records(pull_request("replica_a", 0, 10, None, Some(&replica_a_key)))
        .await
        .expect("replica_a pulls WAL")
        .into_inner();
    let pull_body: serde_json::Value = serde_json::from_str(&pull.payload).expect("pull JSON");
    let current_lsn = pull_body["current_lsn"].as_u64().expect("current_lsn");
    assert!(current_lsn >= 2, "test needs nonzero lag; pull={pull_body}");
    let (applied_lsn, durable_lsn) = (current_lsn - 1, current_lsn - 2);

    let ack_payload = format!(
        r#"{{"replica_id":"replica_a","applied_lsn":{applied_lsn},"durable_lsn":{durable_lsn},"apply_errors_total":4,"divergence_total":2}}"#
    );
    client
        .ack_replica_lsn(json_request(ack_payload, Some(&replica_a_key)))
        .await
        .expect("replica_a acks progress");

    let (status, metrics) = get(runtime.clone(), "/metrics");
    assert_eq!(status, 200, "unexpected /metrics response: {metrics}");
    for (prefix, expected) in [
        ("reddb_replica_lag_records{replica_id=\"replica_a\"} ", 1),
        ("reddb_replica_lag_records{replica_id=\"replica_b\"} ", 0),
        (
            "reddb_replica_applied_lsn{replica_id=\"replica_a\"} ",
            applied_lsn,
        ),
        (
            "reddb_replica_durable_lsn{replica_id=\"replica_a\"} ",
            durable_lsn,
        ),
        (
            "reddb_replica_apply_errors_total{replica_id=\"replica_a\"} ",
            4,
        ),
        (
            "reddb_replica_divergence_total{replica_id=\"replica_a\"} ",
            2,
        ),
        (
            "reddb_replica_apply_errors_total{replica_id=\"replica_b\"} ",
            0,
        ),
    ] {
        assert_eq!(metric_value(&metrics, prefix), expected, "{prefix}");
    }
    assert!(
        !metrics.contains("replica_id=\"ghost\""),
        "metrics must be bounded to the registered-replica set:\n{metrics}"
    );
    handle.abort();
}
