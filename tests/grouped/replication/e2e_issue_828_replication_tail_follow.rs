//! Issue #828 — replica WAL tail-follow stream with await-data semantics.

use std::time::Duration;

use reddb::grpc::proto::red_db_client::RedDbClient;
use reddb::grpc::proto::{JsonPayloadRequest, WalStreamChunk, WalStreamRequest};
use reddb::replication::cdc::ChangeRecord;
use reddb::replication::logical::{ApplyMode, ApplyOutcome, LogicalChangeApplier};
use reddb::replication::ReplicationConfig;
use reddb::storage::RedDB;
use reddb::{RedDBOptions, RedDBRuntime};

use crate::repl_helpers::{
    ack_request, add_replica_user, auth_store, bearer_request, connect_grpc, json_request,
    metric_value, spawn_grpc_server,
};
use crate::support::prometheus::get;

const REPL_ACTIONS: &[&str] = &["cluster:replication:stream", "cluster:replication:ack"];

fn tail_pull(
    replica_id: &str,
    token: &str,
    since_lsn: u64,
    await_data: bool,
) -> tonic::Request<JsonPayloadRequest> {
    json_request(
        format!(
            r#"{{"replica_id":"{replica_id}","since_lsn":{since_lsn},"max_count":10,"await_data":{await_data},"await_timeout_ms":5000}}"#
        ),
        Some(token),
    )
}

fn binary_pull_request(
    replica_id: &str,
    token: &str,
    since_lsn: u64,
    await_data: bool,
) -> tonic::Request<WalStreamRequest> {
    bearer_request(
        WalStreamRequest {
            version: 1,
            since_lsn,
            max_count: 10,
            replica_id: Some(replica_id.to_string()),
            term: 1,
            await_data,
            await_timeout_ms: 5_000,
            routing_endpoints: Default::default(),
            max_chunk_bytes: 1024 * 1024,
            installed_snapshot_token: None,
        },
        token,
    )
}

async fn first_binary_chunk(
    client: &mut RedDbClient<tonic::transport::Channel>,
    request: tonic::Request<WalStreamRequest>,
) -> WalStreamChunk {
    client
        .stream_wal_records(request)
        .await
        .expect("binary WAL stream opens")
        .into_inner()
        .message()
        .await
        .expect("binary WAL stream remains valid")
        .expect("binary WAL stream returns a metadata chunk")
}

fn decode_binary_records(chunk: &WalStreamChunk) -> Vec<ChangeRecord> {
    chunk
        .records
        .iter()
        .map(|r| ChangeRecord::decode(&r.data).expect("change record decodes"))
        .collect()
}

fn parse_records(body: &serde_json::Value) -> Vec<ChangeRecord> {
    body["records"]
        .as_array()
        .expect("records array")
        .iter()
        .map(|entry| {
            let hex = entry["data"].as_str().expect("record data hex");
            assert_eq!(hex.len() % 2, 0);
            let bytes: Vec<u8> = (0..hex.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).expect("valid hex"))
                .collect();
            ChangeRecord::decode(&bytes).expect("change record decodes")
        })
        .collect()
}

async fn setup_tail_server(
    table: &str,
    replica_id: &str,
) -> (RedDBRuntime, String, u16, tokio::task::JoinHandle<()>) {
    let primary = RedDBRuntime::with_options(
        RedDBOptions::in_memory().with_replication(ReplicationConfig::primary()),
    )
    .expect("primary runtime");
    primary
        .execute_query(&format!("CREATE TABLE {table} (id INTEGER, name TEXT)"))
        .expect("create table");
    let store = auth_store(true);
    let key = add_replica_user(&store, replica_id, REPL_ACTIONS);
    let (port, handle) = spawn_grpc_server(primary.clone(), store).await;
    (primary, key, port, handle)
}

#[tokio::test]
async fn tail_follow_pull_waits_applies_and_resumes_from_slot() {
    let (primary, replica_key, port, handle) =
        setup_tail_server("issue_828_tail", "replica_a").await;
    let mut client = connect_grpc(port).await;
    let registered = client
        .pull_wal_records(tail_pull("replica_a", &replica_key, 0, false))
        .await
        .expect("register replica")
        .into_inner();
    let slot_lsn = serde_json::from_str::<serde_json::Value>(&registered.payload)
        .expect("registration body")["current_lsn"]
        .as_u64()
        .expect("current_lsn");

    let token = replica_key.clone();
    let mut tail_client = connect_grpc(port).await;
    let pending = tokio::spawn(async move {
        tail_client
            .pull_wal_records(tail_pull("replica_a", &token, slot_lsn, true))
            .await
            .expect("await-data pull")
            .into_inner()
    });
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert!(
        !pending.is_finished(),
        "await-data pull must wait for next WAL record"
    );

    primary
        .execute_query("INSERT INTO issue_828_tail (id, name) VALUES (1, 'one')")
        .expect("insert 1");
    let pushed = tokio::time::timeout(Duration::from_secs(2), pending)
        .await
        .expect("tail-follow returns")
        .expect("tail task joins");
    let records = parse_records(&serde_json::from_str(&pushed.payload).expect("pushed body"));
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].lsn, slot_lsn + 1);

    let replica = RedDB::new();
    let applier = LogicalChangeApplier::new(slot_lsn);
    applier
        .apply(&replica, &records[0], ApplyMode::Replica)
        .expect("apply pushed");

    client
        .ack_replica_lsn(ack_request(
            "replica_a",
            records[0].lsn,
            records[0].lsn,
            Some(&replica_key),
        ))
        .await
        .expect("ack");
    let (status, metrics) = get(primary.clone(), "/metrics");
    assert_eq!(status, 200, "unexpected metrics response: {metrics}");
    assert_eq!(
        metric_value(
            &metrics,
            "reddb_replica_lag_records{replica_id=\"replica_a\"} "
        ),
        0
    );

    primary
        .execute_query("INSERT INTO issue_828_tail (id, name) VALUES (2, 'two')")
        .expect("insert 2");
    let resumed = client
        .pull_wal_records(tail_pull("replica_a", &replica_key, 0, false))
        .await
        .expect("resume from slot")
        .into_inner();
    let resumed_records =
        parse_records(&serde_json::from_str(&resumed.payload).expect("resumed body"));
    assert_eq!(
        resumed_records.len(),
        1,
        "primary must resume from slot LSN"
    );
    assert_eq!(resumed_records[0].lsn, records[0].lsn + 1);
    applier
        .apply(&replica, &resumed_records[0], ApplyMode::Replica)
        .expect("apply resumed");
    handle.abort();
}

#[tokio::test]
async fn binary_tail_follow_replays_idempotently_when_connection_drops_before_ack() {
    let (primary, replica_key, port, handle) =
        setup_tail_server("issue_828_binary_tail", "replica_binary").await;
    let mut client = connect_grpc(port).await;
    let slot_lsn = first_binary_chunk(
        &mut client,
        binary_pull_request("replica_binary", &replica_key, 0, false),
    )
    .await
    .current_lsn;

    let token = replica_key.clone();
    let mut tail_client = connect_grpc(port).await;
    let pending = tokio::spawn(async move {
        first_binary_chunk(
            &mut tail_client,
            binary_pull_request("replica_binary", &token, slot_lsn, true),
        )
        .await
    });
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert!(
        !pending.is_finished(),
        "binary await-data stream must wait for next WAL record"
    );

    primary
        .execute_query("INSERT INTO issue_828_binary_tail (id, name) VALUES (1, 'one')")
        .expect("insert");
    let pushed = tokio::time::timeout(Duration::from_secs(2), pending)
        .await
        .expect("binary tail-follow returns")
        .expect("binary tail joins");
    let records = decode_binary_records(&pushed);
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].lsn, slot_lsn + 1);

    let replica = RedDB::new();
    let applier = LogicalChangeApplier::new(slot_lsn);
    assert_eq!(
        applier
            .apply(&replica, &records[0], ApplyMode::Replica)
            .expect("apply"),
        ApplyOutcome::Applied
    );

    // Reconnecting before ACK must replay the same record and applier rejects as idempotent no-op.
    let retried = first_binary_chunk(
        &mut client,
        binary_pull_request("replica_binary", &replica_key, slot_lsn, false),
    )
    .await;
    let retried_records = decode_binary_records(&retried);
    assert_eq!(retried_records.len(), 1);
    assert_eq!(retried_records[0].lsn, records[0].lsn);
    assert_eq!(
        applier
            .apply(&replica, &retried_records[0], ApplyMode::Replica)
            .expect("replay"),
        ApplyOutcome::Idempotent
    );

    client
        .ack_replica_lsn(ack_request(
            "replica_binary",
            records[0].lsn,
            records[0].lsn,
            Some(&replica_key),
        ))
        .await
        .expect("ack");
    let (status, metrics) = get(primary.clone(), "/metrics");
    assert_eq!(status, 200, "unexpected metrics response: {metrics}");
    assert_eq!(
        metric_value(
            &metrics,
            "reddb_replica_lag_records{replica_id=\"replica_binary\"} "
        ),
        0
    );
    handle.abort();
}
