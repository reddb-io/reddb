//! Issue #830 — slot-pinned replica bootstrap.

use reddb::grpc::proto::Empty;
use reddb::replication::ReplicationConfig;
use reddb::{RedDBOptions, RedDBRuntime};

use crate::repl_helpers::{
    add_replica_user, auth_store, bearer_request, connect_grpc, pull_request, spawn_grpc_server,
};
use crate::support;

const STREAM_ONLY: &[&str] = &["cluster:replication:stream"];

fn bearer_snapshot_chunk(
    token: &str,
    max_bytes: usize,
    offset: usize,
    snapshot_token: Option<&str>,
) -> tonic::Request<Empty> {
    let mut req = bearer_request(Empty {}, token);
    req.metadata_mut().insert(
        "x-reddb-snapshot-max-bytes",
        max_bytes.to_string().parse().expect("max_bytes"),
    );
    req.metadata_mut().insert(
        "x-reddb-snapshot-offset",
        offset.to_string().parse().expect("offset"),
    );
    if let Some(tok) = snapshot_token {
        req.metadata_mut().insert(
            "x-reddb-snapshot-token",
            tok.parse().expect("snapshot_token"),
        );
    }
    req
}

async fn setup_bootstrap_server(
    primary: RedDBRuntime,
    replica_id: &str,
) -> (
    String,
    reddb::grpc::proto::red_db_client::RedDbClient<tonic::transport::Channel>,
    tokio::task::JoinHandle<()>,
) {
    let store = auth_store(true);
    let key = add_replica_user(&store, replica_id, STREAM_ONLY);
    let (port, handle) = spawn_grpc_server(primary, store).await;
    let client = connect_grpc(port).await;
    (key, client, handle)
}

#[tokio::test]
async fn replication_snapshot_pins_authenticated_replica_slot_at_bootstrap_start() {
    let primary = RedDBRuntime::with_options(
        RedDBOptions::in_memory().with_replication(ReplicationConfig::primary()),
    )
    .expect("primary runtime");
    primary
        .execute_query("CREATE TABLE issue_830_bootstrap (id INTEGER, name TEXT)")
        .expect("create");
    primary
        .execute_query("INSERT INTO issue_830_bootstrap (id, name) VALUES (1, 'one')")
        .expect("insert");

    let (key, mut client, handle) = setup_bootstrap_server(primary, "replica_a").await;
    let snap = client
        .replication_snapshot(bearer_request(Empty {}, &key))
        .await
        .expect("snapshot")
        .into_inner();
    let body: serde_json::Value = serde_json::from_str(&snap.payload).expect("snapshot body");
    let snapshot_lsn = body["snapshot_lsn"].as_u64().expect("snapshot_lsn");
    assert_eq!(body["replica_id"], "replica_a");
    assert_eq!(body["slot_restart_lsn"].as_u64(), Some(snapshot_lsn));
    assert_eq!(body["basebackup_available"].as_bool(), Some(true));
    assert_eq!(
        body["basebackup_checkpoint_lsn"].as_u64(),
        Some(snapshot_lsn)
    );
    assert!(
        body["basebackup_manifest_hex"]
            .as_str()
            .is_some_and(|v| !v.is_empty()),
        "manifest: {body}"
    );
    assert!(
        body["basebackup_chunks"]
            .as_array()
            .is_some_and(|c| !c.is_empty()),
        "chunks: {body}"
    );

    let status = client
        .replication_status(bearer_request(Empty {}, &key))
        .await
        .expect("status")
        .into_inner();
    let status_body: serde_json::Value = serde_json::from_str(&status.payload).expect("status");
    let slot = status_body["slots"]
        .as_array()
        .expect("slots")
        .iter()
        .find(|s| s["id"] == "replica_a")
        .expect("bootstrap slot registered");
    assert_eq!(slot["restart_lsn"].as_u64(), Some(snapshot_lsn));
    assert_eq!(slot["invalidated"].as_bool(), Some(false));
    handle.abort();
}

#[tokio::test]
async fn pull_wal_records_reports_basebackup_catchup_mode_for_invalidated_slot() {
    let data_path = support::temp_db_file("issue-830-catchup-mode");
    let primary = RedDBRuntime::with_options(
        RedDBOptions::persistent(&data_path)
            .with_replication(ReplicationConfig::primary().with_slot_retention_max_lag_lsn(1)),
    )
    .expect("primary runtime");

    let (key, mut client, handle) = setup_bootstrap_server(primary.clone(), "replica_c").await;
    let initial = client
        .pull_wal_records(pull_request("replica_c", 0, 10, None, Some(&key)))
        .await
        .expect("initial pull")
        .into_inner();
    let initial_body: serde_json::Value =
        serde_json::from_str(&initial.payload).expect("initial body");
    assert_ne!(initial_body["needs_rebootstrap"].as_bool(), Some(true));

    primary
        .execute_query("CREATE TABLE issue_830_catchup (id INTEGER, name TEXT)")
        .expect("create");
    for id in 0..5 {
        primary
            .execute_query(&format!(
                "INSERT INTO issue_830_catchup (id, name) VALUES ({id}, 'row-{id}')"
            ))
            .expect("insert");
    }
    let manifest = primary
        .create_primary_replica_basebackup(64)
        .expect("basebackup")
        .expect("manifest");
    assert!(manifest.checkpoint_lsn > 1);
    let invalidated = primary.enforce_primary_replica_retention_limits();
    assert!(
        invalidated.iter().any(|(r, _)| r == "replica_c"),
        "replica_c slot should be invalidated"
    );

    let resp = client
        .pull_wal_records(pull_request("replica_c", 0, 10, None, Some(&key)))
        .await
        .expect("pull wal")
        .into_inner();
    let body: serde_json::Value = serde_json::from_str(&resp.payload).expect("pull body");
    assert_eq!(body["needs_rebootstrap"].as_bool(), Some(true));
    assert_eq!(body["invalidation_reason"].as_str(), Some("horizon"));
    assert_eq!(
        body["catchup_mode"].as_str(),
        Some("basebackup-then-wal"),
        "{body}"
    );
    handle.abort();
}

#[tokio::test]
async fn replication_snapshot_resumes_from_checkpoint_token_offset() {
    let primary = RedDBRuntime::with_options(
        RedDBOptions::in_memory().with_replication(ReplicationConfig::primary()),
    )
    .expect("primary runtime");
    primary
        .execute_query("CREATE TABLE issue_830_snapshot_resume (id INTEGER, name TEXT)")
        .expect("create");
    for id in 0..8 {
        primary
            .execute_query(&format!(
                "INSERT INTO issue_830_snapshot_resume (id, name) VALUES ({id}, 'row-{id}')"
            ))
            .expect("insert");
    }

    let (key, mut client, handle) = setup_bootstrap_server(primary.clone(), "replica_b").await;
    let first = client
        .replication_snapshot(bearer_snapshot_chunk(&key, 64, 0, None))
        .await
        .expect("first snapshot chunk")
        .into_inner();
    let first_body: serde_json::Value = serde_json::from_str(&first.payload).expect("first body");
    let snapshot_token = first_body["snapshot_token"]
        .as_str()
        .expect("snapshot token")
        .to_string();
    let next_offset = first_body["next_snapshot_offset"]
        .as_u64()
        .expect("next offset");
    let first_manifest_hex = first_body["basebackup_manifest_hex"]
        .as_str()
        .expect("manifest")
        .to_string();
    assert_eq!(first_body["snapshot_offset"].as_u64(), Some(0));
    assert_eq!(first_body["basebackup_available"].as_bool(), Some(true));
    assert_eq!(first_body["basebackup_chunk_ordinal"].as_u64(), Some(0));
    assert!(first_body["basebackup_chunk_hex"]
        .as_str()
        .is_some_and(|c| !c.is_empty()));
    assert!(next_offset > 0);
    assert_eq!(first_body["snapshot_complete"].as_bool(), Some(false));

    primary
        .execute_query(
            "INSERT INTO issue_830_snapshot_resume (id, name) VALUES (99, 'after-token')",
        )
        .expect("insert after snapshot token");

    let resumed = client
        .replication_snapshot(bearer_snapshot_chunk(
            &key,
            64,
            next_offset as usize,
            Some(&snapshot_token),
        ))
        .await
        .expect("resumed snapshot chunk")
        .into_inner();
    let resumed_body: serde_json::Value =
        serde_json::from_str(&resumed.payload).expect("resumed body");
    assert_eq!(
        resumed_body["snapshot_token"].as_str(),
        Some(snapshot_token.as_str())
    );
    assert_eq!(resumed_body["snapshot_offset"].as_u64(), Some(next_offset));
    assert_eq!(resumed_body["basebackup_available"].as_bool(), Some(true));
    assert_eq!(
        resumed_body["basebackup_manifest_hex"].as_str(),
        Some(first_manifest_hex.as_str())
    );
    assert_eq!(resumed_body["basebackup_chunk_ordinal"].as_u64(), Some(1));
    assert!(resumed_body["snapshot_chunk_hex"]
        .as_str()
        .is_some_and(|c| !c.is_empty()));
    handle.abort();
}
