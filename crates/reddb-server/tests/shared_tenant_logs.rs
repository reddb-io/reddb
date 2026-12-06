use std::net::TcpListener;
use std::sync::Arc;

use reddb_server::auth::{AuthConfig, AuthStore, Role};
use reddb_server::replication::cdc::ChangeRecord;
use reddb_server::replication::logical::{ApplyMode, LogicalChangeApplier};
use reddb_server::replication::primary::LogicalWalSpool;
use reddb_server::server::RedDBServer;
use reddb_server::{RedDBOptions, RedDBRuntime, ReplicationConfig};
use serde_json::{json, Value};

const SCHEMA: &str = include_str!("../examples/shared-logs.sql");

#[test]
fn authenticated_shared_logs_stay_tenant_scoped_after_replica_bootstrap_and_replay() {
    verify_shared_logs(true);
}

#[test]
fn authenticated_shared_logs_stay_tenant_scoped_on_an_existing_replica() {
    verify_shared_logs(false);
}

fn verify_shared_logs(schema_in_backup: bool) {
    let dir = tempfile::tempdir().unwrap();
    let primary_path = dir.path().join("primary.rdb");
    let replica_path = dir.path().join("replica.rdb");
    let primary = RedDBRuntime::with_options(
        RedDBOptions::persistent(&primary_path).with_replication(ReplicationConfig::primary()),
    )
    .unwrap();
    let install_schema = || {
        primary
            .execute_query(SCHEMA.trim_end().trim_end_matches(';'))
            .expect("install shared log schema");
    };
    if schema_in_backup {
        install_schema();
    }

    // All rows are written after the base backup. One fixture also creates
    // the schema after starting the replica, so only replay provides it.
    let manifest = primary
        .create_primary_replica_basebackup(64 * 1024)
        .unwrap()
        .expect("base backup manifest");
    let plan = primary.primary_replica_file_plan().unwrap();
    let checkpoint_lsn = primary
        .materialize_primary_replica_basebackup_snapshot(
            &manifest,
            plan.basebackup_dir(),
            &replica_path,
        )
        .expect("restore replica base backup");
    let replica_options = |path: &std::path::Path| {
        RedDBOptions::persistent(path)
            .with_replication(ReplicationConfig::replica("http://127.0.0.1:55055"))
    };
    let replica = RedDBRuntime::with_options(replica_options(&replica_path)).expect("open replica");
    if !schema_in_backup {
        assert!(replica.db().store().get_collection("shared_logs").is_none());
        install_schema();
    }

    let auth = Arc::new(AuthStore::new(AuthConfig {
        enabled: true,
        require_auth: true,
        ..AuthConfig::default()
    }));
    let [acme, globex] = ["acme", "globex"].map(|tenant| {
        auth.create_user_in_tenant(Some(tenant), "writer", "fixture-password", Role::Write)
            .unwrap();
        auth.create_api_key_in_tenant(Some(tenant), "writer", "logs", Role::Write)
            .unwrap()
            .key
    });
    let primary_http = RedDBServer::new(primary.clone()).with_auth(Arc::clone(&auth));
    assert_query_status(
        &primary_http,
        &acme,
        "INSERT INTO shared_logs (database_id, ts_ns, message) VALUES \
         ('common', 1, 'acme common'), ('acme-db', 2, 'acme only')",
        200,
    );
    assert_query_status(
        &primary_http,
        &globex,
        "INSERT INTO shared_logs (database_id, ts_ns, message) VALUES \
         ('common', 3, 'globex common'), ('globex-db', 4, 'globex only')",
        200,
    );
    let (status, body) = query(
        &primary_http,
        &acme,
        "INSERT INTO shared_logs (organization_id, database_id, ts_ns, message) \
         VALUES ('globex', 'common', 5, 'misattributed')",
    );
    assert!((400..500).contains(&status), "{status}: {body}");
    assert_isolated(&primary_http, &acme, &globex);

    primary.flush().expect("flush primary");
    let applier = LogicalChangeApplier::new(checkpoint_lsn);
    for (_, data) in LogicalWalSpool::open(&primary_path)
        .unwrap()
        .read_since(checkpoint_lsn, 16)
        .unwrap()
    {
        let record = ChangeRecord::decode(&data).unwrap();
        applier
            .apply(replica.db().as_ref(), &record, ApplyMode::Replica)
            .unwrap();
    }
    assert!(applier.last_applied_lsn() > checkpoint_lsn);
    assert!(
        replica
            .db()
            .collection_contract("shared_logs")
            .unwrap()
            .append_only
    );
    let replica_http = RedDBServer::new(replica.clone()).with_auth(Arc::clone(&auth));
    assert_isolated(&replica_http, &acme, &globex);
    if !schema_in_backup {
        let restored_path = dir.path().join("restored-replica.rdb");
        // A separate checkpoint copy lets a fresh runtime read the catalog
        // without contending with HTTP workers still holding the original file.
        replica.flush().expect("checkpoint replica");
        std::fs::copy(&replica_path, &restored_path).expect("copy replica checkpoint");
        let restored = RedDBRuntime::with_options(replica_options(&restored_path))
            .expect("open replica checkpoint");
        assert_isolated(&RedDBServer::new(restored).with_auth(auth), &acme, &globex);
    }
}

fn assert_isolated(server: &RedDBServer, acme: &str, globex: &str) {
    for (token, common, own, other_db) in [
        (acme, "acme common", "acme only", "globex-db"),
        (globex, "globex common", "globex only", "acme-db"),
    ] {
        for (sql, expected) in [
            (
                "SELECT message FROM shared_logs ORDER BY ts_ns".into(),
                vec![common, own],
            ),
            (
                "SELECT message FROM shared_logs WHERE database_id = 'common'".into(),
                vec![common],
            ),
            (
                format!("SELECT message FROM shared_logs WHERE database_id = '{other_db}'"),
                vec![],
            ),
        ] {
            let body = assert_query_status(server, token, &sql, 200);
            let messages: Vec<_> = body["result"]["records"]
                .as_array()
                .unwrap()
                .iter()
                .map(|row| row["values"]["message"].as_str().unwrap())
                .collect();
            assert_eq!(messages, expected, "{sql}");
        }
    }
}

fn assert_query_status(server: &RedDBServer, token: &str, sql: &str, expected: u16) -> Value {
    let (status, body) = query(server, token, sql);
    assert_eq!(status, expected, "{sql}: {body}");
    body
}

fn query(server: &RedDBServer, token: &str, sql: &str) -> (u16, Value) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::scope(|scope| {
        let edge = scope.spawn(|| server.serve_one_on(listener));
        let mut response = ureq::post(format!("http://{addr}/query"))
            .config()
            .http_status_as_error(false)
            .build()
            .header("content-type", "application/json")
            .header("authorization", format!("Bearer {token}"))
            .header("connection", "close")
            .send(json!({"query": sql}).to_string())
            .unwrap();
        let status = response.status().as_u16();
        let body = response.body_mut().read_to_string().unwrap();
        edge.join().unwrap().unwrap();
        (status, serde_json::from_str(&body).expect("JSON response"))
    })
}
