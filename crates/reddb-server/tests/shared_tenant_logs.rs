use std::net::TcpListener;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;

use reddb_server::auth::{AuthConfig, AuthStore, Role};
use reddb_server::replication::cdc::ChangeRecord;
use reddb_server::replication::logical::{ApplyMode, LogicalChangeApplier};
use reddb_server::replication::primary::LogicalWalSpool;
use reddb_server::server::RedDBServer;
use reddb_server::storage::engine::BTree;
use reddb_server::{RedDBOptions, RedDBRuntime, ReplicationConfig, StorageDeployPreset};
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

#[test]
fn sealed_logs_preserve_full_text_tenant_filters_and_replica_replay() {
    const WRITER_PATH: &str = "REDDB_PACKED_LOGS_TEST_WRITER_PATH";
    let primary_options = |path: &Path| {
        RedDBOptions::persistent(path)
            .with_auto_checkpoint(0)
            .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
            .expect("paged primary")
            .with_replication(ReplicationConfig::primary())
    };
    let (auth, [acme, globex]) = log_auth();
    if let Some(path) = std::env::var_os(WRITER_PATH) {
        let primary =
            RedDBRuntime::with_options(primary_options(Path::new(&path))).expect("open writer");
        primary
            .execute_query(SCHEMA.trim_end().trim_end_matches(';'))
            .expect("shared log schema");
        let server = RedDBServer::new(primary.clone()).with_auth(auth);
        write_log_events(&server, &acme, "acme", &[1, 2, 3]);
        write_log_events(&server, &globex, "globex", &[1, 2, 3]);
        assert_packed_log_queries(&server, &acme, "acme", &[1, 2, 3]);
        assert_packed_log_queries(&server, &globex, "globex", &[1, 2, 3]);

        primary.execute_query(
            "CREATE HYPERTABLE machine_events TIME_COLUMN happened_at CHUNK_INTERVAL '1h' NO COLUMNAR"
        ).expect("generic hypertable");
        let events: Vec<_> = [0_u64, 3_600_000_000_000]
            .into_iter()
            .flat_map(|hour| (1..=3).map(move |n| (hour + n, log_text("machine", n))))
            .collect();
        let values = events
            .iter()
            .map(|(ts, text)| format!("({ts}, '{}')", text.replace('\'', "''")))
            .collect::<Vec<_>>()
            .join(", ");
        primary
            .execute_query(&format!(
                "INSERT INTO machine_events (happened_at, details) VALUES {values}"
            ))
            .expect("insert unstructured hypertable rows");
        // The explicit rewrite also runs a normal checkpoint for shared_logs.
        primary
            .compact_append_only_history("machine_events")
            .expect("compact hypertable");
        assert_packed_blocks(&primary, "machine_events", 6, 2);
        assert_packed_blocks(&primary, "shared_logs", 6, 2);
        return;
    }

    let dir = tempfile::tempdir().expect("temporary log database");
    let primary_path = dir.path().join("primary.rdb");
    let replica_path = dir.path().join("replica.rdb");
    let writer = Command::new(std::env::current_exe().expect("test executable"))
        .args([
            "--exact",
            "sealed_logs_preserve_full_text_tenant_filters_and_replica_replay",
        ])
        .env(WRITER_PATH, &primary_path)
        .status()
        .expect("run shared log writer");
    assert!(writer.success(), "shared log writer failed: {writer}");

    let primary =
        RedDBRuntime::with_options(primary_options(&primary_path)).expect("reopen primary");
    assert_packed_blocks(&primary, "shared_logs", 6, 2);
    assert_packed_blocks(&primary, "machine_events", 6, 2);
    let result = primary.execute_query(
        "SELECT details FROM machine_events WHERE happened_at >= 3600000000000 ORDER BY happened_at"
    ).expect("query reopened hypertable");
    let details: Vec<_> = result
        .result
        .records
        .iter()
        .map(|row| {
            row.get("details")
                .and_then(reddb_types::Value::as_text)
                .expect("full event text")
        })
        .collect();
    assert_eq!(
        details,
        (1..=3).map(|n| log_text("machine", n)).collect::<Vec<_>>()
    );

    let server = RedDBServer::new(primary.clone()).with_auth(Arc::clone(&auth));
    assert_packed_log_queries(&server, &acme, "acme", &[1, 2, 3]);
    assert_packed_log_queries(&server, &globex, "globex", &[1, 2, 3]);
    let manifest = primary
        .create_primary_replica_basebackup(64 * 1024)
        .expect("write base backup")
        .expect("primary manifest");
    let plan = primary
        .primary_replica_file_plan()
        .expect("primary file plan");
    let lsn = primary
        .materialize_primary_replica_basebackup_snapshot(
            &manifest,
            plan.basebackup_dir(),
            &replica_path,
        )
        .expect("restore replica");
    let replica = RedDBRuntime::with_options(
        RedDBOptions::persistent(&replica_path)
            .with_replication(ReplicationConfig::replica("http://127.0.0.1:55055")),
    )
    .expect("open replica");
    let replica_http = RedDBServer::new(replica.clone()).with_auth(auth);
    assert_packed_log_queries(&replica_http, &acme, "acme", &[1, 2, 3]);
    assert_packed_log_queries(&replica_http, &globex, "globex", &[1, 2, 3]);

    write_log_events(&server, &acme, "acme", &[4]);
    // The background worker writes this file after the write has answered.
    let sent = primary.primary_replication().expect("primary");
    sent.sync_durable_projections().expect("write the file");
    let spool = LogicalWalSpool::open(&primary_path).expect("primary WAL");
    let records = spool.read_since(lsn, 8).expect("read post-backup writes");
    assert!(!records.is_empty());
    let applier = LogicalChangeApplier::new(lsn);
    for (_, record) in records {
        let record = ChangeRecord::decode(&record).expect("logical record");
        applier
            .apply(&replica.db(), &record, ApplyMode::Replica)
            .expect("replay log event");
    }
    assert_packed_log_queries(&replica_http, &acme, "acme", &[1, 2, 3, 4]);
    assert_packed_log_queries(&replica_http, &globex, "globex", &[1, 2, 3]);
}

fn log_text(tenant: &str, index: u64) -> String {
    format!(
        "{tenant} evento {index}\n{}",
        "Repetição do payload do serviço d'água. ".repeat(24)
    )
}

fn write_log_events(server: &RedDBServer, token: &str, tenant: &str, timestamps: &[u64]) {
    let values = timestamps
        .iter()
        .map(|&ts| {
            let database = if ts == 2 { tenant } else { "common" };
            format!(
                "('{database}', {ts}, '{}')",
                log_text(tenant, ts).replace('\'', "''")
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    assert_query_status(
        server,
        token,
        &format!("INSERT INTO shared_logs (database_id, ts_ns, message) VALUES {values}"),
        200,
    );
}

fn assert_packed_log_queries(server: &RedDBServer, token: &str, tenant: &str, expected: &[u64]) {
    for (filter, timestamps) in [
        ("", expected.to_vec()),
        (
            "WHERE database_id = 'common' AND ts_ns >= 2",
            expected.iter().copied().filter(|&ts| ts >= 3).collect(),
        ),
    ] {
        let body = assert_query_status(
            server,
            token,
            &format!("SELECT message FROM shared_logs {filter} ORDER BY ts_ns"),
            200,
        );
        let found: Vec<_> = body["result"]["records"]
            .as_array()
            .expect("SQL records")
            .iter()
            .map(|row| row["values"]["message"].as_str().expect("full log text"))
            .collect();
        let expected: Vec<_> = timestamps
            .into_iter()
            .map(|ts| log_text(tenant, ts))
            .collect();
        assert_eq!(found, expected);
    }
}

fn assert_packed_blocks(runtime: &RedDBRuntime, collection: &str, rows: usize, blocks: usize) {
    use reddb_file::btree_value_layout::SEALED_SERIES_MAGIC;

    let store = runtime.db().store();
    let pager = store.pager().expect("pager");
    let catalog = pager.read_manifest_page().expect("paged catalog");
    let content = catalog.content();
    let header = reddb_file::decode_native_paged_metadata_header(content)
        .expect("decode paged catalog")
        .expect("native catalog header");
    let mut offset = reddb_file::METADATA_HEADER_BYTES;
    let root = (0..header.collection_count)
        .map(|_| {
            reddb_file::decode_native_paged_collection_root(content, &mut offset)
                .expect("decode collection root")
        })
        .find(|entry| entry.collection == collection)
        .expect("published collection tree")
        .root_page;
    let tree = BTree::with_root(pager.clone(), root);
    let mut cursor = tree.cursor_first().expect("read packed tree");
    let mut groups = std::collections::HashSet::new();
    let mut count = 0;
    while let Some((_, bytes)) = cursor.next().expect("physical record") {
        let frame = reddb_file::decode_native_entity_record_frame(&bytes)
            .expect("decode packed frame")
            .expect("framed record");
        assert!(
            frame.reference_names.starts_with(SEALED_SERIES_MAGIC),
            "expected a packed record in {collection}"
        );
        assert_eq!(frame.entity.len(), 1, "record value contains its selector");
        groups.insert(frame.reference_names.to_vec());
        count += 1;
    }
    assert_eq!(count, rows);
    assert_eq!(groups.len(), blocks);
    let leaf = pager.read_page(root).expect("physical leaf");
    let stored = leaf
        .as_bytes()
        .windows(SEALED_SERIES_MAGIC.len())
        .filter(|bytes| *bytes == SEALED_SERIES_MAGIC)
        .count();
    assert_eq!(stored, blocks, "selectors share physical blocks");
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

    let (auth, [acme, globex]) = log_auth();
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

fn log_auth() -> (Arc<AuthStore>, [String; 2]) {
    let auth = Arc::new(AuthStore::new(AuthConfig {
        enabled: true,
        require_auth: true,
        ..AuthConfig::default()
    }));
    let keys = ["acme", "globex"].map(|tenant| {
        auth.create_user_in_tenant(Some(tenant), "writer", "fixture-password", Role::Write)
            .expect("create tenant writer");
        auth.create_api_key_in_tenant(Some(tenant), "writer", "logs", Role::Write)
            .expect("create tenant token")
            .key
    });
    (auth, keys)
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
            .header(
                "authorization",
                reddb_wire::auth::bearer_authorization_value(token),
            )
            .header("connection", "close")
            .send(json!({"query": sql}).to_string())
            .unwrap();
        let status = response.status().as_u16();
        let body = response.body_mut().read_to_string().unwrap();
        edge.join().unwrap().unwrap();
        (status, serde_json::from_str(&body).expect("JSON response"))
    })
}
