use std::collections::BTreeSet;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};

use reddb_types::Value;

use crate::api::{DurabilityMode, RedDBError};
use crate::auth::{AuthConfig, AuthStore, Role};
use crate::operational_bootstrap::{
    resolve_operational_bootstrap, OperationalBootstrapInput, OperationalTopology,
};
use crate::runtime::config_watcher::{
    apply_hot_reload, HOT_RELOAD_WHITELIST, STORED_FOR_NEXT_START,
};
use crate::runtime::disk_space_monitor::CRITICAL_PCT_KEY;
use crate::runtime::mvcc::{with_snapshot_bundle, SnapshotBundle};
use crate::runtime::resource_limits::ResourceLimits;
use crate::runtime::{ConnectionPoolConfig, RedDBRuntime};
use crate::server::RedDBServer;
use crate::storage::query::planner::partition_pruning::{
    prune_hash, prune_value_shard_key_bytes, HashChild, PruneKind, PruneOp, PrunePartitioning,
    PrunePredicate, PruneValue,
};
use crate::storage::unified::store::{RangeCursor, StoreWalCaptureGuard, OP_DEDUP_COLLECTION};
use crate::storage::{EntityData, EntityId, EntityKind, RowData, UnifiedEntity, UnifiedStore};
use crate::RedDBOptions;

fn capture_log(filter: &str, run: impl FnOnce()) -> String {
    #[derive(Clone, Default)]
    struct Log(Arc<Mutex<Vec<u8>>>);
    impl std::io::Write for Log {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().expect("").write(bytes)
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let log = Log::default();
    let sink = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_ansi(false)
        .with_writer(move || sink.clone())
        .finish();
    let _keep_multiple_dispatches =
        tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    tracing::subscriber::with_default(subscriber, run);
    let bytes = log.0.lock().expect("").clone();
    String::from_utf8(bytes).expect("")
}

#[test]
fn grpc_status_logs_hidden_details_only_on_its_own_target() {
    let show = |err: RedDBError| {
        let status = crate::grpc::control_support::to_status(err);
        assert_eq!(status.code(), tonic::Code::Internal);
        status.message().to_string()
    };
    let respond = || {
        assert_eq!(
            show(RedDBError::Internal("broken at /srv/db.wal".into())),
            "internal error; see the server log"
        );
        assert_eq!(
            show(RedDBError::Io(std::io::Error::other("bad disk"))),
            "io error: Other"
        );
        let query = RedDBError::Query("unknown column `x`".into());
        let expected = query.to_string();
        assert_eq!(show(query), expected);
    };
    for filter in [
        "off,reddb::grpc=error",
        "off,reddb::grpc=error,reddb::wire=error",
    ] {
        let text = capture_log(filter, respond);
        assert_eq!(text.lines().count(), 2);
        assert!(text.contains("broken at /srv/db.wal"));
        assert!(text.contains("bad disk"));
    }
    let other_only = capture_log("off,reddb::wire=error", respond);
    assert!(other_only.is_empty());
}

#[test]
fn b118e_router_role_survives_cli_schema_defaults() {
    use crate::cli::{
        commands,
        schema::SchemaParser,
        token,
        types::{without_role_default, FlagValue},
    };
    for flag in [Some("--role"), Some("--node-role"), None] {
        let mut args = vec!["server".to_string()];
        if let Some(flag) = flag {
            args.extend([flag.to_string(), "router".to_string()]);
        }
        let parser = SchemaParser::new(without_role_default(commands::flags_for_command(Some(
            "server",
        ))));
        let result = parser.parse(&token::tokenize(&args));
        assert!(result.errors.is_empty());
        let plan = resolve_operational_bootstrap(OperationalBootstrapInput {
            role_flag: result.flags.get("role").map(FlagValue::as_str_value),
            node_role: result
                .flags
                .get("node-role")
                .map(FlagValue::as_str_value)
                .or_else(|| flag.is_none().then(|| "router".into())),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(plan.topology, OperationalTopology::Cluster);
        assert_eq!(plan.process_role, "router");
    }
}

#[test]
fn every_listed_setting_has_a_reader() {
    let runtime = RedDBRuntime::mem();
    let folder = tempfile::tempdir().expect("");
    let file = folder.path().join("config.json");
    std::fs::write(
        &file,
        r#"{
            "disk_space": {"critical_pct": 42},
            "logging": {
                "level": "debug", "format": "json", "keep_days": 3,
                "dir": "/logs", "file_prefix": "other.log"
            },
            "slow_query": {"threshold_ms": 5, "sample_pct": 50}
        }"#,
    )
    .expect("");
    let mut restart = apply_hot_reload(&file, &runtime.db().store());
    let logging = crate::service_cli::merge_telemetry_with_config(
        crate::telemetry::TelemetryConfig::default(),
        &runtime,
    );
    for name in HOT_RELOAD_WHITELIST.iter().chain(STORED_FOR_NEXT_START) {
        let new_value_is_read = match *name {
            CRITICAL_PCT_KEY => runtime.config_u64(CRITICAL_PCT_KEY, 90) == 42,
            "logging.level" => logging.level_filter == "debug",
            "logging.format" => logging.format == crate::telemetry::LogFormat::Json,
            "logging.keep_days" => logging.rotation_keep_days == 3,
            "logging.dir" => logging.log_dir.as_deref() == Some(std::path::Path::new("/logs")),
            "logging.file_prefix" => logging.file_prefix == "other.log",
            other => panic!("{other}"),
        };
        assert!(new_value_is_read);
    }
    let mut expected = STORED_FOR_NEXT_START.to_vec();
    expected.sort_unstable();
    restart.sort_unstable();
    assert_eq!(restart, expected);
}

#[test]
fn b128_http_collection_reads_mask_fields_and_honor_unmask() {
    fn request(server: &RedDBServer, token: &str, path: &str) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").expect("");
        let address = listener.local_addr().expect("");
        let server = server.clone();
        let task = std::thread::spawn(move || server.serve_one_on(listener));
        let mut client = TcpStream::connect(address).expect("");
        let wire = format!(
            "GET {path} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {token}\r\nConnection: close\r\n\r\n"
        );
        client.write_all(wire.as_bytes()).expect("");
        let mut response = String::new();
        client.read_to_string(&mut response).expect("");
        task.join().expect("").expect("");
        assert!(response.starts_with("HTTP/1.1 200"));
        response.split_once("\r\n\r\n").expect("").1.to_string()
    }
    std::thread::Builder::new()
        .stack_size(16 * 1024 * 1024)
        .spawn(|| {
            let runtime = RedDBRuntime::mem();
            runtime.exec(
                "CREATE TABLE b128_masked (id INTEGER PRIMARY KEY, secret TEXT MASKED WITH DEFAULT)",
            );
            runtime.exec(
                "INSERT INTO b128_masked (id, secret) VALUES (1, 'b128_secret_canary')",
            );
            let id = runtime
                .scan_collection("b128_masked", None, 1)
                .expect("")
                .items[0]
                .id
                .raw();
            let auth = Arc::new(AuthStore::new(AuthConfig::strict()));
            let tokens: Vec<String> = [
                ("b128_reader", Role::Read),
                ("b128_writer", Role::Write),
                ("b128_admin", Role::Admin),
            ]
            .into_iter()
            .map(|(name, role)| {
                auth.create_user(name, "pw", role).expect("");
                auth.create_api_key(name, "b128", role).expect("").key
            })
            .collect();
            let server = RedDBServer::new(runtime.clone()).with_auth(auth);
            let paths = [
                "/collections/b128_masked/scan".to_string(),
                format!("/collections/b128_masked/entities/{id}"),
            ];
            for path in &paths {
                for token in &tokens[..2] {
                    let body = request(&server, token, path);
                    assert!(!body.contains("b128_secret_canary"));
                    assert!(body.contains("****"));
                }
                let admin = request(&server, &tokens[2], path);
                assert!(admin.contains("b128_secret_canary"));
            }
            let admin_scope = SnapshotBundle {
                auth: Some(("b128_admin".to_string(), Role::Admin)),
                auth_principal: Some(crate::auth::UserId::platform("b128_admin")),
                ..Default::default()
            };
            with_snapshot_bundle(&admin_scope, || {
                runtime.exec("GRANT UNMASK ON TABLE b128_masked TO b128_reader");
            });
            for path in &paths {
                let body = request(&server, &tokens[0], path);
                assert!(body.contains("b128_secret_canary"));
            }
            with_snapshot_bundle(&admin_scope, || {
                runtime.exec("REVOKE UNMASK ON TABLE b128_masked FROM b128_reader");
            });
            for path in &paths {
                let body = request(&server, &tokens[0], path);
                assert!(!body.contains("b128_secret_canary"));
            }
        })
        .expect("")
        .join()
        .expect("");
}

#[test]
fn metrics_show_the_disk_and_what_uses_it() {
    let folder = tempfile::tempdir().expect("");
    let path = folder.path().join("data.rdb");
    let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("");
    for sql in [
        "CREATE TABLE t (id INTEGER)",
        "INSERT INTO t (id) VALUES (1)",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    let export = reddb_file::layout::physical_export_data_path(&path, "monday");
    std::fs::write(export, [0; 1000]).expect("");
    std::fs::write(folder.path().join("other.export.monday.rdb"), [0; 9]).expect("");
    std::fs::write(reddb_file::layout::logical_wal_path(&path), [0; 300]).expect("");
    let segments = reddb_file::layout::primary_replica_root(&path).join("wal");
    std::fs::create_dir_all(&segments).expect("");
    std::fs::write(segments.join("1"), [0; 40]).expect("");
    let metrics = RedDBServer::new(runtime).handle_metrics();
    let metrics = String::from_utf8(metrics.body.to_vec()).expect("");
    let value = |name: &str| {
        metrics
            .lines()
            .find_map(|line| line.strip_prefix(name)?.strip_prefix(' '))
            .unwrap_or_else(|| panic!("{name} {metrics}"))
            .parse::<u64>()
            .expect("")
    };
    assert_eq!(value("reddb_disk_used_bytes{kind=\"exports\"}"), 1000);
    assert_eq!(
        value("reddb_disk_used_bytes{kind=\"replication_log\"}"),
        340
    );
    assert!(value("reddb_disk_used_bytes{kind=\"wal\"}") > 0);
    assert_eq!(
        value("reddb_disk_used_bytes{kind=\"data\"}"),
        value("reddb_db_size_bytes")
    );
    assert!(value("reddb_volume_available_bytes") <= value("reddb_volume_total_bytes"));
}

#[test]
fn a_database_above_its_size_limit_answers_507() {
    let folder = tempfile::tempdir().expect("");
    let runtime = RedDBRuntime::with_pool_and_limits(
        RedDBOptions::persistent(folder.path().join("data.rdb")),
        ConnectionPoolConfig::default(),
        ResourceLimits {
            max_db_size_bytes: Some(1),
            ..Default::default()
        },
    )
    .expect("");
    runtime.exec("CREATE TABLE t (id INTEGER)");
    runtime.checkpoint().expect("");
    let answer = RedDBServer::new(runtime)
        .handle_query(br#"{"query":"INSERT INTO t (id) VALUES (1)"}"#.to_vec());
    let text = String::from_utf8_lossy(&answer.body);
    assert_eq!(answer.status, 507);
    assert!(text.contains("max_db_size_bytes"));
}

#[test]
fn an_insert_above_the_batch_limit_answers_413() {
    let runtime = RedDBRuntime::with_pool_and_limits(
        RedDBOptions::in_memory(),
        ConnectionPoolConfig::default(),
        ResourceLimits {
            max_batch_size: Some(2),
            ..Default::default()
        },
    )
    .expect("");
    runtime.exec("CREATE TABLE t (id INTEGER)");
    let server = RedDBServer::new(runtime);
    let insert = |rows: &str| {
        let query = format!(r#"{{"query":"INSERT INTO t (id) VALUES {rows}"}}"#);
        server.handle_query(query.into_bytes())
    };
    assert_eq!(insert("(1), (2)").status, 200);
    let answer = insert("(3), (4), (5)");
    let text = String::from_utf8_lossy(&answer.body);
    assert_eq!(answer.status, 413);
    assert!(text.contains("max_batch_size"));
}

#[test]
fn b113_prometheus_metrics_exposes_hypertable_zone_blocks_and_projection_cache() {
    const TS_BASE: u64 = 1_700_000_000_000_000_000;
    const SEC_NS: u64 = 1_000_000_000;
    let dir = tempfile::tempdir().unwrap();
    let mut opts = RedDBOptions::persistent(dir.path().join("b113_ht_metrics.rdb"))
        .with_memory_budget(64 * 1024 * 1024);
    opts.bounded_disk_residency = true;
    let rt = RedDBRuntime::with_options(opts).unwrap();
    rt.exec("SET CONFIG runtime.result_cache.enabled = false");
    let s = |k: &str| -> u64 {
        let name = format!("reddb_hypertable_{k}_total");
        let resp = RedDBServer::new(rt.clone()).handle_metrics();
        assert_eq!(resp.status, 200);
        let body = String::from_utf8(resp.body.to_vec()).unwrap();
        assert!(
            body.contains(&format!("# HELP {name} "))
                && body.contains(&format!("# TYPE {name} counter"))
        );
        let line = body
            .lines()
            .find_map(|l| l.strip_prefix(&name)?.strip_prefix(' '));
        line.unwrap_or_else(|| panic!("{name} {body}"))
            .trim()
            .parse()
            .unwrap()
    };
    rt.exec("CREATE HYPERTABLE b113_ht TIME_COLUMN ts CHUNK_INTERVAL '1h'");
    let (base, step) = (TS_BASE as i64, SEC_NS as i64);
    for start in (0..2_048usize).step_by(256) {
        let vals = (start..(start + 256).min(2_048))
            .map(|i| {
                let (ts, d, v) = (base + (i as i64) * step, i % 16, (i % 100) + 1);
                format!("({ts},{d},{v})")
            })
            .collect::<Vec<_>>()
            .join(",");
        rt.exec(&format!(
            "INSERT INTO b113_ht (ts,device_id,metric_val) VALUES {vals}"
        ));
    }
    rt.checkpoint().unwrap();
    let count_of = |q: &str| match rt.rows(q)[0].get("n") {
        Some(Value::Integer(n)) => *n,
        other => panic!("{q} {other:?}"),
    };
    let (lo, hi) = (base + 1_024 * step, base + 1_150 * step);
    let q = format!(
        "SELECT COUNT(*) AS n, SUM(metric_val) AS s FROM b113_ht WHERE ts >= {lo} AND ts <= {hi}"
    );
    let (b_reb, b_hits) = (s("projection_rebuilds"), s("projection_hits"));
    let (b_tot, b_cand) = (s("zone_blocks"), s("zone_blocks_candidate"));
    assert_eq!(count_of(&q), 127);
    assert!(s("projection_rebuilds") > b_reb);
    assert_eq!(count_of(&q), 127);
    let (dt, dc) = (
        s("zone_blocks") - b_tot,
        s("zone_blocks_candidate") - b_cand,
    );
    assert!(s("projection_hits") > b_hits);
    assert!(dt >= 8 && dc > 0 && dc < dt);
}

#[test]
fn b118a_cluster_hash_slot_parity() {
    assert_eq!(
        reddb_wire::routing::HASH_SLOT_COUNT,
        crate::cluster::slot::PRODUCTION_HASH_SLOT_COUNT
    );
    for &(key, expected_slot) in reddb_wire::routing::HASH_SLOT_GOLDEN_VECTORS {
        assert_eq!(
            reddb_wire::routing::hash_shard_key_to_slot(key),
            expected_slot
        );
        assert_eq!(
            crate::cluster::slot::hash_shard_key_to_slot(key).value(),
            expected_slot
        );
        assert_eq!(
            reddb_wire::routing::hash_shard_key_to_range_key(key),
            crate::cluster::slot::hash_shard_key_to_range_key(key)
        );
    }
    for i in 0..1_000u32 {
        let key = format!("tenant:{}:order:{i}", i % 17);
        assert_eq!(
            reddb_wire::routing::hash_shard_key_to_slot(key.as_bytes()),
            crate::cluster::slot::hash_shard_key_to_slot(key.as_bytes()).value()
        );
    }
}

#[test]
fn hash_pruning_matches_partition_catalog_prune_for_query() {
    use crate::cluster::partitioning::{
        uniform_slot_bindings, CompositeKeyPrefix, CompositePartitionScheme, LogicalPartitionId,
        PartitionCatalog, PartitionLevel, PartitionPredicates,
    };
    use crate::cluster::placement_policy::{
        resolve_effective_policy, DurabilityFloor, PlacementPolicyLayer,
    };
    let spec_hash = PrunePartitioning {
        kind: PruneKind::Hash,
        column: "user_id".to_string(),
    };
    let bucket_count: u16 = 8;
    let scheme = CompositePartitionScheme::new(vec![PartitionLevel::Hash {
        column: "user_id".to_owned(),
        bucket_count,
    }])
    .expect("");
    let mut catalog = PartitionCatalog::new(scheme);
    let policy = resolve_effective_policy(
        &PlacementPolicyLayer {
            owner_regions: Some(BTreeSet::from(["us-east-1".to_owned()])),
            replica_regions: Some(BTreeSet::from(["us-east-1".to_owned()])),
            min_durability: Some(DurabilityFloor::RegionalQuorum),
            min_replicas: Some(3),
            ..PlacementPolicyLayer::default()
        },
        None,
        None,
    )
    .expect("");
    let start_range_id = 100u64;
    let owners = vec!["n1".to_owned(), "n2".to_owned()];
    let bindings = uniform_slot_bindings(bucket_count, start_range_id, &owners, 1).expect("");
    catalog
        .register_partition(
            LogicalPartitionId::new("all").expect(""),
            CompositeKeyPrefix {
                list_group: None,
                window_start_ns: None,
                window_end_ns: None,
                hash_slot: None,
            },
            policy,
            bindings,
        )
        .expect("");
    let children: Vec<HashChild> = (0..u32::from(bucket_count))
        .map(|remainder| HashChild {
            name: format!("h{remainder}"),
            modulus: u32::from(bucket_count),
            remainder,
        })
        .collect();
    let cases = [
        PruneValue::Int(-7),
        PruneValue::Int(0),
        PruneValue::Int(42),
        PruneValue::Int(1001),
        PruneValue::Float(0.0),
        PruneValue::Float(-0.0),
        PruneValue::Float(1.5),
        PruneValue::Text(String::new()),
        PruneValue::Text("a".to_owned()),
        PruneValue::Text("tenant-1".to_owned()),
        PruneValue::Text("tenant-2".to_owned()),
        PruneValue::Text("user:42".to_owned()),
        PruneValue::Text("orders:1001".to_owned()),
        PruneValue::Text("café".to_owned()),
        PruneValue::Bool(true),
        PruneValue::Bool(false),
    ];
    for value in cases {
        let pred = PrunePredicate::Compare {
            column: "user_id".into(),
            op: PruneOp::Eq,
            value: value.clone(),
        };
        let kept = prune_hash(&spec_hash, &children, &pred);
        assert_eq!(kept.len(), 1);
        let key_bytes = prune_value_shard_key_bytes(&value).expect("");
        let plan = catalog
            .prune_for_query(&PartitionPredicates {
                hash_eq: Some(key_bytes),
                ..PartitionPredicates::default()
            })
            .expect("");
        assert_eq!(plan.targets.len(), 1);
        let expected_bucket = plan.targets[0].range_id - start_range_id;
        assert_eq!(kept, vec![format!("h{expected_bucket}")]);
    }
    let zero_int = prune_hash(
        &spec_hash,
        &children,
        &PrunePredicate::Compare {
            column: "user_id".into(),
            op: PruneOp::Eq,
            value: PruneValue::Int(0),
        },
    );
    let neg_zero_float = prune_hash(
        &spec_hash,
        &children,
        &PrunePredicate::Compare {
            column: "user_id".into(),
            op: PruneOp::Eq,
            value: PruneValue::Float(-0.0),
        },
    );
    assert_eq!(zero_int, neg_zero_float);
}

#[test]
fn op_dedup_collection_never_inherits_async_window() {
    use crate::cluster::op_dedup::{
        compute_request_fingerprint, OpDedupRecord, OpOutcomeSummary, OperationId,
    };
    use crate::cluster::op_dedup_store::OpDedupStoreExt;
    let run_captured = |s: &UnifiedStore, owner: Option<&str>, f: &dyn Fn()| {
        let pending = {
            let _pub = s.vault_publication_lock.lock();
            let cap = StoreWalCaptureGuard::begin(None);
            f();
            let acts = cap.finish();
            match owner {
                Some(col) => s
                    .enqueue_deferred_store_wal_actions_for_collection(acts, col)
                    .unwrap(),
                None => s.enqueue_deferred_store_wal_actions(acts).unwrap(),
            }
        };
        if let Some((mut p, fb)) = pending {
            s.complete_grouped_actions(&mut p, &fb).unwrap();
        }
    };
    let dir = tempfile::tempdir().unwrap();
    let rt = RedDBRuntime::with_options(
        RedDBOptions::persistent(dir.path().join("op_dedup_sync_guard.rdb"))
            .with_durability_mode(DurabilityMode::WalDurableGrouped),
    )
    .unwrap();
    rt.execute_query(
        "CREATE TABLE fast_tbl (id INT PRIMARY KEY, body TEXT) WITH (durability = 'async_window(1000)')",
    )
    .unwrap();
    let s = rt.db().store();
    s.set_collection_async_window_ms(OP_DEDUP_COLLECTION, Some(500));
    assert_eq!(s.collection_async_window_ms(OP_DEDUP_COLLECTION), None);
    let before = s.wal_fsync_count();
    for seq in 1u64..=3 {
        let e = UnifiedEntity::new(
            EntityId::new(30_000 + seq),
            EntityKind::TableRow {
                table: Arc::from("fast_tbl"),
                row_id: seq,
            },
            EntityData::Row(RowData::with_names(
                vec![Value::Integer(seq as i64), Value::text(format!("op-{seq}"))],
                vec!["id".into(), "body".into()],
            )),
        );
        let rec = OpDedupRecord {
            operation_id: OperationId::new(format!("op-{seq}"), 1_000 + seq).unwrap(),
            request_fingerprint_blake3: compute_request_fingerprint("fast_tbl", 1, b"payload"),
            outcome: OpOutcomeSummary {
                applied_lsn: seq,
                ownership_epoch: 1,
                affected_rows: 1,
                result_digest_blake3: [seq as u8; 32],
            },
        };
        let cursor = Some(RangeCursor {
            epoch: 1,
            term: 1,
            lsn: seq,
            tail: None,
        });
        run_captured(&s, (seq != 1).then_some("fast_tbl"), &|| {
            s.insert("fast_tbl", e.clone()).unwrap();
            s.stage_op_dedup_record("fast_tbl", 1, &rec).unwrap();
            s.stage_range_cursor("fast_tbl", 1, cursor.clone()).unwrap();
        });
    }
    assert!(s.wal_fsync_count().saturating_sub(before) >= 3);
}
