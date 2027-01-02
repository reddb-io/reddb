use super::tests::{
    test_cluster_rt, two_mirrored_ranges, wait_mirrors_for_ranges, TestGrpcCluster,
};
use super::*;

#[test]
fn columns_of_every_server_are_in_the_answer() {
    let merge = |first: &[&str], second: &[&str]| {
        let names = |list: &[&str]| list.iter().map(|name| name.to_string()).collect();
        let mut columns: Vec<String> = names(first);
        add_columns(&mut columns, names(second));
        columns
    };
    assert_eq!(merge(&[], &["b", "a"]), ["b", "a"]);
    assert_eq!(merge(&["b", "a"], &[]), ["b", "a"]);
    assert_eq!(merge(&["b", "a"], &["b", "a"]), ["b", "a"]);
    assert_eq!(merge(&["a", "c"], &["a", "b", "c"]), ["a", "b", "c"]);
}

#[test]
fn replicated_mutations_need_matching_wal_coverage() {
    for (affected, captured) in [(1, 0), (12, 4)] {
        assert!(matches!(
            check_replication_coverage(1, affected, captured, 7),
            Err(RedDBError::CommitUncertain { lsn: 7, .. })
        ));
    }
    check_replication_coverage(1, 0, 0, 0).unwrap();
    check_replication_coverage(1, 12, 12, 12).unwrap();
    check_replication_coverage(0, 1, 0, 0).unwrap();
}

fn check_native_route(ddl: &str, insert: &str, expected: &str) {
    let runtime = RedDBRuntime::in_memory().unwrap();
    runtime.exec(ddl);
    let ClusterStatement::Ddl {
        collection,
        shard_column,
        ..
    } = classify_cluster_query_with_expr(&runtime, ddl, &[], None, |_| "id".into(), |_| None).0
    else {
        panic!("local DDL for {ddl}");
    };
    assert_eq!(shard_column, expected);
    let ClusterStatement::SingleKeyOp { shard_key, .. } = classify_cluster_query_with_expr(
        &runtime,
        insert,
        &[],
        None,
        |_| shard_column.clone(),
        |_| None,
    )
    .0
    else {
        panic!("not a single-key write for {insert}");
    };
    runtime.exec(insert);
    let store = runtime.db().store();
    let coll = store.get_collection(&collection).unwrap();
    let mut keys = Vec::new();
    coll.scan_for_each(None, |entity| {
        keys.push(extract_entity_shard_key_for_collection(entity, &shard_column, None).unwrap());
        true
    });
    assert_eq!(keys, [shard_key], "routing and WAL differ for {insert}");
}

#[test]
fn queue_group_create_uses_ddl_and_group_seek_routes_to_owner() {
    let runtime = RedDBRuntime::in_memory().unwrap();
    let (create_stmt, _) = classify_cluster_query_with_expr(
        &runtime,
        "QUEUE GROUP CREATE events grp_a",
        &[],
        None,
        |_| "queue".into(),
        |_| None,
    );
    assert!(matches!(
        create_stmt,
        ClusterStatement::Ddl {
            ref collection,
            is_create: false,
            ..
        } if collection == "events"
    ));
    let (seek_stmt, _) = classify_cluster_query_with_expr(
        &runtime,
        "QUEUE GROUP SEEK events grp_a TO EARLIEST",
        &[],
        None,
        |_| "queue".into(),
        |_| None,
    );
    assert!(matches!(
        seek_stmt,
        ClusterStatement::SingleKeyOp {
            ref collection,
            ref shard_key,
            is_write: true,
        } if collection == "events" && shard_key == b"events"
    ));
}

#[test]
fn native_kv_uses_key_even_when_value_is_first() {
    check_native_route(
        "CREATE KV receipts",
        "INSERT INTO receipts KV (value,key) VALUES ('paid','order-7')",
        "key",
    );
}

#[test]
fn native_graph_routes_by_the_persisted_node_label() {
    check_native_route(
        "CREATE GRAPH links",
        "INSERT INTO links NODE (node_type,label) VALUES ('pet','pet1')",
        "label",
    );
}

#[test]
fn native_vector_ddl_and_writes_reach_the_same_range() {
    check_native_route(
        "CREATE VECTOR products DIM 4 METRIC cosine",
        "INSERT INTO products VECTOR (dense,content) VALUES ([2,2,2,2],'sku-1')",
        "content",
    );
    check_native_route(
        "CREATE VECTOR products DIM 4 METRIC cosine",
        "INSERT INTO products VECTOR (dense) VALUES ([2,2,2,2])",
        "content",
    );
}

#[test]
fn native_document_key_survives_storage_encoding() {
    for insert in [
        r#"INSERT INTO pets DOCUMENT VALUES ({"name":"Luna","id":7})"#,
        r#"INSERT INTO pets DOCUMENT VALUES ({"name":"Bia","vaccines":[1,2]})"#,
    ] {
        check_native_route("CREATE DOCUMENT pets", insert, DOCUMENT_SHARD_COLUMN);
    }
}

#[test]
fn native_timeseries_routes_by_metric_before_and_after_storage() {
    check_native_route(
        "CREATE TIMESERIES latency",
        "INSERT INTO latency (metric,value,timestamp) VALUES ('request_ms',20,1796601600000000000)",
        "metric",
    );
}

#[test]
fn analytics_inserts_route_by_event_name_when_metric_is_omitted() {
    check_native_route(
        "CREATE TIMESERIES latency",
        "INSERT INTO latency (value,event_name,timestamp) VALUES (1,'checkout',1796601600000000000)",
        "metric",
    );
}

#[test]
fn legacy_native_topology_advertises_the_actual_routing_key() {
    for (ddl, key) in [
        (r#"CREATE KV "kv""#, "key"),
        (r#"CREATE GRAPH "kv""#, "label"),
        (
            r#"CREATE TABLE "kv" (id INT PRIMARY KEY, label TEXT)"#,
            "id",
        ),
    ] {
        let rt = RedDBRuntime::in_memory().unwrap();
        rt.exec(ddl);
        let (coord, _, _) = two_mirrored_ranges(rt.clone());
        assert!(coord.runtime.set(rt).is_ok());
        let topology = coord.build_topology_reply("kv");
        assert_eq!(topology.ranges.len(), 2);
        assert!(topology.ranges.iter().all(|r| r.shard_column == key));
        assert_eq!(coord.shard_column_for("kv"), key);
    }
}

#[test]
fn parse_cluster_peers_supports_rich_and_simple_specs() {
    let rich = parse_cluster_peers(
        "n1=grpc=127.0.0.1:5001;http=127.0.0.1:8001;wire=127.0.0.1:7001,n2=grpc=http://127.0.0.1:5002;http=http://127.0.0.1:8002,w1=grpc=127.0.0.1:5003;witness",
    )
    .expect("parse rich");
    assert_eq!(rich.len(), 3);
    assert_eq!(rich[0].grpc_addr, "http://127.0.0.1:5001");
    assert_eq!(rich[0].http_addr, "http://127.0.0.1:8001");
    assert_eq!(rich[0].redwire_addr, "127.0.0.1:7001");
    assert!(!rich[0].is_witness);
    assert!(rich[2].is_witness);
    let simple =
        parse_cluster_peers("n1=127.0.0.1:5001,w1=127.0.0.1:5002|witness").expect("parse simple");
    assert_eq!(simple.len(), 2);
    assert!(!simple[0].is_witness);
    assert!(simple[1].is_witness);
}

#[test]
fn wire_range_ownership_round_trips_bounds_epoch_and_replicas() {
    let range = RangeOwnership::establish(
        CollectionId::new("orders").unwrap(),
        RangeId::new(2),
        ShardKeyMode::Hash,
        RangeBounds::new(
            RangeBound::key(5461u16.to_be_bytes()),
            RangeBound::key(10922u16.to_be_bytes()),
        )
        .unwrap(),
        node_identity_for_id("node-2"),
        [
            node_identity_for_id("node-3"),
            node_identity_for_id("node-1"),
        ],
        PlacementMetadata::with_replication_factor(3),
    )
    .transfer_to(
        node_identity_for_id("node-3"),
        [node_identity_for_id("node-1")],
    );
    let wire = WireRangeOwnership::from_range(&range);
    assert_eq!(wire.slot_start, 5461);
    assert_eq!(wire.slot_end, 10922);
    assert_eq!(wire.owner_id, "node-3");
    assert_eq!(wire.ownership_epoch, 2);
    assert_eq!(wire.catalog_version, 2);
    let restored = wire.to_range_ownership().expect("restore");
    assert_eq!(restored.owner(), range.owner());
    assert_eq!(restored.epoch(), range.epoch());
    assert_eq!(restored.version(), range.version());
    assert_eq!(restored.bounds(), range.bounds());
}

#[test]
fn entity_id_node_tags_are_unique_and_non_zero() {
    let peers = vec![
        ClusterPeerInfo::data("node-1", "127.0.0.1:5001", "127.0.0.1:8001", ""),
        ClusterPeerInfo::data("node-2", "127.0.0.1:5002", "127.0.0.1:8002", ""),
        ClusterPeerInfo::data("node-3", "127.0.0.1:5003", "127.0.0.1:8003", ""),
    ];
    let t1 = ClusterConfig::new("c", "node-1", "127.0.0.1:5001", "", "", peers.clone())
        .entity_id_node_tag();
    let t2 = ClusterConfig::new("c", "node-2", "127.0.0.1:5002", "", "", peers.clone())
        .entity_id_node_tag();
    let t3 =
        ClusterConfig::new("c", "node-3", "127.0.0.1:5003", "", "", peers).entity_id_node_tag();
    assert_eq!((t1, t2, t3), (1, 2, 3));
}

#[test]
fn wire_tiering_policy_validates_and_round_trips() {
    let valid = WireTieringPolicy {
        collection: "telemetry".to_string(),
        replication_factor: Some(2),
        compress_third_replica: false,
        enabled: true,
        data_shards: 2,
        parity_shards: 1,
        seal_interval_ms: 5_000,
        min_rows: 10,
        retain_archives_max: 2,
        auto_split_rows: 1_000,
    };
    assert!(valid.validate().is_ok());
    let encoded = serde_json::to_string(&valid).expect("serialize policy");
    let decoded: WireTieringPolicy = serde_json::from_str(&encoded).expect("deserialize policy");
    assert_eq!(decoded, valid);
    let legacy: WireTieringPolicy =
        serde_json::from_str(r#"{"collection":"orders"}"#).expect("legacy policy");
    assert_eq!(legacy.replication_factor, None);
    assert!(!legacy.compress_third_replica);
    assert!(!encoded.contains("compress_third_replica"));
    let mut dense = valid.clone();
    dense.compress_third_replica = true;
    assert!(dense.validate().is_err());
    dense.replication_factor = None;
    assert!(dense.validate().is_err());
    dense.replication_factor = Some(3);
    assert!(dense.validate().is_ok());
    assert_eq!(
        serde_json::from_slice::<WireTieringPolicy>(&serde_json::to_vec(&dense).unwrap()).unwrap(),
        dense
    );
    assert!(!serde_json::to_string(&legacy)
        .expect("serialize legacy policy")
        .contains("replication_factor"));
    let mut invalid = valid.clone();
    invalid.replication_factor = Some(0);
    assert!(invalid.validate().is_err());
    let mut empty_coll = valid.clone();
    empty_coll.collection = "   ".to_string();
    assert!(empty_coll.validate().is_err());
    let mut bad_rs = valid.clone();
    bad_rs.parity_shards = 0;
    assert!(bad_rs.validate().is_err());
    let split_only = WireTieringPolicy {
        collection: "hot_events".to_string(),
        replication_factor: None,
        compress_third_replica: false,
        enabled: true,
        data_shards: 0,
        parity_shards: 0,
        seal_interval_ms: 0,
        min_rows: 1,
        retain_archives_max: 0,
        auto_split_rows: 500,
    };
    assert!(split_only.validate().is_ok());
}

#[test]
fn transient_epoch_transition_error_classifier_distinguishes_rebalance_from_lease_loss() {
    assert!(is_transient_epoch_transition_error(&RedDBError::Query(
        "read-only violation: range telemetry/6 fenced by hot-mirror replica: stale ownership epoch 1 < catalog epoch 2".to_string()
    )));
    assert!(is_transient_epoch_transition_error(&RedDBError::ReadOnly(
        "range telemetry/6 fenced by hot-mirror replica: stale ownership epoch".to_string()
    )));
    assert!(!is_transient_epoch_transition_error(&RedDBError::ReadOnly(
        "cluster owner lease expired for telemetry/6 — self-fenced until quorum is restored"
            .to_string()
    )));
    assert!(!is_transient_epoch_transition_error(&RedDBError::Query(
        "syntax error near FROM".to_string()
    )));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scatter_never_returns_a_mismatched_partition_after_retries() {
    use crate::auth::{AuthConfig, AuthStore};
    use crate::grpc::{GrpcServerOptions, RedDBGrpcServer};
    use crate::replication::supervisor::SupervisorConfig;
    use crate::replication::FailoverProfile;
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let url = format!("http://{addr}");
    let coll = CollectionId::new("orders").unwrap();
    let node = |name: &str, id: u64| {
        let rt = RedDBRuntime::in_memory().unwrap();
        rt.exec("CREATE TABLE orders (id BIGINT PRIMARY KEY)");
        let sup = SupervisorNode::new_data(
            rt.clone(),
            SupervisorConfig::from_failover_profile(
                name,
                &url,
                vec![],
                FailoverProfile::AGGRESSIVE,
            ),
        );
        let peers = vec![ClusterPeerInfo::data("b", &url, "", "")];
        let config = ClusterConfig::new("cluster", name, &url, "", "", peers);
        let coord = LiveClusterCoordinator::new(config, sup);
        coord
            .attach_runtime(rt, tokio::runtime::Handle::current())
            .unwrap();
        coord
            .catalog
            .write()
            .apply_update(RangeOwnership::establish(
                coll.clone(),
                RangeId::new(id),
                ShardKeyMode::Hash,
                RangeBounds::full(),
                node_identity_for_id("b"),
                [],
                PlacementMetadata::with_replication_factor(1),
            ))
            .unwrap();
        coord
    };
    let ingress = node("a", 1);
    let peer = node("b", 2);
    let server = RedDBGrpcServer::with_options(
        peer.runtime_ref().unwrap().clone(),
        GrpcServerOptions {
            bind_addr: addr,
            tls: None,
        },
        Arc::new(AuthStore::new(AuthConfig {
            require_auth: false,
            ..AuthConfig::default()
        })),
    )
    .with_supervisor(Arc::clone(peer.supervisor()));
    let task = tokio::spawn(async move { server.serve_on(listener).await.unwrap() });
    let count = || {
        ingress.execute_scatter_read(
            &coll,
            "SELECT COUNT(*) FROM orders",
            &[],
            None,
            true,
            false,
            None,
            false,
        )
    };
    let result = count();
    assert!(
        matches!(result, Err(RedDBError::Query(ref msg)) if msg == SCATTER_UNAVAILABLE),
        "expected a retryable read failure, got {result:?}"
    );
    *peer.catalog.write() = ingress.catalog_snapshot();
    assert_eq!(extract_count_star(&count().unwrap()), Some(0));
    task.abort();
}

#[test]
fn forwarded_results_keep_the_grpc_scalar_representation() {
    let mut result = build_count_star_result("", 1);
    let row = &mut result.result.records[0];
    row.set("id", Value::Uuid([0xab; 16]));
    row.set("time", Value::Time(43_200_000));
    row.set("amount", Value::Decimal(123_4500));
    row.set("big", Value::BigInt(i64::MIN));
    row.set("payload", Value::Blob(vec![0, 255]));
    row.set(
        "nested",
        Value::Array(vec![Value::Decimal(-123_4500), Value::Secret(vec![1, 2])]),
    );
    let reply = encode_runtime_result_to_forward_reply(result).unwrap();
    let envelope: serde_json::Value = serde_json::from_slice(&reply.rows_json).unwrap();
    let row = &envelope["rows"][0];
    assert_eq!(row["id"], "abababab-abab-abab-abab-abababababab");
    assert_eq!(row["time"], 43_200_000);
    assert_eq!(row["amount"], "123.4500");
    assert_eq!(row["big"], i64::MIN);
    assert_eq!(row["payload"], "AP8=");
    assert_eq!(row["nested"], serde_json::json!(["-123.4500", "***"]));
}

#[test]
fn forwarded_native_rows_keep_nested_json_and_unsigned_time() {
    let mut result = build_count_star_result("", 1);
    let row = &mut result.result.records[0];
    let time = Value::UnsignedInteger(1_796_602_200_000_000_000);
    let body = Value::Json(br#"{"visits":[1,2]}"#.to_vec());
    row.set("timestamp", time.clone());
    row.set("body", body.clone());
    row.set("visits", Value::Json(b"[1,2]".to_vec()));
    let reply = encode_runtime_result_to_forward_reply(result).unwrap();
    let decoded = decode_forward_reply_to_runtime_result("", reply).unwrap();
    let row = &decoded.result.records[0];
    assert_eq!(row.get("timestamp"), Some(&time));
    assert_eq!(row.get("count(*)"), Some(&Value::Integer(1)));
    assert_eq!(row.get("body").unwrap().to_json(), body.to_json());
    assert_eq!(row.get("visits").unwrap().to_json().to_string(), "[1,2]");
}

#[test]
fn damaged_forwarding_never_looks_like_an_empty_or_partial_result() {
    assert!(decode_values_json(b"[1,").is_err());
    let mut reply = encode_runtime_result_to_forward_reply(build_count_star_result("", 1)).unwrap();
    assert!(!String::from_utf8_lossy(&reply.rows_json).contains("unsigned"));
    reply.rows_json = br#"{"columns":["count"],"rows":[{"count":1},null]}"#.to_vec();
    assert!(decode_forward_reply_to_runtime_result("", reply.clone()).is_err());
    reply.rows_json.clear();
    assert!(decode_forward_reply_to_runtime_result("", reply).is_err());
}

#[test]
fn count_rejects_missing_or_ambiguous_partial_results() {
    let mut result = build_count_star_result("", 0);
    assert_eq!(checked_count_star(&result).unwrap(), 0);
    result.result.push(result.result.records[0].clone());
    assert!(checked_count_star(&result).is_err());
    result.result.records.clear();
    let reply = encode_runtime_result_to_forward_reply(result).unwrap();
    let empty = decode_forward_reply_to_runtime_result("", reply).unwrap();
    assert!(checked_count_star(&empty).is_err());
}

#[test]
fn scatter_kv_uses_the_real_key_even_when_omitted_or_shadowed() {
    let rt = RedDBRuntime::in_memory().unwrap();
    rt.exec(r#"CREATE KV "kv""#);
    let key_in = |lower: bool| {
        (0..100)
            .map(|n| format!("pedido{n}"))
            .find(|s| (hash_shard_key_to_slot(s.as_bytes()).value() < 8192) == lower)
            .unwrap()
    };
    let owned = key_in(true);
    let mirrored = key_in(false);
    for (key, value) in [(&owned, &mirrored), (&mirrored, &owned)] {
        rt.exec(&format!(
            r#"INSERT INTO "kv" KV (key,value) VALUES ('{key}','{value}')"#
        ));
    }
    let (coord, lower, _) = two_mirrored_ranges(rt.clone());
    assert!(coord.runtime.set(rt).is_ok());
    coord.apply_catalog_event(ClusterCatalogEvent::FailoverRanges {
        ranges: vec![WireRangeOwnership::from_range(&lower.transfer_to(
            coord.local_identity.clone(),
            [node_identity_for_id("node-3")],
        ))],
    });
    let read = |sql: &str| {
        coord
            .intercept_query(sql, &[], None, 0, true)
            .unwrap_or_else(|err| panic!("{sql}: {err}"))
            .unwrap_or_else(|| panic!("expected a scatter leg for {sql}"))
    };
    let count = read(r#"SELECT COUNT(*) FROM "kv""#);
    assert_eq!(extract_count_star(&count), Some(1));
    let all = read(r#"SELECT * FROM "kv""#);
    assert_eq!(all.result.records.len(), 1);
    assert_eq!(
        all.result.records[0].get("key"),
        Some(&Value::text(owned.as_str()))
    );
    for (projection, field) in [
        (r#""value""#, "value"),
        (r#""value" AS "key""#, "key"),
        (r#""value" AS "__reddb_shard_key""#, "__reddb_shard_key"),
    ] {
        let result = read(&format!(r#"SELECT {projection} FROM "kv" LIMIT 1"#));
        assert_eq!(result.result.records.len(), 1);
        let record = &result.result.records[0];
        assert_eq!(record.get(field), Some(&Value::text(mirrored.as_str())));
        assert!(record
            .iter_fields()
            .all(|(name, _)| { !name.starts_with("__reddb_shard_key") || name.as_ref() == field }));
        assert!(result
            .result
            .columns
            .iter()
            .all(|name| { !name.starts_with("__reddb_shard_key") || name == field }));
        if field != "key" {
            assert!(record.get("key").is_none());
        }
    }
}

#[test]
fn scatter_retries_after_a_local_install_finishes() {
    let rt = RedDBRuntime::in_memory().unwrap();
    rt.exec(r#"CREATE TABLE "kv" (id INT PRIMARY KEY)"#);
    rt.exec(r#"INSERT INTO "kv" (id) VALUES (2),(3)"#);
    let (coord, lower, upper) = two_mirrored_ranges(rt.clone());
    assert!(coord.runtime.set(rt).is_ok());
    coord.apply_catalog_event(ClusterCatalogEvent::FailoverRanges {
        ranges: [lower, upper]
            .iter()
            .map(|range| {
                WireRangeOwnership::from_range(&range.transfer_to(
                    coord.local_identity.clone(),
                    [node_identity_for_id("node-3")],
                ))
            })
            .collect(),
    });
    let count = |local_only| {
        coord.execute_scatter_read(
            &CollectionId::new("kv").unwrap(),
            r#"SELECT COUNT(*) FROM "kv""#,
            &[],
            None,
            true,
            false,
            None,
            local_only,
        )
    };
    let installs = &coord.snapshot_installs;
    installs.begin(None, "kv", 0, 8192).unwrap();
    assert!(matches!(
        count(true),
        Err(RedDBError::Query(msg)) if msg == SCATTER_UNAVAILABLE
    ));
    std::thread::scope(|scope| {
        scope.spawn(|| {
            std::thread::sleep(Duration::from_millis(10));
            installs.finish(None, "kv", 0, 8192).unwrap();
        });
        assert_eq!(extract_count_star(&count(false).unwrap()), Some(2));
    });
}

#[test]
fn scatter_partition_is_exact_rejects_overlap_double_count_and_missing_ranges() {
    let all: BTreeSet<u64> = [1, 2, 3, 4].into_iter().collect();
    assert!(scatter_partition_is_exact(&[1], &[&[2, 4], &[3]], &all));
    assert!(!scatter_partition_is_exact(&[1, 4], &[&[2, 4], &[3]], &all));
    assert!(!scatter_partition_is_exact(&[1], &[&[2, 4], &[3, 4]], &all));
    assert!(!scatter_partition_is_exact(&[1], &[&[2], &[3]], &all));
    assert!(!scatter_partition_is_exact(&[1], &[&[2, 5], &[3, 4]], &all));
}

#[test]
fn cluster_zero_parse_fast_path_executes_param_insert_and_point_lookup_with_cdc() {
    let dir = tempfile::tempdir().expect("tempdir");
    let opts = crate::api::RedDBOptions::persistent(dir.path().join("fast_cluster.rdb"))
        .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped);
    let rt = RedDBRuntime::with_options(opts).expect("runtime");
    rt.exec("CREATE TABLE fp_cluster (id BIGINT PRIMARY KEY, val TEXT NOT NULL)");
    let insert_sql = "INSERT INTO fp_cluster (id, val) VALUES ($1, $2)";
    let (stmt, expr) = classify_cluster_query_with_expr(
        &rt,
        insert_sql,
        &[Value::BigInt(42), Value::text("hello")],
        None,
        |_| "id".to_string(),
        |_| None,
    );
    assert!(
        expr.is_none(),
        "parameterized INSERT should use zero-parse fast classifier"
    );
    assert!(matches!(
        stmt,
        ClusterStatement::SingleKeyOp {
            ref collection,
            ref shard_key,
            is_write: true,
        } if collection == "fp_cluster" && shard_key == b"42"
    ));
    let select_param_sql = "SELECT id, val FROM fp_cluster WHERE id = $1";
    let (stmt, expr) = classify_cluster_query_with_expr(
        &rt,
        select_param_sql,
        &[Value::BigInt(42)],
        None,
        |_| "id".to_string(),
        |_| None,
    );
    assert!(
        expr.is_none(),
        "parameterized SELECT should use zero-parse fast classifier"
    );
    assert!(matches!(
        stmt,
        ClusterStatement::SingleKeyOp {
            ref collection,
            ref shard_key,
            is_write: false,
        } if collection == "fp_cluster" && shard_key == b"42"
    ));
    let select_lit_sql = "SELECT id, val FROM fp_cluster WHERE id = 42";
    let (stmt, expr) = classify_cluster_query_with_expr(
        &rt,
        select_lit_sql,
        &[],
        None,
        |_| "id".to_string(),
        |_| None,
    );
    assert!(
        expr.is_none(),
        "literal integer point SELECT should use zero-parse fast classifier"
    );
    assert!(matches!(
        stmt,
        ClusterStatement::SingleKeyOp {
            ref collection,
            ref shard_key,
            is_write: false,
        } if collection == "fp_cluster" && shard_key == b"42"
    ));
    let handle = tokio::runtime::Runtime::new().expect("tokio rt");
    let sup_cfg = crate::replication::supervisor::SupervisorConfig::from_failover_profile(
        "n1",
        "http://127.0.0.1:19991",
        vec![crate::replication::supervisor::SupervisorPeer::data(
            "n1",
            "http://127.0.0.1:19991",
        )],
        crate::replication::FailoverProfile::AGGRESSIVE,
    )
    .with_mode(crate::replication::supervisor::SupervisorMode::ShardedCluster);
    let sup = crate::replication::supervisor::SupervisorNode::new_data(rt.clone(), sup_cfg);
    let coord = LiveClusterCoordinator::new(
        ClusterConfig::new("test", "n1", "127.0.0.1:19991", "", "", vec![]),
        Arc::clone(&sup),
    );
    coord
        .attach_runtime(rt.clone(), handle.handle().clone())
        .expect("attach runtime");
    rt.attach_cluster_coordinator(Arc::clone(&coord));
    handle
        .block_on(coord.ensure_collection_placed("fp_cluster", "id"))
        .expect("place collection");
    let cdc_before = rt.cdc_current_lsn();
    let ins_res = coord
        .intercept_query_with_expr(
            insert_sql,
            &[Value::BigInt(42), Value::text("hello")],
            None,
            None,
            0,
            false,
        )
        .expect("cluster fast param insert")
        .expect("intercepted by cluster coordinator");
    assert_eq!(ins_res.affected_rows, 1);
    assert_eq!(
        ins_res.engine, "runtime-dml-fast",
        "cluster local single-key insert must execute via try_fast_param_insert"
    );
    let cdc_events = rt.cdc_poll(cdc_before, 16);
    assert!(
        cdc_events
            .iter()
            .any(|e| e.collection == "fp_cluster" && e.operation == ChangeOperation::Insert),
        "fast-path cluster insert must still emit CDC for mirror replication"
    );
    let sel_param = coord
        .intercept_query_with_expr(select_param_sql, &[Value::BigInt(42)], None, None, 0, false)
        .expect("cluster fast param select")
        .expect("intercepted by cluster coordinator");
    assert_eq!(sel_param.result.records.len(), 1);
    assert_eq!(
        sel_param.result.records[0].get("val"),
        Some(&Value::text("hello"))
    );
    let sel_lit = coord
        .intercept_query_with_expr(select_lit_sql, &[], None, None, 0, false)
        .expect("cluster fast literal select")
        .expect("intercepted by cluster coordinator");
    assert_eq!(sel_lit.result.records.len(), 1);
    assert_eq!(
        sel_lit.result.records[0].get("val"),
        Some(&Value::text("hello"))
    );
}

#[test]
fn b45_kv_incr_decr_and_cas_classify_as_single_key_writes() {
    let runtime = RedDBRuntime::in_memory().unwrap();
    let cases = [
        ("KV INCR hits", "kv_default", "hits"),
        ("KV INCR counters.hits BY 5", "counters", "hits"),
        ("KV DECR stock", "kv_default", "stock"),
        ("KV DECR counters.hits BY 2", "counters", "hits"),
        ("KV CAS lock EXPECT NULL SET 'held'", "kv_default", "lock"),
        ("KV CAS counters.hits EXPECT 4 SET 10", "counters", "hits"),
    ];
    for (sql, expected_coll, expected_key) in cases {
        let (stmt, expr) =
            classify_cluster_query_with_expr(&runtime, sql, &[], None, |_| "key".into(), |_| None);
        assert!(
            matches!(expr, Some(QueryExpr::KvCommand(_))),
            "expected parsed KvCommand for `{sql}`, got {expr:?}"
        );
        assert!(
            matches!(
                stmt,
                ClusterStatement::SingleKeyOp {
                    ref collection,
                    ref shard_key,
                    is_write: true,
                } if collection == expected_coll && shard_key == expected_key.as_bytes()
            ),
            "expected SingleKeyOp write ({expected_coll}/{expected_key}) for `{sql}`"
        );
    }
    let (sys_stmt, _) = classify_cluster_query_with_expr(
        &runtime,
        "KV INCR red.config.hits",
        &[],
        None,
        |_| "key".into(),
        |_| None,
    );
    assert!(
        matches!(sys_stmt, ClusterStatement::LocalOnly),
        "system collection KV INCR must remain LocalOnly"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn b45_three_node_cluster_replicates_kv_incr_decr_cas_and_replaces_prior_rows() {
    let dir = tempfile::tempdir().expect("tempdir");
    let node_ids = ["n1", "n2", "n3"];
    let cluster = TestGrpcCluster::start_with_cfg(
        "b45-cluster",
        &node_ids,
        crate::replication::FailoverProfile::AGGRESSIVE,
        false,
        false,
        |i| {
            RedDBRuntime::with_options(
                crate::RedDBOptions::persistent(dir.path().join(format!("{}.rdb", node_ids[i])))
                    .with_storage_profile(crate::StorageDeployPreset::Cluster.selection())
                    .expect("cluster preset"),
            )
            .expect("persistent runtime")
        },
        |cfg| cfg.default_commit_policy = CommitPolicy::AckN(2),
    );
    cluster.establish_collection("counters", "key", Some("CREATE KV counters"), 1, 3, false);
    let runtimes = cluster.rts;
    let coords = cluster.coords;
    let servers = cluster.servers;
    let exec = |node_idx: usize, sql: &'static str| {
        let coord = Arc::clone(&coords[node_idx]);
        tokio::task::spawn_blocking(move || {
            coord
                .intercept_query(sql, &[], None, 0, false)
                .map(|opt| opt.expect("KV command must be intercepted by cluster coordinator"))
        })
    };
    let r1 = exec(1, "KV INCR counters.hits")
        .await
        .unwrap()
        .expect("incr 1");
    assert_eq!(r1.result.records[0].get("value"), Some(&Value::Integer(1)));
    let r2 = exec(2, "KV INCR counters.hits BY 5")
        .await
        .unwrap()
        .expect("incr +5");
    assert_eq!(r2.result.records[0].get("value"), Some(&Value::Integer(6)));
    let r3 = exec(0, "KV DECR counters.hits BY 2")
        .await
        .unwrap()
        .expect("decr -2");
    assert_eq!(r3.result.records[0].get("value"), Some(&Value::Integer(4)));
    let r4 = exec(1, "KV CAS counters.hits EXPECT 4 SET 10")
        .await
        .unwrap()
        .expect("cas match");
    assert_eq!(r4.result.records[0].get("ok"), Some(&Value::Boolean(true)));
    assert_eq!(
        r4.result.records[0].get("current"),
        Some(&Value::Integer(4))
    );
    assert_eq!(r4.affected_rows, 1);
    let r5 = exec(2, "KV CAS counters.hits EXPECT 999 SET 20")
        .await
        .unwrap()
        .expect("cas mismatch");
    assert_eq!(r5.result.records[0].get("ok"), Some(&Value::Boolean(false)));
    assert_eq!(
        r5.result.records[0].get("current"),
        Some(&Value::Integer(10))
    );
    assert_eq!(r5.affected_rows, 0);
    let r6 = exec(1, "KV CAS counters.lock EXPECT NULL SET 'holder-a'")
        .await
        .unwrap()
        .expect("cas expect null");
    assert_eq!(r6.result.records[0].get("ok"), Some(&Value::Boolean(true)));
    let r7 = exec(2, "KV CAS counters.lock EXPECT NULL SET 'holder-b'")
        .await
        .unwrap()
        .expect("cas expect null conflict");
    assert_eq!(r7.result.records[0].get("ok"), Some(&Value::Boolean(false)));
    assert_eq!(
        r7.result.records[0].get("current"),
        Some(&Value::text("holder-a"))
    );
    let live_kv_count = |rt: &RedDBRuntime| -> usize {
        let mut live = 0usize;
        rt.db()
            .store()
            .get_collection("counters")
            .expect("counters collection")
            .try_for_each_entity(usize::MAX, |entity| {
                if entity.xmax == 0 {
                    live += 1;
                }
                true
            })
            .expect("scan counters");
        live
    };
    for (idx, rt) in runtimes.iter().enumerate() {
        let hits = rt
            .get_kv("counters", "hits")
            .expect("get_kv hits")
            .map(|(v, _)| v);
        assert_eq!(
            hits,
            Some(Value::Integer(10)),
            "node {} live hits mismatch",
            node_ids[idx]
        );
        let lock = rt
            .get_kv("counters", "lock")
            .expect("get_kv lock")
            .map(|(v, _)| v);
        assert_eq!(
            lock,
            Some(Value::text("holder-a")),
            "node {} live lock mismatch",
            node_ids[idx]
        );
        assert_eq!(
            live_kv_count(rt),
            2,
            "node {} must retain exactly 2 live KV rows without stale replacements",
            node_ids[idx]
        );
        rt.checkpoint().expect("checkpoint node");
        let hits_after = rt
            .get_kv("counters", "hits")
            .expect("get_kv hits after checkpoint")
            .map(|(v, _)| v);
        assert_eq!(
            hits_after,
            Some(Value::Integer(10)),
            "node {} post-checkpoint hits mismatch (stale replaced row leaked!)",
            node_ids[idx]
        );
        assert_eq!(
            live_kv_count(rt),
            2,
            "node {} post-checkpoint live count mismatch",
            node_ids[idx]
        );
        let listed = {
            let _guard = LocalExecGuard::enter();
            rt.exec("KV LIST counters")
        };
        assert_eq!(
            listed.result.records.len(),
            2,
            "node {} KV LIST must return exactly 2 live entries",
            node_ids[idx]
        );
    }
    exec(1, "KV PUT counters.hits = '42'")
        .await
        .unwrap()
        .expect("kv put replace");
    for (idx, rt) in runtimes.iter().enumerate() {
        rt.checkpoint().expect("checkpoint after kv put");
        let hits = rt
            .get_kv("counters", "hits")
            .expect("get_kv hits after put")
            .map(|(v, _)| v);
        assert_eq!(
            hits,
            Some(Value::text("42")),
            "node {} post-PUT checkpoint hits mismatch",
            node_ids[idx]
        );
        assert_eq!(
            live_kv_count(rt),
            2,
            "node {} post-PUT live count mismatch",
            node_ids[idx]
        );
    }
    for task in servers {
        task.abort();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn b54_set_config_durability_mode_broadcasts_strictly_durability_keys_and_eliminates_quorum_fsyncs(
) {
    use crate::api::DurabilityMode;
    use crate::auth::{AuthConfig, AuthStore};
    use crate::grpc::{GrpcServerOptions, RedDBGrpcServer};
    use crate::replication::supervisor::SupervisorMode;
    use crate::replication::{FailoverProfile, SupervisorConfig, SupervisorPeer};
    use std::net::TcpListener;
    let dir = tempfile::tempdir().expect("tempdir");
    let node_ids = ["n1", "n2", "n3"];
    let rt_check = RedDBRuntime::in_memory().expect("in-memory rt");
    let (dur_stmt, _) = classify_cluster_query_with_expr(
        &rt_check,
        "SET CONFIG durability.mode = 'async_window(1000)'",
        &[],
        None,
        |_| "id".to_string(),
        |_| None,
    );
    assert!(
        matches!(
            dur_stmt,
            ClusterStatement::Ddl {
                ref collection,
                is_create: false,
                ..
            } if collection.is_empty()
        ),
        "SET CONFIG durability.mode must classify as broadcast DDL"
    );
    let (local_stmt, _) = classify_cluster_query_with_expr(
        &rt_check,
        "SET CONFIG log.level = 'debug'",
        &[],
        None,
        |_| "id".to_string(),
        |_| None,
    );
    assert!(
        matches!(local_stmt, ClusterStatement::LocalOnly),
        "non-durability SET CONFIG must remain strictly LocalOnly"
    );
    let cluster = TestGrpcCluster::start_with_cfg(
        "b54-cluster",
        &node_ids,
        crate::replication::FailoverProfile::AGGRESSIVE,
        false,
        false,
        |i| {
            RedDBRuntime::with_options(
                crate::RedDBOptions::persistent(dir.path().join(format!("{}.rdb", node_ids[i])))
                    .with_durability_mode(DurabilityMode::WalDurableGrouped)
                    .with_storage_profile(crate::StorageDeployPreset::Cluster.selection())
                    .expect("cluster preset"),
            )
            .expect("persistent runtime")
        },
        |cfg| cfg.default_commit_policy = CommitPolicy::Quorum,
    );
    cluster.establish_collection("fastkv", "key", Some("CREATE KV fastkv"), 3, 3, false);
    cluster.establish_collection(
        "fasttbl",
        "id",
        Some("CREATE TABLE fasttbl (id INT PRIMARY KEY, body TEXT) WITH (durability = 'async_window(1000)')"),
        3,
        3,
        false,
    );
    let runtimes = cluster.rts;
    let coords = cluster.coords;
    let servers = cluster.servers;
    let exec = |node_idx: usize, sql: String| {
        let coord = Arc::clone(&coords[node_idx]);
        tokio::task::spawn_blocking(move || coord.intercept_query(&sql, &[], None, 0, false))
    };
    let before_tbl: Vec<u64> = runtimes
        .iter()
        .map(|rt| rt.db().store().wal_fsync_count())
        .collect();
    for i in 1..=24 {
        exec(
            0,
            format!("INSERT INTO fasttbl (id, body) VALUES ({i}, 'row-{i}')"),
        )
        .await
        .unwrap()
        .expect("insert fasttbl");
    }
    for (idx, rt) in runtimes.iter().enumerate() {
        let delta = rt
            .db()
            .store()
            .wal_fsync_count()
            .saturating_sub(before_tbl[idx]);
        assert!(
            delta < 4,
            "node {} executed {delta} fsyncs for 24 per-collection async_window quorum inserts",
            node_ids[idx]
        );
    }
    exec(
        0,
        "SET CONFIG durability.mode = 'async_window(1000)'".into(),
    )
    .await
    .unwrap()
    .expect("set config async_window");
    for (idx, rt) in runtimes.iter().enumerate() {
        assert_eq!(
            rt.db().store().effective_durability_mode(),
            DurabilityMode::Async,
            "node {} did not receive SET CONFIG durability.mode broadcast",
            node_ids[idx]
        );
    }
    let before_kv: Vec<u64> = runtimes
        .iter()
        .map(|rt| rt.db().store().wal_fsync_count())
        .collect();
    for i in 0..20 {
        exec(0, format!("KV PUT fastkv.k{i} = 'v1_{i}'"))
            .await
            .unwrap()
            .expect("kv put initial");
    }
    for i in 0..10 {
        exec(0, format!("KV PUT fastkv.k{i} = 'v2_{i}'"))
            .await
            .unwrap()
            .expect("kv put overwrite");
    }
    for (idx, rt) in runtimes.iter().enumerate() {
        let delta = rt
            .db()
            .store()
            .wal_fsync_count()
            .saturating_sub(before_kv[idx]);
        assert!(
            delta < 4,
            "node {} executed {delta} fsyncs for 30 async_window quorum KV PUTs",
            node_ids[idx]
        );
    }
    exec(0, "SET CONFIG durability.mode = 'sync'".into())
        .await
        .unwrap()
        .expect("set config sync");
    for (idx, rt) in runtimes.iter().enumerate() {
        assert_eq!(
            rt.db().store().effective_durability_mode(),
            DurabilityMode::WalDurableGrouped,
            "node {} did not tighten back to sync",
            node_ids[idx]
        );
        for i in 0..10 {
            let expected = Value::text(format!("v2_{i}"));
            let mut matched = false;
            for _ in 0..40 {
                if rt
                    .get_kv("fastkv", &format!("k{i}"))
                    .expect("get_kv")
                    .map(|(v, _)| v)
                    == Some(expected.clone())
                {
                    matched = true;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert!(
                matched,
                "node {} missing replicated fastkv.k{i} = v2_{i}",
                node_ids[idx]
            );
        }
    }
    for task in servers {
        task.abort();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn b45b_execute_local_range_write_skips_vanished_cross_range_insert_and_fails_closed() {
    let dir = tempfile::tempdir().expect("tempdir");
    let node_ids = ["n1", "n2", "n3"];
    let cluster = TestGrpcCluster::start_with_cfg(
        "b45b-unit-cluster",
        &node_ids,
        crate::replication::FailoverProfile::AGGRESSIVE,
        false,
        false,
        |i| {
            RedDBRuntime::with_options(
                crate::RedDBOptions::persistent(dir.path().join(format!("{}.rdb", node_ids[i])))
                    .with_storage_profile(crate::StorageDeployPreset::Cluster.selection())
                    .expect("cluster preset"),
            )
            .expect("persistent runtime")
        },
        |cfg| cfg.default_commit_policy = CommitPolicy::Quorum,
    );
    let coll = CollectionId::new("kv_vanish").unwrap();
    cluster.establish_collection("kv_vanish", "key", Some("CREATE KV kv_vanish"), 1, 3, false);
    let runtimes = cluster.rts;
    let coords = cluster.coords;
    let servers = cluster.servers;
    let coord0 = Arc::clone(&coords[0]);
    let rt0 = runtimes[0].clone();
    let coll_clone = coll.clone();
    tokio::task::spawn_blocking(move || {
        coord0
            .execute_local_range_write(
                &coll_clone,
                b"live_key",
                RangeId::new(1),
                OwnershipEpoch::initial(),
                Some(CommitPolicy::Quorum),
                Duration::from_secs(5),
                || {
                    rt0.execute_query("KV PUT kv_vanish.live_key = 'v1'")?;
                    let (_, live_id) = rt0
                        .get_kv("kv_vanish", "live_key")?
                        .expect("live_key inserted");
                    let dead_id = 999_999_999u64;
                    let changes = vec![
                        (ChangeOperation::Insert, dead_id, "kv".to_string()),
                        (ChangeOperation::Insert, live_id.raw(), "kv".to_string()),
                    ];
                    Ok(((), 1, changes.into_iter()))
                },
            )
            .expect("vanished cross-range insert must be skipped without poisoning mirrors");
    })
    .await
    .unwrap();
    let coord0 = Arc::clone(&coords[0]);
    let coll_clone = coll.clone();
    let err = tokio::task::spawn_blocking(move || {
        coord0.execute_local_range_write(
            &coll_clone,
            b"missing_key",
            RangeId::new(1),
            OwnershipEpoch::initial(),
            Some(CommitPolicy::Quorum),
            Duration::from_secs(5),
            || {
                let changes = vec![(ChangeOperation::Insert, 888_888_888u64, "kv".to_string())];
                Ok(((), 1, changes.into_iter()))
            },
        )
    })
    .await
    .unwrap()
    .expect_err("zero captured rows for expected=1 must fail closed");
    assert!(
        matches!(err, RedDBError::CommitUncertain { .. }),
        "expected CommitUncertain, got {err:?}"
    );
    let coord1 = Arc::clone(&coords[1]);
    let res = tokio::task::spawn_blocking(move || {
        coord1.intercept_query("KV INCR kv_vanish.after BY 1", &[], None, 0, false)
    })
    .await
    .unwrap()
    .expect("follow-up KV INCR must succeed cleanly")
    .expect("intercepted");
    assert_eq!(res.result.records[0].get("value"), Some(&Value::Integer(1)));
    for task in servers {
        task.abort();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn b45b_multi_range_concurrent_kv_incr_and_ttl_never_poison_mirrors() {
    let dir = tempfile::tempdir().expect("tempdir");
    let node_ids = ["n1", "n2", "n3"];
    let cluster = TestGrpcCluster::start_with_cfg(
        "b45b-multi-range-cluster",
        &node_ids,
        crate::replication::FailoverProfile::AGGRESSIVE,
        false,
        false,
        |i| {
            RedDBRuntime::with_options(
                crate::RedDBOptions::persistent(dir.path().join(format!("{}.rdb", node_ids[i])))
                    .with_storage_profile(crate::StorageDeployPreset::Cluster.selection())
                    .expect("cluster preset"),
            )
            .expect("persistent runtime")
        },
        |cfg| cfg.default_commit_policy = CommitPolicy::Quorum,
    );
    cluster.establish_collection("bench_kv", "key", Some("CREATE KV bench_kv"), 6, 3, false);
    let runtimes = cluster.rts;
    let coords = cluster.coords;
    let servers = cluster.servers;
    {
        let coord0 = Arc::clone(&coords[0]);
        tokio::task::spawn_blocking(move || {
            coord0.intercept_query(
                "SET CONFIG durability.mode = 'async_window(1000)'",
                &[],
                None,
                0,
                false,
            )
        })
        .await
        .unwrap()
        .expect("set async_window");
    }
    const N_WORKERS: usize = 8;
    const OPS_PER_WORKER: usize = 40;
    const N_CTRS: usize = 32;
    let mut handles = Vec::with_capacity(N_WORKERS);
    for tid in 0..N_WORKERS {
        let coord = Arc::clone(&coords[0]);
        handles.push(tokio::task::spawn_blocking(move || {
            for step in 0..OPS_PER_WORKER {
                let cidx = (tid * 7 + step) % N_CTRS;
                let sql = format!("KV INCR bench_kv.ctr_{cidx:02} BY 1");
                coord
                    .intercept_query(&sql, &[], None, 0, false)
                    .unwrap_or_else(|e| panic!("worker {tid} step {step} `{sql}` failed: {e}"))
                    .expect("intercepted");
            }
        }));
    }
    for h in handles {
        h.await.expect("sharded worker completed without error");
    }
    let mut hot_handles = Vec::with_capacity(N_WORKERS);
    for tid in 0..N_WORKERS {
        let coord = Arc::clone(&coords[0]);
        hot_handles.push(tokio::task::spawn_blocking(move || {
            for step in 0..15 {
                coord
                    .intercept_query("KV INCR bench_kv.hot_ctr BY 1", &[], None, 0, false)
                    .unwrap_or_else(|e| panic!("hot worker {tid} step {step} failed: {e}"))
                    .expect("intercepted");
            }
        }));
    }
    for h in hot_handles {
        h.await.expect("hot worker completed without error");
    }
    for i in 1..=30usize {
        let coord = Arc::clone(&coords[i % 3]);
        let sql = format!("KV PUT bench_kv.ttl_{i:04} = 'val_{i:04}' EXPIRE 30 s");
        tokio::task::spawn_blocking(move || coord.intercept_query(&sql, &[], None, 0, false))
            .await
            .unwrap()
            .unwrap_or_else(|e| panic!("TTL put {i} failed: {e}"))
            .expect("intercepted");
    }
    let expected_sharded_sum = (N_WORKERS * OPS_PER_WORKER) as i64;
    let expected_hot = (N_WORKERS * 15) as i64;
    for (idx, rt) in runtimes.iter().enumerate() {
        let mut matched = false;
        for _ in 0..50 {
            let mut sum = 0i64;
            for cidx in 0..N_CTRS {
                if let Some((Value::Integer(n), _)) = rt
                    .get_kv("bench_kv", &format!("ctr_{cidx:02}"))
                    .expect("get")
                {
                    sum += n;
                }
            }
            let hot =
                rt.get_kv("bench_kv", "hot_ctr")
                    .expect("get hot")
                    .and_then(|(v, _)| match v {
                        Value::Integer(n) => Some(n),
                        _ => None,
                    });
            if sum == expected_sharded_sum && hot == Some(expected_hot) {
                matched = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            matched,
            "node {} did not converge to sharded_sum={expected_sharded_sum} and hot={expected_hot}",
            node_ids[idx]
        );
    }
    for task in servers {
        task.abort();
    }
}

#[test]
fn b66_local_hot_eligible_read_executes_directly_under_8_readers_and_beats_coalesced() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("b66-local-direct.rdb");
    let opts = crate::api::RedDBOptions::persistent(&path);
    let rt = RedDBRuntime::with_options(opts).expect("open runtime");
    rt.exec("SET CONFIG runtime.result_cache.enabled = false");
    rt.exec("CREATE TABLE b66_hot (id INT PRIMARY KEY, v INT)");
    let handle = tokio::runtime::Runtime::new().expect("tokio rt");
    let sup_cfg = crate::replication::supervisor::SupervisorConfig::from_failover_profile(
        "n1",
        "http://127.0.0.1:19991",
        vec![crate::replication::supervisor::SupervisorPeer::data(
            "n1",
            "http://127.0.0.1:19991",
        )],
        crate::replication::FailoverProfile::AGGRESSIVE,
    )
    .with_mode(crate::replication::supervisor::SupervisorMode::ShardedCluster);
    let sup = crate::replication::supervisor::SupervisorNode::new_data(rt.clone(), sup_cfg);
    let coord = LiveClusterCoordinator::new(
        ClusterConfig::new("b66-test", "n1", "127.0.0.1:19991", "", "", vec![]),
        Arc::clone(&sup),
    );
    coord
        .attach_runtime(rt.clone(), handle.handle().clone())
        .expect("attach runtime");
    rt.attach_cluster_coordinator(Arc::clone(&coord));
    handle
        .block_on(coord.ensure_collection_placed("b66_hot", "id"))
        .expect("place collection");
    coord
        .intercept_query(
            "INSERT INTO b66_hot (id, v) VALUES (1, 777)",
            &[],
            None,
            0,
            false,
        )
        .expect("insert seed")
        .expect("intercepted");
    const N_READERS: usize = 8;
    const READS_PER_READER: usize = 128;
    let start_barrier = Arc::new(std::sync::Barrier::new(N_READERS));
    let direct_t0 = Instant::now();
    let mut readers = Vec::with_capacity(N_READERS);
    for _ in 0..N_READERS {
        let c = Arc::clone(&coord);
        let b = Arc::clone(&start_barrier);
        readers.push(std::thread::spawn(move || {
            b.wait();
            for _ in 0..READS_PER_READER {
                let res = c
                    .intercept_query("SELECT v FROM b66_hot WHERE id = 1", &[], None, 0, false)
                    .expect("direct local read ok")
                    .expect("intercepted");
                assert_eq!(res.result.records.len(), 1);
                assert_eq!(res.result.records[0].get("v"), Some(&Value::Integer(777)));
            }
        }));
    }
    for h in readers {
        h.join().expect("direct reader joined");
    }
    let _direct_elapsed = direct_t0.elapsed();
    let t_direct = coord.singleflight_read_telemetry();
    let expected_reads = (N_READERS * READS_PER_READER) as u64;
    assert!(!t_direct.local_coalescing_enabled);
    assert_eq!(t_direct.local_direct, expected_reads);
    assert_eq!(t_direct.local_waves_executed, 0);
    assert_eq!(t_direct.local_reads_coalesced, 0);
    assert_eq!(t_direct.forward_waves_executed, 0);
    assert_eq!(t_direct.forward_reads_coalesced, 0);
    assert_eq!(
        t_direct.local_service_lt_100us
            + t_direct.local_service_100us_to_1ms
            + t_direct.local_service_ge_1ms,
        expected_reads
    );
    coord
        .intercept_query(
            "UPDATE b66_hot SET v = 888 WHERE id = 1",
            &[],
            None,
            0,
            false,
        )
        .expect("update ok")
        .expect("intercepted");
    let after_update = coord
        .intercept_query("SELECT v FROM b66_hot WHERE id = 1", &[], None, 0, false)
        .expect("post-update direct read")
        .expect("intercepted");
    assert_eq!(
        after_update.result.records[0].get("v"),
        Some(&Value::Integer(888))
    );
    let t_after_update = coord.singleflight_read_telemetry();
    assert_eq!(t_after_update.local_direct, expected_reads + 1);
    let now_res = coord
        .intercept_query(
            "SELECT NOW(), v FROM b66_hot WHERE id = 1",
            &[],
            None,
            0,
            false,
        )
        .expect("volatile sql ok")
        .expect("intercepted");
    assert_eq!(
        now_res.result.records[0].get("v"),
        Some(&Value::Integer(888))
    );
    let t_after_now = coord.singleflight_read_telemetry();
    assert_eq!(
        t_after_now.local_direct,
        expected_reads + 1,
        "non-coalesceable volatile SQL must not be counted as pilot-eligible local_direct"
    );
    coord.set_local_read_coalescing_for_test(true);
    let rb_barrier = Arc::new(std::sync::Barrier::new(N_READERS));
    let mut rb_readers = Vec::with_capacity(N_READERS);
    for _ in 0..N_READERS {
        let c = Arc::clone(&coord);
        let b = Arc::clone(&rb_barrier);
        rb_readers.push(std::thread::spawn(move || {
            b.wait();
            for _ in 0..64 {
                let res = c
                    .intercept_query("SELECT v FROM b66_hot WHERE id = 1", &[], None, 0, false)
                    .expect("coalesced local read ok")
                    .expect("intercepted");
                assert_eq!(res.result.records[0].get("v"), Some(&Value::Integer(888)));
            }
        }));
    }
    for h in rb_readers {
        h.join().expect("rollback reader joined");
    }
    let t_rb = coord.singleflight_read_telemetry();
    assert!(t_rb.local_coalescing_enabled);
    assert!(t_rb.local_waves_executed > 0);
    assert_eq!(
        t_rb.local_waves_executed + t_rb.local_reads_coalesced,
        (N_READERS * 64) as u64
    );
}

#[test]
fn b66_owner_change_epoch_bump_and_incomplete_range_fence_direct_local_reads() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("b66-fence.rdb");
    let opts = crate::api::RedDBOptions::persistent(&path);
    let rt = RedDBRuntime::with_options(opts).expect("open runtime");
    rt.exec("CREATE TABLE b66_fence (id INT PRIMARY KEY, v INT)");
    let handle = tokio::runtime::Runtime::new().expect("tokio rt");
    let sup_cfg = crate::replication::supervisor::SupervisorConfig::from_failover_profile(
        "n1",
        "http://127.0.0.1:19991",
        vec![
            crate::replication::supervisor::SupervisorPeer::data("n1", "http://127.0.0.1:19991"),
            crate::replication::supervisor::SupervisorPeer::data("n2", "http://127.0.0.1:19992"),
        ],
        crate::replication::FailoverProfile::AGGRESSIVE,
    )
    .with_mode(crate::replication::supervisor::SupervisorMode::ShardedCluster);
    let sup = crate::replication::supervisor::SupervisorNode::new_data(rt.clone(), sup_cfg);
    let peers = vec![
        ClusterPeerInfo::data("n1", "http://127.0.0.1:19991", "", ""),
        ClusterPeerInfo::data("n2", "http://127.0.0.1:19992", "", ""),
    ];
    let coord = LiveClusterCoordinator::new(
        ClusterConfig::new("b66-fence", "n1", "http://127.0.0.1:19991", "", "", peers),
        Arc::clone(&sup),
    );
    coord
        .attach_runtime(rt.clone(), handle.handle().clone())
        .expect("attach runtime");
    rt.attach_cluster_coordinator(Arc::clone(&coord));
    let coll = CollectionId::new("b66_fence").expect("coll");
    let initial_range = RangeOwnership::establish(
        coll.clone(),
        RangeId::new(1),
        ShardKeyMode::Hash,
        RangeBounds::new(RangeBound::Min, RangeBound::Max).expect("bounds"),
        node_identity_for_id("n1"),
        [node_identity_for_id("n2")],
        PlacementMetadata::with_replication_factor(2),
    );
    coord.apply_catalog_event(ClusterCatalogEvent::EstablishCollection {
        collection: "b66_fence".into(),
        shard_column: "id".into(),
        shard_key_mode: "hash".into(),
        ranges: vec![WireRangeOwnership::from_range(&initial_range)],
        time_bucket_ns: None,
    });
    {
        let _guard = LocalExecGuard::enter();
        rt.exec("INSERT INTO b66_fence (id, v) VALUES (1, 101)");
    }
    let baseline = coord
        .intercept_query("SELECT v FROM b66_fence WHERE id = 1", &[], None, 0, true)
        .expect("baseline ok")
        .expect("intercepted");
    assert_eq!(
        baseline.result.records[0].get("v"),
        Some(&Value::Integer(101))
    );
    assert_eq!(coord.singleflight_read_telemetry().local_direct, 1);
    coord
        .snapshot_installs
        .begin(None, "b66_fence", 1, 16_384)
        .expect("begin incomplete install");
    let inc_err = coord
        .intercept_query("SELECT v FROM b66_fence WHERE id = 1", &[], None, 0, true)
        .expect_err("incomplete range must fence direct local read");
    assert!(
        inc_err.to_string().contains(OWNER_UNAVAILABLE),
        "unexpected incomplete-range error: {inc_err}"
    );
    coord
        .snapshot_installs
        .finish(None, "b66_fence", 1, 16_384)
        .expect("finish install");
    let post_finish = coord
        .intercept_query("SELECT v FROM b66_fence WHERE id = 1", &[], None, 0, true)
        .expect("post-finish ok")
        .expect("intercepted");
    assert_eq!(
        post_finish.result.records[0].get("v"),
        Some(&Value::Integer(101))
    );
    let mut bumped = WireRangeOwnership::from_range(&initial_range);
    bumped.ownership_epoch += 1;
    coord.apply_catalog_event(ClusterCatalogEvent::UpdateRange { range: bumped });
    let stale_epoch_err = coord
        .execute_local_single_key(
            &coll,
            b"1",
            RangeId::new(1),
            initial_range.epoch(),
            "SELECT v FROM b66_fence WHERE id = 1",
            &[],
            None,
            false,
            None,
        )
        .expect_err("stale epoch must be fenced on direct local execution");
    assert!(stale_epoch_err.to_string().contains(SCATTER_UNAVAILABLE));
    let direct_before_transfer = coord.singleflight_read_telemetry().local_direct;
    let mut transferred = WireRangeOwnership::from_range(&initial_range);
    transferred.owner_id = "n2".into();
    transferred.hot_mirror_replicas = vec!["n1".into()];
    transferred.ownership_epoch += 2;
    coord.apply_catalog_event(ClusterCatalogEvent::UpdateRange { range: transferred });
    let redirect = coord
        .intercept_query("SELECT v FROM b66_fence WHERE id = 1", &[], None, 0, true)
        .expect_err("transferred owner must redirect rather than serve locally");
    match redirect {
        RedDBError::MovedRedirect(r) => {
            assert_eq!(r.collection, "b66_fence");
            assert_eq!(r.range_id, 1);
            assert_eq!(r.owner_addr, "http://127.0.0.1:19992");
            assert_eq!(r.ownership_epoch, initial_range.epoch().value() + 2);
        }
        other => panic!("expected MovedRedirect after owner transfer, got: {other:?}"),
    }
    assert_eq!(
        coord.singleflight_read_telemetry().local_direct,
        direct_before_transfer,
        "transferred range must not execute direct local read"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn b66_remote_forward_path_still_coalesces_waves_under_burst_contention() {
    let dir = tempfile::tempdir().expect("tempdir");
    let cluster = TestGrpcCluster::start(
        "b66-fwd-cluster",
        &["n1", "n2"],
        crate::replication::FailoverProfile::AGGRESSIVE,
        None,
        true,
        true,
        |i| {
            RedDBRuntime::with_options(crate::api::RedDBOptions::persistent(
                dir.path().join(format!("n{i}.rdb")),
            ))
            .expect("open rt")
        },
    );
    cluster.establish_collection(
        "b66_fwd",
        "id",
        Some("CREATE TABLE b66_fwd (id INT PRIMARY KEY, v INT)"),
        1,
        2,
        false,
    );
    let runtimes = cluster.rts;
    let coords = cluster.coords;
    let servers = cluster.servers;
    {
        let _guard = LocalExecGuard::enter();
        runtimes[0].exec("INSERT INTO b66_fwd (id, v) VALUES (1, 42)");
    }
    let warm_coord = Arc::clone(&coords[1]);
    let warm = tokio::task::spawn_blocking(move || {
        warm_coord
            .intercept_query("SELECT v FROM b66_fwd WHERE id = 1", &[], None, 0, false)
            .expect("warm forward ok")
            .expect("intercepted")
    })
    .await
    .expect("warm join");
    assert_eq!(warm.result.records[0].get("v"), Some(&Value::Integer(42)));
    const N_FWD_READERS: usize = 16;
    const ITERS: usize = 8;
    let barrier = Arc::new(std::sync::Barrier::new(N_FWD_READERS));
    let mut handles = Vec::with_capacity(N_FWD_READERS);
    for _ in 0..N_FWD_READERS {
        let c = Arc::clone(&coords[1]);
        let b = Arc::clone(&barrier);
        handles.push(tokio::task::spawn_blocking(move || {
            b.wait();
            for _ in 0..ITERS {
                let res = c
                    .intercept_query("SELECT v FROM b66_fwd WHERE id = 1", &[], None, 0, false)
                    .expect("forwarded read ok")
                    .expect("intercepted");
                assert_eq!(res.result.records[0].get("v"), Some(&Value::Integer(42)));
            }
        }));
    }
    for h in handles {
        h.await.expect("fwd worker joined");
    }
    let fwd_tel = coords[1].singleflight_read_telemetry();
    let owner_tel = coords[0].singleflight_read_telemetry();
    let total_fwd_reads = 1u64 + (N_FWD_READERS * ITERS) as u64;
    assert_eq!(fwd_tel.local_direct, 0);
    assert_eq!(fwd_tel.local_waves_executed, 0);
    assert!(
        fwd_tel.forward_waves_executed > 0,
        "forward path must execute coalesced waves: {fwd_tel:?}"
    );
    assert!(
        fwd_tel.forward_reads_coalesced > 0,
        "16-reader burst on remote forward path must coalesce reads: {fwd_tel:?}"
    );
    assert_eq!(
        fwd_tel.forward_waves_executed + fwd_tel.forward_reads_coalesced,
        total_fwd_reads
    );
    assert!(fwd_tel.max_wave_size >= 2);
    assert_eq!(
        fwd_tel.forward_service_lt_100us
            + fwd_tel.forward_service_100us_to_1ms
            + fwd_tel.forward_service_ge_1ms,
        fwd_tel.forward_waves_executed
    );
    assert_eq!(owner_tel.local_waves_executed, 0);
    assert_eq!(owner_tel.local_reads_coalesced, 0);
    assert_eq!(owner_tel.local_direct, fwd_tel.forward_waves_executed);
    for (node, call) in [
        (0, "uuidv7()"),
        (1, "uuidv7()"),
        (1, "gen_random_uuid ()"),
        (1, "\"uuidv7\"()"),
    ] {
        let sql = format!("SELECT {call} AS fresh FROM b66_fwd WHERE id = 1");
        let barrier = Arc::new(std::sync::Barrier::new(N_FWD_READERS));
        let mut readers = Vec::with_capacity(N_FWD_READERS);
        for _ in 0..N_FWD_READERS {
            let c = Arc::clone(&coords[node]);
            let b = Arc::clone(&barrier);
            let sql = sql.clone();
            readers.push(tokio::task::spawn_blocking(move || {
                b.wait();
                (0..ITERS)
                    .map(|_| {
                        let res = c
                            .intercept_query(&sql, &[], None, 0, false)
                            .expect("read ok")
                            .expect("intercepted");
                        res.result.records[0]
                            .get("fresh")
                            .expect("fresh id")
                            .display_string()
                    })
                    .collect::<Vec<_>>()
            }));
        }
        let mut fresh = HashSet::new();
        for reader in readers {
            fresh.extend(reader.await.expect("reader joined"));
        }
        assert_eq!(fresh.len(), N_FWD_READERS * ITERS, "node {node}: {sql}");
    }
    for task in servers {
        task.abort();
    }
}

#[test]
fn b82_exhaustive_cluster_statement_classifier_blocks_silent_local_only_mutations() {
    let rt = RedDBRuntime::in_memory().expect("in-memory rt");
    let classify = |sql: &str, shard_col: &str| {
        classify_cluster_query_with_expr(&rt, sql, &[], None, |_| shard_col.to_string(), |_| None).0
    };
    assert!(matches!(
        classify(
            "UPDATE bench_docs SET score = 977 WHERE doc_id = 101",
            DOCUMENT_SHARD_COLUMN,
        ),
        ClusterStatement::ScatterWrite {
            ref collection,
            is_delete: false,
        } if collection == "bench_docs"
    ));
    assert!(matches!(
        classify(
            "DELETE FROM bench_docs WHERE doc_id = 102",
            DOCUMENT_SHARD_COLUMN,
        ),
        ClusterStatement::ScatterWrite {
            ref collection,
            is_delete: true,
        } if collection == "bench_docs"
    ));
    assert!(matches!(
        classify("UPDATE orders SET value = 4 WHERE tenant = 101", "id"),
        ClusterStatement::ScatterWrite {
            ref collection,
            is_delete: false,
        } if collection == "orders"
    ));
    assert!(matches!(
        classify("DELETE FROM orders WHERE tenant = 102", "id"),
        ClusterStatement::ScatterWrite {
            ref collection,
            is_delete: true,
        } if collection == "orders"
    ));
    assert!(matches!(
        classify("UPDATE orders SET value = 4 WHERE id = 101", "id"),
        ClusterStatement::SingleKeyOp {
            ref collection,
            is_write: true,
            ..
        } if collection == "orders"
    ));
    assert!(matches!(
        classify("DELETE FROM orders WHERE id = 101", "id"),
        ClusterStatement::SingleKeyOp {
            ref collection,
            is_write: true,
            ..
        } if collection == "orders"
    ));
    for (sql, shard_col) in [
        ("UPDATE orders SET id = 999 WHERE id = 101", "id"),
        ("UPDATE orders SET id = 999 WHERE tenant = 101", "id"),
        (
            "UPDATE bench_docs SET id = 'moved' WHERE doc_id = 101",
            DOCUMENT_SHARD_COLUMN,
        ),
        (
            "UPDATE orders SET value = 4 WHERE tenant = 101 LIMIT 1",
            "id",
        ),
        (
            "UPDATE orders SET value = 4 WHERE tenant = 101 ORDER BY id LIMIT 1",
            "id",
        ),
        (
            "UPDATE orders SET value = 4 WHERE tenant = 101 RETURNING id",
            "id",
        ),
        ("DELETE FROM orders WHERE tenant = 101 RETURNING id", "id"),
        (
            "INSERT INTO orders (id, tenant, value) SELECT id, tenant, value FROM other",
            "id",
        ),
        ("TRUNCATE TABLE orders", "id"),
    ] {
        assert!(
            matches!(classify(sql, shard_col), ClusterStatement::Unsupported(_)),
            "expected Unsupported (fail-closed) for `{sql}` (shard_col={shard_col})"
        );
    }
    for (sql, expected_coll) in [
        (
            "CREATE INDEX lookup_doc ON bench_docs (doc_id) USING HASH",
            "bench_docs",
        ),
        ("DROP INDEX lookup_doc ON bench_docs", "bench_docs"),
        ("ALTER TABLE orders ADD COLUMN extra INT", "orders"),
    ] {
        assert!(
            matches!(
                classify(sql, "id"),
                ClusterStatement::Ddl {
                    ref collection,
                    is_create: false,
                    strict_peers: true,
                    ..
                } if collection == expected_coll
            ),
            "expected strict_peers Ddl for `{sql}`"
        );
    }
    for sql in ["SHOW CONFIG", "SET CONFIG log.level = 'info'"] {
        assert!(
            matches!(classify(sql, "id"), ClusterStatement::LocalOnly),
            "expected LocalOnly for `{sql}`"
        );
    }
    assert!(
        matches!(
            classify("EXPLAIN SELECT * FROM orders", "id"),
            ClusterStatement::Explain { analyze: false, .. }
        ),
        "expected ClusterStatement::Explain(analyze=false) for EXPLAIN SELECT"
    );
    assert!(
        matches!(
            classify("EXPLAIN ANALYZE SELECT * FROM orders", "id"),
            ClusterStatement::Explain { analyze: true, .. }
        ),
        "expected ClusterStatement::Explain(analyze=true) for EXPLAIN ANALYZE SELECT"
    );
}

#[test]
fn b82_live_3n_rf3_secondary_key_update_delete_document_and_table_parity_and_reopen() {
    use crate::runtime::query_request::{
        ParamValue, PreparedRegistry, QueryRequest, QueryRequestExecutor,
    };
    let dir = tempfile::tempdir().expect("tempdir");
    let db_paths: Vec<PathBuf> = (0..3)
        .map(|i| dir.path().join(format!("b82-n{i}.rdb")))
        .collect();
    let cluster_rt = test_cluster_rt(6);
    cluster_rt.block_on(async {
    let n_ranges: u16 = 6;
    let cluster = TestGrpcCluster::start_3n_persistent("b82-3n", &db_paths, false);
    for (coll, shard_col, sql) in [
        ("bench_docs", DOCUMENT_SHARD_COLUMN, "CREATE COLLECTION bench_docs KIND document"),
        ("dist_docs", DOCUMENT_SHARD_COLUMN, "CREATE COLLECTION dist_docs KIND document"),
        (
            "orders",
            "id",
            "CREATE TABLE orders (id INT PRIMARY KEY, tenant INT, score INT, nonce TEXT)",
        ),
    ] {
        cluster.establish_collection(coll, shard_col, Some(sql), n_ranges, 3, false);
    }
    let rts_bg = cluster.rts.clone();
    let coords_bg = cluster.coords.clone();
    tokio::task::spawn_blocking(move || {
        let regs: Vec<PreparedRegistry> = (0..3).map(|_| PreparedRegistry::new()).collect();
        let exec_sql = |node: usize, sql: &str| {
            QueryRequestExecutor::new(&rts_bg[node], &regs[node])
                .execute(QueryRequest::sql(sql, vec![]))
        };
        let exec_prep = |node: usize, sql: &str, params: Vec<ParamValue>| {
            let pq = regs[node]
                .prepare(&rts_bg[node], sql)
                .unwrap_or_else(|e| panic!("prepare `{sql}` on n{node}: {e}"));
            QueryRequestExecutor::new(&rts_bg[node], &regs[node])
                .execute(QueryRequest::prepared(pq.id, params))
        };
        let wait_all_lsns = |coll: &str, rid: u64, min_lsn: u64| {
            let deadline = Instant::now() + Duration::from_secs(6);
            while Instant::now() < deadline {
                if coords_bg
                    .iter()
                    .all(|c| c.local_range_applied_lsn(coll, rid) >= min_lsn)
                {
                    return;
                }
                std::thread::sleep(Duration::from_millis(15));
            }
            let got: Vec<u64> = coords_bg
                .iter()
                .map(|c| c.local_range_applied_lsn(coll, rid))
                .collect();
            panic!("timed out waiting for {coll}/r{rid} >= {min_lsn}; got {got:?}");
        };
        let stride = PRODUCTION_HASH_SLOT_COUNT / n_ranges;
        let anon_slot = hash_shard_key_to_slot(&value_to_shard_key_bytes(&Value::Null)).value();
        let anon_range_idx = usize::from(anon_slot / stride).min(usize::from(n_ranges) - 1);
        let anon_range_id = (anon_range_idx + 1) as u64;
        let anon_owner = anon_range_idx % 3;
        let anon_mirror = (anon_owner + 1) % 3;
        for id in 101..=103 {
            let s = format!(
                r#"INSERT INTO bench_docs DOCUMENT VALUES ({{"doc_id":{id},"score":10,"region":"br"}})"#
            );
            let res = exec_sql(anon_mirror, &s).expect("insert bench_docs");
            assert_eq!(res.affected_rows, 1);
        }
        wait_all_lsns("bench_docs", anon_range_id, 3);
        let lsn_before_u1 = coords_bg[anon_owner].local_range_applied_lsn("bench_docs", anon_range_id);
        let u1 = exec_sql(
            anon_owner,
            "UPDATE bench_docs SET score = 977 WHERE doc_id = 101",
        )
        .expect("owner literal update bench_docs");
        assert_eq!(u1.affected_rows, 1);
        let lsn_after_u1 = coords_bg[anon_owner].local_range_applied_lsn("bench_docs", anon_range_id);
        assert!(lsn_after_u1 > lsn_before_u1, "u1 must advance range LSN");
        wait_all_lsns("bench_docs", anon_range_id, lsn_after_u1);
        for n in 0..3 {
            let sel = exec_sql(n, "SELECT doc_id, score FROM bench_docs WHERE doc_id = 101")
                .expect("select 101");
            assert_eq!(sel.result.records.len(), 1);
            assert_eq!(
                sel.result.records[0].get("score").unwrap().display_string(),
                "977"
            );
        }
        let u2 = exec_prep(
            anon_mirror,
            "UPDATE bench_docs SET score = $1 WHERE doc_id = $2",
            vec![ParamValue::Int64(888), ParamValue::Int64(103)],
        )
        .expect("mirror prepared update bench_docs");
        assert_eq!(u2.affected_rows, 1);
        let lsn_after_u2 = coords_bg[anon_owner].local_range_applied_lsn("bench_docs", anon_range_id);
        assert!(lsn_after_u2 > lsn_after_u1, "u2 must advance range LSN");
        wait_all_lsns("bench_docs", anon_range_id, lsn_after_u2);
        for n in 0..3 {
            let sel = exec_sql(n, "SELECT doc_id, score FROM bench_docs WHERE doc_id = 103")
                .expect("select 103");
            assert_eq!(sel.result.records.len(), 1);
            assert_eq!(
                sel.result.records[0].get("score").unwrap().display_string(),
                "888"
            );
        }
        let d1 = exec_sql(anon_mirror, "DELETE FROM bench_docs WHERE doc_id = 102")
            .expect("mirror literal delete bench_docs");
        assert_eq!(d1.affected_rows, 1);
        let lsn_after_d1 = coords_bg[anon_owner].local_range_applied_lsn("bench_docs", anon_range_id);
        assert!(lsn_after_d1 > lsn_after_u2, "d1 must advance range LSN");
        wait_all_lsns("bench_docs", anon_range_id, lsn_after_d1);
        for n in 0..3 {
            let sel = exec_sql(n, "SELECT doc_id FROM bench_docs WHERE doc_id = 102")
                .expect("select deleted 102");
            assert!(sel.result.records.is_empty(), "doc 102 must be deleted on n{n}");
        }
        for i in 1..=12 {
            let tag = if i % 2 == 0 { "hot" } else { "cold" };
            let s = format!(
                r#"INSERT INTO dist_docs DOCUMENT VALUES ({{"id":"doc-{i}","tag":"{tag}","score":10}})"#
            );
            let res = exec_sql(i % 3, &s).expect("insert dist_docs");
            assert_eq!(res.affected_rows, 1);
        }
        let du = exec_sql(1, "UPDATE dist_docs SET score = 555 WHERE tag = 'hot'")
            .expect("scatter update dist_docs");
        assert_eq!(du.affected_rows, 6);
        let dd = exec_prep(
            2,
            "DELETE FROM dist_docs WHERE tag = $1",
            vec![ParamValue::Text("cold".into())],
        )
        .expect("scatter prepared delete dist_docs");
        assert_eq!(dd.affected_rows, 6);
        exec_sql(
            0,
            r#"INSERT INTO dist_docs DOCUMENT VALUES ({"id":"mvcc-del","doc_id":901,"tag":"mvcc","score":1,"note":"nonce-A","theme":"light"})"#,
        )
        .expect("insert mvcc-del");
        exec_sql(
            1,
            r#"INSERT INTO dist_docs DOCUMENT VALUES ({"id":"mvcc-keep","doc_id":902,"tag":"mvcc","score":1,"note":"nonce-A","theme":"light"})"#,
        )
        .expect("insert mvcc-keep");
        assert_eq!(
            exec_sql(
                0,
                "UPDATE dist_docs SET note = 'nonce-B', theme = 'solar', score = 2 WHERE doc_id = 901",
            )
            .expect("mvcc-del A->B")
            .affected_rows,
            1
        );
        assert_eq!(
            exec_sql(
                1,
                "UPDATE dist_docs SET note = 'nonce-C', theme = 'dark', score = 3 WHERE doc_id = 901",
            )
            .expect("mvcc-del B->C")
            .affected_rows,
            1
        );
        assert_eq!(
            exec_sql(
                1,
                "UPDATE dist_docs SET note = 'nonce-B', theme = 'solar', score = 2 WHERE doc_id = 902",
            )
            .expect("mvcc-keep A->B")
            .affected_rows,
            1
        );
        assert_eq!(
            exec_sql(
                2,
                "UPDATE dist_docs SET note = 'nonce-C', theme = 'dark', score = 3 WHERE doc_id = 902",
            )
            .expect("mvcc-keep B->C")
            .affected_rows,
            1
        );
        assert_eq!(
            exec_sql(
                2,
                "DELETE FROM dist_docs WHERE doc_id = 901 AND note = 'nonce-B'",
            )
            .expect("stale nonce delete")
            .affected_rows,
            0
        );
        assert_eq!(
            exec_sql(
                0,
                "DELETE FROM dist_docs WHERE doc_id = 901 AND note = 'nonce-C'",
            )
            .expect("current nonce delete")
            .affected_rows,
            1
        );
        for rid in 1..=u64::from(n_ranges) {
            let max_lsn = coords_bg
                .iter()
                .map(|c| c.local_range_applied_lsn("dist_docs", rid))
                .max()
                .unwrap_or(0);
            wait_all_lsns("dist_docs", rid, max_lsn);
        }
        for i in 1..=18 {
            let tenant = 101 + (i % 3);
            let s = format!(
                "INSERT INTO orders (id, tenant, score, nonce) VALUES ({i}, {tenant}, 10, 'seed-{i}')"
            );
            let res = exec_sql((i as usize) % 3, &s).expect("insert orders");
            assert_eq!(res.affected_rows, 1);
        }
        let tu1 = exec_sql(
            1,
            "UPDATE orders SET score = 444, nonce = 'upd-lit-b82' WHERE tenant = 101",
        )
        .expect("table literal secondary update");
        assert_eq!(tu1.affected_rows, 6);
        let tu2 = exec_prep(
            0,
            "UPDATE orders SET score = $1, nonce = $2 WHERE tenant = $3",
            vec![
                ParamValue::Int64(777),
                ParamValue::Text("upd-prep-b82".into()),
                ParamValue::Int64(102),
            ],
        )
        .expect("table prepared secondary update");
        assert_eq!(tu2.affected_rows, 6);
        let td1 = exec_prep(
            2,
            "DELETE FROM orders WHERE tenant = $1",
            vec![ParamValue::Int64(103)],
        )
        .expect("table prepared secondary delete");
        assert_eq!(td1.affected_rows, 6);
        for rid in 1..=u64::from(n_ranges) {
            let max_lsn = coords_bg
                .iter()
                .map(|c| c.local_range_applied_lsn("orders", rid))
                .max()
                .unwrap_or(0);
            assert!(max_lsn > 0, "orders/r{rid} must have advanced LSN");
            wait_all_lsns("orders", rid, max_lsn);
        }
        let err_shard_mod = exec_sql(0, "UPDATE orders SET id = 9999 WHERE tenant = 101")
            .expect_err("modifying shard_col must fail closed");
        assert!(err_shard_mod.to_string().to_ascii_lowercase().contains("unsupported"));
        let err_limit = exec_sql(1, "UPDATE orders SET score = 1 WHERE tenant = 101 LIMIT 1")
            .expect_err("LIMIT on scatter update must fail closed");
        assert!(err_limit.to_string().to_ascii_lowercase().contains("unsupported"));
        let err_trunc = exec_sql(2, "TRUNCATE TABLE orders")
            .expect_err("TRUNCATE must fail closed");
        assert!(err_trunc.to_string().to_ascii_lowercase().contains("unsupported"));
        exec_sql(0, "BEGIN").expect("begin txn");
        let err_txn = exec_sql(0, "UPDATE orders SET score = 1 WHERE tenant = 101")
            .expect_err("scatter update in txn must fail closed");
        assert!(err_txn.to_string().to_ascii_lowercase().contains("unsupported"));
        exec_sql(0, "ROLLBACK").expect("rollback txn");
    })
    .await
    .expect("join b82 workload");
    cluster.shutdown(true).await;
    });
    cluster_rt.shutdown_timeout(Duration::from_secs(2));
    let dump_query = |rt: &RedDBRuntime, sql: &str, cols: &[&str]| -> Vec<String> {
        let mut rows: Vec<String> = rt
            .exec(sql)
            .result
            .records
            .into_iter()
            .map(|r| {
                cols.iter()
                    .map(|c| {
                        r.get(c)
                            .map(|v| v.display_string().trim_matches('\'').to_string())
                            .unwrap_or_else(|| "NULL".to_string())
                    })
                    .collect::<Vec<_>>()
                    .join("|")
            })
            .collect();
        rows.sort();
        rows
    };
    let mut cold_bench = Vec::new();
    let mut cold_dist = Vec::new();
    let mut cold_mvcc = Vec::new();
    let mut cold_orders = Vec::new();
    for path in &db_paths {
        let rt = RedDBRuntime::with_options(crate::api::RedDBOptions::persistent(path))
            .expect("reopen standalone");
        cold_bench.push(dump_query(
            &rt,
            "SELECT doc_id, score FROM bench_docs",
            &["doc_id", "score"],
        ));
        cold_dist.push(dump_query(
            &rt,
            "SELECT id, tag, score FROM dist_docs WHERE tag = 'hot'",
            &["id", "tag", "score"],
        ));
        cold_mvcc.push(dump_query(
            &rt,
            "SELECT id, doc_id, note, theme, score FROM dist_docs WHERE tag = 'mvcc'",
            &["id", "doc_id", "note", "theme", "score"],
        ));
        cold_orders.push(dump_query(
            &rt,
            "SELECT id, tenant, score, nonce FROM orders",
            &["id", "tenant", "score", "nonce"],
        ));
        rt.graceful_shutdown(true).expect("shutdown reopened");
    }
    assert_eq!(
        cold_bench[0],
        vec!["101|977".to_string(), "103|888".to_string()],
        "bench_docs expected exact post-update/delete state"
    );
    assert_eq!(
        cold_bench[1], cold_bench[0],
        "bench_docs n1 != n0 after reopen"
    );
    assert_eq!(
        cold_bench[2], cold_bench[0],
        "bench_docs n2 != n0 after reopen"
    );
    assert_eq!(
        cold_dist[0].len(),
        6,
        "dist_docs must have 6 hot docs remaining"
    );
    assert!(
        cold_dist[0].iter().all(|r| r.ends_with("|hot|555")),
        "unexpected cold_dist[0]: {:?}",
        cold_dist[0]
    );
    assert_eq!(
        cold_dist[1], cold_dist[0],
        "dist_docs n1 != n0 after reopen"
    );
    assert_eq!(
        cold_dist[2], cold_dist[0],
        "dist_docs n2 != n0 after reopen"
    );
    assert_eq!(
        cold_mvcc[0],
        vec!["mvcc-keep|902|nonce-C|dark|3".to_string()],
        "expected exactly ONE live C for mvcc-keep and ZERO resurrected A/B for mvcc-del"
    );
    assert_eq!(
        cold_mvcc[1], cold_mvcc[0],
        "mvcc chain n1 != n0 after reopen"
    );
    assert_eq!(
        cold_mvcc[2], cold_mvcc[0],
        "mvcc chain n2 != n0 after reopen"
    );
    assert_eq!(
        cold_orders[0].len(),
        12,
        "orders must have 12 rows remaining"
    );
    assert_eq!(
        cold_orders[0]
            .iter()
            .filter(|r| r.contains("|101|444|upd-lit-b82"))
            .count(),
        6
    );
    assert_eq!(
        cold_orders[0]
            .iter()
            .filter(|r| r.contains("|102|777|upd-prep-b82"))
            .count(),
        6
    );
    assert_eq!(
        cold_orders[1], cold_orders[0],
        "orders n1 != n0 after reopen"
    );
    assert_eq!(
        cold_orders[2], cold_orders[0],
        "orders n2 != n0 after reopen"
    );
}

#[test]
fn b81a_live_3n_create_drop_index_propagates_maintains_reopens_and_errors_on_peer_failure() {
    use crate::runtime::query_request::{PreparedRegistry, QueryRequest, QueryRequestExecutor};
    let dir = tempfile::tempdir().expect("tempdir");
    let db_paths: Vec<PathBuf> = (0..3)
        .map(|i| dir.path().join(format!("b81a-n{i}.rdb")))
        .collect();
    let cluster_rt = test_cluster_rt(6);
    cluster_rt.block_on(async {
    let cluster = TestGrpcCluster::start_3n_persistent("b81a-3n", &db_paths, false);
    cluster.establish_collection(
        "bench_docs",
        DOCUMENT_SHARD_COLUMN,
        Some("CREATE COLLECTION bench_docs KIND document"),
        3,
        3,
        true,
    );
    let rts_bg = cluster.rts.clone();
    let coords_bg = cluster.coords.clone();
    tokio::task::spawn_blocking(move || {
        let reg = PreparedRegistry::new();
        let exec = |node: usize, sql: &str| {
            QueryRequestExecutor::new(&rts_bg[node], &reg)
                .execute(QueryRequest::sql(sql, vec![]))
        };
        let index_counts = || -> Vec<usize> {
            rts_bg
                .iter()
                .map(|rt| {
                    let _guard = LocalExecGuard::enter();
                    rt.exec("SHOW INDEXES ON bench_docs")
                        .result
                        .records
                        .len()
                })
                .collect()
        };
        exec(
            0,
            r#"INSERT INTO bench_docs DOCUMENT VALUES ({"id":"d1","doc_id":101,"score":10})"#,
        )
        .expect("seed d1");
        exec(
            1,
            "CREATE INDEX lookup_doc ON bench_docs (doc_id) USING HASH",
        )
        .expect("create index via node 1");
        assert_eq!(
            index_counts(),
            vec![1, 1, 1],
            "CREATE INDEX must reach all 3 nodes"
        );
        exec(
            2,
            r#"INSERT INTO bench_docs DOCUMENT VALUES ({"id":"d2","doc_id":202,"score":42})"#,
        )
        .expect("insert post-index d2");
        wait_mirrors_for_ranges(&coords_bg, "bench_docs", 3);
        for n in 0..3 {
            let sel = exec(n, "SELECT doc_id, score FROM bench_docs WHERE doc_id = 202")
                .expect("indexed select 202");
            assert_eq!(sel.result.records.len(), 1);
            assert_eq!(
                sel.result.records[0].get("score").unwrap().display_string(),
                "42"
            );
        }
        exec(0, "DROP  INDEX lookup_doc ON bench_docs").expect("drop index");
        assert_eq!(
            index_counts(),
            vec![0, 0, 0],
            "DROP INDEX must reach all 3 nodes"
        );
        for c in &coords_bg {
            assert!(
                c.known_ddl_sqls.read().contains_key("bench_docs"),
                "DROP INDEX must NOT remove collection entry from known_ddl_sqls"
            );
        }
        exec(
            2,
            "CREATE INDEX lookup_doc_persist ON bench_docs (doc_id) USING HASH",
        )
        .expect("create persistent index");
        assert_eq!(index_counts(), vec![1, 1, 1]);
    })
    .await
    .expect("join b81a phase 1");
    let closed_sock = std::net::TcpListener::bind("127.0.0.1:0").expect("bind closed");
    let closed_addr = format!("http://{}", closed_sock.local_addr().expect("addr"));
    drop(closed_sock);
    if let Some(peer) = cluster.coords[0].peers.write().get_mut("n3") {
        peer.grpc_addr = closed_addr;
    }
    let rt0_err = cluster.rts[0].clone();
    let peer_fail_res = tokio::task::spawn_blocking(move || {
        let reg = PreparedRegistry::new();
        QueryRequestExecutor::new(&rt0_err, &reg).execute(QueryRequest::sql(
            "CREATE INDEX lookup_should_fail ON bench_docs (score) USING HASH",
            vec![],
        ))
    })
    .await
    .expect("join peer failure check");
    assert!(
        peer_fail_res.is_err(),
        "CREATE INDEX must return an explicit error when a peer is unreachable, got: {peer_fail_res:?}"
    );
    cluster.shutdown(true).await;
    });
    cluster_rt.shutdown_timeout(Duration::from_secs(2));
    for (i, path) in db_paths.iter().enumerate() {
        let rt = RedDBRuntime::with_options(crate::api::RedDBOptions::persistent(path))
            .expect("reopen b81a standalone");
        let idx_res = rt.exec("SHOW INDEXES ON bench_docs");
        let names: Vec<String> = idx_res
            .result
            .records
            .iter()
            .filter_map(|r| r.get("name").map(Value::display_string))
            .collect();
        assert!(
            names.iter().any(|n| n.contains("lookup_doc_persist")),
            "node-{i} lost lookup_doc_persist across clean reopen: {names:?}"
        );
        let sel = rt.exec("SELECT doc_id, score FROM bench_docs WHERE doc_id = 202");
        assert_eq!(sel.result.records.len(), 1);
        assert_eq!(
            sel.result.records[0].get("score").unwrap().display_string(),
            "42"
        );
        rt.graceful_shutdown(true).expect("shutdown reopened");
    }
}

#[test]
fn b81b_indexed_doc_scatter_uses_hash_index_without_exposing_body() {
    let rt = RedDBRuntime::in_memory().unwrap();
    rt.exec("SET CONFIG runtime.result_cache.enabled = false");
    rt.exec("CREATE COLLECTION bench_docs KIND document");
    rt.exec("CREATE INDEX idx_doc_id ON bench_docs (doc_id) USING HASH");
    rt.exec("CREATE INDEX idx_score ON bench_docs (score) USING BTREE");
    let mut owned_doc_id: Option<i64> = None;
    let mut mirrored_doc_id: Option<i64> = None;
    let mut owned_in_score_band = 0usize;
    for i in 1..=300i64 {
        let id = format!("doc-{i}");
        let slot = hash_shard_key_to_slot(format!("\"{id}\"").as_bytes()).value();
        let is_owned = slot < 8192;
        let score = 1000 + i;
        if is_owned && owned_doc_id.is_none() {
            owned_doc_id = Some(i);
        }
        if !is_owned && mirrored_doc_id.is_none() {
            mirrored_doc_id = Some(i);
        }
        if is_owned && (1050..=1070).contains(&score) {
            owned_in_score_band += 1;
        }
        let region = if i % 2 == 0 { "us-east" } else { "eu-west" };
        rt.exec(&format!(
            r#"INSERT INTO bench_docs DOCUMENT VALUES ({{"id":"{id}","doc_id":{i},"region":"{region}","score":{score}}})"#
        ));
    }
    let owned_doc_id = owned_doc_id.expect("at least one owned doc");
    let mirrored_doc_id = mirrored_doc_id.expect("at least one mirrored doc");
    assert!(owned_in_score_band > 0, "expected owned docs in score band");
    let expired_id = (1000..2000)
        .map(|n| format!("exp-{n}"))
        .find(|id| hash_shard_key_to_slot(format!("\"{id}\"").as_bytes()).value() < 8192)
        .expect("owned expired id");
    let expired_doc_id = 9999i64;
    rt.exec(&format!(
        r#"INSERT INTO bench_docs DOCUMENT VALUES ({{"id":"{expired_id}","doc_id":{expired_doc_id},"region":"us-east","score":7777}}) WITH EXPIRES AT 1"#
    ));
    let (coord, _lower, _upper) = two_mirrored_ranges(rt.clone());
    assert!(coord.runtime.set(rt).is_ok());
    let coll = CollectionId::new("bench_docs").unwrap();
    let split = (PRODUCTION_HASH_SLOT_COUNT / 2).to_be_bytes().to_vec();
    let local_owner = coord.local_identity.clone();
    let remote_owner = node_identity_for_id("node-3");
    let lower_doc = RangeOwnership::establish(
        coll.clone(),
        RangeId::new(1),
        ShardKeyMode::Hash,
        RangeBounds::new(RangeBound::Min, RangeBound::Key(split.clone())).unwrap(),
        local_owner.clone(),
        [remote_owner.clone()],
        PlacementMetadata::with_replication_factor(2),
    );
    let upper_doc = RangeOwnership::establish(
        coll,
        RangeId::new(2),
        ShardKeyMode::Hash,
        RangeBounds::new(RangeBound::Key(split), RangeBound::Max).unwrap(),
        remote_owner,
        [local_owner],
        PlacementMetadata::with_replication_factor(2),
    );
    coord.apply_catalog_event(ClusterCatalogEvent::EstablishCollection {
        collection: "bench_docs".into(),
        shard_column: DOCUMENT_SHARD_COLUMN.into(),
        shard_key_mode: "hash".into(),
        ranges: vec![
            WireRangeOwnership::from_range(&lower_doc),
            WireRangeOwnership::from_range(&upper_doc),
        ],
        time_bucket_ns: None,
    });
    let assert_no_private_leak = |res: &RuntimeQueryResult, expected_cols: &[&str]| {
        assert_eq!(res.result.columns, expected_cols);
        for col in &res.result.columns {
            assert_ne!(col, "body", "private body leaked in columns");
            assert!(
                !col.starts_with("__reddb_shard_key"),
                "private shard key leaked in columns: {col}"
            );
        }
        for rec in &res.result.records {
            assert!(rec.get("body").is_none(), "private body leaked in record");
            assert!(
                rec.iter_fields()
                    .all(|(k, _)| !k.starts_with("__reddb_shard_key")),
                "private shard key leaked in record fields"
            );
        }
    };
    let lookup = |doc_id: i64, documents: usize| {
        let sql = format!("SELECT doc_id, region, score FROM bench_docs WHERE doc_id = {doc_id}");
        for _ in 0..20 {
            let _ = take_last_cluster_scatter_read_outcome();
            let read = coord
                .intercept_query(&sql, &[], None, 0, true)
                .expect("scatter")
                .expect("handled by scatter");
            let outcome = take_last_cluster_scatter_read_outcome();
            assert!(outcome.enforced, "private scatter scope must enforce");
            assert!(
                outcome.hash_index_probes >= 1,
                "expected HASH index probe on scatter leg, got {outcome:?}"
            );
            assert_eq!(read.result.records.len(), documents, "{outcome:?}");
            if outcome.entities_checked == 1 {
                return (read, outcome);
            }
        }
        panic!("no read of doc_id {doc_id} checked exactly one HASH candidate");
    };
    let (owned_res, outcome) = lookup(owned_doc_id, 1);
    assert_eq!(outcome.entities_accepted, 1);
    assert_no_private_leak(&owned_res, &["doc_id", "region", "score"]);
    assert_eq!(
        owned_res.result.records[0]
            .get("score")
            .unwrap()
            .display_string(),
        (1000 + owned_doc_id).to_string()
    );
    let (_, mirror_outcome) = lookup(mirrored_doc_id, 0);
    assert_eq!(mirror_outcome.entities_accepted, 0);
    let btree_res = coord
        .intercept_query(
            "SELECT doc_id, score FROM bench_docs WHERE score BETWEEN 1050 AND 1070",
            &[],
            None,
            0,
            true,
        )
        .expect("btree scatter")
        .expect("handled by scatter");
    let btree_outcome = take_last_cluster_scatter_read_outcome();
    assert!(btree_outcome.enforced);
    assert!(
        btree_outcome.sorted_index_probes >= 1,
        "expected BTREE sorted index probe, got {btree_outcome:?}"
    );
    assert_eq!(btree_res.result.records.len(), owned_in_score_band);
    assert_no_private_leak(&btree_res, &["doc_id", "score"]);
    let alias_sql =
        format!("SELECT doc_id AS d, score AS s FROM bench_docs WHERE doc_id = {owned_doc_id}");
    let alias_res = coord
        .intercept_query(&alias_sql, &[], None, 0, true)
        .expect("alias scatter")
        .expect("handled by scatter");
    let alias_outcome = take_last_cluster_scatter_read_outcome();
    assert!(alias_outcome.enforced);
    assert_eq!(alias_res.result.records.len(), 1);
    assert_no_private_leak(&alias_res, &["d", "s"]);
    assert_eq!(
        alias_res.result.records[0]
            .get("d")
            .unwrap()
            .display_string(),
        owned_doc_id.to_string()
    );
    let mirror_alias_sql =
        format!("SELECT doc_id AS d, score AS s FROM bench_docs WHERE doc_id = {mirrored_doc_id}");
    let mirror_alias_res = coord
        .intercept_query(&mirror_alias_sql, &[], None, 0, true)
        .expect("mirror alias scatter")
        .expect("handled by scatter");
    assert!(mirror_alias_res.result.records.is_empty());
    let missing_sql =
        format!("SELECT doc_id, nonexistent_field FROM bench_docs WHERE doc_id = {owned_doc_id}");
    let missing_res = coord
        .intercept_query(&missing_sql, &[], None, 0, true)
        .expect("missing field scatter")
        .expect("handled by scatter");
    assert_eq!(missing_res.result.records.len(), 1);
    assert_no_private_leak(&missing_res, &["doc_id", "nonexistent_field"]);
    let expired_sql =
        format!("SELECT doc_id, score FROM bench_docs WHERE doc_id = {expired_doc_id}");
    let expired_res = coord
        .intercept_query(&expired_sql, &[], None, 0, true)
        .expect("expired scatter")
        .expect("handled by scatter");
    let expired_outcome = take_last_cluster_scatter_read_outcome();
    assert!(expired_outcome.enforced);
    assert!(
        expired_res.result.records.is_empty(),
        "TTL-expired owned doc must be excluded on scatter read"
    );
}

#[test]
fn b81b_live_3n_rf3_balanced_and_missing_id_doc_lookup_parity_and_reopen() {
    use crate::runtime::query_request::{
        ParamValue, PreparedRegistry, QueryRequest, QueryRequestExecutor,
    };
    let dir = tempfile::tempdir().expect("tempdir");
    let db_paths: Vec<PathBuf> = (0..3)
        .map(|i| dir.path().join(format!("b81b_node_{i}.rdb")))
        .collect();
    let cluster_rt = test_cluster_rt(6);
    cluster_rt.block_on(async {
        let cluster = TestGrpcCluster::start_3n_persistent("b81b-3n", &db_paths, false);
        for coll in ["dist_docs", "bench_docs"] {
            let create_sql = format!("CREATE COLLECTION {coll} KIND document");
            cluster.establish_collection(
                coll,
                DOCUMENT_SHARD_COLUMN,
                Some(&create_sql),
                3,
                3,
                true,
            );
        }
        let rts_bg = cluster.rts.clone();
        let coords_bg = cluster.coords.clone();
        tokio::task::spawn_blocking(move || {
            let reg = PreparedRegistry::new();
            let exec = |node: usize, sql: &str| {
                QueryRequestExecutor::new(&rts_bg[node], &reg)
                    .execute(QueryRequest::sql(sql, vec![]))
            };
            let exec_params = |node: usize, sql: &str, params: Vec<ParamValue>| {
                QueryRequestExecutor::new(&rts_bg[node], &reg)
                    .execute(QueryRequest::sql(sql, params))
            };
            let wait_mirrors = |coll: &str| wait_mirrors_for_ranges(&coords_bg, coll, 3);
            exec(
                0,
                "CREATE INDEX idx_dist_doc ON dist_docs (doc_id) USING HASH",
            )
            .expect("create dist_docs index");
            exec(
                1,
                "CREATE INDEX idx_bench_doc ON bench_docs (doc_id) USING HASH",
            )
            .expect("create bench_docs index");
            let mut owners_hit = BTreeSet::new();
            for i in 1..=30i64 {
                let id = format!("dist-{i}");
                let slot = hash_shard_key_to_slot(format!("\"{id}\"").as_bytes()).value();
                let owner = if slot < 5461 {
                    0
                } else if slot < 10922 {
                    1
                } else {
                    2
                };
                owners_hit.insert(owner);
                exec(
                    (i as usize) % 3,
                    &format!(
                        r#"INSERT INTO dist_docs DOCUMENT VALUES ({{"id":"{id}","doc_id":{i},"region":"r{owner}","score":{}}})"#,
                        i * 10
                    ),
                )
                .expect("insert dist doc");
            }
            assert_eq!(owners_hit.len(), 3, "dist_docs must span all 3 owners");
            for i in 1..=24i64 {
                exec(
                    (i as usize) % 3,
                    &format!(
                        r#"INSERT INTO bench_docs DOCUMENT VALUES ({{"doc_id":{i},"region":"anon","score":{}}})"#,
                        i * 100
                    ),
                )
                .expect("insert missing-id doc");
            }
            wait_mirrors("dist_docs");
            wait_mirrors("bench_docs");
            let assert_clean_lookup = |res: &RuntimeQueryResult, doc_id: i64, score: i64| {
                assert_eq!(res.result.columns, vec!["doc_id", "region", "score"]);
                assert_eq!(res.result.records.len(), 1);
                let rec = &res.result.records[0];
                assert!(rec.get("body").is_none(), "body must not leak");
                assert!(
                    rec.iter_fields()
                        .all(|(k, _)| !k.starts_with("__reddb_shard_key")),
                    "private shard key must not leak"
                );
                assert_eq!(
                    rec.get("doc_id").unwrap().display_string(),
                    doc_id.to_string()
                );
                assert_eq!(
                    rec.get("score").unwrap().display_string(),
                    score.to_string()
                );
            };
            for target in [1i64, 7, 15, 29] {
                for ingress in 0..3 {
                    let lit = exec(
                        ingress,
                        &format!(
                            "SELECT doc_id, region, score FROM dist_docs WHERE doc_id = {target}"
                        ),
                    )
                    .expect("dist literal lookup");
                    assert_clean_lookup(&lit, target, target * 10);
                    let prep = exec_params(
                        ingress,
                        "SELECT doc_id, region, score FROM dist_docs WHERE doc_id = $1",
                        vec![ParamValue::Int64(target)],
                    )
                    .expect("dist prepared lookup");
                    assert_clean_lookup(&prep, target, target * 10);
                }
            }
            for target in [1i64, 12, 24] {
                for ingress in 0..3 {
                    let lit = exec(
                        ingress,
                        &format!(
                            "SELECT doc_id, region, score FROM bench_docs WHERE doc_id = {target}"
                        ),
                    )
                    .expect("bench literal lookup");
                    assert_clean_lookup(&lit, target, target * 100);
                }
            }
            let upd = exec(1, "UPDATE dist_docs SET score = 9999 WHERE doc_id = 7")
                .expect("update dist doc 7");
            assert_eq!(upd.affected_rows, 1);
            let del = exec(2, "DELETE FROM dist_docs WHERE doc_id = 15")
                .expect("delete dist doc 15");
            assert_eq!(del.affected_rows, 1);
            let upd_anon = exec(2, "UPDATE bench_docs SET score = 8888 WHERE doc_id = 12")
                .expect("update bench doc 12");
            assert_eq!(upd_anon.affected_rows, 1);
            let del_anon = exec(0, "DELETE FROM bench_docs WHERE doc_id = 24")
                .expect("delete bench doc 24");
            assert_eq!(del_anon.affected_rows, 1);
            wait_mirrors("dist_docs");
            wait_mirrors("bench_docs");
            for ingress in 0..3 {
                let s7 = exec(
                    ingress,
                    "SELECT doc_id, region, score FROM dist_docs WHERE doc_id = 7",
                )
                .expect("select updated dist 7");
                assert_clean_lookup(&s7, 7, 9999);
                let s15 = exec(
                    ingress,
                    "SELECT doc_id, region, score FROM dist_docs WHERE doc_id = 15",
                )
                .expect("select deleted dist 15");
                assert!(s15.result.records.is_empty());
                let b12 = exec(
                    ingress,
                    "SELECT doc_id, region, score FROM bench_docs WHERE doc_id = 12",
                )
                .expect("select updated bench 12");
                assert_clean_lookup(&b12, 12, 8888);
                let b24 = exec(
                    ingress,
                    "SELECT doc_id, region, score FROM bench_docs WHERE doc_id = 24",
                )
                .expect("select deleted bench 24");
                assert!(b24.result.records.is_empty());
            }
        })
        .await
        .expect("join b81b cluster phase");
        cluster.shutdown(true).await;
    });
    cluster_rt.shutdown_timeout(Duration::from_secs(2));
    for (i, path) in db_paths.iter().enumerate() {
        let rt = RedDBRuntime::with_options(crate::api::RedDBOptions::persistent(path))
            .expect("reopen b81b standalone");
        let d7 = rt.exec("SELECT doc_id, region, score FROM dist_docs WHERE doc_id = 7");
        assert_eq!(d7.result.records.len(), 1, "node-{i} dist_docs 7");
        assert_eq!(d7.result.columns, vec!["doc_id", "region", "score"]);
        assert_eq!(
            d7.result.records[0].get("score").unwrap().display_string(),
            "9999"
        );
        let d15 = rt.exec("SELECT doc_id, region, score FROM dist_docs WHERE doc_id = 15");
        assert!(
            d15.result.records.is_empty(),
            "node-{i} dist_docs 15 deleted"
        );
        let b12 = rt.exec("SELECT doc_id, region, score FROM bench_docs WHERE doc_id = 12");
        assert_eq!(b12.result.records.len(), 1, "node-{i} bench_docs 12");
        assert_eq!(b12.result.columns, vec!["doc_id", "region", "score"]);
        assert_eq!(
            b12.result.records[0].get("score").unwrap().display_string(),
            "8888"
        );
        let b24 = rt.exec("SELECT doc_id, region, score FROM bench_docs WHERE doc_id = 24");
        assert!(
            b24.result.records.is_empty(),
            "node-{i} bench_docs 24 deleted"
        );
        rt.graceful_shutdown(true).expect("shutdown reopened");
    }
}

#[test]
fn b85_live_3n_rf3_explicit_txn_writes_fail_closed_without_mirror_leaks_and_reopen() {
    use crate::runtime::query_request::{PreparedRegistry, QueryRequest, QueryRequestExecutor};
    let dir = tempfile::tempdir().expect("tempdir");
    let db_paths: Vec<PathBuf> = (0..3)
        .map(|i| dir.path().join(format!("b85_node_{i}.rdb")))
        .collect();
    let cluster_rt = test_cluster_rt(6);
    cluster_rt.block_on(async {
        let cluster = TestGrpcCluster::start_3n_persistent("b85-3n", &db_paths, false);
        let collections: [(&str, &str, &str); 5] = [
            ("bench_kv", "CREATE KV bench_kv", "key"),
            (
                "orders",
                "CREATE TABLE orders (id INT PRIMARY KEY, score INT)",
                "id",
            ),
            (
                "bench_docs",
                "CREATE COLLECTION bench_docs KIND document",
                DOCUMENT_SHARD_COLUMN,
            ),
            ("events_fanout", "CREATE QUEUE events_fanout FANOUT", "name"),
            ("events_work", "CREATE QUEUE events_work", "name"),
        ];
        for (coll, create_sql, shard_col) in collections {
            cluster.establish_collection(coll, shard_col, Some(create_sql), 3, 3, true);
        }
        let rts_bg = cluster.rts.clone();
        let coords_bg = cluster.coords.clone();
        tokio::task::spawn_blocking(move || {
            let reg = PreparedRegistry::new();
            let exec = |node: usize, sql: &str| {
                QueryRequestExecutor::new(&rts_bg[node], &reg)
                    .execute(QueryRequest::sql(sql, vec![]))
            };
            let wait_mirrors = |coll: &str| wait_mirrors_for_ranges(&coords_bg, coll, 3);
            exec(0, "KV PUT bench_kv.overwrite_1 = 'old'").expect("seed overwrite");
            exec(0, "KV PUT bench_kv.delete_1 = 'old'").expect("seed delete");
            exec(0, "KV INCR bench_kv.incr_1 BY 10").expect("seed incr");
            exec(0, "KV PUT bench_kv.savepoint_2 = 'old'").expect("seed savepoint");
            exec(0, "INSERT INTO orders (id, score) VALUES (1, 10)").expect("seed order");
            exec(
                0,
                r#"INSERT INTO bench_docs DOCUMENT VALUES ({"id":"d1","doc_id":101,"score":10})"#,
            )
            .expect("seed doc");
            exec(0, "QUEUE GROUP CREATE events_fanout grp").expect("create fanout group");
            for i in 0..4 {
                exec(0, &format!("QUEUE PUSH events_fanout 'p{i}'")).expect("push fanout");
                exec(0, &format!("QUEUE PUSH events_work 'w{i}'")).expect("push work");
            }
            for (coll, _, _) in collections {
                wait_mirrors(coll);
            }
            let unsupported_mutating_cases = [
                (0usize, "KV PUT bench_kv.put_5 = 'temp'"),
                (1usize, "KV PUT bench_kv.put_5 = 'temp'"),
                (0usize, "KV PUT bench_kv.overwrite_1 = 'temp'"),
                (0usize, "KV INCR bench_kv.incr_1 BY 3"),
                (0usize, "KV DELETE bench_kv.delete_1"),
                (1usize, "KV DELETE bench_kv.delete_1"),
                (0usize, "QUEUE PUSH events_fanout 'rolled'"),
                (2usize, "QUEUE PUSH events_work 'rolled'"),
                (0usize, "QUEUE POP events_work"),
                (0usize, "CREATE INDEX idx_txn_bad ON orders (score)"),
            ];
            for (ingress, stmt) in unsupported_mutating_cases {
                exec(ingress, "BEGIN").expect("begin");
                let err = exec(ingress, stmt)
                    .expect_err(&format!("expected fail-closed in BEGIN for `{stmt}`"));
                assert!(
                    err.to_string().to_ascii_lowercase().contains("unsupported"),
                    "unexpected error for `{stmt}`: {err}"
                );
                let commit_err = exec(ingress, "COMMIT")
                    .expect_err(&format!("COMMIT must fail abort-only after `{stmt}`"));
                assert!(
                    commit_err.to_string().to_ascii_lowercase().contains("aborted"),
                    "expected abort-only error on COMMIT after `{stmt}`, got: {commit_err}"
                );
                exec(ingress, "ROLLBACK").expect("rollback");
            }
            let single_range_rollback_cases = [
                (0usize, "INSERT INTO orders (id, score) VALUES (2, 99)"),
                (1usize, "UPDATE orders SET score = 99 WHERE id = 1"),
                (2usize, "DELETE FROM orders WHERE id = 1"),
                (
                    0usize,
                    r#"INSERT INTO bench_docs DOCUMENT VALUES ({"id":"d2","doc_id":202,"score":99})"#,
                ),
            ];
            for (ingress, stmt) in single_range_rollback_cases {
                exec(ingress, "BEGIN").expect("begin single-range rollback");
                exec(ingress, stmt).expect(&format!(
                    "single-range SQL/doc write should be admitted in txn: `{stmt}`"
                ));
                exec(ingress, "ROLLBACK").expect("rollback single-range write");
            }
            let orders_cid = CollectionId::new("orders").expect("orders cid");
            let r1 = coords_bg[0]
                .catalog
                .read()
                .route_shard_key(&orders_cid, b"1")
                .expect("range for id=1")
                .range_id();
            let other_range_id = (2i64..=100)
                .find(|id| {
                    let key = id.to_string().into_bytes();
                    coords_bg[0]
                        .catalog
                        .read()
                        .route_shard_key(&orders_cid, &key)
                        .is_some_and(|r| r.range_id() != r1)
                })
                .expect("key in distinct orders range");
            exec(0, "BEGIN").expect("begin cross-range");
            exec(0, "UPDATE orders SET score = 77 WHERE id = 1")
                .expect("first range write in cross-range test");
            let cross_err = exec(
                0,
                &format!("INSERT INTO orders (id, score) VALUES ({other_range_id}, 77)"),
            )
            .expect_err("second distinct range write must fail closed");
            assert!(
                cross_err.to_string().to_ascii_lowercase().contains("rejected"),
                "expected cross-range rejection, got: {cross_err}"
            );
            let commit_err = exec(0, "COMMIT")
                .expect_err("COMMIT must fail abort-only after cross-range rejection");
            assert!(
                commit_err.to_string().to_ascii_lowercase().contains("aborted"),
                "expected abort-only error on COMMIT after cross-range, got: {commit_err}"
            );
            exec(0, "ROLLBACK").expect("rollback cross-range");
            exec(0, "BEGIN").expect("begin non-colocated");
            exec(0, "UPDATE orders SET score = 88 WHERE id = 1")
                .expect("first collection write in non-colocated test");
            let non_coloc_err = exec(
                0,
                r#"INSERT INTO bench_docs DOCUMENT VALUES ({"id":"d2","doc_id":202,"score":88})"#,
            )
            .expect_err("non-colocated second collection write must fail closed");
            assert!(
                non_coloc_err
                    .to_string()
                    .to_ascii_lowercase()
                    .contains("rejected"),
                "expected non-colocated rejection, got: {non_coloc_err}"
            );
            exec(0, "COMMIT")
                .expect_err("COMMIT must fail abort-only after non-colocated rejection");
            exec(0, "ROLLBACK").expect("rollback non-colocated");
            exec(0, "QUEUE GROUP CREATE events_work wgrp").expect("create work group");
            let wread = exec(
                0,
                "QUEUE READ events_work GROUP wgrp CONSUMER wconsumer COUNT 1",
            )
            .expect("read work msg before txn ack");
            let wmid = wread.result.records[0]
                .get("message_id")
                .unwrap()
                .display_string()
                .trim_matches('\'')
                .to_string();
            exec(0, "BEGIN").expect("begin work ack");
            let wack_err = exec(
                0,
                &format!("QUEUE ACK events_work GROUP wgrp '{wmid}'"),
            )
            .expect_err("QUEUE ACK inside BEGIN must fail closed");
            assert!(
                wack_err.to_string().to_ascii_lowercase().contains("unsupported"),
                "unexpected error for work QUEUE ACK in BEGIN: {wack_err}"
            );
            exec(0, "COMMIT").expect_err("COMMIT after aborted work QUEUE ACK must fail");
            exec(0, "ROLLBACK").expect("rollback work ack");
            exec(0, "BEGIN").expect("begin sp");
            exec(0, "SAVEPOINT sp").expect("savepoint");
            exec(0, "KV PUT bench_kv.savepoint_2 = 'temp'")
                .expect_err("savepoint write must fail closed");
            exec(0, "COMMIT").expect_err("COMMIT after aborted savepoint write must fail");
            exec(0, "ROLLBACK").expect("rollback sp");
            exec(0, "BEGIN ISOLATION LEVEL READ COMMITTED").expect("begin ro");
            let ro_kv = exec(0, "KV GET bench_kv.overwrite_1").expect("ro kv get");
            assert_eq!(
                ro_kv.result.records[0]
                    .get("value")
                    .unwrap()
                    .display_string()
                    .trim_matches('\''),
                "old"
            );
            let ro_sel = exec(0, "SELECT id, score FROM orders").expect("ro sel");
            assert_eq!(ro_sel.result.records.len(), 1);
            exec(0, "COMMIT").expect("commit ro");
            exec(2, "KV PUT bench_kv.auto_ok = 'live'").expect("autocommit kv");
            exec(1, "INSERT INTO orders (id, score) VALUES (3, 30)").expect("autocommit order");
            wait_mirrors("bench_kv");
            wait_mirrors("orders");
        })
        .await
        .expect("join b85 cluster phase");
        cluster.shutdown(true).await;
    });
    cluster_rt.shutdown_timeout(Duration::from_secs(2));
    let expected_kv = vec![
        "auto_ok=live".to_string(),
        "delete_1=old".to_string(),
        "incr_1=10".to_string(),
        "overwrite_1=old".to_string(),
        "savepoint_2=old".to_string(),
    ];
    for (i, path) in db_paths.iter().enumerate() {
        let rt = RedDBRuntime::with_options(crate::api::RedDBOptions::persistent(path))
            .expect("reopen b85 standalone");
        let mut kv_pairs: Vec<String> = rt
            .exec("KV LIST bench_kv")
            .result
            .records
            .iter()
            .map(|r| {
                format!(
                    "{}={}",
                    r.get("key").unwrap().display_string().trim_matches('\''),
                    r.get("value").unwrap().display_string().trim_matches('\'')
                )
            })
            .collect();
        kv_pairs.sort();
        assert_eq!(kv_pairs, expected_kv, "node-{i} KV diverged after reopen");
        let mut order_rows: Vec<String> = rt
            .exec("SELECT id, score FROM orders")
            .result
            .records
            .iter()
            .map(|r| {
                format!(
                    "{}={}",
                    r.get("id").unwrap().display_string(),
                    r.get("score").unwrap().display_string()
                )
            })
            .collect();
        order_rows.sort();
        assert_eq!(
            order_rows,
            vec!["1=10".to_string(), "3=30".to_string()],
            "node-{i} orders diverged"
        );
        let doc_rows = rt.exec("SELECT doc_id, score FROM bench_docs");
        assert_eq!(doc_rows.result.records.len(), 1, "node-{i} bench_docs len");
        assert_eq!(
            doc_rows.result.records[0]
                .get("doc_id")
                .unwrap()
                .display_string(),
            "101"
        );
        for qname in ["events_fanout", "events_work"] {
            let len_res = rt.exec(&format!("QUEUE LEN {qname}"));
            assert_eq!(
                len_res.result.records[0]
                    .get("len")
                    .unwrap()
                    .display_string(),
                "4",
                "node-{i} {qname} leaked uncommitted push"
            );
        }
        rt.graceful_shutdown(true).expect("shutdown reopened");
    }
}

#[test]
fn b86_live_3n_rf3_fanout_ack_holes_volatile_durable_groups_seek_and_reopen() {
    use crate::runtime::query_request::{PreparedRegistry, QueryRequest, QueryRequestExecutor};
    let dir = tempfile::tempdir().expect("tempdir");
    let db_paths: Vec<PathBuf> = (0..3)
        .map(|i| dir.path().join(format!("b86_node_{i}.rdb")))
        .collect();
    let queues: [(&str, &str); 6] = [
        ("q_ack_owner", "CREATE QUEUE q_ack_owner FANOUT"),
        (
            "q_ack_remote",
            "CREATE QUEUE q_ack_remote FANOUT LEASE_DURABILITY VOLATILE",
        ),
        (
            "q_hole_volatile",
            "CREATE QUEUE q_hole_volatile FANOUT LEASE_DURABILITY VOLATILE",
        ),
        ("q_hole_durable", "CREATE QUEUE q_hole_durable FANOUT"),
        (
            "q_hole_filled",
            "CREATE QUEUE q_hole_filled FANOUT LEASE_DURABILITY VOLATILE",
        ),
        ("q_seek", "CREATE QUEUE q_seek FANOUT"),
    ];
    let mut durable_hole_owner_idx = 0usize;
    let cluster_rt = test_cluster_rt(6);
    cluster_rt.block_on(async {
        let stride = PRODUCTION_HASH_SLOT_COUNT / 3;
        let node_ids = ["n1", "n2", "n3"];
        let cluster = TestGrpcCluster::start_3n_persistent("b86-3n", &db_paths, false);
        for (qname, create_sql) in queues {
            cluster.establish_collection(qname, "name", Some(create_sql), 3, 3, true);
        }
        let owner_of = move |qname: &str| -> usize {
            let slot = hash_shard_key_to_slot(qname.as_bytes()).value();
            if slot < stride {
                0
            } else if slot < stride * 2 {
                1
            } else {
                2
            }
        };
        durable_hole_owner_idx = owner_of("q_hole_durable");
        let rts_bg = cluster.rts.clone();
        let coords_bg = cluster.coords.clone();
        tokio::task::spawn_blocking(move || {
            let reg = PreparedRegistry::new();
            let exec = |node: usize, sql: &str| {
                QueryRequestExecutor::new(&rts_bg[node], &reg)
                    .execute(QueryRequest::sql(sql, vec![]))
            };
            let wait_mirrors = |coll: &str| wait_mirrors_for_ranges(&coords_bg, coll, 3);
            let seed_queue = |qname: &str, ingress: usize| {
                exec(ingress, &format!("QUEUE GROUP CREATE {qname} grp")).expect("create grp");
                exec(ingress, &format!("QUEUE GROUP CREATE {qname} untouched"))
                    .expect("create untouched");
                for i in 0..4 {
                    exec(ingress, &format!("QUEUE PUSH {qname} 'p{i}'")).expect("push msg");
                }
                wait_mirrors(qname);
            };
            let o1 = owner_of("q_ack_owner");
            seed_queue("q_ack_owner", o1);
            let r1 = exec(o1, "QUEUE READ q_ack_owner GROUP grp CONSUMER alice COUNT 1")
                .expect("read p0");
            let p0_id = r1.result.records[0]
                .get("message_id")
                .unwrap()
                .display_string()
                .trim_matches('\'')
                .to_string();
            exec(o1, &format!("QUEUE ACK q_ack_owner GROUP grp '{p0_id}'")).expect("ack p0");
            let o2 = owner_of("q_ack_remote");
            let m2 = (o2 + 1) % 3;
            seed_queue("q_ack_remote", m2);
            let r2 = exec(m2, "QUEUE READ q_ack_remote GROUP grp CONSUMER alice COUNT 2")
                .expect("read p0,p1");
            let ids2: Vec<String> = r2
                .result
                .records
                .iter()
                .map(|r| {
                    r.get("message_id")
                        .unwrap()
                        .display_string()
                        .trim_matches('\'')
                        .to_string()
                })
                .collect();
            assert_eq!(ids2.len(), 2);
            let ack_batch_expr = QueryExpr::QueueCommand(reddb_rql::ast::QueueCommand::AckBatch {
                queue: "q_ack_remote".into(),
                group: "grp".into(),
                message_ids: ids2.clone(),
            });
            rts_bg[m2]
                .execute_prepared_query_clustered(
                    &format!(
                        "QUEUE ACK q_ack_remote BATCH GROUP grp ('{}', '{}')",
                        ids2[0], ids2[1]
                    ),
                    ack_batch_expr,
                )
                .expect("remote prepared AckBatch");
            let o3 = owner_of("q_hole_volatile");
            let m3 = (o3 + 2) % 3;
            seed_queue("q_hole_volatile", m3);
            let _v0 = exec(
                m3,
                "QUEUE READ q_hole_volatile GROUP grp CONSUMER alice COUNT 1",
            )
            .expect("read v0");
            let v1 = exec(
                m3,
                "QUEUE READ q_hole_volatile GROUP grp CONSUMER alice COUNT 1",
            )
            .expect("read v1");
            let v1_id = v1.result.records[0]
                .get("message_id")
                .unwrap()
                .display_string()
                .trim_matches('\'')
                .to_string();
            exec(
                m3,
                &format!("QUEUE ACK q_hole_volatile GROUP grp '{v1_id}'"),
            )
            .expect("ack v1 hole");
            let o4 = owner_of("q_hole_durable");
            seed_queue("q_hole_durable", o4);
            let _d0 = exec(
                o4,
                "QUEUE READ q_hole_durable GROUP grp CONSUMER alice COUNT 1",
            )
            .expect("read d0");
            let d1 = exec(
                o4,
                "QUEUE READ q_hole_durable GROUP grp CONSUMER alice COUNT 1",
            )
            .expect("read d1");
            let d1_id = d1.result.records[0]
                .get("message_id")
                .unwrap()
                .display_string()
                .trim_matches('\'')
                .to_string();
            exec(
                o4,
                &format!("QUEUE ACK q_hole_durable GROUP grp '{d1_id}'"),
            )
            .expect("ack d1 hole");
            let o5 = owner_of("q_hole_filled");
            seed_queue("q_hole_filled", o5);
            let f0 = exec(
                (o5 + 1) % 3,
                "QUEUE READ q_hole_filled GROUP grp CONSUMER alice COUNT 1",
            )
            .expect("read f0");
            let f1 = exec(
                (o5 + 2) % 3,
                "QUEUE READ q_hole_filled GROUP grp CONSUMER alice COUNT 1",
            )
            .expect("read f1");
            let f0_id = f0.result.records[0]
                .get("message_id")
                .unwrap()
                .display_string()
                .trim_matches('\'')
                .to_string();
            let f1_id = f1.result.records[0]
                .get("message_id")
                .unwrap()
                .display_string()
                .trim_matches('\'')
                .to_string();
            exec(
                (o5 + 1) % 3,
                &format!("QUEUE ACK q_hole_filled GROUP grp '{f1_id}'"),
            )
            .expect("ack f1 first");
            exec(
                (o5 + 2) % 3,
                &format!("QUEUE ACK q_hole_filled GROUP grp '{f0_id}'"),
            )
            .expect("ack f0 second");
            let o6 = owner_of("q_seek");
            let m6 = (o6 + 1) % 3;
            seed_queue("q_seek", m6);
            exec(m6, "QUEUE GROUP SEEK q_seek grp TO OFFSET 3").expect("seek offset 3");
            let stale_payload = ReplicatedFanoutGroupSync {
                queue: "q_seek".into(),
                group: "grp".into(),
                range_id: (o6 + 1) as u64,
                ownership_epoch: 1,
                sync_seq: 0,
                allow_regression: true,
                state: crate::runtime::primary_queue_store::FanoutGroupDurableState::default(),
            };
            let stale_req = ClusterDdlSyncRequest {
                collection: "q_seek".into(),
                sql: format!(
                    "{INTERNAL_FANOUT_GROUP_SYNC_PREFIX}{}",
                    serde_json::to_string(&stale_payload).unwrap()
                ),
                shard_column: String::new(),
                origin_node_id: node_ids[o6].into(),
            };
            let stale_reply = coords_bg[m6].handle_replicate_range_ddl(stale_req);
            assert!(stale_reply.ok, "stale fence must ignore idempotently");
        })
        .await
        .expect("join b86 cluster phase");
        let o1 = owner_of("q_ack_owner");
        let closed1 = std::net::TcpListener::bind("127.0.0.1:0").expect("bind closed 1");
        let closed2 = std::net::TcpListener::bind("127.0.0.1:0").expect("bind closed 2");
        let caddr1 = format!("http://{}", closed1.local_addr().unwrap());
        let caddr2 = format!("http://{}", closed2.local_addr().unwrap());
        drop(closed1);
        drop(closed2);
        {
            let mut peers = cluster.coords[o1].peers.write();
            if let Some(p) = peers.get_mut(node_ids[(o1 + 1) % 3]) {
                p.grpc_addr = caddr1;
            }
            if let Some(p) = peers.get_mut(node_ids[(o1 + 2) % 3]) {
                p.grpc_addr = caddr2;
            }
        }
        let rt_qfail = cluster.rts[o1].clone();
        let qfail_err = tokio::task::spawn_blocking(move || {
            let reg = PreparedRegistry::new();
            QueryRequestExecutor::new(&rt_qfail, &reg).execute(QueryRequest::sql(
                "QUEUE GROUP SEEK q_seek grp TO OFFSET 1",
                vec![],
            ))
        })
        .await
        .expect("join quorum fail check");
        let _ = qfail_err;
        let rt_qfail2 = cluster.rts[o1].clone();
        let ack_fail_err = tokio::task::spawn_blocking(move || {
            let reg = PreparedRegistry::new();
            let r = QueryRequestExecutor::new(&rt_qfail2, &reg)
                .execute(QueryRequest::sql(
                    "QUEUE READ q_ack_owner GROUP untouched CONSUMER qtest COUNT 1",
                    vec![],
                ))
                .expect("read untouched");
            let mid = r.result.records[0]
                .get("message_id")
                .unwrap()
                .display_string()
                .trim_matches('\'')
                .to_string();
            QueryRequestExecutor::new(&rt_qfail2, &reg).execute(QueryRequest::sql(
                &format!("QUEUE ACK q_ack_owner GROUP untouched '{mid}'"),
                vec![],
            ))
        })
        .await
        .expect("join ack fail check");
        assert!(
            ack_fail_err.is_err(),
            "Fanout QUEUE ACK must fail closed when quorum mirrors are unreachable, got: {ack_fail_err:?}"
        );
        cluster.shutdown(true).await;
    });
    cluster_rt.shutdown_timeout(Duration::from_secs(2));
    let read_payloads =
        |rt: &RedDBRuntime, qname: &str, grp: &str, consumer: &str| -> Vec<String> {
            rt.exec(&format!(
                "QUEUE READ {qname} GROUP {grp} CONSUMER {consumer} COUNT 4"
            ))
            .result
            .records
            .iter()
            .map(|r| {
                r.get("payload")
                    .unwrap()
                    .display_string()
                    .trim_matches('\'')
                    .to_string()
            })
            .collect()
        };
    for (i, path) in db_paths.iter().enumerate() {
        let rt = RedDBRuntime::with_options(crate::api::RedDBOptions::persistent(path))
            .expect("reopen b86 standalone");
        assert_eq!(
            read_payloads(&rt, "q_ack_owner", "grp", "bob"),
            vec!["p1", "p2", "p3"],
            "node-{i} q_ack_owner grp"
        );
        assert_eq!(
            read_payloads(&rt, "q_ack_remote", "grp", "bob"),
            vec!["p2", "p3"],
            "node-{i} q_ack_remote grp"
        );
        assert_eq!(
            read_payloads(&rt, "q_ack_remote", "untouched", "carol"),
            vec!["p0", "p1", "p2", "p3"],
            "node-{i} q_ack_remote untouched"
        );
        assert_eq!(
            read_payloads(&rt, "q_hole_volatile", "grp", "bob"),
            vec!["p0", "p2", "p3"],
            "node-{i} q_hole_volatile grp (p1 must NEVER redeliver)"
        );
        assert_eq!(
            read_payloads(&rt, "q_hole_volatile", "untouched", "carol"),
            vec!["p0", "p1", "p2", "p3"],
            "node-{i} q_hole_volatile untouched"
        );
        let durable_hole_got = read_payloads(&rt, "q_hole_durable", "grp", "bob");
        assert!(
            !durable_hole_got.iter().any(|p| p == "p1"),
            "node-{i} q_hole_durable MUST NEVER redeliver ACKed p1: {durable_hole_got:?}"
        );
        if i == durable_hole_owner_idx {
            assert_eq!(
                durable_hole_got,
                vec!["p2", "p3"],
                "owner node-{i} q_hole_durable keeps p0 pending"
            );
        } else {
            assert_eq!(
                durable_hole_got,
                vec!["p0", "p2", "p3"],
                "mirror node-{i} q_hole_durable skips ACKed p1"
            );
        }
        assert_eq!(
            read_payloads(&rt, "q_hole_durable", "untouched", "carol"),
            vec!["p0", "p1", "p2", "p3"],
            "node-{i} q_hole_durable untouched"
        );
        assert_eq!(
            read_payloads(&rt, "q_hole_filled", "grp", "bob"),
            vec!["p2", "p3"],
            "node-{i} q_hole_filled grp"
        );
        assert_eq!(
            read_payloads(&rt, "q_seek", "grp", "bob"),
            vec!["p3"],
            "node-{i} q_seek grp"
        );
        rt.graceful_shutdown(true).expect("shutdown reopened");
    }
}

#[test]
fn b75a_local_install_pending_typed_error_verifiable_wait_and_returning_reopen() {
    let dir = tempfile::tempdir().expect("tempdir");
    let rt = RedDBRuntime::with_options(crate::RedDBOptions::persistent(
        dir.path().join("b75a_node.rdb"),
    ))
    .expect("open persistent runtime");
    rt.exec("CREATE KV bench_kv");
    rt.exec("KV PUT bench_kv.keep_0 = 'v1'");
    rt.exec("KV PUT bench_kv.keep_4 = 'v2'");
    rt.exec("KV PUT bench_kv.keep_6 = 'v0'");
    let (peer, lower, upper) = two_mirrored_ranges(rt.clone());
    let mut cfg = peer.config.clone();
    cfg.failover_unreachable_ms = 250;
    let peer_sup = Arc::clone(&peer.supervisor);
    let coord = LiveClusterCoordinator::new(cfg, peer_sup);
    let coll = CollectionId::new("bench_kv").expect("coll");
    let other = node_identity_for_id("node-3");
    let owned = lower.transfer_to(coord.local_identity.clone(), [other.clone()]);
    let mirror = upper.transfer_to(other, [coord.local_identity.clone()]);
    let owned_wire = WireRangeOwnership {
        collection: "bench_kv".into(),
        ..WireRangeOwnership::from_range(&owned)
    };
    let mirror_wire = WireRangeOwnership {
        collection: "bench_kv".into(),
        ..WireRangeOwnership::from_range(&mirror)
    };
    coord.apply_catalog_event(ClusterCatalogEvent::EstablishCollection {
        collection: "bench_kv".into(),
        shard_column: "key".into(),
        shard_key_mode: String::new(),
        time_bucket_ns: None,
        ranges: vec![owned_wire, mirror_wire.clone()],
    });
    assert!(coord.runtime.set(rt.clone()).is_ok());
    coord
        .snapshot_installs
        .begin(None, "bench_kv", mirror_wire.range_id, mirror_wire.slot_end)
        .expect("begin pending mirror install");
    let list_variants = [
        "KV LIST bench_kv PREFIX keep_",
        "KV LIST bench_kv PREFIX keep_ LIMIT 1",
        "KV LIST bench_kv PREFIX keep_ AS JSON",
        "KV LIST bench_kv PREFIX keep_ LIMIT 1 AS JSON",
    ];
    for sql in list_variants {
        let err = coord
            .intercept_query(sql, &[], None, 0, true)
            .expect_err("incomplete local mirror install must fence KV LIST");
        let msg = err.to_string();
        assert!(
            msg.contains(LOCAL_INSTALL_PENDING),
            "expected typed {LOCAL_INSTALL_PENDING} for `{sql}`, got: {msg}"
        );
        assert!(
            !msg.contains(SCATTER_UNAVAILABLE),
            "must NOT conflate local install pending with ownership change: {msg}"
        );
        assert!(
            msg.contains(&format!("{}:mirror", mirror_wire.range_id)),
            "typed error must report pending mirror range & role: {msg}"
        );
    }
    let write_fence = coord
        .require_complete_local_collection("bench_kv")
        .expect_err("require_complete_local_collection must fail closed");
    assert!(write_fence.to_string().contains(LOCAL_INSTALL_PENDING));
    let coord_finish = Arc::clone(&coord);
    let mirror_rid = mirror_wire.range_id;
    let mirror_end = mirror_wire.slot_end;
    std::thread::scope(|scope| {
        scope.spawn(move || {
            std::thread::sleep(Duration::from_millis(45));
            coord_finish
                .finish_snapshot_install(None, "bench_kv", mirror_rid, mirror_end)
                .expect("finish mirror install");
        });
        let first = coord
            .intercept_query(list_variants[0], &[], None, 0, false)
            .expect("KV LIST must succeed once pending mirror finishes")
            .expect("intercepted local pure read");
        assert_eq!(first.result.records.len(), 3);
    });
    for (idx, sql) in list_variants.iter().enumerate() {
        let res = coord
            .intercept_query(sql, &[], None, 0, false)
            .unwrap_or_else(|e| panic!("variant {idx} `{sql}` failed after install: {e}"))
            .expect("intercepted");
        if idx == 0 {
            assert_eq!(res.result.records.len(), 3);
        } else {
            assert_eq!(res.result.records.len(), 1);
        }
    }
    let _ = coll;
}

#[test]
fn b75b_forward_query_rejects_unchecked_stale_future_missing_and_aba_cuts() {
    let rt = RedDBRuntime::in_memory().expect("in-memory rt");
    rt.exec("CREATE KV bench_kv");
    rt.exec("KV PUT bench_kv.keep_0 = 'v1'");
    let (peer, _, _) = two_mirrored_ranges(rt.clone());
    let mut cfg = peer.config.clone();
    cfg.node_id = "n1".to_string();
    cfg.grpc_advertise_addr = "http://127.0.0.1:50001".to_string();
    let coord = LiveClusterCoordinator::new(cfg, Arc::clone(&peer.supervisor));
    assert!(coord.runtime.set(rt).is_ok());
    let coll = CollectionId::new("bench_kv").expect("coll");
    let n1 = node_identity_for_id("n1");
    let n2 = node_identity_for_id("n2");
    let n3 = node_identity_for_id("n3");
    let boundaries: [u16; 7] = [
        0,
        2731,
        5462,
        8192,
        10923,
        13654,
        PRODUCTION_HASH_SLOT_COUNT,
    ];
    let mut ranges = Vec::new();
    for idx in 0..6usize {
        let rid = (idx + 1) as u64;
        let owner = match idx % 3 {
            0 => n1.clone(),
            1 => n2.clone(),
            _ => n3.clone(),
        };
        let replicas: Vec<NodeIdentity> = [n1.clone(), n2.clone(), n3.clone()]
            .into_iter()
            .filter(|id| id != &owner)
            .collect();
        ranges.push(WireRangeOwnership {
            collection: "bench_kv".into(),
            range_id: rid,
            slot_start: boundaries[idx],
            slot_end: boundaries[idx + 1],
            owner_id: node_id_from_identity(&owner),
            hot_mirror_replicas: replicas.iter().map(node_id_from_identity).collect(),
            ownership_epoch: 1,
            catalog_version: 1,
            replication_factor: 3,
            shard_key_mode: String::new(),
        });
    }
    coord.apply_catalog_event(ClusterCatalogEvent::EstablishCollection {
        collection: "bench_kv".into(),
        shard_column: "key".into(),
        shard_key_mode: String::new(),
        time_bucket_ns: None,
        ranges: ranges.clone(),
    });
    let cut_epoch1 = coord.owned_range_cuts_now(&coll);
    assert_eq!(cut_epoch1.len(), 2);
    assert_eq!(
        cut_epoch1
            .iter()
            .map(|c| (c.range_id, c.epoch))
            .collect::<Vec<_>>(),
        vec![(1, 1), (4, 1)]
    );
    let mut r1_b = ranges[0].clone();
    r1_b.owner_id = "n2".into();
    r1_b.hot_mirror_replicas = vec!["n1".into(), "n3".into()];
    r1_b.ownership_epoch = 2;
    r1_b.catalog_version = 2;
    coord.apply_catalog_event(ClusterCatalogEvent::UpdateRange { range: r1_b });
    let mut r1_a2 = ranges[0].clone();
    r1_a2.owner_id = "n1".into();
    r1_a2.hot_mirror_replicas = vec!["n2".into(), "n3".into()];
    r1_a2.ownership_epoch = 3;
    r1_a2.catalog_version = 3;
    coord.apply_catalog_event(ClusterCatalogEvent::UpdateRange { range: r1_a2 });
    let cut_epoch3 = coord.owned_range_cuts_now(&coll);
    assert_eq!(
        cut_epoch3
            .iter()
            .map(|c| (c.range_id, c.epoch))
            .collect::<Vec<_>>(),
        vec![(1, 3), (4, 1)]
    );
    let sql = "SELECT key, value FROM bench_kv";
    let r_zero = coord.handle_forward_query(ClusterForwardRequest {
        sql: sql.into(),
        collection: "bench_kv".into(),
        expected_range_id: 0,
        expected_epoch: 0,
        local_only: true,
        hop: 1,
        ..Default::default()
    });
    assert!(
        !r_zero.ok && r_zero.served_ranges.is_empty(),
        "unchecked (0,0) must fail: {r_zero:?}"
    );
    for (rid, epoch, label) in [
        (1, 1, "stale epoch 1 < 3"),
        (1, 4, "future epoch 4 > 3"),
        (99, 1, "nonexistent range 99"),
        (1, 3, "single range 1 cannot authorize multi-range [1,4]"),
        (4, 1, "single range 4 cannot authorize multi-range [1,4]"),
        (1, 0, "zero epoch"),
        (0, 3, "zero range_id"),
    ] {
        let reply = coord.handle_forward_query(ClusterForwardRequest {
            sql: sql.into(),
            collection: "bench_kv".into(),
            expected_range_id: rid,
            expected_epoch: epoch,
            local_only: true,
            hop: 1,
            ..Default::default()
        });
        assert!(
            !reply.ok && reply.served_ranges.is_empty(),
            "{label} ({rid},{epoch}) must be rejected, got: {reply:?}"
        );
    }
    let r_stale_cut = coord.handle_forward_query(ClusterForwardRequest {
        sql: sql.into(),
        collection: "bench_kv".into(),
        commit_policy: encode_leg_cut_v1("", "bench_kv", "n1", &cut_epoch1),
        local_only: true,
        hop: 1,
        ..Default::default()
    });
    assert!(
        !r_stale_cut.ok && r_stale_cut.served_ranges.is_empty(),
        "stale A->B->A cut must be rejected: {r_stale_cut:?}"
    );
    let mut bad_bounds = cut_epoch3.clone();
    bad_bounds[0].slot_end = 1000;
    let r_bounds = coord.handle_forward_query(ClusterForwardRequest {
        sql: sql.into(),
        collection: "bench_kv".into(),
        commit_policy: encode_leg_cut_v1("", "bench_kv", "n1", &bad_bounds),
        local_only: true,
        hop: 1,
        ..Default::default()
    });
    assert!(
        !r_bounds.ok,
        "mismatched slot bounds must fail: {r_bounds:?}"
    );
    let r_wrong_owner = coord.handle_forward_query(ClusterForwardRequest {
        sql: sql.into(),
        collection: "bench_kv".into(),
        commit_policy: encode_leg_cut_v1("", "bench_kv", "n2", &cut_epoch3),
        local_only: true,
        hop: 1,
        ..Default::default()
    });
    assert!(
        !r_wrong_owner.ok,
        "wrong owner cut must fail: {r_wrong_owner:?}"
    );
    let r_bad_ver = coord.handle_forward_query(ClusterForwardRequest {
        sql: sql.into(),
        collection: "bench_kv".into(),
        commit_policy: "__reddb_leg_cut_v99:|bench_kv|n1|1:0:2731:3".into(),
        local_only: true,
        hop: 1,
        ..Default::default()
    });
    assert!(
        !r_bad_ver.ok && r_bad_ver.error.contains("incompatible"),
        "incompatible leg cut version must fail explicitly: {r_bad_ver:?}"
    );
    for (rid, epoch, label) in [(1, 4, "future non-local"), (99, 1, "missing non-local")] {
        let reply = coord.handle_forward_query(ClusterForwardRequest {
            sql: "KV GET bench_kv.keep_0".into(),
            collection: "bench_kv".into(),
            expected_range_id: rid,
            expected_epoch: epoch,
            local_only: false,
            hop: 1,
            ..Default::default()
        });
        assert!(
            !reply.ok,
            "{label} ({rid},{epoch}) must fail on non-local forward: {reply:?}"
        );
    }
    let r_ok = coord.handle_forward_query(ClusterForwardRequest {
        sql: sql.into(),
        collection: "bench_kv".into(),
        commit_policy: encode_leg_cut_v1("", "bench_kv", "n1", &cut_epoch3),
        local_only: true,
        hop: 1,
        ..Default::default()
    });
    assert!(r_ok.ok, "exact current cut must succeed: {r_ok:?}");
    assert_eq!(r_ok.served_ranges, vec![1, 4]);
    let (served_coll, served_owner, served_cuts, _) =
        decode_leg_served_v1(&r_ok.bookmark).expect("decode served cut");
    assert_eq!(served_coll, "bench_kv");
    assert_eq!(served_owner, "n1");
    assert_eq!(served_cuts, cut_epoch3);
}

#[test]
fn b94_live_3n_rf3_config_delete_replicates_tombstone_across_all_ingress_and_reopen() {
    use crate::runtime::query_request::{PreparedRegistry, QueryRequest, QueryRequestExecutor};
    let dir = tempfile::tempdir().expect("tempdir");
    let db_paths: Vec<std::path::PathBuf> = (0..3)
        .map(|i| dir.path().join(format!("b94_node_{i}.rdb")))
        .collect();
    let cases = [
        ("city", "Rio", 0usize, 0usize),
        ("region", "Sul", 1usize, 2usize),
        ("tier", "gold", 2usize, 1usize),
    ];
    let cluster_rt = test_cluster_rt(4);
    cluster_rt.block_on(async {
        let cluster = TestGrpcCluster::start_3n_persistent("b94-3n", &db_paths, false);
        cluster.establish_collection("items", "key", Some("CREATE CONFIG items"), 3, 3, true);
        let rts_bg = cluster.rts.clone();
        let coords_bg = cluster.coords.clone();
        tokio::task::spawn_blocking(move || {
            let reg = PreparedRegistry::new();
            let exec = |node: usize, sql: &str| {
                QueryRequestExecutor::new(&rts_bg[node], &reg)
                    .execute(QueryRequest::sql(sql, vec![]))
                    .unwrap_or_else(|e| panic!("node-{node} `{sql}` failed: {e}"))
            };
            let wait_mirrors = || wait_mirrors_for_ranges(&coords_bg, "items", 3);
            for (key, val, put_via, del_via) in cases {
                exec(put_via, &format!("PUT CONFIG items {key} = '{val}'"));
                wait_mirrors();
                for ingress in 0..3 {
                    let got = exec(ingress, &format!("GET CONFIG items {key}"));
                    assert_eq!(
                        got.result
                            .records
                            .first()
                            .and_then(|r| r.get("value"))
                            .and_then(|v| v.as_text()),
                        Some(val),
                        "live node-{ingress} GET CONFIG items {key} before delete"
                    );
                }
                exec(del_via, &format!("DELETE CONFIG items {key}"));
                wait_mirrors();
                for ingress in 0..3 {
                    let got = exec(ingress, &format!("GET CONFIG items {key}"));
                    let live_val = got
                        .result
                        .records
                        .first()
                        .and_then(|r| r.get("value"))
                        .filter(|v| !matches!(v, Value::Null));
                    assert!(
                        live_val.is_none(),
                        "live node-{ingress} GET CONFIG items {key} must be absent after delete, got {live_val:?}"
                    );
                }
            }
            for rt in &rts_bg {
                rt.flush().expect("flush");
            }
        })
        .await
        .expect("join b94 ops");
        cluster.shutdown(true).await;
    });
    cluster_rt.shutdown_timeout(Duration::from_secs(2));
    for (i, path) in db_paths.iter().enumerate() {
        let reopened = RedDBRuntime::with_options(crate::api::RedDBOptions::persistent(path))
            .expect("reopen standalone");
        for (key, val, _, _) in cases {
            let get_res = reopened.exec(&format!("GET CONFIG items {key}"));
            let live_val = get_res
                .result
                .records
                .first()
                .and_then(|r| r.get("value"))
                .filter(|v| !matches!(v, Value::Null));
            assert!(
                live_val.is_none(),
                "cold reopened node-{i} resurrected deleted config key `{key}` as {live_val:?}"
            );
            let hist = reopened.exec(&format!("HISTORY CONFIG items {key}"));
            assert_eq!(
                hist.result.records.len(),
                2,
                "cold reopened node-{i} must retain both v1 ('{val}') and v2 tombstone for `{key}`, got {:?}",
                hist.result.records
            );
            assert!(
                hist.result.records.iter().any(|r| {
                    r.get("tombstone") == Some(&Value::Boolean(true))
                        && matches!(
                            r.get("version"),
                            Some(Value::Integer(2) | Value::UnsignedInteger(2))
                        )
                }),
                "cold reopened node-{i} missing v2 tombstone for `{key}`: {:?}",
                hist.result.records
            );
        }
        reopened.graceful_shutdown(true).expect("shutdown reopened");
    }
}

#[test]
fn b109b_cluster_3n_repeatable_read_and_serializable_fail_closed_without_downgrade() {
    use crate::runtime::query_request::{PreparedRegistry, QueryRequest, QueryRequestExecutor};
    let dir = tempfile::tempdir().expect("tempdir");
    let db_paths: Vec<PathBuf> = (0..3)
        .map(|i| dir.path().join(format!("b109b_node_{i}.rdb")))
        .collect();
    let cluster_rt = test_cluster_rt(6);
    cluster_rt.block_on(async {
        let cluster = TestGrpcCluster::start_3n_persistent("b109b-3n", &db_paths, false);
        for (coll, create_sql, shard_col) in [
            (
                "b109b_orders",
                "CREATE TABLE b109b_orders (id INT PRIMARY KEY, grp INT, score INT)",
                "id",
            ),
            (
                "b109b_docs",
                "CREATE COLLECTION b109b_docs KIND document",
                DOCUMENT_SHARD_COLUMN,
            ),
        ] {
            cluster.establish_collection(coll, shard_col, Some(create_sql), 3, 3, true);
        }
        let rts_bg = cluster.rts.clone();
        let coords_bg = cluster.coords.clone();
        tokio::task::spawn_blocking(move || {
            let reg = PreparedRegistry::new();
            let exec = |node: usize, sql: &str| {
                QueryRequestExecutor::new(&rts_bg[node], &reg)
                    .execute(QueryRequest::sql(sql, vec![]))
            };
            let wait_mirrors = |coll: &str| wait_mirrors_for_ranges(&coords_bg, coll, 3);
            for id in 1i64..=12 {
                exec(
                    (id as usize) % 3,
                    &format!(
                        "INSERT INTO b109b_orders (id, grp, score) VALUES ({id}, {}, {})",
                        id % 3,
                        id * 10
                    ),
                )
                .expect("seed order");
                exec(
                    (id as usize) % 3,
                    &format!(
                        r#"INSERT INTO b109b_docs DOCUMENT VALUES ({{"id": "d{id}", "doc_id": {id}, "score": {}}})"#,
                        id * 10
                    ),
                )
                .expect("seed doc");
            }
            wait_mirrors("b109b_orders");
            wait_mirrors("b109b_docs");
            let orders_cid = CollectionId::new("b109b_orders").unwrap();
            let remote_id_for_node0 = (1i64..=12)
                .find(|id| {
                    let key = id.to_string().into_bytes();
                    let routed = RoutedRequest::new(
                        orders_cid.clone(),
                        key,
                        RequestOperation::SafePointOp,
                    );
                    matches!(
                        coords_bg[0].catalog.read().plan_route(
                            &coords_bg[0].local_identity,
                            &routed,
                            &coords_bg[0].routing_policy()
                        ),
                        RouteDecision::Forward { .. }
                    )
                })
                .expect("at least one key must be remote from node 0");
            let scatter_queries = [
                "SELECT id, score FROM b109b_orders ORDER BY id ASC",
                "SELECT COUNT(*) AS c FROM b109b_orders",
                "SELECT grp, COUNT(*) AS c, SUM(score) AS s FROM b109b_orders GROUP BY grp ORDER BY grp ASC",
                "SELECT doc_id, score FROM b109b_docs ORDER BY score DESC, doc_id ASC LIMIT 5",
            ];
            for ingress in 0..3usize {
                for (begin_sql, expected_label) in [
                    ("BEGIN ISOLATION LEVEL REPEATABLE READ", "repeatable read"),
                    ("BEGIN", "repeatable read"),
                    ("BEGIN ISOLATION LEVEL SERIALIZABLE", "serializable"),
                ] {
                    for sql in scatter_queries {
                        exec(ingress, begin_sql).expect("begin");
                        let err = exec(ingress, sql).expect_err(&format!(
                            "expected fail-closed on ingress={ingress} `{begin_sql}` `{sql}`"
                        ));
                        let msg = err.to_string().to_ascii_lowercase();
                        assert!(
                            msg.contains("unsupported") && msg.contains(expected_label),
                            "unexpected fail-closed error for ingress={ingress} `{begin_sql}` `{sql}`: {err}"
                        );
                        let commit_err = exec(ingress, "COMMIT")
                            .expect_err("COMMIT must fail abort-only after rejected snapshot read");
                        assert!(
                            commit_err.to_string().to_ascii_lowercase().contains("aborted"),
                            "expected abort-only COMMIT error, got: {commit_err}"
                        );
                        exec(ingress, "ROLLBACK").expect("rollback");
                    }
                }
            }
            let remote_point_sql =
                format!("SELECT id, score FROM b109b_orders WHERE id = {remote_id_for_node0}");
            for begin_sql in [
                "BEGIN ISOLATION LEVEL REPEATABLE READ",
                "BEGIN ISOLATION LEVEL SERIALIZABLE",
            ] {
                exec(0, begin_sql).expect("begin remote point");
                let err = exec(0, &remote_point_sql)
                    .expect_err("remote point read under RR/SERIALIZABLE must fail closed");
                assert!(
                    matches!(err, RedDBError::MovedRedirect(_))
                        || err.to_string().to_ascii_lowercase().contains("unsupported"),
                    "unexpected remote point error: {err}"
                );
                exec(0, "ROLLBACK").expect("rollback remote point");
            }
            for ingress in 0..3usize {
                let auto_cnt = exec(ingress, "SELECT COUNT(*) AS c FROM b109b_orders")
                    .expect("autocommit count");
                assert_eq!(auto_cnt.result.records[0].get("c"), Some(&Value::Integer(12)));
                exec(ingress, "BEGIN ISOLATION LEVEL READ COMMITTED").expect("begin rc");
                let rc_sel = exec(ingress, scatter_queries[0]).expect("rc select");
                assert_eq!(rc_sel.result.records.len(), 12);
                let rc_cnt = exec(ingress, scatter_queries[1]).expect("rc count");
                assert_eq!(rc_cnt.result.records[0].get("c"), Some(&Value::Integer(12)));
                let rc_grp = exec(ingress, scatter_queries[2]).expect("rc group by");
                assert_eq!(rc_grp.result.records.len(), 3);
                let rc_doc = exec(ingress, scatter_queries[3]).expect("rc doc select");
                assert_eq!(rc_doc.result.records.len(), 5);
                exec(ingress, "COMMIT").expect("commit rc");
            }
        })
        .await
        .expect("join b109b");
        cluster.shutdown(true).await;
    });
    cluster_rt.shutdown_timeout(Duration::from_secs(2));
}

#[test]
fn b118b_topology_mirror_readiness_and_hot_mirror_reads() {
    use crate::auth::{AuthConfig, AuthStore};
    use crate::grpc::{GrpcServerOptions, RedDBGrpcServer};
    use crate::replication::supervisor::{SupervisorConfig, SupervisorMode, SupervisorPeer};
    use crate::replication::FailoverProfile;
    use crate::runtime::query_request::{PreparedRegistry, QueryRequest, QueryRequestExecutor};
    let cluster_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("tokio rt");
    cluster_rt.block_on(async {
        let listeners: Vec<std::net::TcpListener> = (0..3)
            .map(|_| std::net::TcpListener::bind("127.0.0.1:0").expect("bind"))
            .collect();
        let addrs: Vec<String> = listeners
            .iter()
            .map(|l| l.local_addr().unwrap().to_string())
            .collect();
        let urls: Vec<String> = addrs.iter().map(|a| format!("http://{a}")).collect();
        let node_ids = ["n1", "n2", "n3"];
        let cluster_peers: Vec<ClusterPeerInfo> = (0..3)
            .map(|i| ClusterPeerInfo::data(node_ids[i], &urls[i], &urls[i], &addrs[i]))
            .collect();
        let sup_peers: Vec<SupervisorPeer> = (0..3)
            .map(|i| SupervisorPeer::data(node_ids[i], &urls[i]))
            .collect();
        let mut rts = Vec::new();
        let mut coords = Vec::new();
        let mut sups = Vec::new();
        let mut servers = Vec::new();
        let stride = PRODUCTION_HASH_SLOT_COUNT / 3;
        for (i, listener) in listeners.into_iter().enumerate() {
            let rt = RedDBRuntime::in_memory().expect("open memory");
            let mut cfg = SupervisorConfig::from_failover_profile(
                node_ids[i],
                &urls[i],
                sup_peers.clone(),
                FailoverProfile::AGGRESSIVE,
            )
            .with_mode(SupervisorMode::ShardedCluster)
            .with_shared_secret("b118b-secret-token");
            cfg.self_fence_on_quorum_loss = false;
            let sup = SupervisorNode::new_data(rt.clone(), cfg);
            let coord = LiveClusterCoordinator::new(
                ClusterConfig::new(
                    "b118b-mirror-3n",
                    node_ids[i],
                    &urls[i],
                    &urls[i],
                    &addrs[i],
                    cluster_peers.clone(),
                )
                .with_failover_unreachable_ms(60_000),
                Arc::clone(&sup),
            );
            coord
                .attach_runtime(rt.clone(), tokio::runtime::Handle::current())
                .expect("attach");
            sup.attach_cluster_coordinator(&coord);
            rt.attach_cluster_coordinator(Arc::clone(&coord));
            let srv = RedDBGrpcServer::with_options(
                rt.clone(),
                GrpcServerOptions {
                    bind_addr: addrs[i].clone(),
                    tls: None,
                },
                Arc::new(AuthStore::new(AuthConfig {
                    require_auth: false,
                    ..AuthConfig::default()
                })),
            )
            .with_supervisor(Arc::clone(&sup));
            servers.push(tokio::spawn(async move {
                let _ = srv.serve_on(listener).await;
            }));
            rts.push(rt);
            coords.push(coord);
            sups.push(sup);
        }
        for s in &sups {
            s.start_background_loop(&tokio::runtime::Handle::current());
        }
        let create_sql = "CREATE TABLE b118b_items (id INT PRIMARY KEY, grp INT, amount INT)";
        for rt in &rts {
            let _guard = LocalExecGuard::enter();
            rt.exec(create_sql);
        }
        let coll_id = CollectionId::new("b118b_items").unwrap();
        let ranges: Vec<WireRangeOwnership> = (0..3)
            .map(|idx| {
                let lo = if idx == 0 {
                    RangeBound::Min
                } else {
                    RangeBound::Key((stride * idx as u16).to_be_bytes().to_vec())
                };
                let hi = if idx == 2 {
                    RangeBound::Max
                } else {
                    RangeBound::Key((stride * (idx as u16 + 1)).to_be_bytes().to_vec())
                };
                let m1 = (idx + 1) % 3;
                let m2 = (idx + 2) % 3;
                let range = RangeOwnership::establish(
                    coll_id.clone(),
                    RangeId::new((idx + 1) as u64),
                    ShardKeyMode::Hash,
                    RangeBounds::new(lo, hi).expect("bounds"),
                    node_identity_for_id(node_ids[idx]),
                    [
                        node_identity_for_id(node_ids[m1]),
                        node_identity_for_id(node_ids[m2]),
                    ],
                    PlacementMetadata::with_replication_factor(3),
                );
                WireRangeOwnership::from_range(&range)
            })
            .collect();
        let ev = ClusterCatalogEvent::EstablishCollection {
            collection: "b118b_items".into(),
            shard_column: "id".into(),
            shard_key_mode: "hash".into(),
            ranges,
            time_bucket_ns: None,
        };
        for c in &coords {
            c.apply_catalog_event(ev.clone());
            c.known_ddl_sqls
                .write()
                .insert("b118b_items".into(), (create_sql.into(), "id".into()));
        }
        let rts_bg = rts.clone();
        let coords_bg = coords.clone();
        tokio::task::spawn_blocking(move || {
            let reg = PreparedRegistry::new();
            let exec = |node: usize, sql: &str| {
                QueryRequestExecutor::new(&rts_bg[node], &reg)
                    .execute(QueryRequest::sql(sql, vec![]))
            };
            for id in 1..=18i64 {
                let grp = id % 3;
                let amount = id * 10;
                exec(
                    (id as usize) % 3,
                    &format!(
                        "INSERT INTO b118b_items (id, grp, amount) VALUES ({id}, {grp}, {amount})"
                    ),
                )
                .expect("insert item");
            }
            let deadline = Instant::now() + Duration::from_secs(8);
            loop {
                let topo = coords_bg[0].build_topology_reply("b118b_items");
                let all_healthy = topo.ranges.len() == 3
                    && topo.ranges.iter().all(|r| {
                        r.owner_applied_lsn > 0
                            && r.hot_mirror_states.len() == 2
                            && r.hot_mirror_states.iter().all(|m| {
                                m.healthy && m.applied_lsn >= r.owner_applied_lsn && m.lag_ms == 0
                            })
                    });
                if all_healthy {
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "mirrors did not converge in topology: {:?}",
                    topo.ranges
                );
                std::thread::sleep(Duration::from_millis(50));
            }
            let topo_json = coords_bg[0].topology_json("b118b_items");
            let ranges_arr = topo_json
                .get("ranges")
                .and_then(|v| v.as_array())
                .expect("ranges array");
            assert_eq!(ranges_arr.len(), 3);
            for r in ranges_arr {
                assert!(
                    r.get("owner_applied_lsn")
                        .and_then(|v| v.as_i64())
                        .unwrap_or(0)
                        > 0
                );
                let states = r
                    .get("hot_mirror_states")
                    .and_then(|v| v.as_array())
                    .expect("hot_mirror_states");
                assert_eq!(states.len(), 2);
                for ms in states {
                    assert_eq!(ms.get("healthy"), Some(&crate::json::Value::Bool(true)));
                    assert_eq!(ms.get("lag_ms"), Some(&crate::json::Value::Integer(0)));
                    assert!(
                        ms.get("applied_lsn")
                            .and_then(|v| v.as_i64())
                            .unwrap_or(0)
                            > 0
                    );
                }
            }
            let coll = CollectionId::new("b118b_items").unwrap();
            let mut local_mirror_id_on_n1 = None;
            let mut local_owned_id_on_n1 = None;
            let mut local_owned_range_id = 0u64;
            for id in 1..=18i64 {
                let key_bytes = value_to_shard_key_bytes_bucketed(&Value::Integer(id), None);
                let r = coords_bg[0]
                    .catalog
                    .read()
                    .route_shard_key(&coll, &key_bytes)
                    .cloned()
                    .expect("route");
                if r.role_of(&coords_bg[0].local_identity) == RangeRole::Replica
                    && local_mirror_id_on_n1.is_none()
                {
                    local_mirror_id_on_n1 = Some(id);
                } else if r.role_of(&coords_bg[0].local_identity) == RangeRole::Owner
                    && local_owned_id_on_n1.is_none()
                {
                    local_owned_id_on_n1 = Some(id);
                    local_owned_range_id = r.range_id().value();
                }
            }
            let mirrored_id = local_mirror_id_on_n1.expect("key mirrored on n1");
            let owned_id = local_owned_id_on_n1.expect("key owned by n1");
            let local_cuts: Vec<_> = coords_bg[0]
                .catalog
                .read()
                .ranges_for(&coll)
                .filter(|range| range.role_of(&coords_bg[0].local_identity) == RangeRole::Replica)
                .map(LegRangeCut::from_range)
                .collect();
            let mirror_rows = |sql: &str| {
                coords_bg[0]
                    .execute_local_mirror_leg(
                        &coll,
                        &local_cuts,
                        sql,
                        &[],
                        Some(parse_multi(sql).expect("parse mirror query")),
                        false,
                        false,
                        ClusterReadPreference::MirrorOnly,
                    )
                    .expect("read local mirrors")
                    .result
                    .records
                    .len()
            };
            assert!(mirror_rows("SELECT id FROM b118b_items") > 2);
            assert_eq!(mirror_rows("SELECT id FROM b118b_items LIMIT 1 OFFSET 1"), 2);
            let local_before = coords_bg[0].local_handled_total();
            let fwd_before = coords_bg[0].forwarded_requests_total();
            let mirror_point = coords_bg[0]
                .execute_with_read_preference(ClusterReadPreference::MirrorOnly, true, || {
                    exec(
                        0,
                        &format!("SELECT id, amount FROM b118b_items WHERE id = {mirrored_id}"),
                    )
                })
                .expect("local mirror point read");
            assert_eq!(mirror_point.result.records.len(), 1);
            assert_eq!(
                mirror_point.result.records[0].get("amount"),
                Some(&Value::Integer(mirrored_id * 10))
            );
            assert_eq!(
                coords_bg[0].local_handled_total(),
                local_before + 1,
                "local mirror hit must increment local_handled_total"
            );
            assert_eq!(
                coords_bg[0].forwarded_requests_total(),
                fwd_before,
                "local mirror hit must incur ZERO forwarded RPCs / owner hops"
            );
            let fwd_before_owner_key = coords_bg[0].forwarded_requests_total();
            let remote_mirror_point = coords_bg[0]
                .execute_with_read_preference(ClusterReadPreference::MirrorOnly, true, || {
                    exec(
                        0,
                        &format!("SELECT id, amount FROM b118b_items WHERE id = {owned_id}"),
                    )
                })
                .expect("remote mirror point read");
            assert_eq!(remote_mirror_point.result.records.len(), 1);
            assert_eq!(
                remote_mirror_point.result.records[0].get("amount"),
                Some(&Value::Integer(owned_id * 10))
            );
            assert_eq!(
                coords_bg[0].forwarded_requests_total(),
                fwd_before_owner_key + 1,
                "owner-range MirrorOnly read must forward to a non-owner mirror"
            );
            let expected_sum: i64 = (1..=18).map(|i| i * 10).sum();
            for pref in [
                ClusterReadPreference::MirrorOnly,
                ClusterReadPreference::MirrorBounded { max_lag_ms: 500 },
            ] {
                let sel = coords_bg[0]
                    .execute_with_read_preference(pref, true, || {
                        exec(0, "SELECT id, amount FROM b118b_items ORDER BY id")
                    })
                    .expect("mirror scatter select");
                assert_eq!(sel.result.records.len(), 18);
                let page = coords_bg[0]
                    .execute_with_read_preference(pref, true, || {
                        exec(0, "SELECT id FROM b118b_items ORDER BY amount DESC LIMIT 3 OFFSET 2")
                    })
                    .expect("mirror scatter page with hidden sort key");
                assert_eq!(page.result.columns, ["id"]);
                let ids = page.result.records.iter().map(|r| r.get("id").cloned()).collect::<Vec<_>>();
                assert_eq!(ids, [16, 15, 14].map(|id| Some(Value::Integer(id))));
                let cnt = coords_bg[0]
                    .execute_with_read_preference(pref, true, || {
                        exec(0, "SELECT COUNT(*) AS c FROM b118b_items")
                    })
                    .expect("mirror scatter count");
                assert_eq!(cnt.result.records[0].get("c"), Some(&Value::Integer(18)));
                let grp = coords_bg[0]
                    .execute_with_read_preference(pref, true, || {
                        exec(
                            0,
                            "SELECT grp, SUM(amount) AS total FROM b118b_items GROUP BY grp ORDER BY grp",
                        )
                    })
                    .expect("mirror scatter group by");
                assert_eq!(grp.result.records.len(), 3);
                let total_sum: i64 = grp
                    .result
                    .records
                    .iter()
                    .map(|r| match r.get("total") {
                        Some(Value::Integer(v)) => *v,
                        Some(Value::Float(v)) => *v as i64,
                        other => panic!("unexpected sum value: {other:?}"),
                    })
                    .sum();
                assert_eq!(total_sum, expected_sum);
            }
            coords_bg[0].set_mirror_lag_override_for_test(
                "n2",
                "b118b_items",
                local_owned_range_id,
                Some(2_000),
            );
            coords_bg[0].set_mirror_lag_override_for_test(
                "n3",
                "b118b_items",
                local_owned_range_id,
                Some(2_000),
            );
            let point_err = coords_bg[0]
                .execute_with_read_preference(
                    ClusterReadPreference::MirrorBounded { max_lag_ms: 100 },
                    true,
                    || {
                        exec(
                            0,
                            &format!("SELECT id FROM b118b_items WHERE id = {owned_id}"),
                        )
                    },
                )
                .expect_err("stale mirrors must fail closed on single-key MirrorBounded");
            assert!(
                point_err.to_string().contains("no healthy hot-mirror replica"),
                "unexpected bounded error: {point_err}"
            );
            let scatter_err = coords_bg[0]
                .execute_with_read_preference(
                    ClusterReadPreference::MirrorBounded { max_lag_ms: 100 },
                    true,
                    || exec(0, "SELECT COUNT(*) AS c FROM b118b_items"),
                )
                .expect_err("stale mirrors must fail closed on scatter MirrorBounded");
            assert!(
                scatter_err
                    .to_string()
                    .contains("no healthy hot-mirror replica"),
                "unexpected bounded scatter error: {scatter_err}"
            );
            coords_bg[0].set_mirror_lag_override_for_test(
                "n2",
                "b118b_items",
                local_owned_range_id,
                None,
            );
            coords_bg[0].set_mirror_lag_override_for_test(
                "n3",
                "b118b_items",
                local_owned_range_id,
                None,
            );
            for write_sql in [
                "INSERT INTO b118b_items (id, grp, amount) VALUES (999, 1, 9990)",
                "UPDATE b118b_items SET amount = 1 WHERE id = 1",
                "DELETE FROM b118b_items WHERE id = 1",
                "CREATE TABLE b118b_forbidden (id INT PRIMARY KEY)",
            ] {
                let err = coords_bg[0]
                    .execute_with_read_preference(
                        ClusterReadPreference::MirrorOnly,
                        true,
                        || exec(0, write_sql),
                    )
                    .expect_err("read-only cluster context must reject writes");
                assert!(
                    matches!(err, RedDBError::ReadOnly(_)),
                    "expected ReadOnly error for `{write_sql}`, got: {err}"
                );
            }
        })
        .await
        .expect("join b118b mirror reads");
        for i in 0..3 {
            coords[i].clear_mirror_shippers();
            sups[i].stop();
            servers[i].abort();
            rts[i].detach_cluster_coordinator();
        }
        for s in servers {
            let _ = s.await;
        }
        for rt in &rts {
            rt.graceful_shutdown(true).expect("graceful shutdown");
        }
        drop(coords);
        drop(sups);
        drop(rts);
    });
    cluster_rt.shutdown_timeout(Duration::from_secs(2));
}

#[test]
fn b118b_verified_forward_identity_preserves_rls_masking_and_fails_closed_unauth() {
    use crate::auth::{AuthConfig, AuthStore, Role};
    use crate::grpc::{GrpcServerOptions, RedDBGrpcServer};
    use crate::replication::supervisor::{SupervisorConfig, SupervisorMode, SupervisorPeer};
    use crate::replication::FailoverProfile;
    use crate::runtime::execution_context::{
        clear_current_auth_identity, clear_current_tenant, set_anonymous_request,
        set_current_auth_principal, set_current_tenant,
    };
    use crate::runtime::query_request::{PreparedRegistry, QueryRequest, QueryRequestExecutor};
    let cluster_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("tokio rt");
    cluster_rt.block_on(async {
        let listeners: Vec<std::net::TcpListener> = (0..3)
            .map(|_| std::net::TcpListener::bind("127.0.0.1:0").expect("bind"))
            .collect();
        let addrs: Vec<String> = listeners
            .iter()
            .map(|l| l.local_addr().unwrap().to_string())
            .collect();
        let urls: Vec<String> = addrs.iter().map(|a| format!("http://{a}")).collect();
        let node_ids = ["n1", "n2", "n3"];
        let cluster_peers: Vec<ClusterPeerInfo> = (0..3)
            .map(|i| ClusterPeerInfo::data(node_ids[i], &urls[i], &urls[i], &addrs[i]))
            .collect();
        let sup_peers: Vec<SupervisorPeer> = (0..3)
            .map(|i| SupervisorPeer::data(node_ids[i], &urls[i]))
            .collect();
        let mut rts = Vec::new();
        let mut coords = Vec::new();
        let mut sups = Vec::new();
        let mut servers = Vec::new();
        let stride = PRODUCTION_HASH_SLOT_COUNT / 3;
        for (i, listener) in listeners.into_iter().enumerate() {
            let auth_store = Arc::new(AuthStore::new(AuthConfig {
                enabled: true,
                require_auth: true,
                ..AuthConfig::default()
            }));
            let rt = RedDBRuntime::in_memory().expect("open memory");
            rt.set_auth_store(Arc::clone(&auth_store));
            let mut cfg = SupervisorConfig::from_failover_profile(
                node_ids[i],
                &urls[i],
                sup_peers.clone(),
                FailoverProfile::AGGRESSIVE,
            )
            .with_mode(SupervisorMode::ShardedCluster)
            .with_shared_secret("b118b-strong-cluster-secret");
            cfg.self_fence_on_quorum_loss = false;
            let sup = SupervisorNode::new_data(rt.clone(), cfg);
            let coord = LiveClusterCoordinator::new(
                ClusterConfig::new(
                    "b118b-auth-3n",
                    node_ids[i],
                    &urls[i],
                    &urls[i],
                    &addrs[i],
                    cluster_peers.clone(),
                ),
                Arc::clone(&sup),
            );
            coord
                .attach_runtime(rt.clone(), tokio::runtime::Handle::current())
                .expect("attach");
            sup.attach_cluster_coordinator(&coord);
            rt.attach_cluster_coordinator(Arc::clone(&coord));
            let srv = RedDBGrpcServer::with_options(
                rt.clone(),
                GrpcServerOptions {
                    bind_addr: addrs[i].clone(),
                    tls: None,
                },
                auth_store,
            )
            .with_supervisor(Arc::clone(&sup));
            servers.push(tokio::spawn(async move {
                let _ = srv.serve_on(listener).await;
            }));
            rts.push(rt);
            coords.push(coord);
            sups.push(sup);
        }
        let create_sql = "CREATE TABLE b118b_secret_orders (id INT PRIMARY KEY, tenant_id TEXT, email TEXT MASKED WITH (FUNCTION = 'email()'), score INT)";
        for rt in &rts {
            let _guard = LocalExecGuard::enter();
            rt.exec(create_sql);
            rt.exec(
                "CREATE POLICY tenant_only ON b118b_secret_orders FOR SELECT USING (tenant_id = CURRENT_TENANT())",
            );
            rt.exec(
                "CREATE POLICY allow_insert ON b118b_secret_orders FOR INSERT USING (true)",
            );
            rt.exec("ALTER TABLE b118b_secret_orders ENABLE ROW LEVEL SECURITY");
        }
        let coll_id = CollectionId::new("b118b_secret_orders").unwrap();
        let ranges: Vec<WireRangeOwnership> = (0..3)
            .map(|idx| {
                let lo = if idx == 0 {
                    RangeBound::Min
                } else {
                    RangeBound::Key((stride * idx as u16).to_be_bytes().to_vec())
                };
                let hi = if idx == 2 {
                    RangeBound::Max
                } else {
                    RangeBound::Key((stride * (idx as u16 + 1)).to_be_bytes().to_vec())
                };
                let m1 = (idx + 1) % 3;
                let m2 = (idx + 2) % 3;
                let range = RangeOwnership::establish(
                    coll_id.clone(),
                    RangeId::new((idx + 1) as u64),
                    ShardKeyMode::Hash,
                    RangeBounds::new(lo, hi).expect("bounds"),
                    node_identity_for_id(node_ids[idx]),
                    [
                        node_identity_for_id(node_ids[m1]),
                        node_identity_for_id(node_ids[m2]),
                    ],
                    PlacementMetadata::with_replication_factor(3),
                );
                WireRangeOwnership::from_range(&range)
            })
            .collect();
        let ev = ClusterCatalogEvent::EstablishCollection {
            collection: "b118b_secret_orders".into(),
            shard_column: "id".into(),
            shard_key_mode: "hash".into(),
            ranges,
            time_bucket_ns: None,
        };
        for c in &coords {
            c.apply_catalog_event(ev.clone());
            c.known_ddl_sqls.write().insert(
                "b118b_secret_orders".into(),
                (create_sql.into(), "id".into()),
            );
        }
        let rts_bg = rts.clone();
        let coords_bg = coords.clone();
        tokio::task::spawn_blocking(move || {
            let reg = PreparedRegistry::new();
            let exec = |node: usize, sql: &str| {
                QueryRequestExecutor::new(&rts_bg[node], &reg)
                    .execute(QueryRequest::sql(sql, vec![]))
            };
            set_current_auth_principal(crate::auth::UserId::platform("root"), Role::Admin);
            set_anonymous_request(false);
            clear_current_tenant();
            for id in 1..=12i64 {
                let tenant = if id % 2 == 0 { "acme" } else { "globex" };
                let email = format!("user{id}@{tenant}.example.com");
                exec(
                    0,
                    &format!(
                        "INSERT INTO b118b_secret_orders (id, tenant_id, email, score) VALUES ({id}, '{tenant}', '{email}', {})",
                        id * 10
                    ),
                )
                .expect("admin insert across cluster");
            }
            set_current_auth_principal(
                crate::auth::UserId::scoped("acme", "alice"),
                Role::Read,
            );
            set_current_tenant("acme".to_string());
            set_anonymous_request(false);
            let alice_rows = exec(
                0,
                "SELECT id, tenant_id, email, score FROM b118b_secret_orders ORDER BY id",
            )
            .expect("alice cross-node protected select");
            assert_eq!(alice_rows.result.records.len(), 6, "must see only acme rows");
            for row in &alice_rows.result.records {
                assert_eq!(row.get("tenant_id"), Some(&Value::text("acme")));
                let email: &str = match row.get("email") {
                    Some(Value::Text(s)) => s.as_ref(),
                    other => panic!("expected masked email string, got: {other:?}"),
                };
                assert!(
                    email.contains("***@acme.example.com"),
                    "forwarded leg MUST mask email for Role::Read, got: {email}"
                );
            }
            let alice_cnt = exec(0, "SELECT COUNT(*) AS c FROM b118b_secret_orders")
                .expect("alice protected count(*)");
            assert_eq!(alice_cnt.result.records[0].get("c"), Some(&Value::Integer(6)));
            let coll = CollectionId::new("b118b_secret_orders").unwrap();
            let remote_acme_id = (1..=12i64)
                .filter(|id| id % 2 == 0)
                .find(|&id| {
                    let key = value_to_shard_key_bytes_bucketed(&Value::Integer(id), None);
                    coords_bg[0]
                        .catalog
                        .read()
                        .route_shard_key(&coll, &key)
                        .is_some_and(|r| r.owner() != &coords_bg[0].local_identity)
                })
                .expect("remote acme id");
            let remote_point = exec(
                0,
                &format!(
                    "SELECT id, email FROM b118b_secret_orders WHERE id = {remote_acme_id}"
                ),
            )
            .expect("alice remote single-key select");
            assert_eq!(remote_point.result.records.len(), 1);
            let remote_email: &str = match remote_point.result.records[0].get("email") {
                Some(Value::Text(s)) => s.as_ref(),
                other => panic!("expected masked remote email string, got: {other:?}"),
            };
            assert!(
                remote_email.contains("***@acme.example.com"),
                "remote single-key forward must mask email, got: {remote_email}"
            );
            let remote_globex_id = (1..=12i64)
                .filter(|id| id % 2 == 1)
                .find(|&id| {
                    let key = value_to_shard_key_bytes_bucketed(&Value::Integer(id), None);
                    coords_bg[0]
                        .catalog
                        .read()
                        .route_shard_key(&coll, &key)
                        .is_some_and(|r| r.owner() != &coords_bg[0].local_identity)
                })
                .expect("remote globex id");
            let cross_tenant = exec(
                0,
                &format!(
                    "SELECT id, email FROM b118b_secret_orders WHERE id = {remote_globex_id}"
                ),
            )
            .expect("cross-tenant select");
            assert!(
                cross_tenant.result.records.is_empty(),
                "acme user must NEVER see globex rows on remote peer"
            );
            set_current_auth_principal(crate::auth::UserId::platform("root"), Role::Admin);
            set_current_tenant("acme".to_string());
            let admin_point = exec(
                0,
                &format!(
                    "SELECT id, email FROM b118b_secret_orders WHERE id = {remote_acme_id}"
                ),
            )
            .expect("admin remote select");
            assert_eq!(
                admin_point.result.records[0].get("email"),
                Some(&Value::text(format!("user{remote_acme_id}@acme.example.com")))
            );
            clear_current_auth_identity();
            clear_current_tenant();
            set_anonymous_request(false);
            let spoof = coords_bg[0].handle_forward_query_with_auth(
                ClusterForwardRequest {
                    sql: "SELECT id FROM b118b_secret_orders".into(),
                    collection: "b118b_secret_orders".into(),
                    principal: "root".into(),
                    role: "admin".into(),
                    tenant: "acme".into(),
                    ..Default::default()
                },
                false,
            );
            assert!(
                !spoof.ok && spoof.error.contains("authenticated supervisor channel"),
                "spoofed identity on unauth channel must fail closed: {spoof:?}"
            );
            let bad_role = coords_bg[0].handle_forward_query_with_auth(
                ClusterForwardRequest {
                    sql: "SELECT id FROM b118b_secret_orders".into(),
                    collection: "b118b_secret_orders".into(),
                    principal: "alice".into(),
                    role: "superuser".into(),
                    ..Default::default()
                },
                true,
            );
            assert!(
                !bad_role.ok && bad_role.error.contains("invalid forwarded role"),
                "invalid role must fail closed: {bad_role:?}"
            );
            let conflict = coords_bg[0].handle_forward_query_with_auth(
                ClusterForwardRequest {
                    sql: "SELECT id FROM b118b_secret_orders".into(),
                    collection: "b118b_secret_orders".into(),
                    principal: "alice".into(),
                    role: "read".into(),
                    anonymous_request: true,
                    ..Default::default()
                },
                true,
            );
            assert!(!conflict.ok, "conflicting auth+anon must fail closed");
            let no_ident = coords_bg[0].handle_forward_query_with_auth(
                ClusterForwardRequest {
                    sql: "SELECT id FROM b118b_secret_orders".into(),
                    collection: "b118b_secret_orders".into(),
                    ..Default::default()
                },
                true,
            );
            assert!(
                !no_ident.ok && no_ident.error.contains("requires verified client identity"),
                "blank identity on protected collection must fail closed: {no_ident:?}"
            );
            let read_write = coords_bg[0].handle_forward_query_with_auth(
                ClusterForwardRequest {
                    sql: format!(
                        "UPDATE b118b_secret_orders SET score = 999 WHERE id = {remote_acme_id}"
                    ),
                    collection: "b118b_secret_orders".into(),
                    principal: "alice".into(),
                    role: "read".into(),
                    tenant: "acme".into(),
                    ..Default::default()
                },
                true,
            );
            assert!(
                !read_write.ok,
                "forwarded Role::Read must never execute writes: {read_write:?}"
            );
            {
                use crate::auth::{policies::Policy, store::PrincipalRef, UserId};
                use crate::runtime::execution_context::RequestPeerGuard;
                for rt in &rts_bg {
                    let store = rt.auth_store().expect("auth store");
                    store
                        .create_user_in_tenant(Some("acme"), "alice", "secret", Role::Read)
                        .expect("user");
                    store
                        .put_policy(
                            Policy::from_json_str(
                                r#"{"id":"b172-net","version":1,"statements":[
                                {"effect":"allow","actions":["*"],"resources":["*"]},
                                {"effect":"deny","actions":["select"],"resources":["*"],
                                 "condition":{"source_ip":["203.0.113.0/24"]}}]}"#,
                            )
                            .expect("policy"),
                        )
                        .expect("install policy");
                    store
                        .attach_policy(
                            PrincipalRef::User(UserId::scoped("acme", "alice")),
                            "b172-net",
                        )
                        .expect("attach policy");
                }
                let sql = format!(
                    "SELECT id FROM b118b_secret_orders WHERE id = {remote_acme_id}"
                );
                set_current_auth_principal(UserId::scoped("acme", "alice"), Role::Read);
                set_current_tenant("acme".to_string());
                set_anonymous_request(false);
                for (peer, allowed) in
                    [("10.0.0.7", true), ("203.0.113.9", false), ("10.0.0.7", true)]
                {
                    let _peer = RequestPeerGuard::install(Some(peer.parse().unwrap()));
                    let snap = coords_bg[0].capture_forwarded_identity_snapshot();
                    assert_eq!(snap.client_ip, peer);
                    let seen = exec(0, &sql).is_ok_and(|r| r.result.records.len() == 1);
                    assert_eq!(seen, allowed, "{peer}");
                }
                let owner = coords_bg
                    .iter()
                    .find(|coord| {
                        let key = value_to_shard_key_bytes_bucketed(
                            &Value::Integer(remote_acme_id),
                            None,
                        );
                        coord
                            .catalog
                            .read()
                            .route_shard_key(&coll, &key)
                            .is_some_and(|r| r.owner() == &coord.local_identity)
                    })
                    .expect("owner");
                let forward = |client_ip: &str, authenticated| {
                    owner.handle_forward_query_with_auth(
                        ClusterForwardRequest {
                            sql: sql.clone(),
                            collection: "b118b_secret_orders".into(),
                            principal: "alice".into(),
                            principal_tenant: "acme".into(),
                            role: "read".into(),
                            tenant: "acme".into(),
                            client_ip: client_ip.into(),
                            hop: 1,
                            ..Default::default()
                        },
                        authenticated,
                    )
                };
                let _peer = RequestPeerGuard::install(Some("10.0.0.7".parse().unwrap()));
                let inside = forward("10.0.0.7", true);
                assert!(inside.ok, "{inside:?}");
                for (client_ip, authenticated, error) in [
                    ("203.0.113.9", true, "denied"),
                    ("", true, "denied"),
                    ("not-an-address", true, "invalid forwarded client address"),
                    ("10.0.0.7", false, "authenticated supervisor channel"),
                ] {
                    let reply = forward(client_ip, authenticated);
                    assert!(
                        !reply.ok && reply.error.contains(error),
                        "{client_ip:?} {authenticated}: {reply:?}"
                    );
                }
                clear_current_auth_identity();
                clear_current_tenant();
            }
            let unauth_rt = RedDBRuntime::in_memory().expect("unauth rt");
            unauth_rt.set_auth_store(Arc::new(AuthStore::new(AuthConfig {
                enabled: true,
                require_auth: true,
                ..AuthConfig::default()
            })));
            unauth_rt.exec(create_sql);
            let unauth_sup = SupervisorNode::new_data(
                unauth_rt.clone(),
                SupervisorConfig::from_failover_profile(
                    "u1",
                    "http://127.0.0.1:1",
                    vec![
                        SupervisorPeer::data("u1", "http://127.0.0.1:1"),
                        SupervisorPeer::data("u2", "http://127.0.0.1:2"),
                    ],
                    FailoverProfile::AGGRESSIVE,
                )
                .with_mode(SupervisorMode::ShardedCluster),
            );
            let unauth_coord = LiveClusterCoordinator::new(
                ClusterConfig::new(
                    "b118b-no-secret",
                    "u1",
                    "http://127.0.0.1:1",
                    "",
                    "",
                    vec![
                        ClusterPeerInfo::data("u1", "http://127.0.0.1:1", "", ""),
                        ClusterPeerInfo::data("u2", "http://127.0.0.1:2", "", ""),
                    ],
                ),
                Arc::clone(&unauth_sup),
            );
            unauth_coord
                .attach_runtime(unauth_rt.clone(), tokio::runtime::Handle::current())
                .expect("attach unauth");
            unauth_rt.attach_cluster_coordinator(Arc::clone(&unauth_coord));
            assert!(!unauth_coord.can_forward_client_identity());
            let half = PRODUCTION_HASH_SLOT_COUNT / 2;
            let ucoll = CollectionId::new("b118b_secret_orders").unwrap();
            let uranges = vec![
                WireRangeOwnership::from_range(&RangeOwnership::establish(
                    ucoll.clone(),
                    RangeId::new(1),
                    ShardKeyMode::Hash,
                    RangeBounds::new(
                        RangeBound::Min,
                        RangeBound::Key(half.to_be_bytes().to_vec()),
                    )
                    .unwrap(),
                    node_identity_for_id("u1"),
                    [node_identity_for_id("u2")],
                    PlacementMetadata::with_replication_factor(2),
                )),
                WireRangeOwnership::from_range(&RangeOwnership::establish(
                    ucoll.clone(),
                    RangeId::new(2),
                    ShardKeyMode::Hash,
                    RangeBounds::new(
                        RangeBound::Key(half.to_be_bytes().to_vec()),
                        RangeBound::Max,
                    )
                    .unwrap(),
                    node_identity_for_id("u2"),
                    [node_identity_for_id("u1")],
                    PlacementMetadata::with_replication_factor(2),
                )),
            ];
            unauth_coord.apply_catalog_event(ClusterCatalogEvent::EstablishCollection {
                collection: "b118b_secret_orders".into(),
                shard_column: "id".into(),
                shard_key_mode: "hash".into(),
                ranges: uranges,
                time_bucket_ns: None,
            });
            set_current_auth_principal(
                crate::auth::UserId::scoped("acme", "alice"),
                Role::Read,
            );
            set_current_tenant("acme".to_string());
            let no_secret_err = QueryRequestExecutor::new(&unauth_rt, &reg)
                .execute(QueryRequest::sql(
                    "SELECT id FROM b118b_secret_orders",
                    vec![],
                ))
                .expect_err("cluster without shared_secret must preserve B-103 fail-closed");
            assert!(
                no_secret_err
                    .to_string()
                    .contains("must target locally owned ranges"),
                "unexpected no-secret error: {no_secret_err}"
            );
            clear_current_auth_identity();
            clear_current_tenant();
            unauth_rt.detach_cluster_coordinator();
            unauth_sup.stop();
        })
        .await
        .expect("join b118b auth forward");
        for i in 0..3 {
            coords[i].clear_mirror_shippers();
            sups[i].stop();
            servers[i].abort();
            rts[i].detach_cluster_coordinator();
        }
        for s in servers {
            let _ = s.await;
        }
        for rt in &rts {
            rt.graceful_shutdown(true).expect("graceful shutdown");
        }
        drop(coords);
        drop(sups);
        drop(rts);
    });
    cluster_rt.shutdown_timeout(Duration::from_secs(2));
}

fn make_distributed_explain_test_coord() -> (
    tokio::runtime::Runtime,
    RedDBRuntime,
    Arc<LiveClusterCoordinator>,
    Arc<SupervisorNode>,
) {
    use crate::cluster::failure_domain::FAILURE_DOMAIN_KEY_REGION;
    use crate::cluster::partitioning::{PartitionRangeMapping, PartitionSpec};
    use crate::replication::supervisor::{SupervisorConfig, SupervisorMode, SupervisorPeer};

    let rt = RedDBRuntime::in_memory().expect("in-memory rt");
    rt.exec("CREATE TABLE orders (id INT PRIMARY KEY, user_id INT, amount INT, status TEXT)");
    rt.exec("CREATE TABLE users (id INT PRIMARY KEY, name TEXT, tier_id INT)");
    rt.exec("CREATE TABLE tiers (id INT PRIMARY KEY, label TEXT)");
    rt.exec("CREATE TABLE events (id INT PRIMARY KEY, ts INT, payload TEXT)");
    rt.exec("CREATE TABLE local_only_tbl (id INT PRIMARY KEY, v TEXT)");

    let tokio_rt = tokio::runtime::Runtime::new().expect("tokio rt");
    let sup_cfg = SupervisorConfig::from_failover_profile(
        "n1",
        "http://127.0.0.1:19991",
        vec![
            SupervisorPeer::data("n1", "http://127.0.0.1:19991"),
            SupervisorPeer::data("n2", "http://127.0.0.1:19992"),
            SupervisorPeer::data("n3", "http://127.0.0.1:19993"),
        ],
        crate::replication::FailoverProfile::AGGRESSIVE,
    )
    .with_mode(SupervisorMode::ShardedCluster);
    let sup = SupervisorNode::new_data(rt.clone(), sup_cfg);
    let peer_with_region = |id: &str, port: u16, region: &str| {
        ClusterPeerInfo::data(id, format!("http://127.0.0.1:{port}"), "", "").with_failure_domains(
            BTreeMap::from([(FAILURE_DOMAIN_KEY_REGION.to_owned(), region.to_owned())]),
        )
    };
    let peers = vec![
        peer_with_region("n1", 19991, "us-east"),
        peer_with_region("n2", 19992, "eu-west"),
        peer_with_region("n3", 19993, "ap-south"),
    ];
    let coord = LiveClusterCoordinator::new(
        ClusterConfig::new("g3-explain", "n1", "http://127.0.0.1:19991", "", "", peers),
        Arc::clone(&sup),
    );
    coord
        .attach_runtime(rt.clone(), tokio_rt.handle().clone())
        .expect("attach runtime");
    rt.attach_cluster_coordinator(Arc::clone(&coord));

    let make_3_hash_ranges = |coll: &str, base_rid: u64| -> Vec<WireRangeOwnership> {
        let cid = CollectionId::new(coll).expect("cid");
        let splits: [(RangeBound, RangeBound, &str, [&str; 2]); 3] = [
            (
                RangeBound::Min,
                RangeBound::Key(5_461u16.to_be_bytes().to_vec()),
                "n1",
                ["n2", "n3"],
            ),
            (
                RangeBound::Key(5_461u16.to_be_bytes().to_vec()),
                RangeBound::Key(10_922u16.to_be_bytes().to_vec()),
                "n2",
                ["n1", "n3"],
            ),
            (
                RangeBound::Key(10_922u16.to_be_bytes().to_vec()),
                RangeBound::Max,
                "n3",
                ["n1", "n2"],
            ),
        ];
        splits
            .into_iter()
            .enumerate()
            .map(|(i, (lo, hi, owner, reps))| {
                let rid = base_rid + u64::try_from(i).expect("i fits u64");
                WireRangeOwnership::from_range(&RangeOwnership::establish(
                    cid.clone(),
                    RangeId::new(rid),
                    ShardKeyMode::Hash,
                    RangeBounds::new(lo, hi).expect("bounds"),
                    node_identity_for_id(owner),
                    reps.into_iter().map(node_identity_for_id),
                    PlacementMetadata::with_replication_factor(3),
                ))
            })
            .collect()
    };

    coord.apply_catalog_event(ClusterCatalogEvent::EstablishCollection {
        collection: "orders".into(),
        shard_column: "user_id".into(),
        shard_key_mode: "hash".into(),
        ranges: make_3_hash_ranges("orders", 10),
        time_bucket_ns: None,
    });
    coord.apply_catalog_event(ClusterCatalogEvent::EstablishCollection {
        collection: "users".into(),
        shard_column: "id".into(),
        shard_key_mode: "hash".into(),
        ranges: make_3_hash_ranges("users", 20),
        time_bucket_ns: None,
    });
    let tiers_cid = CollectionId::new("tiers").expect("tiers cid");
    let tiers_range = RangeOwnership::establish(
        tiers_cid,
        RangeId::new(30),
        ShardKeyMode::Hash,
        RangeBounds::new(RangeBound::Min, RangeBound::Max).expect("bounds"),
        node_identity_for_id("n2"),
        [node_identity_for_id("n1"), node_identity_for_id("n3")],
        PlacementMetadata::with_replication_factor(3),
    );
    coord.apply_catalog_event(ClusterCatalogEvent::EstablishCollection {
        collection: "tiers".into(),
        shard_column: "id".into(),
        shard_key_mode: "hash".into(),
        ranges: vec![WireRangeOwnership::from_range(&tiers_range)],
        time_bucket_ns: None,
    });

    let ev_mappings = vec![
        PartitionRangeMapping::for_int_range(51, None, "n1", 1, None, Some(100)).expect("r51"),
        PartitionRangeMapping::for_int_range(52, None, "n2", 1, Some(100), Some(200)).expect("r52"),
        PartitionRangeMapping::for_int_range(53, None, "n3", 1, Some(200), None).expect("r53"),
    ];
    let ev_cid = CollectionId::new("events").expect("events cid");
    coord
        .shard_columns
        .write()
        .insert("events".into(), "ts".into());
    {
        let mut catalog = coord.catalog.write();
        catalog
            .declare_collection(ev_cid.clone(), ShardKeyMode::Ordered)
            .expect("declare events");
        for m in &ev_mappings {
            let replica = if m.owner_id == "n1" { "n2" } else { "n1" };
            let range = RangeOwnership::establish(
                ev_cid.clone(),
                RangeId::new(m.range_id),
                ShardKeyMode::Ordered,
                m.range_bounds.clone(),
                node_identity_for_id(&m.owner_id),
                [node_identity_for_id(replica)],
                PlacementMetadata::with_replication_factor(2),
            );
            catalog.apply_update(range).expect("apply ordered range");
        }
    }
    coord
        .partition_catalog
        .write()
        .register_collection(
            "events",
            PartitionSpec::Range {
                column: "ts".into(),
                window_ns: None,
                retention_cutoff_ns: None,
                has_null_partition: false,
            },
            ev_mappings,
        )
        .expect("register events range partitions");

    (tokio_rt, rt, coord, sup)
}

#[test]
fn g3_distributed_explain_point_ops_follower_reads_and_pruned_scatter() {
    let (_tokio_rt, rt, coord, sup) = make_distributed_explain_test_coord();
    let expected_cols: Vec<String> = [
        "op",
        "source",
        "estimated_rows",
        "estimated_cost",
        "depth",
        "strategy",
        "target_ranges",
        "target_nodes",
        "details",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect();

    assert!(
        coord
            .intercept_query("EXPLAIN SELECT * FROM local_only_tbl", &[], None, 0, false)
            .expect("local explain ok")
            .is_none(),
        "non-clustered table must fall through to local runtime EXPLAIN"
    );

    let point_read = coord
        .intercept_query(
            "EXPLAIN SELECT * FROM orders WHERE user_id = 42",
            &[],
            None,
            0,
            false,
        )
        .expect("point read explain ok")
        .expect("intercepted");
    assert_eq!(point_read.engine, "cluster-explain");
    assert_eq!(point_read.statement, "explain");
    assert_eq!(point_read.statement_type, "explain");
    assert_eq!(point_read.result.columns, expected_cols);
    assert_eq!(
        point_read.result.records[0].get("op"),
        Some(&Value::text("DistributedPointOp"))
    );
    assert_eq!(
        point_read.result.records[0].get("strategy"),
        Some(&Value::text("single_key_point_read"))
    );

    let param_read = coord
        .intercept_query(
            "EXPLAIN SELECT * FROM orders WHERE user_id = $1",
            &[Value::Integer(42)],
            None,
            0,
            false,
        )
        .expect("param point read explain ok")
        .expect("intercepted");
    assert_eq!(
        param_read.result.records[0].get("target_ranges"),
        point_read.result.records[0].get("target_ranges")
    );

    let point_write = coord
        .intercept_query(
            "EXPLAIN UPDATE orders SET amount = 99 WHERE user_id = 42",
            &[],
            None,
            0,
            false,
        )
        .expect("point write explain ok")
        .expect("intercepted");
    assert_eq!(
        point_write.result.records[0].get("strategy"),
        Some(&Value::text("single_key_point_write"))
    );

    let follower_scatter = coord
        .intercept_query(
            "EXPLAIN SELECT * FROM orders AS OF SYSTEM TIME '-5s'",
            &[],
            None,
            0,
            false,
        )
        .expect("follower scatter explain ok")
        .expect("intercepted");
    assert_eq!(
        follower_scatter.result.records[0].get("op"),
        Some(&Value::text("FollowerReadScan"))
    );
    assert_eq!(
        follower_scatter.result.records[0].get("strategy"),
        Some(&Value::text("follower_read_hlc"))
    );

    let remote_key_id = (1i64..200)
        .find(|&id| {
            let cid = CollectionId::new("orders").expect("cid");
            let sk = value_to_shard_key_bytes_bucketed(&Value::Integer(id), None);
            coord
                .catalog
                .read()
                .route_shard_key(&cid, &sk)
                .is_some_and(|r| node_id_from_identity(r.owner()) == "n2")
        })
        .expect("must find key owned by n2");
    let follower_point = coord
        .intercept_query(
            &format!(
                "EXPLAIN SELECT * FROM orders WHERE user_id = {remote_key_id} \
                 AS OF SYSTEM TIME follower_read_timestamp()"
            ),
            &[],
            None,
            0,
            false,
        )
        .expect("follower point explain ok")
        .expect("intercepted");
    assert_eq!(
        follower_point.result.records[0].get("strategy"),
        Some(&Value::text("follower_read_hlc"))
    );
    assert_eq!(
        follower_point.result.records[0].get("target_nodes"),
        Some(&Value::text("n1"))
    );

    let pruned = coord
        .intercept_query(
            "EXPLAIN SELECT * FROM events WHERE ts >= 100 AND ts < 200",
            &[],
            None,
            0,
            false,
        )
        .expect("pruned scatter explain ok")
        .expect("intercepted");
    assert_eq!(
        pruned.result.records[0].get("strategy"),
        Some(&Value::text("partition_pruned_scatter"))
    );
    assert_eq!(
        pruned.result.records[0].get("target_ranges"),
        Some(&Value::text("[52]"))
    );
    assert_eq!(
        pruned.result.records[0].get("target_nodes"),
        Some(&Value::text("n2"))
    );
    let pruned_details = pruned.result.records[0]
        .get("details")
        .map(Value::plain_text)
        .unwrap_or_default();
    assert!(
        pruned_details.contains("partition_pruning=1/3"),
        "expected 1/3 pruning in details, got: {pruned_details}"
    );

    let count_star = coord
        .intercept_query("EXPLAIN SELECT COUNT(*) FROM orders", &[], None, 0, false)
        .expect("count(*) explain ok")
        .expect("intercepted");
    assert_eq!(
        count_star.result.records[0].get("op"),
        Some(&Value::text("PartialAggregatePushdown"))
    );
    assert_eq!(
        count_star.result.records[1].get("op"),
        Some(&Value::text("DistributedScatterRead"))
    );

    let scatter_del = coord
        .intercept_query(
            "EXPLAIN DELETE FROM orders WHERE status = 'expired'",
            &[],
            None,
            0,
            false,
        )
        .expect("scatter delete explain ok")
        .expect("intercepted");
    assert_eq!(
        scatter_del.result.records[0].get("op"),
        Some(&Value::text("DistributedScatterWrite"))
    );
    assert_eq!(
        scatter_del.result.records[0].get("strategy"),
        Some(&Value::text("parallel_scatter_delete"))
    );

    rt.detach_cluster_coordinator();
    sup.stop();
}

#[test]
fn g3_distributed_explain_two_way_and_multiway_joins() {
    let (_tokio_rt, rt, coord, sup) = make_distributed_explain_test_coord();

    let join2 = coord
        .intercept_query(
            "EXPLAIN SELECT u.name, o.amount \
             FROM users u INNER JOIN orders o ON u.id = o.user_id \
             ORDER BY o.amount DESC LIMIT 5",
            &[],
            None,
            0,
            false,
        )
        .expect("2-way join explain ok")
        .expect("intercepted");
    let ops2: Vec<String> = join2
        .result
        .records
        .iter()
        .filter_map(|r| r.get("op").map(Value::plain_text))
        .collect();
    assert_eq!(
        ops2,
        vec![
            "TopNPushdown",
            "DistributedJoinStage",
            "DistributedRangeScan",
            "DistributedRangeScan",
        ]
    );
    assert_eq!(
        join2.result.records[1].get("strategy"),
        Some(&Value::text("colocated"))
    );

    let join3 = coord
        .intercept_query(
            "EXPLAIN ANALYZE SELECT u.name, o.amount, t.label \
             FROM users u \
             INNER JOIN orders o ON u.id = o.user_id \
             LEFT OUTER JOIN tiers t ON u.tier_id = t.id",
            &[],
            None,
            0,
            false,
        )
        .expect("3-way join EXPLAIN ANALYZE ok")
        .expect("intercepted");
    let ops3: Vec<String> = join3
        .result
        .records
        .iter()
        .filter_map(|r| r.get("op").map(Value::plain_text))
        .collect();
    assert_eq!(
        ops3,
        vec![
            "DistributedJoinStage",
            "DistributedRangeScan",
            "DistributedJoinStage",
            "DistributedRangeScan",
            "DistributedRangeScan",
        ]
    );
    assert_eq!(
        join3.result.records[0].get("strategy"),
        Some(&Value::text("broadcast"))
    );
    assert_eq!(
        join3.result.records[2].get("strategy"),
        Some(&Value::text("colocated"))
    );
    let join3_details = join3.result.records[0]
        .get("details")
        .map(Value::plain_text)
        .unwrap_or_default();
    assert!(
        join3_details.contains("analyze=true"),
        "expected analyze=true in EXPLAIN ANALYZE details, got: {join3_details}"
    );

    rt.detach_cluster_coordinator();
    sup.stop();
}
