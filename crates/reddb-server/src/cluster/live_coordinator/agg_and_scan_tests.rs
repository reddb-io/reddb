use super::tests::{test_cluster_rt, TestGrpcCluster};
use super::*;

#[test]
fn stack_integer_formatting_matches_std_to_string_byte_for_byte() {
    let mut buf = [0u8; 24];
    for n in [
        i64::MIN,
        -9_999_999_999,
        -1,
        0,
        1,
        42,
        1_700_000_000_000_000_000,
        i64::MAX,
    ] {
        assert_eq!(fmt_i64_stack(n, &mut buf), n.to_string().as_bytes());
    }
    for u in [0u64, 1, 42, 1_700_000_000_000_000_000, u64::MAX] {
        assert_eq!(fmt_u64_stack(u, &mut buf), u.to_string().as_bytes());
    }
}

#[test]
fn direct_storage_partial_agg_and_filtered_count_match_sql_with_mvcc_and_rf3_mirrors() {
    let peers = vec![
        ClusterPeerInfo::data("node-1", "127.0.0.1:5001", "127.0.0.1:8001", ""),
        ClusterPeerInfo::data("node-2", "127.0.0.1:5002", "127.0.0.1:8002", ""),
    ];
    let runtime =
        RedDBRuntime::with_options(crate::RedDBOptions::in_memory()).expect("in-memory rt");
    let sup_peers: Vec<_> = peers
        .iter()
        .map(ClusterPeerInfo::to_supervisor_peer)
        .collect();
    let sup = SupervisorNode::new_data(
        runtime.clone(),
        crate::replication::supervisor::SupervisorConfig::from_failover_profile(
            "node-1",
            "127.0.0.1:5001",
            sup_peers,
            crate::replication::FailoverProfile::AGGRESSIVE,
        ),
    );
    let cfg = ClusterConfig::new(
        "test-cluster",
        "node-1",
        "127.0.0.1:5001",
        "http://127.0.0.1:8001",
        "",
        peers,
    );
    let coord = LiveClusterCoordinator::new(cfg, sup);
    let coll = CollectionId::new("metrics").unwrap();
    let r0 = RangeOwnership::establish(
        coll.clone(),
        RangeId::new(0),
        ShardKeyMode::Hash,
        RangeBounds::new(
            RangeBound::key(0u16.to_be_bytes()),
            RangeBound::key(8192u16.to_be_bytes()),
        )
        .unwrap(),
        node_identity_for_id("node-1"),
        [node_identity_for_id("node-2")],
        PlacementMetadata::with_replication_factor(2),
    );
    let r1 = RangeOwnership::establish(
        coll.clone(),
        RangeId::new(1),
        ShardKeyMode::Hash,
        RangeBounds::new(
            RangeBound::key(8192u16.to_be_bytes()),
            RangeBound::key(16384u16.to_be_bytes()),
        )
        .unwrap(),
        node_identity_for_id("node-2"),
        [node_identity_for_id("node-1")],
        PlacementMetadata::with_replication_factor(2),
    );
    coord.apply_catalog_event(ClusterCatalogEvent::EstablishCollection {
        collection: "metrics".into(),
        shard_column: "host".into(),
        shard_key_mode: "hash".into(),
        ranges: vec![
            WireRangeOwnership::from_range(&r0),
            WireRangeOwnership::from_range(&r1),
        ],
        time_bucket_ns: None,
    });
    runtime.exec("CREATE TABLE metrics (host TEXT, ts BIGINT, cpu DOUBLE, mem DOUBLE)");
    for i in 0..120i64 {
        let host = format!("srv-{:02}", i % 12);
        let ts = 1_000 + (i / 12) * 100;
        let cpu = 10.0 + (i % 7) as f64 * 5.0;
        let mem = 50.0 + (i % 5) as f64 * 2.0;
        runtime.exec(&format!(
            "INSERT INTO metrics (host, ts, cpu, mem) VALUES ('{host}', {ts}, {cpu}, {mem})"
        ));
    }
    runtime.exec("DELETE FROM metrics WHERE ts = 1300");
    let sql_win = "SELECT COUNT(*) AS cnt, AVG(cpu) AS avg_cpu, MIN(cpu) AS min_cpu, MAX(cpu) AS max_cpu, SUM(mem) AS sum_mem FROM metrics WHERE ts >= 1200 AND ts < 1600";
    let QueryExpr::Table(tq_win) = parse_multi(sql_win).unwrap() else {
        panic!("expected TableQuery");
    };
    let spec_win = extract_distributed_agg_spec(&tq_win).expect("agg spec");
    let direct_win = coord
        .try_compute_local_partial_agg_direct(&runtime, &coll, "host", None, &tq_win, &spec_win)
        .expect("direct win")
        .expect("direct eligible");
    let fallback_win = coord
        .compute_local_partial_agg_sql_fallback(
            &runtime, &coll, "host", None, sql_win, &tq_win, &spec_win,
        )
        .expect("fallback win");
    assert_eq!(direct_win.len(), fallback_win.len());
    assert_eq!(direct_win.len(), 1);
    let d_st = &direct_win[&Vec::new()];
    let f_st = &fallback_win[&Vec::new()];
    for i in 0..d_st.len() {
        assert_eq!(d_st[i].count, f_st[i].count);
        assert!((d_st[i].sum_f64 - f_st[i].sum_f64).abs() < 1e-9);
        assert_eq!(d_st[i].extrema, f_st[i].extrema);
    }
    assert!(d_st[0].count > 0 && d_st[0].count < 36);
    let sql_gb = "SELECT host, COUNT(*) AS pts, AVG(cpu) AS avg_cpu, MAX(cpu) AS max_cpu, MIN(cpu) AS min_cpu FROM metrics WHERE ts >= 1200 AND ts < 1600 GROUP BY host";
    let QueryExpr::Table(tq_gb) = parse_multi(sql_gb).unwrap() else {
        panic!("expected TableQuery");
    };
    let spec_gb = extract_distributed_agg_spec(&tq_gb).expect("agg spec gb");
    let direct_gb = coord
        .try_compute_local_partial_agg_direct(&runtime, &coll, "host", None, &tq_gb, &spec_gb)
        .expect("direct gb")
        .expect("direct gb eligible");
    let fallback_gb = coord
        .compute_local_partial_agg_sql_fallback(
            &runtime, &coll, "host", None, sql_gb, &tq_gb, &spec_gb,
        )
        .expect("fallback gb");
    assert_eq!(direct_gb.len(), fallback_gb.len());
    for (gk, f_st) in &fallback_gb {
        let d_st = direct_gb.get(gk).expect("matching group key");
        for i in 0..d_st.len() {
            assert_eq!(d_st[i].count, f_st[i].count);
            assert!((d_st[i].sum_f64 - f_st[i].sum_f64).abs() < 1e-9);
            assert_eq!(d_st[i].extrema, f_st[i].extrema);
        }
    }
    let sql_cnt = "SELECT COUNT(*) FROM metrics WHERE ts >= 1200 AND ts < 1600";
    let QueryExpr::Table(tq_cnt) = parse_multi(sql_cnt).unwrap() else {
        panic!("expected TableQuery");
    };
    let direct_cnt = coord
        .try_count_local_owned_filtered_direct(&runtime, &coll, "host", None, &tq_cnt)
        .expect("direct cnt")
        .expect("direct cnt eligible");
    assert_eq!(direct_cnt, d_st[0].count);
    let total_owned = coord
        .count_local_owned_rows(&runtime, &coll, "host", None)
        .expect("total owned");
    assert!(total_owned > 0 && total_owned < 108);
}

#[test]
fn distributed_agg_merges_approx_count_distinct_percentile_and_top_k() {
    let sql = "SELECT APPROX_COUNT_DISTINCT(tenant) AS approx_tenants, \
               APPROX_PERCENTILE(revenue_cents, 0.99) AS p99_rev, \
               APPROX_TOP_K(tenant, 2) AS top_tenants FROM kpis";
    let QueryExpr::Table(tq) = parse_multi(sql).unwrap() else {
        panic!("expected TableQuery");
    };
    let spec = extract_distributed_agg_spec(&tq).expect("approx agg spec");
    let mut leg1_states = spec.init_states();
    let mut leg2_states = spec.init_states();
    for i in 1..=500i64 {
        let tenant = Value::text(format!("t-{:02}", i % 10));
        let rev = Value::Integer(i * 100);
        for (idx, item) in spec.items.iter().enumerate() {
            if let DistAggItem::Agg { kind, arg_col, .. } = item {
                let v = match arg_col.as_deref() {
                    Some("tenant") => Some(&tenant),
                    Some("revenue_cents") => Some(&rev),
                    _ => None,
                };
                if i % 2 == 0 {
                    leg1_states[idx].accumulate(kind, v).expect("accumulate");
                } else {
                    leg2_states[idx].accumulate(kind, v).expect("accumulate");
                }
            }
        }
    }
    for _ in 0..200 {
        let t0 = Value::text("hot-alpha");
        let t1 = Value::text("hot-beta");
        for (idx, item) in spec.items.iter().enumerate() {
            if let DistAggItem::Agg {
                kind: DistAggKind::ApproxTopK(_),
                ..
            } = item
            {
                leg1_states[idx]
                    .accumulate(&DistAggKind::ApproxTopK(2), Some(&t0))
                    .expect("accumulate");
                leg2_states[idx]
                    .accumulate(&DistAggKind::ApproxTopK(2), Some(&t1))
                    .expect("accumulate");
            }
        }
    }
    let mut p1 = BTreeMap::new();
    p1.insert(Vec::new(), leg1_states);
    let mut p2 = BTreeMap::new();
    p2.insert(Vec::new(), leg2_states);
    let r1 = encode_partial_agg_result(sql, &spec, &p1);
    let r2 = encode_partial_agg_result(sql, &spec, &p2);
    let merged = merge_partial_agg_results(sql, &spec, vec![r1, r2]).expect("merge partial agg");
    assert_eq!(merged.result.records.len(), 1);
    let row = &merged.result.records[0];
    let approx_tenants = match row.get("approx_tenants") {
        Some(Value::Integer(n)) => *n,
        other => panic!("expected Integer approx_tenants, got {other:?}"),
    };
    assert!(
        (9..=11).contains(&approx_tenants),
        "expected ~10 distinct tenants, got {approx_tenants}"
    );
    let p99 = match row.get("p99_rev") {
        Some(Value::Float(f)) => *f,
        other => panic!("expected Float p99_rev, got {other:?}"),
    };
    assert!(
        (48_000.0..=50_000.0).contains(&p99),
        "expected p99 ~49500, got {p99}"
    );
    let top = match row.get("top_tenants") {
        Some(Value::Array(items)) => items
            .iter()
            .filter_map(|v| match v {
                Value::Text(s) => Some(s.as_ref()),
                _ => None,
            })
            .collect::<Vec<_>>(),
        other => panic!("expected Array top_tenants, got {other:?}"),
    };
    assert_eq!(top.len(), 2);
    assert!(top.contains(&"hot-alpha"));
    assert!(top.contains(&"hot-beta"));
}

#[test]
fn b69_count_star_and_agg_spec_classification_invariants() {
    let parse_tq = |sql: &str| match parse_multi(sql).expect("parse sql") {
        QueryExpr::Table(tq) => tq,
        other => panic!("expected TableQuery for {sql}, got {other:?}"),
    };
    let tq_star = parse_tq("SELECT COUNT(*) FROM orders");
    assert!(is_count_star_query(&tq_star));
    assert_eq!(count_star_output_name(Some(&tq_star)), "count(*)");
    let tq_star_alias = parse_tq("SELECT COUNT(*) AS n FROM orders");
    assert!(is_count_star_query(&tq_star_alias));
    assert_eq!(count_star_output_name(Some(&tq_star_alias)), "n");
    let tq_star_lim = parse_tq("SELECT COUNT(*) AS n FROM orders LIMIT 1 OFFSET 1");
    assert!(is_count_star_query(&tq_star_lim));
    assert_eq!(count_star_output_name(Some(&tq_star_lim)), "n");
    let tq_col = parse_tq("SELECT COUNT(amount) FROM orders");
    assert!(!is_count_star_query(&tq_col));
    let spec_col = extract_distributed_agg_spec(&tq_col).expect("COUNT(amount) spec");
    assert!(matches!(
        spec_col.items.as_slice(),
        [DistAggItem::Agg {
            kind: DistAggKind::CountCol,
            arg_col: Some(col),
            ..
        }] if col == "amount"
    ));
    let tq_null = parse_tq("SELECT COUNT(NULL) FROM orders");
    assert!(!is_count_star_query(&tq_null));
    let spec_null = extract_distributed_agg_spec(&tq_null).expect("COUNT(NULL) spec");
    assert!(matches!(
        spec_null.items.as_slice(),
        [DistAggItem::Agg {
            kind: DistAggKind::CountNull,
            arg_col: None,
            ..
        }]
    ));
    let tq_lit = parse_tq("SELECT COUNT(1) FROM orders");
    assert!(!is_count_star_query(&tq_lit));
    let spec_lit = extract_distributed_agg_spec(&tq_lit).expect("COUNT(1) spec");
    assert!(matches!(
        spec_lit.items.as_slice(),
        [DistAggItem::Agg {
            kind: DistAggKind::CountNonNullLit,
            arg_col: None,
            ..
        }]
    ));
    let tq_mixed = parse_tq("SELECT COUNT(NULL), COUNT(amount), SUM(amount) FROM orders");
    assert!(!is_count_star_query(&tq_mixed));
    let spec_mixed = extract_distributed_agg_spec(&tq_mixed).expect("mixed spec");
    assert_eq!(spec_mixed.items.len(), 3);
    assert!(matches!(
        spec_mixed.items[0],
        DistAggItem::Agg {
            kind: DistAggKind::CountNull,
            ..
        }
    ));
    assert!(matches!(
        spec_mixed.items[1],
        DistAggItem::Agg {
            kind: DistAggKind::CountCol,
            ..
        }
    ));
    assert!(matches!(
        spec_mixed.items[2],
        DistAggItem::Agg {
            kind: DistAggKind::Sum,
            ..
        }
    ));
    let tq_ord_expr = parse_tq(
        "SELECT tenant_id, SUM(amount) AS total FROM orders GROUP BY tenant_id ORDER BY SUM(amount) DESC LIMIT 1",
    );
    let spec_ord_expr = extract_distributed_agg_spec(&tq_ord_expr).expect("ORDER BY expr spec");
    assert_eq!(
        spec_ord_expr.resolved_order_by,
        vec![ResolvedAggOrderBy {
            item_idx: 1,
            ascending: false,
            nulls_first: true,
        }]
    );
    let tq_ord_alias = parse_tq(
        "SELECT tenant_id, SUM(amount) AS total FROM orders GROUP BY tenant_id ORDER BY total DESC LIMIT 1",
    );
    let spec_ord_alias = extract_distributed_agg_spec(&tq_ord_alias).expect("ORDER BY alias spec");
    assert_eq!(spec_ord_alias.resolved_order_by[0].item_idx, 1);
    for bad_sql in [
        "SELECT COUNT(DISTINCT amount) FROM orders",
        "SELECT tenant_id, SUM(amount) AS total FROM orders GROUP BY tenant_id HAVING SUM(amount) > 12",
        "SELECT tenant_id, SUM(amount) AS total FROM orders GROUP BY tenant_id ORDER BY missing_col DESC LIMIT 1",
        "SELECT tenant_id, SUM(amount) AS total FROM orders GROUP BY tenant_id ORDER BY AVG(amount) DESC LIMIT 1",
    ] {
        let tq = parse_tq(bad_sql);
        assert!(!is_count_star_query(&tq), "must not use count(*) for {bad_sql}");
        match plan_distributed_agg(&tq) {
            DistributedAggPlan::Unsupported(reason) => {
                assert!(
                    reason.to_ascii_lowercase().contains("unsupported"),
                    "expected explicit unsupported reason for {bad_sql}, got: {reason}"
                );
            }
            DistributedAggPlan::Supported(_) => {
                panic!("expected Unsupported for {bad_sql}, got Supported")
            }
            DistributedAggPlan::InvalidQuery(reason) => {
                panic!("expected Unsupported for {bad_sql}, got InvalidQuery({reason})")
            }
            DistributedAggPlan::NotAggregate => {
                panic!("expected Unsupported for {bad_sql}, got NotAggregate")
            }
        }
    }
    let tq_plain = parse_tq("SELECT id, amount FROM orders WHERE tenant_id = 1 ORDER BY id");
    assert!(matches!(
        plan_distributed_agg(&tq_plain),
        DistributedAggPlan::NotAggregate
    ));
}

#[test]
fn b69_malformed_partial_agg_legs_fail_closed() {
    let sql = "SELECT tenant_id, COUNT(*) AS n, COUNT(amount) AS nn, SUM(amount) AS total, \
               AVG(amount) AS mean, MIN(amount) AS lo, MAX(amount) AS hi \
               FROM orders GROUP BY tenant_id ORDER BY SUM(amount) DESC";
    let QueryExpr::Table(tq) = parse_multi(sql).expect("parse sql") else {
        panic!("expected TableQuery");
    };
    let spec = extract_distributed_agg_spec(&tq).expect("agg spec");
    let make_leg = |rows: &[(i64, Option<i64>)]| {
        let mut partials: BTreeMap<Vec<OrdGroupValue>, Vec<PartialAggState>> = BTreeMap::new();
        for &(tenant, amount) in rows {
            let states = partials
                .entry(vec![OrdGroupValue::Int(tenant)])
                .or_insert_with(|| spec.init_states());
            let val = amount.map(Value::Integer).unwrap_or(Value::Null);
            for (ii, item) in spec.items.iter().enumerate() {
                if let DistAggItem::Agg { kind, arg_col, .. } = item {
                    let input = arg_col.as_ref().map(|_| &val);
                    states[ii].accumulate(kind, input).expect("accumulate");
                }
            }
        }
        encode_partial_agg_result(sql, &spec, &partials)
    };
    let leg1 = make_leg(&[(7, Some(100)), (7, None), (7, Some(2)), (7, None)]);
    let leg2 = make_leg(&[(7, Some(8)), (7, Some(4)), (7, Some(6)), (7, None)]);
    let clean = merge_partial_agg_results(sql, &spec, vec![leg1.clone(), leg2.clone()])
        .expect("valid partial legs must merge");
    assert_eq!(clean.result.records.len(), 1);
    let row = &clean.result.records[0];
    assert_eq!(row.get("tenant_id"), Some(&Value::Integer(7)));
    assert_eq!(row.get("n"), Some(&Value::Integer(8)));
    assert_eq!(row.get("nn"), Some(&Value::Integer(5)));
    assert_eq!(row.get("total"), Some(&Value::Integer(120)));
    assert_eq!(row.get("mean"), Some(&Value::Float(24.0)));
    assert_eq!(row.get("lo"), Some(&Value::Integer(2)));
    assert_eq!(row.get("hi"), Some(&Value::Integer(100)));
    assert!(
        clean.bookmark.is_none(),
        "internal partial contract bookmark must not leak to finalized result"
    );
    let mut missing_si = leg2.clone();
    missing_si.result.records[0].remove_column("__si_3");
    let err = merge_partial_agg_results(sql, &spec, vec![leg1.clone(), missing_si])
        .expect_err("deleted __si_3 while __sint_3=true must fail closed");
    assert!(
        err.to_string()
            .contains("malformed distributed partial aggregate"),
        "unexpected error: {err}"
    );
    let mut null_si = leg2.clone();
    null_si.result.records[0].set("__si_3", Value::Null);
    assert!(merge_partial_agg_results(sql, &spec, vec![leg1.clone(), null_si]).is_err());
    let mut bad_sint = leg2.clone();
    bad_sint.result.records[0].set("__sint_3", Value::Integer(1));
    assert!(merge_partial_agg_results(sql, &spec, vec![leg1.clone(), bad_sint]).is_err());
    let mut missing_g = leg2.clone();
    missing_g.result.records[0].remove_column("__g_0");
    assert!(merge_partial_agg_results(sql, &spec, vec![leg1.clone(), missing_g]).is_err());
    let mut extra_field = leg2.clone();
    extra_field.result.records[0].set("__unexpected", Value::Integer(1));
    assert!(merge_partial_agg_results(sql, &spec, vec![leg1.clone(), extra_field]).is_err());
    let mut swapped_cols = leg2.clone();
    swapped_cols.result.columns.swap(0, 1);
    assert!(merge_partial_agg_results(sql, &spec, vec![leg1.clone(), swapped_cols]).is_err());
    let mut no_bookmark = leg2.clone();
    no_bookmark.bookmark = None;
    assert!(merge_partial_agg_results(sql, &spec, vec![leg1.clone(), no_bookmark]).is_err());

    let other_alias_sql = "SELECT tenant_id, COUNT(*) AS n, COUNT(amount) AS nn, \
                           SUM(amount) AS renamed_total, AVG(amount) AS mean, \
                           MIN(amount) AS lo, MAX(amount) AS hi \
                           FROM orders GROUP BY tenant_id ORDER BY SUM(amount) DESC";
    let QueryExpr::Table(other_tq) = parse_multi(other_alias_sql).unwrap() else {
        panic!("expected TableQuery");
    };
    let other_spec = extract_distributed_agg_spec(&other_tq).unwrap();
    let mut wrong_alias_leg = leg2.clone();
    wrong_alias_leg.bookmark = Some(other_spec.partial_contract_tag());
    assert!(
        merge_partial_agg_results(sql, &spec, vec![leg1.clone(), wrong_alias_leg]).is_err(),
        "mismatched alias contract must fail closed"
    );

    let other_order_sql = "SELECT tenant_id, COUNT(*) AS n, COUNT(amount) AS nn, \
                           SUM(amount) AS total, AVG(amount) AS mean, \
                           MIN(amount) AS lo, MAX(amount) AS hi \
                           FROM orders GROUP BY tenant_id ORDER BY SUM(amount) ASC";
    let QueryExpr::Table(other_order_tq) = parse_multi(other_order_sql).unwrap() else {
        panic!("expected TableQuery");
    };
    let other_order_spec = extract_distributed_agg_spec(&other_order_tq).unwrap();
    let mut wrong_order_leg = leg2.clone();
    wrong_order_leg.bookmark = Some(other_order_spec.partial_contract_tag());
    assert!(
        merge_partial_agg_results(sql, &spec, vec![leg1.clone(), wrong_order_leg]).is_err(),
        "mismatched ORDER BY contract must fail closed"
    );
    let cnull_sql = "SELECT COUNT(NULL) AS cn FROM orders";
    let QueryExpr::Table(cnull_tq) = parse_multi(cnull_sql).unwrap() else {
        panic!("expected TableQuery");
    };
    let cnull_spec = extract_distributed_agg_spec(&cnull_tq).unwrap();
    let mut cnull_partials = BTreeMap::new();
    cnull_partials.insert(Vec::new(), cnull_spec.init_states());
    let mut bad_cnull = encode_partial_agg_result(cnull_sql, &cnull_spec, &cnull_partials);
    bad_cnull.result.records[0].set("__c_0", Value::Integer(4));
    assert!(
        merge_partial_agg_results(cnull_sql, &cnull_spec, vec![bad_cnull]).is_err(),
        "non-zero COUNT(NULL) partial leg must fail closed"
    );
    let hll_sql = "SELECT APPROX_COUNT_DISTINCT(tenant_id) AS approx_t FROM orders";
    let QueryExpr::Table(hll_tq) = parse_multi(hll_sql).unwrap() else {
        panic!("expected TableQuery");
    };
    let hll_spec = extract_distributed_agg_spec(&hll_tq).unwrap();
    let mut hll_partials = BTreeMap::new();
    hll_partials.insert(Vec::new(), hll_spec.init_states());
    let mut bad_hll = encode_partial_agg_result(hll_sql, &hll_spec, &hll_partials);
    bad_hll.result.records[0].set("__hll_0", Value::text("not-valid-base64!!!"));
    assert!(
        merge_partial_agg_results(hll_sql, &hll_spec, vec![bad_hll]).is_err(),
        "corrupt sketch payload must fail closed"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn b69_standalone_vs_one_owner_and_3n_rf3_cluster_agg_parity() {
    use crate::auth::{AuthConfig, AuthStore};
    use crate::grpc::{GrpcServerOptions, RedDBGrpcServer};
    use crate::replication::supervisor::{
        SupervisorConfig, SupervisorMode, SupervisorNode, SupervisorPeer,
    };
    use crate::replication::FailoverProfile;
    let dir = tempfile::tempdir().expect("tempdir");
    let n_ranges: u16 = 3;
    let stride = PRODUCTION_HASH_SLOT_COUNT / n_ranges;
    let owner_for_id = |id: i64| -> usize {
        let key_bytes = value_to_shard_key_bytes_bucketed(&Value::Integer(id), None);
        let slot = hash_shard_key_to_slot(&key_bytes).value();
        if slot < stride {
            0
        } else if slot < stride * 2 {
            1
        } else {
            2
        }
    };
    let id_n1 = (1i64..500).find(|&id| owner_for_id(id) == 0).unwrap();
    let id_n2 = (1i64..500).find(|&id| owner_for_id(id) == 1).unwrap();
    let ids_n3: Vec<i64> = (1i64..500)
        .filter(|&id| owner_for_id(id) == 2)
        .take(2)
        .collect();
    let seed_rows: [(i64, i64, Option<i64>); 4] = [
        (id_n1, 1, Some(10)),
        (id_n2, 1, None),
        (ids_n3[0], 2, Some(15)),
        (ids_n3[1], 2, Some(25)),
    ];
    let seed_table = |rt: &RedDBRuntime| {
        let _guard = LocalExecGuard::enter();
        rt.exec("CREATE TABLE orders (id INT PRIMARY KEY, tenant_id INT, amount INT)");
        for &(id, tenant_id, amount) in &seed_rows {
            let sql = match amount {
                Some(v) => format!(
                    "INSERT INTO orders (id, tenant_id, amount) VALUES ({id}, {tenant_id}, {v})"
                ),
                None => format!(
                    "INSERT INTO orders (id, tenant_id, amount) VALUES ({id}, {tenant_id}, NULL)"
                ),
            };
            rt.exec(&sql);
        }
    };
    let standalone = RedDBRuntime::with_options(crate::api::RedDBOptions::persistent(
        dir.path().join("standalone.rdb"),
    ))
    .expect("open standalone");
    seed_table(&standalone);
    let one_rt = RedDBRuntime::with_options(crate::api::RedDBOptions::persistent(
        dir.path().join("one-owner.rdb"),
    ))
    .expect("open one-owner");
    seed_table(&one_rt);
    let one_sup = SupervisorNode::new_data(
        one_rt.clone(),
        SupervisorConfig::from_failover_profile(
            "solo",
            "http://127.0.0.1:19801",
            vec![SupervisorPeer::data("solo", "http://127.0.0.1:19801")],
            FailoverProfile::AGGRESSIVE,
        )
        .with_mode(SupervisorMode::ShardedCluster),
    );
    let one_coord = LiveClusterCoordinator::new(
        ClusterConfig::new(
            "b69-one",
            "solo",
            "http://127.0.0.1:19801",
            "",
            "",
            vec![ClusterPeerInfo::data(
                "solo",
                "http://127.0.0.1:19801",
                "",
                "",
            )],
        ),
        one_sup,
    );
    one_coord
        .attach_runtime(one_rt.clone(), tokio::runtime::Handle::current())
        .expect("attach one_rt");
    one_rt.attach_cluster_coordinator(Arc::clone(&one_coord));
    let coll = CollectionId::new("orders").unwrap();
    let solo_range = RangeOwnership::establish(
        coll.clone(),
        RangeId::new(1),
        ShardKeyMode::Hash,
        RangeBounds::new(RangeBound::Min, RangeBound::Max).expect("bounds"),
        node_identity_for_id("solo"),
        [],
        PlacementMetadata::with_replication_factor(1),
    );
    one_coord.apply_catalog_event(ClusterCatalogEvent::EstablishCollection {
        collection: "orders".into(),
        shard_column: "id".into(),
        shard_key_mode: "hash".into(),
        ranges: vec![WireRangeOwnership::from_range(&solo_range)],
        time_bucket_ns: None,
    });
    let paths3: Vec<std::path::PathBuf> = (0..3)
        .map(|i| dir.path().join(format!("c3-n{i}.rdb")))
        .collect();
    let cluster = TestGrpcCluster::start_3n_persistent("b69-3n", &paths3, false);
    for rt in &cluster.rts {
        seed_table(rt);
    }
    cluster.establish_collection("orders", "id", None, n_ranges, 3, false);
    let coords3 = cluster.coords.clone();
    let servers = cluster.servers;
    let run_coord = |coord: Arc<LiveClusterCoordinator>, sql: &str| {
        let sql_owned = sql.to_string();
        tokio::task::spawn_blocking(move || {
            coord
                .intercept_query(&sql_owned, &[], None, 0, false)
                .map(|opt| opt.expect("query intercepted by cluster coordinator"))
        })
    };
    let ordered_values = |res: &RuntimeQueryResult| -> Vec<Vec<Value>> {
        res.result
            .records
            .iter()
            .map(|rec| {
                if !res.result.columns.is_empty() {
                    res.result
                        .columns
                        .iter()
                        .map(|c| record_get_ci(rec, c).cloned().unwrap_or(Value::Null))
                        .collect()
                } else {
                    rec.iter_fields().map(|(_, v)| v.clone()).collect()
                }
            })
            .collect()
    };
    let parity_queries: &[(&str, Vec<Vec<Value>>, Option<&[&str]>)] = &[
        ("SELECT COUNT(*) FROM orders", vec![vec![Value::Integer(4)]], None),
        (
            "SELECT COUNT(*) AS n FROM orders",
            vec![vec![Value::Integer(4)]],
            Some(&["n"]),
        ),
        (
            "SELECT COUNT(amount) FROM orders",
            vec![vec![Value::Integer(3)]],
            None,
        ),
        (
            "SELECT COUNT(amount) FROM orders WHERE tenant_id = 1",
            vec![vec![Value::Integer(1)]],
            None,
        ),
        (
            "SELECT COUNT(amount) AS nn FROM orders WHERE tenant_id = 1",
            vec![vec![Value::Integer(1)]],
            Some(&["nn"]),
        ),
        (
            "SELECT COUNT(NULL) FROM orders",
            vec![vec![Value::Integer(0)]],
            None,
        ),
        (
            "SELECT COUNT(NULL), COUNT(amount), SUM(amount) FROM orders",
            vec![vec![
                Value::Integer(0),
                Value::Integer(3),
                Value::Integer(50),
            ]],
            None,
        ),
        (
            "SELECT COUNT(NULL) AS cn, COUNT(amount) AS nn, SUM(amount) AS total FROM orders",
            vec![vec![
                Value::Integer(0),
                Value::Integer(3),
                Value::Integer(50),
            ]],
            Some(&["cn", "nn", "total"]),
        ),
        (
            "SELECT SUM(amount) AS s, COUNT(amount) AS c, MIN(amount) AS lo, MAX(amount) AS hi, AVG(amount) AS a FROM orders WHERE tenant_id = 99",
            vec![vec![
                Value::Null,
                Value::Integer(0),
                Value::Null,
                Value::Null,
                Value::Null,
            ]],
            Some(&["s", "c", "lo", "hi", "a"]),
        ),
        (
            "SELECT SUM(amount) AS s, COUNT(amount) AS c, MIN(amount) AS lo, MAX(amount) AS hi, AVG(amount) AS a FROM orders WHERE amount IS NULL",
            vec![vec![
                Value::Null,
                Value::Integer(0),
                Value::Null,
                Value::Null,
                Value::Null,
            ]],
            Some(&["s", "c", "lo", "hi", "a"]),
        ),
        ("SELECT COUNT(*) FROM orders LIMIT 0", vec![], None),
        (
            "SELECT COUNT(*) FROM orders LIMIT 1",
            vec![vec![Value::Integer(4)]],
            None,
        ),
        ("SELECT COUNT(*) FROM orders LIMIT 1 OFFSET 1", vec![], None),
        ("SELECT COUNT(*) AS n FROM orders LIMIT 0", vec![], Some(&["n"])),
        (
            "SELECT COUNT(*) AS n FROM orders LIMIT 1",
            vec![vec![Value::Integer(4)]],
            Some(&["n"]),
        ),
        (
            "SELECT COUNT(*) AS n FROM orders LIMIT 1 OFFSET 1",
            vec![],
            Some(&["n"]),
        ),
        (
            "SELECT tenant_id, SUM(amount) AS total FROM orders GROUP BY tenant_id ORDER BY SUM(amount) DESC LIMIT 1",
            vec![vec![Value::Integer(2), Value::Integer(40)]],
            Some(&["tenant_id", "total"]),
        ),
        (
            "SELECT tenant_id, SUM(amount) AS total FROM orders GROUP BY tenant_id ORDER BY total DESC LIMIT 1",
            vec![vec![Value::Integer(2), Value::Integer(40)]],
            Some(&["tenant_id", "total"]),
        ),
        (
            "SELECT tenant_id, SUM(amount) AS total FROM orders GROUP BY tenant_id ORDER BY total DESC LIMIT 1 OFFSET 1",
            vec![vec![Value::Integer(1), Value::Integer(10)]],
            Some(&["tenant_id", "total"]),
        ),
        (
            "SELECT tenant_id AS tid, SUM(amount) AS total FROM orders GROUP BY tenant_id ORDER BY tenant_id ASC",
            vec![
                vec![Value::Integer(1), Value::Integer(10)],
                vec![Value::Integer(2), Value::Integer(40)],
            ],
            Some(&["tid", "total"]),
        ),
    ];
    for &(sql, ref expected_rows, expected_cols) in parity_queries {
        let st_res = standalone.exec(sql);
        let one_res = run_coord(Arc::clone(&one_coord), sql)
            .await
            .expect("join one")
            .unwrap_or_else(|e| panic!("1-owner cluster failed for `{sql}`: {e}"));
        let c3_res = run_coord(Arc::clone(&coords3[0]), sql)
            .await
            .expect("join 3n")
            .unwrap_or_else(|e| panic!("3N RF=3 cluster failed for `{sql}`: {e}"));
        let st_vals = ordered_values(&st_res);
        let one_vals = ordered_values(&one_res);
        let c3_vals = ordered_values(&c3_res);
        assert_eq!(st_vals, *expected_rows, "standalone mismatch for `{sql}`");
        assert_eq!(one_vals, *expected_rows, "1-owner mismatch for `{sql}`");
        assert_eq!(c3_vals, *expected_rows, "3N RF=3 mismatch for `{sql}`");
        if let Some(cols) = expected_cols {
            let expected_vec: Vec<String> = cols.iter().map(|s| (*s).to_string()).collect();
            assert_eq!(
                one_res.result.columns, expected_vec,
                "1-owner columns for `{sql}`"
            );
            assert_eq!(
                c3_res.result.columns, expected_vec,
                "3N columns for `{sql}`"
            );
            if !c3_res.result.records.is_empty() {
                for &col in cols {
                    assert!(
                        c3_res.result.records[0].get(col).is_some(),
                        "3N record missing alias `{col}` for `{sql}`: {:?}",
                        c3_res.result.records[0]
                    );
                }
            }
        }
    }
    for unsupported_sql in [
        "SELECT COUNT(DISTINCT amount) FROM orders",
        "SELECT tenant_id, SUM(amount) AS total FROM orders GROUP BY tenant_id HAVING SUM(amount) > 12",
        "SELECT tenant_id, SUM(amount) AS total FROM orders GROUP BY tenant_id ORDER BY unknown_col DESC LIMIT 1",
        "SELECT tenant_id, SUM(amount) AS total FROM orders GROUP BY tenant_id ORDER BY AVG(amount) DESC LIMIT 1",
    ] {
        for (label, coord) in [("1-owner", &one_coord), ("3N-RF3", &coords3[0])] {
            let err = run_coord(Arc::clone(coord), unsupported_sql)
                .await
                .expect("join unsupported")
                .expect_err(&format!("{label} must reject `{unsupported_sql}`"));
            let msg = err.to_string();
            assert!(
                !msg.contains(SCATTER_UNAVAILABLE),
                "{label} returned misleading ownership error for `{unsupported_sql}`: {msg}"
            );
            assert!(
                msg.to_ascii_lowercase().contains("unsupported"),
                "{label} expected explicit unsupported error for `{unsupported_sql}`, got: {msg}"
            );
        }
    }
    for task in servers {
        task.abort();
    }
}

#[test]
fn b70_pruning_planner_invariants_and_negative_controls() {
    let parse_tq = |sql: &str| -> TableQuery {
        match parse_multi(sql).expect("parse sql") {
            QueryExpr::Table(tq) => tq,
            other => panic!("expected TableQuery, got {other:?}"),
        }
    };
    let tq_one = parse_tq(
        "SELECT tenant_id, SUM(amount) AS total FROM orders GROUP BY tenant_id ORDER BY total DESC, tenant_id ASC LIMIT 10 OFFSET 3",
    );
    let spec_one = extract_distributed_agg_spec(&tq_one).expect("supported agg");
    assert_eq!(
        plan_local_agg_topk_prune(&tq_one, &spec_one, "tenant_id", true),
        Some(LocalAggTopKPruneMode::OneOwnerPerGroup { keep_k: 13 })
    );
    assert_eq!(
        plan_local_agg_topk_prune(&tq_one, &spec_one, "tenant_id", false),
        None
    );
    assert_eq!(
        plan_local_agg_topk_prune(&tq_one, &spec_one, "id", true),
        None
    );
    assert_eq!(
        plan_local_agg_topk_prune(&tq_one, &spec_one, DOCUMENT_SHARD_COLUMN, true),
        None
    );
    let tq_split_asc = parse_tq(
        "SELECT tenant_id, SUM(amount) AS total FROM orders GROUP BY tenant_id ORDER BY tenant_id ASC LIMIT 10 OFFSET 3",
    );
    let spec_split_asc = extract_distributed_agg_spec(&tq_split_asc).expect("supported");
    assert_eq!(
        plan_local_agg_topk_prune(&tq_split_asc, &spec_split_asc, "id", true),
        Some(LocalAggTopKPruneMode::SplitOrderedFullGroupKey { keep_k: 13 })
    );
    let tq_split_multi = parse_tq(
        "SELECT region, tenant_id, SUM(amount) AS total FROM orders GROUP BY region, tenant_id ORDER BY tenant_id DESC, region ASC LIMIT 5 OFFSET 2",
    );
    let spec_split_multi = extract_distributed_agg_spec(&tq_split_multi).expect("supported");
    assert_eq!(
        plan_local_agg_topk_prune(&tq_split_multi, &spec_split_multi, "id", true),
        Some(LocalAggTopKPruneMode::SplitOrderedFullGroupKey { keep_k: 7 })
    );
    let tq_prefix_only = parse_tq(
        "SELECT region, tenant_id, SUM(amount) AS total FROM orders GROUP BY region, tenant_id ORDER BY region ASC LIMIT 5",
    );
    let spec_prefix_only = extract_distributed_agg_spec(&tq_prefix_only).expect("supported");
    assert_eq!(
        plan_local_agg_topk_prune(&tq_prefix_only, &spec_prefix_only, "id", true),
        None
    );
    let tq_lim0 = parse_tq(
        "SELECT tenant_id, SUM(amount) AS total FROM orders GROUP BY tenant_id ORDER BY total DESC LIMIT 0 OFFSET 5",
    );
    let spec_lim0 = extract_distributed_agg_spec(&tq_lim0).expect("supported");
    assert_eq!(
        plan_local_agg_topk_prune(&tq_lim0, &spec_lim0, "tenant_id", true),
        Some(LocalAggTopKPruneMode::OneOwnerPerGroup { keep_k: 0 })
    );
    let mut spec_overflow = spec_one.clone();
    spec_overflow.offset = Some(u64::MAX);
    spec_overflow.limit = Some(1);
    assert_eq!(
        plan_local_agg_topk_prune(&tq_one, &spec_overflow, "tenant_id", true),
        None,
        "offset + limit u64 overflow must disable pruning"
    );
    let tq_no_limit = parse_tq(
        "SELECT tenant_id, SUM(amount) AS total FROM orders GROUP BY tenant_id ORDER BY total DESC",
    );
    let spec_no_limit = extract_distributed_agg_spec(&tq_no_limit).expect("supported");
    assert_eq!(
        plan_local_agg_topk_prune(&tq_no_limit, &spec_no_limit, "tenant_id", true),
        None
    );
    let tq_having = parse_tq(
        "SELECT tenant_id, SUM(amount) AS total FROM orders GROUP BY tenant_id HAVING SUM(amount) > 10 ORDER BY total DESC LIMIT 5",
    );
    assert!(matches!(
        plan_distributed_agg(&tq_having),
        DistributedAggPlan::Unsupported(_)
    ));
    let mut mixed_partials: BTreeMap<Vec<OrdGroupValue>, Vec<PartialAggState>> = BTreeMap::new();
    for i in 0..20i64 {
        let mut st = spec_split_asc.init_states();
        st[1]
            .accumulate(&DistAggKind::Sum, Some(&Value::Integer(i)))
            .expect("accumulate");
        mixed_partials.insert(vec![OrdGroupValue::Int(i)], st);
    }
    let mut st_float = spec_split_asc.init_states();
    st_float[1]
        .accumulate(&DistAggKind::Sum, Some(&Value::Integer(50)))
        .expect("accumulate");
    mixed_partials.insert(vec![OrdGroupValue::FloatBits(1.5f64.to_bits())], st_float);
    assert_eq!(
        prune_local_partial_agg_top_k(
            &spec_split_asc,
            LocalAggTopKPruneMode::SplitOrderedFullGroupKey { keep_k: 5 },
            &mut mixed_partials,
        ),
        0,
        "mixed Int/Float group column must fail closed without pruning"
    );
    assert_eq!(mixed_partials.len(), 21);
    let mut small_map: BTreeMap<Vec<OrdGroupValue>, Vec<PartialAggState>> = BTreeMap::new();
    for i in 0..10i64 {
        let mut st = spec_one.init_states();
        st[1]
            .accumulate(&DistAggKind::Sum, Some(&Value::Integer(i * 10)))
            .expect("accumulate");
        small_map.insert(vec![OrdGroupValue::Int(i)], st);
    }
    assert_eq!(
        prune_local_partial_agg_top_k(
            &spec_one,
            LocalAggTopKPruneMode::OneOwnerPerGroup { keep_k: 13 },
            &mut small_map,
        ),
        0
    );
    let mut large_map: BTreeMap<Vec<OrdGroupValue>, Vec<PartialAggState>> = BTreeMap::new();
    for i in 0..1_200i64 {
        let mut st = spec_one.init_states();
        st[1]
            .accumulate(&DistAggKind::Sum, Some(&Value::Integer((i * 37) % 500)))
            .expect("accumulate");
        large_map.insert(vec![OrdGroupValue::Int(i)], st);
    }
    let full_encoded = encode_partial_agg_result("sql", &spec_one, &large_map);
    let expected = merge_partial_agg_results("sql", &spec_one, vec![full_encoded]).unwrap();
    let dropped = prune_local_partial_agg_top_k(
        &spec_one,
        LocalAggTopKPruneMode::OneOwnerPerGroup { keep_k: 13 },
        &mut large_map,
    );
    assert_eq!(dropped, 1_187);
    assert_eq!(large_map.len(), 13);
    let pruned_encoded = encode_partial_agg_result("sql", &spec_one, &large_map);
    let actual = merge_partial_agg_results("sql", &spec_one, vec![pruned_encoded]).unwrap();
    assert_eq!(actual.result.records.len(), expected.result.records.len());
    for (a, e) in actual
        .result
        .records
        .iter()
        .zip(expected.result.records.iter())
    {
        assert_eq!(a.get("tenant_id"), e.get("tenant_id"));
        assert_eq!(a.get("total"), e.get("total"));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn b70_live_3n_rf3_one_owner_and_split_group_ordered_topk_parity_and_negative_controls() {
    use crate::auth::{AuthConfig, AuthStore};
    use crate::grpc::{GrpcServerOptions, RedDBGrpcServer};
    use crate::replication::supervisor::{
        SupervisorConfig, SupervisorMode, SupervisorNode, SupervisorPeer,
    };
    use crate::replication::FailoverProfile;
    let dir = tempfile::tempdir().expect("tempdir");
    let n_ranges: u16 = 3;
    let stride = PRODUCTION_HASH_SLOT_COUNT / n_ranges;
    let owner_for_int = |v: i64| -> usize {
        let key_bytes = value_to_shard_key_bytes_bucketed(&Value::Integer(v), None);
        let slot = hash_shard_key_to_slot(&key_bytes).value();
        if slot < stride {
            0
        } else if slot < stride * 2 {
            1
        } else {
            2
        }
    };
    let mut ids_by_owner: [Vec<i64>; 3] = [Vec::new(), Vec::new(), Vec::new()];
    for id in 1i64..10_000 {
        let o = owner_for_int(id);
        if ids_by_owner[o].len() < 400 {
            ids_by_owner[o].push(id);
        }
        if ids_by_owner.iter().all(|v| v.len() >= 400) {
            break;
        }
    }
    let mut cursor = [0usize; 3];
    let mut next_id_for_owner = |owner: usize| -> i64 {
        let id = ids_by_owner[owner][cursor[owner]];
        cursor[owner] += 1;
        id
    };
    let mut by_tenant_rows: Vec<(i64, Option<i64>, Option<i64>)> = Vec::new();
    let mut row_id = 1i64;
    for t in -75i64..75 {
        let a1 = (t.abs() % 23) * 10 - 50;
        let a2 = if t % 5 == 0 { None } else { Some(15) };
        by_tenant_rows.push((row_id, Some(t), Some(a1)));
        row_id += 1;
        by_tenant_rows.push((row_id, Some(t), a2));
        row_id += 1;
    }
    by_tenant_rows.push((row_id, None, Some(42)));
    row_id += 1;
    by_tenant_rows.push((row_id, None, Some(58)));
    row_id += 1;
    by_tenant_rows.push((row_id, Some(999), None));
    let mut by_id_rows: Vec<(i64, Option<i64>, Option<i64>)> = Vec::new();
    by_id_rows.push((next_id_for_owner(0), Some(777), Some(90)));
    by_id_rows.push((next_id_for_owner(1), Some(777), Some(90)));
    by_id_rows.push((next_id_for_owner(0), Some(801), Some(100)));
    by_id_rows.push((next_id_for_owner(0), Some(802), Some(99)));
    by_id_rows.push((next_id_for_owner(1), Some(803), Some(100)));
    by_id_rows.push((next_id_for_owner(1), Some(804), Some(99)));
    by_id_rows.push((next_id_for_owner(2), Some(805), Some(100)));
    by_id_rows.push((next_id_for_owner(2), Some(806), Some(99)));
    for t in -60i64..60 {
        let v0 = (t % 11) * 5;
        let v1 = if t % 4 == 0 { None } else { Some(20 + (t % 7)) };
        let v2 = Some(30 - (t % 9));
        by_id_rows.push((next_id_for_owner(0), Some(t), Some(v0)));
        by_id_rows.push((next_id_for_owner(1), Some(t), v1));
        by_id_rows.push((next_id_for_owner(2), Some(t), v2));
    }
    by_id_rows.push((next_id_for_owner(0), None, Some(11)));
    by_id_rows.push((next_id_for_owner(2), None, Some(29)));
    by_id_rows.push((next_id_for_owner(0), Some(500), None));
    by_id_rows.push((next_id_for_owner(1), Some(500), None));
    let seed_tables = |rt: &RedDBRuntime| {
        let _guard = LocalExecGuard::enter();
        rt.exec("CREATE TABLE orders_by_tenant (id INT PRIMARY KEY, tenant_id INT, amount INT)");
        rt.exec("CREATE TABLE orders_by_id (id INT PRIMARY KEY, tenant_id INT, amount INT)");
        let insert_chunks = |table: &str, rows: &[(i64, Option<i64>, Option<i64>)]| {
            for chunk in rows.chunks(50) {
                let vals: Vec<String> = chunk
                    .iter()
                    .map(|(id, t, a)| {
                        let ts = t
                            .map(|v| v.to_string())
                            .unwrap_or_else(|| "NULL".to_string());
                        let as_ = a
                            .map(|v| v.to_string())
                            .unwrap_or_else(|| "NULL".to_string());
                        format!("({id}, {ts}, {as_})")
                    })
                    .collect();
                rt.exec(&format!(
                    "INSERT INTO {table} (id, tenant_id, amount) VALUES {}",
                    vals.join(", ")
                ));
            }
        };
        insert_chunks("orders_by_tenant", &by_tenant_rows);
        insert_chunks("orders_by_id", &by_id_rows);
    };
    let standalone = RedDBRuntime::with_options(crate::api::RedDBOptions::persistent(
        dir.path().join("standalone.rdb"),
    ))
    .expect("open standalone");
    seed_tables(&standalone);
    let node_ids = ["n1", "n2", "n3"];
    let cluster = TestGrpcCluster::start(
        "b70-3n",
        &node_ids,
        crate::replication::FailoverProfile::AGGRESSIVE,
        Some(60_000),
        true,
        true,
        |i| {
            let rt = RedDBRuntime::with_options(crate::api::RedDBOptions::persistent(
                dir.path().join(format!("c3-n{i}.rdb")),
            ))
            .expect("open node rt");
            seed_tables(&rt);
            rt
        },
    );
    for (table, shard_col) in [("orders_by_tenant", "tenant_id"), ("orders_by_id", "id")] {
        cluster.establish_collection(table, shard_col, None, 3, 3, false);
    }
    let coords3 = cluster.coords.clone();
    let sups3 = cluster.sups.clone();
    let servers = cluster.servers;
    let run_coord = |coord: Arc<LiveClusterCoordinator>, sql: &str, local_only: bool| {
        let s = sql.to_string();
        tokio::task::spawn_blocking(move || {
            coord
                .intercept_query(&s, &[], None, 0, local_only)
                .map(|opt| opt.expect("query must be intercepted"))
        })
    };
    let extract_rows = |res: &RuntimeQueryResult| -> Vec<Vec<Value>> {
        res.result
            .records
            .iter()
            .map(|rec| {
                res.result
                    .columns
                    .iter()
                    .map(|c| rec.get(c).cloned().unwrap_or(Value::Null))
                    .collect()
            })
            .collect()
    };
    let agg_prune_totals = |coords: &[Arc<LiveClusterCoordinator>]| {
        coords.iter().fold(
            DistributedAggPruneMetricsSnapshot::default(),
            |mut acc, c| {
                let s = c.distributed_agg_prune_metrics();
                acc.one_owner_pruned_legs_total += s.one_owner_pruned_legs_total;
                acc.split_group_key_pruned_legs_total += s.split_group_key_pruned_legs_total;
                acc.pruned_groups_dropped_total += s.pruned_groups_dropped_total;
                acc.unpruned_legs_total += s.unpruned_legs_total;
                acc
            },
        )
    };
    let b70_sql = "SELECT tenant_id, SUM(amount) AS total, COUNT(amount) AS cnt, AVG(amount) AS avg_amt, MIN(amount) AS min_amt, MAX(amount) AS max_amt FROM orders_by_tenant GROUP BY tenant_id ORDER BY total DESC, tenant_id ASC LIMIT 10 OFFSET 3";
    let b70_unpruned_sql = "SELECT tenant_id, SUM(amount) AS total, COUNT(amount) AS cnt, AVG(amount) AS avg_amt, MIN(amount) AS min_amt, MAX(amount) AS max_amt FROM orders_by_tenant GROUP BY tenant_id ORDER BY total DESC, tenant_id ASC";
    let before_a = agg_prune_totals(&coords3);
    let c3_a_full = run_coord(Arc::clone(&coords3[0]), b70_unpruned_sql, false)
        .await
        .unwrap()
        .expect("3N b70 unpruned");
    let c3_a = run_coord(Arc::clone(&coords3[0]), b70_sql, false)
        .await
        .unwrap()
        .expect("3N b70");
    let after_a = agg_prune_totals(&coords3);
    assert_eq!(c3_a.result.columns, c3_a_full.result.columns);
    let expected_a: Vec<Vec<Value>> = extract_rows(&c3_a_full)
        .into_iter()
        .skip(3)
        .take(10)
        .collect();
    assert_eq!(
        extract_rows(&c3_a),
        expected_a,
        "B-70 pruned vs unpruned parity"
    );
    assert_eq!(
        extract_rows(&c3_a_full)[0][1],
        Value::Null,
        "SQL-standard ORDER BY total DESC must place NULL-sum group first"
    );
    let b70_nonnull_sql = "SELECT tenant_id, SUM(amount) AS total, COUNT(amount) AS cnt, AVG(amount) AS avg_amt, MIN(amount) AS min_amt, MAX(amount) AS max_amt FROM orders_by_tenant WHERE amount IS NOT NULL GROUP BY tenant_id ORDER BY total DESC, tenant_id ASC LIMIT 10 OFFSET 3";
    let st_nonnull = standalone.exec(b70_nonnull_sql);
    let c3_nonnull = run_coord(Arc::clone(&coords3[0]), b70_nonnull_sql, false)
        .await
        .unwrap()
        .expect("3N b70 non-null");
    assert_eq!(
        extract_rows(&c3_nonnull),
        extract_rows(&st_nonnull),
        "B-70 non-NULL standalone parity"
    );
    assert_eq!(
        after_a.one_owner_pruned_legs_total - before_a.one_owner_pruned_legs_total,
        3,
        "all 3 owners must prune local partials for B-70"
    );
    assert!(
        after_a.pruned_groups_dropped_total - before_a.pruned_groups_dropped_total > 100,
        "expected >100 groups dropped pre-serialization across 3 owners"
    );
    for (idx, c) in coords3.iter().enumerate() {
        let local_partial = run_coord(Arc::clone(c), b70_sql, true)
            .await
            .unwrap()
            .expect("local b70 partial");
        assert!(
            local_partial.result.records.len() <= 13,
            "owner {} emitted {} partials (> K=13)",
            node_ids[idx],
            local_partial.result.records.len()
        );
    }
    let neg_sql = "SELECT tenant_id, SUM(amount) AS total FROM orders_by_id WHERE tenant_id >= 777 GROUP BY tenant_id ORDER BY total DESC LIMIT 1";
    let before_neg = agg_prune_totals(&coords3);
    let st_neg = standalone.exec(neg_sql);
    let c3_neg = run_coord(Arc::clone(&coords3[0]), neg_sql, false)
        .await
        .unwrap()
        .expect("3N neg");
    let after_neg = agg_prune_totals(&coords3);
    assert_eq!(
        extract_rows(&c3_neg),
        vec![vec![Value::Integer(777), Value::Integer(180)]],
        "split-group 90+90=180 MUST win over local 100 winners"
    );
    assert_eq!(extract_rows(&c3_neg), extract_rows(&st_neg));
    assert_eq!(
        after_neg.one_owner_pruned_legs_total, before_neg.one_owner_pruned_legs_total,
        "split-group aggregate ORDER BY must NEVER trigger B-70"
    );
    assert_eq!(
        after_neg.split_group_key_pruned_legs_total, before_neg.split_group_key_pruned_legs_total,
        "split-group aggregate ORDER BY must NEVER trigger B-70b"
    );
    let n1_neg_partial = run_coord(Arc::clone(&coords3[0]), neg_sql, true)
        .await
        .unwrap()
        .expect("n1 neg partial");
    assert_eq!(
        n1_neg_partial.result.records.len(),
        3,
        "n1 must send ALL 3 local groups (777, 801, 802) unpruned!"
    );
    for (b70b_sql, unpruned_sql, skip_n, take_n, check_standalone) in [
        (
            "SELECT tenant_id, SUM(amount) AS total, COUNT(amount) AS cnt, AVG(amount) AS avg_amt, MIN(amount) AS min_amt, MAX(amount) AS max_amt FROM orders_by_id WHERE tenant_id IS NULL OR tenant_id < 700 GROUP BY tenant_id ORDER BY tenant_id ASC LIMIT 10 OFFSET 3",
            "SELECT tenant_id, SUM(amount) AS total, COUNT(amount) AS cnt, AVG(amount) AS avg_amt, MIN(amount) AS min_amt, MAX(amount) AS max_amt FROM orders_by_id WHERE tenant_id IS NULL OR tenant_id < 700 GROUP BY tenant_id ORDER BY tenant_id ASC",
            3usize,
            10usize,
            true,
        ),
        (
            "SELECT tenant_id, SUM(amount) AS total, COUNT(amount) AS cnt, AVG(amount) AS avg_amt, MIN(amount) AS min_amt, MAX(amount) AS max_amt FROM orders_by_id WHERE tenant_id IS NULL OR tenant_id < 700 GROUP BY tenant_id ORDER BY tenant_id DESC LIMIT 10 OFFSET 3",
            "SELECT tenant_id, SUM(amount) AS total, COUNT(amount) AS cnt, AVG(amount) AS avg_amt, MIN(amount) AS min_amt, MAX(amount) AS max_amt FROM orders_by_id WHERE tenant_id IS NULL OR tenant_id < 700 GROUP BY tenant_id ORDER BY tenant_id DESC",
            3usize,
            10usize,
            false,
        ),
        (
            "SELECT tenant_id, SUM(amount) AS total, COUNT(amount) AS cnt, AVG(amount) AS avg_amt, MIN(amount) AS min_amt, MAX(amount) AS max_amt FROM orders_by_id WHERE tenant_id IS NULL OR tenant_id < 700 GROUP BY tenant_id ORDER BY tenant_id ASC NULLS FIRST LIMIT 10 OFFSET 0",
            "SELECT tenant_id, SUM(amount) AS total, COUNT(amount) AS cnt, AVG(amount) AS avg_amt, MIN(amount) AS min_amt, MAX(amount) AS max_amt FROM orders_by_id WHERE tenant_id IS NULL OR tenant_id < 700 GROUP BY tenant_id ORDER BY tenant_id ASC NULLS FIRST",
            0usize,
            10usize,
            true,
        ),
        (
            "SELECT tenant_id, SUM(amount) AS total, COUNT(amount) AS cnt, AVG(amount) AS avg_amt, MIN(amount) AS min_amt, MAX(amount) AS max_amt FROM orders_by_id WHERE tenant_id IS NULL OR tenant_id < 700 GROUP BY tenant_id ORDER BY tenant_id DESC NULLS LAST LIMIT 10 OFFSET 0",
            "SELECT tenant_id, SUM(amount) AS total, COUNT(amount) AS cnt, AVG(amount) AS avg_amt, MIN(amount) AS min_amt, MAX(amount) AS max_amt FROM orders_by_id WHERE tenant_id IS NULL OR tenant_id < 700 GROUP BY tenant_id ORDER BY tenant_id DESC NULLS LAST",
            0usize,
            10usize,
            false,
        ),
    ] {
        let before_c = agg_prune_totals(&coords3);
        let c3_c_full = run_coord(Arc::clone(&coords3[0]), unpruned_sql, false)
            .await
            .unwrap()
            .expect("3N b70b unpruned");
        let c3_c = run_coord(Arc::clone(&coords3[0]), b70b_sql, false)
            .await
            .unwrap()
            .expect("3N b70b");
        let after_c = agg_prune_totals(&coords3);
        assert_eq!(c3_c.result.columns, c3_c_full.result.columns);
        let full_rows = extract_rows(&c3_c_full);
        if b70b_sql.contains("DESC NULLS LAST") {
            assert_eq!(full_rows.last().unwrap()[0], Value::Null);
        } else if b70b_sql.contains("DESC LIMIT") {
            assert_eq!(full_rows[0][0], Value::Null);
        }
        let expected_c: Vec<Vec<Value>> = full_rows
            .into_iter()
            .skip(skip_n)
            .take(take_n)
            .collect();
        assert_eq!(
            extract_rows(&c3_c),
            expected_c,
            "B-70b pruned vs unpruned parity mismatch for `{b70b_sql}`"
        );
        if check_standalone {
            let st_c = standalone.exec(b70b_sql);
            assert_eq!(
                extract_rows(&c3_c),
                extract_rows(&st_c),
                "B-70b standalone parity mismatch for `{b70b_sql}`"
            );
        }
        assert_eq!(
            after_c.split_group_key_pruned_legs_total
                - before_c.split_group_key_pruned_legs_total,
            3,
            "all 3 owners must apply B-70b pruning for `{b70b_sql}`"
        );
        let max_k = if b70b_sql.contains("OFFSET 3") { 13 } else { 10 };
        for (idx, c) in coords3.iter().enumerate() {
            let local_partial = run_coord(Arc::clone(c), b70b_sql, true)
                .await
                .unwrap()
                .expect("local b70b partial");
            assert!(
                local_partial.result.records.len() <= max_k,
                "owner {} emitted {} partials (> K={max_k}) for `{b70b_sql}`",
                node_ids[idx],
                local_partial.result.records.len()
            );
        }
    }
    for edge_sql in [
        "SELECT tenant_id, SUM(amount) AS total FROM orders_by_tenant GROUP BY tenant_id ORDER BY total DESC LIMIT 0",
        "SELECT tenant_id, SUM(amount) AS total FROM orders_by_id GROUP BY tenant_id ORDER BY tenant_id ASC LIMIT 0 OFFSET 5",
        "SELECT tenant_id, SUM(amount) AS total FROM orders_by_tenant WHERE amount > 999999 GROUP BY tenant_id ORDER BY total DESC LIMIT 5",
        "SELECT tenant_id, SUM(amount) AS total, COUNT(amount) AS cnt FROM orders_by_tenant WHERE tenant_id = 999 GROUP BY tenant_id ORDER BY total DESC LIMIT 5",
        "SELECT tenant_id, SUM(amount) AS total, COUNT(amount) AS cnt FROM orders_by_id WHERE tenant_id = 500 GROUP BY tenant_id ORDER BY tenant_id ASC LIMIT 5",
    ] {
        let st_e = standalone.exec(edge_sql);
        let c3_e = run_coord(Arc::clone(&coords3[0]), edge_sql, false)
            .await
            .unwrap()
            .expect("3N edge");
        assert_eq!(
            extract_rows(&c3_e),
            extract_rows(&st_e),
            "edge parity mismatch for `{edge_sql}`"
        );
    }
    let lim0_partial = run_coord(
        Arc::clone(&coords3[0]),
        "SELECT tenant_id, SUM(amount) AS total FROM orders_by_tenant GROUP BY tenant_id ORDER BY total DESC LIMIT 0",
        true,
    )
    .await
    .unwrap()
    .expect("lim0 partial");
    assert_eq!(
        lim0_partial.result.records.len(),
        0,
        "LIMIT 0 must prune local partials down to 0 rows"
    );
    let having_err = run_coord(
        Arc::clone(&coords3[0]),
        "SELECT tenant_id, SUM(amount) AS total FROM orders_by_tenant GROUP BY tenant_id HAVING SUM(amount) > 0 ORDER BY total DESC LIMIT 5",
        false,
    )
    .await
    .unwrap()
    .expect_err("HAVING must still fail closed");
    assert!(
        having_err
            .to_string()
            .to_ascii_lowercase()
            .contains("unsupported"),
        "expected explicit unsupported error for HAVING, got: {having_err}"
    );
    for i in 0..3 {
        coords3[i].clear_mirror_shippers();
        sups3[i].stop();
        servers[i].abort();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn b69b_unaliased_distributed_agg_column_name_parity_matches_standalone() {
    use crate::auth::{AuthConfig, AuthStore};
    use crate::grpc::{GrpcServerOptions, RedDBGrpcServer};
    use crate::replication::supervisor::{
        SupervisorConfig, SupervisorMode, SupervisorNode, SupervisorPeer,
    };
    use crate::replication::FailoverProfile;
    let dir = tempfile::tempdir().expect("tempdir");
    let seed_table = |rt: &RedDBRuntime| {
        let _guard = LocalExecGuard::enter();
        rt.exec("CREATE TABLE orders (id INT PRIMARY KEY, tenant_id INT, amount INT)");
        rt.exec(
            "INSERT INTO orders (id, tenant_id, amount) VALUES \
             (1, 1, 10), (2, 1, 20), (3, 1, NULL), \
             (4, 2, 30), (5, 2, 40), (6, 2, NULL), \
             (7, 3, 50), (8, 3, 60), (9, 3, 70)",
        );
    };
    let standalone = RedDBRuntime::with_options(crate::api::RedDBOptions::persistent(
        dir.path().join("standalone.rdb"),
    ))
    .expect("open standalone");
    seed_table(&standalone);
    let paths3: Vec<std::path::PathBuf> = (0..3)
        .map(|i| dir.path().join(format!("c3-n{i}.rdb")))
        .collect();
    let cluster = TestGrpcCluster::start_3n_persistent("b69b-3n", &paths3, false);
    for rt in &cluster.rts {
        seed_table(rt);
    }
    cluster.establish_collection("orders", "id", None, 3, 3, false);
    let coords = cluster.coords.clone();
    let sups = cluster.sups.clone();
    let servers = cluster.servers;
    let run_coord = |coord: Arc<LiveClusterCoordinator>, sql: &str| {
        let q = sql.to_string();
        tokio::task::spawn_blocking(move || coord.intercept_query(&q, &[], None, 0, false))
    };
    let extract_rows = |res: &RuntimeQueryResult| -> Vec<Vec<(String, String)>> {
        res.result
            .records
            .iter()
            .map(|rec| {
                res.result
                    .columns
                    .iter()
                    .map(|c| {
                        (
                            c.clone(),
                            rec.get(c)
                                .map(Value::display_string)
                                .unwrap_or_else(|| "<MISSING>".to_string()),
                        )
                    })
                    .collect()
            })
            .collect()
    };
    let cases: &[(&str, &[&str])] = &[
        ("SELECT COUNT(*) FROM orders", &["count(*)"]),
        ("SELECT COUNT(amount) FROM orders", &["count(amount)"]),
        (
            "SELECT COUNT(amount) FROM orders WHERE tenant_id = 1",
            &["count(amount)"],
        ),
        ("SELECT COUNT(NULL) FROM orders", &["count()"]),
        (
            "SELECT COUNT(NULL), COUNT(amount), SUM(amount) FROM orders",
            &["count()", "count(amount)", "sum(amount)"],
        ),
        (
            "SELECT COUNT(1), COUNT(*), COUNT(amount), SUM(amount), AVG(amount), MIN(amount), MAX(amount) FROM orders",
            &[
                "count(1)",
                "count(*)",
                "count(amount)",
                "sum(amount)",
                "avg(amount)",
                "min(amount)",
                "max(amount)",
            ],
        ),
        (
            "SELECT tenant_id, COUNT(*), COUNT(amount), SUM(amount), AVG(amount), MIN(amount), MAX(amount) FROM orders GROUP BY tenant_id ORDER BY tenant_id ASC",
            &[
                "tenant_id",
                "count(*)",
                "count(amount)",
                "sum(amount)",
                "avg(amount)",
                "min(amount)",
                "max(amount)",
            ],
        ),
        ("SELECT COUNT(*) AS n FROM orders", &["n"]),
        (
            "SELECT COUNT(amount) AS cnt, SUM(amount) AS total FROM orders WHERE tenant_id = 1",
            &["cnt", "total"],
        ),
        (
            "SELECT tenant_id AS tid, COUNT(*) AS n, SUM(amount) AS total FROM orders GROUP BY tenant_id ORDER BY tid ASC",
            &["tid", "n", "total"],
        ),
    ];
    for &(sql, expected_cols) in cases {
        let st = standalone.exec(sql);
        let expected_vec: Vec<String> = expected_cols.iter().map(|s| (*s).to_string()).collect();
        assert_eq!(
            st.result.columns, expected_vec,
            "standalone columns drift for `{sql}`"
        );
        for (node_idx, coord) in coords.iter().enumerate() {
            let c3 = run_coord(Arc::clone(coord), sql)
                .await
                .unwrap()
                .unwrap_or_else(|e| panic!("node-{node_idx} `{sql}` failed: {e}"))
                .unwrap_or_else(|| panic!("node-{node_idx} `{sql}` not intercepted"));
            assert_eq!(
                c3.result.columns, st.result.columns,
                "node-{node_idx} column name mismatch vs standalone for `{sql}`"
            );
            assert_eq!(
                extract_rows(&c3),
                extract_rows(&st),
                "node-{node_idx} row/column value mismatch vs standalone for `{sql}`"
            );
        }
    }
    for i in 0..3 {
        coords[i].clear_mirror_shippers();
        sups[i].stop();
        servers[i].abort();
    }
}

#[test]
fn b81c_live_3n_rf3_document_groupby_direct_parity_resident_and_paged() {
    use crate::auth::{AuthConfig, AuthStore};
    use crate::grpc::{GrpcServerOptions, RedDBGrpcServer};
    use crate::replication::supervisor::{
        SupervisorConfig, SupervisorMode, SupervisorNode, SupervisorPeer,
    };
    use crate::replication::FailoverProfile;
    use crate::runtime::query_request::{PreparedRegistry, QueryRequest, QueryRequestExecutor};
    fn extract_rows(res: &RuntimeQueryResult) -> Vec<Vec<(String, Value)>> {
        res.result
            .records
            .iter()
            .map(|r| {
                res.result
                    .columns
                    .iter()
                    .map(|c| (c.clone(), r.get(c).cloned().unwrap_or(Value::Null)))
                    .collect()
            })
            .collect()
    }
    for paged in [false, true] {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_paths: Vec<PathBuf> = (0..3)
            .map(|i| dir.path().join(format!("b81c_p{paged}_n{i}.rdb")))
            .collect();
        let standalone = RedDBRuntime::in_memory().expect("standalone");
        standalone.exec("SET CONFIG runtime.result_cache.enabled = false");
        standalone.exec("CREATE COLLECTION docs KIND document");
        standalone.exec("CREATE COLLECTION empty_docs KIND document");
        let cluster_rt = test_cluster_rt(6);
        cluster_rt.block_on(async {
            let cluster = TestGrpcCluster::start_3n_persistent("b81c-3n", &db_paths, paged);
            for coll in ["docs", "empty_docs"] {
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
            let st_bg = standalone.clone();
            tokio::task::spawn_blocking(move || {
                let reg = PreparedRegistry::new();
                let exec = |node: usize, sql: &str| {
                    QueryRequestExecutor::new(&rts_bg[node], &reg)
                        .execute(QueryRequest::sql(sql, vec![]))
                        .unwrap_or_else(|e| panic!("paged={paged} node-{node} `{sql}`: {e}"))
                };
                let direct_legs = || -> u64 {
                    coords_bg
                        .iter()
                        .map(|c| c.document_direct_partial_agg_legs_total())
                        .sum()
                };
                let cats = ["alpha", "beta", "gamma", "delta"];
                let mut total_docs = 0i64;
                for i in 1..=96i64 {
                    let cat = cats[(i as usize) % cats.len()];
                    let score = (i % 17) * 10 + 5;
                    let sql = if i % 2 == 0 {
                        format!(
                            r#"INSERT INTO docs DOCUMENT VALUES ({{"id": {i}, "category": "{cat}", "score": {score}, "tier": {}, "pad": "payload-{i:04}-xxxxxxxx"}})"#,
                            i % 3
                        )
                    } else {
                        format!(
                            r#"INSERT INTO docs DOCUMENT VALUES ({{"id": "doc_{i:04}", "category": "{cat}", "score": {score}, "tier": {}, "pad": "payload-{i:04}-yyyyyyyy"}})"#,
                            i % 3
                        )
                    };
                    exec((i as usize) % 3, &sql);
                    st_bg.exec(&sql);
                    total_docs += 1;
                }
                for j in 0..2i64 {
                    let id = 10_000 + j;
                    let sql = format!(
                        r#"INSERT INTO docs DOCUMENT VALUES ({{"id": {id}, "category": "big_int", "score": 9007199254740993, "tier": 9}})"#
                    );
                    exec((j as usize) % 3, &sql);
                    st_bg.exec(&sql);
                    total_docs += 1;
                }
                for sql in [
                    r#"INSERT INTO docs DOCUMENT VALUES ({"id": "null_cat_1", "score": 11, "tier": 1})"#,
                    r#"INSERT INTO docs DOCUMENT VALUES ({"id": "null_cat_2", "category": null, "score": 29, "tier": 1})"#,
                    r#"INSERT INTO docs DOCUMENT VALUES ({"id": "null_score_1", "category": "alpha", "score": null, "tier": 1})"#,
                ] {
                    exec(0, sql);
                    st_bg.exec(sql);
                    total_docs += 1;
                }
                if paged {
                    for rt in &rts_bg {
                        rt.checkpoint().expect("paged checkpoint");
                    }
                }
                let direct_queries = [
                    "SELECT category, COUNT(*) AS cnt, COUNT(score) AS scored, SUM(score) AS sum_s, AVG(score) AS avg_s, MIN(score) AS min_s, MAX(score) AS max_s FROM docs WHERE tier < 9 GROUP BY category ORDER BY category ASC",
                    "SELECT category, COUNT(*) AS cnt, SUM(score) AS total FROM docs WHERE tier >= 1 AND tier < 9 AND score > 20 GROUP BY category ORDER BY total DESC, category ASC LIMIT 3",
                    "SELECT category, COUNT(*), COUNT(score), SUM(score), MIN(score), MAX(score) FROM docs WHERE tier < 9 GROUP BY category ORDER BY category ASC",
                    "SELECT COUNT(*) AS n, SUM(score) AS total, MIN(score) AS lo, MAX(score) AS hi FROM docs WHERE tier < 9",
                    "SELECT category, COUNT(*) AS cnt, SUM(score) AS s FROM empty_docs GROUP BY category ORDER BY category ASC",
                    "SELECT COUNT(*) AS n, SUM(score) AS s FROM empty_docs",
                ];
                for sql in direct_queries {
                    let st_res = st_bg.exec(sql);
                    for ingress in 0..3 {
                        let before = direct_legs();
                        let c_res = exec(ingress, sql);
                        let after = direct_legs();
                        assert!(
                            after > before,
                            "paged={paged} ingress={ingress} direct borrowed RDOC path MUST fire for `{sql}` (before={before}, after={after})"
                        );
                        if !st_res.result.records.is_empty() {
                            assert_eq!(
                                c_res.result.columns, st_res.result.columns,
                                "paged={paged} ingress={ingress} columns mismatch for `{sql}`"
                            );
                        }
                        assert_eq!(
                            extract_rows(&c_res),
                            extract_rows(&st_res),
                            "paged={paged} ingress={ingress} rows mismatch for `{sql}`"
                        );
                    }
                }
                let big = exec(
                    1,
                    "SELECT category, COUNT(*) AS cnt, SUM(score) AS sum_s FROM docs WHERE category = 'big_int' GROUP BY category",
                );
                assert_eq!(big.result.records.len(), 1);
                assert_eq!(big.result.records[0].get("cnt"), Some(&Value::Integer(2)));
                assert_eq!(
                    big.result.records[0].get("sum_s"),
                    Some(&Value::Integer(18_014_398_509_481_986))
                );
                let total = exec(2, "SELECT COUNT(*) AS n, SUM(tier) AS st FROM docs");
                assert_eq!(
                    total.result.records[0].get("n"),
                    Some(&Value::Integer(total_docs))
                );
                let fallback_sql = "SELECT category, COUNT(*) AS cnt, SUM(score) AS s FROM docs WHERE category = 'alpha' OR category = 'beta' GROUP BY category ORDER BY category ASC";
                let st_fb = st_bg.exec(fallback_sql);
                let before_fb = direct_legs();
                let c_fb = exec(0, fallback_sql);
                let after_fb = direct_legs();
                assert_eq!(
                    after_fb, before_fb,
                    "paged={paged} OR predicate must fail closed to SQL fallback"
                );
                assert_eq!(extract_rows(&c_fb), extract_rows(&st_fb));
            })
            .await
            .expect("join b81c");
            cluster.shutdown(true).await;
        });
        cluster_rt.shutdown_timeout(Duration::from_secs(2));
    }
}

#[test]
fn b81c_anonymous_idless_docs_single_owner_and_mvcc_update_delete_parity() {
    use crate::auth::{AuthConfig, AuthStore};
    use crate::grpc::{GrpcServerOptions, RedDBGrpcServer};
    use crate::replication::supervisor::{
        SupervisorConfig, SupervisorMode, SupervisorNode, SupervisorPeer,
    };
    use crate::replication::FailoverProfile;
    use crate::runtime::query_request::{PreparedRegistry, QueryRequest, QueryRequestExecutor};
    fn extract_rows(res: &RuntimeQueryResult) -> Vec<Vec<(String, Value)>> {
        res.result
            .records
            .iter()
            .map(|r| {
                res.result
                    .columns
                    .iter()
                    .map(|c| (c.clone(), r.get(c).cloned().unwrap_or(Value::Null)))
                    .collect()
            })
            .collect()
    }
    for paged in [false, true] {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_paths: Vec<PathBuf> = (0..3)
            .map(|i| dir.path().join(format!("b81c_anon_p{paged}_n{i}.rdb")))
            .collect();
        let standalone = RedDBRuntime::in_memory().expect("standalone");
        standalone.exec("SET CONFIG runtime.result_cache.enabled = false");
        standalone.exec("CREATE COLLECTION anon_docs KIND document");
        standalone.exec("CREATE COLLECTION mvcc_docs KIND document");
        let cluster_rt = test_cluster_rt(6);
        cluster_rt.block_on(async {
            let cluster = TestGrpcCluster::start_3n_persistent("b81c-anon", &db_paths, paged);
            for coll in ["anon_docs", "mvcc_docs"] {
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
            let st_bg = standalone.clone();
            tokio::task::spawn_blocking(move || {
                let reg = PreparedRegistry::new();
                let exec = |node: usize, sql: &str| {
                    QueryRequestExecutor::new(&rts_bg[node], &reg)
                        .execute(QueryRequest::sql(sql, vec![]))
                        .unwrap_or_else(|e| panic!("paged={paged} node-{node} `{sql}`: {e}"))
                };
                let direct_legs = || -> u64 {
                    coords_bg
                        .iter()
                        .map(|c| c.document_direct_partial_agg_legs_total())
                        .sum()
                };
                for i in 0..60i64 {
                    let cat = if i % 2 == 0 { "even" } else { "odd" };
                    let score = i + 1;
                    let sql = format!(
                        r#"INSERT INTO anon_docs DOCUMENT VALUES ({{"category": "{cat}", "score": {score}}})"#
                    );
                    exec((i as usize) % 3, &sql);
                    st_bg.exec(&sql);
                }
                if paged {
                    for rt in &rts_bg {
                        rt.checkpoint().expect("checkpoint anon");
                    }
                }
                let anon_cid = CollectionId::new("anon_docs").unwrap();
                let anon_sql = "SELECT category, COUNT(*) AS cnt, SUM(score) AS sum_s FROM anon_docs GROUP BY category ORDER BY category ASC";
                let parsed_anon = match reddb_rql::parse(anon_sql).expect("parse").query {
                    QueryExpr::Table(tq) => tq,
                    other => panic!("unexpected expr {other:?}"),
                };
                let DistributedAggPlan::Supported(anon_spec) =
                    plan_distributed_agg(&parsed_anon)
                else {
                    panic!("expected supported agg plan");
                };
                let mut per_node_counts: Vec<u64> = Vec::new();
                for i in 0..3 {
                    let partial = coords_bg[i]
                        .try_compute_local_partial_agg_direct(
                            &rts_bg[i],
                            &anon_cid,
                            DOCUMENT_SHARD_COLUMN,
                            None,
                            &parsed_anon,
                            &anon_spec,
                        )
                        .expect("local direct")
                        .expect("direct must fire for anon_docs");
                    let node_cnt: u64 = partial.values().map(|s| s[1].count).sum();
                    per_node_counts.push(node_cnt);
                }
                per_node_counts.sort_unstable();
                assert_eq!(
                    per_node_counts,
                    vec![0, 0, 60],
                    "paged={paged} anonymous docs must route to ONE single owner [0, 0, 60], never inventing RID"
                );
                let st_anon = st_bg.exec(anon_sql);
                for ingress in 0..3 {
                    let before = direct_legs();
                    let res = exec(ingress, anon_sql);
                    assert!(direct_legs() > before);
                    assert_eq!(extract_rows(&res), extract_rows(&st_anon));
                }
                for i in 1..=30i64 {
                    let cat = if i % 3 == 0 { "c0" } else { "c1" };
                    let score = i * 10;
                    let sql = format!(
                        r#"INSERT INTO mvcc_docs DOCUMENT VALUES ({{"id": {i}, "doc_id": {i}, "category": "{cat}", "score": {score}}})"#
                    );
                    exec((i as usize) % 3, &sql);
                    st_bg.exec(&sql);
                }
                if paged {
                    for rt in &rts_bg {
                        rt.checkpoint().expect("checkpoint mvcc before mutations");
                    }
                }
                for (sql, ingress) in [
                    (
                        "UPDATE mvcc_docs SET score = 999, category = 'updated' WHERE doc_id = 5",
                        0usize,
                    ),
                    ("UPDATE mvcc_docs SET score = 888 WHERE doc_id = 12", 1usize),
                    ("DELETE FROM mvcc_docs WHERE doc_id = 3", 2usize),
                    ("DELETE FROM mvcc_docs WHERE doc_id = 18", 0usize),
                ] {
                    exec(ingress, sql);
                    st_bg.exec(sql);
                }
                let mvcc_sql = "SELECT category, COUNT(*) AS cnt, SUM(score) AS sum_s, MIN(score) AS lo, MAX(score) AS hi FROM mvcc_docs GROUP BY category ORDER BY category ASC";
                let st_mvcc = st_bg.exec(mvcc_sql);
                for ingress in 0..3 {
                    let before = direct_legs();
                    let res = exec(ingress, mvcc_sql);
                    assert!(
                        direct_legs() > before,
                        "paged={paged} ingress={ingress} direct path must fire over dirty overlay + post-update/delete"
                    );
                    assert_eq!(
                        extract_rows(&res),
                        extract_rows(&st_mvcc),
                        "paged={paged} ingress={ingress} MVCC post-UPDATE/DELETE parity mismatch"
                    );
                }
            })
            .await
            .expect("join b81c anon/mvcc");
            cluster.shutdown(true).await;
        });
        cluster_rt.shutdown_timeout(Duration::from_secs(2));
    }
}

#[test]
fn b74e1_integer_last_key_memo_matches_unmemoized_ownership_1_to_1() {
    let span_layouts: &[Vec<(u16, u16)>] = &[
        vec![(0, 5461)],
        vec![(5461, 10922)],
        vec![(10922, PRODUCTION_HASH_SLOT_COUNT)],
        vec![(0, 2048), (8192, 10240)],
        vec![],
    ];
    let mut total_checks = 0usize;
    for spans in span_layouts {
        for bucket in [None, Some(60_000_000_000u64)] {
            let mut filter = OwnedHashFilter {
                spans: spans.clone(),
                time_bucket_ns: bucket,
                text_memo: HashMap::new(),
                last_i64: None,
                last_u64: None,
            };
            let reference = |val: &Value| -> bool {
                let bytes = value_to_shard_key_bytes_bucketed(val, bucket);
                let slot = hash_shard_key_to_slot(&bytes).value();
                spans.iter().any(|&(s, e)| slot >= s && slot < e)
            };
            let mut sequence: Vec<Value> = vec![
                Value::Integer(i64::MIN),
                Value::Integer(i64::MIN),
                Value::Integer(-999_999),
                Value::Integer(-999_999),
                Value::Integer(-1),
                Value::Integer(0),
                Value::Integer(0),
                Value::UnsignedInteger(0),
                Value::UnsignedInteger(0),
                Value::Integer(1),
                Value::BigInt(1),
                Value::Timestamp(1),
                Value::Integer(i64::MAX),
                Value::Integer(i64::MAX),
                Value::UnsignedInteger(i64::MAX as u64),
                Value::UnsignedInteger((i64::MAX as u64) + 1),
                Value::UnsignedInteger(u64::MAX),
                Value::UnsignedInteger(u64::MAX),
            ];
            for i in -128i64..=256 {
                sequence.push(Value::Integer(i));
                sequence.push(Value::Integer(i));
                if i >= 0 {
                    sequence.push(Value::UnsignedInteger(i as u64));
                    sequence.push(Value::UnsignedInteger(i as u64));
                }
                if i % 16 == 0 {
                    sequence.push(Value::text(format!("k_{i}")));
                    sequence.push(Value::text(format!("k_{i}")));
                }
            }
            for val in &sequence {
                let got = filter.is_value_owned(val);
                let expected = reference(val);
                assert_eq!(
                    got, expected,
                    "B-74e-1 memo mismatch for val={val:?} bucket={bucket:?} spans={spans:?}"
                );
                total_checks += 1;
            }
        }
    }
    assert!(total_checks >= 4_000, "expected >= 4000 oracle checks");
}

#[test]
fn b84d_default_off_and_config_validation_rejects_prune() {
    let rt = RedDBRuntime::in_memory().expect("in-memory rt");
    let sup = crate::replication::supervisor::SupervisorNode::new_data(
        rt.clone(),
        crate::replication::supervisor::SupervisorConfig::from_failover_profile(
            "n1",
            "http://127.0.0.1:1",
            vec![crate::replication::supervisor::SupervisorPeer::data(
                "n1",
                "http://127.0.0.1:1",
            )],
            crate::replication::FailoverProfile::AGGRESSIVE,
        )
        .with_mode(crate::replication::supervisor::SupervisorMode::ShardedCluster),
    );
    let coord = LiveClusterCoordinator::new(
        ClusterConfig::new(
            "b84d-cfg",
            "n1",
            "http://127.0.0.1:1",
            "",
            "",
            vec![ClusterPeerInfo::data("n1", "http://127.0.0.1:1", "", "")],
        ),
        Arc::clone(&sup),
    );
    rt.attach_cluster_coordinator(Arc::clone(&coord));
    assert_eq!(
        coord.cluster_bloom_shadow_mode(),
        ClusterBloomShadowMode::Off
    );
    let m0 = coord.cluster_bloom_shadow_metrics();
    assert!(!m0.enabled);
    assert_eq!(m0.queries_total, 0);
    assert_eq!(m0.legs_total, 0);
    assert_eq!(m0.false_negatives_total, 0);
    rt.exec("SET CONFIG runtime.cluster_bloom_shadow.enabled = true");
    assert_eq!(
        coord.cluster_bloom_shadow_mode(),
        ClusterBloomShadowMode::Shadow
    );
    rt.exec("SET CONFIG runtime.cluster_bloom_shadow.enabled = 'off'");
    assert_eq!(
        coord.cluster_bloom_shadow_mode(),
        ClusterBloomShadowMode::Off
    );
    rt.exec("SET CONFIG runtime.cluster_bloom_shadow.enabled = 'shadow'");
    assert_eq!(
        coord.cluster_bloom_shadow_mode(),
        ClusterBloomShadowMode::Shadow
    );
    let err = rt.exec_err("SET CONFIG runtime.cluster_bloom_shadow.enabled = 'prune'");
    assert!(
        err.to_string().contains("pruning is disabled"),
        "unexpected error: {err}"
    );
    let prom = coord.render_cluster_bloom_shadow_prometheus();
    for metric in [
        "reddb_cluster_bloom_shadow_enabled 1",
        "reddb_cluster_bloom_shadow_queries_total 0",
        "reddb_cluster_bloom_shadow_legs_total 0",
        "reddb_cluster_bloom_shadow_legs_proposed_prunable_total 0",
        "reddb_cluster_bloom_shadow_uncertain_included_total 0",
        "reddb_cluster_bloom_shadow_false_negatives_total 0",
        "reddb_cluster_bloom_shadow_invalidations_total 0",
    ] {
        assert!(prom.contains(metric), "missing `{metric}` in:\n{prom}");
    }
    rt.detach_cluster_coordinator();
}

#[test]
fn b84d_live_3n_shadow_bloom_zero_false_negatives_mutations_and_uncertain_drills() {
    use crate::runtime::query_request::{PreparedRegistry, QueryRequest, QueryRequestExecutor};
    let dir = tempfile::tempdir().expect("tempdir");
    let db_paths: Vec<PathBuf> = (0..3)
        .map(|i| dir.path().join(format!("b84d_node_{i}.rdb")))
        .collect();
    let cluster_rt = test_cluster_rt(6);
    cluster_rt.block_on(async {
        let stride = PRODUCTION_HASH_SLOT_COUNT / 3;
        let cluster = TestGrpcCluster::start_3n_persistent("b84d-3n", &db_paths, false);
        let create_sql = "CREATE TABLE items (id INT PRIMARY KEY, tag TEXT, grp INT)";
        cluster.establish_collection("items", "id", Some(create_sql), 3, 3, true);
        for rt in &cluster.rts {
            let _guard = LocalExecGuard::enter();
            rt.exec("CREATE INDEX idx_items_tag ON items (tag) USING HASH");
        }
        let coll_id = CollectionId::new("items").unwrap();
        let rts_bg = cluster.rts.clone();
        let coords_bg = cluster.coords.clone();
        tokio::task::spawn_blocking(move || {
            let reg = PreparedRegistry::new();
            let exec = |node: usize, sql: &str| {
                QueryRequestExecutor::new(&rts_bg[node], &reg)
                    .execute(QueryRequest::sql(sql, vec![]))
                    .unwrap_or_else(|e| panic!("node-{node} `{sql}`: {e}"))
            };
            let sum_metrics = || -> ClusterBloomShadowMetricsSnapshot {
                coords_bg.iter().fold(
                    ClusterBloomShadowMetricsSnapshot::default(),
                    |mut acc, c| {
                        let s = c.cluster_bloom_shadow_metrics();
                        acc.enabled |= s.enabled;
                        acc.queries_total += s.queries_total;
                        acc.legs_total += s.legs_total;
                        acc.legs_proposed_prunable_total += s.legs_proposed_prunable_total;
                        acc.uncertain_included_total += s.uncertain_included_total;
                        acc.false_negatives_total += s.false_negatives_total;
                        acc.invalidations_total += s.invalidations_total;
                        acc
                    },
                )
            };
            exec(0, "INSERT INTO items (id, tag, grp) VALUES (1, 'rare_only', 7)");
            for id in 2..=15i64 {
                exec(
                    (id as usize) % 3,
                    &format!("INSERT INTO items (id, tag, grp) VALUES ({id}, 'dup_all', 100)"),
                );
            }
            let off_res = exec(0, "SELECT id, tag FROM items WHERE tag = 'rare_only'");
            assert_eq!(off_res.result.records.len(), 1);
            let m_off = sum_metrics();
            assert!(!m_off.enabled);
            assert_eq!(m_off.queries_total, 0);
            assert_eq!(m_off.legs_total, 0);
            assert_eq!(m_off.false_negatives_total, 0);
            for c in &coords_bg {
                c.set_cluster_bloom_shadow_mode(ClusterBloomShadowMode::Shadow);
            }
            let r_rare = exec(0, "SELECT id, tag FROM items WHERE tag = 'rare_only'");
            assert_eq!(r_rare.result.records.len(), 1);
            let r_absent = exec(1, "SELECT id, tag FROM items WHERE tag = 'absent_key'");
            assert_eq!(r_absent.result.records.len(), 0);
            let r_dup = exec(2, "SELECT id, tag FROM items WHERE tag = 'dup_all'");
            assert_eq!(r_dup.result.records.len(), 14);
            let r_cnt = exec(0, "SELECT COUNT(*) AS n FROM items WHERE tag = 'dup_all'");
            assert_eq!(
                r_cnt.result.records[0].get("n"),
                Some(&Value::Integer(14))
            );
            let m_shadow = sum_metrics();
            assert!(m_shadow.enabled);
            assert_eq!(m_shadow.queries_total, 4);
            assert_eq!(m_shadow.legs_total, 12);
            assert!(
                m_shadow.legs_proposed_prunable_total >= 4,
                "expected sparse + absent owners proposed prunable, got {m_shadow:?}"
            );
            assert_eq!(
                m_shadow.false_negatives_total, 0,
                "zero false negatives invariant violated: {m_shadow:?}"
            );
            let inv_before = sum_metrics().invalidations_total;
            exec(1, "INSERT INTO items (id, tag, grp) VALUES (200, 'absent_key', 9)");
            exec(2, "UPDATE items SET tag = 'updated_tag' WHERE id = 2");
            exec(0, "DELETE FROM items WHERE id = 1");
            let inv_after = sum_metrics().invalidations_total;
            assert!(
                inv_after > inv_before,
                "INSERT/UPDATE/DELETE must invalidate cached range Bloom filters (before={inv_before}, after={inv_after})"
            );
            let after_ins = exec(0, "SELECT id FROM items WHERE tag = 'absent_key'");
            assert_eq!(after_ins.result.records.len(), 1);
            let after_upd = exec(1, "SELECT id FROM items WHERE tag = 'updated_tag'");
            assert_eq!(after_upd.result.records.len(), 1);
            let after_del = exec(2, "SELECT id FROM items WHERE tag = 'rare_only'");
            assert_eq!(after_del.result.records.len(), 0);
            assert_eq!(
                sum_metrics().false_negatives_total,
                0,
                "post-mutation reads MUST have zero false negatives"
            );
            let unc_before = sum_metrics().uncertain_included_total;
            {
                let mut cache = coords_bg[0].cluster_bloom_cache.write();
                cache.max_entries = 0;
                cache.clear_all();
            }
            let r_cap = exec(0, "SELECT id FROM items WHERE tag = 'absent_key'");
            assert_eq!(r_cap.result.records.len(), 1);
            let unc_after_cap = sum_metrics().uncertain_included_total;
            assert!(
                unc_after_cap > unc_before,
                "budget cap must mark owner uncertain-included"
            );
            coords_bg[0].cluster_bloom_cache.write().max_entries =
                CLUSTER_BLOOM_DEFAULT_MAX_ENTRIES;
            let unc_before_inst = sum_metrics().uncertain_included_total;
            let _ = coords_bg[1]
                .snapshot_installs
                .begin(None, "items", 2, stride * 2);
            let _ = QueryRequestExecutor::new(&rts_bg[0], &reg).execute(QueryRequest::sql(
                "SELECT id FROM items WHERE tag = 'updated_tag'",
                vec![],
            ));
            let _ = coords_bg[1].finish_snapshot_install(None, "items", 2, stride * 2);
            let unc_after_inst = sum_metrics().uncertain_included_total;
            assert!(
                unc_after_inst > unc_before_inst,
                "pending snapshot install must mark owner uncertain-included"
            );
            let inv_before_epoch = sum_metrics().invalidations_total;
            let _ = exec(0, "SELECT id FROM items WHERE tag = 'dup_all'");
            let bumped = {
                let cat = coords_bg[0].catalog.read();
                let cur = cat.range(&coll_id, RangeId::new(1)).expect("range 1");
                let mut wire = WireRangeOwnership::from_range(cur);
                wire.ownership_epoch += 1;
                wire
            };
            for c in &coords_bg {
                c.apply_catalog_event(ClusterCatalogEvent::UpdateRange {
                    range: bumped.clone(),
                });
            }
            assert!(
                sum_metrics().invalidations_total > inv_before_epoch,
                "epoch bump UpdateRange must invalidate cached Bloom filter"
            );
            let r_after_epoch = exec(1, "SELECT id FROM items WHERE tag = 'dup_all'");
            assert_eq!(r_after_epoch.result.records.len(), 13);
            assert_eq!(
                sum_metrics().false_negatives_total,
                0,
                "false_negatives_total MUST stay strictly 0 across all drills"
            );
        })
        .await
        .expect("join b84d");
        cluster.shutdown(true).await;
    });
    cluster_rt.shutdown_timeout(Duration::from_secs(2));
}

#[test]
fn b104_paged_3n_count_star_across_single_and_all_owner_restarts_doc_table_and_ttl() {
    use crate::auth::{AuthConfig, AuthStore};
    use crate::grpc::{GrpcServerOptions, RedDBGrpcServer};
    use crate::replication::supervisor::{
        SupervisorConfig, SupervisorMode, SupervisorNode, SupervisorPeer,
    };
    use crate::replication::FailoverProfile;
    use crate::runtime::query_request::{PreparedRegistry, QueryRequest, QueryRequestExecutor};
    let dir = tempfile::tempdir().expect("tempdir");
    let node_ids = ["n0", "n1", "n2"];
    let db_paths: Vec<PathBuf> = node_ids
        .iter()
        .enumerate()
        .map(|(i, id)| dir.path().join(format!("b104_{id}_{i}.rdb")))
        .collect();
    let cluster_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("tokio rt");
    let addrs_for_phase3 = cluster_rt.block_on(async {
        let mut listeners = Vec::new();
        let mut addrs = Vec::new();
        let mut urls = Vec::new();
        for _ in 0..3 {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
            let addr = listener.local_addr().expect("addr").to_string();
            urls.push(format!("http://{addr}"));
            addrs.push(addr);
            listeners.push(listener);
        }
        let sup_peers: Vec<SupervisorPeer> = (0..3)
            .map(|i| SupervisorPeer::data(node_ids[i], &urls[i]))
            .collect();
        let cluster_peers: Vec<ClusterPeerInfo> = (0..3)
            .map(|i| ClusterPeerInfo::data(node_ids[i], &urls[i], "", ""))
            .collect();
        let open_paged_rt_retry = |db_path: &std::path::Path| -> RedDBRuntime {
            let mut last_err = None;
            for _ in 0..50 {
                match RedDBRuntime::with_options(
                    crate::api::RedDBOptions::persistent(db_path)
                        .with_bounded_disk_residency(true),
                ) {
                    Ok(rt) => return rt,
                    Err(err) => {
                        last_err = Some(err);
                        std::thread::sleep(Duration::from_millis(20));
                    }
                }
            }
            panic!("open paged rt {}: {:?}", db_path.display(), last_err);
        };
        let spawn_node = |idx: usize,
                          listener: std::net::TcpListener,
                          db_path: &std::path::Path,
                          addr: &str,
                          url: &str| {
            let rt = open_paged_rt_retry(db_path);
            rt.exec("SET CONFIG runtime.result_cache.enabled = false");
            let sup = SupervisorNode::new_data(
                rt.clone(),
                SupervisorConfig::from_failover_profile(
                    node_ids[idx],
                    url,
                    sup_peers.clone(),
                    FailoverProfile::CONSERVATIVE,
                )
                .with_mode(SupervisorMode::ShardedCluster),
            );
            let mut cfg = ClusterConfig::new(
                "b104-3n-paged",
                node_ids[idx],
                url,
                "",
                "",
                cluster_peers.clone(),
            );
            cfg.failover_unreachable_ms = 60_000;
            let coord = LiveClusterCoordinator::new(cfg, Arc::clone(&sup));
            coord
                .attach_runtime(rt.clone(), tokio::runtime::Handle::current())
                .expect("attach");
            rt.attach_cluster_coordinator(Arc::clone(&coord));
            let srv = RedDBGrpcServer::with_options(
                rt.clone(),
                GrpcServerOptions {
                    bind_addr: addr.to_string(),
                    tls: None,
                },
                Arc::new(AuthStore::new(AuthConfig {
                    require_auth: false,
                    ..AuthConfig::default()
                })),
            )
            .with_supervisor(Arc::clone(&sup));
            let server = tokio::spawn(async move {
                let _ = srv.serve_on(listener).await;
            });
            (rt, coord, sup, server)
        };
        let mut rts: Vec<Option<RedDBRuntime>> = Vec::new();
        let mut coords: Vec<Option<Arc<LiveClusterCoordinator>>> = Vec::new();
        let mut sups: Vec<Option<Arc<SupervisorNode>>> = Vec::new();
        let mut servers: Vec<Option<tokio::task::JoinHandle<()>>> = Vec::new();
        for (i, listener) in listeners.into_iter().enumerate() {
            let (rt, coord, sup, server) =
                spawn_node(i, listener, &db_paths[i], &addrs[i], &urls[i]);
            rts.push(Some(rt));
            coords.push(Some(coord));
            sups.push(Some(sup));
            servers.push(Some(server));
        }
        let create_doc_sql = "CREATE DOCUMENT bench_docs";
        let create_tbl_sql = "CREATE TABLE bench_tbl (id INT PRIMARY KEY, score INT)";
        for rt in rts.iter().flatten() {
            let _guard = LocalExecGuard::enter();
            rt.exec(create_doc_sql);
            rt.exec(create_tbl_sql);
        }
        let build_6_ranges = |coll_name: &str| -> Vec<WireRangeOwnership> {
            let coll_id = CollectionId::new(coll_name).unwrap();
            let stride = PRODUCTION_HASH_SLOT_COUNT / 6;
            (0..6usize)
                .map(|idx| {
                    let lo = if idx == 0 {
                        RangeBound::Min
                    } else {
                        RangeBound::Key((stride * idx as u16).to_be_bytes().to_vec())
                    };
                    let hi = if idx == 5 {
                        RangeBound::Max
                    } else {
                        RangeBound::Key((stride * (idx as u16 + 1)).to_be_bytes().to_vec())
                    };
                    let owner = idx % 3;
                    let m1 = (owner + 1) % 3;
                    let m2 = (owner + 2) % 3;
                    let range = RangeOwnership::establish(
                        coll_id.clone(),
                        RangeId::new((idx + 1) as u64),
                        ShardKeyMode::Hash,
                        RangeBounds::new(lo, hi).expect("bounds"),
                        node_identity_for_id(node_ids[owner]),
                        vec![
                            node_identity_for_id(node_ids[m1]),
                            node_identity_for_id(node_ids[m2]),
                        ],
                        PlacementMetadata::with_replication_factor(3),
                    );
                    WireRangeOwnership::from_range(&range)
                })
                .collect()
        };
        let doc_ev = ClusterCatalogEvent::EstablishCollection {
            collection: "bench_docs".into(),
            shard_column: DOCUMENT_SHARD_COLUMN.into(),
            shard_key_mode: "hash".into(),
            ranges: build_6_ranges("bench_docs"),
            time_bucket_ns: None,
        };
        let tbl_ev = ClusterCatalogEvent::EstablishCollection {
            collection: "bench_tbl".into(),
            shard_column: "id".into(),
            shard_key_mode: "hash".into(),
            ranges: build_6_ranges("bench_tbl"),
            time_bucket_ns: None,
        };
        let apply_catalog = |c: &Arc<LiveClusterCoordinator>| {
            c.apply_catalog_event(doc_ev.clone());
            c.apply_catalog_event(tbl_ev.clone());
            {
                let mut ddl = c.known_ddl_sqls.write();
                ddl.insert(
                    "bench_docs".into(),
                    (create_doc_sql.into(), DOCUMENT_SHARD_COLUMN.into()),
                );
                ddl.insert("bench_tbl".into(), (create_tbl_sql.into(), "id".into()));
            }
            if let Some(rt) = c.runtime.get() {
                c.recover_persisted_owner_cursors(rt);
            }
        };
        for c in coords.iter().flatten() {
            apply_catalog(c);
        }
        let mut n1_doc_ids = Vec::new();
        let mut n1_tbl_ids = Vec::new();
        {
            let cat = coords[0].as_ref().unwrap().catalog.read();
            let doc_cid = CollectionId::new("bench_docs").unwrap();
            let tbl_cid = CollectionId::new("bench_tbl").unwrap();
            for id in 1..=60i64 {
                if let Some(r) = cat.route_shard_key(&doc_cid, &format!("\"d{id}\"").into_bytes())
                {
                    if node_id_from_identity(r.owner()) == "n1" {
                        n1_doc_ids.push(id);
                    }
                }
                if let Some(r) = cat
                    .route_shard_key(&tbl_cid, &value_to_shard_key_bytes(&Value::Integer(id)))
                {
                    if node_id_from_identity(r.owner()) == "n1" {
                        n1_tbl_ids.push(id);
                    }
                }
            }
        }
        assert!(n1_doc_ids.len() >= 4 && n1_tbl_ids.len() >= 4);
        let rts_seed: Vec<_> = rts.iter().map(|r| r.as_ref().unwrap().clone()).collect();
        let coords_seed: Vec<_> = coords.iter().map(|c| Arc::clone(c.as_ref().unwrap())).collect();
        tokio::task::spawn_blocking(move || {
            let reg = PreparedRegistry::new();
            for id in 1..=60i64 {
                QueryRequestExecutor::new(&rts_seed[(id as usize) % 3], &reg)
                    .execute(QueryRequest::sql(
                        &format!(
                            r#"INSERT INTO bench_docs DOCUMENT VALUES ({{"id":"d{id}","doc_id":{id},"score":{}}})"#,
                            id % 5
                        ),
                        vec![],
                    ))
                    .expect("seed doc");
                QueryRequestExecutor::new(&rts_seed[(id as usize) % 3], &reg)
                    .execute(QueryRequest::sql(
                        &format!(
                            "INSERT INTO bench_tbl (id, score) VALUES ({id}, {})",
                            id % 5
                        ),
                        vec![],
                    ))
                    .expect("seed tbl");
            }
            QueryRequestExecutor::new(&rts_seed[1], &reg)
                .execute(QueryRequest::sql(
                    r#"INSERT INTO bench_docs DOCUMENT VALUES ({"id":"d_exp","doc_id":999999,"score":99}) WITH EXPIRES AT 1000"#,
                    vec![],
                ))
                .expect("seed expired doc");
            QueryRequestExecutor::new(&rts_seed[1], &reg)
                .execute(QueryRequest::sql(
                    "INSERT INTO bench_tbl (id, score) VALUES (999999, 99) WITH EXPIRES AT 1000",
                    vec![],
                ))
                .expect("seed expired tbl");
            for coll in ["bench_docs", "bench_tbl"] {
                for rid in 1..=6u64 {
                    let deadline = Instant::now() + Duration::from_secs(10);
                    loop {
                        let lsns: Vec<u64> = coords_seed
                            .iter()
                            .map(|c| c.local_range_applied_lsn(coll, rid))
                            .collect();
                        let max_l = *lsns.iter().max().unwrap_or(&0);
                        if max_l > 0 && lsns.iter().all(|&l| l == max_l) {
                            break;
                        }
                        assert!(Instant::now() < deadline, "{coll}/{rid}: {lsns:?}");
                        std::thread::sleep(Duration::from_millis(15));
                    }
                }
            }
        })
        .await
        .expect("join seed");
        let verify_counts = |rts_v: Vec<RedDBRuntime>, expected: i64, phase: &'static str| {
            tokio::task::spawn_blocking(move || {
                let reg = PreparedRegistry::new();
                for node in 0..3 {
                    let doc_cnt = QueryRequestExecutor::new(&rts_v[node], &reg)
                        .execute(QueryRequest::sql(
                            "SELECT COUNT(*) AS n FROM bench_docs",
                            vec![],
                        ))
                        .expect("doc count(*)");
                    assert_eq!(
                        doc_cnt.result.records[0].get("n"),
                        Some(&Value::Integer(expected)),
                        "{phase}: node {node} predicate-less bench_docs COUNT(*) mismatch"
                    );
                    let doc_pred = QueryRequestExecutor::new(&rts_v[node], &reg)
                        .execute(QueryRequest::sql(
                            "SELECT COUNT(*) AS n FROM bench_docs WHERE doc_id >= 1",
                            vec![],
                        ))
                        .expect("doc predicated count(*)");
                    assert_eq!(
                        doc_pred.result.records[0].get("n"),
                        Some(&Value::Integer(expected)),
                        "{phase}: node {node} predicated bench_docs COUNT(*) mismatch"
                    );
                    let tbl_cnt = QueryRequestExecutor::new(&rts_v[node], &reg)
                        .execute(QueryRequest::sql(
                            "SELECT COUNT(*) AS n FROM bench_tbl",
                            vec![],
                        ))
                        .expect("tbl count(*)");
                    assert_eq!(
                        tbl_cnt.result.records[0].get("n"),
                        Some(&Value::Integer(expected)),
                        "{phase}: node {node} predicate-less bench_tbl COUNT(*) mismatch"
                    );
                    let tbl_pred = QueryRequestExecutor::new(&rts_v[node], &reg)
                        .execute(QueryRequest::sql(
                            "SELECT COUNT(*) AS n FROM bench_tbl WHERE id >= 1",
                            vec![],
                        ))
                        .expect("tbl predicated count(*)");
                    assert_eq!(
                        tbl_pred.result.records[0].get("n"),
                        Some(&Value::Integer(expected)),
                        "{phase}: node {node} predicated bench_tbl COUNT(*) mismatch"
                    );
                }
            })
        };
        verify_counts(
            rts.iter().map(|r| r.as_ref().unwrap().clone()).collect(),
            60,
            "pre-restart",
        )
        .await
        .expect("verify pre-restart");
        rts[1].as_ref().unwrap().checkpoint().expect("checkpoint n1");
        coords[1].as_ref().unwrap().clear_mirror_shippers();
        sups[1].as_ref().unwrap().stop();
        if let Some(mut srv) = servers[1].take() {
            srv.abort();
            let _ = (&mut srv).await;
        }
        rts[1].as_ref().unwrap().detach_cluster_coordinator();
        rts[1]
            .as_ref()
            .unwrap()
            .graceful_shutdown(true)
            .expect("shutdown n1");
        drop(coords[1].take());
        drop(sups[1].take());
        drop(rts[1].take());
        for peer in [0usize, 2usize] {
            coords[peer].as_ref().unwrap().clear_mirror_shippers();
            sups[peer].as_ref().unwrap().evict_peer_channel(&urls[1]);
        }
        let listener_1 = std::net::TcpListener::bind(&addrs[1]).expect("rebind n1");
        let (rt1, coord1, sup1, srv1) =
            spawn_node(1, listener_1, &db_paths[1], &addrs[1], &urls[1]);
        apply_catalog(&coord1);
        assert!(
            rt1.db()
                .store()
                .get_collection("bench_docs")
                .expect("docs coll")
                .has_backing(),
            "reopened paged n1 bench_docs must be disk-backed"
        );
        assert!(
            rt1.db()
                .store()
                .get_collection("bench_tbl")
                .expect("tbl coll")
                .has_backing(),
            "reopened paged n1 bench_tbl must be disk-backed"
        );
        rts[1] = Some(rt1);
        coords[1] = Some(coord1);
        sups[1] = Some(sup1);
        servers[1] = Some(srv1);
        verify_counts(
            rts.iter().map(|r| r.as_ref().unwrap().clone()).collect(),
            60,
            "after-n1-reopen-before-mutations",
        )
        .await
        .expect("verify after n1 reopen");
        let upd_doc = n1_doc_ids[0];
        let del_doc_a = n1_doc_ids[1];
        let del_doc_b = n1_doc_ids[2];
        let upd_tbl = n1_tbl_ids[0];
        let del_tbl_a = n1_tbl_ids[1];
        let del_tbl_b = n1_tbl_ids[2];
        let rts_mut: Vec<_> = rts.iter().map(|r| r.as_ref().unwrap().clone()).collect();
        tokio::task::spawn_blocking(move || {
            let reg = PreparedRegistry::new();
            QueryRequestExecutor::new(&rts_mut[1], &reg)
                .execute(QueryRequest::sql(
                    &format!("UPDATE bench_docs SET score = 42 WHERE doc_id = {upd_doc}"),
                    vec![],
                ))
                .expect("update doc");
            QueryRequestExecutor::new(&rts_mut[0], &reg)
                .execute(QueryRequest::sql(
                    &format!("DELETE FROM bench_docs WHERE doc_id = {del_doc_a}"),
                    vec![],
                ))
                .expect("delete doc a");
            QueryRequestExecutor::new(&rts_mut[2], &reg)
                .execute(QueryRequest::sql(
                    &format!("DELETE FROM bench_docs WHERE doc_id = {del_doc_b}"),
                    vec![],
                ))
                .expect("delete doc b");
            QueryRequestExecutor::new(&rts_mut[1], &reg)
                .execute(QueryRequest::sql(
                    &format!("UPDATE bench_tbl SET score = 42 WHERE id = {upd_tbl}"),
                    vec![],
                ))
                .expect("update tbl");
            QueryRequestExecutor::new(&rts_mut[0], &reg)
                .execute(QueryRequest::sql(
                    &format!("DELETE FROM bench_tbl WHERE id = {del_tbl_a}"),
                    vec![],
                ))
                .expect("delete tbl a");
            QueryRequestExecutor::new(&rts_mut[2], &reg)
                .execute(QueryRequest::sql(
                    &format!("DELETE FROM bench_tbl WHERE id = {del_tbl_b}"),
                    vec![],
                ))
                .expect("delete tbl b");
        })
        .await
        .expect("join mutations");
        verify_counts(
            rts.iter().map(|r| r.as_ref().unwrap().clone()).collect(),
            58,
            "after-n1-reopen-and-mutations",
        )
        .await
        .expect("verify after mutations");
        for i in 0..3 {
            rts[i].as_ref().unwrap().checkpoint().expect("checkpoint all");
            coords[i].as_ref().unwrap().clear_mirror_shippers();
            for peer_url in &urls {
                sups[i].as_ref().unwrap().evict_peer_channel(peer_url);
            }
            sups[i].as_ref().unwrap().stop();
            if let Some(mut srv) = servers[i].take() {
                srv.abort();
                let _ = (&mut srv).await;
            }
        }
        for i in 0..3 {
            rts[i].as_ref().unwrap().detach_cluster_coordinator();
            rts[i]
                .as_ref()
                .unwrap()
                .graceful_shutdown(true)
                .expect("shutdown all");
            drop(coords[i].take());
            drop(sups[i].take());
            drop(rts[i].take());
        }
        (addrs, urls, doc_ev, tbl_ev)
    });
    cluster_rt.shutdown_timeout(Duration::from_secs(2));
    let (addrs, urls, doc_ev, tbl_ev) = addrs_for_phase3;
    let cluster_rt_2 = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("tokio rt 2");
    cluster_rt_2.block_on(async {
        let sup_peers: Vec<SupervisorPeer> = (0..3)
            .map(|i| SupervisorPeer::data(node_ids[i], &urls[i]))
            .collect();
        let cluster_peers: Vec<ClusterPeerInfo> = (0..3)
            .map(|i| ClusterPeerInfo::data(node_ids[i], &urls[i], "", ""))
            .collect();
        let create_doc_sql = "CREATE DOCUMENT bench_docs";
        let create_tbl_sql = "CREATE TABLE bench_tbl (id INT PRIMARY KEY, score INT)";
        let mut rts = Vec::new();
        let mut coords = Vec::new();
        let mut sups = Vec::new();
        let mut servers = Vec::new();
        for i in 0..3 {
            let listener = std::net::TcpListener::bind(&addrs[i]).expect("rebind all");
            let rt = {
                let mut last_err = None;
                let mut opened = None;
                for _ in 0..100 {
                    match RedDBRuntime::with_options(
                        crate::api::RedDBOptions::persistent(&db_paths[i])
                            .with_bounded_disk_residency(true),
                    ) {
                        Ok(rt) => {
                            opened = Some(rt);
                            break;
                        }
                        Err(err) => {
                            last_err = Some(err);
                            std::thread::sleep(Duration::from_millis(25));
                        }
                    }
                }
                opened.unwrap_or_else(|| {
                    panic!("reopen paged rt {}: {:?}", db_paths[i].display(), last_err)
                })
            };
            rt.exec("SET CONFIG runtime.result_cache.enabled = false");
            let sup = SupervisorNode::new_data(
                rt.clone(),
                SupervisorConfig::from_failover_profile(
                    node_ids[i],
                    &urls[i],
                    sup_peers.clone(),
                    FailoverProfile::CONSERVATIVE,
                )
                .with_mode(SupervisorMode::ShardedCluster),
            );
            let mut cfg = ClusterConfig::new(
                "b104-3n-paged",
                node_ids[i],
                &urls[i],
                "",
                "",
                cluster_peers.clone(),
            );
            cfg.failover_unreachable_ms = 60_000;
            let coord = LiveClusterCoordinator::new(cfg, Arc::clone(&sup));
            coord
                .attach_runtime(rt.clone(), tokio::runtime::Handle::current())
                .expect("attach");
            rt.attach_cluster_coordinator(Arc::clone(&coord));
            coord.apply_catalog_event(doc_ev.clone());
            coord.apply_catalog_event(tbl_ev.clone());
            {
                let mut ddl = coord.known_ddl_sqls.write();
                ddl.insert(
                    "bench_docs".into(),
                    (create_doc_sql.into(), DOCUMENT_SHARD_COLUMN.into()),
                );
                ddl.insert("bench_tbl".into(), (create_tbl_sql.into(), "id".into()));
            }
            coord.recover_persisted_owner_cursors(&rt);
            assert!(rt
                .db()
                .store()
                .get_collection("bench_docs")
                .expect("docs")
                .has_backing());
            assert!(rt
                .db()
                .store()
                .get_collection("bench_tbl")
                .expect("tbl")
                .has_backing());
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
        let rts_v = rts.clone();
        tokio::task::spawn_blocking(move || {
            let reg = PreparedRegistry::new();
            for node in 0..3 {
                let doc_cnt = QueryRequestExecutor::new(&rts_v[node], &reg)
                    .execute(QueryRequest::sql(
                        "SELECT COUNT(*) AS n FROM bench_docs",
                        vec![],
                    ))
                    .expect("full reopen doc count(*)");
                assert_eq!(
                    doc_cnt.result.records[0].get("n"),
                    Some(&Value::Integer(58)),
                    "all-3-reopen: node {node} predicate-less bench_docs COUNT(*) mismatch"
                );
                let tbl_cnt = QueryRequestExecutor::new(&rts_v[node], &reg)
                    .execute(QueryRequest::sql(
                        "SELECT COUNT(*) AS n FROM bench_tbl",
                        vec![],
                    ))
                    .expect("full reopen tbl count(*)");
                assert_eq!(
                    tbl_cnt.result.records[0].get("n"),
                    Some(&Value::Integer(58)),
                    "all-3-reopen: node {node} predicate-less bench_tbl COUNT(*) mismatch"
                );
            }
        })
        .await
        .expect("verify full 3-owner reopen");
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
            rt.graceful_shutdown(true).expect("final shutdown");
        }
        drop(coords);
        drop(sups);
        drop(rts);
    });
    cluster_rt_2.shutdown_timeout(Duration::from_secs(2));
}

fn with_scatter_order_cluster(
    data_dir: Option<&std::path::Path>,
    run: impl FnOnce(Vec<RedDBRuntime>, Vec<Arc<LiveClusterCoordinator>>) -> tokio::task::JoinHandle<()>,
) {
    let node_ids = ["n0", "n1", "n2"];
    let cluster_rt = test_cluster_rt(4);
    cluster_rt.block_on(async {
        let cluster = TestGrpcCluster::start(
            "b104b-3n",
            &node_ids,
            crate::replication::FailoverProfile::CONSERVATIVE,
            Some(60_000),
            true,
            true,
            |i| {
                match data_dir {
                    Some(dir) => RedDBRuntime::with_options(crate::api::RedDBOptions::persistent(
                        dir.join(format!("{}.rdb", node_ids[i])),
                    )),
                    None => RedDBRuntime::in_memory(),
                }
                .expect("open scatter runtime")
            },
        );
        cluster.establish_collection(
            "bench_docs",
            DOCUMENT_SHARD_COLUMN,
            Some("CREATE DOCUMENT bench_docs"),
            6,
            3,
            true,
        );
        cluster.establish_collection(
            "bench_tbl",
            "id",
            Some("CREATE TABLE bench_tbl (id INT PRIMARY KEY, grp TEXT, score INT)"),
            6,
            3,
            true,
        );
        run(cluster.rts.clone(), cluster.coords.clone())
            .await
            .expect("scatter test");
        cluster.shutdown(true).await;
    });
    cluster_rt.shutdown_timeout(Duration::from_secs(2));
}

#[test]
fn b104b_distributed_order_by_hidden_sort_keys_and_desc_nulls_parity() {
    use crate::runtime::query_request::{PreparedRegistry, QueryRequest, QueryRequestExecutor};
    let dir = tempfile::tempdir().expect("tempdir");
    with_scatter_order_cluster(Some(dir.path()), |rts_bg, _| {
        tokio::task::spawn_blocking(move || {
            let reg = PreparedRegistry::new();
            for id in 1..=36i64 {
                let (doc_score_json, tbl_score_sql, grp) = if id >= 34 {
                    ("null".to_string(), "NULL".to_string(), "grp_null")
                } else {
                    let score = ((id * 37) % 100) + 1;
                    let g = if id % 2 == 0 { "grp_hi" } else { "grp_lo" };
                    (score.to_string(), score.to_string(), g)
                };
                QueryRequestExecutor::new(&rts_bg[(id as usize) % 3], &reg)
                    .execute(QueryRequest::sql(
                        &format!(
                            r#"INSERT INTO bench_docs DOCUMENT VALUES ({{"id":"d{id}","doc_id":{id},"score":{doc_score_json}}})"#
                        ),
                        vec![],
                    ))
                    .expect("seed doc");
                QueryRequestExecutor::new(&rts_bg[(id as usize) % 3], &reg)
                    .execute(QueryRequest::sql(
                        &format!(
                            "INSERT INTO bench_tbl (id, grp, score) VALUES ({id}, '{grp}', {tbl_score_sql})"
                        ),
                        vec![],
                    ))
                    .expect("seed tbl");
            }
            for node in 0..3 {
                let doc_with = QueryRequestExecutor::new(&rts_bg[node], &reg)
                    .execute(QueryRequest::sql(
                        "SELECT doc_id, score FROM bench_docs ORDER BY score DESC NULLS LAST, doc_id ASC LIMIT 12 OFFSET 12",
                        vec![],
                    ))
                    .expect("doc with score");
                let doc_without = QueryRequestExecutor::new(&rts_bg[node], &reg)
                    .execute(QueryRequest::sql(
                        "SELECT doc_id FROM bench_docs ORDER BY score DESC NULLS LAST, doc_id ASC LIMIT 12 OFFSET 12",
                        vec![],
                    ))
                    .expect("doc without score");
                let ids_with: Vec<String> = doc_with
                    .result
                    .records
                    .iter()
                    .map(|r| r.get("doc_id").unwrap().display_string())
                    .collect();
                let ids_without: Vec<String> = doc_without
                    .result
                    .records
                    .iter()
                    .map(|r| r.get("doc_id").unwrap().display_string())
                    .collect();
                assert_eq!(ids_with.len(), 12);
                assert_eq!(
                    ids_without, ids_with,
                    "node {node} DOCUMENT ORDER BY hidden sort key mismatch"
                );
                assert_eq!(
                    doc_without.result.columns,
                    vec!["doc_id".to_string()],
                    "node {node} DOCUMENT projected columns must not leak hidden sort keys"
                );
                for rec in &doc_without.result.records {
                    assert!(
                        !rec.iter_fields()
                            .any(|(k, _)| k.starts_with("__reddb_sort_key_")),
                        "hidden sort key leaked into DOCUMENT record"
                    );
                }
                let tbl_with = QueryRequestExecutor::new(&rts_bg[node], &reg)
                    .execute(QueryRequest::sql(
                        "SELECT id, score FROM bench_tbl ORDER BY score DESC NULLS LAST, id ASC LIMIT 12 OFFSET 12",
                        vec![],
                    ))
                    .expect("tbl with score");
                let tbl_without = QueryRequestExecutor::new(&rts_bg[node], &reg)
                    .execute(QueryRequest::sql(
                        "SELECT id FROM bench_tbl ORDER BY score DESC NULLS LAST, id ASC LIMIT 12 OFFSET 12",
                        vec![],
                    ))
                    .expect("tbl without score");
                let tbl_ids_with: Vec<Value> = tbl_with
                    .result
                    .records
                    .iter()
                    .map(|r| r.get("id").unwrap().clone())
                    .collect();
                let tbl_ids_without: Vec<Value> = tbl_without
                    .result
                    .records
                    .iter()
                    .map(|r| r.get("id").unwrap().clone())
                    .collect();
                assert_eq!(tbl_ids_with.len(), 12);
                assert_eq!(
                    tbl_ids_without, tbl_ids_with,
                    "node {node} TABLE ORDER BY hidden sort key mismatch"
                );
                assert_eq!(tbl_without.result.columns, vec!["id".to_string()]);
                let tbl_alias = QueryRequestExecutor::new(&rts_bg[node], &reg)
                    .execute(QueryRequest::sql(
                        "SELECT id AS item_id FROM bench_tbl ORDER BY score DESC NULLS LAST, id ASC LIMIT 12 OFFSET 12",
                        vec![],
                    ))
                    .expect("tbl aliased");
                let alias_ids: Vec<Value> = tbl_alias
                    .result
                    .records
                    .iter()
                    .map(|r| r.get("item_id").unwrap().clone())
                    .collect();
                assert_eq!(alias_ids, tbl_ids_with);
                assert_eq!(tbl_alias.result.columns, vec!["item_id".to_string()]);
                let nulls_last = QueryRequestExecutor::new(&rts_bg[node], &reg)
                    .execute(QueryRequest::sql(
                        "SELECT id FROM bench_tbl ORDER BY score DESC NULLS LAST, id ASC",
                        vec![],
                    ))
                    .expect("desc nulls last");
                let nl_ids: Vec<i64> = nulls_last
                    .result
                    .records
                    .iter()
                    .map(|r| match r.get("id").unwrap() {
                        Value::Integer(v) => *v,
                        other => panic!("unexpected id {other:?}"),
                    })
                    .collect();
                assert_eq!(
                    &nl_ids[33..36],
                    &[34, 35, 36],
                    "DESC NULLS LAST must place NULLs last"
                );
                let nulls_first = QueryRequestExecutor::new(&rts_bg[node], &reg)
                    .execute(QueryRequest::sql(
                        "SELECT id FROM bench_tbl ORDER BY score DESC NULLS FIRST, id ASC",
                        vec![],
                    ))
                    .expect("desc nulls first");
                let nf_ids: Vec<i64> = nulls_first
                    .result
                    .records
                    .iter()
                    .map(|r| match r.get("id").unwrap() {
                        Value::Integer(v) => *v,
                        other => panic!("unexpected id {other:?}"),
                    })
                    .collect();
                assert_eq!(
                    &nf_ids[0..3],
                    &[34, 35, 36],
                    "DESC NULLS FIRST must place NULLs first"
                );
                let gb_last = QueryRequestExecutor::new(&rts_bg[node], &reg)
                    .execute(QueryRequest::sql(
                        "SELECT grp, SUM(score) AS total FROM bench_tbl GROUP BY grp ORDER BY SUM(score) DESC NULLS LAST, grp ASC",
                        vec![],
                    ))
                    .expect("gb desc nulls last");
                let gb_last_grps: Vec<String> = gb_last
                    .result
                    .records
                    .iter()
                    .map(|r| {
                        r.get("grp")
                            .unwrap()
                            .display_string()
                            .trim_matches('\'')
                            .to_string()
                    })
                    .collect();
                assert_eq!(gb_last_grps.len(), 3);
                assert_eq!(
                    gb_last_grps.last().map(String::as_str),
                    Some("grp_null"),
                    "node {node} GROUP BY ORDER BY SUM(score) DESC NULLS LAST must place NULL group LAST, got {gb_last_grps:?}"
                );
                let gb_first = QueryRequestExecutor::new(&rts_bg[node], &reg)
                    .execute(QueryRequest::sql(
                        "SELECT grp, SUM(score) AS total FROM bench_tbl GROUP BY grp ORDER BY SUM(score) DESC NULLS FIRST, grp ASC",
                        vec![],
                    ))
                    .expect("gb desc nulls first");
                let gb_first_grps: Vec<String> = gb_first
                    .result
                    .records
                    .iter()
                    .map(|r| {
                        r.get("grp")
                            .unwrap()
                            .display_string()
                            .trim_matches('\'')
                            .to_string()
                    })
                    .collect();
                assert_eq!(gb_first_grps.len(), 3);
                assert_eq!(
                    gb_first_grps.first().map(String::as_str),
                    Some("grp_null"),
                    "node {node} GROUP BY ORDER BY SUM(score) DESC NULLS FIRST must place NULL group FIRST, got {gb_first_grps:?}"
                );
            }
        })
    });
}

#[test]
fn b113_prometheus_metrics_exposes_cluster_routing_and_direct_doc_agg() {
    use crate::runtime::query_request::{PreparedRegistry, QueryRequest, QueryRequestExecutor};
    use crate::server::RedDBServer;
    use reddb_types::Value;
    fn scrape_metric(rt: &RedDBRuntime, name: &str) -> u64 {
        let resp = RedDBServer::new(rt.clone()).handle_metrics();
        assert_eq!(resp.status, 200);
        let body = String::from_utf8(resp.body.to_vec()).expect("utf8 metrics");
        assert!(
            body.contains(&format!("# HELP {name} "))
                && body.contains(&format!("# TYPE {name} counter")),
            "missing HELP/TYPE header for `{name}` in /metrics"
        );
        for line in body.lines() {
            if let Some(rest) = line.strip_prefix(name) {
                if let Some(val_str) = rest.strip_prefix(' ') {
                    return val_str
                        .trim()
                        .parse::<u64>()
                        .unwrap_or_else(|e| panic!("invalid value for `{name}` ({line}): {e}"));
                }
            }
        }
        panic!("metric `{name}` not found in /metrics:\n{body}");
    }
    let dir = tempfile::tempdir().expect("tempdir");
    let db_paths: Vec<std::path::PathBuf> = (0..3)
        .map(|i| dir.path().join(format!("b113_n{i}.rdb")))
        .collect();
    let cluster_rt = test_cluster_rt(4);
    cluster_rt.block_on(async {
        let cluster = TestGrpcCluster::start(
            "b113-3n",
            &["b113-n1", "b113-n2", "b113-n3"],
            crate::replication::FailoverProfile::CONSERVATIVE,
            Some(60_000),
            true,
            true,
            |i| {
                RedDBRuntime::with_options(crate::api::RedDBOptions::persistent(&db_paths[i]))
                    .expect("open rt")
            },
        );
        cluster.establish_collection(
            "b113_tbl",
            "id",
            Some("CREATE TABLE b113_tbl (id INT PRIMARY KEY, score INT)"),
            6,
            3,
            true,
        );
        cluster.establish_collection(
            "b113_docs",
            DOCUMENT_SHARD_COLUMN,
            Some("CREATE DOCUMENT b113_docs"),
            6,
            3,
            true,
        );
        let rts_bg = cluster.rts.clone();
        let coords_bg = cluster.coords.clone();
        tokio::task::spawn_blocking(move || {
            let reg = PreparedRegistry::new();
            let mut n0_owned_ids = Vec::new();
            let mut n1_owned_ids = Vec::new();
            let coll_id = CollectionId::new("b113_tbl").unwrap();
            for id in 1i64..=36 {
                let key = value_to_shard_key_bytes(&Value::Integer(id));
                let owner = coords_bg[0]
                    .catalog
                    .read()
                    .route_shard_key(&coll_id, &key)
                    .expect("route")
                    .owner()
                    .clone();
                if owner == node_identity_for_id("b113-n1") {
                    n0_owned_ids.push(id);
                } else if owner == node_identity_for_id("b113-n2") {
                    n1_owned_ids.push(id);
                }
                QueryRequestExecutor::new(&rts_bg[0], &reg)
                    .execute(QueryRequest::sql(
                        &format!("INSERT INTO b113_tbl (id, score) VALUES ({id}, {})", id * 10),
                        vec![],
                    ))
                    .expect("insert tbl");
                let region = match id % 3 {
                    0 => "east",
                    1 => "west",
                    _ => "north",
                };
                QueryRequestExecutor::new(&rts_bg[0], &reg)
                    .execute(QueryRequest::sql(
                        &format!(
                            r#"INSERT INTO b113_docs DOCUMENT VALUES ({{"id":"d{id}","region":"{region}","amount":{}}})"#,
                            id * 5
                        ),
                        vec![],
                    ))
                    .expect("insert doc");
            }
            assert!(n0_owned_ids.len() >= 3, "need >=3 n0 keys");
            assert!(n1_owned_ids.len() >= 3, "need >=3 n1 keys");
            let n0_local_before = scrape_metric(&rts_bg[0], "reddb_cluster_local_handled_total");
            let n0_fwd_before =
                scrape_metric(&rts_bg[0], "reddb_cluster_forwarded_requests_total");
            for &id in &n0_owned_ids[..3] {
                let res = QueryRequestExecutor::new(&rts_bg[0], &reg)
                    .execute(QueryRequest::sql(
                        &format!("SELECT id, score FROM b113_tbl WHERE id = {id}"),
                        vec![],
                    ))
                    .expect("local point read");
                assert_eq!(res.result.records.len(), 1);
            }
            let n0_local_after_direct =
                scrape_metric(&rts_bg[0], "reddb_cluster_local_handled_total");
            let n0_fwd_after_direct =
                scrape_metric(&rts_bg[0], "reddb_cluster_forwarded_requests_total");
            assert_eq!(n0_local_after_direct - n0_local_before, 3);
            assert_eq!(n0_fwd_after_direct - n0_fwd_before, 0);
            let n1_local_before = scrape_metric(&rts_bg[1], "reddb_cluster_local_handled_total");
            for &id in &n1_owned_ids[..3] {
                let res = QueryRequestExecutor::new(&rts_bg[0], &reg)
                    .execute(QueryRequest::sql(
                        &format!("SELECT id, score FROM b113_tbl WHERE id = {id}"),
                        vec![],
                    ))
                    .expect("forwarded point read");
                assert_eq!(res.result.records.len(), 1);
            }
            let n0_local_after_fwd =
                scrape_metric(&rts_bg[0], "reddb_cluster_local_handled_total");
            let n0_fwd_after_fwd =
                scrape_metric(&rts_bg[0], "reddb_cluster_forwarded_requests_total");
            let n1_local_after_fwd =
                scrape_metric(&rts_bg[1], "reddb_cluster_local_handled_total");
            assert_eq!(n0_local_after_fwd - n0_local_after_direct, 0);
            assert_eq!(n0_fwd_after_fwd - n0_fwd_after_direct, 3);
            assert_eq!(
                n1_local_after_fwd - n1_local_before,
                0,
                "forwarded RPC hop must not inflate receiving owner's direct local_handled_total"
            );
            let doc_agg_before: u64 = (0..3)
                .map(|i| {
                    scrape_metric(
                        &rts_bg[i],
                        "reddb_document_direct_partial_agg_legs_total",
                    )
                })
                .sum();
            let agg_res = QueryRequestExecutor::new(&rts_bg[0], &reg)
                .execute(QueryRequest::sql(
                    "SELECT region, COUNT(*) AS cnt, SUM(amount) AS total FROM b113_docs GROUP BY region ORDER BY region ASC",
                    vec![],
                ))
                .expect("doc group by");
            assert_eq!(agg_res.result.records.len(), 3);
            let doc_agg_after: u64 = (0..3)
                .map(|i| {
                    scrape_metric(
                        &rts_bg[i],
                        "reddb_document_direct_partial_agg_legs_total",
                    )
                })
                .sum();
            assert!(
                doc_agg_after >= doc_agg_before + 3,
                "expected all 3 owners to serve direct doc partial agg via /metrics (before={doc_agg_before}, after={doc_agg_after})"
            );
            for metric_name in [
                "reddb_hypertable_zone_blocks_total",
                "reddb_hypertable_zone_blocks_candidate_total",
                "reddb_hypertable_projection_hits_total",
                "reddb_hypertable_projection_rebuilds_total",
                "reddb_btree_subtree_summary_hits_total",
                "reddb_btree_subtree_summary_grouped_hits_total",
                "reddb_btree_subtree_summary_prefix_range_hits_total",
                "reddb_btree_subtree_summary_interior_leaves_skipped_total",
                "reddb_btree_subtree_summary_boundary_leaves_visited_total",
                "reddb_btree_subtree_summary_repaired_rows_total",
                "reddb_btree_subtree_summary_fallbacks_total",
            ] {
                let _ = scrape_metric(&rts_bg[0], metric_name);
            }
        })
        .await
        .expect("join b113");
        cluster.shutdown(true).await;
    });
    cluster_rt.shutdown_timeout(Duration::from_secs(2));
}

#[test]
fn b122_topk_budget_fail_closed_controls() {
    let parse_tq = |sql: &str| -> TableQuery {
        match parse_multi(sql).expect("parse sql") {
            QueryExpr::Table(tq) => tq,
            other => panic!("expected TableQuery for `{sql}`, got {other:?}"),
        }
    };
    let mut tq = parse_tq("SELECT id, score FROM t ORDER BY score DESC, id ASC LIMIT 10");
    let plan = plan_and_inject_scatter_sort_keys(&mut tq, false)
        .expect("plan")
        .expect("some plan");
    assert_eq!(
        scatter_leg_topk_budget(&tq, Some(&plan), tq.limit),
        Some(10)
    );
    let mut tq_off =
        parse_tq("SELECT id, score FROM t ORDER BY score DESC, id ASC LIMIT 10 OFFSET 40");
    let plan_off = plan_and_inject_scatter_sort_keys(&mut tq_off, false)
        .expect("plan")
        .expect("some plan");
    assert_eq!(
        scatter_leg_topk_budget(&tq_off, Some(&plan_off), tq_off.limit),
        Some(50)
    );
    let mut tq_ovf = tq.clone();
    tq_ovf.offset = Some(u64::MAX - 5);
    assert_eq!(
        scatter_leg_topk_budget(&tq_ovf, Some(&plan), Some(10)),
        None
    );
    assert_eq!(scatter_leg_topk_budget(&tq, None, tq.limit), None);
    assert!(parse_multi("SELECT id FROM t ORDER BY id FETCH FIRST 5 ROWS WITH TIES").is_err());
    let any = parse_tq("SELECT id FROM t WHERE score > 3 LIMIT 5 OFFSET 7");
    assert_eq!(scatter_leg_topk_budget(&any, None, any.limit), Some(12));
    for bad_sql in [
        "SELECT DISTINCT score FROM t LIMIT 5",
        "SELECT COUNT(*) FROM t LIMIT 5",
        "SELECT id, ROW_NUMBER() OVER (ORDER BY score) AS rn FROM t LIMIT 5",
        "SELECT id FROM t",
        "SELECT DISTINCT score FROM t ORDER BY score DESC LIMIT 5",
        "SELECT DISTINCT ON (score) score FROM t ORDER BY score LIMIT 5",
        "SELECT grp, COUNT(*) FROM t GROUP BY grp HAVING COUNT(*) > 1 ORDER BY grp LIMIT 5",
        "SELECT grp, COUNT(*) FROM t GROUP BY grp ORDER BY grp LIMIT 5",
        "SELECT id, ROW_NUMBER() OVER (ORDER BY score DESC) AS rn FROM t ORDER BY score DESC LIMIT 5",
        "SELECT id, score FROM t ORDER BY score DESC",
    ] {
        let mut bad_tq = parse_tq(bad_sql);
        let bad_plan = plan_and_inject_scatter_sort_keys(&mut bad_tq, false).expect("plan");
        assert_eq!(
            scatter_leg_topk_budget(&bad_tq, bad_plan.as_ref(), bad_tq.limit),
            None,
            "must fail closed for `{bad_sql}`"
        );
    }
}

#[test]
fn b122_3n_rf3_scatter_topk_pushdown_parity_and_leg_row_cap() {
    use crate::runtime::query_request::{PreparedRegistry, QueryRequest, QueryRequestExecutor};
    with_scatter_order_cluster(None, |rts, coords| {
        tokio::task::spawn_blocking(move || {
            let reg = PreparedRegistry::new();
            let exec = |node: usize, sql: &str| {
                QueryRequestExecutor::new(&rts[node], &reg)
                    .execute(QueryRequest::sql(sql, vec![]))
                    .unwrap_or_else(|e| panic!("ingress {node}: {sql}: {e}"))
            };
            const ROWS: usize = 240;
            for id in 1..=ROWS {
                let score = if id % 15 == 0 {
                    "null".into()
                } else {
                    (id % 25).to_string()
                };
                exec(
                    id % 3,
                    &format!(
                        "INSERT INTO bench_tbl (id, grp, score) VALUES ({id}, 'grp', {score})"
                    ),
                );
                exec(
                    id % 3,
                    &format!(
                        r#"INSERT INTO bench_docs DOCUMENT VALUES ({{"id":"d{id}","doc_id":{id},"score":{score}}})"#
                    ),
                );
            }
            for (coll, id) in [("bench_tbl", "id"), ("bench_docs", "doc_id")] {
                let cid = CollectionId::new(coll).expect("collection");
                let pairs = |result: &UnifiedResult| {
                    result
                        .records
                        .iter()
                        .map(|row| {
                            (
                                row.get(id).expect("projected ID").clone(),
                                row.get("score").cloned(),
                            )
                        })
                        .collect::<Vec<_>>()
                };
                let order = format!("ORDER BY score DESC NULLS LAST, {id} ASC");
                let query = format!("SELECT {id}, score FROM {coll} {order}");
                let hidden = format!("SELECT {id} FROM {coll} {order}");
                for sql in [
                    format!("SELECT {id}, score FROM {coll} ORDER BY score DESC, {id} ASC"),
                    format!(
                        "SELECT {id}, score FROM {coll} ORDER BY score DESC NULLS FIRST, {id} ASC"
                    ),
                    format!(
                        "SELECT {id}, score FROM {coll} ORDER BY score ASC NULLS LAST, {id} DESC"
                    ),
                    query.clone(),
                    hidden.clone(),
                ] {
                    let full = exec(0, &sql);
                    assert_eq!(full.result.records.len(), ROWS);
                    let expected = pairs(&full.result);
                    for (limit, offset) in [(10, 0), (10, 40), (0, 0)] {
                        let paged = format!("{sql} LIMIT {limit} OFFSET {offset}");
                        for node in 0..3 {
                            let page = exec(node, &paged);
                            assert_eq!(page.result.columns, full.result.columns);
                            assert_eq!(
                                pairs(&page.result),
                                &expected[offset..offset + limit],
                                "node {node}: {paged}"
                            );
                        }
                    }
                }
                let mut total = 0;
                for coord in &coords {
                    let cuts = coord.owned_range_cuts_now(&cid);
                    let leg = |sql: &str| {
                        let reply = coord.handle_forward_query(ClusterForwardRequest {
                            sql: sql.into(),
                            collection: coll.into(),
                            commit_policy: encode_leg_cut_v1("", coll, coord.node_id(), &cuts),
                            local_only: true,
                            hop: 1,
                            ..Default::default()
                        });
                        assert!(reply.ok, "{sql}: {}", reply.error);
                        let (_, _, served, _) =
                            decode_leg_served_v1(&reply.bookmark).expect("served cut");
                        assert_eq!(served, cuts);
                        decode_forward_reply_to_runtime_result(sql, reply)
                            .expect("decode leg")
                            .result
                    };
                    let owned = leg(&query);
                    let n = owned.records.len();
                    total += n;
                    assert!(
                        n > 50,
                        "need more than K owned rows on {} ({coll}): {n}",
                        coord.node_id()
                    );
                    for (offset, k) in [(0, 10), (40, 50)] {
                        let page = leg(&format!("{query} LIMIT 10 OFFSET {offset}"));
                        assert_eq!(page.records.len(), k);
                        assert_eq!(page.columns, owned.columns);
                        assert_eq!(pairs(&page), &pairs(&owned)[..k]);
                    }
                    let private = leg(&format!("{hidden} LIMIT 10"));
                    assert_eq!(private.records.len(), 10);
                    assert!(private
                        .columns
                        .iter()
                        .any(|c| c.starts_with("__reddb_sort_key_")));
                    let tied = format!("SELECT {id}, score FROM {coll} ORDER BY score DESC");
                    let all_ties = leg(&tied);
                    let top_ties = leg(&format!("{tied} LIMIT 10"));
                    assert_eq!(pairs(&top_ties), &pairs(&all_ties)[..10]);
                    if coll == "bench_tbl" {
                        let distinct =
                            "SELECT DISTINCT id, score FROM bench_tbl ORDER BY score DESC, id";
                        assert_eq!(leg(&format!("{distinct} LIMIT 5")).records.len(), n);
                    }
                }
                assert_eq!(total, ROWS);
                if coll == "bench_tbl" {
                    let distinct =
                        "SELECT DISTINCT id, score FROM bench_tbl ORDER BY score DESC, id";
                    let full = exec(0, distinct);
                    let page = exec(1, &format!("{distinct} LIMIT 5"));
                    assert_eq!(pairs(&page.result), &pairs(&full.result)[..5]);
                }
            }
        })
    });
}
