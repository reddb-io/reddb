use reddb::RedDBRuntime;
use reddb_types::Value;

use crate::support::prometheus::{
    get, get_with_headers, post_remote_write_with_headers, series, WriteRequest,
};
use crate::support::{
    self, checkpoint_and_reopen, exec, in_memory_runtime, text_ref as text, uint, PersistentDbPath,
};

fn json_tags(row: &reddb::storage::query::UnifiedRecord, field: &str) -> reddb::json::Value {
    match row.get(field) {
        Some(Value::Json(bytes)) => reddb::json::from_slice(bytes).expect("tags json should parse"),
        other => panic!("expected {field} json, got {other:?} in {row:?}"),
    }
}

fn post_tenant_write(
    rt: &RedDBRuntime,
    collection: &str,
    tenant: &str,
    req: &WriteRequest,
) -> (u16, String) {
    post_remote_write_with_headers(rt.clone(), collection, req, &[("X-RedDB-Tenant", tenant)])
}

#[test]
fn prometheus_remote_write_retries_original_replica_commit() {
    use reddb::replication::cdc::ChangeRecord;
    use reddb::replication::logical::{ApplyMode, LogicalChangeApplier};
    use reddb::replication::primary::LogicalWalSpool;
    use reddb::replication::ReplicationConfig;
    use reddb::RedDBOptions;

    const CHILD: &str = "REDDB_METRICS_REPLICA_ACK_TEST_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let output = std::process::Command::new(std::env::current_exe().expect("test binary"))
            .args([
                "--exact",
                "e2e_metrics_remote_write::prometheus_remote_write_retries_original_replica_commit",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .env("RED_PRIMARY_COMMIT_POLICY", "ack_n=1")
            .env("RED_REPLICATION_ACK_TIMEOUT_MS", "10")
            .output()
            .expect("run isolated replica test");
        assert!(
            output.status.success() && String::from_utf8_lossy(&output.stdout).contains("1 passed"),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr),
        );
        return;
    }

    let primary_path = support::temp_db_file("metrics-ack-primary");
    let open_primary = || {
        RedDBRuntime::with_options(
            RedDBOptions::persistent(&*primary_path).with_replication(ReplicationConfig::primary()),
        )
        .expect("primary")
    };
    let primary = open_primary();
    exec(&primary, "CREATE METRICS telemetry");
    let req = WriteRequest {
        timeseries: vec![series(
            &[("__name__", "queue_depth"), ("queue", "billing")],
            &[(3.0, 1_704_067_200_000)],
        )],
    };
    let send = |p: &RedDBRuntime, tenant: &str| post_tenant_write(p, "telemetry", tenant, &req);

    let (st, err) = send(&primary, "org_a");
    assert_eq!(st, 504, "{err}");
    assert!(err.contains("commit_uncertain"), "{err}");
    let original_lsn = primary.primary_logical_head_lsn();
    assert!(original_lsn > 0);
    assert_eq!(send(&primary, "org_a").0, 504);
    assert_eq!(primary.primary_logical_head_lsn(), original_lsn);
    assert_eq!(
        exec(&primary, "SELECT value FROM telemetry")
            .result
            .records
            .len(),
        1
    );

    let (st, err) = send(&primary, "org_b");
    assert_eq!(st, 504, "{err}");
    assert!(err.contains("commit_uncertain"), "{err}");
    let second_lsn = primary.primary_logical_head_lsn();
    assert!(second_lsn > original_lsn);
    primary.checkpoint().expect("checkpoint primary");
    drop(primary);

    let primary = open_primary();
    let replica_path = support::temp_db_file("metrics-ack-replica");
    let replica =
        RedDBRuntime::with_options(RedDBOptions::persistent(&*replica_path)).expect("replica");
    replica
        .db()
        .save_collection_contract(
            primary
                .db()
                .collection_contract("telemetry")
                .expect("contract"),
        )
        .expect("seed replica catalog");
    let applier = LogicalChangeApplier::new(0);
    for (lsn, bytes) in LogicalWalSpool::open(&primary_path)
        .expect("wal")
        .read_since(0, 20)
        .expect("read")
    {
        let record = ChangeRecord::decode(&bytes).expect("decode");
        applier
            .apply(&replica.db(), &record, ApplyMode::Replica)
            .expect("replay");
        if lsn >= original_lsn {
            replica.checkpoint().expect("durable replica apply");
            primary
                .ack_primary_replica_lsn_and_prune("replica-a", lsn, lsn, 0, 0)
                .expect("ack");
            if lsn == original_lsn {
                assert_eq!(send(&primary, "org_a").0, 204);
                assert_eq!(send(&primary, "org_b").0, 504);
            }
        }
    }
    assert_eq!(send(&primary, "org_b").0, 204);
    assert_eq!(primary.primary_logical_head_lsn(), second_lsn);
    assert_eq!(
        exec(&primary, "SELECT value FROM telemetry")
            .result
            .records
            .len(),
        2
    );
    assert_eq!(
        exec(&replica, "SELECT value FROM telemetry")
            .result
            .records
            .len(),
        2
    );

    for (tenant, expected_count) in [("org_a", 1), ("org_b", 1), ("org_c", 0)] {
        let (st, body) = get_with_headers(
            replica.clone(),
            "/api/v1/query?query=queue_depth",
            &[("X-RedDB-Tenant", tenant)],
        );
        assert_eq!(st, 200, "{body}");
        let resp: serde_json::Value = serde_json::from_str(&body).expect("query JSON");
        assert_eq!(
            resp["data"]["result"].as_array().expect("result").len(),
            expected_count,
            "{tenant}: {body}"
        );
    }
}

#[test]
fn prometheus_remote_write_ingests_counters_gauges_and_survives_reopen() {
    let path = PersistentDbPath::new("metrics_remote_write");
    let rt = path.open_runtime();
    exec(
        &rt,
        "CREATE METRICS sre RETENTION 30 d TENANT BY (tenant_id)",
    );

    let req = WriteRequest {
        timeseries: vec![
            series(
                &[
                    ("__name__", "http_requests_total"),
                    ("job", "api"),
                    ("instance", "i1"),
                    ("service", "checkout"),
                    ("method", "GET"),
                    ("status", "200"),
                ],
                &[(10.0, 1_704_067_200_000)],
            ),
            series(
                &[
                    ("__name__", "process_resident_memory_bytes"),
                    ("job", "api"),
                    ("instance", "i1"),
                    ("service", "checkout"),
                ],
                &[(2048.0, 1_704_067_201_000)],
            ),
        ],
    };
    let (st, body) = post_tenant_write(&rt, "sre", "default", &req);
    assert_eq!(st, 204, "{body}");
    assert!(body.is_empty(), "204 should not carry body: {body}");

    let (st, metrics) = get(rt.clone(), "/metrics");
    assert_eq!(st, 200, "{metrics}");
    assert!(metrics.contains("reddb_metrics_remote_write_samples_accepted_total 2"));
    assert!(metrics.contains("reddb_metrics_remote_write_series_accepted_total 2"));

    let reopened = checkpoint_and_reopen(&path, rt);
    let selected = exec(
        &reopened,
        "SELECT metric, value, timestamp, tags FROM sre WHERE metric = 'http_requests_total'",
    );
    assert_eq!(selected.result.records.len(), 1);
    let row = &selected.result.records[0];
    assert_eq!(text(row, "metric"), "http_requests_total");
    assert_eq!(uint(row, "timestamp"), 1_704_067_200_000_000_000);
    let tags = json_tags(row, "tags");
    for (k, v) in [
        ("service", "checkout"),
        ("method", "GET"),
        ("__reddb_kind", "counter"),
        ("__tenant_id", "default"),
    ] {
        assert_eq!(
            tags.get(k).and_then(reddb::json::Value::as_str),
            Some(v),
            "{k}"
        );
    }
}

#[test]
fn prometheus_remote_write_preserves_dashboard_gaps_after_reopen() {
    const START_MS: i64 = 1_704_067_200_000;
    let stale = f64::from_bits(0x7ff0_0000_0000_0002);
    let path = PersistentDbPath::new("metrics_remote_write_staleness");
    let rt = path.open_runtime();
    exec(&rt, "CREATE METRICS sre");
    let req = WriteRequest {
        timeseries: vec![
            series(
                &[("__name__", "queue_depth"), ("queue", "billing")],
                &[
                    (3.0, START_MS),
                    (stale, START_MS + 1_000),
                    (7.0, START_MS + 3_000),
                ],
            ),
            series(
                &[("__name__", "requests_total")],
                &[
                    (45.0, START_MS),
                    (stale, START_MS + 1_000),
                    (4.0, START_MS + 3_000),
                ],
            ),
        ],
    };
    let (st, body) = post_tenant_write(&rt, "sre", "default", &req);
    assert_eq!(st, 204, "{body}");

    let reopened = checkpoint_and_reopen(&path, rt);
    let get_json = |p: &str| -> serde_json::Value {
        let (st, body) = get(reopened.clone(), p);
        assert_eq!(st, 200, "{p}: {body}");
        serde_json::from_str(&body).expect("JSON")
    };
    assert_eq!(
        get_json("/api/v1/query?query=queue_depth&time=1704067200")["data"]["result"][0]["value"]
            [1],
        "3"
    );
    assert_eq!(
        get_json("/api/v1/query?query=queue_depth&time=1704067202")["data"]["result"],
        serde_json::json!([])
    );

    let range =
        get_json("/api/v1/query_range?query=queue_depth&start=1704067200&end=1704067203&step=1");
    assert_eq!(range["data"]["result"][0]["metric"]["queue"], "billing");
    let vals = range["data"]["result"][0]["values"]
        .as_array()
        .expect("range values");
    assert_eq!(vals.len(), 2);
    assert_eq!(
        (vals[0][0].as_f64(), &vals[0][1]),
        (Some(1_704_067_200.0), &serde_json::json!("3"))
    );
    assert_eq!(
        (vals[1][0].as_f64(), &vals[1][1]),
        (Some(1_704_067_203.0), &serde_json::json!("7"))
    );

    let inc = get_json("/api/v1/query?query=increase%28requests_total%5B5s%5D%29&time=1704067203");
    assert_eq!(inc["data"]["result"][0]["value"][1], "4");
}

#[test]
fn prometheus_remote_write_rejects_invalid_payload_without_corrupting_data() {
    let rt = in_memory_runtime();
    exec(&rt, "CREATE METRICS sre RETENTION 7 d");

    let valid = WriteRequest {
        timeseries: vec![series(
            &[("__name__", "queue_depth"), ("queue", "billing")],
            &[(3.0, 1_704_067_200_000)],
        )],
    };
    assert_eq!(post_tenant_write(&rt, "sre", "default", &valid).0, 204);

    let dup_labels = WriteRequest {
        timeseries: vec![series(
            &[
                ("__name__", "queue_depth"),
                ("queue", "billing"),
                ("queue", "duplicate"),
            ],
            &[(4.0, 1_704_067_201_000)],
        )],
    };
    let (st, body) = post_tenant_write(&rt, "sre", "default", &dup_labels);
    assert_eq!(st, 400, "{body}");
    assert!(body.contains("duplicate label name"), "{body}");

    let nonfinite = WriteRequest {
        timeseries: vec![series(
            &[("__name__", "queue_depth"), ("queue", "billing")],
            &[(f64::NAN, 1_704_067_201_000)],
        )],
    };
    let (st, body) = post_tenant_write(&rt, "sre", "default", &nonfinite);
    assert_eq!(st, 400, "{body}");
    assert!(body.contains("1704067201000 ms"), "{body}");

    assert_eq!(
        exec(
            &rt,
            "SELECT metric, value, timestamp, tags FROM sre WHERE metric = 'queue_depth'"
        )
        .result
        .records
        .len(),
        1
    );
    let (st, metrics) = get(rt.clone(), "/metrics");
    assert_eq!(st, 200, "{metrics}");
    for expected in [
        "reddb_metrics_remote_write_samples_accepted_total 1",
        "reddb_metrics_remote_write_samples_rejected_total 2",
        "reddb_metrics_remote_write_series_rejected_total 2",
    ] {
        assert!(
            metrics.contains(expected),
            "missing {expected} in:\n{metrics}"
        );
    }
}
