#[path = "../../support/mod.rs"]
mod support;

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::thread;
use std::time::Duration;

use prost::Message;
use reddb::server::RedDBServer;
use reddb::RedDBRuntime;
use reddb_types::Value;
use support::{checkpoint_and_reopen, PersistentDbPath};

#[derive(Clone, PartialEq, Message)]
struct WriteRequest {
    #[prost(message, repeated, tag = "1")]
    timeseries: Vec<TimeSeries>,
}

#[derive(Clone, PartialEq, Message)]
struct TimeSeries {
    #[prost(message, repeated, tag = "1")]
    labels: Vec<Label>,
    #[prost(message, repeated, tag = "2")]
    samples: Vec<Sample>,
}

#[derive(Clone, PartialEq, Message)]
struct Label {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(string, tag = "2")]
    value: String,
}

#[derive(Clone, PartialEq, Message)]
struct Sample {
    #[prost(double, tag = "1")]
    value: f64,
    #[prost(int64, tag = "2")]
    timestamp: i64,
}

fn exec(rt: &RedDBRuntime, sql: &str) -> reddb::runtime::RuntimeQueryResult {
    rt.execute_query(sql)
        .unwrap_or_else(|err| panic!("query failed: {sql}\n{err:?}"))
}

fn text<'a>(row: &'a reddb::storage::query::UnifiedRecord, field: &str) -> &'a str {
    match row.get(field) {
        Some(Value::Text(value)) => value.as_ref(),
        other => panic!("expected {field} text, got {other:?} in {row:?}"),
    }
}

fn uint(row: &reddb::storage::query::UnifiedRecord, field: &str) -> u64 {
    match row.get(field) {
        Some(Value::UnsignedInteger(value)) => *value,
        Some(Value::Integer(value)) => *value as u64,
        other => panic!("expected {field} unsigned integer, got {other:?} in {row:?}"),
    }
}

fn json_tags(row: &reddb::storage::query::UnifiedRecord, field: &str) -> reddb::json::Value {
    match row.get(field) {
        Some(Value::Json(bytes)) => reddb::json::from_slice(bytes).expect("tags json should parse"),
        other => panic!("expected {field} json, got {other:?} in {row:?}"),
    }
}

fn label(name: &str, value: &str) -> Label {
    Label {
        name: name.to_string(),
        value: value.to_string(),
    }
}

fn sample(value: f64, timestamp: i64) -> Sample {
    Sample { value, timestamp }
}

fn remote_write_body(request: &WriteRequest) -> Vec<u8> {
    let mut protobuf = Vec::new();
    request
        .encode(&mut protobuf)
        .expect("remote_write protobuf should encode");
    snap::raw::Encoder::new()
        .compress_vec(&protobuf)
        .expect("remote_write body should snappy-compress")
}

fn with_one_request_server(
    rt: RedDBRuntime,
    send: impl FnOnce(&str) -> (u16, String),
) -> (u16, String) {
    let server = RedDBServer::new(rt);
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("local addr");
    let handle = thread::spawn(move || server.serve_one_on(listener));
    let response = send(&addr.to_string());
    handle
        .join()
        .expect("server thread should join")
        .expect("server should serve one request");
    response
}

fn http_post_remote_write(rt: RedDBRuntime, collection: &str, body: Vec<u8>) -> (u16, String) {
    with_one_request_server(rt, |addr| send_post_remote_write(addr, collection, body))
}

fn send_post_remote_write(addr: &str, collection: &str, body: Vec<u8>) -> (u16, String) {
    send_tenant_remote_write(addr, collection, "default", body)
}

fn send_tenant_remote_write(
    addr: &str,
    collection: &str,
    tenant: &str,
    body: Vec<u8>,
) -> (u16, String) {
    let mut request = format!(
        "POST /api/v1/write?collection={collection} HTTP/1.1\r\n\
         Host: localhost\r\n\
         Content-Encoding: snappy\r\n\
         Content-Type: application/x-protobuf\r\n\
         X-Prometheus-Remote-Write-Version: 0.1.0\r\n\
         X-RedDB-Tenant: {tenant}\r\n\
         Content-Length: {}\r\n\
         Connection: close\r\n\
         \r\n",
        body.len()
    )
    .into_bytes();
    request.extend_from_slice(&body);
    http_request(addr, request)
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
    let payload = remote_write_body(&WriteRequest {
        timeseries: vec![TimeSeries {
            labels: vec![label("__name__", "queue_depth"), label("queue", "billing")],
            samples: vec![sample(3.0, 1_704_067_200_000)],
        }],
    });
    let send = |primary: &RedDBRuntime, tenant| {
        with_one_request_server(primary.clone(), |addr| {
            send_tenant_remote_write(addr, "telemetry", tenant, payload.clone())
        })
    };
    let (status, error) = send(&primary, "org_a");
    assert_eq!(status, 504, "{error}");
    assert!(error.contains("commit_uncertain"), "{error}");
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

    // Identical bytes under a different tenant are a different write.
    let (status, error) = send(&primary, "org_b");
    assert_eq!(status, 504, "{error}");
    assert!(error.contains("commit_uncertain"), "{error}");
    let second_lsn = primary.primary_logical_head_lsn();
    assert!(second_lsn > original_lsn);
    primary.checkpoint().expect("checkpoint primary");
    drop(primary);

    // A primary repeats the rules of its collections in the log when it starts.
    let primary = open_primary();
    let head = primary.primary_logical_head_lsn();
    let replica_path = support::temp_db_file("metrics-ack-replica");
    let replica = RedDBRuntime::with_options(
        RedDBOptions::persistent(&*replica_path).with_bounded_disk_residency(false),
    )
    .expect("replica store");
    replica
        .db()
        .save_collection_contract(
            primary
                .db()
                .collection_contract("telemetry")
                .expect("metrics contract"),
        )
        .expect("seed replica catalog as in snapshot bootstrap");
    primary
        .primary_replication()
        .expect("primary")
        .sync_durable_projections()
        .expect("the records of the start reach the file");
    let spool = LogicalWalSpool::open(&primary_path).expect("primary logical WAL");
    let records = spool.read_since(0, 20).expect("read logical WAL");
    let applier = LogicalChangeApplier::new(0);
    for (lsn, bytes) in records {
        let record = ChangeRecord::decode(&bytes).expect("logical record");
        applier
            .apply(&replica.db(), &record, ApplyMode::Replica)
            .expect("replica replay");
        if lsn >= original_lsn {
            // Only acknowledge after the real replica apply path has persisted the writes.
            replica.checkpoint().expect("durable replica apply");
            primary
                .ack_primary_replica_lsn_and_prune("replica-a", lsn, lsn, 0, 0)
                .expect("replica acknowledgement");
            if lsn == original_lsn {
                let (status, error) = send(&primary, "org_a");
                assert_eq!(status, 204, "{error}");
                assert_eq!(send(&primary, "org_b").0, 504);
            }
        }
    }
    assert_eq!(send(&primary, "org_b").0, 204);
    assert_eq!(primary.primary_logical_head_lsn(), head);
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
        let (status, body) = with_one_request_server(replica.clone(), |addr| {
            http_request(addr, format!(
                "GET /api/v1/query?query=queue_depth HTTP/1.1\r\nHost: localhost\r\nX-RedDB-Tenant: {tenant}\r\nConnection: close\r\n\r\n"
            ).into_bytes())
        });
        assert_eq!(status, 200, "{body}");
        let response: serde_json::Value = serde_json::from_str(&body).expect("query response");
        assert_eq!(
            response["data"]["result"].as_array().expect("result").len(),
            expected_count,
            "{tenant}: {body}",
        );
    }
}

fn http_get(rt: RedDBRuntime, path: &str) -> (u16, String) {
    with_one_request_server(rt, |addr| {
        let request =
            format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                .into_bytes();
        http_request(addr, request)
    })
}

fn http_request(addr: &str, request: Vec<u8>) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .expect("set read timeout");
    stream
        .set_write_timeout(Some(Duration::from_secs(5)))
        .expect("set write timeout");
    stream.write_all(&request).expect("write request");
    stream.flush().expect("flush request");

    let mut response = Vec::new();
    stream.read_to_end(&mut response).expect("read response");
    let response = String::from_utf8_lossy(&response).into_owned();
    let status = response
        .split_whitespace()
        .nth(1)
        .and_then(|part| part.parse::<u16>().ok())
        .unwrap_or(0);
    let body = response
        .split_once("\r\n\r\n")
        .map(|(_, body)| body.to_string())
        .unwrap_or_default();
    (status, body)
}

#[test]
fn prometheus_remote_write_ingests_counters_gauges_and_survives_reopen() {
    let path = PersistentDbPath::new("metrics_remote_write");
    let rt = path.open_runtime();
    exec(
        &rt,
        "CREATE METRICS sre RETENTION 30 d TENANT BY (tenant_id)",
    );

    let request = WriteRequest {
        timeseries: vec![
            TimeSeries {
                labels: vec![
                    label("__name__", "http_requests_total"),
                    label("job", "api"),
                    label("instance", "i1"),
                    label("service", "checkout"),
                    label("method", "GET"),
                    label("status", "200"),
                ],
                samples: vec![sample(10.0, 1_704_067_200_000)],
            },
            TimeSeries {
                labels: vec![
                    label("__name__", "process_resident_memory_bytes"),
                    label("job", "api"),
                    label("instance", "i1"),
                    label("service", "checkout"),
                ],
                samples: vec![sample(2048.0, 1_704_067_201_000)],
            },
        ],
    };

    let (status, body) = http_post_remote_write(rt.clone(), "sre", remote_write_body(&request));
    assert_eq!(status, 204, "unexpected remote_write response: {body}");
    assert!(
        body.is_empty(),
        "204 response should not carry a body: {body}"
    );

    let (status, metrics) = http_get(rt.clone(), "/metrics");
    assert_eq!(status, 200, "unexpected /metrics response: {metrics}");
    assert!(
        metrics.contains("reddb_metrics_remote_write_samples_accepted_total 2"),
        "accepted samples should be observable:\n{metrics}"
    );
    assert!(
        metrics.contains("reddb_metrics_remote_write_series_accepted_total 2"),
        "accepted series should be observable:\n{metrics}"
    );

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
    assert_eq!(
        tags.get("service").and_then(reddb::json::Value::as_str),
        Some("checkout")
    );
    assert_eq!(
        tags.get("method").and_then(reddb::json::Value::as_str),
        Some("GET")
    );
    assert_eq!(
        tags.get("__reddb_kind")
            .and_then(reddb::json::Value::as_str),
        Some("counter")
    );
    assert_eq!(
        tags.get("__tenant_id").and_then(reddb::json::Value::as_str),
        Some("default")
    );
}

#[test]
fn prometheus_remote_write_preserves_dashboard_gaps_after_reopen() {
    const START_MS: i64 = 1_704_067_200_000;
    let path = PersistentDbPath::new("metrics_remote_write_staleness");
    let rt = path.open_runtime();
    exec(&rt, "CREATE METRICS sre");
    let request = WriteRequest {
        timeseries: vec![
            TimeSeries {
                labels: vec![label("__name__", "queue_depth"), label("queue", "billing")],
                samples: vec![
                    sample(3.0, START_MS),
                    sample(f64::from_bits(0x7ff0_0000_0000_0002), START_MS + 1_000),
                    sample(7.0, START_MS + 3_000),
                ],
            },
            TimeSeries {
                labels: vec![label("__name__", "requests_total")],
                samples: vec![
                    sample(45.0, START_MS),
                    sample(f64::from_bits(0x7ff0_0000_0000_0002), START_MS + 1_000),
                    sample(4.0, START_MS + 3_000),
                ],
            },
        ],
    };
    let (status, body) = http_post_remote_write(rt.clone(), "sre", remote_write_body(&request));
    assert_eq!(
        status, 204,
        "stale markers are valid remote write samples: {body}"
    );

    let reopened = checkpoint_and_reopen(&path, rt);
    let (status, body) = http_get(
        reopened.clone(),
        "/api/v1/query?query=queue_depth&time=1704067200",
    );
    assert_eq!(status, 200, "{body}");
    let result: serde_json::Value = serde_json::from_str(&body).expect("instant response JSON");
    assert_eq!(result["data"]["result"][0]["value"][1], "3");

    let (status, body) = http_get(
        reopened.clone(),
        "/api/v1/query?query=queue_depth&time=1704067202",
    );
    assert_eq!(status, 200, "{body}");
    let result: serde_json::Value = serde_json::from_str(&body).expect("instant response JSON");
    assert_eq!(result["data"]["result"], serde_json::json!([]));

    let (status, body) = http_get(
        reopened.clone(),
        "/api/v1/query_range?query=queue_depth&start=1704067200&end=1704067203&step=1",
    );
    assert_eq!(status, 200, "{body}");
    let result: serde_json::Value = serde_json::from_str(&body).expect("range response JSON");
    assert_eq!(result["data"]["result"][0]["metric"]["queue"], "billing");
    let values = result["data"]["result"][0]["values"]
        .as_array()
        .expect("range values");
    assert_eq!(values.len(), 2, "the stale steps should be absent: {body}");
    assert_eq!(values[0][0].as_f64(), Some(1_704_067_200.0));
    assert_eq!(values[0][1], "3");
    assert_eq!(values[1][0].as_f64(), Some(1_704_067_203.0));
    assert_eq!(values[1][1], "7");

    let (status, body) = http_get(
        reopened,
        "/api/v1/query?query=increase%28requests_total%5B5s%5D%29&time=1704067203",
    );
    assert_eq!(status, 200, "{body}");
    let result: serde_json::Value = serde_json::from_str(&body).expect("counter response JSON");
    assert_eq!(result["data"]["result"][0]["value"][1], "4");
}

#[test]
fn prometheus_remote_write_rejects_invalid_payload_without_corrupting_data() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    exec(&rt, "CREATE METRICS sre RETENTION 7 d");

    let valid = WriteRequest {
        timeseries: vec![TimeSeries {
            labels: vec![label("__name__", "queue_depth"), label("queue", "billing")],
            samples: vec![sample(3.0, 1_704_067_200_000)],
        }],
    };
    let (status, body) = http_post_remote_write(rt.clone(), "sre", remote_write_body(&valid));
    assert_eq!(status, 204, "valid remote_write should succeed: {body}");

    let invalid = WriteRequest {
        timeseries: vec![TimeSeries {
            labels: vec![
                label("__name__", "queue_depth"),
                label("queue", "billing"),
                label("queue", "duplicate"),
            ],
            samples: vec![sample(4.0, 1_704_067_201_000)],
        }],
    };
    let (status, body) = http_post_remote_write(rt.clone(), "sre", remote_write_body(&invalid));
    assert_eq!(status, 400, "duplicate labels should be rejected: {body}");
    assert!(
        body.contains("duplicate label name"),
        "clear validation error expected: {body}"
    );

    let nonfinite = WriteRequest {
        timeseries: vec![TimeSeries {
            labels: vec![label("__name__", "queue_depth"), label("queue", "billing")],
            samples: vec![sample(f64::NAN, 1_704_067_201_000)],
        }],
    };
    let (status, body) = http_post_remote_write(rt.clone(), "sre", remote_write_body(&nonfinite));
    assert_eq!(status, 400, "an ordinary NaN is not a stale marker: {body}");
    assert!(body.contains("1704067201000 ms"), "{body}");

    let selected = exec(
        &rt,
        "SELECT metric, value, timestamp, tags FROM sre WHERE metric = 'queue_depth'",
    );
    assert_eq!(
        selected.result.records.len(),
        1,
        "invalid payload must not insert a partial sample"
    );

    let (status, metrics) = http_get(rt.clone(), "/metrics");
    assert_eq!(status, 200, "unexpected /metrics response: {metrics}");
    assert!(
        metrics.contains("reddb_metrics_remote_write_samples_accepted_total 1"),
        "accepted samples should remain observable:\n{metrics}"
    );
    assert!(
        metrics.contains("reddb_metrics_remote_write_samples_rejected_total 2"),
        "rejected samples should be observable:\n{metrics}"
    );
    assert!(
        metrics.contains("reddb_metrics_remote_write_series_rejected_total 2"),
        "rejected series should be observable:\n{metrics}"
    );
}
