#[path = "../../support/mod.rs"]
mod support;

use reddb::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
use serde_json::Value as JsonValue;
use support::prometheus::{
    encode_query_value, get, label, post_remote_write, sample, TimeSeries, WriteRequest,
};

fn exec(rt: &RedDBRuntime, sql: &str) {
    rt.execute_query(sql)
        .unwrap_or_else(|err| panic!("query failed: {sql}\n{err:?}"));
}

fn ingest_fixture(rt: &RedDBRuntime) {
    exec(rt, "CREATE METRICS sre RETENTION 30 d");
    let request = WriteRequest {
        timeseries: vec![
            TimeSeries {
                labels: vec![
                    label("__name__", "http_requests_total"),
                    label("job", "api"),
                    label("instance", "i1"),
                    label("service", "checkout"),
                    label("method", "GET"),
                ],
                samples: vec![
                    sample(10.0, 1_704_067_200_000),
                    sample(11.0, 1_704_067_205_000),
                    sample(12.0, 1_704_067_210_000),
                    sample(20.0, 1_704_067_220_000),
                ],
            },
            TimeSeries {
                labels: vec![
                    label("__name__", "http_requests_total"),
                    label("job", "api"),
                    label("instance", "i2"),
                    label("service", "billing"),
                    label("method", "POST"),
                ],
                samples: vec![
                    sample(5.0, 1_704_067_200_000),
                    sample(7.0, 1_704_067_210_000),
                ],
            },
        ],
    };
    let (status, body) = post_remote_write(rt.clone(), "sre", &request);
    assert_eq!(status, 204, "remote_write fixture should ingest: {body}");
}

fn query_range(
    rt: &RedDBRuntime,
    promql: &str,
    start: &str,
    end: &str,
    step: &str,
) -> (u16, JsonValue) {
    let path = format!(
        "/api/v1/query_range?query={}&start={}&end={}&step={}",
        encode_query_value(promql),
        encode_query_value(start),
        encode_query_value(end),
        encode_query_value(step)
    );
    let (status, body) = get(rt.clone(), &path);
    let json = serde_json::from_str(&body).unwrap_or_else(|err| {
        panic!("Prometheus range response should be JSON, status={status}, err={err}, body={body}")
    });
    (status, json)
}

fn matrix_results(response: &JsonValue) -> &[JsonValue] {
    assert_eq!(response["status"], "success");
    assert_eq!(response["data"]["resultType"], "matrix");
    response["data"]["result"]
        .as_array()
        .expect("result should be an array")
}

fn result_for_service<'a>(results: &'a [JsonValue], service: &str) -> &'a JsonValue {
    results
        .iter()
        .find(|result| result["metric"]["service"] == service)
        .unwrap_or_else(|| panic!("missing service={service} in {results:?}"))
}

#[test]
fn prometheus_range_reads_sealed_series_before_and_after_reopening() {
    const WRITER_PATH: &str = "REDDB_SEALED_METRICS_TEST_WRITER_PATH";
    let options = |path: &std::path::Path| {
        RedDBOptions::persistent(path)
            .with_auto_checkpoint(0)
            .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
            .expect("paged storage profile")
    };
    let write = |runtime: &RedDBRuntime, room: &str, samples| {
        let request = WriteRequest {
            timeseries: vec![TimeSeries {
                labels: vec![label("__name__", "temperature_c"), label("room", room)],
                samples,
            }],
        };
        let (status, body) = post_remote_write(runtime.clone(), "sensors", &request);
        assert_eq!(status, 204, "{body}");
    };
    let start_ms = 1_704_067_200_000;
    let query = |runtime: &RedDBRuntime| {
        let (status, response) = query_range(
            runtime,
            r#"temperature_c{room="lab"}"#,
            "1704067200",
            "1704067203",
            "1s",
        );
        assert_eq!(status, 200, "{response}");
        matrix_results(&response)[0]["values"].clone()
    };
    let before = serde_json::json!([[1704067200, "20"], [1704067201, "20"], [1704067203, "23"]]);
    let with_tail =
        serde_json::json!([[1704067200, "20"], [1704067201, "21.5"], [1704067203, "23"]]);
    if let Some(path) = std::env::var_os(WRITER_PATH) {
        let rt = RedDBRuntime::with_options(options(std::path::Path::new(&path)))
            .expect("open metrics database");
        exec(&rt, "CREATE METRICS sensors");
        write(
            &rt,
            "lab",
            vec![
                sample(20.0, start_ms),
                sample(f64::from_bits(0x7ff0_0000_0000_0002), start_ms + 2_000),
                sample(23.0, start_ms + 3_000),
            ],
        );
        write(
            &rt,
            "hall",
            vec![sample(19.0, start_ms), sample(18.5, start_ms + 1_000)],
        );
        assert_eq!(query(&rt), before);
        assert_eq!(
            rt.seal_timeseries_blocks("sensors")
                .expect("seal two series"),
            2
        );
        assert_eq!(query(&rt), before);
        rt.checkpoint().expect("checkpoint sealed metrics");
        write(&rt, "lab", vec![sample(21.5, start_ms + 1_000)]);
        assert_eq!(query(&rt), with_tail);
        return;
    }

    let dir = tempfile::tempdir().expect("temporary metrics directory");
    let path = dir.path().join("metrics.rdb");
    // Exit the writer process so the reader opens the exact same paged file
    // with no inherited locks, caches or runtime references.
    let writer = std::process::Command::new(std::env::current_exe().expect("test executable"))
        .args(["--exact", "e2e_metrics_prometheus_query_range::prometheus_range_reads_sealed_series_before_and_after_reopening"])
        .env(WRITER_PATH, &path)
        .status()
        .expect("run writer process");
    assert!(writer.success(), "writer process failed: {writer}");
    let reopened = RedDBRuntime::with_options(options(&path)).expect("reopen metrics checkpoint");
    let archive_locations = |runtime: &RedDBRuntime| {
        let reddb_types::Value::Text(descriptor) = runtime
            .db()
            .store()
            .try_get_storage_metadata("timeseries.sealed.sensors")
            .expect("archive catalog read")
            .expect("archive catalog exists")
        else {
            panic!("expected an archive catalog document")
        };
        serde_json::from_str::<Vec<JsonValue>>(&descriptor).expect("archive catalog document")
    };
    let original = archive_locations(&reopened);
    assert_eq!(original.len(), 1);
    assert_eq!(query(&reopened), with_tail);
    assert_eq!(archive_locations(&reopened), original);
    assert_eq!(
        reopened
            .seal_timeseries_blocks("sensors")
            .expect("seal the late sample"),
        1
    );
    let extended = archive_locations(&reopened);
    assert_eq!(extended.len(), 2);
    assert_eq!(
        extended[0], original[0],
        "the first seal keeps its original pages"
    );
    assert_eq!(query(&reopened), with_tail);

    let store = reopened.db().store();
    let manager = store.get_collection("sensors").expect("sensor collection");
    let mut deleted = None;
    manager
        .try_for_each_entity(usize::MAX, |entity| {
            if let reddb::storage::EntityData::TimeSeries(point) = &entity.data {
                if point.timestamp_ns == (start_ms as u64) * 1_000_000
                    && point.tags.get("room").is_some_and(|room| room == "lab")
                {
                    deleted = Some(entity.id);
                    return false;
                }
            }
            true
        })
        .expect("find the sealed sample in the row store");
    store
        .delete("sensors", deleted.expect("original sample"))
        .expect("remove a covered row");
    assert_eq!(
        query(&reopened),
        serde_json::json!([[1704067201, "21.5"], [1704067203, "23"]])
    );
}

#[test]
fn prometheus_query_range_returns_step_aligned_matrix_for_grafana_panel_fixture() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    ingest_fixture(&rt);

    let (status, response) = query_range(
        &rt,
        "http_requests_total",
        "1704067200",
        "1704067220",
        "10s",
    );
    assert_eq!(status, 200, "response={response}");
    let results = matrix_results(&response);
    assert_eq!(results.len(), 2, "Grafana panel should see both series");

    let checkout = result_for_service(results, "checkout");
    assert_eq!(checkout["metric"]["__name__"], "http_requests_total");
    assert_eq!(
        checkout["values"],
        serde_json::json!([[1704067200, "10"], [1704067210, "12"], [1704067220, "20"]])
    );

    let billing = result_for_service(results, "billing");
    assert_eq!(
        billing["values"],
        serde_json::json!([[1704067200, "5"], [1704067210, "7"], [1704067220, "7"]])
    );
}

#[test]
fn prometheus_query_range_filters_labels_and_rejects_bad_ranges() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    ingest_fixture(&rt);

    let (status, response) = query_range(
        &rt,
        r#"http_requests_total{service="checkout",method!="POST"}"#,
        "1704067200",
        "1704067220",
        "10",
    );
    assert_eq!(status, 200, "response={response}");
    let results = matrix_results(&response);
    assert_eq!(results.len(), 1);
    assert_eq!(results[0]["metric"]["service"], "checkout");

    let (status, response) =
        query_range(&rt, "http_requests_total", "1704067220", "1704067200", "10");
    assert_eq!(status, 400, "response={response}");
    assert_eq!(response["status"], "error");
    assert_eq!(response["errorType"], "bad_data");
    assert!(
        response["error"]
            .as_str()
            .is_some_and(|error| error.contains("end must be greater")),
        "clear invalid range error expected: {response}"
    );

    let (status, response) = query_range(
        &rt,
        "histogram_quantile(0.99, http_requests_total)",
        "1704067200",
        "1704067220",
        "10",
    );
    assert_eq!(status, 200, "response={response}");
    let results = matrix_results(&response);
    assert!(results.is_empty(), "non-bucket input has no quantiles");
}
