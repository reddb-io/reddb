#[path = "../../support/mod.rs"]
mod support;

use reddb::RedDBRuntime;
use serde_json::Value as JsonValue;
use support::prometheus::{
    encode_query_value, get, label, post_remote_write, sample, TimeSeries, WriteRequest,
};

fn exec(rt: &RedDBRuntime, sql: &str) {
    rt.execute_query(sql)
        .unwrap_or_else(|err| panic!("query failed: {sql}\n{err:?}"));
}

fn ingest_fixture(rt: &RedDBRuntime) -> i64 {
    // Keep every sample inside the retention window, including during a sweep.
    let start = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64
        - 60;
    exec(rt, "CREATE METRICS sre RETENTION 30 d");
    let request = WriteRequest {
        timeseries: vec![
            TimeSeries {
                labels: vec![
                    label("__name__", "http_requests_total"),
                    label("job", "api"),
                    label("service", "checkout"),
                    label("instance", "i1"),
                ],
                samples: vec![
                    sample(0.0, start * 1000),
                    sample(10.0, (start + 10) * 1000),
                    sample(20.0, (start + 20) * 1000),
                ],
            },
            TimeSeries {
                labels: vec![
                    label("__name__", "http_requests_total"),
                    label("job", "api"),
                    label("service", "checkout"),
                    label("instance", "i2"),
                ],
                samples: vec![
                    sample(0.0, start * 1000),
                    sample(30.0, (start + 10) * 1000),
                    sample(50.0, (start + 20) * 1000),
                ],
            },
            TimeSeries {
                labels: vec![
                    label("__name__", "http_requests_total"),
                    label("job", "api"),
                    label("service", "billing"),
                    label("instance", "i1"),
                ],
                samples: vec![
                    sample(0.0, start * 1000),
                    sample(20.0, (start + 10) * 1000),
                    sample(40.0, (start + 20) * 1000),
                ],
            },
        ],
    };
    let (status, body) = post_remote_write(rt.clone(), "sre", &request);
    assert_eq!(status, 204, "remote_write fixture should ingest: {body}");
    start
}

fn prom_query(rt: &RedDBRuntime, promql: &str, time: &str) -> (u16, JsonValue) {
    let path = format!(
        "/api/v1/query?query={}&time={}",
        encode_query_value(promql),
        encode_query_value(time)
    );
    let (status, body) = get(rt.clone(), &path);
    let json = serde_json::from_str(&body).unwrap_or_else(|err| {
        panic!("Prometheus response should be JSON, status={status}, err={err}, body={body}")
    });
    (status, json)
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

fn result_for_service<'a>(results: &'a [JsonValue], service: &str) -> &'a JsonValue {
    results
        .iter()
        .find(|result| result["metric"]["service"] == service)
        .unwrap_or_else(|| panic!("missing service={service} in {results:?}"))
}

#[test]
fn prometheus_aggregation_grouping_and_arithmetic_work_for_instant_queries() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    let start = ingest_fixture(&rt);
    let instant = (start + 10).to_string();

    let (status, response) = prom_query(
        &rt,
        "sum by (service) (rate(http_requests_total[10s]))",
        &instant,
    );
    assert_eq!(status, 200, "response={response}");
    let results = response["data"]["result"].as_array().expect("vector");
    assert_eq!(results.len(), 2);
    assert_eq!(result_for_service(results, "checkout")["value"][1], "4");
    assert_eq!(result_for_service(results, "billing")["value"][1], "2");

    let (status, response) = prom_query(
        &rt,
        "avg without (instance) (rate(http_requests_total[10s]))",
        &instant,
    );
    assert_eq!(status, 200, "response={response}");
    let results = response["data"]["result"].as_array().expect("vector");
    assert_eq!(result_for_service(results, "checkout")["value"][1], "2");

    let (status, response) = prom_query(
        &rt,
        "sum by (service) (rate(http_requests_total[10s])) * 60",
        &instant,
    );
    assert_eq!(status, 200, "response={response}");
    let results = response["data"]["result"].as_array().expect("vector");
    assert_eq!(result_for_service(results, "checkout")["value"][1], "240");

    let (status, response) = prom_query(&rt, "count(rate(http_requests_total[10s]))", &instant);
    assert_eq!(status, 200, "response={response}");
    assert_eq!(response["data"]["result"][0]["value"][1], "3");
}

#[test]
fn prometheus_aggregation_range_and_unsupported_vector_matching_are_clear() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    let start = ingest_fixture(&rt);
    let instant = (start + 10).to_string();

    let (status, response) = query_range(
        &rt,
        "sum by (service) (rate(http_requests_total[10s]))",
        &instant,
        &(start + 20).to_string(),
        "10s",
    );
    assert_eq!(status, 200, "response={response}");
    assert_eq!(response["data"]["resultType"], "matrix");
    let results = response["data"]["result"].as_array().expect("matrix");
    assert_eq!(
        result_for_service(results, "checkout")["values"],
        serde_json::json!([[start + 10, "4"], [start + 20, "3"]])
    );

    let (status, response) = prom_query(
        &rt,
        "rate(http_requests_total[10s]) / rate(http_requests_total[10s])",
        &instant,
    );
    assert_eq!(status, 422, "response={response}");
    assert_eq!(response["status"], "error");
    assert_eq!(response["errorType"], "bad_data");
    assert!(
        response["error"]
            .as_str()
            .is_some_and(|error| error.contains("vector matching")),
        "clear vector matching error expected: {response}"
    );
}
