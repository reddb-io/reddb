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

#[test]
fn prometheus_over_time_windows_use_raw_samples_per_series() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    exec(&rt, "CREATE METRICS sre");
    let stale = f64::from_bits(0x7ff0_0000_0000_0002);
    let request = WriteRequest {
        timeseries: vec![
            TimeSeries {
                labels: vec![label("__name__", "load"), label("service", "api")],
                samples: vec![
                    sample(100.0, 10_000),
                    sample(-4.0, 11_000),
                    sample(stale, 13_000),
                    sample(1.0, 18_000),
                    sample(9.0, 20_000),
                    sample(stale, 27_000),
                    sample(-5.0, 32_000),
                ],
            },
            TimeSeries {
                labels: vec![label("__name__", "load"), label("service", "worker")],
                samples: vec![sample(7.0, 14_000)],
            },
        ],
    };
    for headers in [
        vec![],
        vec![("X-RedDB-Tenant", "other")],
        vec![("X-RedDB-Namespace", "other")],
    ] {
        let (status, body) = support::prometheus::post_remote_write_with_headers(
            rt.clone(),
            "sre",
            &request,
            &headers,
        );
        assert_eq!(status, 204, "{body}");
    }

    for (function, first, second, last, worker) in [
        ("avg_over_time", "2", "5", "-5", "7"),
        ("min_over_time", "-4", "1", "-5", "7"),
        ("max_over_time", "9", "9", "-5", "7"),
        ("count_over_time", "3", "2", "1", "1"),
        ("sum_over_time", "6", "10", "-5", "7"),
    ] {
        let query = format!("{function}(load[10s])");
        let (status, response) = prom_query(&rt, &query, "20");
        assert_eq!(status, 200, "{query}: {response}");
        assert_eq!(response["data"]["resultType"], "vector");
        let results = response["data"]["result"].as_array().expect("vector");
        assert_eq!(results.len(), 2, "{query}");
        for (service, expected) in [("api", first), ("worker", worker)] {
            let result = result_for_service(results, service);
            assert_eq!(result["metric"], serde_json::json!({"service": service}));
            assert_eq!(
                result["value"],
                serde_json::json!([20, expected]),
                "{query}"
            );
        }

        let (status, response) = query_range(&rt, &query, "20", "35", "5s");
        assert_eq!(status, 200, "{query}: {response}");
        assert_eq!(response["data"]["resultType"], "matrix");
        let results = response["data"]["result"].as_array().expect("matrix");
        assert_eq!(results.len(), 2, "{query}");
        let api = result_for_service(results, "api");
        assert_eq!(api["metric"], serde_json::json!({"service": "api"}));
        assert_eq!(
            api["values"],
            serde_json::json!([[20, first], [25, second], [35, last]]),
            "{query}"
        );
        assert_eq!(
            result_for_service(results, "worker")["values"],
            serde_json::json!([[20, worker]]),
            "{query}"
        );
    }

    let (status, response) = prom_query(&rt, "count_over_time(load[10s])", "30");
    assert_eq!(status, 200, "{response}");
    assert_eq!(response["data"]["result"], serde_json::json!([]));
    let (status, response) = query_range(
        &rt,
        r#"sum_over_time(load{service="worker"}[10s])"#,
        "25",
        "35",
        "5s",
    );
    assert_eq!(status, 200, "{response}");
    assert_eq!(response["data"]["result"], serde_json::json!([]));
    let (status, response) = prom_query(
        &rt,
        r#"sum(avg_over_time(load{service!="worker"}[10s])) * 2"#,
        "20",
    );
    assert_eq!(status, 200, "{response}");
    assert_eq!(response["data"]["result"][0]["value"][1], "4");
}

#[test]
fn prometheus_over_time_respects_epoch_millisecond_boundaries() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    exec(&rt, "CREATE METRICS sre");
    let request = WriteRequest {
        timeseries: vec![TimeSeries {
            labels: vec![label("__name__", "load")],
            samples: vec![
                sample(3.0, 1_704_067_200_000),
                sample(7.0, 1_704_067_200_001),
                sample(11.0, 1_704_067_200_002),
            ],
        }],
    };
    let (status, body) = post_remote_write(rt.clone(), "sre", &request);
    assert_eq!(status, 204, "{body}");

    let query = "sum_over_time(load[1ms])";
    for (time, expected) in [("1704067200.000999999", "3"), ("1704067200.001", "7")] {
        let (status, response) = prom_query(&rt, query, time);
        assert_eq!(status, 200, "{response}");
        assert_eq!(
            response["data"]["result"][0]["value"][1], expected,
            "{response}"
        );
    }

    let (status, response) = query_range(&rt, query, "1704067200.001", "1704067200.002", "1ms");
    assert_eq!(status, 200, "{response}");
    let points = response["data"]["result"][0]["values"]
        .as_array()
        .expect("window values");
    assert_eq!(points.len(), 2, "{response}");
    assert_eq!(points[0][1], "7");
    assert_eq!(points[1][1], "11");
}

#[test]
fn prometheus_avg_over_time_stays_finite_when_the_sum_overflows() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    exec(&rt, "CREATE METRICS sre");
    let request = WriteRequest {
        timeseries: vec![TimeSeries {
            labels: vec![label("__name__", "load")],
            samples: vec![sample(1e308, 10_000), sample(1e308, 11_000)],
        }],
    };
    let (status, body) = post_remote_write(rt.clone(), "sre", &request);
    assert_eq!(status, 204, "{body}");
    let (status, response) = prom_query(&rt, "avg_over_time(load[2s])", "11");
    assert_eq!(status, 200, "{response}");
    let mean = response["data"]["result"][0]["value"][1]
        .as_str()
        .expect("sample value")
        .parse::<f64>()
        .expect("numeric average");
    assert_eq!(mean, 1e308);
}

#[test]
fn prometheus_over_time_uses_latest_timestamp_and_admitted_series() {
    crate::timeseries_remaining_shared::with_metrics_budget("2", || {
        let rt = RedDBRuntime::in_memory().expect("runtime");
        let start = ingest_fixture(&rt);
        let query = encode_query_value("sum(sum_over_time(http_requests_total[10s]))");
        let (status, body) = get(rt, &format!("/api/v1/query?query={query}"));
        assert_eq!(status, 200, "{body}");
        let response: JsonValue = serde_json::from_str(&body).expect("instant query response");
        assert_eq!(
            response["data"]["result"][0]["value"],
            serde_json::json!([start + 20, "70"])
        );
    });
}

#[test]
fn prometheus_over_time_validates_windows_and_range_budget() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    for query in [
        "avg_over_time(load)",
        "max_over_time(load[0s])",
        "sum_over_time(load[5m], load[5m])",
    ] {
        let (status, response) = prom_query(&rt, query, "20");
        assert_eq!(status, 422, "{query}: {response}");
        assert_eq!(response["errorType"], "bad_data");
    }
    let (status, response) = query_range(&rt, "min_over_time(load[1m])", "0", "11000", "1s");
    assert_eq!(status, 400, "{response}");
    assert_eq!(response["errorType"], "bad_data");
    let (status, response) = query_range(
        &rt,
        "min_over_time(load[1m])",
        "0",
        "18446744073.709551615",
        "0.000000001",
    );
    assert_eq!(status, 400, "{response}");
    assert_eq!(response["errorType"], "bad_data");
}
