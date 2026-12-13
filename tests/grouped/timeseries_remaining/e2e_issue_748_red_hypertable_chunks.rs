//! Issue #748 — hypertable + timeseries operational metadata (`red.hypertable_chunks`,
//! `red.timeseries` maintenance indicators, and `red.timeseries_writes`).

use std::collections::{HashMap, HashSet};

use reddb::runtime::RedDBRuntime;
use reddb::storage::query::unified::UnifiedRecord;
use reddb_types::Value;

use crate::support::{boolean, exec, in_memory_runtime as rt, text_ref, uint};

const HYPERTABLE_CHUNK_COLUMNS: [&str; 12] = [
    "hypertable",
    "chunk_start_ms",
    "chunk_end_ms",
    "row_count",
    "min_ts_ms",
    "max_ts_ms",
    "sealed",
    "ttl_override_ms",
    "effective_ttl_ms",
    "expiry_ms",
    "is_expired",
    "tenant_id",
];

const TIMESERIES_WRITES_COLUMNS: [&str; 5] = [
    "collection",
    "bucket_size_ms",
    "bucket_start_ms",
    "events_count",
    "writes_count",
];

const HOUR_MS: u64 = 3_600_000;
const HOUR_NS: u64 = HOUR_MS * 1_000_000;

fn assert_columns(actual: &[String], expected: &[&str]) {
    let actual: HashSet<&str> = actual.iter().map(String::as_str).collect();
    let expected: HashSet<&str> = expected.iter().copied().collect();
    assert_eq!(actual, expected, "column set mismatch");
}

fn text_set(rt: &RedDBRuntime, sql: &str, col: &str) -> HashSet<String> {
    exec(rt, sql)
        .result
        .records
        .iter()
        .filter_map(|r| match r.get(col) {
            Some(Value::Text(t)) => Some(t.to_string()),
            _ => None,
        })
        .collect()
}

#[test]
fn red_hypertable_chunks_exposes_chunk_shaped_columns_and_ranges() {
    let rt = rt();
    exec(
        &rt,
        "CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL '1h' TTL '24h'",
    );
    let db = rt.db();
    for h in 0..3 {
        db.hypertables()
            .route("metrics", h * HOUR_NS)
            .expect("route");
    }

    let res = exec(&rt, "SELECT * FROM red.hypertable_chunks");
    assert_columns(&res.result.columns, &HYPERTABLE_CHUNK_COLUMNS);

    let mut rows: Vec<&UnifiedRecord> = res
        .result
        .records
        .iter()
        .filter(|r| matches!(r.get("hypertable"), Some(Value::Text(t)) if &**t == "metrics"))
        .collect();
    rows.sort_by_key(|r| uint(r, "chunk_start_ms"));
    assert_eq!(rows.len(), 3);
    assert_eq!(
        (
            uint(rows[0], "chunk_start_ms"),
            uint(rows[0], "chunk_end_ms")
        ),
        (0, HOUR_MS)
    );
    assert_eq!(
        (
            uint(rows[1], "chunk_start_ms"),
            uint(rows[1], "chunk_end_ms")
        ),
        (HOUR_MS, 2 * HOUR_MS)
    );
    assert_eq!(uint(rows[2], "chunk_start_ms"), 2 * HOUR_MS);

    for row in &rows {
        let start = uint(row, "chunk_start_ms");
        assert_eq!(uint(row, "row_count"), 1);
        assert_eq!(
            (uint(row, "min_ts_ms"), uint(row, "max_ts_ms")),
            (start, start)
        );
        assert_eq!(uint(row, "effective_ttl_ms"), 24 * HOUR_MS);
        assert!(matches!(row.get("ttl_override_ms"), Some(Value::Null)));
        assert_eq!(uint(row, "expiry_ms"), start + 24 * HOUR_MS);
    }
}

#[test]
fn red_hypertable_chunks_marks_empty_chunks_with_null_bounds() {
    let rt = rt();
    exec(
        &rt,
        "CREATE HYPERTABLE empty_ht TIME_COLUMN ts CHUNK_INTERVAL '1h'",
    );
    assert!(exec(
        &rt,
        "SELECT * FROM red.hypertable_chunks WHERE hypertable = 'empty_ht'"
    )
    .result
    .records
    .is_empty());
}

#[test]
fn red_hypertable_chunks_includes_plain_timeseries_chunks() {
    let rt = rt();
    exec(&rt, "CREATE TIMESERIES legacy RETENTION 1 d");
    exec(
        &rt,
        "INSERT INTO legacy (metric, value, timestamp) VALUES ('cpu.idle', 94.8, 0)",
    );
    exec(&rt, "CREATE TABLE plain_table (id INT)");

    let res = exec(&rt, "SELECT * FROM red.hypertable_chunks");
    assert_columns(&res.result.columns, &HYPERTABLE_CHUNK_COLUMNS);
    let names = text_set(
        &rt,
        "SELECT hypertable FROM red.hypertable_chunks",
        "hypertable",
    );
    assert!(
        names.contains("legacy") && !names.contains("plain_table"),
        "{names:?}"
    );
}

#[test]
fn red_timeseries_surfaces_downsample_policies_and_continuous_aggregates() {
    let rt = rt();
    for sql in [
        "CREATE TIMESERIES metrics RETENTION 7 d DOWNSAMPLE 1h:5m:avg, 1d:1h:max",
        "SELECT CA_REGISTER('one_min_load', 'metrics', '1m', 'avg_load', 'avg', 'load') AS ok",
        "SELECT CA_REGISTER('one_hour_load', 'metrics', '1h', 'avg_load', 'avg', 'load') AS ok",
        "CREATE TIMESERIES other RETENTION 1 d",
        "SELECT CA_REGISTER('other_ca', 'other', '5m', 'sum_v', 'sum', 'v') AS ok",
    ] {
        exec(&rt, sql);
    }

    let res = exec(&rt, "SELECT * FROM red.timeseries WHERE name = 'metrics'");
    let row = res
        .result
        .records
        .iter()
        .find(|r| matches!(r.get("name"), Some(Value::Text(t)) if &**t == "metrics"))
        .expect("metrics row");
    assert_eq!(text_ref(row, "downsample_policies"), "1d:1h:max,1h:5m:avg");
    assert_eq!(uint(row, "continuous_aggregate_count"), 2);
    assert_eq!(
        text_ref(row, "continuous_aggregate_names"),
        "one_hour_load,one_min_load"
    );
    assert!(matches!(row.get("last_sweep_ms"), Some(Value::Null)));
}

#[test]
fn red_timeseries_reports_null_indicators_when_features_absent() {
    let rt = rt();
    exec(&rt, "CREATE TIMESERIES bare RETENTION 1 d");
    let res = exec(&rt, "SELECT * FROM red.timeseries WHERE name = 'bare'");
    let row = res
        .result
        .records
        .iter()
        .find(|r| matches!(r.get("name"), Some(Value::Text(t)) if &**t == "bare"))
        .expect("bare row");
    assert!(matches!(row.get("downsample_policies"), Some(Value::Null)));
    assert_eq!(uint(row, "continuous_aggregate_count"), 0);
    assert!(matches!(
        row.get("continuous_aggregate_names"),
        Some(Value::Null)
    ));
    assert!(matches!(row.get("last_sweep_ms"), Some(Value::Null)));
}

#[test]
fn red_timeseries_writes_buckets_rows_at_canonical_cohort_sizes() {
    let rt = rt();
    exec(
        &rt,
        "CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL '1h'",
    );
    for ts_ns in [0u64, 30_000_000_000, 90_000_000_000, 400_000_000_000] {
        exec(
            &rt,
            &format!("INSERT INTO metrics (ts, value) VALUES ({ts_ns}, 1)"),
        );
    }

    let res = exec(&rt, "SELECT * FROM red.timeseries_writes");
    assert_columns(&res.result.columns, &TIMESERIES_WRITES_COLUMNS);

    let mut totals: HashMap<u64, u64> = HashMap::new();
    for r in &res.result.records {
        if matches!(r.get("collection"), Some(Value::Text(t)) if &**t == "metrics") {
            *totals.entry(uint(r, "bucket_size_ms")).or_insert(0) += uint(r, "events_count");
            assert!(matches!(r.get("writes_count"), Some(Value::Null)));
        }
    }
    for size in [60_000, 300_000, 600_000] {
        assert_eq!(totals.get(&size).copied(), Some(4));
    }

    let one_min = exec(
        &rt,
        "SELECT * FROM red.timeseries_writes WHERE bucket_size_ms = 60000",
    );
    let sizes: HashSet<u64> = one_min
        .result
        .records
        .iter()
        .map(|r| uint(r, "bucket_size_ms"))
        .collect();
    assert_eq!(sizes, HashSet::from([60_000]));
    let mut buckets: Vec<(u64, u64)> = one_min
        .result
        .records
        .iter()
        .map(|r| (uint(r, "bucket_start_ms"), uint(r, "events_count")))
        .collect();
    buckets.sort();
    assert_eq!(buckets, vec![(0, 2), (60_000, 1), (360_000, 1)]);
}

#[test]
fn red_timeseries_writes_collection_filter_narrows_to_one_hypertable() {
    let rt = rt();
    for sql in [
        "CREATE HYPERTABLE alpha TIME_COLUMN ts CHUNK_INTERVAL '1h'",
        "CREATE HYPERTABLE beta TIME_COLUMN ts CHUNK_INTERVAL '1h'",
        "INSERT INTO alpha (ts, value) VALUES (0, 1)",
        "INSERT INTO beta (ts, value) VALUES (0, 2)",
    ] {
        exec(&rt, sql);
    }
    let names = text_set(
        &rt,
        "SELECT * FROM red.timeseries_writes WHERE collection = 'alpha'",
        "collection",
    );
    assert_eq!(names, HashSet::from(["alpha".to_string()]));
}

#[test]
fn red_timeseries_writes_buckets_plain_timeseries_points() {
    let rt = rt();
    exec(&rt, "CREATE TIMESERIES legacy RETENTION 1 d");
    exec(
        &rt,
        "INSERT INTO legacy (metric, value, timestamp) VALUES ('cpu.idle', 94.8, 0)",
    );

    assert!(text_set(&rt, "SELECT * FROM red.timeseries_writes", "collection").contains("legacy"));
    let filtered = exec(
        &rt,
        "SELECT * FROM red.timeseries_writes WHERE collection = 'legacy'",
    );
    assert_eq!(filtered.result.records.len(), 3);
    assert!(filtered
        .result
        .records
        .iter()
        .all(|r| uint(r, "events_count") == 1));
}

#[test]
fn red_hypertable_chunks_respects_tenant_scope() {
    let rt = rt();
    exec(&rt, "SET TENANT 'acme'");
    exec(
        &rt,
        "CREATE HYPERTABLE acme_ht TIME_COLUMN ts CHUNK_INTERVAL '1h'",
    );
    rt.db()
        .hypertables()
        .route("acme_ht", 0)
        .expect("route acme");

    exec(&rt, "SET TENANT 'globex'");
    exec(
        &rt,
        "CREATE HYPERTABLE globex_ht TIME_COLUMN ts CHUNK_INTERVAL '1h'",
    );
    rt.db()
        .hypertables()
        .route("globex_ht", 0)
        .expect("route globex");

    let visible = text_set(
        &rt,
        "SELECT hypertable FROM red.hypertable_chunks",
        "hypertable",
    );
    assert!(
        visible.contains("globex_ht") && !visible.contains("acme_ht"),
        "{visible:?}"
    );

    exec(&rt, "SET TENANT NULL");
    let admin = text_set(
        &rt,
        "SELECT hypertable FROM red.hypertable_chunks",
        "hypertable",
    );
    assert!(
        admin.contains("acme_ht") && admin.contains("globex_ht"),
        "{admin:?}"
    );
}

#[test]
fn red_hypertable_chunks_marks_expired_chunks_against_now() {
    let rt = rt();
    exec(
        &rt,
        "CREATE HYPERTABLE shortlived TIME_COLUMN ts CHUNK_INTERVAL '1h' TTL '1ms'",
    );
    rt.db().hypertables().route("shortlived", 0).expect("route");

    let res = exec(
        &rt,
        "SELECT * FROM red.hypertable_chunks WHERE hypertable = 'shortlived'",
    );
    assert_eq!(res.result.records.len(), 1);
    let row = &res.result.records[0];
    assert!(boolean(row, "is_expired"));
    assert_eq!(uint(row, "effective_ttl_ms"), 1);
}
