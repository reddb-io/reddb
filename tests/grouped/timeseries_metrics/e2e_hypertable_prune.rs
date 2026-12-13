//! End-to-end: HYPERTABLE_PRUNE_CHUNKS scalar — planner primitive exposed over SQL.

use reddb::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use reddb::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

use crate::support::{exec, in_memory_runtime as rt};

const HOUR_NS: u64 = 3_600_000_000_000;
const GEOFENCE_POLYGON: &str =
    "POLYGON((38.70 -77.20), (38.82 -77.20), (38.82 -77.05), (38.70 -77.05))";

fn explain_ops(rt: &RedDBRuntime, sql: &str) -> Vec<String> {
    exec(rt, sql)
        .result
        .records
        .iter()
        .filter_map(|r| match r.get("op") {
            Some(Value::Text(op)) => Some(op.to_string()),
            _ => None,
        })
        .collect()
}

fn ts_values(records: &[reddb::storage::query::UnifiedRecord], col: &str) -> Vec<i64> {
    let mut out: Vec<i64> = records
        .iter()
        .filter_map(|r| match r.get(col) {
            Some(Value::Integer(n)) => Some(*n),
            Some(Value::UnsignedInteger(n)) => Some(*n as i64),
            _ => None,
        })
        .collect();
    out.sort_unstable();
    out
}

fn pruned_chunks_len(rt: &RedDBRuntime, table: &str, lo: u64, hi: u64) -> usize {
    let r = exec(
        rt,
        &format!("SELECT HYPERTABLE_PRUNE_CHUNKS('{table}', {lo}, {hi}) AS kept"),
    );
    match r.result.records[0].get("kept").expect("kept") {
        Value::Array(v) => v.len(),
        other => panic!("expected Array, got {other:?}"),
    }
}

fn create_hourly_metrics(rt: &RedDBRuntime) {
    exec(
        rt,
        "CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL '1h'",
    );
}

fn seed_hourly_metrics(rt: &RedDBRuntime, hours: u64) {
    create_hourly_metrics(rt);
    for hour in 0..hours {
        exec(
            rt,
            &format!(
                "INSERT INTO metrics (ts, load) VALUES ({}, {}.0)",
                hour * HOUR_NS,
                hour + 1
            ),
        );
    }
}

#[test]
fn sealed_time_window_prunes_hypertable_after_reopen() {
    let dir = tempfile::tempdir().expect("tempdir");
    let options = RedDBOptions::persistent(dir.path().join("events.rdb"))
        .with_bounded_disk_residency(true)
        .with_memory_budget(64 << 20)
        .with_auto_checkpoint(0);
    let predicate = format!("emitted >= {} AND emitted < {}", HOUR_NS + 2, HOUR_NS + 4);
    let select = format!("SELECT seq FROM events WHERE {predicate} ORDER BY seq");
    let selected = |r: &RedDBRuntime| -> Vec<Value> {
        exec(r, &select)
            .result
            .records
            .iter()
            .map(|row| row.get("seq").expect("seq").clone())
            .collect()
    };
    let before = {
        let rt = RedDBRuntime::with_options(options.clone()).expect("open");
        exec(
            &rt,
            "CREATE HYPERTABLE events TIME_COLUMN emitted CHUNK_INTERVAL '1h' NO COLUMNAR",
        );
        let body = &"temperature reading from lab sensor ".repeat(8);
        let values: Vec<_> = (0..3)
            .flat_map(|h| {
                (1..=4).map(move |n| format!("({}, {}, '{body}')", h * HOUR_NS + n, h * 4 + n))
            })
            .collect();
        exec(
            &rt,
            &format!(
                "INSERT INTO events (emitted, seq, body) VALUES {}",
                values.join(",")
            ),
        );
        let before = selected(&rt);
        assert_eq!(before, [Value::Integer(6), Value::Integer(7)]);
        rt.compact_append_only_history("events")
            .expect("seal events");
        before
    };
    let rt = RedDBRuntime::with_options(options).expect("reopen");
    exec(&rt, "SET CONFIG runtime.result_cache.enabled = false");
    assert_eq!(selected(&rt), before);
    for (where_sql, expected) in [
        (&predicate, [2, 8, 1]),
        // The full scan reuses each hour's decoded block across its four rows.
        (&format!("({predicate}) OR seq = 1"), [3, 0, 3]),
    ] {
        let rec = &exec(
            &rt,
            &format!("EXPLAIN ANALYZE SELECT COUNT(*) FROM events WHERE {where_sql}"),
        )
        .result
        .records[0];
        for (name, count) in [
            "rows_matched",
            "sealed_rows_pruned",
            "sealed_block_decompressions",
        ]
        .into_iter()
        .zip(expected)
        {
            assert_eq!(
                rec.get(name),
                Some(&Value::UnsignedInteger(count)),
                "{name}"
            );
        }
    }

    exec(
        &rt,
        &format!(
            "INSERT INTO events (emitted, seq) VALUES ({}, 13)",
            HOUR_NS + 2
        ),
    );
    assert_eq!(
        selected(&rt),
        [Value::Integer(6), Value::Integer(7), Value::Integer(13)]
    );
    for (where_sql, expected) in [
        (format!("emitted >= {}", 3 * HOUR_NS), 0),
        (predicate.clone(), 3),
        (format!("emitted BETWEEN 1 AND {}", 3 * HOUR_NS), 13),
    ] {
        let res = exec(
            &rt,
            &format!("SELECT COUNT(*) AS n FROM events WHERE {where_sql}"),
        );
        assert_eq!(
            res.result.records[0].get("n"),
            Some(&Value::Integer(expected))
        );
    }

    let on_conn = |conn, sql: &str| {
        set_current_connection_id(conn);
        let res = exec(&rt, sql);
        clear_current_connection_id();
        res
    };
    let count_sql = format!("SELECT COUNT(*) AS n FROM events WHERE {predicate}");
    on_conn(10, "BEGIN ISOLATION LEVEL SNAPSHOT");
    assert_eq!(
        on_conn(10, &count_sql).result.records[0].get("n"),
        Some(&Value::Integer(3))
    );
    on_conn(
        11,
        &format!(
            "INSERT INTO events (emitted, seq) VALUES ({}, 14)",
            HOUR_NS + 3
        ),
    );
    assert_eq!(
        on_conn(10, &count_sql).result.records[0].get("n"),
        Some(&Value::Integer(3))
    );
    assert_eq!(
        on_conn(11, &count_sql).result.records[0].get("n"),
        Some(&Value::Integer(4))
    );
    on_conn(10, "ROLLBACK");
}

#[test]
fn prune_chunks_returns_overlapping_window() {
    let rt = rt();
    create_hourly_metrics(&rt);
    let db = rt.db();
    let reg = db.hypertables();
    for h in 0..3 {
        reg.route("metrics", h * HOUR_NS).expect("route");
    }
    assert_eq!(reg.show_chunks("metrics").len(), 3);
    assert_eq!(pruned_chunks_len(&rt, "metrics", HOUR_NS, 2 * HOUR_NS), 1);
}

#[test]
fn prune_wide_window_keeps_everything() {
    let rt = rt();
    create_hourly_metrics(&rt);
    let db = rt.db();
    for h in 0..3 {
        db.hypertables()
            .route("metrics", h * HOUR_NS)
            .expect("route");
    }
    assert_eq!(pruned_chunks_len(&rt, "metrics", 0, 100 * HOUR_NS), 3);
}

#[test]
fn prune_narrow_window_keeps_nothing() {
    let rt = rt();
    create_hourly_metrics(&rt);
    let db = rt.db();
    for h in 0..2 {
        db.hypertables()
            .route("metrics", h * HOUR_NS)
            .expect("route");
    }
    assert_eq!(
        pruned_chunks_len(&rt, "metrics", 100 * HOUR_NS, 200 * HOUR_NS),
        0
    );
}

#[test]
fn prune_after_real_inserts_returns_expected_chunk() {
    let rt = rt();
    seed_hourly_metrics(&rt, 3);
    assert_eq!(pruned_chunks_len(&rt, "metrics", HOUR_NS, 2 * HOUR_NS), 1);
}

#[test]
fn insert_routes_rows_into_chunks_automatically() {
    let rt = rt();
    seed_hourly_metrics(&rt, 3);
    assert_eq!(rt.db().hypertables().show_chunks("metrics").len(), 3);
}

#[test]
fn select_temporal_predicate_matches_unpruned_full_scan() {
    let rt = rt();
    seed_hourly_metrics(&rt, 6);
    let (lo, hi) = (2 * HOUR_NS, 4 * HOUR_NS);
    let pruned = ts_values(
        &exec(
            &rt,
            &format!("SELECT ts FROM metrics WHERE ts >= {lo} AND ts < {hi}"),
        )
        .result
        .records,
        "ts",
    );
    let expected: Vec<i64> = ts_values(&exec(&rt, "SELECT ts FROM metrics").result.records, "ts")
        .into_iter()
        .filter(|t| *t >= lo as i64 && *t < hi as i64)
        .collect();
    assert_eq!(pruned, expected);
    assert_eq!(pruned, vec![(2 * HOUR_NS) as i64, (3 * HOUR_NS) as i64]);
}

#[test]
fn geo_within_time_range_matches_unindexed_timeseries_scan() {
    let rt = rt();
    exec(
        &rt,
        "CREATE HYPERTABLE vehicle_positions TIME_COLUMN ts CHUNK_INTERVAL '1h'",
    );
    for (vehicle, hour, loc) in [
        ("van-1", 0, r#"{"lat":38.75,"lon":-77.15}"#),
        ("van-2", 1, r#"{"lat":38.79,"lon":-77.19}"#),
        ("van-3", 2, r#"{"lat":38.75,"lon":-77.10}"#),
        ("van-4", 2, r#"{"lat":38.69,"lon":-77.15}"#),
        ("van-5", 3, r#"{"lat":39.00,"lon":-77.15}"#),
    ] {
        exec(
            &rt,
            &format!(
                "INSERT INTO vehicle_positions (metric, value, tags, ts, location) \
                 VALUES ('position', 1.0, '{{\"vehicle\":\"{vehicle}\"}}', {}, JSON_PARSE('{loc}'))",
                hour * HOUR_NS
            ),
        );
    }
    let query = format!(
        "SELECT ts FROM vehicle_positions WHERE GEO_WITHIN(location, {GEOFENCE_POLYGON}) AND ts >= {} AND ts < {} ORDER BY ts",
        HOUR_NS,
        3 * HOUR_NS
    );
    let unindexed = ts_values(&exec(&rt, &query).result.records, "ts");
    exec(
        &rt,
        "CREATE INDEX idx_vehicle_location ON vehicle_positions (location) USING H3 (9)",
    );
    let indexed = ts_values(&exec(&rt, &query).result.records, "ts");
    assert_eq!(indexed, unindexed);
    assert_eq!(indexed, vec![HOUR_NS as i64, (2 * HOUR_NS) as i64]);
}

#[test]
fn geo_within_time_range_explain_shows_spatial_and_chunk_pruning() {
    let rt = rt();
    exec(
        &rt,
        "CREATE HYPERTABLE vehicle_positions TIME_COLUMN ts CHUNK_INTERVAL '1h'",
    );
    for hour in 0..4u64 {
        exec(
            &rt,
            &format!(
                "INSERT INTO vehicle_positions (metric, value, tags, ts, location) \
                 VALUES ('position', 1.0, '{{\"vehicle\":\"v{hour}\"}}', {}, JSON_PARSE('{{\"lat\":38.75,\"lon\":-77.15}}'))",
                hour * HOUR_NS
            ),
        );
    }
    exec(
        &rt,
        "CREATE INDEX idx_vehicle_location ON vehicle_positions (location) USING H3 (9)",
    );
    let ops = explain_ops(
        &rt,
        &format!(
            "EXPLAIN SELECT ts FROM vehicle_positions WHERE GEO_WITHIN(location, {GEOFENCE_POLYGON}) AND ts >= {} AND ts < {}",
            HOUR_NS,
            3 * HOUR_NS
        ),
    );
    assert!(ops.iter().any(|op| op == "geo_h3_index_seek"), "{ops:?}");
    assert!(
        ops.iter().any(|op| op == "hypertable_chunk_prune"),
        "{ops:?}"
    );
}

#[test]
fn select_window_outside_all_chunks_returns_empty() {
    let rt = rt();
    seed_hourly_metrics(&rt, 3);
    assert!(exec(
        &rt,
        &format!("SELECT ts FROM metrics WHERE ts >= {}", 100 * HOUR_NS)
    )
    .result
    .records
    .is_empty());
}

#[test]
fn select_without_temporal_predicate_is_unaffected() {
    let rt = rt();
    seed_hourly_metrics(&rt, 4);
    assert_eq!(
        ts_values(
            &exec(&rt, "SELECT ts FROM metrics WHERE load >= 1.0")
                .result
                .records,
            "ts"
        )
        .len(),
        4
    );
}

#[test]
fn select_on_non_hypertable_collection_is_unaffected() {
    let rt = rt();
    exec(&rt, "CREATE TABLE events (id INT, ts INT, label TEXT)");
    for i in 0..3i64 {
        exec(
            &rt,
            &format!(
                "INSERT INTO events (id, ts, label) VALUES ({i}, {}, 'a')",
                i * 10
            ),
        );
    }
    assert_eq!(
        exec(&rt, "SELECT * FROM events WHERE ts BETWEEN 10 AND 100")
            .result
            .records
            .len(),
        2
    );
}

#[test]
fn prune_unknown_hypertable_returns_null() {
    let rt = rt();
    let kept = exec(&rt, "SELECT HYPERTABLE_PRUNE_CHUNKS('nope', 0, 1) AS kept")
        .result
        .records[0]
        .get("kept")
        .expect("kept")
        .clone();
    assert!(matches!(kept, Value::Null), "expected Null, got {kept:?}");
}
