//! Parser hardening test suite for the time-series DSL (issue #102).

mod support {
    pub mod parser_hardening;
}

use proptest::prelude::*;
use reddb_rql::ast::{CreateTimeSeriesQuery, QueryExpr};
use reddb_rql::parser;
use support::parser_hardening::{
    self as harness, assert_corpus_no_panic, assert_oversized_err, assert_rql_roundtrips,
    corpus::timeseries_adversarial_inputs, one_of_static, parse_query, timeseries_grammar,
    RqlParser,
};

#[test]
fn timeseries_parser_does_not_panic_on_adversarial_corpus() {
    assert_corpus_no_panic::<RqlParser>("timeseries", timeseries_adversarial_inputs());
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 256, max_shrink_iters: 64, ..ProptestConfig::default() })]

    #[test]
    fn proptest_create_timeseries_roundtrips(s in timeseries_grammar::create_timeseries_stmt()) {
        assert_rql_roundtrips(&s, "create timeseries")?;
    }

    #[test]
    fn proptest_create_hypertable_roundtrips(s in timeseries_grammar::create_hypertable_stmt()) {
        assert_rql_roundtrips(&s, "create hypertable")?;
    }

    #[test]
    fn proptest_chunk_interval_units_roundtrip(s in timeseries_grammar::chunk_interval_focused_stmt()) {
        assert_rql_roundtrips(&s, "chunk interval focused stmt")?;
    }

    #[test]
    fn proptest_retention_clause_roundtrip(s in timeseries_grammar::retention_focused_stmt()) {
        assert_rql_roundtrips(&s, "retention focused stmt")?;
    }

    #[test]
    fn proptest_continuous_aggregate_roundtrips(s in timeseries_grammar::continuous_aggregate_stmt()) {
        assert_rql_roundtrips(&s, "continuous aggregate")?;
    }

    #[test]
    fn proptest_timeseries_arbitrary_suffix_no_panic(
        prefix in one_of_static(&[
            "CREATE TIMESERIES ",
            "CREATE HYPERTABLE ",
            "DROP TIMESERIES ",
            "CREATE MATERIALIZED VIEW ",
        ]),
        suffix in ".{0,512}",
    ) {
        harness::roundtrip_property::<RqlParser>(&format!("{prefix}{suffix}"));
    }

    #[test]
    fn proptest_timeseries_input_size_limit_enforced(len in 200usize..2000) {
        assert_oversized_err(
            &format!("CREATE TIMESERIES m1 {}", "x".repeat(len)),
            "oversized timeseries body",
        )?;
    }
}

fn parse_create_ts(input: &str) -> CreateTimeSeriesQuery {
    match parse_query(input) {
        QueryExpr::CreateTimeSeries(ts) => ts,
        other => panic!("expected CreateTimeSeries, got {other:?}"),
    }
}

#[test]
fn create_timeseries_with_retention_days_parses() {
    let ts = parse_create_ts("CREATE TIMESERIES cpu_metrics RETENTION 90 d");
    assert_eq!(
        (ts.name.as_str(), ts.retention_ms, ts.hypertable.is_none()),
        ("cpu_metrics", Some(90 * 86_400_000), true)
    );
}

#[test]
fn create_timeseries_with_downsample_policies_parses() {
    let ts = parse_create_ts(
        "CREATE TIMESERIES cpu_metrics RETENTION 90 d DOWNSAMPLE 1h:5m:avg, 1d:1h:max",
    );
    assert_eq!(
        ts.downsample_policies,
        vec!["1h:5m:avg".to_string(), "1d:1h:max".to_string()]
    );
}

#[test]
fn create_timeseries_with_chunk_size_parses() {
    let ts = parse_create_ts("CREATE TIMESERIES m1 CHUNK_SIZE 4096");
    assert_eq!((ts.name.as_str(), ts.chunk_size), ("m1", Some(4096)));
}

#[test]
fn create_timeseries_rejects_retired_columnar_keyword() {
    for sql in [
        "CREATE TIMESERIES m1 COLUMNAR",
        "CREATE HYPERTABLE m1 TIME_COLUMN ts CHUNK_INTERVAL '1h' COLUMNAR",
    ] {
        let err = parser::parse(sql)
            .expect_err("COLUMNAR is retired; projection is automatic")
            .to_string();
        assert!(
            err.contains("COLUMNAR is no longer accepted"),
            "unexpected error for {sql}: {err}"
        );
        assert!(
            err.contains("automatic"),
            "error should point at automatic posture for {sql}: {err}"
        );
    }
}

#[test]
fn create_hypertable_minimal_parses_with_required_clauses() {
    let ts = parse_create_ts("CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL '1d'");
    let ht = ts.hypertable.expect("hypertable spec populated");
    assert_eq!(
        (
            ts.name.as_str(),
            ht.time_column.as_str(),
            ht.chunk_interval_ns,
            ht.default_ttl_ns
        ),
        ("metrics", "ts", 86_400_000_000_000, None)
    );
}

#[test]
fn create_hypertable_with_ttl_and_retention_parses() {
    let ts = parse_create_ts(
        "CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL '1d' TTL '90d' RETENTION 90 d",
    );
    let ht = ts.hypertable.expect("hypertable spec populated");
    assert_eq!(
        (ht.chunk_interval_ns, ht.default_ttl_ns, ts.retention_ms),
        (
            86_400_000_000_000,
            Some(90 * 86_400_000_000_000),
            Some(90 * 86_400_000)
        )
    );
}

#[test]
fn create_hypertable_clause_order_is_unrestricted() {
    let ts = parse_create_ts(
        "CREATE HYPERTABLE metrics RETENTION 30 d TIME_COLUMN ts TTL '7d' CHUNK_INTERVAL '1h'",
    );
    let ht = ts.hypertable.expect("hypertable spec populated");
    assert_eq!(
        (
            ht.time_column.as_str(),
            ht.chunk_interval_ns,
            ht.default_ttl_ns,
            ts.retention_ms
        ),
        (
            "ts",
            3_600_000_000_000,
            Some(7 * 86_400_000_000_000),
            Some(30 * 86_400_000)
        )
    );
}

#[test]
fn drop_timeseries_with_if_exists_parses() {
    match parse_query("DROP TIMESERIES IF EXISTS m1") {
        QueryExpr::DropTimeSeries(ts) => assert_eq!((ts.name.as_str(), ts.if_exists), ("m1", true)),
        other => panic!("expected DropTimeSeries, got {other:?}"),
    }
}

#[test]
fn create_materialized_view_for_continuous_aggregate_parses() {
    assert!(matches!(
        parse_query("CREATE MATERIALIZED VIEW IF NOT EXISTS cpu_5m AS SELECT id FROM cpu_metrics"),
        QueryExpr::CreateView(_)
    ));
}

#[test]
fn refresh_materialized_view_parses() {
    assert!(matches!(
        parse_query("REFRESH MATERIALIZED VIEW cpu_5m"),
        QueryExpr::RefreshMaterializedView(_)
    ));
}

#[test]
fn create_hypertable_with_hour_chunk_interval_parses() {
    let ts = parse_create_ts("CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL '6h'");
    let ht = ts.hypertable.expect("hypertable spec populated");
    assert_eq!(ht.chunk_interval_ns, 6 * 3_600_000_000_000);
}
