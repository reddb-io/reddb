//! Pinned time-series-DSL parse-error snapshots (issue #102).

mod support {
    pub mod parser_hardening;
}

use reddb_rql::parser::ParserLimits;
use support::parser_hardening::{fmt_limits_error, secret_redactor};

parse_error_snaps! {
    redacted;
    create_timeseries_eof_after_keyword => "CREATE TIMESERIES",
    create_timeseries_missing_name => "CREATE TIMESERIES RETENTION 90 d",
    create_timeseries_retention_no_value => "CREATE TIMESERIES m1 RETENTION",
    create_timeseries_retention_negative_value => "CREATE TIMESERIES m1 RETENTION -90 d",
    create_timeseries_retention_unknown_unit => "CREATE TIMESERIES m1 RETENTION 90 fortnights",
    create_timeseries_retention_min_unit_parses => "CREATE TIMESERIES m1 RETENTION 1 min",
    create_timeseries_downsample_dangling_comma => "CREATE TIMESERIES m1 DOWNSAMPLE 1h:5m:avg,",
    create_hypertable_eof_after_keyword => "CREATE HYPERTABLE",
    create_hypertable_missing_time_column => "CREATE HYPERTABLE metrics CHUNK_INTERVAL '1d'",
    create_hypertable_missing_chunk_interval => "CREATE HYPERTABLE metrics TIME_COLUMN ts",
    create_hypertable_chunk_interval_long_form_parses => "CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL '1 day'",
    create_hypertable_chunk_interval_negative => "CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL '-1d'",
    create_hypertable_chunk_interval_bare_int => "CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL 86400",
    create_hypertable_chunk_interval_unknown_unit => "CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL '1y'",
    create_hypertable_ttl_unknown_unit => "CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL '1d' TTL '1 fortnight'",
    drop_timeseries_eof => "DROP TIMESERIES",
    continuous_aggregate_eof_after_view => "CREATE MATERIALIZED VIEW",
    continuous_aggregate_missing_as => "CREATE MATERIALIZED VIEW mv SELECT 1 FROM t",
}

#[test]
fn timeseries_dos_input_too_large_message_is_pinned() {
    let _g = secret_redactor::install_redactions();
    let limits = ParserLimits {
        max_input_bytes: 16,
        ..ParserLimits::default()
    };
    insta::assert_snapshot!(
        "timeseries_dos_input_too_large",
        fmt_limits_error(
            "CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL '1d'",
            limits,
            false
        )
    );
}

#[test]
fn timeseries_dos_identifier_too_long_message_is_pinned() {
    let _g = secret_redactor::install_redactions();
    let limits = ParserLimits {
        max_identifier_chars: 8,
        ..ParserLimits::default()
    };
    insta::assert_snapshot!(
        "timeseries_dos_identifier_too_long",
        fmt_limits_error(
            "CREATE TIMESERIES timeseries_name_long_long_long RETENTION 90 d",
            limits,
            true
        )
    );
}
