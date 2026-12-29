mod support {
    pub mod parser_hardening;
}

use reddb_rql::parser;
use support::parser_hardening::secret_redactor;

fn fmt_parse_error(input: &str) -> String {
    match parser::parse(input) {
        Ok(_) => format!("UNEXPECTED OK\ninput: {:?}\n", input),
        Err(e) => format!("input: {:?}\nkind:  {:?}\nerror: {}\n", input, e.kind, e),
    }
}

macro_rules! snap {
    ($name:ident, $input:expr) => {
        #[test]
        fn $name() {
            let _guard = secret_redactor::install_redactions();
            insta::assert_snapshot!(stringify!($name), fmt_parse_error($input));
        }
    };
}

snap!(create_timeseries_eof_after_keyword, "CREATE TIMESERIES");
snap!(
    create_timeseries_missing_name,
    "CREATE TIMESERIES RETENTION 90 d"
);
snap!(
    create_timeseries_retention_no_value,
    "CREATE TIMESERIES m1 RETENTION"
);

snap!(
    create_timeseries_retention_negative_value,
    "CREATE TIMESERIES m1 RETENTION -90 d"
);

snap!(
    create_timeseries_retention_unknown_unit,
    "CREATE TIMESERIES m1 RETENTION 90 fortnights"
);

snap!(
    create_timeseries_retention_min_unit_parses,
    "CREATE TIMESERIES m1 RETENTION 1 min"
);
snap!(
    create_timeseries_downsample_dangling_comma,
    "CREATE TIMESERIES m1 DOWNSAMPLE 1h:5m:avg,"
);

snap!(create_hypertable_eof_after_keyword, "CREATE HYPERTABLE");
snap!(
    create_hypertable_missing_time_column,
    "CREATE HYPERTABLE metrics CHUNK_INTERVAL '1d'"
);
snap!(
    create_hypertable_missing_chunk_interval,
    "CREATE HYPERTABLE metrics TIME_COLUMN ts"
);

snap!(
    create_hypertable_chunk_interval_long_form_parses,
    "CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL '1 day'"
);

snap!(
    create_hypertable_chunk_interval_negative,
    "CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL '-1d'"
);
snap!(
    create_hypertable_chunk_interval_bare_int,
    "CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL 86400"
);
snap!(
    create_hypertable_chunk_interval_unknown_unit,
    "CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL '1y'"
);
snap!(
    create_hypertable_ttl_unknown_unit,
    "CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL '1d' TTL '1 fortnight'"
);

snap!(drop_timeseries_eof, "DROP TIMESERIES");

snap!(
    continuous_aggregate_eof_after_view,
    "CREATE MATERIALIZED VIEW"
);
snap!(
    continuous_aggregate_missing_as,
    "CREATE MATERIALIZED VIEW mv SELECT 1 FROM t"
);

#[test]
fn timeseries_dos_input_too_large_message_is_pinned() {
    let _guard = secret_redactor::install_redactions();
    let limits = parser::ParserLimits {
        max_input_bytes: 16,
        ..parser::ParserLimits::default()
    };
    let result = parser::Parser::with_limits(
        "CREATE HYPERTABLE metrics TIME_COLUMN ts CHUNK_INTERVAL '1d'",
        limits,
    );
    let formatted = match result {
        Ok(_) => "UNEXPECTED OK".to_string(),
        Err(e) => format!("kind:  {:?}\nerror: {}\n", e.kind, e),
    };
    insta::assert_snapshot!("timeseries_dos_input_too_large", formatted);
}

#[test]
fn timeseries_dos_identifier_too_long_message_is_pinned() {
    let _guard = secret_redactor::install_redactions();
    let limits = parser::ParserLimits {
        max_identifier_chars: 8,
        ..parser::ParserLimits::default()
    };
    let result = parser::Parser::with_limits(
        "CREATE TIMESERIES timeseries_name_long_long_long RETENTION 90 d",
        limits,
    )
    .and_then(|mut p| p.parse());
    let formatted = match result {
        Ok(_) => "UNEXPECTED OK".to_string(),
        Err(e) => format!("kind:  {:?}\nerror: {}\n", e.kind, e),
    };
    insta::assert_snapshot!("timeseries_dos_identifier_too_long", formatted);
}
