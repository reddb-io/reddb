use proptest::prelude::*;

pub fn ident() -> impl Strategy<Value = String> {
    "id_[a-z0-9_]{0,12}".prop_map(|s| s)
}

pub fn retention_unit() -> impl Strategy<Value = &'static str> {
    prop_oneof![
        Just("ms"),
        Just("s"),
        Just("sec"),
        Just("secs"),
        Just("seconds"),
        Just("m"),
        Just("min"),
        Just("mins"),
        Just("minute"),
        Just("minutes"),
        Just("h"),
        Just("hr"),
        Just("hrs"),
        Just("hour"),
        Just("hours"),
        Just("d"),
        Just("day"),
        Just("days"),
    ]
}

pub fn retention_clause() -> impl Strategy<Value = String> {
    (1u64..1000, retention_unit()).prop_map(|(n, u)| format!("RETENTION {} {}", n, u))
}

pub fn chunk_interval_literal() -> impl Strategy<Value = String> {
    let short = {
        let unit = prop_oneof![Just("ms"), Just("s"), Just("m"), Just("h"), Just("d")];
        (1u64..1000, unit).prop_map(|(n, u)| format!("'{}{}'", n, u))
    };
    let long = {
        let unit = prop_oneof![
            Just("ms"),
            Just("seconds"),
            Just("minutes"),
            Just("hours"),
            Just("days"),
        ];
        (1u64..1000, unit).prop_map(|(n, u)| format!("'{} {}'", n, u))
    };
    prop_oneof![short, long]
}

pub fn create_timeseries_stmt() -> impl Strategy<Value = String> {
    (
        ident(),
        proptest::option::of(retention_clause()),
        proptest::option::of(1u64..10_000),
    )
        .prop_map(|(name, retention, chunk_size)| {
            let mut s = format!("CREATE TIMESERIES {}", name);
            if let Some(r) = retention {
                s.push(' ');
                s.push_str(&r);
            }
            if let Some(c) = chunk_size {
                s.push_str(&format!(" CHUNK_SIZE {}", c));
            }
            s
        })
}

pub fn create_hypertable_stmt() -> impl Strategy<Value = String> {
    (
        ident(),
        ident(),
        chunk_interval_literal(),
        proptest::option::of(chunk_interval_literal()),
        proptest::option::of(retention_clause()),
    )
        .prop_map(|(name, time_col, chunk, ttl, retention)| {
            let mut s = format!(
                "CREATE HYPERTABLE {} TIME_COLUMN {} CHUNK_INTERVAL {}",
                name, time_col, chunk
            );
            if let Some(t) = ttl {
                s.push_str(&format!(" TTL {}", t));
            }
            if let Some(r) = retention {
                s.push(' ');
                s.push_str(&r);
            }
            s
        })
}

pub fn chunk_interval_focused_stmt() -> impl Strategy<Value = String> {
    (ident(), ident(), chunk_interval_literal()).prop_map(|(name, time_col, dur)| {
        format!(
            "CREATE HYPERTABLE {} TIME_COLUMN {} CHUNK_INTERVAL {}",
            name, time_col, dur
        )
    })
}

pub fn retention_focused_stmt() -> impl Strategy<Value = String> {
    (ident(), retention_clause())
        .prop_map(|(name, ret)| format!("CREATE TIMESERIES {} {}", name, ret))
}

pub fn continuous_aggregate_stmt() -> impl Strategy<Value = String> {
    (any::<bool>(), ident(), ident(), ident()).prop_map(|(if_not_exists, name, col, src)| {
        let prefix = if if_not_exists {
            "CREATE MATERIALIZED VIEW IF NOT EXISTS"
        } else {
            "CREATE MATERIALIZED VIEW"
        };
        format!("{} {} AS SELECT {} FROM {}", prefix, name, col, src)
    })
}

pub fn any_timeseries_stmt() -> impl Strategy<Value = String> {
    prop_oneof![
        create_timeseries_stmt(),
        create_hypertable_stmt(),
        chunk_interval_focused_stmt(),
        retention_focused_stmt(),
        continuous_aggregate_stmt(),
    ]
}
