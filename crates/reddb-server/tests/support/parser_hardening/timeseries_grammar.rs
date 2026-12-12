//! Proptest strategies for valid time-series / hypertable DSL statements (issue #102).

use proptest::prelude::*;

pub use super::ident;
use super::{one_of_static, push_opt};

pub fn retention_unit() -> impl Strategy<Value = &'static str> {
    one_of_static(&[
        "ms", "s", "sec", "secs", "seconds", "m", "min", "mins", "minute", "minutes", "h", "hr",
        "hrs", "hour", "hours", "d", "day", "days",
    ])
}

pub fn retention_clause() -> impl Strategy<Value = String> {
    (1u64..1000, retention_unit()).prop_map(|(n, u)| format!("RETENTION {n} {u}"))
}

pub fn chunk_interval_literal() -> impl Strategy<Value = String> {
    prop_oneof![
        (1u64..1000, one_of_static(&["ms", "s", "m", "h", "d"]))
            .prop_map(|(n, u)| format!("'{n}{u}'")),
        (
            1u64..1000,
            one_of_static(&["ms", "seconds", "minutes", "hours", "days"])
        )
            .prop_map(|(n, u)| format!("'{n} {u}'")),
    ]
}

pub fn create_timeseries_stmt() -> impl Strategy<Value = String> {
    (
        ident(),
        proptest::option::of(retention_clause()),
        proptest::option::of(1u64..10_000),
    )
        .prop_map(|(name, retention, chunk_size)| {
            let mut s = format!("CREATE TIMESERIES {name}");
            if let Some(r) = retention {
                s.push(' ');
                s.push_str(&r);
            }
            push_opt(&mut s, "CHUNK_SIZE", chunk_size);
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
            let mut s =
                format!("CREATE HYPERTABLE {name} TIME_COLUMN {time_col} CHUNK_INTERVAL {chunk}");
            push_opt(&mut s, "TTL", ttl);
            if let Some(r) = retention {
                s.push(' ');
                s.push_str(&r);
            }
            s
        })
}

pub fn chunk_interval_focused_stmt() -> impl Strategy<Value = String> {
    (ident(), ident(), chunk_interval_literal())
        .prop_map(|(n, tc, d)| format!("CREATE HYPERTABLE {n} TIME_COLUMN {tc} CHUNK_INTERVAL {d}"))
}

pub fn retention_focused_stmt() -> impl Strategy<Value = String> {
    (ident(), retention_clause()).prop_map(|(name, ret)| format!("CREATE TIMESERIES {name} {ret}"))
}

pub fn continuous_aggregate_stmt() -> impl Strategy<Value = String> {
    (any::<bool>(), ident(), ident(), ident()).prop_map(|(ine, name, col, src)| {
        let kw = if ine {
            "CREATE MATERIALIZED VIEW IF NOT EXISTS"
        } else {
            "CREATE MATERIALIZED VIEW"
        };
        format!("{kw} {name} AS SELECT {col} FROM {src}")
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
