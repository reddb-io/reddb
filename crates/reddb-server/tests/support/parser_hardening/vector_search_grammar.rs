//! Proptest strategies for valid vector-search statements (issue #100).

use std::fmt::Write as _;

use proptest::prelude::*;

use super::{one_of_str, push_opt};

pub fn ident() -> impl Strategy<Value = String> {
    "id_[a-z0-9_]{0,10}".prop_map(|s| s)
}

pub fn collection_name() -> impl Strategy<Value = String> {
    "col_[a-z0-9_]{0,10}".prop_map(|s| s)
}

pub fn provider_name() -> impl Strategy<Value = String> {
    "p_[a-z0-9]{1,8}".prop_map(|s| s)
}

pub fn model_name() -> impl Strategy<Value = String> {
    "m_[a-z0-9]{1,10}".prop_map(|s| s)
}

pub fn finite_float_lit() -> impl Strategy<Value = String> {
    (-1000.0_f32..1000.0_f32).prop_map(|f| format!("{f:.4}"))
}

pub fn vector_literal(dim_range: std::ops::RangeInclusive<usize>) -> impl Strategy<Value = String> {
    proptest::collection::vec(finite_float_lit(), dim_range)
        .prop_map(|floats| format!("[{}]", floats.join(", ")))
}

pub fn text_query_lit() -> impl Strategy<Value = String> {
    "[a-zA-Z0-9 ]{1,32}".prop_map(|s| format!("'{s}'"))
}

fn append_similar_opts(
    mut s: String,
    limit: Option<u32>,
    min_score: Option<String>,
    provider: Option<String>,
) -> String {
    push_opt(&mut s, "LIMIT", limit);
    push_opt(&mut s, "MIN_SCORE", min_score);
    push_opt(&mut s, "USING", provider);
    s
}

pub fn search_similar_vector_stmt() -> impl Strategy<Value = String> {
    (
        vector_literal(1..=32),
        collection_name(),
        proptest::option::of(1u32..1000),
        proptest::option::of(finite_float_lit()),
        proptest::option::of(provider_name()),
    )
        .prop_map(|(v, coll, l, ms, p)| {
            append_similar_opts(format!("SEARCH SIMILAR {v} COLLECTION {coll}"), l, ms, p)
        })
}

pub fn search_similar_text_stmt() -> impl Strategy<Value = String> {
    (
        text_query_lit(),
        collection_name(),
        proptest::option::of(1u32..1000),
        proptest::option::of(finite_float_lit()),
        proptest::option::of(provider_name()),
    )
        .prop_map(|(text, coll, l, ms, p)| {
            append_similar_opts(
                format!("SEARCH SIMILAR TEXT {text} COLLECTION {coll}"),
                l,
                ms,
                p,
            )
        })
}

pub fn insert_auto_embed_stmt() -> impl Strategy<Value = String> {
    (
        ident(),
        1usize..=3,
        1usize..=3,
        proptest::option::of(provider_name()),
        proptest::option::of(model_name()),
    )
        .prop_map(|(table, n_cols, n_embed_raw, provider, model)| {
            let n_embed = n_embed_raw.min(n_cols);
            let cols: Vec<String> = (0..n_cols).map(|i| format!("col_{i}")).collect();
            let vals: Vec<String> = (0..n_cols).map(|i| format!("'v_{i}'")).collect();
            let mut s = format!(
                "INSERT INTO {table} ({}) VALUES ({}) WITH AUTO EMBED ({})",
                cols.join(", "),
                vals.join(", "),
                cols[..n_embed].join(", "),
            );
            push_opt(&mut s, "USING", provider);
            if let Some(m) = model {
                let _ = write!(s, " MODEL '{m}'");
            }
            s
        })
}

pub fn metric_kw() -> impl Strategy<Value = String> {
    one_of_str(&["L2", "COSINE", "INNER_PRODUCT"])
}

pub fn vector_search_stmt() -> impl Strategy<Value = String> {
    (
        collection_name(),
        prop_oneof![vector_literal(1..=16), text_query_lit()],
        proptest::option::of(metric_kw()),
        proptest::option::of(finite_float_lit()),
        proptest::option::of(1u32..1000),
    )
        .prop_map(|(coll, source, metric, threshold, limit)| {
            let mut s = format!("VECTOR SEARCH {coll} SIMILAR TO {source}");
            push_opt(&mut s, "METRIC", metric);
            push_opt(&mut s, "THRESHOLD", threshold);
            push_opt(&mut s, "LIMIT", limit);
            s
        })
}

pub fn search_hybrid_stmt() -> impl Strategy<Value = String> {
    (
        0u32..3,
        vector_literal(1..=16),
        text_query_lit(),
        collection_name(),
        proptest::option::of(1u32..1000),
    )
        .prop_map(|(mode, v, text, coll, limit)| {
            let mut s = match mode {
                0 => format!("SEARCH HYBRID SIMILAR {v} COLLECTION {coll}"),
                1 => format!("SEARCH HYBRID TEXT {text} COLLECTION {coll}"),
                _ => format!("SEARCH HYBRID SIMILAR {v} TEXT {text} COLLECTION {coll}"),
            };
            push_opt(&mut s, "LIMIT", limit);
            s
        })
}

pub fn fusion_strategy() -> impl Strategy<Value = String> {
    prop_oneof![
        one_of_str(&[
            "RERANK",
            "RRF",
            "INTERSECTION",
            "UNION",
            "FILTER_THEN_SEARCH",
            "SEARCH_THEN_FILTER",
        ]),
        (0.0_f32..1.0).prop_map(|w| format!("RERANK({w:.2})")),
        (1u32..200).prop_map(|k| format!("RRF({k})")),
        (0.0_f32..1.0, 0.0_f32..1.0).prop_map(|(sw, vw)| format!("UNION({sw:.2}, {vw:.2})")),
    ]
}

pub fn hybrid_from_stmt() -> impl Strategy<Value = String> {
    (
        ident(),
        collection_name(),
        vector_literal(1..=8),
        fusion_strategy(),
        proptest::option::of(1u32..1000),
    )
        .prop_map(|(table, coll, v, fusion, limit)| {
            let mut s =
                format!("HYBRID FROM {table} VECTOR SEARCH {coll} SIMILAR TO {v} FUSION {fusion}");
            push_opt(&mut s, "LIMIT", limit);
            s
        })
}

pub fn any_vector_stmt() -> impl Strategy<Value = String> {
    prop_oneof![
        search_similar_vector_stmt(),
        search_similar_text_stmt(),
        insert_auto_embed_stmt(),
        vector_search_stmt(),
        search_hybrid_stmt(),
        hybrid_from_stmt(),
    ]
}
