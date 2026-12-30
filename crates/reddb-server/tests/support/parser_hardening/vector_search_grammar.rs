use proptest::prelude::*;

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
    (-1000.0_f32..1000.0_f32).prop_map(|f| format!("{:.4}", f))
}

pub fn vector_literal(dim_range: std::ops::RangeInclusive<usize>) -> impl Strategy<Value = String> {
    proptest::collection::vec(finite_float_lit(), dim_range)
        .prop_map(|floats| format!("[{}]", floats.join(", ")))
}

pub fn text_query_lit() -> impl Strategy<Value = String> {
    "[a-zA-Z0-9 ]{1,32}".prop_map(|s| format!("'{}'", s))
}

pub fn search_similar_vector_stmt() -> impl Strategy<Value = String> {
    (
        vector_literal(1..=32),
        collection_name(),
        proptest::option::of(1u32..1000),
        proptest::option::of(finite_float_lit()),
        proptest::option::of(provider_name()),
    )
        .prop_map(|(vec_lit, coll, limit, min_score, provider)| {
            let mut s = format!("SEARCH SIMILAR {} COLLECTION {}", vec_lit, coll);
            if let Some(l) = limit {
                s.push_str(&format!(" LIMIT {}", l));
            }
            if let Some(ms) = min_score {
                s.push_str(&format!(" MIN_SCORE {}", ms));
            }
            if let Some(p) = provider {
                s.push_str(&format!(" USING {}", p));
            }
            s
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
        .prop_map(|(text, coll, limit, min_score, provider)| {
            let mut s = format!("SEARCH SIMILAR TEXT {} COLLECTION {}", text, coll);
            if let Some(l) = limit {
                s.push_str(&format!(" LIMIT {}", l));
            }
            if let Some(ms) = min_score {
                s.push_str(&format!(" MIN_SCORE {}", ms));
            }
            if let Some(p) = provider {
                s.push_str(&format!(" USING {}", p));
            }
            s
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
            let cols: Vec<String> = (0..n_cols).map(|i| format!("col_{}", i)).collect();
            let vals: Vec<String> = (0..n_cols).map(|i| format!("'v_{}'", i)).collect();
            let embed_fields: Vec<String> = cols.iter().take(n_embed).cloned().collect();
            let mut s = format!(
                "INSERT INTO {} ({}) VALUES ({}) WITH AUTO EMBED ({})",
                table,
                cols.join(", "),
                vals.join(", "),
                embed_fields.join(", "),
            );
            if let Some(p) = provider {
                s.push_str(&format!(" USING {}", p));
            }
            if let Some(m) = model {
                s.push_str(&format!(" MODEL '{}'", m));
            }
            s
        })
}

pub fn metric_kw() -> impl Strategy<Value = String> {
    prop_oneof![
        Just("L2".to_string()),
        Just("COSINE".to_string()),
        Just("INNER_PRODUCT".to_string()),
    ]
}

pub fn vector_search_stmt() -> impl Strategy<Value = String> {
    (
        collection_name(),
        prop_oneof![vector_literal(1..=16).prop_map(|v| v), text_query_lit(),],
        proptest::option::of(metric_kw()),
        proptest::option::of(finite_float_lit()),
        proptest::option::of(1u32..1000),
    )
        .prop_map(|(coll, source, metric, threshold, limit)| {
            let mut s = format!("VECTOR SEARCH {} SIMILAR TO {}", coll, source);
            if let Some(m) = metric {
                s.push_str(&format!(" METRIC {}", m));
            }
            if let Some(t) = threshold {
                s.push_str(&format!(" THRESHOLD {}", t));
            }
            if let Some(l) = limit {
                s.push_str(&format!(" LIMIT {}", l));
            }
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
        .prop_map(|(mode, vec_lit, text, coll, limit)| {
            let mut s = "SEARCH HYBRID".to_string();
            match mode {
                0 => s.push_str(&format!(" SIMILAR {}", vec_lit)),
                1 => s.push_str(&format!(" TEXT {}", text)),
                _ => s.push_str(&format!(" SIMILAR {} TEXT {}", vec_lit, text)),
            }
            s.push_str(&format!(" COLLECTION {}", coll));
            if let Some(l) = limit {
                s.push_str(&format!(" LIMIT {}", l));
            }
            s
        })
}

pub fn fusion_strategy() -> impl Strategy<Value = String> {
    prop_oneof![
        Just("RERANK".to_string()),
        (0.0_f32..1.0).prop_map(|w| format!("RERANK({:.2})", w)),
        Just("RRF".to_string()),
        (1u32..200).prop_map(|k| format!("RRF({})", k)),
        Just("INTERSECTION".to_string()),
        Just("UNION".to_string()),
        (0.0_f32..1.0, 0.0_f32..1.0).prop_map(|(sw, vw)| format!("UNION({:.2}, {:.2})", sw, vw)),
        Just("FILTER_THEN_SEARCH".to_string()),
        Just("SEARCH_THEN_FILTER".to_string()),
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
        .prop_map(|(table, coll, vec_lit, fusion, limit)| {
            let mut s = format!(
                "HYBRID FROM {} VECTOR SEARCH {} SIMILAR TO {} FUSION {}",
                table, coll, vec_lit, fusion
            );
            if let Some(l) = limit {
                s.push_str(&format!(" LIMIT {}", l));
            }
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
