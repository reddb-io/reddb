//! Proptest strategies for valid ASK / SEARCH CONTEXT statements (issue #101).

use proptest::prelude::*;

pub use super::ident;
use super::{one_of_str, push_opt};

pub fn str_lit() -> impl Strategy<Value = String> {
    "[a-zA-Z0-9 ?.!,_-]{1,32}".prop_map(|s| format!("'{s}'"))
}

pub fn provider_name() -> impl Strategy<Value = String> {
    prop_oneof![
        one_of_str(&["openai", "groq", "anthropic", "ollama", "bedrock"]),
        ident(),
    ]
}

pub fn model_name() -> impl Strategy<Value = String> {
    prop_oneof![
        one_of_str(&[
            "'gpt-4o-mini'",
            "'gpt-4o'",
            "'claude-3-5-sonnet'",
            "'llama-3.1-70b-versatile'",
            "'mixtral-8x7b'",
        ]),
        str_lit(),
    ]
}

pub fn small_uint() -> impl Strategy<Value = u32> {
    1u32..200
}

pub fn small_score() -> impl Strategy<Value = String> {
    (0u32..=100).prop_map(|n| format!("{}.{:02}", n / 100, n % 100))
}

pub fn ask_stmt() -> impl Strategy<Value = String> {
    (
        str_lit(),
        proptest::option::of(model_name()),
        proptest::option::of(small_uint()),
        proptest::option::of(small_uint()),
        proptest::option::of(small_score()),
        proptest::option::of(ident()),
        any::<bool>(),
    )
        .prop_map(|(q, model, depth, limit, min_score, coll, plan)| {
            let mut s = format!("ASK {q}");
            push_opt(&mut s, "MODEL", model);
            push_opt(&mut s, "DEPTH", depth);
            push_opt(&mut s, "LIMIT", limit);
            push_opt(&mut s, "MIN_SCORE", min_score);
            push_opt(&mut s, "COLLECTION", coll);
            if plan {
                s.push_str(" PLAN");
            }
            s
        })
}

pub fn ask_removed_clause_stmt() -> impl Strategy<Value = String> {
    (str_lit(), any::<bool>()).prop_map(|(q, as_rql)| {
        let kw = if as_rql { "AS RQL" } else { "EXECUTE" };
        format!("ASK {q} {kw}")
    })
}

pub fn ask_using_provider_stmt() -> impl Strategy<Value = String> {
    (str_lit(), provider_name()).prop_map(|(q, p)| format!("ASK {q} USING {p}"))
}

pub fn ask_model_ident_stmt() -> impl Strategy<Value = String> {
    (str_lit(), model_name()).prop_map(|(q, m)| format!("ASK {q} MODEL {m}"))
}

pub fn search_context_stmt() -> impl Strategy<Value = String> {
    (
        str_lit(),
        proptest::option::of(ident()),
        proptest::option::of(ident()),
        proptest::option::of(small_uint()),
        proptest::option::of(small_uint()),
    )
        .prop_map(|(q, field, coll, limit, depth)| {
            let mut s = format!("SEARCH CONTEXT {q}");
            push_opt(&mut s, "FIELD", field);
            push_opt(&mut s, "COLLECTION", coll);
            push_opt(&mut s, "LIMIT", limit);
            push_opt(&mut s, "DEPTH", depth);
            s
        })
}

pub fn ask_depth_scope_stmt() -> impl Strategy<Value = String> {
    (str_lit(), 0u32..10_000, 0u32..10_000)
        .prop_map(|(q, d, l)| format!("ASK {q} DEPTH {d} LIMIT {l}"))
}

pub fn any_ask_stmt() -> impl Strategy<Value = String> {
    prop_oneof![
        ask_stmt(),
        ask_using_provider_stmt(),
        ask_model_ident_stmt(),
        search_context_stmt(),
        ask_depth_scope_stmt(),
    ]
}
