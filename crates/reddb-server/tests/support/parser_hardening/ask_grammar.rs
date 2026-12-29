use proptest::prelude::*;

pub fn ident() -> impl Strategy<Value = String> {
    "id_[a-z0-9_]{0,12}".prop_map(|s| s)
}

pub fn str_lit() -> impl Strategy<Value = String> {
    "[a-zA-Z0-9 ?.!,_-]{1,32}".prop_map(|s| format!("'{}'", s))
}

pub fn provider_name() -> impl Strategy<Value = String> {
    prop_oneof![
        Just("openai".to_string()),
        Just("groq".to_string()),
        Just("anthropic".to_string()),
        Just("ollama".to_string()),
        Just("bedrock".to_string()),
        ident(),
    ]
}

pub fn model_name() -> impl Strategy<Value = String> {
    prop_oneof![
        Just("'gpt-4o-mini'".to_string()),
        Just("'gpt-4o'".to_string()),
        Just("'claude-3-5-sonnet'".to_string()),
        Just("'llama-3.1-70b-versatile'".to_string()),
        Just("'mixtral-8x7b'".to_string()),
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
        .prop_map(
            |(question, model, depth, limit, min_score, collection, plan_only)| {
                let mut s = format!("ASK {}", question);
                if let Some(m) = model {
                    s.push_str(&format!(" MODEL {}", m));
                }
                if let Some(d) = depth {
                    s.push_str(&format!(" DEPTH {}", d));
                }
                if let Some(l) = limit {
                    s.push_str(&format!(" LIMIT {}", l));
                }
                if let Some(score) = min_score {
                    s.push_str(&format!(" MIN_SCORE {}", score));
                }
                if let Some(c) = collection {
                    s.push_str(&format!(" COLLECTION {}", c));
                }
                if plan_only {
                    s.push_str(" PLAN");
                }
                s
            },
        )
}

pub fn ask_removed_clause_stmt() -> impl Strategy<Value = String> {
    (str_lit(), any::<bool>()).prop_map(|(q, as_rql)| {
        if as_rql {
            format!("ASK {} AS RQL", q)
        } else {
            format!("ASK {} EXECUTE", q)
        }
    })
}

pub fn ask_using_provider_stmt() -> impl Strategy<Value = String> {
    (str_lit(), provider_name()).prop_map(|(q, p)| format!("ASK {} USING {}", q, p))
}

pub fn ask_model_ident_stmt() -> impl Strategy<Value = String> {
    (str_lit(), model_name()).prop_map(|(q, m)| format!("ASK {} MODEL {}", q, m))
}

pub fn search_context_stmt() -> impl Strategy<Value = String> {
    (
        str_lit(),
        proptest::option::of(ident()),
        proptest::option::of(ident()),
        proptest::option::of(small_uint()),
        proptest::option::of(small_uint()),
    )
        .prop_map(|(q, field, collection, limit, depth)| {
            let mut s = format!("SEARCH CONTEXT {}", q);
            if let Some(f) = field {
                s.push_str(&format!(" FIELD {}", f));
            }
            if let Some(c) = collection {
                s.push_str(&format!(" COLLECTION {}", c));
            }
            if let Some(l) = limit {
                s.push_str(&format!(" LIMIT {}", l));
            }
            if let Some(d) = depth {
                s.push_str(&format!(" DEPTH {}", d));
            }
            s
        })
}

pub fn ask_depth_scope_stmt() -> impl Strategy<Value = String> {
    (str_lit(), 0u32..10_000, 0u32..10_000)
        .prop_map(|(q, d, l)| format!("ASK {} DEPTH {} LIMIT {}", q, d, l))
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
