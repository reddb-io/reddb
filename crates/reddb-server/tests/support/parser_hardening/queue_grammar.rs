//! Proptest strategies for valid Queue DSL statements (issue #103).

use proptest::prelude::*;

use super::{one_of_static, one_of_str, push_opt};

pub fn ident() -> impl Strategy<Value = String> {
    "q_[a-z0-9_]{0,12}".prop_map(|s| s)
}

pub fn string_payload() -> impl Strategy<Value = String> {
    "[a-zA-Z0-9 _-]{0,16}".prop_map(|s| format!("'{s}'"))
}

pub fn json_payload() -> impl Strategy<Value = String> {
    (
        "[a-z][a-z0-9_]{0,6}",
        prop_oneof![
            (0u32..1000).prop_map(|n| n.to_string()),
            "[a-zA-Z]{1,6}".prop_map(|s| format!("'{s}'")),
            one_of_str(&["true", "false", "null"]),
        ],
    )
        .prop_map(|(k, v)| format!("{{{k}: {v}}}"))
}

pub fn push_payload() -> impl Strategy<Value = String> {
    prop_oneof![
        string_payload(),
        (0u64..1_000_000).prop_map(|n| n.to_string()),
        json_payload(),
    ]
}

pub fn max_size_clause() -> impl Strategy<Value = String> {
    (1u64..1_000_000).prop_map(|n| format!("MAX_SIZE {n}"))
}

pub fn max_attempts_clause() -> impl Strategy<Value = String> {
    (1u32..50).prop_map(|n| format!("MAX_ATTEMPTS {n}"))
}

pub fn ttl_clause() -> impl Strategy<Value = String> {
    (1u64..1000, one_of_static(&["ms", "s", "m", "h", "d"]))
        .prop_map(|(v, u)| format!("WITH TTL {v} {u}"))
}

pub fn dlq_clause() -> impl Strategy<Value = String> {
    ident().prop_map(|n| format!("WITH DLQ {n}"))
}

pub fn create_queue_stmt() -> impl Strategy<Value = String> {
    (
        any::<bool>(),
        ident(),
        any::<bool>(),
        proptest::option::of(max_size_clause()),
        proptest::option::of(max_attempts_clause()),
        proptest::option::of(ttl_clause()),
        proptest::option::of(dlq_clause()),
    )
        .prop_map(
            |(if_ne, name, priority, max_size, max_attempts, ttl, dlq)| {
                let mut s = format!(
                    "CREATE QUEUE {}{name}{}",
                    if if_ne { "IF NOT EXISTS " } else { "" },
                    if priority { " PRIORITY" } else { "" }
                );
                for clause in [max_size, max_attempts, ttl, dlq].into_iter().flatten() {
                    s.push(' ');
                    s.push_str(&clause);
                }
                s
            },
        )
}

pub fn queue_push_stmt() -> impl Strategy<Value = String> {
    (
        one_of_static(&["PUSH", "LPUSH", "RPUSH"]),
        ident(),
        push_payload(),
        proptest::option::of(0i32..100),
    )
        .prop_map(|(verb, name, payload, prio)| {
            let mut s = format!("QUEUE {verb} {name} {payload}");
            if verb != "LPUSH" {
                push_opt(&mut s, "PRIORITY", prio);
            }
            s
        })
}

pub fn queue_pop_stmt() -> impl Strategy<Value = String> {
    (
        one_of_static(&["POP", "LPOP", "RPOP"]),
        ident(),
        proptest::option::of(1u32..100),
    )
        .prop_map(|(verb, name, count)| {
            let mut s = format!("QUEUE {verb} {name}");
            if verb == "POP" {
                push_opt(&mut s, "COUNT", count);
            }
            s
        })
}

pub fn priority_modifier_stmt() -> impl Strategy<Value = String> {
    prop_oneof![
        ident().prop_map(|n| format!("CREATE QUEUE {n} PRIORITY")),
        (ident(), 1u64..10_000)
            .prop_map(|(n, k)| format!("CREATE QUEUE {n} MAX_SIZE {k} PRIORITY")),
        (one_of_static(&["PUSH", "RPUSH"]), ident(), 0i32..100)
            .prop_map(|(v, n, p)| format!("QUEUE {v} {n} 'x' PRIORITY {p}")),
    ]
}

pub fn consumer_group_stmt() -> impl Strategy<Value = String> {
    prop_oneof![
        (ident(), ident()).prop_map(|(q, g)| format!("QUEUE GROUP CREATE {q} {g}")),
        (ident(), ident(), ident(), proptest::option::of(1u32..50)).prop_map(|(q, g, c, n)| {
            let mut s = format!("QUEUE READ {q} GROUP {g} CONSUMER {c}");
            push_opt(&mut s, "COUNT", n);
            s
        }),
        (ident(), ident()).prop_map(|(q, g)| format!("QUEUE PENDING {q} GROUP {g}")),
        (ident(), ident(), ident(), 0u64..600_000).prop_map(|(q, g, c, m)| format!(
            "QUEUE CLAIM {q} GROUP {g} CONSUMER {c} MIN_IDLE {m}"
        )),
        (
            one_of_static(&["ACK", "NACK"]),
            ident(),
            ident(),
            "[a-z0-9-]{1,16}"
        )
            .prop_map(|(v, q, g, mid)| format!("QUEUE {v} {q} GROUP {g} '{mid}'")),
    ]
}

pub fn any_queue_stmt() -> impl Strategy<Value = String> {
    prop_oneof![
        create_queue_stmt(),
        queue_push_stmt(),
        queue_pop_stmt(),
        priority_modifier_stmt(),
        consumer_group_stmt(),
    ]
}
