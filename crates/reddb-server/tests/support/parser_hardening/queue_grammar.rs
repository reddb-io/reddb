use proptest::prelude::*;

pub fn ident() -> impl Strategy<Value = String> {
    "q_[a-z0-9_]{0,12}".prop_map(|s| s)
}

pub fn string_payload() -> impl Strategy<Value = String> {
    "[a-zA-Z0-9 _-]{0,16}".prop_map(|s| format!("'{}'", s))
}

pub fn json_payload() -> impl Strategy<Value = String> {
    (
        "[a-z][a-z0-9_]{0,6}",
        prop_oneof![
            (0u32..1000).prop_map(|n| n.to_string()),
            "[a-zA-Z]{1,6}".prop_map(|s| format!("'{}'", s)),
            Just("true".to_string()),
            Just("false".to_string()),
            Just("null".to_string()),
        ],
    )
        .prop_map(|(k, v)| format!("{{{}: {}}}", k, v))
}

pub fn push_payload() -> impl Strategy<Value = String> {
    prop_oneof![
        string_payload(),
        (0u64..1_000_000).prop_map(|n| n.to_string()),
        json_payload(),
    ]
}

pub fn max_size_clause() -> impl Strategy<Value = String> {
    (1u64..1_000_000).prop_map(|n| format!("MAX_SIZE {}", n))
}

pub fn max_attempts_clause() -> impl Strategy<Value = String> {
    (1u32..50).prop_map(|n| format!("MAX_ATTEMPTS {}", n))
}

pub fn ttl_clause() -> impl Strategy<Value = String> {
    let unit = prop_oneof![Just("ms"), Just("s"), Just("m"), Just("h"), Just("d"),];
    (1u64..1000, unit).prop_map(|(v, u)| format!("WITH TTL {} {}", v, u))
}

pub fn dlq_clause() -> impl Strategy<Value = String> {
    ident().prop_map(|n| format!("WITH DLQ {}", n))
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
                let mut s = String::from("CREATE QUEUE ");
                if if_ne {
                    s.push_str("IF NOT EXISTS ");
                }
                s.push_str(&name);
                if priority {
                    s.push_str(" PRIORITY");
                }
                if let Some(c) = max_size {
                    s.push(' ');
                    s.push_str(&c);
                }
                if let Some(c) = max_attempts {
                    s.push(' ');
                    s.push_str(&c);
                }
                if let Some(c) = ttl {
                    s.push(' ');
                    s.push_str(&c);
                }
                if let Some(c) = dlq {
                    s.push(' ');
                    s.push_str(&c);
                }
                s
            },
        )
}

pub fn queue_push_stmt() -> impl Strategy<Value = String> {
    (
        prop_oneof![Just("PUSH"), Just("LPUSH"), Just("RPUSH")],
        ident(),
        push_payload(),
        proptest::option::of(0i32..100),
    )
        .prop_map(|(verb, name, payload, prio)| {
            let mut s = format!("QUEUE {} {} {}", verb, name, payload);
            if verb != "LPUSH" {
                if let Some(p) = prio {
                    s.push_str(&format!(" PRIORITY {}", p));
                }
            }
            s
        })
}

pub fn queue_pop_stmt() -> impl Strategy<Value = String> {
    (
        prop_oneof![Just("POP"), Just("LPOP"), Just("RPOP")],
        ident(),
        proptest::option::of(1u32..100),
    )
        .prop_map(|(verb, name, count)| {
            let mut s = format!("QUEUE {} {}", verb, name);
            if verb == "POP" {
                if let Some(c) = count {
                    s.push_str(&format!(" COUNT {}", c));
                }
            }
            s
        })
}

pub fn priority_modifier_stmt() -> impl Strategy<Value = String> {
    prop_oneof![
        ident().prop_map(|n| format!("CREATE QUEUE {} PRIORITY", n)),
        (ident(), 1u64..10_000)
            .prop_map(|(n, k)| { format!("CREATE QUEUE {} MAX_SIZE {} PRIORITY", n, k) }),
        (ident(), 0i32..100).prop_map(|(n, p)| { format!("QUEUE PUSH {} 'x' PRIORITY {}", n, p) }),
        (ident(), 0i32..100).prop_map(|(n, p)| { format!("QUEUE RPUSH {} 'x' PRIORITY {}", n, p) }),
    ]
}

pub fn consumer_group_stmt() -> impl Strategy<Value = String> {
    prop_oneof![
        (ident(), ident()).prop_map(|(q, g)| format!("QUEUE GROUP CREATE {} {}", q, g)),
        (ident(), ident(), ident(), proptest::option::of(1u32..50)).prop_map(|(q, g, c, n)| {
            let mut s = format!("QUEUE READ {} GROUP {} CONSUMER {}", q, g, c);
            if let Some(cnt) = n {
                s.push_str(&format!(" COUNT {}", cnt));
            }
            s
        },),
        (ident(), ident()).prop_map(|(q, g)| format!("QUEUE PENDING {} GROUP {}", q, g)),
        (ident(), ident(), ident(), 0u64..600_000).prop_map(|(q, g, c, m)| {
            format!(
                "QUEUE CLAIM {} GROUP {} CONSUMER {} MIN_IDLE {}",
                q, g, c, m
            )
        }),
        (
            prop_oneof![Just("ACK"), Just("NACK")],
            ident(),
            ident(),
            "[a-z0-9-]{1,16}",
        )
            .prop_map(|(verb, q, g, mid)| {
                format!("QUEUE {} {} GROUP {} '{}'", verb, q, g, mid)
            }),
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
