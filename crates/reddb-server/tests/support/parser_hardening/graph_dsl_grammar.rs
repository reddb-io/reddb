use proptest::prelude::*;

pub fn ident() -> impl Strategy<Value = String> {
    "id_[a-z0-9_]{0,12}".prop_map(|s| s)
}

pub fn node_label() -> impl Strategy<Value = String> {
    prop_oneof![
        Just("person".to_string()),
        Just("host".to_string()),
        Just("service".to_string()),
        Just("user".to_string()),
        Just("domain".to_string()),
        ident(),
    ]
}

pub fn edge_label() -> impl Strategy<Value = String> {
    prop_oneof![
        Just("HAS_SERVICE".to_string()),
        Just("CONNECTS_TO".to_string()),
        Just("RELATED_TO".to_string()),
        Just("HAS_USER".to_string()),
        Just("REPORTS_TO".to_string()),
        ident(),
    ]
}

pub fn str_lit() -> impl Strategy<Value = String> {
    "[a-zA-Z0-9 ]{0,12}".prop_map(|s| format!("'{}'", s))
}

pub fn int_lit() -> impl Strategy<Value = String> {
    (0u64..1000u64).prop_map(|n| n.to_string())
}

pub fn prop_value() -> impl Strategy<Value = String> {
    prop_oneof![
        int_lit(),
        str_lit(),
        Just("TRUE".to_string()),
        Just("FALSE".to_string()),
    ]
}

pub fn prop_pair() -> impl Strategy<Value = String> {
    (ident(), prop_value()).prop_map(|(k, v)| format!("{}: {}", k, v))
}

pub fn brace_props() -> impl Strategy<Value = String> {
    (1usize..=3usize, proptest::collection::vec(prop_value(), 3)).prop_map(|(n, vals)| {
        let pairs: Vec<String> = (0..n).map(|i| format!("prop_{}: {}", i, vals[i])).collect();
        format!("{{{}}}", pairs.join(", "))
    })
}

pub fn node_pattern() -> impl Strategy<Value = String> {
    (
        ident(),
        proptest::option::of(node_label()),
        proptest::option::of(brace_props()),
    )
        .prop_map(|(alias, label, props)| {
            let mut s = format!("({}", alias);
            if let Some(l) = label {
                s.push(':');
                s.push_str(&l);
            }
            if let Some(p) = props {
                s.push(' ');
                s.push_str(&p);
            }
            s.push(')');
            s
        })
}

pub fn edge_body() -> impl Strategy<Value = String> {
    (
        proptest::option::of(ident()),
        proptest::option::of(edge_label()),
        proptest::option::of(0u32..5),
        proptest::option::of(0u32..5),
    )
        .prop_map(|(alias, label, min_hops, max_hops)| {
            let mut s = String::from("[");
            if let Some(a) = alias {
                s.push_str(&a);
            }
            if let Some(l) = label {
                s.push(':');
                s.push_str(&l);
            }
            match (min_hops, max_hops) {
                (Some(mn), Some(mx)) => {
                    let lo = mn.min(mx);
                    let hi = mn.max(mx);
                    s.push_str(&format!("*{}..{}", lo, hi));
                }
                (Some(mn), None) => s.push_str(&format!("*{}", mn)),
                (None, Some(_)) => s.push('*'),
                (None, None) => {}
            }
            s.push(']');
            s
        })
}

pub fn edge_with_direction() -> impl Strategy<Value = String> {
    (edge_body(), 0u8..3u8).prop_map(|(body, dir)| match dir {
        0 => format!("-{}->", body),
        1 => format!("<-{}-", body),
        _ => format!("-{}-", body),
    })
}

pub fn match_simple_stmt() -> impl Strategy<Value = String> {
    (node_pattern(), edge_with_direction(), node_pattern()).prop_map(|(a, e, b)| {
        let alias = first_alias(&a);
        format!("MATCH {}{}{} RETURN {}", a, e, b, alias)
    })
}

pub fn match_pattern_path_stmt() -> impl Strategy<Value = String> {
    (
        node_pattern(),
        proptest::collection::vec((edge_with_direction(), node_pattern()), 1..=3),
    )
        .prop_map(|(head, tail)| {
            let alias = first_alias(&head);
            let mut s = format!("MATCH {}", head);
            for (e, n) in tail {
                s.push_str(&e);
                s.push_str(&n);
            }
            s.push_str(" RETURN ");
            s.push_str(&alias);
            s
        })
}

pub fn match_with_where_stmt() -> impl Strategy<Value = String> {
    (
        node_pattern(),
        edge_with_direction(),
        node_pattern(),
        ident(),
        prop_value(),
    )
        .prop_map(|(a, e, b, prop, val)| {
            let alias = first_alias(&a);
            format!(
                "MATCH {}{}{} WHERE {}.{} = {} RETURN {}",
                a, e, b, alias, prop, val, alias
            )
        })
}

pub fn path_query_stmt() -> impl Strategy<Value = String> {
    (
        str_lit(),
        str_lit(),
        proptest::option::of(proptest::collection::vec(edge_label(), 1..=2)),
        proptest::option::of(1u32..50),
    )
        .prop_map(|(from, to, via, limit)| {
            let mut s = format!("PATH FROM host({}) TO host({})", from, to);
            if let Some(types) = via {
                let inner: Vec<String> = types.iter().map(|t| format!(":{}", t)).collect();
                s.push_str(&format!(" VIA [{}]", inner.join(", ")));
            }
            if let Some(lim) = limit {
                s.push_str(&format!(" LIMIT {}", lim));
            }
            s
        })
}

pub fn graph_traversal_stmt() -> impl Strategy<Value = String> {
    prop_oneof![
        (
            str_lit(),
            proptest::option::of(1u32..10),
            proptest::option::of(0u8..3u8)
        )
            .prop_map(|(src, depth, dir)| {
                let mut s = format!("GRAPH NEIGHBORHOOD {}", src);
                if let Some(d) = depth {
                    s.push_str(&format!(" DEPTH {}", d));
                }
                if let Some(d) = dir {
                    let dir_str = match d {
                        0 => "outgoing",
                        1 => "incoming",
                        _ => "both",
                    };
                    s.push_str(&format!(" DIRECTION {}", dir_str));
                }
                s
            },),
        (
            str_lit(),
            proptest::option::of(any::<bool>()),
            proptest::option::of(1u32..10),
            proptest::option::of(0u8..3u8),
        )
            .prop_map(|(src, strat, depth, dir)| {
                let mut s = format!("GRAPH TRAVERSE {}", src);
                if let Some(b) = strat {
                    s.push_str(&format!(" STRATEGY {}", if b { "bfs" } else { "dfs" }));
                }
                if let Some(d) = depth {
                    s.push_str(&format!(" DEPTH {}", d));
                }
                if let Some(d) = dir {
                    let dir_str = match d {
                        0 => "outgoing",
                        1 => "incoming",
                        _ => "both",
                    };
                    s.push_str(&format!(" DIRECTION {}", dir_str));
                }
                s
            }),
        (str_lit(), str_lit(), proptest::option::of(0u8..2u8)).prop_map(|(src, tgt, algo)| {
            let mut s = format!("GRAPH SHORTEST_PATH {} TO {}", src, tgt);
            if let Some(a) = algo {
                let algo_str = match a {
                    0 => "bfs",
                    _ => "dijkstra",
                };
                s.push_str(&format!(" ALGORITHM {}", algo_str));
            }
            s
        }),
        proptest::option::of(0u8..3u8).prop_map(|algo| {
            let mut s = String::from("GRAPH CENTRALITY");
            if let Some(a) = algo {
                let algo_str = match a {
                    0 => "degree",
                    1 => "pagerank",
                    _ => "closeness",
                };
                s.push_str(&format!(" ALGORITHM {}", algo_str));
            }
            s
        }),
    ]
}

pub fn create_node_attempt_stmt() -> impl Strategy<Value = String> {
    (ident(), node_label(), proptest::option::of(brace_props())).prop_map(
        |(alias, label, props)| {
            let body = props.unwrap_or_default();
            format!("CREATE NODE ({}: {} {})", alias, label, body)
        },
    )
}

pub fn create_edge_attempt_stmt() -> impl Strategy<Value = String> {
    (ident(), ident(), edge_label())
        .prop_map(|(from, to, label)| format!("CREATE EDGE ({})-[:{}]->({})", from, to, label))
}

pub fn any_valid_graph_stmt() -> impl Strategy<Value = String> {
    prop_oneof![
        match_simple_stmt(),
        match_pattern_path_stmt(),
        match_with_where_stmt(),
        path_query_stmt(),
        graph_traversal_stmt(),
    ]
}

fn first_alias(node: &str) -> String {
    debug_assert!(node.starts_with('('));
    let body = &node[1..];
    let end = body.find([':', ' ', ')']).unwrap_or(body.len());
    body[..end].to_string()
}
