//! Proptest strategies for valid Graph DSL statements (issue #99).

use std::fmt::Write as _;

use proptest::prelude::*;

pub use super::ident;
use super::{one_of_static, one_of_str, push_opt};

pub fn node_label() -> impl Strategy<Value = String> {
    prop_oneof![
        one_of_str(&["person", "host", "service", "user", "domain"]),
        ident(),
    ]
}

pub fn edge_label() -> impl Strategy<Value = String> {
    prop_oneof![
        one_of_str(&[
            "HAS_SERVICE",
            "CONNECTS_TO",
            "RELATED_TO",
            "HAS_USER",
            "REPORTS_TO",
        ]),
        ident(),
    ]
}

pub fn str_lit() -> impl Strategy<Value = String> {
    "[a-zA-Z0-9 ]{0,12}".prop_map(|s| format!("'{s}'"))
}

pub fn int_lit() -> impl Strategy<Value = String> {
    (0u64..1000u64).prop_map(|n| n.to_string())
}

pub fn prop_value() -> impl Strategy<Value = String> {
    prop_oneof![int_lit(), str_lit(), one_of_str(&["TRUE", "FALSE"])]
}

pub fn prop_pair() -> impl Strategy<Value = String> {
    (ident(), prop_value()).prop_map(|(k, v)| format!("{k}: {v}"))
}

pub fn brace_props() -> impl Strategy<Value = String> {
    (1usize..=3usize, proptest::collection::vec(prop_value(), 3)).prop_map(|(n, vals)| {
        let pairs: Vec<String> = (0..n).map(|i| format!("prop_{i}: {}", vals[i])).collect();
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
            let mut s = format!("({alias}");
            if let Some(l) = label {
                let _ = write!(s, ":{l}");
            }
            if let Some(p) = props {
                let _ = write!(s, " {p}");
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
                let _ = write!(s, ":{l}");
            }
            match (min_hops, max_hops) {
                (Some(mn), Some(mx)) => {
                    let _ = write!(s, "*{}..{}", mn.min(mx), mn.max(mx));
                }
                (Some(mn), None) => {
                    let _ = write!(s, "*{mn}");
                }
                (None, Some(_)) => s.push('*'),
                (None, None) => {}
            }
            s.push(']');
            s
        })
}

pub fn edge_with_direction() -> impl Strategy<Value = String> {
    (edge_body(), 0u8..3u8).prop_map(|(body, dir)| match dir {
        0 => format!("-{body}->"),
        1 => format!("<-{body}-"),
        _ => format!("-{body}-"),
    })
}

pub fn match_simple_stmt() -> impl Strategy<Value = String> {
    (node_pattern(), edge_with_direction(), node_pattern())
        .prop_map(|(a, e, b)| format!("MATCH {a}{e}{b} RETURN {}", first_alias(&a)))
}

pub fn match_pattern_path_stmt() -> impl Strategy<Value = String> {
    (
        node_pattern(),
        proptest::collection::vec((edge_with_direction(), node_pattern()), 1..=3),
    )
        .prop_map(|(head, tail)| {
            let alias = first_alias(&head);
            let mut s = format!("MATCH {head}");
            for (e, n) in tail {
                s.push_str(&e);
                s.push_str(&n);
            }
            let _ = write!(s, " RETURN {alias}");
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
            format!("MATCH {a}{e}{b} WHERE {alias}.{prop} = {val} RETURN {alias}")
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
            let mut s = format!("PATH FROM host({from}) TO host({to})");
            if let Some(types) = via {
                let inner: Vec<String> = types.iter().map(|t| format!(":{t}")).collect();
                let _ = write!(s, " VIA [{}]", inner.join(", "));
            }
            push_opt(&mut s, "LIMIT", limit);
            s
        })
}

pub fn graph_traversal_stmt() -> impl Strategy<Value = String> {
    let dir = proptest::option::of(one_of_static(&["outgoing", "incoming", "both"]));
    prop_oneof![
        (str_lit(), proptest::option::of(1u32..10), dir.clone()).prop_map(|(src, depth, d)| {
            let mut s = format!("GRAPH NEIGHBORHOOD {src}");
            push_opt(&mut s, "DEPTH", depth);
            push_opt(&mut s, "DIRECTION", d);
            s
        }),
        (
            str_lit(),
            proptest::option::of(one_of_static(&["bfs", "dfs"])),
            proptest::option::of(1u32..10),
            dir,
        )
            .prop_map(|(src, strat, depth, d)| {
                let mut s = format!("GRAPH TRAVERSE {src}");
                push_opt(&mut s, "STRATEGY", strat);
                push_opt(&mut s, "DEPTH", depth);
                push_opt(&mut s, "DIRECTION", d);
                s
            }),
        (
            str_lit(),
            str_lit(),
            proptest::option::of(one_of_static(&["bfs", "dijkstra"])),
        )
            .prop_map(|(src, tgt, algo)| {
                let mut s = format!("GRAPH SHORTEST_PATH {src} TO {tgt}");
                push_opt(&mut s, "ALGORITHM", algo);
                s
            }),
        proptest::option::of(one_of_static(&["degree", "pagerank", "closeness"])).prop_map(
            |algo| {
                let mut s = String::from("GRAPH CENTRALITY");
                push_opt(&mut s, "ALGORITHM", algo);
                s
            }
        ),
    ]
}

pub fn create_node_attempt_stmt() -> impl Strategy<Value = String> {
    (ident(), node_label(), proptest::option::of(brace_props())).prop_map(
        |(alias, label, props)| {
            format!(
                "CREATE NODE ({alias}: {label} {})",
                props.unwrap_or_default()
            )
        },
    )
}

pub fn create_edge_attempt_stmt() -> impl Strategy<Value = String> {
    (ident(), ident(), edge_label())
        .prop_map(|(from, to, label)| format!("CREATE EDGE ({from})-[:{label}]->({to})"))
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
    body[..body.find([':', ' ', ')']).unwrap_or(body.len())].to_string()
}
