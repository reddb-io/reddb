use super::*;
use crate::storage::engine::{GraphStore, GraphTableIndex, StoredNode};
use crate::storage::query::test_support::{add_node_or_panic, unified_query_graph};
use reddb_rql::ast::*;
use reddb_types::Value;
use std::collections::HashMap;
use std::sync::Arc;

fn default_executor() -> UnifiedExecutor {
    UnifiedExecutor::new(unified_query_graph(), Arc::new(GraphTableIndex::new()))
}

#[test]
fn test_graph_path_table_and_join_queries() {
    let executor = default_executor();

    let host_q = QueryExpr::graph()
        .node(NodePattern::new("h").of_label("host"))
        .return_field(FieldRef::node_id("h"))
        .build();
    let res = executor.execute(&host_q).unwrap();
    assert_eq!(res.records.len(), 2);
    assert!(res.stats.nodes_scanned > 0);

    let edge_q = QueryExpr::graph()
        .node(NodePattern::new("h").of_label("host"))
        .node(NodePattern::new("s").of_label("service"))
        .edge(EdgePattern::new("h", "s").of_label("has_service"))
        .return_field(FieldRef::node_id("h"))
        .return_field(FieldRef::node_id("s"))
        .build();
    assert_eq!(executor.execute(&edge_q).unwrap().records.len(), 2);

    let path_q = QueryExpr::path(
        NodeSelector::by_id("host:192.168.1.1"),
        NodeSelector::by_id("host:192.168.1.2"),
    )
    .via_label("connects_to")
    .max_length(5)
    .build();
    let p_res = executor.execute(&path_q).unwrap();
    assert_eq!(
        (p_res.records.len(), p_res.records[0].paths[0].nodes.len()),
        (1, 2)
    );

    assert!(executor
        .execute(&QueryExpr::table("hosts").build())
        .unwrap()
        .is_empty());

    let empty_graph = QueryExpr::Graph(GraphQuery {
        alias: None,
        pattern: GraphPattern {
            nodes: vec![],
            edges: vec![],
        },
        filter: None,
        return_: vec![],
        limit: None,
    });
    assert!(executor.execute(&empty_graph).unwrap().is_empty());

    let right = QueryExpr::graph()
        .node(NodePattern::new("s").of_label("service"))
        .return_field(FieldRef::node_id("s"))
        .build();
    let join = QueryExpr::Join(JoinQuery {
        left: Box::new(host_q),
        right: Box::new(right),
        join_type: JoinType::Inner,
        lateral: false,
        using_columns: Vec::new(),
        on: JoinCondition {
            left_field: FieldRef::node_prop("h", "id"),
            right_field: FieldRef::node_prop("s", "id"),
        },
        filter: None,
        group_by: Vec::new(),
        having: None,
        order_by: Vec::new(),
        limit: None,
        offset: None,
        limit_param: None,
        offset_param: None,
        return_items: Vec::new(),
        return_: Vec::new(),
    });
    assert!(executor.execute(&join).unwrap().is_empty());
}

#[test]
fn test_custom_node_property_and_path_bounds() {
    let graph = GraphStore::new();
    add_node_or_panic(&graph, "host:1", "host-1", "host");
    add_node_or_panic(&graph, "host:2", "host-2", "host");
    let props = HashMap::from([(
        "host:1".into(),
        HashMap::from([("os".into(), Value::text("linux"))]),
    )]);
    let exec = UnifiedExecutor::new_with_node_properties(
        Arc::new(graph),
        Arc::new(GraphTableIndex::new()),
        props,
    );
    let q = QueryExpr::graph()
        .node(NodePattern::new("h").of_label("host").with_property(
            "os",
            CompareOp::Eq,
            Value::text("linux"),
        ))
        .return_field(FieldRef::node_prop("h", "os"))
        .build();
    let res = exec.execute(&q).unwrap();
    assert_eq!(
        (res.records.len(), res.records[0].get("h.os")),
        (1, Some(&Value::text("linux")))
    );

    let g = GraphStore::new();
    for (id, name, lbl) in [
        ("a", "A", "host"),
        ("b", "B", "host"),
        ("c", "C", "host"),
        ("d", "D", "host"),
        ("svc:1", "Service 1", "service"),
    ] {
        let _ = g.add_node_with_label(id, name, lbl);
    }
    let exec_disconn = UnifiedExecutor::new(Arc::new(g), Arc::new(GraphTableIndex::new()));
    assert!(exec_disconn
        .execute(
            &QueryExpr::path(NodeSelector::by_id("a"), NodeSelector::by_id("b"))
                .max_length(5)
                .build()
        )
        .unwrap()
        .is_empty());
    assert!(exec_disconn
        .execute(
            &QueryExpr::path(
                NodeSelector::by_label("host"),
                NodeSelector::by_label("service")
            )
            .max_length(1)
            .build()
        )
        .unwrap()
        .is_empty());

    let chain = GraphStore::new();
    for (id, name) in [("a", "A"), ("b", "B"), ("c", "C"), ("d", "D")] {
        let _ = chain.add_node_with_label(id, name, "host");
    }
    for (u, v) in [("a", "b"), ("b", "c"), ("c", "d")] {
        let _ = chain.add_edge_with_label(u, v, "connects_to", 1.0);
    }
    let exec_chain = UnifiedExecutor::new(Arc::new(chain), Arc::new(GraphTableIndex::new()));
    assert!(exec_chain
        .execute(
            &QueryExpr::path(NodeSelector::by_id("a"), NodeSelector::by_id("d"))
                .max_length(2)
                .build()
        )
        .unwrap()
        .is_empty());
    let ok = exec_chain
        .execute(
            &QueryExpr::path(NodeSelector::by_id("a"), NodeSelector::by_id("d"))
                .max_length(3)
                .build(),
        )
        .unwrap();
    assert_eq!((ok.len(), ok.records[0].paths[0].len()), (1, 3));
}

#[test]
fn test_result_record_node_edge_path_and_error_types() {
    let empty = UnifiedResult::empty();
    assert!(empty.is_empty() && empty.len() == 0 && empty.columns.is_empty());

    let mut result = UnifiedResult::with_columns(vec!["ip".into(), "port".into()]);
    let mut rec = UnifiedRecord::new();
    rec.set("ip", Value::text("192.168.1.1"));
    rec.set("port", Value::Integer(22));
    assert_eq!(rec.get("missing"), None);
    let node = MatchedNode {
        id: "n1".into(),
        label: "Node 1".into(),
        node_label: "host".into(),
        properties: HashMap::new(),
    };
    rec.set_node("h", node);
    assert_eq!(rec.get_node("h").unwrap().id, "n1");
    assert!(rec.get_node("missing").is_none());
    let edge = MatchedEdge::from_tuple("node:1", "has_service", "node:2", 0.5);
    assert_eq!(
        (
            edge.from.as_str(),
            edge.to.as_str(),
            edge.edge_label.as_str()
        ),
        ("node:1", "node:2", "has_service")
    );
    assert!((edge.weight - 0.5).abs() < f32::EPSILON);
    rec.set_edge("e", edge);
    assert!(rec.edges.contains_key("e"));
    result.push(rec);
    assert_eq!(
        (result.len(), result.records[0].get("ip")),
        (1, Some(&Value::text("192.168.1.1")))
    );

    let stored = StoredNode {
        id: "host:1".into(),
        label: "192.168.1.1".into(),
        node_type: "host".into(),
        label_id: crate::storage::engine::graph_store::LabelId::new(1),
        flags: 0,
        out_edge_count: 0,
        in_edge_count: 0,
        page_id: 0,
        slot: 0,
        table_ref: None,
        vector_ref: None,
    };
    let m = MatchedNode::from_stored(&stored);
    assert_eq!(
        (m.id.as_str(), m.label.as_str(), m.node_label.as_str()),
        ("host:1", "192.168.1.1", "host")
    );

    let p = GraphPath::start("a");
    assert!(p.is_empty() && p.nodes.len() == 1);
    let p = p
        .extend(MatchedEdge::from_tuple("a", "connects_to", "b", 1.5), "b")
        .extend(MatchedEdge::from_tuple("b", "connects_to", "c", 2.0), "c");
    assert_eq!(
        (p.len(), p.nodes.len(), p.nodes.as_slice()),
        (
            2,
            3,
            &["a".to_string(), "b".to_string(), "c".to_string()][..]
        )
    );
    assert!((p.total_weight - 3.5).abs() < f32::EPSILON);

    assert_eq!(
        format!("{}", ExecutionError::new("Test error")),
        "Execution error: Test error"
    );
}
