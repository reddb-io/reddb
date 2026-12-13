//! Parser hardening test suite for the Graph DSL (issue #99).

mod support {
    pub mod parser_hardening;
}

use proptest::prelude::*;
use reddb_rql::ast::{EdgeDirection, GraphCommand, GraphCommandOrderBy, NodeSelector, QueryExpr};
use reddb_rql::parser;
use support::parser_hardening::{
    self as harness, assert_corpus_no_panic, assert_oversized_err, assert_rql_roundtrips,
    corpus::graph_dsl_adversarial_inputs, graph_dsl_grammar, one_of_static, parse_query, RqlParser,
};

#[test]
fn graph_dsl_parser_does_not_panic_on_adversarial_corpus() {
    assert_corpus_no_panic::<RqlParser>("graph DSL", graph_dsl_adversarial_inputs());
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 256, max_shrink_iters: 64, ..ProptestConfig::default() })]

    #[test]
    fn proptest_match_simple_roundtrips(s in graph_dsl_grammar::match_simple_stmt()) {
        assert_rql_roundtrips(&s, "match simple")?;
    }

    #[test]
    fn proptest_match_pattern_path_roundtrips(s in graph_dsl_grammar::match_pattern_path_stmt()) {
        assert_rql_roundtrips(&s, "match pattern path")?;
    }

    #[test]
    fn proptest_match_with_where_roundtrips(s in graph_dsl_grammar::match_with_where_stmt()) {
        assert_rql_roundtrips(&s, "match with where")?;
    }

    #[test]
    fn proptest_path_query_roundtrips(s in graph_dsl_grammar::path_query_stmt()) {
        assert_rql_roundtrips(&s, "path query")?;
    }

    #[test]
    fn proptest_graph_traversal_roundtrips(s in graph_dsl_grammar::graph_traversal_stmt()) {
        assert_rql_roundtrips(&s, "graph traversal")?;
    }

    #[test]
    fn proptest_graph_arbitrary_suffix_no_panic(
        prefix in one_of_static(&["MATCH ", "PATH ", "GRAPH "]),
        suffix in ".{0,512}",
    ) {
        harness::roundtrip_property::<RqlParser>(&format!("{prefix}{suffix}"));
    }

    #[test]
    fn proptest_create_node_attempt_no_panic(s in graph_dsl_grammar::create_node_attempt_stmt()) {
        harness::roundtrip_property::<RqlParser>(&s);
    }

    #[test]
    fn proptest_create_edge_attempt_no_panic(s in graph_dsl_grammar::create_edge_attempt_stmt()) {
        harness::roundtrip_property::<RqlParser>(&s);
    }

    #[test]
    fn proptest_graph_input_size_limit_enforced(len in 200usize..2000) {
        assert_oversized_err(&format!("MATCH (a) RETURN {}", "x".repeat(len)), "oversized graph input")?;
    }
}

fn parse_graph(input: &str) -> reddb_rql::ast::GraphQuery {
    match parse_query(input) {
        QueryExpr::Graph(g) => g,
        other => panic!("expected Graph, got {other:?}"),
    }
}

fn parse_graph_cmd(input: &str) -> GraphCommand {
    match parse_query(input) {
        QueryExpr::GraphCommand(cmd) => cmd,
        other => panic!("expected GraphCommand, got {other:?}"),
    }
}

#[test]
fn match_single_hop_outgoing_parses() {
    let g = parse_graph("MATCH (a:person)-[r:KNOWS]->(b:person) RETURN a, b");
    assert_eq!(
        (
            g.pattern.nodes.len(),
            g.pattern.edges.len(),
            g.return_.len()
        ),
        (2, 1, 2)
    );
    assert_eq!(g.pattern.nodes[0].alias, "a");
    assert_eq!(g.pattern.nodes[0].node_label.as_deref(), Some("person"));
    assert_eq!(g.pattern.edges[0].direction, EdgeDirection::Outgoing);
    assert_eq!(g.pattern.edges[0].edge_label.as_deref(), Some("knows"));
}

#[test]
fn match_incoming_edge_parses() {
    let g = parse_graph("MATCH (a)<-[r:FOLLOWS]-(b:person) RETURN b");
    assert_eq!(g.pattern.edges.len(), 1);
    assert_eq!(g.pattern.edges[0].direction, EdgeDirection::Incoming);
}

#[test]
fn match_multi_hop_pattern_path_parses() {
    let g = parse_graph(
        "MATCH (a:person)-[:WORKS_AT]->(c:company)-[:LOCATED_IN]->(city) RETURN a, c, city",
    );
    assert_eq!(
        (
            g.pattern.nodes.len(),
            g.pattern.edges.len(),
            g.return_.len()
        ),
        (3, 2, 3)
    );
}

#[test]
fn match_with_where_clause_parses() {
    let g = parse_graph(
        "MATCH (a:person)-[r:COLLABORATES]->(b:person) WHERE a.department = 'engineering' RETURN a, b",
    );
    assert!(g.filter.is_some(), "WHERE filter must be present");
    assert_eq!(
        g.pattern.edges[0].edge_label.as_deref(),
        Some("collaborates")
    );
}

#[test]
fn match_with_property_filter_parses() {
    let g = parse_graph("MATCH (a:person {name: 'alice'}) RETURN a");
    assert_eq!(g.pattern.nodes[0].properties.len(), 1);
    assert_eq!(g.pattern.nodes[0].properties[0].name, "name");
}

#[test]
fn match_with_variable_length_edge_parses() {
    let g = parse_graph("MATCH (a:person)-[r*1..3]->(b:person) RETURN a, b");
    assert_eq!(
        (g.pattern.edges[0].min_hops, g.pattern.edges[0].max_hops),
        (1, 3)
    );
}

#[test]
fn graph_neighborhood_command_parses() {
    match parse_graph_cmd("GRAPH NEIGHBORHOOD 'alice' DEPTH 2 DIRECTION outgoing") {
        GraphCommand::Neighborhood {
            source,
            depth,
            direction,
            edge_labels,
        } => {
            assert_eq!(
                (source.as_str(), depth, direction.as_str(), edge_labels),
                ("alice", 2, "outgoing", None)
            );
        }
        other => panic!("expected Neighborhood, got {other:?}"),
    }
}

#[test]
fn graph_neighborhood_edges_in_filter_parses() {
    match parse_graph_cmd("GRAPH NEIGHBORHOOD 'alice' EDGES IN ('EATS', 'KILLS') DEPTH 2") {
        GraphCommand::Neighborhood {
            source,
            depth,
            edge_labels,
            ..
        } => {
            assert_eq!((source.as_str(), depth), ("alice", 2));
            assert_eq!(
                edge_labels,
                Some(vec!["EATS".to_string(), "KILLS".to_string()])
            );
        }
        other => panic!("expected Neighborhood, got {other:?}"),
    }
}

#[test]
fn graph_shortest_path_command_parses() {
    match parse_graph_cmd("GRAPH SHORTEST_PATH 'alice' TO 'bob' ALGORITHM dijkstra") {
        GraphCommand::ShortestPath {
            source,
            target,
            algorithm,
            ..
        } => {
            assert_eq!(
                (source.as_str(), target.as_str(), algorithm.as_str()),
                ("alice", "bob", "dijkstra")
            );
        }
        other => panic!("expected ShortestPath, got {other:?}"),
    }
}

#[test]
fn graph_traverse_command_parses() {
    match parse_graph_cmd("GRAPH TRAVERSE 'alice' STRATEGY bfs DEPTH 3") {
        GraphCommand::Traverse {
            source,
            strategy,
            depth,
            edge_labels,
            ..
        } => {
            assert_eq!(
                (source.as_str(), strategy.as_str(), depth, edge_labels),
                ("alice", "bfs", 3, None)
            );
        }
        other => panic!("expected Traverse, got {other:?}"),
    }
}

#[test]
fn graph_traverse_edges_in_filter_parses() {
    match parse_graph_cmd("GRAPH TRAVERSE FROM 'alice' STRATEGY bfs EDGES IN ('EATS') MAX_DEPTH 3")
    {
        GraphCommand::Traverse {
            source,
            strategy,
            depth,
            edge_labels,
            ..
        } => {
            assert_eq!(
                (source.as_str(), strategy.as_str(), depth),
                ("alice", "bfs", 3)
            );
            assert_eq!(edge_labels, Some(vec!["EATS".to_string()]));
        }
        other => panic!("expected Traverse, got {other:?}"),
    }
}

#[test]
fn graph_traverse_from_strategy_max_depth_form_parses() {
    match parse_graph_cmd("GRAPH TRAVERSE FROM 'alice' STRATEGY bfs DIRECTION outgoing MAX_DEPTH 3")
    {
        GraphCommand::Traverse {
            source,
            strategy,
            depth,
            direction,
            ..
        } => {
            assert_eq!(
                (
                    source.as_str(),
                    strategy.as_str(),
                    depth,
                    direction.as_str()
                ),
                ("alice", "bfs", 3, "outgoing")
            );
        }
        other => panic!("expected Traverse, got {other:?}"),
    }
}

#[test]
fn graph_shortest_path_from_to_form_parses() {
    match parse_graph_cmd("GRAPH SHORTEST_PATH FROM 'a' TO 'b' ALGORITHM dijkstra") {
        GraphCommand::ShortestPath {
            source,
            target,
            algorithm,
            ..
        } => {
            assert_eq!(
                (source.as_str(), target.as_str(), algorithm.as_str()),
                ("a", "b", "dijkstra")
            );
        }
        other => panic!("expected ShortestPath, got {other:?}"),
    }
}

#[test]
fn graph_shortest_path_limit_parses() {
    match parse_graph_cmd("GRAPH SHORTEST_PATH FROM 'a' TO 'b' LIMIT 0") {
        GraphCommand::ShortestPath {
            source,
            target,
            limit,
            ..
        } => {
            assert_eq!(
                (source.as_str(), target.as_str(), limit),
                ("a", "b", Some(0))
            );
        }
        other => panic!("expected ShortestPath, got {other:?}"),
    }
}

#[test]
fn graph_components_limit_parses() {
    match parse_graph_cmd("GRAPH COMPONENTS MODE weak LIMIT 2") {
        GraphCommand::Components {
            mode,
            limit,
            order_by,
        } => {
            assert_eq!((mode.as_str(), limit), ("weak", Some(2)));
            assert!(order_by.is_none());
        }
        other => panic!("expected Components, got {other:?}"),
    }
}

#[test]
fn graph_community_order_by_size_limit_parses() {
    match parse_graph_cmd("GRAPH COMMUNITY ALGORITHM louvain ORDER BY size DESC LIMIT 5") {
        GraphCommand::Community {
            algorithm,
            max_iterations,
            limit,
            order_by: Some(GraphCommandOrderBy { metric, ascending }),
            return_assignments,
        } => {
            assert_eq!(
                (
                    algorithm.as_str(),
                    max_iterations,
                    metric.as_str(),
                    ascending,
                    limit,
                    return_assignments
                ),
                ("louvain", 100, "size", false, Some(5), false)
            );
        }
        other => panic!("expected Community with ORDER BY size DESC LIMIT 5, got {other:?}"),
    }
}

#[test]
fn graph_community_return_assignments_parses() {
    match parse_graph_cmd("GRAPH COMMUNITY ALGORITHM louvain RETURN ASSIGNMENTS") {
        GraphCommand::Community {
            algorithm,
            return_assignments,
            ..
        } => {
            assert_eq!(algorithm, "louvain");
            assert!(return_assignments, "RETURN ASSIGNMENTS sets the flag");
        }
        other => panic!("expected Community with RETURN ASSIGNMENTS, got {other:?}"),
    }
}

#[test]
fn graph_community_return_requires_assignments_keyword() {
    assert!(
        parser::parse("GRAPH COMMUNITY ALGORITHM louvain RETURN MEMBERS").is_err(),
        "RETURN <other> must not parse"
    );
}

#[test]
fn graph_components_order_by_component_size_asc_limit_parses() {
    match parse_graph_cmd("GRAPH COMPONENTS MODE weak ORDER BY component_size ASC LIMIT 2") {
        GraphCommand::Components {
            mode,
            limit,
            order_by: Some(GraphCommandOrderBy { metric, ascending }),
        } => {
            assert_eq!(
                (mode.as_str(), metric.as_str(), ascending, limit),
                ("weak", "component_size", true, Some(2))
            );
        }
        other => {
            panic!("expected Components with ORDER BY component_size ASC LIMIT 2, got {other:?}")
        }
    }
}

#[test]
fn path_query_with_via_parses() {
    match parse_query("PATH FROM host('a') TO host('b') VIA [:KNOWS, :FOLLOWS]") {
        QueryExpr::Path(p) => {
            assert!(matches!(p.from, NodeSelector::ById(ref id) if id == "a"));
            assert!(matches!(p.to, NodeSelector::ById(ref id) if id == "b"));
            assert_eq!(p.via.len(), 2);
        }
        other => panic!("expected Path, got {other:?}"),
    }
}
