use crate::application::graph_payload::{
    graph_centrality_algorithm_to_str, graph_community_algorithm_to_str,
    graph_components_mode_to_str, graph_direction_to_str, graph_path_algorithm_to_str,
    graph_traversal_strategy_to_str,
};
use crate::json::{Map, Value as JsonValue};
use crate::runtime::{
    RuntimeGraphCentralityResult, RuntimeGraphClusteringResult, RuntimeGraphCommunityResult,
    RuntimeGraphComponentsResult, RuntimeGraphCyclesResult, RuntimeGraphEdge,
    RuntimeGraphHitsResult, RuntimeGraphNeighborhoodResult, RuntimeGraphNode, RuntimeGraphPath,
    RuntimeGraphPathResult, RuntimeGraphPropertiesResult, RuntimeGraphTopologicalSortResult,
    RuntimeGraphTraversalResult, RuntimeGraphVisit,
};

pub(crate) fn graph_neighborhood_json(result: &RuntimeGraphNeighborhoodResult) -> JsonValue {
    crate::json!({
        "source": result.source.clone(),
        "direction": graph_direction_to_str(result.direction).to_string(),
        "max_depth": result.max_depth as f64,
        "nodes": JsonValue::Array(result.nodes.iter().map(graph_visit_json).collect()),
        "edges": JsonValue::Array(result.edges.iter().map(graph_edge_json).collect()),
    })
}

pub(crate) fn graph_traversal_json(result: &RuntimeGraphTraversalResult) -> JsonValue {
    crate::json!({
        "source": result.source.clone(),
        "direction": graph_direction_to_str(result.direction).to_string(),
        "strategy": graph_traversal_strategy_to_str(result.strategy).to_string(),
        "max_depth": result.max_depth as f64,
        "visits": JsonValue::Array(result.visits.iter().map(graph_visit_json).collect()),
        "edges": JsonValue::Array(result.edges.iter().map(graph_edge_json).collect()),
    })
}

pub(crate) fn graph_path_result_json(
    result: &RuntimeGraphPathResult,
    bidirectional: bool,
) -> JsonValue {
    let mut object = crate::json_map!({
        "source": result.source.clone(),
        "target": result.target.clone(),
        "direction": graph_direction_to_str(result.direction).to_string(),
    });
    let algorithm = if bidirectional {
        "bidirectional_bfs"
    } else {
        graph_path_algorithm_to_str(result.algorithm)
    };
    object.insert(
        "algorithm".to_string(),
        JsonValue::String(algorithm.to_string()),
    );
    object.insert(
        "nodes_visited".to_string(),
        JsonValue::Number(result.nodes_visited as f64),
    );
    object.insert(
        "negative_cycle_detected".to_string(),
        result
            .negative_cycle_detected
            .map(JsonValue::Bool)
            .unwrap_or(JsonValue::Null),
    );
    object.insert(
        "path_found".to_string(),
        JsonValue::Bool(result.path.is_some()),
    );
    object.insert(
        "path".to_string(),
        match &result.path {
            Some(path) => graph_path_json(path),
            None => JsonValue::Null,
        },
    );
    JsonValue::Object(object)
}

pub(crate) fn graph_components_json(result: &RuntimeGraphComponentsResult) -> JsonValue {
    crate::json!({
        "mode": graph_components_mode_to_str(result.mode).to_string(),
        "count": result.count as f64,
        "components": JsonValue::Array(
            result
                .components
                .iter()
                .map(|component| {
                    let mut item = Map::new();
                    item.insert("id".to_string(), JsonValue::String(component.id.clone()));
                    item.insert("size".to_string(), JsonValue::Number(component.size as f64));
                    item.insert(
                        "nodes".to_string(),
                        JsonValue::Array(
                            component
                                .nodes
                                .iter()
                                .cloned()
                                .map(JsonValue::String)
                                .collect(),
                        ),
                    );
                    JsonValue::Object(item)
                })
                .collect(),
        ),
    })
}

pub(crate) fn graph_centrality_json(result: &RuntimeGraphCentralityResult) -> JsonValue {
    crate::json!({
        "algorithm": graph_centrality_algorithm_to_str(result.algorithm).to_string(),
        "normalized": result
            .normalized
            .map(JsonValue::Bool)
            .unwrap_or(JsonValue::Null),
        "iterations": result
            .iterations
            .map(|value| JsonValue::Number(value as f64))
            .unwrap_or(JsonValue::Null),
        "converged": result
            .converged
            .map(JsonValue::Bool)
            .unwrap_or(JsonValue::Null),
        "scores": JsonValue::Array(
            result
                .scores
                .iter()
                .map(|score| {
                    let mut item = Map::new();
                    item.insert("node".to_string(), graph_node_json(&score.node));
                    item.insert("score".to_string(), JsonValue::Number(score.score));
                    JsonValue::Object(item)
                })
                .collect(),
        ),
        "degree_scores": JsonValue::Array(
            result
                .degree_scores
                .iter()
                .map(|score| {
                    let mut item = Map::new();
                    item.insert("node".to_string(), graph_node_json(&score.node));
                    item.insert(
                        "in_degree".to_string(),
                        JsonValue::Number(score.in_degree as f64),
                    );
                    item.insert(
                        "out_degree".to_string(),
                        JsonValue::Number(score.out_degree as f64),
                    );
                    item.insert(
                        "total_degree".to_string(),
                        JsonValue::Number(score.total_degree as f64),
                    );
                    JsonValue::Object(item)
                })
                .collect(),
        ),
    })
}

pub(crate) fn graph_community_json(result: &RuntimeGraphCommunityResult) -> JsonValue {
    crate::json!({
        "algorithm": graph_community_algorithm_to_str(result.algorithm).to_string(),
        "count": result.count as f64,
        "iterations": result
            .iterations
            .map(|value| JsonValue::Number(value as f64))
            .unwrap_or(JsonValue::Null),
        "converged": result
            .converged
            .map(JsonValue::Bool)
            .unwrap_or(JsonValue::Null),
        "modularity": result
            .modularity
            .map(JsonValue::Number)
            .unwrap_or(JsonValue::Null),
        "passes": result
            .passes
            .map(|value| JsonValue::Number(value as f64))
            .unwrap_or(JsonValue::Null),
        "communities": JsonValue::Array(
            result
                .communities
                .iter()
                .map(|community| {
                    let mut item = Map::new();
                    item.insert("id".to_string(), JsonValue::String(community.id.clone()));
                    item.insert("size".to_string(), JsonValue::Number(community.size as f64));
                    item.insert(
                        "nodes".to_string(),
                        JsonValue::Array(
                            community
                                .nodes
                                .iter()
                                .cloned()
                                .map(JsonValue::String)
                                .collect(),
                        ),
                    );
                    JsonValue::Object(item)
                })
                .collect(),
        ),
    })
}

pub(crate) fn graph_clustering_json(result: &RuntimeGraphClusteringResult) -> JsonValue {
    crate::json!({
        "global": result.global,
        "local": JsonValue::Array(
            result
                .local
                .iter()
                .map(|score| {
                    let mut item = Map::new();
                    item.insert("node".to_string(), graph_node_json(&score.node));
                    item.insert("score".to_string(), JsonValue::Number(score.score));
                    JsonValue::Object(item)
                })
                .collect(),
        ),
        "triangle_count": result
            .triangle_count
            .map(|value| JsonValue::Number(value as f64))
            .unwrap_or(JsonValue::Null),
    })
}

pub(crate) fn graph_hits_json(result: &RuntimeGraphHitsResult) -> JsonValue {
    crate::json!({
        "iterations": result.iterations as f64,
        "converged": result.converged,
        "hubs": JsonValue::Array(
            result
                .hubs
                .iter()
                .map(|score| {
                    let mut item = Map::new();
                    item.insert("node".to_string(), graph_node_json(&score.node));
                    item.insert("score".to_string(), JsonValue::Number(score.score));
                    JsonValue::Object(item)
                })
                .collect(),
        ),
        "authorities": JsonValue::Array(
            result
                .authorities
                .iter()
                .map(|score| {
                    let mut item = Map::new();
                    item.insert("node".to_string(), graph_node_json(&score.node));
                    item.insert("score".to_string(), JsonValue::Number(score.score));
                    JsonValue::Object(item)
                })
                .collect(),
        ),
    })
}

pub(crate) fn graph_cycles_json(result: &RuntimeGraphCyclesResult) -> JsonValue {
    crate::json!({
        "limit_reached": result.limit_reached,
        "cycles": JsonValue::Array(result.cycles.iter().map(graph_path_json).collect()),
    })
}

pub(crate) fn graph_topological_sort_json(result: &RuntimeGraphTopologicalSortResult) -> JsonValue {
    crate::json!({
        "acyclic": result.acyclic,
        "ordered_nodes": JsonValue::Array(result.ordered_nodes.iter().map(graph_node_json).collect()),
    })
}

pub(crate) fn graph_properties_json(result: &RuntimeGraphPropertiesResult) -> JsonValue {
    crate::json!({
        "node_count": result.node_count as f64,
        "edge_count": result.edge_count as f64,
        "self_loop_count": result.self_loop_count as f64,
        "negative_edge_count": result.negative_edge_count as f64,
        "connected_component_count": result.connected_component_count as f64,
        "weak_component_count": result.weak_component_count as f64,
        "strong_component_count": result.strong_component_count as f64,
        "is_empty": result.is_empty,
        "is_connected": result.is_connected,
        "is_weakly_connected": result.is_weakly_connected,
        "is_strongly_connected": result.is_strongly_connected,
        "is_complete": result.is_complete,
        "is_complete_directed": result.is_complete_directed,
        "is_cyclic": result.is_cyclic,
        "is_circular": result.is_circular,
        "is_acyclic": result.is_acyclic,
        "is_tree": result.is_tree,
        "density": result.density,
        "density_directed": result.density_directed,
    })
}

fn graph_visit_json(visit: &RuntimeGraphVisit) -> JsonValue {
    crate::json!({ "depth": visit.depth as f64, "node": graph_node_json(&visit.node) })
}

fn graph_node_json(node: &RuntimeGraphNode) -> JsonValue {
    crate::json!({
        "id": node.id.clone(),
        "label": node.label.clone(),
        "node_type": node.node_type.clone(),
        "out_edge_count": node.out_edge_count as f64,
        "in_edge_count": node.in_edge_count as f64,
    })
}

fn graph_edge_json(edge: &RuntimeGraphEdge) -> JsonValue {
    crate::json!({
        "source": edge.source.clone(),
        "target": edge.target.clone(),
        "edge_type": edge.edge_type.clone(),
        "weight": edge.weight as f64,
    })
}

fn graph_path_json(path: &RuntimeGraphPath) -> JsonValue {
    crate::json!({
        "hop_count": path.hop_count as f64,
        "total_weight": path.total_weight,
        "nodes": JsonValue::Array(path.nodes.iter().map(graph_node_json).collect()),
        "edges": JsonValue::Array(path.edges.iter().map(graph_edge_json).collect()),
    })
}
