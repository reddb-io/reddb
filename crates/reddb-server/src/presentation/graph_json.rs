use super::{json_array, json_obj};
use crate::application::graph_payload::{
    graph_centrality_algorithm_to_str, graph_community_algorithm_to_str,
    graph_components_mode_to_str, graph_direction_to_str, graph_path_algorithm_to_str,
    graph_traversal_strategy_to_str,
};
use crate::json::Value as JsonValue;
use crate::runtime::{
    RuntimeGraphCentralityResult, RuntimeGraphCentralityScore, RuntimeGraphClusteringResult,
    RuntimeGraphCommunityResult, RuntimeGraphComponentsResult, RuntimeGraphCyclesResult,
    RuntimeGraphEdge, RuntimeGraphHitsResult, RuntimeGraphNeighborhoodResult, RuntimeGraphNode,
    RuntimeGraphPath, RuntimeGraphPathResult, RuntimeGraphPropertiesResult,
    RuntimeGraphTopologicalSortResult, RuntimeGraphTraversalResult, RuntimeGraphVisit,
};

pub(crate) fn graph_neighborhood_json(result: &RuntimeGraphNeighborhoodResult) -> JsonValue {
    json_obj! {
        "source": &result.source,
        "direction": graph_direction_to_str(result.direction),
        "max_depth": result.max_depth,
        "nodes": json_array(&result.nodes, graph_visit_json),
        "edges": json_array(&result.edges, graph_edge_json),
    }
}

pub(crate) fn graph_traversal_json(result: &RuntimeGraphTraversalResult) -> JsonValue {
    json_obj! {
        "source": &result.source,
        "direction": graph_direction_to_str(result.direction),
        "strategy": graph_traversal_strategy_to_str(result.strategy),
        "max_depth": result.max_depth,
        "visits": json_array(&result.visits, graph_visit_json),
        "edges": json_array(&result.edges, graph_edge_json),
    }
}

pub(crate) fn graph_path_result_json(
    result: &RuntimeGraphPathResult,
    bidirectional: bool,
) -> JsonValue {
    let algorithm = if bidirectional {
        "bidirectional_bfs"
    } else {
        graph_path_algorithm_to_str(result.algorithm)
    };
    json_obj! {
        "source": &result.source,
        "target": &result.target,
        "direction": graph_direction_to_str(result.direction),
        "algorithm": algorithm,
        "nodes_visited": result.nodes_visited,
        "negative_cycle_detected": result.negative_cycle_detected,
        "path_found": result.path.is_some(),
        "path": result.path.as_ref().map(graph_path_json),
    }
}

pub(crate) fn graph_components_json(result: &RuntimeGraphComponentsResult) -> JsonValue {
    json_obj! {
        "mode": graph_components_mode_to_str(result.mode),
        "count": result.count,
        "components": json_array(&result.components, |component| json_obj! {
            "id": &component.id,
            "size": component.size,
            "nodes": &component.nodes,
        }),
    }
}

pub(crate) fn graph_centrality_json(result: &RuntimeGraphCentralityResult) -> JsonValue {
    json_obj! {
        "algorithm": graph_centrality_algorithm_to_str(result.algorithm),
        "normalized": result.normalized,
        "iterations": result.iterations,
        "converged": result.converged,
        "scores": json_array(&result.scores, graph_score_json),
        "degree_scores": json_array(&result.degree_scores, |score| json_obj! {
            "node": graph_node_json(&score.node),
            "in_degree": score.in_degree,
            "out_degree": score.out_degree,
            "total_degree": score.total_degree,
        }),
    }
}

pub(crate) fn graph_community_json(result: &RuntimeGraphCommunityResult) -> JsonValue {
    json_obj! {
        "algorithm": graph_community_algorithm_to_str(result.algorithm),
        "count": result.count,
        "iterations": result.iterations,
        "converged": result.converged,
        "modularity": result.modularity,
        "passes": result.passes,
        "communities": json_array(&result.communities, |community| json_obj! {
            "id": &community.id,
            "size": community.size,
            "nodes": &community.nodes,
        }),
    }
}

pub(crate) fn graph_clustering_json(result: &RuntimeGraphClusteringResult) -> JsonValue {
    json_obj! {
        "global": result.global,
        "local": json_array(&result.local, graph_score_json),
        "triangle_count": result.triangle_count,
    }
}

pub(crate) fn graph_hits_json(result: &RuntimeGraphHitsResult) -> JsonValue {
    json_obj! {
        "iterations": result.iterations,
        "converged": result.converged,
        "hubs": json_array(&result.hubs, graph_score_json),
        "authorities": json_array(&result.authorities, graph_score_json),
    }
}

pub(crate) fn graph_cycles_json(result: &RuntimeGraphCyclesResult) -> JsonValue {
    json_obj! {
        "limit_reached": result.limit_reached,
        "cycles": json_array(&result.cycles, graph_path_json),
    }
}

pub(crate) fn graph_topological_sort_json(result: &RuntimeGraphTopologicalSortResult) -> JsonValue {
    json_obj! {
        "acyclic": result.acyclic,
        "ordered_nodes": json_array(&result.ordered_nodes, graph_node_json),
    }
}

pub(crate) fn graph_properties_json(result: &RuntimeGraphPropertiesResult) -> JsonValue {
    json_obj! {
        "node_count": result.node_count,
        "edge_count": result.edge_count,
        "self_loop_count": result.self_loop_count,
        "negative_edge_count": result.negative_edge_count,
        "connected_component_count": result.connected_component_count,
        "weak_component_count": result.weak_component_count,
        "strong_component_count": result.strong_component_count,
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
    }
}

fn graph_score_json(score: &RuntimeGraphCentralityScore) -> JsonValue {
    json_obj! {
        "node": graph_node_json(&score.node),
        "score": score.score,
    }
}

fn graph_visit_json(visit: &RuntimeGraphVisit) -> JsonValue {
    json_obj! {
        "depth": visit.depth,
        "node": graph_node_json(&visit.node),
    }
}

fn graph_node_json(node: &RuntimeGraphNode) -> JsonValue {
    json_obj! {
        "id": &node.id,
        "label": &node.label,
        "node_type": &node.node_type,
        "out_edge_count": node.out_edge_count,
        "in_edge_count": node.in_edge_count,
    }
}

fn graph_edge_json(edge: &RuntimeGraphEdge) -> JsonValue {
    json_obj! {
        "source": &edge.source,
        "target": &edge.target,
        "edge_type": &edge.edge_type,
        "weight": edge.weight,
    }
}

fn graph_path_json(path: &RuntimeGraphPath) -> JsonValue {
    json_obj! {
        "hop_count": path.hop_count,
        "total_weight": path.total_weight,
        "nodes": json_array(&path.nodes, graph_node_json),
        "edges": json_array(&path.edges, graph_edge_json),
    }
}
