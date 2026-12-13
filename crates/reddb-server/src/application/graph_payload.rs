use std::collections::BTreeMap;

use crate::application::{
    json_input::{
        json_bool_field, json_f32_field, json_required_str, json_string_list_field,
        json_usize_field, normalize_ascii_token,
    },
    GraphCentralityInput, GraphClusteringInput, GraphCommunitiesInput, GraphComponentsInput,
    GraphCyclesInput, GraphHitsInput, GraphNeighborhoodInput, GraphPersonalizedPageRankInput,
    GraphPropertiesInput, GraphShortestPathInput, GraphTopologicalSortInput, GraphTraversalInput,
};
use crate::json::Value as JsonValue;
use crate::runtime::{
    RuntimeGraphCentralityAlgorithm, RuntimeGraphCommunityAlgorithm, RuntimeGraphComponentsMode,
    RuntimeGraphDirection, RuntimeGraphPathAlgorithm, RuntimeGraphProjection,
    RuntimeGraphTraversalStrategy,
};
use crate::{RedDBError, RedDBResult};

fn opt_str<'a>(payload: &'a JsonValue, field: &str) -> Option<&'a str> {
    payload.get(field).and_then(JsonValue::as_str)
}

fn opt_f64_from_f32(payload: &JsonValue, field: &str) -> Option<f64> {
    json_f32_field(payload, field).map(f64::from)
}

pub(crate) fn parse_inline_projection(payload: &JsonValue) -> Option<RuntimeGraphProjection> {
    let projection = RuntimeGraphProjection {
        node_labels: json_string_list_field(payload, "node_labels"),
        node_types: json_string_list_field(payload, "node_types"),
        edge_labels: json_string_list_field(payload, "edge_labels"),
    };
    (projection.node_labels.is_some()
        || projection.node_types.is_some()
        || projection.edge_labels.is_some())
    .then_some(projection)
}

pub(crate) fn parse_graph_neighborhood_input(
    payload: &JsonValue,
    projection: Option<RuntimeGraphProjection>,
) -> RedDBResult<GraphNeighborhoodInput> {
    Ok(GraphNeighborhoodInput {
        node: json_required_str(payload, "node")?.to_string(),
        direction: parse_graph_direction(opt_str(payload, "direction"))
            .unwrap_or(RuntimeGraphDirection::Both),
        max_depth: json_usize_field(payload, "max_depth").unwrap_or(1).max(1),
        edge_labels: json_string_list_field(payload, "edge_labels"),
        projection,
    })
}

pub(crate) fn parse_graph_traversal_input(
    payload: &JsonValue,
    projection: Option<RuntimeGraphProjection>,
) -> RedDBResult<GraphTraversalInput> {
    Ok(GraphTraversalInput {
        source: json_required_str(payload, "source")?.to_string(),
        direction: parse_graph_direction(opt_str(payload, "direction"))
            .unwrap_or(RuntimeGraphDirection::Outgoing),
        max_depth: json_usize_field(payload, "max_depth").unwrap_or(3).max(1),
        strategy: parse_graph_traversal_strategy(opt_str(payload, "strategy"))
            .unwrap_or(RuntimeGraphTraversalStrategy::Bfs),
        edge_labels: json_string_list_field(payload, "edge_labels"),
        projection,
    })
}

pub(crate) fn parse_graph_shortest_path_input(
    payload: &JsonValue,
    projection: Option<RuntimeGraphProjection>,
) -> RedDBResult<(GraphShortestPathInput, bool)> {
    let token = opt_str(payload, "algorithm").map(normalize_ascii_token);
    let bidirectional = token.as_deref() == Some("bidirectionalbfs");
    let algorithm = match token.as_deref() {
        Some("bfs" | "bidirectionalbfs") => RuntimeGraphPathAlgorithm::Bfs,
        Some("astar" | "a") => RuntimeGraphPathAlgorithm::AStar,
        Some("bellmanford" | "negativeweights") => RuntimeGraphPathAlgorithm::BellmanFord,
        _ => RuntimeGraphPathAlgorithm::Dijkstra,
    };
    Ok((
        GraphShortestPathInput {
            source: json_required_str(payload, "source")?.to_string(),
            target: json_required_str(payload, "target")?.to_string(),
            direction: parse_graph_direction(opt_str(payload, "direction"))
                .unwrap_or(RuntimeGraphDirection::Outgoing),
            algorithm,
            edge_labels: json_string_list_field(payload, "edge_labels"),
            projection,
        },
        bidirectional,
    ))
}

pub(crate) fn parse_graph_components_input(
    payload: &JsonValue,
    projection: Option<RuntimeGraphProjection>,
) -> GraphComponentsInput {
    GraphComponentsInput {
        mode: parse_graph_components_mode(opt_str(payload, "mode"))
            .unwrap_or(RuntimeGraphComponentsMode::Connected),
        min_size: json_usize_field(payload, "min_size").unwrap_or(1).max(1),
        projection,
    }
}

pub(crate) fn graph_components_metadata(input: &GraphComponentsInput) -> BTreeMap<String, String> {
    analytics_metadata(vec![
        ("mode", graph_components_mode_to_str(input.mode).to_string()),
        ("min_size", input.min_size.to_string()),
    ])
}

pub(crate) fn parse_graph_centrality_input(
    payload: &JsonValue,
    projection: Option<RuntimeGraphProjection>,
) -> GraphCentralityInput {
    GraphCentralityInput {
        algorithm: parse_graph_centrality_algorithm(opt_str(payload, "algorithm"))
            .unwrap_or(RuntimeGraphCentralityAlgorithm::PageRank),
        top_k: json_usize_field(payload, "top_k").unwrap_or(25).max(1),
        normalize: json_bool_field(payload, "normalize").unwrap_or(true),
        max_iterations: json_usize_field(payload, "max_iterations"),
        epsilon: opt_f64_from_f32(payload, "epsilon"),
        alpha: opt_f64_from_f32(payload, "alpha"),
        projection,
    }
}

pub(crate) fn graph_centrality_kind(algorithm: RuntimeGraphCentralityAlgorithm) -> String {
    format!(
        "graph.centrality.{}",
        graph_centrality_algorithm_to_str(algorithm)
    )
}

pub(crate) fn graph_centrality_metadata(input: &GraphCentralityInput) -> BTreeMap<String, String> {
    analytics_metadata(vec![
        ("top_k", input.top_k.to_string()),
        ("normalize", input.normalize.to_string()),
    ])
}

pub(crate) fn parse_graph_communities_input(
    payload: &JsonValue,
    projection: Option<RuntimeGraphProjection>,
) -> GraphCommunitiesInput {
    GraphCommunitiesInput {
        algorithm: parse_graph_community_algorithm(opt_str(payload, "algorithm"))
            .unwrap_or(RuntimeGraphCommunityAlgorithm::Louvain),
        min_size: json_usize_field(payload, "min_size").unwrap_or(1).max(1),
        max_iterations: json_usize_field(payload, "max_iterations"),
        resolution: opt_f64_from_f32(payload, "resolution"),
        projection,
    }
}

pub(crate) fn graph_communities_kind(algorithm: RuntimeGraphCommunityAlgorithm) -> String {
    format!(
        "graph.community.{}",
        graph_community_algorithm_to_str(algorithm)
    )
}

pub(crate) fn graph_communities_metadata(
    input: &GraphCommunitiesInput,
) -> BTreeMap<String, String> {
    analytics_metadata(vec![("min_size", input.min_size.to_string())])
}

pub(crate) fn parse_graph_clustering_input(
    payload: &JsonValue,
    projection: Option<RuntimeGraphProjection>,
) -> GraphClusteringInput {
    GraphClusteringInput {
        top_k: json_usize_field(payload, "top_k").unwrap_or(25).max(1),
        include_triangles: json_bool_field(payload, "include_triangles").unwrap_or(false),
        projection,
    }
}

pub(crate) fn graph_clustering_metadata(input: &GraphClusteringInput) -> BTreeMap<String, String> {
    analytics_metadata(vec![
        ("top_k", input.top_k.to_string()),
        ("include_triangles", input.include_triangles.to_string()),
    ])
}

pub(crate) fn parse_graph_personalized_pagerank_input(
    payload: &JsonValue,
    projection: Option<RuntimeGraphProjection>,
) -> RedDBResult<GraphPersonalizedPageRankInput> {
    let Some(seeds) = json_string_list_field(payload, "seeds") else {
        return Err(RedDBError::Query(
            "field 'seeds' must be a non-empty array of strings".to_string(),
        ));
    };

    Ok(GraphPersonalizedPageRankInput {
        seeds,
        top_k: json_usize_field(payload, "top_k").unwrap_or(25).max(1),
        alpha: opt_f64_from_f32(payload, "alpha"),
        epsilon: opt_f64_from_f32(payload, "epsilon"),
        max_iterations: json_usize_field(payload, "max_iterations"),
        projection,
    })
}

pub(crate) fn graph_personalized_pagerank_metadata(
    input: &GraphPersonalizedPageRankInput,
) -> BTreeMap<String, String> {
    analytics_metadata(vec![("top_k", input.top_k.to_string())])
}

pub(crate) fn parse_graph_hits_input(
    payload: &JsonValue,
    projection: Option<RuntimeGraphProjection>,
) -> GraphHitsInput {
    GraphHitsInput {
        top_k: json_usize_field(payload, "top_k").unwrap_or(25).max(1),
        epsilon: opt_f64_from_f32(payload, "epsilon"),
        max_iterations: json_usize_field(payload, "max_iterations"),
        projection,
    }
}

pub(crate) fn graph_hits_metadata(input: &GraphHitsInput) -> BTreeMap<String, String> {
    analytics_metadata(vec![("top_k", input.top_k.to_string())])
}

pub(crate) fn parse_graph_cycles_input(
    payload: &JsonValue,
    projection: Option<RuntimeGraphProjection>,
) -> GraphCyclesInput {
    GraphCyclesInput {
        max_length: json_usize_field(payload, "max_length").unwrap_or(10).max(2),
        max_cycles: json_usize_field(payload, "max_cycles")
            .unwrap_or(100)
            .max(1),
        projection,
    }
}

pub(crate) fn graph_cycles_metadata(input: &GraphCyclesInput) -> BTreeMap<String, String> {
    analytics_metadata(vec![
        ("max_length", input.max_length.to_string()),
        ("max_cycles", input.max_cycles.to_string()),
    ])
}

pub(crate) fn parse_graph_topological_sort_input(
    projection: Option<RuntimeGraphProjection>,
) -> GraphTopologicalSortInput {
    GraphTopologicalSortInput { projection }
}

pub(crate) fn parse_graph_properties_input(
    projection: Option<RuntimeGraphProjection>,
) -> GraphPropertiesInput {
    GraphPropertiesInput { projection }
}

pub(crate) fn parse_graph_direction(value: Option<&str>) -> Option<RuntimeGraphDirection> {
    match value.map(normalize_ascii_token).as_deref() {
        Some("outgoing" | "out") => Some(RuntimeGraphDirection::Outgoing),
        Some("incoming" | "in") => Some(RuntimeGraphDirection::Incoming),
        Some("both" | "any") => Some(RuntimeGraphDirection::Both),
        _ => None,
    }
}

pub(crate) fn parse_graph_traversal_strategy(
    value: Option<&str>,
) -> Option<RuntimeGraphTraversalStrategy> {
    match value.map(normalize_ascii_token).as_deref() {
        Some("bfs" | "breadthfirst") => Some(RuntimeGraphTraversalStrategy::Bfs),
        Some("dfs" | "depthfirst") => Some(RuntimeGraphTraversalStrategy::Dfs),
        _ => None,
    }
}

pub(crate) fn parse_graph_components_mode(
    value: Option<&str>,
) -> Option<RuntimeGraphComponentsMode> {
    match value.map(normalize_ascii_token).as_deref() {
        Some("connected" | "undirected") => Some(RuntimeGraphComponentsMode::Connected),
        Some("weak" | "wcc") => Some(RuntimeGraphComponentsMode::Weak),
        Some("strong" | "scc") => Some(RuntimeGraphComponentsMode::Strong),
        _ => None,
    }
}

pub(crate) fn parse_graph_centrality_algorithm(
    value: Option<&str>,
) -> Option<RuntimeGraphCentralityAlgorithm> {
    match value.map(normalize_ascii_token).as_deref() {
        Some("degree") => Some(RuntimeGraphCentralityAlgorithm::Degree),
        Some("closeness") => Some(RuntimeGraphCentralityAlgorithm::Closeness),
        Some("betweenness") => Some(RuntimeGraphCentralityAlgorithm::Betweenness),
        Some("eigenvector") => Some(RuntimeGraphCentralityAlgorithm::Eigenvector),
        Some("pagerank" | "page_rank") => Some(RuntimeGraphCentralityAlgorithm::PageRank),
        _ => None,
    }
}

pub(crate) fn parse_graph_community_algorithm(
    value: Option<&str>,
) -> Option<RuntimeGraphCommunityAlgorithm> {
    match value.map(normalize_ascii_token).as_deref() {
        Some("labelpropagation" | "label") => {
            Some(RuntimeGraphCommunityAlgorithm::LabelPropagation)
        }
        Some("louvain") => Some(RuntimeGraphCommunityAlgorithm::Louvain),
        _ => None,
    }
}

pub(crate) fn graph_direction_to_str(value: RuntimeGraphDirection) -> &'static str {
    match value {
        RuntimeGraphDirection::Outgoing => "outgoing",
        RuntimeGraphDirection::Incoming => "incoming",
        RuntimeGraphDirection::Both => "both",
    }
}

pub(crate) fn graph_traversal_strategy_to_str(
    value: RuntimeGraphTraversalStrategy,
) -> &'static str {
    match value {
        RuntimeGraphTraversalStrategy::Bfs => "bfs",
        RuntimeGraphTraversalStrategy::Dfs => "dfs",
    }
}

pub(crate) fn graph_path_algorithm_to_str(value: RuntimeGraphPathAlgorithm) -> &'static str {
    match value {
        RuntimeGraphPathAlgorithm::Bfs => "bfs",
        RuntimeGraphPathAlgorithm::Dijkstra => "dijkstra",
        RuntimeGraphPathAlgorithm::AStar => "astar",
        RuntimeGraphPathAlgorithm::BellmanFord => "bellman_ford",
    }
}

pub(crate) fn graph_components_mode_to_str(value: RuntimeGraphComponentsMode) -> &'static str {
    match value {
        RuntimeGraphComponentsMode::Connected => "connected",
        RuntimeGraphComponentsMode::Weak => "weak",
        RuntimeGraphComponentsMode::Strong => "strong",
    }
}

pub(crate) fn graph_centrality_algorithm_to_str(
    value: RuntimeGraphCentralityAlgorithm,
) -> &'static str {
    match value {
        RuntimeGraphCentralityAlgorithm::Degree => "degree",
        RuntimeGraphCentralityAlgorithm::Closeness => "closeness",
        RuntimeGraphCentralityAlgorithm::Betweenness => "betweenness",
        RuntimeGraphCentralityAlgorithm::Eigenvector => "eigenvector",
        RuntimeGraphCentralityAlgorithm::PageRank => "pagerank",
    }
}

pub(crate) fn graph_community_algorithm_to_str(
    value: RuntimeGraphCommunityAlgorithm,
) -> &'static str {
    match value {
        RuntimeGraphCommunityAlgorithm::LabelPropagation => "label_propagation",
        RuntimeGraphCommunityAlgorithm::Louvain => "louvain",
    }
}

pub(crate) fn analytics_metadata(entries: Vec<(&str, String)>) -> BTreeMap<String, String> {
    entries
        .into_iter()
        .map(|(key, value)| (key.to_string(), value))
        .collect()
}
