//! Integration tests for RedDB — Graph analytics, admin, catalog, health, and operational features.

use reddb::application::{
    CreateEdgeInput, CreateNodeInput, CreateRowInput, ExecuteQueryInput, GraphCentralityInput,
    GraphClusteringInput, GraphCommunitiesInput, GraphComponentsInput, GraphCyclesInput,
    GraphNeighborhoodInput, GraphPropertiesInput, GraphShortestPathInput, GraphTraversalInput,
};
use reddb::runtime::{
    RuntimeGraphCentralityAlgorithm, RuntimeGraphCommunityAlgorithm, RuntimeGraphComponentsMode,
    RuntimeGraphDirection, RuntimeGraphPathAlgorithm, RuntimeGraphTraversalStrategy,
};
use reddb::{
    ArtifactState, EntityId, EntityUseCases, GraphUseCases, HealthState, NativeUseCases,
    RedDBRuntime,
};
use reddb_types::Value;

use crate::support::in_memory_runtime as rt;

struct NodeHandle {
    entity_id: EntityId,
    graph_id: String,
}

fn make_node(uc: &EntityUseCases<'_, RedDBRuntime>, collection: &str, label: &str) -> NodeHandle {
    let out = uc
        .create_node(CreateNodeInput {
            collection: collection.into(),
            label: label.into(),
            node_type: Some("Host".into()),
            properties: vec![("name".into(), Value::text(label))],
            metadata: vec![],
            embeddings: vec![],
            table_links: vec![],
            node_links: vec![],
        })
        .expect("create_node");
    NodeHandle {
        graph_id: out.id.raw().to_string(),
        entity_id: out.id,
    }
}

fn make_edge(
    uc: &EntityUseCases<'_, RedDBRuntime>,
    col: &str,
    label: &str,
    from: &NodeHandle,
    to: &NodeHandle,
    weight: f32,
) {
    uc.create_edge(CreateEdgeInput {
        collection: col.into(),
        label: label.into(),
        from: from.entity_id,
        to: to.entity_id,
        weight: Some(weight),
        properties: vec![],
        metadata: vec![],
    })
    .expect("create_edge");
}

fn make_bidir(
    uc: &EntityUseCases<'_, RedDBRuntime>,
    col: &str,
    a: &NodeHandle,
    b: &NodeHandle,
    w: f32,
) {
    make_edge(uc, col, "connects_to", a, b, w);
    make_edge(uc, col, "connects_to", b, a, w);
}

fn make_row(uc: &EntityUseCases<'_, RedDBRuntime>, col: &str, fields: Vec<(String, Value)>) {
    uc.create_row(CreateRowInput {
        collection: col.into(),
        fields,
        metadata: vec![],
        node_links: vec![],
        vector_links: vec![],
    })
    .expect("create_row");
}

fn query_count(rt: &RedDBRuntime, col: &str) -> usize {
    rt.execute(ExecuteQueryInput {
        query: format!("SELECT * FROM {col}"),
    })
    .expect("query should succeed")
    .result
    .records
    .len()
}

fn shortest_diamond(
    col: &str,
    weights: (f32, f32, f32, f32),
    algorithm: RuntimeGraphPathAlgorithm,
) -> reddb::runtime::RuntimeGraphPathResult {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let graph = GraphUseCases::new(&rt);
    let (a, b, c, d) = (
        make_node(&entity, col, "A"),
        make_node(&entity, col, "B"),
        make_node(&entity, col, "C"),
        make_node(&entity, col, "D"),
    );
    make_edge(&entity, col, "connects_to", &a, &b, weights.0);
    make_edge(&entity, col, "connects_to", &b, &d, weights.1);
    make_edge(&entity, col, "connects_to", &a, &c, weights.2);
    make_edge(&entity, col, "connects_to", &c, &d, weights.3);
    graph
        .shortest_path(GraphShortestPathInput {
            source: a.graph_id,
            target: d.graph_id,
            direction: RuntimeGraphDirection::Outgoing,
            algorithm,
            edge_labels: None,
            projection: None,
        })
        .expect("shortest_path")
}

#[test]
fn test_graph_neighborhood() {
    let rt = rt();
    let (entity, graph) = (EntityUseCases::new(&rt), GraphUseCases::new(&rt));
    let col = "neighborhood_net";
    let center = make_node(&entity, col, "center");
    for i in 0..5 {
        let spoke = make_node(&entity, col, &format!("spoke_{i}"));
        make_edge(&entity, col, "connects_to", &center, &spoke, 1.0);
    }
    let res = graph
        .neighborhood(GraphNeighborhoodInput {
            node: center.graph_id.clone(),
            direction: RuntimeGraphDirection::Outgoing,
            max_depth: 1,
            edge_labels: None,
            projection: None,
        })
        .expect("neighborhood");
    let neighbor_count = res
        .nodes
        .iter()
        .filter(|v| v.node.id != center.graph_id)
        .count();
    assert_eq!(neighbor_count, 5);
    assert_eq!(res.source, center.graph_id);
}

#[test]
fn test_graph_traversal_bfs() {
    let rt = rt();
    let (entity, graph) = (EntityUseCases::new(&rt), GraphUseCases::new(&rt));
    let col = "traversal_chain";
    let nodes: Vec<_> = ["A", "B", "C", "D"]
        .iter()
        .map(|n| make_node(&entity, col, n))
        .collect();
    for pair in nodes.windows(2) {
        make_edge(&entity, col, "connects_to", &pair[0], &pair[1], 1.0);
    }
    let res = graph
        .traverse(GraphTraversalInput {
            source: nodes[0].graph_id.clone(),
            direction: RuntimeGraphDirection::Outgoing,
            max_depth: 10,
            strategy: RuntimeGraphTraversalStrategy::Bfs,
            edge_labels: None,
            projection: None,
        })
        .expect("BFS traversal");
    assert!(res.visits.len() >= 3);
    let depths: Vec<usize> = res.visits.iter().map(|v| v.depth).collect();
    assert!(depths.windows(2).all(|w| w[0] <= w[1]), "depths={depths:?}");
}

#[test]
fn test_graph_shortest_path() {
    let res = shortest_diamond(
        "shortest_path_net",
        (1.0, 1.0, 5.0, 5.0),
        RuntimeGraphPathAlgorithm::Dijkstra,
    );
    let path = res.path.expect("path A->D");
    assert_eq!(path.hop_count, 2);
    assert!(path.total_weight <= 2.5, "weight={}", path.total_weight);
}

#[test]
fn test_graph_shortest_path_astar() {
    let res = shortest_diamond(
        "shortest_path_astar_net",
        (1.0, 1.0, 10.0, 10.0),
        RuntimeGraphPathAlgorithm::AStar,
    );
    let path = res.path.expect("path A->D");
    assert_eq!(path.hop_count, 2);
    assert!(path.total_weight <= 2.5, "weight={}", path.total_weight);
}

#[test]
fn test_graph_shortest_path_bellman_ford_negative_edges() {
    let res = shortest_diamond(
        "shortest_path_bellman_ford_net",
        (2.0, -5.0, 3.0, 3.0),
        RuntimeGraphPathAlgorithm::BellmanFord,
    );
    assert_eq!(res.negative_cycle_detected, Some(false));
    let path = res.path.expect("path A->D");
    assert_eq!(path.hop_count, 2);
    assert!(path.total_weight < 0.0, "weight={}", path.total_weight);
}

#[test]
fn test_graph_components() {
    let rt = rt();
    let (entity, graph) = (EntityUseCases::new(&rt), GraphUseCases::new(&rt));
    let col = "components_net";
    let (x1, x2) = (make_node(&entity, col, "X1"), make_node(&entity, col, "X2"));
    let (y1, y2, y3) = (
        make_node(&entity, col, "Y1"),
        make_node(&entity, col, "Y2"),
        make_node(&entity, col, "Y3"),
    );
    make_bidir(&entity, col, &x1, &x2, 1.0);
    make_bidir(&entity, col, &y1, &y2, 1.0);
    make_bidir(&entity, col, &y2, &y3, 1.0);

    let res = graph
        .components(GraphComponentsInput {
            mode: RuntimeGraphComponentsMode::Connected,
            min_size: 1,
            projection: None,
        })
        .expect("components");
    assert!(res.count >= 2, "got {}", res.count);
}

#[test]
fn test_graph_centrality() {
    let rt = rt();
    let (entity, graph) = (EntityUseCases::new(&rt), GraphUseCases::new(&rt));
    let col = "centrality_star";
    let hub = make_node(&entity, col, "hub");
    for i in 0..5 {
        let spoke = make_node(&entity, col, &format!("spoke_{i}"));
        make_edge(&entity, col, "connects_to", &hub, &spoke, 1.0);
    }
    let res = graph
        .centrality(GraphCentralityInput {
            algorithm: RuntimeGraphCentralityAlgorithm::Degree,
            top_k: 10,
            normalize: false,
            max_iterations: None,
            epsilon: None,
            alpha: None,
            projection: None,
        })
        .expect("degree centrality");
    if !res.degree_scores.is_empty() {
        assert_eq!(res.degree_scores[0].node.id, hub.graph_id);
        assert!(res.degree_scores[0].total_degree >= 5);
    } else if !res.scores.is_empty() {
        assert_eq!(res.scores[0].node.id, hub.graph_id);
    } else {
        panic!("centrality result has no scores at all");
    }
}

#[test]
fn test_graph_community() {
    let rt = rt();
    let (entity, graph) = (EntityUseCases::new(&rt), GraphUseCases::new(&rt));
    let col = "community_net";
    let tri = |pfx: &str| {
        let ns: Vec<_> = (1..=3)
            .map(|i| make_node(&entity, col, &format!("{pfx}{i}")))
            .collect();
        for (i, j) in [(0, 1), (1, 2), (0, 2)] {
            make_bidir(&entity, col, &ns[i], &ns[j], 1.0);
        }
        ns
    };
    let (a, b) = (tri("a"), tri("b"));
    make_edge(&entity, col, "connects_to", &a[2], &b[0], 0.1);
    let res = graph
        .communities(GraphCommunitiesInput {
            algorithm: RuntimeGraphCommunityAlgorithm::LabelPropagation,
            min_size: 1,
            max_iterations: Some(100),
            resolution: None,
            projection: None,
        })
        .expect("community detection");
    assert!(res.count >= 1);
}

#[test]
fn test_graph_cycles() {
    let rt = rt();
    let (entity, graph) = (EntityUseCases::new(&rt), GraphUseCases::new(&rt));
    let col = "cycle_net";
    let (a, b, c) = (
        make_node(&entity, col, "A"),
        make_node(&entity, col, "B"),
        make_node(&entity, col, "C"),
    );
    make_edge(&entity, col, "connects_to", &a, &b, 1.0);
    make_edge(&entity, col, "connects_to", &b, &c, 1.0);
    make_edge(&entity, col, "connects_to", &c, &a, 1.0);
    let res = graph
        .cycles(GraphCyclesInput {
            max_length: 10,
            max_cycles: 10,
            projection: None,
        })
        .expect("cycles");
    assert!(!res.cycles.is_empty());
}

#[test]
fn test_graph_properties() {
    let rt = rt();
    let (entity, graph) = (EntityUseCases::new(&rt), GraphUseCases::new(&rt));
    let col = "properties_net";
    let (a, b, c) = (
        make_node(&entity, col, "A"),
        make_node(&entity, col, "B"),
        make_node(&entity, col, "C"),
    );
    make_bidir(&entity, col, &a, &b, 1.0);
    make_bidir(&entity, col, &a, &c, 1.0);
    make_edge(&entity, col, "connects_to", &b, &c, -1.0);
    make_edge(&entity, col, "connects_to", &c, &b, 1.0);
    let res = graph
        .properties(GraphPropertiesInput { projection: None })
        .expect("properties");
    assert_eq!((res.node_count, res.edge_count), (3, 6));
    assert!(
        res.is_connected
            && res.is_strongly_connected
            && res.is_complete
            && res.is_complete_directed
            && res.is_cyclic
    );
    assert!(res.negative_edge_count >= 1);
}

#[test]
fn test_graph_clustering_coefficient() {
    let rt = rt();
    let (entity, graph) = (EntityUseCases::new(&rt), GraphUseCases::new(&rt));
    let col = "clustering_net";
    let (a, b, c) = (
        make_node(&entity, col, "A"),
        make_node(&entity, col, "B"),
        make_node(&entity, col, "C"),
    );
    for (x, y) in [(&a, &b), (&b, &c), (&a, &c)] {
        make_bidir(&entity, col, x, y, 1.0);
    }
    let res = graph
        .clustering(GraphClusteringInput {
            top_k: 10,
            include_triangles: true,
            projection: None,
        })
        .expect("clustering");
    assert!(res.global >= 0.0);
    if let Some(count) = res.triangle_count {
        assert!(count >= 1);
    }
}

#[test]
fn test_catalog_collections() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    for name in ["cat_alpha", "cat_beta", "cat_gamma"] {
        make_row(&entity, name, vec![("key".into(), Value::text("val"))]);
    }
    let collections = rt.db().collections();
    for name in ["cat_alpha", "cat_beta", "cat_gamma"] {
        assert!(
            collections.contains(&name.to_string()),
            "missing '{name}' in {collections:?}"
        );
    }
}

#[test]
fn test_catalog_stats() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    for i in 0..5 {
        make_row(
            &entity,
            "stats_col",
            vec![("idx".into(), Value::Integer(i))],
        );
    }
    let stats = rt.stats();
    assert!(stats.store.total_entities >= 5);
    assert!(stats.store.collection_count >= 1);
}

#[test]
fn test_health_report() {
    let rt = rt();
    let native = NativeUseCases::new(&rt);
    let report = native.health();
    assert!(report.is_healthy() || matches!(report.state, HealthState::Degraded));
    let entity = EntityUseCases::new(&rt);
    for i in 0..10 {
        make_row(
            &entity,
            "health_col",
            vec![("idx".into(), Value::Integer(i))],
        );
    }
    assert!(!matches!(native.health().state, HealthState::Unhealthy));
}

#[test]
fn test_index_lifecycle() {
    for (state, queryable, rebuild, text) in [
        (ArtifactState::Declared, false, true, "declared"),
        (ArtifactState::Building, false, false, "building"),
        (ArtifactState::Ready, true, false, "ready"),
    ] {
        assert_eq!(state.is_queryable(), queryable);
        assert_eq!(state.can_rebuild(), rebuild);
        assert_eq!(state.to_string(), text);
    }
    for (raw, enabled, expected) in [
        ("ready", true, ArtifactState::Ready),
        ("ready", false, ArtifactState::Disabled),
        ("building", true, ArtifactState::Building),
        ("failed", true, ArtifactState::Failed),
    ] {
        assert_eq!(ArtifactState::from_build_state(raw, enabled), expected);
    }
    assert!(ArtifactState::Failed.can_rebuild());
}

#[test]
fn test_checkpoint() {
    let rt = rt();
    let (entity, native) = (EntityUseCases::new(&rt), NativeUseCases::new(&rt));
    for i in 0..10 {
        make_row(&entity, "ckpt_col", vec![("idx".into(), Value::Integer(i))]);
    }
    native.checkpoint().expect("checkpoint should succeed");
}

#[test]
fn test_multiple_collections() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let collections: Vec<String> = (0..5).map(|i| format!("isolation_col_{i}")).collect();
    for (idx, col) in collections.iter().enumerate() {
        for j in 0..3 {
            make_row(
                &entity,
                col,
                vec![
                    ("col_idx".into(), Value::Integer(idx as i64)),
                    ("row_idx".into(), Value::Integer(j)),
                ],
            );
        }
    }
    for col in &collections {
        assert_eq!(query_count(&rt, col), 3, "collection '{col}'");
    }
}

#[test]
fn test_large_batch_insert() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    for i in 0..500 {
        make_row(
            &entity,
            "batch_500",
            vec![
                ("idx".into(), Value::Integer(i)),
                ("label".into(), Value::text(format!("row_{i}"))),
            ],
        );
    }
    assert!(rt.stats().store.total_entities >= 500);
    assert_eq!(query_count(&rt, "batch_500"), 500);
}

#[test]
fn test_concurrent_read_after_write() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    for i in 0..20 {
        make_row(
            &entity,
            "raw_consistency",
            vec![("step".into(), Value::Integer(i))],
        );
        assert_eq!(query_count(&rt, "raw_consistency"), (i + 1) as usize);
    }
}
