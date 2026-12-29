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

fn rt() -> RedDBRuntime {
    RedDBRuntime::in_memory().expect("failed to create in-memory runtime")
}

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
        .unwrap();
    NodeHandle {
        graph_id: out.id.raw().to_string(),
        entity_id: out.id,
    }
}

fn make_edge(
    uc: &EntityUseCases<'_, RedDBRuntime>,
    collection: &str,
    label: &str,
    from: &NodeHandle,
    to: &NodeHandle,
    weight: f32,
) {
    uc.create_edge(CreateEdgeInput {
        collection: collection.into(),
        label: label.into(),
        from: from.entity_id,
        to: to.entity_id,
        weight: Some(weight),
        properties: vec![],
        metadata: vec![],
    })
    .expect("create_edge should succeed");
}

#[test]
fn test_graph_neighborhood() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let graph = GraphUseCases::new(&rt);

    let col = "neighborhood_net";

    let center = make_node(&entity, col, "center");
    let mut spokes = Vec::new();
    for i in 0..5 {
        let spoke = make_node(&entity, col, &format!("spoke_{i}"));
        make_edge(&entity, col, "connects_to", &center, &spoke, 1.0);
        spokes.push(spoke);
    }

    let result = graph
        .neighborhood(GraphNeighborhoodInput {
            node: center.graph_id.clone(),
            direction: RuntimeGraphDirection::Outgoing,
            max_depth: 1,
            edge_labels: None,
            projection: None,
        })
        .expect("neighborhood should succeed");

    let neighbor_count = result
        .nodes
        .iter()
        .filter(|v| v.node.id != center.graph_id)
        .count();
    assert_eq!(
        neighbor_count, 5,
        "center should have exactly 5 outgoing neighbors (excluding self), got {}",
        neighbor_count
    );
    assert_eq!(result.source, center.graph_id);
}

#[test]
fn test_graph_traversal_bfs() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let graph = GraphUseCases::new(&rt);

    let col = "traversal_chain";

    let a = make_node(&entity, col, "A");
    let b = make_node(&entity, col, "B");
    let c = make_node(&entity, col, "C");
    let d = make_node(&entity, col, "D");

    make_edge(&entity, col, "connects_to", &a, &b, 1.0);
    make_edge(&entity, col, "connects_to", &b, &c, 1.0);
    make_edge(&entity, col, "connects_to", &c, &d, 1.0);

    let result = graph
        .traverse(GraphTraversalInput {
            source: a.graph_id.clone(),
            direction: RuntimeGraphDirection::Outgoing,
            max_depth: 10,
            strategy: RuntimeGraphTraversalStrategy::Bfs,
            edge_labels: None,
            projection: None,
        })
        .expect("BFS traversal should succeed");

    let visited_ids: Vec<String> = result.visits.iter().map(|v| v.node.id.clone()).collect();
    assert!(
        visited_ids.len() >= 3,
        "BFS should visit at least B, C, D; got {visited_ids:?}"
    );

    let depths: Vec<usize> = result.visits.iter().map(|v| v.depth).collect();
    for window in depths.windows(2) {
        assert!(
            window[0] <= window[1],
            "BFS should visit in non-decreasing depth order, got {depths:?}"
        );
    }
}

#[test]
fn test_graph_shortest_path() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let graph = GraphUseCases::new(&rt);

    let col = "shortest_path_net";

    let a = make_node(&entity, col, "A");
    let b = make_node(&entity, col, "B");
    let c = make_node(&entity, col, "C");
    let d = make_node(&entity, col, "D");

    make_edge(&entity, col, "connects_to", &a, &b, 1.0);
    make_edge(&entity, col, "connects_to", &b, &d, 1.0);
    make_edge(&entity, col, "connects_to", &a, &c, 5.0);
    make_edge(&entity, col, "connects_to", &c, &d, 5.0);

    let result = graph
        .shortest_path(GraphShortestPathInput {
            source: a.graph_id.clone(),
            target: d.graph_id.clone(),
            direction: RuntimeGraphDirection::Outgoing,
            algorithm: RuntimeGraphPathAlgorithm::Dijkstra,
            edge_labels: None,
            projection: None,
        })
        .expect("shortest_path should succeed");

    let path = result.path.expect("a path should exist from A to D");
    assert_eq!(
        path.hop_count, 2,
        "shortest path should have 2 hops (A->B->D)"
    );
    assert!(
        path.total_weight <= 2.5,
        "shortest path weight should be ~2.0, got {}",
        path.total_weight
    );
}

#[test]
fn test_graph_shortest_path_astar() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let graph = GraphUseCases::new(&rt);

    let col = "shortest_path_astar_net";

    let a = make_node(&entity, col, "A");
    let b = make_node(&entity, col, "B");
    let c = make_node(&entity, col, "C");
    let d = make_node(&entity, col, "D");

    make_edge(&entity, col, "connects_to", &a, &b, 1.0);
    make_edge(&entity, col, "connects_to", &b, &d, 1.0);
    make_edge(&entity, col, "connects_to", &a, &c, 10.0);
    make_edge(&entity, col, "connects_to", &c, &d, 10.0);

    let result = graph
        .shortest_path(GraphShortestPathInput {
            source: a.graph_id.clone(),
            target: d.graph_id.clone(),
            direction: RuntimeGraphDirection::Outgoing,
            algorithm: RuntimeGraphPathAlgorithm::AStar,
            edge_labels: None,
            projection: None,
        })
        .expect("A* shortest_path should succeed");

    let path = result.path.expect("a path should exist from A to D");
    assert_eq!(path.hop_count, 2, "A* should keep the 2-hop best path");
    assert!(
        path.total_weight <= 2.5,
        "A* path weight should be ~2.0, got {}",
        path.total_weight
    );
}

#[test]
fn test_graph_shortest_path_bellman_ford_negative_edges() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let graph = GraphUseCases::new(&rt);

    let col = "shortest_path_bellman_ford_net";

    let a = make_node(&entity, col, "A");
    let b = make_node(&entity, col, "B");
    let c = make_node(&entity, col, "C");
    let d = make_node(&entity, col, "D");

    make_edge(&entity, col, "connects_to", &a, &b, 2.0);
    make_edge(&entity, col, "connects_to", &b, &d, -5.0);
    make_edge(&entity, col, "connects_to", &a, &c, 3.0);
    make_edge(&entity, col, "connects_to", &c, &d, 3.0);

    let result = graph
        .shortest_path(GraphShortestPathInput {
            source: a.graph_id.clone(),
            target: d.graph_id.clone(),
            direction: RuntimeGraphDirection::Outgoing,
            algorithm: RuntimeGraphPathAlgorithm::BellmanFord,
            edge_labels: None,
            projection: None,
        })
        .expect("Bellman-Ford shortest_path should succeed");

    assert_eq!(
        result.negative_cycle_detected,
        Some(false),
        "Bellman-Ford should report that no negative cycle was found"
    );
    let path = result.path.expect("a path should exist from A to D");
    assert_eq!(path.hop_count, 2, "Bellman-Ford should keep the 2-hop path");
    assert!(
        path.total_weight < 0.0,
        "Bellman-Ford should accept the negative-weight path, got {}",
        path.total_weight
    );
}

#[test]
fn test_graph_components() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let graph = GraphUseCases::new(&rt);

    let col = "components_net";

    let x1 = make_node(&entity, col, "X1");
    let x2 = make_node(&entity, col, "X2");
    make_edge(&entity, col, "connects_to", &x1, &x2, 1.0);
    make_edge(&entity, col, "connects_to", &x2, &x1, 1.0);

    let y1 = make_node(&entity, col, "Y1");
    let y2 = make_node(&entity, col, "Y2");
    let y3 = make_node(&entity, col, "Y3");
    make_edge(&entity, col, "connects_to", &y1, &y2, 1.0);
    make_edge(&entity, col, "connects_to", &y2, &y1, 1.0);
    make_edge(&entity, col, "connects_to", &y2, &y3, 1.0);
    make_edge(&entity, col, "connects_to", &y3, &y2, 1.0);

    let result = graph
        .components(GraphComponentsInput {
            mode: RuntimeGraphComponentsMode::Connected,
            min_size: 1,
            projection: None,
        })
        .expect("components detection should succeed");

    assert!(
        result.count >= 2,
        "should detect at least 2 components, got {}",
        result.count
    );
}

#[test]
fn test_graph_centrality() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let graph = GraphUseCases::new(&rt);

    let col = "centrality_star";

    let hub = make_node(&entity, col, "hub");
    for i in 0..5 {
        let spoke = make_node(&entity, col, &format!("spoke_{i}"));
        make_edge(&entity, col, "connects_to", &hub, &spoke, 1.0);
    }

    let result = graph
        .centrality(GraphCentralityInput {
            algorithm: RuntimeGraphCentralityAlgorithm::Degree,
            top_k: 10,
            normalize: false,
            max_iterations: None,
            epsilon: None,
            alpha: None,
            projection: None,
        })
        .expect("degree centrality should succeed");

    if !result.degree_scores.is_empty() {
        let top = &result.degree_scores[0];
        assert_eq!(
            top.node.id, hub.graph_id,
            "hub should have the highest degree, but got {:?}",
            top.node.id
        );
        assert!(
            top.total_degree >= 5,
            "hub total_degree should be >= 5, got {}",
            top.total_degree
        );
    } else if !result.scores.is_empty() {
        let top = &result.scores[0];
        assert_eq!(
            top.node.id, hub.graph_id,
            "hub should have the highest centrality score, but got {:?}",
            top.node.id
        );
    } else {
        panic!("centrality result has no scores at all");
    }
}

#[test]
fn test_graph_community() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let graph = GraphUseCases::new(&rt);

    let col = "community_net";

    let a1 = make_node(&entity, col, "a1");
    let a2 = make_node(&entity, col, "a2");
    let a3 = make_node(&entity, col, "a3");
    make_edge(&entity, col, "connects_to", &a1, &a2, 1.0);
    make_edge(&entity, col, "connects_to", &a2, &a1, 1.0);
    make_edge(&entity, col, "connects_to", &a2, &a3, 1.0);
    make_edge(&entity, col, "connects_to", &a3, &a2, 1.0);
    make_edge(&entity, col, "connects_to", &a1, &a3, 1.0);
    make_edge(&entity, col, "connects_to", &a3, &a1, 1.0);

    let b1 = make_node(&entity, col, "b1");
    let b2 = make_node(&entity, col, "b2");
    let b3 = make_node(&entity, col, "b3");
    make_edge(&entity, col, "connects_to", &b1, &b2, 1.0);
    make_edge(&entity, col, "connects_to", &b2, &b1, 1.0);
    make_edge(&entity, col, "connects_to", &b2, &b3, 1.0);
    make_edge(&entity, col, "connects_to", &b3, &b2, 1.0);
    make_edge(&entity, col, "connects_to", &b1, &b3, 1.0);
    make_edge(&entity, col, "connects_to", &b3, &b1, 1.0);

    make_edge(&entity, col, "connects_to", &a3, &b1, 0.1);

    let result = graph
        .communities(GraphCommunitiesInput {
            algorithm: RuntimeGraphCommunityAlgorithm::LabelPropagation,
            min_size: 1,
            max_iterations: Some(100),
            resolution: None,
            projection: None,
        })
        .expect("community detection should succeed");

    assert!(
        result.count >= 1,
        "should detect at least 1 community, got {}",
        result.count
    );
}

#[test]
fn test_graph_cycles() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let graph = GraphUseCases::new(&rt);

    let col = "cycle_net";

    let a = make_node(&entity, col, "A");
    let b = make_node(&entity, col, "B");
    let c = make_node(&entity, col, "C");

    make_edge(&entity, col, "connects_to", &a, &b, 1.0);
    make_edge(&entity, col, "connects_to", &b, &c, 1.0);
    make_edge(&entity, col, "connects_to", &c, &a, 1.0);

    let result = graph
        .cycles(GraphCyclesInput {
            max_length: 10,
            max_cycles: 10,
            projection: None,
        })
        .expect("cycle detection should succeed");

    assert!(
        !result.cycles.is_empty(),
        "should detect at least one cycle in A->B->C->A"
    );
}

#[test]
fn test_graph_properties() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let graph = GraphUseCases::new(&rt);

    let col = "properties_net";

    let a = make_node(&entity, col, "A");
    let b = make_node(&entity, col, "B");
    let c = make_node(&entity, col, "C");

    make_edge(&entity, col, "connects_to", &a, &b, 1.0);
    make_edge(&entity, col, "connects_to", &b, &a, 1.0);
    make_edge(&entity, col, "connects_to", &a, &c, 1.0);
    make_edge(&entity, col, "connects_to", &c, &a, 1.0);
    make_edge(&entity, col, "connects_to", &b, &c, -1.0);
    make_edge(&entity, col, "connects_to", &c, &b, 1.0);

    let result = graph
        .properties(GraphPropertiesInput { projection: None })
        .expect("graph properties should succeed");

    assert_eq!(result.node_count, 3, "should report 3 nodes");
    assert_eq!(result.edge_count, 6, "should report 6 directed edges");
    assert!(result.is_connected, "triangle should be connected");
    assert!(
        result.is_strongly_connected,
        "bidirectional triangle should be strongly connected"
    );
    assert!(result.is_complete, "triangle should be complete");
    assert!(
        result.is_complete_directed,
        "bidirectional triangle should be complete as a digraph"
    );
    assert!(result.is_cyclic, "triangle should be cyclic");
    assert!(
        result.negative_edge_count >= 1,
        "triangle should report at least one negative edge"
    );
}

#[test]
fn test_graph_clustering_coefficient() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let graph = GraphUseCases::new(&rt);

    let col = "clustering_net";

    let a = make_node(&entity, col, "A");
    let b = make_node(&entity, col, "B");
    let c = make_node(&entity, col, "C");

    make_edge(&entity, col, "connects_to", &a, &b, 1.0);
    make_edge(&entity, col, "connects_to", &b, &a, 1.0);
    make_edge(&entity, col, "connects_to", &b, &c, 1.0);
    make_edge(&entity, col, "connects_to", &c, &b, 1.0);
    make_edge(&entity, col, "connects_to", &a, &c, 1.0);
    make_edge(&entity, col, "connects_to", &c, &a, 1.0);

    let result = graph
        .clustering(GraphClusteringInput {
            top_k: 10,
            include_triangles: true,
            projection: None,
        })
        .expect("clustering coefficient should succeed");

    assert!(
        result.global >= 0.0,
        "global clustering coefficient should be non-negative, got {}",
        result.global
    );
    if let Some(count) = result.triangle_count {
        assert!(
            count >= 1,
            "fully connected triangle should have >= 1 triangle, got {count}"
        );
    }
}

#[test]
fn test_catalog_collections() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let catalog = &rt;

    for name in &["cat_alpha", "cat_beta", "cat_gamma"] {
        entity
            .create_row(CreateRowInput {
                collection: name.to_string(),
                fields: vec![("key".into(), Value::text("val"))],
                metadata: vec![],
                node_links: vec![],
                vector_links: vec![],
            })
            .unwrap();
    }

    let collections = catalog.db().collections();
    for name in &["cat_alpha", "cat_beta", "cat_gamma"] {
        assert!(
            collections.contains(&name.to_string()),
            "catalog should list collection '{name}'; got {collections:?}"
        );
    }
}

#[test]
fn test_catalog_stats() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let catalog = &rt;

    for i in 0..5 {
        entity
            .create_row(CreateRowInput {
                collection: "stats_col".into(),
                fields: vec![("idx".into(), Value::Integer(i))],
                metadata: vec![],
                node_links: vec![],
                vector_links: vec![],
            })
            .unwrap();
    }

    let stats = catalog.stats();
    assert!(
        stats.store.total_entities >= 5,
        "total entities should be >= 5, got {}",
        stats.store.total_entities
    );
    assert!(
        stats.store.collection_count >= 1,
        "should have at least 1 collection, got {}",
        stats.store.collection_count
    );
}

#[test]
fn test_health_report() {
    let rt = rt();
    let native = NativeUseCases::new(&rt);

    let report = native.health();
    assert!(
        report.is_healthy() || matches!(report.state, HealthState::Degraded),
        "fresh runtime should be healthy or degraded, got {:?}",
        report.state
    );

    let entity = EntityUseCases::new(&rt);
    for i in 0..10 {
        entity
            .create_row(CreateRowInput {
                collection: "health_col".into(),
                fields: vec![("idx".into(), Value::Integer(i))],
                metadata: vec![],
                node_links: vec![],
                vector_links: vec![],
            })
            .unwrap();
    }

    let report2 = native.health();
    assert!(
        !matches!(report2.state, HealthState::Unhealthy),
        "runtime should not be unhealthy after basic operations, got {:?}",
        report2.state
    );
}

#[test]
fn test_index_lifecycle() {
    let declared = ArtifactState::Declared;
    assert!(declared.can_rebuild(), "Declared should allow rebuilding");
    assert!(!declared.is_queryable(), "Declared should not be queryable");

    let building = ArtifactState::Building;
    assert!(!building.is_queryable(), "Building should not be queryable");
    assert!(
        !building.can_rebuild(),
        "Building should not allow rebuild while in progress"
    );

    let ready = ArtifactState::Ready;
    assert!(ready.is_queryable(), "Ready should be queryable");
    assert!(!ready.can_rebuild(), "Ready should not need rebuild");

    assert_eq!(ArtifactState::Declared.to_string(), "declared");
    assert_eq!(ArtifactState::Building.to_string(), "building");
    assert_eq!(ArtifactState::Ready.to_string(), "ready");

    assert_eq!(
        ArtifactState::from_build_state("ready", true),
        ArtifactState::Ready
    );
    assert_eq!(
        ArtifactState::from_build_state("ready", false),
        ArtifactState::Disabled
    );
    assert_eq!(
        ArtifactState::from_build_state("building", true),
        ArtifactState::Building
    );
    assert_eq!(
        ArtifactState::from_build_state("failed", true),
        ArtifactState::Failed
    );

    assert!(
        ArtifactState::Failed.can_rebuild(),
        "Failed state should allow rebuild"
    );
}

#[test]
fn test_checkpoint() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let native = NativeUseCases::new(&rt);

    for i in 0..10 {
        entity
            .create_row(CreateRowInput {
                collection: "ckpt_col".into(),
                fields: vec![("idx".into(), Value::Integer(i))],
                metadata: vec![],
                node_links: vec![],
                vector_links: vec![],
            })
            .unwrap();
    }

    let result = native.checkpoint();
    assert!(
        result.is_ok(),
        "checkpoint should succeed: {:?}",
        result.err()
    );
}

#[test]
fn test_multiple_collections() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let query = &rt;

    let collections: Vec<String> = (0..5).map(|i| format!("isolation_col_{i}")).collect();
    for (idx, col) in collections.iter().enumerate() {
        for j in 0..3 {
            entity
                .create_row(CreateRowInput {
                    collection: col.clone(),
                    fields: vec![
                        ("col_idx".into(), Value::Integer(idx as i64)),
                        ("row_idx".into(), Value::Integer(j)),
                    ],
                    metadata: vec![],
                    node_links: vec![],
                    vector_links: vec![],
                })
                .unwrap();
        }
    }

    for col in &collections {
        let result = query
            .execute(ExecuteQueryInput {
                query: format!("SELECT * FROM {col}"),
            })
            .expect("query should succeed");

        let count = result.result.records.len();
        assert_eq!(
            count, 3,
            "collection '{col}' should have exactly 3 rows, got {count}"
        );
    }
}

#[test]
fn test_large_batch_insert() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let catalog = &rt;

    let col = "batch_500";
    for i in 0..500 {
        entity
            .create_row(CreateRowInput {
                collection: col.into(),
                fields: vec![
                    ("idx".into(), Value::Integer(i)),
                    ("label".into(), Value::text(format!("row_{i}"))),
                ],
                metadata: vec![],
                node_links: vec![],
                vector_links: vec![],
            })
            .unwrap();
    }

    let stats = catalog.stats();
    assert!(
        stats.store.total_entities >= 500,
        "should have at least 500 entities after batch insert, got {}",
        stats.store.total_entities
    );

    let query = &rt;
    let result = query
        .execute(ExecuteQueryInput {
            query: format!("SELECT * FROM {col}"),
        })
        .expect("query after large batch should succeed");
    assert_eq!(
        result.result.records.len(),
        500,
        "should query back all 500 rows, got {}",
        result.result.records.len()
    );
}

#[test]
fn test_concurrent_read_after_write() {
    let rt = rt();
    let entity = EntityUseCases::new(&rt);
    let query = &rt;

    let col = "raw_consistency";

    for i in 0..20 {
        entity
            .create_row(CreateRowInput {
                collection: col.into(),
                fields: vec![("step".into(), Value::Integer(i))],
                metadata: vec![],
                node_links: vec![],
                vector_links: vec![],
            })
            .unwrap();

        let result = query
            .execute(ExecuteQueryInput {
                query: format!("SELECT * FROM {col}"),
            })
            .expect("immediate read-after-write should succeed");

        let count = result.result.records.len();
        assert_eq!(
            count,
            (i + 1) as usize,
            "after inserting row {i}, should see {} rows, got {count}",
            i + 1
        );
    }
}
