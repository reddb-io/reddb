#[path = "../../support/mod.rs"]
mod support;

use reddb::application::topology_collections as topo;
use reddb::catalog::CollectionModel;
use reddb::RedDBRuntime;
use support::PersistentDbPath;

fn member(addr: &str, role: topo::MemberRole, healthy: bool, lsn: u64) -> topo::ClusterMember {
    topo::ClusterMember {
        addr: addr.to_string(),
        region: "us-east-1".to_string(),
        role,
        healthy,
        last_applied_lsn: lsn,
    }
}

fn three_node_cluster() -> Vec<topo::ClusterMember> {
    vec![
        member("primary:5050", topo::MemberRole::Primary, true, 100),
        member("replica-a:5050", topo::MemberRole::Replica, true, 95),
        member("replica-b:5050", topo::MemberRole::Replica, false, 40),
    ]
}

fn topology_contract_outputs(rt: &RedDBRuntime) -> Option<Vec<String>> {
    rt.db()
        .collection_contracts()
        .into_iter()
        .find(|c| c.name == topo::CLUSTER)
        .map(|c| {
            assert_eq!(c.declared_model, CollectionModel::GRAPH);
            let mut outputs: Vec<String> = c
                .analytics_config
                .iter()
                .map(|view| view.output.as_str().to_string())
                .collect();
            outputs.sort();
            outputs
        })
}

#[test]
fn topology_collection_bootstrapped_with_analytics_and_survives_restart() {
    let db = PersistentDbPath::new("issue_803_bootstrap");
    {
        let rt = db.open_runtime();
        assert!(rt.db().store().get_collection(topo::CLUSTER).is_some());
        let outputs = topology_contract_outputs(&rt).expect("");
        assert_eq!(
            outputs,
            vec![
                "centrality".to_string(),
                "communities".to_string(),
                "components".to_string()
            ]
        );
    }
    let rt = db.open_runtime();
    assert!(rt.db().store().get_collection(topo::CLUSTER).is_some());
    let outputs = topology_contract_outputs(&rt).expect("");
    assert_eq!(outputs.len(), 3);
}

#[test]
fn unreachable_replica_lands_on_its_own_island() {
    let db = PersistentDbPath::new("issue_803_island");
    let rt = db.open_runtime();

    let outcome = topo::refresh(&rt, &three_node_cluster()).expect("");
    assert!(outcome.changed);

    let doc = topo::build_graph_doc(&rt, outcome.cache_status(), false).expect("");
    assert_eq!(doc.nodes.len(), 3);
    let primary = doc.nodes.iter().find(|n| n.id == "primary:5050").expect("");
    assert_eq!(primary.kind, "primary");
    let replica_a = doc
        .nodes
        .iter()
        .find(|n| n.id == "replica-a:5050")
        .expect("");
    assert!(replica_a.healthy);
    let replica_b = doc
        .nodes
        .iter()
        .find(|n| n.id == "replica-b:5050")
        .expect("");
    assert!(!replica_b.healthy);
    assert_eq!(doc.edges.len(), 1);
    let edge = &doc.edges[0];
    assert_eq!(edge.source, "primary:5050");
    assert_eq!(edge.target, "replica-a:5050");
    assert_eq!(edge.kind, "replicates_to");
    assert_eq!(edge.weight, 1.0);
    assert_eq!(edge.lag_lsn, 5);
    assert_eq!(primary.island_id, replica_a.island_id);
    assert_ne!(primary.island_id, replica_b.island_id);
    assert_eq!(doc.metadata.island_count, 2);
}

#[test]
fn aggregated_document_matches_prd_794_schema() {
    let db = PersistentDbPath::new("issue_803_schema");
    let rt = db.open_runtime();
    let outcome = topo::refresh(&rt, &three_node_cluster()).expect("");
    let doc = topo::build_graph_doc(&rt, outcome.cache_status(), true).expect("");
    let json = doc.to_json();

    let obj = json.as_object().expect("");
    let mut top_keys: Vec<&str> = obj.keys().map(|k| k.as_str()).collect();
    top_keys.sort();
    assert_eq!(top_keys, vec!["edges", "groups", "metadata", "nodes"]);

    let node = json["nodes"].as_array().expect("")[0]
        .as_object()
        .expect("");
    let mut node_keys: Vec<&str> = node.keys().map(|k| k.as_str()).collect();
    node_keys.sort();
    assert_eq!(
        node_keys,
        vec![
            "community_id",
            "healthy",
            "hint",
            "id",
            "island_id",
            "kind",
            "lsn",
            "region"
        ]
    );
    let hint = node["hint"].as_object().expect("");
    let mut hint_keys: Vec<&str> = hint.keys().map(|k| k.as_str()).collect();
    hint_keys.sort();
    assert_eq!(hint_keys, vec!["x", "y"]);
    for axis in ["x", "y"] {
        let v = hint[axis].as_f64().expect("");
        assert!((0.0..=1.0).contains(&v));
    }

    let edge = json["edges"].as_array().expect("")[0]
        .as_object()
        .expect("");
    let mut edge_keys: Vec<&str> = edge.keys().map(|k| k.as_str()).collect();
    edge_keys.sort();
    assert_eq!(
        edge_keys,
        vec!["kind", "lag_lsn", "source", "target", "weight"]
    );

    let group = json["groups"].as_array().expect("")[0]
        .as_object()
        .expect("");
    let mut group_keys: Vec<&str> = group.keys().map(|k| k.as_str()).collect();
    group_keys.sort();
    assert_eq!(group_keys, vec!["community_id", "members"]);

    let metadata = json["metadata"].as_object().expect("");
    let mut meta_keys: Vec<&str> = metadata.keys().map(|k| k.as_str()).collect();
    meta_keys.sort();
    assert_eq!(
        meta_keys,
        vec![
            "cache_status",
            "computed_at",
            "edge_count",
            "graph_version",
            "island_count",
            "node_count"
        ]
    );
}

#[test]
fn mutation_advances_version_and_no_op_is_a_cache_hit() {
    let db = PersistentDbPath::new("issue_803_versioning");
    let rt = db.open_runtime();

    let first = topo::refresh(&rt, &three_node_cluster()).expect("");
    assert!(first.changed);
    assert_eq!(first.graph_version, 1);
    assert_eq!(first.cache_status(), "cold");
    let again = topo::refresh(&rt, &three_node_cluster()).expect("");
    assert!(!again.changed);
    assert_eq!(again.graph_version, 1);
    assert_eq!(again.cache_status(), "hit");
    let mut mutated = three_node_cluster();
    mutated[1].last_applied_lsn = 70;
    let third = topo::refresh(&rt, &mutated).expect("");
    assert!(third.changed);
    assert!(third.graph_version > first.graph_version);
    assert!(third.computed_at >= first.computed_at);
    assert_eq!(third.cache_status(), "cold");
    let doc = topo::build_graph_doc(&rt, third.cache_status(), false).expect("");
    let edge = doc
        .edges
        .iter()
        .find(|e| e.target == "replica-a:5050")
        .expect("");
    assert_eq!(edge.lag_lsn, 30);
}
