use crate::runtime_ext::{make_edge, make_node};
#[path = "../../support/mod.rs"]
mod support;

use reddb::RedDBRuntime;
use reddb_types::Value;
use std::collections::BTreeMap;
use support::PersistentDbPath;

fn run_centrality(rt: &RedDBRuntime, sql: &str) -> BTreeMap<String, f64> {
    let result = rt.execute_query(sql).expect("");
    assert_eq!(result.engine, "runtime-graph-tvf");
    let unified = result.result;
    assert_eq!(
        unified.columns,
        vec!["node_id".to_string(), "score".to_string()]
    );

    let mut map = BTreeMap::new();
    for rec in &unified.records {
        let node = match rec.get("node_id").expect("") {
            Value::Text(s) => s.to_string(),
            other => panic!("{other:?}"),
        };
        let score = match rec.get("score").expect("") {
            Value::Float(f) => *f,
            other => panic!("{other:?}"),
        };
        map.insert(node, score);
    }
    map
}

fn build_graph(rt: &RedDBRuntime) -> (String, Vec<String>) {
    let hub = make_node(rt, "g", "hub");
    let leaves: Vec<String> = (1..=3)
        .map(|n| make_node(rt, "g", &format!("leaf{n}")))
        .collect();
    for leaf in &leaves {
        make_edge(rt, "g", &hub, leaf);
    }
    make_edge(rt, "g", &leaves[0], &leaves[1]);
    (hub, leaves)
}

#[test]
fn betweenness_tvf_ranks_hub_highest() {
    let db = PersistentDbPath::new("issue_797_betweenness_tvf");
    let rt = db.open_runtime();
    let (hub, leaves) = build_graph(&rt);
    let map = run_centrality(&rt, "SELECT * FROM betweenness(g)");
    assert_eq!(map.len(), 4);
    for leaf in &leaves {
        assert!(map[&hub] >= map[leaf]);
    }
    assert!(map[&hub] > 0.0);
    assert!(map[&leaves[2]].abs() < 1e-9);
    assert_eq!(map, run_centrality(&rt, "SELECT * FROM betweenness(g)"));
}

#[test]
fn eigenvector_tvf_ranks_hub_highest_and_is_normalised() {
    let db = PersistentDbPath::new("issue_797_eigenvector_tvf");
    let rt = db.open_runtime();
    let (hub, leaves) = build_graph(&rt);
    let map = run_centrality(
        &rt,
        "SELECT * FROM eigenvector(g, max_iterations => 200, tolerance => 0.0000001)",
    );
    assert_eq!(map.len(), 4);
    for leaf in &leaves {
        assert!(map[&hub] >= map[leaf]);
    }
    let sumsq: f64 = map.values().map(|v| v * v).sum();
    assert!((sumsq - 1.0).abs() < 1e-6);

    assert_eq!(
        map,
        run_centrality(
            &rt,
            "SELECT * FROM eigenvector(g, max_iterations => 200, tolerance => 0.0000001)"
        )
    );
}

#[test]
fn pagerank_tvf_ranks_hub_highest_and_sums_to_one() {
    let db = PersistentDbPath::new("issue_797_pagerank_tvf");
    let rt = db.open_runtime();
    let (hub, leaves) = build_graph(&rt);
    let map = run_centrality(&rt, "SELECT * FROM pagerank(g)");
    assert_eq!(map.len(), 4);
    for leaf in &leaves {
        assert!(map[&hub] >= map[leaf]);
    }
    let sum: f64 = map.values().sum();
    assert!((sum - 1.0).abs() < 1e-9);
    let map2 = run_centrality(
        &rt,
        "SELECT * FROM pagerank(g, damping => 0.85, max_iterations => 100)",
    );
    let sum2: f64 = map2.values().sum();
    assert!((sum2 - 1.0).abs() < 1e-9);
    assert!(map2[&hub] >= map2[&leaves[2]]);
}

#[test]
fn centrality_family_produces_distinct_sensible_rankings() {
    let db = PersistentDbPath::new("issue_797_centrality_family");
    let rt = db.open_runtime();
    let (hub, _leaves) = build_graph(&rt);

    let bet = run_centrality(&rt, "SELECT * FROM betweenness(g)");
    let eig = run_centrality(&rt, "SELECT * FROM eigenvector(g)");
    let pr = run_centrality(&rt, "SELECT * FROM pagerank(g)");
    let top = |m: &BTreeMap<String, f64>| -> String {
        m.iter()
            .max_by(|a, b| a.1.partial_cmp(b.1).unwrap())
            .map(|(k, _)| k.clone())
            .unwrap()
    };
    assert_eq!(top(&bet), hub);
    assert_eq!(top(&eig), hub);
    assert_eq!(top(&pr), hub);
    assert_ne!(
        bet.values().cloned().collect::<Vec<_>>(),
        pr.values().cloned().collect::<Vec<_>>()
    );
    assert_ne!(
        eig.values().cloned().collect::<Vec<_>>(),
        pr.values().cloned().collect::<Vec<_>>()
    );
}
