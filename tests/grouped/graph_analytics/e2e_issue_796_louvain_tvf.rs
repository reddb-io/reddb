use crate::runtime_ext::{graph_node_id, make_edge, make_node};
#[path = "../../support/mod.rs"]
mod support;

use reddb::RedDBRuntime;
use reddb_types::Value;
use std::collections::{BTreeMap, BTreeSet};
use support::PersistentDbPath;

fn run_louvain(rt: &RedDBRuntime, sql: &str) -> BTreeMap<String, i64> {
    let result = rt.execute_query(sql).expect("louvain query");
    assert_eq!(
        result.engine, "runtime-graph-tvf",
        "louvain(...) must route through the TVF executor"
    );
    let unified = result.result;
    assert_eq!(
        unified.columns,
        vec!["node_id".to_string(), "community_id".to_string()],
        "columns must be node_id, community_id"
    );

    let mut map = BTreeMap::new();
    for rec in &unified.records {
        let node = match rec.get("node_id").expect("node_id present") {
            Value::Text(s) => s.to_string(),
            other => panic!("node_id should be Text, got {other:?}"),
        };
        let community = match rec.get("community_id").expect("community_id present") {
            Value::Integer(n) => *n,
            other => panic!("community_id should be Integer, got {other:?}"),
        };
        map.insert(node, community);
    }
    map
}

#[test]
fn louvain_tvf_recovers_two_communities() {
    let db = PersistentDbPath::new("issue_796_louvain_tvf");
    let rt = db.open_runtime();
    let ids: Vec<String> = (1..=8)
        .map(|n| make_node(&rt, "g", &n.to_string()))
        .collect();
    let a = &ids[0..4];
    let b = &ids[4..8];
    clique(&rt, "g", a);
    clique(&rt, "g", b);
    make_edge(&rt, "g", &a[3], &b[0]);
    let map = run_louvain(&rt, "SELECT * FROM louvain(g)");
    assert_eq!(map.len(), 8, "all nodes assigned: {map:?}");
    let communities: BTreeSet<i64> = map.values().copied().collect();
    assert_eq!(
        communities.len(),
        2,
        "expected two communities, got {communities:?}"
    );
    for n in &a[1..] {
        assert_eq!(map[n], map[&a[0]], "cluster A coheres");
    }
    for n in &b[1..] {
        assert_eq!(map[n], map[&b[0]], "cluster B coheres");
    }
    assert_ne!(map[&a[0]], map[&b[0]], "the two clusters are distinct");
    let map2 = run_louvain(&rt, "SELECT * FROM louvain(g)");
    assert_eq!(map, map2, "louvain must be deterministic across runs");
}

#[test]
fn louvain_tvf_accepts_resolution_named_arg() {
    let db = PersistentDbPath::new("issue_796_louvain_resolution");
    let rt = db.open_runtime();
    let ids: Vec<String> = (1..=8)
        .map(|n| make_node(&rt, "g", &n.to_string()))
        .collect();
    let a = &ids[0..4];
    let b = &ids[4..8];
    clique(&rt, "g", a);
    clique(&rt, "g", b);
    make_edge(&rt, "g", &a[3], &b[0]);
    let map = run_louvain(&rt, "SELECT * FROM louvain(g, resolution => 1.0)");
    assert_eq!(map.len(), 8);
    let communities: BTreeSet<i64> = map.values().copied().collect();
    assert_eq!(communities.len(), 2, "two communities at resolution 1.0");
    assert_ne!(map[&a[0]], map[&b[0]]);
}

fn clique(rt: &RedDBRuntime, collection: &str, nodes: &[String]) {
    for i in 0..nodes.len() {
        for j in (i + 1)..nodes.len() {
            make_edge(rt, collection, &nodes[i], &nodes[j]);
        }
    }
}
