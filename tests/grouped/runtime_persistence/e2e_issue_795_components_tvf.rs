#[path = "../../support/mod.rs"]
mod support;

use reddb::RedDBRuntime;
use reddb_types::Value;
use std::collections::{BTreeMap, BTreeSet};
use support::PersistentDbPath;

fn run_components(rt: &RedDBRuntime, graph: &str) -> BTreeMap<String, i64> {
    let sql = format!("SELECT * FROM components({graph})");
    let result = rt.execute_query(&sql).expect("components query");
    assert_eq!(
        result.engine, "runtime-graph-tvf",
        "components(...) must route through the TVF executor"
    );
    let unified = result.result;

    assert_eq!(
        unified.columns,
        vec!["node_id".to_string(), "island_id".to_string()],
        "columns must be node_id, island_id"
    );

    let mut map = BTreeMap::new();
    for rec in &unified.records {
        let node = match rec.get("node_id").expect("node_id present") {
            Value::Text(s) => s.to_string(),
            other => panic!("node_id should be Text, got {other:?}"),
        };
        let island = match rec.get("island_id").expect("island_id present") {
            Value::Integer(n) => *n,
            other => panic!("island_id should be Integer, got {other:?}"),
        };
        map.insert(node, island);
    }
    map
}

#[test]
fn components_tvf_two_disconnected_subgraphs() {
    let db = PersistentDbPath::new("issue_795_components_tvf");
    let rt = db.open_runtime();

    let n1 = make_node(&rt, "g", "1");
    let n2 = make_node(&rt, "g", "2");
    let n3 = make_node(&rt, "g", "3");
    let n4 = make_node(&rt, "g", "4");
    let n5 = make_node(&rt, "g", "5");

    make_edge(&rt, "g", &n1, &n2);
    make_edge(&rt, "g", &n2, &n3);
    make_edge(&rt, "g", &n4, &n5);

    let map = run_components(&rt, "g");

    assert_eq!(map.len(), 5, "all nodes assigned: {map:?}");

    let islands: BTreeSet<i64> = map.values().copied().collect();
    assert_eq!(islands.len(), 2, "expected two islands, got {islands:?}");

    assert_eq!(map[&n1], map[&n2]);
    assert_eq!(map[&n2], map[&n3]);
    assert_eq!(map[&n4], map[&n5]);
    assert_ne!(map[&n1], map[&n4]);

    let map2 = run_components(&rt, "g");
    assert_eq!(map, map2, "components must be deterministic across runs");
}

fn make_node(rt: &RedDBRuntime, collection: &str, label: &str) -> String {
    rt.execute_query(&format!(
        "INSERT INTO {collection} NODE (label, node_type) VALUES ('{label}', 'Host')"
    ))
    .unwrap_or_else(|err| panic!("insert node {label}: {err:?}"));
    graph_node_id(rt, collection, label)
}

fn make_edge(rt: &RedDBRuntime, collection: &str, from: &str, to: &str) {
    rt.execute_query(&format!(
        "INSERT INTO {collection} EDGE (label, from, to, weight) VALUES ('connects', {from}, {to}, 1.0)"
    ))
    .unwrap_or_else(|err| panic!("insert edge {from}->{to}: {err:?}"));
}

fn graph_node_id(rt: &RedDBRuntime, collection: &str, label: &str) -> String {
    use reddb::storage::EntityKind;
    rt.db()
        .store()
        .get_collection(collection)
        .unwrap_or_else(|| panic!("collection '{collection}' should exist"))
        .query_all(|_| true)
        .into_iter()
        .find_map(|entity| match &entity.kind {
            EntityKind::GraphNode(node) if node.label == label => Some(entity.id.raw().to_string()),
            _ => None,
        })
        .unwrap_or_else(|| panic!("graph node '{label}' not found in '{collection}'"))
}
