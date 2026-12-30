use crate::runtime_ext::{make_edge, make_node};
#[path = "../../support/mod.rs"]
mod support;

use reddb::RedDBRuntime;
use reddb_types::Value;
use std::collections::{BTreeMap, BTreeSet};
use support::PersistentDbPath;

fn run_components(rt: &RedDBRuntime, graph: &str) -> BTreeMap<String, i64> {
    let sql = format!("SELECT * FROM components({graph})");
    let result = rt.execute_query(&sql).expect("");
    assert_eq!(result.engine, "runtime-graph-tvf");
    let unified = result.result;
    assert_eq!(
        unified.columns,
        vec!["node_id".to_string(), "island_id".to_string()]
    );

    let mut map = BTreeMap::new();
    for rec in &unified.records {
        let node = match rec.get("node_id").expect("") {
            Value::Text(s) => s.to_string(),
            other => panic!("{other:?}"),
        };
        let island = match rec.get("island_id").expect("") {
            Value::Integer(n) => *n,
            other => panic!("{other:?}"),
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
    assert_eq!(map.len(), 5);
    let islands: BTreeSet<i64> = map.values().copied().collect();
    assert_eq!(islands.len(), 2);
    assert_eq!(map[&n1], map[&n2]);
    assert_eq!(map[&n2], map[&n3]);
    assert_eq!(map[&n4], map[&n5]);
    assert_ne!(map[&n1], map[&n4]);
    let map2 = run_components(&rt, "g");
    assert_eq!(map, map2);
}
