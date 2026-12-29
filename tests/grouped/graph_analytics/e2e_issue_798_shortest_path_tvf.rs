#[path = "../../support/mod.rs"]
mod support;

use reddb::RedDBRuntime;
use reddb_types::Value;
use support::PersistentDbPath;

#[derive(Debug, PartialEq)]
struct PathRow {
    hop: i64,
    node_id: String,
    cumulative_weight: f64,
}

fn run_shortest_path(rt: &RedDBRuntime, sql: &str) -> Vec<PathRow> {
    let result = rt.execute_query(sql).expect("shortest_path query");
    assert_eq!(
        result.engine, "runtime-graph-tvf",
        "shortest_path(...) must route through the TVF executor"
    );
    let unified = result.result;

    assert_eq!(
        unified.columns,
        vec![
            "hop".to_string(),
            "node_id".to_string(),
            "cumulative_weight".to_string()
        ],
        "columns must be hop, node_id, cumulative_weight"
    );

    unified
        .records
        .iter()
        .map(|rec| {
            let hop = match rec.get("hop").expect("hop present") {
                Value::Integer(n) => *n,
                other => panic!("hop should be Integer, got {other:?}"),
            };
            let node_id = match rec.get("node_id").expect("node_id present") {
                Value::Text(s) => s.to_string(),
                other => panic!("node_id should be Text, got {other:?}"),
            };
            let cumulative_weight = match rec.get("cumulative_weight").expect("weight present") {
                Value::Float(w) => *w,
                Value::Integer(w) => *w as f64,
                other => panic!("cumulative_weight should be Float, got {other:?}"),
            };
            PathRow {
                hop,
                node_id,
                cumulative_weight,
            }
        })
        .collect()
}

#[test]
fn shortest_path_tvf_returns_ordered_path_rows() {
    let db = PersistentDbPath::new("issue_798_shortest_path_tvf");
    let rt = db.open_runtime();

    let a = make_node(&rt, "g", "a");
    let b = make_node(&rt, "g", "b");
    let c = make_node(&rt, "g", "c");
    let d = make_node(&rt, "g", "d");
    make_edge(&rt, "g", &a, &b, 1.0);
    make_edge(&rt, "g", &a, &c, 4.0);
    make_edge(&rt, "g", &b, &c, 1.0);
    make_edge(&rt, "g", &c, &d, 1.0);
    make_edge(&rt, "g", &b, &d, 5.0);

    let rows = run_shortest_path(
        &rt,
        &format!("SELECT * FROM shortest_path(g, src => {a}, dst => {d})"),
    );

    let route: Vec<String> = rows.iter().map(|r| r.node_id.clone()).collect();
    assert_eq!(route, vec![a.clone(), b.clone(), c.clone(), d.clone()]);
    let hops: Vec<i64> = rows.iter().map(|r| r.hop).collect();
    assert_eq!(
        hops,
        vec![0, 1, 2, 3],
        "hop indices are 0-based and ordered"
    );

    assert_eq!(rows[0].cumulative_weight, 0.0);
    assert_eq!(rows[1].cumulative_weight, 1.0);
    assert_eq!(rows[2].cumulative_weight, 2.0);
    assert_eq!(rows[3].cumulative_weight, 3.0, "total path weight");

    let rows2 = run_shortest_path(
        &rt,
        &format!("SELECT * FROM shortest_path(g, src => {a}, dst => {d})"),
    );
    assert_eq!(
        rows, rows2,
        "shortest_path must be deterministic across runs"
    );
}

#[test]
fn shortest_path_tvf_unreachable_pair_returns_zero_rows() {
    let db = PersistentDbPath::new("issue_798_shortest_path_unreachable");
    let rt = db.open_runtime();

    let a = make_node(&rt, "g", "a");
    let b = make_node(&rt, "g", "b");
    let c = make_node(&rt, "g", "c");
    let d = make_node(&rt, "g", "d");
    make_edge(&rt, "g", &a, &b, 1.0);
    make_edge(&rt, "g", &c, &d, 1.0);

    let rows = run_shortest_path(
        &rt,
        &format!("SELECT * FROM shortest_path(g, src => {a}, dst => {d})"),
    );
    assert!(rows.is_empty(), "unreachable pair yields empty result set");
}

#[test]
fn shortest_path_tvf_max_hops_caps_the_route() {
    let db = PersistentDbPath::new("issue_798_shortest_path_max_hops");
    let rt = db.open_runtime();

    let a = make_node(&rt, "g", "a");
    let b = make_node(&rt, "g", "b");
    let c = make_node(&rt, "g", "c");
    let d = make_node(&rt, "g", "d");
    make_edge(&rt, "g", &a, &b, 1.0);
    make_edge(&rt, "g", &b, &c, 1.0);
    make_edge(&rt, "g", &c, &d, 1.0);
    make_edge(&rt, "g", &a, &d, 10.0);

    let unbounded = run_shortest_path(
        &rt,
        &format!("SELECT * FROM shortest_path(g, src => {a}, dst => {d})"),
    );
    assert_eq!(unbounded.len(), 4);
    assert_eq!(unbounded.last().unwrap().cumulative_weight, 3.0);

    let capped = run_shortest_path(
        &rt,
        &format!("SELECT * FROM shortest_path(g, src => {a}, dst => {d}, max_hops => 1)"),
    );
    assert_eq!(capped.len(), 2, "source + destination only");
    assert_eq!(capped[0].node_id, a);
    assert_eq!(capped[1].node_id, d);
    assert_eq!(capped.last().unwrap().cumulative_weight, 10.0);
}

fn make_node(rt: &RedDBRuntime, collection: &str, label: &str) -> String {
    rt.execute_query(&format!(
        "INSERT INTO {collection} NODE (label, node_type) VALUES ('{label}', 'Host')"
    ))
    .unwrap_or_else(|err| panic!("insert node {label}: {err:?}"));
    graph_node_id(rt, collection, label)
}

fn make_edge(rt: &RedDBRuntime, collection: &str, from: &str, to: &str, weight: f64) {
    rt.execute_query(&format!(
        "INSERT INTO {collection} EDGE (label, from, to, weight) VALUES ('connects', {from}, {to}, {weight})"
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
