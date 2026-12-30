use crate::runtime_ext::RuntimeTestExt;
use crate::runtime_ext::{make_edge, make_node};
#[path = "../../support/mod.rs"]
mod support;

use reddb::RedDBRuntime;
use reddb_types::Value;
use std::collections::{BTreeMap, BTreeSet};
use support::PersistentDbPath;

const CREATE_FULL: &str = "CREATE GRAPH g WITH ANALYTICS (communities, components, centrality)";

fn build_two_clusters(rt: &RedDBRuntime) -> (Vec<String>, Vec<String>) {
    let a: Vec<String> = (1..=3)
        .map(|n| make_node(rt, "g", &format!("a{n}")))
        .collect();
    let b: Vec<String> = (1..=3)
        .map(|n| make_node(rt, "g", &format!("b{n}")))
        .collect();
    clique(rt, "g", &a);
    clique(rt, "g", &b);
    (a, b)
}

#[test]
fn acceptance_matrix_create_graph_with_analytics_and_select_each_view() {
    let db = PersistentDbPath::new("issue_800_acceptance_matrix");
    let rt = db.open_runtime();
    rt.exec(CREATE_FULL);
    build_two_clusters(&rt);
    let communities = run_view(&rt, "SELECT * FROM g.communities");
    assert_eq!(communities.columns, vec!["node_id", "community_id"]);
    assert_eq!(communities.records.len(), 6);
    let community_ids: BTreeSet<i64> = communities
        .records
        .iter()
        .map(|r| integer(r, "community_id"))
        .collect();
    assert_eq!(community_ids.len(), 2);
    let components = run_view(&rt, "SELECT * FROM g.components");
    assert_eq!(components.columns, vec!["node_id", "island_id"]);
    assert_eq!(components.records.len(), 6);
    let islands: BTreeSet<i64> = components
        .records
        .iter()
        .map(|r| integer(r, "island_id"))
        .collect();
    assert_eq!(islands.len(), 2);
    let centrality = run_view(&rt, "SELECT * FROM g.centrality");
    assert_eq!(centrality.columns, vec!["node_id", "score"]);
    assert_eq!(centrality.records.len(), 6);
    let sum: f64 = centrality.records.iter().map(|r| float(r, "score")).sum();
    assert!((sum - 1.0).abs() < 1e-9);
}

#[test]
fn views_recompute_on_demand_when_graph_changes() {
    let db = PersistentDbPath::new("issue_800_recompute");
    let rt = db.open_runtime();
    rt.exec(CREATE_FULL);
    let a: Vec<String> = (1..=3)
        .map(|n| make_node(&rt, "g", &format!("a{n}")))
        .collect();
    clique(&rt, "g", &a);

    let before = run_view(&rt, "SELECT * FROM g.components");
    assert_eq!(before.records.len(), 3);
    let islands_before: BTreeSet<i64> = before
        .records
        .iter()
        .map(|r| integer(r, "island_id"))
        .collect();
    assert_eq!(islands_before.len(), 1);
    let b: Vec<String> = (1..=2)
        .map(|n| make_node(&rt, "g", &format!("b{n}")))
        .collect();
    clique(&rt, "g", &b);

    let after = run_view(&rt, "SELECT * FROM g.components");
    assert_eq!(after.records.len(), 5);
    let islands_after: BTreeSet<i64> = after
        .records
        .iter()
        .map(|r| integer(r, "island_id"))
        .collect();
    assert_eq!(islands_after.len(), 2);
}

#[test]
fn analytics_config_survives_restart() {
    let db = PersistentDbPath::new("issue_800_durability");
    {
        let rt = db.open_runtime();
        rt.exec(
            "CREATE GRAPH g WITH ANALYTICS (communities (using = louvain, resolution = 1.5), components, centrality (using = pagerank, max_iterations = 100))",
        );
    }

    let rt = db.open_runtime();
    let contracts = rt.db().collection_contracts();
    let contract = contracts.iter().find(|c| c.name == "g").expect("");
    assert_eq!(contract.analytics_config.len(), 3);

    use reddb::catalog::AnalyticsOutput;
    let communities = contract
        .analytics_config
        .iter()
        .find(|v| v.output == AnalyticsOutput::Communities)
        .expect("");
    assert_eq!(communities.algorithm.as_deref(), Some("louvain"));
    assert_eq!(communities.resolution, Some(1.5));

    let centrality = contract
        .analytics_config
        .iter()
        .find(|v| v.output == AnalyticsOutput::Centrality)
        .expect("");
    assert_eq!(centrality.algorithm.as_deref(), Some("pagerank"));
    assert_eq!(centrality.max_iterations, Some(100));
    build_two_clusters(&rt);
    let components = run_view(&rt, "SELECT * FROM g.components");
    assert_eq!(components.columns, vec!["node_id", "island_id"]);
    assert_eq!(components.records.len(), 6);
}

#[test]
fn centrality_using_betweenness_selects_that_algorithm() {
    let db = PersistentDbPath::new("issue_800_using_betweenness");
    let rt = db.open_runtime();
    rt.exec("CREATE GRAPH g WITH ANALYTICS (centrality (using = betweenness))");
    let hub = make_node(&rt, "g", "hub");
    let leaves: Vec<String> = (1..=3)
        .map(|n| make_node(&rt, "g", &format!("l{n}")))
        .collect();
    for leaf in &leaves {
        make_edge(&rt, "g", &hub, leaf);
    }

    let view = run_view(&rt, "SELECT * FROM g.centrality");
    assert_eq!(view.columns, vec!["node_id", "score"]);
    let scores: BTreeMap<String, f64> = view
        .records
        .iter()
        .map(|r| (text(r, "node_id"), float(r, "score")))
        .collect();
    assert!(scores[&hub] > 0.0);
    for leaf in &leaves {
        assert!(scores[&hub] >= scores[leaf]);
    }
}

#[test]
fn analytics_views_never_appear_in_show_collections() {
    let db = PersistentDbPath::new("issue_800_show_collections");
    let rt = db.open_runtime();
    rt.exec(CREATE_FULL);

    let view_names = ["g.communities", "g.components", "g.centrality"];

    for sql in ["SHOW COLLECTIONS", "SHOW COLLECTIONS INCLUDING INTERNAL"] {
        let result = rt.exec(sql);
        let names: BTreeSet<String> = result
            .result
            .records
            .iter()
            .filter_map(|record| match record.get("name") {
                Some(Value::Text(name)) => Some(name.to_string()),
                _ => None,
            })
            .collect();
        assert!(names.contains("g"));
        for view in view_names {
            assert!(!names.contains(view));
        }
    }
}

#[test]
fn undeclared_output_is_a_clear_error() {
    let db = PersistentDbPath::new("issue_800_undeclared_output");
    let rt = db.open_runtime();
    rt.exec("CREATE GRAPH g WITH ANALYTICS (components)");
    make_node(&rt, "g", "x");

    let err = rt.exec_err("SELECT * FROM g.communities");
    let message = format!("{err:?}");
    assert!(message.contains("not enabled"));
}

fn run_view(rt: &RedDBRuntime, sql: &str) -> reddb::storage::query::UnifiedResult {
    let result = rt.exec(sql);
    assert_eq!(result.engine, "runtime-graph-analytics-view");
    result.result
}

fn integer(record: &reddb::storage::query::UnifiedRecord, column: &str) -> i64 {
    match record.get(column).expect("") {
        Value::Integer(n) => *n,
        other => panic!("{column} {other:?}"),
    }
}

fn float(record: &reddb::storage::query::UnifiedRecord, column: &str) -> f64 {
    match record.get(column).expect("") {
        Value::Float(f) => *f,
        other => panic!("{column} {other:?}"),
    }
}

fn text(record: &reddb::storage::query::UnifiedRecord, column: &str) -> String {
    match record.get(column).expect("") {
        Value::Text(s) => s.to_string(),
        other => panic!("{column} {other:?}"),
    }
}

fn clique(rt: &RedDBRuntime, collection: &str, nodes: &[String]) {
    for i in 0..nodes.len() {
        for j in (i + 1)..nodes.len() {
            make_edge(rt, collection, &nodes[i], &nodes[j]);
        }
    }
}
