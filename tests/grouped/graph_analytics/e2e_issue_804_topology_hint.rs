#[path = "../../support/mod.rs"]
mod support;

use reddb::application::topology_collections as topo;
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

fn cluster() -> Vec<topo::ClusterMember> {
    vec![
        member("primary:5050", topo::MemberRole::Primary, true, 100),
        member("replica-a:5050", topo::MemberRole::Replica, true, 95),
        member("replica-b:5050", topo::MemberRole::Replica, true, 90),
        member("replica-c:5050", topo::MemberRole::Replica, false, 40),
    ]
}

#[test]
fn hint_is_surfaced_per_node_and_normalised() {
    let db = PersistentDbPath::new("issue_804_surface");
    let rt = db.open_runtime();
    let outcome = topo::refresh(&rt, &cluster()).expect("");
    let doc = topo::build_graph_doc(&rt, outcome.cache_status(), true).expect("");

    assert_eq!(doc.nodes.len(), 4);
    for node in &doc.nodes {
        let hint = node.hint.unwrap_or_else(|| panic!("{}", node.id));
        assert!((0.0..=1.0).contains(&hint.x) && (0.0..=1.0).contains(&hint.y));
    }
    let json = doc.to_json();
    let node0 = json["nodes"].as_array().expect("")[0]
        .as_object()
        .expect("");
    assert!(node0.contains_key("hint"));
}

#[test]
fn identical_cluster_across_reload_yields_identical_hints() {
    let db = PersistentDbPath::new("issue_804_determinism");

    let first: Vec<(String, (f64, f64))> = {
        let rt = db.open_runtime();
        let outcome = topo::refresh(&rt, &cluster()).expect("");
        let doc = topo::build_graph_doc(&rt, outcome.cache_status(), true).expect("");
        doc.nodes
            .iter()
            .map(|n| {
                let h = n.hint.expect("");
                (n.id.clone(), (h.x, h.y))
            })
            .collect()
    };
    let rt = db.open_runtime();
    let outcome = topo::refresh(&rt, &cluster()).expect("");
    let doc = topo::build_graph_doc(&rt, outcome.cache_status(), true).expect("");
    let second: Vec<(String, (f64, f64))> = doc
        .nodes
        .iter()
        .map(|n| {
            let h = n.hint.expect("");
            (n.id.clone(), (h.x, h.y))
        })
        .collect();

    assert_eq!(first, second);
}

#[test]
fn hint_is_optional_and_omitted_when_disabled() {
    let db = PersistentDbPath::new("issue_804_optional");
    let rt = db.open_runtime();
    let outcome = topo::refresh(&rt, &cluster()).expect("");
    let doc = topo::build_graph_doc(&rt, outcome.cache_status(), false).expect("");

    assert!(doc.nodes.iter().all(|n| n.hint.is_none()));

    let json = doc.to_json();
    for node in json["nodes"].as_array().expect("") {
        let obj = node.as_object().expect("");
        assert!(!obj.contains_key("hint"));
    }
}
