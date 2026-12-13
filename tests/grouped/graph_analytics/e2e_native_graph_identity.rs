use crate::support::{exec, in_memory_runtime};
use reddb::application::VcsUseCases;
use reddb::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use reddb::runtime::{RuntimeGraphDirection, RuntimeGraphPathAlgorithm, RuntimeGraphProjection};
use reddb::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

fn fixture(rt: &RedDBRuntime) -> String {
    for sql in [
        "SET CONFIG runtime.result_cache.enabled = false",
        "INSERT INTO links NODE (label,node_type,score) VALUES ('alice','Person',0)",
        "INSERT INTO links NODE (label,node_type,score) VALUES ('bob','Person',1)",
        "INSERT INTO links EDGE (label,from,to,visible) VALUES ('step','alice','bob',true)",
    ] {
        exec(rt, sql);
    }
    VcsUseCases::new(rt)
        .set_versioned("links", true)
        .expect("versioning");
    node_id(rt, "bob")
}

fn node_id(rt: &RedDBRuntime, label: &str) -> String {
    exec(rt, &format!("GRAPH PROPERTIES '{label}'"))
        .result
        .records[0]
        .get("node_id")
        .expect("node id")
        .as_text()
        .expect("text id")
        .to_string()
}

fn labels(rt: &RedDBRuntime, query: &str) -> Vec<String> {
    let mut out: Vec<_> = exec(rt, query)
        .result
        .records
        .iter()
        .map(|r| {
            r.get("label")
                .expect("label")
                .as_text()
                .expect("text label")
                .to_string()
        })
        .collect();
    out.sort();
    out
}

fn assert_native(rt: &RedDBRuntime, rid: &str, score: i64, node_type: &str) {
    for query in [
        "GRAPH NEIGHBORHOOD 'alice' DEPTH 2",
        "GRAPH TRAVERSE FROM 'alice' STRATEGY bfs DIRECTION outgoing MAX_DEPTH 2",
    ] {
        assert_eq!(labels(rt, query), ["alice", "bob"], "{query}");
    }
    let path = exec(
        rt,
        &format!("GRAPH SHORTEST_PATH 'alice' TO '{rid}' ALGORITHM dijkstra"),
    );
    assert_eq!(
        path.result.records[0].get("path_found"),
        Some(&Value::Boolean(true))
    );
    assert_eq!(
        path.result.records[0].get("hop_count"),
        Some(&Value::Integer(1))
    );

    let source = node_id(rt, "alice");
    let indexed = rt
        .graph_bidirectional_shortest_path(
            &source,
            rid,
            RuntimeGraphDirection::Outgoing,
            None,
            None,
        )
        .expect("indexed shortest path")
        .path
        .expect("visible version");
    assert_eq!(indexed.nodes[1].id, rid);
    assert_eq!(indexed.nodes[1].node_type, node_type.to_ascii_lowercase());
    assert_eq!(indexed.hop_count, 1);

    let props = exec(rt, "GRAPH PROPERTIES 'bob'");
    assert_eq!(props.result.records.len(), 1);
    assert_eq!(
        props.result.records[0].get("node_id"),
        Some(&Value::text(rid))
    );
    assert_eq!(
        props.result.records[0].get("score"),
        Some(&Value::Integer(score))
    );
    assert_eq!(
        props.result.records[0].get("node_type"),
        Some(&Value::text(node_type))
    );

    let components = exec(rt, "SELECT * FROM components(links)");
    assert_eq!(components.result.records.len(), 2);
    assert_eq!(
        components.result.records[0].get("island_id"),
        components.result.records[1].get("island_id")
    );
    assert!(components
        .result
        .records
        .iter()
        .any(|r| r.get("node_id") == Some(&Value::text(rid))));
}

#[test]
fn native_graph_paths_and_properties_survive_versioning_and_reopen() {
    let dir = tempfile::tempdir().expect("directory");
    let path = dir.path().join("graph.rdb");
    let rid;
    {
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("runtime");
        rid = fixture(&rt);
        rt.db()
            .store()
            .get_collection("links")
            .expect("links")
            .force_seal()
            .expect("seal");
        exec(&rt, "BEGIN");
        exec(
            &rt,
            "UPDATE links NODES SET score=2,node_type='UpdatedPerson' WHERE label='bob'",
        );
        assert_native(&rt, &rid, 2, "UpdatedPerson");
        exec(&rt, "SAVEPOINT changed");
        exec(&rt, "UPDATE links NODES SET score=3 WHERE label='bob'");
        assert_native(&rt, &rid, 3, "UpdatedPerson");
        exec(&rt, "ROLLBACK TO SAVEPOINT changed");
        assert_native(&rt, &rid, 2, "UpdatedPerson");
        exec(&rt, "COMMIT");
        assert_native(&rt, &rid, 2, "UpdatedPerson");
    }
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("reopen");
    exec(&rt, "SET CONFIG runtime.result_cache.enabled = false");
    assert_native(&rt, &rid, 2, "UpdatedPerson");
    exec(&rt, "BEGIN");
    exec(&rt, "DELETE FROM links WHERE label='bob'");
    assert_eq!(labels(&rt, "GRAPH NEIGHBORHOOD 'alice' DEPTH 2"), ["alice"]);
    assert!(rt.execute_query("GRAPH PROPERTIES 'bob'").is_err());
    exec(&rt, "ROLLBACK");
    assert_native(&rt, &rid, 2, "UpdatedPerson");
}

#[test]
fn native_graph_rls_matches_pattern_visibility() {
    let rt = in_memory_runtime();
    let rid = fixture(&rt);
    for sql in [
        "UPDATE links NODES SET score=2 WHERE label='bob'",
        "CREATE POLICY nodes ON NODES OF links USING (properties.score < 2)",
        "CREATE POLICY edges ON EDGES OF links USING (properties.visible = true)",
        "ALTER TABLE links ENABLE ROW LEVEL SECURITY",
    ] {
        exec(&rt, sql);
    }
    assert_eq!(labels(&rt, "GRAPH NEIGHBORHOOD 'alice' DEPTH 2"), ["alice"]);
    assert!(
        rt.execute_query("GRAPH PROPERTIES 'bob'").is_err(),
        "denied properties"
    );
    assert_eq!(
        exec(&rt, "SELECT * FROM components(links)")
            .result
            .records
            .len(),
        1
    );
    let source = node_id(&rt, "alice");
    let query = format!("GRAPH SHORTEST_PATH '{source}' TO '{rid}' ALGORITHM bidirectional_bfs");
    assert!(rt.execute_query(&query).is_err(), "denied endpoint");

    exec(&rt, "DROP POLICY nodes ON links");
    exec(&rt, "CREATE POLICY nodes ON NODES OF links USING (true)");
    assert_native(&rt, &rid, 2, "Person");

    exec(&rt, "DROP POLICY edges ON links");
    exec(&rt, "CREATE POLICY edges ON EDGES OF links USING (false)");
    assert_eq!(labels(&rt, "GRAPH NEIGHBORHOOD 'alice' DEPTH 2"), ["alice"]);
    assert_eq!(
        exec(&rt, &query).result.records[0].get("path_found"),
        Some(&Value::Boolean(false))
    );
}

#[test]
fn native_graph_api_installs_snapshot_and_preserves_projection() {
    let rt = in_memory_runtime();
    let rid = fixture(&rt);
    exec(
        &rt,
        "UPDATE links NODES SET node_type='UpdatedPerson',score=2 WHERE label='bob'",
    );
    let neighborhood = rt
        .graph_neighborhood("alice", RuntimeGraphDirection::Outgoing, 2, None, None)
        .expect("native API");
    assert_eq!(neighborhood.nodes.len(), 2, "one visible version per node");
    assert!(neighborhood.nodes.iter().any(|n| n.node.id == rid));

    let proj = RuntimeGraphProjection {
        node_labels: Some(vec!["alice".into(), "bob".into()]),
        node_types: Some(vec!["Person".into()]),
        edge_labels: Some(vec!["step".into()]),
    };
    let projected = rt
        .graph_neighborhood(
            "alice",
            RuntimeGraphDirection::Outgoing,
            2,
            None,
            Some(proj),
        )
        .expect("projection");
    assert_eq!(
        projected.nodes.len(),
        1,
        "updated node no longer matches type projection"
    );
    assert!(projected.edges.is_empty());

    let edge_proj = RuntimeGraphProjection {
        edge_labels: Some(vec!["other".into()]),
        ..Default::default()
    };
    let projected = rt
        .graph_neighborhood(
            "alice",
            RuntimeGraphDirection::Outgoing,
            2,
            None,
            Some(edge_proj),
        )
        .expect("edge projection");
    assert_eq!(projected.nodes.len(), 1);
}

#[test]
fn native_graph_uses_transaction_snapshot_for_properties_and_paths() {
    struct ConnectionScope;
    impl Drop for ConnectionScope {
        fn drop(&mut self) {
            clear_current_connection_id();
        }
    }
    let _scope = ConnectionScope;
    let rt = in_memory_runtime();
    set_current_connection_id(74001);
    let rid = fixture(&rt);
    let source = node_id(&rt, "alice");
    let reverse_path = || {
        rt.graph_bidirectional_shortest_path(
            &rid,
            &source,
            RuntimeGraphDirection::Outgoing,
            None,
            None,
        )
        .expect("return path lookup")
        .path
    };

    exec(&rt, "BEGIN");
    set_current_connection_id(74002);
    exec(&rt, "BEGIN");
    exec(
        &rt,
        "UPDATE links NODES SET score=2,node_type='UpdatedPerson' WHERE label='bob'",
    );
    assert_native(&rt, &rid, 2, "UpdatedPerson");
    exec(
        &rt,
        "INSERT INTO links EDGE (label, from, to) VALUES ('return_step', 'bob', 'alice')",
    );
    assert!(
        reverse_path().is_some(),
        "transaction sees its inserted edge"
    );
    exec(&rt, "COMMIT");

    set_current_connection_id(74001);
    assert_native(&rt, &rid, 1, "Person");
    assert!(
        reverse_path().is_none(),
        "older snapshot excludes the inserted edge"
    );
    let proj = RuntimeGraphProjection {
        node_types: Some(vec!["Person".into()]),
        ..Default::default()
    };
    let direct = rt
        .graph_neighborhood(
            "alice",
            RuntimeGraphDirection::Outgoing,
            2,
            None,
            Some(proj),
        )
        .expect("direct API transaction snapshot");
    assert_eq!(direct.nodes.len(), 2);
    exec(&rt, "COMMIT");
    assert_native(&rt, &rid, 2, "UpdatedPerson");
    assert!(
        reverse_path().is_some(),
        "fresh snapshot sees the committed edge"
    );
}

#[test]
fn native_properties_preserve_id_precedence_and_label_ambiguity() {
    let rt = in_memory_runtime();
    let rid = fixture(&rt);
    exec(
        &rt,
        &format!("INSERT INTO links NODE (label,node_type,score) VALUES ('{rid}','Person',9)"),
    );
    let props = exec(&rt, &format!("GRAPH PROPERTIES '{rid}'"));
    assert_eq!(
        props.result.records[0].get("label"),
        Some(&Value::text("bob"))
    );
    assert_eq!(
        props.result.records[0].get("score"),
        Some(&Value::Integer(1))
    );

    exec(
        &rt,
        "INSERT INTO links NODE (label,node_type,score) VALUES ('bob','Person',8)",
    );
    let err = rt
        .execute_query("GRAPH PROPERTIES 'bob'")
        .expect_err("ambiguous label");
    assert!(
        err.to_string().contains("ambiguous graph node reference"),
        "{err}"
    );
}

#[test]
fn bidirectional_bfs_preserves_hops_filters_and_edge_orientation() {
    use RuntimeGraphDirection::{Both, Incoming, Outgoing};
    let rt = in_memory_runtime();
    for label in ["a", "b", "c", "d", "isolated"] {
        exec(
            &rt,
            &format!("INSERT INTO links NODE (label) VALUES ('{label}')"),
        );
    }
    for (from, to, label, weight) in [
        ("a", "b", "step", 2),
        ("b", "c", "step", 3),
        ("c", "d", "step", 5),
        ("a", "d", "shortcut", 17),
    ] {
        exec(&rt, &format!("INSERT INTO links EDGE (label, from, to, weight) VALUES ('{label}', '{from}', '{to}', {weight})"));
    }
    for leaf in 0..32 {
        exec(
            &rt,
            &format!("INSERT INTO links NODE (label) VALUES ('leaf{leaf}')"),
        );
        exec(
            &rt,
            &format!("INSERT INTO links EDGE (label, from, to) VALUES ('step', 'a', 'leaf{leaf}')"),
        );
    }

    let (a, d, isolated) = (
        node_id(&rt, "a"),
        node_id(&rt, "d"),
        node_id(&rt, "isolated"),
    );
    for (source, target, direction, filters, hops) in [
        (&a, &d, Outgoing, Some(vec!["step".to_string()]), Some(3)),
        (&d, &a, Incoming, Some(vec!["step".to_string()]), Some(3)),
        (&d, &a, Both, Some(vec!["step".to_string()]), Some(3)),
        (&a, &d, Outgoing, None, Some(1)),
        (&d, &a, Outgoing, None, None),
        (&a, &isolated, Outgoing, None, None),
        (&a, &a, Outgoing, None, Some(0)),
    ] {
        let indexed = rt
            .graph_bidirectional_shortest_path(source, target, direction, filters.clone(), None)
            .expect("bidirectional shortest path lookup");
        let baseline = rt
            .graph_shortest_path(
                source,
                target,
                direction,
                RuntimeGraphPathAlgorithm::Bfs,
                filters,
                None,
            )
            .expect("shortest path lookup");
        assert!(
            matches!(indexed.algorithm, RuntimeGraphPathAlgorithm::Bfs),
            "expected BFS"
        );
        if direction == Outgoing && hops == Some(3) {
            assert_eq!(indexed.nodes_visited, 3);
            assert_eq!(baseline.nodes_visited, 36);
        }
        assert_eq!(indexed.path.as_ref().map(|p| p.hop_count), hops);
        let edges = |p: reddb::RuntimeGraphPath| {
            p.edges
                .into_iter()
                .map(|e| (e.source, e.target, e.edge_type, e.weight))
                .collect::<Vec<_>>()
        };
        assert_eq!(indexed.path.map(edges), baseline.path.map(edges));
    }

    let proj = RuntimeGraphProjection {
        edge_labels: Some(vec!["step".into()]),
        ..Default::default()
    };
    let projected = rt
        .graph_bidirectional_shortest_path("a", "d", Outgoing, None, Some(proj))
        .expect("label lookup with projection")
        .path
        .expect("projected route");
    assert_eq!(projected.hop_count, 3);
    assert_eq!(projected.total_weight, 10.0);

    for sql in [
        "CREATE POLICY nodes ON NODES OF links USING (label != 'c')",
        "CREATE POLICY edges ON EDGES OF links USING (true)",
        "ALTER TABLE links ENABLE ROW LEVEL SECURITY",
    ] {
        exec(&rt, sql);
    }
    assert!(rt
        .graph_bidirectional_shortest_path(&a, &d, Outgoing, Some(vec!["step".into()]), None)
        .expect("hidden intermediate vertex")
        .path
        .is_none());
}

#[test]
fn http_shortest_path_accepts_bidirectional_bfs() {
    let rt = in_memory_runtime();
    let target = fixture(&rt);
    let body = serde_json::json!({
        "source": node_id(&rt, "alice"),
        "target": target,
        "algorithm": "bidirectional_bfs",
    });
    let server = reddb::server::RedDBServer::new(rt);
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind HTTP listener");
    let address = listener.local_addr().expect("HTTP address");
    let result: serde_json::Value = std::thread::scope(|scope| {
        let edge = scope.spawn(|| server.serve_one_on(listener));
        let mut resp = ureq::post(format!("http://{address}/graph/shortest-path"))
            .header("content-type", "application/json")
            .header("connection", "close")
            .send(body.to_string())
            .expect("shortest-path response");
        let text = resp.body_mut().read_to_string().expect("response body");
        edge.join()
            .expect("HTTP thread")
            .expect("serve HTTP request");
        serde_json::from_str(&text).expect("JSON response")
    });
    assert_eq!(result["algorithm"], "bidirectional_bfs");
    assert_eq!(result["path"]["hop_count"], 1);
}
