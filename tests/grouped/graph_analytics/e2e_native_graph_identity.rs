use reddb::application::VcsUseCases;
use reddb::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use reddb::runtime::{RuntimeGraphDirection, RuntimeGraphPathAlgorithm, RuntimeGraphProjection};
use reddb::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

fn execute(runtime: &RedDBRuntime, query: &str) {
    runtime
        .execute_query(query)
        .unwrap_or_else(|error| panic!("{query}: {error}"));
}

fn fixture(runtime: &RedDBRuntime) -> String {
    for query in [
        "SET CONFIG runtime.result_cache.enabled = false",
        "INSERT INTO links NODE (label,node_type,score) VALUES ('alice','Person',0)",
        "INSERT INTO links NODE (label,node_type,score) VALUES ('bob','Person',1)",
        "INSERT INTO links EDGE (label,from,to,visible) VALUES ('step','alice','bob',true)",
    ] {
        execute(runtime, query);
    }
    VcsUseCases::new(runtime)
        .set_versioned("links", true)
        .expect("versioning");
    node_id(runtime, "bob")
}

fn node_id(runtime: &RedDBRuntime, label: &str) -> String {
    let result = runtime
        .execute_query(&format!("GRAPH PROPERTIES '{label}'"))
        .expect("properties");
    result.result.records[0]
        .get("node_id")
        .expect("node id")
        .as_text()
        .expect("text id")
        .to_string()
}

fn labels(runtime: &RedDBRuntime, query: &str) -> Vec<String> {
    let result = runtime
        .execute_query(query)
        .unwrap_or_else(|error| panic!("{query}: {error}"));
    let mut labels: Vec<_> = result
        .result
        .records
        .iter()
        .map(|row| {
            row.get("label")
                .expect("label")
                .as_text()
                .expect("text label")
                .to_string()
        })
        .collect();
    labels.sort();
    labels
}

fn assert_native(runtime: &RedDBRuntime, rid: &str, score: i64, node_type: &str) {
    for query in [
        "GRAPH NEIGHBORHOOD 'alice' DEPTH 2",
        "GRAPH TRAVERSE FROM 'alice' STRATEGY bfs DIRECTION outgoing MAX_DEPTH 2",
    ] {
        assert_eq!(labels(runtime, query), ["alice", "bob"], "{query}");
    }
    let path = runtime
        .execute_query(&format!(
            "GRAPH SHORTEST_PATH 'alice' TO '{rid}' ALGORITHM dijkstra"
        ))
        .expect("stable target");
    assert_eq!(
        path.result.records[0].get("path_found"),
        Some(&Value::Boolean(true))
    );
    assert_eq!(
        path.result.records[0].get("hop_count"),
        Some(&Value::Integer(1))
    );
    let source = node_id(runtime, "alice");
    let indexed_path = runtime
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
    assert_eq!(indexed_path.nodes[1].id, rid);
    assert_eq!(
        indexed_path.nodes[1].node_type,
        node_type.to_ascii_lowercase()
    );
    assert_eq!(indexed_path.hop_count, 1);
    let props = runtime
        .execute_query("GRAPH PROPERTIES 'bob'")
        .expect("visible properties");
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
    let components = runtime
        .execute_query("SELECT * FROM components(links)")
        .expect("components");
    assert_eq!(components.result.records.len(), 2);
    assert_eq!(
        components.result.records[0].get("island_id"),
        components.result.records[1].get("island_id")
    );
    assert!(components
        .result
        .records
        .iter()
        .any(|row| row.get("node_id") == Some(&Value::text(rid))));
}

#[test]
fn native_graph_paths_and_properties_survive_versioning_and_reopen() {
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("graph.rdb");
    let rid;
    {
        let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("runtime");
        rid = fixture(&runtime);
        runtime
            .db()
            .store()
            .get_collection("links")
            .expect("links")
            .force_seal()
            .expect("seal");
        execute(&runtime, "BEGIN");
        execute(
            &runtime,
            "UPDATE links NODES SET score=2,node_type='UpdatedPerson' WHERE label='bob'",
        );
        assert_native(&runtime, &rid, 2, "UpdatedPerson");
        execute(&runtime, "SAVEPOINT changed");
        execute(&runtime, "UPDATE links NODES SET score=3 WHERE label='bob'");
        assert_native(&runtime, &rid, 3, "UpdatedPerson");
        execute(&runtime, "ROLLBACK TO SAVEPOINT changed");
        assert_native(&runtime, &rid, 2, "UpdatedPerson");
        execute(&runtime, "COMMIT");
        assert_native(&runtime, &rid, 2, "UpdatedPerson");
    }
    let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("reopen");
    execute(&runtime, "SET CONFIG runtime.result_cache.enabled = false");
    assert_native(&runtime, &rid, 2, "UpdatedPerson");
    execute(&runtime, "BEGIN");
    execute(&runtime, "DELETE FROM links WHERE label='bob'");
    assert_eq!(
        labels(&runtime, "GRAPH NEIGHBORHOOD 'alice' DEPTH 2"),
        ["alice"]
    );
    assert!(runtime.execute_query("GRAPH PROPERTIES 'bob'").is_err());
    execute(&runtime, "ROLLBACK");
    assert_native(&runtime, &rid, 2, "UpdatedPerson");
}

#[test]
fn native_graph_rls_matches_pattern_visibility() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    let rid = fixture(&runtime);
    execute(&runtime, "UPDATE links NODES SET score=2 WHERE label='bob'");
    for query in [
        "CREATE POLICY nodes ON NODES OF links USING (properties.score < 2)",
        "CREATE POLICY edges ON EDGES OF links USING (properties.visible = true)",
        "ALTER TABLE links ENABLE ROW LEVEL SECURITY",
    ] {
        execute(&runtime, query);
    }
    assert_eq!(
        labels(&runtime, "GRAPH NEIGHBORHOOD 'alice' DEPTH 2"),
        ["alice"]
    );
    assert!(
        runtime.execute_query("GRAPH PROPERTIES 'bob'").is_err(),
        "denied properties"
    );
    assert_eq!(
        runtime
            .execute_query("SELECT * FROM components(links)")
            .expect("components")
            .result
            .records
            .len(),
        1
    );
    let source = node_id(&runtime, "alice");
    let query = format!("GRAPH SHORTEST_PATH '{source}' TO '{rid}' ALGORITHM bidirectional_bfs");
    assert!(runtime.execute_query(&query).is_err(), "denied endpoint");
    execute(&runtime, "DROP POLICY nodes ON links");
    execute(
        &runtime,
        "CREATE POLICY nodes ON NODES OF links USING (true)",
    );
    assert_native(&runtime, &rid, 2, "Person");
    execute(&runtime, "DROP POLICY edges ON links");
    execute(
        &runtime,
        "CREATE POLICY edges ON EDGES OF links USING (false)",
    );
    assert_eq!(
        labels(&runtime, "GRAPH NEIGHBORHOOD 'alice' DEPTH 2"),
        ["alice"]
    );
    let denied = runtime
        .execute_query(&query)
        .expect("denied edge is absent");
    assert_eq!(
        denied.result.records[0].get("path_found"),
        Some(&Value::Boolean(false))
    );
}

#[test]
fn native_graph_api_installs_snapshot_and_preserves_projection() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    let rid = fixture(&runtime);
    execute(
        &runtime,
        "UPDATE links NODES SET node_type='UpdatedPerson',score=2 WHERE label='bob'",
    );
    let neighborhood = runtime
        .graph_neighborhood("alice", RuntimeGraphDirection::Outgoing, 2, None, None)
        .expect("native API");
    assert_eq!(neighborhood.nodes.len(), 2, "one visible version per node");
    assert!(neighborhood.nodes.iter().any(|node| node.node.id == rid));
    let projection = RuntimeGraphProjection {
        node_labels: Some(vec!["alice".into(), "bob".into()]),
        node_types: Some(vec!["Person".into()]),
        edge_labels: Some(vec!["step".into()]),
    };
    let projected = runtime
        .graph_neighborhood(
            "alice",
            RuntimeGraphDirection::Outgoing,
            2,
            None,
            Some(projection),
        )
        .expect("projection");
    assert_eq!(
        projected.nodes.len(),
        1,
        "updated node no longer matches type projection"
    );
    assert!(projected.edges.is_empty());
    let projection = RuntimeGraphProjection {
        edge_labels: Some(vec!["other".into()]),
        ..Default::default()
    };
    let projected = runtime
        .graph_neighborhood(
            "alice",
            RuntimeGraphDirection::Outgoing,
            2,
            None,
            Some(projection),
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
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    set_current_connection_id(74001);
    let rid = fixture(&runtime);
    let source = node_id(&runtime, "alice");
    let reverse_path = || {
        runtime
            .graph_bidirectional_shortest_path(
                &rid,
                &source,
                RuntimeGraphDirection::Outgoing,
                None,
                None,
            )
            .expect("return path lookup")
            .path
    };
    execute(&runtime, "BEGIN");
    set_current_connection_id(74002);
    execute(&runtime, "BEGIN");
    execute(
        &runtime,
        "UPDATE links NODES SET score=2,node_type='UpdatedPerson' WHERE label='bob'",
    );
    assert_native(&runtime, &rid, 2, "UpdatedPerson");
    execute(
        &runtime,
        "INSERT INTO links EDGE (label, from, to) VALUES ('return_step', 'bob', 'alice')",
    );
    assert!(
        reverse_path().is_some(),
        "transaction sees its inserted edge"
    );
    execute(&runtime, "COMMIT");
    set_current_connection_id(74001);
    assert_native(&runtime, &rid, 1, "Person");
    assert!(
        reverse_path().is_none(),
        "older snapshot excludes the inserted edge"
    );
    let projection = RuntimeGraphProjection {
        node_types: Some(vec!["Person".into()]),
        ..Default::default()
    };
    let direct = runtime
        .graph_neighborhood(
            "alice",
            RuntimeGraphDirection::Outgoing,
            2,
            None,
            Some(projection),
        )
        .expect("direct API transaction snapshot");
    assert_eq!(direct.nodes.len(), 2);
    execute(&runtime, "COMMIT");
    assert_native(&runtime, &rid, 2, "UpdatedPerson");
    assert!(
        reverse_path().is_some(),
        "fresh snapshot sees the committed edge"
    );
}

#[test]
fn native_properties_preserve_id_precedence_and_label_ambiguity() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    let rid = fixture(&runtime);
    execute(
        &runtime,
        &format!("INSERT INTO links NODE (label,node_type,score) VALUES ('{rid}','Person',9)"),
    );
    let properties = runtime
        .execute_query(&format!("GRAPH PROPERTIES '{rid}'"))
        .expect("ID takes precedence over a numeric label");
    assert_eq!(
        properties.result.records[0].get("label"),
        Some(&Value::text("bob"))
    );
    assert_eq!(
        properties.result.records[0].get("score"),
        Some(&Value::Integer(1))
    );
    execute(
        &runtime,
        "INSERT INTO links NODE (label,node_type,score) VALUES ('bob','Person',8)",
    );
    let error = runtime
        .execute_query("GRAPH PROPERTIES 'bob'")
        .expect_err("ambiguous label");
    assert!(
        error.to_string().contains("ambiguous graph node reference"),
        "{error}"
    );
}

#[test]
fn bidirectional_bfs_preserves_hops_filters_and_edge_orientation() {
    use RuntimeGraphDirection::{Both, Incoming, Outgoing};

    let runtime = RedDBRuntime::in_memory().expect("runtime");
    for label in ["a", "b", "c", "d", "isolated"] {
        execute(
            &runtime,
            &format!("INSERT INTO links NODE (label) VALUES ('{label}')"),
        );
    }
    for (from, to, label, weight) in [
        ("a", "b", "step", 2),
        ("b", "c", "step", 3),
        ("c", "d", "step", 5),
        ("a", "d", "shortcut", 17),
    ] {
        execute(&runtime, &format!(
            "INSERT INTO links EDGE (label, from, to, weight) VALUES ('{label}', '{from}', '{to}', {weight})"
        ));
    }

    for leaf in 0..32 {
        execute(
            &runtime,
            &format!("INSERT INTO links NODE (label) VALUES ('leaf{leaf}')"),
        );
        execute(
            &runtime,
            &format!("INSERT INTO links EDGE (label, from, to) VALUES ('step', 'a', 'leaf{leaf}')"),
        );
    }
    let a = node_id(&runtime, "a");
    let d = node_id(&runtime, "d");
    let isolated = node_id(&runtime, "isolated");
    for (source, target, direction, filters, hops) in [
        (&a, &d, Outgoing, Some(vec!["step".to_string()]), Some(3)),
        (&d, &a, Incoming, Some(vec!["step".to_string()]), Some(3)),
        (&d, &a, Both, Some(vec!["step".to_string()]), Some(3)),
        (&a, &d, Outgoing, None, Some(1)),
        (&d, &a, Outgoing, None, None),
        (&a, &isolated, Outgoing, None, None),
        (&a, &a, Outgoing, None, Some(0)),
    ] {
        let search = |algorithm| {
            runtime
                .graph_shortest_path(source, target, direction, algorithm, filters.clone(), None)
                .expect("shortest path lookup")
        };
        let indexed = runtime
            .graph_bidirectional_shortest_path(source, target, direction, filters.clone(), None)
            .expect("bidirectional shortest path lookup");
        let baseline = search(RuntimeGraphPathAlgorithm::Bfs);
        match indexed.algorithm {
            RuntimeGraphPathAlgorithm::Bfs => {}
            RuntimeGraphPathAlgorithm::Dijkstra
            | RuntimeGraphPathAlgorithm::AStar
            | RuntimeGraphPathAlgorithm::BellmanFord => panic!("expected a BFS result"),
        }
        if direction == Outgoing && hops == Some(3) {
            assert_eq!(indexed.nodes_visited, 3);
            assert_eq!(baseline.nodes_visited, 36);
        }
        let (indexed, baseline) = (indexed.path, baseline.path);
        assert_eq!(indexed.as_ref().map(|path| path.hop_count), hops);
        let edge_values = |path: reddb::RuntimeGraphPath| {
            path.edges
                .into_iter()
                .map(|edge| (edge.source, edge.target, edge.edge_type, edge.weight))
                .collect::<Vec<_>>()
        };
        assert_eq!(indexed.map(edge_values), baseline.map(edge_values));
    }

    let projected = runtime
        .graph_bidirectional_shortest_path(
            "a",
            "d",
            Outgoing,
            None,
            Some(RuntimeGraphProjection {
                edge_labels: Some(vec!["step".into()]),
                ..Default::default()
            }),
        )
        .expect("label lookup with projection")
        .path
        .expect("projected route");
    assert_eq!(projected.hop_count, 3);
    assert_eq!(projected.total_weight, 10.0);

    for query in [
        "CREATE POLICY nodes ON NODES OF links USING (label != 'c')",
        "CREATE POLICY edges ON EDGES OF links USING (true)",
        "ALTER TABLE links ENABLE ROW LEVEL SECURITY",
    ] {
        execute(&runtime, query);
    }
    let without_middle_node = runtime
        .graph_bidirectional_shortest_path(&a, &d, Outgoing, Some(vec!["step".into()]), None)
        .expect("indexed path lookup with a hidden intermediate vertex");
    assert!(without_middle_node.path.is_none());
}

#[test]
fn http_shortest_path_accepts_bidirectional_bfs() {
    use reddb::server::RedDBServer;
    use std::net::TcpListener;

    let runtime = RedDBRuntime::in_memory().expect("runtime");
    let target = fixture(&runtime);
    let body = serde_json::json!({
        "source": node_id(&runtime, "alice"),
        "target": target,
        "algorithm": "bidirectional_bfs",
    });
    let server = RedDBServer::new(runtime);
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind HTTP listener");
    let address = listener.local_addr().expect("HTTP address");
    let result: serde_json::Value = std::thread::scope(|scope| {
        let edge = scope.spawn(|| server.serve_one_on(listener));
        let mut response = ureq::post(format!("http://{address}/graph/shortest-path"))
            .header("content-type", "application/json")
            .header("connection", "close")
            .send(body.to_string())
            .expect("shortest-path response");
        let body = response.body_mut().read_to_string().expect("response body");
        edge.join()
            .expect("HTTP thread")
            .expect("serve HTTP request");
        serde_json::from_str(&body).expect("JSON response")
    });
    assert_eq!(result["algorithm"], "bidirectional_bfs");
    assert_eq!(result["path"]["hop_count"], 1);
}
