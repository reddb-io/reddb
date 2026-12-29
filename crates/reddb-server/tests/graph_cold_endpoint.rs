//! An edge may name its nodes by label. After a checkpoint a node may be only
//! on disk, and its label must still find it.

use reddb_server::storage::profile::StorageDeployPreset;
use reddb_server::{RedDBOptions, RedDBRuntime, ReplicationConfig};

const NODES: usize = 2_048;

fn open(path: &std::path::Path) -> RedDBRuntime {
    RedDBRuntime::with_options(
        RedDBOptions::persistent(path)
            .with_bounded_disk_residency(true)
            .with_memory_budget(1024 * 1024 * 1024),
    )
    .expect("open")
}

/// A primary keeps every row in memory, and reads them from the file when it
/// starts.
fn open_primary(path: &std::path::Path) -> RedDBRuntime {
    RedDBRuntime::with_options(
        RedDBOptions::persistent(path)
            .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
            .expect("profile")
            .with_replication(ReplicationConfig::primary()),
    )
    .expect("open primary")
}

fn edge(runtime: &RedDBRuntime, from: &str, to: &str) -> Result<(), String> {
    runtime
        .execute_query(&format!(
            "INSERT INTO g EDGE (from, to, label) VALUES ('{from}', '{to}', 'NEXT')"
        ))
        .map(drop)
        .map_err(|error| error.to_string())
}

fn connect(runtime: &RedDBRuntime, from: usize) {
    edge(runtime, &format!("n_{from}"), &format!("n_{}", from + 1)).expect("edge");
}

fn run(runtime: &RedDBRuntime, sql: &str) {
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

/// Stores the graph, closes the server and opens it again.
fn restart(runtime: RedDBRuntime, path: &std::path::Path) -> RedDBRuntime {
    restart_with(runtime, path, open)
}

fn restart_with(
    runtime: RedDBRuntime,
    path: &std::path::Path,
    open: fn(&std::path::Path) -> RedDBRuntime,
) -> RedDBRuntime {
    runtime.graceful_shutdown(false).expect("shutdown");
    drop(runtime);
    open(path)
}

/// The nodes a traversal reaches from `n_{from}`, itself included.
fn reached(runtime: &RedDBRuntime, from: usize) -> usize {
    runtime
        .execute_query(&format!(
            "GRAPH TRAVERSE FROM 'n_{from}' STRATEGY bfs DIRECTION outgoing MAX_DEPTH 3"
        ))
        .expect("traverse")
        .result
        .records
        .len()
}

#[test]
fn an_edge_finds_by_label_a_node_that_is_only_on_disk() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("graph.rdb");
    let runtime = open(&path);
    runtime.execute_query("CREATE GRAPH g").expect("create");
    for first in (0..NODES).step_by(256) {
        let nodes: Vec<String> = (first..first + 256)
            .map(|node| format!("('n_{node}', 'Service')"))
            .collect();
        runtime
            .execute_query(&format!(
                "INSERT INTO g NODE (label, node_type) VALUES {}",
                nodes.join(",")
            ))
            .expect("nodes");
    }
    // Control: the nodes are in memory.
    connect(&runtime, 10);
    assert_eq!(reached(&runtime, 10), 2);

    runtime.checkpoint().expect("checkpoint");
    connect(&runtime, 20);
    assert_eq!(reached(&runtime, 20), 2);
    assert_eq!(reached(&runtime, 10), 2);

    let runtime = restart(runtime, &path);
    connect(&runtime, 30);
    for from in [10, 20, 30] {
        assert_eq!(reached(&runtime, from), 2, "from n_{from}");
    }
}

/// A label finds the same in memory, after a checkpoint and after a restart.
#[test]
fn a_label_gives_the_same_answer_from_the_file() {
    label_gives_the_same_answer(open);
}

/// It said that no node had the label, for every node written before the
/// restart (B-976).
#[test]
fn a_label_gives_the_same_answer_after_a_restart_of_a_primary() {
    label_gives_the_same_answer(open_primary);
}

fn label_gives_the_same_answer(open: fn(&std::path::Path) -> RedDBRuntime) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("graph.rdb");
    let mut runtime = open(&path);
    run(&runtime, "CREATE GRAPH g");
    run(
        &runtime,
        "INSERT INTO g NODE (label, node_type) VALUES          ('hub', 'S'), ('once', 'S'), ('gone', 'S'), ('twice', 'S'), ('twice', 'S')",
    );
    run(&runtime, "DELETE FROM g WHERE label = 'gone'");
    // A second version of the same node isn't a second node.
    run(
        &runtime,
        "UPDATE g NODES SET note = 'x' WHERE label = 'once'",
    );

    let check = |runtime: &RedDBRuntime, when: &str| {
        assert_eq!(edge(runtime, "once", "hub"), Ok(()), "{when}");
        for (label, expected) in [
            ("gone", "no graph node with label 'gone'"),
            ("never", "no graph node with label 'never'"),
            ("twice", "ambiguous label 'twice' matches 2 nodes"),
        ] {
            let error = edge(runtime, label, "hub").expect_err(when);
            assert!(error.contains(expected), "{when}: {error}");
        }
    };
    check(&runtime, "in memory");
    runtime.checkpoint().expect("checkpoint");
    check(&runtime, "after a checkpoint");
    runtime = restart_with(runtime, &path, open);
    check(&runtime, "after a restart");
    // A node written since, next to those of the file.
    run(
        &runtime,
        "INSERT INTO g NODE (label, node_type) VALUES ('new', 'S')",
    );
    assert_eq!(edge(&runtime, "once", "new"), Ok(()));
    runtime.checkpoint().expect("checkpoint");
    runtime = restart_with(runtime, &path, open);
    assert_eq!(edge(&runtime, "new", "once"), Ok(()));
    check(&runtime, "after a second restart");
}

#[test]
fn a_node_in_memory_does_not_hide_one_with_the_same_label_in_the_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("graph.rdb");
    let runtime = open(&path);
    run(&runtime, "CREATE GRAPH g");
    let nodes = "INSERT INTO g NODE (label, node_type) VALUES ('hub', 'S'), ('a', 'S')";
    run(&runtime, nodes);
    let runtime = restart(runtime, &path);
    run(
        &runtime,
        "INSERT INTO g NODE (label, node_type) VALUES ('a', 'S')",
    );
    let error = edge(&runtime, "a", "hub").expect_err("two nodes");
    assert!(error.contains("matches 2 nodes"), "{error}");
}

#[test]
fn a_transaction_finds_nodes_of_the_file_and_its_own() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("graph.rdb");
    let runtime = open(&path);
    run(&runtime, "CREATE GRAPH g");
    run(
        &runtime,
        "INSERT INTO g NODE (label, node_type) VALUES ('hub', 'S'), ('n_1', 'S')",
    );
    let runtime = restart(runtime, &path);

    let add = "INSERT INTO g NODE (label, node_type) VALUES ('n_2', 'S')";
    run(&runtime, "BEGIN");
    run(&runtime, add);
    connect(&runtime, 1);
    run(&runtime, "ROLLBACK");
    assert_eq!(reached(&runtime, 1), 1);
    // The node was never there (B-732), and its label is free.
    let error = edge(&runtime, "n_2", "hub").expect_err("rolled back");
    assert!(error.contains("no graph node"), "{error}");

    run(&runtime, "BEGIN");
    run(&runtime, add);
    connect(&runtime, 1);
    run(&runtime, "COMMIT");
    assert_eq!(edge(&runtime, "n_2", "hub"), Ok(()));
    let runtime = restart(runtime, &path);
    assert_eq!(reached(&runtime, 1), 3);
    assert_eq!(edge(&runtime, "n_2", "hub"), Ok(()));
}

#[test]
fn an_edge_does_not_find_a_node_that_another_transaction_has_open() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = open(&dir.path().join("graph.rdb"));
    let on = reddb_server::runtime::mvcc::set_current_connection_id;
    on(1);
    run(&runtime, "CREATE GRAPH g");
    let add = "INSERT INTO g NODE (label, node_type) VALUES ('open', 'S')";
    run(
        &runtime,
        "INSERT INTO g NODE (label, node_type) VALUES ('hub', 'S')",
    );
    on(2);
    run(&runtime, "BEGIN");
    run(&runtime, add);
    assert_eq!(edge(&runtime, "open", "hub"), Ok(()));
    on(1);
    let error = edge(&runtime, "open", "hub").expect_err("not committed");
    assert!(error.contains("no graph node"), "{error}");
    on(2);
    run(&runtime, "COMMIT");
    on(1);
    assert_eq!(edge(&runtime, "open", "hub"), Ok(()));
}
