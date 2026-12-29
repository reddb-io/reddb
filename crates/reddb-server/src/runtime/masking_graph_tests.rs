//! Masks on graphs and on the other models that do not store rows.

use super::tests::{as_user, seen, setup_auth_runtime, MASKED, RAW};
use crate::auth::store::AuthStore;
use crate::auth::Role;
use crate::runtime::{RedDBRuntime, RuntimeGraphComponentsMode, RuntimeGraphProjection};
use std::sync::Arc;

fn run(runtime: &RedDBRuntime, name: &str, statement: &str) -> Result<String, String> {
    let role = if name == "admin" {
        Role::Admin
    } else {
        Role::Write
    };
    as_user(name, role, || runtime.execute_query(statement))
        .map(|result| seen(&result))
        .map_err(|error| error.to_string())
}

fn ok(runtime: &RedDBRuntime, name: &str, statement: &str) -> String {
    run(runtime, name, statement).unwrap_or_else(|error| panic!("{name} {statement}: {error}"))
}

/// A masked `email` on two nodes and on the edge between them. `trusted` may
/// read it, `writer` may not.
fn setup() -> (RedDBRuntime, Arc<AuthStore>) {
    let (runtime, auth) = setup_auth_runtime();
    auth.create_user("trusted", "trusted-pw", Role::Write)
        .expect("create trusted");
    for statement in [
        "CREATE GRAPH net",
        "ALTER TABLE net ADD COLUMN email TEXT MASKED WITH EMAIL",
        "INSERT INTO net NODE (label, name, email) VALUES ('ana', 'Ana', 'alice@example.com')",
        "INSERT INTO net NODE (label, name, email) VALUES ('bob', 'Bob', 'zoe@example.org')",
        "INSERT INTO net EDGE (label, from, to, since, email) VALUES ('knows', 'ana', 'bob', '2020', 'alice@example.com')",
        "CREATE TABLE hosts (id INT PRIMARY KEY, name TEXT)",
        "INSERT INTO hosts (id, name) VALUES (1, 'Ana')",
        "GRANT UNMASK (email) ON TABLE net TO trusted",
        // After the first grant, a user without any loses the rights of the role.
        "GRANT UNMASK (name) ON TABLE hosts TO writer",
    ] {
        ok(&runtime, "admin", statement);
    }
    (runtime, auth)
}

#[test]
fn a_graph_read_shows_the_mask() {
    let (runtime, _auth) = setup();
    for statement in [
        "MATCH (m) RETURN m",
        "MATCH (m) RETURN m.name, m.email",
        "MATCH (m) RETURN m.email AS contact",
        "MATCH (m) WHERE m.name = 'Ana' RETURN m.email",
        "MATCH (a)-[e]->(b) RETURN e",
        "MATCH (a)-[e]->(b) RETURN e.email",
        "MATCH (a)-[e]->(b) RETURN a, e, b",
        "GRAPH PROPERTIES 'ana'",
        "SELECT * FROM net",
        "SELECT name, email FROM net",
        "SELECT name, email FROM net WHERE name = 'Ana'",
        "SELECT since, email FROM net WHERE since = '2020'",
        "SELECT properties.email FROM net WHERE name = 'Ana'",
        "SELECT email FROM net GROUP BY email",
        "SELECT email, COUNT(*) FROM net WHERE name = 'Ana' GROUP BY email",
    ] {
        let hidden = ok(&runtime, "writer", statement);
        assert!(!hidden.contains(RAW), "{statement}: {hidden}");
        assert!(hidden.contains(MASKED), "{statement}: {hidden}");
        for reader in ["trusted", "admin"] {
            let shown = ok(&runtime, reader, statement);
            assert!(shown.contains(RAW), "{reader} {statement}: {shown}");
        }
    }
    // This join returns only the fields of the table.
    for columns in ["*", "h.name, m.email"] {
        let join = format!("SELECT {columns} FROM hosts h JOIN GRAPH (m) ON h.name = m.name");
        let row = ok(&runtime, "writer", &join);
        assert!(row.contains("Ana") && !row.contains(RAW), "{join}: {row}");
    }
}

/// A right guess must look like a wrong one.
#[test]
fn a_graph_condition_does_not_test_a_masked_value() {
    let (runtime, _auth) = setup();
    for condition in [
        "MATCH (m) WHERE m.email = '@' RETURN m.name",
        "MATCH (m) WHERE NOT m.email = '@' RETURN m.name",
        "MATCH (m {email: '@'}) RETURN m.name",
        "MATCH (m {email: '@'})-[e]->(b) RETURN b.name",
        "MATCH (m)-[e]->(b) WHERE m.email = '@' RETURN b.name",
        "MATCH (a)-[e]->(b) WHERE e.email = '@' RETURN b.name",
        "SELECT COUNT(*) FROM net WHERE email = '@'",
    ] {
        let right = condition.replace('@', RAW);
        let wrong = condition.replace('@', "nobody@example.com");
        assert_eq!(
            ok(&runtime, "writer", &right),
            ok(&runtime, "writer", &wrong),
            "{right}"
        );
        assert_ne!(
            ok(&runtime, "admin", &right),
            ok(&runtime, "admin", &wrong),
            "{right}"
        );
    }
    for column in ["email", "properties.email"] {
        let update = format!("UPDATE net NODES SET name = 'x' WHERE {column} = '{RAW}'");
        let error = run(&runtime, "writer", &update).expect_err(&update);
        assert!(error.contains("UNMASK"), "{error}");
    }
}

#[test]
fn a_row_policy_still_tests_the_stored_value() {
    let (runtime, _auth) = setup();
    for statement in [
        // `ON NODES OF net` lets SELECT read nothing.
        "CREATE POLICY own ON net USING (email = 'alice@example.com')",
        "ALTER TABLE net ENABLE ROW LEVEL SECURITY",
    ] {
        ok(&runtime, "admin", statement);
    }
    for statement in [
        "MATCH (m) RETURN m.name, m.email",
        "SELECT name, email FROM net",
        "SELECT name, email FROM net WHERE name <> 'x'",
    ] {
        let nodes = ok(&runtime, "writer", statement);
        assert!(
            nodes.contains("Ana") && !nodes.contains("Bob"),
            "{statement}: {nodes}"
        );
        assert!(
            nodes.contains(MASKED) && !nodes.contains(RAW),
            "{statement}: {nodes}"
        );
    }
}

/// Reads outside SQL return the stored entity.
#[test]
fn a_scan_and_a_single_read_show_the_mask() {
    let (runtime, _auth) = setup();
    let scan = |name: &str, role: Role| {
        as_user(name, role, || runtime.scan_collection("net", None, 10))
            .expect("scan")
            .items
    };
    let items = scan("writer", Role::Write);
    assert_eq!(items.len(), 3);
    let text = format!("{items:?}");
    assert!(text.contains(MASKED) && !text.contains(RAW), "{text}");
    for item in &items {
        let one = as_user("writer", Role::Write, || {
            runtime.get_collection_entity("net", item.logical_id())
        });
        let text = format!("{:?}", one.expect("read").expect("entity"));
        assert!(!text.contains(RAW), "{text}");
    }
    assert!(format!("{:?}", scan("admin", Role::Admin)).contains(RAW));
}

#[test]
fn a_masked_label_is_hidden_and_cannot_be_looked_up() {
    let (runtime, _auth) = setup_auth_runtime();
    for statement in [
        "CREATE GRAPH net",
        "ALTER TABLE net ADD COLUMN label TEXT MASKED WITH EMAIL",
        "INSERT INTO net NODE (label, name) VALUES ('alice@example.com', 'Ana')",
    ] {
        ok(&runtime, "admin", statement);
    }
    for statement in [
        "MATCH (m) RETURN m",
        "SELECT label FROM net WHERE name = 'Ana'",
        "SELECT node_type FROM net WHERE name = 'Ana'",
        "SELECT * FROM net",
    ] {
        let nodes = ok(&runtime, "writer", statement);
        assert!(
            nodes.contains(MASKED) && !nodes.contains(RAW),
            "{statement}: {nodes}"
        );
    }
    let count = "SELECT COUNT(*) FROM net WHERE node_type = '@'";
    assert_eq!(
        ok(&runtime, "writer", &count.replace('@', RAW)),
        ok(&runtime, "writer", &count.replace('@', "nobody"))
    );
    let update = "UPDATE net NODES SET name = 'x' WHERE node_type = 'alice@example.com'";
    let error = run(&runtime, "writer", update).expect_err(update);
    assert!(error.contains("UNMASK"), "{error}");
    let update = "UPDATE net NODES SET name = 'Eva' WHERE name = 'Ana' RETURNING node_type";
    let returned = ok(&runtime, "writer", update);
    assert!(!returned.contains(RAW), "{returned}");
    let lookup = "GRAPH PROPERTIES 'alice@example.com'";
    ok(&runtime, "admin", lookup);
    run(&runtime, "writer", lookup).expect_err("a guess of the label");
}

/// Both searches, with the ends given by number and every row in memory.
#[test]
fn a_shortest_path_shows_the_mask() {
    let (runtime, _auth) = setup_auth_runtime();
    for statement in [
        "CREATE GRAPH net",
        "ALTER TABLE net ADD COLUMN label TEXT MASKED WITH EMAIL",
        "ALTER TABLE net ADD COLUMN node_type TEXT MASKED WITH EMAIL",
        "ALTER TABLE net ADD COLUMN weight FLOAT MASKED WITH DEFAULT",
        "INSERT INTO net NODE (label, node_type) VALUES ('alice@example.com', 'kind@example.com')",
        "INSERT INTO net NODE (label, node_type) VALUES ('zoe@example.org', 'kind@example.com')",
        "INSERT INTO net EDGE (label, from, to, weight) VALUES ('link@example.com', 'alice@example.com', 'zoe@example.org', 7.5)",
    ] {
        ok(&runtime, "admin", statement);
    }
    let id = |label: &str| {
        crate::runtime::graph_dsl::resolve_graph_node_properties(&runtime, label)
            .expect(label)
            .logical_id()
            .raw()
    };
    let (source, target) = (id(RAW), id("zoe@example.org"));
    let server = crate::server::RedDBServer::new(runtime.clone());
    let path = |name: &str, role: Role, algorithm: &str, filter: &str| {
        let body = format!(
            r#"{{"source":"{source}","target":"{target}","algorithm":"{algorithm}"{filter}}}"#
        );
        let answer = as_user(name, role, || {
            server.handle_graph_shortest_path(body.into_bytes())
        });
        assert_eq!(answer.status, 200, "{algorithm}{filter}");
        String::from_utf8(answer.body.to_vec()).expect("JSON answer")
    };
    for algorithm in ["bfs", "bidirectional_bfs"] {
        let hidden = path("writer", Role::Write, algorithm, "");
        assert!(hidden.contains(r#""path_found":true"#), "{hidden}");
        let shown = path("admin", Role::Admin, algorithm, "");
        // The answer shows a node type without its punctuation.
        for secret in [RAW, "zoe@example.org", "kind", "link@example.com", "7.5"] {
            assert!(!hidden.contains(secret), "{algorithm} {secret}: {hidden}");
            assert!(shown.contains(secret), "{algorithm} {secret}: {shown}");
        }

        // A right guess of the edge label must look like a wrong one.
        let guess = |name, role, label: &str| {
            let filter = format!(r#","edge_labels":["{label}"]"#);
            path(name, role, algorithm, &filter)
        };
        assert_eq!(
            guess("writer", Role::Write, "link@example.com"),
            guess("writer", Role::Write, "nothing@example.com"),
            "{algorithm}"
        );
        // The label that the caller sees does work.
        let seen = guess("writer", Role::Write, "l***@example.com");
        assert!(seen.contains(r#""path_found":true"#), "{algorithm}: {seen}");
        assert_ne!(
            guess("admin", Role::Admin, "link@example.com"),
            guess("admin", Role::Admin, "nothing@example.com"),
            "{algorithm}"
        );

        let sql = format!(
            "GRAPH SHORTEST_PATH '{source}' TO '{target}' ALGORITHM {algorithm} DIRECTION outgoing"
        );
        let hidden = ok(&runtime, "writer", &sql);
        assert!(
            hidden.contains("path_found=true") && !hidden.contains("7.5"),
            "{hidden}"
        );
        assert!(ok(&runtime, "admin", &sql).contains("7.5"), "{sql}");
    }
}

#[test]
fn a_filter_on_labels_compares_what_the_caller_sees() {
    let (runtime, _auth) = setup_auth_runtime();
    for statement in [
        "CREATE GRAPH net",
        "INSERT INTO net NODE (label, name) VALUES ('alice@example.com', 'Ana')",
        "INSERT INTO net NODE (label, name) VALUES ('zoe@example.org', 'Zoe')",
        "INSERT INTO net EDGE (label, from, to) VALUES ('alice@example.com', 'alice@example.com', 'zoe@example.org')",
        "ALTER TABLE net ADD COLUMN label TEXT MASKED WITH EMAIL",
    ] {
        ok(&runtime, "admin", statement);
    }
    let list = |text: &str| Some(vec![text.to_string()]);
    let nodes = |name: &str, projection: RuntimeGraphProjection| {
        let role = if name == "admin" {
            Role::Admin
        } else {
            Role::Write
        };
        let read =
            || runtime.graph_components(RuntimeGraphComponentsMode::Connected, 1, Some(projection));
        let found = as_user(name, role, read).expect("components");
        let nodes: usize = found.components.iter().map(|one| one.nodes.len()).sum();
        (nodes, found.count)
    };
    // (filter, nodes and components for the administrator, the same for the writer)
    for (text, admin, writer) in [(RAW, 1, 0), (MASKED, 0, 1), ("nobody", 0, 0)] {
        for projection in [
            RuntimeGraphProjection {
                node_labels: list(text),
                ..Default::default()
            },
            // Without a type of its own a node repeats its label there.
            RuntimeGraphProjection {
                node_types: list(text),
                ..Default::default()
            },
        ] {
            assert_eq!(nodes("admin", projection.clone()), (admin, admin), "{text}");
            assert_eq!(nodes("writer", projection), (writer, writer), "{text}");
        }
        // An edge that passes the filter joins the two nodes.
        let edges = RuntimeGraphProjection {
            edge_labels: list(text),
            ..Default::default()
        };
        assert_eq!(nodes("admin", edges.clone()), (2, 2 - admin), "{text}");
        assert_eq!(nodes("writer", edges), (2, 2 - writer), "{text}");
    }
}

#[test]
fn listings_leave_out_masked_labels_and_metrics() {
    let (runtime, _auth) = setup_auth_runtime();
    for statement in [
        "CREATE GRAPH net",
        "INSERT INTO net NODE (label, name) VALUES ('alice@example.com', 'Ana')",
        "INSERT INTO net NODE (label, name) VALUES ('zoe@example.org', 'Zoe')",
        "INSERT INTO net EDGE (label, from, to) VALUES ('alice@example.com', 'alice@example.com', 'zoe@example.org')",
        "ALTER TABLE net ADD COLUMN label TEXT MASKED WITH EMAIL",
        "CREATE TIMESERIES points RETENTION 700 d",
        "INSERT INTO points (metric, value, timestamp) VALUES ('alice@example.com', 1.5, 100)",
        // Without quotes this name is a keyword.
        "ALTER TABLE points ADD COLUMN \"metric\" TEXT MASKED WITH EMAIL",
    ] {
        ok(&runtime, "admin", statement);
    }
    for statement in [
        "SELECT * FROM red.graphs",
        "SELECT * FROM red.stats WHERE collection = 'net'",
        "SELECT * FROM red.stats WHERE collection = 'points'",
    ] {
        assert!(
            ok(&runtime, "admin", statement).contains(RAW),
            "{statement}"
        );
        // Without a tenant only an administrator reads these listings.
        let listed = as_user("writer", Role::Write, || {
            crate::runtime::impl_core::set_current_tenant("a".to_string());
            let listed = runtime.execute_query(statement);
            crate::runtime::impl_core::clear_current_tenant();
            listed
        });
        let listed = seen(&listed.expect(statement));
        assert!(!listed.contains(RAW), "{statement}: {listed}");
        assert!(
            listed.contains("net") || listed.contains("points"),
            "{statement}: {listed}"
        );
    }
}

#[test]
fn the_other_models_show_the_mask() {
    let (runtime, _auth) = setup_auth_runtime();
    for statement in [
        "INSERT INTO vecs VECTOR (dense, content) VALUES ([1.0, 0.0], 'alice@example.com')",
        "ALTER TABLE vecs ADD COLUMN content TEXT MASKED WITH EMAIL",
        "CREATE TIMESERIES points RETENTION 700 d",
        "ALTER TABLE points ADD COLUMN contact TEXT MASKED WITH EMAIL",
        "ALTER TABLE points ADD COLUMN owner TEXT MASKED WITH EMAIL",
        "INSERT INTO points (metric, value, tags, timestamp, contact) VALUES ('cpu', 1.5, '{\"host\":\"plain\",\"owner\":\"alice@example.com\"}', 100, 'alice@example.com')",
        "CREATE TABLE names (id INT PRIMARY KEY, name TEXT)",
        "INSERT INTO names (id, name) VALUES (1, 'cpu')",
    ] {
        ok(&runtime, "admin", statement);
    }
    for statement in [
        "SELECT content FROM vecs",
        "SELECT content FROM vecs WHERE dimension = 2",
        "SELECT content, COUNT(*) FROM vecs GROUP BY content",
        "VECTOR SEARCH vecs SIMILAR TO [1.0, 0.0] LIMIT 1",
        "SELECT contact FROM points",
        "SELECT contact FROM points WHERE metric = 'cpu'",
        "SELECT contact, COUNT(*) FROM points GROUP BY contact",
        "SELECT tags FROM points",
        "SELECT tags FROM points WHERE metric = 'cpu'",
        "SELECT tags.owner FROM points",
        "SELECT tags.owner FROM points WHERE metric = 'cpu'",
        "SELECT p.tags FROM points p JOIN names n ON n.name = p.metric",
        "SELECT * FROM points",
    ] {
        let hidden = ok(&runtime, "writer", statement);
        assert!(!hidden.contains(RAW), "{statement}: {hidden}");
        assert!(hidden.contains(MASKED), "{statement}: {hidden}");
        let shown = ok(&runtime, "admin", statement);
        assert!(shown.contains(RAW), "{statement}: {shown}");
    }
    let tags = ok(&runtime, "writer", "SELECT tags FROM points");
    assert!(tags.contains("plain"), "only the masked tag: {tags}");
    for guess in [
        "SELECT metric FROM points WHERE tags.owner = 'alice@example.com'",
        "SELECT metric FROM points WHERE tags.owner IN ('alice@example.com')",
        "SELECT metric FROM points WHERE tags.host = 'plain' AND tags.owner = 'alice@example.com'",
        "SELECT metric FROM points WHERE tags LIKE '%alice@example.com%'",
    ] {
        assert!(!ok(&runtime, "writer", guess).contains("cpu"), "{guess}");
        assert!(ok(&runtime, "admin", guess).contains("cpu"), "{guess}");
    }
}
