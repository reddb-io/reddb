//! Masks on graphs and on the other models that do not store rows.

use super::tests::{as_user, seen, setup_auth_runtime, MASKED, RAW};
use crate::auth::store::AuthStore;
use crate::auth::Role;
use crate::runtime::RedDBRuntime;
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
