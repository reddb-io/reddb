//! `COUNT`, `GROUP BY`, `DISTINCT` and window functions directly on a list
//! under `red.*`.

use super::*;

fn setup() -> RedDBRuntime {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    for sql in [
        "CREATE TABLE list_a (id INT, word TEXT)",
        "CREATE TABLE list_b (id INT, word TEXT)",
        "INSERT INTO list_a (id, word) VALUES (1, 'x'), (2, 'y')",
        "INSERT INTO list_b (id, word) VALUES (1, 'x')",
        "CREATE DOCUMENT list_c",
        "CREATE QUEUE list_d",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    runtime
}

/// The rows of the answer, each as its values with `|` between them.
fn rows(runtime: &RedDBRuntime, sql: &str) -> Vec<String> {
    let result = runtime.execute_query(sql).expect(sql).result;
    let row = |record: &UnifiedRecord| {
        let value = |name: &String| match record.get(name) {
            Some(Value::Text(text)) => Some(text.to_string()),
            other => other.map(ToString::to_string),
        };
        let values = result.columns.iter().map(value);
        let values: Vec<String> = values.map(Option::unwrap_or_default).collect();
        values.join("|")
    };
    result.records.iter().map(row).collect()
}

#[test]
fn a_list_can_be_counted_and_grouped() {
    let runtime = setup();
    let own = "name LIKE 'list_%'";
    let mut wrong = Vec::new();
    for (sql, expected) in [
        ("SELECT COUNT(*) FROM red.collections WHERE OWN", &["4"][..]),
        ("SELECT COUNT(*) AS n FROM red.collections c WHERE c.name = 'list_a'", &["1"]),
        ("SELECT COUNT(*) AS n FROM red.collections WHERE name = 'none'", &["0"]),
        ("SELECT COUNT(name) AS n, MAX(name) AS top FROM red.collections WHERE OWN", &["4|list_d"]),
        ("SELECT SUM(entities) AS n FROM red.collections WHERE name IN ('list_a', 'list_b')", &["3"]),
        (
            "SELECT model, COUNT(*) AS n FROM red.collections WHERE OWN GROUP BY model ORDER BY model",
            &["document|1", "queue|1", "table|2"],
        ),
        (
            "SELECT model, COUNT(*) AS n FROM red.collections WHERE OWN GROUP BY model HAVING COUNT(*) > 1",
            &["table|2"],
        ),
        (
            "SELECT model, COUNT(*) AS n FROM red.collections WHERE OWN GROUP BY model ORDER BY model LIMIT 1 OFFSET 1",
            &["queue|1"],
        ),
        (
            "SELECT DISTINCT model FROM red.collections WHERE OWN ORDER BY model",
            &["document", "queue", "table"],
        ),
        (
            "SELECT DISTINCT model FROM red.collections WHERE OWN ORDER BY model LIMIT 1 OFFSET 2",
            &["table"],
        ),
        (
            "SELECT c.name, ROW_NUMBER() OVER (ORDER BY c.name DESC) AS n FROM red.collections c WHERE c.OWN ORDER BY c.name LIMIT 1",
            &["list_a|4"],
        ),
        // A plain list is what it was.
        (
            "SELECT name FROM red.collections WHERE OWN ORDER BY name DESC LIMIT 2",
            &["list_d", "list_c"],
        ),
    ] {
        let found = rows(&runtime, &sql.replace("OWN", own));
        if found != expected {
            wrong.push(format!("{sql}: {found:?}, not {expected:?}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// The answer is the same as over a SELECT in FROM.
#[test]
fn every_list_counts_its_rows() {
    let runtime = setup();
    for list in [
        "red.collections",
        "red.columns",
        "red.control_events",
        "red.documents",
        "red.indices",
        "red.policies",
        "red.queues",
        "red.retention",
        "red.show_indexes",
        "red.tables",
        "red.versioned",
    ] {
        let direct = rows(&runtime, &format!("SELECT COUNT(*) AS n FROM {list}"));
        let nested = format!("SELECT COUNT(*) AS n FROM (SELECT * FROM {list}) a");
        assert_eq!(direct, rows(&runtime, &nested), "{list}");
        assert_eq!(direct.len(), 1, "{list}");
    }
}

#[test]
fn a_view_of_a_list_can_be_counted() {
    let runtime = setup();
    runtime
        .execute_query("CREATE VIEW list_view AS SELECT name, model FROM red.tables")
        .expect("view");
    let sql = "SELECT COUNT(*) AS n FROM list_view WHERE name IN ('list_a', 'list_b')";
    assert_eq!(rows(&runtime, sql), ["2"]);
}
