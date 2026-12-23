//! B-600: after a restart the rows are on disk and not in memory. The `red.*`
//! views, the catalog and `ANALYZE` must show the same as before.

use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

fn open(folder: &tempfile::TempDir) -> RedDBRuntime {
    RedDBRuntime::with_options(RedDBOptions::persistent(folder.path().join("data.rdb")))
        .expect("open the database")
}

fn exec(rt: &RedDBRuntime, sql: &str) {
    rt.execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error:?}"));
}

/// The value without the quotes that `display_string` puts around a text.
fn text(value: &Value) -> String {
    match value {
        Value::Text(text) => text.to_string(),
        value => value.display_string(),
    }
}

/// The rows as sorted text, because a view promises no order.
fn rows(rt: &RedDBRuntime, columns: &str, from: &str) -> Vec<String> {
    let sql = format!("SELECT * FROM {from}");
    let answer = rt
        .execute_query(&sql)
        .unwrap_or_else(|error| panic!("{sql}: {error:?}"));
    let mut rows: Vec<String> = answer
        .result
        .records
        .iter()
        .map(|record| {
            columns
                .split(", ")
                .map(|column| record.get(column).map_or("missing".to_string(), text))
                .collect::<Vec<_>>()
                .join(" | ")
        })
        .collect();
    rows.sort();
    rows
}

const VIEWS: [(&str, &str); 9] = [
    (
        "name, model, entities",
        "red.collections WHERE name IN ('people', 'notes', 'links', 'jobs', 'cpu')",
    ),
    (
        "name, node_count, edge_count, node_labels, edge_labels",
        "red.graphs WHERE name = 'links'",
    ),
    (
        "name, document_count, inferred_field_count",
        "red.documents WHERE name = 'notes'",
    ),
    (
        "name, row_count, downsample_policies",
        "red.timeseries WHERE name = 'cpu'",
    ),
    (
        "name, mode, depth, total_pending, dlq_target, internal",
        "red.queues WHERE name IN ('jobs', 'failed_jobs')",
    ),
    (
        "queue, group, message_id, attempts",
        "red.queue_pending WHERE queue = 'jobs'",
    ),
    (
        "collection, name, type, nullable",
        "red.columns WHERE collection IN ('people', 'notes')",
    ),
    (
        "collection, entity, metric, value",
        // The position in the change feed starts again with the server.
        "red.stats WHERE collection IN ('people', 'notes', 'links', 'cpu') AND metric <> 'current_lsn' AND metric <> 'projection_lag'",
    ),
    (
        "collection, entity, metric, value",
        "red.stats WHERE collection = 'jobs' AND metric <> 'current_lsn' AND metric <> 'projection_lag'",
    ),
];

#[test]
fn views_show_the_same_after_a_restart() {
    let folder = tempfile::tempdir().expect("folder");
    let rt = open(&folder);
    exec(&rt, "CREATE TABLE people (id INTEGER, name TEXT)");
    exec(
        &rt,
        "INSERT INTO people (id, name) VALUES (1, 'Ann'), (2, 'Bob'), (3, 'Cid')",
    );
    exec(&rt, "CREATE DOCUMENT notes");
    exec(
        &rt,
        r#"INSERT INTO notes DOCUMENT VALUES ({"title": "one", "stars": 3})"#,
    );
    exec(
        &rt,
        r#"INSERT INTO notes DOCUMENT VALUES ({"title": "two", "draft": true})"#,
    );
    exec(&rt, "CREATE GRAPH links");
    for label in ["alice", "bob"] {
        exec(
            &rt,
            &format!("INSERT INTO links NODE (label, node_type) VALUES ('{label}', 'User')"),
        );
    }
    let ids = rows(&rt, "rid", "links");
    exec(
        &rt,
        &format!(
            "INSERT INTO links EDGE (label, from_rid, to_rid) VALUES ('knows', {}, {})",
            ids[0], ids[1]
        ),
    );
    exec(
        &rt,
        "CREATE TIMESERIES cpu RETENTION 90 d DOWNSAMPLE 1h:5m:avg",
    );
    exec(
        &rt,
        "INSERT INTO cpu (metric, value, timestamp) VALUES ('load', 0.5, 1000)",
    );
    exec(&rt, "CREATE QUEUE failed_jobs");
    exec(&rt, "CREATE QUEUE jobs WITH DLQ failed_jobs MAX_ATTEMPTS 7");
    exec(&rt, "QUEUE GROUP CREATE jobs workers");
    exec(&rt, "QUEUE PUSH jobs 'first'");
    exec(&rt, "QUEUE PUSH jobs 'second'");
    exec(&rt, "QUEUE READ jobs GROUP workers CONSUMER one COUNT 1");

    let before = VIEWS.map(|(columns, from)| rows(&rt, columns, from));
    // Otherwise two empty answers would be the same too.
    assert_eq!(before[0].len(), 5, "{:?}", before[0]);
    assert!(
        before[1][0].starts_with("links | 2 | 1 | "),
        "{:?}",
        before[1]
    );
    // `title`, `stars`, `draft` and `body`.
    assert_eq!(before[2], ["notes | 2 | 4"]);
    assert_eq!(before[5].len(), 1, "{:?}", before[5]);
    for (answer, (_, from)) in before.iter().zip(VIEWS) {
        assert!(!answer.is_empty(), "{from}");
    }
    let attempts = max_attempts(&rt);
    assert_eq!(attempts, 7);
    rt.checkpoint().expect("checkpoint");
    drop(rt);

    let rt = open(&folder);
    let resident = |name: &str| {
        let store = rt.db().store();
        store
            .get_collection(name)
            .expect("collection")
            .query_all(|_| true)
            .len()
    };
    // The test means nothing when the restart has loaded the rows.
    for name in ["people", "notes", "links", "jobs", "red.queue.meta"] {
        assert_eq!(resident(name), 0, "{name} is in memory");
    }
    for (before, (columns, from)) in before.iter().zip(VIEWS) {
        assert_eq!(&rows(&rt, columns, from), before, "{from}");
    }
    assert_eq!(max_attempts(&rt), attempts, "queue settings in the catalog");
}

/// `red.columns` reads only a part of a large collection. A field that came with
/// the last document must be there, whether it is on disk or in memory.
#[test]
fn columns_have_the_fields_of_the_newest_documents() {
    let folder = tempfile::tempdir().expect("folder");
    let rt = open(&folder);
    exec(&rt, "CREATE DOCUMENT notes");
    // More than are read from the start.
    for _ in 0..11 {
        let documents = vec![r#"({"title": "old"})"#; 1_000].join(", ");
        exec(
            &rt,
            &format!("INSERT INTO notes DOCUMENT VALUES {documents}"),
        );
    }
    exec(
        &rt,
        r#"INSERT INTO notes DOCUMENT VALUES ({"title": "new", "on_disk": 1})"#,
    );
    rt.checkpoint().expect("checkpoint");
    drop(rt);

    let rt = open(&folder);
    let fields = |rt: &RedDBRuntime| {
        rows(
            rt,
            "name, nullable",
            "red.columns WHERE collection = 'notes'",
        )
    };
    let has = |fields: &[String], name: &str| fields.contains(&format!("{name} | true"));
    let found = fields(&rt);
    assert!(has(&found, "on_disk"), "{found:?}");
    assert!(found.contains(&"title | false".to_string()), "{found:?}");
    exec(
        &rt,
        r#"INSERT INTO notes DOCUMENT VALUES ({"title": "new", "in_memory": 1})"#,
    );
    let found = fields(&rt);
    assert!(has(&found, "on_disk"), "{found:?}");
    assert!(has(&found, "in_memory"), "{found:?}");
}

fn max_attempts(rt: &RedDBRuntime) -> u32 {
    let catalog = rt.catalog();
    let jobs = catalog.collections.iter().find(|item| item.name == "jobs");
    jobs.expect("jobs")
        .queue_max_attempts
        .expect("a queue has this setting")
}

#[test]
fn analyze_counts_the_rows_on_disk_and_keeps_one_entry() {
    let folder = tempfile::tempdir().expect("folder");
    let rt = open(&folder);
    exec(&rt, "CREATE TABLE people (id INTEGER, name TEXT)");
    exec(
        &rt,
        "INSERT INTO people (id, name) VALUES (1, 'Ann'), (2, 'Bob'), (3, 'Cid')",
    );
    exec(&rt, "ANALYZE people");
    rt.checkpoint().expect("checkpoint");
    drop(rt);

    let rt = open(&folder);
    exec(&rt, "ANALYZE people");
    let mut entries = Vec::new();
    rt.db()
        .store()
        .get_collection("red.query.stats_catalog")
        .expect("statistics")
        .try_for_each_entity(usize::MAX, |entity| {
            let row = entity.data.as_row().expect("row");
            let field = |name: &str| row.get_field(name).map(text);
            if field("table").as_deref() == Some("people") {
                entries.push((field("kind"), field("column"), field("row_count")));
            }
            true
        })
        .expect("read the statistics");
    let tables: Vec<_> = entries
        .iter()
        .filter(|(kind, ..)| kind.as_deref() == Some("table"))
        .collect();
    assert_eq!(tables.len(), 1, "{entries:?}");
    assert_eq!(tables[0].2.as_deref(), Some("3"), "{entries:?}");
    let columns = entries
        .iter()
        .filter(|(kind, ..)| kind.as_deref() == Some("column"));
    assert_eq!(columns.count(), 2, "{entries:?}");
}
