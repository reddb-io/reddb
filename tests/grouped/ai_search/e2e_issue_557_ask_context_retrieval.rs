use reddb::application::SearchContextInput;
use reddb::RedDBRuntime;
use reddb_types::Value;

use super::support::PersistentRuntime;

fn open_rt() -> PersistentRuntime {
    super::support::persistent_test_runtime("issue-557-ask-context")
}

fn exec(rt: &RedDBRuntime, sql: &str) {
    rt.execute_query(sql)
        .unwrap_or_else(|err| panic!("{sql}: {err:?}"));
}

fn seed_multi_model(rt: &RedDBRuntime) {
    exec(
        rt,
        "CREATE TABLE incidents (id TEXT PRIMARY KEY, title TEXT, status TEXT) \
         WITH CONTEXT INDEX ON (id, title, status)",
    );
    exec(
        rt,
        "INSERT INTO incidents (id, title, status) VALUES \
           ('INC-557', 'gateway latency spike', 'open'), \
           ('INC-558', 'unrelated drill', 'closed')",
    );

    exec(
        rt,
        "INSERT INTO runbooks DOCUMENT VALUES \
         ({\"title\":\"gateway recovery\",\"summary\":\"restart gateway nodes\"})",
    );
    exec(
        rt,
        "INSERT INTO runbooks DOCUMENT VALUES \
         ({\"title\":\"db rotation\",\"summary\":\"rotate credentials\"})",
    );

    exec(
        rt,
        "INSERT INTO settings KV (key, value) VALUES ('gateway timeout', '5000ms')",
    );
    exec(
        rt,
        "INSERT INTO settings KV (key, value) VALUES ('cache ttl', '60s')",
    );

    exec(
        rt,
        "INSERT INTO topology NODE (label, node_type, role) VALUES \
           ('gateway', 'Host', 'edge')",
    );
    exec(
        rt,
        "INSERT INTO topology NODE (label, node_type, role) VALUES \
           ('database', 'Host', 'storage')",
    );

    exec(
        rt,
        "INSERT INTO notes VECTOR (dense, content) VALUES \
           ([1.0, 0.0], 'gateway healthcheck guide')",
    );
    exec(
        rt,
        "INSERT INTO notes VECTOR (dense, content) VALUES \
           ([0.0, 1.0], 'unrelated marshmallow note')",
    );
}

fn search(rt: &RedDBRuntime, query: &str) -> reddb::runtime::ContextSearchResult {
    rt.search_context_input(SearchContextInput {
        query: query.to_string(),
        field: None,
        vector: None,
        collections: None,
        limit: Some(20),
        graph_depth: Some(2),
        graph_max_edges: None,
        max_cross_refs: None,
        follow_cross_refs: Some(true),
        expand_graph: Some(true),
        global_scan: Some(true),
        reindex: Some(true),
        min_score: Some(0.0),
    })
    .expect("search_context should succeed")
}

#[test]
fn issue_557_retrieval_surfaces_rows_bucket() {
    let rt = open_rt();
    seed_multi_model(&rt);
    let result = search(&rt, "gateway");

    assert!(
        !result.tables.is_empty(),
        "rows bucket must surface the seeded incident — got {:#?}",
        result.summary
    );
    let collections: Vec<_> = result
        .tables
        .iter()
        .map(|e| e.collection.as_str())
        .collect();
    assert!(
        collections.contains(&"incidents"),
        "rows bucket should name the 'incidents' collection, got {collections:?}"
    );
}

#[test]
fn issue_557_retrieval_surfaces_documents_bucket() {
    let rt = open_rt();
    seed_multi_model(&rt);
    let result = search(&rt, "gateway");

    assert!(
        !result.documents.is_empty(),
        "documents bucket must surface the seeded runbook — got {:#?}",
        result.summary
    );
    let collections: Vec<_> = result
        .documents
        .iter()
        .map(|e| e.collection.as_str())
        .collect();
    assert!(
        collections.contains(&"runbooks"),
        "documents bucket should name the 'runbooks' collection, got {collections:?}"
    );
}

#[test]
fn issue_557_retrieval_surfaces_kv_bucket() {
    let rt = open_rt();
    seed_multi_model(&rt);
    let result = search(&rt, "gateway");

    assert!(
        !result.key_values.is_empty(),
        "kv bucket must surface the seeded setting — got {:#?}",
        result.summary
    );
    let collections: Vec<_> = result
        .key_values
        .iter()
        .map(|e| e.collection.as_str())
        .collect();
    assert!(
        collections.contains(&"settings"),
        "kv bucket should name the 'settings' collection, got {collections:?}"
    );
}

#[test]
fn issue_557_retrieval_surfaces_graph_bucket() {
    let rt = open_rt();
    seed_multi_model(&rt);
    let result = search(&rt, "gateway");

    assert!(
        !result.graph.nodes.is_empty(),
        "graph bucket must surface the seeded node — got {:#?}",
        result.summary
    );
}

#[test]
fn issue_557_retrieval_surfaces_vectors_bucket() {
    let rt = open_rt();
    seed_multi_model(&rt);
    let result = search(&rt, "gateway");

    assert!(
        !result.vectors.is_empty(),
        "vectors bucket must surface the seeded note — got {:#?}",
        result.summary
    );
    let collections: Vec<_> = result
        .vectors
        .iter()
        .map(|e| e.collection.as_str())
        .collect();
    assert!(
        collections.contains(&"notes"),
        "vectors bucket should name the 'notes' collection, got {collections:?}"
    );
}

#[test]
fn issue_557_deterministic_count_routes_to_sql_engine() {
    let rt = open_rt();
    seed_multi_model(&rt);

    let result = rt
        .execute_query("SELECT COUNT(*) AS count FROM incidents")
        .expect("COUNT(*) must execute on the SQL engine");

    assert_eq!(
        result.engine, "runtime-table",
        "deterministic aggregate must land on the runtime-table engine, got {:?}",
        result.engine
    );

    let record = result
        .result
        .records
        .first()
        .expect("COUNT(*) returns one record");
    let count = match record.get("count") {
        Some(Value::Integer(n)) => *n,
        Some(Value::UnsignedInteger(n)) => i64::try_from(*n).expect("count fits i64"),
        other => panic!("count column should be integer-valued, got {other:?}"),
    };
    assert_eq!(count, 2, "COUNT(*) over incidents must equal 2");
}

#[test]
fn issue_557_deterministic_sum_routes_to_sql_engine() {
    let rt = open_rt();
    exec(
        &rt,
        "CREATE TABLE orders (id TEXT PRIMARY KEY, amount INTEGER)",
    );
    exec(
        &rt,
        "INSERT INTO orders (id, amount) VALUES ('A', 10), ('B', 25), ('C', 7)",
    );

    let result = rt
        .execute_query("SELECT SUM(amount) AS total FROM orders")
        .expect("SUM must execute on the SQL engine");

    assert_eq!(
        result.engine, "runtime-table",
        "SUM must route to runtime-table, got {:?}",
        result.engine
    );

    let record = result
        .result
        .records
        .first()
        .expect("SUM returns one record");
    let total = match record.get("total") {
        Some(Value::Integer(n)) => *n,
        Some(Value::UnsignedInteger(n)) => i64::try_from(*n).expect("total fits i64"),
        Some(Value::Float(f)) => *f as i64,
        other => panic!("total column should be numeric, got {other:?}"),
    };
    assert_eq!(total, 42, "SUM(amount) = 10 + 25 + 7 must equal 42");
}

#[test]
fn issue_557_engine_marker_distinguishes_sql_from_ai_paths() {
    let rt = open_rt();
    seed_multi_model(&rt);

    let sql_result = rt
        .execute_query("SELECT COUNT(*) AS count FROM incidents")
        .expect("SQL count");
    assert_eq!(sql_result.engine, "runtime-table");
    let sql_record = sql_result
        .result
        .records
        .first()
        .expect("SQL returns one record");
    assert!(
        sql_record.get("provider").is_none(),
        "engine-derived records must NOT carry a 'provider' attribution column — \
         that column is the LLM-derived signal"
    );
    assert!(
        sql_record.get("answer").is_none(),
        "engine-derived records must NOT carry an 'answer' column — that column \
         is the LLM-derived signal"
    );
}
