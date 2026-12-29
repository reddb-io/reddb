use crate::runtime_ext::RuntimeTestExt;
use reddb::storage::query::UnifiedRecord;
use reddb::RedDBRuntime;
use reddb_types::Value;

fn runtime() -> RedDBRuntime {
    RedDBRuntime::in_memory().expect("runtime")
}

fn numeric(value: &Value) -> f64 {
    match value {
        Value::Integer(n) => *n as f64,
        Value::UnsignedInteger(n) => *n as f64,
        Value::Float(n) => *n,
        other => panic!("expected numeric value, got {other:?}"),
    }
}

fn first_numeric_for(record: &UnifiedRecord, candidates: &[&str]) -> f64 {
    for c in candidates {
        if let Some(v) = record.get(c) {
            return numeric(v);
        }
    }
    panic!(
        "expected one of {candidates:?} to be present as numeric in {record:?}",
        candidates = candidates
    );
}

fn seed_documents(rt: &RedDBRuntime, collection: &str) {
    rt.exec(&format!("CREATE DOCUMENT {collection}"));
    let docs = [
        r#"{"level":"info","score":10}"#,
        r#"{"level":"info","score":20}"#,
        r#"{"level":"warn","score":30}"#,
        r#"{"level":"warn","score":40}"#,
        r#"{"level":"error","score":50}"#,
    ];
    for d in docs {
        rt.exec(&format!("INSERT INTO {collection} DOCUMENT VALUES ({d})"));
    }
}

#[test]
fn repeated_document_inserts_keep_single_scalar_values_inside_their_containers() {
    let rt = runtime();
    rt.exec("CREATE DOCUMENT cached_docs");
    for score in [10, 20, 10] {
        rt.exec(&format!(
            r#"INSERT INTO cached_docs DOCUMENT VALUES ({{"score":{score}}})"#
        ));
    }
    let page = rt.exec("SELECT SUM(body.score) AS total FROM cached_docs");
    assert_eq!(page.result.records.len(), 1);
    assert_eq!(first_numeric_for(&page.result.records[0], &["total"]), 40.0);
}

#[test]
fn sql_count_star_over_document_collection() {
    let rt = runtime();
    seed_documents(&rt, "issue555_count_star");

    let page = rt.exec("SELECT COUNT(*) FROM issue555_count_star");
    assert_eq!(page.result.records.len(), 1);
    let record = &page.result.records[0];
    let count = first_numeric_for(record, &["COUNT(*)", "count(*)", "COUNT", "count"]);
    assert_eq!(count, 5.0);
}

#[test]
fn sql_count_star_as_count_returns_stable_count_column_name() {
    let rt = runtime();
    seed_documents(&rt, "issue555_count_alias");

    let page = rt.exec("SELECT COUNT(*) AS count FROM issue555_count_alias");
    assert_eq!(
        page.result.columns,
        vec!["count".to_string()],
        "COUNT(*) AS count must surface a column named exactly `count`; got {:?}",
        page.result.columns
    );
    assert_eq!(page.result.records.len(), 1);
    let record = &page.result.records[0];
    let value = record
        .get("count")
        .expect("record must have a field named `count`");
    assert_eq!(numeric(value), 5.0);
}

#[test]
fn sql_sum_over_document_collection() {
    let rt = runtime();
    seed_documents(&rt, "issue555_sum");

    let page = rt.exec("SELECT SUM(body.score) AS total FROM issue555_sum");
    assert_eq!(page.result.records.len(), 1);
    let record = &page.result.records[0];
    let total = numeric(record.get("total").expect("total column"));
    assert_eq!(total, 150.0);
}

#[test]
fn sql_avg_over_document_collection() {
    let rt = runtime();
    seed_documents(&rt, "issue555_avg");

    let page = rt.exec("SELECT AVG(body.score) AS avg_score FROM issue555_avg");
    assert_eq!(page.result.records.len(), 1);
    let record = &page.result.records[0];
    let avg = numeric(record.get("avg_score").expect("avg_score column"));
    assert_eq!(avg, 30.0);
}

#[test]
fn sql_min_over_document_collection() {
    let rt = runtime();
    seed_documents(&rt, "issue555_min");

    let page = rt.exec("SELECT MIN(body.score) AS lowest FROM issue555_min");
    assert_eq!(page.result.records.len(), 1);
    let record = &page.result.records[0];
    let min = numeric(record.get("lowest").expect("lowest column"));
    assert_eq!(min, 10.0);
}

#[test]
fn sql_max_over_document_collection() {
    let rt = runtime();
    seed_documents(&rt, "issue555_max");

    let page = rt.exec("SELECT MAX(body.score) AS max_score FROM issue555_max");
    assert_eq!(page.result.records.len(), 1);
    let record = &page.result.records[0];
    let max = numeric(record.get("max_score").expect("max_score column"));
    assert_eq!(max, 50.0);
}

#[test]
fn sql_group_by_body_field_with_count_alias() {
    let rt = runtime();
    seed_documents(&rt, "issue555_group_by");

    let page = rt.exec(
        "SELECT body.level, COUNT(*) AS count FROM issue555_group_by \
             GROUP BY body.level ORDER BY body.level",
    );
    assert_eq!(page.result.records.len(), 3);
    let mut tuples: Vec<(String, u64)> = page
        .result
        .records
        .iter()
        .map(|rec| {
            let level = ["body.level", "body.LEVEL", "level"]
                .iter()
                .find_map(|k| match rec.get(k) {
                    Some(Value::Text(s)) => Some(s.to_string()),
                    _ => None,
                })
                .unwrap_or_else(|| panic!("expected grouping key text value in {rec:?}"));
            let count = match rec.get("count") {
                Some(Value::Integer(n)) => *n as u64,
                Some(Value::UnsignedInteger(n)) => *n,
                Some(Value::Float(n)) => *n as u64,
                other => panic!("expected `count` column, got {other:?} in {rec:?}"),
            };
            (level, count)
        })
        .collect();
    tuples.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(
        tuples,
        vec![
            ("error".to_string(), 1),
            ("info".to_string(), 2),
            ("warn".to_string(), 2),
        ]
    );
}
