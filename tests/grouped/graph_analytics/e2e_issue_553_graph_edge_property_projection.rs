use crate::runtime_ext::{exec, only_record, rt as runtime};
#[path = "../../support/mod.rs"]
mod support;

use reddb::storage::query::UnifiedRecord;
use reddb_types::Value;

fn text_value(row: &UnifiedRecord, column: &str) -> String {
    match row.get(column) {
        Some(Value::Text(value)) => value.to_string(),
        other => panic!("expected text column {column}, got {other:?}"),
    }
}

#[test]
fn edge_insert_accepts_property_bag() {
    let rt = runtime();
    exec(
        &rt,
        "INSERT INTO tales NODE (label, name) VALUES ('hansel', 'Hansel')",
    );
    exec(
        &rt,
        "INSERT INTO tales NODE (label, name) VALUES ('gretel', 'Gretel')",
    );

    let edge = exec(
        &rt,
        "INSERT INTO tales EDGE (label, from_rid, to_rid, evidence, mood) VALUES \
         ('HAS_TRAIT', 'hansel', 'gretel', 'siblings in the forest', 'wary') RETURNING *",
    );
    let row = only_record(&edge);
    assert_eq!(text_value(row, "kind"), "edge");
    assert_eq!(text_value(row, "label"), "HAS_TRAIT");
    assert_eq!(text_value(row, "evidence"), "siblings in the forest");
    assert_eq!(text_value(row, "mood"), "wary");
}

#[test]
fn graph_match_projects_edge_property_evidence() {
    let rt = runtime();
    exec(
        &rt,
        "INSERT INTO tales NODE (label, name) VALUES ('hansel', 'Hansel')",
    );
    exec(
        &rt,
        "INSERT INTO tales NODE (label, name) VALUES ('gretel', 'Gretel')",
    );
    exec(
        &rt,
        "INSERT INTO tales EDGE (label, from_rid, to_rid, evidence) VALUES \
         ('HAS_TRAIT', 'hansel', 'gretel', 'siblings in the forest')",
    );

    let matched = exec(
        &rt,
        "MATCH (a)-[r:HAS_TRAIT]->(b) \
         WHERE a.label = 'hansel' \
         RETURN r.evidence",
    );
    let row = only_record(&matched);
    assert_eq!(text_value(row, "r.evidence"), "siblings in the forest");
}

#[test]
fn graph_match_missing_edge_property_projects_as_null() {
    let rt = runtime();
    exec(
        &rt,
        "INSERT INTO tales NODE (label, name) VALUES ('hansel', 'Hansel')",
    );
    exec(
        &rt,
        "INSERT INTO tales NODE (label, name) VALUES ('gretel', 'Gretel')",
    );
    exec(
        &rt,
        "INSERT INTO tales EDGE (label, from_rid, to_rid) VALUES \
         ('HAS_TRAIT', 'hansel', 'gretel')",
    );

    let matched = exec(
        &rt,
        "MATCH (a)-[r:HAS_TRAIT]->(b) \
         WHERE a.label = 'hansel' \
         RETURN r.evidence",
    );
    let row = only_record(&matched);
    let projected = row.get("r.evidence");
    assert!(
        matches!(projected, Some(Value::Null) | None),
        "missing edge property must project as Null (got {projected:?})"
    );
}

#[test]
fn graph_edge_property_query_regression_smoke() {
    let rt = runtime();
    exec(
        &rt,
        "INSERT INTO tales NODE (label, name) VALUES ('hansel', 'Hansel')",
    );
    exec(
        &rt,
        "INSERT INTO tales NODE (label, name) VALUES ('gretel', 'Gretel')",
    );
    exec(
        &rt,
        "INSERT INTO tales EDGE (label, from_rid, to_rid, evidence) VALUES \
         ('HAS_TRAIT', 'hansel', 'gretel', 'siblings in the forest')",
    );

    let res = exec(
        &rt,
        "MATCH (a)-[r:HAS_TRAIT]->(b) \
         WHERE a.label = 'hansel' \
         RETURN a.name, b.name, r.evidence",
    );
    let row = only_record(&res);
    assert_eq!(text_value(row, "a.name"), "Hansel");
    assert_eq!(text_value(row, "b.name"), "Gretel");
    assert_eq!(text_value(row, "r.evidence"), "siblings in the forest");
}
