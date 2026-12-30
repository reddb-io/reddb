#[path = "support/runtime_ext.rs"]
mod runtime_ext;
use reddb_server::{RedDBRuntime, RuntimeQueryResult};
use reddb_types::Value;
use runtime_ext::RuntimeTestExt;

fn names(res: &RuntimeQueryResult) -> Vec<String> {
    res.result
        .records
        .iter()
        .map(|r| match r.get("name") {
            Some(Value::Text(t)) => t.to_string(),
            other => panic!("expected text `name`, got {other:?}"),
        })
        .collect()
}

fn seeded_runtime() -> RedDBRuntime {
    let rt = RedDBRuntime::in_memory().expect("runtime boots");
    rt.exec("CREATE DOCUMENT docs");
    for (name, score) in [("alice", 30), ("bob", 10), ("carol", 50), ("dave", 20)] {
        rt.exec(&format!(
            "INSERT INTO docs DOCUMENT VALUES ({{\"name\":\"{name}\",\"score\":{score}}})"
        ));
    }
    rt.exec("CREATE INDEX idx_score ON docs (score) USING BTREE");
    rt
}

#[test]
fn create_index_declares_ordered_index_on_document_field() {
    let rt = seeded_runtime();
    assert!(
        rt.index_store_ref().sorted.has_index("docs", "score"),
        "CREATE INDEX ... USING BTREE must register an ordered index on the document field"
    );
    rt.exec("CREATE INDEX idx_body_score ON docs (body.score) USING BTREE");
    assert!(
        rt.index_store_ref().sorted.has_index("docs", "body.score"),
        "dotted document-path ordered index must be registered"
    );
}

#[test]
fn range_predicates_resolve_via_ordered_index() {
    let rt = seeded_runtime();
    let gt = rt.exec("SELECT name FROM docs WHERE score > 20 ORDER BY score ASC");
    assert_eq!(names(&gt), vec!["alice", "carol"]);
    let lt = rt.exec("SELECT name FROM docs WHERE score < 30 ORDER BY score ASC");
    assert_eq!(names(&lt), vec!["bob", "dave"]);
    let between = rt.exec("SELECT name FROM docs WHERE score BETWEEN 15 AND 35 ORDER BY score ASC");
    assert_eq!(names(&between), vec!["dave", "alice"]);
}

#[test]
fn order_by_and_top_n_return_correctly_ordered_results() {
    let rt = seeded_runtime();
    let asc = rt.exec("SELECT name FROM docs ORDER BY score ASC");
    assert_eq!(names(&asc), vec!["bob", "dave", "alice", "carol"]);
    let desc = rt.exec("SELECT name FROM docs ORDER BY score DESC");
    assert_eq!(names(&desc), vec!["carol", "alice", "dave", "bob"]);
    let top2 = rt.exec("SELECT name FROM docs ORDER BY score DESC LIMIT 2");
    assert_eq!(names(&top2), vec!["carol", "alice"]);
    let next = rt.exec("SELECT name FROM docs ORDER BY score DESC LIMIT 2 OFFSET 2");
    assert_eq!(names(&next), vec!["dave", "bob"]);
}

#[test]
fn equality_resolves_with_hash_index_retained() {
    let rt = seeded_runtime();
    let eq = rt.exec("SELECT name FROM docs WHERE score = 50");
    assert_eq!(names(&eq), vec!["carol"]);
    rt.exec("CREATE INDEX idx_name ON docs (name) USING HASH");
    let by_name = rt.exec("SELECT name, score FROM docs WHERE name = 'dave'");
    assert_eq!(names(&by_name), vec!["dave"]);
    assert_eq!(
        match by_name.result.records[0].get("score") {
            Some(Value::Integer(v)) => *v,
            other => panic!("expected integer score, got {other:?}"),
        },
        20
    );
}

#[test]
fn ordered_index_refreshes_on_insert_update_delete() {
    let rt = seeded_runtime();
    rt.exec("INSERT INTO docs DOCUMENT VALUES ({\"name\":\"eve\",\"score\":5})");
    let after_insert = rt.exec("SELECT name FROM docs ORDER BY score ASC");
    assert_eq!(
        names(&after_insert),
        vec!["eve", "bob", "dave", "alice", "carol"]
    );
    rt.exec("UPDATE docs SET score = 99 WHERE name = 'bob'");
    let after_update = rt.exec("SELECT name FROM docs WHERE score > 40 ORDER BY score ASC");
    assert_eq!(names(&after_update), vec!["carol", "bob"]);
    rt.exec("DELETE FROM docs WHERE name = 'carol'");
    let after_delete = rt.exec("SELECT name FROM docs WHERE score > 40 ORDER BY score ASC");
    assert_eq!(names(&after_delete), vec!["bob"]);
    let final_order = rt.exec("SELECT name FROM docs ORDER BY score ASC");
    assert_eq!(names(&final_order), vec!["eve", "dave", "alice", "bob"]);
}
