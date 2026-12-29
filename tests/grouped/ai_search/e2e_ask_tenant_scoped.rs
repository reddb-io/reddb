use reddb::application::SearchContextInput;
use reddb::runtime::mvcc::{
    clear_current_connection_id, set_current_connection_id, set_current_tenant,
};
use reddb::RedDBRuntime;

use super::support::PersistentRuntime;

fn open_runtime() -> PersistentRuntime {
    super::support::persistent_test_runtime("ask-tenant-scoped")
}

fn exec(rt: &RedDBRuntime, sql: &str) {
    rt.execute_query(sql)
        .unwrap_or_else(|err| panic!("{sql}: {err:?}"));
}

#[test]
fn ask_corpus_scoped_to_current_tenant() {
    let rt = open_runtime();

    exec(
        &rt,
        "CREATE TABLE notes (id INT, body TEXT, tenant_id TEXT) TENANT BY (tenant_id)",
    );

    exec(
        &rt,
        "INSERT INTO notes (id, body, tenant_id) VALUES \
           (1, 'acme launch plan', 'acme'), \
           (2, 'globex quarterly revenue', 'globex')",
    );

    set_current_connection_id(100);

    set_current_tenant("acme".to_string());
    let result = rt
        .search_context_input(SearchContextInput {
            query: "revenue".to_string(),
            field: None,
            vector: None,
            collections: None,
            limit: Some(10),
            graph_depth: None,
            graph_max_edges: None,
            max_cross_refs: None,
            follow_cross_refs: None,
            expand_graph: None,
            global_scan: Some(true),
            reindex: Some(false),
            min_score: Some(0.0),
        })
        .expect("search_context acme/revenue");
    assert!(
        total_matches(&result) == 0,
        "acme session must not see globex rows — found {} matches",
        total_matches(&result)
    );

    let result = rt
        .search_context_input(SearchContextInput {
            query: "launch".to_string(),
            field: None,
            vector: None,
            collections: None,
            limit: Some(10),
            graph_depth: None,
            graph_max_edges: None,
            max_cross_refs: None,
            follow_cross_refs: None,
            expand_graph: None,
            global_scan: Some(true),
            reindex: Some(false),
            min_score: Some(0.0),
        })
        .expect("search_context acme/launch");
    assert!(
        total_matches(&result) > 0,
        "acme session must see its own 'launch' row"
    );

    set_current_tenant("globex".to_string());
    let result = rt
        .search_context_input(SearchContextInput {
            query: "launch".to_string(),
            field: None,
            vector: None,
            collections: None,
            limit: Some(10),
            graph_depth: None,
            graph_max_edges: None,
            max_cross_refs: None,
            follow_cross_refs: None,
            expand_graph: None,
            global_scan: Some(true),
            reindex: Some(false),
            min_score: Some(0.0),
        })
        .expect("search_context globex/launch");
    assert!(
        total_matches(&result) == 0,
        "globex session must not see acme rows — found {} matches",
        total_matches(&result)
    );

    let result = rt
        .search_context_input(SearchContextInput {
            query: "revenue".to_string(),
            field: None,
            vector: None,
            collections: None,
            limit: Some(10),
            graph_depth: None,
            graph_max_edges: None,
            max_cross_refs: None,
            follow_cross_refs: None,
            expand_graph: None,
            global_scan: Some(true),
            reindex: Some(false),
            min_score: Some(0.0),
        })
        .expect("search_context globex/revenue");
    assert!(
        total_matches(&result) > 0,
        "globex session must see its own 'revenue' row"
    );

    clear_current_connection_id();
}

fn total_matches(result: &reddb::runtime::ContextSearchResult) -> usize {
    result.tables.len() + result.vectors.len() + result.documents.len() + result.key_values.len()
}
