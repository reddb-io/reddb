use std::sync::Arc;
use std::time::Instant;

use reddb_server::auth::{
    enforcement_mode::PolicyEnforcementMode, policies::Policy, store::PrincipalRef, AuthConfig,
    AuthStore, Role, UserId,
};
use reddb_server::runtime::mvcc::{
    clear_current_auth_identity, clear_current_connection_id, set_current_auth_identity,
    set_current_connection_id,
};
use reddb_server::storage::EntityData;
use reddb_server::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
use reddb_types::Value;

struct ConnectionGuard;

impl ConnectionGuard {
    fn enter(connection_id: u64) -> Self {
        set_current_connection_id(connection_id);
        Self
    }
}

impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        clear_current_connection_id();
    }
}

struct AuthGuard;

impl AuthGuard {
    fn enter(username: &str, role: Role) -> Self {
        set_current_auth_identity(username.to_string(), role);
        Self
    }
}

impl Drop for AuthGuard {
    fn drop(&mut self) {
        clear_current_auth_identity();
    }
}

fn run(runtime: &RedDBRuntime, sql: &str) {
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

fn open_paged(path: &std::path::Path) -> RedDBRuntime {
    let options = RedDBOptions::persistent(path)
        .with_storage_profile(StorageDeployPreset::Embedded.selection())
        .expect("")
        .with_bounded_disk_residency(true)
        .with_memory_budget(1 << 30);
    RedDBRuntime::with_options(options).expect("")
}

fn entity_ids_from_result(result: &reddb_server::runtime::RuntimeQueryResult) -> Vec<u64> {
    result
        .result
        .records
        .iter()
        .map(|record| match record.get("entity_id") {
            Some(Value::UnsignedInteger(id)) => *id,
            Some(Value::Integer(id)) => u64::try_from(*id).expect(""),
            other => panic!("{other:?}"),
        })
        .collect()
}

fn seed_corpus(runtime: &RedDBRuntime, table: &str, total_rows: usize) {
    const BATCH_SIZE: usize = 500;
    assert_eq!(total_rows % BATCH_SIZE, 0);
    for batch_start in (0..total_rows).step_by(BATCH_SIZE) {
        let mut sql = format!("INSERT INTO {table} (id, body) VALUES ");
        for offset in 0..BATCH_SIZE {
            if offset > 0 {
                sql.push(',');
            }
            let id = batch_start + offset + 1;
            let body = if id % 40 == 0 {
                match (id / 40) % 4 {
                    0 => format!("reddb doc{id}"),
                    1 => format!("reddb embedded database engine doc{id}"),
                    2 => format!("reddb multimodel storage pager btree wal mvcc doc{id}"),
                    _ => format!(
                        "reddb search index performance benchmark document payload alpha beta gamma doc{id}"
                    ),
                }
            } else {
                format!(
                    "filler document number {id} with unrelated telemetry metrics archive payload"
                )
            };
            sql.push_str(&format!("({id}, '{body}')"));
        }
        run(runtime, &sql);
    }
}

#[test]
fn search_text_20k_context_index_and_paged_reopen_hits_inverted_index() {
    const TOTAL_ROWS: usize = 20_000;
    const LIMIT: usize = 50;
    let directory = tempfile::tempdir().expect("");
    let db_path = directory.path().join("search_text_20k.rdb");
    let expected_ids_before_reopen: Vec<u64>;
    {
        let runtime = open_paged(&db_path);
        run(&runtime, "SET CONFIG runtime.result_cache.enabled = false");
        run(
            &runtime,
            "CREATE TABLE articles (id INT PRIMARY KEY, body TEXT) WITH (context_index = true)",
        );
        run(
            &runtime,
            "CREATE TABLE articles_scan (id INT PRIMARY KEY, body TEXT)",
        );
        seed_corpus(&runtime, "articles", TOTAL_ROWS);
        seed_corpus(&runtime, "articles_scan", TOTAL_ROWS);
        let idx_start = Instant::now();
        let idx_result = runtime
            .search_text(
                "reddb".to_string(),
                Some(vec!["articles".to_string()]),
                None,
                None,
                None,
                Some(LIMIT),
                false,
            )
            .expect("");
        let idx_ms = idx_start.elapsed().as_secs_f64() * 1000.0;
        let scan_start = Instant::now();
        let scan_result = runtime
            .search_text(
                "reddb".to_string(),
                Some(vec!["articles_scan".to_string()]),
                None,
                None,
                None,
                Some(LIMIT),
                false,
            )
            .expect("");
        let scan_ms = scan_start.elapsed().as_secs_f64() * 1000.0;
        eprintln!(
            "SEARCH TEXT 20k docs: context_index={idx_ms:.2} ms (scanned={}), full_scan={scan_ms:.2} ms (scanned={})",
            idx_result.scanned, scan_result.scanned
        );
        assert_eq!(idx_result.matches.len(), LIMIT);
        assert_eq!(scan_result.matches.len(), LIMIT);
        assert!(idx_result.scanned <= LIMIT * 4);
        assert_eq!(scan_result.scanned, TOTAL_ROWS);
        let literal_res = runtime
            .execute_query("SEARCH TEXT 'reddb' COLLECTION articles LIMIT 50")
            .expect("");
        let param_res = runtime
            .execute_query_with_params(
                "SEARCH TEXT $1 COLLECTION articles LIMIT 50",
                &[Value::text("reddb")],
            )
            .expect("");
        let both_params_res = runtime
            .execute_query_with_params(
                "SEARCH TEXT $1 COLLECTION articles LIMIT $2",
                &[Value::text("reddb"), Value::Integer(25)],
            )
            .expect("");
        let literal_ids = entity_ids_from_result(&literal_res);
        let param_ids = entity_ids_from_result(&param_res);
        let both_params_ids = entity_ids_from_result(&both_params_res);
        assert_eq!(literal_ids.len(), LIMIT);
        assert_eq!(param_ids, literal_ids);
        assert_eq!(both_params_ids.as_slice(), &literal_ids[..25]);
        expected_ids_before_reopen = literal_ids;
        runtime.checkpoint().expect("");
    }
    let reopened = open_paged(&db_path);
    run(&reopened, "SET CONFIG runtime.result_cache.enabled = false");
    assert!(reopened
        .db()
        .store()
        .context_index()
        .is_collection_enabled("articles"));
    let first_after_reopen = reopened
        .execute_query("SEARCH TEXT 'reddb' COLLECTION articles LIMIT 50")
        .expect("");
    assert_eq!(
        entity_ids_from_result(&first_after_reopen),
        expected_ids_before_reopen
    );
    let warm_start = Instant::now();
    let warm_result = reopened
        .search_text(
            "reddb".to_string(),
            Some(vec!["articles".to_string()]),
            None,
            None,
            None,
            Some(LIMIT),
            false,
        )
        .expect("");
    let warm_ms = warm_start.elapsed().as_secs_f64() * 1000.0;
    eprintln!(
        "SEARCH TEXT 20k docs post-reopen warm: {warm_ms:.2} ms (scanned={})",
        warm_result.scanned
    );
    assert_eq!(warm_result.matches.len(), LIMIT);
    assert!(warm_result.scanned <= LIMIT * 4);
    let param_after_reopen = reopened
        .execute_query_with_params(
            "SEARCH TEXT $1 COLLECTION articles LIMIT 50",
            &[Value::text("reddb")],
        )
        .expect("");
    assert_eq!(
        entity_ids_from_result(&param_after_reopen),
        expected_ids_before_reopen
    );
}

#[test]
fn search_text_parameter_binding_variants_and_validation() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("");
    run(
        &runtime,
        "CREATE TABLE notes (id INT PRIMARY KEY, body TEXT) WITH (context_index = true)",
    );
    run(
        &runtime,
        "INSERT INTO notes (id, body) VALUES \
         (1, 'o''reilly reddb guide'), \
         (2, 'reddb internals handbook'), \
         (3, 'unrelated note')",
    );
    let literal = runtime
        .execute_query("SEARCH TEXT 'reddb' COLLECTION notes LIMIT 10")
        .expect("");
    let dollar_query = runtime
        .execute_query_with_params(
            "SEARCH TEXT $1 COLLECTION notes LIMIT 10",
            &[Value::text("reddb")],
        )
        .expect("");
    let question_params = runtime
        .execute_query_with_params(
            "SEARCH TEXT ? IN notes LIMIT ?",
            &[Value::text("reddb"), Value::Integer(10)],
        )
        .expect("");
    let expected_ids = entity_ids_from_result(&literal);
    assert_eq!(expected_ids.len(), 2);
    assert_eq!(entity_ids_from_result(&dollar_query), expected_ids);
    assert_eq!(entity_ids_from_result(&question_params), expected_ids);
    let quoted_param = runtime
        .execute_query_with_params(
            "SEARCH TEXT $1 COLLECTION notes LIMIT 10",
            &[Value::text("o'reilly")],
        )
        .expect("");
    assert_eq!(entity_ids_from_result(&quoted_param).len(), 1);
    let fuzzy_param = runtime
        .execute_query_with_params(
            "SEARCH TEXT $1 COLLECTION notes LIMIT 10 FUZZY",
            &[Value::text("handbok")],
        )
        .expect("");
    assert_eq!(entity_ids_from_result(&fuzzy_param).len(), 1);
    assert!(runtime
        .execute_query_with_params(
            "SEARCH TEXT $1 COLLECTION notes LIMIT 10",
            &[Value::Integer(42)],
        )
        .is_err());
    assert!(runtime
        .execute_query_with_params("SEARCH TEXT $1 COLLECTION notes LIMIT 10", &[])
        .is_err());
}

#[test]
fn search_text_context_index_mvcc_visibility_updates_and_deletes() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("");
    run(&runtime, "SET CONFIG runtime.result_cache.enabled = false");
    run(
        &runtime,
        "CREATE TABLE docs (id INT PRIMARY KEY, body TEXT) WITH (context_index = true)",
    );
    run(
        &runtime,
        "INSERT INTO docs (id, body) VALUES \
         (1, 'alpha reddb'), \
         (2, 'beta reddb'), \
         (3, 'gamma reddb')",
    );
    {
        let _writer = ConnectionGuard::enter(11);
        run(&runtime, "BEGIN");
        run(
            &runtime,
            "INSERT INTO docs (id, body) VALUES (4, 'uncommitted reddb')",
        );
        let own = runtime
            .execute_query("SEARCH TEXT 'uncommitted' COLLECTION docs LIMIT 10")
            .expect("");
        assert_eq!(entity_ids_from_result(&own).len(), 1);
    }
    {
        let _reader = ConnectionGuard::enter(12);
        let hidden = runtime
            .execute_query("SEARCH TEXT 'uncommitted' COLLECTION docs LIMIT 10")
            .expect("");
        assert!(hidden.result.records.is_empty());
        let visible = runtime
            .execute_query("SEARCH TEXT 'reddb' COLLECTION docs LIMIT 10")
            .expect("");
        assert_eq!(entity_ids_from_result(&visible).len(), 3);
    }
    {
        let _writer = ConnectionGuard::enter(11);
        run(&runtime, "ROLLBACK");
        let after_rollback = runtime
            .execute_query("SEARCH TEXT 'uncommitted' COLLECTION docs LIMIT 10")
            .expect("");
        assert!(after_rollback.result.records.is_empty());
    }
    run(&runtime, "DELETE FROM docs WHERE id = 2");
    let deleted_hit = runtime
        .execute_query("SEARCH TEXT 'beta' COLLECTION docs LIMIT 10")
        .expect("");
    assert!(deleted_hit.result.records.is_empty());
    let remaining_hits = runtime
        .execute_query("SEARCH TEXT 'reddb' COLLECTION docs LIMIT 10")
        .expect("");
    assert_eq!(entity_ids_from_result(&remaining_hits).len(), 2);
    run(
        &runtime,
        "UPDATE docs SET body = 'delta quantum' WHERE id = 1",
    );
    let stale_hit = runtime
        .execute_query("SEARCH TEXT 'alpha' COLLECTION docs LIMIT 10")
        .expect("");
    assert!(stale_hit.result.records.is_empty());
    let fresh_hit = runtime
        .execute_query("SEARCH TEXT 'quantum' COLLECTION docs LIMIT 10")
        .expect("");
    assert_eq!(entity_ids_from_result(&fresh_hit).len(), 1);
    {
        let _reader = ConnectionGuard::enter(21);
        run(&runtime, "BEGIN ISOLATION LEVEL REPEATABLE READ");
        let _ = runtime
            .execute_query("SELECT id FROM docs WHERE id = 3")
            .expect("");
    }
    {
        let _writer = ConnectionGuard::enter(22);
        run(
            &runtime,
            "UPDATE docs SET body = 'epsilon nova' WHERE id = 3",
        );
    }
    {
        let _reader = ConnectionGuard::enter(21);
        let old_snap = runtime
            .execute_query("SEARCH TEXT 'gamma' COLLECTION docs LIMIT 10")
            .expect("");
        assert_eq!(entity_ids_from_result(&old_snap).len(), 1);
        run(&runtime, "COMMIT");
    }
    let after_commit_old = runtime
        .execute_query("SEARCH TEXT 'gamma' COLLECTION docs LIMIT 10")
        .expect("");
    assert!(after_commit_old.result.records.is_empty());
    let after_commit_new = runtime
        .execute_query("SEARCH TEXT 'nova' COLLECTION docs LIMIT 10")
        .expect("");
    assert_eq!(entity_ids_from_result(&after_commit_new).len(), 1);
}

#[test]
fn search_text_context_index_enforces_rls_and_collection_permissions() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("");
    run(&runtime, "SET CONFIG runtime.result_cache.enabled = false");
    run(
        &runtime,
        "CREATE TABLE secret_docs (id INT PRIMARY KEY, owner TEXT, body TEXT) \
         WITH (context_index = true)",
    );
    let mut values = Vec::with_capacity(155);
    for id in 1..=150 {
        values.push(format!("({id}, 'bob', 'reddb confidential')"));
    }
    for id in 151..=155 {
        values.push(format!("({id}, 'alice', 'reddb confidential')"));
    }
    run(
        &runtime,
        &format!(
            "INSERT INTO secret_docs (id, owner, body) VALUES {}",
            values.join(",")
        ),
    );
    run(
        &runtime,
        "CREATE POLICY own ON secret_docs FOR SELECT TO read USING (owner = CURRENT_USER())",
    );
    run(
        &runtime,
        "ALTER TABLE secret_docs ENABLE ROW LEVEL SECURITY",
    );
    let auth = Arc::new(AuthStore::new(AuthConfig::strict()));
    auth.create_user("alice", "password", Role::Read).expect("");
    auth.create_user("denied_user", "password", Role::Read)
        .expect("");
    auth.put_policy(
        Policy::from_json_str(
            r#"{"id":"p_alice","version":1,"statements":[
                {"effect":"allow","actions":["select"],"resources":["database:*","table:*","collection:*"]}
            ]}"#,
        )
        .expect(""),
    )
    .expect("");
    auth.put_policy(
        Policy::from_json_str(
            r#"{"id":"p_denied","version":1,"statements":[
                {"effect":"allow","actions":["select"],"resources":["database:*","table:*","collection:*"]},
                {"effect":"deny","actions":["select"],"resources":["collection:secret_docs"]}
            ]}"#,
        )
        .expect(""),
    )
    .expect("");
    auth.attach_policy(PrincipalRef::User(UserId::platform("alice")), "p_alice")
        .expect("");
    auth.attach_policy(
        PrincipalRef::User(UserId::platform("denied_user")),
        "p_denied",
    )
    .expect("");
    auth.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
    runtime.set_auth_store(auth);
    {
        let _auth = AuthGuard::enter("alice", Role::Read);
        let dsl_res = runtime
            .search_text(
                "reddb".to_string(),
                Some(vec!["secret_docs".to_string()]),
                None,
                None,
                None,
                Some(10),
                false,
            )
            .expect("");
        assert_eq!(dsl_res.matches.len(), 5);
        for item in &dsl_res.matches {
            let EntityData::Row(row) = &item.entity.data else {
                panic!();
            };
            assert_eq!(row.get_field("owner"), Some(&Value::text("alice")));
        }
        let sql_res = runtime
            .execute_query_with_params(
                "SEARCH TEXT $1 COLLECTION secret_docs LIMIT 10",
                &[Value::text("reddb")],
            )
            .expect("");
        assert_eq!(entity_ids_from_result(&sql_res).len(), 5);
    }
    {
        let _auth = AuthGuard::enter("denied_user", Role::Read);
        let dsl_res = runtime
            .search_text(
                "reddb".to_string(),
                Some(vec!["secret_docs".to_string()]),
                None,
                None,
                None,
                Some(10),
                false,
            )
            .expect("");
        assert!(dsl_res.matches.is_empty());
        if let Ok(res) =
            runtime.execute_query("SEARCH TEXT 'reddb' COLLECTION secret_docs LIMIT 10")
        {
            assert!(res.result.records.is_empty());
        }
    }
}

#[test]
fn search_text_non_context_index_fuzzy_and_punctuation_fallback() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("");
    run(
        &runtime,
        "CREATE TABLE plain_docs (id INT PRIMARY KEY, body TEXT)",
    );
    run(
        &runtime,
        "CREATE TABLE indexed_docs (id INT PRIMARY KEY, body TEXT) WITH (context_index = true)",
    );
    for table in ["plain_docs", "indexed_docs"] {
        run(
            &runtime,
            &format!(
                "INSERT INTO {table} (id, body) VALUES \
                 (1, 'embedded database engine'), \
                 (2, 'critical alert!!! system check')"
            ),
        );
    }
    let plain_exact = runtime
        .execute_query("SEARCH TEXT 'database' COLLECTION plain_docs LIMIT 10")
        .expect("");
    assert_eq!(entity_ids_from_result(&plain_exact).len(), 1);
    let plain_fuzzy = runtime
        .execute_query("SEARCH TEXT 'databse' COLLECTION plain_docs LIMIT 10 FUZZY")
        .expect("");
    let indexed_fuzzy = runtime
        .execute_query("SEARCH TEXT 'databse' COLLECTION indexed_docs LIMIT 10 FUZZY")
        .expect("");
    assert_eq!(entity_ids_from_result(&plain_fuzzy).len(), 1);
    assert_eq!(entity_ids_from_result(&indexed_fuzzy).len(), 1);
    let punct = runtime
        .execute_query("SEARCH TEXT '!!!' COLLECTION indexed_docs LIMIT 10")
        .expect("");
    assert_eq!(entity_ids_from_result(&punct).len(), 1);
}

#[test]
fn context_index_fields_only_indexes_declared_columns_before_and_after_reopen() {
    let directory = tempfile::tempdir().expect("tempdir");
    let db_path = directory.path().join("context_index_fields.rdb");
    {
        let runtime = open_paged(&db_path);
        run(&runtime, "SET CONFIG runtime.result_cache.enabled = false");
        run(
            &runtime,
            "CREATE TABLE restricted (id INT PRIMARY KEY, col1 TEXT, col2 TEXT) \
             WITH CONTEXT INDEX ON (col1)",
        );
        run(
            &runtime,
            "CREATE TABLE all_fields (id INT PRIMARY KEY, col1 TEXT, col2 TEXT) \
             WITH (context_index = true)",
        );
        run(
            &runtime,
            "INSERT INTO restricted (id, col1, col2) VALUES \
             (1, 'alpha_indexed', 'omega_unindexed'), \
             (2, 'gamma_indexed', 'delta_unindexed')",
        );
        run(
            &runtime,
            "INSERT INTO all_fields (id, col1, col2) VALUES \
             (1, 'alpha_indexed', 'omega_indexed')",
        );

        let restricted_hit = runtime
            .execute_query("SEARCH TEXT 'alpha_indexed' COLLECTION restricted LIMIT 10")
            .expect("restricted col1 hit");
        assert_eq!(entity_ids_from_result(&restricted_hit).len(), 1);
        let restricted_miss = runtime
            .execute_query("SEARCH TEXT 'omega_unindexed' COLLECTION restricted LIMIT 10")
            .expect("restricted col2 miss");
        assert!(restricted_miss.result.records.is_empty());

        let all_col1 = runtime
            .execute_query("SEARCH TEXT 'alpha_indexed' COLLECTION all_fields LIMIT 10")
            .expect("all_fields col1 hit");
        let all_col2 = runtime
            .execute_query("SEARCH TEXT 'omega_indexed' COLLECTION all_fields LIMIT 10")
            .expect("all_fields col2 hit");
        assert_eq!(entity_ids_from_result(&all_col1).len(), 1);
        assert_eq!(entity_ids_from_result(&all_col2).len(), 1);
        runtime.checkpoint().expect("checkpoint");
    }

    let reopened = open_paged(&db_path);
    run(&reopened, "SET CONFIG runtime.result_cache.enabled = false");
    let ctx = reopened.db().store();
    assert_eq!(
        ctx.context_index()
            .collection_fields("restricted")
            .as_deref(),
        Some(&["col1".to_string()][..])
    );
    assert!(ctx
        .context_index()
        .collection_fields("all_fields")
        .is_none());

    let restricted_hit = reopened
        .execute_query("SEARCH TEXT 'alpha_indexed' COLLECTION restricted LIMIT 10")
        .expect("reopened restricted col1 hit");
    assert_eq!(entity_ids_from_result(&restricted_hit).len(), 1);
    let restricted_miss = reopened
        .execute_query("SEARCH TEXT 'omega_unindexed' COLLECTION restricted LIMIT 10")
        .expect("reopened restricted col2 miss");
    assert!(restricted_miss.result.records.is_empty());

    let all_col2 = reopened
        .execute_query("SEARCH TEXT 'omega_indexed' COLLECTION all_fields LIMIT 10")
        .expect("reopened all_fields col2 hit");
    assert_eq!(entity_ids_from_result(&all_col2).len(), 1);
}

#[test]
fn search_text_skips_field_values_and_search_field_lazily_hydrates_with_dml_parity() {
    use reddb_server::application::SearchContextInput;
    let directory = tempfile::tempdir().expect("tempdir");
    let db_path = directory.path().join("lazy_field_hydration.rdb");
    {
        let runtime = open_paged(&db_path);
        run(&runtime, "SET CONFIG runtime.result_cache.enabled = false");
        run(
            &runtime,
            "CREATE TABLE customers (id INT PRIMARY KEY, name TEXT, cpf TEXT) \
             WITH (context_index = true)",
        );
        run(
            &runtime,
            "INSERT INTO customers (id, name, cpf) VALUES \
             (1, 'Alice Smith', '111.222.333-44'), \
             (2, 'Bob Jones', '555.666.777-88'), \
             (3, 'Carol White', '999.000.111-22')",
        );
        runtime.checkpoint().expect("checkpoint");
    }

    let reopened = open_paged(&db_path);
    run(&reopened, "SET CONFIG runtime.result_cache.enabled = false");

    // 1. SEARCH TEXT executes directly against persisted FTS B-tree without full-table scan
    //    or hydrating RAM tokens / field_values.
    let text_res = reopened
        .execute_query("SEARCH TEXT 'Alice' COLLECTION customers LIMIT 10")
        .expect("cold search text");
    assert_eq!(entity_ids_from_result(&text_res).len(), 1);
    let store = reopened.db().store();
    let index = store.context_index();
    assert!(store.has_published_fts_index("customers"));
    assert!(!index.is_collection_hydrated("customers"));
    assert_eq!(index.stats().indexed_entities, 0);
    assert!(!index.is_collection_fields_hydrated("customers"));
    assert_eq!(index.stats().field_value_count, 0);

    // 2. First search_context with field lazily hydrates field_values and returns exact match.
    let field_ctx = reopened
        .search_context(SearchContextInput {
            query: "111.222.333-44".to_string(),
            field: Some("cpf".to_string()),
            collections: Some(vec!["customers".to_string()]),
            global_scan: Some(false),
            follow_cross_refs: Some(false),
            expand_graph: Some(false),
            limit: Some(10),
            ..Default::default()
        })
        .expect("lazy search_context field");
    assert_eq!(field_ctx.tables.len(), 1);
    assert!(index.is_collection_fields_hydrated("customers"));
    assert!(index.stats().field_value_count > 0);

    // 3. Subsequent search_index also hits hydrated field_values directly.
    let idx_res = reopened
        .search_index(
            "cpf".to_string(),
            "555.666.777-88".to_string(),
            true,
            Some(vec!["customers".to_string()]),
            None,
            None,
            Some(10),
        )
        .expect("search_index");
    assert_eq!(idx_res.matches.len(), 1);

    // 4. Live UPDATE and DELETE keep field_values in exact parity.
    run(
        &reopened,
        "UPDATE customers SET cpf = '777.888.999-00' WHERE id = 1",
    );
    run(&reopened, "DELETE FROM customers WHERE id = 2");

    let old_cpf = reopened
        .search_context(SearchContextInput {
            query: "111.222.333-44".to_string(),
            field: Some("cpf".to_string()),
            collections: Some(vec!["customers".to_string()]),
            global_scan: Some(false),
            follow_cross_refs: Some(false),
            expand_graph: Some(false),
            limit: Some(10),
            ..Default::default()
        })
        .expect("old cpf after update");
    assert!(old_cpf.tables.is_empty());

    let new_cpf = reopened
        .search_context(SearchContextInput {
            query: "777.888.999-00".to_string(),
            field: Some("cpf".to_string()),
            collections: Some(vec!["customers".to_string()]),
            global_scan: Some(false),
            follow_cross_refs: Some(false),
            expand_graph: Some(false),
            limit: Some(10),
            ..Default::default()
        })
        .expect("new cpf after update");
    assert_eq!(new_cpf.tables.len(), 1);

    let deleted_cpf = reopened
        .search_context(SearchContextInput {
            query: "555.666.777-88".to_string(),
            field: Some("cpf".to_string()),
            collections: Some(vec!["customers".to_string()]),
            global_scan: Some(false),
            follow_cross_refs: Some(false),
            expand_graph: Some(false),
            limit: Some(10),
            ..Default::default()
        })
        .expect("deleted cpf");
    assert!(deleted_cpf.tables.is_empty());

    let surviving_cpf = reopened
        .search_context(SearchContextInput {
            query: "999.000.111-22".to_string(),
            field: Some("cpf".to_string()),
            collections: Some(vec!["customers".to_string()]),
            global_scan: Some(false),
            follow_cross_refs: Some(false),
            expand_graph: Some(false),
            limit: Some(10),
            ..Default::default()
        })
        .expect("surviving cpf");
    assert_eq!(surviving_cpf.tables.len(), 1);
}

#[test]
fn persisted_fts_cold_reopen_avoids_full_table_scan_for_all_and_selected_fields() {
    const TOTAL_ROWS: usize = 6_000;
    const LIMIT: usize = 25;
    let directory = tempfile::tempdir().expect("tempdir");
    let db_path = directory.path().join("cold_reopen_no_scan.rdb");

    let expected_all_ids: Vec<u64>;
    let expected_selected_ids: Vec<u64>;
    {
        let runtime = open_paged(&db_path);
        run(&runtime, "SET CONFIG runtime.result_cache.enabled = false");
        run(
            &runtime,
            "CREATE TABLE docs_all (id INT PRIMARY KEY, title TEXT, body TEXT) \
             WITH (context_index = true)",
        );
        run(
            &runtime,
            "CREATE TABLE docs_body (id INT PRIMARY KEY, title TEXT, body TEXT) \
             WITH CONTEXT INDEX ON (body)",
        );
        run(
            &runtime,
            "CREATE TABLE docs_plain (id INT PRIMARY KEY, title TEXT, body TEXT)",
        );

        const BATCH: usize = 500;
        for start in (0..TOTAL_ROWS).step_by(BATCH) {
            let mut vals = Vec::with_capacity(BATCH);
            for offset in 0..BATCH {
                let id = start + offset + 1;
                let (title, body) = if id % 100 == 0 {
                    (
                        format!("title_only_secret_{id}"),
                        format!("quasar hypernova signal {id}"),
                    )
                } else {
                    (
                        format!("ordinary title {id}"),
                        format!("background noise telemetry payload record {id}"),
                    )
                };
                vals.push(format!("({id}, '{title}', '{body}')"));
            }
            let joined = vals.join(",");
            for table in ["docs_all", "docs_body", "docs_plain"] {
                run(
                    &runtime,
                    &format!("INSERT INTO {table} (id, title, body) VALUES {joined}"),
                );
            }
        }

        let res_all = runtime
            .execute_query("SEARCH TEXT 'quasar hypernova' COLLECTION docs_all LIMIT 25")
            .expect("pre-reopen docs_all");
        let res_body = runtime
            .execute_query("SEARCH TEXT 'quasar hypernova' COLLECTION docs_body LIMIT 25")
            .expect("pre-reopen docs_body");
        expected_all_ids = entity_ids_from_result(&res_all);
        expected_selected_ids = entity_ids_from_result(&res_body);
        assert_eq!(expected_all_ids.len(), LIMIT);
        assert_eq!(expected_selected_ids.len(), LIMIT);

        runtime.checkpoint().expect("checkpoint");
        let store = runtime.db().store();
        assert!(store.has_published_fts_index("docs_all"));
        assert!(store.has_published_fts_index("docs_body"));
        assert_eq!(
            store
                .verify_persisted_fts_index("docs_all")
                .expect("verify docs_all"),
            None
        );
        assert_eq!(
            store
                .verify_persisted_fts_index("docs_body")
                .expect("verify docs_body"),
            None
        );
    }

    let reopened = open_paged(&db_path);
    run(&reopened, "SET CONFIG runtime.result_cache.enabled = false");
    let store = reopened.db().store();
    assert!(store.has_published_fts_index("docs_all"));
    assert!(store.has_published_fts_index("docs_body"));

    // Cold SEARCH TEXT on persisted FTS tables must NOT full-scan the table.
    let (all_result, all_metrics) = reddb_engine::storage::scan_metrics::capture(|| {
        reopened
            .search_text(
                "quasar hypernova".to_string(),
                Some(vec!["docs_all".to_string()]),
                None,
                None,
                None,
                Some(LIMIT),
                false,
            )
            .expect("cold docs_all search")
    });
    let (body_result, body_metrics) = reddb_engine::storage::scan_metrics::capture(|| {
        reopened
            .search_text(
                "quasar hypernova".to_string(),
                Some(vec!["docs_body".to_string()]),
                None,
                None,
                None,
                Some(LIMIT),
                false,
            )
            .expect("cold docs_body search")
    });
    let (plain_result, plain_metrics) = reddb_engine::storage::scan_metrics::capture(|| {
        reopened
            .search_text(
                "quasar hypernova".to_string(),
                Some(vec!["docs_plain".to_string()]),
                None,
                None,
                None,
                Some(LIMIT),
                false,
            )
            .expect("cold docs_plain scan")
    });

    assert_eq!(all_result.matches.len(), LIMIT);
    assert_eq!(body_result.matches.len(), LIMIT);
    assert_eq!(plain_result.matches.len(), LIMIT);
    assert_eq!(
        all_result
            .matches
            .iter()
            .map(|m| m.entity.id.raw())
            .collect::<Vec<_>>(),
        expected_all_ids
    );
    assert_eq!(
        body_result
            .matches
            .iter()
            .map(|m| m.entity.id.raw())
            .collect::<Vec<_>>(),
        expected_selected_ids
    );
    assert!(all_result.scanned <= LIMIT * 4);
    assert!(body_result.scanned <= LIMIT * 4);
    assert_eq!(plain_result.scanned, TOTAL_ROWS);
    assert!(
        all_metrics.logical_page_reads < plain_metrics.logical_page_reads,
        "persisted FTS must read fewer pages ({}) than full table scan ({})",
        all_metrics.logical_page_reads,
        plain_metrics.logical_page_reads
    );
    assert!(
        body_metrics.logical_page_reads < plain_metrics.logical_page_reads,
        "persisted selected-field FTS must read fewer pages ({}) than full table scan ({})",
        body_metrics.logical_page_reads,
        plain_metrics.logical_page_reads
    );
    assert!(!store.context_index().is_collection_hydrated("docs_all"));
    assert!(!store.context_index().is_collection_hydrated("docs_body"));
    assert_eq!(store.context_index().stats().indexed_entities, 0);

    // Selected-field persisted FTS must NOT index excluded column (`title`).
    let title_miss = reopened
        .execute_query("SEARCH TEXT 'title_only_secret_100' COLLECTION docs_body LIMIT 10")
        .expect("title miss on docs_body");
    assert!(title_miss.result.records.is_empty());
    let title_hit = reopened
        .execute_query("SEARCH TEXT 'title_only_secret_100' COLLECTION docs_all LIMIT 10")
        .expect("title hit on docs_all");
    assert_eq!(title_hit.result.records.len(), 1);
}

#[test]
fn persisted_fts_overlay_merge_incremental_checkpoint_and_second_reopen() {
    let directory = tempfile::tempdir().expect("tempdir");
    let db_path = directory.path().join("fts_overlay_and_incr.rdb");
    {
        let runtime = open_paged(&db_path);
        run(&runtime, "SET CONFIG runtime.result_cache.enabled = false");
        run(
            &runtime,
            "CREATE TABLE notes (id INT PRIMARY KEY, body TEXT) WITH (context_index = true)",
        );
        run(
            &runtime,
            "INSERT INTO notes (id, body) VALUES \
             (1, 'alpha shared_word keep_one'), \
             (2, 'beta shared_word will_update'), \
             (3, 'gamma shared_word will_delete'), \
             (4, 'delta shared_word keep_four')",
        );
        runtime.checkpoint().expect("checkpoint 1");
        assert_eq!(
            runtime
                .db()
                .store()
                .verify_persisted_fts_index("notes")
                .expect("verify 1"),
            None
        );
    }

    // Reopen cold, apply live INSERT, UPDATE, DELETE, and rolled-back transaction.
    {
        let reopened = open_paged(&db_path);
        run(&reopened, "SET CONFIG runtime.result_cache.enabled = false");
        let store = reopened.db().store();
        assert!(store.has_published_fts_index("notes"));

        // Live INSERT
        run(
            &reopened,
            "INSERT INTO notes (id, body) VALUES (5, 'epsilon shared_word live_insert')",
        );
        // Live UPDATE (removes old term `will_update`/`beta`, adds `fresh_updated`/`zeta`)
        run(
            &reopened,
            "UPDATE notes SET body = 'zeta shared_word fresh_updated' WHERE id = 2",
        );
        // Live DELETE (removes `will_delete`/`gamma`)
        run(&reopened, "DELETE FROM notes WHERE id = 3");

        // Rolled-back INSERT, UPDATE, and DELETE must NOT leak or hide surviving rows.
        {
            let _conn = ConnectionGuard::enter(77);
            run(&reopened, "BEGIN");
            run(
                &reopened,
                "INSERT INTO notes (id, body) VALUES (99, 'ghost_rollback_token')",
            );
            run(
                &reopened,
                "UPDATE notes SET body = 'rolled_back_overwrite' WHERE id = 1",
            );
            run(&reopened, "DELETE FROM notes WHERE id = 4");
            run(&reopened, "ROLLBACK");
        }

        // Verify immediate overlay merge correctness (single-term and multi-term BM25).
        assert_eq!(
            reopened
                .execute_query("SEARCH TEXT 'live_insert' COLLECTION notes LIMIT 10")
                .expect("live_insert")
                .result
                .records
                .len(),
            1
        );
        assert_eq!(
            reopened
                .execute_query("SEARCH TEXT 'fresh_updated' COLLECTION notes LIMIT 10")
                .expect("fresh_updated")
                .result
                .records
                .len(),
            1
        );
        assert!(reopened
            .execute_query("SEARCH TEXT 'will_update' COLLECTION notes LIMIT 10")
            .expect("stale will_update")
            .result
            .records
            .is_empty());
        assert!(reopened
            .execute_query("SEARCH TEXT 'will_delete' COLLECTION notes LIMIT 10")
            .expect("deleted will_delete")
            .result
            .records
            .is_empty());
        assert!(reopened
            .execute_query("SEARCH TEXT 'ghost_rollback_token' COLLECTION notes LIMIT 10")
            .expect("rollback insert")
            .result
            .records
            .is_empty());
        assert!(reopened
            .execute_query("SEARCH TEXT 'rolled_back_overwrite' COLLECTION notes LIMIT 10")
            .expect("rollback update")
            .result
            .records
            .is_empty());
        assert_eq!(
            reopened
                .execute_query("SEARCH TEXT 'keep_one' COLLECTION notes LIMIT 10")
                .expect("revived keep_one")
                .result
                .records
                .len(),
            1
        );
        assert_eq!(
            reopened
                .execute_query("SEARCH TEXT 'keep_four' COLLECTION notes LIMIT 10")
                .expect("revived keep_four")
                .result
                .records
                .len(),
            1
        );
        assert_eq!(
            reopened
                .execute_query("SEARCH TEXT 'shared_word' COLLECTION notes LIMIT 10")
                .expect("shared_word")
                .result
                .records
                .len(),
            4
        );
        assert_eq!(
            reopened
                .execute_query("SEARCH TEXT 'shared_word fresh_updated' COLLECTION notes LIMIT 10")
                .expect("multi-term")
                .result
                .records
                .len(),
            4
        );

        // Second (incremental) checkpoint must keep persisted FTS tree 100% consistent
        // and retire the RAM overlay.
        reopened.checkpoint().expect("checkpoint 2");
        assert_eq!(
            store.verify_persisted_fts_index("notes").expect("verify 2"),
            None
        );
        assert_eq!(store.context_index().stats().indexed_entities, 0);
    }

    // Second cold reopen verifies incremental checkpoint durability.
    {
        let reopened2 = open_paged(&db_path);
        run(
            &reopened2,
            "SET CONFIG runtime.result_cache.enabled = false",
        );
        let store = reopened2.db().store();
        assert!(store.has_published_fts_index("notes"));
        assert_eq!(
            store.verify_persisted_fts_index("notes").expect("verify 3"),
            None
        );
        assert_eq!(
            reopened2
                .execute_query("SEARCH TEXT 'shared_word' COLLECTION notes LIMIT 10")
                .expect("reopen2 shared_word")
                .result
                .records
                .len(),
            4
        );
        assert_eq!(
            reopened2
                .execute_query("SEARCH TEXT 'fresh_updated' COLLECTION notes LIMIT 10")
                .expect("reopen2 fresh_updated")
                .result
                .records
                .len(),
            1
        );
        assert_eq!(
            reopened2
                .execute_query("SEARCH TEXT 'live_insert' COLLECTION notes LIMIT 10")
                .expect("reopen2 live_insert")
                .result
                .records
                .len(),
            1
        );
        assert!(reopened2
            .execute_query("SEARCH TEXT 'will_delete' COLLECTION notes LIMIT 10")
            .expect("reopen2 deleted")
            .result
            .records
            .is_empty());
        assert!(reopened2
            .execute_query("SEARCH TEXT 'will_update' COLLECTION notes LIMIT 10")
            .expect("reopen2 stale")
            .result
            .records
            .is_empty());
        assert_eq!(store.context_index().stats().indexed_entities, 0);

        // Delete all rows, checkpoint, verify empty persisted FTS tree survives reopen.
        run(&reopened2, "DELETE FROM notes");
        reopened2.checkpoint().expect("checkpoint empty");
        assert_eq!(
            store
                .verify_persisted_fts_index("notes")
                .expect("verify empty"),
            None
        );
    }

    let reopened3 = open_paged(&db_path);
    run(
        &reopened3,
        "SET CONFIG runtime.result_cache.enabled = false",
    );
    assert_eq!(
        reopened3
            .db()
            .store()
            .verify_persisted_fts_index("notes")
            .expect("verify empty reopen"),
        None
    );
    assert!(reopened3
        .execute_query("SEARCH TEXT 'shared_word' COLLECTION notes LIMIT 10")
        .expect("empty search")
        .result
        .records
        .is_empty());
}

#[test]
fn persisted_fts_wal_replay_after_crash_populates_overlay() {
    let directory = tempfile::tempdir().expect("tempdir");
    let db_path = directory.path().join("fts_wal_crash.rdb");
    let open_no_auto_cp = |path: &std::path::Path| {
        let options = RedDBOptions::persistent(path)
            .with_storage_profile(StorageDeployPreset::Embedded.selection())
            .expect("profile")
            .with_bounded_disk_residency(true)
            .with_memory_budget(1 << 30)
            .with_auto_checkpoint(0);
        RedDBRuntime::with_options(options).expect("open")
    };
    {
        let runtime = open_no_auto_cp(&db_path);
        run(&runtime, "SET CONFIG runtime.result_cache.enabled = false");
        run(
            &runtime,
            "CREATE TABLE wal_docs (id INT PRIMARY KEY, body TEXT) WITH (context_index = true)",
        );
        run(
            &runtime,
            "INSERT INTO wal_docs (id, body) VALUES \
             (1, 'checkpointed_alpha common_tag'), \
             (2, 'checkpointed_beta common_tag'), \
             (3, 'checkpointed_gamma common_tag')",
        );
        runtime.checkpoint().expect("checkpoint base");

        // Perform uncheckpointed mutations (durable in WAL only) and drop without checkpointing.
        run(
            &runtime,
            "INSERT INTO wal_docs (id, body) VALUES (4, 'wal_replayed_delta common_tag')",
        );
        run(
            &runtime,
            "UPDATE wal_docs SET body = 'wal_updated_beta common_tag' WHERE id = 2",
        );
        run(&runtime, "DELETE FROM wal_docs WHERE id = 3");
    }

    let reopened = open_paged(&db_path);
    run(&reopened, "SET CONFIG runtime.result_cache.enabled = false");
    let store = reopened.db().store();
    assert!(store.has_published_fts_index("wal_docs"));
    assert!(!store.context_index().is_collection_hydrated("wal_docs"));

    assert_eq!(
        reopened
            .execute_query("SEARCH TEXT 'checkpointed_alpha' COLLECTION wal_docs LIMIT 10")
            .expect("disk hit")
            .result
            .records
            .len(),
        1
    );
    assert_eq!(
        reopened
            .execute_query("SEARCH TEXT 'wal_replayed_delta' COLLECTION wal_docs LIMIT 10")
            .expect("wal insert hit")
            .result
            .records
            .len(),
        1
    );
    assert_eq!(
        reopened
            .execute_query("SEARCH TEXT 'wal_updated_beta' COLLECTION wal_docs LIMIT 10")
            .expect("wal update hit")
            .result
            .records
            .len(),
        1
    );
    assert!(reopened
        .execute_query("SEARCH TEXT 'checkpointed_beta' COLLECTION wal_docs LIMIT 10")
        .expect("wal stale beta")
        .result
        .records
        .is_empty());
    assert!(reopened
        .execute_query("SEARCH TEXT 'checkpointed_gamma' COLLECTION wal_docs LIMIT 10")
        .expect("wal deleted gamma")
        .result
        .records
        .is_empty());
    assert_eq!(
        reopened
            .execute_query("SEARCH TEXT 'common_tag' COLLECTION wal_docs LIMIT 10")
            .expect("common_tag")
            .result
            .records
            .len(),
        3
    );

    reopened.checkpoint().expect("post-replay checkpoint");
    assert_eq!(
        store
            .verify_persisted_fts_index("wal_docs")
            .expect("verify post-replay"),
        None
    );
}

#[test]
fn persisted_fts_changing_context_index_fields_invalidates_and_rebuilds() {
    let directory = tempfile::tempdir().expect("tempdir");
    let db_path = directory.path().join("fts_field_invalidation.rdb");
    {
        let runtime = open_paged(&db_path);
        run(&runtime, "SET CONFIG runtime.result_cache.enabled = false");
        run(
            &runtime,
            "CREATE TABLE items (id INT PRIMARY KEY, col_a TEXT, col_b TEXT) \
             WITH CONTEXT INDEX ON (col_a)",
        );
        run(
            &runtime,
            "INSERT INTO items (id, col_a, col_b) VALUES \
             (1, 'token_in_a', 'token_in_b')",
        );
        runtime.checkpoint().expect("checkpoint col_a");
        let store = runtime.db().store();
        assert!(store.has_published_fts_index("items"));
        assert_eq!(
            store.verify_persisted_fts_index("items").expect("verify a"),
            None
        );
    }

    {
        let reopened = open_paged(&db_path);
        run(&reopened, "SET CONFIG runtime.result_cache.enabled = false");
        let store = reopened.db().store();
        assert!(store.has_published_fts_index("items"));
        assert_eq!(
            reopened
                .execute_query("SEARCH TEXT 'token_in_a' COLLECTION items LIMIT 10")
                .expect("hit col_a")
                .result
                .records
                .len(),
            1
        );
        assert!(reopened
            .execute_query("SEARCH TEXT 'token_in_b' COLLECTION items LIMIT 10")
            .expect("miss col_b")
            .result
            .records
            .is_empty());

        // Change context_index_fields from [col_a] -> [col_b] in contract & ContextIndex.
        let mut contract = reopened
            .db()
            .collection_contract("items")
            .expect("items contract");
        contract.context_index_fields = vec!["col_b".to_string()];
        reopened
            .db()
            .save_collection_contract(contract)
            .expect("save updated contract");

        // Old persisted FTS tree for col_a must be immediately invalidated (definition hash mismatch).
        assert!(!store.has_published_fts_index("items"));
        assert_eq!(
            reopened
                .execute_query("SEARCH TEXT 'token_in_b' COLLECTION items LIMIT 10")
                .expect("fallback hit col_b")
                .result
                .records
                .len(),
            1
        );
        assert!(reopened
            .execute_query("SEARCH TEXT 'token_in_a' COLLECTION items LIMIT 10")
            .expect("fallback miss col_a")
            .result
            .records
            .is_empty());

        // Next checkpoint rebuilds persisted FTS tree for [col_b].
        reopened.checkpoint().expect("rebuild col_b");
        assert!(store.has_published_fts_index("items"));
        assert_eq!(
            store.verify_persisted_fts_index("items").expect("verify b"),
            None
        );
    }

    let reopened2 = open_paged(&db_path);
    run(
        &reopened2,
        "SET CONFIG runtime.result_cache.enabled = false",
    );
    assert!(reopened2.db().store().has_published_fts_index("items"));
    assert_eq!(
        reopened2
            .execute_query("SEARCH TEXT 'token_in_b' COLLECTION items LIMIT 10")
            .expect("reopen2 hit col_b")
            .result
            .records
            .len(),
        1
    );
    assert!(reopened2
        .execute_query("SEARCH TEXT 'token_in_a' COLLECTION items LIMIT 10")
        .expect("reopen2 miss col_a")
        .result
        .records
        .is_empty());
}

#[test]
fn persisted_fts_cold_reopen_enforces_mvcc_rls_and_column_masking() {
    let directory = tempfile::tempdir().expect("tempdir");
    let db_path = directory.path().join("fts_security.rdb");
    {
        let runtime = open_paged(&db_path);
        run(&runtime, "SET CONFIG runtime.result_cache.enabled = false");
        run(
            &runtime,
            "CREATE TABLE rls_docs (\
                id INT PRIMARY KEY, \
                owner TEXT, \
                public_body TEXT\
             ) WITH (context_index = true)",
        );
        run(
            &runtime,
            "INSERT INTO rls_docs (id, owner, public_body) VALUES \
             (1, 'alice', 'visible_comet'), \
             (2, 'bob', 'visible_comet')",
        );
        run(
            &runtime,
            "CREATE POLICY admin_rls ON rls_docs TO admin USING (true)",
        );
        run(
            &runtime,
            "CREATE POLICY own_rls ON rls_docs FOR SELECT TO read USING (owner = CURRENT_USER())",
        );
        run(&runtime, "ALTER TABLE rls_docs ENABLE ROW LEVEL SECURITY");

        run(
            &runtime,
            "CREATE TABLE masked_docs (\
                id INT PRIMARY KEY, \
                owner TEXT, \
                public_body TEXT, \
                secret_note TEXT MASKED WITH NULL\
             ) WITH (context_index = true)",
        );
        run(
            &runtime,
            "INSERT INTO masked_docs (id, owner, public_body, secret_note) VALUES \
             (1, 'alice', 'masked_table_public', 'classified_omega'), \
             (2, 'bob', 'masked_table_public', 'classified_sigma')",
        );
        runtime.checkpoint().expect("checkpoint security");
    }

    let reopened = open_paged(&db_path);
    run(&reopened, "SET CONFIG runtime.result_cache.enabled = false");
    let store = reopened.db().store();
    assert!(store.has_published_fts_index("rls_docs"));
    assert!(store.has_published_fts_index("masked_docs"));

    let auth = Arc::new(AuthStore::new(AuthConfig::strict()));
    auth.create_user("admin", "admin-pw", Role::Admin)
        .expect("create admin");
    auth.create_user("alice", "alice-pw", Role::Read)
        .expect("create alice");
    auth.create_user("denied_user", "denied-pw", Role::Read)
        .expect("create denied_user");
    auth.put_policy(
        Policy::from_json_str(
            r#"{"id":"p_admin","version":1,"statements":[
                {"effect":"allow","actions":["*"],"resources":["*"]}
            ]}"#,
        )
        .expect("admin policy"),
    )
    .expect("put p_admin");
    auth.put_policy(
        Policy::from_json_str(
            r#"{"id":"p_alice","version":1,"statements":[
                {"effect":"allow","actions":["select"],"resources":["database:*","table:*","collection:*"]}
            ]}"#,
        )
        .expect("alice policy"),
    )
    .expect("put p_alice");
    auth.put_policy(
        Policy::from_json_str(
            r#"{"id":"p_denied","version":1,"statements":[
                {"effect":"allow","actions":["select"],"resources":["database:*","table:*","collection:*"]},
                {"effect":"deny","actions":["select"],"resources":["collection:rls_docs"]}
            ]}"#,
        )
        .expect("denied policy"),
    )
    .expect("put p_denied");
    auth.attach_policy(PrincipalRef::User(UserId::platform("admin")), "p_admin")
        .expect("attach admin");
    auth.attach_policy(PrincipalRef::User(UserId::platform("alice")), "p_alice")
        .expect("attach alice");
    auth.attach_policy(
        PrincipalRef::User(UserId::platform("denied_user")),
        "p_denied",
    )
    .expect("attach denied");
    auth.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
    reopened.set_auth_store(auth);

    // 1. MVCC repeatable-read snapshot isolation across a concurrent writer on cold persisted FTS.
    {
        let _admin = AuthGuard::enter("admin", Role::Admin);
        {
            let _reader = ConnectionGuard::enter(31);
            run(&reopened, "BEGIN ISOLATION LEVEL REPEATABLE READ");
            let _ = reopened
                .execute_query("SELECT id FROM rls_docs WHERE id = 1")
                .expect("pin snapshot");
        }
        {
            let _writer = ConnectionGuard::enter(32);
            run(
                &reopened,
                "UPDATE rls_docs SET public_body = 'updated_supernova' WHERE id = 1",
            );
            let check = reopened
                .execute_query("SELECT public_body FROM rls_docs WHERE id = 1")
                .expect("writer sees own update");
            assert_eq!(
                check.result.records[0].get("public_body"),
                Some(&Value::text("updated_supernova"))
            );
        }
        {
            let _reader = ConnectionGuard::enter(31);
            let snap_old = reopened
                .execute_query("SEARCH TEXT 'visible_comet' COLLECTION rls_docs LIMIT 10")
                .expect("repeatable read sees old comet");
            assert_eq!(entity_ids_from_result(&snap_old).len(), 2);
            let snap_new = reopened
                .execute_query("SEARCH TEXT 'updated_supernova' COLLECTION rls_docs LIMIT 10")
                .expect("repeatable read hides concurrent update");
            assert!(snap_new.result.records.is_empty());
            run(&reopened, "COMMIT");
        }
        // Post-commit reader sees updated row and restores original value for RLS check.
        let post_commit = reopened
            .execute_query("SEARCH TEXT 'updated_supernova' COLLECTION rls_docs LIMIT 10")
            .expect("post commit sees update");
        assert_eq!(entity_ids_from_result(&post_commit).len(), 1);
        run(
            &reopened,
            "UPDATE rls_docs SET public_body = 'visible_comet' WHERE id = 1",
        );
        reopened.checkpoint().expect("re-checkpoint");
        assert!(!store.context_index().is_collection_hydrated("rls_docs"));
        assert_eq!(store.context_index().stats().indexed_entities, 0);
    }

    // 2. RLS + collection permission enforcement on cold-reopened persisted FTS table.
    {
        let _alice = AuthGuard::enter("alice", Role::Read);
        let dsl_res = reopened
            .search_text(
                "visible_comet".to_string(),
                Some(vec!["rls_docs".to_string()]),
                None,
                None,
                None,
                Some(10),
                false,
            )
            .expect("alice rls search");
        assert_eq!(dsl_res.matches.len(), 1);
        let EntityData::Row(row) = &dsl_res.matches[0].entity.data else {
            panic!("expected table row");
        };
        assert_eq!(row.get_field("owner"), Some(&Value::text("alice")));
        assert!(!store.context_index().is_collection_hydrated("rls_docs"));
    }
    {
        let _denied = AuthGuard::enter("denied_user", Role::Read);
        let denied_res = reopened
            .search_text(
                "visible_comet".to_string(),
                Some(vec!["rls_docs".to_string()]),
                None,
                None,
                None,
                Some(10),
                false,
            )
            .expect("denied search");
        assert!(denied_res.matches.is_empty());
    }

    // 3. Column Masking enforcement: authenticated clients cannot probe masked column values
    // via persisted FTS on cold reopen.
    {
        let _alice = AuthGuard::enter("alice", Role::Read);
        let secret_probe = reopened
            .execute_query("SEARCH TEXT 'classified_omega' COLLECTION masked_docs LIMIT 10")
            .expect("alice masked probe");
        assert!(
            secret_probe.result.records.is_empty(),
            "masked column value must NOT be discoverable via persisted FTS index"
        );
    }
}
