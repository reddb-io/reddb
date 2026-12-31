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

    // 1. SEARCH TEXT cold hydration builds tokens only and skips field_values.
    let text_res = reopened
        .execute_query("SEARCH TEXT 'Alice' COLLECTION customers LIMIT 10")
        .expect("cold search text");
    assert_eq!(entity_ids_from_result(&text_res).len(), 1);
    let store = reopened.db().store();
    let index = store.context_index();
    assert!(index.is_collection_hydrated("customers"));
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
