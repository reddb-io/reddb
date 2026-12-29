//! Integration tests for `SEARCH TEXT` backed by `ContextIndex::search_bm25`
//! and `$1` parameter binding (`SEARCH TEXT $1 COLLECTION ... LIMIT $2`).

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
        .expect("invariant: embedded storage profile must be valid")
        .with_bounded_disk_residency(true)
        .with_memory_budget(1 << 30);
    RedDBRuntime::with_options(options).expect("invariant: persistent runtime must open")
}

fn entity_ids_from_result(result: &reddb_server::runtime::RuntimeQueryResult) -> Vec<u64> {
    result
        .result
        .records
        .iter()
        .map(|record| match record.get("entity_id") {
            Some(Value::UnsignedInteger(id)) => *id,
            Some(Value::Integer(id)) => {
                u64::try_from(*id).expect("invariant: entity_id must be non-negative")
            }
            other => panic!("expected entity_id integer column, got {other:?}"),
        })
        .collect()
}

fn seed_corpus(runtime: &RedDBRuntime, table: &str, total_rows: usize) {
    const BATCH_SIZE: usize = 500;
    assert_eq!(
        total_rows % BATCH_SIZE,
        0,
        "invariant: total_rows must be divisible by BATCH_SIZE"
    );

    for batch_start in (0..total_rows).step_by(BATCH_SIZE) {
        let mut sql = format!("INSERT INTO {table} (id, body) VALUES ");
        for offset in 0..BATCH_SIZE {
            if offset > 0 {
                sql.push(',');
            }
            let id = batch_start + offset + 1;
            // ~500 documents (every 40th row) contain the target token `reddb`
            // with varying lengths so BM25 ranks concise matches first.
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

    let directory = tempfile::tempdir().expect("invariant: tempdir must create");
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

        // Indexed search via ContextIndex::search_bm25 (warm in-memory).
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
            .expect("indexed search_text must succeed");
        let idx_ms = idx_start.elapsed().as_secs_f64() * 1000.0;

        // Baseline full-scan search on non-context_index sibling table.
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
            .expect("full-scan search_text must succeed");
        let scan_ms = scan_start.elapsed().as_secs_f64() * 1000.0;

        eprintln!(
            "SEARCH TEXT 20k docs: context_index={idx_ms:.2} ms (scanned={}), full_scan={scan_ms:.2} ms (scanned={})",
            idx_result.scanned, scan_result.scanned
        );

        assert_eq!(idx_result.matches.len(), LIMIT);
        assert_eq!(scan_result.matches.len(), LIMIT);
        assert!(
            idx_result.scanned <= LIMIT * 4,
            "context_index path should inspect only top candidates, scanned={}",
            idx_result.scanned
        );
        assert_eq!(
            scan_result.scanned, TOTAL_ROWS,
            "baseline table without context_index should scan full collection"
        );

        // SQL literal vs `$1` bound parameter parity.
        let literal_res = runtime
            .execute_query("SEARCH TEXT 'reddb' COLLECTION articles LIMIT 50")
            .expect("literal SEARCH TEXT must succeed");
        let param_res = runtime
            .execute_query_with_params(
                "SEARCH TEXT $1 COLLECTION articles LIMIT 50",
                &[Value::text("reddb")],
            )
            .expect("parameterized SEARCH TEXT $1 must succeed");
        let both_params_res = runtime
            .execute_query_with_params(
                "SEARCH TEXT $1 COLLECTION articles LIMIT $2",
                &[Value::text("reddb"), Value::Integer(25)],
            )
            .expect("parameterized SEARCH TEXT $1 LIMIT $2 must succeed");

        let literal_ids = entity_ids_from_result(&literal_res);
        let param_ids = entity_ids_from_result(&param_res);
        let both_params_ids = entity_ids_from_result(&both_params_res);

        assert_eq!(literal_ids.len(), LIMIT);
        assert_eq!(param_ids, literal_ids);
        assert_eq!(both_params_ids.as_slice(), &literal_ids[..25]);
        expected_ids_before_reopen = literal_ids;

        runtime
            .checkpoint()
            .expect("invariant: checkpoint must succeed");
    }

    // Reopen the paged `.rdb` database from disk and verify ContextIndex
    // remains enabled, hydrates persisted rows once, and serves fast indexed
    // searches thereafter.
    let reopened = open_paged(&db_path);
    run(&reopened, "SET CONFIG runtime.result_cache.enabled = false");
    assert!(
        reopened
            .db()
            .store()
            .context_index()
            .is_collection_enabled("articles"),
        "context_index enablement must survive paged reopen"
    );

    // First query after reopen triggers one-time lazy hydration from disk.
    let first_after_reopen = reopened
        .execute_query("SEARCH TEXT 'reddb' COLLECTION articles LIMIT 50")
        .expect("first SEARCH TEXT after reopen must succeed");
    assert_eq!(
        entity_ids_from_result(&first_after_reopen),
        expected_ids_before_reopen
    );

    // Subsequent queries hit the warm hydrated ContextIndex without full scan.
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
        .expect("warm post-reopen search_text must succeed");
    let warm_ms = warm_start.elapsed().as_secs_f64() * 1000.0;
    eprintln!(
        "SEARCH TEXT 20k docs post-reopen warm: {warm_ms:.2} ms (scanned={})",
        warm_result.scanned
    );
    assert_eq!(warm_result.matches.len(), LIMIT);
    assert!(
        warm_result.scanned <= LIMIT * 4,
        "warm post-reopen query should only fetch top candidates, scanned={}",
        warm_result.scanned
    );

    let param_after_reopen = reopened
        .execute_query_with_params(
            "SEARCH TEXT $1 COLLECTION articles LIMIT 50",
            &[Value::text("reddb")],
        )
        .expect("parameterized SEARCH TEXT $1 after reopen must succeed");
    assert_eq!(
        entity_ids_from_result(&param_after_reopen),
        expected_ids_before_reopen
    );
}

#[test]
fn search_text_parameter_binding_variants_and_validation() {
    let runtime =
        RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("invariant: runtime opens");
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
        .expect("literal query");
    let dollar_query = runtime
        .execute_query_with_params(
            "SEARCH TEXT $1 COLLECTION notes LIMIT 10",
            &[Value::text("reddb")],
        )
        .expect("$1 query");
    let question_params = runtime
        .execute_query_with_params(
            "SEARCH TEXT ? IN notes LIMIT ?",
            &[Value::text("reddb"), Value::Integer(10)],
        )
        .expect("? IN ... LIMIT ? query");

    let expected_ids = entity_ids_from_result(&literal);
    assert_eq!(expected_ids.len(), 2);
    assert_eq!(entity_ids_from_result(&dollar_query), expected_ids);
    assert_eq!(entity_ids_from_result(&question_params), expected_ids);

    // Quotes inside bound `$1` require no manual SQL escaping.
    let quoted_param = runtime
        .execute_query_with_params(
            "SEARCH TEXT $1 COLLECTION notes LIMIT 10",
            &[Value::text("o'reilly")],
        )
        .expect("quoted param must bind safely");
    assert_eq!(entity_ids_from_result(&quoted_param).len(), 1);

    // Fuzzy + bound `$1` works end-to-end.
    let fuzzy_param = runtime
        .execute_query_with_params(
            "SEARCH TEXT $1 COLLECTION notes LIMIT 10 FUZZY",
            &[Value::text("handbok")],
        )
        .expect("fuzzy $1 query");
    assert_eq!(entity_ids_from_result(&fuzzy_param).len(), 1);

    // Non-text parameter type and arity mismatch are rejected cleanly.
    assert!(
        runtime
            .execute_query_with_params(
                "SEARCH TEXT $1 COLLECTION notes LIMIT 10",
                &[Value::Integer(42)],
            )
            .is_err(),
        "integer bound to SEARCH TEXT $1 must be rejected"
    );
    assert!(
        runtime
            .execute_query_with_params("SEARCH TEXT $1 COLLECTION notes LIMIT 10", &[])
            .is_err(),
        "missing parameter for SEARCH TEXT $1 must be rejected"
    );
}

#[test]
fn search_text_context_index_mvcc_visibility_updates_and_deletes() {
    let runtime =
        RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("invariant: runtime opens");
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

    // 1. Uncommitted insert is visible to its writer, invisible to other
    // connections, and disappears on rollback.
    {
        let _writer = ConnectionGuard::enter(11);
        run(&runtime, "BEGIN");
        run(
            &runtime,
            "INSERT INTO docs (id, body) VALUES (4, 'uncommitted reddb')",
        );
        let own = runtime
            .execute_query("SEARCH TEXT 'uncommitted' COLLECTION docs LIMIT 10")
            .expect("writer search");
        assert_eq!(entity_ids_from_result(&own).len(), 1);
    }
    {
        let _reader = ConnectionGuard::enter(12);
        let hidden = runtime
            .execute_query("SEARCH TEXT 'uncommitted' COLLECTION docs LIMIT 10")
            .expect("reader search for uncommitted token");
        assert!(
            hidden.result.records.is_empty(),
            "uncommitted insert must be invisible to concurrent readers"
        );
        let visible = runtime
            .execute_query("SEARCH TEXT 'reddb' COLLECTION docs LIMIT 10")
            .expect("reader search for committed token");
        assert_eq!(entity_ids_from_result(&visible).len(), 3);
    }
    {
        let _writer = ConnectionGuard::enter(11);
        run(&runtime, "ROLLBACK");
        let after_rollback = runtime
            .execute_query("SEARCH TEXT 'uncommitted' COLLECTION docs LIMIT 10")
            .expect("post-rollback search");
        assert!(after_rollback.result.records.is_empty());
    }

    // 2. Deleted rows are excluded.
    run(&runtime, "DELETE FROM docs WHERE id = 2");
    let deleted_hit = runtime
        .execute_query("SEARCH TEXT 'beta' COLLECTION docs LIMIT 10")
        .expect("search deleted row");
    assert!(deleted_hit.result.records.is_empty());
    let remaining_hits = runtime
        .execute_query("SEARCH TEXT 'reddb' COLLECTION docs LIMIT 10")
        .expect("search remaining rows");
    assert_eq!(entity_ids_from_result(&remaining_hits).len(), 2);

    // 3. Updated rows reflect new text and drop stale old text.
    run(
        &runtime,
        "UPDATE docs SET body = 'delta quantum' WHERE id = 1",
    );
    let stale_hit = runtime
        .execute_query("SEARCH TEXT 'alpha' COLLECTION docs LIMIT 10")
        .expect("search stale old text");
    assert!(
        stale_hit.result.records.is_empty(),
        "stale text from updated row must not match"
    );
    let fresh_hit = runtime
        .execute_query("SEARCH TEXT 'quantum' COLLECTION docs LIMIT 10")
        .expect("search updated text");
    assert_eq!(entity_ids_from_result(&fresh_hit).len(), 1);

    // 4. Historical REPEATABLE READ snapshot still sees pre-update row when
    // another connection updates it concurrently.
    {
        let _reader = ConnectionGuard::enter(21);
        run(&runtime, "BEGIN ISOLATION LEVEL REPEATABLE READ");
        let _ = runtime
            .execute_query("SELECT id FROM docs WHERE id = 3")
            .expect("pin repeatable-read snapshot");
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
            .expect("repeatable-read search");
        assert_eq!(
            entity_ids_from_result(&old_snap).len(),
            1,
            "repeatable-read snapshot must still observe pre-update text"
        );
        run(&runtime, "COMMIT");
    }
    let after_commit_old = runtime
        .execute_query("SEARCH TEXT 'gamma' COLLECTION docs LIMIT 10")
        .expect("post-update search old token");
    assert!(after_commit_old.result.records.is_empty());
    let after_commit_new = runtime
        .execute_query("SEARCH TEXT 'nova' COLLECTION docs LIMIT 10")
        .expect("post-update search new token");
    assert_eq!(entity_ids_from_result(&after_commit_new).len(), 1);
}

#[test]
fn search_text_context_index_enforces_rls_and_collection_permissions() {
    let runtime =
        RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("invariant: runtime opens");
    run(&runtime, "SET CONFIG runtime.result_cache.enabled = false");
    run(
        &runtime,
        "CREATE TABLE secret_docs (id INT PRIMARY KEY, owner TEXT, body TEXT) \
         WITH (context_index = true)",
    );

    // Insert 150 rows owned by `bob` BEFORE 5 rows owned by `alice` so
    // `alice`'s search must expand past the initial over-fetch window of
    // RLS-denied candidates.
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

    let auth = Arc::new(AuthStore::new(AuthConfig {
        enabled: true,
        require_auth: true,
        ..AuthConfig::default()
    }));
    auth.create_user("alice", "password", Role::Read)
        .expect("create alice");
    auth.create_user("denied_user", "password", Role::Read)
        .expect("create denied_user");
    auth.put_policy(
        Policy::from_json_str(
            r#"{"id":"p_alice","version":1,"statements":[
                {"effect":"allow","actions":["select"],"resources":["database:*","table:*","collection:*"]}
            ]}"#,
        )
        .expect("valid alice policy"),
    )
    .expect("put alice policy");
    auth.put_policy(
        Policy::from_json_str(
            r#"{"id":"p_denied","version":1,"statements":[
                {"effect":"allow","actions":["select"],"resources":["database:*","table:*","collection:*"]},
                {"effect":"deny","actions":["select"],"resources":["collection:secret_docs"]}
            ]}"#,
        )
        .expect("valid denied policy"),
    )
    .expect("put denied policy");
    auth.attach_policy(PrincipalRef::User(UserId::platform("alice")), "p_alice")
        .expect("attach alice policy");
    auth.attach_policy(
        PrincipalRef::User(UserId::platform("denied_user")),
        "p_denied",
    )
    .expect("attach denied policy");
    auth.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
    runtime.set_auth_store(auth);

    // `alice` sees ONLY her 5 rows (no `bob` rows leak). Using `LIMIT 10`
    // (initial over-fetch 64 < 150 denied `bob` rows) also exercises
    // iterative candidate-window expansion past RLS-filtered hits.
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
            .expect("alice search_text must succeed");
        assert_eq!(dsl_res.matches.len(), 5);
        for item in &dsl_res.matches {
            let EntityData::Row(row) = &item.entity.data else {
                panic!("expected table row entity");
            };
            assert_eq!(
                row.get_field("owner"),
                Some(&Value::text("alice")),
                "RLS must exclude non-alice rows"
            );
        }

        let sql_res = runtime
            .execute_query_with_params(
                "SEARCH TEXT $1 COLLECTION secret_docs LIMIT 10",
                &[Value::text("reddb")],
            )
            .expect("alice parameterized SEARCH TEXT must succeed");
        assert_eq!(entity_ids_from_result(&sql_res).len(), 5);
    }

    // `denied_user` is blocked at the collection permission gate.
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
            .expect("denied_user search_text returns empty scope");
        assert!(dsl_res.matches.is_empty());

        if let Ok(res) =
            runtime.execute_query("SEARCH TEXT 'reddb' COLLECTION secret_docs LIMIT 10")
        {
            assert!(
                res.result.records.is_empty(),
                "denied_user must never see rows from secret_docs"
            );
        }
    }
}

#[test]
fn search_text_non_context_index_fuzzy_and_punctuation_fallback() {
    let runtime =
        RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("invariant: runtime opens");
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

    // Non-context_index collection works via scan.
    let plain_exact = runtime
        .execute_query("SEARCH TEXT 'database' COLLECTION plain_docs LIMIT 10")
        .expect("plain exact");
    assert_eq!(entity_ids_from_result(&plain_exact).len(), 1);

    // FUZZY works identically on both non-context_index and context_index collections.
    let plain_fuzzy = runtime
        .execute_query("SEARCH TEXT 'databse' COLLECTION plain_docs LIMIT 10 FUZZY")
        .expect("plain fuzzy");
    let indexed_fuzzy = runtime
        .execute_query("SEARCH TEXT 'databse' COLLECTION indexed_docs LIMIT 10 FUZZY")
        .expect("indexed fuzzy");
    assert_eq!(entity_ids_from_result(&plain_fuzzy).len(), 1);
    assert_eq!(entity_ids_from_result(&indexed_fuzzy).len(), 1);

    // Punctuation-only queries cleanly fall back to scan even when context_index = true.
    let punct = runtime
        .execute_query("SEARCH TEXT '!!!' COLLECTION indexed_docs LIMIT 10")
        .expect("punctuation-only fallback");
    assert_eq!(entity_ids_from_result(&punct).len(), 1);
}
