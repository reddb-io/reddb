//! Stored functions are invoker-scoped database primitives, with atomic data bodies.
use reddb::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

fn execute(runtime: &RedDBRuntime, source: &str) -> reddb::RuntimeQueryResult {
    runtime
        .execute_query(source)
        .unwrap_or_else(|cause| panic!("{source}: {cause}"))
}

fn scalar(runtime: &RedDBRuntime, source: &str) -> Value {
    let result = execute(runtime, source);
    assert_eq!(result.result.records.len(), 1, "{source}");
    result.result.records[0]
        .get(&result.result.columns[0])
        .expect("scalar field")
        .clone()
}

fn accounts(runtime: &RedDBRuntime) {
    execute(runtime, "CREATE TABLE accounts (id INTEGER PRIMARY KEY, amount INTEGER NOT NULL CHECK (amount >= 0))");
    execute(runtime, "INSERT INTO accounts (id, amount) VALUES (1, 10)");
}

fn amount(runtime: &RedDBRuntime) -> Value {
    scalar(runtime, "SELECT amount FROM accounts WHERE id = 1")
}

fn define(runtime: &RedDBRuntime, signature: &str, body: &str) {
    execute(
        runtime,
        &format!(
            "CREATE FUNCTION {signature} AS '{}'",
            body.replace('\'', "''")
        ),
    );
}

#[test]
fn pure_typed_parameters_expressions_and_injection_as_data() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    define(
        &runtime,
        "total(price INTEGER, quantity INTEGER) RETURNS INTEGER EFFECT PURE",
        "SELECT $1 * $2",
    );
    assert_eq!(scalar(&runtime, "CALL total(2 + 1, 4)"), Value::Integer(12));
    let result = runtime
        .execute_query_with_params(
            "CALL total($1, $2)",
            &[Value::Integer(7), Value::Integer(6)],
        )
        .expect("bound CALL");
    assert_eq!(
        result.result.records[0].get("value"),
        Some(&Value::Integer(42))
    );
    assert!(runtime.execute_query("CALL total(1)").is_err());
    assert!(runtime.execute_query("CALL total('bad', 2)").is_err());
    define(
        &runtime,
        "echo(input TEXT) RETURNS TEXT EFFECT PURE",
        "SELECT $1",
    );
    let payload = "'; DROP FUNCTION total; SELECT '";
    let result = runtime
        .execute_query_with_params("CALL echo($1)", &[Value::text(payload)])
        .expect("data");
    assert_eq!(
        result.result.records[0].get("value"),
        Some(&Value::text(payload))
    );
    assert_eq!(scalar(&runtime, "CALL total(2, 3)"), Value::Integer(6));
}

#[test]
fn read_body_accepts_sparse_arguments_per_statement() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    accounts(&runtime);
    define(&runtime, "lookup(unused INTEGER, item INTEGER) RETURNS TABLE (id INTEGER, amount INTEGER) EFFECT READ", "SELECT $1; SELECT id, amount FROM accounts WHERE id = $2");
    let result = execute(&runtime, "CALL lookup(999, 1)");
    assert_eq!(result.result.records.len(), 1);
    assert_eq!(
        result.result.records[0].get("amount"),
        Some(&Value::Integer(10))
    );
    assert!(execute(&runtime, "CALL lookup(999, 2)")
        .result
        .records
        .is_empty());
}

#[test]
fn write_body_commits_and_rolls_back_statement_and_return_failures() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    accounts(&runtime);
    define(&runtime, "adjust(delta INTEGER, item INTEGER) RETURNS TABLE (id INTEGER, amount INTEGER) EFFECT WRITE", "UPDATE accounts SET amount = amount + $1 WHERE id = $2; SELECT id, amount FROM accounts WHERE id = $2");
    execute(&runtime, "CALL adjust(5, 1)");
    assert_eq!(amount(&runtime), Value::Integer(15));
    define(&runtime, "fail_statement() RETURNS INTEGER EFFECT WRITE", "UPDATE accounts SET amount = 20 WHERE id = 1; UPDATE accounts SET amount = -1 WHERE id = 1; SELECT 1");
    assert!(runtime.execute_query("CALL fail_statement()").is_err());
    assert_eq!(amount(&runtime), Value::Integer(15));
    define(
        &runtime,
        "fail_return() RETURNS INTEGER EFFECT WRITE",
        "UPDATE accounts SET amount = 30 WHERE id = 1; SELECT 'invalid'",
    );
    assert!(runtime.execute_query("CALL fail_return()").is_err());
    assert_eq!(amount(&runtime), Value::Integer(15));
    execute(&runtime, "CALL adjust(1, 1)");
    assert_eq!(amount(&runtime), Value::Integer(16));
}

#[test]
fn ambient_transaction_savepoint_preserves_caller_and_outer_rollback() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    accounts(&runtime);
    define(
        &runtime,
        "bad() RETURNS INTEGER EFFECT WRITE",
        "UPDATE accounts SET amount = 30 WHERE id = 1; SELECT 'invalid'",
    );
    define(
        &runtime,
        "good() RETURNS INTEGER EFFECT WRITE",
        "UPDATE accounts SET amount = 40 WHERE id = 1; SELECT 1",
    );
    execute(&runtime, "BEGIN");
    execute(&runtime, "UPDATE accounts SET amount = 20 WHERE id = 1");
    assert!(runtime.execute_query("CALL bad()").is_err());
    assert_eq!(amount(&runtime), Value::Integer(20));
    execute(&runtime, "CALL good()");
    assert_eq!(amount(&runtime), Value::Integer(40));
    execute(&runtime, "ROLLBACK");
    assert_eq!(amount(&runtime), Value::Integer(10));
}

#[test]
fn definition_lifecycle_export_and_clean_reopen() {
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("functions.rdb");
    {
        let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("open");
        define(&runtime, "answer() RETURNS INTEGER EFFECT PURE", "SELECT 1");
        assert!(runtime
            .execute_query("CREATE FUNCTION answer() RETURNS INTEGER EFFECT PURE AS 'SELECT 2'")
            .is_err());
        assert_eq!(scalar(&runtime, "CALL answer()"), Value::Integer(1));
        execute(
            &runtime,
            "ALTER FUNCTION answer() RETURNS INTEGER EFFECT PURE AS 'SELECT 2'",
        );
        assert_eq!(scalar(&runtime, "CALL answer()"), Value::Integer(2));
        let exported = execute(&runtime, "SHOW FUNCTION answer");
        let Value::Text(ddl) = exported.result.records[0].get("ddl").expect("DDL") else {
            panic!("DDL text");
        };
        let imported = RedDBRuntime::in_memory().expect("import target");
        execute(&imported, ddl);
        assert_eq!(scalar(&imported, "CALL answer()"), Value::Integer(2));
        assert!(
            !format!("{:?}", execute(&runtime, "SHOW CONFIG").result).contains("function_catalog")
        );
    }
    {
        let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("reopen");
        assert_eq!(scalar(&runtime, "CALL answer()"), Value::Integer(2));
        execute(&runtime, "DROP FUNCTION answer");
        execute(&runtime, "DROP FUNCTION IF EXISTS answer");
        assert!(runtime.execute_query("CALL answer()").is_err());
    }
    let runtime =
        RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("reopen dropped");
    assert!(execute(&runtime, "SHOW FUNCTIONS")
        .result
        .records
        .is_empty());
}

#[test]
fn invalid_effects_and_control_flow_fail_before_catalog_mutation() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    for (effect, body) in [
        ("PURE", "SELECT id FROM accounts"),
        ("READ", "UPDATE accounts SET amount = 1"),
        ("WRITE", "BEGIN"),
        ("WRITE", "CALL recursive()"),
        ("WRITE", "CREATE TABLE nested (id INTEGER)"),
        ("PURE", "SELECT random()"),
        ("PURE", "SELECT count(1)"),
        ("PURE", "SELECT now()"),
        ("PURE", "SELECT unknown_external()"),
        ("PURE", "SELECT $2"),
        ("PURE", "SELECT (SELECT id FROM accounts)"),
    ] {
        let ddl = format!(
            "CREATE FUNCTION invalid(arg INTEGER) RETURNS INTEGER EFFECT {effect} AS '{body}'"
        );
        assert!(runtime.execute_query(&ddl).is_err(), "{ddl}");
    }
    assert!(execute(&runtime, "SHOW FUNCTIONS")
        .result
        .records
        .is_empty());
    execute(&runtime, "BEGIN");
    assert!(runtime
        .execute_query("CREATE FUNCTION invalid() RETURNS INTEGER EFFECT PURE AS 'SELECT 1'")
        .is_err());
    execute(&runtime, "ROLLBACK");
}

#[test]
fn tenant_catalog_definitions_are_separate() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    execute(&runtime, "SET TENANT 'alpha'");
    define(&runtime, "answer() RETURNS INTEGER EFFECT PURE", "SELECT 1");
    execute(&runtime, "SET TENANT 'beta'");
    assert!(runtime.execute_query("CALL answer()").is_err());
    assert!(execute(&runtime, "SHOW FUNCTIONS")
        .result
        .records
        .is_empty());
    define(&runtime, "answer() RETURNS INTEGER EFFECT PURE", "SELECT 2");
    assert_eq!(scalar(&runtime, "CALL answer()"), Value::Integer(2));
    execute(&runtime, "SET TENANT 'alpha'");
    assert_eq!(scalar(&runtime, "CALL answer()"), Value::Integer(1));
    execute(&runtime, "SET TENANT NULL");
}

#[test]
fn invoker_execute_does_not_elevate_body_permissions() {
    use reddb::auth::{AuthConfig, AuthStore, Role};
    use reddb::runtime::mvcc::{clear_current_auth_identity, set_current_auth_identity};
    use std::sync::Arc;
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    accounts(&runtime);
    define(
        &runtime,
        "lookup() RETURNS TABLE (id INTEGER) EFFECT READ",
        "SELECT id FROM accounts",
    );
    let store = Arc::new(AuthStore::new(AuthConfig::default()));
    store
        .create_user("alice", "test-password", Role::Read)
        .expect("user");
    store.set_enforcement_mode(reddb::auth::enforcement_mode::PolicyEnforcementMode::PolicyOnly);
    let policy = reddb::auth::policies::Policy::from_json_str(r#"{"id":"invoke","version":1,"statements":[{"effect":"allow","actions":["execute"],"resources":["function:lookup"]}]}"#).expect("policy");
    store.put_policy(policy).expect("save policy");
    store
        .attach_policy(
            reddb::auth::store::PrincipalRef::User(reddb::auth::UserId::platform("alice")),
            "invoke",
        )
        .expect("attach");
    runtime.set_auth_store(Arc::clone(&store));
    set_current_auth_identity("alice".to_string(), Role::Read);
    let denied = runtime
        .execute_query("CALL lookup()")
        .expect_err("EXECUTE cannot grant SELECT")
        .to_string();
    clear_current_auth_identity();
    assert!(denied.contains("accounts"), "{denied}");
    let policy = reddb::auth::policies::Policy::from_json_str(r#"{"id":"invoke","version":1,"statements":[{"effect":"allow","actions":["execute"],"resources":["function:lookup"]},{"effect":"allow","actions":["select"],"resources":["table:accounts","table:accounts:*"]}]}"#).expect("policy");
    store.put_policy(policy).expect("replace policy");
    set_current_auth_identity("alice".to_string(), Role::Read);
    let result = runtime.execute_query("CALL lookup()");
    clear_current_auth_identity();
    assert_eq!(result.expect("invoker can read").result.records.len(), 1);
    let policy = reddb::auth::policies::Policy::from_json_str(r#"{"id":"invoke","version":1,"statements":[{"effect":"allow","actions":["*"],"resources":["*"]},{"effect":"deny","actions":["execute"],"resources":["function:lookup"]}]}"#).expect("policy");
    store.put_policy(policy).expect("replace policy");
    set_current_auth_identity("alice".to_string(), Role::Read);
    let denied = runtime.execute_query("CALL lookup()");
    let listed = runtime.execute_query("SHOW FUNCTIONS");
    clear_current_auth_identity();
    assert!(denied.is_err());
    assert!(listed
        .expect("list filters denied functions")
        .result
        .records
        .is_empty());
}

#[test]
fn invalid_persisted_catalog_refuses_runtime_open() {
    assert_catalog_rejected(Some(Value::text("not-json")));
}

#[test]
fn missing_catalog_value_does_not_revive_an_older_definition() {
    assert_catalog_rejected(None);
}

fn assert_catalog_rejected(value: Option<Value>) {
    use reddb::storage::{EntityData, EntityId, EntityKind, RowData, UnifiedEntity};
    use std::sync::Arc;
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("invalid.rdb");
    {
        let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("open");
        define(&runtime, "answer() RETURNS INTEGER EFFECT PURE", "SELECT 1");
        // Low-level embedded store access is trusted; inject malformed disk metadata.
        runtime
            .db()
            .store()
            .insert_auto(
                "red.config",
                UnifiedEntity::new(
                    EntityId::new(0),
                    EntityKind::TableRow {
                        table: Arc::from("red.config"),
                        row_id: 0,
                    },
                    EntityData::Row(RowData {
                        columns: Vec::new(),
                        schema: None,
                        named: Some(Box::new(
                            std::iter::once((
                                "key".to_string(),
                                Value::text("rql.function_catalog"),
                            ))
                            .chain(value.map(|v| ("value".to_string(), v)))
                            .collect(),
                        )),
                    }),
                ),
            )
            .expect("inject malformed catalog");
        runtime.db().flush().expect("flush");
    }
    let cause = match RedDBRuntime::with_options(RedDBOptions::persistent(&path)) {
        Ok(_) => panic!("invalid catalog must prevent opening"),
        Err(cause) => cause.to_string(),
    };
    assert!(cause.contains("catalog"), "{cause}");
}

#[test]
fn graph_read_binds_predicate_instead_of_reparsing_source() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    execute(
        &runtime,
        "INSERT INTO social NODE (label, name) VALUES ('Person', 'alice')",
    );
    execute(
        &runtime,
        "INSERT INTO social NODE (label, name) VALUES ('Person', 'bob')",
    );
    define(
        &runtime,
        "people(wanted TEXT) RETURNS TABLE (name TEXT) EFFECT READ",
        "MATCH (n:Person) WHERE n.name = $1 RETURN n.name AS name",
    );
    let result = execute(&runtime, "CALL people('alice')");
    assert_eq!(result.result.records.len(), 1);
    assert_eq!(
        result.result.records[0].get("name"),
        Some(&Value::text("alice"))
    );
    assert!(execute(&runtime, "CALL people('absent')")
        .result
        .records
        .is_empty());
}

#[test]
fn table_and_queue_writes_rollback_together() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    accounts(&runtime);
    execute(&runtime, "CREATE QUEUE jobs");
    define(&runtime, "enqueue() RETURNS INTEGER EFFECT WRITE", "UPDATE accounts SET amount = 25 WHERE id = 1; QUEUE PUSH jobs {payload: 'notice'}; SELECT 1");
    define(&runtime, "bad_enqueue() RETURNS INTEGER EFFECT WRITE", "UPDATE accounts SET amount = 35 WHERE id = 1; QUEUE PUSH jobs {payload: 'discard'}; SELECT 'invalid'");
    assert!(runtime.execute_query("CALL bad_enqueue()").is_err());
    assert_eq!(amount(&runtime), Value::Integer(10));
    let empty = execute(&runtime, "QUEUE PEEK jobs");
    assert!(empty.result.records.is_empty());
    execute(&runtime, "CALL enqueue()");
    assert_eq!(amount(&runtime), Value::Integer(25));
    let result = execute(&runtime, "QUEUE PEEK jobs");
    assert_eq!(result.result.records.len(), 1);
}

#[test]
fn pure_function_needs_execute_without_a_fictitious_any_table_grant() {
    use reddb::auth::{AuthConfig, AuthStore, Role};
    use reddb::runtime::mvcc::{clear_current_auth_identity, set_current_auth_identity};
    use std::sync::Arc;
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    define(
        &runtime,
        "answer() RETURNS INTEGER EFFECT PURE",
        "SELECT 42",
    );
    let store = Arc::new(AuthStore::new(AuthConfig::default()));
    store
        .create_user("alice", "test-password", Role::Read)
        .expect("user");
    store.set_enforcement_mode(reddb::auth::enforcement_mode::PolicyEnforcementMode::PolicyOnly);
    let policy = reddb::auth::policies::Policy::from_json_str(r#"{"id":"invoke","version":1,"statements":[{"effect":"allow","actions":["execute"],"resources":["function:answer"]}]}"#).expect("policy");
    store.put_policy(policy).expect("policy");
    store
        .attach_policy(
            reddb::auth::store::PrincipalRef::User(reddb::auth::UserId::platform("alice")),
            "invoke",
        )
        .expect("attach");
    runtime.set_auth_store(store);
    set_current_auth_identity("alice".to_string(), Role::Read);
    let result = runtime.execute_query("CALL answer()");
    let aggregate = runtime.execute_query("SELECT count(1)");
    clear_current_auth_identity();
    assert_eq!(
        result
            .expect("execute alone admits pure function")
            .result
            .records[0]
            .get("value"),
        Some(&Value::Integer(42))
    );
    assert!(
        aggregate.is_err(),
        "aggregate still needs underlying read permission"
    );
}

#[test]
fn configuration_surface_hides_and_protects_function_catalog() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    define(
        &runtime,
        "answer() RETURNS INTEGER EFFECT PURE",
        "SELECT 42",
    );
    assert!(runtime
        .execute_query("SET CONFIG rql.function_catalog = '[]'")
        .is_err());
    assert_eq!(
        scalar(&runtime, "SELECT CONFIG('rql.function_catalog')"),
        Value::Null
    );
    assert!(execute(&runtime, "SHOW CONFIG rql.function_catalog")
        .result
        .records
        .is_empty());
    assert_eq!(scalar(&runtime, "CALL answer()"), Value::Integer(42));
}

#[test]
fn function_reads_follow_row_policies_and_schema_qualified_grants() {
    use reddb::auth::{AuthConfig, AuthStore, Role};
    use reddb::runtime::mvcc::{clear_current_auth_identity, set_current_auth_identity};
    use std::sync::Arc;
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    accounts(&runtime);
    execute(&runtime, "INSERT INTO accounts (id, amount) VALUES (2, 20)");
    define(
        &runtime,
        "public.visible_accounts() RETURNS TABLE (id INTEGER) EFFECT READ",
        "SELECT id FROM accounts",
    );
    execute(
        &runtime,
        "CREATE POLICY first_only ON accounts USING (id = 1)",
    );
    execute(&runtime, "ALTER TABLE accounts ENABLE ROW LEVEL SECURITY");
    let store = Arc::new(AuthStore::new(AuthConfig::default()));
    store
        .create_user("alice", "test-password", Role::Read)
        .expect("user");
    store
        .create_user("admin", "test-password", Role::Admin)
        .expect("admin");
    runtime.set_auth_store(store);
    set_current_auth_identity("admin".to_string(), Role::Admin);
    execute(
        &runtime,
        "GRANT EXECUTE ON FUNCTION public.visible_accounts TO alice",
    );
    execute(&runtime, "GRANT SELECT ON TABLE accounts TO alice");
    set_current_auth_identity("alice".to_string(), Role::Read);
    let result = runtime.execute_query("CALL public.visible_accounts()");
    clear_current_auth_identity();
    let result = result.expect("invoker follows row policy");
    assert_eq!(result.result.records.len(), 1);
    assert_eq!(result.result.records[0].get("id"), Some(&Value::Integer(1)));
}

#[test]
fn failed_catalog_flush_blocks_function_operations_until_reopen() {
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("functions.rdb");
    let retained = directory.path().join("retained.rdb");
    {
        let runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(&path).with_bounded_disk_residency(false),
        )
        .expect("open");
        define(&runtime, "answer() RETURNS INTEGER EFFECT PURE", "SELECT 1");
        // Force a real publication/rename error on this test's own artifact.
        std::fs::rename(&path, &retained).expect("retain test artifact");
        std::fs::create_dir(&path).expect("block artifact publication with directory");
        let failed = runtime
            .execute_query("ALTER FUNCTION answer() RETURNS INTEGER EFFECT PURE AS 'SELECT 2'");
        let blocked = runtime.execute_query("CALL answer()");
        std::fs::remove_dir(&path).expect("remove empty test blocker");
        std::fs::rename(&retained, &path).expect("restore retained artifact");
        assert!(failed
            .expect_err("publication must fail")
            .to_string()
            .contains("indeterminate"));
        assert!(blocked
            .expect_err("catalog may not serve stale definition")
            .to_string()
            .contains("indeterminate"));
    }
    let runtime = RedDBRuntime::with_options(
        RedDBOptions::persistent(&path).with_bounded_disk_residency(false),
    )
    .expect("reopen reconciles catalog");
    assert!(
        matches!(scalar(&runtime, "CALL answer()"), Value::Integer(1 | 2)),
        "failed DDL may recover either complete catalog"
    );
}

fn work_budget(runtime: &RedDBRuntime, work_max: u64) {
    execute(
        runtime,
        &format!("SET CONFIG functions.execution.work_max = {work_max}"),
    );
}

fn budget_rows(runtime: &RedDBRuntime) {
    execute(
        runtime,
        "CREATE TABLE budget_rows (id INTEGER, bucket INTEGER)",
    );
    let values = (0..64)
        .map(|id| format!("({id}, 1)"))
        .collect::<Vec<_>>()
        .join(",");
    execute(
        runtime,
        &format!("INSERT INTO budget_rows (id, bucket) VALUES {values}"),
    );
}

fn exhausted(runtime: &RedDBRuntime, source: &str) {
    let error = runtime
        .execute_query(source)
        .expect_err("CALL must fail instead of returning partial data");
    assert!(
        error.to_string().contains("execution work_max exceeded"),
        "{source}: {error}"
    );
}

#[test]
fn function_budget_accumulates_across_statements_and_resets_between_calls() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    define(&runtime, "one() RETURNS INTEGER EFFECT PURE", "SELECT 1");
    define(
        &runtime,
        "three() RETURNS INTEGER EFFECT PURE",
        "SELECT 1; SELECT 2; SELECT 3",
    );
    work_budget(&runtime, 2);
    exhausted(&runtime, "CALL three()");
    assert_eq!(scalar(&runtime, "CALL one()"), Value::Integer(1));
    assert_eq!(scalar(&runtime, "CALL one()"), Value::Integer(1));
    work_budget(&runtime, 3);
    assert_eq!(scalar(&runtime, "CALL three()"), Value::Integer(3));
}

#[test]
fn function_budget_counts_rejected_scan_rows_and_aggregate_inputs() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    budget_rows(&runtime);
    define(
        &runtime,
        "filtered() RETURNS TABLE (id INTEGER) EFFECT READ",
        "SELECT id FROM budget_rows WHERE id + 1 = 9999",
    );
    define(
        &runtime,
        "counted() RETURNS INTEGER EFFECT READ",
        "SELECT COUNT(*) FROM budget_rows",
    );
    define(
        &runtime,
        "grouped() RETURNS TABLE (bucket INTEGER) EFFECT READ",
        "SELECT bucket, COUNT(*) AS total FROM budget_rows GROUP BY bucket",
    );
    work_budget(&runtime, 20);
    for name in ["filtered", "counted", "grouped"] {
        exhausted(&runtime, &format!("CALL {name}()"));
    }
    // Ordinary SQL has no CALL budget, including after a failed scan.
    assert_eq!(
        scalar(&runtime, "SELECT COUNT(*) FROM budget_rows"),
        Value::Integer(64)
    );
    work_budget(&runtime, 200);
    assert_eq!(scalar(&runtime, "CALL counted()"), Value::Integer(64));
    assert!(execute(&runtime, "CALL filtered()")
        .result
        .records
        .is_empty());
    assert_eq!(
        execute(&runtime, "CALL grouped()").result.records[0].get("bucket"),
        Some(&Value::Integer(1))
    );
}

#[test]
fn function_budget_interrupts_join_expansion_before_return_row_limit() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    budget_rows(&runtime);
    define(
        &runtime,
        "product() RETURNS TABLE (id INTEGER) EFFECT READ",
        "SELECT a.id AS id FROM budget_rows a CROSS JOIN budget_rows b",
    );
    define(
        &runtime,
        "matched() RETURNS TABLE (id INTEGER) EFFECT READ",
        "SELECT a.id AS id FROM budget_rows a JOIN budget_rows b ON a.bucket = b.bucket",
    );
    // Inputs fit; the 4,096-row expansion does not.
    work_budget(&runtime, 300);
    exhausted(&runtime, "CALL product()");
    exhausted(&runtime, "CALL matched()");
    work_budget(&runtime, 20_000);
    assert_eq!(
        execute(&runtime, "CALL product()").result.records.len(),
        4096
    );
    assert_eq!(
        execute(&runtime, "CALL matched()").result.records.len(),
        4096
    );
}

#[test]
fn function_budget_rolls_back_writes_in_owned_and_caller_transactions() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    accounts(&runtime);
    budget_rows(&runtime);
    define(
        &runtime,
        "expensive_write() RETURNS INTEGER EFFECT WRITE",
        "UPDATE accounts SET amount = amount + 1 WHERE id = 1; SELECT COUNT(*) FROM budget_rows",
    );
    work_budget(&runtime, 20);
    exhausted(&runtime, "CALL expensive_write()");
    assert_eq!(amount(&runtime), Value::Integer(10));

    execute(&runtime, "BEGIN");
    execute(&runtime, "UPDATE accounts SET amount = 20 WHERE id = 1");
    execute(&runtime, "SAVEPOINT user_savepoint");
    exhausted(&runtime, "CALL expensive_write()");
    assert_eq!(amount(&runtime), Value::Integer(20));
    execute(&runtime, "ROLLBACK TO SAVEPOINT user_savepoint");
    execute(&runtime, "COMMIT");
    assert_eq!(amount(&runtime), Value::Integer(20));
}

#[test]
fn function_budget_charges_mutations_and_table_return_rows() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    accounts(&runtime);
    define(
        &runtime,
        "write_only() RETURNS TABLE (id INTEGER) EFFECT WRITE",
        "UPDATE accounts SET amount = amount + 1 WHERE id = 1; SELECT 1 AS id",
    );
    // Two statements + one affected row fit, return normalization does not.
    work_budget(&runtime, 3);
    exhausted(&runtime, "CALL write_only()");
    assert_eq!(amount(&runtime), Value::Integer(10));
    work_budget(&runtime, 4);
    assert_eq!(
        execute(&runtime, "CALL write_only()").result.records.len(),
        1
    );
    assert_eq!(amount(&runtime), Value::Integer(11));
}

#[test]
fn zero_function_budget_is_rejected_without_opening_a_transaction() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    accounts(&runtime);
    define(
        &runtime,
        "read_amount() RETURNS INTEGER EFFECT READ",
        "SELECT amount FROM accounts WHERE id = 1",
    );
    work_budget(&runtime, 0);
    let error = runtime
        .execute_query("CALL read_amount()")
        .expect_err("zero is not unlimited");
    assert!(error.to_string().contains("must be positive"));
    execute(&runtime, "BEGIN");
    execute(&runtime, "ROLLBACK");
    work_budget(&runtime, 100);
    assert_eq!(scalar(&runtime, "CALL read_amount()"), Value::Integer(10));
}

fn vector_budget_rows(runtime: &RedDBRuntime, turbo: bool) {
    execute(
        runtime,
        if turbo {
            "CREATE COLLECTION budget_vectors KIND vector.turbo DIM 2 METRIC cosine"
        } else {
            "CREATE VECTOR budget_vectors DIM 2 METRIC cosine"
        },
    );
    for id in 0..64 {
        execute(
            runtime,
            &format!(
                "INSERT INTO budget_vectors VECTOR (dense, content) VALUES ([1.0, 0.0], 'v{id}')"
            ),
        );
    }
}

#[test]
fn function_budget_interrupts_exact_and_approximate_vector_search_with_limit_one() {
    for turbo in [false, true] {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        vector_budget_rows(&runtime, turbo);
        let mode = if turbo { "APPROXIMATE" } else { "EXACT" };
        define(
            &runtime,
            "nearest() RETURNS TABLE (content TEXT) EFFECT READ",
            &format!("VECTOR SEARCH budget_vectors SIMILAR TO [1.0, 0.0] MODE {mode} LIMIT 1"),
        );
        work_budget(&runtime, 20);
        exhausted(&runtime, "CALL nearest()");
        work_budget(&runtime, 200);
        let result = execute(&runtime, "CALL nearest()");
        assert_eq!(result.result.records.len(), 1);
        assert_eq!(
            result
                .result
                .stats
                .vector
                .expect("vector stats")
                .mode_executed,
            if turbo { "approximate" } else { "exact" }
        );
    }
}

#[test]
fn vector_budget_failure_rolls_back_prior_body_write_and_keeps_caller_transaction() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    accounts(&runtime);
    vector_budget_rows(&runtime, false);
    define(&runtime, "write_then_search() RETURNS TABLE (content TEXT) EFFECT WRITE",
        "UPDATE accounts SET amount = 99 WHERE id = 1; VECTOR SEARCH budget_vectors SIMILAR TO [1.0, 0.0] LIMIT 1");
    work_budget(&runtime, 80); // ID discovery fits; scoring exhausts the remainder.
    execute(&runtime, "BEGIN");
    execute(&runtime, "UPDATE accounts SET amount = 20 WHERE id = 1");
    exhausted(&runtime, "CALL write_then_search()");
    assert_eq!(amount(&runtime), Value::Integer(20));
    execute(&runtime, "COMMIT");
    assert_eq!(amount(&runtime), Value::Integer(20));
}

#[test]
fn graph_materialization_budget_rejects_instead_of_returning_an_empty_match() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    accounts(&runtime);
    for id in 0..40 {
        execute(
            &runtime,
            &format!("INSERT INTO budget_graph NODE (label, name) VALUES ('n{id}', 'node{id}')"),
        );
    }
    define(&runtime, "write_then_match() RETURNS TABLE (name TEXT) EFFECT WRITE",
        "UPDATE accounts SET amount = 99 WHERE id = 1; MATCH (n) WHERE n.name = 'absent' RETURN n.name AS name");
    work_budget(&runtime, 20);
    exhausted(&runtime, "CALL write_then_match()");
    assert_eq!(amount(&runtime), Value::Integer(10));
    work_budget(&runtime, 1_000);
    assert!(execute(&runtime, "CALL write_then_match()")
        .result
        .records
        .is_empty());
    assert_eq!(amount(&runtime), Value::Integer(99));
}

#[test]
fn graph_expansion_budget_rolls_back_after_materialization_succeeds() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    accounts(&runtime);
    for id in 0..4 {
        execute(
            &runtime,
            &format!("INSERT INTO budget_graph NODE (label, name) VALUES ('n{id}', 'node{id}')"),
        );
    }
    for source in 0..4 {
        for target in 0..4 {
            execute(&runtime, &format!("INSERT INTO budget_graph EDGE (label, from, to) VALUES ('step', 'n{source}', 'n{target}')"));
        }
    }
    define(&runtime, "expand_graph() RETURNS TABLE (name TEXT) EFFECT WRITE",
        "UPDATE accounts SET amount = 99 WHERE id = 1; MATCH (a)-[:step]->(b)-[:step]->(c)-[:step]->(d)-[:step]->(e) RETURN a.name AS name");
    define(
        &runtime,
        "materialize_only() RETURNS TABLE (name TEXT) EFFECT READ",
        "MATCH (a) WHERE a.name = 'absent' RETURN a.name AS name",
    );
    // Internal collections also contribute to the two materialization passes.
    work_budget(&runtime, 2_000);
    assert!(execute(&runtime, "CALL materialize_only()")
        .result
        .records
        .is_empty());
    exhausted(&runtime, "CALL expand_graph()");
    assert_eq!(amount(&runtime), Value::Integer(10));
    work_budget(&runtime, 10_000);
    assert_eq!(
        execute(&runtime, "CALL expand_graph()")
            .result
            .records
            .len(),
        1024
    );
    assert_eq!(amount(&runtime), Value::Integer(99));
}

#[test]
fn budgeted_graph_materialization_preserves_invoker_node_and_edge_policies() {
    use reddb::auth::Role;
    use reddb::runtime::mvcc::{clear_current_auth_identity, set_current_auth_identity};
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    for query in [
        "CREATE GRAPH guarded_graph",
        "INSERT INTO guarded_graph NODE (label,node_type,owner,name) VALUES ('alice','Paper','alice','Alice')",
        "INSERT INTO guarded_graph NODE (label,node_type,owner,name) VALUES ('bob','Paper','bob','Bob')",
        "INSERT INTO guarded_graph EDGE (label,from,to,visible) VALUES ('step','alice','alice',true)",
        "INSERT INTO guarded_graph EDGE (label,from,to,visible) VALUES ('step','bob','bob',true)",
        "INSERT INTO guarded_graph EDGE (label,from,to,visible) VALUES ('hidden','alice','alice',false)",
        "INSERT INTO guarded_graph EDGE (label,from,to,visible) VALUES ('step','alice','bob',true)",
        "CREATE POLICY own_nodes ON NODES OF guarded_graph USING (properties.owner=CURRENT_USER())",
        "CREATE POLICY visible_edges ON EDGES OF guarded_graph USING (properties.visible=true)",
        "ALTER TABLE guarded_graph ENABLE ROW LEVEL SECURITY",
    ] {
        execute(&runtime, query);
    }
    define(
        &runtime,
        "visible_graph() RETURNS TABLE (name TEXT) EFFECT READ",
        "MATCH (a:Paper)-[e]->(b:Paper) RETURN b.name AS name",
    );
    work_budget(&runtime, 1_000);
    for (user, expected) in [("alice", "Alice"), ("bob", "Bob")] {
        set_current_auth_identity(user.to_string(), Role::Read);
        let result = runtime.execute_query("CALL visible_graph()");
        clear_current_auth_identity();
        let result = result.expect("budgeted graph respects invoker policies");
        assert_eq!(result.result.records.len(), 1);
        assert_eq!(
            result.result.records[0].get("name"),
            Some(&Value::Text(expected.into()))
        );
    }
}

#[test]
fn hybrid_children_and_fusion_share_the_call_budget() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    budget_rows(&runtime);
    vector_budget_rows(&runtime, false);
    define(
        &runtime,
        "structured_part() RETURNS TABLE (id INTEGER) EFFECT READ",
        "SELECT id FROM budget_rows",
    );
    define(
        &runtime,
        "vector_part() RETURNS TABLE (content TEXT) EFFECT READ",
        "VECTOR SEARCH budget_vectors SIMILAR TO [1.0, 0.0] MODE EXACT LIMIT 1",
    );
    define(&runtime, "combined() RETURNS TABLE (score FLOAT) EFFECT READ",
        "HYBRID FROM budget_rows VECTOR SEARCH budget_vectors SIMILAR TO [1.0, 0.0] MODE EXACT FUSION UNION(0.0, 1.0) LIMIT 1");
    work_budget(&runtime, 150);
    assert_eq!(
        execute(&runtime, "CALL structured_part()")
            .result
            .records
            .len(),
        64
    );
    assert_eq!(
        execute(&runtime, "CALL vector_part()").result.records.len(),
        1
    );
    exhausted(&runtime, "CALL combined()");
    // Both child scans fit in 200 units; map construction/fusion must also be charged.
    work_budget(&runtime, 200);
    exhausted(&runtime, "CALL combined()");
    work_budget(&runtime, 1_000);
    assert_eq!(execute(&runtime, "CALL combined()").result.records.len(), 1);
}

#[test]
fn budgeted_graph_materialization_preserves_caller_snapshot_across_segments() {
    use reddb::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
    struct ConnectionGuard;
    impl Drop for ConnectionGuard {
        fn drop(&mut self) {
            clear_current_connection_id();
        }
    }
    let _connection = ConnectionGuard;
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    set_current_connection_id(99820);
    execute(&runtime, "CREATE GRAPH snapshot_graph");
    execute(
        &runtime,
        "INSERT INTO snapshot_graph NODE (label, name) VALUES ('base', 'base')",
    );
    define(
        &runtime,
        "snapshot_nodes() RETURNS TABLE (name TEXT) EFFECT READ",
        "MATCH (n) RETURN n.name AS name",
    );
    runtime
        .db()
        .store()
        .get_collection("snapshot_graph")
        .expect("graph manager")
        .force_seal()
        .expect("seal original nodes");
    execute(&runtime, "BEGIN ISOLATION LEVEL SNAPSHOT");
    assert_eq!(
        execute(&runtime, "CALL snapshot_nodes()")
            .result
            .records
            .len(),
        1
    );

    set_current_connection_id(99821);
    execute(&runtime, "BEGIN");
    execute(
        &runtime,
        "INSERT INTO snapshot_graph NODE (label, name) VALUES ('later', 'later')",
    );
    execute(&runtime, "COMMIT");

    set_current_connection_id(99820);
    let result = execute(&runtime, "CALL snapshot_nodes()");
    assert_eq!(result.result.records.len(), 1);
    assert_eq!(
        result.result.records[0].get("name"),
        Some(&Value::text("base"))
    );
    execute(&runtime, "COMMIT");
    assert_eq!(
        execute(&runtime, "CALL snapshot_nodes()")
            .result
            .records
            .len(),
        2
    );
}
