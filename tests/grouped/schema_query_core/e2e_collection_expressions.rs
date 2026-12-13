//! Executable capability matrix: operation × public surface × clean recovery.
use reddb::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

use crate::support::{exec, in_memory_runtime as rt};

fn schema(runtime: &RedDBRuntime) {
    exec(
        runtime,
        "CREATE TABLE orders (id INTEGER PRIMARY KEY, quantity INTEGER NOT NULL CHECK (quantity > 0), price INTEGER DEFAULT=5, final_total INTEGER GENERATED ALWAYS AS (total + 1) STORED, total INTEGER GENERATED ALWAYS AS (price * quantity) STORED CHECK (total < 100))",
    );
}

fn value(runtime: &RedDBRuntime, field: &str) -> Value {
    exec(runtime, "SELECT * FROM orders WHERE id = 1")
        .result
        .records
        .first()
        .expect("record remains queryable by key")
        .get(field)
        .expect("field")
        .clone()
}

fn count(runtime: &RedDBRuntime, sql: &str) -> usize {
    exec(runtime, sql).result.records.len()
}

#[test]
fn expressions_insert_update_index_and_reopen() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("database.rdb");
    {
        let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("open");
        schema(&runtime);
        exec(&runtime, "INSERT INTO orders (id, quantity) VALUES (1, 3)");
        assert_eq!(value(&runtime, "total"), Value::Integer(15));
        assert_eq!(value(&runtime, "final_total"), Value::Integer(16));
        exec(
            &runtime,
            "CREATE INDEX total_lookup ON orders (total) USING HASH",
        );
        exec(&runtime, "UPDATE orders SET quantity = 4 WHERE id = 1");
        assert_eq!(value(&runtime, "total"), Value::Integer(20));
        assert_eq!(value(&runtime, "final_total"), Value::Integer(21));
        assert_eq!(count(&runtime, "SELECT * FROM orders WHERE total = 20"), 1);
        assert_eq!(count(&runtime, "SELECT * FROM orders WHERE total = 15"), 0);
        assert!(runtime
            .execute_query("UPDATE orders SET quantity = 30 WHERE id = 1")
            .is_err());
        assert_eq!(value(&runtime, "quantity"), Value::Integer(4));
    }
    let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("reopen");
    assert_eq!(value(&runtime, "total"), Value::Integer(20));
    assert!(runtime
        .execute_query("UPDATE orders SET quantity = -1 WHERE id = 1")
        .is_err());
    exec(&runtime, "UPDATE orders SET price = 6 WHERE id = 1");
    assert_eq!(value(&runtime, "final_total"), Value::Integer(25));
    let contract = runtime
        .db()
        .collection_contract("orders")
        .expect("persisted contract");
    assert_eq!(
        contract.declared_columns[4]
            .generated
            .as_ref()
            .expect("expr")
            .source(),
        "price * quantity"
    );
}

#[test]
fn expressions_reject_invalid_definitions_without_creating_collections() {
    let runtime = rt();
    for columns in [
        "a INTEGER GENERATED ALWAYS AS (b + 1) STORED, b INTEGER GENERATED ALWAYS AS (a + 1) STORED",
        "a INTEGER GENERATED ALWAYS AS (missing + 1) STORED",
        "a INTEGER CHECK (a + 1)",
        "a INTEGER DEFAULT=1 GENERATED ALWAYS AS (2) STORED",
        "a INTEGER CHECK (random() > 0)",
    ] {
        assert!(runtime.execute_query(&format!("CREATE TABLE invalid ({columns})")).is_err(), "{columns}");
        assert!(runtime.db().collection_contract("invalid").is_none(), "{columns}");
        assert!(runtime.db().store().get_collection("invalid").is_none(), "{columns}");
    }
}

#[test]
fn expressions_check_null_bulk_and_statement_rollback() {
    let runtime = rt();
    schema(&runtime);
    assert!(runtime
        .execute_query("INSERT INTO orders (id, quantity) VALUES (1, 2), (2, -1)")
        .is_err());
    assert_eq!(count(&runtime, "SELECT * FROM orders"), 0);
    exec(
        &runtime,
        "INSERT INTO orders (id, quantity) VALUES (1, 2), (2, 10)",
    );
    assert!(runtime
        .execute_query("UPDATE orders SET quantity = quantity + 10")
        .is_err());
    assert_eq!(value(&runtime, "quantity"), Value::Integer(2));

    exec(
        &runtime,
        "CREATE TABLE optional (amount INTEGER CHECK (amount > 0))",
    );
    exec(&runtime, "INSERT INTO optional (amount) VALUES (NULL)");
    assert!(runtime
        .execute_query("INSERT INTO optional (amount) VALUES (0)")
        .is_err());
}

#[test]
fn expressions_explicit_transaction_rollback_and_generated_uniqueness() {
    let runtime = rt();
    schema(&runtime);
    exec(&runtime, "INSERT INTO orders (id, quantity) VALUES (1, 2)");
    exec(&runtime, "BEGIN");
    exec(&runtime, "UPDATE orders SET quantity = 4 WHERE id = 1");
    assert_eq!(value(&runtime, "total"), Value::Integer(20));
    exec(&runtime, "ROLLBACK");
    assert_eq!(value(&runtime, "total"), Value::Integer(10));

    exec(&runtime, "CREATE TABLE unique_totals (base INTEGER, derived INTEGER GENERATED ALWAYS AS (base * 2) STORED UNIQUE)");
    exec(&runtime, "INSERT INTO unique_totals (base) VALUES (1), (2)");
    assert!(runtime
        .execute_query("UPDATE unique_totals SET base = 1 WHERE base = 2")
        .is_err());
    assert_eq!(
        count(&runtime, "SELECT * FROM unique_totals WHERE derived = 4"),
        1
    );
}

#[test]
fn expressions_fail_closed_for_alter_without_backfill() {
    let runtime = rt();
    schema(&runtime);
    for op in [
        "DROP COLUMN price",
        "RENAME COLUMN price TO cost",
        "ADD COLUMN tax INTEGER",
    ] {
        assert!(runtime
            .execute_query(&format!("ALTER TABLE orders {op}"))
            .is_err());
    }
    exec(&runtime, "CREATE TABLE plain (base INTEGER)");
    for col in [
        "derived INTEGER GENERATED ALWAYS AS (base * 2) STORED",
        "checked INTEGER CHECK (checked > 0)",
    ] {
        assert!(runtime
            .execute_query(&format!("ALTER TABLE plain ADD COLUMN {col}"))
            .is_err());
    }
    assert_eq!(
        runtime
            .db()
            .collection_contract("plain")
            .expect("contract")
            .declared_columns
            .len(),
        1
    );
}

#[test]
fn expressions_native_insert_patch_and_bulk_share_contract() {
    use reddb::application::{
        CreateRowInput, CreateRowsBatchInput, EntityUseCases, PatchEntityInput,
    };
    use reddb::serde_json::json;
    let runtime = rt();
    schema(&runtime);
    let input = |id, quantity| CreateRowInput {
        collection: "orders".into(),
        fields: vec![
            ("id".into(), Value::Integer(id)),
            ("quantity".into(), Value::Integer(quantity)),
        ],
        metadata: Vec::new(),
        node_links: Vec::new(),
        vector_links: Vec::new(),
    };
    let api = EntityUseCases::new(&runtime);
    let created = api.create_row(input(1, 2)).expect("native insert");
    assert_eq!(value(&runtime, "total"), Value::Integer(10));
    api.patch(PatchEntityInput {
        collection: "orders".into(),
        id: created.id,
        payload: json!({"fields": json!({"quantity": 3})}),
        operations: Vec::new(),
    })
    .expect("native patch");
    assert_eq!(value(&runtime, "total"), Value::Integer(15));
    assert!(api
        .create_rows_batch(CreateRowsBatchInput {
            collection: "orders".into(),
            rows: vec![input(2, 4), input(3, -1)],
            suppress_events: false,
        })
        .is_err());
    assert_eq!(count(&runtime, "SELECT * FROM orders"), 1);
}

#[test]
fn expressions_upsert_recomputes_final_record() {
    let runtime = rt();
    schema(&runtime);
    exec(&runtime, "INSERT INTO orders (id, quantity) VALUES (1, 2)");
    exec(&runtime, "INSERT INTO orders (id, quantity) VALUES (1, 3) ON CONFLICT (id) DO UPDATE SET quantity = 4");
    assert_eq!(value(&runtime, "total"), Value::Integer(20));
    assert!(runtime.execute_query("INSERT INTO orders (id, quantity) VALUES (1, 3) ON CONFLICT (id) DO UPDATE SET quantity = 30").is_err());
    assert_eq!(value(&runtime, "total"), Value::Integer(20));
}

#[test]
fn expressions_public_example_schemas_execute() {
    for source in [
        include_str!("../../../examples/collection-expressions/commerce.rql"),
        include_str!("../../../examples/collection-expressions/fraud-events.rql"),
        include_str!("../../../examples/collection-expressions/agent-knowledge.rql"),
    ] {
        let runtime = rt();
        for stmt in source.split(';').map(str::trim).filter(|s| !s.is_empty()) {
            exec(&runtime, stmt);
        }
    }
}

#[test]
fn expressions_generated_outputs_enforce_types_nullability_and_overflow() {
    let runtime = rt();
    schema(&runtime);
    exec(
        &runtime,
        "INSERT INTO orders (id, quantity, total) VALUES (1, 2, 999)",
    );
    assert_eq!(value(&runtime, "total"), Value::Integer(10));
    assert!(runtime
        .execute_query("UPDATE orders SET price = 9223372036854775807 WHERE id = 1")
        .is_err());
    assert_eq!(value(&runtime, "price"), Value::Integer(5));
    exec(&runtime, "CREATE TABLE required_output (base INTEGER, derived INTEGER NOT NULL GENERATED ALWAYS AS (base + 1) STORED)");
    assert!(runtime
        .execute_query("INSERT INTO required_output (base) VALUES (NULL)")
        .is_err());
    exec(&runtime, "CREATE TABLE conditionals (base INTEGER, derived INTEGER GENERATED ALWAYS AS (CASE WHEN base BETWEEN 1 AND 3 THEN base + 1 ELSE 0 END) STORED CHECK (derived IN (0, 2, 3, 4)))");
    exec(&runtime, "INSERT INTO conditionals (base) VALUES (2)");
    assert_eq!(
        exec(&runtime, "SELECT derived FROM conditionals")
            .result
            .records[0]
            .get("derived"),
        Some(&Value::Integer(3))
    );
}

#[test]
fn expressions_invalid_single_file_contract_refuses_reopen() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("invalid.rdb");
    {
        let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("open");
        schema(&runtime);
        exec(&runtime, "INSERT INTO orders (id, quantity) VALUES (1, 2)");
        let source = String::from_utf8(runtime.db().store().aux_metadata()).expect("contract JSON");
        assert!(source.contains("price * quantity"));
        runtime.db().store().set_aux_metadata(
            source
                .replace("price * quantity", "missing * quantity")
                .into_bytes(),
        );
        runtime.db().flush().expect("flush");
    }
    let err = RedDBRuntime::with_options(RedDBOptions::persistent(&path))
        .err()
        .expect("invalid persisted contract must refuse reopen");
    assert!(err.to_string().contains("column"), "{err}");
}

#[test]
fn expressions_invalid_operational_contract_cannot_fall_back_to_old_schema() {
    use reddb::StorageDeployPreset;
    use reddb_rql::schema_expression::SchemaExpression;
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("operational.rdb");
    let options = || {
        RedDBOptions::persistent(&path)
            .with_storage_profile(StorageDeployPreset::PrimaryReplicaProductionHa.selection())
            .expect("operational profile")
    };
    let mut metadata = {
        let runtime = RedDBRuntime::with_options(options()).expect("open");
        schema(&runtime);
        exec(&runtime, "INSERT INTO orders (id, quantity) VALUES (1, 2)");
        runtime.checkpoint().expect("checkpoint");
        runtime.db().physical_metadata().expect("metadata")
    };
    let contract = metadata
        .collection_contracts
        .iter_mut()
        .find(|c| c.name == "orders")
        .expect("orders contract");
    contract.declared_columns[4].generated =
        Some(SchemaExpression::parse("missing * quantity".into()).expect("fault"));
    let fixture = dir.path().join("invalid-contract.json");
    metadata
        .save_to_path(&fixture)
        .expect("save invalid fixture");
    {
        let store = reddb::storage::UnifiedStore::open(&path).expect("fixture editor");
        store
            .try_set_storage_metadata(
                "physical",
                &reddb::serde_json::Value::String(std::fs::read_to_string(&fixture).expect("read")),
            )
            .expect("set metadata");
        store.persist().expect("checkpoint");
    }
    let err = RedDBRuntime::with_options(options())
        .err()
        .expect("must not heal invalid constraints");
    assert!(err.to_string().contains("column"), "{err}");
}

#[test]
fn expressions_savepoint_restores_repeated_versions_and_index_candidates() {
    let runtime = rt();
    schema(&runtime);
    exec(&runtime, "INSERT INTO orders (id, quantity) VALUES (1, 2)");
    exec(
        &runtime,
        "CREATE INDEX rollback_total ON orders (total) USING HASH",
    );
    exec(&runtime, "BEGIN");
    exec(&runtime, "UPDATE orders SET quantity = 3 WHERE id = 1");
    exec(&runtime, "SAVEPOINT inner_write");
    exec(&runtime, "UPDATE orders SET quantity = 4 WHERE id = 1");
    exec(&runtime, "UPDATE orders SET price = 6 WHERE id = 1");
    exec(&runtime, "ROLLBACK TO SAVEPOINT inner_write");
    assert_eq!(value(&runtime, "total"), Value::Integer(15));
    assert_eq!(count(&runtime, "SELECT * FROM orders WHERE total = 15"), 1);
    assert_eq!(count(&runtime, "SELECT * FROM orders WHERE total = 24"), 0);
    exec(&runtime, "ROLLBACK");
    assert_eq!(value(&runtime, "total"), Value::Integer(10));
}

#[test]
fn expressions_show_create_roundtrips_the_enforced_contract() {
    let runtime = rt();
    schema(&runtime);
    let shown = exec(&runtime, "SHOW CREATE TABLE orders");
    let Value::Text(ddl) = shown.result.records[0].get("ddl").expect("DDL") else {
        panic!("DDL must be text")
    };
    assert!(ddl.contains("GENERATED ALWAYS AS (price * quantity) STORED"));
    assert!(ddl.contains("CHECK (quantity > 0)"));
    let imported = rt();
    for stmt in ddl.split(';').map(str::trim).filter(|s| !s.is_empty()) {
        exec(&imported, stmt);
    }
    exec(&imported, "INSERT INTO orders (id, quantity) VALUES (1, 2)");
    assert_eq!(value(&imported, "total"), Value::Integer(10));
    assert!(imported
        .execute_query("INSERT INTO orders (id, quantity) VALUES (2, -1)")
        .is_err());
}
