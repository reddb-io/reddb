use crate::runtime_ext::RuntimeTestExt;
fn set_unique_columns(runtime: &RedDBRuntime, name: &str, columns: &[&str]) {
    let db = runtime.db();
    let mut contract = db.collection_contract(name).expect("contract");
    let table = contract.table_def.as_mut().expect("table definition");
    table
        .constraints
        .retain(|constraint| constraint.name != "extra_unique");
    if !columns.is_empty() {
        table.constraints.push(
            reddb_types::Constraint::new("extra_unique", reddb_types::ConstraintType::Unique)
                .on_columns(columns.iter().map(|column| column.to_string()).collect()),
        );
    }
    db.save_collection_contract(contract)
        .expect("save catalog constraint");
}

use reddb::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use reddb::{RedDBOptions, RedDBRuntime};

#[test]
fn unique_lookup_tracks_multiple_constraints_nulls_and_schema_changes() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    runtime
        .exec("CREATE TABLE accounts (id INT PRIMARY KEY, email TEXT UNIQUE, org INT, code TEXT)");
    set_unique_columns(&runtime, "accounts", &["org", "code"]);
    runtime.exec("INSERT INTO accounts (id,email,org,code) VALUES (1,'one',1,'a'),(2,'two',2,'a'),(3,NULL,1,NULL),(4,NULL,1,NULL)");
    for sql in [
        "INSERT INTO accounts (id,email,org,code) VALUES (5,'one',3,'a')",
        "INSERT INTO accounts (id,email,org,code) VALUES (5,'five',1,'a')",
        "INSERT INTO accounts (id,email,org,code) VALUES (1,'five',3,'a')",
        "INSERT INTO accounts (id,email,org,code) VALUES (5,'five',3,'a'),(6,'six',3,'a')",
    ] {
        assert!(runtime.execute_query(sql).is_err(), "reject {sql}");
    }
    runtime.exec("UPDATE accounts SET email='changed',org=3,code='b' WHERE id=1");
    runtime.exec("INSERT INTO accounts (id,email,org,code) VALUES (5,'one',1,'a')");
    assert_eq!(runtime.exec("INSERT INTO accounts (id,email,org,code) VALUES (6,'six',1,'a') ON CONFLICT (org,code) DO NOTHING").affected_rows, 0);
    runtime.exec("CREATE TABLE schema_keys (id INT PRIMARY KEY, code TEXT)");
    runtime.exec("INSERT INTO schema_keys (id,code) VALUES (1,'one')");
    set_unique_columns(&runtime, "schema_keys", &["code"]);
    assert!(runtime
        .execute_query("INSERT INTO schema_keys (id,code) VALUES (2,'one')")
        .is_err());
    set_unique_columns(&runtime, "schema_keys", &[]);
    runtime.exec("INSERT INTO schema_keys (id,code) VALUES (2,'one')");
}

#[test]
fn unique_composite_keys_preserve_savepoints_and_reopen() {
    set_current_connection_id(227901);
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("keys.rdb");
    {
        let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("runtime");
        runtime.exec(
            "CREATE TABLE accounts (id INT PRIMARY KEY, email TEXT UNIQUE, org INT, code TEXT)",
        );
        set_unique_columns(&runtime, "accounts", &["org", "code"]);
        runtime.exec("INSERT INTO accounts (id,email,org,code) VALUES (1,'one',1,'a')");
        runtime.exec("BEGIN");
        runtime.exec("SAVEPOINT child");
        runtime.exec("UPDATE accounts SET email='two',org=2 WHERE id=1");
        runtime.exec("INSERT INTO accounts (id,email,org,code) VALUES (2,'one',1,'a')");
        runtime.exec("ROLLBACK TO SAVEPOINT child");
        assert!(runtime
            .execute_query("INSERT INTO accounts (id,email,org,code) VALUES (2,'two',1,'a')")
            .is_err());
        runtime.exec("INSERT INTO accounts (id,email,org,code) VALUES (2,'two',2,'a')");
        runtime.exec("COMMIT");
    }
    let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("reopen");
    assert!(runtime
        .execute_query("INSERT INTO accounts (id,email,org,code) VALUES (3,'three',1,'a')")
        .is_err());
    assert!(runtime
        .execute_query("INSERT INTO accounts (id,email,org,code) VALUES (3,'two',3,'a')")
        .is_err());
    runtime.exec("DELETE FROM accounts WHERE id=2");
    runtime.exec("INSERT INTO accounts (id,email,org,code) VALUES (3,'two',2,'a')");
    assert_eq!(
        runtime.exec("SELECT * FROM accounts").result.records.len(),
        2
    );
    clear_current_connection_id();
}
