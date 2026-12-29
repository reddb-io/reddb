use crate::runtime_ext::RuntimeTestExt;
use reddb::RedDBRuntime;
use reddb_types::Value;

#[test]
fn insert_uniqueness_preserves_keys_nulls_and_update_exclusion() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    runtime.exec(
        "CREATE TABLE accounts (org INT PRIMARY KEY, name TEXT, email TEXT UNIQUE, payload TEXT)",
    );
    for sql in [
        "INSERT INTO accounts (org,name,email,payload) VALUES (1,'alice','a@fixture','old')",
        "INSERT INTO accounts (org,name,email,payload) VALUES (2,'alice',NULL,'other org')",
        "INSERT INTO accounts (org,name,email,payload) VALUES (3,'bob',NULL,'other name')",
    ] {
        runtime.exec(sql);
    }
    for sql in [
        "INSERT INTO accounts (org,name,email) VALUES (1,'alice','distinct@fixture')",
        "INSERT INTO accounts (org,name,email) VALUES (4,'carol','a@fixture')",
        "INSERT INTO accounts (org,name,email) VALUES (NULL,'dave','d@fixture')",
    ] {
        assert!(runtime.execute_query(sql).is_err(), "must reject {sql}");
    }
    runtime
        .exec("UPDATE accounts SET name='alice',email='a@fixture',payload='new' WHERE org=1 AND name='alice'");
    assert!(runtime
        .execute_query("UPDATE accounts SET email='a@fixture' WHERE name='bob'")
        .is_err());
    let rows = runtime.exec("SELECT payload FROM accounts WHERE org=1 AND name='alice'");
    assert_eq!(rows.result.records.len(), 1);
    assert_eq!(
        rows.result.records[0].get("payload"),
        Some(&Value::text("new"))
    );
    assert_eq!(
        runtime.exec("SELECT * FROM accounts").result.records.len(),
        3
    );
}

#[test]
fn insert_uniqueness_compares_complete_text_and_integer_keys() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    runtime.exec("CREATE TABLE names (id TEXT PRIMARY KEY, serial_number INT UNIQUE)");
    let prefix = "á\\\"\n".repeat(512);
    let first = Value::text(format!("{prefix}a"));
    let second = Value::text(format!("{prefix}b"));
    let sql = "INSERT INTO names (id,serial_number) VALUES ($1,$2)";
    runtime
        .execute_query_with_params(sql, &[first.clone(), Value::Integer(i64::MIN)])
        .expect("first");
    runtime
        .execute_query_with_params(sql, &[second.clone(), Value::Integer(i64::MAX)])
        .expect("different suffix and integer");
    assert!(runtime
        .execute_query_with_params(sql, &[first, Value::Integer(0)])
        .is_err());
    assert!(runtime
        .execute_query_with_params(sql, &[Value::text("third"), Value::Integer(i64::MAX)])
        .is_err());
    let rows = runtime.exec("SELECT * FROM names");
    assert_eq!(rows.result.records.len(), 2);
}
