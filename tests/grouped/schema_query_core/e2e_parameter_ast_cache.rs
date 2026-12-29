use crate::runtime_ext::RuntimeTestExt;
use reddb::auth::Role;
use reddb::runtime::mvcc::{clear_current_auth_identity, set_current_auth_identity};
use reddb::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

#[test]
fn parameter_cache_rebinds_types_and_preserves_arity_errors() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    let query = "SELECT $1 AS bound_value";
    for value in [
        Value::Integer(i64::MAX),
        Value::text("a'\"b"),
        Value::Null,
        Value::Boolean(false),
        Value::Vector(vec![0.8, 0.6]),
        Value::Blob(vec![0, 1, 255]),
    ] {
        let result = rt
            .execute_query_with_params(query, std::slice::from_ref(&value))
            .expect("rebound value");
        assert_eq!(result.result.records[0].get("bound_value"), Some(&value));
    }
    for params in [vec![], vec![Value::Integer(1), Value::Integer(2)]] {
        assert!(rt.execute_query_with_params(query, &params).is_err());
    }
    let result = rt
        .execute_query_with_params(query, &[Value::Integer(9)])
        .expect("valid after invalid");
    assert_eq!(
        result.result.records[0].get("bound_value"),
        Some(&Value::Integer(9))
    );
    let result = rt
        .execute_query_with_params("SELECT 7 AS bound_value", &[])
        .expect("exact SQL text");
    assert_eq!(
        result.result.records[0].get("bound_value"),
        Some(&Value::Integer(7))
    );
}

#[test]
fn parameter_cache_preserves_transactions_and_recreated_schema() {
    let directory = tempfile::tempdir().expect("fixture");
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(
        directory.path().join("params.rdb"),
    ))
    .expect("runtime");
    rt.exec("CREATE TABLE items (id INT PRIMARY KEY, payload TEXT)");
    let insert = "INSERT INTO items (id,payload) VALUES ($1,$2)";
    rt.exec("BEGIN");
    rt.execute_query_with_params(insert, &[Value::Integer(1), Value::text("keep")])
        .expect("first");
    rt.exec("SAVEPOINT before_second");
    rt.execute_query_with_params(insert, &[Value::Integer(2), Value::text("discard")])
        .expect("second");
    rt.exec("ROLLBACK TO SAVEPOINT before_second");
    rt.execute_query_with_params(insert, &[Value::Integer(2), Value::text("replacement")])
        .expect("reuse");
    rt.exec("COMMIT");
    let query = "SELECT payload FROM items WHERE id=$1";
    let result = rt
        .execute_query_with_params(query, &[Value::Integer(2)])
        .expect("read");
    assert_eq!(
        result.result.records[0].get("payload"),
        Some(&Value::text("replacement"))
    );
    rt.exec("DROP TABLE items");
    rt.exec("CREATE TABLE items (id INT PRIMARY KEY, payload INT)");
    rt.execute_query_with_params(insert, &[Value::Integer(2), Value::Integer(99)])
        .expect("new column type");
    let result = rt
        .execute_query_with_params(query, &[Value::Integer(2)])
        .expect("new read");
    assert_eq!(
        result.result.records[0].get("payload"),
        Some(&Value::Integer(99))
    );
}

#[test]
fn parameter_cache_rechecks_identity_and_policy_changes() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    for query in [
        "CREATE TABLE guarded (id INT, owner TEXT)",
        "INSERT INTO guarded (id,owner) VALUES (1,'alice'),(2,'bob')",
        "CREATE POLICY own_rows ON guarded USING (owner=CURRENT_USER())",
        "ALTER TABLE guarded ENABLE ROW LEVEL SECURITY",
    ] {
        rt.exec(query);
    }
    let query = "SELECT id FROM guarded WHERE id >= $1";
    for (user, id) in [("alice", 1), ("bob", 2), ("alice", 1)] {
        set_current_auth_identity(user.into(), Role::Read);
        let result = rt.execute_query_with_params(query, &[Value::Integer(0)]);
        clear_current_auth_identity();
        let result = result.expect("scoped query");
        assert_eq!(result.result.records.len(), 1);
        assert_eq!(
            result.result.records[0].get("id"),
            Some(&Value::Integer(id))
        );
    }
    rt.exec("DROP POLICY own_rows ON guarded");
    set_current_auth_identity("alice".into(), Role::Read);
    let result = rt.execute_query_with_params(query, &[Value::Integer(0)]);
    clear_current_auth_identity();
    assert!(result.expect("default denial").result.records.is_empty());
}

#[test]
fn parameter_cache_resolves_current_configuration() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    rt.exec("CREATE TABLE probes (id INT)");
    rt.exec("INSERT INTO probes (id) VALUES (1)");
    let query = "SELECT $config.mode AS cfg_mode FROM probes WHERE id=$1";
    for mode in ["first", "second", "first"] {
        rt.exec(&format!("SET CONFIG mode = '{mode}'"));
        let result = rt
            .execute_query_with_params(query, &[Value::Integer(1)])
            .expect("live config");
        assert_eq!(
            result.result.records[0].get("cfg_mode"),
            Some(&Value::text(mode))
        );
    }
}
