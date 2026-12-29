use reddb::runtime::mvcc::{
    clear_current_connection_id, clear_current_tenant, set_current_connection_id,
    set_current_tenant,
};
use reddb::{RedDBOptions, RedDBRuntime};

fn open_runtime() -> RedDBRuntime {
    RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime should open in-memory")
}

fn exec(rt: &RedDBRuntime, sql: &str) {
    rt.execute_query(sql)
        .unwrap_or_else(|err| panic!("{sql}: {err:?}"));
}

#[test]
fn policy_on_messages_of_queue_gates_consumers() {
    let rt = open_runtime();
    exec(&rt, "CREATE QUEUE jobs");

    exec(
        &rt,
        "CREATE POLICY tenant_only ON MESSAGES OF jobs \
         USING (payload.tenant = CURRENT_TENANT())",
    );
    exec(&rt, "ALTER TABLE jobs ENABLE ROW LEVEL SECURITY");

    exec(&rt, "QUEUE PUSH jobs {tenant: 'acme', task: 'ship'}");
    exec(&rt, "QUEUE PUSH jobs {tenant: 'globex', task: 'audit'}");

    set_current_connection_id(701);

    set_current_tenant("acme".to_string());
    let len = rt.execute_query("QUEUE LEN jobs").expect("QUEUE LEN acme");
    let len_value = len
        .result
        .records
        .first()
        .and_then(|r| r.get("len"))
        .cloned();
    assert_eq!(
        len_value,
        Some(reddb_types::Value::UnsignedInteger(1)),
        "acme should see 1 message (its own)"
    );

    set_current_tenant("globex".to_string());
    let len = rt
        .execute_query("QUEUE LEN jobs")
        .expect("QUEUE LEN globex");
    let len_value = len
        .result
        .records
        .first()
        .and_then(|r| r.get("len"))
        .cloned();
    assert_eq!(
        len_value,
        Some(reddb_types::Value::UnsignedInteger(1)),
        "globex should see 1 message (its own)"
    );

    clear_current_tenant();
    let len = rt
        .execute_query("QUEUE LEN jobs")
        .expect("QUEUE LEN unbound");
    let len_value = len
        .result
        .records
        .first()
        .and_then(|r| r.get("len"))
        .cloned();
    assert_eq!(
        len_value,
        Some(reddb_types::Value::UnsignedInteger(0)),
        "unbound tenant should see zero messages"
    );

    clear_current_connection_id();
}
