use crate::runtime_ext::RuntimeTestExt;
use crate::runtime_ext::{exec_ok as exec, rt as open_runtime};
use reddb::runtime::mvcc::{
    clear_current_connection_id, clear_current_tenant, set_current_connection_id,
    set_current_tenant,
};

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
    let len = rt.exec("QUEUE LEN jobs");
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
    let len = rt.exec("QUEUE LEN jobs");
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
    let len = rt.exec("QUEUE LEN jobs");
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
