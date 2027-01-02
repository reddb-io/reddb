use crate::runtime::memory_buffers::BinaryQueryResponse;
use crate::runtime::query_request::{PreparedRegistry, QueryRequest, QueryRequestExecutor};
use crate::runtime::resource_limits::ResourceLimits;
use crate::runtime::{ConnectionPoolConfig, RedDBRuntime, RuntimeQueryResult};
use crate::storage::memory_pools::MemoryPool;
use crate::RedDBOptions;

#[test]
fn direct_scan_refuses_response_growth_beyond_shared_budget_and_retries() {
    let runtime =
        RedDBRuntime::with_options(RedDBOptions::in_memory().with_memory_budget(1024 * 1024))
            .unwrap();
    runtime.exec("CREATE TABLE direct_response_budget (payload TEXT)");
    runtime.exec_params(
        "INSERT INTO direct_response_budget (payload) VALUES ($1)",
        &[reddb_types::Value::text("x".repeat(64 * 1024))],
    );
    let sql = "SELECT payload FROM direct_response_budget LIMIT 1";
    let response =
        crate::wire::query_direct::try_handle_query_binary_direct(&runtime, sql).expect("");
    assert_eq!(response[4], reddb_wire::legacy::MSG_RESULT);
    drop(response);
    runtime.refresh_memory_accounting();
    let available =
        runtime.memory_budget().resolved_bytes - runtime.memory_accounting().total_used_bytes();
    let held = runtime
        .try_reserve_query_buffer(available as usize - 16 * 1024)
        .unwrap();
    let response =
        crate::wire::query_direct::try_handle_query_binary_direct(&runtime, sql).expect("");
    assert_eq!(response[4], reddb_wire::legacy::MSG_ERROR);
    assert!(String::from_utf8_lossy(&response[5..])
        .to_lowercase()
        .contains("memory"));
    drop(response);
    drop(held);
    assert_eq!(
        runtime
            .memory_accounting()
            .used_bytes(MemoryPool::QueryBuffers),
        0
    );
    let response =
        crate::wire::query_direct::try_handle_query_binary_direct(&runtime, sql).unwrap();
    assert_eq!(response[4], reddb_wire::legacy::MSG_RESULT);
    assert!(
        runtime
            .memory_accounting()
            .used_bytes(MemoryPool::QueryBuffers)
            >= response.len() as u64
    );
    drop(response);
    assert_eq!(
        runtime
            .memory_accounting()
            .used_bytes(MemoryPool::QueryBuffers),
        0
    );
}

#[test]
fn binary_committed_commands_do_not_receive_late_read_result_refusals() {
    let runtime = RedDBRuntime::with_pool_and_limits(
        RedDBOptions::in_memory().with_memory_budget(1024 * 1024),
        ConnectionPoolConfig::default(),
        ResourceLimits {
            max_result_bytes: Some(1),
            ..Default::default()
        },
    )
    .unwrap();
    for sql in [
        "CREATE TABLE binary_command_budget (id INT)",
        "INSERT INTO binary_command_budget (id) VALUES (1)",
    ] {
        let response = crate::wire::listener::handle_query_binary(&runtime, sql.as_bytes());
        assert_eq!(response[4], reddb_wire::legacy::MSG_RESULT);
    }
    assert!(runtime
        .db()
        .store()
        .get_collection("binary_command_budget")
        .is_some());
    let committed = RuntimeQueryResult::ok_message("INSERT".into(), "ok", "insert");
    runtime.refresh_memory_accounting();
    let available =
        runtime.memory_budget().resolved_bytes - runtime.memory_accounting().total_used_bytes();
    let held = runtime
        .try_reserve_query_buffer(available as usize)
        .unwrap();
    let response = runtime.serialize_binary_result(&committed).expect("");
    assert!(matches!(response, BinaryQueryResponse::Existing(_)));
    assert_eq!(response[4], reddb_wire::legacy::MSG_RESULT);
    drop(response);
    drop(held);
    assert_eq!(
        runtime
            .memory_accounting()
            .used_bytes(MemoryPool::QueryBuffers),
        0
    );
}

#[test]
fn binary_response_refuses_when_rows_fit_but_serialization_does_not() {
    let runtime =
        RedDBRuntime::with_options(RedDBOptions::in_memory().with_memory_budget(1024 * 1024))
            .expect("");
    runtime.exec("CREATE TABLE binary_response_budget (payload TEXT)");
    runtime.exec_params(
        "INSERT INTO binary_response_budget (payload) VALUES ($1)",
        &[reddb_types::Value::text("x".repeat(64 * 1024))],
    );
    let sql = "SELECT payload FROM binary_response_budget OFFSET 0";
    assert!(crate::wire::query_direct::try_handle_query_binary_direct(&runtime, sql).is_none());
    let mut statements = crate::wire::listener::PreparedStatements::default();
    let prepare = reddb_wire::redwire::encode_prepare_payload(7, sql).unwrap();
    assert_eq!(
        crate::wire::listener::handle_prepare(&runtime, &prepare, &mut statements)[4],
        reddb_wire::legacy::MSG_PREPARED_OK
    );
    let execute = reddb_wire::redwire::encode_execute_prepared_payload(7, &[]).unwrap();
    let baseline = crate::wire::listener::handle_execute_prepared(&runtime, &execute, &statements);
    assert_eq!(baseline[4], reddb_wire::legacy::MSG_RESULT);
    drop(baseline);
    let prepared = PreparedRegistry::new();
    let result = QueryRequestExecutor::new(&runtime, &prepared)
        .execute(QueryRequest::sql(sql, Vec::new()))
        .unwrap();
    assert_eq!(result.result.records.len(), 1);
    assert!(result.result.pre_serialized_json.is_none());
    let result_charge = runtime
        .memory_accounting()
        .used_bytes(MemoryPool::QueryBuffers);
    assert!(result_charge >= 64 * 1024);
    drop(result);
    runtime.refresh_memory_accounting();
    let available =
        runtime.memory_budget().resolved_bytes - runtime.memory_accounting().total_used_bytes();
    let held = runtime
        .try_reserve_query_buffer((available - result_charge - 16 * 1024) as usize)
        .expect("");
    let response = crate::wire::listener::handle_query_binary(&runtime, sql.as_bytes());
    assert_eq!(response[4], reddb_wire::legacy::MSG_ERROR);
    assert!(String::from_utf8_lossy(&response[5..])
        .to_lowercase()
        .contains("memory"));
    drop(response);
    let prepared_response =
        crate::wire::listener::handle_execute_prepared(&runtime, &execute, &statements);
    assert_eq!(prepared_response[4], reddb_wire::legacy::MSG_ERROR);
    assert!(String::from_utf8_lossy(&prepared_response[5..])
        .to_lowercase()
        .contains("memory"));
    drop(prepared_response);
    drop(held);
    assert_eq!(
        runtime
            .memory_accounting()
            .used_bytes(MemoryPool::QueryBuffers),
        0
    );
    let response = crate::wire::listener::handle_query_binary(&runtime, sql.as_bytes());
    assert_eq!(response[4], reddb_wire::legacy::MSG_RESULT);
    drop(response);
    let prepared_response =
        crate::wire::listener::handle_execute_prepared(&runtime, &execute, &statements);
    assert_eq!(prepared_response[4], reddb_wire::legacy::MSG_RESULT);
}
