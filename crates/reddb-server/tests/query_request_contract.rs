use reddb_server::runtime::query_request::{
    ParamValue, PreparedRegistry, QueryRequest, QueryRequestExecutor,
};
use reddb_server::{json, replication::CommitPolicy, RedDBRuntime};
use reddb_types::Value;
use std::time::Duration;

#[test]
fn request_decodes_every_adr_0015_parameter_variant() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    let prepared = PreparedRegistry::new();
    let executor = QueryRequestExecutor::new(&runtime, &prepared);
    let uuid = [
        0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee,
        0xff,
    ];
    let cases = vec![
        (ParamValue::Null, Value::Null),
        (ParamValue::Bool(true), Value::Boolean(true)),
        (ParamValue::Int64(-42), Value::Integer(-42)),
        // The wire taxonomy's unsigned type, over the full u64 range: it
        // must stay unsigned and must not narrow through i64.
        (
            ParamValue::UInt64(u64::MAX),
            Value::UnsignedInteger(u64::MAX),
        ),
        (ParamValue::Float64(1.5), Value::Float(1.5)),
        (ParamValue::Text("hello".to_string()), Value::text("hello")),
        (
            ParamValue::Bytes(vec![0xde, 0xad, 0xbe, 0xef]),
            Value::Blob(vec![0xde, 0xad, 0xbe, 0xef]),
        ),
        (
            ParamValue::Vector(vec![1.0, 2.0, -0.5]),
            Value::Vector(vec![1.0, 2.0, -0.5]),
        ),
        (
            ParamValue::Json(br#"{"nested":[true,null]}"#.to_vec()),
            Value::Json(br#"{"nested":[true,null]}"#.to_vec()),
        ),
        (
            ParamValue::Timestamp(1_700_000_000),
            Value::Timestamp(1_700_000_000),
        ),
        (ParamValue::Uuid(uuid), Value::Uuid(uuid)),
    ];

    for (param, expected) in cases {
        let result = executor
            .execute(QueryRequest::sql("SELECT $1 AS value", vec![param]))
            .expect("parameterized request");
        assert_eq!(result.result.records[0].get("value"), Some(&expected));
    }
}

#[test]
fn json_param_decode_preserves_typed_envelopes() {
    let cases = [
        ("null", ParamValue::Null),
        ("true", ParamValue::Bool(true)),
        ("-42", ParamValue::Int64(-42)),
        ("1.5", ParamValue::Float64(1.5)),
        ("2.0", ParamValue::Float64(2.0)),
        (r#""hello""#, ParamValue::Text("hello".to_string())),
        (
            r#"{"$bytes":"AAECAw=="}"#,
            ParamValue::Bytes(vec![0, 1, 2, 3]),
        ),
        (
            r#"{"$ts":"9223372036854775807"}"#,
            ParamValue::Timestamp(i64::MAX),
        ),
        (
            r#"{"$uuid":"00112233-4455-6677-8899-aabbccddeeff"}"#,
            ParamValue::Uuid([
                0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd,
                0xee, 0xff,
            ]),
        ),
        (
            r#"{"$int":"9007199254740993"}"#,
            ParamValue::Int64(9_007_199_254_740_993),
        ),
        (
            r#"{"$uint":"9223372036854775808"}"#,
            ParamValue::UInt64(i64::MAX as u64 + 1),
        ),
        (
            r#"{"$decimal":"3.14159265358979323846"}"#,
            ParamValue::DecimalText("3.14159265358979323846".to_string()),
        ),
        ("[1,2.5]", ParamValue::Vector(vec![1.0, 2.5])),
        (
            r#"{"nested":[true,null]}"#,
            ParamValue::Json(br#"{"nested":[true,null]}"#.to_vec()),
        ),
    ];

    for (encoded, expected) in cases {
        let value = json::from_str(encoded).expect("JSON fixture");
        assert_eq!(
            ParamValue::decode_json(&value).expect("decode param"),
            expected
        );
    }

    let superseded = json::from_str(r#"{"$number":"1"}"#).expect("JSON fixture");
    assert!(ParamValue::decode_json(&superseded)
        .expect_err("superseded envelope must be rejected")
        .contains("superseded"));
}

/// `5 / 2.0` gave 2, because `2.0` arrived as a whole number (B-608).
#[test]
fn a_json_float_stays_a_float_and_still_fits_a_whole_number_column() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    let run = |sql: &str, params: &str| {
        let params = json::from_str::<json::Value>(params).expect("JSON fixture");
        let params: Vec<Value> = params
            .as_array()
            .expect("array")
            .iter()
            .map(|param| Value::from(ParamValue::decode_json(param).expect("decode param")))
            .collect();
        runtime
            .execute_query_with_params(sql, &params)
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
            .result
            .records
            .iter()
            .map(|record| record.get("x").cloned())
            .collect::<Vec<_>>()
    };
    run("CREATE TABLE t (id INT PRIMARY KEY, n INT)", "[]");
    run("INSERT INTO t (id, n) VALUES ($1, $2)", "[1.0, 5.0]");
    run("INSERT INTO t (id, n) VALUES ($1, $2)", "[2, 7]");
    assert_eq!(
        run("SELECT n AS x FROM t WHERE id = $1", "[1.0]"),
        [Some(Value::Integer(5))]
    );
    assert_eq!(
        run("SELECT n / $1 AS x FROM t WHERE id = $2", "[2.0, 1]"),
        [Some(Value::Float(2.5))]
    );
    assert_eq!(
        run(
            "SELECT n AS x FROM t ORDER BY id LIMIT $1 OFFSET $2",
            "[1.0, 1.0]"
        ),
        [Some(Value::Integer(7))]
    );
}

#[test]
fn prepared_id_is_scoped_to_its_connection_registry() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    let first_connection = PreparedRegistry::new();
    let second_connection = PreparedRegistry::new();
    let prepared = first_connection
        .prepare(&runtime, "SELECT $1 AS value")
        .expect("prepare query");
    assert_eq!(prepared.parameter_count, 1);

    let result = QueryRequestExecutor::new(&runtime, &first_connection)
        .execute(QueryRequest::prepared(
            prepared.id,
            vec![ParamValue::Int64(42)],
        ))
        .expect("execute on owning connection");
    assert_eq!(result.query, "SELECT $1 AS value");
    assert_eq!(
        result.result.records[0].get("value"),
        Some(&Value::Integer(42))
    );

    let error = QueryRequestExecutor::new(&runtime, &second_connection)
        .execute(QueryRequest::prepared(
            prepared.id,
            vec![ParamValue::Int64(42)],
        ))
        .expect_err("a second connection must not resolve the prepared id");
    assert!(error.to_string().contains("not found or expired"));
}

#[test]
fn prepared_execution_survives_a_definition_change() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    let registry = PreparedRegistry::new();
    let prepared = registry
        .prepare(&runtime, "SELECT $1 AS value")
        .expect("prepare query");

    runtime
        .execute_query("CREATE TABLE request_epoch_guard (id INTEGER)")
        .expect("execute DDL");

    let result = QueryRequestExecutor::new(&runtime, &registry)
        .execute(QueryRequest::prepared(
            prepared.id,
            vec![ParamValue::Int64(42)],
        ))
        .expect("the statement is planned again");
    assert_eq!(
        result.result.records[0].get("value"),
        Some(&Value::Integer(42))
    );
}

#[test]
fn prepared_registry_kill_switch_rejects_prepare_and_execute() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    let registry = PreparedRegistry::new();
    let prepared = registry
        .prepare(&runtime, "SELECT $1 AS value")
        .expect("prepare before kill switch");

    registry.disable();

    let prepare_error = registry
        .prepare(&runtime, "SELECT 1")
        .expect_err("kill switch must reject prepare");
    assert!(prepare_error
        .to_string()
        .contains("prepared statements disabled"));

    let execute_error = QueryRequestExecutor::new(&runtime, &registry)
        .execute(QueryRequest::prepared(
            prepared.id,
            vec![ParamValue::Int64(42)],
        ))
        .expect_err("kill switch must reject execute");
    assert!(execute_error
        .to_string()
        .contains("prepared statements disabled"));
}

#[test]
fn prepared_registry_evicts_the_oldest_entry_at_capacity() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    let registry = PreparedRegistry::with_capacity(1).expect("bounded registry");
    let oldest = registry
        .prepare(&runtime, "SELECT 1 AS value")
        .expect("prepare oldest");
    let newest = registry
        .prepare(&runtime, "SELECT 2 AS value")
        .expect("prepare newest");
    let executor = QueryRequestExecutor::new(&runtime, &registry);

    let error = executor
        .execute(QueryRequest::prepared(oldest.id, Vec::new()))
        .expect_err("oldest entry must be evicted");
    assert!(error.to_string().contains("not found or expired"));

    let result = executor
        .execute(QueryRequest::prepared(newest.id, Vec::new()))
        .expect("newest entry remains available");
    assert_eq!(
        result.result.records[0].get("value"),
        Some(&Value::Integer(2))
    );
}

#[test]
fn request_commit_policy_uses_global_default_and_honors_override() {
    // Other tests in this binary also open runtimes and read the global policy.
    const CHILD: &str = "REDDB_COMMIT_POLICY_TEST_CHILD";
    let measure = std::env::var_os("REDDB_TEST_WALL_BUDGETS").is_some();
    if std::env::var_os(CHILD).is_none() {
        let thread = std::thread::current();
        let name = thread.name().expect("named test thread");
        let mut child =
            std::process::Command::new(std::env::current_exe().expect("test executable"));
        child
            .args(["--exact", name])
            .env(CHILD, "1")
            .env("RED_PRIMARY_COMMIT_POLICY", "ack_n=1")
            .env_remove("RED_REPLICATION_ACK_TIMEOUT_MS");
        // Measure with the actual server default. Under contention, keep a
        // deadlock watchdog while still requiring a real, durable ACK.
        if !measure {
            child.env("RED_REPLICATION_ACK_TIMEOUT_MS", "300000");
        }
        let output = child.output().expect("run isolated commit policy test");
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "{name}: {stdout}{}",
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    assert_eq!(
        std::env::var("RED_PRIMARY_COMMIT_POLICY").as_deref(),
        Ok("ack_n=1")
    );
    let runtime = RedDBRuntime::with_options(
        reddb_server::RedDBOptions::in_memory()
            .with_replication(reddb_server::replication::ReplicationConfig::primary()),
    )
    .expect("runtime");
    runtime
        .execute_query("CREATE TABLE request_commit_policy (id INTEGER)")
        .expect("create table");
    let registry = PreparedRegistry::new();
    let executor = QueryRequestExecutor::new(&runtime, &registry);

    let primary = runtime.primary_replication().expect("primary");
    let before = primary.current_logical_lsn();
    let (reached, timed_out, _, _) = runtime.commit_waiter_metrics_snapshot();
    std::thread::scope(|scope| {
        let write = scope.spawn(|| {
            executor.execute(QueryRequest::sql(
                "INSERT INTO request_commit_policy (id) VALUES ($1)",
                vec![ParamValue::Int64(1)],
            ))
        });
        // Observe the INSERT's own publication, even if it preceded the wait.
        // Never acknowledge a previous statement or poll the head on a timer.
        let publication_limit = if measure {
            Duration::from_secs(10)
        } else {
            Duration::from_secs(300)
        };
        assert!(
            primary.wait_for_logical_lsn_after(before, publication_limit),
            "write did not publish"
        );
        let lsn = primary.current_logical_lsn();
        assert!(lsn > before);
        runtime
            .ack_primary_replica_lsn_and_prune("replica-a", lsn, lsn, 0, 0)
            .expect("durable ACK");
        write
            .join()
            .expect("writer")
            .expect("omitted policy waits for the server default");
        assert_eq!(
            runtime.commit_waiter_snapshot(),
            [("replica-a".to_string(), lsn)]
        );
    });
    let (after, timeouts, _, _) = runtime.commit_waiter_metrics_snapshot();
    assert_eq!((after, timeouts), (reached + 1, timed_out));

    let error = executor
        .execute(
            QueryRequest::sql(
                "INSERT INTO request_commit_policy (id) VALUES ($1)",
                vec![ParamValue::Int64(2)],
            )
            .with_commit_policy(CommitPolicy::Local),
        )
        .expect_err("a weaker per-request override must be rejected");
    assert!(error.to_string().contains("weaker than resolved floor"));

    let rows = runtime
        .execute_query("SELECT id FROM request_commit_policy WHERE id = 2")
        .expect("read committed rows");
    assert!(rows.result.records.is_empty());
}
