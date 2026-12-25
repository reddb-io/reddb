//! Which ways into the server reach the short ways for one row: an `UPDATE`, an
//! `INSERT` and a read by the key. Counted where the short way ends, not read
//! from the code.

use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use reddb_grpc_proto::red_db_client::RedDbClient;
use reddb_grpc_proto::{query_value::Kind, QueryRequest, QueryValue};
use reddb_grpc_proto::{ExecutePreparedRequest, PrepareQueryRequest};
use reddb_types::Value;
use reddb_wire::legacy::WireValue;
use reddb_wire::query_with_params::{encode_query_with_params, ParamValue};
use reddb_wire::redwire::{
    build_auth_response_anonymous_payload, build_client_hello_frame, build_request_frame,
    encode_execute_prepared_payload, encode_frame, encode_prepare_payload, read_frame_async, Frame,
    MessageKind, REDWIRE_MAGIC,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use super::RedDBRuntime;
use crate::api::RedDBOptions;
use crate::rpc_stdio::EmbeddedRpcSession;

const TIMES: i64 = 3;

/// One client, with the way it sends a statement.
enum Client {
    /// `execute_query` and `execute_query_with_params`: Rust, C and Python.
    Embedded(Arc<RedDBRuntime>),
    Http(crate::server::RedDBServer),
    Grpc(RedDbClient<tonic::transport::Channel>),
    GrpcPrepared(RedDbClient<tonic::transport::Channel>),
    RedWire(TcpStream),
    RedWirePrepared(TcpStream),
    PgSimple(TcpStream),
    PgPrepared(TcpStream),
    Stdio(EmbeddedRpcSession),
    StdioPrepared(EmbeddedRpcSession),
}

impl Client {
    /// Whether it sends statements without `$1`, and with it.
    fn forms(&self) -> [bool; 2] {
        match self {
            // The values in the text become the parameters of these three.
            Self::GrpcPrepared(_) | Self::RedWirePrepared(_) | Self::StdioPrepared(_) => {
                [false, true]
            }
            Self::PgSimple(_) => [true, false],
            _ => [true, true],
        }
    }

    async fn run(&mut self, sql: &str, values: &[i64]) {
        let list = values.iter().map(i64::to_string).collect::<Vec<_>>();
        let list = list.join(",");
        match self {
            Self::Embedded(runtime) => {
                let values: Vec<Value> = values.iter().copied().map(Value::Integer).collect();
                runtime.execute_query_with_params(sql, &values).expect(sql);
            }
            Self::Http(server) => {
                let body = if values.is_empty() {
                    format!(r#"{{"query":"{sql}"}}"#)
                } else {
                    format!(r#"{{"query":"{sql}","params":[{list}]}}"#)
                };
                let answer = server.handle_query(body.into_bytes());
                assert_eq!(answer.status, 200, "{sql}");
            }
            Self::Grpc(client) => {
                let params = values
                    .iter()
                    .map(|value| QueryValue {
                        kind: Some(Kind::IntValue(*value)),
                    })
                    .collect();
                let request = QueryRequest {
                    query: sql.to_string(),
                    entity_types: Vec::new(),
                    capabilities: Vec::new(),
                    params,
                };
                client.query(request).await.expect(sql);
            }
            Self::GrpcPrepared(client) => {
                let query = sql.to_string();
                let prepared = client
                    .prepare_query(PrepareQueryRequest { query })
                    .await
                    .expect(sql)
                    .into_inner();
                let request = ExecutePreparedRequest {
                    prepared_id: prepared.prepared_id,
                    bind_json: values.iter().map(i64::to_string).collect(),
                };
                client.execute_prepared(request).await.expect(sql);
            }
            Self::RedWire(stream) => {
                let (kind, payload) = if values.is_empty() {
                    (MessageKind::Query, sql.as_bytes().to_vec())
                } else {
                    let values: Vec<_> = values.iter().copied().map(ParamValue::Int).collect();
                    let payload = encode_query_with_params(sql, &values).unwrap();
                    (MessageKind::QueryWithParams, payload)
                };
                let answer = redwire(stream, kind, payload).await;
                assert_eq!(answer.kind, MessageKind::Result, "{sql}");
            }
            Self::RedWirePrepared(stream) => {
                let payload = encode_prepare_payload(1, sql).unwrap();
                let answer = redwire(stream, MessageKind::Prepare, payload).await;
                assert_eq!(answer.kind, MessageKind::PreparedOk, "{sql}");
                let values: Vec<_> = values.iter().copied().map(WireValue::I64).collect();
                let payload = encode_execute_prepared_payload(1, &values).unwrap();
                let answer = redwire(stream, MessageKind::ExecutePrepared, payload).await;
                assert_eq!(answer.kind, MessageKind::Result, "{sql}");
            }
            Self::PgSimple(stream) => {
                assert!(values.is_empty());
                pg_send(stream, b'Q', &text(sql)).await;
                pg_ready(stream, sql).await;
            }
            Self::PgPrepared(stream) => {
                let count = i16::try_from(values.len()).unwrap().to_be_bytes();
                let mut parse = [text(""), text(sql), count.to_vec()].concat();
                let mut bind = [text(""), text(""), vec![0, 0], count.to_vec()].concat();
                for value in values {
                    parse.extend(20_u32.to_be_bytes());
                    let value = value.to_string();
                    bind.extend(i32::try_from(value.len()).unwrap().to_be_bytes());
                    bind.extend(value.as_bytes());
                }
                bind.extend([0, 0]);
                pg_send(stream, b'P', &parse).await;
                pg_send(stream, b'B', &bind).await;
                pg_send(stream, b'E', &[text(""), vec![0; 4]].concat()).await;
                pg_send(stream, b'S', &[]).await;
                pg_ready(stream, sql).await;
            }
            Self::Stdio(session) => {
                let values = if values.is_empty() {
                    String::new()
                } else {
                    format!(r#","params":[{list}]"#)
                };
                stdio(session, "query", &format!(r#""sql":"{sql}"{values}"#));
            }
            Self::StdioPrepared(session) => {
                let answer = stdio(session, "prepare", &format!(r#""sql":"{sql}""#));
                let id = answer["result"]["prepared_id"].as_f64().unwrap();
                let run = format!(r#""prepared_id":{id},"binds":[{list}]"#);
                stdio(session, "execute_prepared", &run);
            }
        }
    }
}

fn stdio(session: &mut EmbeddedRpcSession, method: &str, params: &str) -> crate::json::Value {
    let line = format!(r#"{{"jsonrpc":"2.0","id":1,"method":"{method}","params":{{{params}}}}}"#);
    let (answer, _) = session.handle(&line);
    let parsed: crate::json::Value = crate::json::from_str(&answer).unwrap();
    assert!(parsed.get("result").is_some(), "{line}: {answer}");
    parsed
}

async fn redwire(stream: &mut TcpStream, kind: MessageKind, payload: Vec<u8>) -> Frame {
    let frame = build_request_frame(9, kind, payload).unwrap();
    stream.write_all(&encode_frame(&frame)).await.unwrap();
    read_frame_async(stream).await.unwrap()
}

async fn connect_redwire(address: SocketAddr) -> TcpStream {
    let mut stream = TcpStream::connect(address).await.unwrap();
    stream.write_all(&[REDWIRE_MAGIC, 0x01]).await.unwrap();
    let hello = build_client_hello_frame(1, ["anonymous"], 0, None).unwrap();
    stream.write_all(&encode_frame(&hello)).await.unwrap();
    let answer = read_frame_async(&mut stream).await.unwrap();
    assert_eq!(answer.kind, MessageKind::HelloAck);
    let login = build_auth_response_anonymous_payload();
    let answer = redwire(&mut stream, MessageKind::AuthResponse, login).await;
    assert_eq!(answer.kind, MessageKind::AuthOk);
    stream
}

/// A string as PostgreSQL's protocol sends it.
fn text(value: &str) -> Vec<u8> {
    [value.as_bytes(), &[0]].concat()
}

async fn pg_send(stream: &mut TcpStream, tag: u8, body: &[u8]) {
    let length = u32::try_from(body.len() + 4).unwrap().to_be_bytes();
    let message = [&[tag], &length[..], body].concat();
    stream.write_all(&message).await.unwrap();
}

/// Read up to `ReadyForQuery`, without an error in between.
async fn pg_ready(stream: &mut TcpStream, sql: &str) {
    loop {
        let tag = stream.read_u8().await.unwrap();
        let length = stream.read_u32().await.unwrap();
        let mut body = vec![0; length as usize - 4];
        stream.read_exact(&mut body).await.unwrap();
        assert_ne!(tag, b'E', "{sql}: {}", String::from_utf8_lossy(&body));
        if tag == b'Z' {
            return;
        }
    }
}

async fn connect_pg(address: SocketAddr) -> TcpStream {
    let mut stream = TcpStream::connect(address).await.unwrap();
    let body = [
        196_608_u32.to_be_bytes().to_vec(),
        text("user"),
        text("someone"),
        vec![0],
    ]
    .concat();
    let length = u32::try_from(body.len() + 4).unwrap().to_be_bytes();
    let startup = [&length[..], &body].concat();
    stream.write_all(&startup).await.unwrap();
    pg_ready(&mut stream, "login").await;
    stream
}

/// Every client of one server. The servers stop with the test's Tokio runtime.
async fn clients(runtime: &Arc<RedDBRuntime>) -> Vec<(&'static str, Client)> {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let grpc = listener.local_addr().unwrap();
    let options = crate::grpc::GrpcServerOptions {
        bind_addr: grpc.to_string(),
        tls: None,
    };
    let auth = Arc::new(crate::auth::store::AuthStore::new(
        crate::auth::AuthConfig::default(),
    ));
    let server =
        crate::grpc::RedDBGrpcServer::with_options(runtime.as_ref().clone(), options, auth);
    tokio::spawn(async move {
        let _ = server.serve_on(listener).await;
    });
    let grpc = RedDbClient::connect(format!("http://{grpc}"))
        .await
        .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let wire = listener.local_addr().unwrap();
    let served = Arc::clone(runtime);
    tokio::spawn(async move {
        let _ = crate::wire::redwire::start_redwire_listener_on(listener, served).await;
    });

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let pg = listener.local_addr().unwrap();
    let served = Arc::clone(runtime);
    let config = crate::wire::postgres::PgWireConfig {
        bind_addr: pg.to_string(),
        ..Default::default()
    };
    tokio::spawn(async move {
        let _ = crate::wire::postgres::start_pg_wire_listener_on(listener, config, served).await;
    });

    let http = crate::server::RedDBServer::new(runtime.as_ref().clone());
    let session = || EmbeddedRpcSession::new(Arc::clone(runtime));
    vec![
        ("embedded", Client::Embedded(Arc::clone(runtime))),
        ("HTTP", Client::Http(http)),
        ("gRPC", Client::Grpc(grpc.clone())),
        ("gRPC, prepared", Client::GrpcPrepared(grpc)),
        ("RedWire", Client::RedWire(connect_redwire(wire).await)),
        (
            "RedWire, prepared",
            Client::RedWirePrepared(connect_redwire(wire).await),
        ),
        ("PG Wire", Client::PgSimple(connect_pg(pg).await)),
        (
            "PG Wire, prepared",
            Client::PgPrepared(connect_pg(pg).await),
        ),
        ("stdio", Client::Stdio(session())),
        ("stdio, prepared", Client::StdioPrepared(session())),
    ]
}

fn counted(runtime: &RedDBRuntime) -> [u64; 3] {
    let ways = &runtime.inner.short_ways;
    [&ways.updates, &ways.inserts, &ways.reads].map(|count| count.load(Ordering::Relaxed))
}

fn number(runtime: &RedDBRuntime, sql: &str) -> Option<Value> {
    let answer = runtime.execute_query(sql).unwrap();
    let record = answer.result.records.first()?;
    record.get("n").cloned()
}

/// Every client runs each statement [`TIMES`] times. Returns the statements that
/// missed the short way, and prints the table.
async fn missed(server: &str, runtime: Arc<RedDBRuntime>) -> Vec<String> {
    runtime
        .execute_query("CREATE TABLE short (id INTEGER PRIMARY KEY, n INTEGER)")
        .unwrap();
    for id in 1..=20 {
        runtime
            .execute_query(&format!("INSERT INTO short (id, n) VALUES ({id}, 0)"))
            .unwrap();
    }
    let mut missed = Vec::new();
    let mut new_row = 1_000;
    for (row, (name, mut client)) in (1_i64..).zip(clients(&runtime).await) {
        for (with_values, _) in [false, true]
            .into_iter()
            .zip(client.forms())
            .filter(|(_, sends)| *sends)
        {
            let form = if with_values { "$1" } else { "text" };
            // The name, the statement, its values, and which counter it raises.
            for (what, counter) in [
                ("SET n = 5", 0),
                ("SET n = n + 2", 0),
                ("INSERT", 1),
                ("SELECT", 2),
            ] {
                let before = counted(&runtime);
                for _ in 0..TIMES {
                    new_row += 1;
                    let (sql, values) = match (what, with_values) {
                        ("INSERT", false) => (
                            format!("INSERT INTO short (id, n) VALUES ({new_row}, {row})"),
                            vec![],
                        ),
                        ("INSERT", true) => (
                            "INSERT INTO short (id, n) VALUES ($1, $2)".into(),
                            vec![new_row, row],
                        ),
                        ("SELECT", false) => {
                            (format!("SELECT n FROM short WHERE id = {row}"), vec![])
                        }
                        ("SELECT", true) => ("SELECT n FROM short WHERE id = $1".into(), vec![row]),
                        ("SET n = 5", false) => {
                            (format!("UPDATE short SET n = 5 WHERE id = {row}"), vec![])
                        }
                        ("SET n = 5", true) => {
                            ("UPDATE short SET n = $1 WHERE id = $2".into(), vec![5, row])
                        }
                        (_, false) => (
                            format!("UPDATE short SET n = n + 2 WHERE id = {row}"),
                            vec![],
                        ),
                        (_, true) => (
                            "UPDATE short SET n = n + $1 WHERE id = $2".into(),
                            vec![2, row],
                        ),
                    };
                    client.run(&sql, &values).await;
                }
                let after = counted(&runtime);
                let took = after[counter] - before[counter];
                println!("| {server} | {name} | {form} | {what} | {took} of {TIMES} |");
                if took != TIMES as u64 {
                    missed.push(format!(
                        "{server}, {name}, {form}, {what}: {took} of {TIMES}"
                    ));
                }
            }
            // The short way writes the same as the long one.
            let sql = format!("SELECT n FROM short WHERE id = {row}");
            assert_eq!(number(&runtime, &sql), Some(Value::Integer(5 + 2 * TIMES)));
        }
        let sql = format!("SELECT COUNT(*) AS n FROM short WHERE n = {row} AND id > 1000");
        let forms = client.forms().into_iter().filter(|sends| *sends).count();
        assert_eq!(
            number(&runtime, &sql),
            Some(Value::Integer(TIMES * forms as i64)),
            "{name}"
        );
    }
    missed
}

/// RedWire answers a prepared read of one table before it comes here
/// (`wire::query_direct`).
fn left_out(missed: &str) -> bool {
    missed.contains(", RedWire, prepared, $1, SELECT: 0 of")
}

/// The values in the text of an `UPDATE` share one plan, and the short way
/// writes what the long one does. What it can't read, it leaves alone.
#[test]
fn an_update_with_its_values_in_the_text_takes_the_short_way() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    for table in ["short", "long"] {
        for sql in [
            format!("CREATE TABLE {table} (id INTEGER PRIMARY KEY, n INTEGER, note TEXT)"),
            format!("INSERT INTO {table} (id, n, note) VALUES (1, 0, 'a'), (2, 0, 'b')"),
        ] {
            runtime.execute_query(&sql).unwrap();
        }
    }
    let plans = || runtime.inner.fast_param_update_cache.read().len();
    let rows = |table: &str| {
        let sql = format!("SELECT id, n, note FROM {table} ORDER BY id");
        let answer = runtime.execute_query(&sql).unwrap();
        let values =
            answer.result.records.iter().map(|record| {
                ["id", "n", "note"].map(|column| format!("{:?}", record.get(column)))
            });
        values.collect::<Vec<_>>()
    };
    for (set, short) in [
        ("n = 5", true),
        ("n = -7", true),
        ("n=8,note='plain'", true),
        ("note = 'with, = and WHERE id = 2', n = 9", true),
        ("note = ''", true),
        ("note = 'it''s'", false),
        ("n = 5.0", false),
        ("n = NULL", false),
        ("n = '6'", false),
        ("n = 1 + 1", false),
        ("n = id", false),
        ("n = 99999999999999999999", false),
        ("nothing = 5", false),
    ] {
        let before = counted(&runtime)[0];
        let changed = runtime.execute_query(&format!("UPDATE short SET {set} WHERE id = 1"));
        assert_eq!(counted(&runtime)[0] - before, u64::from(short), "{set}");
        // This condition keeps the long way.
        let sql = format!("UPDATE long SET {set} WHERE id IN (1)");
        let before = counted(&runtime)[0];
        let expected = runtime.execute_query(&sql);
        assert_eq!(counted(&runtime)[0], before, "{sql}");
        assert_eq!(changed.is_ok(), expected.is_ok(), "{set}");
        assert_eq!(rows("short"), rows("long"), "{set}");
    }
    let before = plans();
    for n in 0..600 {
        let note = format!("note {n}");
        for table in ["short", "long"] {
            let sql = format!("UPDATE {table} SET n = {n}, note = '{note}' WHERE id = 2");
            runtime.execute_query(&sql).unwrap();
        }
    }
    assert!(plans() <= before + 2, "a plan for every value");
    assert_eq!(rows("short"), rows("long"));
    assert_eq!(
        rows("short")[1][1],
        format!("{:?}", Some(Value::Integer(599)))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_client_reaches_the_short_ways_of_a_single_server() {
    let directory = tempfile::tempdir().unwrap();
    let options = RedDBOptions::persistent(directory.path().join("single.rdb"));
    let runtime = Arc::new(RedDBRuntime::with_options(options).unwrap());
    let missed = missed("single server", runtime).await;
    let missed: Vec<_> = missed.into_iter().filter(|way| !left_out(way)).collect();
    assert!(missed.is_empty(), "{missed:#?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_client_reaches_the_short_ways_of_a_primary() {
    let directory = tempfile::tempdir().unwrap();
    let options = RedDBOptions::persistent(directory.path().join("primary.rdb"))
        .with_storage_profile(
            crate::storage::profile::StorageDeployPreset::PrimaryReplicaProductionHa.selection(),
        )
        .unwrap()
        .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped)
        .with_replication(crate::replication::ReplicationConfig::primary());
    let runtime = Arc::new(RedDBRuntime::with_options(options).unwrap());
    let missed = missed("primary", runtime).await;
    let missed: Vec<_> = missed.into_iter().filter(|way| !left_out(way)).collect();
    assert!(missed.is_empty(), "{missed:#?}");
}

/// The short way for a read skips the checks of a login, and none of them knows
/// row policies. Such a statement must not take them, prepared or not. A write
/// asks for the rights of its caller itself.
#[tokio::test]
async fn a_read_with_a_login_or_a_row_policy_keeps_the_long_way() {
    let runtime = Arc::new(RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap());
    for table in ["open", "guarded"] {
        for sql in [
            format!("CREATE TABLE {table} (id INTEGER PRIMARY KEY, n INTEGER)"),
            format!("INSERT INTO {table} (id, n) VALUES (1, 0), (2, 0)"),
        ] {
            runtime.execute_query(&sql).unwrap();
        }
    }
    for sql in [
        "CREATE POLICY one_row ON guarded USING (id <> 2)",
        "ALTER TABLE guarded ENABLE ROW LEVEL SECURITY",
    ] {
        runtime.execute_query(sql).unwrap();
    }
    let session = || EmbeddedRpcSession::new(Arc::clone(&runtime));
    let mut new_row = 100;
    // Both clients work on this thread, where the login is.
    for (name, mut client) in [
        ("embedded", Client::Embedded(Arc::clone(&runtime))),
        ("prepared", Client::StdioPrepared(session())),
    ] {
        // How many updates, inserts and reads take the short way.
        for (table, login, short) in [
            ("open", false, [2, 1, 2]),
            ("open", true, [2, 1, 0]),
            ("guarded", false, [0; 3]),
            ("guarded", true, [0; 3]),
        ] {
            if login {
                super::impl_core::set_current_auth_identity(
                    "someone".to_string(),
                    crate::auth::Role::Admin,
                );
            }
            new_row += 1;
            let before = counted(&runtime);
            for (sql, values) in [
                (format!("UPDATE {table} SET n = $1 WHERE id = $2"), [5, 1]),
                (
                    format!("INSERT INTO {table} (id, n) VALUES ($1, $2)"),
                    [new_row, 0],
                ),
            ] {
                client.run(&sql, &values).await;
            }
            for id in [1, 2] {
                let sql = format!("SELECT n FROM {table} WHERE id = $1");
                client.run(&sql, &[id]).await;
            }
            // The policy hides this row from the UPDATE too.
            let sql = format!("UPDATE {table} SET n = $1 WHERE id = $2");
            client.run(&sql, &[7, 2]).await;
            super::impl_core::clear_current_auth_identity();
            let after = counted(&runtime);
            let took = [0, 1, 2].map(|way| after[way] - before[way]);
            assert_eq!(took, short, "{name}, {table}, login: {login}");
        }
    }
    runtime
        .execute_query("ALTER TABLE guarded DISABLE ROW LEVEL SECURITY")
        .unwrap();
    let hidden = number(&runtime, "SELECT n FROM guarded WHERE id = 2");
    assert_eq!(hidden, Some(Value::Integer(0)));
}
