#[path = "../../support/mod.rs"]
mod support;

use std::io::{Read as _, Write as _};
use std::net::{SocketAddr, TcpListener};
use std::sync::Arc;
use std::time::Duration;

use reddb::auth::store::AuthStore;
use reddb::auth::AuthConfig;
use reddb::grpc::proto::query_value::Kind as GrpcValueKind;
use reddb::grpc::proto::red_db_client::RedDbClient;
use reddb::grpc::proto::{QueryRequest, QueryValue};
use reddb::server::RedDBServer;
use reddb::wire::redwire::start_redwire_listener_on;
use reddb::{GrpcServerOptions, RedDBGrpcServer};

use reddb::client::RedDBClient;
use reddb_client::redwire::{Auth, ConnectOptions, RedWireClient};
use reddb_client::{QueryResult, Value};

use serde_json::json;
use tonic::transport::Endpoint;

const TABLE: &str = "cross_xport_envelope";
const SQL: &str = "SELECT id, name FROM cross_xport_envelope WHERE id = $1";

fn http_post_json(addr: SocketAddr, path: &str, body: &str) -> serde_json::Value {
    let request = format!(
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {len}\r\n\r\n{body}",
        len = body.len(),
    );
    let mut stream = std::net::TcpStream::connect(addr).expect("http connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .expect("http read timeout");
    stream
        .set_write_timeout(Some(Duration::from_secs(5)))
        .expect("http write timeout");
    stream
        .write_all(request.as_bytes())
        .expect("http write request");
    let mut response = String::new();
    stream
        .read_to_string(&mut response)
        .expect("http read response");
    let split = response
        .split_once("\r\n\r\n")
        .map(|(_, b)| b)
        .unwrap_or("");
    serde_json::from_str(split).unwrap_or_else(|err| {
        panic!("HTTP body was not valid JSON: {err}\nraw response:\n{response}")
    })
}

async fn await_tcp(port: u16) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        if tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .is_ok()
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("listener on 127.0.0.1:{port} never came up within deadline");
}

async fn drive_grpc(port: u16) -> QueryResult {
    await_tcp(port).await;
    let endpoint = Endpoint::from_shared(format!("http://127.0.0.1:{port}"))
        .unwrap()
        .timeout(Duration::from_secs(5))
        .connect_timeout(Duration::from_secs(5));
    let channel = endpoint.connect().await.expect("gRPC connect");
    let mut client = RedDbClient::new(channel);
    let request = QueryRequest {
        query: SQL.to_string(),
        entity_types: vec![],
        capabilities: vec![],
        params: vec![QueryValue {
            kind: Some(GrpcValueKind::IntValue(1)),
        }],
    };
    let reply = client
        .query(request)
        .await
        .expect("gRPC query rpc")
        .into_inner();
    let result_value: serde_json::Value =
        serde_json::from_str(&reply.result_json).expect("gRPC result_json must be valid JSON");
    let envelope = json!({
        "statement": reply.statement,
        "affected_rows": reply.record_count,
        "result": result_value,
    });
    QueryResult::from_envelope(envelope)
}

#[tokio::test]
async fn cross_transport_select_envelope_matches() {
    let (_db, runtime) = support::persistent_runtime("cross-transport-envelope");
    runtime
        .execute_query(&format!("CREATE TABLE {TABLE} (id INTEGER, name TEXT)"))
        .expect("create table");
    runtime
        .execute_query(&format!(
            "INSERT INTO {TABLE} (id, name) VALUES (1, 'alice')"
        ))
        .expect("insert row");

    let http_runtime = runtime.clone();
    let http_listener = TcpListener::bind("127.0.0.1:0").expect("http bind");
    let http_addr = http_listener.local_addr().expect("http addr");
    RedDBServer::new(http_runtime).serve_in_background_on(http_listener);

    let grpc_listener = TcpListener::bind("127.0.0.1:0").expect("bind gRPC");
    let grpc_port = grpc_listener.local_addr().expect("gRPC address").port();
    let grpc_bind = format!("127.0.0.1:{grpc_port}");
    let grpc_runtime = runtime.clone();
    let auth_store = Arc::new(AuthStore::new(AuthConfig::default()));
    let grpc_server = RedDBGrpcServer::with_options(
        grpc_runtime,
        GrpcServerOptions {
            bind_addr: grpc_bind.clone(),
            tls: None,
        },
        auth_store,
    );
    tokio::spawn(async move {
        grpc_server
            .serve_on(grpc_listener)
            .await
            .expect("gRPC server");
    });

    let wire_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("redwire bind");
    let wire_addr: SocketAddr = wire_listener.local_addr().expect("redwire addr");
    let wire_runtime = Arc::new(runtime.clone());
    tokio::spawn(async move {
        let _ = start_redwire_listener_on(wire_listener, wire_runtime).await;
    });

    let http_body = http_post_json(
        http_addr,
        "/query",
        &json!({ "query": SQL, "params": [1] }).to_string(),
    );
    let http_result = QueryResult::from_envelope(http_body);

    let grpc_result = drive_grpc(grpc_port).await;

    let mut wire = RedWireClient::connect(
        ConnectOptions::new(wire_addr.ip().to_string(), wire_addr.port())
            .with_auth(Auth::Anonymous),
    )
    .await
    .expect("redwire connect");
    let wire_result = wire
        .query_with(SQL, &[Value::Int(1)])
        .await
        .expect("redwire query_with");
    let _ = wire.close().await;

    let triples = [
        ("http", &http_result),
        ("grpc", &grpc_result),
        ("redwire", &wire_result),
    ];
    let (base_label, base) = triples[0];
    for (label, other) in &triples[1..] {
        assert_eq!(
            base.statement, other.statement,
            "statement diff: {base_label}={:?} vs {label}={:?}",
            base.statement, other.statement
        );
        assert_eq!(
            base.columns, other.columns,
            "columns diff: {base_label}={:?} vs {label}={:?}",
            base.columns, other.columns
        );
        assert_eq!(
            base.rows.len(),
            other.rows.len(),
            "row count diff: {base_label}={} vs {label}={}",
            base.rows.len(),
            other.rows.len(),
        );
        for (i, (br, or)) in base.rows.iter().zip(other.rows.iter()).enumerate() {
            assert_eq!(
                br, or,
                "row {i} diff: {base_label} vs {label}\n  {base_label}={br:?}\n  {label}={or:?}",
            );
        }
    }

    assert_eq!(
        http_result.columns,
        vec!["id".to_string(), "name".to_string()],
        "expected the SELECT projection columns to round-trip",
    );
    assert_eq!(
        http_result.rows.len(),
        1,
        "expected one row across all three transports, got {:?}",
        http_result.rows,
    );
}

#[tokio::test]
async fn grpc_connector_document_update_reports_and_applies_affected_row() {
    let (_db, runtime) = support::persistent_runtime("grpc-document-update-affected-row");
    let grpc_listener = TcpListener::bind("127.0.0.1:0").expect("bind gRPC");
    let grpc_port = grpc_listener.local_addr().expect("gRPC address").port();
    let grpc_bind = format!("127.0.0.1:{grpc_port}");
    let auth_store = Arc::new(AuthStore::new(AuthConfig::default()));
    let grpc_server = RedDBGrpcServer::with_options(
        runtime,
        GrpcServerOptions {
            bind_addr: grpc_bind,
            tls: None,
        },
        auth_store,
    );
    tokio::spawn(async move {
        grpc_server
            .serve_on(grpc_listener)
            .await
            .expect("gRPC server");
    });
    await_tcp(grpc_port).await;

    let mut client = RedDBClient::connect(&format!("127.0.0.1:{grpc_port}"), None)
        .await
        .expect("gRPC connect");
    client
        .query_reply("CREATE DOCUMENT grpc_docs")
        .await
        .expect("create document collection");
    client
        .query_reply(r#"INSERT INTO grpc_docs DOCUMENT VALUES ({"name":"doc","score":10})"#)
        .await
        .expect("insert document");

    let updated = client
        .query_reply("UPDATE grpc_docs SET score = 42 WHERE name = 'doc'")
        .await
        .expect("update document over gRPC connector");
    assert_eq!(updated.affected_rows, 1);

    let selected = client
        .query_reply("SELECT score FROM grpc_docs WHERE name = 'doc'")
        .await
        .expect("select updated document");
    let result: serde_json::Value =
        serde_json::from_str(&selected.result_json).expect("select result_json");
    assert_eq!(result["records"][0]["score"].as_i64(), Some(42));
}
