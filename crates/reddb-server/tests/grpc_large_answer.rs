//! The gRPC client accepts every answer that a server sends.

use std::sync::Arc;

use reddb_grpc_proto::RedDBClient;
use reddb_server::auth::{store::AuthStore, AuthConfig};
use reddb_server::grpc::{GrpcServerOptions, RedDBGrpcServer};
use reddb_server::{RedDBOptions, RedDBRuntime};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_client_reads_an_answer_above_4_mib() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    let server = RedDBGrpcServer::with_options(
        runtime.clone(),
        GrpcServerOptions::default(),
        Arc::new(AuthStore::new(AuthConfig::default())),
    );
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("port");
    let address = listener.local_addr().expect("address").to_string();
    tokio::spawn(async move { server.serve_on(listener).await.expect("server") });

    runtime
        .execute_query("CREATE TABLE pages (id INT, body TEXT)")
        .expect("table");
    for id in 0..10 {
        let body = "x".repeat(500_000);
        runtime
            .execute_query(&format!(
                "INSERT INTO pages (id, body) VALUES ({id}, '{body}')"
            ))
            .expect("row");
    }

    let mut client = RedDBClient::connect(&address, None).await.expect("connect");
    let reply = client
        .query_reply("SELECT id, body FROM pages")
        .await
        .expect("the whole answer");
    assert_eq!(reply.record_count, 10);
    assert!(reply.result_json.len() > 5_000_000);
}
