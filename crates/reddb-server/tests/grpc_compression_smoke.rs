use reddb_server::grpc::{proto, GrpcServerOptions, RedDBGrpcServer};
use reddb_server::RedDBRuntime;
use std::{net::TcpListener, sync::Arc, time::Duration};
use tonic::codec::CompressionEncoding;

async fn start_server() -> (String, tokio::task::JoinHandle<()>) {
    let runtime = RedDBRuntime::in_memory().expect("");
    let server = RedDBGrpcServer::with_options(
        runtime,
        GrpcServerOptions::default(),
        Arc::new(reddb_server::auth::store::AuthStore::new(
            reddb_server::auth::AuthConfig::default(),
        )),
    );
    let listener = TcpListener::bind("127.0.0.1:0").expect("");
    let endpoint = format!("http://{}", listener.local_addr().expect(""));
    let task = tokio::spawn(async move {
        server.serve_on(listener).await.expect("");
    });
    (endpoint, task)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn grpc_preserves_zstd_gzip_and_identity_round_trips() {
    let (endpoint, task) = start_server().await;
    let payload = "grpc-compression-".repeat(4096);
    for (send, accept, expected) in [
        (None, None, None),
        (
            Some(CompressionEncoding::Zstd),
            Some(CompressionEncoding::Zstd),
            Some("zstd"),
        ),
        (
            Some(CompressionEncoding::Gzip),
            Some(CompressionEncoding::Zstd),
            Some("zstd"),
        ),
        (
            Some(CompressionEncoding::Gzip),
            Some(CompressionEncoding::Gzip),
            Some("gzip"),
        ),
    ] {
        let mut client = tokio::time::timeout(
            Duration::from_secs(10),
            proto::red_db_client::RedDbClient::connect(endpoint.clone()),
        )
        .await
        .expect("")
        .expect("");
        if let Some(encoding) = send {
            client = client.send_compressed(encoding);
        }
        if let Some(encoding) = accept {
            client = client.accept_compressed(encoding);
        }
        let response = client
            .query(proto::QueryRequest {
                query: format!("SELECT '{payload}' AS payload"),
                entity_types: Vec::new(),
                capabilities: Vec::new(),
                params: Vec::new(),
            })
            .await
            .expect("");
        assert_eq!(
            response
                .metadata()
                .get("grpc-encoding")
                .map(|value| value.to_str().expect("")),
            expected
        );
        let reply = response.into_inner();
        assert_eq!(reply.record_count, 1);
        assert!(reply.result_json.contains(&payload));
    }
    task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn grpc_rejects_malformed_compressed_frames_and_keeps_serving() {
    use http_body_util::BodyExt;
    use tonic::codegen::Service;
    let (endpoint, task) = start_server().await;
    for encoding in ["zstd", "gzip"] {
        let mut channel = tonic::transport::Endpoint::from_shared(endpoint.clone())
            .expect("")
            .connect()
            .await
            .expect("");
        std::future::poll_fn(|context| channel.poll_ready(context))
            .await
            .expect("");
        let bytes = bytes::Bytes::from_static(&[1, 0, 0, 0, 4, b'b', b'a', b'd', b'!']);
        let request = http::Request::builder()
            .method("POST")
            .uri(format!("{endpoint}/reddb.v1.RedDb/Query"))
            .header("content-type", "application/grpc")
            .header("te", "trailers")
            .header("grpc-encoding", encoding)
            .body(tonic::body::Body::new(http_body_util::Full::new(bytes)))
            .expect("");
        let response = channel.call(request).await.expect("");
        let (headers, body) = response.into_parts();
        let body = body.collect().await.expect("");
        let trailers = body.trailers();
        let value = |name| {
            headers
                .headers
                .get(name)
                .or_else(|| trailers.and_then(|trailers| trailers.get(name)))
        };
        assert_eq!(value("grpc-status").expect(""), "13");
        assert!(value("grpc-message")
            .expect("")
            .to_str()
            .expect("")
            .to_lowercase()
            .contains("decompress"));
    }
    let mut client = proto::red_db_client::RedDbClient::connect(endpoint)
        .await
        .expect("");
    let response = client
        .query(proto::QueryRequest {
            query: "SELECT 1 AS value".into(),
            entity_types: Vec::new(),
            capabilities: Vec::new(),
            params: Vec::new(),
        })
        .await
        .expect("");
    assert_eq!(response.into_inner().record_count, 1);
    task.abort();
}
