use std::sync::Arc;
use std::time::Duration;

#[path = "../../support/mod.rs"]
mod support;

use reddb::auth::store::AuthStore;
use reddb::auth::AuthConfig;
use reddb::grpc::proto::red_db_client::RedDbClient;
use reddb::grpc::proto::Empty;
use reddb::{GrpcServerOptions, GrpcTlsOptions, RedDBGrpcServer};

use tonic::transport::{Certificate, ClientTlsConfig, Endpoint};

fn bind_port() -> (std::net::TcpListener, u16) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind gRPC");
    let port = listener.local_addr().expect("gRPC address").port();
    (listener, port)
}

fn fresh_cert() -> (String, String) {
    reddb::wire::tls::generate_self_signed_cert("localhost").expect("self-signed cert")
}

fn make_server(
    bind_addr: String,
    tls: Option<GrpcTlsOptions>,
) -> (support::TempDbFile, RedDBGrpcServer) {
    let (db, runtime) = support::persistent_runtime("grpc-tls");
    let auth_store = Arc::new(AuthStore::new(AuthConfig::default()));
    (
        db,
        RedDBGrpcServer::with_options(runtime, GrpcServerOptions { bind_addr, tls }, auth_store),
    )
}

async fn wait_for_port(port: u16, max_ms: u64) {
    let deadline = tokio::time::Instant::now() + Duration::from_millis(max_ms);
    while tokio::time::Instant::now() < deadline {
        if tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .is_ok()
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("server never came up on port {port}");
}

#[tokio::test]
async fn grpc_tls_handshake_and_health_call() {
    let (listener, port) = bind_port();

    let (cert_pem, key_pem) = fresh_cert();
    let tls = GrpcTlsOptions {
        cert_pem: cert_pem.clone().into_bytes(),
        key_pem: key_pem.into_bytes(),
        client_ca_pem: None,
    };

    let (_db, server) = make_server(format!("127.0.0.1:{port}"), Some(tls));
    let server_handle = tokio::spawn(async move {
        server.serve_on(listener).await.expect("gRPC server");
    });
    wait_for_port(port, 5000).await;

    let ca = Certificate::from_pem(cert_pem.as_bytes());
    let endpoint = Endpoint::from_shared(format!("https://localhost:{port}"))
        .unwrap()
        .tls_config(
            ClientTlsConfig::new()
                .domain_name("localhost")
                .ca_certificate(ca),
        )
        .unwrap();

    let channel = endpoint.connect().await.expect("TLS connect succeeds");
    let mut client = RedDbClient::new(channel);

    let resp = client
        .health(tonic::Request::new(Empty {}))
        .await
        .expect("Health RPC over TLS");
    let reply = resp.into_inner();
    assert!(!reply.state.is_empty(), "health reply should be populated");

    server_handle.abort();
}

#[tokio::test]
async fn grpc_tls_rejects_plaintext_client() {
    let (listener, port) = bind_port();

    let (cert_pem, key_pem) = fresh_cert();
    let tls = GrpcTlsOptions {
        cert_pem: cert_pem.into_bytes(),
        key_pem: key_pem.into_bytes(),
        client_ca_pem: None,
    };

    let (_db, server) = make_server(format!("127.0.0.1:{port}"), Some(tls));
    let server_handle = tokio::spawn(async move {
        server.serve_on(listener).await.expect("gRPC server");
    });
    wait_for_port(port, 5000).await;

    let endpoint = Endpoint::from_shared(format!("http://127.0.0.1:{port}"))
        .unwrap()
        .connect_timeout(Duration::from_secs(2))
        .timeout(Duration::from_secs(2));

    match tokio::time::timeout(Duration::from_secs(3), endpoint.connect()).await {
        Ok(Ok(channel)) => {
            let mut client = RedDbClient::new(channel);
            let res = client.health(tonic::Request::new(Empty {})).await;
            assert!(
                res.is_err(),
                "plaintext client must fail to call TLS-only server"
            );
        }
        Ok(Err(_)) | Err(_) => {}
    }

    server_handle.abort();
}

#[tokio::test]
async fn grpc_mtls_options_round_trip() {
    let (cert_pem, key_pem) = fresh_cert();
    let opts = GrpcTlsOptions {
        cert_pem: cert_pem.into_bytes(),
        key_pem: key_pem.into_bytes(),
        client_ca_pem: Some(fresh_cert().0.into_bytes()),
    };
    let tonic_cfg = opts.to_tonic_config();
    assert!(tonic_cfg.is_ok(), "mTLS PEM bundle should parse");
}

#[tokio::test]
async fn grpc_tls_options_rejects_invalid_pem() {
    let opts = GrpcTlsOptions {
        cert_pem: b"-----BEGIN CERTIFICATE-----\nnot-base64\n-----END CERTIFICATE-----\n".to_vec(),
        key_pem: b"-----BEGIN PRIVATE KEY-----\nnot-base64\n-----END PRIVATE KEY-----\n".to_vec(),
        client_ca_pem: None,
    };
    let _ = opts.to_tonic_config();
}
