#![cfg(all(feature = "http", feature = "redwire-websocket"))]

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use reddb_client::{CausalReadOptions, ErrorCode, QueryOptions, Reddb, Value};
use reddb_wire::redwire::{self, Frame, MessageKind};
use reddb_wire::replication::CausalBookmark;
use reddb_wire::topology::{Endpoint, ReplicaInfo, Topology};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::RwLock;
use tokio_tungstenite::tungstenite::Message;

type Membership = Arc<RwLock<Topology>>;

fn reply(frame: Frame, node: &str, topology: &Topology) -> Frame {
    let features =
        reddb_wire::query_with_params::FEATURE_PARAMS | reddb_wire::routing::FEATURE_TOPOLOGY;
    let (kind, payload) = match frame.kind {
        MessageKind::Hello => (MessageKind::HelloAck, redwire::build_hello_ack(1, "bearer", features, None)),
        MessageKind::AuthResponse => {
            let auth: serde_json::Value = serde_json::from_slice(&frame.payload).expect("auth JSON");
            assert_eq!(auth["token"], "test-token");
            (MessageKind::AuthOk, redwire::build_auth_ok_payload("test-session", "reader", "read", features))
        }
        MessageKind::Topology => (MessageKind::Result, reddb_wire::encode_topology(topology)),
        MessageKind::Query | MessageKind::QueryWithParams => (MessageKind::Result, serde_json::to_vec(&serde_json::json!({
            "statement": "select", "columns": ["node"], "records": [{ "node": node }], "affected": 0,
        })).expect("query result JSON")),
        MessageKind::Bye => (MessageKind::Bye, Vec::new()),
        _ => panic!("unexpected mock request {:?}", frame.kind),
    };
    redwire::build_reply_frame(frame.correlation_id, kind, payload).expect("mock frame")
}

async fn serve_wire<S>(mut stream: S, node: &str, topology: Membership)
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    let mut preface = [0; 2];
    if stream.read_exact(&mut preface).await.is_err() {
        return;
    }
    while let Ok(frame) = redwire::read_frame_async(&mut stream).await {
        let bye = frame.kind == MessageKind::Bye;
        let response = reply(frame, node, &*topology.read().await);
        if redwire::write_frame_async(&mut stream, &response)
            .await
            .is_err()
            || bye
        {
            break;
        }
    }
}

async fn serve_websocket<S>(stream: S, node: &str, topology: Membership)
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    let Ok(mut socket) = tokio_tungstenite::accept_hdr_async(
        stream,
        |request: &tokio_tungstenite::tungstenite::handshake::server::Request,
         mut response: tokio_tungstenite::tungstenite::handshake::server::Response| {
            assert_eq!(request.uri().path(), "/cluster-a/socket");
            response.headers_mut().insert(
                "sec-websocket-protocol",
                redwire::REDWIRE_WS_SUBPROTOCOL
                    .parse()
                    .expect("test subprotocol"),
            );
            Ok(response)
        },
    )
    .await
    else {
        return;
    };
    let mut bytes = Vec::new();
    let mut preface = false;
    while let Some(Ok(Message::Binary(chunk))) = socket.next().await {
        bytes.extend_from_slice(&chunk);
        if !preface {
            if bytes.len() < 2 {
                continue;
            }
            bytes.drain(..2);
            preface = true;
        }
        while bytes.len() >= 16 {
            let length = u32::from_le_bytes(bytes[..4].try_into().expect("frame length")) as usize;
            if bytes.len() < length {
                break;
            }
            let (frame, _) = redwire::decode_frame(&bytes[..length]).expect("mock request frame");
            let bye = frame.kind == MessageKind::Bye;
            let response = redwire::encode_frame(&reply(frame, node, &*topology.read().await));
            bytes.drain(..length);
            if socket.send(Message::Binary(response.into())).await.is_err() || bye {
                return;
            }
        }
    }
}

async fn serve_http<S>(mut stream: S, node: &str, topology: Membership)
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    let mut request = Vec::new();
    let mut byte = [0];
    while !request.ends_with(b"\r\n\r\n") {
        if stream.read_exact(&mut byte).await.is_err() {
            return;
        }
        request.push(byte[0]);
    }
    let headers = String::from_utf8(request).expect("HTTP headers");
    assert!(headers
        .lines()
        .next()
        .expect("request line")
        .contains(" /cluster-a/"));
    let headers = headers.replace(" /cluster-a/", " /");
    assert!(
        headers
            .to_ascii_lowercase()
            .contains("authorization: bearer test-token")
            || headers.starts_with("GET /health")
    );
    let length = headers
        .lines()
        .find_map(|line| {
            line.split_once(':')
                .filter(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                .and_then(|(_, value)| value.trim().parse::<usize>().ok())
        })
        .unwrap_or(0);
    let mut body = vec![0; length];
    if stream.read_exact(&mut body).await.is_err() {
        return;
    }
    let value = if headers.starts_with("GET /v1/topology") {
        reddb_wire::routing::topology_json(&*topology.read().await)
    } else if headers.starts_with("GET /health") {
        serde_json::json!({"ok": true})
    } else {
        serde_json::json!({"statement": "select", "columns": ["node"], "records": [{"node": node}]})
    };
    let body = value.to_string();
    let response = format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
    let _ = stream.write_all(response.as_bytes()).await;
}

async fn start_node(
    protocol: &str,
    node: &'static str,
    topology: Membership,
    tls: Arc<rustls::ServerConfig>,
) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("test listener");
    let address = format!(
        "{protocol}://{}",
        listener.local_addr().expect("listener address")
    );
    let protocol = protocol.to_string();
    let task = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let protocol = protocol.clone();
            let topology = Arc::clone(&topology);
            let acceptor = tokio_rustls::TlsAcceptor::from(Arc::clone(&tls));
            tokio::spawn(async move {
                let stream: std::pin::Pin<Box<dyn TestStream + Send>> =
                    if matches!(protocol.as_str(), "reds" | "https" | "wss") {
                        let Ok(stream) = acceptor.accept(stream).await else {
                            return;
                        };
                        Box::pin(stream)
                    } else {
                        Box::pin(stream)
                    };
                match protocol.as_str() {
                    "http" | "https" => serve_http(stream, node, topology).await,
                    "ws" | "wss" => serve_websocket(stream, node, topology).await,
                    _ => serve_wire(stream, node, topology).await,
                }
            });
        }
    });
    (address, task)
}

trait TestStream: AsyncRead + AsyncWrite + Unpin {}
impl<T: AsyncRead + AsyncWrite + Unpin> TestStream for T {}

#[tokio::test]
async fn high_level_client_routes_over_tcp_http_websocket_and_tls() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).expect("test certificate");
    let tls = Arc::new(
        rustls::ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(
                vec![cert.der().clone()],
                rustls::pki_types::PrivatePkcs8KeyDer::from(signing_key.serialize_der()).into(),
            )
            .expect("TLS server"),
    );
    let directory = tempfile::tempdir().expect("certificate directory");
    let certificate = directory.path().join("ca.pem");
    std::fs::write(&certificate, cert.pem()).expect("write test CA");
    for protocol in ["red", "reds", "http", "https", "ws", "wss"] {
        let topology = Arc::new(RwLock::new(Topology {
            epoch: 1,
            primary: Endpoint {
                addr: String::new(),
                region: String::new(),
            },
            replicas: Vec::new(),
        }));
        let (mut primary, primary_task) =
            start_node(protocol, "primary", Arc::clone(&topology), Arc::clone(&tls)).await;
        let (mut replica, replica_task) =
            start_node(protocol, "replica", Arc::clone(&topology), Arc::clone(&tls)).await;
        let path = match protocol {
            "http" | "https" => "/cluster-a",
            "ws" | "wss" => "/cluster-a/socket",
            _ => "",
        };
        primary.push_str(path);
        replica.push_str(path);
        {
            let mut membership = topology.write().await;
            membership.primary.addr = primary.clone();
            membership.replicas.push(ReplicaInfo {
                addr: replica,
                region: String::new(),
                healthy: true,
                lag_ms: 0,
                last_applied_lsn: 100,
                rebootstrapping: false,
            });
        }
        let mut uri = url::Url::parse(&primary).expect("test URI");
        if matches!(protocol, "reds" | "https" | "wss") {
            uri.query_pairs_mut()
                .append_pair("ca", &certificate.to_string_lossy());
        }
        uri.query_pairs_mut().append_pair("token", "test-token");
        let db = Reddb::connect(uri.as_str()).await.expect(protocol);
        let read = db
            .query_with_options("SELECT node FROM users", QueryOptions::local())
            .await
            .expect("replica read");
        assert_eq!(
            read.rows[0][0].1,
            reddb_client::ValueOut::String("replica".into()),
            "{protocol}"
        );
        let strong = db
            .query_with_options("SELECT node FROM users", QueryOptions::strong())
            .await
            .expect("strong read");
        assert_eq!(
            strong.rows[0][0].1,
            reddb_client::ValueOut::String("primary".into()),
            "{protocol}"
        );
        db.query("/* transaction */ BEGIN").await.expect("begin");
        let transaction = db
            .query("SELECT node FROM users")
            .await
            .expect("transaction read");
        assert_eq!(
            transaction.rows[0][0].1,
            reddb_client::ValueOut::String("primary".into()),
            "{protocol}"
        );
        db.query("ROLLBACK").await.expect("rollback");
        db.close().await.expect("close");
        let closed = db.query_with_options(
            "SELECT node FROM users",
            QueryOptions::causal(
                reddb_wire::replication::CausalBookmark::new(1, 101),
                reddb_client::CausalReadOptions::with_deadline(std::time::Duration::from_secs(1)),
            ),
        );
        let error = tokio::time::timeout(std::time::Duration::from_millis(100), closed)
            .await
            .expect("closed client must not wait for replication")
            .expect_err("closed client");
        assert_eq!(error.code, reddb_client::ErrorCode::ClientClosed);
        primary_task.abort();
        replica_task.abort();
    }
}

async fn serve_wire_counted<S>(
    mut stream: S,
    node: &str,
    topology: Membership,
    queries: Arc<AtomicU64>,
    drop_writes: bool,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    let mut preface = [0; 2];
    if stream.read_exact(&mut preface).await.is_err() {
        return;
    }
    while let Ok(frame) = redwire::read_frame_async(&mut stream).await {
        let bye = frame.kind == MessageKind::Bye;
        if matches!(
            frame.kind,
            MessageKind::Query | MessageKind::QueryWithParams
        ) {
            queries.fetch_add(1, Ordering::SeqCst);
            if drop_writes {
                let text = String::from_utf8_lossy(&frame.payload);
                if text.to_ascii_uppercase().contains("INSERT") {
                    return;
                }
            }
        }
        let response = reply(frame, node, &*topology.read().await);
        if redwire::write_frame_async(&mut stream, &response)
            .await
            .is_err()
            || bye
        {
            break;
        }
    }
}

async fn serve_websocket_counted<S>(
    stream: S,
    node: &str,
    topology: Membership,
    queries: Arc<AtomicU64>,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    let Ok(mut socket) = tokio_tungstenite::accept_hdr_async(
        stream,
        |request: &tokio_tungstenite::tungstenite::handshake::server::Request,
         mut response: tokio_tungstenite::tungstenite::handshake::server::Response| {
            assert_eq!(request.uri().path(), "/cluster-a/socket");
            response.headers_mut().insert(
                "sec-websocket-protocol",
                redwire::REDWIRE_WS_SUBPROTOCOL
                    .parse()
                    .expect("test subprotocol"),
            );
            Ok(response)
        },
    )
    .await
    else {
        return;
    };
    let mut bytes = Vec::new();
    let mut preface = false;
    while let Some(Ok(Message::Binary(chunk))) = socket.next().await {
        bytes.extend_from_slice(&chunk);
        if !preface {
            if bytes.len() < 2 {
                continue;
            }
            bytes.drain(..2);
            preface = true;
        }
        while bytes.len() >= 16 {
            let length = u32::from_le_bytes(bytes[..4].try_into().expect("frame length")) as usize;
            if bytes.len() < length {
                break;
            }
            let (frame, _) = redwire::decode_frame(&bytes[..length]).expect("mock request frame");
            let bye = frame.kind == MessageKind::Bye;
            if matches!(
                frame.kind,
                MessageKind::Query | MessageKind::QueryWithParams
            ) {
                queries.fetch_add(1, Ordering::SeqCst);
            }
            let response = redwire::encode_frame(&reply(frame, node, &*topology.read().await));
            bytes.drain(..length);
            if socket.send(Message::Binary(response.into())).await.is_err() || bye {
                return;
            }
        }
    }
}

async fn serve_http_counted<S>(
    mut stream: S,
    node: &str,
    topology: Membership,
    queries: Arc<AtomicU64>,
    drop_writes: bool,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    let mut request = Vec::new();
    let mut byte = [0];
    while !request.ends_with(b"\r\n\r\n") {
        if stream.read_exact(&mut byte).await.is_err() {
            return;
        }
        request.push(byte[0]);
    }
    let headers = String::from_utf8(request).expect("HTTP headers");
    let headers = headers.replace(" /cluster-a/", " /");
    let length = headers
        .lines()
        .find_map(|line| {
            line.split_once(':')
                .filter(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                .and_then(|(_, value)| value.trim().parse::<usize>().ok())
        })
        .unwrap_or(0);
    let mut body = vec![0; length];
    if stream.read_exact(&mut body).await.is_err() {
        return;
    }
    let value = if headers.starts_with("GET /v1/topology") {
        reddb_wire::routing::topology_json(&*topology.read().await)
    } else if headers.starts_with("GET /health") {
        serde_json::json!({"ok": true})
    } else {
        queries.fetch_add(1, Ordering::SeqCst);
        if drop_writes
            && String::from_utf8_lossy(&body)
                .to_ascii_uppercase()
                .contains("INSERT")
        {
            return;
        }
        serde_json::json!({"statement": "select", "columns": ["node"], "records": [{"node": node}]})
    };
    let body = value.to_string();
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(response.as_bytes()).await;
}

async fn start_counted_node(
    protocol: &str,
    node: &'static str,
    topology: Membership,
    tls: Arc<rustls::ServerConfig>,
    drop_writes: bool,
) -> (String, Arc<AtomicU64>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("test listener");
    let address = format!(
        "{protocol}://{}",
        listener.local_addr().expect("listener address")
    );
    let protocol = protocol.to_string();
    let queries = Arc::new(AtomicU64::new(0));
    let counter = Arc::clone(&queries);
    let task = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let protocol = protocol.clone();
            let topology = Arc::clone(&topology);
            let acceptor = tokio_rustls::TlsAcceptor::from(Arc::clone(&tls));
            let counter = Arc::clone(&counter);
            tokio::spawn(async move {
                let stream: std::pin::Pin<Box<dyn TestStream + Send>> =
                    if matches!(protocol.as_str(), "reds" | "https" | "wss") {
                        let Ok(stream) = acceptor.accept(stream).await else {
                            return;
                        };
                        Box::pin(stream)
                    } else {
                        Box::pin(stream)
                    };
                match protocol.as_str() {
                    "http" | "https" => {
                        serve_http_counted(stream, node, topology, counter, drop_writes).await
                    }
                    "ws" | "wss" => serve_websocket_counted(stream, node, topology, counter).await,
                    _ => serve_wire_counted(stream, node, topology, counter, drop_writes).await,
                }
            });
        }
    });
    (address, queries, task)
}

#[tokio::test]
async fn b60_a_non_grpc_sdks_fail_closed_for_causal_even_with_higher_lsn_after_promotion() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).expect("test certificate");
    let tls = Arc::new(
        rustls::ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(
                vec![cert.der().clone()],
                rustls::pki_types::PrivatePkcs8KeyDer::from(signing_key.serialize_der()).into(),
            )
            .expect("TLS server"),
    );
    let directory = tempfile::tempdir().expect("certificate directory");
    let certificate = directory.path().join("ca.pem");
    std::fs::write(&certificate, cert.pem()).expect("write test CA");

    // Stale pre-promotion bookmark from term 7, LSN 100 while promoted cluster
    // advertises a coincidentally higher LSN 500 without term verification.
    let stale_term_bookmark = CausalBookmark::new(7, 100);
    let causal = QueryOptions::causal(
        stale_term_bookmark,
        CausalReadOptions::with_deadline(Duration::from_millis(50)),
    );

    for protocol in ["red", "reds", "http", "https", "ws", "wss"] {
        let topology = Arc::new(RwLock::new(Topology {
            epoch: 2,
            primary: Endpoint {
                addr: String::new(),
                region: String::new(),
            },
            replicas: Vec::new(),
        }));
        let (mut primary, primary_queries, primary_task) = start_counted_node(
            protocol,
            "promoted_primary_term8",
            Arc::clone(&topology),
            Arc::clone(&tls),
            false,
        )
        .await;
        let (mut replica, replica_queries, replica_task) = start_counted_node(
            protocol,
            "promoted_replica_term8",
            Arc::clone(&topology),
            Arc::clone(&tls),
            false,
        )
        .await;
        let path = match protocol {
            "http" | "https" => "/cluster-a",
            "ws" | "wss" => "/cluster-a/socket",
            _ => "",
        };
        primary.push_str(path);
        replica.push_str(path);
        {
            let mut membership = topology.write().await;
            membership.primary.addr = primary.clone();
            membership.replicas.push(ReplicaInfo {
                addr: replica,
                region: String::new(),
                healthy: true,
                lag_ms: 0,
                last_applied_lsn: 500,
                rebootstrapping: false,
            });
        }
        let mut uri = url::Url::parse(&primary).expect("test URI");
        if matches!(protocol, "reds" | "https" | "wss") {
            uri.query_pairs_mut()
                .append_pair("ca", &certificate.to_string_lossy());
        }
        uri.query_pairs_mut().append_pair("token", "test-token");
        let db = Reddb::connect(uri.as_str()).await.expect(protocol);

        let err = db
            .query_with_options("SELECT node FROM users", causal.clone())
            .await
            .expect_err("non-gRPC query_with_options must fail closed for Causal");
        assert_eq!(
            err.code,
            ErrorCode::ConsistencyUnsupported,
            "{protocol}: {err}"
        );

        let err_params = db
            .query_with_params_and_options(
                "SELECT node FROM users WHERE id = $1",
                [Value::Int(42)],
                causal.clone(),
            )
            .await
            .expect_err("non-gRPC query_with_params_and_options must fail closed for Causal");
        assert_eq!(
            err_params.code,
            ErrorCode::ConsistencyUnsupported,
            "{protocol}: {err_params}"
        );

        let err_json = db
            .query_json(
                "SELECT node FROM users WHERE id = $1",
                &[Value::Int(42)],
                Some(causal.clone()),
            )
            .await
            .expect_err("non-gRPC query_json must fail closed for Causal");
        assert_eq!(
            err_json.code,
            ErrorCode::ConsistencyUnsupported,
            "{protocol}: {err_json}"
        );

        assert_eq!(
            primary_queries.load(Ordering::SeqCst),
            0,
            "{protocol} must not execute unverified causal SQL on primary"
        );
        assert_eq!(
            replica_queries.load(Ordering::SeqCst),
            0,
            "{protocol} must not execute unverified causal SQL on replica"
        );

        if protocol == "http" {
            let direct = Reddb::Http(
                reddb_client::http::HttpClient::new(
                    reddb_client::http::HttpOptions::new(&primary).with_token("test-token"),
                )
                .expect("direct http"),
            );
            let direct_err = direct
                .query_json("SELECT node FROM users", &[], Some(causal.clone()))
                .await
                .expect_err("direct HttpAdapter::query_json must reject Causal");
            assert_eq!(direct_err.code, ErrorCode::ConsistencyUnsupported);
            assert_eq!(primary_queries.load(Ordering::SeqCst), 0);
        }

        db.close().await.expect("close");
        primary_task.abort();
        replica_task.abort();
    }
}

#[tokio::test]
async fn b60_ambiguous_writes_are_never_auto_retried_on_connection_drop() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).expect("test certificate");
    let tls = Arc::new(
        rustls::ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(
                vec![cert.der().clone()],
                rustls::pki_types::PrivatePkcs8KeyDer::from(signing_key.serialize_der()).into(),
            )
            .expect("TLS server"),
    );
    for protocol in ["red", "http"] {
        let topology = Arc::new(RwLock::new(Topology {
            epoch: 1,
            primary: Endpoint {
                addr: String::new(),
                region: String::new(),
            },
            replicas: Vec::new(),
        }));
        let (mut primary, primary_queries, primary_task) = start_counted_node(
            protocol,
            "primary",
            Arc::clone(&topology),
            Arc::clone(&tls),
            true,
        )
        .await;
        if protocol == "http" {
            primary.push_str("/cluster-a");
        }
        topology.write().await.primary.addr = primary.clone();
        let mut uri = url::Url::parse(&primary).expect("test URI");
        uri.query_pairs_mut().append_pair("token", "test-token");
        let db = Reddb::connect(uri.as_str()).await.expect(protocol);

        let err = db
            .query("INSERT INTO users (id) VALUES (1)")
            .await
            .expect_err("dropped write must report network error");
        assert!(
            matches!(err.code, ErrorCode::Network | ErrorCode::IoError),
            "{protocol}: unexpected error {err}"
        );
        assert_eq!(
            primary_queries.load(Ordering::SeqCst),
            1,
            "{protocol}: ambiguous write must never be auto-retried"
        );
        db.close().await.expect("close");
        primary_task.abort();
    }
}

#[tokio::test]
async fn b61_remote_routing_eligible_subset_and_multi_client_phase_offset() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).expect("test certificate");
    let tls = Arc::new(
        rustls::ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(
                vec![cert.der().clone()],
                rustls::pki_types::PrivatePkcs8KeyDer::from(signing_key.serialize_der()).into(),
            )
            .expect("TLS server"),
    );

    let topology = Arc::new(RwLock::new(Topology {
        epoch: 1,
        primary: Endpoint {
            addr: String::new(),
            region: "us-east".into(),
        },
        replicas: Vec::new(),
    }));
    let (primary, primary_queries, primary_task) = start_counted_node(
        "red",
        "primary",
        Arc::clone(&topology),
        Arc::clone(&tls),
        false,
    )
    .await;
    let (r1, r1_queries, r1_task) =
        start_counted_node("red", "r1", Arc::clone(&topology), Arc::clone(&tls), false).await;
    let (r2, r2_queries, r2_task) =
        start_counted_node("red", "r2", Arc::clone(&topology), Arc::clone(&tls), false).await;
    let (r3, r3_queries, r3_task) =
        start_counted_node("red", "r3", Arc::clone(&topology), Arc::clone(&tls), false).await;
    {
        let mut membership = topology.write().await;
        membership.primary.addr = primary.clone();
        membership.replicas.push(ReplicaInfo {
            addr: r1.clone(),
            region: "us-east".into(),
            healthy: true,
            lag_ms: 5,
            last_applied_lsn: 100,
            rebootstrapping: false,
        });
        membership.replicas.push(ReplicaInfo {
            addr: r2.clone(),
            region: "us-east".into(),
            healthy: true,
            lag_ms: 5,
            last_applied_lsn: 100,
            rebootstrapping: false,
        });
        // Healthy replica 3 lags past BoundedStaleness(50ms), so only r1 & r2 are eligible.
        membership.replicas.push(ReplicaInfo {
            addr: r3.clone(),
            region: "eu-west".into(),
            healthy: true,
            lag_ms: 500,
            last_applied_lsn: 80,
            rebootstrapping: false,
        });
    }

    let mut uri = url::Url::parse(&primary).expect("test URI");
    uri.query_pairs_mut().append_pair("token", "test-token");

    // 1. two_of_three via BoundedStaleness: must spread smoothly across r1 & r2 without
    //    old cursor+1 burst runs (max_run == 200) or remap-to-replicas[0] skew.
    let db = Reddb::connect(uri.as_str()).await.expect("connect red");
    let bounded = QueryOptions::bounded_staleness(Duration::from_millis(50));
    let mut seq = Vec::with_capacity(120);
    for _ in 0..120 {
        let res = db
            .query_with_options("SELECT node FROM users", bounded.clone())
            .await
            .expect("bounded staleness read");
        let node = match &res.rows[0][0].1 {
            reddb_client::ValueOut::String(s) => s.clone(),
            other => panic!("unexpected node value: {other:?}"),
        };
        assert!(
            node == "r1" || node == "r2",
            "excluded r3 or primary served bounded read: {node}"
        );
        seq.push(node);
    }
    assert_eq!(primary_queries.load(Ordering::SeqCst), 0);
    assert_eq!(r3_queries.load(Ordering::SeqCst), 0);
    let c1 = r1_queries.load(Ordering::SeqCst);
    let c2 = r2_queries.load(Ordering::SeqCst);
    assert_eq!(c1 + c2, 120);
    assert!(
        c1 >= 25 && c2 >= 25,
        "two_of_three must balance across both eligible replicas (r1={c1}, r2={c2})"
    );
    let mut last = String::new();
    let mut run = 0usize;
    let mut max_run = 0usize;
    for node in &seq {
        run = if *node == last { run + 1 } else { 1 };
        last = node.clone();
        max_run = max_run.max(run);
    }
    assert!(
        max_run <= 20,
        "smooth routing must avoid burst runs (got max_run={max_run}, r1={c1}, r2={c2})"
    );

    // 2. zero_eligible (max_lag = 1ms < all replicas' lag_ms): cleanly falls back to primary.
    let zero_eligible = QueryOptions::bounded_staleness(Duration::from_millis(1));
    let res = db
        .query_with_options("SELECT node FROM users", zero_eligible)
        .await
        .expect("zero_eligible fallback");
    assert_eq!(
        res.rows[0][0].1,
        reddb_client::ValueOut::String("primary".into())
    );
    assert_eq!(primary_queries.load(Ordering::SeqCst), 1);
    db.close().await.expect("close");

    // 3. Multi-client initial phase offset: 8 independent clients connecting to [r1, r2]
    //    must split their very first local read evenly (4:4), never 8:0 on r1.
    {
        let mut membership = topology.write().await;
        membership.replicas.truncate(2);
    }
    let mut first_hits = [0usize; 2];
    for _ in 0..8 {
        let client = Reddb::connect(uri.as_str()).await.expect("connect client");
        let res = client
            .query_with_options("SELECT node FROM users", QueryOptions::local())
            .await
            .expect("first local read");
        match &res.rows[0][0].1 {
            reddb_client::ValueOut::String(s) if s == "r1" => first_hits[0] += 1,
            reddb_client::ValueOut::String(s) if s == "r2" => first_hits[1] += 1,
            other => panic!("unexpected first read node: {other:?}"),
        }
        client.close().await.expect("close client");
    }
    assert_eq!(first_hits[0] + first_hits[1], 8);
    assert!(
        first_hits[0] >= 2 && first_hits[1] >= 2,
        "8 independent clients must phase-offset initial picks across both r1 & r2 (got {first_hits:?})"
    );

    primary_task.abort();
    r1_task.abort();
    r2_task.abort();
    r3_task.abort();
}

#[tokio::test]
async fn b118c_read_only_mode_sends_wire_flags_and_never_falls_back_to_primary_by_default() {
    use reddb_client::{ClientConnectOptions, ConnectionMode, JsonValue, RoutingMode};
    use std::sync::atomic::AtomicBool;

    // --- 1. RedWire: Hello.read_only=true + zero primary fallback by default ---
    let primary_queries = Arc::new(AtomicU64::new(0));
    let replica_queries = Arc::new(AtomicU64::new(0));
    let saw_ro_hello_primary = Arc::new(AtomicBool::new(false));
    let saw_ro_hello_replica = Arc::new(AtomicBool::new(false));

    let topology = Arc::new(RwLock::new(Topology {
        epoch: 1,
        primary: Endpoint {
            addr: String::new(),
            region: "us".into(),
        },
        replicas: Vec::new(),
    }));

    async fn spawn_ro_wire_node(
        label: &'static str,
        topology: Membership,
        query_count: Arc<AtomicU64>,
        saw_ro_hello: Arc<AtomicBool>,
    ) -> (String, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = format!("red://{}", listener.local_addr().expect("addr"));
        let task = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let topology = Arc::clone(&topology);
                let query_count = Arc::clone(&query_count);
                let saw_ro_hello = Arc::clone(&saw_ro_hello);
                tokio::spawn(async move {
                    let mut preface = [0u8; 2];
                    if stream.read_exact(&mut preface).await.is_err() {
                        return;
                    }
                    let features = reddb_wire::query_with_params::FEATURE_PARAMS
                        | reddb_wire::routing::FEATURE_TOPOLOGY
                        | reddb_wire::redwire::FEATURE_READ_ONLY;
                    while let Ok(frame) = redwire::read_frame_async(&mut stream).await {
                        let bye = frame.kind == MessageKind::Bye;
                        let (kind, payload) = match frame.kind {
                            MessageKind::Hello => {
                                let hello =
                                    redwire::Hello::from_payload(&frame.payload).expect("hello");
                                if hello.read_only {
                                    assert_ne!(
                                        hello.features & reddb_wire::redwire::FEATURE_READ_ONLY,
                                        0,
                                        "read_only Hello must set FEATURE_READ_ONLY"
                                    );
                                    saw_ro_hello.store(true, Ordering::SeqCst);
                                }
                                (
                                    MessageKind::HelloAck,
                                    redwire::build_hello_ack(1, "anonymous", features, None),
                                )
                            }
                            MessageKind::AuthResponse => (
                                MessageKind::AuthOk,
                                redwire::build_auth_ok_payload(
                                    "b118c-sess",
                                    "anonymous",
                                    "read",
                                    features,
                                ),
                            ),
                            MessageKind::Topology => (
                                MessageKind::Result,
                                reddb_wire::encode_topology(&*topology.read().await),
                            ),
                            MessageKind::Query | MessageKind::QueryWithParams => {
                                query_count.fetch_add(1, Ordering::SeqCst);
                                (
                                    MessageKind::Result,
                                    serde_json::to_vec(&serde_json::json!({
                                        "statement": "select",
                                        "columns": ["node"],
                                        "records": [{ "node": label }],
                                        "affected": 0,
                                    }))
                                    .unwrap(),
                                )
                            }
                            MessageKind::Bye => (MessageKind::Bye, Vec::new()),
                            other => panic!("unexpected frame {other:?}"),
                        };
                        let resp = redwire::build_reply_frame(frame.correlation_id, kind, payload)
                            .expect("reply");
                        if redwire::write_frame_async(&mut stream, &resp)
                            .await
                            .is_err()
                            || bye
                        {
                            break;
                        }
                    }
                });
            }
        });
        (addr, task)
    }

    let (primary_addr, primary_task) = spawn_ro_wire_node(
        "primary",
        Arc::clone(&topology),
        Arc::clone(&primary_queries),
        Arc::clone(&saw_ro_hello_primary),
    )
    .await;
    let (replica_addr, replica_task) = spawn_ro_wire_node(
        "replica",
        Arc::clone(&topology),
        Arc::clone(&replica_queries),
        Arc::clone(&saw_ro_hello_replica),
    )
    .await;

    {
        let mut t = topology.write().await;
        t.primary.addr = primary_addr.clone();
        t.replicas = vec![ReplicaInfo {
            addr: replica_addr.clone(),
            region: "us".into(),
            healthy: true,
            lag_ms: 25,
            last_applied_lsn: 100,
            rebootstrapping: false,
        }];
    }

    // 1a. Healthy replica within maxLagMs=50 serves read; Hello.read_only=true sent.
    let db = Reddb::connect(&format!(
        "{primary_addr}?mode=read-only&routing=direct&maxLagMs=50"
    ))
    .await
    .expect("connect ro");
    assert_eq!(db.connection_mode(), ConnectionMode::ReadOnly);
    assert_eq!(db.effective_routing_mode(), Some(RoutingMode::Direct));
    let row = db.query("SELECT node FROM t").await.expect("ro select");
    assert_eq!(
        row.rows[0][0].1,
        reddb_client::ValueOut::String("replica".into())
    );
    assert!(saw_ro_hello_replica.load(Ordering::SeqCst));
    assert_eq!(primary_queries.load(Ordering::SeqCst), 0);
    assert_eq!(replica_queries.load(Ordering::SeqCst), 1);

    // 1b. Writes rejected locally with ErrorCode::ReadOnly without hitting primary.
    let write_err = db
        .query("INSERT INTO t (id) VALUES (1)")
        .await
        .expect_err("ro insert must fail");
    assert_eq!(write_err.code, ErrorCode::ReadOnly);
    let ins_err = db
        .insert("t", &JsonValue::object([("id", JsonValue::number(1.0))]))
        .await
        .expect_err("ro insert helper must fail");
    assert_eq!(ins_err.code, ErrorCode::ReadOnly);
    let del_err = db
        .delete("t", "1")
        .await
        .expect_err("ro delete helper must fail");
    assert_eq!(del_err.code, ErrorCode::ReadOnly);
    assert_eq!(primary_queries.load(Ordering::SeqCst), 0);
    db.close().await.expect("close");

    // 1c. Replica exceeds maxLagMs=10 -> default allowPrimaryFallback=false FAILS CLOSED,
    //     NEVER silently falling back to primary!
    let strict_db = Reddb::connect(&format!(
        "{primary_addr}?mode=read-only&routing=direct&maxLagMs=10"
    ))
    .await
    .expect("connect strict lag");
    let err = strict_db
        .query("SELECT node FROM t")
        .await
        .expect_err("must fail closed when no replica meets maxLagMs");
    assert_eq!(err.code, ErrorCode::ReadOnly);
    assert_eq!(
        primary_queries.load(Ordering::SeqCst),
        0,
        "primary MUST NEVER be hit when allowPrimaryFallback=false"
    );
    strict_db.close().await.expect("close");

    // 1d. Explicit allowPrimaryFallback=true allows fallback to primary with Hello.read_only=true.
    let fallback_db = Reddb::connect_with_options(
        &primary_addr,
        ClientConnectOptions::new()
            .with_mode(ConnectionMode::ReadOnly)
            .with_routing(RoutingMode::Direct)
            .with_max_lag_ms(10)
            .with_allow_primary_fallback(true),
    )
    .await
    .expect("connect explicit fallback");
    let res = fallback_db
        .query("SELECT node FROM t")
        .await
        .expect("explicit fallback succeeds");
    assert_eq!(
        res.rows[0][0].1,
        reddb_client::ValueOut::String("primary".into())
    );
    assert!(saw_ro_hello_primary.load(Ordering::SeqCst));
    assert_eq!(primary_queries.load(Ordering::SeqCst), 1);
    fallback_db.close().await.expect("close");

    primary_task.abort();
    replica_task.abort();

    // --- 2. HTTP: X-RedDB-Read-Only: true header + fail-closed zero primary fallback ---
    let http_primary_hits = Arc::new(AtomicU64::new(0));
    let http_replica_hits = Arc::new(AtomicU64::new(0));
    let http_saw_ro_header = Arc::new(AtomicBool::new(false));
    let http_topo = Arc::new(RwLock::new(Topology {
        epoch: 1,
        primary: Endpoint {
            addr: String::new(),
            region: String::new(),
        },
        replicas: Vec::new(),
    }));

    async fn spawn_ro_http_node(
        label: &'static str,
        topology: Membership,
        hits: Arc<AtomicU64>,
        saw_ro: Arc<AtomicBool>,
    ) -> (String, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = format!("http://{}", listener.local_addr().expect("addr"));
        let task = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let topology = Arc::clone(&topology);
                let hits = Arc::clone(&hits);
                let saw_ro = Arc::clone(&saw_ro);
                tokio::spawn(async move {
                    let mut req = Vec::new();
                    let mut b = [0u8; 1];
                    while !req.ends_with(b"\r\n\r\n") {
                        if stream.read_exact(&mut b).await.is_err() {
                            return;
                        }
                        req.push(b[0]);
                    }
                    let headers = String::from_utf8_lossy(&req).to_string();
                    let len = headers
                        .lines()
                        .find_map(|l| {
                            l.split_once(':')
                                .filter(|(k, _)| k.eq_ignore_ascii_case("content-length"))
                                .and_then(|(_, v)| v.trim().parse::<usize>().ok())
                        })
                        .unwrap_or(0);
                    let mut body = vec![0u8; len];
                    if len > 0 && stream.read_exact(&mut body).await.is_err() {
                        return;
                    }
                    let (status, payload) = if headers.starts_with("GET /v1/topology") {
                        (
                            "200 OK",
                            reddb_wire::routing::topology_json(&*topology.read().await).to_string(),
                        )
                    } else if headers.starts_with("GET /cluster/topology") {
                        ("404 Not Found", r#"{"error":"not found"}"#.to_string())
                    } else if headers.starts_with("GET /health") {
                        ("200 OK", r#"{"ok":true}"#.to_string())
                    } else {
                        hits.fetch_add(1, Ordering::SeqCst);
                        if headers
                            .to_ascii_lowercase()
                            .contains("x-reddb-read-only: true")
                        {
                            saw_ro.store(true, Ordering::SeqCst);
                        }
                        (
                            "200 OK",
                            serde_json::json!({
                                "statement": "select",
                                "columns": ["node"],
                                "records": [{ "node": label }]
                            })
                            .to_string(),
                        )
                    };
                    let resp = format!(
                        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
                        payload.len()
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                });
            }
        });
        (addr, task)
    }

    let (hp_addr, hp_task) = spawn_ro_http_node(
        "http-primary",
        Arc::clone(&http_topo),
        Arc::clone(&http_primary_hits),
        Arc::clone(&http_saw_ro_header),
    )
    .await;
    let (hr_addr, hr_task) = spawn_ro_http_node(
        "http-replica",
        Arc::clone(&http_topo),
        Arc::clone(&http_replica_hits),
        Arc::clone(&http_saw_ro_header),
    )
    .await;
    {
        let mut t = http_topo.write().await;
        t.primary.addr = hp_addr.clone();
        t.replicas = vec![ReplicaInfo {
            addr: hr_addr.clone(),
            region: String::new(),
            healthy: true,
            lag_ms: 10,
            last_applied_lsn: 50,
            rebootstrapping: false,
        }];
    }

    let http_ro = Reddb::connect(&format!(
        "{hp_addr}?mode=read-only&routing=direct&maxLagMs=30"
    ))
    .await
    .expect("http ro");
    let res = http_ro.query("SELECT 1").await.expect("http ro select");
    assert_eq!(
        res.rows[0][0].1,
        reddb_client::ValueOut::String("http-replica".into())
    );
    assert!(http_saw_ro_header.load(Ordering::SeqCst));
    assert_eq!(http_primary_hits.load(Ordering::SeqCst), 0);
    assert_eq!(http_replica_hits.load(Ordering::SeqCst), 1);
    http_ro.close().await.expect("close");

    hp_task.abort();
    hr_task.abort();
}

fn dummy_tls_server_config() -> Arc<rustls::ServerConfig> {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).expect("test certificate");
    Arc::new(
        rustls::ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(
                vec![cert.der().clone()],
                rustls::pki_types::PrivatePkcs8KeyDer::from(signing_key.serialize_der()).into(),
            )
            .expect("TLS server"),
    )
}

#[tokio::test]
async fn b118c_single_endpoint_never_dials_advertised_peers_and_pins_to_seed() {
    use reddb_client::RoutingMode;

    let peer_dials = Arc::new(AtomicU64::new(0));
    let peer_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind peer");
    let peer_wire_addr = format!("red://{}", peer_listener.local_addr().expect("peer addr"));
    let peer_dials_c = Arc::clone(&peer_dials);
    let peer_task = tokio::spawn(async move {
        loop {
            if peer_listener.accept().await.is_ok() {
                peer_dials_c.fetch_add(1, Ordering::SeqCst);
            }
        }
    });

    let topology = Arc::new(RwLock::new(Topology {
        epoch: 1,
        primary: Endpoint {
            addr: String::new(),
            region: String::new(),
        },
        replicas: vec![ReplicaInfo {
            addr: peer_wire_addr.clone(),
            region: String::new(),
            healthy: true,
            lag_ms: 0,
            last_applied_lsn: 10,
            rebootstrapping: false,
        }],
    }));
    let (seed_addr, seed_task) = start_node(
        "red",
        "seed-only",
        Arc::clone(&topology),
        dummy_tls_server_config(),
    )
    .await;
    topology.write().await.primary.addr = seed_addr.clone();

    let db = Reddb::connect(&format!(
        "{seed_addr}?token=test-token&routing=single-endpoint&mode=read-only"
    ))
    .await
    .expect("connect single-endpoint");
    assert_eq!(
        db.effective_routing_mode(),
        Some(RoutingMode::SingleEndpoint)
    );
    for _ in 0..10 {
        let res = db.query("SELECT node FROM t").await.expect("seed read");
        assert_eq!(
            res.rows[0][0].1,
            reddb_client::ValueOut::String("seed-only".into())
        );
    }
    assert_eq!(
        peer_dials.load(Ordering::SeqCst),
        0,
        "single-endpoint MUST NEVER dial advertised peer addresses"
    );
    db.close().await.expect("close");
    seed_task.abort();
    peer_task.abort();
}

#[tokio::test]
async fn b118c_direct_sharded_owner_routing_hot_mirror_replicas_and_0x31_moved_retry() {
    use reddb_client::RoutingMode;

    // Choose deterministic keys in slot range 0..8192 (range 1, no mirror) and
    // slot range 8192..16384 (range 2, with hot_mirror_replica).
    let key_range1 = (0..1000u32)
        .map(|i| format!("k1-{i}"))
        .find(|k| reddb_wire::routing::hash_shard_key_to_slot(k.as_bytes()) < 8192)
        .expect("key in 0..8192");
    let key_range2 = (0..1000u32)
        .map(|i| format!("k2-{i}"))
        .find(|k| reddb_wire::routing::hash_shard_key_to_slot(k.as_bytes()) >= 8192)
        .expect("key in 8192..16384");

    let owner_a_hits = Arc::new(AtomicU64::new(0));
    let owner_b_hits = Arc::new(AtomicU64::new(0));
    let mirror_b_hits = Arc::new(AtomicU64::new(0));
    let write_attempts_a = Arc::new(AtomicU64::new(0));
    let moved_once_b = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let drop_write_a = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let owner_a_addr_holder: Arc<RwLock<String>> = Arc::new(RwLock::new(String::new()));

    async fn spawn_shard_redwire(
        label: &'static str,
        hits: Arc<AtomicU64>,
        write_attempts: Arc<AtomicU64>,
        moved_once: Arc<std::sync::atomic::AtomicBool>,
        moved_target: Arc<RwLock<String>>,
        drop_write: Arc<std::sync::atomic::AtomicBool>,
    ) -> (String, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr").to_string();
        let task = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let hits = Arc::clone(&hits);
                let write_attempts = Arc::clone(&write_attempts);
                let moved_once = Arc::clone(&moved_once);
                let moved_target = Arc::clone(&moved_target);
                let drop_write = Arc::clone(&drop_write);
                tokio::spawn(async move {
                    let mut preface = [0u8; 2];
                    if stream.read_exact(&mut preface).await.is_err() {
                        return;
                    }
                    let features = reddb_wire::query_with_params::FEATURE_PARAMS
                        | reddb_wire::redwire::FEATURE_READ_ONLY;
                    while let Ok(frame) = redwire::read_frame_async(&mut stream).await {
                        let bye = frame.kind == MessageKind::Bye;
                        let reply = match frame.kind {
                            MessageKind::Hello => redwire::build_reply_frame(
                                frame.correlation_id,
                                MessageKind::HelloAck,
                                redwire::build_hello_ack(1, "anonymous", features, None),
                            )
                            .unwrap(),
                            MessageKind::AuthResponse => redwire::build_reply_frame(
                                frame.correlation_id,
                                MessageKind::AuthOk,
                                redwire::build_auth_ok_payload(
                                    "shard-sess",
                                    "anonymous",
                                    "write",
                                    features,
                                ),
                            )
                            .unwrap(),
                            MessageKind::QueryWithParams => {
                                let req =
                                    reddb_wire::query_with_params::decode_query_with_params_request(
                                        &frame.payload,
                                    )
                                    .expect("qwp");
                                if req
                                    .sql
                                    .trim_start()
                                    .to_ascii_uppercase()
                                    .starts_with("INSERT")
                                {
                                    write_attempts.fetch_add(1, Ordering::SeqCst);
                                    if drop_write.load(Ordering::SeqCst) {
                                        // Drop connection mid-write: client MUST NOT auto-retry!
                                        drop(stream);
                                        return;
                                    }
                                }
                                if moved_once.swap(false, Ordering::SeqCst) {
                                    let target = moved_target.read().await.clone();
                                    reddb_wire::build_moved_redirect_frame(
                                        frame.correlation_id,
                                        &reddb_wire::MovedRedirect {
                                            slot: Some(u64::from(
                                                reddb_wire::routing::hash_shard_key_to_slot(
                                                    b"moved",
                                                ),
                                            )),
                                            collection: "orders".to_string(),
                                            range_id: 2,
                                            owner_addr: target,
                                            ownership_epoch: 2,
                                            catalog_version: 2,
                                            reason: "rebalance".to_string(),
                                        },
                                    )
                                } else {
                                    hits.fetch_add(1, Ordering::SeqCst);
                                    redwire::build_reply_frame(
                                        frame.correlation_id,
                                        MessageKind::Result,
                                        serde_json::to_vec(&serde_json::json!({
                                            "statement": "select",
                                            "columns": ["node"],
                                            "records": [{ "node": label }],
                                            "affected": 0,
                                        }))
                                        .unwrap(),
                                    )
                                    .unwrap()
                                }
                            }
                            MessageKind::Bye => redwire::build_reply_frame(
                                frame.correlation_id,
                                MessageKind::Bye,
                                Vec::new(),
                            )
                            .unwrap(),
                            other => panic!("unexpected frame {other:?}"),
                        };
                        if redwire::write_frame_async(&mut stream, &reply)
                            .await
                            .is_err()
                            || bye
                        {
                            break;
                        }
                    }
                });
            }
        });
        (addr, task)
    }

    let (owner_a_addr, task_a) = spawn_shard_redwire(
        "owner-a",
        Arc::clone(&owner_a_hits),
        Arc::clone(&write_attempts_a),
        Arc::new(std::sync::atomic::AtomicBool::new(false)),
        Arc::clone(&owner_a_addr_holder),
        Arc::clone(&drop_write_a),
    )
    .await;
    *owner_a_addr_holder.write().await = format!("red://{owner_a_addr}");

    let (owner_b_addr, task_b) = spawn_shard_redwire(
        "owner-b",
        Arc::clone(&owner_b_hits),
        Arc::new(AtomicU64::new(0)),
        Arc::clone(&moved_once_b),
        Arc::clone(&owner_a_addr_holder),
        Arc::new(std::sync::atomic::AtomicBool::new(false)),
    )
    .await;
    let (mirror_b_addr, task_m) = spawn_shard_redwire(
        "mirror-b",
        Arc::clone(&mirror_b_hits),
        Arc::new(AtomicU64::new(0)),
        Arc::new(std::sync::atomic::AtomicBool::new(false)),
        Arc::clone(&owner_a_addr_holder),
        Arc::new(std::sync::atomic::AtomicBool::new(false)),
    )
    .await;

    // HTTP `/cluster/topology` seed advertising both ranges + hot_mirror_replicas.
    let topo_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind topo");
    let topo_http_url = format!("http://{}", topo_listener.local_addr().unwrap());
    let topo_json = serde_json::json!({
        "cluster_id": "b118c-test",
        "peers": [
            { "node_id": "node-a", "redwire_addr": owner_a_addr, "http_addr": topo_http_url },
            { "node_id": "node-b", "redwire_addr": owner_b_addr, "http_addr": topo_http_url },
            { "node_id": "mirror-b", "redwire_addr": mirror_b_addr, "http_addr": topo_http_url },
        ],
        "ranges": [
            {
                "collection": "orders",
                "range_id": 1,
                "shard_column": "id",
                "slot_start": 0,
                "slot_end": 8192,
                "owner_id": "node-a",
                "owner_redwire_addr": owner_a_addr,
                "hot_mirror_replicas": [],
                "ownership_epoch": 1,
                "catalog_version": 1,
            },
            {
                "collection": "orders",
                "range_id": 2,
                "shard_column": "id",
                "slot_start": 8192,
                "slot_end": 16384,
                "owner_id": "node-b",
                "owner_redwire_addr": owner_b_addr,
                "hot_mirror_replicas": ["mirror-b"],
                "ownership_epoch": 1,
                "catalog_version": 1,
            }
        ]
    })
    .to_string();
    let topo_task = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = topo_listener.accept().await else {
                break;
            };
            let body = topo_json.clone();
            tokio::spawn(async move {
                let mut req = Vec::new();
                let mut b = [0u8; 1];
                while !req.ends_with(b"\r\n\r\n") {
                    if stream.read_exact(&mut b).await.is_err() {
                        return;
                    }
                    req.push(b[0]);
                }
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            });
        }
    });

    // 1. RW direct client: 1-hop owner routing straight to owner-b for range 2!
    let rw_db = Reddb::connect(&format!(
        "red://{owner_a_addr}?routing=direct&clusterHttpSeed={topo_http_url}"
    ))
    .await
    .expect("connect rw direct");
    assert_eq!(rw_db.effective_routing_mode(), Some(RoutingMode::Direct));
    let res = rw_db
        .query_for_key(
            "orders",
            key_range2.as_bytes(),
            "SELECT node FROM orders WHERE id = $1",
            vec![Value::Text(key_range2.clone())],
        )
        .await
        .expect("1-hop owner-b");
    assert_eq!(
        res.rows[0][0].1,
        reddb_client::ValueOut::String("owner-b".into())
    );
    assert_eq!(owner_b_hits.load(Ordering::SeqCst), 1);
    assert_eq!(owner_a_hits.load(Ordering::SeqCst), 0);

    // 2. 0x31 MovedRedirect invalidation + bounded retry: owner-b redirects to owner-a!
    moved_once_b.store(true, Ordering::SeqCst);
    let moved_res = rw_db
        .query_for_key(
            "orders",
            key_range2.as_bytes(),
            "SELECT node FROM orders WHERE id = $1",
            vec![Value::Text(key_range2.clone())],
        )
        .await
        .expect("0x31 MOVED retry succeeds");
    assert_eq!(
        moved_res.rows[0][0].1,
        reddb_client::ValueOut::String("owner-a".into())
    );
    assert_eq!(owner_a_hits.load(Ordering::SeqCst), 1);

    // 3. Ambiguous write after TCP drop MUST NEVER be auto-retried!
    drop_write_a.store(true, Ordering::SeqCst);
    let write_err = rw_db
        .query_for_key(
            "orders",
            key_range1.as_bytes(),
            "INSERT INTO orders (id) VALUES ($1)",
            vec![Value::Text(key_range1.clone())],
        )
        .await
        .expect_err("dropped write must return error");
    assert_eq!(write_err.code, ErrorCode::Network);
    assert_eq!(
        write_attempts_a.load(Ordering::SeqCst),
        1,
        "ambiguous write must NEVER be auto-retried"
    );
    rw_db.close().await.expect("close rw");

    // 4. RO direct client: routes range 2 reads to hot_mirror_replicas (`mirror-b`)
    //    and fails closed on range 1 (zero hot_mirror_replicas, allowPrimaryFallback=false)!
    let ro_db = Reddb::connect(&format!(
        "red://{owner_a_addr}?mode=read-only&routing=direct&clusterHttpSeed={topo_http_url}"
    ))
    .await
    .expect("connect ro direct");
    let mirror_res = ro_db
        .query_for_key(
            "orders",
            key_range2.as_bytes(),
            "SELECT node FROM orders WHERE id = $1",
            vec![Value::Text(key_range2.clone())],
        )
        .await
        .expect("ro hot_mirror_replicas");
    assert_eq!(
        mirror_res.rows[0][0].1,
        reddb_client::ValueOut::String("mirror-b".into())
    );
    assert_eq!(mirror_b_hits.load(Ordering::SeqCst), 1);

    let hits_a_before = owner_a_hits.load(Ordering::SeqCst);
    let no_mirror_err = ro_db
        .query_for_key(
            "orders",
            key_range1.as_bytes(),
            "SELECT node FROM orders WHERE id = $1",
            vec![Value::Text(key_range1.clone())],
        )
        .await
        .expect_err(
            "range with zero hot_mirror_replicas must fail closed when allowPrimaryFallback=false",
        );
    assert_eq!(no_mirror_err.code, ErrorCode::ReadOnly);
    assert_eq!(
        owner_a_hits.load(Ordering::SeqCst),
        hits_a_before,
        "range owner MUST NOT be hit when hot_mirror_replicas is empty and allowPrimaryFallback=false"
    );
    ro_db.close().await.expect("close ro");

    task_a.abort();
    task_b.abort();
    task_m.abort();
    topo_task.abort();
}

#[tokio::test]
async fn b118c_auto_routing_degrades_to_single_endpoint_when_peers_unreachable() {
    use reddb_client::RoutingMode;

    // Bind & immediately drop a listener to get a guaranteed-closed port (fast ECONNREFUSED).
    let dead_port = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ephemeral")
        .local_addr()
        .unwrap()
        .port();
    let unreachable_peer = format!("red://127.0.0.1:{dead_port}");

    let topology = Arc::new(RwLock::new(Topology {
        epoch: 1,
        primary: Endpoint {
            addr: String::new(),
            region: String::new(),
        },
        replicas: vec![ReplicaInfo {
            addr: unreachable_peer,
            region: String::new(),
            healthy: true,
            lag_ms: 0,
            last_applied_lsn: 10,
            rebootstrapping: false,
        }],
    }));
    let (seed_addr, seed_task) = start_node(
        "red",
        "auto-seed",
        Arc::clone(&topology),
        dummy_tls_server_config(),
    )
    .await;
    topology.write().await.primary.addr = seed_addr.clone();

    let db = Reddb::connect(&format!("{seed_addr}?token=test-token&routing=auto"))
        .await
        .expect("connect auto");
    assert_eq!(
        db.effective_routing_mode(),
        Some(RoutingMode::SingleEndpoint),
        "auto routing must degrade to SingleEndpoint when all advertised remote peers are unreachable"
    );
    for _ in 0..5 {
        let res = db
            .query("SELECT node FROM t")
            .await
            .expect("degraded seed query");
        assert_eq!(
            res.rows[0][0].1,
            reddb_client::ValueOut::String("auto-seed".into())
        );
    }
    db.close().await.expect("close");
    seed_task.abort();
}

#[tokio::test]
async fn b118c_invalid_uri_routing_and_mode_options_fail_closed() {
    for bad_uri in [
        "http://127.0.0.1:1?mode=invalid",
        "http://127.0.0.1:1?routing=magic",
        "http://127.0.0.1:1?maxLagMs=nope",
        "http://127.0.0.1:1?allowPrimaryFallback=maybe",
    ] {
        let err = Reddb::connect(bad_uri)
            .await
            .expect_err(&format!("expected InvalidUri for {bad_uri}"));
        assert_eq!(err.code, ErrorCode::InvalidUri, "for {bad_uri}");
    }
}
