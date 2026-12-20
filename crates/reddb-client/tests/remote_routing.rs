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
        uri.query_pairs_mut()
            .append_pair("ca", &certificate.to_string_lossy());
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
        uri.query_pairs_mut()
            .append_pair("ca", &certificate.to_string_lossy());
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
