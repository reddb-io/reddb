//! Ask the server a question. A listening socket can accept connections
//! even when the server is no longer processing requests.

use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

// Docker gives its check three seconds, including process startup.
const LIMIT: Duration = Duration::from_secs(2);
const LIVE: &str = "/health/live";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HealthCheck {
    Http,
    HttpReady,
    Grpc,
    /// No protocol specified. RedWire and PostgreSQL can reject an HTTP request
    /// by closing the connection without sending any bytes back.
    AnyPort,
}

/// Bound name lookup, connection, handshake and response by one deadline.
pub fn check_health(target: &str, check: HealthCheck) -> Result<(), String> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| error.to_string())?;
    let answer =
        runtime.block_on(async { tokio::time::timeout(LIMIT, probe(target, check)).await });
    // Name resolution may still be using a worker.
    runtime.shutdown_background();
    answer.unwrap_or_else(|_| Err(format!("no answer within {} s", LIMIT.as_secs())))
}

async fn probe(target: &str, check: HealthCheck) -> Result<(), String> {
    if check != HealthCheck::Grpc {
        return probe_port(target, check).await;
    }
    // During recovery only the temporary listener answers liveness. It may
    // hand the port to gRPC between these requests. Keep the original RPC
    // alive until either check succeeds or the shared deadline expires.
    let rpc = ask_grpc(target, false);
    tokio::pin!(rpc);
    match tokio::time::timeout(LIMIT / 4, &mut rpc).await {
        Ok(Ok(())) => return Ok(()),
        Ok(Err(_)) => return probe_port(target, check).await,
        Err(_) => {}
    }
    tokio::select! {
        Ok(()) = rpc => Ok(()),
        Ok(()) = probe_port(target, check) => Ok(()),
        else => Err("no gRPC health or startup response".into()),
    }
}

async fn probe_port(target: &str, check: HealthCheck) -> Result<(), String> {
    let mut stream = connect(target).await?;
    let path = if check == HealthCheck::HttpReady {
        "/health/ready"
    } else {
        LIVE
    };
    let question = format!("GET {path} HTTP/1.1\r\nHost: {target}\r\nConnection: close\r\n\r\n");
    let question = question.as_bytes();
    let mut first = [0u8; 1];
    let heard = async {
        stream.write_all(question).await?;
        stream.read_exact(&mut first).await
    }
    .await;
    if let Err(error) = heard {
        return if check == HealthCheck::AnyPort
            && matches!(
                error.kind(),
                std::io::ErrorKind::UnexpectedEof
                    | std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::BrokenPipe
            ) {
            Ok(())
        } else {
            Err(format!("no answer: {error}"))
        };
    }
    if first == [0x15] && check != HealthCheck::AnyPort {
        // A TLS alert is not a health response. Retry the actual request over TLS.
        if check == HealthCheck::Grpc {
            return ask_grpc(target, true).await;
        }
        return ask_https(target, question).await;
    }
    if check == HealthCheck::AnyPort && first != [b'H'] {
        return Ok(());
    }
    let mut response = first.as_slice().chain(stream);
    if check == HealthCheck::Grpc {
        let expected = super::starting_port::ANSWER;
        let mut answer = vec![0; expected.len()];
        response
            .read_exact(&mut answer)
            .await
            .map_err(|e| format!("no startup answer: {e}"))?;
        if answer != expected {
            return Err("expected a gRPC health reply".into());
        }
        return Ok(());
    }
    read_status(response).await
}

async fn connect(target: &str) -> Result<TcpStream, String> {
    TcpStream::connect(target)
        .await
        .map_err(|e| format!("no connection: {e}"))
}

async fn read_status(mut response: impl AsyncRead + Unpin) -> Result<(), String> {
    let mut start = [0u8; 13];
    response
        .read_exact(&mut start)
        .await
        .map_err(|e| format!("no HTTP status: {e}"))?;
    if !matches!(&start[..9], b"HTTP/1.1 " | b"HTTP/1.0 ") || start[12] != b' ' {
        return Err("invalid HTTP status".into());
    }
    if &start[9..12] != b"200" {
        return Err(format!(
            "HTTP status {}",
            String::from_utf8_lossy(&start[9..12])
        ));
    }
    Ok(())
}

async fn ask_https(target: &str, question: &[u8]) -> Result<(), String> {
    use rustls::pki_types::ServerName;
    use rustls::{ClientConfig, RootCertStore};
    let authority = target
        .parse::<http::uri::Authority>()
        .map_err(|e| e.to_string())?;
    let host = authority.host().trim_matches(['[', ']']);
    let name = ServerName::try_from(host.to_owned()).map_err(|e| e.to_string())?;
    let mut roots = RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    if let Some(path) = std::env::var_os("REDDB_HTTP_TLS_CERT") {
        let pem = tokio::fs::read(path).await.map_err(|e| e.to_string())?;
        for cert in rustls_pemfile::certs(&mut &pem[..]) {
            roots
                .add(cert.map_err(|e| e.to_string())?)
                .map_err(|e| e.to_string())?;
        }
    }
    let config =
        ClientConfig::builder_with_provider(rustls::crypto::ring::default_provider().into())
            .with_safe_default_protocol_versions()
            .map_err(|e| e.to_string())?
            .with_root_certificates(roots)
            .with_no_client_auth();
    let mut tls = tokio_rustls::TlsConnector::from(std::sync::Arc::new(config))
        .connect(name, connect(target).await?)
        .await
        .map_err(|e| e.to_string())?;
    tls.write_all(question).await.map_err(|e| e.to_string())?;
    read_status(tls).await
}

fn grpc_liveness_request() -> tonic::Request<crate::grpc::proto::Empty> {
    let mut request = tonic::Request::new(crate::grpc::proto::Empty {});
    request.metadata_mut().insert(
        crate::grpc::HEALTH_PROBE,
        tonic::metadata::MetadataValue::from_static("live"),
    );
    request
}

async fn ask_grpc(target: &str, tls: bool) -> Result<(), String> {
    use crate::grpc::proto::red_db_client::RedDbClient;
    use tonic::transport::{Certificate, ClientTlsConfig, Endpoint};

    let scheme = if tls { "https" } else { "http" };
    let mut endpoint =
        Endpoint::from_shared(format!("{scheme}://{target}")).map_err(|e| e.to_string())?;
    if tls {
        let mut config = ClientTlsConfig::new();
        if let Some(path) = std::env::var_os("REDDB_GRPC_TLS_CERT") {
            let pem = tokio::fs::read(path).await.map_err(|e| e.to_string())?;
            config = config.ca_certificate(Certificate::from_pem(pem));
        }
        endpoint = endpoint.tls_config(config).map_err(|e| e.to_string())?;
    }
    let channel = endpoint.connect().await.map_err(|e| e.to_string())?;
    // Older servers ignore the metadata and return their full report.
    // Completion proves liveness even when that report says degraded.
    RedDbClient::new(channel)
        .health(grpc_liveness_request())
        .await
        .map(|_| ())
        .map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::time::Instant;

    const ALL: [HealthCheck; 4] = [
        HealthCheck::Http,
        HealthCheck::HttpReady,
        HealthCheck::Grpc,
        HealthCheck::AnyPort,
    ];

    /// A port that reacts to every connection with `reply` and closes it.
    fn port_that_says(reply: &'static [u8]) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let address = listener.local_addr().expect("address").to_string();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { break };
                let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                let _ = stream.read(&mut [0u8; 4096]);
                let _ = stream.write_all(reply);
            }
        });
        address
    }

    #[test]
    fn a_port_that_accepts_but_never_answers_is_not_healthy() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let address = listener.local_addr().expect("address").to_string();
        for check in ALL {
            let begun = Instant::now();
            let reason = check_health(&address, check).expect_err("it hangs");
            assert!(reason.contains("no answer"), "{check:?}: {reason}");
            assert!(begun.elapsed() < LIMIT * 2, "{check:?}");
        }
        drop(listener);
        for check in ALL {
            assert!(check_health(&address, check).is_err(), "{check:?}: closed");
        }
    }

    #[test]
    fn an_http_check_requires_a_successful_health_response() {
        let ok = port_that_says(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n");
        let unknown = port_that_says(b"HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\n\r\n");
        let stopped =
            port_that_says(b"HTTP/1.1 503 Service Unavailable\r\ncontent-length: 0\r\n\r\n");
        for check in [
            HealthCheck::Http,
            HealthCheck::HttpReady,
            HealthCheck::AnyPort,
        ] {
            assert_eq!(check_health(&ok, check), Ok(()));
            assert!(check_health(&unknown, check).unwrap_err().contains("404"));
            let reason = check_health(&stopped, check).expect_err("stopped");
            assert!(reason.contains("503"), "{reason}");
        }
    }

    #[test]
    fn only_an_unspecified_protocol_accepts_a_rejection_as_a_sign_of_life() {
        let tls = port_that_says(&[0x15, 0x03, 0x01, 0x00, 0x02, 0x02, 0x46]);
        let other = port_that_says(b"OTHER PROTOCOL\n");
        for check in [HealthCheck::Http, HealthCheck::HttpReady, HealthCheck::Grpc] {
            assert!(check_health(&tls, check).is_err(), "{check:?}");
            assert!(check_health(&other, check).is_err(), "{check:?}");
        }
        let http = port_that_says(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n");
        assert!(check_health(&http, HealthCheck::Grpc).is_err());
        assert!(check_health(&tls, HealthCheck::AnyPort).is_ok());
        let closes = port_that_says(b"");
        assert_eq!(check_health(&closes, HealthCheck::AnyPort), Ok(()));
        assert!(check_health(&closes, HealthCheck::Http).is_err());
    }

    #[test]
    fn grpc_can_take_over_while_the_liveness_check_is_in_flight() {
        use crate::{GrpcServerOptions, RedDBGrpcServer, RedDBOptions, RedDBRuntime};

        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let address = listener.local_addr().unwrap().to_string();
        listener.set_nonblocking(true).unwrap();
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
        let auth = std::sync::Arc::new(crate::auth::store::AuthStore::new(Default::default()));
        let grpc = RedDBGrpcServer::with_options(runtime, GrpcServerOptions::default(), auth);
        let tasks = tokio::runtime::Runtime::new().unwrap();
        tasks.spawn(async move {
            let listener = tokio::net::TcpListener::from_std(listener).unwrap();
            let (rpc, _) = listener.accept().await.unwrap();
            // The temporary listener has stopped. Reject the second connection
            // before letting gRPC answer the first one.
            drop(listener.accept().await.unwrap());
            grpc.serve_on_with(listener.into_std().unwrap(), vec![rpc.into_std().unwrap()])
                .await
                .map_err(|error| error.to_string())
        });
        assert_eq!(check_health(&address, HealthCheck::Grpc), Ok(()));
        tasks.shutdown_background();
    }

    #[test]
    fn a_server_is_healthy_while_it_starts_and_when_it_runs() {
        use crate::{GrpcServerOptions, RedDBGrpcServer, RedDBOptions, RedDBRuntime};

        let listeners: Vec<TcpListener> = (0..2)
            .map(|_| TcpListener::bind("127.0.0.1:0").expect("bind"))
            .collect();
        let addresses: Vec<String> = listeners
            .iter()
            .map(|listener| listener.local_addr().expect("address").to_string())
            .collect();
        let starting: Vec<_> = listeners
            .iter()
            .map(|listener| super::super::starting_port::StartingPort::answer(listener).unwrap())
            .collect();
        let healthy = |when: &str| {
            for (address, checks) in addresses.iter().zip([
                [HealthCheck::Http, HealthCheck::AnyPort],
                [HealthCheck::Grpc, HealthCheck::AnyPort],
            ]) {
                for check in checks {
                    assert_eq!(check_health(address, check), Ok(()), "{when}, {check:?}");
                }
            }
        };
        healthy("starting");
        assert!(check_health(&addresses[0], HealthCheck::HttpReady).is_err());

        // A client that connected in the meantime is served afterwards.
        let mut early = TcpStream::connect(&addresses[0]).expect("connect");
        early
            .write_all(b"GET /health HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
            .expect("write");
        // Wait for the listener to accept the earlier connection.
        assert_eq!(check_health(&addresses[0], HealthCheck::Http), Ok(()));

        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        let http = crate::server::RedDBServer::new(runtime.clone());
        let auth = std::sync::Arc::new(crate::auth::store::AuthStore::new(Default::default()));
        let grpc = RedDBGrpcServer::with_options(runtime, GrpcServerOptions::default(), auth);
        let tasks = tokio::runtime::Runtime::new().expect("tokio");
        let mut kept = starting.into_iter().map(|port| port.finish());
        let mut listeners = listeners.into_iter();
        let (http_listener, grpc_listener) = (listeners.next().unwrap(), listeners.next().unwrap());
        let (http_kept, grpc_kept) = (kept.next().unwrap(), kept.next().unwrap());
        // The timed-out readiness request may still be queued as well.
        let early_address = early.local_addr().expect("early client address");
        assert!(http_kept
            .iter()
            .any(|stream| stream.peer_addr().ok() == Some(early_address)));
        tasks.spawn(super::super::serve_kept_connections(
            http.clone(),
            http_kept,
        ));
        let _http = http.serve_in_background_on(http_listener);
        tasks.spawn(async move {
            grpc.serve_on_with(grpc_listener, grpc_kept)
                .await
                .map_err(|error| error.to_string())
        });
        let mut answer = String::new();
        early
            .set_read_timeout(Some(Duration::from_secs(20)))
            .expect("timeout");
        early.read_to_string(&mut answer).expect("answer");
        assert!(answer.starts_with("HTTP/1.1 "), "{answer}");
        healthy("running");
        tasks.block_on(async {
            use crate::grpc::proto::{red_db_client::RedDbClient, Empty};
            let channel =
                tonic::transport::Endpoint::from_shared(format!("http://{}", addresses[1]))
                    .unwrap()
                    .connect()
                    .await
                    .unwrap();
            let mut client = RedDbClient::new(channel);
            let live = client
                .health(grpc_liveness_request())
                .await
                .unwrap()
                .into_inner();
            assert_eq!(live.state, "alive");
            assert!(live.healthy && live.checked_at_unix_ms > 0);
            let ordinary = client.health(Empty {}).await.unwrap().into_inner();
            assert!(matches!(
                ordinary.state.as_str(),
                "healthy" | "degraded" | "unhealthy"
            ));
            let ready = client
                .ready(grpc_liveness_request())
                .await
                .unwrap()
                .into_inner();
            assert_ne!(ready.state, "alive");
        });
        assert_eq!(check_health(&addresses[0], HealthCheck::HttpReady), Ok(()));
        tasks.shutdown_background();
    }
}
