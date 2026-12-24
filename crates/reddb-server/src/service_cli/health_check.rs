//! `red health`: does the server behind a port still answer? A port accepts
//! connections even when the server hangs, so the check asks a question.

use std::io::{ErrorKind, Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::time::{Duration, Instant};

/// Docker gives its check 3 seconds in our image.
const LIMIT: Duration = Duration::from_secs(2);
const LIVE: &str = "/health/live";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HealthCheck {
    /// `GET /health/live`.
    Http,
    /// `GET /health/ready`: also unhealthy while the server starts, or while
    /// it can't serve requests for another reason.
    HttpReady,
    /// The gRPC call `Health`.
    Grpc,
    /// A port of any kind, also RedWire or PostgreSQL. One that doesn't speak
    /// HTTP answers the question by refusing it.
    AnyPort,
}

/// `Err` says why the server counts as unhealthy.
pub fn check_health(target: &str, check: HealthCheck) -> Result<(), String> {
    match check {
        HealthCheck::Http => ask_http(target, LIVE, LIMIT, false),
        HealthCheck::HttpReady => ask_http(target, "/health/ready", LIMIT, false),
        HealthCheck::AnyPort => ask_http(target, LIVE, LIMIT, true),
        // A server that is still starting, or whose port wants TLS, can't
        // answer the call, but it answers the plain question.
        HealthCheck::Grpc => {
            ask_grpc(target, LIMIT / 2).or_else(|_| ask_http(target, LIVE, LIMIT / 2, false))
        }
    }
}

fn ask_http(target: &str, path: &str, limit: Duration, may_close: bool) -> Result<(), String> {
    let deadline = Instant::now() + limit;
    let addresses = target
        .to_socket_addrs()
        .map_err(|error| format!("unknown address: {error}"))?;
    let mut last = "unknown address".to_string();
    for address in addresses {
        let answer = TcpStream::connect_timeout(&address, left(deadline))
            .map_err(|error| format!("no connection: {error}"))
            .and_then(|stream| ask_http_on(stream, target, path, deadline, may_close));
        match answer {
            Ok(()) => return Ok(()),
            Err(reason) => last = reason,
        }
    }
    Err(last)
}

/// Zero isn't allowed as a time limit.
fn left(deadline: Instant) -> Duration {
    deadline
        .saturating_duration_since(Instant::now())
        .max(Duration::from_millis(1))
}

fn ask_http_on(
    mut stream: TcpStream,
    target: &str,
    path: &str,
    deadline: Instant,
    may_close: bool,
) -> Result<(), String> {
    let question = format!("GET {path} HTTP/1.1\r\nHost: {target}\r\nConnection: close\r\n\r\n");
    let closed = || {
        may_close
            .then_some(())
            .ok_or_else(|| "it closed the connection without an answer".to_string())
    };
    let _ = stream.set_write_timeout(Some(left(deadline)));
    if stream.write_all(question.as_bytes()).is_err() {
        return closed();
    }
    // `HTTP/1.1 200`
    let mut start = [0u8; 12];
    let mut filled = 0;
    while filled < start.len() {
        let _ = stream.set_read_timeout(Some(left(deadline)));
        match stream.read(&mut start[filled..]) {
            Ok(0) => break,
            Ok(read) => filled += read,
            Err(error) if error.kind() == ErrorKind::Interrupted => {}
            Err(error) if matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {
                return Err(format!("no answer within {} s", LIMIT.as_secs()));
            }
            Err(_) => break,
        }
        if !b"HTTP/1.".starts_with(&start[..filled.min(7)]) {
            // Another protocol, such as TLS. The server reacts.
            return Ok(());
        }
    }
    if filled == 0 {
        return closed();
    }
    let status = std::str::from_utf8(&start[9..]).unwrap_or_default();
    if status.starts_with('5') || filled < start.len() {
        return Err(format!("it answered {}", status.trim_matches('\0')));
    }
    Ok(())
}

fn ask_grpc(target: &str, limit: Duration) -> Result<(), String> {
    use crate::grpc::proto::{red_db_client::RedDbClient, Empty};

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| error.to_string())?;
    let call = async {
        let channel = tonic::transport::Endpoint::from_shared(format!("http://{target}"))
            .map_err(|error| error.to_string())?
            .connect()
            .await
            .map_err(|error| error.to_string())?;
        match RedDbClient::new(channel).health(Empty {}).await {
            Ok(_) => Ok(()),
            // An error of the connection has a source, one that the server
            // sent has none. A witness, for example, doesn't know the call.
            Err(status) if std::error::Error::source(&status).is_none() => Ok(()),
            Err(status) => Err(status.to_string()),
        }
    };
    let answer = runtime.block_on(async { tokio::time::timeout(limit, call).await });
    // Looking up a name may still occupy a thread of the runtime.
    runtime.shutdown_background();
    answer.unwrap_or_else(|_| Err("no answer".to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;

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
    fn only_an_error_of_the_server_makes_an_http_answer_unhealthy() {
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
            assert_eq!(check_health(&unknown, check), Ok(()));
            let reason = check_health(&stopped, check).expect_err("stopped");
            assert!(reason.contains("503"), "{reason}");
        }
    }

    /// A TLS port answers plain text with an alert. RedWire and PostgreSQL
    /// close the connection.
    #[test]
    fn a_port_with_another_protocol_is_healthy_when_it_reacts() {
        let tls = port_that_says(&[0x15, 0x03, 0x01, 0x00, 0x02, 0x02, 0x46]);
        for check in ALL {
            assert_eq!(check_health(&tls, check), Ok(()), "{check:?}");
        }
        let closes = port_that_says(b"");
        assert_eq!(check_health(&closes, HealthCheck::AnyPort), Ok(()));
        assert!(check_health(&closes, HealthCheck::Http).is_err());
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
        assert_eq!(check_health(&addresses[0], HealthCheck::HttpReady), Ok(()));
        tasks.shutdown_background();
    }
}
