pub(crate) mod detector;
pub(crate) mod router;

use std::sync::Arc;

use tokio::io;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;

pub(crate) use detector::Protocol;
use router::Router;

use crate::grpc::RedDBGrpcServer;
use crate::runtime::RedDBRuntime;
use crate::server::RedDBServer;

const GRPC_DEMUX_CHANNEL_DEPTH: usize = 128;

pub(crate) struct InProcessRouterConfig {
    pub listener: std::net::TcpListener,
    pub bind_addr: String,
    pub http_server: RedDBServer,
    pub grpc_server: RedDBGrpcServer,
    pub wire_runtime: Arc<RedDBRuntime>,
}

pub(crate) async fn serve_tcp_router(
    config: InProcessRouterConfig,
) -> Result<(), Box<dyn std::error::Error>> {
    let InProcessRouterConfig {
        listener,
        bind_addr,
        http_server,
        grpc_server,
        wire_runtime,
    } = config;

    listener.set_nonblocking(true)?;
    let listener = TcpListener::from_std(listener)?;
    tracing::info!(
        transport = "router",
        bind = %bind_addr,
        protocols = "grpc/http/wire",
        "in-process demux online"
    );

    let (grpc_tx, grpc_rx) = mpsc::channel::<TcpStream>(GRPC_DEMUX_CHANNEL_DEPTH);
    tokio::spawn(async move {
        if let Err(err) = grpc_server.serve_router_demux(grpc_rx).await {
            tracing::error!(transport = "router", err = %err, "in-process gRPC server exited");
        }
    });

    let router = Arc::new(Router::default_tcp());
    loop {
        let (stream, peer) = listener.accept().await?;
        configure_router_tcp_stream(&stream);
        let router = router.clone();
        let http_server = http_server.clone();
        let grpc_tx = grpc_tx.clone();
        let wire_runtime = wire_runtime.clone();
        let peer_str = peer.to_string();
        tokio::spawn(async move {
            if let Err(err) =
                dispatch_connection(stream, &router, http_server, grpc_tx, wire_runtime).await
            {
                tracing::warn!(
                    transport = "router",
                    peer = %peer_str,
                    err = %err,
                    "connection failed"
                );
            }
        });
    }
}

fn configure_router_tcp_stream(stream: &TcpStream) {
    let _ = stream.set_nodelay(true);
}

async fn dispatch_connection(
    stream: TcpStream,
    router: &Router,
    http_server: RedDBServer,
    grpc_tx: mpsc::Sender<TcpStream>,
    wire_runtime: Arc<RedDBRuntime>,
) -> io::Result<()> {
    match router.detect(&stream).await? {
        Protocol::Http => http_server.serve_edge_one(stream).await,
        Protocol::Grpc => {
            if grpc_tx.send(stream).await.is_err() {
                return Err(io::Error::other("in-process gRPC server unavailable"));
            }
        }
        Protocol::Wire => {
            crate::wire::redwire::listener::handle_router_connection(stream, wire_runtime).await?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::detector::HTTP_2_PREFACE;
    use super::router::Router;
    use super::Protocol;
    use tokio::io::AsyncWriteExt;
    use tokio::net::{TcpListener, TcpStream};

    async fn classify_opening_bytes(opening: &[u8]) -> Protocol {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");

        let opening = opening.to_vec();
        let client = tokio::spawn(async move {
            let mut stream = TcpStream::connect(addr).await.expect("connect");
            stream.write_all(&opening).await.expect("write");
            stream.flush().await.expect("flush");
            stream
        });

        let (server_stream, _peer) = listener.accept().await.expect("accept");
        let protocol = Router::default_tcp()
            .detect(&server_stream)
            .await
            .expect("detect");
        let _client = client.await.expect("client task");
        protocol
    }

    #[tokio::test]
    async fn demux_classifies_h2_preface_as_grpc() {
        assert_eq!(classify_opening_bytes(HTTP_2_PREFACE).await, Protocol::Grpc);
    }

    #[tokio::test]
    async fn demux_classifies_http_request_line_as_http() {
        assert_eq!(
            classify_opening_bytes(b"POST /query HTTP/1.1\r\n").await,
            Protocol::Http
        );
        assert_eq!(
            classify_opening_bytes(b"GET /health HTTP/1.1\r\n").await,
            Protocol::Http
        );
    }

    #[tokio::test]
    async fn demux_classifies_redwire_magic_as_wire() {
        assert_eq!(
            classify_opening_bytes(&[0xFE, 0x00, 0x01, 0x02]).await,
            Protocol::Wire
        );
    }

    #[tokio::test]
    async fn demux_falls_back_to_wire_for_unknown_binary() {
        assert_eq!(
            classify_opening_bytes(&[0x10, 0x00, 0x00, 0x00, 0x01, b'S', b'E', b'L']).await,
            Protocol::Wire
        );
    }

    #[tokio::test]
    async fn router_tcp_stream_enables_nodelay() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let client = tokio::spawn(async move { TcpStream::connect(addr).await.expect("connect") });
        let (server_stream, _peer) = listener.accept().await.expect("accept");
        super::configure_router_tcp_stream(&server_stream);
        assert!(
            server_stream.nodelay().expect("nodelay query"),
            "service router must enable TCP_NODELAY on accepted sockets"
        );
        let _client = client.await.expect("client");
    }
}
