use std::time::Duration;

use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use reddb_server::server::header_escape_guard::HeaderEscapeGuard;
use reddb_wire::redwire::{
    build_auth_response_anonymous_payload, build_auth_response_frame, build_client_hello_frame,
    build_query_frame, drain_next_frame, frame_to_bytes, Frame, MessageKind,
    MAX_KNOWN_MINOR_VERSION, REDWIRE_MAGIC,
};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{connect_async, MaybeTlsStream, WebSocketStream};

const TIMEOUT: Duration = Duration::from_secs(20);

type WsStream = WebSocketStream<MaybeTlsStream<TcpStream>>;

pub struct WsClient {
    ws: WsStream,
    buf: Vec<u8>,
}

impl WsClient {
    pub async fn connect(
        url: &str,
        origin: &str,
    ) -> Result<Self, tokio_tungstenite::tungstenite::Error> {
        let mut req = url.into_client_request().expect("client request");
        req.headers_mut().insert(
            "Origin",
            HeaderEscapeGuard::header_value(origin).expect("origin value"),
        );
        let (ws, _resp) = connect_async(req).await?;
        Ok(Self {
            ws,
            buf: Vec::new(),
        })
    }

    pub async fn connect_loopback(url: &str, port: u16) -> Self {
        let origin = format!("http://127.0.0.1:{port}");
        Self::connect(url, &origin)
            .await
            .expect("ws connects to loopback bridge")
    }

    async fn send_frame(&mut self, frame: &Frame) {
        self.ws
            .send(Message::Binary(Bytes::from(frame_to_bytes(frame))))
            .await
            .expect("send frame");
    }

    async fn next_frame(&mut self) -> Frame {
        loop {
            if let Some(frame) = drain_next_frame(&mut self.buf).expect("decode frame") {
                return frame;
            }
            let msg = timeout(TIMEOUT, self.ws.next())
                .await
                .expect("frame within budget")
                .expect("ws stream open")
                .expect("ws message");
            match msg {
                Message::Binary(bytes) => self.buf.extend_from_slice(&bytes),
                Message::Close(_) => panic!("ws closed before a full frame arrived"),
                _ => {}
            }
        }
    }

    pub async fn send_anonymous_hello(&mut self, client_id: &str) -> Frame {
        self.ws
            .send(Message::Binary(Bytes::from(vec![
                REDWIRE_MAGIC,
                MAX_KNOWN_MINOR_VERSION,
            ])))
            .await
            .expect("send preamble");
        self.send_frame(
            &build_client_hello_frame(1, ["anonymous"], 0, Some(client_id)).expect("hello frame"),
        )
        .await;
        self.next_frame().await
    }

    pub async fn anonymous_handshake_reply(&mut self, client_id: &str) -> Frame {
        let ack = self.send_anonymous_hello(client_id).await;
        assert_eq!(ack.kind, MessageKind::HelloAck, "expected HelloAck");
        self.send_frame(
            &build_auth_response_frame(2, build_auth_response_anonymous_payload())
                .expect("auth response frame"),
        )
        .await;
        self.next_frame().await
    }

    pub async fn query_ok(&mut self, id: u32, sql: &str) -> String {
        self.send_frame(&build_query_frame(id, sql).expect("query frame"))
            .await;
        let frame = self.next_frame().await;
        assert_eq!(
            frame.kind,
            MessageKind::Result,
            "query failed: {}",
            String::from_utf8_lossy(&frame.payload)
        );
        String::from_utf8_lossy(&frame.payload).into_owned()
    }

    pub async fn close(mut self) {
        let _ = self.ws.close(None).await;
    }
}
