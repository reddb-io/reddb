#![allow(dead_code)]

use std::net::SocketAddr;
use std::time::Duration;

use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use reddb_server::server::header_escape_guard::HeaderEscapeGuard;
use reddb_server::server::RedDBServer;
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_wire::redwire::{
    build_auth_response_anonymous_payload, build_auth_response_frame, build_client_hello_frame,
    drain_next_frame, frame_to_bytes, Frame, MessageKind, MAX_KNOWN_MINOR_VERSION, REDWIRE_MAGIC,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

pub const TIMEOUT: Duration = Duration::from_secs(20);

pub type WsStream = WebSocketStream<MaybeTlsStream<TcpStream>>;

pub fn file_server() -> (RedDBServer, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("temp dir");
    let path = dir.path().join("ui.rdb");
    let runtime =
        RedDBRuntime::with_options(RedDBOptions::persistent(path.to_str().expect("utf-8 path")))
            .expect("runtime opens file db");
    (RedDBServer::new(runtime), dir)
}

pub fn ws_request(
    url: &str,
    origin: &str,
) -> tokio_tungstenite::tungstenite::handshake::client::Request {
    let mut req = url.into_client_request().expect("client request");
    req.headers_mut().insert(
        "Origin",
        HeaderEscapeGuard::header_value(origin).expect("origin value"),
    );
    req
}

pub async fn send_frame(ws: &mut WsStream, frame: &Frame) {
    ws.send(Message::Binary(Bytes::from(frame_to_bytes(frame))))
        .await
        .expect("send frame");
}

pub async fn next_frame(ws: &mut WsStream, buf: &mut Vec<u8>) -> Frame {
    loop {
        if let Some(frame) = drain_next_frame(buf).expect("decode frame") {
            return frame;
        }
        let msg = timeout(TIMEOUT, ws.next())
            .await
            .expect("frame within budget")
            .expect("ws stream open")
            .expect("ws message");
        match msg {
            Message::Binary(bytes) => buf.extend_from_slice(&bytes),
            Message::Close(_) => panic!("ws closed before a full frame arrived"),
            _ => {}
        }
    }
}

pub async fn handshake_without_token(ws: &mut WsStream, buf: &mut Vec<u8>, client: &str) -> Frame {
    ws.send(Message::Binary(Bytes::from(vec![
        REDWIRE_MAGIC,
        MAX_KNOWN_MINOR_VERSION,
    ])))
    .await
    .expect("send preamble");

    send_frame(
        ws,
        &build_client_hello_frame(1, ["anonymous"], 0, Some(client)).expect("hello frame"),
    )
    .await;
    let ack = next_frame(ws, buf).await;
    assert_eq!(ack.kind, MessageKind::HelloAck, "expected HelloAck");

    send_frame(
        ws,
        &build_auth_response_frame(2, build_auth_response_anonymous_payload())
            .expect("auth response frame"),
    )
    .await;
    next_frame(ws, buf).await
}

pub async fn anonymous_handshake(ws: &mut WsStream, buf: &mut Vec<u8>) {
    let ok = handshake_without_token(ws, buf, "ui-bridge-e2e").await;
    assert_eq!(
        ok.kind,
        MessageKind::AuthOk,
        "anonymous handshake should AuthOk: {}",
        String::from_utf8_lossy(&ok.payload)
    );
}

pub async fn http_get(addr: SocketAddr, path: &str) -> String {
    let mut stream = TcpStream::connect(addr).await.expect("connect http");
    let request = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    stream
        .write_all(request.as_bytes())
        .await
        .expect("write GET");
    let mut raw = Vec::new();
    timeout(TIMEOUT, stream.read_to_end(&mut raw))
        .await
        .expect("read within budget")
        .expect("read response");
    String::from_utf8_lossy(&raw).into_owned()
}
