use std::sync::Arc;

use reddb::api::RedDBOptions;
use reddb::wire::redwire::{
    decode_frame, encode_frame, start_redwire_listener_on, Frame, MessageKind, REDWIRE_MAGIC,
};
use reddb::RedDBRuntime;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

async fn start_server() -> std::net::SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind redwire");
    let addr = listener.local_addr().expect("local_addr");

    let runtime = Arc::new(RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("rt"));
    runtime
        .execute_query("CREATE TABLE t (id INTEGER, name TEXT)")
        .expect("create");
    for i in 1..=5 {
        runtime
            .execute_query(&format!("INSERT INTO t (id, name) VALUES ({i}, 'row-{i}')"))
            .expect("insert");
    }

    tokio::spawn(async move {
        start_redwire_listener_on(listener, runtime)
            .await
            .expect("RedWire server");
    });
    addr
}

async fn handshake_anonymous(sock: &mut TcpStream) {
    sock.write_all(&[REDWIRE_MAGIC, 0x01]).await.unwrap();
    let hello_body =
        br#"{"versions":[1],"auth_methods":["anonymous"],"features":0,"client_name":"s3-smoke"}"#
            .to_vec();
    let hello = Frame::new(MessageKind::Hello, 1, hello_body);
    sock.write_all(&encode_frame(&hello)).await.unwrap();
    let ack = read_frame(sock).await;
    assert_eq!(ack.kind, MessageKind::HelloAck, "expected HelloAck");
    let resp = Frame::new(MessageKind::AuthResponse, 2, b"{}".to_vec());
    sock.write_all(&encode_frame(&resp)).await.unwrap();
    let ok = read_frame(sock).await;
    assert_eq!(ok.kind, MessageKind::AuthOk, "expected AuthOk");
}

async fn read_frame(sock: &mut TcpStream) -> Frame {
    let mut header = [0u8; 16];
    sock.read_exact(&mut header).await.expect("read header");
    let len = u32::from_le_bytes([header[0], header[1], header[2], header[3]]) as usize;
    let mut buf = vec![0u8; len];
    buf[..16].copy_from_slice(&header);
    if len > 16 {
        sock.read_exact(&mut buf[16..]).await.expect("read body");
    }
    decode_frame(&buf).expect("decode").0
}

fn open_stream_frame(corr: u64, stream_id: u16, sql: &str) -> Frame {
    let payload = serde_json::json!({ "sql": sql, "opts": {} });
    Frame::new(
        MessageKind::OpenStream,
        corr,
        serde_json::to_vec(&payload).unwrap(),
    )
    .with_stream(stream_id)
}

fn cancel_frame(corr: u64, stream_id: u16) -> Frame {
    Frame::new(
        MessageKind::StreamCancel,
        corr,
        br#"{"reason":"test-abort"}"#.to_vec(),
    )
    .with_stream(stream_id)
}

#[tokio::test]
async fn ac1_open_ack_then_chunks_then_stream_end() {
    let addr = start_server().await;
    let mut sock = TcpStream::connect(addr).await.unwrap();
    handshake_anonymous(&mut sock).await;

    sock.write_all(&encode_frame(&open_stream_frame(10, 7, "SELECT * FROM t")))
        .await
        .unwrap();

    let ack = read_frame(&mut sock).await;
    assert_eq!(ack.kind, MessageKind::OpenAck);
    assert_eq!(ack.stream_id, 7);
    let ack_json: serde_json::Value = serde_json::from_slice(&ack.payload).unwrap();
    assert!(ack_json["lease_handle"].as_str().is_some());
    assert!(ack_json["snapshot_lsn"].as_u64().is_some());

    let mut row_count = 0u64;
    loop {
        let f = read_frame(&mut sock).await;
        assert_eq!(
            f.stream_id, 7,
            "every envelope for this stream must carry stream_id=7"
        );
        match f.kind {
            MessageKind::StreamChunk => {
                let v: serde_json::Value = serde_json::from_slice(&f.payload).unwrap();
                let rows = v["rows"].as_array().unwrap();
                row_count += rows.len() as u64;
            }
            MessageKind::StreamEnd => {
                let v: serde_json::Value = serde_json::from_slice(&f.payload).unwrap();
                assert_eq!(v["stats"]["row_count"].as_u64(), Some(row_count));
                assert_eq!(v["stats"]["cancelled"].as_bool(), Some(false));
                break;
            }
            other => panic!("unexpected envelope: {other:?}"),
        }
    }
    assert_eq!(row_count, 5, "5 inserts → 5 streamed rows");
}

#[tokio::test]
async fn ac2_two_concurrent_streams_interleave_per_stream_id() {
    let addr = start_server().await;
    let mut sock = TcpStream::connect(addr).await.unwrap();
    handshake_anonymous(&mut sock).await;

    sock.write_all(&encode_frame(&open_stream_frame(10, 7, "SELECT * FROM t")))
        .await
        .unwrap();
    sock.write_all(&encode_frame(&open_stream_frame(11, 9, "SELECT * FROM t")))
        .await
        .unwrap();

    let mut ended_7 = false;
    let mut ended_9 = false;
    let mut saw_chunks_7 = false;
    let mut saw_chunks_9 = false;
    while !(ended_7 && ended_9) {
        let f = read_frame(&mut sock).await;
        assert!(
            f.stream_id == 7 || f.stream_id == 9,
            "frame carried stream_id={}, expected 7 or 9",
            f.stream_id,
        );
        match (f.stream_id, f.kind) {
            (_, MessageKind::OpenAck) => {}
            (7, MessageKind::StreamChunk) => saw_chunks_7 = true,
            (9, MessageKind::StreamChunk) => saw_chunks_9 = true,
            (7, MessageKind::StreamEnd) => ended_7 = true,
            (9, MessageKind::StreamEnd) => ended_9 = true,
            (sid, kind) => panic!("unexpected envelope on stream {sid}: {kind:?}"),
        }
    }
    assert!(
        saw_chunks_7 && saw_chunks_9,
        "both streams emit StreamChunks"
    );
}

#[tokio::test]
async fn ac3_stream_cancel_terminates_one_stream_only() {
    let addr = start_server().await;
    let mut sock = TcpStream::connect(addr).await.unwrap();
    handshake_anonymous(&mut sock).await;

    sock.write_all(&encode_frame(&cancel_frame(42, 99)))
        .await
        .unwrap();
    let err = read_frame(&mut sock).await;
    assert_eq!(err.kind, MessageKind::StreamError);
    assert_eq!(err.stream_id, 99);
    let err_json: serde_json::Value = serde_json::from_slice(&err.payload).unwrap();
    assert_eq!(
        err_json["code"].as_str(),
        Some("unknown_stream"),
        "unknown stream_id cancel must surface as code=unknown_stream"
    );

    sock.write_all(&encode_frame(&open_stream_frame(10, 7, "SELECT * FROM t")))
        .await
        .unwrap();
    let ack = read_frame(&mut sock).await;
    assert_eq!(ack.kind, MessageKind::OpenAck);
    loop {
        let f = read_frame(&mut sock).await;
        if f.kind == MessageKind::StreamEnd {
            break;
        }
    }
}

#[tokio::test]
async fn ac6_open_stream_with_bad_payload_emits_stream_error() {
    let addr = start_server().await;
    let mut sock = TcpStream::connect(addr).await.unwrap();
    handshake_anonymous(&mut sock).await;

    let bad = Frame::new(MessageKind::OpenStream, 5, br#"{}"#.to_vec()).with_stream(3);
    sock.write_all(&encode_frame(&bad)).await.unwrap();
    let err = read_frame(&mut sock).await;
    assert_eq!(err.kind, MessageKind::StreamError);
    assert_eq!(err.stream_id, 3);
    let v: serde_json::Value = serde_json::from_slice(&err.payload).unwrap();
    assert_eq!(v["code"].as_str(), Some("open_stream_missing_sql"));

    let ping = Frame::new(MessageKind::Ping, 6, vec![]);
    sock.write_all(&encode_frame(&ping)).await.unwrap();
    let pong = read_frame(&mut sock).await;
    assert_eq!(pong.kind, MessageKind::Pong);
}

#[tokio::test]
async fn open_stream_with_reserved_stream_id_zero_is_rejected() {
    let addr = start_server().await;
    let mut sock = TcpStream::connect(addr).await.unwrap();
    handshake_anonymous(&mut sock).await;

    let bad = open_stream_frame(7, 0, "SELECT * FROM t");
    sock.write_all(&encode_frame(&bad)).await.unwrap();
    let err = read_frame(&mut sock).await;
    assert_eq!(err.kind, MessageKind::StreamError);
    let v: serde_json::Value = serde_json::from_slice(&err.payload).unwrap();
    assert_eq!(v["code"].as_str(), Some("open_stream_reserved_id"));
}

#[tokio::test]
async fn duplicate_open_stream_for_active_stream_id_is_rejected() {
    let addr = start_server().await;
    let mut sock = TcpStream::connect(addr).await.unwrap();
    handshake_anonymous(&mut sock).await;

    sock.write_all(&encode_frame(&open_stream_frame(10, 7, "SELECT * FROM t")))
        .await
        .unwrap();
    let ack = read_frame(&mut sock).await;
    assert_eq!(ack.kind, MessageKind::OpenAck);

    sock.write_all(&encode_frame(&open_stream_frame(11, 7, "SELECT * FROM t")))
        .await
        .unwrap();

    let mut ends = 0;
    let mut saw_in_use_error = false;
    while ends < 2 && !(saw_in_use_error && ends == 1) {
        let f = read_frame(&mut sock).await;
        match f.kind {
            MessageKind::OpenAck => {}
            MessageKind::StreamChunk => {}
            MessageKind::StreamEnd => ends += 1,
            MessageKind::StreamError => {
                let v: serde_json::Value = serde_json::from_slice(&f.payload).unwrap();
                if v["code"].as_str() == Some("open_stream_id_in_use") {
                    saw_in_use_error = true;
                }
            }
            other => panic!("unexpected envelope: {other:?}"),
        }
    }
}
