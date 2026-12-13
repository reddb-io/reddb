//! End-to-end RedWire input-stream lifecycle (issue #764 / PRD #759 S5).

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use reddb::api::RedDBOptions;
use reddb::wire::redwire::{
    decode_frame, encode_frame, start_redwire_listener, Frame, MessageKind, RedWireConfig,
    REDWIRE_MAGIC,
};
use reddb::RedDBRuntime;
use serde_json::{json, Value as JsonValue};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::support::{exec, in_memory_runtime};

async fn start_server() -> (SocketAddr, Arc<RedDBRuntime>) {
    start_server_with_runtime(Arc::new(in_memory_runtime())).await
}

async fn start_server_with_runtime(runtime: Arc<RedDBRuntime>) -> (SocketAddr, Arc<RedDBRuntime>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind redwire");
    let addr = listener.local_addr().expect("local_addr");
    drop(listener);
    exec(&runtime, "CREATE TABLE sink (id INTEGER, name TEXT)");
    let cfg = RedWireConfig {
        bind_addr: addr.to_string(),
        auth_store: None,
        oauth: None,
    };
    let rt = Arc::clone(&runtime);
    tokio::spawn(async move {
        let _ = start_redwire_listener(cfg, rt).await;
    });
    tokio::time::sleep(Duration::from_millis(80)).await;
    (addr, runtime)
}

async fn send(sock: &mut TcpStream, frame: &Frame) {
    sock.write_all(&encode_frame(frame))
        .await
        .expect("write frame");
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

async fn connect_anon(addr: SocketAddr) -> TcpStream {
    let mut sock = TcpStream::connect(addr).await.expect("connect");
    sock.write_all(&[REDWIRE_MAGIC, 0x01])
        .await
        .expect("preface");
    send(
        &mut sock,
        &Frame::new(
            MessageKind::Hello,
            1,
            br#"{"versions":[1],"auth_methods":["anonymous"],"features":0,"client_name":"s5-smoke"}"#.to_vec(),
        ),
    )
    .await;
    assert_eq!(read_frame(&mut sock).await.kind, MessageKind::HelloAck);
    send(
        &mut sock,
        &Frame::new(MessageKind::AuthResponse, 2, b"{}".to_vec()),
    )
    .await;
    assert_eq!(read_frame(&mut sock).await.kind, MessageKind::AuthOk);
    sock
}

fn open_input_frame(corr: u64, stream_id: u16) -> Frame {
    let payload = json!({ "direction": "in", "target": "sink", "columns": ["id", "name"] });
    Frame::new(
        MessageKind::OpenStream,
        corr,
        serde_json::to_vec(&payload).expect("json"),
    )
    .with_stream(stream_id)
}

fn chunk_frame(corr: u64, stream_id: u16, seq: u64, rows: JsonValue, terminal: bool) -> Frame {
    let payload = json!({ "seq": seq, "rows": rows, "terminal": terminal });
    Frame::new(
        MessageKind::StreamChunk,
        corr,
        serde_json::to_vec(&payload).expect("json"),
    )
    .with_stream(stream_id)
}

fn open_output_frame(corr: u64, stream_id: u16, sql: &str) -> Frame {
    let payload = json!({ "sql": sql, "opts": {} });
    Frame::new(
        MessageKind::OpenStream,
        corr,
        serde_json::to_vec(&payload).expect("json"),
    )
    .with_stream(stream_id)
}

fn frame_json(frame: &Frame) -> JsonValue {
    serde_json::from_slice(&frame.payload).expect("frame JSON")
}

#[tokio::test]
async fn streams_check_their_own_connections_transaction() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let (addr, runtime) = start_server().await;
        let mut txn = connect_anon(addr).await;
        send(
            &mut txn,
            &reddb_wire::redwire::build_query_frame(3, "BEGIN").expect("BEGIN"),
        )
        .await;
        assert_eq!(read_frame(&mut txn).await.kind, MessageKind::Result);

        for frame in [
            open_input_frame(4, 7),
            open_output_frame(5, 9, "SELECT * FROM sink"),
        ] {
            send(&mut txn, &frame).await;
            let err = read_frame(&mut txn).await;
            assert_eq!(
                (err.kind, err.stream_id),
                (MessageKind::StreamError, frame.stream_id)
            );
            assert_eq!(
                frame_json(&err)["code"],
                "stream_in_transaction_unsupported"
            );
        }

        // A transaction on another connection cannot disable autocommit streams.
        let mut obs = connect_anon(addr).await;
        send(&mut obs, &open_input_frame(6, 7)).await;
        assert_eq!(read_frame(&mut obs).await.kind, MessageKind::OpenAck);
        send(
            &mut obs,
            &chunk_frame(6, 7, 0, json!([{"id":1,"name":"committed"}]), true),
        )
        .await;
        assert_eq!(read_frame(&mut obs).await.kind, MessageKind::StreamEnd);
        assert_eq!(exec(&runtime, "SELECT * FROM sink").result.records.len(), 1);

        send(&mut obs, &open_output_frame(7, 9, "SELECT * FROM sink")).await;
        assert_eq!(read_frame(&mut obs).await.kind, MessageKind::OpenAck);
        let chunk = read_frame(&mut obs).await;
        assert_eq!(chunk.kind, MessageKind::StreamChunk);
        assert_eq!(
            frame_json(&chunk)["rows"].as_array().expect("rows").len(),
            1
        );
        assert_eq!(read_frame(&mut obs).await.kind, MessageKind::StreamEnd);

        // Reverse ordering (open stream -> BEGIN -> chunk) must also reject the chunk.
        send(&mut obs, &open_input_frame(8, 11)).await;
        assert_eq!(read_frame(&mut obs).await.kind, MessageKind::OpenAck);
        send(
            &mut obs,
            &reddb_wire::redwire::build_query_frame(9, "BEGIN").expect("BEGIN"),
        )
        .await;
        assert_eq!(read_frame(&mut obs).await.kind, MessageKind::Result);
        send(
            &mut obs,
            &chunk_frame(8, 11, 0, json!([{"id":2,"name":"uncommitted"}]), true),
        )
        .await;
        let err = read_frame(&mut obs).await;
        assert_eq!(err.kind, MessageKind::StreamError);
        assert_eq!(
            frame_json(&err)["code"],
            "stream_in_transaction_unsupported"
        );
        assert_eq!(exec(&runtime, "SELECT * FROM sink").result.records.len(), 1);

        send(
            &mut txn,
            &reddb_wire::redwire::build_query_frame(8, "ROLLBACK").expect("ROLLBACK"),
        )
        .await;
        assert_eq!(read_frame(&mut txn).await.kind, MessageKind::Result);
    })
    .await
    .expect("stream transaction test deadline");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn disconnect_with_backpressured_output_stream_rolls_back_the_session() {
    use reddb::health::HealthProvider;
    use reddb::{EntityId, UnifiedEntity};
    use reddb_types::Value;

    tokio::time::timeout(Duration::from_secs(30), async {
        let dir = tempfile::tempdir().expect("stream directory");
        let options = RedDBOptions::persistent(dir.path().join("stream.rdb"))
            .with_storage_profile(reddb::storage::StorageProfileSelection {
                deploy_profile: reddb::storage::DeployProfile::Embedded,
                packaging: reddb::storage::StoragePackaging::OperationalDirectory,
                replica_count: 0,
                managed_backup: false,
                wal_retention: false,
            })
            .expect("paged stream store");
        let runtime = Arc::new(RedDBRuntime::with_options(options).expect("stream runtime"));
        let auth = Arc::new(
            reddb::auth::AuthStore::with_vault_passphrase(
                reddb::auth::AuthConfig {
                    vault_enabled: true,
                    ..reddb::auth::AuthConfig::default()
                },
                runtime.db().store().pager().expect("stream pager").clone(),
                "synthetic-stream-password",
            )
            .expect("unsealed stream vault"),
        );
        auth.ensure_vault_secret_key();
        runtime.set_auth_store(auth);
        let (addr, runtime) = start_server_with_runtime(runtime).await;
        exec(&runtime, "SET SECRET token = 'original'");
        let store = runtime.db().store();
        let payload = "x".repeat(32_768);
        for id in 0..1024_i64 {
            store
                .insert_auto(
                    "sink",
                    UnifiedEntity::table_row(
                        EntityId::new(0),
                        "sink",
                        u64::try_from(id).expect("positive ID"),
                        vec![Value::Integer(id), Value::text(payload.clone())],
                    ),
                )
                .expect("stream row");
        }
        let mut sock = connect_anon(addr).await;
        for frame in [
            open_output_frame(
                20,
                7,
                "SELECT * FROM sink WHERE $secrets.default.token = 'original'",
            ),
            reddb_wire::redwire::build_query_frame(21, "BEGIN").expect("BEGIN"),
            reddb_wire::redwire::build_query_frame(22, "SET SECRET token = 'abandoned'")
                .expect("pending write"),
        ] {
            send(&mut sock, &frame).await;
        }
        let mut txn_results = 0;
        while txn_results < 2 {
            let f = read_frame(&mut sock).await;
            if matches!(f.correlation_id, 21 | 22) {
                assert_eq!(f.kind, MessageKind::Result);
                txn_results += 1;
            }
        }
        assert_eq!(
            runtime
                .health()
                .diagnostics
                .get("runtime.active_connections"),
            Some(&"2".to_string())
        );
        drop(sock);
        while runtime
            .health()
            .diagnostics
            .get("runtime.active_connections")
            != Some(&"0".to_string())
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            exec(&runtime, "VAULT REVEAL red.vault.token")
                .result
                .records[0]
                .get("value"),
            Some(&Value::text("original"))
        );
        assert_eq!(
            exec(&runtime, "VAULT HISTORY red.vault.token")
                .result
                .records
                .len(),
            1
        );

        let mut reused = reddb_client::redwire::RedWireClient::connect(
            reddb_client::redwire::ConnectOptions::new(addr.ip().to_string(), addr.port())
                .with_auth(reddb_client::redwire::Auth::Anonymous),
        )
        .await
        .expect("reused session");
        reused.query("BEGIN").await.expect("fresh txn");
        let revealed = reused
            .query("VAULT REVEAL red.vault.token")
            .await
            .expect("recycled ID");
        assert_eq!(
            revealed.rows[0]
                .iter()
                .find(|(n, _)| n == "value")
                .map(|(_, v)| v),
            Some(&reddb_client::ValueOut::String("original".into()))
        );
        reused.query("COMMIT").await.expect("empty commit");
        reused.close().await.expect("close");
    })
    .await
    .expect("backpressured stream disconnect deadline");
}

#[tokio::test]
async fn ac1_open_input_write_chunks_then_stream_end() {
    let (addr, runtime) = start_server().await;
    let mut sock = connect_anon(addr).await;
    send(&mut sock, &open_input_frame(10, 7)).await;
    let ack = read_frame(&mut sock).await;
    assert_eq!((ack.kind, ack.stream_id), (MessageKind::OpenAck, 7));

    for (seq, rows, term) in [
        (0, json!([{"id":1,"name":"a"},{"id":2,"name":"b"}]), false),
        (1, json!([{"id":3,"name":"c"}]), false),
        (2, json!([{"id":4,"name":"d"}]), true),
    ] {
        send(&mut sock, &chunk_frame(10, 7, seq, rows, term)).await;
    }
    let end = read_frame(&mut sock).await;
    assert_eq!((end.kind, end.stream_id), (MessageKind::StreamEnd, 7));
    let v = frame_json(&end);
    assert_eq!(v["stats"]["row_count"].as_u64(), Some(4));
    assert_eq!(v["stats"]["chunk_count"].as_u64(), Some(3));
    assert_eq!(v["stats"]["cancelled"].as_bool(), Some(false));
    assert!(
        v["stats"]["committed_rid"].as_u64().expect("committed")
            >= v["stats"]["snapshot_lsn"].as_u64().expect("snap")
    );
    assert_eq!(
        exec(&runtime, "SELECT name FROM sink ORDER BY id ASC")
            .result
            .records
            .len(),
        4
    );
}

#[tokio::test]
async fn ac2_input_and_output_stream_coexist() {
    let (addr, runtime) = start_server().await;
    for i in 1..=3 {
        exec(
            &runtime,
            &format!("INSERT INTO sink (id, name) VALUES ({i}, 'seed-{i}')"),
        );
    }
    let mut sock = connect_anon(addr).await;
    send(&mut sock, &open_output_frame(20, 9, "SELECT * FROM sink")).await;
    send(&mut sock, &open_input_frame(21, 7)).await;
    send(
        &mut sock,
        &chunk_frame(21, 7, 0, json!([{"id":100,"name":"in"}]), true),
    )
    .await;

    let (mut input_ended, mut output_ended, mut saw_output_chunk) = (false, false, false);
    while !(input_ended && output_ended) {
        let f = read_frame(&mut sock).await;
        assert!(
            f.stream_id == 7 || f.stream_id == 9,
            "unexpected stream_id {}",
            f.stream_id
        );
        match (f.stream_id, f.kind) {
            (_, MessageKind::OpenAck) => {}
            (9, MessageKind::StreamChunk) => saw_output_chunk = true,
            (9, MessageKind::StreamEnd) => output_ended = true,
            (7, MessageKind::StreamEnd) => input_ended = true,
            (sid, kind) => panic!("unexpected envelope on stream {sid}: {kind:?}"),
        }
    }
    assert!(saw_output_chunk);
    assert_eq!(
        exec(&runtime, "SELECT id FROM sink WHERE id = 100")
            .result
            .records
            .len(),
        1
    );
}

#[tokio::test]
async fn ac3_error_on_chunk_emits_one_stream_error_prior_durable() {
    let (addr, runtime) = start_server().await;
    let mut sock = connect_anon(addr).await;
    send(&mut sock, &open_input_frame(10, 7)).await;
    assert_eq!(read_frame(&mut sock).await.kind, MessageKind::OpenAck);

    send(
        &mut sock,
        &chunk_frame(10, 7, 0, json!([{"id":1,"name":"ok"}]), false),
    )
    .await;
    send(&mut sock, &chunk_frame(10, 7, 1, json!([42]), false)).await;

    let err = read_frame(&mut sock).await;
    assert_eq!((err.kind, err.stream_id), (MessageKind::StreamError, 7));
    let v = frame_json(&err);
    assert_eq!(v["code"].as_str(), Some("invalid_row"));
    assert!(v["recoverable_rid"].as_u64().is_some());
    assert_eq!(
        exec(&runtime, "SELECT name FROM sink WHERE id = 1")
            .result
            .records
            .len(),
        1
    );

    send(&mut sock, &Frame::new(MessageKind::Ping, 99, vec![])).await;
    assert_eq!(read_frame(&mut sock).await.kind, MessageKind::Pong);
}

#[tokio::test]
async fn ac4_stream_cancel_keeps_prior_chunks_durable() {
    let (addr, runtime) = start_server().await;
    let mut sock = connect_anon(addr).await;
    send(&mut sock, &open_input_frame(10, 7)).await;
    assert_eq!(read_frame(&mut sock).await.kind, MessageKind::OpenAck);

    send(
        &mut sock,
        &chunk_frame(10, 7, 0, json!([{"id":7,"name":"kept"}]), false),
    )
    .await;
    send(
        &mut sock,
        &Frame::new(
            MessageKind::StreamCancel,
            11,
            br#"{"reason":"client-abort"}"#.to_vec(),
        )
        .with_stream(7),
    )
    .await;

    let end = read_frame(&mut sock).await;
    assert_eq!((end.kind, end.stream_id), (MessageKind::StreamEnd, 7));
    let v = frame_json(&end);
    assert_eq!(v["stats"]["cancelled"].as_bool(), Some(true));
    assert_eq!(v["stats"]["row_count"].as_u64(), Some(1));
    assert_eq!(
        exec(&runtime, "SELECT name FROM sink WHERE id = 7")
            .result
            .records
            .len(),
        1
    );
}
