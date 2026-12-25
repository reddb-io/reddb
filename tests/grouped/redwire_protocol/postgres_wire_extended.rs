use std::net::SocketAddr;
use std::sync::Arc;

use reddb::api::RedDBOptions;
use reddb::wire::postgres::{start_pg_wire_listener_on, PgOid, PgWireConfig};
use reddb::RedDBRuntime;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

#[tokio::test]
async fn postgres_extended_query_binds_and_returns_rows() {
    let (addr, _server) = start_server().await;
    let mut stream = TcpStream::connect(addr).await.expect("connect pg wire");

    write_startup(&mut stream).await;
    read_until_ready(&mut stream).await;

    write_frontend_frame(
        &mut stream,
        b'P',
        parse_body("", "SELECT $1::int", &[PgOid::Int4.as_u32()]),
    )
    .await;
    write_frontend_frame(
        &mut stream,
        b'B',
        bind_body("", "", &[0], &[Some(b"42".as_slice())], &[]),
    )
    .await;
    write_frontend_frame(&mut stream, b'D', describe_body(b'P', "")).await;
    write_frontend_frame(&mut stream, b'E', execute_body("", 0)).await;
    write_frontend_frame(&mut stream, b'S', Vec::new()).await;

    let frames = read_until_ready(&mut stream).await;
    assert_eq!(
        frames.iter().map(|(tag, _)| *tag).collect::<Vec<_>>(),
        b"12TDCZ"
    );
    let cells = decode_data_row(&frames[3].1);
    assert_eq!(cells.len(), 1);
    assert_eq!(cells[0].as_deref(), Some(b"42".as_slice()));
    assert_eq!(decode_command_complete(&frames[4].1), "SELECT 1");

    write_frontend_frame(&mut stream, b'X', Vec::new()).await;
}

#[tokio::test]
async fn postgres_insert_on_conflict_do_select_returns_row_and_insert_tag() {
    let (addr, _server) = start_server().await;
    let mut stream = TcpStream::connect(addr).await.expect("connect pg wire");
    write_startup(&mut stream).await;
    read_until_ready(&mut stream).await;

    write_frontend_frame(
        &mut stream,
        b'Q',
        query_body("CREATE TABLE pg_accounts (id INT PRIMARY KEY, email TEXT UNIQUE)"),
    )
    .await;
    read_until_ready(&mut stream).await;

    write_frontend_frame(
        &mut stream,
        b'Q',
        query_body(
            "INSERT INTO pg_accounts (id, email) VALUES (1, 'ada') \
                    ON CONFLICT (email) DO SELECT RETURNING id",
        ),
    )
    .await;
    let created = read_until_ready(&mut stream).await;

    write_frontend_frame(
        &mut stream,
        b'P',
        parse_body(
            "get_or_create",
            "INSERT INTO pg_accounts (id, email) VALUES (2, $1) \
             ON CONFLICT (email) DO SELECT RETURNING id",
            &[PgOid::Text.as_u32()],
        ),
    )
    .await;
    write_frontend_frame(&mut stream, b'D', describe_body(b'S', "get_or_create")).await;
    write_frontend_frame(
        &mut stream,
        b'B',
        bind_body(
            "unused",
            "get_or_create",
            &[],
            &[Some(b"fresh".as_slice())],
            &[],
        ),
    )
    .await;
    write_frontend_frame(&mut stream, b'D', describe_body(b'P', "unused")).await;
    write_frontend_frame(&mut stream, b'S', Vec::new()).await;
    let described = read_until_ready(&mut stream).await;
    assert_eq!(
        described.iter().map(|(tag, _)| *tag).collect::<Vec<_>>(),
        b"1tT2TZ",
        "{described:?}"
    );
    for frame in [&described[2], &described[4]] {
        assert_eq!(
            decode_row_description(&frame.1),
            vec![("id".to_string(), PgOid::Int4.as_u32())]
        );
    }
    write_frontend_frame(
        &mut stream,
        b'Q',
        query_body("SELECT id FROM pg_accounts WHERE id = 2"),
    )
    .await;
    let after_describe = read_until_ready(&mut stream).await;
    assert!(
        after_describe
            .iter()
            .all(|(tag, _)| *tag != b'D' && *tag != b'E'),
        "{after_describe:?}"
    );

    write_frontend_frame(
        &mut stream,
        b'B',
        bind_body("", "get_or_create", &[], &[Some(b"ada".as_slice())], &[]),
    )
    .await;
    write_frontend_frame(&mut stream, b'E', execute_body("", 0)).await;
    write_frontend_frame(&mut stream, b'S', Vec::new()).await;
    let existing = read_until_ready(&mut stream).await;

    for (mode, frames) in [("simple", created), ("prepared", existing)] {
        assert!(
            frames.iter().all(|(tag, _)| *tag != b'E'),
            "{mode}: {frames:?}"
        );
        let (_, row) = frames
            .iter()
            .find(|(tag, _)| *tag == b'D')
            .unwrap_or_else(|| panic!("{mode}: missing DataRow in {frames:?}"));
        assert_eq!(decode_data_row(row), vec![Some(b"1".to_vec())]);
        let (_, tag) = frames
            .iter()
            .find(|(tag, _)| *tag == b'C')
            .expect("CommandComplete");
        assert_eq!(decode_command_complete(tag), "INSERT 0 1");
    }
}

#[tokio::test]
async fn postgres_extended_describe_statement_emits_parameter_description() {
    let (addr, _server) = start_server().await;
    let mut stream = TcpStream::connect(addr).await.expect("connect pg wire");

    write_startup(&mut stream).await;
    read_until_ready(&mut stream).await;

    write_frontend_frame(
        &mut stream,
        b'P',
        parse_body(
            "sel",
            "SELECT $1::int, $2::text",
            &[PgOid::Unknown.as_u32(), PgOid::Text.as_u32()],
        ),
    )
    .await;
    write_frontend_frame(&mut stream, b'D', describe_body(b'S', "sel")).await;
    write_frontend_frame(&mut stream, b'S', Vec::new()).await;

    let frames = read_until_ready(&mut stream).await;
    assert_eq!(
        frames.iter().map(|(tag, _)| *tag).collect::<Vec<_>>(),
        b"1tnZ"
    );
    assert_eq!(
        decode_parameter_description(&frames[1].1),
        vec![PgOid::Int4.as_u32(), PgOid::Text.as_u32()]
    );

    write_frontend_frame(&mut stream, b'X', Vec::new()).await;
}

#[tokio::test]
async fn postgres_extended_execute_with_max_rows_suspends_portal() {
    let (addr, _server) = start_server().await;
    let mut stream = TcpStream::connect(addr).await.expect("connect pg wire");

    write_startup(&mut stream).await;
    read_until_ready(&mut stream).await;

    write_frontend_frame(
        &mut stream,
        b'Q',
        query_body("CREATE TABLE pg_ext_cursor_items (id INT)"),
    )
    .await;
    read_until_ready(&mut stream).await;
    write_frontend_frame(
        &mut stream,
        b'Q',
        query_body("INSERT INTO pg_ext_cursor_items (id) VALUES (1), (2), (3)"),
    )
    .await;
    read_until_ready(&mut stream).await;

    write_frontend_frame(
        &mut stream,
        b'P',
        parse_body(
            "cursor_stmt",
            "SELECT id FROM pg_ext_cursor_items ORDER BY id",
            &[],
        ),
    )
    .await;
    write_frontend_frame(
        &mut stream,
        b'B',
        bind_body("cursor", "cursor_stmt", &[], &[], &[]),
    )
    .await;
    write_frontend_frame(&mut stream, b'D', describe_body(b'P', "cursor")).await;
    write_frontend_frame(&mut stream, b'E', execute_body("cursor", 2)).await;
    write_frontend_frame(&mut stream, b'E', execute_body("cursor", 0)).await;
    write_frontend_frame(&mut stream, b'S', Vec::new()).await;

    let frames = read_until_ready(&mut stream).await;
    assert_eq!(
        frames.iter().map(|(tag, _)| *tag).collect::<Vec<_>>(),
        b"12TDDsDCZ"
    );
    assert_eq!(
        decode_data_row(&frames[3].1)[0].as_deref(),
        Some(b"1".as_slice())
    );
    assert_eq!(
        decode_data_row(&frames[4].1)[0].as_deref(),
        Some(b"2".as_slice())
    );
    assert_eq!(
        decode_data_row(&frames[6].1)[0].as_deref(),
        Some(b"3".as_slice())
    );
    // CommandComplete counts the rows returned by the final Execute.
    assert_eq!(decode_command_complete(&frames[7].1), "SELECT 1");

    write_frontend_frame(&mut stream, b'X', Vec::new()).await;
}

#[tokio::test]
async fn postgres_extended_execute_omits_row_description_without_describe() {
    let (addr, _server) = start_server().await;
    let mut stream = TcpStream::connect(addr).await.expect("connect pg wire");

    write_startup(&mut stream).await;
    read_until_ready(&mut stream).await;

    write_frontend_frame(
        &mut stream,
        b'P',
        parse_body("", "SELECT $1::int", &[PgOid::Int4.as_u32()]),
    )
    .await;
    write_frontend_frame(
        &mut stream,
        b'B',
        bind_body("", "", &[0], &[Some(b"42".as_slice())], &[]),
    )
    .await;
    write_frontend_frame(&mut stream, b'E', execute_body("", 0)).await;
    write_frontend_frame(&mut stream, b'S', Vec::new()).await;

    let frames = read_until_ready(&mut stream).await;
    assert_eq!(
        frames.iter().map(|(tag, _)| *tag).collect::<Vec<_>>(),
        b"12DCZ"
    );
    let cells = decode_data_row(&frames[2].1);
    assert_eq!(decode_command_complete(&frames[3].1), "SELECT 1");
    assert_eq!(cells[0].as_deref(), Some(b"42".as_slice()));

    write_frontend_frame(&mut stream, b'X', Vec::new()).await;
}

#[tokio::test]
async fn postgres_extended_repeated_execute_reuses_prepared_shape() {
    let (addr, _server) = start_server().await;
    let mut stream = TcpStream::connect(addr).await.expect("connect pg wire");

    write_startup(&mut stream).await;
    read_until_ready(&mut stream).await;

    write_frontend_frame(
        &mut stream,
        b'Q',
        query_body("CREATE TABLE pg_ext_repeated (id INT)"),
    )
    .await;
    read_until_ready(&mut stream).await;
    write_frontend_frame(
        &mut stream,
        b'Q',
        query_body("INSERT INTO pg_ext_repeated (id) VALUES (42)"),
    )
    .await;
    read_until_ready(&mut stream).await;

    write_frontend_frame(
        &mut stream,
        b'P',
        parse_body(
            "repeated_stmt",
            "SELECT id FROM pg_ext_repeated WHERE id = $1",
            &[PgOid::Int4.as_u32()],
        ),
    )
    .await;
    write_frontend_frame(
        &mut stream,
        b'B',
        bind_body(
            "repeated_portal",
            "repeated_stmt",
            &[0],
            &[Some(b"42".as_slice())],
            &[],
        ),
    )
    .await;
    write_frontend_frame(&mut stream, b'D', describe_body(b'P', "repeated_portal")).await;
    write_frontend_frame(&mut stream, b'E', execute_body("repeated_portal", 0)).await;
    // The same portal is exhausted. A fresh Bind reuses the statement.
    write_frontend_frame(&mut stream, b'E', execute_body("repeated_portal", 0)).await;
    write_frontend_frame(
        &mut stream,
        b'B',
        bind_body(
            "next_portal",
            "repeated_stmt",
            &[0],
            &[Some(b"42".as_slice())],
            &[],
        ),
    )
    .await;
    write_frontend_frame(&mut stream, b'D', describe_body(b'P', "next_portal")).await;
    write_frontend_frame(&mut stream, b'E', execute_body("next_portal", 0)).await;
    write_frontend_frame(&mut stream, b'S', Vec::new()).await;

    let frames = read_until_ready(&mut stream).await;
    assert_eq!(
        frames.iter().map(|(tag, _)| *tag).collect::<Vec<_>>(),
        b"12TDCC2TDCZ"
    );
    assert_eq!(
        decode_data_row(&frames[3].1)[0].as_deref(),
        Some(b"42".as_slice())
    );
    assert_eq!(decode_command_complete(&frames[4].1), "SELECT 1");
    assert_eq!(decode_command_complete(&frames[5].1), "SELECT 0");
    assert_eq!(decode_command_complete(&frames[9].1), "SELECT 1");
    assert_eq!(
        decode_data_row(&frames[8].1)[0].as_deref(),
        Some(b"42".as_slice())
    );

    write_frontend_frame(&mut stream, b'X', Vec::new()).await;
}

#[tokio::test]
async fn postgres_extended_execute_runs_after_a_definition_changed() {
    let (addr, _server) = start_server().await;
    let mut stream = TcpStream::connect(addr).await.expect("connect pg wire");

    write_startup(&mut stream).await;
    read_until_ready(&mut stream).await;

    write_frontend_frame(
        &mut stream,
        b'Q',
        query_body("CREATE TABLE pg_ext_epoch (id INT)"),
    )
    .await;
    read_until_ready(&mut stream).await;
    write_frontend_frame(
        &mut stream,
        b'Q',
        query_body("INSERT INTO pg_ext_epoch (id) VALUES (1)"),
    )
    .await;
    read_until_ready(&mut stream).await;

    // Sync closes implicit transactions and their portals. Keep this
    // portal alive until another connection changes the schema.
    write_frontend_frame(&mut stream, b'Q', query_body("BEGIN")).await;
    let begun = read_until_ready(&mut stream).await;
    assert_eq!(begun.last().unwrap().1, b"T");
    write_frontend_frame(
        &mut stream,
        b'P',
        parse_body(
            "epoch_stmt",
            "SELECT id FROM pg_ext_epoch WHERE id = $1",
            &[PgOid::Int4.as_u32()],
        ),
    )
    .await;
    write_frontend_frame(
        &mut stream,
        b'B',
        bind_body(
            "epoch_portal",
            "epoch_stmt",
            &[0],
            &[Some(b"1".as_slice())],
            &[],
        ),
    )
    .await;
    write_frontend_frame(&mut stream, b'S', Vec::new()).await;
    let prepared_frames = read_until_ready(&mut stream).await;
    assert_eq!(
        prepared_frames
            .iter()
            .map(|(tag, _)| *tag)
            .collect::<Vec<_>>(),
        b"12Z"
    );

    let mut ddl = TcpStream::connect(addr).await.expect("connect DDL session");
    write_startup(&mut ddl).await;
    read_until_ready(&mut ddl).await;
    write_frontend_frame(
        &mut ddl,
        b'Q',
        query_body("CREATE INDEX pg_ext_epoch_id ON pg_ext_epoch (id) USING HASH"),
    )
    .await;
    let created = read_until_ready(&mut ddl).await;
    assert_eq!(
        created.iter().map(|(tag, _)| *tag).collect::<Vec<_>>(),
        b"CZ"
    );
    write_frontend_frame(&mut ddl, b'X', Vec::new()).await;

    write_frontend_frame(&mut stream, b'E', execute_body("epoch_portal", 0)).await;
    write_frontend_frame(&mut stream, b'S', Vec::new()).await;
    let frames = read_until_ready(&mut stream).await;
    assert_eq!(
        frames.iter().map(|(tag, _)| *tag).collect::<Vec<_>>(),
        b"TDCZ"
    );

    write_frontend_frame(&mut stream, b'X', Vec::new()).await;
}

#[tokio::test]
async fn postgres_extended_query_supports_binary_text_params_insert_and_close() {
    let (addr, _server) = start_server().await;
    let mut stream = TcpStream::connect(addr).await.expect("connect pg wire");

    write_startup(&mut stream).await;
    read_until_ready(&mut stream).await;

    write_frontend_frame(
        &mut stream,
        b'Q',
        query_body("CREATE TABLE pg_ext_items (id INT, name TEXT)"),
    )
    .await;
    let create_frames = read_until_ready(&mut stream).await;
    assert_eq!(create_frames.last().map(|(tag, _)| *tag), Some(b'Z'));

    write_frontend_frame(
        &mut stream,
        b'P',
        parse_body(
            "ins",
            "INSERT INTO pg_ext_items (id, name) VALUES ($1, $2)",
            &[PgOid::Int8.as_u32(), PgOid::Text.as_u32()],
        ),
    )
    .await;
    write_frontend_frame(
        &mut stream,
        b'B',
        bind_body(
            "ins_portal",
            "ins",
            &[1, 1],
            &[Some(&7i64.to_be_bytes()), Some(b"alice".as_slice())],
            &[],
        ),
    )
    .await;
    write_frontend_frame(&mut stream, b'E', execute_body("ins_portal", 0)).await;
    write_frontend_frame(&mut stream, b'C', close_body(b'P', "ins_portal")).await;
    write_frontend_frame(&mut stream, b'C', close_body(b'S', "ins")).await;
    write_frontend_frame(&mut stream, b'S', Vec::new()).await;

    let insert_frames = read_until_ready(&mut stream).await;
    assert_eq!(
        insert_frames
            .iter()
            .map(|(tag, _)| *tag)
            .collect::<Vec<_>>(),
        b"12C33Z"
    );
    assert_eq!(decode_command_complete(&insert_frames[2].1), "INSERT 0 1");

    write_frontend_frame(
        &mut stream,
        b'P',
        parse_body(
            "sel",
            "SELECT id, name FROM pg_ext_items WHERE id = $1 AND name = $2",
            &[PgOid::Int4.as_u32(), PgOid::Text.as_u32()],
        ),
    )
    .await;
    write_frontend_frame(
        &mut stream,
        b'B',
        bind_body(
            "sel_portal",
            "sel",
            &[0],
            &[Some(b"7".as_slice()), Some(b"alice".as_slice())],
            &[],
        ),
    )
    .await;
    write_frontend_frame(&mut stream, b'D', describe_body(b'P', "sel_portal")).await;
    write_frontend_frame(&mut stream, b'E', execute_body("sel_portal", 0)).await;
    write_frontend_frame(&mut stream, b'C', close_body(b'P', "sel_portal")).await;
    write_frontend_frame(&mut stream, b'C', close_body(b'S', "sel")).await;
    write_frontend_frame(&mut stream, b'S', Vec::new()).await;

    let select_frames = read_until_ready(&mut stream).await;
    assert_eq!(
        select_frames
            .iter()
            .map(|(tag, _)| *tag)
            .collect::<Vec<_>>(),
        b"12TDC33Z"
    );
    let cells = decode_data_row(&select_frames[3].1);
    assert_eq!(cells.len(), 2);
    assert_eq!(cells[0].as_deref(), Some(b"7".as_slice()));
    assert_eq!(cells[1].as_deref(), Some(b"alice".as_slice()));
    assert_eq!(decode_command_complete(&select_frames[4].1), "SELECT 1");

    write_frontend_frame(&mut stream, b'X', Vec::new()).await;
}

#[tokio::test]
async fn postgres_extended_ask_binds_question_and_returns_canonical_row() {
    let _ai_addr = start_mock_ai_server();
    let (addr, _server) = start_server().await;
    let mut stream = TcpStream::connect(addr).await.expect("connect pg wire");

    write_startup(&mut stream).await;
    read_until_ready(&mut stream).await;

    write_frontend_frame(
        &mut stream,
        b'P',
        parse_body(
            "ask_stmt",
            "ASK $1::text STRICT OFF LIMIT 1",
            &[PgOid::Text.as_u32()],
        ),
    )
    .await;
    write_frontend_frame(
        &mut stream,
        b'B',
        bind_body(
            "ask_portal",
            "ask_stmt",
            &[0],
            &[Some(b"why did incident FDD-12313 fail?".as_slice())],
            &[],
        ),
    )
    .await;
    write_frontend_frame(&mut stream, b'D', describe_body(b'P', "ask_portal")).await;
    write_frontend_frame(&mut stream, b'E', execute_body("ask_portal", 0)).await;
    write_frontend_frame(&mut stream, b'S', Vec::new()).await;

    let frames = read_until_ready(&mut stream).await;
    if frames.iter().map(|(tag, _)| *tag).collect::<Vec<_>>() != b"12TDCZ" {
        panic!(
            "unexpected ASK frames: {:?}",
            frames
                .iter()
                .map(|(tag, body)| (*tag as char, decode_error_message(body)))
                .collect::<Vec<_>>()
        );
    }
    assert_eq!(
        frames.iter().map(|(tag, _)| *tag).collect::<Vec<_>>(),
        b"12TDCZ"
    );
    let columns = decode_row_description(&frames[2].1);
    assert_eq!(
        columns
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<Vec<_>>(),
        vec![
            "answer",
            "cache_hit",
            "citations",
            "completion_tokens",
            "cost_usd",
            "mode",
            "model",
            "prompt_tokens",
            "provider",
            "retry_count",
            "sources_flat",
            "validation",
        ]
    );
    assert_eq!(columns[2].1, PgOid::Jsonb.as_u32());
    assert_eq!(columns[10].1, PgOid::Jsonb.as_u32());
    assert_eq!(columns[11].1, PgOid::Jsonb.as_u32());

    let cells = decode_data_row(&frames[3].1);
    assert_eq!(cells.len(), 12);
    assert_eq!(cells[0].as_deref(), Some(b"mock response".as_slice()));
    assert_eq!(cells[8].as_deref(), Some(b"openai".as_slice()));
    assert_eq!(decode_command_complete(&frames[4].1), "SELECT 1");

    write_frontend_frame(&mut stream, b'X', Vec::new()).await;
}

async fn start_server() -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let runtime = Arc::new(RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap());
    // The ASK fixture provides a synthesis response. Configure its runtime
    // directly because PG session SET commands only receive an acknowledgement.
    runtime
        .execute_query("SET CONFIG ai.ask.planner = false")
        .expect("configure the ASK synthesis fixture");
    start_server_with_runtime(runtime).await
}

async fn start_server_with_runtime(
    runtime: Arc<RedDBRuntime>,
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let cfg = PgWireConfig {
        bind_addr: addr.to_string(),
        ..PgWireConfig::default()
    };
    let handle = tokio::spawn(async move {
        start_pg_wire_listener_on(listener, cfg, runtime)
            .await
            .expect("PG wire server");
    });
    (addr, handle)
}

fn start_mock_ai_server() -> SocketAddr {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::env::set_var("REDDB_AI_PROVIDER", "openai");
    std::env::set_var("REDDB_OPENAI_API_KEY", "test-key");
    std::env::set_var("REDDB_OPENAI_API_BASE", format!("http://{addr}/v1"));
    std::env::set_var("REDDB_OPENAI_PROMPT_MODEL", "mock-chat");
    std::thread::spawn(move || {
        for socket in listener.incoming() {
            let Ok(mut socket) = socket else {
                break;
            };
            std::thread::spawn(move || {
                let mut buf = vec![0u8; 8192];
                let Ok(n) = std::io::Read::read(&mut socket, &mut buf) else {
                    return;
                };
                let request = String::from_utf8_lossy(&buf[..n]);
                let body = if request.starts_with("POST /v1/embeddings ") {
                    r#"{"model":"mock-embedding","data":[{"index":0,"embedding":[1.0,0.0,0.0]}],"usage":{"prompt_tokens":1,"total_tokens":1}}"#
                } else {
                    r#"{"id":"chatcmpl-mock","object":"chat.completion","model":"mock-chat","choices":[{"index":0,"message":{"role":"assistant","content":"mock response"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}"#
                };
                let response = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = std::io::Write::write_all(&mut socket, response.as_bytes());
            });
        }
    });
    addr
}

async fn write_startup<W: AsyncWrite + Unpin>(stream: &mut W) {
    let mut payload = Vec::new();
    payload.extend_from_slice(&((3u32) << 16).to_be_bytes());
    payload.extend_from_slice(b"user\0reddb\0");
    payload.push(0);
    let len = (payload.len() + 4) as u32;
    stream.write_all(&len.to_be_bytes()).await.unwrap();
    stream.write_all(&payload).await.unwrap();
}

async fn write_frontend_frame<W: AsyncWrite + Unpin>(stream: &mut W, tag: u8, payload: Vec<u8>) {
    stream.write_all(&[tag]).await.unwrap();
    stream
        .write_all(&((payload.len() + 4) as u32).to_be_bytes())
        .await
        .unwrap();
    stream.write_all(&payload).await.unwrap();
}

async fn read_backend_frame<R: AsyncRead + Unpin>(stream: &mut R) -> (u8, Vec<u8>) {
    let mut tag = [0u8; 1];
    stream.read_exact(&mut tag).await.unwrap();
    let mut len = [0u8; 4];
    stream.read_exact(&mut len).await.unwrap();
    let len = u32::from_be_bytes(len) as usize;
    let mut body = vec![0u8; len - 4];
    stream.read_exact(&mut body).await.unwrap();
    (tag[0], body)
}

async fn read_until_ready<R: AsyncRead + Unpin>(stream: &mut R) -> Vec<(u8, Vec<u8>)> {
    let mut frames = Vec::new();
    loop {
        let frame = read_backend_frame(stream).await;
        let done = frame.0 == b'Z';
        frames.push(frame);
        if done {
            return frames;
        }
    }
}

fn query_body(query: &str) -> Vec<u8> {
    let mut out = Vec::new();
    push_pg_cstring(&mut out, query);
    out
}

fn parse_body(statement: &str, query: &str, oids: &[u32]) -> Vec<u8> {
    let mut out = Vec::new();
    push_pg_cstring(&mut out, statement);
    push_pg_cstring(&mut out, query);
    out.extend_from_slice(&(oids.len() as i16).to_be_bytes());
    for oid in oids {
        out.extend_from_slice(&oid.to_be_bytes());
    }
    out
}

fn bind_body(
    portal: &str,
    statement: &str,
    formats: &[i16],
    params: &[Option<&[u8]>],
    result_formats: &[i16],
) -> Vec<u8> {
    let mut out = Vec::new();
    push_pg_cstring(&mut out, portal);
    push_pg_cstring(&mut out, statement);
    out.extend_from_slice(&(formats.len() as i16).to_be_bytes());
    for format in formats {
        out.extend_from_slice(&format.to_be_bytes());
    }
    out.extend_from_slice(&(params.len() as i16).to_be_bytes());
    for param in params {
        match param {
            Some(bytes) => {
                out.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
                out.extend_from_slice(bytes);
            }
            None => out.extend_from_slice(&(-1i32).to_be_bytes()),
        }
    }
    out.extend_from_slice(&(result_formats.len() as i16).to_be_bytes());
    for format in result_formats {
        out.extend_from_slice(&format.to_be_bytes());
    }
    out
}

fn describe_body(target: u8, name: &str) -> Vec<u8> {
    let mut out = vec![target];
    push_pg_cstring(&mut out, name);
    out
}

fn execute_body(portal: &str, max_rows: u32) -> Vec<u8> {
    let mut out = Vec::new();
    push_pg_cstring(&mut out, portal);
    out.extend_from_slice(&max_rows.to_be_bytes());
    out
}

fn close_body(target: u8, name: &str) -> Vec<u8> {
    let mut out = vec![target];
    push_pg_cstring(&mut out, name);
    out
}

fn decode_data_row(body: &[u8]) -> Vec<Option<Vec<u8>>> {
    let count = i16::from_be_bytes([body[0], body[1]]) as usize;
    let mut pos = 2;
    let mut cells = Vec::with_capacity(count);
    for _ in 0..count {
        let len = i32::from_be_bytes([body[pos], body[pos + 1], body[pos + 2], body[pos + 3]]);
        pos += 4;
        if len < 0 {
            cells.push(None);
        } else {
            let len = len as usize;
            cells.push(Some(body[pos..pos + len].to_vec()));
            pos += len;
        }
    }
    cells
}

fn decode_row_description(body: &[u8]) -> Vec<(String, u32)> {
    let count = i16::from_be_bytes([body[0], body[1]]) as usize;
    let mut pos = 2;
    let mut columns = Vec::with_capacity(count);
    for _ in 0..count {
        let end = body[pos..]
            .iter()
            .position(|&b| b == 0)
            .map(|offset| pos + offset)
            .unwrap();
        let name = std::str::from_utf8(&body[pos..end]).unwrap().to_string();
        pos = end + 1;
        pos += 4; // table oid
        pos += 2; // column attr
        let type_oid = u32::from_be_bytes([body[pos], body[pos + 1], body[pos + 2], body[pos + 3]]);
        pos += 4;
        pos += 2; // type size
        pos += 4; // type modifier
        pos += 2; // format code
        columns.push((name, type_oid));
    }
    columns
}

fn decode_parameter_description(body: &[u8]) -> Vec<u32> {
    let count = i16::from_be_bytes([body[0], body[1]]) as usize;
    let mut pos = 2;
    let mut oids = Vec::with_capacity(count);
    for _ in 0..count {
        oids.push(u32::from_be_bytes([
            body[pos],
            body[pos + 1],
            body[pos + 2],
            body[pos + 3],
        ]));
        pos += 4;
    }
    oids
}

fn decode_command_complete(body: &[u8]) -> &str {
    let nul = body.iter().position(|&b| b == 0).unwrap_or(body.len());
    std::str::from_utf8(&body[..nul]).unwrap()
}

fn decode_error_message(body: &[u8]) -> Option<String> {
    let mut pos = 0;
    while pos < body.len() {
        let field = body[pos];
        pos += 1;
        if field == 0 {
            break;
        }
        let end = body[pos..].iter().position(|&b| b == 0)? + pos;
        let value = std::str::from_utf8(&body[pos..end]).ok()?.to_string();
        pos = end + 1;
        if field == b'M' {
            return Some(value);
        }
    }
    None
}

fn push_pg_cstring(out: &mut Vec<u8>, value: &str) {
    out.extend_from_slice(value.as_bytes());
    out.push(0);
}

#[tokio::test]
async fn postgres_retention_preserves_legacy_schema_and_uses_explicit_column() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("retention.rdb");
    let open = || {
        RedDBRuntime::with_options(
            RedDBOptions::persistent(&path)
                .with_storage_profile(reddb::StorageDeployPreset::Serverless.selection())
                .unwrap(),
        )
        .unwrap()
    };
    let runtime = open();
    for sql in [
        "CREATE TABLE legacy_retention (id INT, event_time TIMESTAMP) WITH timestamps = true",
        "INSERT INTO legacy_retention (id, event_time) VALUES (42, 1) WITH TTL 1 h",
        "ALTER TABLE legacy_retention SET RETENTION 30 d",
        "CREATE TABLE explicit_retention (id INT, first_time TIMESTAMP NOT NULL, event_time TIMESTAMP NOT NULL)",
        "INSERT INTO explicit_retention (id, first_time, event_time) VALUES (1, 4000000000, 1), (2, 1, 4000000000)",
    ] {
        runtime.execute_query(sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
    runtime.checkpoint().unwrap();
    drop(runtime);

    let (address, server) = start_server_with_runtime(Arc::new(open())).await;
    let mut stream = TcpStream::connect(address).await.unwrap();
    write_startup(&mut stream).await;
    read_until_ready(&mut stream).await;
    let queries = [
        "SELECT id, created_at, updated_at FROM legacy_retention",
        "ALTER TABLE explicit_retention SET RETENTION 30 d ON event_time",
        "SELECT id FROM explicit_retention ORDER BY id LIMIT 1",
        "SELECT column_name, data_type FROM information_schema.columns WHERE table_name = 'legacy_retention'",
    ];
    for (index, sql) in queries.into_iter().enumerate() {
        write_frontend_frame(&mut stream, b'Q', query_body(sql)).await;
        let frames = read_until_ready(&mut stream).await;
        assert!(
            !frames.iter().any(|(tag, _)| *tag == b'E'),
            "{sql}: {frames:?}"
        );
        let rows: Vec<_> = frames
            .iter()
            .filter(|(tag, _)| *tag == b'D')
            .map(|(_, body)| decode_data_row(body))
            .collect();
        if index == 0 {
            let columns = &frames.iter().find(|(tag, _)| *tag == b'T').unwrap().1;
            assert_eq!(
                decode_row_description(columns),
                ["id", "created_at", "updated_at"]
                    .into_iter()
                    .map(|name| (name.to_owned(), PgOid::Int8.as_u32()))
                    .collect::<Vec<_>>()
            );
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0][0].as_deref(), Some(b"42".as_slice()));
        } else if index == 2 {
            assert_eq!(rows, vec![vec![Some(b"2".to_vec())]]);
        } else if index == 3 {
            let columns = &frames.iter().find(|(tag, _)| *tag == b'T').unwrap().1;
            let columns = decode_row_description(columns);
            let name = columns
                .iter()
                .position(|(name, _)| name == "column_name")
                .unwrap();
            let sql_type = columns
                .iter()
                .position(|(name, _)| name == "data_type")
                .unwrap();
            assert!(
                rows.iter().any(|row| {
                    row[name].as_deref() == Some(b"created_at".as_slice())
                        && row[sql_type].as_deref() == Some(b"bigint".as_slice())
                }),
                "{rows:?}"
            );
        }
    }
    write_frontend_frame(&mut stream, b'X', Vec::new()).await;
    server.abort();
    let _ = server.await;
}

#[tokio::test]
async fn postgres_laravel_ddl_binary_jsonb_timestamps_and_alter_not_null() {
    let runtime = Arc::new(RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap());
    let (addr, server) = start_server_with_runtime(Arc::clone(&runtime)).await;
    let mut stream = TcpStream::connect(addr).await.expect("connect pg wire");
    write_startup(&mut stream).await;
    read_until_ready(&mut stream).await;

    // 1. Laravel-style PostgreSQL migration DDL with explicit NULL, bigserial,
    //    double precision negative default, jsonb cast default, timestamp(0) without time zone.
    for sql in [
        r#"CREATE TABLE laravel_items (
            "id" bigserial not null primary key,
            "title" varchar(255) not null,
            "subtitle" varchar(255) null,
            "score" double precision default -1.5,
            "meta" jsonb not null default '[]'::jsonb,
            "published_at" timestamp(0) without time zone null
        )"#,
        r#"CREATE INDEX laravel_items_pub_idx ON laravel_items USING btree (published_at DESC, id ASC)"#,
    ] {
        write_frontend_frame(&mut stream, b'Q', query_body(sql)).await;
        let frames = read_until_ready(&mut stream).await;
        assert!(
            !frames.iter().any(|(tag, _)| *tag == b'E'),
            "{sql} failed: {frames:?}"
        );
    }

    // 2. Insert omitting bigserial id, score, meta; pass explicit NULL subtitle and ISO timestamp.
    write_frontend_frame(
        &mut stream,
        b'Q',
        query_body(
            "INSERT INTO laravel_items (title, subtitle, published_at) \
             VALUES ('alpha', NULL, '2026-12-10 06:40:00') \
             RETURNING id, score, meta, published_at",
        ),
    )
    .await;
    let frames = read_until_ready(&mut stream).await;
    assert!(
        !frames.iter().any(|(tag, _)| *tag == b'E'),
        "insert failed: {frames:?}"
    );
    let rows: Vec<_> = frames
        .iter()
        .filter(|(tag, _)| *tag == b'D')
        .map(|(_, body)| decode_data_row(body))
        .collect();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].as_deref(), Some(b"1".as_slice()));
    assert_eq!(rows[0][1].as_deref(), Some(b"-1.5".as_slice()));
    assert_eq!(rows[0][2].as_deref(), Some(b"[]".as_slice()));
    assert_eq!(
        rows[0][3].as_deref(),
        Some(b"2026-12-10 06:40:00+00".as_slice())
    );

    // 3. Extended protocol: binary JSONB parameter (with 0x01 version byte) +
    //    binary TimestampTz parameter + modifier cast `$1::varchar(255)`.
    let binary_jsonb = [b"\x01".as_slice(), br#"{"source":"pgwire"}"#].concat();
    // 2026-12-10 06:40:00 UTC in PG microseconds since 2000-01-01 00:00:00 UTC:
    // (1_796_884_800 - 946_684_800) * 1_000_000 = 850_200_000_000_000
    let pg_ts_micros = 850_200_000_000_000_i64.to_be_bytes();
    write_frontend_frame(
        &mut stream,
        b'P',
        parse_body(
            "ins_bin",
            "INSERT INTO laravel_items (title, meta, published_at) \
             VALUES ($1::varchar(255), $2::jsonb, $3::timestamp(0) without time zone) \
             RETURNING id, title, meta, published_at",
            &[
                PgOid::Varchar.as_u32(),
                PgOid::Jsonb.as_u32(),
                PgOid::TimestampTz.as_u32(),
            ],
        ),
    )
    .await;
    write_frontend_frame(
        &mut stream,
        b'B',
        bind_body(
            "",
            "ins_bin",
            &[0, 1, 1],
            &[
                Some(b"beta".as_slice()),
                Some(binary_jsonb.as_slice()),
                Some(pg_ts_micros.as_slice()),
            ],
            &[0],
        ),
    )
    .await;
    write_frontend_frame(&mut stream, b'E', execute_body("", 0)).await;
    write_frontend_frame(&mut stream, b'S', Vec::new()).await;
    let frames = read_until_ready(&mut stream).await;
    assert!(
        !frames.iter().any(|(tag, _)| *tag == b'E'),
        "binary jsonb/timestamp insert failed: {frames:?}"
    );
    let rows: Vec<_> = frames
        .iter()
        .filter(|(tag, _)| *tag == b'D')
        .map(|(_, body)| decode_data_row(body))
        .collect();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].as_deref(), Some(b"2".as_slice()));
    assert_eq!(rows[0][1].as_deref(), Some(b"beta".as_slice()));
    assert_eq!(
        rows[0][2].as_deref(),
        Some(br#"{"source":"pgwire"}"#.as_slice())
    );
    assert_eq!(
        rows[0][3].as_deref(),
        Some(b"2026-12-10 06:40:00+00".as_slice())
    );

    // 4. ALTER TABLE ALTER COLUMN SET NOT NULL / DROP NOT NULL enforces contract dynamically.
    //    Like PostgreSQL, SET NOT NULL is refused while a row has no value in the column.
    write_frontend_frame(
        &mut stream,
        b'Q',
        query_body("ALTER TABLE laravel_items ALTER COLUMN subtitle SET NOT NULL"),
    )
    .await;
    let frames = read_until_ready(&mut stream).await;
    assert!(
        frames
            .iter()
            .any(|(tag, body)| *tag == b'E' && String::from_utf8_lossy(body).contains("C23502")),
        "SET NOT NULL should fail while two rows have no subtitle: {frames:?}"
    );
    write_frontend_frame(
        &mut stream,
        b'Q',
        query_body("UPDATE laravel_items SET subtitle = 'none' WHERE subtitle IS NULL"),
    )
    .await;
    let frames = read_until_ready(&mut stream).await;
    assert!(
        !frames.iter().any(|(tag, _)| *tag == b'E'),
        "filling the subtitles failed: {frames:?}"
    );
    write_frontend_frame(
        &mut stream,
        b'Q',
        query_body("ALTER TABLE laravel_items ALTER COLUMN subtitle SET NOT NULL"),
    )
    .await;
    let frames = read_until_ready(&mut stream).await;
    assert!(
        !frames.iter().any(|(tag, _)| *tag == b'E'),
        "SET NOT NULL failed: {frames:?}"
    );
    write_frontend_frame(
        &mut stream,
        b'Q',
        query_body("INSERT INTO laravel_items (title, subtitle) VALUES ('reject_null', NULL)"),
    )
    .await;
    let frames = read_until_ready(&mut stream).await;
    assert!(
        frames.iter().any(|(tag, _)| *tag == b'E'),
        "NULL insert should fail after SET NOT NULL"
    );

    write_frontend_frame(
        &mut stream,
        b'Q',
        query_body("ALTER TABLE laravel_items ALTER COLUMN subtitle DROP NOT NULL"),
    )
    .await;
    let frames = read_until_ready(&mut stream).await;
    assert!(
        !frames.iter().any(|(tag, _)| *tag == b'E'),
        "DROP NOT NULL failed: {frames:?}"
    );
    write_frontend_frame(
        &mut stream,
        b'Q',
        query_body("INSERT INTO laravel_items (title, subtitle) VALUES ('allow_null', NULL)"),
    )
    .await;
    let frames = read_until_ready(&mut stream).await;
    assert!(
        !frames.iter().any(|(tag, _)| *tag == b'E'),
        "NULL insert should succeed after DROP NOT NULL: {frames:?}"
    );

    // 5. Parameterized BETWEEN + ORDER BY + LIMIT/OFFSET pagination over PGWire.
    // Note: row 1 got id=1, row 2 got id=2, the rejected NULL insert advanced
    // the bigserial sequence (matching PostgreSQL non-transactional sequences),
    // and row 3 got id=4 -> BETWEEN 1 AND 4 with LIMIT 2 OFFSET 1 returns (2, 4).
    write_frontend_frame(
        &mut stream,
        b'P',
        parse_body(
            "page_q",
            "SELECT id, title FROM laravel_items WHERE id BETWEEN $1 AND $2 ORDER BY id ASC LIMIT $3 OFFSET $4",
            &[
                PgOid::Int8.as_u32(),
                PgOid::Int8.as_u32(),
                PgOid::Int8.as_u32(),
                PgOid::Int8.as_u32(),
            ],
        ),
    )
    .await;
    write_frontend_frame(
        &mut stream,
        b'B',
        bind_body(
            "",
            "page_q",
            &[0],
            &[
                Some(b"1".as_slice()),
                Some(b"4".as_slice()),
                Some(b"2".as_slice()),
                Some(b"1".as_slice()),
            ],
            &[0],
        ),
    )
    .await;
    write_frontend_frame(&mut stream, b'E', execute_body("", 0)).await;
    write_frontend_frame(&mut stream, b'S', Vec::new()).await;
    let frames = read_until_ready(&mut stream).await;
    assert!(
        !frames.iter().any(|(tag, _)| *tag == b'E'),
        "pagination failed: {frames:?}"
    );
    let rows: Vec<_> = frames
        .iter()
        .filter(|(tag, _)| *tag == b'D')
        .map(|(_, body)| decode_data_row(body))
        .collect();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0][0].as_deref(), Some(b"2".as_slice()));
    assert_eq!(rows[1][0].as_deref(), Some(b"4".as_slice()));

    write_frontend_frame(&mut stream, b'X', Vec::new()).await;
    server.abort();
    let _ = server.await;
}

#[test]
fn mixed_collection_from_any_matches_collection_and_rcollection_for_graph_nodes() {
    use reddb::application::{CreateNodeInput, CreateRowInput, EntityUseCases};
    use reddb_types::Value;

    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    let uc = EntityUseCases::new(&runtime);
    let mixed = "mixed_compat_col";

    // 1. Table row in mixed collection.
    uc.create_row(CreateRowInput {
        collection: mixed.into(),
        fields: vec![("title".into(), Value::text("table_item"))],
        metadata: vec![],
        node_links: vec![],
        vector_links: vec![],
    })
    .unwrap();

    // 2. Document-shaped row in mixed collection.
    uc.create_row(CreateRowInput {
        collection: mixed.into(),
        fields: vec![(
            "body".into(),
            Value::Json(br#"{"title":"doc_item"}"#.to_vec()),
        )],
        metadata: vec![],
        node_links: vec![],
        vector_links: vec![],
    })
    .unwrap();

    // 3. Graph node with distinct node_type (`Person`) stored inside `mixed_compat_col`.
    uc.create_node(CreateNodeInput {
        collection: mixed.into(),
        label: "n1".into(),
        node_type: Some("Person".into()),
        properties: vec![("title".into(), Value::text("graph_item"))],
        metadata: vec![],
        embeddings: vec![],
        table_links: vec![],
        node_links: vec![],
    })
    .unwrap();

    // 4. Graph node WITH user-declared `collection` property: user property must win!
    uc.create_node(CreateNodeInput {
        collection: mixed.into(),
        label: "n2".into(),
        node_type: Some("Person".into()),
        properties: vec![
            ("title".into(), Value::text("custom_prop_node")),
            ("collection".into(), Value::text("user_custom_tag")),
        ],
        metadata: vec![],
        embeddings: vec![],
        table_links: vec![],
        node_links: vec![],
    })
    .unwrap();

    let by_rcollection = runtime
        .execute_query(&format!(
            "SELECT rcollection, collection, rkind, title FROM ANY WHERE rcollection = '{mixed}'"
        ))
        .expect("query by rcollection");
    assert_eq!(by_rcollection.result.records.len(), 4);

    // `WHERE collection = mixed` must include table row + document + default-envelope graph node!
    let by_collection = runtime
        .execute_query(&format!(
            "SELECT rcollection, collection, rkind, title FROM ANY WHERE collection = '{mixed}'"
        ))
        .expect("query by collection");
    assert_eq!(
        by_collection.result.records.len(),
        3,
        "expected table + document + graph node without custom collection property, got {:?}",
        by_collection.result.records
    );
    assert!(by_collection
        .result
        .records
        .iter()
        .any(|r| r.get("rkind") == Some(&Value::text("node"))));

    // User-declared `collection` property on n2 stays preserved and queryable.
    let by_custom_prop = runtime
        .execute_query(
            "SELECT rcollection, collection, title FROM ANY WHERE collection = 'user_custom_tag'",
        )
        .expect("query by user collection property");
    assert_eq!(by_custom_prop.result.records.len(), 1);
    assert_eq!(
        by_custom_prop.result.records[0].get("rcollection"),
        Some(&Value::text(mixed))
    );
}
