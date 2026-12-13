use std::net::SocketAddr;
use std::sync::Arc;

use reddb::api::RedDBOptions;
use reddb::wire::postgres::{start_pg_wire_listener, PgOid, PgWireConfig};
use reddb::RedDBRuntime;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

struct PgClient {
    stream: TcpStream,
}

impl PgClient {
    async fn connect(addr: SocketAddr) -> Self {
        let mut client = Self {
            stream: TcpStream::connect(addr).await.expect("connect pg wire"),
        };
        let mut payload = Vec::new();
        payload.extend_from_slice(&(3u32 << 16).to_be_bytes());
        payload.extend_from_slice(b"user\0reddb\0\0");
        client
            .stream
            .write_all(&((payload.len() + 4) as u32).to_be_bytes())
            .await
            .expect("startup len");
        client
            .stream
            .write_all(&payload)
            .await
            .expect("startup body");
        client.read_until_ready().await;
        client
    }

    async fn send(&mut self, tag: u8, payload: Vec<u8>) {
        self.stream.write_all(&[tag]).await.expect("tag");
        self.stream
            .write_all(&((payload.len() + 4) as u32).to_be_bytes())
            .await
            .expect("len");
        self.stream.write_all(&payload).await.expect("payload");
    }

    async fn read_until_ready(&mut self) -> Vec<(u8, Vec<u8>)> {
        let mut frames = Vec::new();
        loop {
            let mut hdr = [0u8; 5];
            self.stream.read_exact(&mut hdr).await.expect("frame hdr");
            let len = u32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
            let mut body = vec![0u8; len - 4];
            self.stream.read_exact(&mut body).await.expect("frame body");
            let done = hdr[0] == b'Z';
            frames.push((hdr[0], body));
            if done {
                return frames;
            }
        }
    }

    async fn query(&mut self, sql: &str) -> Vec<(u8, Vec<u8>)> {
        let mut out = Vec::new();
        push_cstr(&mut out, sql);
        self.send(b'Q', out).await;
        self.read_until_ready().await
    }

    async fn parse(&mut self, stmt: &str, sql: &str, oids: &[u32]) {
        let mut out = Vec::new();
        push_cstr(&mut out, stmt);
        push_cstr(&mut out, sql);
        out.extend_from_slice(&(oids.len() as i16).to_be_bytes());
        for oid in oids {
            out.extend_from_slice(&oid.to_be_bytes());
        }
        self.send(b'P', out).await;
    }

    async fn bind(
        &mut self,
        portal: &str,
        stmt: &str,
        fmts: &[i16],
        params: &[Option<&[u8]>],
        rfmts: &[i16],
    ) {
        let mut out = Vec::new();
        push_cstr(&mut out, portal);
        push_cstr(&mut out, stmt);
        out.extend_from_slice(&(fmts.len() as i16).to_be_bytes());
        for f in fmts {
            out.extend_from_slice(&f.to_be_bytes());
        }
        out.extend_from_slice(&(params.len() as i16).to_be_bytes());
        for p in params {
            match p {
                Some(b) => {
                    out.extend_from_slice(&(b.len() as i32).to_be_bytes());
                    out.extend_from_slice(b);
                }
                None => out.extend_from_slice(&(-1i32).to_be_bytes()),
            }
        }
        out.extend_from_slice(&(rfmts.len() as i16).to_be_bytes());
        for f in rfmts {
            out.extend_from_slice(&f.to_be_bytes());
        }
        self.send(b'B', out).await;
    }

    async fn describe(&mut self, target: u8, name: &str) {
        let mut out = vec![target];
        push_cstr(&mut out, name);
        self.send(b'D', out).await;
    }

    async fn execute(&mut self, portal: &str, max_rows: u32) {
        let mut out = Vec::new();
        push_cstr(&mut out, portal);
        out.extend_from_slice(&max_rows.to_be_bytes());
        self.send(b'E', out).await;
    }

    async fn close(&mut self, target: u8, name: &str) {
        let mut out = vec![target];
        push_cstr(&mut out, name);
        self.send(b'C', out).await;
    }

    async fn sync(&mut self) -> Vec<(u8, Vec<u8>)> {
        self.send(b'S', Vec::new()).await;
        self.read_until_ready().await
    }

    async fn terminate(&mut self) {
        self.send(b'X', Vec::new()).await;
    }
}

fn push_cstr(out: &mut Vec<u8>, s: &str) {
    out.extend_from_slice(s.as_bytes());
    out.push(0);
}

fn tags(frames: &[(u8, Vec<u8>)]) -> Vec<u8> {
    frames.iter().map(|(t, _)| *t).collect()
}

fn data_rows(frames: &[(u8, Vec<u8>)]) -> Vec<Vec<Option<Vec<u8>>>> {
    frames
        .iter()
        .filter(|(t, _)| *t == b'D')
        .map(|(_, b)| decode_data_row(b))
        .collect()
}

fn assert_no_error(frames: &[(u8, Vec<u8>)], ctx: &str) {
    assert!(!frames.iter().any(|(t, _)| *t == b'E'), "{ctx}: {frames:?}");
}

async fn start_server() -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let runtime = Arc::new(RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("rt"));
    runtime
        .execute_query("SET CONFIG ai.ask.planner = false")
        .expect("configure ASK fixture");
    start_server_with_runtime(runtime).await
}

async fn start_server_with_runtime(
    runtime: Arc<RedDBRuntime>,
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    drop(listener);
    let cfg = PgWireConfig {
        bind_addr: addr.to_string(),
        ..PgWireConfig::default()
    };
    let handle = tokio::spawn(async move {
        let _ = start_pg_wire_listener(cfg, runtime).await;
    });
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    (addr, handle)
}

fn start_mock_ai_server() -> SocketAddr {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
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
                let body = if String::from_utf8_lossy(&buf[..n]).starts_with("POST /v1/embeddings ")
                {
                    r#"{"model":"mock-embedding","data":[{"index":0,"embedding":[1.0,0.0,0.0]}],"usage":{"prompt_tokens":1,"total_tokens":1}}"#
                } else {
                    r#"{"id":"chatcmpl-mock","object":"chat.completion","model":"mock-chat","choices":[{"index":0,"message":{"role":"assistant","content":"mock response"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}"#
                };
                let resp = format!("HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len());
                let _ = std::io::Write::write_all(&mut socket, resp.as_bytes());
            });
        }
    });
    addr
}

fn decode_data_row(body: &[u8]) -> Vec<Option<Vec<u8>>> {
    let count = i16::from_be_bytes([body[0], body[1]]) as usize;
    let mut pos = 2;
    (0..count)
        .map(|_| {
            let len = i32::from_be_bytes([body[pos], body[pos + 1], body[pos + 2], body[pos + 3]]);
            pos += 4;
            if len < 0 {
                None
            } else {
                let len = len as usize;
                let cell = body[pos..pos + len].to_vec();
                pos += len;
                Some(cell)
            }
        })
        .collect()
}

fn decode_row_description(body: &[u8]) -> Vec<(String, u32)> {
    let count = i16::from_be_bytes([body[0], body[1]]) as usize;
    let mut pos = 2;
    (0..count)
        .map(|_| {
            let end = body[pos..].iter().position(|&b| b == 0).expect("nul") + pos;
            let name = std::str::from_utf8(&body[pos..end])
                .expect("utf8")
                .to_string();
            pos = end + 1 + 6;
            let oid = u32::from_be_bytes([body[pos], body[pos + 1], body[pos + 2], body[pos + 3]]);
            pos += 12;
            (name, oid)
        })
        .collect()
}

fn decode_parameter_description(body: &[u8]) -> Vec<u32> {
    let count = i16::from_be_bytes([body[0], body[1]]) as usize;
    (0..count)
        .map(|i| {
            let p = 2 + i * 4;
            u32::from_be_bytes([body[p], body[p + 1], body[p + 2], body[p + 3]])
        })
        .collect()
}

fn decode_command_complete(body: &[u8]) -> &str {
    let nul = body.iter().position(|&b| b == 0).unwrap_or(body.len());
    std::str::from_utf8(&body[..nul]).expect("utf8")
}

fn decode_error_message(body: &[u8]) -> Option<String> {
    let mut pos = 0;
    while pos < body.len() && body[pos] != 0 {
        let field = body[pos];
        pos += 1;
        let end = body[pos..].iter().position(|&b| b == 0)? + pos;
        let val = std::str::from_utf8(&body[pos..end]).ok()?.to_string();
        pos = end + 1;
        if field == b'M' {
            return Some(val);
        }
    }
    None
}

#[tokio::test]
async fn postgres_extended_query_binds_and_returns_rows() {
    let (addr, _server) = start_server().await;
    let mut pg = PgClient::connect(addr).await;
    pg.parse("", "SELECT $1::int", &[PgOid::Int4.as_u32()])
        .await;
    pg.bind("", "", &[0], &[Some(b"42")], &[]).await;
    pg.describe(b'P', "").await;
    pg.execute("", 0).await;
    let frames = pg.sync().await;
    assert_eq!(tags(&frames), b"12TDCZ");
    assert_eq!(decode_data_row(&frames[3].1), vec![Some(b"42".to_vec())]);
    assert_eq!(decode_command_complete(&frames[4].1), "SELECT 1");
    pg.terminate().await;
}

#[tokio::test]
async fn postgres_insert_on_conflict_do_select_returns_row_and_insert_tag() {
    let (addr, _server) = start_server().await;
    let mut pg = PgClient::connect(addr).await;
    pg.query("CREATE TABLE pg_accounts (id INT PRIMARY KEY, email TEXT UNIQUE)")
        .await;
    let created = pg.query("INSERT INTO pg_accounts (id, email) VALUES (1, 'ada') ON CONFLICT (email) DO SELECT RETURNING id").await;

    pg.parse("get_or_create", "INSERT INTO pg_accounts (id, email) VALUES (2, $1) ON CONFLICT (email) DO SELECT RETURNING id", &[PgOid::Text.as_u32()]).await;
    pg.describe(b'S', "get_or_create").await;
    pg.bind("unused", "get_or_create", &[], &[Some(b"fresh")], &[])
        .await;
    pg.describe(b'P', "unused").await;
    let described = pg.sync().await;
    assert_eq!(tags(&described), b"1tT2TZ", "{described:?}");
    for frame in [&described[2], &described[4]] {
        assert_eq!(
            decode_row_description(&frame.1),
            vec![("id".to_string(), PgOid::Int4.as_u32())]
        );
    }
    let after_describe = pg.query("SELECT id FROM pg_accounts WHERE id = 2").await;
    assert!(after_describe.iter().all(|(t, _)| *t != b'D' && *t != b'E'));

    pg.bind("", "get_or_create", &[], &[Some(b"ada")], &[])
        .await;
    pg.execute("", 0).await;
    let existing = pg.sync().await;

    for (mode, frames) in [("simple", created), ("prepared", existing)] {
        assert_no_error(&frames, mode);
        let (_, row) = frames
            .iter()
            .find(|(t, _)| *t == b'D')
            .unwrap_or_else(|| panic!("{mode}: missing DataRow"));
        assert_eq!(decode_data_row(row), vec![Some(b"1".to_vec())]);
        let (_, tag) = frames
            .iter()
            .find(|(t, _)| *t == b'C')
            .expect("CommandComplete");
        assert_eq!(decode_command_complete(tag), "INSERT 0 1");
    }
}

#[tokio::test]
async fn postgres_extended_describe_statement_emits_parameter_description() {
    let (addr, _server) = start_server().await;
    let mut pg = PgClient::connect(addr).await;
    pg.parse(
        "sel",
        "SELECT $1::int, $2::text",
        &[PgOid::Unknown.as_u32(), PgOid::Text.as_u32()],
    )
    .await;
    pg.describe(b'S', "sel").await;
    let frames = pg.sync().await;
    assert_eq!(tags(&frames), b"1tnZ");
    assert_eq!(
        decode_parameter_description(&frames[1].1),
        vec![PgOid::Int4.as_u32(), PgOid::Text.as_u32()]
    );
    pg.terminate().await;
}

#[tokio::test]
async fn postgres_extended_execute_with_max_rows_suspends_portal() {
    let (addr, _server) = start_server().await;
    let mut pg = PgClient::connect(addr).await;
    pg.query("CREATE TABLE pg_ext_cursor_items (id INT)").await;
    pg.query("INSERT INTO pg_ext_cursor_items (id) VALUES (1), (2), (3)")
        .await;
    pg.parse("cursor_stmt", "SELECT id FROM pg_ext_cursor_items", &[])
        .await;
    pg.bind("cursor", "cursor_stmt", &[], &[], &[]).await;
    pg.execute("cursor", 2).await;
    pg.execute("cursor", 0).await;
    let frames = pg.sync().await;
    assert_eq!(tags(&frames), b"12TDDsDCZ");
    assert_eq!(
        data_rows(&frames),
        vec![
            vec![Some(b"1".to_vec())],
            vec![Some(b"2".to_vec())],
            vec![Some(b"3".to_vec())]
        ]
    );
    // CommandComplete counts just the final Execute after suspension.
    assert_eq!(decode_command_complete(&frames[7].1), "SELECT 1");
    pg.terminate().await;
}

#[tokio::test]
async fn postgres_extended_execute_skips_known_row_description_without_describe() {
    let (addr, _server) = start_server().await;
    let mut pg = PgClient::connect(addr).await;
    pg.parse("", "SELECT $1::int", &[PgOid::Int4.as_u32()])
        .await;
    pg.bind("", "", &[0], &[Some(b"42")], &[]).await;
    pg.execute("", 0).await;
    let frames = pg.sync().await;
    assert_eq!(tags(&frames), b"12DCZ");
    assert_eq!(data_rows(&frames), vec![vec![Some(b"42".to_vec())]]);
    assert_eq!(decode_command_complete(&frames[3].1), "SELECT 1");
    pg.terminate().await;
}

#[tokio::test]
async fn postgres_extended_repeated_execute_reuses_prepared_shape() {
    let (addr, _server) = start_server().await;
    let mut pg = PgClient::connect(addr).await;
    pg.query("CREATE TABLE pg_ext_repeated (id INT)").await;
    pg.query("INSERT INTO pg_ext_repeated (id) VALUES (42)")
        .await;
    pg.parse(
        "repeated_stmt",
        "SELECT id FROM pg_ext_repeated WHERE id = $1",
        &[PgOid::Int4.as_u32()],
    )
    .await;
    pg.bind(
        "repeated_portal",
        "repeated_stmt",
        &[0],
        &[Some(b"42")],
        &[],
    )
    .await;
    pg.execute("repeated_portal", 0).await;
    pg.execute("repeated_portal", 0).await;
    let frames = pg.sync().await;
    assert_eq!(tags(&frames), b"12TDCCZ");
    assert_eq!(data_rows(&frames), vec![vec![Some(b"42".to_vec())]]);
    assert_eq!(decode_command_complete(&frames[4].1), "SELECT 1");
    assert_eq!(decode_command_complete(&frames[5].1), "SELECT 0");

    // Sync ends the implicit transaction. A fresh Bind can reuse the statement.
    pg.bind(
        "repeated_portal",
        "repeated_stmt",
        &[0],
        &[Some(b"42")],
        &[],
    )
    .await;
    pg.execute("repeated_portal", 0).await;
    let rebound = pg.sync().await;
    assert_eq!(tags(&rebound), b"2TDCZ");
    assert_eq!(data_rows(&rebound), data_rows(&frames));
    pg.terminate().await;
}

#[tokio::test]
async fn postgres_extended_execute_rejects_stale_ddl_epoch() {
    let (addr, _server) = start_server().await;
    let mut pg = PgClient::connect(addr).await;
    pg.query("CREATE TABLE pg_ext_epoch (id INT)").await;
    pg.parse(
        "epoch_stmt",
        "SELECT id FROM pg_ext_epoch WHERE id = $1",
        &[PgOid::Int4.as_u32()],
    )
    .await;
    pg.bind("epoch_portal", "epoch_stmt", &[0], &[Some(b"1")], &[])
        .await;
    assert_eq!(tags(&pg.sync().await), b"12Z");

    pg.execute("epoch_portal", 0).await;
    let expired = pg.sync().await;
    assert_eq!(tags(&expired), b"EZ");
    assert_eq!(
        decode_error_message(&expired[0].1).as_deref(),
        Some("portal \"epoch_portal\" does not exist")
    );

    let ddl = pg
        .query("CREATE INDEX pg_ext_epoch_id ON pg_ext_epoch (id) USING HASH")
        .await;
    assert_no_error(&ddl, "create index");
    pg.bind("epoch_portal", "epoch_stmt", &[0], &[Some(b"1")], &[])
        .await;
    pg.execute("epoch_portal", 0).await;
    let stale = pg.sync().await;
    assert_eq!(tags(&stale), b"2EZ");
    assert_eq!(
        decode_error_message(&stale[1].1).as_deref(),
        Some("prepared_needs_replan")
    );
    pg.terminate().await;
}

#[tokio::test]
async fn postgres_extended_query_supports_binary_text_params_insert_and_close() {
    let (addr, _server) = start_server().await;
    let mut pg = PgClient::connect(addr).await;
    let create = pg
        .query("CREATE TABLE pg_ext_items (id INT, name TEXT)")
        .await;
    assert_eq!(create.last().map(|(t, _)| *t), Some(b'Z'));

    pg.parse(
        "ins",
        "INSERT INTO pg_ext_items (id, name) VALUES ($1, $2)",
        &[PgOid::Int8.as_u32(), PgOid::Text.as_u32()],
    )
    .await;
    pg.bind(
        "ins_portal",
        "ins",
        &[1, 1],
        &[Some(&7i64.to_be_bytes()), Some(b"alice")],
        &[],
    )
    .await;
    pg.execute("ins_portal", 0).await;
    pg.close(b'P', "ins_portal").await;
    pg.close(b'S', "ins").await;
    let ins = pg.sync().await;
    assert_eq!(tags(&ins), b"12C33Z");
    assert_eq!(decode_command_complete(&ins[2].1), "INSERT 0 1");

    pg.parse(
        "sel",
        "SELECT id, name FROM pg_ext_items WHERE id = $1 AND name = $2",
        &[PgOid::Int4.as_u32(), PgOid::Text.as_u32()],
    )
    .await;
    pg.bind(
        "sel_portal",
        "sel",
        &[0],
        &[Some(b"7"), Some(b"alice")],
        &[],
    )
    .await;
    pg.describe(b'P', "sel_portal").await;
    pg.execute("sel_portal", 0).await;
    pg.close(b'P', "sel_portal").await;
    pg.close(b'S', "sel").await;
    let sel = pg.sync().await;
    assert_eq!(tags(&sel), b"12TDC33Z");
    assert_eq!(
        decode_data_row(&sel[3].1),
        vec![Some(b"7".to_vec()), Some(b"alice".to_vec())]
    );
    assert_eq!(decode_command_complete(&sel[4].1), "SELECT 1");
    pg.terminate().await;
}

#[tokio::test]
async fn postgres_extended_ask_binds_question_and_returns_canonical_row() {
    let _ai_addr = start_mock_ai_server();
    let (addr, _server) = start_server().await;
    let mut pg = PgClient::connect(addr).await;
    pg.parse(
        "ask_stmt",
        "ASK $1::text STRICT OFF LIMIT 1",
        &[PgOid::Text.as_u32()],
    )
    .await;
    pg.bind(
        "ask_portal",
        "ask_stmt",
        &[0],
        &[Some(b"why did incident FDD-12313 fail?")],
        &[],
    )
    .await;
    pg.describe(b'P', "ask_portal").await;
    pg.execute("ask_portal", 0).await;
    let frames = pg.sync().await;
    assert_eq!(
        tags(&frames),
        b"12TDCZ",
        "unexpected ASK frames: {:?}",
        frames
            .iter()
            .map(|(t, b)| (*t as char, decode_error_message(b)))
            .collect::<Vec<_>>()
    );
    let columns = decode_row_description(&frames[2].1);
    let col_names: Vec<&str> = columns.iter().map(|(n, _)| n.as_str()).collect();
    assert_eq!(
        col_names,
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
            "validation"
        ]
    );
    for i in [2, 10, 11] {
        assert_eq!(columns[i].1, PgOid::Jsonb.as_u32());
    }
    let cells = decode_data_row(&frames[3].1);
    assert_eq!(cells.len(), 12);
    assert_eq!(
        (cells[0].as_deref(), cells[8].as_deref()),
        (
            Some(b"mock response".as_slice()),
            Some(b"openai".as_slice())
        )
    );
    assert_eq!(decode_command_complete(&frames[4].1), "SELECT 1");
    pg.terminate().await;
}

#[tokio::test]
async fn postgres_retention_preserves_legacy_schema_and_uses_explicit_column() {
    let dir = tempfile::tempdir().expect("dir");
    let path = dir.path().join("retention.rdb");
    let open = || {
        RedDBRuntime::with_options(
            RedDBOptions::persistent(&path)
                .with_storage_profile(reddb::StorageDeployPreset::Serverless.selection())
                .expect("profile"),
        )
        .expect("open")
    };
    {
        let rt = open();
        for sql in [
            "CREATE TABLE legacy_retention (id INT, event_time TIMESTAMP) WITH timestamps = true",
            "INSERT INTO legacy_retention (id, event_time) VALUES (42, 1) WITH TTL 1 h",
            "ALTER TABLE legacy_retention SET RETENTION 30 d",
            "CREATE TABLE explicit_retention (id INT, first_time TIMESTAMP NOT NULL, event_time TIMESTAMP NOT NULL)",
            "INSERT INTO explicit_retention (id, first_time, event_time) VALUES (1, 4000000000, 1), (2, 1, 4000000000)",
        ] {
            rt.execute_query(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
        rt.checkpoint().expect("checkpoint");
    }

    let (addr, server) = start_server_with_runtime(Arc::new(open())).await;
    let mut pg = PgClient::connect(addr).await;
    let queries = [
        "SELECT id, created_at, updated_at FROM legacy_retention",
        "ALTER TABLE explicit_retention SET RETENTION 30 d ON event_time",
        "SELECT id FROM explicit_retention ORDER BY id LIMIT 1",
        "SELECT column_name, data_type FROM information_schema.columns WHERE table_name = 'legacy_retention'",
    ];
    for (idx, sql) in queries.into_iter().enumerate() {
        let frames = pg.query(sql).await;
        assert_no_error(&frames, sql);
        let rows = data_rows(&frames);
        match idx {
            0 => {
                let cols =
                    decode_row_description(&frames.iter().find(|(t, _)| *t == b'T').expect("T").1);
                assert_eq!(
                    cols,
                    ["id", "created_at", "updated_at"]
                        .map(|n| (n.to_owned(), PgOid::Int8.as_u32()))
                        .to_vec()
                );
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0][0].as_deref(), Some(b"42".as_slice()));
            }
            2 => assert_eq!(rows, vec![vec![Some(b"2".to_vec())]]),
            3 => {
                let cols =
                    decode_row_description(&frames.iter().find(|(t, _)| *t == b'T').expect("T").1);
                let name = cols
                    .iter()
                    .position(|(n, _)| n == "column_name")
                    .expect("column_name");
                let ty = cols
                    .iter()
                    .position(|(n, _)| n == "data_type")
                    .expect("data_type");
                assert!(rows
                    .iter()
                    .any(|r| r[name].as_deref() == Some(b"created_at".as_slice())
                        && r[ty].as_deref() == Some(b"bigint".as_slice())));
            }
            _ => {}
        }
    }
    pg.terminate().await;
    server.abort();
    let _ = server.await;
}

#[tokio::test]
async fn postgres_laravel_ddl_binary_jsonb_timestamps_and_alter_not_null() {
    let runtime = Arc::new(RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("rt"));
    let (addr, server) = start_server_with_runtime(Arc::clone(&runtime)).await;
    let mut pg = PgClient::connect(addr).await;

    for sql in [
        r#"CREATE TABLE laravel_items ("id" bigserial not null primary key, "title" varchar(255) not null, "subtitle" varchar(255) null, "score" double precision default -1.5, "meta" jsonb not null default '[]'::jsonb, "published_at" timestamp(0) without time zone null)"#,
        r#"CREATE INDEX laravel_items_pub_idx ON laravel_items USING btree (published_at DESC, id ASC)"#,
    ] {
        assert_no_error(&pg.query(sql).await, sql);
    }

    let ins1 = pg.query("INSERT INTO laravel_items (title, subtitle, published_at) VALUES ('alpha', NULL, '2026-12-10 06:40:00') RETURNING id, score, meta, published_at").await;
    assert_no_error(&ins1, "insert 1");
    let r1 = data_rows(&ins1);
    assert_eq!(
        r1,
        vec![vec![
            Some(b"1".to_vec()),
            Some(b"-1.5".to_vec()),
            Some(b"[]".to_vec()),
            Some(b"2026-12-10 06:40:00+00".to_vec())
        ]]
    );

    let binary_jsonb = [b"\x01".as_slice(), br#"{"source":"pgwire"}"#].concat();
    let pg_ts_micros = 850_200_000_000_000_i64.to_be_bytes();
    pg.parse("ins_bin", "INSERT INTO laravel_items (title, meta, published_at) VALUES ($1::varchar(255), $2::jsonb, $3::timestamp(0) without time zone) RETURNING id, title, meta, published_at", &[PgOid::Varchar.as_u32(), PgOid::Jsonb.as_u32(), PgOid::TimestampTz.as_u32()]).await;
    pg.bind(
        "",
        "ins_bin",
        &[0, 1, 1],
        &[Some(b"beta"), Some(&binary_jsonb), Some(&pg_ts_micros)],
        &[0],
    )
    .await;
    pg.execute("", 0).await;
    let ins2 = pg.sync().await;
    assert_no_error(&ins2, "binary insert");
    assert_eq!(
        data_rows(&ins2),
        vec![vec![
            Some(b"2".to_vec()),
            Some(b"beta".to_vec()),
            Some(br#"{"source":"pgwire"}"#.to_vec()),
            Some(b"2026-12-10 06:40:00+00".to_vec())
        ]]
    );

    assert_no_error(
        &pg.query("ALTER TABLE laravel_items ALTER COLUMN subtitle SET NOT NULL")
            .await,
        "SET NOT NULL",
    );
    assert!(pg
        .query("INSERT INTO laravel_items (title, subtitle) VALUES ('reject_null', NULL)")
        .await
        .iter()
        .any(|(t, _)| *t == b'E'));
    assert_no_error(
        &pg.query("ALTER TABLE laravel_items ALTER COLUMN subtitle DROP NOT NULL")
            .await,
        "DROP NOT NULL",
    );
    assert_no_error(
        &pg.query("INSERT INTO laravel_items (title, subtitle) VALUES ('allow_null', NULL)")
            .await,
        "allow null",
    );

    pg.parse("page_q", "SELECT id, title FROM laravel_items WHERE id BETWEEN $1 AND $2 ORDER BY id ASC LIMIT $3 OFFSET $4", &[PgOid::Int8.as_u32(); 4]).await;
    pg.bind(
        "",
        "page_q",
        &[0],
        &[Some(b"1"), Some(b"4"), Some(b"2"), Some(b"1")],
        &[0],
    )
    .await;
    pg.execute("", 0).await;
    let paged = pg.sync().await;
    assert_no_error(&paged, "pagination");
    let rows = data_rows(&paged);
    assert_eq!(
        (rows.len(), rows[0][0].as_deref(), rows[1][0].as_deref()),
        (2, Some(b"2".as_slice()), Some(b"4".as_slice()))
    );

    pg.terminate().await;
    server.abort();
    let _ = server.await;
}

#[test]
fn mixed_collection_from_any_matches_collection_and_rcollection_for_graph_nodes() {
    use reddb::application::{CreateNodeInput, CreateRowInput, EntityUseCases};
    use reddb_types::Value;

    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("rt");
    let uc = EntityUseCases::new(&rt);
    let mixed = "mixed_compat_col";
    for fields in [
        vec![("title".into(), Value::text("table_item"))],
        vec![(
            "body".into(),
            Value::Json(br#"{"title":"doc_item"}"#.to_vec()),
        )],
    ] {
        uc.create_row(CreateRowInput {
            collection: mixed.into(),
            fields,
            metadata: vec![],
            node_links: vec![],
            vector_links: vec![],
        })
        .expect("row");
    }
    for (label, props) in [
        ("n1", vec![("title".into(), Value::text("graph_item"))]),
        (
            "n2",
            vec![
                ("title".into(), Value::text("custom_prop_node")),
                ("collection".into(), Value::text("user_custom_tag")),
            ],
        ),
    ] {
        uc.create_node(CreateNodeInput {
            collection: mixed.into(),
            label: label.into(),
            node_type: Some("Person".into()),
            properties: props,
            metadata: vec![],
            embeddings: vec![],
            table_links: vec![],
            node_links: vec![],
        })
        .expect("node");
    }

    assert_eq!(
        rt.execute_query(&format!(
            "SELECT rcollection, collection, rkind, title FROM ANY WHERE rcollection = '{mixed}'"
        ))
        .expect("rcol")
        .result
        .records
        .len(),
        4
    );
    let by_col = rt
        .execute_query(&format!(
            "SELECT rcollection, collection, rkind, title FROM ANY WHERE collection = '{mixed}'"
        ))
        .expect("col");
    assert_eq!(by_col.result.records.len(), 3);
    assert!(by_col
        .result
        .records
        .iter()
        .any(|r| r.get("rkind") == Some(&Value::text("node"))));
    let by_custom = rt
        .execute_query(
            "SELECT rcollection, collection, title FROM ANY WHERE collection = 'user_custom_tag'",
        )
        .expect("custom");
    assert_eq!(by_custom.result.records.len(), 1);
    assert_eq!(
        by_custom.result.records[0].get("rcollection"),
        Some(&Value::text(mixed))
    );
}
