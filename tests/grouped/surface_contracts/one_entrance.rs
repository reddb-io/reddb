//! Every way to write a row against every rule of a table.
//!
//! A table keeps its rules only if every way in asks for them. This test sends
//! the same rows through SQL, `COPY`, HTTP, gRPC, RedWire, the PostgreSQL
//! protocol, `red rpc --stdio` and MCP, and compares each answer and the table
//! afterwards with what was written down before the first run.
//!
//! A field is `way rule`, for example `I18 E3`. `KNOWN` lists the fields that
//! are wrong today. The test fails when a field is wrong that isn't in the
//! list, and also when a field of the list is right: then take it out.

use std::io::{Read as _, Write as _};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use reddb::auth::store::AuthStore;
use reddb::auth::AuthConfig;
use reddb::grpc::proto::binary_value::Kind as BinaryKind;
use reddb::grpc::proto::query_value::Kind as QueryKind;
use reddb::grpc::proto::red_db_client::RedDbClient;
use reddb::grpc::proto::{
    BatchInsertChunk, BinaryBulkInsertRequest, BinaryRow, BinaryValue as GrpcBinary,
    JsonBulkCreateRequest, JsonCreateRequest, MutationField, QueryNull, QueryValue,
    TypedCreateRowRequest, UpdateEntityRequest,
};
use reddb::mcp::capability::McpCapability;
use reddb::mcp::server::McpServer;
use reddb::rpc_stdio::EmbeddedRpcSession;
use reddb::server::RedDBServer;
use reddb::wire::postgres::{start_pg_wire_listener_on, PgWireConfig};
use reddb::wire::redwire::start_redwire_listener_on;
use reddb::{GrpcServerOptions, RedDBGrpcServer, RedDBOptions, RedDBRuntime};
use reddb_client::redwire::{Auth, BinaryValue, ConnectOptions, RedWireClient};
use reddb_client::Value as Param;
use reddb_types::Value as Stored;
use reddb_wire::legacy::WireValue;
use reddb_wire::redwire::{
    build_auth_response_frame, build_client_hello_frame, build_request_frame,
    encode_bulk_binary_payload, encode_bulk_stream_rows_payload, encode_bulk_stream_start_payload,
    encode_execute_prepared_payload, encode_prepare_payload, read_frame_async,
    supported_client_preface, write_frame_async, Frame, FrameBuilder, MessageKind,
};
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tonic::transport::Channel;

/// The fields that are wrong today. Nothing is put here without a number in
/// the list of known faults.
const KNOWN: &[&str] = &[];

const TABLE: &str = "(id INT PRIMARY KEY, need TEXT NOT NULL, small INT CHECK (small < 100), \
                     mail TEXT UNIQUE, state TEXT DEFAULT 'new')";

// ---------------------------------------------------------------------------
// Values
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq)]
enum V {
    Null,
    Int(i64),
    Float(f64),
    Text(&'static str),
}
use V::{Float, Int, Null, Text};

type Row = Vec<(&'static str, V)>;

impl V {
    fn sql(self) -> String {
        match self {
            Null => "NULL".into(),
            Int(n) => n.to_string(),
            Float(n) => format!("{n:?}"),
            Text(s) => format!("'{s}'"),
        }
    }

    fn json(self) -> serde_json::Value {
        match self {
            Null => serde_json::Value::Null,
            Int(n) => json!(n),
            Float(n) => json!(n),
            Text(s) => json!(s),
        }
    }

    fn param(self) -> Param {
        match self {
            Null => Param::Null,
            Int(n) => Param::Int(n),
            Float(n) => Param::Float(n),
            Text(s) => Param::Text(s.into()),
        }
    }

    fn binary(self) -> BinaryValue {
        match self {
            Null => BinaryValue::Null,
            Int(n) => BinaryValue::I64(n),
            Float(n) => BinaryValue::F64(n),
            Text(s) => BinaryValue::Text(s.into()),
        }
    }

    fn wire(self) -> WireValue {
        match self {
            Null => WireValue::Null,
            Int(n) => WireValue::I64(n),
            Float(n) => WireValue::F64(n),
            Text(s) => WireValue::Text(s.into()),
        }
    }

    /// The text form of `COPY` and of a PostgreSQL parameter.
    fn text(self) -> Option<String> {
        match self {
            Null => None,
            Int(n) => Some(n.to_string()),
            Float(n) => Some(format!("{n:?}")),
            Text(s) => Some(s.into()),
        }
    }
}

fn names(row: &Row) -> Vec<&'static str> {
    row.iter().map(|(name, _)| *name).collect()
}

fn object(row: &Row) -> serde_json::Value {
    row.iter()
        .map(|(name, value)| (name.to_string(), value.json()))
        .collect::<serde_json::Map<_, _>>()
        .into()
}

fn tuple(row: &Row) -> String {
    let values: Vec<String> = row.iter().map(|(_, value)| value.sql()).collect();
    format!("({})", values.join(", "))
}

fn insert_sql(table: &str, rows: &[Row]) -> String {
    let tuples: Vec<String> = rows.iter().map(tuple).collect();
    format!(
        "INSERT INTO {table} ({}) VALUES {}",
        names(&rows[0]).join(", "),
        tuples.join(", ")
    )
}

fn set_sql(row: &Row) -> String {
    let parts: Vec<String> = row
        .iter()
        .map(|(name, value)| format!("{name} = {}", value.sql()))
        .collect();
    parts.join(", ")
}

// ---------------------------------------------------------------------------
// The server and its clients
// ---------------------------------------------------------------------------

struct Server {
    runtime: Arc<RedDBRuntime>,
    http: SocketAddr,
    grpc: RedDbClient<Channel>,
    redwire: SocketAddr,
    postgres: SocketAddr,
    files: tempfile::TempDir,
}

/// What a way in answered.
enum Answer {
    Ok,
    Refused(String),
    /// This way can't send such a request.
    NotPossible(&'static str),
}

fn answer<T, E: std::fmt::Display>(result: Result<T, E>) -> Answer {
    match result {
        Ok(_) => Answer::Ok,
        Err(error) => Answer::Refused(error.to_string()),
    }
}

impl Server {
    async fn start() -> Self {
        let runtime = Arc::new(RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap());

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let http = listener.local_addr().unwrap();
        RedDBServer::new(runtime.as_ref().clone()).serve_in_background_on(listener);

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let grpc = listener.local_addr().unwrap();
        let server = RedDBGrpcServer::with_options(
            runtime.as_ref().clone(),
            GrpcServerOptions {
                bind_addr: grpc.to_string(),
                tls: None,
            },
            Arc::new(AuthStore::new(AuthConfig::default())),
        );
        tokio::spawn(async move { server.serve_on(listener).await.expect("gRPC server") });

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let redwire = listener.local_addr().unwrap();
        let rt = Arc::clone(&runtime);
        tokio::spawn(async move {
            let _ = start_redwire_listener_on(listener, rt).await;
        });

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let postgres = listener.local_addr().unwrap();
        let config = PgWireConfig {
            bind_addr: postgres.to_string(),
            ..PgWireConfig::default()
        };
        let rt = Arc::clone(&runtime);
        tokio::spawn(async move {
            let _ = start_pg_wire_listener_on(listener, config, rt).await;
        });

        let endpoint = tonic::transport::Endpoint::from_shared(format!("http://{grpc}"))
            .unwrap()
            .timeout(Duration::from_secs(20));
        let mut channel = None;
        for _ in 0..500 {
            if let Ok(connected) = endpoint.connect().await {
                channel = Some(connected);
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        Self {
            runtime,
            http,
            grpc: RedDbClient::new(channel.expect("gRPC server never came up")),
            redwire,
            postgres,
            files: tempfile::tempdir().unwrap(),
        }
    }

    fn sql(&self, sql: &str) {
        self.runtime
            .execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    }

    /// `columns` of every row, in the order of `id`. A value that isn't of the
    /// type of its column looks different: `7` and `'7'`.
    fn rows(&self, table: &str, columns: &str) -> Vec<String> {
        let sql = format!("SELECT {columns} FROM {table} ORDER BY id");
        let result = match self.runtime.execute_query(&sql) {
            Ok(result) => result.result,
            Err(error) => return vec![format!("{sql}: {error}")],
        };
        result
            .records
            .iter()
            .map(|record| {
                let cells: Vec<String> = columns
                    .split(", ")
                    .map(|column| match record.get(column) {
                        None | Some(Stored::Null) => "NULL".into(),
                        Some(Stored::Integer(n)) => n.to_string(),
                        Some(Stored::Text(s)) => format!("'{s}'"),
                        Some(Stored::Float(n)) => format!("{n:?} (float)"),
                        Some(other) => format!("{other:?}"),
                    })
                    .collect();
                cells.join("|")
            })
            .collect()
    }

    fn rid(&self, table: &str) -> u64 {
        let result = self
            .runtime
            .execute_query(&format!("SELECT rid FROM {table} WHERE id = 1"))
            .unwrap()
            .result;
        match result.records[0].get("rid") {
            Some(Stored::Integer(n)) => *n as u64,
            Some(Stored::UnsignedInteger(n)) => *n,
            other => panic!("rid: {other:?}"),
        }
    }

    fn http(&self, method: &str, path: &str, kind: &str, body: String) -> Answer {
        let mut stream = std::net::TcpStream::connect(self.http).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(20)))
            .unwrap();
        write!(
            stream,
            "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\
             Content-Type: {kind}\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        )
        .unwrap();
        let mut raw = Vec::new();
        if let Err(error) = stream.read_to_end(&mut raw) {
            return Answer::Refused(format!("no answer: {error}"));
        }
        let raw = String::from_utf8_lossy(&raw).into_owned();
        let status = raw.split(' ').nth(1).unwrap_or("").to_string();
        let body = raw.split_once("\r\n\r\n").map_or("", |(_, body)| body);
        // A stream has begun its answer with 200 before a row is refused.
        if status.starts_with('2') && !body.contains("\"error\"") {
            Answer::Ok
        } else {
            Answer::Refused(format!("{status} {body}"))
        }
    }

    fn json(&self, method: &str, path: &str, body: serde_json::Value) -> Answer {
        self.http(method, path, "application/json", body.to_string())
    }

    async fn client(&self) -> RedWireClient {
        RedWireClient::connect(
            ConnectOptions::new(self.redwire.ip().to_string(), self.redwire.port())
                .with_auth(Auth::Anonymous),
        )
        .await
        .expect("RedWire connection")
    }

    /// A RedWire connection for the calls that the client library doesn't have.
    async fn frames(&self) -> Frames {
        let mut stream = TcpStream::connect(self.redwire).await.unwrap();
        stream.write_all(&supported_client_preface()).await.unwrap();
        let hello = build_client_hello_frame(1, ["anonymous"], 0, Some("one-entrance")).unwrap();
        write_frame_async(&mut stream, &hello).await.unwrap();
        assert_eq!(
            read_frame_async(&mut stream).await.unwrap().kind,
            MessageKind::HelloAck
        );
        let login = build_auth_response_frame(2, b"{}".to_vec()).unwrap();
        write_frame_async(&mut stream, &login).await.unwrap();
        assert_eq!(
            read_frame_async(&mut stream).await.unwrap().kind,
            MessageKind::AuthOk
        );
        Frames { stream, next: 3 }
    }

    fn stdio(&self, method: &str, params: serde_json::Value) -> Answer {
        let mut session = EmbeddedRpcSession::new(Arc::clone(&self.runtime));
        let request = json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
        let (reply, _) = session.handle(&request.to_string());
        let reply: serde_json::Value = serde_json::from_str(&reply).expect("stdio reply");
        match reply.get("error") {
            None | Some(serde_json::Value::Null) => Answer::Ok,
            Some(error) => Answer::Refused(error.to_string()),
        }
    }

    fn mcp(&self, tool: &str, arguments: serde_json::Value) -> Answer {
        let mut server =
            McpServer::new(self.runtime.as_ref().clone()).with_capability(McpCapability::Write);
        let request = json!({
            "jsonrpc": "2.0", "id": 1, "method": "tools/call",
            "params": {"name": tool, "arguments": arguments},
        });
        let request = reddb::serde_json::from_str(&request.to_string()).expect("MCP request");
        let reply = server.handle_json_rpc(&request).expect("MCP reply");
        let reply: serde_json::Value = serde_json::from_str(&reply).expect("MCP reply");
        if reply.get("error").is_some() || reply["result"]["isError"] == json!(true) {
            Answer::Refused(reply.to_string())
        } else {
            Answer::Ok
        }
    }

    async fn postgres(&self) -> Postgres {
        let mut stream = TcpStream::connect(self.postgres).await.unwrap();
        let mut body = (3u32 << 16).to_be_bytes().to_vec();
        body.extend_from_slice(b"user\0reddb\0\0");
        stream
            .write_all(&((body.len() + 4) as u32).to_be_bytes())
            .await
            .unwrap();
        stream.write_all(&body).await.unwrap();
        let mut postgres = Postgres(stream);
        postgres.until_ready().await;
        postgres
    }
}

struct Frames {
    stream: TcpStream,
    next: u64,
}

impl Frames {
    async fn send(&mut self, kind: MessageKind, payload: Vec<u8>) {
        let frame = build_request_frame(self.next, kind, payload).unwrap();
        self.next += 1;
        write_frame_async(&mut self.stream, &frame).await.unwrap();
    }

    async fn on_stream(&mut self, kind: MessageKind, payload: serde_json::Value) {
        let frame = FrameBuilder::request(self.next)
            .kind(kind)
            .stream_id(1)
            .payload(payload.to_string().into_bytes())
            .build()
            .unwrap();
        self.next += 1;
        write_frame_async(&mut self.stream, &frame).await.unwrap();
    }

    async fn read(&mut self) -> Result<Frame, String> {
        let frame =
            tokio::time::timeout(Duration::from_secs(20), read_frame_async(&mut self.stream))
                .await
                .map_err(|_| "no answer in 20 s".to_string())?
                .map_err(|error| error.to_string())?;
        match frame.kind {
            MessageKind::Error | MessageKind::StreamError => {
                Err(String::from_utf8_lossy(&frame.payload).into_owned())
            }
            _ => Ok(frame),
        }
    }

    async fn prevalidated(&mut self, table: &str, rows: &[Row]) -> Result<(), String> {
        let values: Vec<Vec<WireValue>> = rows.iter().map(wire_row).collect();
        let payload = encode_bulk_binary_payload(table, &names(&rows[0]), &values).unwrap();
        self.send(MessageKind::BulkInsertPrevalidated, payload)
            .await;
        self.read().await.map(drop)
    }

    async fn bulk_stream(&mut self, table: &str, rows: &[Row]) -> Result<(), String> {
        let columns = names(&rows[0]);
        let start = encode_bulk_stream_start_payload(table, &columns).unwrap();
        self.send(MessageKind::BulkStreamStart, start).await;
        self.read().await?;
        let values: Vec<Vec<WireValue>> = rows.iter().map(wire_row).collect();
        let body = encode_bulk_stream_rows_payload(&values, columns.len()).unwrap();
        // The rows have no answer of their own when they are good.
        self.send(MessageKind::BulkStreamRows, body).await;
        self.send(MessageKind::BulkStreamCommit, Vec::new()).await;
        self.read().await.map(drop)
    }

    async fn prepared(&mut self, table: &str, row: &Row) -> Result<(), String> {
        // The literals of the statement become its parameters.
        let template: Row = row
            .iter()
            .map(|(name, _)| match *name {
                "id" | "small" => (*name, Int(0)),
                _ => (*name, Text("x")),
            })
            .collect();
        let sql = insert_sql(table, &[template]);
        let payload = encode_prepare_payload(1, &sql).unwrap();
        self.send(MessageKind::Prepare, payload).await;
        let frame = self.read().await?;
        let prepared = decode_prepared_ok_payload(&frame.payload)?;
        assert_eq!(prepared, row.len(), "parameters of {sql}");
        let payload = encode_execute_prepared_payload(1, &wire_row(row)).unwrap();
        self.send(MessageKind::ExecutePrepared, payload).await;
        self.read().await.map(drop)
    }

    async fn input_stream(&mut self, table: &str, rows: &[Row]) -> Result<(), String> {
        let open = json!({"direction": "in", "target": table, "columns": names(&rows[0])});
        self.on_stream(MessageKind::OpenStream, open).await;
        self.read().await?;
        let rows: Vec<_> = rows.iter().map(object).collect();
        let chunk = json!({"seq": 0, "rows": rows, "terminal": true});
        self.on_stream(MessageKind::StreamChunk, chunk).await;
        self.read().await.map(drop)
    }
}

/// The number of parameters in the answer to `Prepare`: `[statement u32][count u16]`.
fn decode_prepared_ok_payload(payload: &[u8]) -> Result<usize, String> {
    match payload {
        [_, _, _, _, low, high, ..] => Ok(u16::from_le_bytes([*low, *high]) as usize),
        _ => Err(format!("short answer to Prepare: {payload:?}")),
    }
}

fn wire_row(row: &Row) -> Vec<WireValue> {
    row.iter().map(|(_, value)| value.wire()).collect()
}

struct Postgres(TcpStream);

impl Postgres {
    async fn send(&mut self, tag: u8, body: Vec<u8>) {
        let mut frame = vec![tag];
        frame.extend_from_slice(&((body.len() + 4) as u32).to_be_bytes());
        frame.extend_from_slice(&body);
        self.0.write_all(&frame).await.unwrap();
    }

    async fn read(&mut self) -> (u8, Vec<u8>) {
        let tag = self.0.read_u8().await.expect("PostgreSQL answer");
        let length = self.0.read_u32().await.unwrap() as usize - 4;
        let mut body = vec![0; length];
        self.0.read_exact(&mut body).await.unwrap();
        (tag, body)
    }

    async fn until_ready(&mut self) -> Answer {
        let mut answer = Answer::Ok;
        loop {
            match self.read().await {
                (b'E', body) => answer = Answer::Refused(pg_text(&body)),
                (b'Z', _) => return answer,
                _ => {}
            }
        }
    }

    async fn insert(&mut self, table: &str, row: &Row) -> Answer {
        let marks: Vec<String> = (1..=row.len()).map(|n| format!("${n}")).collect();
        let sql = format!(
            "INSERT INTO {table} ({}) VALUES ({})\0",
            names(row).join(", "),
            marks.join(", ")
        );
        let mut parse = vec![0];
        parse.extend_from_slice(sql.as_bytes());
        parse.extend_from_slice(&0i16.to_be_bytes());
        self.send(b'P', parse).await;
        let mut bind = vec![0, 0];
        bind.extend_from_slice(&0i16.to_be_bytes());
        bind.extend_from_slice(&(row.len() as i16).to_be_bytes());
        for (_, value) in row {
            match value.text() {
                None => bind.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(text) => {
                    bind.extend_from_slice(&(text.len() as i32).to_be_bytes());
                    bind.extend_from_slice(text.as_bytes());
                }
            }
        }
        bind.extend_from_slice(&0i16.to_be_bytes());
        self.send(b'B', bind).await;
        self.send(b'E', vec![0, 0, 0, 0, 0]).await;
        self.send(b'S', Vec::new()).await;
        self.until_ready().await
    }

    async fn copy(&mut self, table: &str, rows: &[Row]) -> Answer {
        let sql = format!(
            "COPY {table} ({}) FROM STDIN WITH (FORMAT csv)\0",
            names(&rows[0]).join(", ")
        );
        self.send(b'Q', sql.into_bytes()).await;
        match self.read().await {
            (b'G', _) => {}
            (b'E', body) => {
                self.until_ready().await;
                return Answer::Refused(pg_text(&body));
            }
            (tag, _) => panic!("answer to COPY: {}", tag as char),
        }
        self.send(b'd', csv(rows).into_bytes()).await;
        self.send(b'c', Vec::new()).await;
        self.until_ready().await
    }
}

fn pg_text(body: &[u8]) -> String {
    String::from_utf8_lossy(body).replace('\0', " ")
}

fn csv(rows: &[Row]) -> String {
    rows.iter()
        .map(|row| {
            let cells: Vec<String> = row
                .iter()
                .map(|(_, value)| value.text().unwrap_or_default())
                .collect();
            cells.join(",") + "\n"
        })
        .collect()
}

// ---------------------------------------------------------------------------
// The ways in
// ---------------------------------------------------------------------------

/// Name, what it is, and whether one request carries one row only.
const INSERTS: &[(&str, &str, bool)] = &[
    ("I1", "SQL, one row", true),
    ("I2", "SQL, several rows", false),
    ("I3", "SQL with parameters", true),
    ("I4", "SQL INSERT … SELECT", false),
    ("I5", "SQL in a transaction", false),
    ("I6", "SQL ON CONFLICT DO NOTHING", true),
    ("I7", "COPY from a file", false),
    ("I8", "HTTP rows", true),
    ("I9", "HTTP bulk/rows", false),
    ("I10", "HTTP streams/input", false),
    ("I11", "gRPC CreateRow", true),
    ("I12", "gRPC CreateRowTyped", true),
    ("I13", "gRPC BulkCreateRows", false),
    ("I14", "gRPC BulkInsertBinary", false),
    ("I15", "gRPC BatchInsert", false),
    ("I16", "RedWire BulkInsert", false),
    ("I17", "RedWire BulkInsertBinary", false),
    ("I18", "RedWire BulkInsertPrevalidated", false),
    ("I19", "RedWire bulk stream", false),
    ("I20", "RedWire TypedInsert", true),
    ("I21", "RedWire prepared statement", true),
    ("I22", "PostgreSQL protocol, parameters", true),
    ("I23", "PostgreSQL protocol, COPY FROM STDIN", false),
    ("I24", "RedWire input stream", false),
    ("I25", "stdio insert", true),
    ("I26", "stdio bulk_insert", false),
    ("I27", "MCP reddb_insert_row", true),
];

/// `beside` puts a name that the server doesn't know beside `fields`.
async fn insert(server: &Server, way: &str, table: &str, rows: &[Row], beside: bool) -> Answer {
    let row = &rows[0];
    let mut grpc = server.grpc.clone();
    let collection = table.to_string();
    let fields = |row: &Row| {
        if beside {
            json!({ "fields": object(row), "nme": "x" })
        } else {
            json!({ "fields": object(row) })
        }
    };
    match way {
        "I1" | "I2" => answer(server.runtime.execute_query(&insert_sql(table, rows))),
        "I3" => {
            let marks: Vec<String> = (1..=row.len()).map(|n| format!("${n}")).collect();
            let sql = format!(
                "INSERT INTO {table} ({}) VALUES ({})",
                names(row).join(", "),
                marks.join(", ")
            );
            let values: Vec<Param> = row.iter().map(|(_, value)| value.param()).collect();
            answer(server.client().await.query_with(&sql, &values).await)
        }
        "I4" => {
            // A table that takes every name keeps the values as they are sent.
            let source = format!("{table}_from");
            server.sql(&format!("CREATE TABLE {source} (k INT)"));
            for (k, row) in rows.iter().enumerate() {
                let mut from = row.clone();
                from.push(("k", Int(k as i64)));
                server.sql(&insert_sql(&source, &[from]));
            }
            let columns = names(row).join(", ");
            answer(server.runtime.execute_query(&format!(
                "INSERT INTO {table} ({columns}) SELECT {columns} FROM {source} ORDER BY k"
            )))
        }
        "I5" => {
            let mut client = server.client().await;
            client.query("BEGIN").await.expect("BEGIN");
            if let Err(error) = client.query(&insert_sql(table, rows)).await {
                let _ = client.query("ROLLBACK").await;
                return Answer::Refused(error.to_string());
            }
            answer(client.query("COMMIT").await)
        }
        "I6" => answer(server.runtime.execute_query(&format!(
            "{} ON CONFLICT (id) DO NOTHING",
            insert_sql(table, rows)
        ))),
        "I7" => {
            let path = server.files.path().join(format!("{table}.csv"));
            let text = format!("{}\n{}", names(row).join(","), csv(rows));
            std::fs::write(&path, text).unwrap();
            answer(server.runtime.execute_query(&format!(
                "COPY {table} FROM '{}' WITH (FORMAT csv, HEADER true)",
                path.display().to_string().replace('\\', "/")
            )))
        }
        "I8" => server.json("POST", &format!("/collections/{table}/rows"), fields(row)),
        "I9" => server.json(
            "POST",
            &format!("/collections/{table}/bulk/rows"),
            json!({ "items": rows.iter().map(fields).collect::<Vec<_>>() }),
        ),
        "I10" => {
            let open = json!({"open": {"target": table, "columns": names(row)}});
            let mut body = format!("{open}\n");
            for row in rows {
                body += &format!("{}\n", json!({ "row": object(row) }));
            }
            server.http("POST", "/streams/input", "application/x-ndjson", body)
        }
        "I11" => answer(
            grpc.create_row(JsonCreateRequest {
                collection,
                payload_json: fields(row).to_string(),
            })
            .await,
        ),
        "I12" => answer(
            grpc.create_row_typed(TypedCreateRowRequest {
                collection,
                fields: row
                    .iter()
                    .map(|(name, value)| MutationField {
                        name: name.to_string(),
                        value: Some(QueryValue {
                            kind: Some(match *value {
                                Null => QueryKind::NullValue(QueryNull {}),
                                Int(n) => QueryKind::IntValue(n),
                                Float(n) => QueryKind::FloatValue(n),
                                Text(s) => QueryKind::TextValue(s.into()),
                            }),
                        }),
                    })
                    .collect(),
            })
            .await,
        ),
        "I13" => answer(
            grpc.bulk_create_rows(JsonBulkCreateRequest {
                collection,
                payload_json: rows.iter().map(|row| fields(row).to_string()).collect(),
            })
            .await,
        ),
        "I14" => answer(
            grpc.bulk_insert_binary(BinaryBulkInsertRequest {
                collection,
                field_names: names(row).iter().map(|name| name.to_string()).collect(),
                rows: rows
                    .iter()
                    .map(|row| BinaryRow {
                        values: row
                            .iter()
                            .map(|(_, value)| GrpcBinary {
                                kind: match *value {
                                    Null => None,
                                    Int(n) => Some(BinaryKind::IntValue(n)),
                                    Float(n) => Some(BinaryKind::FloatValue(n)),
                                    Text(s) => Some(BinaryKind::TextValue(s.into())),
                                },
                            })
                            .collect(),
                    })
                    .collect(),
            })
            .await,
        ),
        "I15" => {
            let chunks: Vec<BatchInsertChunk> = rows
                .iter()
                .map(|row| BatchInsertChunk {
                    collection: table.to_string(),
                    row_json: fields(row).to_string(),
                })
                .collect();
            answer(grpc.batch_insert(tokio_stream::iter(chunks)).await)
        }
        "I16" => {
            let mut client = server.client().await;
            match rows {
                [row] => answer(client.insert(table, object(row)).await),
                rows => answer(
                    client
                        .bulk_insert(table, rows.iter().map(object).collect())
                        .await,
                ),
            }
        }
        "I17" => {
            let values: Vec<Vec<BinaryValue>> = rows
                .iter()
                .map(|row| row.iter().map(|(_, value)| value.binary()).collect())
                .collect();
            answer(
                server
                    .client()
                    .await
                    .bulk_insert_binary(table, &names(row), &values)
                    .await,
            )
        }
        "I18" => answer(server.frames().await.prevalidated(table, rows).await),
        "I19" => answer(server.frames().await.bulk_stream(table, rows).await),
        "I20" => {
            let values: Vec<(String, Param)> = row
                .iter()
                .map(|(name, value)| (name.to_string(), value.param()))
                .collect();
            answer(server.client().await.typed_insert(table, &values).await)
        }
        "I21" => answer(server.frames().await.prepared(table, row).await),
        "I22" => server.postgres().await.insert(table, row).await,
        "I23" => server.postgres().await.copy(table, rows).await,
        "I24" => answer(server.frames().await.input_stream(table, rows).await),
        "I25" => server.stdio(
            "insert",
            json!({"collection": table, "payload": object(row)}),
        ),
        "I26" => server.stdio(
            "bulk_insert",
            json!({
                "collection": table,
                "payloads": rows.iter().map(object).collect::<Vec<_>>(),
            }),
        ),
        "I27" => server.mcp(
            "reddb_insert_row",
            json!({"collection": table, "data": object(row)}),
        ),
        other => panic!("way {other}"),
    }
}

const CHANGES: &[(&str, &str)] = &[
    ("U1", "SQL UPDATE by key"),
    ("U2", "SQL UPDATE with a filter"),
    ("U3", "SQL UPDATE with parameters"),
    ("U4", "SQL ON CONFLICT DO UPDATE"),
    ("U6", "HTTP PATCH, fields"),
    ("U7", "HTTP PATCH, operations"),
    ("U8", "gRPC PatchEntity"),
    ("U9", "HTTP counter, set and consolidate"),
    ("U10", "MCP reddb_update"),
];

/// Changes the row with `id` 1.
async fn change(server: &Server, way: &str, table: &str, set: &Row) -> Answer {
    let entity = |table: &str| format!("/collections/{table}/entities/{}", server.rid(table));
    match way {
        "U1" => answer(
            server
                .runtime
                .execute_query(&format!("UPDATE {table} SET {} WHERE id = 1", set_sql(set))),
        ),
        "U2" => answer(server.runtime.execute_query(&format!(
            "UPDATE {table} SET {} WHERE need = 'a' AND id < 5",
            set_sql(set)
        ))),
        "U3" => {
            let parts: Vec<String> = set
                .iter()
                .enumerate()
                .map(|(n, (name, _))| format!("{name} = ${}", n + 1))
                .collect();
            let sql = format!("UPDATE {table} SET {} WHERE id = 1", parts.join(", "));
            let values: Vec<Param> = set.iter().map(|(_, value)| value.param()).collect();
            answer(server.client().await.query_with(&sql, &values).await)
        }
        "U4" => answer(server.runtime.execute_query(&format!(
            "INSERT INTO {table} (id, need) VALUES (1, 'a') ON CONFLICT (id) DO UPDATE SET {}",
            set_sql(set)
        ))),
        "U6" => server.json("PATCH", &entity(table), json!({ "fields": object(set) })),
        "U7" => {
            let operations: Vec<_> = set
                .iter()
                .map(|(name, value)| {
                    json!({"op": "set", "path": format!("/fields/{name}"), "value": value.json()})
                })
                .collect();
            server.json("PATCH", &entity(table), json!({ "operations": operations }))
        }
        "U8" => answer(
            server
                .grpc
                .clone()
                .patch_entity(UpdateEntityRequest {
                    collection: table.to_string(),
                    id: server.rid(table),
                    payload_json: json!({ "fields": object(set) }).to_string(),
                })
                .await,
        ),
        "U9" => {
            let [(name, Int(value))] = set.as_slice() else {
                return Answer::NotPossible("a counter takes one number");
            };
            let body = json!({"id": server.rid(table), "value": value});
            match server.json("POST", &format!("/ec/{table}/{name}/set"), body) {
                Answer::Ok => server.json(
                    "POST",
                    &format!("/ec/{table}/{name}/consolidate"),
                    json!({}),
                ),
                refused => refused,
            }
        }
        "U10" => server.mcp(
            "reddb_update",
            json!({"collection": table, "set": object(set), "where_filter": "id = 1"}),
        ),
        other => panic!("way {other}"),
    }
}

// ---------------------------------------------------------------------------
// The rules
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq)]
enum Table {
    Plain,
    /// Without a primary key and a unique column: some ways in are shorter there.
    NoKey,
    Strict,
    AppendOnly,
}

#[derive(Clone, Copy)]
enum Want {
    /// An error, and the table as before.
    Refused,
    /// The rows of the table afterwards, besides those before.
    Rows(&'static [&'static str]),
    /// One of both.
    RowsOrRefused(&'static [&'static str]),
    /// Only printed.
    Apart,
}

/// One rule: what is sent, and what must come out.
#[derive(Clone)]
struct Rule {
    name: &'static str,
    table: Table,
    rows: Vec<Row>,
    /// What is read afterwards.
    columns: &'static str,
    want: Want,
    /// One of these words must be in the message of a refusal.
    says: &'static [&'static str],
}

const ALL: &str = "id, need, small, mail, state";
const WITH_NME: &str = "id, need, small, mail, state, nme";

fn insert_rules() -> Vec<Rule> {
    let rule = |name, rows: Vec<Row>, want, says| Rule {
        name,
        table: Table::Plain,
        rows,
        columns: ALL,
        want,
        says,
    };
    let row = |id: V, need: V, small: V, mail: V| -> Row {
        vec![("id", id), ("need", need), ("small", small), ("mail", mail)]
    };
    let good = || row(Int(2), Text("b"), Int(2), Text("two@x"));
    let with = |name: &'static str, value: V| {
        let mut row = good();
        row.push((name, value));
        row
    };
    let list = |need: V| {
        vec![
            row(Int(2), Text("b"), Int(2), Text("two@x")),
            row(Int(3), need, Int(3), Text("three@x")),
            row(Int(4), Text("d"), Int(4), Text("four@x")),
        ]
    };
    use Want::{Apart, Refused, Rows, RowsOrRefused};
    let mut rules = vec![
        rule(
            "E1",
            vec![with("state", Text("s"))],
            Rows(&["2|'b'|2|'two@x'|'s'"]),
            &[],
        ),
        rule(
            "E2",
            vec![vec![
                ("id", Int(2)),
                ("small", Int(2)),
                ("mail", Text("two@x")),
            ]],
            Refused,
            &["need"],
        ),
        rule(
            "E3",
            vec![row(Int(2), Null, Int(2), Text("two@x"))],
            Refused,
            &["need"],
        ),
        rule(
            "E4",
            vec![row(Int(2), Text("b"), Int(100), Text("two@x"))],
            Refused,
            &["small", "CHECK"],
        ),
        rule(
            "E5",
            vec![row(Int(2), Text("b"), Null, Text("two@x"))],
            Rows(&["2|'b'|NULL|'two@x'|'new'"]),
            &[],
        ),
        rule(
            "E6",
            vec![row(Int(1), Text("b"), Int(2), Text("two@x"))],
            Refused,
            &["id", "PRIMARY KEY"],
        ),
        rule(
            "E7a",
            vec![row(Null, Text("b"), Int(2), Text("two@x"))],
            Refused,
            &["id", "PRIMARY KEY"],
        ),
        rule(
            "E7b",
            vec![vec![
                ("need", Text("b")),
                ("small", Int(2)),
                ("mail", Text("two@x")),
            ]],
            Refused,
            &["id", "PRIMARY KEY"],
        ),
        rule(
            "E8",
            vec![row(Int(2), Text("b"), Int(2), Text("one@x"))],
            Refused,
            &["mail", "UNIQUE"],
        ),
        rule(
            "E9",
            vec![
                row(Int(2), Text("b"), Int(2), Null),
                row(Int(3), Text("c"), Int(3), Null),
            ],
            Rows(&["2|'b'|2|NULL|'new'", "3|'c'|3|NULL|'new'"]),
            &[],
        ),
        rule(
            "E10",
            vec![
                row(Int(5), Text("b"), Int(2), Text("two@x")),
                row(Int(5), Text("c"), Int(3), Text("three@x")),
            ],
            Refused,
            &["id", "PRIMARY KEY"],
        ),
        rule("E11", vec![good()], Rows(&["2|'b'|2|'two@x'|'new'"]), &[]),
        rule(
            "E12",
            vec![with("state", Null)],
            Rows(&["2|'b'|2|'two@x'|NULL"]),
            &[],
        ),
        rule(
            "E13",
            vec![row(Int(2), Text("b"), Text("abc"), Text("two@x"))],
            Refused,
            &["small"],
        ),
        rule(
            "E14",
            vec![row(Int(2), Text("b"), Text("7"), Text("two@x"))],
            RowsOrRefused(&["2|'b'|7|'two@x'|'new'"]),
            &["small"],
        ),
        rule(
            "E15",
            vec![row(Int(2), Text("b"), Float(1.5), Text("two@x"))],
            Apart,
            &[],
        ),
        Rule {
            table: Table::Strict,
            ..rule("E16", vec![with("nme", Text("x"))], Refused, &["nme"])
        },
        Rule {
            columns: WITH_NME,
            ..rule(
                "E17",
                vec![with("nme", Text("x"))],
                Rows(&["2|'b'|2|'two@x'|'new'|'x'"]),
                &[],
            )
        },
        Rule {
            columns: "id, state, STATE",
            ..rule("E18", vec![with("STATE", Text("x"))], Apart, &[])
        },
        rule("E19", list(Null), Refused, &["need"]),
        Rule {
            table: Table::AppendOnly,
            columns: "id, need",
            ..rule(
                "E20",
                vec![vec![("id", Int(2)), ("need", Text("b"))]],
                Rows(&["2|'b'"]),
                &[],
            )
        },
        // Runs on the table of E19: the corrected list after the refused one.
        rule(
            "E21",
            list(Text("c")),
            Rows(&[
                "2|'b'|2|'two@x'|'new'",
                "3|'c'|3|'three@x'|'new'",
                "4|'d'|4|'four@x'|'new'",
            ]),
            &[],
        ),
        // The way in puts the name beside `fields`, where the server doesn't
        // know it: only the ways of `BESIDE_FIELDS`.
        rule("E22", vec![good()], Refused, &["nme"]),
    ];
    // The rules that don't need a key, on a table without one.
    for (name, like) in [
        ("N1", "E1"),
        ("N2", "E2"),
        ("N3", "E3"),
        ("N4", "E4"),
        ("N5", "E5"),
        ("N11", "E11"),
        ("N12", "E12"),
        ("N13", "E13"),
        ("N14", "E14"),
        ("N17", "E17"),
        ("N19", "E19"),
    ] {
        let position = rules.iter().position(|rule| rule.name == like).unwrap();
        let rule = Rule {
            name,
            table: Table::NoKey,
            ..rules[position].clone()
        };
        rules.push(rule);
    }
    rules
}

/// The ways in that send a row as `{"fields": {…}}`.
const BESIDE_FIELDS: &[&str] = &["I8", "I9", "I11", "I13", "I15"];

fn change_rules() -> Vec<Rule> {
    let rule = |name, set: Row, want, says| Rule {
        name,
        table: Table::Plain,
        rows: vec![set],
        columns: ALL,
        want,
        says,
    };
    use Want::{Apart, Refused, Rows};
    const NINE: &str = "9|'z'|9|'nine@x'|'old'";
    vec![
        // `small`, and not `state`: a counter can send it too.
        rule(
            "F1",
            vec![("small", Int(5))],
            Rows(&["1|'a'|5|'one@x'|'old'", NINE]),
            &[],
        ),
        rule("F2", vec![("need", Null)], Refused, &["need"]),
        rule(
            "F3",
            vec![("small", Int(100))],
            Refused,
            &["small", "CHECK"],
        ),
        rule(
            "F4",
            vec![("mail", Text("nine@x"))],
            Refused,
            &["mail", "UNIQUE"],
        ),
        rule(
            "F6",
            vec![("mail", Text("one@x"))],
            Rows(&["1|'a'|1|'one@x'|'old'", NINE]),
            &[],
        ),
        rule("F7", vec![("small", Text("abc"))], Refused, &["small"]),
        Rule {
            table: Table::Strict,
            ..rule("F8", vec![("nme", Text("x"))], Refused, &["nme"])
        },
        Rule {
            columns: WITH_NME,
            ..rule(
                "F9",
                vec![("nme", Text("x"))],
                Rows(&["1|'a'|1|'one@x'|'old'|'x'", "9|'z'|9|'nine@x'|'old'|NULL"]),
                &[],
            )
        },
        Rule {
            columns: "id, state, STATE",
            ..rule("F10", vec![("STATE", Text("x"))], Apart, &[])
        },
        Rule {
            table: Table::AppendOnly,
            columns: "id, need, n",
            ..rule("F12", vec![("n", Int(5))], Refused, &["APPEND"])
        },
    ]
}

// ---------------------------------------------------------------------------
// The run
// ---------------------------------------------------------------------------

#[derive(Default)]
struct Outcome {
    lines: Vec<String>,
    counted: usize,
    not_possible: usize,
    wrong: Vec<String>,
    silent: Vec<String>,
}

impl Outcome {
    /// `before` are the rows that the table held, `want` those that must be added.
    fn compare(
        &mut self,
        way: &str,
        rule: &Rule,
        before: &[String],
        got: Answer,
        after: Vec<String>,
        replace: bool,
    ) {
        let field = format!("{way} {}", rule.name);
        let (refused, message) = match &got {
            Answer::Ok => (false, String::new()),
            Answer::Refused(message) => (true, message.trim().replace(['\n', '\r'], " ")),
            Answer::NotPossible(reason) => {
                self.not_possible += 1;
                self.lines
                    .push(format!("{field:<9} not possible: {reason}"));
                return;
            }
        };
        let rows = |added: &[&str]| {
            let mut rows = if replace { Vec::new() } else { before.to_vec() };
            rows.extend(added.iter().map(|row| row.to_string()));
            rows
        };
        let stopped = refused && after == before;
        let right = match rule.want {
            Want::Refused => stopped,
            Want::Rows(added) => !refused && after == rows(added),
            Want::RowsOrRefused(added) => stopped || (!refused && after == rows(added)),
            Want::Apart => {
                self.lines.push(format!(
                    "{field:<9} apart: {} {after:?} {}",
                    if refused { "refused" } else { "OK" },
                    short(&message)
                ));
                return;
            }
        };
        self.counted += 1;
        if !right {
            self.wrong.push(field.clone());
        } else if refused
            && !rule
                .says
                .iter()
                .any(|word| message.to_lowercase().contains(&word.to_lowercase()))
        {
            self.silent.push(field.clone());
        }
        let expected = match rule.want {
            Want::Refused => "refused".to_string(),
            Want::Rows(added) => format!("{:?}", rows(added)),
            Want::RowsOrRefused(added) => format!("refused or {:?}", rows(added)),
            Want::Apart => String::new(),
        };
        self.lines.push(format!(
            "{field:<9} {} expected {expected}, got {} {after:?} {}",
            if right { "right" } else { "WRONG" },
            if refused { "refused" } else { "OK" },
            short(&message)
        ));
    }
}

fn short(message: &str) -> String {
    message.chars().take(160).collect()
}

fn create(server: &Server, table: &str, kind: Table, second: bool) {
    if kind == Table::AppendOnly {
        server.sql(&format!(
            "CREATE TABLE {table} (id INT PRIMARY KEY, need TEXT, n INT) APPEND ONLY"
        ));
        server.sql(&format!(
            "INSERT INTO {table} (id, need, n) VALUES (1, 'a', 1)"
        ));
        return;
    }
    let columns = match kind {
        Table::NoKey => TABLE.replace(" PRIMARY KEY", "").replace(" UNIQUE", ""),
        _ => TABLE.to_string(),
    };
    let strict = if kind == Table::Strict { " STRICT" } else { "" };
    server.sql(&format!("CREATE TABLE {table} {columns}{strict}"));
    let mut rows = vec!["(1, 'a', 1, 'one@x', 'old')"];
    if second {
        rows.push("(9, 'z', 9, 'nine@x', 'old')");
    }
    server.sql(&format!(
        "INSERT INTO {table} (id, need, small, mail, state) VALUES {}",
        rows.join(", ")
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_way_in_keeps_the_rules_of_the_table() {
    let server = Server::start().await;
    let mut outcome = Outcome::default();

    for (way, what, one_row) in INSERTS {
        outcome.lines.push(format!("--- {way}: {what}"));
        for rule in insert_rules() {
            if *one_row && matches!(rule.name, "E10" | "E19" | "E21" | "N19") {
                continue;
            }
            let beside = rule.name == "E22";
            if beside && !BESIDE_FIELDS.contains(way) {
                continue;
            }
            let on = if rule.name == "E21" { "E19" } else { rule.name };
            let table = format!("t_{way}_{on}").to_lowercase();
            if on == rule.name {
                create(&server, &table, rule.table, false);
            }
            let before = match rule.name {
                "E21" => vec!["1|'a'|1|'one@x'|'old'".to_string()],
                _ => server.rows(&table, rule.columns),
            };
            let got = if *one_row {
                let mut got = Answer::Ok;
                for row in &rule.rows {
                    got = insert(&server, way, &table, std::slice::from_ref(row), beside).await;
                    if !matches!(got, Answer::Ok) {
                        break;
                    }
                }
                got
            } else {
                insert(&server, way, &table, &rule.rows, beside).await
            };
            let after = server.rows(&table, rule.columns);
            // `DO NOTHING` is no error.
            let rule = match (*way, rule.name) {
                ("I6", "E6") => Rule {
                    want: Want::Rows(&[]),
                    ..rule
                },
                _ => rule,
            };
            outcome.compare(way, &rule, &before, got, after, false);
        }
    }

    for (way, what) in CHANGES {
        outcome.lines.push(format!("--- {way}: {what}"));
        for rule in change_rules() {
            let table = format!("t_{way}_{}", rule.name).to_lowercase();
            create(&server, &table, rule.table, true);
            let before = server.rows(&table, rule.columns);
            let got = change(&server, way, &table, &rule.rows[0]).await;
            let after = server.rows(&table, rule.columns);
            outcome.compare(way, &rule, &before, got, after, true);
        }
    }

    // Changes that only some of the ways can send.
    let refused = |name, says| Rule {
        name,
        table: Table::Plain,
        rows: Vec::new(),
        columns: ALL,
        want: Want::Refused,
        says,
    };
    for (way, name, says, set) in [
        (
            "U2",
            "F5",
            &["mail", "UNIQUE"] as &[&str],
            "mail = 'same@x'",
        ),
        (
            "U2",
            "F13",
            &["small", "CHECK"] as &[&str],
            "small = small + 91",
        ),
    ] {
        let table = format!("t_{way}_{name}").to_lowercase();
        create(&server, &table, Table::Plain, true);
        let before = server.rows(&table, ALL);
        let got = answer(
            server
                .runtime
                .execute_query(&format!("UPDATE {table} SET {set} WHERE id < 20")),
        );
        let after = server.rows(&table, ALL);
        outcome.compare(way, &refused(name, says), &before, got, after, true);
    }
    {
        let table = "t_u10_f5";
        create(&server, table, Table::Plain, true);
        let before = server.rows(table, ALL);
        let got = server.mcp(
            "reddb_update",
            json!({"collection": table, "set": {"mail": "same@x"}, "where_filter": "id < 20"}),
        );
        let after = server.rows(table, ALL);
        let rule = refused("F5", &["mail", "UNIQUE"]);
        outcome.compare("U10", &rule, &before, got, after, true);
    }
    // A plain object without `fields`: a change or an error, never only OK.
    for way in ["U6", "U8"] {
        let table = format!("t_{way}_f11").to_lowercase();
        create(&server, &table, Table::Plain, true);
        let before = server.rows(&table, ALL);
        let body = json!({"state": "x"});
        let got = if way == "U6" {
            let path = format!("/collections/{table}/entities/{}", server.rid(&table));
            server.json("PATCH", &path, body)
        } else {
            let request = UpdateEntityRequest {
                collection: table.clone(),
                id: server.rid(&table),
                payload_json: body.to_string(),
            };
            answer(server.grpc.clone().patch_entity(request).await)
        };
        let after = server.rows(&table, ALL);
        let rule = Rule {
            want: Want::RowsOrRefused(&["1|'a'|1|'one@x'|'x'", "9|'z'|9|'nine@x'|'old'"]),
            ..refused("F11", &["state", "fields"])
        };
        outcome.compare(way, &rule, &before, got, after, true);
    }

    for line in &outcome.lines {
        println!("{line}");
    }
    println!(
        "FIELDS {} WRONG {} NOT POSSIBLE {} REFUSED WITHOUT A NAME {}",
        outcome.counted,
        outcome.wrong.len(),
        outcome.not_possible,
        outcome.silent.len()
    );
    println!("WRONG {:?}", outcome.wrong);
    println!("REFUSED WITHOUT A NAME {:?}", outcome.silent);

    let new: Vec<_> = outcome
        .wrong
        .iter()
        .filter(|field| !KNOWN.contains(&field.as_str()))
        .collect();
    let repaired: Vec<_> = KNOWN
        .iter()
        .filter(|field| !outcome.wrong.iter().any(|wrong| wrong == *field))
        .collect();
    assert!(
        new.is_empty() && repaired.is_empty(),
        "wrong, and not in KNOWN: {new:?}\nright now, take them out of KNOWN: {repaired:?}"
    );
}
