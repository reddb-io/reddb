//! Issue #1354 — Cross-transport result equivalence harness across embedded,
//! HTTP, gRPC, RedWire, and PG-wire against a single shared [`RedDBRuntime`].

#![cfg(all(feature = "redwire", feature = "embedded"))]

use std::io::{Read as _, Write as _};
use std::net::{SocketAddr, TcpListener};
use std::sync::Arc;
use std::time::Duration;

use reddb::auth::store::AuthStore;
use reddb::auth::AuthConfig;
use reddb::grpc::proto::red_db_client::RedDbClient;
use reddb::grpc::proto::QueryRequest;
use reddb::server::RedDBServer;
use reddb::wire::postgres::{start_pg_wire_listener, PgWireConfig};
use reddb::wire::redwire::start_redwire_listener_on;
use reddb::{GrpcServerOptions, RedDBGrpcServer, RedDBOptions, RedDBRuntime};
use reddb_client::redwire::{Auth, ConnectOptions, RedWireClient};
use reddb_client::{QueryResult, Value as ClientValue, ValueOut};
use reddb_types::Value as StorageValue;
use serde_json::json;
use tonic::transport::Endpoint;

use crate::support::{pick_port, wait_for_port};

const TABLE: &str = "xport_equiv_1354";
const SELECT_SQL: &str = "SELECT id, label FROM xport_equiv_1354 ORDER BY id";
const SELECT_SQL_REDWIRE: &str = "SELECT id, label FROM xport_equiv_1354 WHERE id > $1 ORDER BY id";

type NormResult = (Vec<String>, Vec<Vec<String>>);
type DocumentCrudTrace = Vec<(&'static str, NormResult)>;

struct FiveTransports {
    runtime: Arc<RedDBRuntime>,
    http_addr: SocketAddr,
    grpc_port: u16,
    wire_addr: SocketAddr,
    pg_addr: SocketAddr,
}

impl FiveTransports {
    async fn start(runtime: Arc<RedDBRuntime>) -> Self {
        let http_listener = TcpListener::bind("127.0.0.1:0").expect("http bind");
        let http_addr = http_listener.local_addr().expect("http addr");
        RedDBServer::new(runtime.as_ref().clone()).serve_in_background_on(http_listener);

        let grpc_port = pick_port();
        let grpc_server = RedDBGrpcServer::with_options(
            runtime.as_ref().clone(),
            GrpcServerOptions {
                bind_addr: format!("127.0.0.1:{grpc_port}"),
                tls: None,
            },
            Arc::new(AuthStore::new(AuthConfig::default())),
        );
        tokio::spawn(async move {
            let _ = grpc_server.serve().await;
        });
        wait_for_port(grpc_port, 10_000).await;

        let wire_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("redwire bind");
        let wire_addr = wire_listener.local_addr().expect("redwire addr");
        let rt_wire = Arc::clone(&runtime);
        tokio::spawn(async move {
            let _ = start_redwire_listener_on(wire_listener, rt_wire).await;
        });
        wait_for_port(wire_addr.port(), 10_000).await;

        let pg_port = pick_port();
        let pg_cfg = PgWireConfig {
            bind_addr: format!("127.0.0.1:{pg_port}"),
            ..PgWireConfig::default()
        };
        let rt_pg = Arc::clone(&runtime);
        tokio::spawn(async move {
            let _ = start_pg_wire_listener(pg_cfg, rt_pg).await;
        });
        wait_for_port(pg_port, 10_000).await;
        let pg_addr: SocketAddr = format!("127.0.0.1:{pg_port}").parse().expect("pg addr");

        Self {
            runtime,
            http_addr,
            grpc_port,
            wire_addr,
            pg_addr,
        }
    }
}

#[derive(Clone, Copy)]
enum Transport {
    Embedded,
    Http,
    Grpc,
    Redwire,
    Pgwire,
}

impl Transport {
    const ALL: [(&'static str, Self); 5] = [
        ("embedded", Self::Embedded),
        ("http", Self::Http),
        ("grpc", Self::Grpc),
        ("redwire", Self::Redwire),
        ("pgwire", Self::Pgwire),
    ];

    async fn query(self, t: &FiveTransports, sql: &str, redwire_sql: &str) -> NormResult {
        match self {
            Self::Embedded => norm_runtime(t.runtime.execute_query(sql).expect("embedded query")),
            Self::Http => drive_http_sql(t.http_addr, sql),
            Self::Grpc => drive_grpc_sql(t.grpc_port, sql).await,
            Self::Redwire => drive_redwire_sql(t.wire_addr, redwire_sql).await,
            Self::Pgwire => drive_pgwire_sql(t.pg_addr, sql).await,
        }
    }

    async fn cmd(self, t: &FiveTransports, sql: &str) {
        match self {
            Self::Redwire => {
                let mut c = connect_redwire(t.wire_addr).await;
                c.query(sql).await.expect("redwire query");
                let _ = c.close().await;
            }
            _ => {
                let _ = self.query(t, sql, sql).await;
            }
        }
    }

    async fn run_document_crud(self, t: &FiveTransports, col: &str) -> DocumentCrudTrace {
        let sel =
            |name: &str| {
                (
            format!("SELECT name, score, keep, status FROM {col} WHERE name = '{name}'"),
            format!("SELECT name, score, keep, status FROM {col} WHERE name = '{name}' AND $1 = 0"),
        )
            };
        self.cmd(t, &format!("CREATE DOCUMENT {col}")).await;
        self.cmd(t, &format!("INSERT INTO {col} DOCUMENT VALUES ({{\"name\":\"alpha\",\"score\":10,\"keep\":\"sibling\",\"status\":\"draft\"}})")).await;
        let (s, rw) = sel("alpha");
        let after_insert = self.query(t, &s, &rw).await;
        self.cmd(
            t,
            &format!("UPDATE {col} SET score += 5 WHERE name = 'alpha'"),
        )
        .await;
        let after_partial = self.query(t, &s, &rw).await;
        self.cmd(t, &format!("UPDATE {col} SET name = 'beta', score = 99, keep = 'replacement', status = 'done' WHERE name = 'alpha'")).await;
        let (s, rw) = sel("beta");
        let after_replace = self.query(t, &s, &rw).await;
        self.cmd(t, &format!("DELETE FROM {col} WHERE name = 'beta'"))
            .await;
        let after_delete = self
            .query(
                t,
                &format!("SELECT COUNT(*) AS remaining FROM {col} WHERE name = 'beta'"),
                &format!("SELECT COUNT(*) AS remaining FROM {col} WHERE name = 'beta' AND $1 = 0"),
            )
            .await;
        vec![
            ("after_insert", after_insert),
            ("after_partial_update", after_partial),
            ("after_replace", after_replace),
            ("after_delete", after_delete),
        ]
    }
}

fn norm_query_result(qr: &QueryResult) -> NormResult {
    let rows = qr
        .rows
        .iter()
        .map(|row| {
            row.iter()
                .map(|(_, v)| match v {
                    ValueOut::Null => "null".to_string(),
                    ValueOut::Bool(b) => b.to_string(),
                    ValueOut::Integer(n) => n.to_string(),
                    ValueOut::Float(f) => format!("{f}"),
                    ValueOut::String(s) => s.clone(),
                })
                .collect()
        })
        .collect();
    (qr.columns.clone(), rows)
}

fn norm_runtime(qr: reddb::runtime::RuntimeQueryResult) -> NormResult {
    let cols = qr.result.columns.clone();
    let rows = qr
        .result
        .records
        .iter()
        .map(|rec| {
            cols.iter()
                .map(|col| match rec.get(col) {
                    None | Some(StorageValue::Null) => "null".to_string(),
                    Some(StorageValue::Integer(n)) => n.to_string(),
                    Some(StorageValue::UnsignedInteger(n)) => n.to_string(),
                    Some(StorageValue::Text(s)) => s.to_string(),
                    Some(StorageValue::Boolean(b)) => b.to_string(),
                    Some(StorageValue::Float(f)) => format!("{f}"),
                    Some(other) => format!("{other}"),
                })
                .collect()
        })
        .collect();
    (cols, rows)
}

fn drive_http_sql(addr: SocketAddr, sql: &str) -> NormResult {
    let body = json!({ "query": sql }).to_string();
    let req = format!(
        "POST /query HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len(),
    );
    let mut stream = std::net::TcpStream::connect(addr).expect("http connect");
    let timeout = Some(Duration::from_secs(10));
    stream.set_read_timeout(timeout).expect("read timeout");
    stream.set_write_timeout(timeout).expect("write timeout");
    stream.write_all(req.as_bytes()).expect("http write");
    let mut raw = String::new();
    stream.read_to_string(&mut raw).expect("http read");
    let body_str = raw.split_once("\r\n\r\n").map(|(_, b)| b).unwrap_or("");
    let env: serde_json::Value = serde_json::from_str(body_str)
        .unwrap_or_else(|e| panic!("HTTP response not valid JSON: {e}\nraw:\n{raw}"));
    norm_query_result(&QueryResult::from_envelope(env))
}

async fn drive_grpc_sql(port: u16, sql: &str) -> NormResult {
    let ep = Endpoint::from_shared(format!("http://127.0.0.1:{port}"))
        .expect("grpc endpoint")
        .timeout(Duration::from_secs(10))
        .connect_timeout(Duration::from_secs(5));
    let mut client = RedDbClient::new(ep.connect().await.expect("grpc connect"));
    let reply = client
        .query(QueryRequest {
            query: sql.to_string(),
            entity_types: vec![],
            capabilities: vec![],
            params: vec![],
        })
        .await
        .expect("grpc query rpc")
        .into_inner();
    let result_json: serde_json::Value =
        serde_json::from_str(&reply.result_json).expect("grpc result_json");
    let env = json!({ "statement": reply.statement, "affected_rows": reply.record_count, "result": result_json });
    norm_query_result(&QueryResult::from_envelope(env))
}

async fn connect_redwire(addr: SocketAddr) -> RedWireClient {
    RedWireClient::connect(
        ConnectOptions::new(addr.ip().to_string(), addr.port()).with_auth(Auth::Anonymous),
    )
    .await
    .expect("redwire connect")
}

async fn drive_redwire_sql(addr: SocketAddr, sql: &str) -> NormResult {
    let mut c = connect_redwire(addr).await;
    let qr = c
        .query_with(sql, &[ClientValue::Int(0)])
        .await
        .expect("redwire query_with");
    let _ = c.close().await;
    norm_query_result(&qr)
}

async fn drive_pgwire_sql(addr: SocketAddr, sql: &str) -> NormResult {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut s = tokio::net::TcpStream::connect(addr)
        .await
        .expect("pgwire connect");

    let mut payload = Vec::new();
    payload.extend_from_slice(&196_608u32.to_be_bytes());
    payload.extend_from_slice(b"user\0reddb\0\0");
    s.write_all(&((payload.len() + 4) as u32).to_be_bytes())
        .await
        .expect("pg startup len");
    s.write_all(&payload).await.expect("pg startup payload");

    async fn read_msg(s: &mut tokio::net::TcpStream) -> (u8, Vec<u8>) {
        let tag = s.read_u8().await.expect("pg tag");
        let len = (s.read_i32().await.expect("pg len") as usize).saturating_sub(4);
        let mut body = vec![0u8; len];
        s.read_exact(&mut body).await.expect("pg body");
        (tag, body)
    }

    while read_msg(&mut s).await.0 != b'Z' {}

    let sql_nul = format!("{sql}\0");
    s.write_all(&[b'Q']).await.expect("pg Q tag");
    s.write_all(&((sql_nul.len() + 4) as u32).to_be_bytes())
        .await
        .expect("pg Q len");
    s.write_all(sql_nul.as_bytes()).await.expect("pg Q sql");

    let (mut columns, mut rows, mut error) = (Vec::new(), Vec::new(), None);
    loop {
        let (tag, body) = read_msg(&mut s).await;
        match tag {
            b'T' => {
                let count = i16::from_be_bytes([body[0], body[1]]) as usize;
                let mut pos = 2;
                for _ in 0..count {
                    let end = pos
                        + body[pos..]
                            .iter()
                            .position(|&b| b == 0)
                            .expect("pg col nul");
                    columns.push(
                        std::str::from_utf8(&body[pos..end])
                            .expect("utf8")
                            .to_string(),
                    );
                    pos = end + 19;
                }
            }
            b'D' => {
                let count = i16::from_be_bytes([body[0], body[1]]) as usize;
                let mut pos = 2;
                let mut row = Vec::with_capacity(count);
                for _ in 0..count {
                    let cell_len =
                        i32::from_be_bytes(body[pos..pos + 4].try_into().expect("cell len"));
                    pos += 4;
                    if cell_len < 0 {
                        row.push("null".to_string());
                    } else {
                        let n = cell_len as usize;
                        row.push(
                            std::str::from_utf8(&body[pos..pos + n])
                                .expect("utf8")
                                .to_string(),
                        );
                        pos += n;
                    }
                }
                rows.push(row);
            }
            b'E' => error = Some(String::from_utf8_lossy(&body).to_string()),
            b'Z' => break,
            _ => {}
        }
    }
    let _ = s.write_all(&[b'X', 0, 0, 0, 4]).await;
    if let Some(err) = error {
        panic!("pgwire query failed for `{sql}`: {err}");
    }
    (columns, rows)
}

#[tokio::test]
async fn cross_transport_select_results_are_equivalent() {
    let runtime = Arc::new(RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime"));
    for sql in [
        format!("CREATE TABLE {TABLE} (id INTEGER, label TEXT)"),
        format!("INSERT INTO {TABLE} (id, label) VALUES (1, 'alpha')"),
        format!("INSERT INTO {TABLE} (id, label) VALUES (2, 'beta')"),
        format!("INSERT INTO {TABLE} (id, label) VALUES (3, 'gamma')"),
    ] {
        runtime.execute_query(&sql).expect("seed");
    }
    let transports = FiveTransports::start(runtime).await;

    let mut results = Vec::new();
    for (name, kind) in Transport::ALL {
        results.push((
            name,
            kind.query(&transports, SELECT_SQL, SELECT_SQL_REDWIRE)
                .await,
        ));
    }
    let (base_name, (base_cols, base_rows)) = &results[0];
    for (name, (cols, rows)) in &results[1..] {
        assert_eq!(base_cols, cols, "column mismatch: {base_name} vs {name}");
        assert_eq!(base_rows, rows, "row mismatch: {base_name} vs {name}");
    }
    assert_eq!(*base_cols, ["id", "label"]);
    assert_eq!(
        *base_rows,
        [vec!["1", "alpha"], vec!["2", "beta"], vec!["3", "gamma"]]
    );
}

#[tokio::test]
async fn cross_transport_document_crud_results_are_equivalent() {
    let runtime = Arc::new(RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime"));
    let transports = FiveTransports::start(runtime).await;

    let mut traces = Vec::new();
    for (name, kind) in Transport::ALL {
        traces.push((
            name,
            kind.run_document_crud(&transports, &format!("doc_crud_{name}"))
                .await,
        ));
    }
    let expected_cols = vec!["name", "score", "keep", "status"];
    let expected: [(&str, &[&str], &[&str]); 4] = [
        (
            "after_insert",
            &expected_cols,
            &["alpha", "10", "sibling", "draft"],
        ),
        (
            "after_partial_update",
            &expected_cols,
            &["alpha", "15", "sibling", "draft"],
        ),
        (
            "after_replace",
            &expected_cols,
            &["beta", "99", "replacement", "done"],
        ),
        ("after_delete", &["remaining"], &["0"]),
    ];
    let embedded = &traces[0].1;
    for (name, trace) in &traces {
        for (i, (label, cols, row)) in expected.iter().enumerate() {
            assert_eq!(trace[i].0, *label, "{name}");
            assert_eq!(trace[i].1 .0, *cols, "{name} {label}");
            assert_eq!(trace[i].1 .1.len(), 1, "{name} {label}");
            assert_eq!(trace[i].1 .1[0], *row, "{name} {label}");
        }
        assert_eq!(embedded, trace, "document CRUD trace diverged for {name}");
    }
}

#[tokio::test]
async fn cross_transport_bigint_results_are_equivalent() {
    let runtime = Arc::new(RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime"));
    runtime
        .execute_query("CREATE TABLE xport_bigint (id BIGSERIAL PRIMARY KEY, big_num BIGINT NOT NULL, note TEXT NULL)")
        .expect("create bigint table");
    runtime
        .execute_query(
            "INSERT INTO xport_bigint (big_num, note) VALUES \
             (42, 'small'), (9007199254740993, 'beyond_js_safe'), (-123456789012345, NULL)",
        )
        .expect("insert bigint rows");

    let transports = FiveTransports::start(runtime).await;
    let sql = "SELECT id, big_num, note FROM xport_bigint ORDER BY id";
    let rw = "SELECT id, big_num, note FROM xport_bigint WHERE id > $1 ORDER BY id";

    let mut results = Vec::new();
    for (name, kind) in Transport::ALL {
        results.push((name, kind.query(&transports, sql, rw).await));
    }
    let embedded = &results[0].1;
    assert_eq!(
        embedded.1,
        vec![
            vec!["1", "42", "small"],
            vec!["2", "9007199254740993", "beyond_js_safe"],
            vec!["3", "-123456789012345", "null"],
        ]
    );
    for (name, actual) in &results[1..] {
        assert_eq!(
            embedded, actual,
            "BIGINT cross-transport result diverged for {name}"
        );
    }
}
