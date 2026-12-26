//! What happens to a statement when its client closes the connection.
use std::sync::Arc;
use std::time::Duration;

use reddb_wire::redwire::{
    build_auth_response_frame, build_client_hello_frame, build_request_frame, encode_frame,
    read_frame_async, MessageKind,
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, DuplexStream};
use tokio::net::TcpStream;

use super::postgres::{start_pg_wire_listener_on, PgWireConfig};
use super::redwire::session::{handle_session, DIRECT_LOOP};
use crate::runtime::query_budget::held_reads::{release, until, State};
use crate::runtime::query_budget::RequestCancellation;
use crate::runtime::RedDBRuntime;

/// Longer than two looks at the connection.
const A_WHILE: Duration = Duration::from_millis(700);

fn runtime() -> Arc<RedDBRuntime> {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    for sql in [
        "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)",
        "INSERT INTO t (id, v) VALUES (1, 10), (2, 20)",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    Arc::new(runtime)
}

fn held(name: &str) -> String {
    format!("SELECT id AS {name} FROM t")
}

fn number(runtime: &RedDBRuntime, sql: &str) -> i64 {
    let result = runtime.execute_query(sql).expect(sql);
    let record = result.result.records.first().expect("a row");
    let value = record.get("x").expect("column x").to_string();
    value.parse().unwrap_or_else(|_| panic!("{sql}: {value}"))
}

/// No statement holds a slot any more.
async fn the_slots_are_free(runtime: &RedDBRuntime) {
    let admission = runtime.execution_admission();
    for _ in 0..200 {
        if admission.active() == 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("{} slots are still taken", admission.active());
}

/// The transaction of the closed client is gone: its row has the old value,
/// and another client can change it.
async fn the_row_is_free_again(runtime: &RedDBRuntime) {
    let mut last = String::new();
    for _ in 0..200 {
        match runtime.execute_query("UPDATE t SET v = v + 1 WHERE id = 1") {
            Ok(_) => {
                assert_eq!(number(runtime, "SELECT v AS x FROM t WHERE id = 1"), 11);
                return;
            }
            Err(error) => last = error.to_string(),
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("the row stays locked: {last}");
}

// --- PostgreSQL -----------------------------------------------------------

trait Socket: AsyncRead + AsyncWrite + Unpin + Send {}
impl<S: AsyncRead + AsyncWrite + Unpin + Send> Socket for S {}

struct Pg {
    address: std::net::SocketAddr,
    /// With TLS: what the clients trust, and the folder of the key.
    tls: Option<(tokio_rustls::TlsConnector, tempfile::TempDir)>,
}

async fn pg_server(runtime: &Arc<RedDBRuntime>, with_tls: bool) -> Pg {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("listen");
    let address = listener.local_addr().expect("address");
    let mut config = PgWireConfig {
        bind_addr: address.to_string(),
        ..PgWireConfig::default()
    };
    let tls = with_tls.then(|| {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let folder = tempfile::tempdir().expect("folder");
        let (cert, key) = super::tls::generate_self_signed_cert("localhost").expect("certificate");
        let cert_path = folder.path().join("cert.pem");
        let key_path = folder.path().join("key.pem");
        std::fs::write(&cert_path, &cert).expect("certificate file");
        std::fs::write(&key_path, &key).expect("key file");
        config.tls = Some(super::tls::WireTlsConfig {
            cert_path,
            key_path,
        });
        let mut roots = rustls::RootCertStore::empty();
        for cert in rustls_pemfile::certs(&mut std::io::BufReader::new(cert.as_bytes())) {
            roots.add(cert.expect("certificate")).expect("root");
        }
        let client = rustls::ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth();
        (tokio_rustls::TlsConnector::from(Arc::new(client)), folder)
    });
    let runtime = Arc::clone(runtime);
    tokio::spawn(async move {
        let _ = start_pg_wire_listener_on(listener, config, runtime).await;
    });
    Pg { address, tls }
}

impl Pg {
    async fn connect(&self) -> Box<dyn Socket> {
        let mut socket = TcpStream::connect(self.address).await.expect("connect");
        let mut stream: Box<dyn Socket> = match &self.tls {
            None => Box::new(socket),
            Some((connector, _)) => {
                let ask: Vec<u8> = [8_u32, 80_877_103]
                    .iter()
                    .flat_map(|n| n.to_be_bytes())
                    .collect();
                socket.write_all(&ask).await.expect("ask for TLS");
                assert_eq!(socket.read_u8().await.expect("answer"), b'S');
                let name = rustls::pki_types::ServerName::try_from("localhost").expect("name");
                Box::new(connector.connect(name, socket).await.expect("TLS"))
            }
        };
        let mut start = 196_608_u32.to_be_bytes().to_vec();
        start.extend_from_slice(b"user\0reddb\0\0");
        let length = (start.len() + 4) as u32;
        stream
            .write_all(&[&length.to_be_bytes()[..], &start].concat())
            .await
            .expect("start");
        assert_eq!(pg_answer(&mut stream).await, 0);
        stream
    }
}

/// Several simple queries in one piece, as a driver sends them when it doesn't
/// wait for the answers.
fn pg_queries(all: &[&str]) -> Vec<u8> {
    let mut bytes = Vec::new();
    for sql in all {
        bytes.push(b'Q');
        bytes.extend_from_slice(&((sql.len() + 5) as u32).to_be_bytes());
        bytes.extend_from_slice(sql.as_bytes());
        bytes.push(0);
    }
    bytes
}

/// Reads up to the end of one answer and returns its number of rows.
async fn pg_answer(stream: &mut Box<dyn Socket>) -> usize {
    let mut rows = 0;
    loop {
        let kind = stream.read_u8().await.expect("kind");
        let length = stream.read_u32().await.expect("length");
        let mut body = vec![0; length as usize - 4];
        stream.read_exact(&mut body).await.expect("body");
        match kind {
            b'E' => panic!("{}", String::from_utf8_lossy(&body)),
            b'D' => rows += 1,
            b'Z' => return rows,
            _ => {}
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_postgres_read_stops_when_its_client_has_closed_the_connection() {
    let runtime = runtime();
    for (with_tls, first, second) in [
        (false, "held_read_pg_a", "held_read_pg_b"),
        (true, "held_read_pg_tls_a", "held_read_pg_tls_b"),
    ] {
        let server = pg_server(&runtime, with_tls).await;
        let mut client = server.connect().await;
        // The end comes behind a second query that nobody has read yet.
        client
            .write_all(&pg_queries(&[&held(first), &held(second)]))
            .await
            .expect("send");
        client.flush().await.expect("send");
        until(first, State::Running).await;
        tokio::time::sleep(A_WHILE).await;
        until(first, State::Running).await;
        assert_eq!(runtime.execution_admission().active(), 1);
        drop(client);
        until(first, State::Stopped).await;
        the_slots_are_free(&runtime).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn postgres_queries_sent_at_once_are_all_answered() {
    let runtime = runtime();
    for (with_tls, name) in [
        (false, "held_read_pg_both"),
        (true, "held_read_pg_tls_both"),
    ] {
        let server = pg_server(&runtime, with_tls).await;
        let mut client = server.connect().await;
        let one = "SELECT id FROM t WHERE id = 1";
        client
            .write_all(&pg_queries(&[&held(name), one, "SELECT v FROM t", one]))
            .await
            .expect("send");
        client.flush().await.expect("send");
        until(name, State::Running).await;
        // The connection is looked at in the meantime, and more arrives.
        tokio::time::sleep(A_WHILE).await;
        client.write_all(&pg_queries(&[one])).await.expect("send");
        client.flush().await.expect("send");
        tokio::time::sleep(A_WHILE).await;
        release(name);
        for rows in [2, 1, 2, 1, 1] {
            assert_eq!(pg_answer(&mut client).await, rows);
        }
        client.write_all(&pg_queries(&[one])).await.expect("send");
        assert_eq!(pg_answer(&mut client).await, 1);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_transaction_of_a_closed_postgres_client_is_rolled_back() {
    let runtime = runtime();
    let server = pg_server(&runtime, false).await;
    let mut client = server.connect().await;
    let name = "held_read_pg_transaction";
    client
        .write_all(&pg_queries(&[
            "BEGIN",
            "UPDATE t SET v = 99 WHERE id = 1",
            &held(name),
            "COMMIT",
        ]))
        .await
        .expect("send");
    until(name, State::Running).await;
    drop(client);
    until(name, State::Stopped).await;
    the_row_is_free_again(&runtime).await;
}

// --- RedWire --------------------------------------------------------------

async fn redwire(
    runtime: &Arc<RedDBRuntime>,
    direct: bool,
) -> (DuplexStream, tokio::task::JoinHandle<()>) {
    let (server, mut client) = tokio::io::duplex(64 * 1024);
    let runtime = Arc::clone(runtime);
    let session = tokio::spawn(async move {
        let session = handle_session(server, runtime, None, None);
        let _ = DIRECT_LOOP.scope(direct, session).await;
    });
    client.write_all(&[1]).await.expect("version");
    for (frame, answer) in [
        (
            build_client_hello_frame(1, ["anonymous"], 0, None).expect("hello"),
            MessageKind::HelloAck,
        ),
        (
            build_auth_response_frame(2, b"{}".to_vec()).expect("login"),
            MessageKind::AuthOk,
        ),
    ] {
        client.write_all(&encode_frame(&frame)).await.expect("send");
        let reply = read_frame_async(&mut client).await.expect("answer");
        assert_eq!(reply.kind, answer);
    }
    (client, session)
}

fn request(id: u64, kind: MessageKind, payload: &str) -> Vec<u8> {
    encode_frame(&build_request_frame(id, kind, payload.as_bytes().to_vec()).expect("frame"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_redwire_read_stops_when_its_client_has_closed_the_connection() {
    let runtime = runtime();
    for (direct, kind, name) in [
        (true, MessageKind::Query, "held_read_direct_text"),
        (true, MessageKind::QueryBinary, "held_read_direct_binary"),
        (false, MessageKind::Query, "held_read_full_text"),
        (false, MessageKind::QueryBinary, "held_read_full_binary"),
    ] {
        let (mut client, session) = redwire(&runtime, direct).await;
        let mut bytes = request(3, kind, &held(name));
        bytes.extend(request(4, kind, "SELECT id FROM t"));
        client.write_all(&bytes).await.expect("send");
        until(name, State::Running).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        until(name, State::Running).await;
        drop(client);
        until(name, State::Stopped).await;
        session.await.expect("session");
        the_slots_are_free(&runtime).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn redwire_requests_sent_at_once_are_all_answered() {
    let runtime = runtime();
    for (direct, name) in [
        (true, "held_read_direct_both"),
        (false, "held_read_full_both"),
    ] {
        let (mut client, session) = redwire(&runtime, direct).await;
        let mut bytes = request(3, MessageKind::Query, &held(name));
        bytes.extend(request(4, MessageKind::QueryBinary, "SELECT v FROM t"));
        // `Get` moves a direct session to the other loop, with what follows.
        bytes.extend(request(
            5,
            MessageKind::Get,
            r#"{"collection":"t","id":"1"}"#,
        ));
        bytes.extend(request(6, MessageKind::Query, "SELECT v FROM t"));
        let (now, later) = bytes.split_at(bytes.len() - 7);
        client.write_all(now).await.expect("send");
        until(name, State::Running).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        client.write_all(later).await.expect("send");
        tokio::time::sleep(Duration::from_millis(100)).await;
        release(name);
        for id in [3, 4, 5, 6] {
            let reply = read_frame_async(&mut client).await.expect("answer");
            assert_eq!(reply.correlation_id, id);
            let text = String::from_utf8_lossy(&reply.payload).into_owned();
            assert!(id == 5 || reply.kind != MessageKind::Error, "{id}: {text}");
        }
        client
            .write_all(&request(7, MessageKind::Query, "SELECT v FROM t"))
            .await
            .expect("send");
        let reply = read_frame_async(&mut client).await.expect("answer");
        assert_eq!((reply.correlation_id, reply.kind), (7, MessageKind::Result));
        drop(client);
        session.await.expect("session");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_transaction_of_a_closed_redwire_client_is_rolled_back() {
    for (direct, name) in [
        (true, "held_read_direct_transaction"),
        (false, "held_read_full_transaction"),
    ] {
        let runtime = runtime();
        let (mut client, session) = redwire(&runtime, direct).await;
        for (id, sql) in [(3, "BEGIN"), (4, "UPDATE t SET v = 99 WHERE id = 1")] {
            client
                .write_all(&request(id, MessageKind::Query, sql))
                .await
                .expect("send");
            let reply = read_frame_async(&mut client).await.expect("answer");
            assert_eq!(reply.kind, MessageKind::Result, "{sql}");
        }
        client
            .write_all(&request(5, MessageKind::Query, &held(name)))
            .await
            .expect("send");
        until(name, State::Running).await;
        drop(client);
        until(name, State::Stopped).await;
        session.await.expect("session");
        the_row_is_free_again(&runtime).await;
    }
}

/// Sends `sql` over RedWire, closes the connection `wait` later and returns when
/// the server is done with it.
async fn send_and_close(runtime: &Arc<RedDBRuntime>, direct: bool, sql: &str, wait: Duration) {
    let (mut client, session) = redwire(runtime, direct).await;
    client
        .write_all(&request(3, MessageKind::Query, sql))
        .await
        .expect("send");
    tokio::time::sleep(wait).await;
    drop(client);
    session.await.expect("session");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_of_a_closed_client_is_there_as_a_whole_or_not_at_all() {
    const ROWS: usize = 20_000;
    let runtime = runtime();
    for table in ["many", "added", "copied"] {
        let sql = format!("CREATE TABLE {table} (id INTEGER PRIMARY KEY, v INTEGER)");
        runtime.execute_query(&sql).expect("table");
    }
    fill(&runtime, "many (id, v)", ROWS, |id| format!("({id}, 0)"));
    let count = |table: &str| number(&runtime, &format!("SELECT COUNT(*) AS x FROM {table}"));
    let mut outcomes = Vec::new();
    for (round, wait) in [0, 1, 5, 20, 80, 320, 1_000, 4_000].into_iter().enumerate() {
        let (direct, wait) = (round % 2 == 0, Duration::from_millis(wait));
        let update = "UPDATE many SET v = v + 1 WHERE id >= 0";
        send_and_close(&runtime, direct, update, wait).await;
        let lowest = number(&runtime, "SELECT MIN(v) AS x FROM many");
        let highest = number(&runtime, "SELECT MAX(v) AS x FROM many");
        assert_eq!(lowest, highest, "UPDATE, closed after {wait:?}");

        let first = round * 5_000;
        let rows: Vec<_> = (first..first + 5_000)
            .map(|id| format!("({id}, 1)"))
            .collect();
        let insert = format!("INSERT INTO added (id, v) VALUES {}", rows.join(", "));
        send_and_close(&runtime, direct, &insert, wait).await;
        assert_eq!(count("added") % 5_000, 0, "INSERT, closed after {wait:?}");

        let first = round * ROWS;
        let copy = format!("INSERT INTO copied (id, v) SELECT id + {first}, v FROM many");
        send_and_close(&runtime, direct, &copy, wait).await;
        let copied = count("copied");
        assert_eq!(copied % ROWS as i64, 0, "SELECT, closed after {wait:?}");
        outcomes.push((highest, count("added"), copied));

        send_and_close(&runtime, direct, "DELETE FROM copied WHERE id >= 0", wait).await;
        let left = count("copied");
        assert!(left == 0 || left == copied, "{left} of {copied}: {wait:?}");
    }
    println!("after each round: {outcomes:?}");
    assert_eq!(count("many"), ROWS as i64);
}

// --- gRPC and HTTP/2 ------------------------------------------------------

async fn channel(address: std::net::SocketAddr) -> tonic::transport::Channel {
    tonic::transport::Endpoint::from_shared(format!("http://{address}"))
        .expect("endpoint")
        .connect()
        .await
        .expect("connect")
}

/// A server whose every call is one task: a client that is gone aborts it, and
/// the server sees the end of the call.
struct Calls(tonic::transport::Channel);

impl Calls {
    async fn grpc(runtime: &Arc<RedDBRuntime>) -> Self {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("listen");
        let address = listener.local_addr().expect("address");
        let auth = crate::auth::AuthConfig {
            require_auth: false,
            ..crate::auth::AuthConfig::default()
        };
        let server = crate::grpc::RedDBGrpcServer::with_options(
            runtime.as_ref().clone(),
            crate::grpc::GrpcServerOptions {
                bind_addr: address.to_string(),
                tls: None,
            },
            Arc::new(crate::auth::AuthStore::new(auth)),
        );
        tokio::spawn(async move {
            let _ = server.serve_on(listener).await;
        });
        Self(channel(address).await)
    }

    async fn http2(runtime: &Arc<RedDBRuntime>) -> Self {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("listen");
        let address = listener.local_addr().expect("address");
        crate::server::RedDBServer::new(runtime.as_ref().clone()).serve_in_background_on(listener);
        Self(channel(address).await)
    }

    fn query(&self, sql: &str) -> tokio::task::JoinHandle<Result<String, String>> {
        let mut client = crate::grpc::proto::red_db_client::RedDbClient::new(self.0.clone());
        let request = crate::grpc::proto::QueryRequest {
            query: sql.to_string(),
            ..Default::default()
        };
        tokio::spawn(async move {
            match client.query(request).await {
                Ok(reply) => Ok(reply.into_inner().result_json),
                Err(status) => Err(status.to_string()),
            }
        })
    }

    fn post(&self, sql: &str, accept: &str) -> tokio::task::JoinHandle<Result<String, String>> {
        use http_body_util::{BodyExt, Full};
        let body = crate::json!({ "query": sql }).to_string();
        let request = http::Request::post("/query")
            .header("content-type", "application/json")
            .header("accept", accept)
            .body(tonic::body::Body::new(Full::new(bytes::Bytes::from(body))))
            .expect("request");
        let answer = tower::ServiceExt::oneshot(self.0.clone(), request);
        tokio::spawn(async move {
            let answer = answer.await.map_err(|error| error.to_string())?;
            assert_eq!(answer.version(), http::Version::HTTP_2);
            let body = answer.into_body().collect().await;
            let bytes = body.map_err(|error| error.to_string())?.to_bytes();
            Ok(String::from_utf8_lossy(&bytes).into_owned())
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_stops_when_its_grpc_or_http2_call_has_ended() {
    let runtime = runtime();
    let grpc = Calls::grpc(&runtime).await;
    let http = Calls::http2(&runtime).await;
    let send = |name: &str| match name {
        _ if name.contains("grpc") => grpc.query(&held(name)),
        _ if name.contains("lines") => http.post(&held(name), "application/x-ndjson"),
        _ => http.post(&held(name), "application/json"),
    };
    for name in ["held_read_grpc", "held_read_http2", "held_read_http2_lines"] {
        let call = send(name);
        until(name, State::Running).await;
        call.abort();
        until(name, State::Stopped).await;
        the_slots_are_free(&runtime).await;

        // The connection still works, and a client that waits gets its answer.
        let name = format!("{name}_waits");
        let call = send(&name);
        until(&name, State::Running).await;
        tokio::time::sleep(A_WHILE).await;
        until(&name, State::Running).await;
        release(&name);
        let answer = call.await.expect("call").expect("answer");
        assert!(answer.contains(&name), "{answer}");
    }
}

/// From here on, an end in the middle would leave a part of the rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_that_has_started_to_publish_goes_on_to_its_end() {
    let runtime = runtime();
    runtime
        .execute_query("CREATE TABLE many (id INTEGER PRIMARY KEY, note TEXT)")
        .expect("table");
    fill(&runtime, "many (id, note)", 5_000, |id| {
        format!("({id}, '')")
    });
    let server = pg_server(&runtime, false).await;
    let grpc = Calls::grpc(&runtime).await;
    let http = Calls::http2(&runtime).await;
    for name in [
        "held_write_pg",
        "held_write_redwire_direct",
        "held_write_redwire_full",
        "held_write_grpc",
        "held_write_http2",
    ] {
        let sql = format!("UPDATE many SET note = '{name}' WHERE id >= 0");
        if name.ends_with("pg") {
            let mut client = server.connect().await;
            client.write_all(&pg_queries(&[&sql])).await.expect("send");
            until(name, State::Running).await;
            drop(client);
        } else if !name.contains("redwire") {
            let call = match name.ends_with("grpc") {
                true => grpc.query(&sql),
                false => http.post(&sql, "application/json"),
            };
            until(name, State::Running).await;
            call.abort();
        } else {
            let (mut client, _) = redwire(&runtime, name.ends_with("direct")).await;
            let bytes = request(3, MessageKind::Query, &sql);
            client.write_all(&bytes).await.expect("send");
            until(name, State::Running).await;
            drop(client);
        }
        tokio::time::sleep(A_WHILE).await;
        until(name, State::Running).await;
        release(name);
        the_slots_are_free(&runtime).await;
        let sql = format!("SELECT COUNT(*) AS x FROM many WHERE note = '{name}'");
        assert_eq!(number(&runtime, &sql), 5_000, "{name}");
    }
}

// --- Every kind of read ---------------------------------------------------

fn fill(runtime: &RedDBRuntime, into: &str, rows: usize, row: impl Fn(usize) -> String) {
    for start in (0..rows).step_by(1000) {
        let rows: Vec<_> = (start..rows.min(start + 1000)).map(&row).collect();
        let sql = format!("INSERT INTO {into} VALUES {}", rows.join(", "));
        runtime.execute_query(&sql).expect("rows");
    }
}

/// A read stops only where it looks. The more rows it reads, the more often it
/// has to look.
#[test]
fn long_reads_look_at_the_connection_again_and_again() {
    const ROWS: usize = 20_000;
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    for (name, rows) in [("few", 20), ("many", ROWS)] {
        for sql in [
            format!("CREATE TABLE {name}_t (id INTEGER PRIMARY KEY, v INTEGER, name TEXT)"),
            format!("CREATE TABLE {name}_u (id INTEGER PRIMARY KEY, v INTEGER)"),
            format!("CREATE DOCUMENT {name}_d"),
            format!("CREATE TIMESERIES {name}_s"),
        ] {
            runtime.execute_query(&sql).expect(&sql);
        }
        fill(&runtime, &format!("{name}_t (id, v, name)"), rows, |id| {
            format!("({id}, {}, 'name {id}')", id * 7919 % 10_007)
        });
        fill(&runtime, &format!("{name}_u (id, v)"), rows, |id| {
            format!("({id}, {})", id * 31 % 10_007)
        });
        fill(&runtime, &format!("{name}_d DOCUMENT"), rows, |id| {
            format!(r#"({{"n": {id}, "v": {}}})"#, id * 7919 % 10_007)
        });
        fill(
            &runtime,
            &format!("{name}_s (metric, value, tags, timestamp)"),
            rows,
            |id| {
                format!(
                    r#"('m{}', {id}.5, {{"instance_id": "i{}"}}, {})"#,
                    id % 2,
                    id % 4,
                    1_796_601_600_000_000_000_u64 + id as u64 * 1_000_000_000
                )
            },
        );
    }
    let looks = |sql: &str| {
        let request = RequestCancellation::new();
        let _scope = request.install();
        if let Err(error) = runtime.execute_query(sql) {
            return Err(format!("{error}"));
        }
        Ok(request.looks())
    };
    let mut wrong = Vec::new();
    for sql in [
        "SELECT id FROM @_t WHERE v + 1 = -5",
        "SELECT id FROM @_t WHERE name LIKE '%x%'",
        "SELECT id, name FROM @_t",
        "SELECT * FROM @_t",
        "SELECT id FROM @_t ORDER BY v DESC LIMIT 10",
        "SELECT id, name FROM @_t ORDER BY name",
        "SELECT v, COUNT(*) FROM @_t GROUP BY v",
        "SELECT SUM(v) FROM @_t WHERE v + 1 > 5",
        "SELECT COUNT(DISTINCT v) FROM @_t",
        "SELECT DISTINCT v FROM @_t",
        "SELECT a.id FROM @_t a JOIN @_u b ON a.v = b.v WHERE a.id < 0",
        "SELECT a.id FROM @_t a JOIN few_u b ON a.v < b.v WHERE a.id + b.id < 0",
        "SELECT id FROM @_t WHERE v IN (SELECT v FROM @_u WHERE id >= 0) AND id < 0",
        "SELECT id FROM @_t WHERE id < 0 UNION SELECT id FROM @_u",
        "SELECT id, ROW_NUMBER() OVER (ORDER BY v) FROM @_t",
        "SELECT n FROM @_d WHERE v + 1 = -5",
        "SELECT n FROM @_d ORDER BY v DESC LIMIT 10",
        "SELECT v, COUNT(*) FROM @_d GROUP BY v",
        "SELECT timestamp AS ts, value AS people, tags FROM @_s WHERE metric = 'm1' \
         AND tags.instance_id = 'i1' AND timestamp >= 1796601600000000000 \
         ORDER BY timestamp DESC LIMIT 12000",
        "SELECT metric, AVG(value) FROM @_s GROUP BY metric",
        "SELECT COUNT(*) FROM @_s WHERE value + 1 < 0",
    ] {
        let few = looks(&sql.replace('@', "few"));
        let many = looks(&sql.replace('@', "many"));
        println!("{few:?} {many:?} {sql}");
        if !matches!((&few, &many), (Ok(few), Ok(many)) if *many >= few + 4) {
            wrong.push(format!("{few:?} -> {many:?}: {sql}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
