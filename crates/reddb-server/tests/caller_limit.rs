//! `RED_MAX_QPS_PER_CALLER` limits a caller on every way in, and never the end
//! of a transaction or a health probe (B-645).
//!
//! One test only: the limit comes from the environment of the whole process.
use reddb_server::auth::{AuthConfig, AuthStore, Role};
use reddb_server::grpc::proto::{red_db_client::RedDbClient, Empty, QueryRequest};
use reddb_server::wire::postgres::{start_pg_wire_listener_on, PgWireConfig};
use reddb_server::wire::redwire::start_redwire_listener_on;
use reddb_server::{GrpcServerOptions, RedDBGrpcServer, RedDBOptions, RedDBRuntime, RedDBServer};
use reddb_wire::redwire::{
    build_auth_response_bearer_payload, build_auth_response_frame, build_client_hello_frame,
    build_ping_frame, build_query_frame, read_frame_async, write_frame_async, Frame, MessageKind,
    MAX_KNOWN_MINOR_VERSION, REDWIRE_MAGIC,
};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tonic::{transport::Channel, Code, Request, Status};

const READ: &str = "SELECT id FROM letters";
const LIMITED: &str = "rate limited";

async fn listener() -> (TcpListener, SocketAddr) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("listener");
    let address = listener.local_addr().expect("address");
    (listener, address)
}

/// The status line and the body.
async fn over_http(address: SocketAddr, token: &str) -> String {
    let body = serde_json::json!({ "query": READ }).to_string();
    let request = format!(
        "POST /query HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\
         Authorization: Bearer {token}\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\n\r\n{body}",
        body.len()
    );
    let mut stream = TcpStream::connect(address).await.expect("connect");
    stream.write_all(request.as_bytes()).await.expect("send");
    let mut answer = String::new();
    stream.read_to_string(&mut answer).await.expect("answer");
    answer
}

async fn over_grpc(client: &mut RedDbClient<Channel>, token: &str) -> Result<(), Status> {
    let mut request = Request::new(QueryRequest {
        query: READ.to_string(),
        entity_types: vec![],
        capabilities: vec![],
        params: vec![],
    });
    let header = format!("Bearer {token}").parse().expect("header");
    request.metadata_mut().insert("authorization", header);
    client.query(request).await.map(|_| ())
}

struct Postgres(TcpStream);

impl Postgres {
    async fn login(address: SocketAddr, user: &str) -> Self {
        let mut stream = TcpStream::connect(address).await.expect("connect");
        let mut startup = (3u32 << 16).to_be_bytes().to_vec();
        startup.extend_from_slice(format!("user\0{user}\0database\0reddb\0\0").as_bytes());
        let length = (startup.len() as u32 + 4).to_be_bytes();
        stream.write_all(&length).await.expect("startup");
        stream.write_all(&startup).await.expect("startup");
        let mut connection = Self(stream);
        loop {
            match connection.receive().await {
                (b'R', body) if body == 3u32.to_be_bytes() => connection.send(b'p', "p\0").await,
                (b'E', body) => panic!("login: {}", String::from_utf8_lossy(&body)),
                (b'Z', _) => return connection,
                _ => {}
            }
        }
    }

    async fn send(&mut self, tag: u8, body: &str) {
        let mut frame = vec![tag];
        frame.extend_from_slice(&(body.len() as u32 + 4).to_be_bytes());
        frame.extend_from_slice(body.as_bytes());
        self.0.write_all(&frame).await.expect("send");
    }

    async fn receive(&mut self) -> (u8, Vec<u8>) {
        let tag = self.0.read_u8().await.expect("answer");
        let length = self.0.read_u32().await.expect("answer") as usize;
        let mut body = vec![0; length - 4];
        self.0.read_exact(&mut body).await.expect("answer");
        (tag, body)
    }

    /// Until the server is ready again.
    async fn answer(&mut self) -> Result<(), String> {
        let mut answer = Ok(());
        loop {
            match self.receive().await {
                (b'E', body) => answer = Err(String::from_utf8_lossy(&body).to_string()),
                (b'Z', _) => return answer,
                _ => {}
            }
        }
    }

    async fn query(&mut self, sql: &str) -> Result<(), String> {
        self.send(b'Q', &format!("{sql}\0")).await;
        self.answer().await
    }

    /// The same with `Parse`, `Bind`, `Execute` and `Sync`.
    async fn prepared(&mut self, sql: &str) -> Result<(), String> {
        self.send(b'P', &format!("\0{sql}\0\0\0")).await;
        self.send(b'B', "\0\0\0\0\0\0\0\0").await;
        self.send(b'E', "\0\0\0\0\0").await;
        self.send(b'S', "").await;
        self.answer().await
    }
}

struct RedWire(TcpStream);

impl RedWire {
    async fn login(address: SocketAddr, token: &str) -> Self {
        let mut stream = TcpStream::connect(address).await.expect("connect");
        let version = [REDWIRE_MAGIC, MAX_KNOWN_MINOR_VERSION];
        stream.write_all(&version).await.expect("version");
        let mut connection = Self(stream);
        let hello = build_client_hello_frame(1, ["bearer"], 0, Some("limit")).expect("hello");
        assert_eq!(connection.ask(hello).await.kind, MessageKind::HelloAck);
        let login = build_auth_response_bearer_payload(token);
        let login = build_auth_response_frame(2, login).expect("login");
        assert_eq!(connection.ask(login).await.kind, MessageKind::AuthOk);
        connection
    }

    async fn ask(&mut self, frame: Frame) -> Frame {
        write_frame_async(&mut self.0, &frame).await.expect("send");
        read_frame_async(&mut self.0).await.expect("answer")
    }

    async fn query(&mut self, sql: &str) -> Result<(), String> {
        let answer = self.ask(build_query_frame(3, sql).expect("query")).await;
        match answer.kind {
            MessageKind::Error => Err(String::from_utf8_lossy(&answer.payload).to_string()),
            _ => Ok(()),
        }
    }
}

fn limited(answer: Result<(), String>) -> bool {
    answer.is_err_and(|error| error.contains(LIMITED))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_caller_has_one_limit_for_all_connections() {
    // Three requests, and no new one while the test runs.
    std::env::set_var("RED_MAX_QPS_PER_CALLER", "0.0001");
    std::env::set_var("RED_QPS_BURST", "3");
    let work = tokio::time::timeout(Duration::from_secs(120), limits());
    work.await.expect("in time");
}

async fn limits() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in [
        "CREATE TABLE letters (id INT)",
        "INSERT INTO letters (id) VALUES (1)",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    let users = Arc::new(AuthStore::new(AuthConfig {
        enabled: true,
        require_auth: true,
        ..AuthConfig::default()
    }));
    for name in ["alice", "bob"] {
        users.create_user(name, "p", Role::Admin).expect("user");
    }
    runtime.set_auth_store(Arc::clone(&users));
    let alice = users.authenticate("alice", "p").expect("login").token;
    let bob = users.authenticate("bob", "p").expect("login").token;

    let http = std::net::TcpListener::bind("127.0.0.1:0").expect("listener");
    let http_address = http.local_addr().expect("address");
    RedDBServer::new(runtime.clone())
        .with_auth(Arc::clone(&users))
        .serve_in_background_on(http);
    let grpc = std::net::TcpListener::bind("127.0.0.1:0").expect("listener");
    let grpc_address = grpc.local_addr().expect("address");
    let options = GrpcServerOptions {
        bind_addr: grpc_address.to_string(),
        tls: None,
    };
    let served = RedDBGrpcServer::with_options(runtime.clone(), options, users);
    tokio::spawn(async move {
        let _ = served.serve_on(grpc).await;
    });
    let (postgres, postgres_address) = listener().await;
    let served = Arc::new(runtime.clone());
    tokio::spawn(async move {
        let _ = start_pg_wire_listener_on(postgres, PgWireConfig::default(), served).await;
    });
    let (redwire, redwire_address) = listener().await;
    let served = Arc::new(runtime.clone());
    tokio::spawn(async move {
        let _ = start_redwire_listener_on(redwire, served).await;
    });

    // HTTP and gRPC with one token.
    let mut grpc = RedDbClient::connect(format!("http://{grpc_address}"))
        .await
        .expect("connect");
    for _ in 0..2 {
        let answer = over_http(http_address, &alice).await;
        assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
    }
    over_grpc(&mut grpc, &alice)
        .await
        .expect("the third request");
    let refused = over_grpc(&mut grpc, &alice).await.expect_err("the fourth");
    assert_eq!(refused.code(), Code::ResourceExhausted, "{refused:?}");
    assert!(refused.message().contains(LIMITED), "{refused:?}");
    let answer = over_http(http_address, &alice).await;
    assert!(answer.starts_with("HTTP/1.1 429"), "{answer}");
    grpc.health(Request::new(Empty {})).await.expect("a probe");
    over_grpc(&mut grpc, &bob).await.expect("another caller");

    // PostgreSQL and RedWire with one user.
    let mut postgres = Postgres::login(postgres_address, "alice").await;
    let mut redwire = RedWire::login(redwire_address, &alice).await;
    postgres.query("BEGIN").await.expect("the first request");
    postgres.prepared(READ).await.expect("the second request");
    redwire.query(READ).await.expect("the third request");
    for _ in 0..2 {
        assert!(limited(redwire.query(READ).await), "RedWire");
        assert!(limited(postgres.query(READ).await), "PostgreSQL");
        assert!(
            limited(postgres.prepared(READ).await),
            "PostgreSQL, Execute"
        );
    }
    let ping = build_ping_frame(4).expect("ping");
    assert_eq!(redwire.ask(ping).await.kind, MessageKind::Pong);
    // A limited caller can still give its locks back.
    postgres.query("COMMIT").await.expect("the end");
    let mut other = Postgres::login(postgres_address, "bob").await;
    other.query(READ).await.expect("another user");
}
