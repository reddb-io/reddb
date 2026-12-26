//! A write with `RETURNING` shows what a `SELECT` of the same user shows, over
//! HTTP, gRPC, PostgreSQL and RedWire.
use reddb_server::auth::enforcement_mode::PolicyEnforcementMode;
use reddb_server::auth::{policies::Policy, store::PrincipalRef};
use reddb_server::auth::{AuthConfig, AuthStore, Role, UserId};
use reddb_server::grpc::proto::{red_db_client::RedDbClient, QueryRequest};
use reddb_server::wire::postgres::{start_pg_wire_listener_on, PgWireConfig};
use reddb_server::wire::redwire::start_redwire_listener_on;
use reddb_server::{GrpcServerOptions, RedDBGrpcServer, RedDBOptions, RedDBRuntime, RedDBServer};
use reddb_wire::query_with_params::encode_query_with_params;
use reddb_wire::redwire::{
    build_auth_response_bearer_payload, build_auth_response_frame, build_client_hello_frame,
    build_query_with_params_frame, read_frame_async, write_frame_async, Frame, MessageKind,
    MAX_KNOWN_MINOR_VERSION, REDWIRE_MAGIC,
};
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const SETUP: &[&str] = &[
    "CREATE DOCUMENT notes",
    "CREATE UNIQUE INDEX notes_n ON notes (n)",
    r#"INSERT INTO notes DOCUMENT VALUES ({"n":1,"word":"a","secret":"s3cr3t"})"#,
    "CREATE TABLE plain (id INT PRIMARY KEY, word TEXT, secret TEXT)",
    "INSERT INTO plain (id, word, secret) VALUES (1, 'a', 's3cr3t')",
    "CREATE GRAPH web",
    "INSERT INTO web NODE (label, node_type, n, word, secret) \
     VALUES ('one', 'x', 1, 'a', 's3cr3t')",
    "CREATE QUEUE jobs",
    "QUEUE PUSH jobs 's3cr3t'",
    "CREATE VECTOR points DIM 2 METRIC l2",
    "INSERT INTO points VECTOR (dense, content) VALUES ([1, 2], 's3cr3t')",
    "CREATE TABLE card (id INT PRIMARY KEY, note TEXT, pin TEXT MASKED WITH DEFAULT)",
    "INSERT INTO card (id, note, pin) VALUES (1, 'a', 's3cr3t')",
    "CREATE TABLE letters (id INT, owner TEXT, phrase TEXT)",
    "INSERT INTO letters (id, owner, phrase) VALUES (1, 'boss', 's3cr3t'), (2, 'clerk', 'mine')",
    "CREATE POLICY own ON letters USING (owner = 'clerk')",
    "ALTER TABLE letters ENABLE ROW LEVEL SECURITY",
];

/// Writes of rows that exist, to each kind of collection that has such a write.
const WRITES: &[&str] = &[
    "UPDATE notes SET word = 'b' WHERE n = 1 RETURNING *",
    "UPDATE notes SET word = 'b' RETURNING *",
    "UPDATE plain SET word = 'b' WHERE id = 1 RETURNING *",
    "UPDATE web NODES SET word = 'b' WHERE n = 1 RETURNING *",
];

/// Writes of a new row that meets one that exists.
const CONFLICTS: &[&str] = &[
    r#"INSERT INTO notes DOCUMENT VALUES ({"n":1,"word":"c"}) ON CONFLICT (n) DO UPDATE SET word = 'c' RETURNING *"#,
    "INSERT INTO plain (id, word) VALUES (1, 'c') ON CONFLICT (id) DO UPDATE SET word = 'c' RETURNING *",
];

/// The whole answer as text, or the error.
type Answer = Result<String, String>;

/// One user, logged in on each way.
struct Caller {
    http: SocketAddr,
    grpc: SocketAddr,
    token: String,
    postgres: TcpStream,
    redwire: TcpStream,
}

/// `clerk` may read and write everything, `blind` may only write.
async fn start() -> (RedDBRuntime, Caller, Caller) {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in SETUP {
        runtime.execute_query(sql).expect(sql);
    }
    let users = Arc::new(AuthStore::new(AuthConfig {
        enabled: true,
        require_auth: true,
        ..AuthConfig::default()
    }));
    let everything = r#""database:*","table:*","collection:*""#;
    for (user, actions) in [
        ("clerk", r#""select","insert","update","delete""#),
        ("blind", r#""insert","update","delete""#),
    ] {
        users.create_user(user, "p", Role::Write).expect("user");
        let policy = format!(
            r#"{{"id":"{user}","version":1,"statements":[
                {{"effect":"allow","actions":["select"],
                  "resources":["command:client:query.execute"]}},
                {{"effect":"allow","actions":[{actions}],"resources":[{everything}]}}]}}"#
        );
        users
            .put_policy(Policy::from_json_str(&policy).expect("policy"))
            .expect("store the policy");
        users
            .attach_policy(PrincipalRef::User(UserId::platform(user)), user)
            .expect("attach the policy");
    }
    users.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
    runtime.set_auth_store(Arc::clone(&users));

    let listener = || std::net::TcpListener::bind("127.0.0.1:0").expect("listener");
    let (http, grpc) = (listener(), listener());
    let http_address = http.local_addr().expect("address");
    let grpc_address = grpc.local_addr().expect("address");
    RedDBServer::new(runtime.clone())
        .with_auth(Arc::clone(&users))
        .serve_in_background_on(http);
    let options = GrpcServerOptions {
        bind_addr: grpc_address.to_string(),
        tls: None,
    };
    let served = RedDBGrpcServer::with_options(runtime.clone(), options, Arc::clone(&users));
    tokio::spawn(async move {
        let _ = served.serve_on(grpc).await;
    });
    let postgres = TcpListener::bind("127.0.0.1:0").await.expect("listener");
    let postgres_address = postgres.local_addr().expect("address");
    let served = Arc::new(runtime.clone());
    tokio::spawn(async move {
        let _ = start_pg_wire_listener_on(postgres, PgWireConfig::default(), served).await;
    });
    let redwire = TcpListener::bind("127.0.0.1:0").await.expect("listener");
    let redwire_address = redwire.local_addr().expect("address");
    let served = Arc::new(runtime.clone());
    tokio::spawn(async move {
        let _ = start_redwire_listener_on(redwire, served).await;
    });

    let mut callers = Vec::new();
    for user in ["clerk", "blind"] {
        let token = users.authenticate(user, "p").expect("login").token;
        callers.push(Caller {
            http: http_address,
            grpc: grpc_address,
            postgres: postgres_login(postgres_address, user).await,
            redwire: redwire_login(redwire_address, &token).await,
            token,
        });
    }
    let blind = callers.pop().expect("blind");
    (runtime, callers.pop().expect("clerk"), blind)
}

async fn postgres_login(address: SocketAddr, user: &str) -> TcpStream {
    let mut stream = TcpStream::connect(address).await.expect("connect");
    let mut startup = (3u32 << 16).to_be_bytes().to_vec();
    startup.extend_from_slice(format!("user\0{user}\0database\0reddb\0\0").as_bytes());
    let length = (startup.len() as u32 + 4).to_be_bytes();
    stream.write_all(&length).await.expect("startup");
    stream.write_all(&startup).await.expect("startup");
    loop {
        match postgres_read(&mut stream).await {
            (b'R', body) if body == 3u32.to_be_bytes() => {
                postgres_send(&mut stream, b'p', b"p\0").await;
            }
            (b'E', body) => panic!("login: {}", String::from_utf8_lossy(&body)),
            (b'Z', _) => return stream,
            _ => {}
        }
    }
}

async fn postgres_send(stream: &mut TcpStream, tag: u8, body: &[u8]) {
    let mut frame = vec![tag];
    frame.extend_from_slice(&(body.len() as u32 + 4).to_be_bytes());
    frame.extend_from_slice(body);
    stream.write_all(&frame).await.expect("send");
}

async fn postgres_read(stream: &mut TcpStream) -> (u8, Vec<u8>) {
    let tag = stream.read_u8().await.expect("answer");
    let length = stream.read_u32().await.expect("answer") as usize;
    let mut body = vec![0; length - 4];
    stream.read_exact(&mut body).await.expect("answer");
    (tag, body)
}

async fn redwire_ask(stream: &mut TcpStream, frame: Frame) -> Frame {
    write_frame_async(stream, &frame).await.expect("send");
    read_frame_async(stream).await.expect("answer")
}

async fn redwire_login(address: SocketAddr, token: &str) -> TcpStream {
    let mut stream = TcpStream::connect(address).await.expect("connect");
    let version = [REDWIRE_MAGIC, MAX_KNOWN_MINOR_VERSION];
    stream.write_all(&version).await.expect("version");
    let hello = build_client_hello_frame(1, ["bearer"], 0, Some("returning")).expect("hello");
    let answer = redwire_ask(&mut stream, hello).await;
    assert_eq!(answer.kind, MessageKind::HelloAck);
    let login = build_auth_response_bearer_payload(token);
    let login = build_auth_response_frame(2, login).expect("login");
    let answer = redwire_ask(&mut stream, login).await;
    assert_eq!(answer.kind, MessageKind::AuthOk);
    stream
}

impl Caller {
    async fn over_http(&self, sql: &str) -> Answer {
        let body = serde_json::json!({ "query": sql }).to_string();
        let mut stream = TcpStream::connect(self.http).await.expect("connect");
        let request = format!(
            "POST /query HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\
             Authorization: Bearer {}\r\nContent-Type: application/json\r\n\
             Content-Length: {}\r\n\r\n{body}",
            self.token,
            body.len()
        );
        stream.write_all(request.as_bytes()).await.expect("send");
        let mut answer = Vec::new();
        stream.read_to_end(&mut answer).await.expect("answer");
        let answer = String::from_utf8_lossy(&answer).to_string();
        if answer.starts_with("HTTP/1.1 200") {
            Ok(answer)
        } else {
            Err(answer)
        }
    }

    async fn over_grpc(&self, sql: &str) -> Answer {
        let mut client = RedDbClient::connect(format!("http://{}", self.grpc))
            .await
            .expect("connect");
        let mut request = tonic::Request::new(QueryRequest {
            query: sql.to_string(),
            entity_types: vec![],
            capabilities: vec![],
            params: vec![],
        });
        request.metadata_mut().insert(
            "authorization",
            format!("Bearer {}", self.token).parse().expect("header"),
        );
        let reply = client.query(request).await;
        reply
            .map(|reply| reply.into_inner().result_json)
            .map_err(|status| status.message().to_string())
    }

    async fn over_postgres(&mut self, sql: &str) -> Answer {
        let stream = &mut self.postgres;
        postgres_send(stream, b'Q', format!("{sql}\0").as_bytes()).await;
        let mut answer = Ok(String::new());
        loop {
            let (tag, body) = postgres_read(stream).await;
            let body = String::from_utf8_lossy(&body);
            match tag {
                b'D' => {
                    if let Ok(rows) = &mut answer {
                        rows.push_str(&body);
                    }
                }
                b'E' => answer = Err(body.to_string()),
                b'Z' => return answer,
                _ => {}
            }
        }
    }

    async fn over_redwire(&mut self, sql: &str) -> Answer {
        // The answer to a plain query frame only has the number of rows.
        let query = encode_query_with_params(sql, &[]).expect("query");
        let frame = build_query_with_params_frame(3, query).expect("query");
        let answer = redwire_ask(&mut self.redwire, frame).await;
        let text = String::from_utf8_lossy(&answer.payload).to_string();
        if answer.kind == MessageKind::Error {
            Err(text)
        } else {
            Ok(text)
        }
    }

    async fn everywhere(&mut self, sql: &str) -> [(&'static str, Answer); 4] {
        [
            ("HTTP", self.over_http(sql).await),
            ("gRPC", self.over_grpc(sql).await),
            ("PostgreSQL", self.over_postgres(sql).await),
            ("RedWire", self.over_redwire(sql).await),
        ]
    }
}

/// The rows that still have the word `a`, read without a login.
fn unchanged(runtime: &RedDBRuntime) -> usize {
    ["notes", "plain", "web"]
        .iter()
        .map(|name| format!("SELECT * FROM {name} WHERE word = 'a'"))
        .map(|sql| {
            let result = runtime.execute_query(&sql).expect(&sql);
            result.result.records.len()
        })
        .sum()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_write_returns_nothing_without_the_right_to_read() {
    let (runtime, _, mut blind) = start().await;
    let deletes = [
        "DELETE FROM notes WHERE n = 1 RETURNING *",
        "DELETE FROM plain WHERE id = 1 RETURNING *",
        "DELETE FROM web WHERE n = 1 RETURNING *",
    ];
    for sql in WRITES.iter().chain(CONFLICTS).chain(&deletes) {
        for (over, answer) in blind.everywhere(sql).await {
            let error = answer.expect_err(&format!("{over}: {sql}"));
            assert!(!error.contains("s3cr3t"), "{over}: {sql}: {error}");
        }
    }
    assert_eq!(unchanged(&runtime), 3, "a refused write changed a row");

    // Whatever a queue or a vector collection answers, it shows no content.
    for sql in [
        "UPDATE jobs SET word = 'b' RETURNING *",
        "DELETE FROM jobs RETURNING *",
        "UPDATE points SET content = 'b' RETURNING *",
        "DELETE FROM points RETURNING *",
    ] {
        for (over, answer) in blind.everywhere(sql).await {
            let shown = answer.unwrap_or_else(|error| error);
            assert!(!shown.contains("s3cr3t"), "{over}: {sql}: {shown}");
        }
    }

    // Without `RETURNING` the write is allowed.
    for sql in [
        "UPDATE notes SET word = 'd' WHERE n = 1",
        "UPDATE plain SET word = 'd' WHERE id = 1",
        "UPDATE web NODES SET word = 'd' WHERE n = 1",
    ] {
        for (over, answer) in blind.everywhere(sql).await {
            assert!(answer.is_ok(), "{over}: {sql}: {answer:?}");
        }
    }
    assert_eq!(unchanged(&runtime), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_user_who_may_read_gets_the_same_answer_as_before() {
    let (_runtime, mut clerk, _) = start().await;
    for sql in WRITES {
        for (over, answer) in clerk.everywhere(sql).await {
            let shown = answer.unwrap_or_else(|error| panic!("{over}: {sql}: {error}"));
            assert!(shown.contains("s3cr3t"), "{over}: {sql}: {shown}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn masks_and_row_policies_hold_for_returned_rows() {
    let (runtime, mut clerk, _) = start().await;
    for (sql, seen) in [
        (
            "UPDATE card SET note = 'seen' WHERE id = 1 RETURNING *",
            "seen",
        ),
        (
            "UPDATE card SET note = 'seen' WHERE id = 1 RETURNING note, pin",
            "seen",
        ),
        (
            "INSERT INTO card (id, note) VALUES (1, 'seen') \
             ON CONFLICT (id) DO UPDATE SET note = 'seen' RETURNING *",
            "",
        ),
        // The policy leaves one of the two letters.
        ("UPDATE letters SET phrase = 'new' RETURNING *", "clerk"),
    ] {
        for (over, answer) in clerk.everywhere(sql).await {
            let shown = answer.unwrap_or_else(|error| panic!("{over}: {sql}: {error}"));
            assert!(shown.contains(seen), "{over}: {sql}: {shown}");
            assert!(!shown.contains("s3cr3t"), "{over}: {sql}: {shown}");
            assert!(!shown.contains("boss"), "{over}: {sql}: {shown}");
        }
    }
    let stored = "SELECT id FROM card WHERE pin = 's3cr3t'";
    let stored = runtime.execute_query(stored).expect(stored);
    assert_eq!(stored.result.records.len(), 1, "the value is kept");
    // The policy holds for this reader too, so it is taken off first.
    let open = "ALTER TABLE letters DISABLE ROW LEVEL SECURITY";
    runtime.execute_query(open).expect(open);
    let kept = "SELECT id FROM letters WHERE phrase = 's3cr3t'";
    let kept = runtime.execute_query(kept).expect(kept);
    assert_eq!(kept.result.records.len(), 1, "the hidden letter is changed");
}
