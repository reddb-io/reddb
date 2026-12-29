//! On a new server the role of a user decides until the first `GRANT` or
//! access policy, over the columns of a table as over the table (B-869). A
//! denied or masked column stays closed all the time.
use reddb_server::auth::enforcement_mode::PolicyEnforcementMode;
use reddb_server::auth::{policies::Policy, store::PrincipalRef};
use reddb_server::auth::{AuthConfig, AuthStore, Role, UserId};
use reddb_server::grpc::proto::{red_db_client::RedDbClient, QueryRequest};
use reddb_server::runtime::mvcc::{clear_current_auth_identity, set_current_auth_identity};
use reddb_server::wire::postgres::{start_pg_wire_listener_on, PgWireConfig};
use reddb_server::wire::redwire::start_redwire_listener_on;
use reddb_server::{GrpcServerOptions, RedDBGrpcServer, RedDBOptions, RedDBRuntime, RedDBServer};
use reddb_wire::query_with_params::{encode_query_with_params, FEATURE_PARAMS};
use reddb_wire::redwire::{
    build_auth_response_bearer_payload, build_auth_response_frame, build_client_hello_frame,
    build_query_with_params_frame, read_frame_async, write_frame_async, Frame, MessageKind,
    MAX_KNOWN_MINOR_VERSION, REDWIRE_MAGIC,
};
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const PEOPLE: [(&str, Role); 3] = [
    ("reader", Role::Read),
    ("writer", Role::Write),
    ("root", Role::Admin),
];
const SETUP: &[&str] = &[
    "CREATE TABLE sales (name TEXT, amount INT)",
    "INSERT INTO sales (name, amount) VALUES ('first', 5021), ('second', 7003), ('third', 6110)",
    "CREATE TABLE cards (name TEXT, pin TEXT MASKED WITH DEFAULT, cap INT MASKED WITH DEFAULT)",
    "INSERT INTO cards (name, pin, cap) VALUES ('first', '4711', 5021), \
     ('second', '1234', 7003), ('third', '9876', 6110)",
    "CREATE TABLE shops (name TEXT)",
    "INSERT INTO shops (name) VALUES ('first')",
];
/// Values that only a user who may read the column can get.
const HIDDEN: &[&str] = &["4711", "1234", "9876", "5021", "7003", "6110", "18134"];
/// They need the table only.
const TABLE: &[&str] = &[
    "SELECT name FROM sales",
    "SELECT COUNT(*) AS n FROM sales",
    "SELECT name FROM sales WHERE name = 'first' ORDER BY name",
];
/// They need the column `amount` too.
const COLUMN: &[&str] = &[
    "SELECT amount FROM sales",
    "SELECT * FROM sales",
    "SELECT name FROM sales WHERE amount > 6000",
    "SELECT name FROM sales ORDER BY amount",
    "SELECT SUM(amount) AS s FROM sales",
    "SELECT MIN(amount) AS a, MAX(amount) AS b FROM sales",
    "SELECT amount, COUNT(*) AS n FROM sales GROUP BY amount",
    "SELECT s.amount FROM sales s JOIN shops p ON s.name = p.name",
    "SELECT name FROM shops WHERE name IN (SELECT name FROM sales WHERE amount > 1)",
];

/// The rows as text, or the error.
type Answer = Result<String, String>;

enum Way {
    Inside(RedDBRuntime, &'static str, Role),
    Http(SocketAddr, String),
    Grpc(RedDbClient<tonic::transport::Channel>, String),
    Postgres(TcpStream),
    RedWire(TcpStream),
}

/// The records of an answer in JSON.
fn records(answer: &[u8]) -> String {
    let answer: serde_json::Value = serde_json::from_slice(answer).expect("JSON");
    let records = answer["result"]["records"].as_array();
    serde_json::to_string(records.expect("records")).expect("JSON")
}

async fn receive(stream: &mut TcpStream) -> (u8, Vec<u8>) {
    let tag = stream.read_u8().await.expect("answer");
    let length = stream.read_u32().await.expect("answer") as usize;
    let mut body = vec![0; length - 4];
    stream.read_exact(&mut body).await.expect("answer");
    (tag, body)
}

async fn send(stream: &mut TcpStream, tag: u8, body: &str) {
    let mut frame = vec![tag];
    frame.extend_from_slice(&(body.len() as u32 + 4).to_be_bytes());
    frame.extend_from_slice(body.as_bytes());
    stream.write_all(&frame).await.expect("send");
}

async fn exchange(stream: &mut TcpStream, frame: Frame) -> Frame {
    write_frame_async(stream, &frame).await.expect("send");
    read_frame_async(stream).await.expect("answer")
}

impl Way {
    async fn postgres(address: SocketAddr, user: &str) -> Self {
        let mut stream = TcpStream::connect(address).await.expect("connect");
        let mut startup = (3u32 << 16).to_be_bytes().to_vec();
        startup.extend_from_slice(format!("user\0{user}\0database\0reddb\0\0").as_bytes());
        let length = (startup.len() as u32 + 4).to_be_bytes();
        stream.write_all(&length).await.expect("startup");
        stream.write_all(&startup).await.expect("startup");
        loop {
            match receive(&mut stream).await {
                (b'R', body) if body == 3u32.to_be_bytes() => send(&mut stream, b'p', "p\0").await,
                (b'E', body) => panic!("login: {}", String::from_utf8_lossy(&body)),
                (b'Z', _) => return Self::Postgres(stream),
                _ => {}
            }
        }
    }

    async fn redwire(address: SocketAddr, token: &str) -> Self {
        let mut stream = TcpStream::connect(address).await.expect("connect");
        let version = [REDWIRE_MAGIC, MAX_KNOWN_MINOR_VERSION];
        stream.write_all(&version).await.expect("version");
        let hello =
            build_client_hello_frame(1, ["bearer"], FEATURE_PARAMS, Some("role")).expect("hello");
        let answer = exchange(&mut stream, hello).await;
        assert_eq!(answer.kind, MessageKind::HelloAck);
        let login = build_auth_response_bearer_payload(token);
        let login = build_auth_response_frame(2, login).expect("login");
        let answer = exchange(&mut stream, login).await;
        assert_eq!(answer.kind, MessageKind::AuthOk);
        Self::RedWire(stream)
    }

    fn name(&self) -> &'static str {
        match self {
            Self::Inside(..) => "inside",
            Self::Http(..) => "HTTP",
            Self::Grpc(..) => "gRPC",
            Self::Postgres(_) => "PostgreSQL",
            Self::RedWire(_) => "RedWire",
        }
    }

    async fn ask(&mut self, sql: &str) -> Answer {
        match self {
            Self::Inside(runtime, user, role) => {
                set_current_auth_identity(user.to_string(), *role);
                let answer = runtime.execute_query(sql);
                clear_current_auth_identity();
                let answer = answer.map_err(|error| error.to_string())?;
                let rows = answer.result.records.iter().map(|row| {
                    let columns = row.column_names();
                    let values = columns.iter().map(|name| format!("{:?}", row.get(name)));
                    values.collect::<Vec<_>>().join(" ")
                });
                Ok(rows.collect::<Vec<_>>().join("\n"))
            }
            Self::Http(address, token) => {
                let body = serde_json::json!({ "query": sql }).to_string();
                let request = format!(
                    "POST /query HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\
                     Authorization: Bearer {token}\r\nContent-Type: application/json\r\n\
                     Content-Length: {}\r\n\r\n{body}",
                    body.len()
                );
                let mut stream = TcpStream::connect(*address).await.expect("connect");
                stream.write_all(request.as_bytes()).await.expect("send");
                let mut answer = String::new();
                stream.read_to_string(&mut answer).await.expect("answer");
                let (head, body) = answer.split_once("\r\n\r\n").expect("head");
                if head.starts_with("HTTP/1.1 200") {
                    Ok(records(body.as_bytes()))
                } else {
                    Err(body.to_string())
                }
            }
            Self::Grpc(client, token) => {
                let mut request = tonic::Request::new(QueryRequest {
                    query: sql.to_string(),
                    entity_types: vec![],
                    capabilities: vec![],
                    params: vec![],
                });
                let token = format!("Bearer {token}").parse().expect("header");
                request.metadata_mut().insert("authorization", token);
                let answer = client.query(request).await;
                let answer = answer.map_err(|status| status.message().to_string())?;
                let answer: serde_json::Value =
                    serde_json::from_str(&answer.into_inner().result_json).expect("JSON");
                let records = answer["records"].as_array().expect("records");
                Ok(serde_json::to_string(records).expect("JSON"))
            }
            Self::Postgres(stream) => {
                send(stream, b'Q', &format!("{sql}\0")).await;
                let mut answer = Ok(String::new());
                loop {
                    match receive(stream).await {
                        (b'D', body) => {
                            if let Ok(rows) = &mut answer {
                                rows.push_str(&String::from_utf8_lossy(&body));
                            }
                        }
                        (b'E', body) => answer = Err(String::from_utf8_lossy(&body).to_string()),
                        (b'Z', _) => return answer,
                        _ => {}
                    }
                }
            }
            Self::RedWire(stream) => {
                // The answer to a `Query` frame has no rows.
                let query = encode_query_with_params(sql, &[]).expect("query");
                let query = build_query_with_params_frame(3, query).expect("query");
                let answer = exchange(stream, query).await;
                match answer.kind {
                    MessageKind::Error => Err(String::from_utf8_lossy(&answer.payload).to_string()),
                    _ => Ok(records(&answer.payload)),
                }
            }
        }
    }
}

/// The open connections of each user.
type Ways = Vec<(&'static str, Role, Way)>;

struct Server {
    runtime: RedDBRuntime,
    users: Arc<AuthStore>,
}

impl Server {
    fn new() -> Self {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        for sql in SETUP {
            runtime.execute_query(sql).expect(sql);
        }
        let users = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        users.bootstrap("root", "p").expect("bootstrap");
        for (user, role) in [
            ("reader", Role::Read),
            ("writer", Role::Write),
            ("other", Role::Read),
        ] {
            users.create_user(user, "p", role).expect(user);
        }
        runtime.set_auth_store(Arc::clone(&users));
        Self { runtime, users }
    }

    async fn as_root(&self, sql: &str) {
        let mut root = Way::Inside(self.runtime.clone(), "root", Role::Admin);
        root.ask(sql).await.expect(sql);
    }

    /// Give all three users one policy.
    fn policy(&self, statements: &str) {
        let policy = format!(r#"{{"id":"all","version":1,"statements":[{statements}]}}"#);
        self.users
            .put_policy(Policy::from_json_str(&policy).expect("policy"))
            .expect("store the policy");
        for (user, _) in PEOPLE {
            self.users
                .attach_policy(PrincipalRef::User(UserId::platform(user)), "all")
                .expect("attach the policy");
        }
    }

    /// Every way in for every user.
    async fn ways(&self) -> Ways {
        let http = std::net::TcpListener::bind("127.0.0.1:0").expect("listener");
        let http_address = http.local_addr().expect("address");
        RedDBServer::new(self.runtime.clone())
            .with_auth(Arc::clone(&self.users))
            .serve_in_background_on(http);
        let grpc = std::net::TcpListener::bind("127.0.0.1:0").expect("listener");
        let grpc_address = grpc.local_addr().expect("address");
        let options = GrpcServerOptions {
            bind_addr: grpc_address.to_string(),
            tls: None,
        };
        let users = Arc::clone(&self.users);
        let served = RedDBGrpcServer::with_options(self.runtime.clone(), options, users);
        tokio::spawn(async move {
            let _ = served.serve_on(grpc).await;
        });
        let postgres = TcpListener::bind("127.0.0.1:0").await.expect("listener");
        let postgres_address = postgres.local_addr().expect("address");
        let served = Arc::new(self.runtime.clone());
        tokio::spawn(async move {
            let _ = start_pg_wire_listener_on(postgres, PgWireConfig::default(), served).await;
        });
        let redwire = TcpListener::bind("127.0.0.1:0").await.expect("listener");
        let redwire_address = redwire.local_addr().expect("address");
        let served = Arc::new(self.runtime.clone());
        tokio::spawn(async move {
            let _ = start_redwire_listener_on(redwire, served).await;
        });

        let mut ways = Vec::new();
        for (user, role) in PEOPLE {
            let token = self.users.authenticate(user, "p").expect("login").token;
            ways.push((user, role, Way::Inside(self.runtime.clone(), user, role)));
            let way = Way::postgres(postgres_address, user).await;
            ways.push((user, role, way));
            let way = Way::redwire(redwire_address, &token).await;
            ways.push((user, role, way));
            let client = RedDbClient::connect(format!("http://{grpc_address}")).await;
            let way = Way::Grpc(client.expect("connect"), token.clone());
            ways.push((user, role, way));
            ways.push((user, role, Way::Http(http_address, token)));
        }
        ways
    }
}

fn assert_nothing_hidden(answer: &str, label: &str) {
    for value in HIDDEN {
        assert!(!answer.contains(value), "{label}: {answer}");
    }
}

/// Who may read the table `sales`, and who its column `amount`.
async fn check(
    ways: &mut Ways,
    phase: &str,
    table_open: fn(Role) -> bool,
    column_open: fn(Role) -> bool,
) {
    for (user, role, way) in ways {
        let role = *role;
        let label = format!("{phase}, {user}, {}", way.name());
        for (statements, open) in [(TABLE, table_open(role)), (COLUMN, column_open(role))] {
            for sql in statements {
                match way.ask(sql).await {
                    Ok(rows) => assert!(open, "{label}: {sql}: {rows}"),
                    Err(error) => {
                        assert!(!open, "{label}: {sql}: {error}");
                        assert_nothing_hidden(&error, &format!("{label}: {sql}"));
                    }
                }
            }
        }
        if column_open(role) {
            let sum = way.ask(COLUMN[4]).await.expect("sum");
            assert!(sum.contains("18134"), "{label}: {sum}");
        }
        check_masks(way, role, &label).await;
    }
}

/// The names of the cards in the order of an answer. The columns of a row come
/// in any order.
fn names(answer: &str) -> Vec<&'static str> {
    let mut names = ["first", "second", "third"].map(|name| (answer.find(name).expect(name), name));
    names.sort_unstable();
    names.map(|(_, name)| name).to_vec()
}

/// Only the administrator sees what a mask hides, in no clause anybody else.
async fn check_masks(way: &mut Way, role: Role, label: &str) {
    let values = way.ask("SELECT pin, cap FROM cards").await;
    if role == Role::Admin {
        let values = values.expect("cards");
        assert!(values.contains("4711"), "{label}: {values}");
        return;
    }
    for sql in [
        "SELECT pin, cap FROM cards",
        "SELECT * FROM cards",
        "SELECT MIN(pin) AS a, MAX(pin) AS b, MIN(cap) AS c, MAX(cap) AS d FROM cards",
        "SELECT SUM(cap) AS s FROM cards",
        "SELECT pin, COUNT(*) AS n FROM cards GROUP BY pin",
    ] {
        let answer = way.ask(sql).await.unwrap_or_else(|error| error);
        assert_nothing_hidden(&answer, &format!("{label}: {sql}"));
    }
    for filter in ["pin = '4711'", "pin LIKE '47%'", "cap = 5021"] {
        let sql = format!("SELECT name FROM cards WHERE {filter}");
        if let Ok(rows) = way.ask(&sql).await {
            assert!(!rows.contains("first"), "{label}: {sql}: {rows}");
        }
    }
    // The hidden values of the two columns have different orders.
    let by_pin = way.ask("SELECT name FROM cards ORDER BY pin").await;
    let by_cap = way.ask("SELECT name FROM cards ORDER BY cap").await;
    match (by_pin, by_cap) {
        (Ok(by_pin), Ok(by_cap)) => {
            assert_eq!(names(&by_pin), names(&by_cap), "{label}: ORDER BY");
        }
        (by_pin, by_cap) => assert!(by_pin.is_err() && by_cap.is_err(), "{label}: ORDER BY"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_role_decides_over_columns_until_the_first_policy() {
    let server = Server::new();
    let mut ways = server.ways().await;
    check(&mut ways, "nothing granted", |_| true, |_| true).await;
    let insert = "INSERT INTO sales (name, amount) VALUES ('fourth', 1)";
    let mut reader = Way::Inside(server.runtime.clone(), "reader", Role::Read);
    reader.ask(insert).await.expect_err("a reader writes");

    server.as_root("GRANT UNMASK ON TABLE cards TO other").await;
    check(&mut ways, "UNMASK for another user", |_| true, |_| true).await;

    // From the first right on, a new server asks everybody for a policy.
    server.as_root("GRANT SELECT ON TABLE shops TO other").await;
    let admin = |role| role == Role::Admin;
    check(&mut ways, "SELECT for another user", admin, admin).await;
    server
        .as_root("GRANT SELECT ON TABLE sales TO reader")
        .await;
    server
        .as_root("REVOKE SELECT ON TABLE sales FROM reader")
        .await;
    check(&mut ways, "SELECT revoked", admin, admin).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_denied_column_stays_closed_for_every_role() {
    let deny = r#"{"effect":"deny","actions":["select"],"resources":["column:sales.amount"]}"#;
    let allow = r#"{"effect":"allow","actions":["select"],
        "resources":["table:*","command:client:query.execute"]}"#;
    let server = Server::new();
    server.policy(&format!("{allow},{deny}"));
    let mut ways = server.ways().await;
    check(&mut ways, "allowed by a policy", |_| true, |_| false).await;

    // Also on a server from before the access policies.
    let server = Server::new();
    server
        .users
        .set_enforcement_mode(PolicyEnforcementMode::LegacyRbac);
    server.policy(deny);
    for (user, role, mut way) in server.ways().await {
        let label = format!("older server, {user}, {}", way.name());
        for sql in COLUMN {
            let error = way.ask(sql).await.expect_err(&format!("{label}: {sql}"));
            assert_nothing_hidden(&error, &format!("{label}: {sql}"));
        }
        check_masks(&mut way, role, &label).await;
    }
}
