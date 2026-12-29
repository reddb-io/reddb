//! A `WITH` query needs the same rights and gives the same rows as the query
//! with a subquery in `FROM`, over HTTP, gRPC and PostgreSQL (B-435).
use reddb_server::auth::enforcement_mode::PolicyEnforcementMode;
use reddb_server::auth::{policies::Policy, store::PrincipalRef};
use reddb_server::auth::{AuthConfig, AuthStore, Role, UserId};
use reddb_server::grpc::proto::{red_db_client::RedDbClient, QueryRequest};
use reddb_server::wire::postgres::{start_pg_wire_listener_on, PgWireConfig};
use reddb_server::{GrpcServerOptions, RedDBGrpcServer, RedDBOptions, RedDBRuntime, RedDBServer};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const SETUP: &[&str] = &[
    "CREATE TABLE letters (id INT, owner TEXT, phrase TEXT)",
    "INSERT INTO letters (id, owner, phrase) VALUES (1, 'boss', 'raise'), (2, 'alice', 'hello')",
    "CREATE POLICY own ON letters USING (owner = 'alice')",
    "ALTER TABLE letters ENABLE ROW LEVEL SECURITY",
    "CREATE TABLE card (id INT, pin TEXT MASKED WITH DEFAULT)",
    "INSERT INTO card (id, pin) VALUES (1, '4711')",
    "CREATE TABLE people (id INT, name TEXT, salary TEXT)",
    "INSERT INTO people (id, name, salary) VALUES (1, 'ann', '9000')",
    "CREATE TABLE secrets (id INT)",
    "INSERT INTO secrets (id) VALUES (77)",
    "CREATE TABLE target (id INT)",
];
/// `alice` has rights on single tables, and none on `secrets`.
const RIGHTS: &str = r#"{"id":"alice","version":1,"statements":[
    {"effect":"allow","actions":["select"],
     "resources":["table:letters","table:card","table:people","command:client:query.execute"]},
    {"effect":"allow","actions":["select","insert","update","delete"],"resources":["table:target"]},
    {"effect":"deny","actions":["select"],"resources":["column:people.salary"]}]}"#;

/// The values of each row, sorted, or the error.
type Answer = Result<Vec<String>, String>;

fn rows(result: &serde_json::Value) -> Vec<String> {
    let records = result["records"].as_array().cloned().unwrap_or_default();
    let mut rows: Vec<String> = records
        .iter()
        // HTTP puts the values into an object of their own, gRPC does not.
        .map(|row| row.get("values").unwrap_or(row).to_string())
        .collect();
    rows.sort();
    rows
}

struct Server {
    runtime: RedDBRuntime,
    http: SocketAddr,
    grpc: SocketAddr,
    /// One connection for all queries: logins are limited.
    postgres: Mutex<TcpStream>,
    token: String,
}

impl Server {
    async fn start() -> Self {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        for sql in SETUP {
            runtime.execute_query(sql).expect(sql);
        }
        let users = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        users.create_user("alice", "p", Role::Write).expect("user");
        users
            .put_policy(Policy::from_json_str(RIGHTS).expect("policy"))
            .expect("store the policy");
        users
            .attach_policy(PrincipalRef::User(UserId::platform("alice")), "alice")
            .expect("attach the policy");
        users.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
        runtime.set_auth_store(Arc::clone(&users));
        let token = users.authenticate("alice", "p").expect("login").token;

        let listener = || TcpListener::bind("127.0.0.1:0").expect("listener");
        let (http, grpc, postgres) = (listener(), listener(), listener());
        let http_address = http.local_addr().expect("address");
        let grpc_address = grpc.local_addr().expect("address");
        let postgres_address = postgres.local_addr().expect("address");
        RedDBServer::new(runtime.clone())
            .with_auth(Arc::clone(&users))
            .serve_in_background_on(http);
        let options = GrpcServerOptions {
            bind_addr: grpc_address.to_string(),
            tls: None,
        };
        let served = RedDBGrpcServer::with_options(runtime.clone(), options, users);
        tokio::spawn(async move {
            let _ = served.serve_on(grpc).await;
        });
        postgres.set_nonblocking(true).expect("nonblocking");
        let postgres = tokio::net::TcpListener::from_std(postgres).expect("listener");
        let served = runtime.clone();
        tokio::spawn(async move {
            let config = PgWireConfig::default();
            let _ = start_pg_wire_listener_on(postgres, config, Arc::new(served)).await;
        });
        Self {
            http: http_address,
            grpc: grpc_address,
            postgres: Mutex::new(postgres_login(postgres_address)),
            token,
            runtime,
        }
    }

    fn over_http(&self, sql: &str) -> Answer {
        let body = serde_json::json!({ "query": sql }).to_string();
        let mut stream = connect(self.http);
        write!(
            stream,
            "POST /query HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\
             Authorization: Bearer {}\r\nContent-Type: application/json\r\n\
             Content-Length: {}\r\n\r\n{body}",
            self.token,
            body.len()
        )
        .expect("send");
        let mut answer = String::new();
        stream.read_to_string(&mut answer).expect("answer");
        let (head, body) = answer.split_once("\r\n\r\n").expect("head");
        if !head.starts_with("HTTP/1.1 200") {
            return Err(body.to_string());
        }
        let body: serde_json::Value = serde_json::from_str(body).expect("JSON");
        Ok(rows(&body["result"]))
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
        let reply = client
            .query(request)
            .await
            .map_err(|status| status.message().to_string())?;
        let result: serde_json::Value =
            serde_json::from_str(&reply.into_inner().result_json).expect("JSON");
        Ok(rows(&result))
    }

    fn over_postgres(&self, sql: &str) -> Answer {
        let mut stream = self.postgres.lock().expect("connection");
        send_frame(&mut stream, b'Q', format!("{sql}\0").as_bytes());
        let mut answer = Ok(Vec::new());
        loop {
            match read_frame(&mut stream) {
                (b'D', body) => {
                    if let Ok(rows) = &mut answer {
                        rows.push(String::from_utf8_lossy(&body).to_string());
                    }
                }
                (b'E', body) => answer = Err(String::from_utf8_lossy(&body).to_string()),
                (b'Z', _) => break,
                _ => {}
            }
        }
        answer.map(|mut rows| {
            rows.sort();
            rows
        })
    }

    async fn everywhere(&self, sql: &str) -> [(&'static str, Answer); 3] {
        [
            ("HTTP", self.over_http(sql)),
            ("gRPC", self.over_grpc(sql).await),
            ("PostgreSQL", self.over_postgres(sql)),
        ]
    }

    /// The IDs in `table`, read without a login by the embedder.
    fn ids(&self, table: &str) -> Vec<String> {
        let sql = format!("SELECT id FROM {table}");
        let result = self.runtime.execute_query(&sql).expect("read").result;
        let ids = result.records.iter();
        ids.map(|row| format!("{:?}", row.get("id"))).collect()
    }
}

fn connect(address: SocketAddr) -> TcpStream {
    let stream = TcpStream::connect(address).expect("connect");
    let limit = Some(Duration::from_secs(20));
    stream.set_read_timeout(limit).expect("timeout");
    stream
}

fn postgres_login(address: SocketAddr) -> TcpStream {
    let mut stream = connect(address);
    let mut startup = (3u32 << 16).to_be_bytes().to_vec();
    startup.extend_from_slice(b"user\0alice\0database\0reddb\0\0");
    stream
        .write_all(&(startup.len() as u32 + 4).to_be_bytes())
        .expect("startup");
    stream.write_all(&startup).expect("startup");
    loop {
        match read_frame(&mut stream) {
            (b'R', body) if body == 3u32.to_be_bytes() => send_frame(&mut stream, b'p', b"p\0"),
            (b'E', body) => panic!("login: {}", String::from_utf8_lossy(&body)),
            (b'Z', _) => return stream,
            _ => {}
        }
    }
}

fn send_frame(stream: &mut TcpStream, tag: u8, body: &[u8]) {
    let mut frame = vec![tag];
    frame.extend_from_slice(&(body.len() as u32 + 4).to_be_bytes());
    frame.extend_from_slice(body);
    stream.write_all(&frame).expect("send");
}

fn read_frame(stream: &mut TcpStream) -> (u8, Vec<u8>) {
    let mut head = [0u8; 5];
    stream.read_exact(&mut head).expect("answer");
    let length = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
    let mut body = vec![0; length - 4];
    stream.read_exact(&mut body).expect("answer");
    (head[0], body)
}

fn refused(answer: &Answer) -> bool {
    // Over HTTP a refusal does not name the table.
    let refusal = |error: &String| error.contains("denie") || error.contains("forbidden");
    answer.as_ref().is_err_and(refusal)
}

#[tokio::test(flavor = "multi_thread")]
async fn with_gives_what_a_subquery_in_from_gives() {
    let server = Server::start().await;
    // The query in the `WITH`, the one that reads it, and what has to be in the
    // answer. `None` is a refusal.
    for (name, inner, outer, shown) in [
        // The row policy hides the other letter.
        (
            "q",
            "SELECT id, phrase FROM letters",
            "phrase",
            Some("hello"),
        ),
        ("q", "SELECT * FROM letters", "phrase", Some("hello")),
        ("q", "SELECT id, pin FROM card", "pin", Some("")),
        ("q", "SELECT * FROM card", "pin", Some("")),
        ("q", "SELECT id, name FROM people", "name", Some("ann")),
        ("q", "SELECT id, salary FROM people", "salary", None),
        ("q", "SELECT id, salary FROM people", "id", None),
        (
            "q",
            "SELECT id FROM people WHERE salary = '9000'",
            "id",
            None,
        ),
        ("q", "SELECT id FROM secrets", "id", None),
        // The name of a table that the user may not read.
        (
            "secrets",
            "SELECT id, phrase FROM letters",
            "phrase",
            Some("hello"),
        ),
        ("secrets", "SELECT id FROM secrets", "id", None),
    ] {
        for tail in ["", " WHERE id > 0", " LIMIT 5"] {
            let with = format!("WITH {name} AS ({inner}) SELECT {outer} FROM {name}{tail}");
            let from = format!("SELECT {outer} FROM ({inner}) {name}{tail}");
            compare(&server, &with, &from, shown).await;
        }
    }
}

/// Both queries give one row with `shown`, or both are refused if it is `None`.
async fn compare(server: &Server, with: &str, from: &str, shown: Option<&str>) {
    let with_answers = server.everywhere(with).await;
    let from_answers = server.everywhere(from).await;
    for ((over, seen), (_, expected)) in with_answers.iter().zip(&from_answers) {
        let context = format!("{over}: {with}\n{seen:?}\n{expected:?}");
        match shown {
            Some(shown) => {
                assert_eq!(seen, expected, "{context}");
                let seen = seen.as_ref().expect(&context);
                assert_eq!(seen.len(), 1, "{context}");
                assert!(seen[0].contains(shown), "{context}");
                for hidden in ["raise", "4711", "9000", "77"] {
                    assert!(!seen[0].contains(hidden), "{context}");
                }
            }
            None => assert!(refused(seen) && refused(expected), "{context}"),
        }
    }
}

/// The new names of a column list change no right, policy or mask (B-436).
#[tokio::test(flavor = "multi_thread")]
async fn a_column_list_gives_what_aliases_in_from_give() {
    let server = Server::start().await;
    // The `WITH` up to its query, that query, the same with aliases, and what
    // the outer query reads. The first new name is always that of the ID.
    for (list, inner, aliased, outer, shown) in [
        (
            "q (a, b)",
            "SELECT id, phrase FROM letters",
            "SELECT id AS a, phrase AS b FROM letters",
            "b",
            Some("hello"),
        ),
        (
            "q (a, b)",
            "SELECT id, pin FROM card",
            "SELECT id AS a, pin AS b FROM card",
            "b",
            Some(""),
        ),
        // The masked column gets the name of another one.
        (
            "q (pin, id)",
            "SELECT id, pin FROM card",
            "SELECT id AS pin, pin AS id FROM card",
            "id",
            Some(""),
        ),
        (
            "q (a, b)",
            "SELECT id, name FROM people",
            "SELECT id AS a, name AS b FROM people",
            "b",
            Some("ann"),
        ),
        (
            "q (a, b)",
            "SELECT id, salary FROM people",
            "SELECT id AS a, salary AS b FROM people",
            "b",
            None,
        ),
        // The denied column gets the name of an allowed one.
        (
            "q (id, name)",
            "SELECT id, salary FROM people",
            "SELECT id AS id, salary AS name FROM people",
            "name",
            None,
        ),
        (
            "q (a)",
            "SELECT id FROM secrets",
            "SELECT id AS a FROM secrets",
            "a",
            None,
        ),
        // The name of a table that the user may not read.
        (
            "secrets (a, b)",
            "SELECT id, phrase FROM letters",
            "SELECT id AS a, phrase AS b FROM letters",
            "b",
            Some("hello"),
        ),
    ] {
        let (name, columns) = list.split_once(" (").expect("a column list");
        let id = columns.split([',', ')']).next().expect("the first name");
        for tail in [String::new(), format!(" WHERE {id} > 0"), " LIMIT 5".into()] {
            let with = format!("WITH {list} AS ({inner}) SELECT {outer} FROM {name}{tail}");
            let from = format!("SELECT {outer} FROM ({aliased}) {name}{tail}");
            compare(&server, &with, &from, shown).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn with_before_a_write_needs_the_rights_of_the_write_and_of_the_query() {
    let server = Server::start().await;
    let own = "WITH q AS (SELECT id FROM letters)";
    let foreign = "WITH q AS (SELECT id FROM secrets)";
    let foreign_list = "WITH q (a) AS (SELECT id FROM secrets)";
    for sql in [
        format!("{own} INSERT INTO target (id) SELECT id FROM q"),
        "WITH q (a) AS (SELECT id FROM letters) INSERT INTO target (id) SELECT a FROM q".into(),
    ] {
        for (over, answer) in server.everywhere(&sql).await {
            assert!(answer.is_ok(), "{over}: {sql}: {answer:?}");
        }
    }
    // One row from each request, and never the letter that a policy hides.
    let stored = server.ids("target");
    assert_eq!(stored.len(), 6, "{stored:?}");
    assert!(stored.iter().all(|id| id.contains('2')), "{stored:?}");

    let secrets = server.ids("secrets");
    for sql in [
        format!("{foreign} INSERT INTO target (id) SELECT id FROM q"),
        format!("{foreign_list} INSERT INTO target (id) SELECT a FROM q"),
        format!("{foreign_list} DELETE FROM target WHERE id < (SELECT MAX(a) FROM q)"),
        format!("{foreign} UPDATE target SET id = 5 WHERE id > (SELECT MIN(id) FROM q) - 100"),
        format!("{foreign} DELETE FROM target WHERE id < (SELECT MAX(id) FROM q)"),
        format!("{own} INSERT INTO secrets (id) SELECT id FROM q"),
        format!("{own} UPDATE secrets SET id = 5"),
        format!("{own} DELETE FROM secrets"),
    ] {
        for (over, answer) in server.everywhere(&sql).await {
            assert!(answer.is_err(), "{over}: {sql}: {answer:?}");
        }
        assert_eq!(server.ids("target"), stored, "{sql}");
        assert_eq!(server.ids("secrets"), secrets, "{sql}");
    }
}
