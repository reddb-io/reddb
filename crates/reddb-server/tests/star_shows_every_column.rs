//! `SELECT *` lists every column that some row of the answer has, also when it
//! is one row of many (B-475).

use reddb_server::auth::{store::AuthStore, AuthConfig};
use reddb_server::grpc::proto::{red_db_client::RedDbClient, QueryRequest};
use reddb_server::grpc::{GrpcServerOptions, RedDBGrpcServer};
use reddb_server::{RedDBOptions, RedDBRuntime, RedDBServer};
use reddb_types::Value;
use reddb_wire::query_with_params::encode_query_with_params;
use reddb_wire::redwire::{
    build_auth_response_anonymous_payload, build_auth_response_frame, build_client_hello_frame,
    build_query_with_params_frame, read_frame_async, write_frame_async, Frame, MessageKind,
    MAX_KNOWN_MINOR_VERSION, REDWIRE_MAGIC,
};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use tokio::io::AsyncWriteExt;

const ROWS: i64 = 100;
const WITH_RARE: i64 = 42;

fn run(runtime: &RedDBRuntime, sql: &str) {
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

/// A table `t` and documents `d` with the same rows. One row has a value for
/// `rare`. The table `o` has the ids only.
fn start() -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    run(&runtime, "CREATE TABLE t (id INT, a TEXT)");
    run(&runtime, "CREATE DOCUMENT d");
    run(&runtime, "CREATE TABLE o (id INT)");
    for id in 0..ROWS {
        let (row, document) = if id == WITH_RARE {
            (
                format!("INSERT INTO t (id, a, rare) VALUES ({id}, 'x', 7)"),
                format!(r#"INSERT INTO d DOCUMENT VALUES ({{"id": {id}, "a": "x", "rare": 7}})"#),
            )
        } else {
            (
                format!("INSERT INTO t (id, a) VALUES ({id}, 'x')"),
                format!(r#"INSERT INTO d DOCUMENT VALUES ({{"id": {id}, "a": "x"}})"#),
            )
        };
        run(&runtime, &row);
        run(&runtime, &document);
        run(&runtime, &format!("INSERT INTO o (id) VALUES ({id})"));
    }
    run(&runtime, "CREATE VIEW vt AS SELECT * FROM t");
    run(&runtime, "CREATE VIEW vd AS SELECT * FROM d");
    runtime
}

#[test]
fn a_column_of_one_row_is_in_the_answer() {
    let runtime = start();
    let mut wrong = Vec::new();
    for name in ["t", "d"] {
        for (sql, times) in [
            ("SELECT * FROM {t}", 1),
            ("SELECT * FROM {t} WHERE id > 5", 1),
            ("SELECT * FROM {t} WHERE a = 'x'", 1),
            ("SELECT * FROM {t} ORDER BY id", 1),
            ("SELECT * FROM {t} ORDER BY id DESC", 1),
            ("SELECT * FROM {t} ORDER BY id LIMIT 60", 1),
            ("SELECT * FROM {t} LIMIT 60", 1),
            ("SELECT * FROM (SELECT * FROM {t}) q", 1),
            ("WITH q AS (SELECT * FROM {t}) SELECT * FROM q", 1),
            ("SELECT * FROM {t} UNION ALL SELECT * FROM {t}", 2),
            ("SELECT DISTINCT * FROM {t}", 1),
            ("SELECT * FROM v{t}", 1),
            ("SELECT * FROM {t} WHERE id IN (SELECT id FROM o)", 1),
        ] {
            let sql = sql.replace("{t}", name);
            let answer = runtime
                .execute_query(&sql)
                .unwrap_or_else(|error| panic!("{sql}: {error}"))
                .result;
            // Without an ORDER BY, LIMIT may keep any rows.
            let has_rare = |record: &&reddb_server::storage::query::UnifiedRecord| {
                matches!(record.get("id"), Some(Value::Integer(WITH_RARE)))
            };
            let times = match sql.contains("LIMIT") && !sql.contains("ORDER BY") {
                true => answer.records.iter().filter(has_rare).count(),
                false => times,
            };
            let listed = answer.columns.iter().filter(|c| *c == "rare").count();
            let values = answer
                .records
                .iter()
                .filter(|record| matches!(record.get("rare"), Some(Value::Integer(7))))
                .count();
            if (listed, values) != (times.min(1), times) {
                wrong.push(format!(
                    "{sql}: listed {listed} times, {values} values, {:?}",
                    answer.columns
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Tables `t0`, `t1` and so on with 22 rows. Two of them have a value for `home`
/// and one has a `note`. Rows that were changed come in no fixed order, so one
/// table is not enough.
fn tables_with_a_rare_column(count: usize) -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for table in (0..count).map(|number| format!("t{number}")) {
        run(
            &runtime,
            &format!("CREATE TABLE {table} (id INT PRIMARY KEY, home JSON, note TEXT, plain TEXT)"),
        );
        run(
            &runtime,
            &format!(
                r#"INSERT INTO {table} (id, home, note, plain) VALUES (1, {{"zip":1}}, 'n', 'p')"#
            ),
        );
        for change in [
            "plain = 'q'",
            "note = 'm'",
            r#"home = {"zip":2}"#,
            "plain = 'r'",
        ] {
            run(
                &runtime,
                &format!("UPDATE {table} SET {change} WHERE id = 1"),
            );
        }
        for id in 2..22 {
            run(
                &runtime,
                &format!("INSERT INTO {table} (id, plain) VALUES ({id}, 'p')"),
            );
        }
        run(
            &runtime,
            &format!(r#"INSERT INTO {table} (id, home) VALUES (30, {{"city":"Lima"}})"#),
        );
    }
    runtime
}

#[test]
fn a_declared_column_that_few_rows_fill_is_in_the_answer() {
    let runtime = tables_with_a_rare_column(40);
    let mut wrong = Vec::new();
    for table in (0..40).map(|number| format!("t{number}")) {
        for condition in ["", " WHERE 1 = 1"] {
            let sql = format!("SELECT * FROM {table}{condition}");
            let answer = runtime.execute_query(&sql).expect(&sql).result;
            assert_eq!(answer.records.len(), 22, "{sql}");
            let listed = |name: &str| answer.columns.iter().filter(|c| *c == name).count();
            let home = answer
                .records
                .iter()
                .filter(|record| matches!(record.get("home"), Some(Value::Json(_))))
                .count();
            if (listed("home"), listed("note"), home) != (1, 1, 2) {
                wrong.push(format!("{sql}: {home} values, {:?}", answer.columns));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn a_column_without_a_value_in_the_answer_is_not_listed() {
    let runtime = start();
    for sql in [
        "SELECT * FROM t WHERE id < 10",
        "SELECT * FROM d WHERE id < 10",
    ] {
        let answer = runtime.execute_query(sql).expect(sql).result;
        assert_eq!(answer.records.len(), 10, "{sql}");
        assert!(
            !answer.columns.iter().any(|column| column == "rare"),
            "{sql}: {:?}",
            answer.columns
        );
    }
}

#[test]
fn names_that_begin_with_an_underscore_stay_out() {
    let runtime = start();
    for sql in ["SELECT * FROM t", "SELECT * FROM d"] {
        let answer = runtime.execute_query(sql).expect(sql).result;
        assert!(
            !answer.columns.iter().any(|column| column.starts_with('_')),
            "{sql}: {:?}",
            answer.columns
        );
    }
}

/// `columns` and the rows of the `result` in a JSON answer.
fn assert_rare_columns(way: &str, sql: &str, answer: &str) {
    let answer: serde_json::Value =
        serde_json::from_str(answer).unwrap_or_else(|error| panic!("{way}: {error}: {answer}"));
    let result = answer.get("result").unwrap_or(&answer);
    for name in ["home", "note", "plain", "id"] {
        let columns = result["columns"].as_array().expect("columns").iter();
        let times = columns.filter(|column| *column == name).count();
        assert_eq!(times, 1, "{way}: {sql}: {name} in {}", result["columns"]);
    }
    let records = result["records"].as_array().expect("records");
    assert_eq!(records.len(), 22, "{way}: {sql}");
    let homes = records.iter().filter(|record| {
        let values = record.get("values").unwrap_or(record);
        values["home"].is_object()
    });
    assert_eq!(homes.count(), 2, "{way}: {sql}");
}

fn ask_over_http(address: SocketAddr, sql: &str) -> String {
    let body = serde_json::json!({ "query": sql }).to_string();
    let mut stream = TcpStream::connect(address).expect("connect");
    write!(
        stream,
        "POST /query HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .expect("request");
    let mut answer = String::new();
    stream.read_to_string(&mut answer).expect("answer");
    let (head, body) = answer.split_once("\r\n\r\n").expect("a body");
    assert!(head.starts_with("HTTP/1.1 200"), "{answer}");
    body.to_owned()
}

async fn exchange(
    stream: &mut tokio::net::TcpStream,
    frame: Frame,
    expected: MessageKind,
) -> Frame {
    write_frame_async(stream, &frame).await.expect("send");
    let answer = read_frame_async(stream).await.expect("answer");
    let text = String::from_utf8_lossy(&answer.payload);
    assert_eq!(answer.kind, expected, "{text}");
    answer
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_interface_lists_the_column() {
    let runtime = tables_with_a_rare_column(10);
    let sqls: Vec<String> = (0..10)
        .flat_map(|number| {
            ["", " WHERE 1 = 1"].map(|condition| format!("SELECT * FROM t{number}{condition}"))
        })
        .collect();

    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let address = listener.local_addr().expect("address");
    let _http = RedDBServer::new(runtime.clone()).serve_in_background_on(listener);
    let asked = sqls.clone();
    tokio::task::spawn_blocking(move || {
        for sql in asked {
            assert_rare_columns("HTTP", &sql, &ask_over_http(address, &sql));
        }
    })
    .await
    .expect("HTTP");

    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let address = listener.local_addr().expect("address");
    let server = RedDBGrpcServer::with_options(
        runtime.clone(),
        GrpcServerOptions::default(),
        Arc::new(AuthStore::new(AuthConfig::default())),
    );
    tokio::spawn(async move { server.serve_on(listener).await.expect("gRPC server") });
    let mut client = RedDbClient::connect(format!("http://{address}"))
        .await
        .expect("gRPC client");
    for sql in &sqls {
        let request = QueryRequest {
            query: sql.clone(),
            ..Default::default()
        };
        let answer = client.query(request).await.expect(sql).into_inner();
        for name in ["home", "note"] {
            let times = answer.columns.iter().filter(|column| *column == name);
            assert_eq!(times.count(), 1, "gRPC: {sql}: {:?}", answer.columns);
        }
        assert_rare_columns("gRPC", sql, &answer.result_json);
    }

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let address = listener.local_addr().expect("address");
    let served = Arc::new(runtime.clone());
    tokio::spawn(async move {
        let _ = reddb_server::wire::redwire::start_redwire_listener_on(listener, served).await;
    });
    let mut stream = tokio::net::TcpStream::connect(address)
        .await
        .expect("connect");
    let version = [REDWIRE_MAGIC, MAX_KNOWN_MINOR_VERSION];
    stream.write_all(&version).await.expect("version");
    let hello = build_client_hello_frame(1, ["anonymous"], 0, Some("test")).expect("hello");
    exchange(&mut stream, hello, MessageKind::HelloAck).await;
    let login = build_auth_response_frame(2, build_auth_response_anonymous_payload());
    exchange(&mut stream, login.expect("login"), MessageKind::AuthOk).await;
    for (number, sql) in sqls.iter().enumerate() {
        let question = encode_query_with_params(sql, &[]).expect("question");
        let question = build_query_with_params_frame(3 + number as u64, question);
        let answer = exchange(&mut stream, question.expect("frame"), MessageKind::Result).await;
        let answer = String::from_utf8(answer.payload.to_vec()).expect("JSON");
        assert_rare_columns("RedWire", sql, &answer);
    }
}

/// The rows of a join with the names `p`, `q`, `r` and `s`, sorted.
fn joined(runtime: &RedDBRuntime, sql: &str) -> Vec<[Option<i64>; 4]> {
    let answer = runtime.execute_query(sql).expect(sql).result;
    let mut rows: Vec<_> = answer
        .records
        .iter()
        .map(|row| {
            ["p", "q", "r", "s"].map(|name| match row.get(name) {
                None | Some(Value::Null) => None,
                Some(Value::Integer(value)) => Some(*value),
                Some(other) => panic!("{sql}: {name} is {other:?}"),
            })
        })
        .collect();
    rows.sort();
    rows
}

/// Joins of three and four tables, where one row matches and where many do.
#[test]
fn a_join_of_more_tables_has_the_values_of_each() {
    for matching in [1, 2, 20] {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        for sql in [
            "CREATE TABLE a (id INT, an INT)",
            "CREATE TABLE b (id INT, a_id INT, bn INT)",
            "CREATE TABLE c (id INT, b_id INT, cn INT)",
            "CREATE TABLE e (id INT, c_id INT, en INT)",
            "CREATE TABLE lonely (id INT, b_id INT, nn INT)",
            "INSERT INTO lonely (id, b_id, nn) VALUES (1, 999, 501)",
        ] {
            run(&runtime, sql);
        }
        for id in 1..=20 {
            run(
                &runtime,
                &format!("INSERT INTO a (id, an) VALUES ({id}, {})", 100 + id),
            );
        }
        for id in 1..=matching {
            for (table, parent, value, base) in [
                ("b", "a_id", "bn", 200),
                ("c", "b_id", "cn", 300),
                ("e", "c_id", "en", 400),
            ] {
                run(
                    &runtime,
                    &format!(
                        "INSERT INTO {table} (id, {parent}, {value}) VALUES ({id}, {id}, {})",
                        base + id
                    ),
                );
            }
        }
        // The values of `a`, `b`, `c` and `e`, where the row has them.
        let expect = |tables: [bool; 4], all: bool| -> Vec<[Option<i64>; 4]> {
            (1..=if all { 20 } else { matching })
                .map(|id| {
                    [0, 1, 2, 3].map(|place| {
                        (tables[place] && (place == 0 || id <= matching))
                            .then_some(100 * (place as i64 + 1) + id)
                    })
                })
                .collect()
        };
        let three = "FROM a JOIN b ON b.a_id = a.id JOIN c ON c.b_id = b.id";
        for (sql, expected) in [
            (
                format!("SELECT a.an AS p, b.bn AS q, c.cn AS r {three}"),
                expect([true, true, true, false], false),
            ),
            (
                format!(
                    "SELECT a.an AS p, b.bn AS q, c.cn AS r {three} WHERE b.bn > 0 ORDER BY b.bn"
                ),
                expect([true, true, true, false], false),
            ),
            (
                format!(
                    "SELECT a.an AS p, b.bn AS q, c.cn AS r, e.en AS s {three} \
                     JOIN e ON e.c_id = c.id"
                ),
                expect([true; 4], false),
            ),
            (
                "SELECT x.an AS p, y.bn AS q, z.cn AS r, w.en AS s FROM a x \
                 JOIN b y ON y.a_id = x.id JOIN c z ON z.b_id = y.id JOIN e w ON w.c_id = z.id"
                    .to_owned(),
                expect([true; 4], false),
            ),
            (
                "SELECT a.an AS p, b.bn AS q, c.cn AS r FROM a \
                 LEFT JOIN b ON b.a_id = a.id LEFT JOIN c ON c.b_id = b.id"
                    .to_owned(),
                expect([true, true, true, false], true),
            ),
            (
                "SELECT a.an AS p, b.bn AS q, lonely.nn AS r FROM a \
                 JOIN b ON b.a_id = a.id LEFT JOIN lonely ON lonely.b_id = b.id"
                    .to_owned(),
                expect([true, true, false, false], false),
            ),
            (
                "SELECT a.an AS p, b.bn AS q, lonely.nn AS s, c.cn AS r FROM a \
                 JOIN b ON b.a_id = a.id LEFT JOIN lonely ON lonely.b_id = b.id \
                 LEFT JOIN c ON c.b_id = b.id"
                    .to_owned(),
                expect([true, true, true, false], false),
            ),
        ] {
            assert_eq!(joined(&runtime, &sql), expected, "{matching}: {sql}");
        }
        // One table three times: each name has the value of its own row.
        let sql = "SELECT x.an AS p, y.an AS q, z.an AS r FROM a x \
                   JOIN b l ON l.a_id = x.id JOIN a y ON y.id = l.id JOIN a z ON z.id = y.id";
        let same: Vec<_> = (1..=matching)
            .map(|id| [Some(100 + id), Some(100 + id), Some(100 + id), None])
            .collect();
        assert_eq!(joined(&runtime, sql), same, "{matching}: {sql}");

        let sql = format!("SELECT * {three} JOIN e ON e.c_id = c.id");
        let answer = runtime.execute_query(&sql).expect(&sql).result;
        assert_eq!(answer.records.len() as i64, matching, "{sql}");
        for name in ["an", "bn", "cn", "en"] {
            assert!(answer.columns.iter().any(|column| column == name), "{sql}");
            let has = |row: &reddb_server::storage::query::UnifiedRecord| {
                matches!(row.get(name), Some(Value::Integer(_)))
            };
            assert!(answer.records.iter().all(has), "{matching}: {sql}: {name}");
        }
    }
}
