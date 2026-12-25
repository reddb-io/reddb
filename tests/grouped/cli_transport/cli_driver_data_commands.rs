//! Driver-backed `red` data-command contract (issue #2124).

use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::thread;

use reddb_client::{format_query_result, QueryResult, Reddb, RowFormat};

use crate::support;

fn red_binary() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_red"))
}

fn file_uri(path: &Path) -> String {
    format!("file://{}", path.display())
}

fn run_red_query(path: &Path, format: &str) -> Vec<u8> {
    let output = Command::new(red_binary())
        .args([
            "query",
            "--path",
            &path.display().to_string(),
            "SELECT id, name FROM people ORDER BY id",
            "--format",
            format,
        ])
        .output()
        .expect("spawn red query");
    assert!(
        output.status.success(),
        "red query failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    output.stdout
}

#[test]
fn query_output_matches_driver_row_format_goldens() {
    let path = support::temp_db_file("cli-driver-row-format");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("build tokio runtime");
    let expected = runtime.block_on(async {
        let db = Reddb::connect(&file_uri(&path))
            .await
            .expect("connect driver");
        db.query("CREATE TABLE people (id INTEGER, name TEXT)")
            .await
            .expect("create table");
        db.query("INSERT INTO people (id, name) VALUES (1, 'Ada'), (2, 'Linus')")
            .await
            .expect("insert rows");
        let result = db
            .query("SELECT id, name FROM people ORDER BY id")
            .await
            .expect("query rows");
        db.close().await.expect("close driver");
        [
            ("table", format_query_result(&result, RowFormat::Table)),
            ("json", format_query_result(&result, RowFormat::Json)),
            ("toon", format_query_result(&result, RowFormat::Toon)),
        ]
    });

    assert_eq!(expected[0].1, b"id  name\n--  -----\n1   Ada\n2   Linus\n");
    assert_eq!(
        expected[1].1,
        br#"[{"id":1,"name":"Ada"},{"id":2,"name":"Linus"}]
"#
    );
    assert_eq!(expected[2].1, b"[2]{id,name}:\n  1,Ada\n  2,Linus\n");

    for (format, driver_output) in expected {
        assert_eq!(
            run_red_query(&path, format),
            driver_output,
            "format {format}"
        );
    }
}

/// B-654: `red delete` answered `ok` and deleted nothing.
#[test]
fn delete_removes_the_item_or_fails() {
    let path = support::temp_db_file("cli-delete");
    let file = path.display().to_string();
    let red = |command: &str, args: &[&str]| {
        let output = Command::new(red_binary())
            .args([command, "--path", &file])
            .args(args)
            .output()
            .expect("spawn red");
        let text = |bytes: &[u8]| String::from_utf8_lossy(bytes).into_owned();
        let errors = text(&output.stderr);
        (output.status.success(), text(&output.stdout), errors)
    };
    for sql in [
        "CREATE TABLE people (id INTEGER, name TEXT)",
        "INSERT INTO people (id, name) VALUES (1, 'Ada'), (2, 'Linus')",
    ] {
        let (ok, _, errors) = red("query", &[sql]);
        assert!(ok, "{sql}: {errors}");
    }
    let count = || {
        let (ok, text, errors) = red(
            "query",
            &["SELECT rid, name FROM people", "--format", "json"],
        );
        assert!(ok, "{errors}");
        let rows: Vec<serde_json::Value> = serde_json::from_str(&text).expect("rows");
        rows
    };
    let rows = count();
    assert_eq!(rows.len(), 2, "{rows:?}");
    let rid = rows[0]["rid"].to_string();
    let (ok, text, errors) = red("delete", &["people", &rid]);
    assert!(ok && text.contains("1 row affected"), "{text}{errors}");
    assert_eq!(count(), rows[1..]);
    for id in [rid.as_str(), "0 OR rid > 0"] {
        let (ok, text, _) = red("delete", &["people", id]);
        assert!(!ok, "{id}: {text}");
    }
    assert_eq!(count(), rows[1..]);
}

/// B-642: an insert into a database in memory said "ok" and stored nothing.
#[test]
fn data_commands_without_a_database_fail() {
    for args in [
        ["insert", "users", r#"{"name":"Ana"}"#],
        ["get", "users", "1"],
        ["delete", "users", "1"],
    ] {
        let output = Command::new(red_binary())
            .args(args)
            .output()
            .expect("spawn red");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(1), "red {args:?}: {stderr}");
        assert!(output.stdout.is_empty());
        assert!(stderr.contains("--path <file> or --bind"), "{stderr}");
    }
    let output = Command::new(red_binary())
        .args(["query", "SELECT 1 AS one", "--format", "json"])
        .output()
        .expect("spawn red query");
    assert!(output.status.success());
    assert_eq!(
        String::from_utf8_lossy(&output.stdout).trim(),
        r#"[{"one":1}]"#
    );
    assert!(String::from_utf8_lossy(&output.stderr).contains("isn't saved"));
}

#[test]
fn explicit_bind_routes_query_through_the_driver_http_adapter() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock HTTP server");
    let address = listener.local_addr().expect("mock HTTP address");
    let server = thread::spawn(move || loop {
        let (mut stream, _) = listener.accept().expect("accept HTTP request");
        let mut request = [0u8; 4096];
        let count = stream.read(&mut request).expect("read HTTP request");
        let request = String::from_utf8_lossy(&request[..count]);
        let (status, body, query_complete) = if request.starts_with("GET /health ") {
            ("200 OK", r#"{"ok":true,"status":"ok"}"#, false)
        } else if request.starts_with("GET /v1/topology?") {
            ("200 OK", "{}", false)
        } else if request.starts_with("GET /cluster/topology ") {
            // The driver asks this first. A server outside a cluster has no such route.
            ("404 Not Found", "{}", false)
        } else if request.starts_with("POST /query ") {
            (
                "200 OK",
                r#"{"ok":true,"result":{"statement":"select","affected":0,"columns":["source"],"rows":[{"source":"driver-http"}]}}"#,
                true,
            )
        } else {
            panic!("unexpected request: {request}");
        };
        let response = format!(
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
        stream
            .write_all(response.as_bytes())
            .expect("write HTTP response");
        if query_complete {
            break;
        }
    });

    let output = Command::new(red_binary())
        .args([
            "query",
            "--bind",
            &address.to_string(),
            "SELECT source FROM remote_fixture",
            "--format",
            "json",
        ])
        .output()
        .expect("spawn red query");
    assert!(
        output.status.success(),
        "red query failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        output.stdout,
        br#"[{"source":"driver-http"}]
"#
    );
    server.join().expect("mock HTTP server");
}

#[test]
fn migrated_data_command_slice_has_no_raw_http_client() {
    let source = include_str!("../../../src/bin/red.rs");
    let (_, migrated_and_after) = source
        .split_once("// DATA COMMANDS BEGIN (issue #2124)")
        .expect("data-command source boundary");
    let (migrated, _) = migrated_and_after
        .split_once("// DATA COMMANDS END (issue #2124)")
        .expect("data-command source boundary");

    assert!(migrated.contains("reddb_client::Reddb"));
    assert!(!migrated.contains("TcpStream"));
    assert!(!migrated.contains("post_json_to_http"));
    assert!(!migrated.contains("get_from_http"));
}

#[test]
fn cli_binary_has_no_parallel_http_value_or_flag_schema_implementation() {
    let source = include_str!("../../../src/bin/red.rs");

    for retired in [
        "post_json_to_http",
        "get_from_http",
        "base64_encode",
        "schema_value_to_value_out",
        "AdminQueryTable",
        "format_admin_table",
        "format_admin_csv",
        "fn build_flags_for_command",
        "POST {path} HTTP/1.1",
        "GET {path} HTTP/1.1",
    ] {
        assert!(
            !source.contains(retired),
            "red binary still contains retired parallel-client symbol {retired}"
        );
    }

    let cli_commands = include_str!("../../../crates/reddb-server/src/cli/commands.rs");
    assert!(cli_commands.contains("pub fn flags_for_command"));
}

#[test]
fn admin_query_output_matches_driver_row_format_golden() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock HTTP server");
    let address = listener.local_addr().expect("mock HTTP address");
    let server = thread::spawn(move || {
        for (expected_request, body) in [(
            "POST /query ",
            r#"{"ok":true,"result":{"statement":"select","affected":0,"columns":["kind","value"],"rows":[{"kind":"null","value":null},{"kind":"bool","value":true},{"kind":"integer","value":42},{"kind":"float","value":1.5},{"kind":"text","value":"line\nquote\""}]}}"#,
        )] {
            let (mut stream, _) = listener.accept().expect("accept HTTP request");
            let mut request = [0u8; 4096];
            let count = stream.read(&mut request).expect("read HTTP request");
            let request = String::from_utf8_lossy(&request[..count]);
            assert!(
                request.starts_with(expected_request),
                "unexpected request: {request}"
            );
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            stream
                .write_all(response.as_bytes())
                .expect("write HTTP response");
        }
    });

    let output = Command::new(red_binary())
        .args([
            "admin",
            "query",
            "SELECT kind, value FROM fixture",
            "--bind",
            &address.to_string(),
            "--json",
        ])
        .output()
        .expect("spawn red admin query");
    assert!(
        output.status.success(),
        "red admin query failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let driver_result = QueryResult {
        statement: "select".to_string(),
        affected: 0,
        columns: vec!["kind".to_string(), "value".to_string()],
        rows: vec![
            vec![
                (
                    "kind".to_string(),
                    reddb_client::ValueOut::String("null".to_string()),
                ),
                ("value".to_string(), reddb_client::ValueOut::Null),
            ],
            vec![
                (
                    "kind".to_string(),
                    reddb_client::ValueOut::String("bool".to_string()),
                ),
                ("value".to_string(), reddb_client::ValueOut::Bool(true)),
            ],
            vec![
                (
                    "kind".to_string(),
                    reddb_client::ValueOut::String("integer".to_string()),
                ),
                ("value".to_string(), reddb_client::ValueOut::Integer(42)),
            ],
            vec![
                (
                    "kind".to_string(),
                    reddb_client::ValueOut::String("float".to_string()),
                ),
                ("value".to_string(), reddb_client::ValueOut::Float(1.5)),
            ],
            vec![
                (
                    "kind".to_string(),
                    reddb_client::ValueOut::String("text".to_string()),
                ),
                (
                    "value".to_string(),
                    reddb_client::ValueOut::String("line\nquote\"".to_string()),
                ),
            ],
        ],
        notice: None,
    };
    assert_eq!(
        output.stdout,
        format_query_result(&driver_result, RowFormat::Json)
    );
    server.join().expect("mock HTTP server");
}

/// Serve `bodies` in order as `200 OK` JSON responses on a throwaway port.
/// The handle returns the start of each request.
fn mock_http_server(bodies: Vec<&'static str>) -> (String, thread::JoinHandle<Vec<String>>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock HTTP server");
    let address = listener
        .local_addr()
        .expect("mock HTTP address")
        .to_string();
    let handle = thread::spawn(move || {
        let mut requests = Vec::new();
        for body in bodies {
            let (mut stream, _) = listener.accept().expect("accept HTTP request");
            let mut request = [0u8; 8192];
            let count = stream.read(&mut request).expect("read HTTP request");
            assert!(count > 0, "empty HTTP request");
            requests.push(String::from_utf8_lossy(&request[..count]).into_owned());
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            stream
                .write_all(response.as_bytes())
                .expect("write HTTP response");
        }
        requests
    });
    (address, handle)
}

fn run_red_admin(args: &[&str]) -> std::process::Output {
    Command::new(red_binary())
        .args(args)
        .output()
        .expect("spawn red admin")
}

/// The operator client is built at first request, so the usage envelope is
/// reachable with nothing listening on `--bind`.
#[test]
fn admin_indices_without_subcommand_emits_json_envelope_without_a_server() {
    for group in ["indices", "policies"] {
        let output = run_red_admin(&["admin", group, "--bind", "127.0.0.1:1", "--json"]);
        assert!(
            output.status.success(),
            "red admin {group} --json failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(
            String::from_utf8_lossy(&output.stdout),
            format!("{{\"ok\":true,\"command\":\"admin.{group}\",\"data\":{{\"subcommands\":[\"list\"]}}}}\n")
        );
    }
}

/// A missing argument must fail on argv, not on connectivity.
#[test]
fn admin_collections_drop_usage_error_does_not_require_a_server() {
    let output = run_red_admin(&["admin", "collections", "drop", "--bind", "127.0.0.1:1"]);
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("error: collection name is required"),
        "unexpected stderr: {stderr}"
    );
    assert!(
        stderr.contains("[--if-exists] [--yes] [--json]"),
        "usage lost its flag hints: {stderr}"
    );
}

/// B-278: `red auth create-user` printed its help, said "ok" and created nothing.
#[test]
fn auth_commands_reach_the_server_or_fail() {
    let (address, server) = mock_http_server(vec![
        r#"{"ok":true,"username":"ana","role":"read","enabled":true}"#,
    ]);
    let create = |bind: &str| {
        run_red_admin(&[
            "auth",
            "create-user",
            "--user",
            "ana",
            "--password",
            "made-up",
            "--role",
            "read",
            "--bind",
            bind,
        ])
    };
    let output = create(&address);
    assert!(output.status.success());
    assert!(String::from_utf8_lossy(&output.stdout).contains(r#""username":"ana""#));
    server.join().expect("mock HTTP server");

    assert_eq!(create("127.0.0.1:1").status.code(), Some(1));
    for args in [
        &["auth", "create-user", "ana"][..],
        &["auth", "creat-user", "--json"],
        &["admin", "caches"],
        &["admin", "cache", "swep"],
    ] {
        let output = run_red_admin(args);
        assert_eq!(output.status.code(), Some(1), "red {args:?}");
        assert!(output.stdout.is_empty(), "red {args:?}");
    }
    assert!(run_red_admin(&["auth"]).status.success());
}

/// B-643: `red status --bind` showed an empty database in memory.
#[test]
fn status_asks_the_server_that_bind_names() {
    let (address, server) = mock_http_server(vec![
        r#"{"started_at_unix_ms":1000,"store":{"collection_count":7,"total_entities":42}}"#,
    ]);
    let output = run_red_admin(&["status", "--bind", &address, "--json"]);
    let text = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success(), "{text}");
    assert!(
        text.contains(&address) && text.contains(r#""collections":7,"entities":42"#),
        "{text}"
    );
    server.join().expect("mock HTTP server");

    let output = run_red_admin(&["status", "--bind", "127.0.0.1:1"]);
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
}

#[test]
fn admin_cache_stats_renders_the_aligned_metric_value_table() {
    let (address, server) = mock_http_server(vec![
        r#"{"ok":true,"hits":10,"misses":2,"entries":5,"bytes_in_use":1024}"#,
    ]);
    let output = run_red_admin(&["admin", "cache", "stats", "--bind", &address]);
    assert!(
        output.status.success(),
        "red admin cache stats failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        concat!(
            "Metric                         Value\n",
            "--------------------------------------------------\n",
            "Hits                           10\n",
            "Misses                         2\n",
            "Entries                        5\n",
            "L1 bytes in use                1024\n",
        )
    );
    server.join().expect("mock HTTP server");
}

/// B-677: the parser refused these flags of `red admin cache`.
#[test]
fn admin_cache_accepts_its_documented_flags() {
    let value = support::temp_db_file("cli-cache-value");
    std::fs::write(&value, "new").expect("write value file");
    let file = value.display().to_string();
    let (address, server) = mock_http_server(vec![r#"{"ok":true}"#, r#"{"ok":true}"#]);
    let sweep = ["admin", "cache", "sweep", "--limit-entries", "10"];
    let set = [
        "admin",
        "cache",
        "compare-and-set",
        "--namespace",
        "ns",
        "--key",
        "k",
        "--new-version",
        "2",
        "--expected-version",
        "1",
        "--value",
        &file,
    ];
    for args in [&sweep[..], &set[..]] {
        let output = run_red_admin(&[args, &["--bind", &address]].concat());
        assert!(
            output.status.success(),
            "{args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    let requests = server.join().expect("mock HTTP server");
    assert!(requests[0].starts_with("POST /admin/blob_cache/sweep"));
    assert!(requests[1].starts_with("POST /admin/cache/compare-and-set"));

    let output = run_red_admin(&["admin", "cache", "sweep", "--limit-millis", "soon"]);
    assert_eq!(output.status.code(), Some(1));
}

#[test]
fn admin_cache_subcommands_keep_their_text_mode_confirmations() {
    let (address, server) = mock_http_server(vec![
        r#"{"ok":true,"flushed":3}"#,
        r#"{"ok":true,"swept":7}"#,
    ]);
    let flushed = run_red_admin(&[
        "admin",
        "cache",
        "flush-namespace",
        "blobs",
        "--bind",
        &address,
    ]);
    assert_eq!(
        String::from_utf8_lossy(&flushed.stdout),
        "flushed namespace: blobs\n{\"ok\":true,\"flushed\":3}\n"
    );
    let swept = run_red_admin(&["admin", "cache", "sweep", "--bind", &address]);
    assert_eq!(
        String::from_utf8_lossy(&swept.stdout),
        "sweep complete\n{\"ok\":true,\"swept\":7}\n"
    );
    server.join().expect("mock HTTP server");
}

#[test]
fn admin_collections_show_csv_carries_a_leading_section_column() {
    fn section_body(column: &str, value: &str) -> String {
        format!(
            r#"{{"ok":true,"result":{{"statement":"select","affected":0,"columns":["{column}"],"rows":[{{"{column}":"{value}"}}]}}}}"#
        )
    }
    let bodies: Vec<&'static str> = vec![
        Box::leak(section_body("name", "people").into_boxed_str()),
        Box::leak(section_body("column", "id").into_boxed_str()),
        Box::leak(section_body("index", "people_pk").into_boxed_str()),
        Box::leak(section_body("policy", "rls_people").into_boxed_str()),
        Box::leak(section_body("rows", "42").into_boxed_str()),
    ];
    let (address, server) = mock_http_server(bodies);

    let output = run_red_admin(&[
        "admin",
        "collections",
        "show",
        "people",
        "--bind",
        &address,
        "--csv",
    ]);
    assert!(
        output.status.success(),
        "red admin collections show --csv failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        concat!(
            "section,name\ncollection,people\n",
            "section,column\nschema,id\n",
            "section,index\nindices,people_pk\n",
            "section,policy\npolicies,rls_people\n",
            "section,rows\nstats,42\n",
        )
    );
    server.join().expect("mock HTTP server");
}
