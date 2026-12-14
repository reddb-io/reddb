//! `red_client` — thin RedDB client binary.
//!
//! Connects to a running `red` server using the documented
//! connection-string vocabulary (`docs/clients/connection-strings.md`)
//! and rejects every embedded scheme. Memory and file modes belong
//! to the full `red` binary; this one is remote-only by design.
//!
//! Schemes accepted:
//!   - `red://host[:port]`   → RedWire / gRPC default port 5050
//!   - `reds://host[:port]`  → RedWire-over-TLS (same default port)
//!   - `grpc://host[:port]`  → gRPC plain   default port 55055
//!   - `grpcs://host[:port]` → gRPC + TLS
//!   - `http://host[:port]`  → REST plain
//!     (not yet wired through red_client; surfaces as a clear
//!     "transport not implemented" error)
//!   - `https://host[:port]` → REST + TLS  (idem)
//!
//! Schemes rejected (point the user at `red`):
//!   - `memory://` / `memory:`     (in-memory embedded engine)
//!   - `file:///abs/path`          (file-backed embedded engine)
//!
//! Exit codes:
//!   - 0  success
//!   - 1  usage / argv parse error
//!   - 2  embedded scheme rejected (use `red`)
//!   - 3  connection failure
//!   - 4  query / RPC error
//!   - 5  transport not yet implemented in red_client

use std::env;
use std::process::ExitCode;

use reddb_client::connector::http::{query_one_shot as http_query_one_shot, Auth as HttpAuth};
use reddb_client::redwire::{Auth as RedWireAuth, ConnectOptions, RedWireClient};
use reddb_client::{
    format_query_result, repl::run_repl_with_verbosity, QueryResult, RedDBClient, RowFormat,
};
use reddb_wire::{is_embedded_connection_uri, parse, ConnectionTarget, ParseErrorKind};

const EXIT_USAGE: u8 = 1;
const EXIT_EMBEDDED_REJECTED: u8 = 2;
const EXIT_CONNECT_FAILED: u8 = 3;
const EXIT_RPC_ERROR: u8 = 4;
const EXIT_TRANSPORT_UNSUPPORTED: u8 = 5;

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    let args: Vec<String> = env::args().skip(1).collect();
    let parsed = match parse_argv(&args) {
        Ok(p) => p,
        Err(msg) => {
            eprintln!("{msg}");
            print_usage_to_stderr();
            return ExitCode::from(EXIT_USAGE);
        }
    };

    let target = match resolve_target(&parsed.uri) {
        Ok(t) => t,
        Err(EndpointError::Embedded) => {
            eprintln!(
                "red_client: embedded schemes (memory:// / tmp:// / file://) are not supported.\n\
                 Use the full `red` binary for in-memory or file-backed engines.",
            );
            return ExitCode::from(EXIT_EMBEDDED_REJECTED);
        }
        Err(EndpointError::PgUnsupported) => {
            eprintln!(
                "red_client: PostgreSQL wire (?proto=pg) is server-side only.\n\
                 Connect with `psql` or any libpq-based client instead."
            );
            return ExitCode::from(EXIT_TRANSPORT_UNSUPPORTED);
        }
        Err(EndpointError::ParseFailed(msg)) => {
            eprintln!("red_client: {msg}");
            return ExitCode::from(EXIT_USAGE);
        }
        Err(EndpointError::ClusterUnsupported) => {
            eprintln!(
                "red_client: gRPC cluster URIs are not yet wired through red_client.\n\
                 Pass a single host:port for now."
            );
            return ExitCode::from(EXIT_TRANSPORT_UNSUPPORTED);
        }
    };

    match target {
        ResolvedTarget::Grpc(endpoint) => run_grpc(endpoint, parsed).await,
        ResolvedTarget::RedWire { host, port, tls } => run_redwire(host, port, tls, parsed).await,
        ResolvedTarget::Http(base_url) => run_http(base_url, parsed).await,
    }
}

async fn run_http(base_url: String, parsed: ParsedArgs) -> ExitCode {
    let auth = match parsed.token.clone() {
        Some(t) => HttpAuth::Bearer(t),
        None => HttpAuth::Anonymous,
    };
    match parsed.command {
        Some(Command::OneShot(sql)) => {
            let query = sql.clone();
            let result =
                tokio::task::spawn_blocking(move || http_query_one_shot(&base_url, &query, &auth))
                    .await;
            match result {
                Ok(Ok(body)) => {
                    print_one_shot_result(&sql, &body, parsed.format, parsed.verbose);
                    ExitCode::SUCCESS
                }
                Ok(Err(e)) => {
                    eprintln!("red_client: {e}");
                    ExitCode::from(EXIT_RPC_ERROR)
                }
                Err(e) => {
                    eprintln!("red_client: blocking task failed: {e}");
                    ExitCode::from(EXIT_RPC_ERROR)
                }
            }
        }
        Some(Command::Repl) | None => {
            eprintln!("red_client: REPL over HTTP is not yet wired; pass `-c \"<SQL>\"` for now.");
            ExitCode::from(EXIT_TRANSPORT_UNSUPPORTED)
        }
    }
}

async fn run_grpc(endpoint: String, parsed: ParsedArgs) -> ExitCode {
    let mut client = match RedDBClient::connect(&endpoint, parsed.token.clone()).await {
        Ok(c) => c,
        Err(e) => {
            eprintln!("red_client: failed to connect to {endpoint}: {e}");
            return ExitCode::from(EXIT_CONNECT_FAILED);
        }
    };
    match parsed.command {
        Some(Command::OneShot(sql)) => match client.query(&sql).await {
            Ok(out) => {
                print_one_shot_result(&sql, &out, parsed.format, parsed.verbose);
                ExitCode::SUCCESS
            }
            Err(e) => {
                eprintln!("red_client: {e}");
                ExitCode::from(EXIT_RPC_ERROR)
            }
        },
        Some(Command::Repl) | None => {
            run_repl_with_verbosity(&mut client, parsed.verbose).await;
            ExitCode::SUCCESS
        }
    }
}

async fn run_redwire(host: String, port: u16, tls: bool, parsed: ParsedArgs) -> ExitCode {
    if tls {
        eprintln!(
            "red_client: RedWire-over-TLS (reds://) is not yet wired through red_client; \
             use red:// (plain) or the full `red` binary for now"
        );
        return ExitCode::from(EXIT_TRANSPORT_UNSUPPORTED);
    }

    let auth = match parsed.token.clone() {
        Some(t) => RedWireAuth::Bearer(t),
        None => RedWireAuth::Anonymous,
    };
    let opts = ConnectOptions::new(host.clone(), port).with_auth(auth);
    let mut client = match RedWireClient::connect(opts).await {
        Ok(c) => c,
        Err(e) => {
            eprintln!("red_client: redwire connect to {host}:{port} failed: {e}");
            return ExitCode::from(EXIT_CONNECT_FAILED);
        }
    };
    match parsed.command {
        Some(Command::OneShot(sql)) => match client.query(&sql).await {
            Ok(out) => {
                print_typed_result(&sql, &out, parsed.format, parsed.verbose);
                ExitCode::SUCCESS
            }
            Err(e) => {
                eprintln!("red_client: {e}");
                ExitCode::from(EXIT_RPC_ERROR)
            }
        },
        Some(Command::Repl) | None => {
            eprintln!(
                "red_client: REPL over RedWire is not yet wired; pass `-c \"<SQL>\"` for now."
            );
            ExitCode::from(EXIT_TRANSPORT_UNSUPPORTED)
        }
    }
}

#[derive(Debug)]
struct ParsedArgs {
    uri: String,
    token: Option<String>,
    format: Option<RowFormat>,
    verbose: bool,
    command: Option<Command>,
}

#[derive(Debug)]
enum Command {
    OneShot(String),
    Repl,
}

fn parse_argv(args: &[String]) -> Result<ParsedArgs, String> {
    let mut uri: Option<String> = None;
    let mut token: Option<String> = None;
    let mut format = None;
    let mut verbose = false;
    let mut command: Option<Command> = None;
    let mut i = 0;
    while i < args.len() {
        let a = &args[i];
        match a.as_str() {
            "-h" | "--help" => {
                print_usage_to_stdout();
                std::process::exit(0);
            }
            "-t" | "--token" => {
                let v = args
                    .get(i + 1)
                    .ok_or_else(|| format!("red_client: {a} requires a value"))?;
                token = Some(v.clone());
                i += 2;
            }
            "--verbose" | "-v" => {
                verbose = true;
                i += 1;
            }
            "--format" => {
                let v = args
                    .get(i + 1)
                    .ok_or_else(|| format!("red_client: {a} requires a value"))?;
                format = Some(RowFormat::parse(v).ok_or_else(|| {
                    format!(
                        "red_client: unknown --format {v}; expected {}",
                        RowFormat::vocabulary()
                    )
                })?);
                i += 2;
            }
            other if other.starts_with("--format=") => {
                let v = other.trim_start_matches("--format=");
                format = Some(RowFormat::parse(v).ok_or_else(|| {
                    format!(
                        "red_client: unknown --format {v}; expected {}",
                        RowFormat::vocabulary()
                    )
                })?);
                i += 1;
            }
            "-c" | "--command" => {
                let v = args
                    .get(i + 1)
                    .ok_or_else(|| format!("red_client: {a} requires a SQL string"))?;
                command = Some(Command::OneShot(v.clone()));
                i += 2;
            }
            "--repl" => {
                command = Some(Command::Repl);
                i += 1;
            }
            other if other.starts_with('-') => {
                return Err(format!("red_client: unknown flag {other}"));
            }
            _ => {
                if uri.is_some() {
                    return Err(format!("red_client: unexpected positional argument: {a}"));
                }
                uri = Some(a.clone());
                i += 1;
            }
        }
    }
    let uri = uri.ok_or_else(|| "red_client: missing connection URI".to_string())?;
    Ok(ParsedArgs {
        uri,
        token,
        format,
        verbose,
        command,
    })
}

fn print_one_shot_result(sql: &str, body: &str, format: Option<RowFormat>, verbose: bool) {
    let Ok(value) = serde_json::from_str::<serde_json::Value>(body) else {
        println!("{body}");
        return;
    };
    let result = QueryResult::from_envelope(value);
    print_typed_result(sql, &result, format, verbose);
}

fn print_typed_result(sql: &str, result: &QueryResult, format: Option<RowFormat>, verbose: bool) {
    if format.is_none() {
        if let Some(answer) = reddb_client::row_format::format_ask_answer(sql, result, verbose) {
            println!("{answer}");
            return;
        }
    }
    let bytes = format_query_result(result, format.unwrap_or(RowFormat::Table));
    use std::io::Write;
    std::io::stdout().write_all(&bytes).expect("write stdout");
}

#[derive(Debug)]
enum EndpointError {
    Embedded,
    PgUnsupported,
    ClusterUnsupported,
    ParseFailed(String),
}

#[derive(Debug)]
enum ResolvedTarget {
    Grpc(String),
    RedWire { host: String, port: u16, tls: bool },
    Http(String),
}

fn resolve_target(uri: &str) -> Result<ResolvedTarget, EndpointError> {
    if is_embedded_connection_uri(uri) {
        return Err(EndpointError::Embedded);
    }
    if uri.contains("?proto=pg") {
        return Err(EndpointError::PgUnsupported);
    }
    let target = parse(uri).map_err(|e| match e.kind {
        ParseErrorKind::Empty
        | ParseErrorKind::InvalidUri
        | ParseErrorKind::UnsupportedScheme
        | ParseErrorKind::LimitExceeded => EndpointError::ParseFailed(format!("{e}")),
    })?;
    match target {
        ConnectionTarget::Memory | ConnectionTarget::Temporary | ConnectionTarget::File { .. } => {
            Err(EndpointError::Embedded)
        }
        ConnectionTarget::Http { base_url } => Ok(ResolvedTarget::Http(base_url)),
        ConnectionTarget::GrpcCluster { .. } => Err(EndpointError::ClusterUnsupported),
        ConnectionTarget::Grpc { endpoint } => Ok(ResolvedTarget::Grpc(endpoint)),
        ConnectionTarget::RedWire { host, port, tls } => {
            Ok(ResolvedTarget::RedWire { host, port, tls })
        }
        // `red+wss://` / `red+ws://` is a browser-native WS transport;
        // the CLI client has no WS transport, so reject with a clear error.
        ConnectionTarget::WsNative { .. } => Err(EndpointError::ParseFailed(
            "red+wss:// / red+ws:// targets require a browser UI; \
             use red://host or reds://host for the CLI client"
                .to_string(),
        )),
    }
}

fn print_usage_to_stdout() {
    println!("{}", USAGE);
}

fn print_usage_to_stderr() {
    eprintln!("{}", USAGE);
}

const USAGE: &str = "\
red_client — thin RedDB client (remote-only)

USAGE:
    red_client <URI> [--token TOKEN] [--format FORMAT] [--verbose] [--command SQL] [--repl]

EXAMPLES:
    red_client red://reddb.example.com:5050 --token sk-abc
    red_client reds://reddb.example.com:5050 --token sk-abc -c \"SELECT 1\"
    red_client grpcs://reddb.example.com:55555 --token sk-abc

ACCEPTED SCHEMES:
    red://, reds://, grpc://, grpcs://

ROW FORMATS:
    table, json, ndjson, csv, tsv, toon

REJECTED SCHEMES (use the full `red` binary):
    memory://, file:///path, red:///path, red://:memory:

EXIT CODES:
    0 success | 1 usage error | 2 embedded scheme rejected
    3 connect failed | 4 RPC error | 5 transport not yet implemented
";
