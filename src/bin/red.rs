#![allow(clippy::unwrap_used)]
// Legacy allow for the too_many_lines ratchet (PRD #1252): the CLI command
// dispatchers in this binary exceed the 120-line threshold. The lint bites on
// new/changed code; remove once those functions are split up.
#![allow(clippy::too_many_lines)]
// Legacy allow for the cast_possible_truncation ratchet (PRD #1252): the CLI
// has pre-existing truncating `as` casts (e.g. f64→u64 narrowing). The lint
// bites on new/changed code; remove once those casts become checked
// conversions.
#![allow(clippy::cast_possible_truncation)]
/// `red` -- RedDB unified CLI binary.
///
/// Parses argv using the schema-driven CLI parser, routes to the
/// appropriate command, and dispatches execution.
use std::cell::OnceCell;
use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::ToSocketAddrs;
use std::path::PathBuf;
use std::time::Duration;

use reddb::cli;
use reddb::cli::types::FlagValue;
use reddb::service_cli::{
    install_systemd_service, probe_listener, render_systemd_unit, run_server, BootstrapConfig,
    ServerCommandConfig, ServerTransport, SystemdServiceConfig,
};
use reddb_client::http::{HttpClient, HttpOptions};
use reddb_client::{format_query_result, JsonValue, QueryResult, RowFormat};
use reddb_types::encoding::json_escape;

#[path = "vcs_impact/mod.rs"]
mod vcs_impact;

// ---------------------------------------------------------------------------
// JSON output helpers
// ---------------------------------------------------------------------------

/// Returns `true` when the caller requested structured JSON output.
fn wants_json(flags: &HashMap<String, FlagValue>) -> bool {
    flag_bool(flags, "json") || flag_string(flags, "output").as_deref() == Some("json")
}

/// Print a successful JSON envelope to **stdout** and return.
fn json_ok(command: &str, data: &str) {
    println!(
        "{{\"ok\":true,\"command\":\"{}\",\"data\":{}}}",
        json_escape(command),
        data
    );
}

fn fail_with(command: &str, json_mode: bool, stderr_prefix: &str, msg: &str) -> ! {
    if json_mode {
        json_error(command, msg);
    }
    eprintln!("{stderr_prefix}{msg}");
    std::process::exit(1);
}

fn fail_error(command: &str, json_mode: bool, msg: &str) -> ! {
    fail_with(command, json_mode, "error: ", msg)
}

fn fail_cmd(command: &str, json_mode: bool, msg: &str) -> ! {
    fail_with(command, json_mode, &format!("{command}: "), msg)
}

fn fail_cmd_error(command: &str, json_mode: bool, msg: &str) -> ! {
    fail_with(command, json_mode, &format!("{command} error: "), msg)
}

fn fail_status(
    command: &str,
    json_mode: bool,
    stderr_prefix: &str,
    msg: &str,
    exit_code: i32,
) -> i32 {
    if json_mode {
        json_error(command, msg);
    }
    eprintln!("{stderr_prefix}{msg}");
    exit_code
}

fn or_fail_error<T, E: std::fmt::Display>(res: Result<T, E>, command: &str, json_mode: bool) -> T {
    res.unwrap_or_else(|err| fail_error(command, json_mode, &err.to_string()))
}

fn or_fail_cmd<T, E: std::fmt::Display>(res: Result<T, E>, command: &str, json_mode: bool) -> T {
    res.unwrap_or_else(|err| fail_cmd(command, json_mode, &err.to_string()))
}

fn current_thread_rt(err_prefix: &str) -> Result<tokio::runtime::Runtime, String> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|err| format!("{err_prefix}: {err}"))
}

/// Open a `RedDBRuntime` for the local DML/DDL commands.
///
/// When `--path <file>` is supplied the runtime opens the on-disk
/// database in embedded mode. Without `--path`, falls back to an
/// in-memory runtime so one-shot commands like `red query "SELECT 1"`
/// still work for smoke tests.
fn open_local_runtime(flags: &HashMap<String, FlagValue>) -> Result<reddb::RedDBRuntime, String> {
    open_local_runtime_with_read_only(flags, false)
}

fn open_local_runtime_with_read_only(
    flags: &HashMap<String, FlagValue>,
    read_only: bool,
) -> Result<reddb::RedDBRuntime, String> {
    match flag_nonempty(flags, "path") {
        Some(path) => {
            let storage_profile = resolve_storage_profile(flags, "local")?;
            let options = reddb::api::RedDBOptions::persistent(&path)
                .with_read_only(read_only)
                .with_bounded_disk_residency(flag_bool(flags, "bounded-disk-residency"))
                .with_storage_profile(storage_profile)
                .map_err(|e| format!("storage profile: {e}"))?;
            reddb::RedDBRuntime::with_options(options).map_err(|e| format!("open {path}: {e}"))
        }
        None => reddb::RedDBRuntime::in_memory().map_err(|e| e.to_string()),
    }
}

/// Flush any pending writes to disk. One-shot CLI commands exit
/// immediately after a single operation, so we have to call this
/// explicitly — the runtime does not flush on drop.
fn checkpoint_local_runtime(rt: &reddb::RedDBRuntime) {
    let _ = rt.checkpoint();
}

/// Returns `true` when a `query` positional names a supported data file,
/// triggering the ephemeral-store tracer (PRD #1785, issues #1786/#1792):
/// `red query <file.csv|file.json> [more.csv ...] <sql>`.
fn is_ephemeral_data_file(arg: &str) -> bool {
    let lower = arg.to_ascii_lowercase();
    lower.ends_with(".csv")
        || lower.ends_with(".tsv")
        || lower.ends_with(".tab")
        || lower.ends_with(".json")
        || lower.ends_with(".jsonl")
        || lower.ends_with(".ndjson")
}

/// Run the ephemeral-store tracer: materialize local data files into
/// a throwaway in-memory embedded store, execute the query against them,
/// print the result, and discard the store. No server, no pre-existing
/// store, nothing durable created — each collection is addressable by its
/// sanitized file-stem name and by its positional alias.
fn run_ephemeral_query(
    args: &[String],
    files: &[String],
    sql: &str,
    json_mode: bool,
    row_format: RowFormat,
    save_path: Option<String>,
    dry_run: bool,
) -> ! {
    use std::path::Path;

    if sql.is_empty() {
        data_usage_error_with_example(
            "query",
            "Usage: red query <file.csv|file.tsv|file.json|file.ndjson> [more files ...] <sql>",
            "Example: red query users.csv orders.csv \"SELECT * FROM t1 JOIN t2 ON ...\"",
            json_mode,
        );
    }

    let params = or_fail_cmd(collect_query_params(args), "query", json_mode);

    let rt = match save_path.as_deref() {
        Some(path) if path.trim().is_empty() => {
            fail_cmd("query", json_mode, "--save requires a non-empty path");
        }
        Some(path) if !dry_run => {
            if Path::new(path).exists() {
                fail_cmd(
                    "query",
                    json_mode,
                    &format!("save target '{path}' already exists"),
                );
            }
            or_fail_error(
                reddb::RedDBRuntime::with_options(reddb::api::RedDBOptions::persistent(path)),
                "query",
                json_mode,
            )
        }
        _ => or_fail_error(reddb::RedDBRuntime::in_memory(), "query", json_mode),
    };

    let paths: Vec<&Path> = files.iter().map(|file| Path::new(file.as_str())).collect();
    if let Err(err) = rt.materialize_data_files(&paths) {
        // Missing, unreadable, or malformed files land here as a
        // didactic message rather than a panic.
        fail_cmd_error("query", json_mode, &err.to_string());
    }

    let preview_sql = dry_run.then(|| format!("EXPLAIN {sql}"));
    let sql_to_run = preview_sql.as_deref().unwrap_or(sql);

    let exec_result = if params.is_empty() {
        rt.execute_query(sql_to_run)
    } else {
        let params: Vec<_> = params
            .into_iter()
            .map(reddb_client::Value::into_schema_value)
            .collect();
        // Bind inside the runtime's statement frame (#2183) so `--param`
        // queries keep the same snapshot isolation as textual SQL.
        rt.execute_query_with_params(sql_to_run, &params)
    };

    match exec_result {
        Ok(qr) => {
            if let Some(path) = save_path.as_deref().filter(|_| !dry_run) {
                if let Err(err) = rt.checkpoint() {
                    if json_mode {
                        json_error("query", &err.to_string());
                    }
                    eprintln!("query: failed to save '{path}': {err}");
                    std::process::exit(1);
                }
            }
            let result = reddb_client::embedded::query_result_from_runtime(&qr);
            if !json_mode && row_format == RowFormat::Table && !dry_run {
                if let Some(answer) = reddb_client::row_format::format_ask_answer(
                    sql,
                    &result,
                    cli_flag_supplied(args, "verbose", 'v'),
                ) {
                    println!("{answer}");
                    std::process::exit(0);
                }
            }
            emit_data_result(
                "query",
                &result,
                row_format,
                json_mode,
                preview_sql.map(|preview| (sql, preview)),
            );
            std::process::exit(0);
        }
        Err(err) => fail_cmd_error("query", json_mode, &err.to_string()),
    }
}

fn parse_row_format(flags: &HashMap<String, FlagValue>) -> Result<RowFormat, String> {
    match flag_string(flags, "format") {
        Some(value) => RowFormat::parse(value.as_str()).ok_or_else(|| {
            format!(
                "unknown row format '{value}'; expected {}",
                RowFormat::vocabulary()
            )
        }),
        None => Ok(RowFormat::Table),
    }
}

#[derive(Clone)]
struct McpClientOptions {
    redacted_uri: String,
    target: reddb_wire::ConnectionTarget,
    auth: reddb_wire::ConnectionAuth,
    timeout: Duration,
}

impl std::fmt::Debug for McpClientOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("McpClientOptions")
            .field("uri", &self.redacted_uri)
            .field("target", &self.target)
            .field("auth", &self.auth)
            .field("timeout", &self.timeout)
            .finish()
    }
}

fn resolve_mcp_client_options(
    flags: &HashMap<String, FlagValue>,
) -> Result<Option<McpClientOptions>, String> {
    let raw_uri = flag_trimmed(flags, "uri")
        .or_else(|| flag_trimmed(flags, "url"))
        .or_else(|| env_string("REDDB_MCP_URI"));
    let Some(raw_uri) = raw_uri else {
        return Ok(None);
    };

    let mut spec = reddb_wire::parse_with_auth(&raw_uri)
        .map_err(|err| format!("mcp URI parse error: {err}"))?;
    if matches!(spec.auth, reddb_wire::ConnectionAuth::Anonymous) {
        if let Some(token) = flag_trimmed(flags, "token") {
            spec.auth = reddb_wire::ConnectionAuth::bearer(token);
        }
    }

    let tls_required_credential = match &spec.auth {
        reddb_wire::ConnectionAuth::Bearer(_) => Some("bearer token"),
        reddb_wire::ConnectionAuth::ApiKey(_) => Some("API key"),
        _ => None,
    };
    if let Some(credential) = tls_required_credential {
        if !mcp_uri_allows_secret(&raw_uri) {
            return Err(format!(
                "{credential} requires TLS transport (reds://, https://, or red+wss://): {}",
                spec.redacted_uri
            ));
        }
    }
    if !matches!(
        spec.target,
        reddb_wire::ConnectionTarget::Memory
            | reddb_wire::ConnectionTarget::Temporary
            | reddb_wire::ConnectionTarget::File { .. }
    ) && matches!(spec.auth, reddb_wire::ConnectionAuth::Anonymous)
    {
        return Err(format!(
            "remote MCP requires credentials: {}",
            spec.redacted_uri
        ));
    }

    let timeout = resolve_mcp_timeout(&raw_uri)?;
    Ok(Some(McpClientOptions {
        redacted_uri: spec.redacted_uri,
        target: spec.target,
        auth: spec.auth,
        timeout,
    }))
}

fn resolve_mcp_timeout(uri: &str) -> Result<Duration, String> {
    if let Some(value) = query_param_value(uri, "timeout") {
        return parse_mcp_timeout_s(&value, "timeout");
    }
    if let Some(value) = env_string("REDDB_MCP_TIMEOUT_S") {
        return parse_mcp_timeout_s(&value, "REDDB_MCP_TIMEOUT_S");
    }
    Ok(Duration::from_secs(20))
}

fn parse_mcp_timeout_s(value: &str, source: &str) -> Result<Duration, String> {
    let secs = value
        .parse::<u64>()
        .map_err(|_| format!("{source} must be a positive integer number of seconds"))?;
    if secs == 0 {
        return Err(format!(
            "{source} must be a positive integer number of seconds"
        ));
    }
    Ok(Duration::from_secs(secs))
}

fn query_param_value(uri: &str, key: &str) -> Option<String> {
    let query_start = uri.find('?')? + 1;
    let query_end = uri[query_start..]
        .find('#')
        .map(|offset| query_start + offset)
        .unwrap_or(uri.len());
    uri[query_start..query_end].split('&').find_map(|part| {
        let (name, value) = part.split_once('=').unwrap_or((part, ""));
        if name == key {
            Some(value.to_string())
        } else {
            None
        }
    })
}

fn mcp_uri_allows_secret(uri: &str) -> bool {
    let Some(colon) = uri.find(':') else {
        return false;
    };
    matches!(
        uri[..colon].to_ascii_lowercase().as_str(),
        "reds" | "https" | "red+wss"
    )
}

fn mcp_redwire_connect_options(
    host: String,
    port: u16,
    tls: bool,
    auth: reddb_client::redwire::Auth,
) -> reddb_client::redwire::ConnectOptions {
    let options = reddb_client::redwire::ConnectOptions::new(host, port).with_auth(auth);
    if tls {
        options.with_tls(reddb_client::redwire::TlsConfig::new())
    } else {
        options
    }
}

fn run_mcp_remote(
    mut options: McpClientOptions,
    capability: reddb::mcp::capability::McpCapability,
) -> i32 {
    if let Err(err) = validate_mcp_remote_connect(&mut options) {
        eprintln!("red mcp: {err}");
        return 1;
    }
    let mut server = RemoteMcpServer::new(options, capability);
    server.run_stdio();
    0
}

fn validate_mcp_remote_connect(options: &mut McpClientOptions) -> Result<(), String> {
    match &options.target {
        reddb_wire::ConnectionTarget::Grpc { endpoint } => {
            let mut client = connect_mcp_grpc(endpoint, &options.auth, options.timeout)?;
            current_thread_rt("build runtime")?.block_on(async {
                tokio::time::timeout(options.timeout, client.health_status())
                    .await
                    .map_err(|_| "connection timeout".to_string())?
                    .map_err(|err| format!("connect {}: {err}", options.redacted_uri))
            })?;
            Ok(())
        }
        reddb_wire::ConnectionTarget::RedWire { host, port, tls } => {
            let auth = redwire_auth_from_connection_auth(&options.auth);
            let opts = mcp_redwire_connect_options(host.clone(), *port, *tls, auth);
            current_thread_rt("build runtime")?.block_on(async {
                tokio::time::timeout(
                    options.timeout,
                    reddb_client::redwire::RedWireClient::connect(opts),
                )
                .await
                .map_err(|_| "connection timeout".to_string())?
                .map(|_| ())
                .map_err(|err| format!("connect {}: {err}", options.redacted_uri))
            })
        }
        reddb_wire::ConnectionTarget::Http { .. } => {
            if matches!(options.auth, reddb_wire::ConnectionAuth::Basic { .. }) {
                return Err(
                    "HTTP Basic authentication is not supported; use a bearer token or API key"
                        .to_string(),
                );
            }
            Ok(())
        }
        reddb_wire::ConnectionTarget::WsNative { .. } => {
            Err("red mcp: red+ws/red+wss client connector is not implemented yet".to_string())
        }
        reddb_wire::ConnectionTarget::GrpcCluster { .. } => {
            Err("red mcp: clustered MCP client URLs are not supported yet".to_string())
        }
        reddb_wire::ConnectionTarget::Memory
        | reddb_wire::ConnectionTarget::Temporary
        | reddb_wire::ConnectionTarget::File { .. } => Ok(()),
    }
}

fn connect_mcp_grpc(
    endpoint: &str,
    auth: &reddb_wire::ConnectionAuth,
    timeout: Duration,
) -> Result<reddb_client::RedDBClient, String> {
    let token = match auth {
        reddb_wire::ConnectionAuth::Anonymous => None,
        reddb_wire::ConnectionAuth::Bearer(token) => Some(token.clone()),
        reddb_wire::ConnectionAuth::Basic { .. } | reddb_wire::ConnectionAuth::ApiKey(_) => {
            return Err("red mcp: gRPC basic/apikey auth codec is not implemented yet".to_string());
        }
    };
    current_thread_rt("build runtime")?.block_on(async {
        tokio::time::timeout(timeout, reddb_client::RedDBClient::connect(endpoint, token))
            .await
            .map_err(|_| "connection timeout".to_string())?
            .map_err(|err| format!("connect: {err}"))
    })
}

fn redwire_auth_from_connection_auth(
    auth: &reddb_wire::ConnectionAuth,
) -> reddb_client::redwire::Auth {
    use reddb_client::redwire::Auth as Target;
    match auth {
        reddb_wire::ConnectionAuth::Anonymous => Target::Anonymous,
        reddb_wire::ConnectionAuth::Bearer(token) => Target::Bearer(token.clone()),
        reddb_wire::ConnectionAuth::Basic { user, pass } => Target::Basic {
            user: user.clone(),
            pass: pass.clone(),
        },
        reddb_wire::ConnectionAuth::ApiKey(key) => Target::ApiKey(key.clone()),
    }
}

fn http_auth_from_connection_auth(
    auth: &reddb_wire::ConnectionAuth,
) -> reddb_client::connector::http::Auth {
    use reddb_client::connector::http::Auth as Target;
    match auth {
        reddb_wire::ConnectionAuth::Anonymous => Target::Anonymous,
        reddb_wire::ConnectionAuth::Bearer(token) => Target::Bearer(token.clone()),
        reddb_wire::ConnectionAuth::Basic { user, pass } => Target::Basic {
            user: user.clone(),
            pass: pass.clone(),
        },
        reddb_wire::ConnectionAuth::ApiKey(key) => Target::ApiKey(key.clone()),
    }
}

struct RemoteMcpServer {
    options: McpClientOptions,
    initialized: bool,
    capability: reddb::mcp::capability::McpCapability,
}

impl RemoteMcpServer {
    fn new(options: McpClientOptions, capability: reddb::mcp::capability::McpCapability) -> Self {
        Self {
            options,
            initialized: false,
            capability,
        }
    }

    fn run_stdio(&mut self) {
        let stdin = std::io::stdin();
        let stdout = std::io::stdout();
        let mut reader = std::io::BufReader::new(stdin.lock());
        let mut writer = std::io::BufWriter::new(stdout.lock());

        loop {
            let (payload, framing) = match reddb::mcp::protocol::read_payload_auto(&mut reader) {
                Ok(Some(pair)) => pair,
                Ok(None) => break,
                Err(err) => {
                    eprintln!("red mcp: read error: {err}");
                    continue;
                }
            };
            let request: reddb::json::Value = match reddb::json::from_str(&payload) {
                Ok(value) => value,
                Err(_) => {
                    let msg =
                        reddb::mcp::protocol::build_error_message(None, -32700, "parse error");
                    let _ = reddb::mcp::protocol::write_message_with_framing(
                        &mut writer,
                        &msg,
                        framing,
                    );
                    continue;
                }
            };
            if let Some(response) = self.handle_message(&request) {
                if reddb::mcp::protocol::write_message_with_framing(&mut writer, &response, framing)
                    .is_err()
                {
                    break;
                }
            }
        }
    }

    fn handle_message(&mut self, msg: &reddb::json::Value) -> Option<String> {
        let method = msg.get("method").and_then(|value| value.as_str())?;
        let id = msg.get("id");
        match method {
            "initialize" => Some(self.handle_initialize(id)),
            "initialized" | "notifications/initialized" => None,
            "tools/list" => Some(self.handle_tools_list(id)),
            "tools/call" => Some(self.handle_tools_call(id, msg.get("params"))),
            "resources/list" => Some(self.handle_resources_list(id)),
            "resources/read" => Some(self.handle_resources_read(id, msg.get("params"))),
            "ping" => Some(reddb::mcp::protocol::build_result_message(
                id,
                reddb::json!({ "status": "ok" }),
            )),
            _ => Some(reddb::mcp::protocol::build_error_message(
                id,
                -32601,
                &format!("unknown method: {method}"),
            )),
        }
    }

    fn handle_initialize(&mut self, id: Option<&reddb::json::Value>) -> String {
        self.initialized = true;
        let capabilities = reddb::json!({
            "tools": reddb::json!({ "listChanged": false }),
            "resources": reddb::json!({ "subscribe": false, "listChanged": false }),
        });
        let server_info = reddb::json!({
            "name": "reddb-mcp",
            "version": env!("CARGO_PKG_VERSION"),
        });
        let result = reddb::json!({
            "protocolVersion": "2024-11-05",
            "capabilities": capabilities,
            "serverInfo": server_info,
        });
        reddb::mcp::protocol::build_result_message(id, result)
    }

    fn handle_tools_list(&self, id: Option<&reddb::json::Value>) -> String {
        let mut tools_json: Vec<reddb::json::Value> = reddb::mcp::tools::all_tools()
            .into_iter()
            .filter(|definition| {
                Self::supports_remote_tool(definition.name)
                    && self
                        .capability
                        .permits(reddb::mcp::capability::tool_capability(definition.name))
            })
            .map(|def| {
                let description = def.descriptor_description();
                let annotations = reddb::mcp::tools::tool_annotations(def.name, self.capability);
                reddb::json!({
                    "name": def.name,
                    "description": description,
                    "inputSchema": def.input_schema,
                    "annotations": annotations,
                })
            })
            .collect();
        if self
            .capability
            .permits(reddb::mcp::capability::tool_capability(
                reddb::runtime::ai::mcp_ask_tool::TOOL_NAME,
            ))
        {
            tools_json.push(reddb::mcp::tools::ask_descriptor());
        }
        reddb::mcp::protocol::build_result_message(id, reddb::json!({ "tools": tools_json }))
    }

    fn supports_remote_tool(name: &str) -> bool {
        matches!(
            name,
            "reddb_query"
                | "reddb_collections"
                | "reddb_catalog"
                | "reddb_describe_collection"
                | "reddb_find_field"
        )
    }

    fn check_tool_capability(&self, tool_name: &str) -> Result<(), String> {
        let required = reddb::mcp::capability::tool_capability(tool_name);
        if self.capability.permits(required) {
            Ok(())
        } else {
            Err(reddb::mcp::capability::refusal(
                &format!("tool `{tool_name}`"),
                self.capability,
                required,
            ))
        }
    }

    fn handle_resources_list(&self, id: Option<&reddb::json::Value>) -> String {
        let resources: Vec<reddb::json::Value> = reddb::mcp::tools::knowledge_resources()
            .iter()
            .map(|res| {
                reddb::json!({
                    "uri": res.uri,
                    "name": res.title,
                    "description": res.description,
                    "mimeType": res.mime_type,
                })
            })
            .collect();
        reddb::mcp::protocol::build_result_message(id, reddb::json!({ "resources": resources }))
    }

    fn handle_resources_read(
        &self,
        id: Option<&reddb::json::Value>,
        params: Option<&reddb::json::Value>,
    ) -> String {
        let Some(uri) = params
            .and_then(|p| p.get("uri"))
            .and_then(|value| value.as_str())
        else {
            return reddb::mcp::protocol::build_error_message(id, -32602, "missing resource uri");
        };
        let resources = reddb::mcp::tools::knowledge_resources();
        let Some(resource) = resources.iter().find(|res| res.uri == uri) else {
            return reddb::mcp::protocol::build_error_message(
                id,
                -32602,
                &format!("unknown resource: {uri}"),
            );
        };
        let text = (resource.body)();
        let contents = vec![reddb::json!({
            "uri": resource.uri,
            "mimeType": resource.mime_type,
            "text": text,
        })];
        reddb::mcp::protocol::build_result_message(id, reddb::json!({ "contents": contents }))
    }

    fn handle_tools_call(
        &self,
        id: Option<&reddb::json::Value>,
        params: Option<&reddb::json::Value>,
    ) -> String {
        let Some(name) = params
            .and_then(|p| p.get("name"))
            .and_then(|value| value.as_str())
        else {
            return reddb::mcp::protocol::build_error_message(id, -32602, "missing tool name");
        };
        let empty = reddb::json::Value::Object(reddb::json::Map::new());
        let args = params.and_then(|p| p.get("arguments")).unwrap_or(&empty);
        let posture = if matches!(self.options.auth, reddb_wire::ConnectionAuth::Anonymous) {
            reddb::mcp::tools::McpIdentityPosture::RemoteCredentialsMissing
        } else {
            reddb::mcp::tools::McpIdentityPosture::RemoteCredentialsPresented
        };
        let result = reddb::mcp::tools::authorize_tool(name, posture)
            .and_then(|_| self.check_tool_capability(name))
            .and_then(|_| match name {
                "reddb_query" => self.remote_query_tool(args),
                "reddb_collections" => self.remote_collections_tool(),
                "reddb_catalog" => self.remote_query("SHOW COLLECTIONS", &[]),
                "reddb_describe_collection" => self.remote_describe_collection_tool(args),
                "reddb_find_field" => self.remote_find_field_tool(args),
                reddb::runtime::ai::mcp_ask_tool::TOOL_NAME => self.remote_ask_tool(args),
                _ => Err(format!(
                    "remote MCP client mode does not advertise or implement tool: {name}"
                )),
            });
        mcp_tool_text_result(id, result)
    }

    fn remote_query_tool(&self, args: &reddb::json::Value) -> Result<String, String> {
        let sql = args
            .get("sql")
            .and_then(|value| value.as_str())
            .ok_or("missing required field 'sql'")?;
        let required = reddb::mcp::capability::statement_capability(sql);
        if !self.capability.permits(required) {
            return Err(reddb::mcp::capability::refusal(
                "this statement",
                self.capability,
                required,
            ));
        }
        let params = mcp_client_params(args.get("params"))?;
        self.remote_query(sql, &params)
    }

    fn remote_collections_tool(&self) -> Result<String, String> {
        let response = self.remote_query("SELECT name FROM red.collections ORDER BY name", &[])?;
        normalize_remote_collection_names(&response)
    }

    fn remote_describe_collection_tool(&self, args: &reddb::json::Value) -> Result<String, String> {
        let collection = required_mcp_string(args, "collection")?;
        self.remote_query(
            "SELECT collection, name, type, nullable, default_value, is_primary_key, is_unique \
             FROM red.columns WHERE collection = $1 ORDER BY name",
            &[reddb_client::Value::Text(collection.to_string())],
        )
    }

    fn remote_find_field_tool(&self, args: &reddb::json::Value) -> Result<String, String> {
        let field = required_mcp_string(args, "field")?;
        self.remote_query(
            "SELECT collection, name, type, nullable FROM red.columns \
             WHERE name = $1 ORDER BY collection, name",
            &[reddb_client::Value::Text(field.to_string())],
        )
    }

    fn remote_ask_tool(&self, args: &reddb::json::Value) -> Result<String, String> {
        let invocation = reddb::runtime::ai::mcp_ask_tool::parse(args)
            .map_err(format_remote_mcp_ask_parse_error)?;
        let response = self.remote_query(&invocation.to_rql(), &[])?;
        normalize_remote_ask_response(&response)
    }

    fn remote_query(&self, sql: &str, params: &[reddb_client::Value]) -> Result<String, String> {
        match &self.options.target {
            reddb_wire::ConnectionTarget::Grpc { endpoint } => {
                let mut client =
                    connect_mcp_grpc(endpoint, &self.options.auth, self.options.timeout)?;
                current_thread_rt("build runtime")?.block_on(async {
                    let grpc_params = reddb_client::connector::params_to_grpc_values(params);
                    tokio::time::timeout(
                        self.options.timeout,
                        client.query_reply_with_params(sql, grpc_params),
                    )
                    .await
                    .map_err(|_| "connection timeout".to_string())?
                    .map(|reply| reply.result_json)
                    .map_err(|err| format!("{err}"))
                })
            }
            reddb_wire::ConnectionTarget::Http { base_url } => {
                let auth = http_auth_from_connection_auth(&self.options.auth);
                if params.is_empty() {
                    reddb_client::connector::http::query_one_shot(base_url, sql, &auth)
                        .map_err(|err| format!("{err}"))
                } else {
                    reddb_client::connector::http::query_one_shot_with_params(
                        base_url, sql, params, &auth,
                    )
                    .map_err(|err| format!("{err}"))
                }
            }
            reddb_wire::ConnectionTarget::RedWire { host, port, tls } => {
                let auth = redwire_auth_from_connection_auth(&self.options.auth);
                let opts = mcp_redwire_connect_options(host.clone(), *port, *tls, auth);
                current_thread_rt("build runtime")?.block_on(async {
                    let mut client = tokio::time::timeout(
                        self.options.timeout,
                        reddb_client::redwire::RedWireClient::connect(opts),
                    )
                    .await
                    .map_err(|_| "connection timeout".to_string())?
                    .map_err(|err| format!("{err}"))?;
                    let result = tokio::time::timeout(
                        self.options.timeout,
                        client.query_envelope_json(sql, params),
                    )
                    .await
                    .map_err(|_| "query timeout".to_string())?
                    .map_err(|err| format!("{err}"))?;
                    Ok(result.to_string())
                })
            }
            other => Err(format!(
                "remote MCP connector unsupported for target: {other:?}"
            )),
        }
    }
}

fn required_mcp_string<'a>(args: &'a reddb::json::Value, field: &str) -> Result<&'a str, String> {
    args.get(field)
        .and_then(reddb::json::Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| format!("missing required field '{field}'"))
}

fn mcp_client_params(
    raw_params: Option<&reddb::json::Value>,
) -> Result<Vec<reddb_client::Value>, String> {
    let Some(raw_params) = raw_params else {
        return Ok(Vec::new());
    };
    let params = raw_params
        .as_array()
        .ok_or_else(|| "'params' must be an array".to_string())?;
    params.iter().map(mcp_client_param).collect()
}

fn mcp_client_param(value: &reddb::json::Value) -> Result<reddb_client::Value, String> {
    use reddb::runtime::query_request::ParamValue;
    use reddb_client::Value;

    match ParamValue::decode_json(value)? {
        ParamValue::Null => Ok(Value::Null),
        ParamValue::Bool(value) => Ok(Value::Bool(value)),
        ParamValue::Int64(value) => Ok(Value::Int(value)),
        ParamValue::UInt64(value) => i64::try_from(value)
            .map(Value::Int)
            .map_err(|_| "remote MCP parameter exceeds the signed 64-bit client range".to_string()),
        ParamValue::Float64(value) => Ok(Value::Float(value)),
        ParamValue::DecimalText(_) => Err(
            "remote MCP exact-decimal parameters are not supported by the client connector"
                .to_string(),
        ),
        ParamValue::Text(value) => Ok(Value::Text(value)),
        ParamValue::Bytes(value) => Ok(Value::Bytes(value)),
        ParamValue::Vector(value) => Ok(Value::Vector(value)),
        ParamValue::Array(_) => Err("remote MCP parameters do not support SQL arrays".to_string()),
        ParamValue::Json(value) => {
            let json = reddb::json::from_slice(&value)
                .map_err(|error| format!("invalid JSON parameter: {error}"))?;
            Ok(Value::Json(mcp_client_json(&json)?))
        }
        ParamValue::Timestamp(value) => Ok(Value::Timestamp(value)),
        ParamValue::TimestampMs(_) => {
            Err("remote MCP parameters support second-precision timestamps".to_string())
        }
        ParamValue::Uuid(value) => Ok(Value::Uuid(value)),
    }
}

fn mcp_client_json(value: &reddb::json::Value) -> Result<reddb_client::types::JsonValue, String> {
    use reddb::json::Value as Source;
    use reddb_client::types::JsonValue as Target;

    match value {
        Source::Null => Ok(Target::Null),
        Source::Bool(value) => Ok(Target::Bool(*value)),
        Source::Integer(value) => Ok(Target::Number(*value as f64)),
        Source::Number(value) => Ok(Target::Number(*value)),
        Source::Decimal(_) => Err(
            "remote MCP nested exact-decimal parameters are not supported by the client connector"
                .to_string(),
        ),
        Source::String(value) => Ok(Target::String(value.clone())),
        Source::Array(values) => values
            .iter()
            .map(mcp_client_json)
            .collect::<Result<Vec<_>, _>>()
            .map(Target::Array),
        Source::Object(values) => values
            .iter()
            .map(|(key, value)| Ok((key.clone(), mcp_client_json(value)?)))
            .collect::<Result<Vec<_>, String>>()
            .map(Target::Object),
    }
}

fn format_remote_mcp_ask_parse_error(
    error: reddb::runtime::ai::mcp_ask_tool::ParseError,
) -> String {
    use reddb::runtime::ai::mcp_ask_tool::ParseError;

    match error {
        ParseError::NotAnObject => "arguments must be an object".to_string(),
        ParseError::MissingQuestion => "missing required field 'question'".to_string(),
        ParseError::QuestionWrongType => "field 'question' must be a string".to_string(),
        ParseError::WrongType { path, expected } => {
            format!("field '{path}' must be {expected}")
        }
        ParseError::OutOfRange { path, detail } => format!("field '{path}' {detail}"),
        ParseError::CacheAndNocache => {
            "options.cache and options.nocache cannot be used together".to_string()
        }
        ParseError::UnknownOption { path } => format!("unknown field '{path}'"),
    }
}

fn normalize_remote_ask_response(response: &str) -> Result<String, String> {
    let parsed: reddb::json::Value = reddb::json::from_str(response)
        .map_err(|error| format!("remote ASK returned invalid JSON: {error}"))?;
    let candidate = if parsed.get("answer").is_some() {
        Some(&parsed)
    } else if let Some(records) = parsed
        .get("result")
        .and_then(|result| result.get("records"))
        .and_then(reddb::json::Value::as_array)
    {
        records.first()
    } else if let Some(rows) = parsed.get("rows").and_then(reddb::json::Value::as_array) {
        rows.first()
    } else {
        parsed.as_array().and_then(|rows| rows.first())
    };
    let candidate = candidate
        .filter(|value| value.get("answer").is_some())
        .ok_or_else(|| {
            "remote ASK response did not contain the canonical ASK envelope".to_string()
        })?;
    reddb::json::to_string(candidate)
        .map_err(|error| format!("remote ASK response serialization failed: {error}"))
}

fn normalize_remote_collection_names(response: &str) -> Result<String, String> {
    let parsed: reddb::json::Value = reddb::json::from_str(response)
        .map_err(|error| format!("remote collection listing returned invalid JSON: {error}"))?;
    let records = parsed
        .get("result")
        .and_then(|result| result.get("records"))
        .or_else(|| parsed.get("records"))
        .and_then(reddb::json::Value::as_array)
        .ok_or_else(|| "remote collection listing did not contain records".to_string())?;
    let names = records
        .iter()
        .map(|record| {
            record
                .get("values")
                .unwrap_or(record)
                .get("name")
                .and_then(reddb::json::Value::as_str)
                .map(|name| reddb::json::Value::String(name.to_string()))
                .ok_or_else(|| "remote collection record did not contain a name".to_string())
        })
        .collect::<Result<Vec<_>, _>>()?;
    reddb::json::to_string(&reddb::json::Value::Array(names))
        .map_err(|error| format!("remote collection listing serialization failed: {error}"))
}

fn mcp_tool_text_result(id: Option<&reddb::json::Value>, result: Result<String, String>) -> String {
    let (text, is_error) = match result {
        Ok(text) => (text, false),
        Err(err) => (err, true),
    };
    let content = vec![reddb::json!({ "type": "text", "text": text })];
    let payload = if is_error {
        reddb::json!({ "content": content, "isError": true })
    } else {
        reddb::json!({ "content": content })
    };
    reddb::mcp::protocol::build_result_message(id, payload)
}

fn has_cli_vault_key() -> bool {
    reddb::utils::env_with_file_fallback("REDDB_CERTIFICATE").is_some()
        || reddb::utils::env_with_file_fallback("REDDB_VAULT_PASSPHRASE").is_some()
}

fn attach_cli_vault(
    rt: &reddb::RedDBRuntime,
    required: bool,
) -> Result<Option<std::sync::Arc<reddb::auth::AuthStore>>, String> {
    let db = rt.db();
    let store = db.store();
    let Some(pager) = store.pager() else {
        if required {
            return Err("vault requires a persistent database".to_string());
        }
        return Ok(None);
    };

    let has_saved_vault = reddb::auth::vault::Vault::has_saved_state(pager);
    if !has_cli_vault_key() {
        if required || has_saved_vault {
            return Err(
                "vault export/import requires REDDB_CERTIFICATE or REDDB_VAULT_PASSPHRASE (or their _FILE variants)"
                    .to_string(),
            );
        }
        return Ok(None);
    }

    let auth = std::sync::Arc::new(
        reddb::auth::AuthStore::with_vault(
            reddb::auth::AuthConfig::default(),
            std::sync::Arc::clone(pager),
        )
        .map_err(|err| format!("open vault: {err}"))?,
    );
    rt.set_auth_store(std::sync::Arc::clone(&auth));
    Ok(Some(auth))
}

/// Collect every `--param <value>` / `-p <value>` (and the optional following
/// `--param-type <ty>`) from raw argv. The schema-driven flag parser
/// only retains the LAST value of each flag in its `HashMap`, so the
/// query handler walks the original argv directly to support the
/// repeatable form that issue #375 asks for.
///
/// `@<path>` loads the JSON content of `<path>` as the parameter.
/// Without an explicit type, plain values are auto-typed by trying
/// to parse them as JSON first (so `42` → integer, `[1,2,3]` →
/// vector, `true` → boolean, `null` → Null) and falling back to text.
fn collect_query_params(args: &[String]) -> Result<Vec<reddb_client::Value>, String> {
    let mut pairs: Vec<(String, Option<String>)> = Vec::new();
    let mut i = 0;
    while i < args.len() {
        let arg = &args[i];
        if arg == "--param" || arg == "-p" {
            i += 1;
            let v = args
                .get(i)
                .ok_or_else(|| "--param/-p requires a value".to_string())?;
            pairs.push((v.clone(), None));
        } else if let Some(rest) = arg
            .strip_prefix("--param=")
            .or_else(|| arg.strip_prefix("-p="))
        {
            pairs.push((rest.to_string(), None));
        } else if arg == "--param-type" || arg.starts_with("--param-type=") {
            let ty = if let Some(rest) = arg.strip_prefix("--param-type=") {
                rest.to_string()
            } else {
                i += 1;
                args.get(i)
                    .ok_or_else(|| "--param-type requires a value".to_string())?
                    .clone()
            };
            pairs
                .last_mut()
                .ok_or_else(|| "--param-type must follow a --param".to_string())?
                .1 = Some(ty);
        }
        i += 1;
    }
    pairs
        .into_iter()
        .map(|(raw, ty)| parse_cli_param(&raw, ty.as_deref()))
        .collect()
}

/// Map a CLI `--param` token (and optional `--param-type`) into a
/// driver `Value`. `@path` is unwrapped before type coercion so a
/// file holding a JSON vector or large text works with every type.
fn parse_cli_param(raw: &str, ty: Option<&str>) -> Result<reddb_client::Value, String> {
    use reddb_client::Value;
    let body: String = if let Some(path) = raw.strip_prefix('@') {
        std::fs::read_to_string(path).map_err(|e| format!("--param @{path}: {e}"))?
    } else {
        raw.to_string()
    };
    let trimmed = body.trim();
    match ty {
        Some("text") | Some("string") => Ok(Value::Text(body.clone())),
        Some("int") | Some("integer") => trimmed
            .parse::<i64>()
            .map(Value::Int)
            .map_err(|e| format!("--param-type int: {e}")),
        Some("float") => trimmed
            .parse::<f64>()
            .map(Value::Float)
            .map_err(|e| format!("--param-type float: {e}")),
        Some("bool") | Some("boolean") => trimmed
            .parse::<bool>()
            .map(Value::Bool)
            .map_err(|e| format!("--param-type bool: {e}")),
        Some("null") => Ok(Value::Null),
        Some("vec") | Some("vector") => json_str_to_vector(trimmed),
        Some("json") => {
            let parsed: reddb::json::Value =
                reddb::json::from_str(trimmed).map_err(|e| format!("--param-type json: {e}"))?;
            Ok(Value::Json(json_value_to_client(parsed)))
        }
        Some(other) => Err(format!("unknown --param-type: {other}")),
        None => Ok(auto_type_param(&body)),
    }
}

fn json_str_to_vector(s: &str) -> Result<reddb_client::Value, String> {
    use reddb::json::Value as J;
    let parsed: J = reddb::json::from_str(s).map_err(|e| format!("--param-type vec: {e}"))?;
    let J::Array(items) = parsed else {
        return Err("--param-type vec: expected a JSON array of numbers".into());
    };
    let mut out = Vec::with_capacity(items.len());
    for v in &items {
        match v {
            J::Number(n) => out.push(*n as f32),
            _ => return Err("--param-type vec: array must contain only numbers".into()),
        }
    }
    Ok(reddb_client::Value::Vector(out))
}

/// Auto-type a CLI string: try JSON first (covers ints, floats, bools,
/// null, arrays, objects) and fall back to text. Mirrors the
/// `json_value_to_schema_value` mapping used by HTTP `params`.
fn auto_type_param(s: &str) -> reddb_client::Value {
    use reddb::json::Value as J;
    use reddb_client::Value;
    let trimmed = s.trim();
    if let Ok(parsed) = reddb::json::from_str::<J>(trimmed) {
        return match parsed {
            J::Null => Value::Null,
            J::Bool(b) => Value::Bool(b),
            J::Integer(n) => Value::Int(n),
            J::Number(n) => {
                if n.fract() == 0.0 && n.abs() < i64::MAX as f64 {
                    Value::Int(n as i64)
                } else {
                    Value::Float(n)
                }
            }
            J::Decimal(n) => Value::Text(n),
            J::String(t) => Value::Text(t),
            J::Array(items) => {
                if items
                    .iter()
                    .all(|v| matches!(v, J::Integer(_) | J::Number(_)))
                {
                    let floats: Vec<f32> = items
                        .iter()
                        .map(|v| v.as_f64().unwrap_or(0.0) as f32)
                        .collect();
                    Value::Vector(floats)
                } else {
                    Value::Text(reddb::json::to_string(&J::Array(items)).unwrap_or_default())
                }
            }
            J::Object(_) => Value::Text(reddb::json::to_string(&parsed).unwrap_or_default()),
        };
    }
    Value::Text(s.to_string())
}

fn json_value_to_client(value: reddb::json::Value) -> reddb_client::JsonValue {
    use reddb::json::Value;
    match value {
        Value::Null => reddb_client::JsonValue::Null,
        Value::Bool(value) => reddb_client::JsonValue::Bool(value),
        Value::Integer(value) => reddb_client::JsonValue::Number(value as f64),
        Value::Number(value) => reddb_client::JsonValue::Number(value),
        Value::Decimal(value) => reddb_client::JsonValue::String(value),
        Value::String(value) => reddb_client::JsonValue::String(value),
        Value::Array(values) => {
            reddb_client::JsonValue::Array(values.into_iter().map(json_value_to_client).collect())
        }
        Value::Object(values) => reddb_client::JsonValue::Object(
            values
                .into_iter()
                .map(|(key, value)| (key, json_value_to_client(value)))
                .collect(),
        ),
    }
}

// DATA COMMANDS BEGIN (issue #2124)

fn run_data_command(
    command: &str,
    flags: &HashMap<String, FlagValue>,
    args: &[String],
    remaining: &[String],
) {
    let json_mode = wants_json(flags);
    let row_format = or_fail_cmd(parse_row_format(flags), command, json_mode);

    if command == "query" && remaining.len() >= 2 && is_ephemeral_data_file(&remaining[0]) {
        let file_count = remaining
            .iter()
            .take_while(|arg| is_ephemeral_data_file(arg))
            .count();
        run_ephemeral_query(
            args,
            &remaining[..file_count],
            remaining.get(file_count).map(String::as_str).unwrap_or(""),
            json_mode,
            row_format,
            flag_string(flags, "save"),
            flag_bool(flags, "dry-run"),
        );
    }

    let runtime = current_thread_rt("failed to build async runtime").unwrap_or_else(|err| {
        eprintln!("{command}: {err}");
        std::process::exit(1);
    });
    let uri = data_connection_uri(flags, args);
    // `--path` resolves the storage profile/packaging flags + env exactly like
    // the pre-driver `open_local_runtime` did; other targets go through the
    // driver's URI connect.
    let client_result = match flag_nonempty(flags, "path") {
        Some(path) => resolve_storage_profile(flags, "local")
            .and_then(|profile| {
                reddb::api::RedDBOptions::persistent(&path)
                    .with_storage_profile(profile)
                    .map_err(|e| format!("storage profile: {e}"))
            })
            .and_then(|options| {
                reddb_client::embedded::EmbeddedClient::open_with_options(options)
                    .map(reddb_client::Reddb::Embedded)
                    .map_err(|err| err.to_string())
            }),
        None => runtime
            .block_on(reddb_client::Reddb::connect(&uri))
            .map_err(|err| err.to_string()),
    };
    let client = or_fail_cmd(client_result, command, json_mode);

    let (result, dry_run): (Result<QueryResult, String>, Option<(&str, String)>) = match command {
        "query" => {
            let sql = remaining.first().map(String::as_str).unwrap_or("");
            if sql.is_empty() {
                data_usage_error_with_example(
                    "query",
                    "Usage: red query [--path file] <sql>",
                    "Example: red query \"SELECT * FROM users\"",
                    json_mode,
                );
            }
            let params = or_fail_cmd(collect_query_params(args), "query", json_mode);
            let dry_run = flag_bool(flags, "dry-run");
            let preview = dry_run.then(|| format!("EXPLAIN {sql}"));
            let sql_to_run = preview.as_deref().unwrap_or(sql);
            let result = if params.is_empty() {
                runtime.block_on(client.query(sql_to_run))
            } else {
                runtime.block_on(client.query_with(sql_to_run, params))
            };
            (
                result.map_err(|err| err.to_string()),
                preview.map(|preview| (sql, preview)),
            )
        }
        "insert" => {
            if remaining.len() < 2 {
                data_usage_error_with_example(
                    "insert",
                    "Usage: red insert [--path file] <collection> <json>",
                    "Example: red insert users '{\"name\": \"Alice\"}'",
                    json_mode,
                );
            }
            let collection = &remaining[0];
            let parsed: reddb::json::Value =
                reddb::json::from_str(&remaining[1]).unwrap_or_else(|err| {
                    fail_with("insert", json_mode, "", &format!("invalid JSON: {err}"))
                });
            let reddb::json::Value::Object(object) = parsed else {
                fail_with("insert", json_mode, "", "expected a JSON object");
            };
            let mut columns = Vec::with_capacity(object.len());
            let mut values = Vec::with_capacity(object.len());
            for (key, value) in object {
                columns.push(key);
                values.push(match value {
                    reddb::json::Value::String(v) | reddb::json::Value::Decimal(v) => {
                        format!("'{}'", sql_string_literal(&v))
                    }
                    reddb::json::Value::Integer(v) => v.to_string(),
                    reddb::json::Value::Number(v) => v.to_string(),
                    reddb::json::Value::Bool(v) => v.to_string(),
                    reddb::json::Value::Null => "NULL".to_string(),
                    other => format!(
                        "'{}'",
                        sql_string_literal(&reddb::json::to_string(&other).unwrap_or_default())
                    ),
                });
            }
            let sql = format!(
                "INSERT INTO {collection} ({}) VALUES ({})",
                columns.join(", "),
                values.join(", ")
            );
            (
                runtime
                    .block_on(client.query(&sql))
                    .map_err(|err| err.to_string()),
                None,
            )
        }
        "get" | "delete" => {
            if remaining.len() < 2 {
                data_usage_error_with_example(
                    command,
                    &format!("Usage: red {command} [--path file] <collection> <id>"),
                    &format!("Example: red {command} users 42"),
                    json_mode,
                );
            }
            let verb = if command == "get" {
                "SELECT *"
            } else {
                "DELETE"
            };
            let sql = format!(
                "{verb} FROM {} WHERE _entity_id = {}",
                remaining[0], remaining[1]
            );
            (
                runtime
                    .block_on(client.query(&sql))
                    .map_err(|err| err.to_string()),
                None,
            )
        }
        other => (Err(format!("unsupported data command: {other}")), None),
    };

    let close_result = runtime
        .block_on(client.close())
        .map_err(|err| err.to_string());
    let result = result.and_then(|result| close_result.map(|()| result));
    match result {
        Ok(result) => {
            if command == "query"
                && !json_mode
                && row_format == RowFormat::Table
                && dry_run.is_none()
            {
                if let Some(answer) = remaining.first().and_then(|sql| {
                    reddb_client::row_format::format_ask_answer(
                        sql,
                        &result,
                        flag_bool(flags, "verbose"),
                    )
                }) {
                    println!("{answer}");
                    return;
                }
            }
            emit_data_result(command, &result, row_format, json_mode, dry_run);
        }
        Err(err) => fail_cmd_error(command, json_mode, &err),
    }
}

fn data_connection_uri(flags: &HashMap<String, FlagValue>, args: &[String]) -> String {
    if let Some(path) = flag_nonempty(flags, "path") {
        return format!("file://{path}");
    }
    if cli_flag_supplied(args, "bind", 'b') {
        let bind = flag_string(flags, "bind").unwrap_or_else(|| "127.0.0.1:5000".to_string());
        if bind.contains("://") {
            return bind;
        }
        return format!("http://{bind}");
    }
    "memory://".to_string()
}

fn cli_flag_supplied(args: &[String], long: &str, short: char) -> bool {
    let long = format!("--{long}");
    let long_prefix = format!("{long}=");
    let short = format!("-{short}");
    let short_prefix = format!("{short}=");
    args.iter().any(|arg| {
        arg == &long
            || arg.starts_with(&long_prefix)
            || arg == &short
            || arg.starts_with(&short_prefix)
    })
}

fn data_usage_error_with_example(command: &str, usage: &str, example: &str, json_mode: bool) -> ! {
    if json_mode {
        json_error(command, usage);
    }
    eprintln!("{usage}");
    eprintln!("{example}");
    std::process::exit(1);
}

fn emit_data_result(
    command: &str,
    result: &QueryResult,
    format: RowFormat,
    json_mode: bool,
    dry_run: Option<(&str, String)>,
) {
    if json_mode {
        let rows = String::from_utf8(format_query_result(result, RowFormat::Json))
            .expect("driver JSON RowFormat is UTF-8");
        let mut body = format!(
            "{{\"statement\":\"{}\",\"affected\":{},\"rows\":{}",
            json_escape(&result.statement),
            result.affected,
            rows.trim_end()
        );
        if let Some(notice) = result.notice.as_deref() {
            body.push_str(&format!(",\"notice\":\"{}\"", json_escape(notice)));
        }
        body.push('}');
        // Dry-run keeps the documented envelope: the result nests under
        // `preview`, never flattened to the top level.
        let data = if let Some((statement, preview)) = dry_run {
            format!(
                "{{\"statement\":\"explain\",\"dry_run\":true,\"would_run\":\"{}\",\"preview_statement\":\"{}\",\"preview\":{}}}",
                json_escape(statement),
                json_escape(&preview),
                body
            )
        } else {
            body
        };
        json_ok(command, &data);
        return;
    }
    if let Some((statement, preview)) = dry_run {
        println!("dry-run: {statement}");
        println!("preview: {preview}");
    }
    // Writes keep their affected-row feedback: a successful DML must never
    // render as "(no rows)".
    if result.statement != "select" && result.rows.is_empty() {
        println!(
            "{} ok ({} row{} affected)",
            result.statement,
            result.affected,
            if result.affected == 1 { "" } else { "s" },
        );
        return;
    }
    std::io::stdout()
        .write_all(&format_query_result(result, format))
        .expect("write stdout");
}

// DATA COMMANDS END (issue #2124)

// Keep logical imports within the supported identifier vocabulary. The typed
// INSERT preserves these names without interpreting them as SQL tokens.
fn restore_identifier_is_safe(name: &str) -> bool {
    name.split('.').all(|part| {
        let mut chars = part.chars();
        chars
            .next()
            .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
            && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
    })
}

fn canonical_restored_config_key(key: &str) -> Result<&str, String> {
    let canonical = key
        .strip_prefix("red.config.")
        .or_else(|| key.strip_prefix("red."));
    let Some(canonical) = canonical else {
        return Ok(key);
    };
    if canonical.is_empty() {
        return Err(format!(
            "config key `{key}` has a redundant `red.` prefix but no canonical suffix"
        ));
    }
    Ok(canonical)
}

// Match boot migration collision semantics before restore assigns new entity
// IDs: a canonical history always wins; otherwise the legacy spelling whose
// final row appears latest in the dump wins. The map is bounded by unique
// config keys rather than dump rows.
fn restored_config_key_winners<R: Read>(
    reader: R,
) -> std::io::Result<std::collections::HashMap<String, String>> {
    use std::collections::hash_map::Entry;

    let mut winners = std::collections::HashMap::<String, String>::new();
    for line in restore_input_lines(reader) {
        let line = line?;
        let Ok(reddb::json::Value::Object(record)) = reddb::json::from_str(line.trim()) else {
            continue;
        };
        let Some(collection) = record.get("collection").and_then(|value| value.as_str()) else {
            continue;
        };
        if reddb_engine::storage::system_collection_names::canonical_or_self(collection)
            != "red.config"
        {
            continue;
        }
        let Some(original) = record
            .get("fields")
            .and_then(|value| value.as_object())
            .and_then(|fields| fields.get("key"))
            .and_then(|value| value.as_str())
        else {
            continue;
        };
        let Ok(canonical) = canonical_restored_config_key(original) else {
            continue;
        };
        match winners.entry(canonical.to_string()) {
            Entry::Vacant(entry) => {
                entry.insert(original.to_string());
            }
            Entry::Occupied(mut entry) => {
                let canonical_already_won = entry.get() == canonical;
                let current_is_canonical = original == canonical;
                if current_is_canonical || !canonical_already_won {
                    entry.insert(original.to_string());
                }
            }
        }
    }
    Ok(winners)
}

// Logical dumps created before the red.config content-key normalization carry
// either `red.<key>` or `red.config.<key>`. Restore is the only write boundary
// that accepts those historical spellings; all live write paths reject them.
// False means that this row belongs to a losing collision history and must not
// be inserted under the winner's canonical key.
fn normalize_restored_config_key(
    collection: &str,
    fields: &mut reddb::json::Map<String, reddb::json::Value>,
    winners: &std::collections::HashMap<String, String>,
) -> Result<bool, String> {
    if collection != "red.config" {
        return Ok(true);
    }
    let Some(reddb::json::Value::String(key)) = fields.get_mut("key") else {
        return Ok(true);
    };
    let original = key.clone();
    let canonical = canonical_restored_config_key(&original)?;
    if winners
        .get(canonical)
        .is_some_and(|winner| winner != &original)
    {
        return Ok(false);
    }
    *key = canonical.to_string();
    Ok(true)
}

fn restore_input_lines<R: Read>(reader: R) -> impl Iterator<Item = std::io::Result<String>> {
    BufReader::new(reader).lines()
}

/// Print an error JSON envelope to **stderr** and exit with code 1.
fn json_error(command: &str, error: &str) -> ! {
    eprintln!(
        "{{\"ok\":false,\"command\":\"{}\",\"error\":\"{}\"}}",
        json_escape(command),
        json_escape(error)
    );
    std::process::exit(1);
}

fn main() {
    // `*_FILE` secret companions (`REDDB_PASSWORD_FILE`, …) are read at
    // the point of use via `env_with_file_fallback`; they are no longer
    // copied into the process environment, where they showed up in
    // `/proc/<pid>/environ` and in every child process. A secret given
    // both ways is still a refusal, not a silent precedence.
    // The private local provider receives its credential only over its stdin
    // bootstrap; a user's server credential environment does not configure it.
    if std::env::args().nth(1).as_deref() != Some("workspace-store") {
        if let Some(name) = reddb::utils::conflicting_secret_env() {
            eprintln!("error: {name} and {name}_FILE are both set; provide exactly one");
            std::process::exit(2);
        }
    }

    // Owner-only permissions for everything created from here on: the .rdb,
    // WAL segments, the audit log, exports and backups all inherited the
    // process umask (typically world-readable) because only a handful of
    // call sites set an explicit mode. Done before any file is created, and
    // before threads exist, so the process-global change races nothing.
    reddb::utils::file_mode::restrict_new_file_permissions();

    // Windows executables have a smaller default main-thread stack. Embedded
    // query startup can exceed it in debug builds, so run the dispatcher with
    // the same 8 MiB stack used by the integration-test threads.
    #[cfg(windows)]
    std::thread::Builder::new()
        .name("red-cli".to_string())
        .stack_size(8 * 1024 * 1024)
        .spawn(run_cli)
        .expect("start CLI thread")
        .join()
        .unwrap_or_else(|panic| std::panic::resume_unwind(panic));

    #[cfg(not(windows))]
    run_cli();
}

fn run_cli() {
    let args: Vec<String> = std::env::args().skip(1).collect();

    // Private desktop persistence service: fixed loopback binding, authenticated
    // IPC-owned endpoint, and no user SQL/remote connection surface.
    if args
        .first()
        .is_some_and(|argument| argument == "workspace-store")
    {
        if let Err(error) = reddb_engine::query::local_database::service::run(&args[1..]) {
            eprintln!("workspace-store: {error}");
            std::process::exit(1);
        }
        return;
    }

    // Handle empty args early.
    if args.is_empty() {
        print!("{}", cli::commands::main_help_text());
        return;
    }

    // Handle --complete before normal parsing (shell completion mode).
    if args.first().map(|s| s.as_str()) == Some("--complete") {
        let rest: Vec<&str> = args[1..].iter().map(|s| s.as_str()).collect();
        let domain_tree = build_completion_tree();
        let completions = cli::complete::complete_partial(&rest, &domain_tree);
        for c in completions {
            println!("{}", c);
        }
        return;
    }

    // Identify the command: first positional token (not starting with -).
    let command = identify_command(&args);

    // Build the appropriate flag schema based on the identified command.
    let flags = cli::commands::flags_for_command(command.as_deref());

    // Tokenize and parse with the full schema.
    let tokens = cli::token::tokenize(&args);
    let parser = cli::schema::SchemaParser::new(flags);
    let result = parser.parse(&tokens);

    // Handle --help with no command or before command detection.
    if flag_bool(&result.flags, "help") {
        let text = command
            .as_deref()
            .and_then(cli::commands::command_help_text)
            .unwrap_or_else(cli::commands::main_help_text);
        print!("{text}");
        return;
    }

    // Handle --version.
    if flag_bool(&result.flags, "version") {
        emit_version(&result.flags);
        return;
    }

    // Check for parse errors.
    if !result.errors.is_empty() {
        if wants_json(&result.flags) {
            let msgs: Vec<String> = result
                .errors
                .iter()
                .map(|e| json_escape(&e.format_human()))
                .collect();
            json_error("parse", &msgs.join("; "));
        }
        for err in &result.errors {
            eprint!("{}", err.format_human());
        }
        std::process::exit(1);
    }

    // Extract positionals (command was identified separately).
    let positionals = &result.positionals;

    // No command in positionals: show help.
    if positionals.is_empty() {
        print!("{}", cli::commands::main_help_text());
        return;
    }

    let cmd = positionals[0].as_str();
    let remaining = &positionals[1..];

    // Dispatch to commands.
    match cmd {
        "help" => {
            if let Some(cmd_name) = remaining.first() {
                match cli::commands::command_help_text(cmd_name) {
                    Some(text) => print!("{text}"),
                    None => {
                        eprintln!("Unknown command: {cmd_name}");
                        eprintln!("Run 'red help' for a list of commands.");
                        std::process::exit(1);
                    }
                }
            } else {
                print!("{}", cli::commands::main_help_text());
            }
        }

        "version" => emit_version(&result.flags),

        "rest" => {
            let json_mode = wants_json(&result.flags);
            let output = or_fail_cmd(
                cli::rest::run(remaining, &result.flags, json_mode),
                "rest",
                json_mode,
            );
            println!("{output}");
        }
        "doctor" => std::process::exit(run_doctor(&result)),
        "bootstrap" => std::process::exit(run_bootstrap_command(&result.flags)),
        "server" => run_server_command("server", &result.flags, None),

        "service" => {
            let json_mode = wants_json(&result.flags);
            match remaining.first().map(|s| s.as_str()).unwrap_or("help") {
                "install" => {
                    let config = or_fail_error(
                        build_systemd_service_config(&result.flags),
                        "service.install",
                        json_mode,
                    );
                    or_fail_error(
                        install_systemd_service(&config),
                        "service.install",
                        json_mode,
                    );

                    let unit_name = format!("{}.service", config.service_name);
                    if json_mode {
                        json_ok(
                            "service.install",
                            &format!(
                                "{{\"unit\":\"{}\",\"path\":\"{}\",\"router_bind\":{},\"grpc_bind\":{},\"http_bind\":{}}}",
                                json_escape(&unit_name),
                                json_escape(&config.unit_path().display().to_string()),
                                json_optional_string(config.router_bind_addr.as_deref()),
                                json_optional_string(config.grpc_bind_addr.as_deref()),
                                json_optional_string(config.http_bind_addr.as_deref())
                            ),
                        );
                    } else {
                        println!("Installed and started {unit_name}");
                        println!("Status: systemctl status {unit_name}");
                    }
                }
                "print-unit" => {
                    let config = or_fail_error(
                        build_systemd_service_config(&result.flags),
                        "service.print-unit",
                        json_mode,
                    );
                    let unit = render_systemd_unit(&config);
                    if json_mode {
                        json_ok("service.print-unit", &format!("{{\"unit\":{unit:?}}}"));
                    } else {
                        print!("{unit}");
                    }
                }
                _ => {
                    if json_mode {
                        json_ok("service", "{\"subcommands\":[\"install\",\"print-unit\"]}");
                    } else {
                        print!(concat!(
                            "Usage: red service <install|print-unit> [flags]\n\n",
                            "Examples:\n",
                            "  sudo red service install --binary /usr/local/bin/red --bind 0.0.0.0:5050 --path /var/lib/reddb/data.rdb\n",
                            "  red service print-unit --http --path /var/lib/reddb/data.rdb --bind 127.0.0.1:5000\n",
                        ));
                    }
                }
            }
        }

        "replica" => run_server_command("replica", &result.flags, Some("replica")),

        "rpc" => {
            if !flag_bool(&result.flags, "stdio") {
                eprintln!("Usage: red rpc --stdio [--memory | --temporary | --path file | --connect grpc://host:port]");
                eprintln!("Only --stdio mode is currently implemented.");
                std::process::exit(1);
            }
            let memory = flag_bool(&result.flags, "memory");
            let temporary = flag_bool(&result.flags, "temporary");
            let connect = flag_nonempty(&result.flags, "connect");
            let path = flag_nonempty(&result.flags, "path");
            if [memory, temporary, connect.is_some(), path.is_some()]
                .into_iter()
                .filter(|enabled| *enabled)
                .count()
                > 1
            {
                eprintln!(
                    "rpc: --memory, --temporary, --path and --connect are mutually exclusive"
                );
                std::process::exit(1);
            }
            // Remote mode: --connect grpc://host:port forwards every
            // JSON-RPC call via tonic. No local engine is opened.
            if let Some(connect) = connect {
                let token = flag_nonempty(&result.flags, "token");
                let endpoint = match reddb_wire::parse(&connect) {
                    Ok(reddb_wire::ConnectionTarget::Grpc { endpoint }) => endpoint,
                    Ok(_) => {
                        eprintln!("rpc: --connect requires grpc:// or grpcs://");
                        std::process::exit(1);
                    }
                    Err(err) => {
                        eprintln!("rpc: invalid --connect URI: {err}");
                        std::process::exit(1);
                    }
                };
                std::process::exit(reddb::rpc_stdio::run_remote(&endpoint, token));
            }
            // Local mode: open the engine in-process (path or memory).
            // The legacy implicit local mode and --temporary both use a temporary file.
            let rt = if memory {
                reddb::RedDBRuntime::memory_only().map_err(|err| err.to_string())
            } else {
                open_local_runtime(&result.flags)
            }
            .unwrap_or_else(|err| {
                eprintln!("rpc: {err}");
                std::process::exit(1);
            });
            let code = reddb::rpc_stdio::run(&rt);
            let _ = rt.checkpoint();
            // `exit` skips destructors; close the runtime first so it releases
            // the embedded writer lock instead of leaving the lock file behind.
            drop(rt);
            std::process::exit(code);
        }

        "query" | "insert" | "get" | "delete" => {
            run_data_command(
                command.as_deref().unwrap_or_default(),
                &result.flags,
                &args,
                remaining,
            );
        }

        "health" => {
            let json_mode = wants_json(&result.flags);
            let explicit_transport =
                result.flags.contains_key("grpc") || result.flags.contains_key("http");
            let transport = or_fail_error(select_transport(&result.flags), "health", json_mode);
            let bind_addr = flag_string(&result.flags, "bind").unwrap_or_else(|| {
                if explicit_transport {
                    transport.default_bind_addr().to_string()
                } else {
                    reddb::service_cli::DEFAULT_ROUTER_BIND_ADDR.to_string()
                }
            });
            let transport_label = if explicit_transport {
                transport.as_str()
            } else {
                "router"
            };
            let ok = probe_listener(&bind_addr, Duration::from_secs(1));
            if json_mode {
                json_ok(
                    "health",
                    &format!(
                        "{{\"healthy\":{},\"transport\":\"{}\",\"address\":\"{}\"}}",
                        ok,
                        json_escape(transport_label),
                        json_escape(&bind_addr)
                    ),
                );
                if !ok {
                    std::process::exit(1);
                }
            } else if ok {
                println!("ok {transport_label} {bind_addr}");
            } else {
                eprintln!("unreachable {transport_label} {bind_addr}");
                std::process::exit(1);
            }
        }

        "tick" => {
            let json_mode = wants_json(&result.flags);
            let bind_addr =
                flag_string(&result.flags, "bind").unwrap_or_else(|| "127.0.0.1:5000".to_string());
            let operations = flag_string(&result.flags, "operations");
            let dry_run = flag_bool(&result.flags, "dry-run");

            let (runtime, client) =
                or_fail_error(operator_http_client(&bind_addr, None), "tick", json_mode);
            let payload = build_tick_payload(operations.as_deref(), dry_run);
            let body = or_fail_error(
                runtime.block_on(client.post_json("/tick", &payload)),
                "tick",
                json_mode,
            );

            if json_mode {
                // The body from /tick is already JSON; wrap it in the envelope.
                json_ok("tick", &body);
            } else {
                println!("{body}");
            }
        }

        "migrate-from-redis" => std::process::exit(run_migrate_from_redis_command(&result.flags)),
        "migrate-pager-zone" => std::process::exit(run_migrate_pager_zone_command(&result.flags)),
        "compact" => std::process::exit(run_compact_command(&result.flags)),
        "recover-paged-wal" => std::process::exit(run_recover_paged_wal_command(&result.flags)),
        "scrub-paged-trees" => std::process::exit(run_scrub_paged_trees_command(&result.flags)),
        "scrub-paged" => std::process::exit(run_scrub_paged_command(&result.flags)),
        "salvage-paged-indexes" => {
            std::process::exit(run_salvage_paged_indexes_command(&result.flags))
        }
        "salvage-paged-collections" => {
            std::process::exit(run_salvage_paged_collections_command(&result.flags))
        }
        "salvage" => std::process::exit(run_salvage_command(&result.flags)),

        "status" => {
            let json_mode = wants_json(&result.flags);
            let rt = or_fail_error(open_local_runtime(&result.flags), "status", json_mode);
            let stats = rt.stats();
            let now_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis())
                .unwrap_or(0);
            let uptime_ms = now_ms.saturating_sub(stats.started_at_unix_ms);
            let journal_enabled = reddb::seqn_journal_enabled();
            let journal_retention = reddb::seqn_journal_retention();
            let (audit_dest, slow_dest) = reddb::tier_wiring::current_log_destinations();
            let audit_desc = audit_dest.describe();
            let slow_desc = slow_dest.describe();
            if json_mode {
                json_ok(
                    "status",
                    &format!(
                        "{{\"uptime_ms\":{},\"collections\":{},\"entities\":{},\"pid\":{},\"seqn_journal\":{{\"enabled\":{},\"retention\":{}}},\"logs\":{{\"audit\":\"{}\",\"slow\":\"{}\"}}}}",
                        uptime_ms,
                        stats.store.collection_count,
                        stats.store.total_entities,
                        stats.system.pid,
                        journal_enabled,
                        journal_retention,
                        audit_desc.replace('\\', "\\\\").replace('"', "\\\""),
                        slow_desc.replace('\\', "\\\\").replace('"', "\\\""),
                    ),
                );
            } else {
                println!("uptime_ms:   {uptime_ms}");
                println!("collections: {}", stats.store.collection_count);
                println!("entities:    {}", stats.store.total_entities);
                println!("pid:         {}", stats.system.pid);
                println!("hostname:    {}", stats.system.hostname);
                println!("os/arch:     {}/{}", stats.system.os, stats.system.arch);
                println!(
                    "seqn_journal: {} (retention={journal_retention})",
                    if journal_enabled {
                        "enabled"
                    } else {
                        "disabled"
                    },
                );
                println!("audit_log:   {audit_desc}");
                println!("slow_log:    {slow_desc}");
            }
        }

        "inspect" => run_inspect_command(&result.flags, remaining),

        "mcp" => {
            let capability = reddb::mcp::capability::McpCapability::from_flags(
                flag_bool(&result.flags, "allow-write"),
                flag_bool(&result.flags, "allow-admin"),
            );
            let mcp_client_options =
                resolve_mcp_client_options(&result.flags).unwrap_or_else(|err| {
                    eprintln!("red mcp: {err}");
                    std::process::exit(1);
                });
            let url_embedded_target = mcp_client_options.map(|options| match options.target {
                reddb_wire::ConnectionTarget::Memory
                | reddb_wire::ConnectionTarget::Temporary
                | reddb_wire::ConnectionTarget::File { .. } => options.target,
                _ => std::process::exit(run_mcp_remote(options, capability)),
            });
            let runtime = match url_embedded_target {
                Some(reddb_wire::ConnectionTarget::Memory) => {
                    reddb::runtime::RedDBRuntime::memory_only().unwrap()
                }
                Some(reddb_wire::ConnectionTarget::File { path }) => {
                    reddb::runtime::RedDBRuntime::with_options(
                        reddb::api::RedDBOptions::persistent(&path),
                    )
                    .unwrap()
                }
                Some(reddb_wire::ConnectionTarget::Temporary) => {
                    reddb::runtime::RedDBRuntime::in_memory().unwrap()
                }
                None => match flag_nonempty(&result.flags, "path") {
                    Some(path) => reddb::runtime::RedDBRuntime::with_options(
                        reddb::api::RedDBOptions::persistent(&path),
                    )
                    .unwrap(),
                    None => reddb::runtime::RedDBRuntime::in_memory().unwrap(),
                },
                _ => unreachable!(),
            };
            if capability != reddb::mcp::capability::McpCapability::ReadOnly {
                eprintln!("[reddb] MCP session capability: {capability}");
            }
            let mut server =
                reddb::mcp::server::McpServer::new(runtime).with_capability(capability);
            server.run_stdio();
        }

        "acp" => {
            let runtime = match flag_nonempty(&result.flags, "path") {
                Some(path) => reddb::runtime::RedDBRuntime::with_options(
                    reddb::api::RedDBOptions::persistent(&path),
                )
                .unwrap(),
                None => reddb::runtime::RedDBRuntime::in_memory().unwrap(),
            };
            reddb::acp::server::AcpServer::new(runtime).run_stdio();
        }

        "auth" => {
            let json_mode = wants_json(&result.flags);
            let subcommand = result
                .positionals
                .first()
                .map(|s| s.as_str())
                .unwrap_or("help");
            let _rt = reddb::RedDBRuntime::in_memory().expect("failed to create runtime");
            let auth_store = std::sync::Arc::new(reddb::auth::store::AuthStore::new(
                reddb::auth::AuthConfig {
                    enabled: true,
                    ..Default::default()
                },
            ));

            match subcommand {
                "bootstrap" => {
                    let user =
                        flag_string(&result.flags, "user").unwrap_or_else(|| "admin".to_string());
                    let password = flag_string(&result.flags, "password").unwrap_or_else(|| {
                        fail_error(
                            "auth.bootstrap",
                            json_mode,
                            "--password is required for bootstrap",
                        )
                    });

                    let br = or_fail_error(
                        auth_store.bootstrap(&user, &password),
                        "auth.bootstrap",
                        json_mode,
                    );
                    if json_mode {
                        json_ok(
                            "auth.bootstrap",
                            &format!(
                                "{{\"username\":\"{}\",\"role\":\"{}\",\"api_key\":\"{}\",\"certificate\":{}}}",
                                json_escape(&br.user.username),
                                json_escape(br.user.role.as_str()),
                                json_escape(&br.api_key.key),
                                json_optional_string(br.certificate.as_deref()),
                            ),
                        );
                    } else {
                        println!(
                            "Admin user '{}' created (role: {})",
                            br.user.username,
                            br.user.role.as_str()
                        );
                        println!("API Key: {}", br.api_key.key);
                        if let Some(cert) = br.certificate {
                            println!(
                                "\nCERTIFICATE (save this — required to unseal the vault):\n  {cert}\n\nWithout this certificate, the vault cannot be decrypted after restart."
                            );
                        } else {
                            println!("\nSave this API key — it will not be shown again.");
                        }
                    }
                }
                _ => {
                    if json_mode {
                        json_ok(
                            "auth",
                            "{\"subcommands\":[\"bootstrap\",\"create-user\",\"list-users\",\"login\"],\"message\":\"use a subcommand, e.g. red auth bootstrap --password s3cret!\"}",
                        );
                    } else {
                        print!(concat!(
                            "Usage: red auth <subcommand>\n\n",
                            "Subcommands:\n",
                            "  bootstrap    Create the first admin user (only when no users exist)\n",
                            "  create-user  Create a new user (requires admin)\n",
                            "  list-users   List all users\n",
                            "  login        Login and get a session token\n\n",
                            "Examples:\n",
                            "  red auth bootstrap --password s3cret!\n",
                            "  red auth create-user --user alice --password pass --role write\n",
                        ));
                    }
                }
            }
        }

        "connect" => {
            let json_mode = wants_json(&result.flags);
            let addr = remaining
                .first()
                .cloned()
                .unwrap_or_else(|| "localhost:6380".to_string());
            let token = flag_string(&result.flags, "token");
            let verbose = flag_bool(&result.flags, "verbose");
            let one_shot_query = flag_string(&result.flags, "query");

            let rt = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .expect("tokio runtime");

            rt.block_on(async {
                let mut client = reddb::client::RedDBClient::connect(&addr, token)
                    .await
                    .unwrap_or_else(|e| {
                        fail_with(
                            "connect",
                            json_mode,
                            "",
                            &format!("Failed to connect to {addr}: {e}"),
                        )
                    });

                if let Some(query) = one_shot_query {
                    // One-shot mode: execute a single query and exit
                    let json = or_fail_error(client.query(&query).await, "connect", json_mode);
                    if json_mode {
                        json_ok("connect", &json);
                    } else {
                        println!(
                            "{}",
                            reddb_client::repl::display_reply(&query, json, verbose)
                        );
                    }
                } else {
                    // Interactive REPL -- JSON mode not applicable
                    reddb_client::repl::run_repl_with_verbosity(&mut client, verbose).await;
                }
            });
        }

        "dump" => {
            // red dump [--path file] [--collection NAME] [-o FILE]
            //
            // JSONL format: one `{"collection": "...", "fields": {...}}` per
            // line. A full dump also appends one encrypted vault-KV record
            // for secrets. `restore` reads the same format back. When
            // --collection is not provided, every collection in the database
            // is dumped.
            let json_mode = wants_json(&result.flags);
            let rt = or_fail_error(open_local_runtime(&result.flags), "dump", json_mode);
            let auth_store = or_fail_error(attach_cli_vault(&rt, false), "dump", json_mode);
            let store = rt.db().store();
            let mut targets: Vec<String> = match flag_nonempty(&result.flags, "collection") {
                Some(name) => {
                    let name =
                        reddb_engine::storage::system_collection_names::canonical_or_self(&name)
                            .to_string();
                    let mut names = vec![name];
                    if names.iter().all(|name| name != "red.config")
                        && store.get_collection("red.config").is_some()
                    {
                        names.push("red.config".to_string());
                    }
                    names
                }
                None => store.list_collections(),
            };
            targets.sort();
            targets.dedup();
            // Virtual system rows are rebuilt by the runtime, not writable imports.
            targets.retain(|name| {
                name == "red.config"
                    || name == "red.vault"
                    || (name != "red"
                        && !name.starts_with("red.")
                        && !name.starts_with("__red_schema_"))
            });
            let output_path = flag_nonempty(&result.flags, "output");

            let mut buf = String::new();
            let mut total_rows = 0usize;
            let mut secret_keys = 0usize;
            if let Some(auth_store) = auth_store.as_ref() {
                match auth_store.vault_kv_export_encrypted() {
                    Ok(Some(blob)) => {
                        let mut keys = auth_store.vault_kv_keys();
                        keys.sort();
                        secret_keys = keys.len();
                        let wrapper = reddb::json!({
                            "kind": "reddb.vault_kv.v1",
                            "encrypted": true,
                            "keys": keys,
                            "blob": blob,
                        });
                        buf.push_str(&wrapper.to_string_compact());
                        buf.push('\n');
                    }
                    Ok(None) => {}
                    Err(err) => fail_cmd_error("dump", json_mode, &err.to_string()),
                }
            }

            for collection in &targets {
                let Some(manager) = store.get_collection(collection) else {
                    continue;
                };
                if rt
                    .db()
                    .collection_contract(collection)
                    .is_some_and(|contract| {
                        contract.declared_model == reddb::catalog::CollectionModel::Vault
                    })
                {
                    let records = rt
                        .export_vault_collection_records(collection)
                        .unwrap_or_else(|error| {
                            eprintln!("dump error: {error}");
                            std::process::exit(1);
                        });
                    // A newly opened database declares an empty red.vault even
                    // when no vault pager exists. There is no secret to seal.
                    if records.is_empty() {
                        continue;
                    }
                    total_rows += records.len();
                    let exported = (|| -> Result<String, String> {
                        let pager = store
                            .pager()
                            .ok_or("vault dump requires persistent storage")?;
                        let vault = reddb::auth::vault::Vault::open(pager)
                            .map_err(|error| error.to_string())?;
                        let state = reddb::auth::vault::VaultState {
                            kv: HashMap::from([
                                ("collection".into(), collection.clone()),
                                ("format_version".into(), store.format_version().to_string()),
                                ("records".into(), reddb::json!(records).to_string_compact()),
                            ]),
                            ..Default::default()
                        };
                        vault
                            .seal_logical_export(&state)
                            .map_err(|error| error.to_string())
                    })()
                    .unwrap_or_else(|error| {
                        eprintln!("dump error: {error}");
                        std::process::exit(1);
                    });
                    let wrapper = reddb::json!({
                        "kind": "reddb.vault_entries.v1",
                        "encrypted": true,
                        "blob": exported,
                    });
                    buf.push_str(&wrapper.to_string_compact());
                    buf.push('\n');
                    continue;
                }
                // Config resolves repeated keys by newest entity id. Preserve
                // that insertion order when restore assigns fresh entity ids.
                let mut entities = manager.query_all(|_| true);
                entities.sort_unstable_by_key(|entity| entity.id.raw());
                for entity in entities {
                    let mut row_obj = reddb::json::Map::new();
                    if let reddb::storage::EntityData::Row(ref row) = entity.data {
                        for (name, value) in row.iter_fields() {
                            row_obj.insert(name.to_string(), value.to_json());
                        }
                    }
                    let fields = reddb::json::Value::Object(row_obj);
                    let wrapper = reddb::json!({
                        "collection": collection.as_str(),
                        "fields": fields,
                    });
                    buf.push_str(&wrapper.to_string_compact());
                    buf.push('\n');
                    total_rows += 1;
                }
            }

            match output_path {
                Some(path) => {
                    if let Err(e) = std::fs::write(&path, &buf) {
                        fail_with("dump", json_mode, "", &format!("write failed: {e}"));
                    }
                    if json_mode {
                        json_ok(
                            "dump",
                            &format!(
                                "{{\"path\":\"{path}\",\"rows\":{total_rows},\"collections\":{},\"secret_keys\":{secret_keys}}}",
                                targets.len(),
                            ),
                        );
                    } else {
                        println!(
                            "dumped {total_rows} rows from {} collection(s), {secret_keys} secret key(s) to {path}",
                            targets.len(),
                        );
                    }
                }
                None => {
                    print!("{buf}");
                    if json_mode {
                        json_ok(
                            "dump",
                            &format!(
                                "{{\"rows\":{total_rows},\"collections\":{},\"secret_keys\":{secret_keys}}}",
                                targets.len(),
                            ),
                        );
                    }
                }
            }
        }

        "restore" => {
            // red restore [--path file] -i FILE [--collection NAME]
            //
            // Reads JSONL produced by `red dump`. Each line has a `collection`
            // and a `fields` object — we rebuild an INSERT per row. The
            // --collection flag overrides the embedded collection name,
            // useful for renames or partial imports.
            let json_mode = wants_json(&result.flags);
            let Some(input_path) = flag_nonempty(&result.flags, "input") else {
                if json_mode {
                    json_error("restore", "--input / -i is required");
                }
                eprintln!("Usage: red restore -i FILE [--collection NAME] [--path DB]");
                std::process::exit(1);
            };
            let override_collection = flag_string(&result.flags, "collection");

            let input = std::fs::File::open(&input_path).unwrap_or_else(|e| {
                fail_with("restore", json_mode, "", &format!("read failed: {e}"))
            });
            let config_key_winners = std::fs::File::open(&input_path)
                .and_then(restored_config_key_winners)
                .unwrap_or_else(|error| {
                    fail_with("restore", json_mode, "", &format!("read failed: {error}"))
                });
            let rt = or_fail_error(open_local_runtime(&result.flags), "restore", json_mode);

            let mut restored = 0usize;
            let mut errors = 0usize;
            let mut restored_secret_keys = 0usize;
            let mut auth_store: Option<std::sync::Arc<reddb::auth::AuthStore>> = None;
            for (line_no, line) in restore_input_lines(input).enumerate() {
                let line = match line {
                    Ok(line) => line,
                    Err(error) => {
                        errors += 1;
                        eprintln!("line {}: read failed: {error}", line_no + 1);
                        break;
                    }
                };
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }
                let parsed: reddb::json::Value = match reddb::json::from_str(trimmed) {
                    Ok(v) => v,
                    Err(_) => {
                        errors += 1;
                        eprintln!("line {}: invalid JSON", line_no + 1);
                        continue;
                    }
                };
                let reddb::json::Value::Object(map) = &parsed else {
                    errors += 1;
                    continue;
                };
                match map.get("kind").and_then(|value| value.as_str()) {
                    Some("reddb.vault_entries.v1") => {
                        let imported = (|| -> Result<usize, String> {
                            if auth_store.is_none() {
                                auth_store = attach_cli_vault(&rt, true)?;
                            }
                            let blob = map
                                .get("blob")
                                .and_then(|value| value.as_str())
                                .ok_or("vault dump requires an encrypted blob")?;
                            // Authenticate the complete native records before passing them to
                            // the storage decoder, which expects trusted physical snapshots.
                            let state = reddb::auth::vault::Vault::unseal_logical_export(blob)
                                .map_err(|error| error.to_string())?;
                            let collection = state
                                .kv
                                .get("collection")
                                .ok_or("vault dump requires a collection")?;
                            if !restore_identifier_is_safe(collection) {
                                return Err("invalid vault collection identifier".into());
                            }
                            if override_collection
                                .as_deref()
                                .is_some_and(|name| name != collection)
                            {
                                return Err(
                                    "encrypted vault collections cannot be renamed during restore"
                                        .into(),
                                );
                            }
                            let format_version = state
                                .kv
                                .get("format_version")
                                .and_then(|version| version.parse::<u32>().ok())
                                .ok_or("invalid vault dump format version")?;
                            let records: reddb::json::Value = reddb::json::from_str(
                                state
                                    .kv
                                    .get("records")
                                    .ok_or("vault dump requires native records")?,
                            )
                            .map_err(|error| error.to_string())?;
                            let records = records
                                .as_array()
                                .ok_or("vault dump requires native records")?
                                .iter()
                                .map(|value| {
                                    value
                                        .as_str()
                                        .map(str::to_owned)
                                        .ok_or("invalid vault dump record")
                                })
                                .collect::<Result<Vec<_>, _>>()?;
                            rt.import_vault_collection_records(collection, &records, format_version)
                                .map_err(|error| error.to_string())
                        })();
                        match imported {
                            Ok(count) => restored += count,
                            Err(error) => {
                                errors += 1;
                                eprintln!("line {}: vault import failed: {error}", line_no + 1);
                            }
                        }
                        continue;
                    }
                    Some("reddb.vault_kv.v1") => {
                        let keys: Vec<String> = map
                            .get("keys")
                            .and_then(|value| value.as_array())
                            .map(|values| {
                                values
                                    .iter()
                                    .filter_map(|value| value.as_str().map(str::to_string))
                                    .collect()
                            })
                            .unwrap_or_default();
                        let Some(blob) = map.get("blob").and_then(|value| value.as_str()) else {
                            errors += 1;
                            eprintln!("line {}: missing vault export blob", line_no + 1);
                            continue;
                        };
                        if auth_store.is_none() {
                            match attach_cli_vault(&rt, true) {
                                Ok(store) => auth_store = store,
                                Err(err) => {
                                    errors += 1;
                                    eprintln!("line {}: {err}", line_no + 1);
                                    continue;
                                }
                            }
                        }
                        let Some(auth) = auth_store.as_ref() else {
                            errors += 1;
                            eprintln!("line {}: vault is unavailable", line_no + 1);
                            continue;
                        };
                        match reddb::auth::vault::Vault::unseal_logical_export(blob) {
                            Ok(state) => match auth.vault_kv_try_import(state.kv) {
                                Ok(count) => restored_secret_keys += count,
                                Err(err) => {
                                    errors += 1;
                                    eprintln!("line {}: vault import failed: {err}", line_no + 1);
                                }
                            },
                            Err(err) => {
                                errors += 1;
                                eprintln!(
                                    "line {}: vault import failed: {err}; importing false placeholders",
                                    line_no + 1
                                );
                                match auth.vault_kv_try_import_placeholders(&keys) {
                                    Ok(count) => restored_secret_keys += count,
                                    Err(placeholder_err) => eprintln!(
                                        "line {}: vault placeholder import failed: {placeholder_err}",
                                        line_no + 1
                                    ),
                                }
                            }
                        }
                        continue;
                    }
                    _ => {}
                }
                let embedded_collection = map
                    .get("collection")
                    .and_then(|v| v.as_str())
                    .map(str::to_string);
                let embedded_config = embedded_collection.as_deref().is_some_and(|name| {
                    reddb_engine::storage::system_collection_names::canonical_or_self(name)
                        == "red.config"
                });
                let coll = if embedded_config {
                    Some("red.config".to_string())
                } else {
                    override_collection.clone().or(embedded_collection)
                };
                let (Some(collection), Some(reddb::json::Value::Object(mut obj))) =
                    (coll, map.get("fields").cloned())
                else {
                    errors += 1;
                    continue;
                };
                match normalize_restored_config_key(&collection, &mut obj, &config_key_winners) {
                    Ok(true) => {}
                    Ok(false) => continue,
                    Err(error) => {
                        errors += 1;
                        eprintln!("line {}: {error}", line_no + 1);
                        continue;
                    }
                }
                if !restore_identifier_is_safe(&collection) {
                    errors += 1;
                    eprintln!("line {}: unsupported collection identifier", line_no + 1);
                    continue;
                }
                let mut cols = Vec::new();
                let mut values = Vec::new();
                let mut invalid = false;
                for (k, v) in &obj {
                    if !restore_identifier_is_safe(k) {
                        invalid = true;
                        break;
                    }
                    cols.push(k.clone());
                    match reddb::runtime::query_request::ParamValue::decode_json(v) {
                        Ok(value) => values.push(value.into()),
                        Err(err) => {
                            eprintln!("line {}: {err}", line_no + 1);
                            invalid = true;
                            break;
                        }
                    }
                }
                if invalid || cols.is_empty() {
                    errors += 1;
                    eprintln!(
                        "line {}: invalid fields or unsupported identifier",
                        line_no + 1
                    );
                    continue;
                }
                let insert = reddb_rql::ast::InsertQuery {
                    table: collection,
                    entity_type: reddb_rql::ast::InsertEntityType::Row,
                    columns: cols,
                    value_exprs: Vec::new(),
                    values: vec![values],
                    source: None,
                    on_conflict: None,
                    returning: None,
                    ttl_ms: None,
                    expires_at_ms: None,
                    with_metadata: Vec::new(),
                    auto_embed: None,
                    suppress_events: false,
                };
                match rt.execute_query_expr(reddb_rql::ast::QueryExpr::Insert(insert)) {
                    Ok(_) => restored += 1,
                    Err(e) => {
                        errors += 1;
                        eprintln!("line {}: {e}", line_no + 1);
                    }
                }
            }
            if let Err(err) = rt.checkpoint() {
                errors += 1;
                eprintln!("restore checkpoint failed: {err}");
            }

            if errors > 0 && json_mode {
                json_error(
                    "restore",
                    &format!(
                        "partial restore: {restored} rows, {restored_secret_keys} secret key(s), {errors} errors"
                    ),
                );
            }
            if json_mode {
                json_ok(
                    "restore",
                    &format!(
                        "{{\"restored\":{restored},\"secret_keys\":{restored_secret_keys},\"errors\":{errors}}}"
                    ),
                );
            } else {
                println!(
                    "restored {restored} rows, {restored_secret_keys} secret key(s) ({errors} errors)"
                );
            }
            if errors > 0 {
                std::process::exit(1);
            }
        }

        "pitr-list" => {
            // red pitr-list --snapshot-prefix DIR --wal-prefix DIR
            let json_mode = wants_json(&result.flags);
            let pitr = open_local_pitr(&result.flags);
            match pitr.list_restore_points() {
                Ok(points) if json_mode => {
                    let items: Vec<String> = points
                        .iter()
                        .map(|p| {
                            format!(
                                "{{\"snapshot_id\":{},\"snapshot_time\":{},\"wal_segments\":{},\"latest_recoverable_time\":{}}}",
                                p.snapshot_id, p.snapshot_time, p.wal_segment_count, p.latest_recoverable_time
                            )
                        })
                        .collect();
                    json_ok("pitr-list", &format!("[{}]", items.join(",")));
                }
                Ok(points) if points.is_empty() => println!("no restore points found"),
                Ok(points) => {
                    println!(
                        "{:<15} {:<24} {:<14} {:<24}",
                        "snapshot_id",
                        "snapshot_time (unix ms)",
                        "wal_segments",
                        "latest_recoverable_time"
                    );
                    for p in &points {
                        println!(
                            "{:<15} {:<24} {:<14} {:<24}",
                            p.snapshot_id,
                            p.snapshot_time,
                            p.wal_segment_count,
                            p.latest_recoverable_time
                        );
                    }
                }
                Err(err) => fail_cmd_error("pitr-list", json_mode, &err.to_string()),
            }
        }

        "pitr-restore" => {
            // red pitr-restore --target-time UNIX_MS --dest PATH
            //                  --snapshot-prefix DIR --wal-prefix DIR
            let json_mode = wants_json(&result.flags);
            let target_time: u64 = flag_parse(&result.flags, "target-time").unwrap_or(0);
            let Some(dest) = flag_nonempty(&result.flags, "dest") else {
                if json_mode {
                    json_error("pitr-restore", "--dest is required");
                }
                eprintln!(
                    "Usage: red pitr-restore --dest PATH --target-time MS \
                           --snapshot-prefix DIR --wal-prefix DIR"
                );
                std::process::exit(1);
            };
            let pitr = open_local_pitr(&result.flags);
            match pitr.restore_to(target_time, std::path::Path::new(&dest)) {
                Ok(res) if json_mode => json_ok(
                    "pitr-restore",
                    &format!(
                        "{{\"snapshot_used\":{},\"wal_segments_replayed\":{},\"records_applied\":{},\"recovered_to_lsn\":{},\"recovered_to_time\":{}}}",
                        res.snapshot_used,
                        res.wal_segments_replayed,
                        res.records_applied,
                        res.recovered_to_lsn,
                        res.recovered_to_time
                    ),
                ),
                Ok(res) => println!(
                    "restored to {} at lsn {} (snapshot {}, {} WAL segments, {} records applied)",
                    res.recovered_to_time,
                    res.recovered_to_lsn,
                    res.snapshot_used,
                    res.wal_segments_replayed,
                    res.records_applied,
                ),
                Err(err) => fail_cmd_error("pitr-restore", json_mode, &err.to_string()),
            }
        }

        "vcs" => run_vcs_command(&result.flags, remaining),
        "admin" => run_admin_command(&result.flags, remaining),
        "ui" => run_ui_command(&result.flags, remaining),

        _ => {
            if wants_json(&result.flags) {
                json_error("unknown", &format!("Unknown command: {cmd}"));
            }
            eprintln!("Unknown command: {cmd}");
            eprintln!();
            print!("{}", cli::commands::main_help_text());
            std::process::exit(1);
        }
    }
}

fn emit_version(flags: &HashMap<String, FlagValue>) {
    if wants_json(flags) {
        json_ok(
            "version",
            &format!("{{\"version\":\"{}\"}}", env!("CARGO_PKG_VERSION")),
        );
    } else {
        println!("reddb {}", env!("CARGO_PKG_VERSION"));
    }
}

fn run_server_command(
    command: &str,
    flags: &HashMap<String, FlagValue>,
    forced_role: Option<&str>,
) {
    let json_mode = wants_json(flags);
    let config = or_fail_error(build_server_config(flags, forced_role), command, json_mode);
    if json_mode {
        eprintln!("{}", server_command_json(command, &config));
    }
    if let Err(err) = run_server(config) {
        if json_mode {
            json_error(command, &err.to_string());
        }
        eprintln!("red {command}: {err}");
        std::process::exit(server_failure_exit_code(&err));
    }
}

fn open_local_pitr(flags: &HashMap<String, FlagValue>) -> reddb::storage::wal::PointInTimeRecovery {
    let snapshot_prefix =
        flag_string(flags, "snapshot-prefix").unwrap_or_else(|| "./data/snapshots".to_string());
    let wal_prefix =
        flag_string(flags, "wal-prefix").unwrap_or_else(|| "./data/wal-archive".to_string());
    let backend = std::sync::Arc::new(reddb::storage::backend::local::LocalBackend)
        as std::sync::Arc<dyn reddb::storage::backend::RemoteBackend>;
    reddb::storage::wal::PointInTimeRecovery::new(backend, snapshot_prefix, wal_prefix)
}

fn local_file_path(input: &str) -> &str {
    let path = input.strip_prefix("file://").unwrap_or(input);
    #[cfg(windows)]
    if let [b'/', drive, b':', b'/', ..] = path.as_bytes() {
        if drive.is_ascii_alphabetic() {
            return &path[1..];
        }
    }
    path
}

/// Canonicalize a `file://` URI (or a bare path) to an absolute
/// `file:///…` target. A relative path is resolved against the current
/// working directory and then lexically normalized (`.`/`..` segments
/// folded) — no filesystem access touches the target itself, so a missing
/// file canonicalizes fine and the engine surfaces the open error later.
///
/// Issue #1042 / PRD #1041 (ADR 0047). Only the local-file forms are
/// supported here — `file://./rel.rdb` and `file:///abs/x.rdb`; a
/// `file://host/path` authority form is treated as a path, since the
/// bridge serves local databases only.
fn canonicalize_file_uri(input: &str) -> Result<String, String> {
    use std::path::{Component, Path, PathBuf};

    let path_part = local_file_path(input);
    if path_part.is_empty() {
        return Err("file:// URI has no path".to_string());
    }

    let raw = Path::new(path_part);
    let absolute = if raw.has_root() {
        raw.to_path_buf()
    } else {
        let cwd = std::env::current_dir().map_err(|e| format!("resolve current directory: {e}"))?;
        cwd.join(raw)
    };

    // Lexical normalization: fold `.` and resolve `..` without touching the
    // filesystem, so canonicalization never depends on the target existing.
    let mut normalized = PathBuf::new();
    for component in absolute.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                normalized.pop();
            }
            other => normalized.push(other.as_os_str()),
        }
    }

    let rendered = normalized
        .to_str()
        .ok_or_else(|| "resolved path is not valid UTF-8".to_string())?;
    #[cfg(windows)]
    let rendered = rendered.replace('\\', "/");
    #[cfg(windows)]
    if !rendered.starts_with('/') {
        return Ok(format!("file:///{rendered}"));
    }
    Ok(format!("file://{rendered}"))
}

/// Open `url` in the platform default browser. Best-effort: a spawn
/// failure (no `xdg-open`, headless box) is returned so the caller can
/// fall back to printing the URL.
fn open_in_browser(url: &str) -> Result<(), String> {
    let (cmd, args): (&str, Vec<&str>) = if cfg!(target_os = "macos") {
        ("open", vec![url])
    } else if cfg!(target_os = "windows") {
        ("cmd", vec!["/C", "start", "", url])
    } else {
        ("xdg-open", vec![url])
    };
    std::process::Command::new(cmd)
        .args(args)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .map(|_| ())
        .map_err(|err| err.to_string())
}

/// What the `red ui` command fronts, resolved from the target URI.
enum UiBackend {
    /// `file://` / bare path — the embedded engine opened in-process.
    /// Boxed: `RedDBServer` is large and would otherwise make this enum's
    /// largest variant dominate its size (clippy `large_enum_variant`).
    Embedded(Box<reddb::server::RedDBServer>),
    /// `red://` / `reds://` — a remote RedWire-over-TCP/TLS endpoint.
    Remote(reddb::server::ui_bridge::RemoteRedwireTarget),
    /// `red+wss://` / `red+ws://` — browser connects directly; no relay.
    Direct { ws_url: String },
}

fn ui_handoff_wait_duration() -> Duration {
    env_string("RED_UI_HANDOFF_WAIT_MS")
        .and_then(|value| value.parse::<u64>().ok())
        .map(Duration::from_millis)
        .unwrap_or_else(|| Duration::from_secs(60))
}

async fn wait_for_ui_handoff(server: &reddb::server::ui_auth::HandoffServer) {
    let _ = tokio::time::timeout(ui_handoff_wait_duration(), async {
        while !server.is_consumed() {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await;
}

/// `red ui <uri> [--server] [--desktop] [--ui-dir DIR] [--port N]
/// [--tls-ca PEM] [--token TOKEN] [--no-browser]` — the spine of the red-ui integration
/// (issues #1042 / #1044 / #1046, PRD #1041, ADR 0051).
///
/// By default it prefers the installed desktop app: when the `redui://`
/// handler is registered it hands off via `xdg-open redui://?connect=<uri>`
/// (the URI canonicalized, carrying the target only — never a credential)
/// and exits. With no handler registered it falls back to the served browser
/// path and nudges the user to install the desktop app. `--server` forces the
/// browser path; `--desktop` forces the desktop deep link.
///
/// On the browser path: for a `file://` target it opens the embedded engine
/// from the file; for a `red://` / `reds://` target it fronts a remote
/// RedWire-over-TCP/TLS instance (e.g. a container). In both cases it stands
/// up a loopback RedWire-over-WS bridge that serves the UI bundle and the WS
/// endpoint the served page connects to, opens the browser at it, and tears
/// the bridge down cleanly on Ctrl-C.
fn emit_ui_handoff(json_mode: bool, with_auth: bool, deep_link: &str, canonical: &str) {
    if json_mode {
        let auth_field = if with_auth {
            "\"auth\":\"handoff\","
        } else {
            ""
        };
        json_ok(
            "ui",
            &format!(
                "{{\"dispatch\":\"desktop\",{auth_field}\"deep_link\":\"{}\",\"target\":\"{}\"}}",
                json_escape(deep_link),
                json_escape(canonical),
            ),
        );
    } else {
        println!("red ui: handing off to the desktop app\n  {deep_link}");
    }
}

fn run_ui_command(flags: &HashMap<String, FlagValue>, remaining: &[String]) {
    let json_mode = wants_json(flags);
    let token = flag_string(flags, "token")
        .or_else(|| env_string("RED_UI_TOKEN"))
        .filter(|value| !value.is_empty());

    let Some(uri) = remaining.first().cloned() else {
        let msg = "red ui requires a <uri> positional (e.g. file://./data.rdb)";
        if json_mode {
            json_error("ui", msg);
        }
        eprintln!("error: {msg}");
        eprintln!("Run 'red ui --help' for usage.");
        std::process::exit(1);
    };

    // Deep-link dispatch (issue #1046, ADR 0051): default prefers the native
    // desktop app via `redui://`, falling back to the browser bridge unless
    // `--server` or `--desktop` forces a path.
    let mode = reddb::server::ui_deeplink::DispatchMode::from_flags(
        flag_bool(flags, "server"),
        flag_bool(flags, "desktop"),
    );
    if mode != reddb::server::ui_deeplink::DispatchMode::Server {
        let cwd = or_fail_error(
            std::env::current_dir().map_err(|err| format!("resolve current directory: {err}")),
            "ui",
            json_mode,
        );
        let canonical = or_fail_error(
            reddb::server::ui_deeplink::canonicalize_target_uri(&uri, &cwd),
            "ui",
            json_mode,
        );
        let env = reddb::server::ui_deeplink::OsDeepLinkEnv;
        if let Some(token) = token.clone() {
            if reddb::server::ui_deeplink::DeepLinkEnv::handler_registered(&env) {
                let rt = current_thread_rt("tokio runtime").expect("tokio runtime");
                let handoff = rt.block_on(async {
                    let server = reddb::server::ui_auth::spawn_handoff_server(token)
                        .await
                        .map_err(|err| format!("start UI credential handoff: {err}"))?;
                    let handoff_url = server.handoff_url();
                    let deep_link = reddb::server::ui_deeplink::build_deep_link_with_handoff(
                        &canonical,
                        &handoff_url,
                    );
                    if let Err(err) =
                        reddb::server::ui_deeplink::DeepLinkEnv::open_url(&env, &deep_link)
                    {
                        server.shutdown().await;
                        return Err(err);
                    }
                    wait_for_ui_handoff(&server).await;
                    server.shutdown().await;
                    Ok::<_, String>(deep_link)
                });
                let deep_link = or_fail_error(
                    handoff.map_err(|err| format!("deep-link dispatch: {err}")),
                    "ui",
                    json_mode,
                );
                emit_ui_handoff(json_mode, true, &deep_link, &canonical);
                return;
            }
        }
        match reddb::server::ui_deeplink::dispatch(mode, &canonical, &env) {
            Ok(reddb::server::ui_deeplink::DispatchOutcome::HandedOff { deep_link }) => {
                emit_ui_handoff(json_mode, false, &deep_link, &canonical);
                return;
            }
            Ok(reddb::server::ui_deeplink::DispatchOutcome::DesktopNotInstalled) => fail_error(
                "ui",
                json_mode,
                "no redui:// handler registered; the desktop app is not installed. \
                 Install it from https://reddb.io/download, or run \
                 `red ui --server <uri>` to use the browser.",
            ),
            Ok(reddb::server::ui_deeplink::DispatchOutcome::ServeBrowser { upsell }) => {
                if upsell && !json_mode {
                    eprintln!(
                        "note: desktop app not installed — serving the browser UI. \
                         Install it from https://reddb.io/download for a faster native shell."
                    );
                }
            }
            Err(err) => fail_error("ui", json_mode, &format!("deep-link dispatch: {err}")),
        }
    }

    // Classify the target: `file://` / bare path → embedded engine;
    // `red://` / `reds://` → remote RedWire endpoint fronted by the bridge.
    let target = or_fail_error(
        reddb::server::ui_bridge::classify_ui_target(&uri),
        "ui",
        json_mode,
    );

    let (target_label, backend) = match target {
        reddb::server::ui_bridge::UiTarget::File => {
            let file_uri = or_fail_error(canonicalize_file_uri(&uri), "ui", json_mode);
            let db_path = local_file_path(&file_uri);
            let runtime = or_fail_error(
                reddb::RedDBRuntime::with_options(reddb::api::RedDBOptions::persistent(db_path))
                    .map_err(|err| format!("open {db_path}: {err}")),
                "ui",
                json_mode,
            );
            (
                file_uri,
                UiBackend::Embedded(Box::new(reddb::server::RedDBServer::new(runtime))),
            )
        }
        reddb::server::ui_bridge::UiTarget::Remote(spec) => {
            let ca_pem = flag_nonempty(flags, "tls-ca").map(|path| {
                or_fail_error(
                    std::fs::read(&path).map_err(|err| format!("read --tls-ca {path}: {err}")),
                    "ui",
                    json_mode,
                )
            });
            (
                uri.clone(),
                UiBackend::Remote(reddb::server::ui_bridge::RemoteRedwireTarget {
                    host: spec.host,
                    port: spec.port,
                    tls: spec.tls,
                    ca_pem,
                }),
            )
        }
        reddb::server::ui_bridge::UiTarget::Direct { ws_url } => {
            if token.is_some() {
                fail_error(
                    "ui",
                    json_mode,
                    "red ui --token cannot be injected for red+ws:// direct targets; \
                     use red:// or reds:// so the loopback bridge can hold the token",
                );
            }
            (uri.clone(), UiBackend::Direct { ws_url })
        }
    };

    let ui_dir = Some(match flag_nonempty(flags, "ui-dir") {
        Some(explicit) => PathBuf::from(explicit),
        None => {
            let cache_root = reddb::server::ui_bundle_resolver::reddb_user_cache_root()
                .unwrap_or_else(|_| std::env::temp_dir().join("reddb"));
            or_fail_error(
                reddb::server::ui_bundle_resolver::resolve_ui_bundle(
                    &cache_root,
                    &reddb::server::ui_bundle_resolver::HttpFetcher,
                )
                .map_err(|err| format!("fetch red-ui bundle: {err}")),
                "ui",
                json_mode,
            )
        }
    });
    let port = flag_parse(flags, "port").unwrap_or(0);
    let no_browser = flag_bool_or_env(flags, "no-browser", "RED_UI_NO_BROWSER");

    let auth_mode = reddb::server::ui_auth::UiAuthMode::resolve(token.is_some(), false);
    let config = reddb::server::ui_bridge::UiBridgeConfig {
        ui_dir,
        port,
        injected_token: token,
        auth_mode,
    };

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");

    rt.block_on(async move {
        let spawn_result = match backend {
            UiBackend::Embedded(server) => {
                reddb::server::ui_bridge::spawn_ui_bridge(*server, config).await
            }
            UiBackend::Remote(remote) => {
                reddb::server::ui_bridge::spawn_ui_bridge_remote(remote, config).await
            }
            UiBackend::Direct { ws_url } => {
                reddb::server::ui_bridge::spawn_direct_ui_server(ws_url, config).await
            }
        };
        let bridge = or_fail_error(
            spawn_result.map_err(|err| format!("start ui bridge: {err}")),
            "ui",
            json_mode,
        );

        let ui_url = bridge.ui_url();
        let ws_url = bridge.ws_url();
        if json_mode {
            json_ok(
                "ui",
                &format!(
                    "{{\"target\":\"{}\",\"ui_url\":\"{}\",\"ws_url\":\"{}\"}}",
                    json_escape(&target_label),
                    json_escape(&ui_url),
                    json_escape(&ws_url),
                ),
            );
        } else {
            println!("red ui: serving {target_label}");
            println!("  UI:      {ui_url}");
            println!("  RedWire: {ws_url}");
            println!("Press Ctrl-C to stop.");
        }

        if !no_browser {
            if let Err(err) = open_in_browser(&ui_url) {
                eprintln!("note: could not open browser ({err}); open {ui_url} manually");
            }
        }

        let _ = tokio::signal::ctrl_c().await;
        if !json_mode {
            println!("\nred ui: shutting down…");
        }
        bridge.shutdown().await;
    });
}

fn run_migrate_from_redis_command(flags: &HashMap<String, FlagValue>) -> i32 {
    let json_mode = wants_json(flags);
    let dry_run = flag_bool(flags, "dry-run");
    let phase = flag_nonempty(flags, "phase").unwrap_or_else(|| "dry-run".to_string());
    let namespace =
        flag_nonempty(flags, "namespace").unwrap_or_else(|| "redis-migration".to_string());
    let fail = |msg: &str, code: i32| {
        fail_status(
            "migrate-from-redis",
            json_mode,
            "migrate-from-redis: ",
            msg,
            code,
        )
    };

    if phase == "dual-write" {
        return fail(
            "red migrate-from-redis does not own the dual-write shadow phase; use the documented application-owned helper pattern in docs/legacy/guides/migrate-redis-to-blob-cache.md",
            2,
        );
    }
    if phase != "dry-run" {
        return fail(
            &format!(
                "unsupported migration phase '{phase}'; supported phases: dry-run, dual-write"
            ),
            2,
        );
    }
    if !dry_run {
        return fail(
            "only --dry-run is supported; dual-write must stay in the application-owned helper",
            2,
        );
    }
    let Some(redis_url) = flag_nonempty(flags, "redis-url") else {
        return fail(
            "--redis-url is required for migrate-from-redis --dry-run",
            2,
        );
    };
    if let Err(err) = validate_redis_tcp_connectivity(&redis_url) {
        return fail(&format!("Redis connectivity check failed: {err}"), 1);
    }
    if let Err(err) = open_local_runtime(flags) {
        return fail(&format!("RedDB connectivity check failed: {err}"), 1);
    }

    if json_mode {
        json_ok(
            "migrate-from-redis",
            &format!(
                "{{\"mode\":\"dry-run\",\"redis_reachable\":true,\"reddb_reachable\":true,\"namespace\":\"{}\",\"entries_scanned\":0,\"entries_written\":0,\"mismatch_count\":0}}",
                json_escape(&namespace)
            ),
        );
    } else {
        println!(
            "migrate-from-redis dry-run ok\nredis_reachable: true\nreddb_reachable: true\nnamespace: {namespace}\nentries_scanned: 0\nentries_written: 0\nmismatch_count: 0"
        );
    }
    0
}

fn run_paged_dir_op<R, E: std::fmt::Display>(
    cmd: &str,
    flags: &HashMap<String, FlagValue>,
    op: impl FnOnce(&std::path::Path, &std::path::Path) -> Result<R, E>,
    machine_json: impl FnOnce(&R) -> String,
    human: impl FnOnce(&R) -> String,
) -> i32 {
    let json_mode = wants_json(flags);
    let prefix = format!("{cmd}: ");
    let Some(source) = flag_nonempty(flags, "source") else {
        return fail_status(cmd, json_mode, &prefix, "--source is required", 1);
    };
    let Some(destination) = flag_nonempty(flags, "destination-dir") else {
        return fail_status(
            cmd,
            json_mode,
            &prefix,
            "--destination-dir is required and must not exist",
            1,
        );
    };
    match op(
        std::path::Path::new(&source),
        std::path::Path::new(&destination),
    ) {
        Ok(report) => {
            if json_mode {
                json_ok(cmd, &machine_json(&report));
            } else {
                println!("{}", human(&report));
            }
            0
        }
        Err(error) => fail_status(cmd, json_mode, &prefix, &error.to_string(), 1),
    }
}

fn run_compact_command(flags: &HashMap<String, FlagValue>) -> i32 {
    run_paged_dir_op(
        "compact",
        flags,
        reddb_server::storage::compact::compact_paged,
        |r| r.machine_json(),
        |r| {
            format!(
                "Compacted {} -> {} bytes; verified {} records across {} trees. Source preserved.",
                r.source_bytes, r.destination_bytes, r.records, r.trees
            )
        },
    )
}

fn run_recover_paged_wal_command(flags: &HashMap<String, FlagValue>) -> i32 {
    let reconcile = flag_bool(flags, "reconcile-legacy-runtime-catalogs");
    run_paged_dir_op(
        "recover-paged-wal",
        flags,
        |src, dst| {
            if reconcile {
                reddb_server::storage::compact::recover_paged_wal_reconciling_legacy_runtime_catalogs(
                    src, dst,
                )
            } else {
                reddb_server::storage::compact::recover_paged_wal(src, dst)
            }
        },
        |r| r.machine_json(),
        |r| {
            format!(
                "Replayed WAL on a preserved copy and verified {} records. Source preserved.",
                r.records
            )
        },
    )
}

fn scrub_findings_to_json(
    findings: &[reddb_server::storage::compact::PagedTreeFinding],
) -> Vec<reddb::json::Value> {
    findings
        .iter()
        .map(|finding| {
            reddb::json!({
                "collection": finding.collection.clone(),
                "tree": finding.tree.clone(),
                "root_page": finding.root_page,
                "reason": finding.reason.clone(),
            })
        })
        .collect()
}

fn print_scrub_findings(findings: &[reddb_server::storage::compact::PagedTreeFinding]) {
    for finding in findings {
        println!(
            "{} / {} (root {}): {}",
            finding.collection, finding.tree, finding.root_page, finding.reason
        );
    }
}

fn run_scrub_paged_trees_command(flags: &HashMap<String, FlagValue>) -> i32 {
    let json_mode = wants_json(flags);
    let Some(source) = flag_nonempty(flags, "source") else {
        return fail_status(
            "scrub-paged-trees",
            json_mode,
            "scrub-paged-trees: ",
            "--source is required",
            1,
        );
    };
    match reddb_server::storage::compact::scrub_paged_trees(std::path::Path::new(&source)) {
        Ok(report) => {
            if json_mode {
                let findings = scrub_findings_to_json(&report.findings);
                let value = reddb::json!({
                    "scope": "paged_trees_only",
                    "trees_verified": report.trees_verified,
                    "records_verified": report.records_verified,
                    "findings": findings,
                });
                json_ok("scrub-paged-trees", &value.to_string_compact());
            } else {
                println!(
                    "Tree-only diagnostic: {} trees and {} records verified; {} findings.",
                    report.trees_verified,
                    report.records_verified,
                    report.findings.len()
                );
                println!("Vault, physical assets, logical index correctness and replica state were not checked.");
                print_scrub_findings(&report.findings);
            }
            if report.findings.is_empty() {
                0
            } else {
                1
            }
        }
        Err(error) => fail_status(
            "scrub-paged-trees",
            json_mode,
            "scrub-paged-trees: ",
            &error.to_string(),
            1,
        ),
    }
}

fn run_scrub_paged_command(flags: &HashMap<String, FlagValue>) -> i32 {
    let json_mode = wants_json(flags);
    let Some(source) = flag_nonempty(flags, "source") else {
        return fail_status(
            "scrub-paged",
            json_mode,
            "scrub-paged: ",
            "--source is required",
            1,
        );
    };
    match reddb_server::storage::compact::scrub_paged(std::path::Path::new(&source)) {
        Ok(report) => {
            if json_mode {
                let findings = scrub_findings_to_json(&report.trees.findings);
                let value = reddb::json!({
                    "scope": "supported_offline_paged_layout",
                    "trees_verified": report.trees.trees_verified,
                    "records_verified": report.trees.records_verified,
                    "assets_verified": report.assets_verified,
                    "unclassified_pages": report.unclassified_pages,
                    "page_generation_freshness_verified": false,
                    "findings": findings,
                });
                json_ok("scrub-paged", &value.to_string_compact());
            } else {
                println!(
                    "Verified {} trees and {} records; {} findings. Auxiliary assets verified: {}; unclassified pages: {}.",
                    report.trees.trees_verified,
                    report.trees.records_verified,
                    report.trees.findings.len(),
                    report.assets_verified,
                    report.unclassified_pages
                );
                println!("Checksums do not establish that every page is the latest published generation.");
                print_scrub_findings(&report.trees.findings);
            }
            if report.trees.findings.is_empty()
                && report.assets_verified
                && report.unclassified_pages == 0
            {
                0
            } else {
                1
            }
        }
        Err(error) => fail_status(
            "scrub-paged",
            json_mode,
            "scrub-paged: ",
            &error.to_string(),
            1,
        ),
    }
}

fn run_salvage_paged_indexes_command(flags: &HashMap<String, FlagValue>) -> i32 {
    run_paged_dir_op(
        "salvage-paged-indexes",
        flags,
        reddb_server::storage::compact::salvage_paged_indexes,
        |r| r.machine_json(),
        |r| {
            format!(
                "Recovered verified trees into a new directory; {} secondary indexes were discarded for rebuilding. See salvage.json.",
                r.indexes.len()
            )
        },
    )
}

fn run_salvage_paged_collections_command(flags: &HashMap<String, FlagValue>) -> i32 {
    run_paged_dir_op(
        "salvage-paged-collections",
        flags,
        reddb_server::storage::compact::salvage_paged_collections,
        |r| r.machine_json(),
        |r| {
            format!(
                "Recovered verified collection records; {} collections had damaged pages. Lost record counts and identity high-water marks are unknown. The output is fenced read-only; export verified data into a new store. See salvage.json.",
                r.collections.len()
            )
        },
    )
}

fn run_salvage_command(flags: &HashMap<String, FlagValue>) -> i32 {
    let json_mode = wants_json(flags);
    let Some(source) = flag_nonempty(flags, "source") else {
        return fail_status(
            "salvage",
            json_mode,
            "salvage: ",
            "--source is required for salvage",
            2,
        );
    };
    let Some(destination) = flag_nonempty(flags, "destination") else {
        return fail_status(
            "salvage",
            json_mode,
            "salvage: ",
            "--destination is required for salvage",
            2,
        );
    };

    match reddb_file::salvage_embedded_store(&source, &destination) {
        Ok(report) => {
            if json_mode {
                match report.machine_json() {
                    Ok(data) => json_ok("salvage", &data),
                    Err(err) => json_error("salvage", &err.to_string()),
                }
            } else {
                println!("{}", report.human_summary());
            }
            0
        }
        Err(err) => fail_status("salvage", json_mode, "salvage: ", &err.to_string(), 1),
    }
}

fn run_migrate_pager_zone_command(flags: &HashMap<String, FlagValue>) -> i32 {
    let json_mode = wants_json(flags);
    let Some(path) = flag_nonempty(flags, "path") else {
        return fail_status(
            "migrate-pager-zone",
            json_mode,
            "migrate-pager-zone: ",
            "--path is required for migrate-pager-zone",
            2,
        );
    };

    match reddb::pager_zone_migration::migrate_to_zoned(std::path::Path::new(&path)) {
        Ok(report) => {
            if json_mode {
                let data_path = json_escape(&report.data_path.to_string_lossy());
                let backup_path = json_escape(&report.backup_path.to_string_lossy());
                json_ok(
                    "migrate-pager-zone",
                    &format!(
                        "{{\"data_path\":\"{data_path}\",\"backup_path\":\"{backup_path}\",\"removed_sidecars\":{},\"header_recovered_from_shadow\":{},\"manifest_recovered_from_shadow\":{}}}",
                        report.removed_sidecars.len(),
                        report.header_recovered_from_shadow,
                        report.manifest_recovered_from_shadow,
                    ),
                );
            } else {
                println!(
                    "migrated {} to the zoned .rdb format; rollback copy retained at {}",
                    report.data_path.display(),
                    report.backup_path.display()
                );
            }
            0
        }
        Err(err) => fail_status(
            "migrate-pager-zone",
            json_mode,
            "migrate-pager-zone: ",
            &err.to_string(),
            1,
        ),
    }
}

fn validate_redis_tcp_connectivity(redis_url: &str) -> Result<(), String> {
    let addr = redis_socket_addr(redis_url)?;
    let mut addrs = addr
        .to_socket_addrs()
        .map_err(|err| format!("resolve {addr}: {err}"))?;
    let Some(sockaddr) = addrs.next() else {
        return Err(format!("resolve {addr}: no addresses"));
    };
    std::net::TcpStream::connect_timeout(&sockaddr, Duration::from_secs(1))
        .map(|_| ())
        .map_err(|err| format!("connect {addr}: {err}"))
}

fn redis_socket_addr(redis_url: &str) -> Result<String, String> {
    let without_scheme = if let Some(rest) = redis_url.strip_prefix("redis://") {
        rest
    } else if redis_url.contains("://") {
        return Err("only redis:// URLs are supported for dry-run validation".to_string());
    } else {
        redis_url
    };
    let authority = without_scheme.split('/').next().unwrap_or_default();
    let host_port = authority.rsplit('@').next().unwrap_or_default();
    if host_port.is_empty() {
        return Err("missing Redis host".to_string());
    }
    if !host_port
        .rsplit(':')
        .next()
        .is_some_and(|port| !port.is_empty() && port.as_bytes().iter().all(|b| b.is_ascii_digit()))
    {
        return Err("Redis URL must include host:port".to_string());
    }
    Ok(host_port.to_string())
}

// ---------------------------------------------------------------------------
// VCS command implementation
// ---------------------------------------------------------------------------

fn run_vcs_command(flags: &HashMap<String, FlagValue>, remaining: &[String]) {
    let json_mode = wants_json(flags);
    let subcommand = remaining.first().map(|s| s.as_str()).unwrap_or("help");
    let args: Vec<&str> = remaining.iter().skip(1).map(|s| s.as_str()).collect();
    if subcommand == "impact" {
        match vcs_impact::run(flags, &args) {
            Ok(text) if json_mode => json_ok("vcs.impact", &text),
            Ok(text) => print!("{text}"),
            Err(error) => fail_with("vcs.impact", json_mode, "vcs impact error: ", &error),
        }
        return;
    }

    let rt = open_local_runtime(flags).unwrap_or_else(|err| fail_cmd_error("vcs", json_mode, &err));
    let connection_id = flag_parse(flags, "connection").unwrap_or(1);
    let author = reddb::application::Author {
        name: flag_string(flags, "author").unwrap_or_else(|| "reddb".to_string()),
        email: flag_string(flags, "email").unwrap_or_else(|| "reddb@localhost".to_string()),
    };
    let vcs = reddb::application::VcsUseCases::new(&rt);
    let ref_json = |name: &str, target: &str| {
        format!(
            "{{\"name\":\"{}\",\"target\":\"{}\"}}",
            json_escape(name),
            json_escape(target)
        )
    };
    let format_refs = |refs: Vec<reddb::application::Ref>| -> String {
        if json_mode {
            let items: Vec<String> = refs.iter().map(|r| ref_json(&r.name, &r.target)).collect();
            format!("[{}]", items.join(","))
        } else {
            refs.into_iter()
                .map(|r| format!("{}\t{}\n", r.name, r.target))
                .collect()
        }
    };

    let outcome: Result<String, String> = match subcommand {
        "commit" => {
            let message = flag_string(flags, "message")
                .or_else(|| args.first().map(|s| s.to_string()))
                .unwrap_or_else(|| "no message".to_string());
            vcs.commit(reddb::application::CreateCommitInput {
                connection_id,
                message,
                author,
                committer: None,
                amend: false,
                allow_empty: true,
            })
            .map(|c| {
                if json_mode {
                    let parents: Vec<String> = c
                        .parents
                        .iter()
                        .map(|p| format!("\"{}\"", json_escape(p)))
                        .collect();
                    format!(
                        "{{\"hash\":\"{}\",\"height\":{},\"parents\":[{}]}}",
                        json_escape(&c.hash),
                        c.height,
                        parents.join(",")
                    )
                } else {
                    format!("commit {}\nHeight {}\nMessage: {}\n", c.hash, c.height, c.message)
                }
            })
            .map_err(|e| e.to_string())
        }
        "branch" => match args.first() {
            None => Err("usage: red vcs branch <name> [--from ref]".to_string()),
            Some(name) => vcs
                .branch_create(reddb::application::CreateBranchInput {
                    name: name.to_string(),
                    from: flag_string(flags, "from"),
                    connection_id,
                })
                .map(|r| {
                    if json_mode {
                        ref_json(&r.name, &r.target)
                    } else {
                        format!("branch {} -> {}\n", r.name, r.target)
                    }
                })
                .map_err(|e| e.to_string()),
        },
        "branches" => vcs.branch_list().map(format_refs).map_err(|e| e.to_string()),
        "tag" => match args.first() {
            None => Err("usage: red vcs tag <name> [target]".to_string()),
            Some(name) => {
                let target = args
                    .get(1)
                    .map(|s| s.to_string())
                    .or_else(|| flag_string(flags, "from"))
                    .unwrap_or_else(|| "main".to_string());
                vcs.tag(reddb::application::CreateTagInput {
                    name: name.to_string(),
                    target,
                    annotation: None,
                })
                .map(|r| {
                    if json_mode {
                        ref_json(&r.name, &r.target)
                    } else {
                        format!("tag {} -> {}\n", r.name, r.target)
                    }
                })
                .map_err(|e| e.to_string())
            }
        },
        "tags" => vcs.tag_list().map(format_refs).map_err(|e| e.to_string()),
        "checkout" => match args.first() {
            None => Err("usage: red vcs checkout <branch|tag|commit>".to_string()),
            Some(target) => {
                let target = target.to_string();
                let kind = if target.len() == 64 && target.chars().all(|c| c.is_ascii_hexdigit()) {
                    reddb::application::CheckoutTarget::Commit(target)
                } else if target.starts_with("refs/tags/") {
                    reddb::application::CheckoutTarget::Tag(target)
                } else {
                    reddb::application::CheckoutTarget::Branch(target)
                };
                vcs.checkout(reddb::application::CheckoutInput {
                    connection_id,
                    target: kind,
                    force: false,
                })
                .map(|r| {
                    if json_mode {
                        format!("{{\"ref\":\"{}\"}}", json_escape(&r.name))
                    } else {
                        format!("switched to {}\n", r.name)
                    }
                })
                .map_err(|e| e.to_string())
            }
        },
        "merge" => match args
            .first()
            .map(|s| s.to_string())
            .or_else(|| flag_string(flags, "from"))
        {
            None => Err("usage: red vcs merge <branch>".to_string()),
            Some(from) => {
                let strategy = if flag_bool(flags, "ff-only") {
                    reddb::application::MergeStrategy::FastForwardOnly
                } else if flag_bool(flags, "no-ff") {
                    reddb::application::MergeStrategy::NoFastForward
                } else {
                    reddb::application::MergeStrategy::Auto
                };
                vcs.merge(reddb::application::MergeInput {
                    connection_id,
                    from,
                    opts: reddb::application::MergeOpts {
                        strategy,
                        message: flag_string(flags, "message"),
                        abort_on_conflict: false,
                    },
                    author,
                })
                .map(|outcome| {
                    if json_mode {
                        format!(
                            "{{\"fast_forward\":{},\"conflicts\":{},\"commit\":{}}}",
                            outcome.fast_forward,
                            outcome.conflicts.len(),
                            json_optional_string(
                                outcome.merge_commit.as_ref().map(|c| c.hash.as_str())
                            ),
                        )
                    } else if outcome.fast_forward {
                        "fast-forward\n".to_string()
                    } else {
                        format!(
                            "merged (non-ff)\ncommit {}\nmerge_state {}\n",
                            outcome
                                .merge_commit
                                .as_ref()
                                .map(|c| c.hash.as_str())
                                .unwrap_or("?"),
                            outcome.merge_state_id.as_deref().unwrap_or("?")
                        )
                    }
                })
                .map_err(|e| e.to_string())
            }
        },
        "log" => {
            let limit = flag_parse(flags, "limit").unwrap_or(20);
            vcs.log(reddb::application::LogInput {
                connection_id,
                range: reddb::application::LogRange {
                    to: flag_string(flags, "to").or_else(|| flag_string(flags, "branch")),
                    from: flag_string(flags, "from"),
                    limit: Some(limit),
                    skip: None,
                    no_merges: false,
                },
            })
            .map(|commits| {
                if json_mode {
                    let items: Vec<String> = commits
                        .iter()
                        .map(|c| {
                            format!(
                                "{{\"hash\":\"{}\",\"height\":{},\"message\":\"{}\",\"author\":\"{}\"}}",
                                json_escape(&c.hash),
                                c.height,
                                json_escape(&c.message),
                                json_escape(&c.author.name)
                            )
                        })
                        .collect();
                    format!("[{}]", items.join(","))
                } else {
                    commits
                        .into_iter()
                        .map(|c| {
                            format!(
                                "commit {}\nAuthor: {} <{}>\n\n    {}\n\n",
                                c.hash, c.author.name, c.author.email, c.message
                            )
                        })
                        .collect()
                }
            })
            .map_err(|e| e.to_string())
        }
        "status" => vcs
            .status(reddb::application::StatusInput { connection_id })
            .map(|s| {
                if json_mode {
                    format!(
                        "{{\"head_ref\":{},\"head_commit\":{},\"detached\":{}}}",
                        json_optional_string(s.head_ref.as_deref()),
                        json_optional_string(s.head_commit.as_deref()),
                        s.detached
                    )
                } else {
                    format!(
                        "On branch {}\nHead commit {}\n",
                        s.head_ref.as_deref().unwrap_or("(detached)"),
                        s.head_commit.as_deref().unwrap_or("(none)")
                    )
                }
            })
            .map_err(|e| e.to_string()),
        "lca" => match (args.first(), args.get(1)) {
            (Some(a), Some(b)) => vcs
                .lca(a, b)
                .map(|hash| {
                    if json_mode {
                        format!("{{\"lca\":{}}}", json_optional_string(hash.as_deref()))
                    } else {
                        hash.map(|h| format!("{h}\n"))
                            .unwrap_or_else(|| "(no common ancestor)\n".to_string())
                    }
                })
                .map_err(|e| e.to_string()),
            _ => Err("usage: red vcs lca <a> <b>".to_string()),
        },
        "resolve" => match args.first() {
            Some(spec) => vcs
                .resolve_commitish(spec)
                .map(|hash| {
                    if json_mode {
                        format!("{{\"hash\":\"{}\"}}", json_escape(&hash))
                    } else {
                        format!("{hash}\n")
                    }
                })
                .map_err(|e| e.to_string()),
            None => Err("usage: red vcs resolve <ref|hash|prefix>".to_string()),
        },
        "versioned" => {
            let action = args.first().copied().unwrap_or("list");
            match action {
                "list" => vcs
                    .list_versioned()
                    .map(|list| {
                        if json_mode {
                            let items: Vec<String> = list
                                .iter()
                                .map(|s| format!("\"{}\"", json_escape(s)))
                                .collect();
                            format!("[{}]", items.join(","))
                        } else if list.is_empty() {
                            "(no versioned collections)\n".to_string()
                        } else {
                            list.into_iter().map(|s| format!("{s}\n")).collect()
                        }
                    })
                    .map_err(|e| e.to_string()),
                "on" | "enable" | "add" | "off" | "disable" | "remove" => {
                    let enable = matches!(action, "on" | "enable" | "add");
                    let (usage_verb, text_verb) = if enable { ("on", "in") } else { ("off", "out") };
                    match args.get(1) {
                        None => Err(format!("usage: red vcs versioned {usage_verb} <collection>")),
                        Some(coll) => vcs
                            .set_versioned(coll, enable)
                            .map(|()| {
                                if json_mode {
                                    format!(
                                        "{{\"collection\":\"{}\",\"versioned\":{enable}}}",
                                        json_escape(coll)
                                    )
                                } else {
                                    format!("opted {text_verb}: {coll}\n")
                                }
                            })
                            .map_err(|e| e.to_string()),
                    }
                }
                "check" => match args.get(1) {
                    None => Err("usage: red vcs versioned check <collection>".to_string()),
                    Some(coll) => vcs
                        .is_versioned(coll)
                        .map(|b| {
                            if json_mode {
                                format!(
                                    "{{\"collection\":\"{}\",\"versioned\":{b}}}",
                                    json_escape(coll)
                                )
                            } else if b {
                                format!("{coll}: versioned\n")
                            } else {
                                format!("{coll}: NOT versioned\n")
                            }
                        })
                        .map_err(|e| e.to_string()),
                },
                _ => Err(format!(
                    "usage: red vcs versioned [list|on|off|check] <collection>\n\
                     got: {action}"
                )),
            }
        }
        "reset" => match args.first() {
            None => Err("usage: red vcs reset <ref|hash> [--mode soft|mixed|hard]".to_string()),
            Some(target) => {
                let mode_str = flag_string(flags, "mode").unwrap_or_else(|| "mixed".to_string());
                let mode = match mode_str.as_str() {
                    "soft" => reddb::application::ResetMode::Soft,
                    "hard" => reddb::application::ResetMode::Hard,
                    _ => reddb::application::ResetMode::Mixed,
                };
                vcs.reset(reddb::application::ResetInput {
                    connection_id,
                    target: target.to_string(),
                    mode,
                })
                .map(|()| {
                    if json_mode {
                        "{\"ok\":true}".to_string()
                    } else {
                        format!("reset ({mode_str}) to {target}\n")
                    }
                })
                .map_err(|e| e.to_string())
            }
        },
        _ => Err(format!(
            "Unknown vcs subcommand `{subcommand}`\n\n\
             Usage: red vcs <commit|branch|branches|tag|tags|checkout|merge|reset|log|status|lca|resolve|versioned|impact> [args] [flags]\n"
        )),
    };

    emit_vcs_result(&rt, subcommand, json_mode, outcome);
}

fn emit_vcs_result(
    rt: &reddb::RedDBRuntime,
    subcommand: &str,
    json_mode: bool,
    outcome: Result<String, String>,
) {
    checkpoint_local_runtime(rt);
    match outcome {
        Ok(text) if json_mode => json_ok(&format!("vcs.{subcommand}"), &text),
        Ok(text) => print!("{text}"),
        Err(err) => fail_with(
            &format!("vcs.{subcommand}"),
            json_mode,
            &format!("vcs {subcommand} error: "),
            &err,
        ),
    }
}

/// Identify the command name from raw args (first non-flag argument).
fn identify_command(args: &[String]) -> Option<String> {
    args.iter()
        .take_while(|arg| arg.as_str() != "--")
        .find(|arg| !arg.starts_with('-'))
        .cloned()
}

/// Build the completion tree for runtime tab-completion.
#[allow(clippy::type_complexity)]
fn build_completion_tree() -> Vec<(String, Vec<(String, Vec<String>)>)> {
    let leaf = |name: &str| (name.to_string(), vec![]);
    let mut tree: Vec<_> = [
        "server",
        "service",
        "replica",
        "query",
        "insert",
        "get",
        "delete",
        "tick",
        "migrate-from-redis",
        "migrate-pager-zone",
        "salvage",
        "compact",
        "recover-paged-wal",
        "scrub-paged-trees",
        "scrub-paged",
        "salvage-paged-indexes",
        "salvage-paged-collections",
        "health",
    ]
    .into_iter()
    .map(leaf)
    .collect();
    tree.push((
        "admin".to_string(),
        vec![
            (
                "collections".to_string(),
                ["list", "show", "stats", "drop", "truncate"]
                    .into_iter()
                    .map(str::to_string)
                    .collect(),
            ),
            ("indices".to_string(), vec!["list".to_string()]),
            ("policies".to_string(), vec!["list".to_string()]),
            ("query".to_string(), vec![]),
            ("cache".to_string(), vec![]),
        ],
    ));
    tree.extend(
        ["status", "mcp", "acp", "connect", "version"]
            .into_iter()
            .map(leaf),
    );
    tree
}

/// Extract the TCP port from a bind-address string (`0.0.0.0:5050`,
/// `[::]:5050`, `host:5050`). `None` for portless forms (unix sockets,
/// bare paths) — those can never collide on a TCP port.
fn bind_addr_port(addr: &str) -> Option<u16> {
    addr.rsplit(':').next().and_then(|p| p.parse::<u16>().ok())
}

fn build_server_config(
    flags: &HashMap<String, FlagValue>,
    forced_role: Option<&str>,
) -> Result<ServerCommandConfig, String> {
    let grpc_flag = flag_bool(flags, "grpc");
    let http_flag = flag_bool(flags, "http");
    let explicit_grpc_bind_from_flag = flag_nonempty(flags, "grpc-bind");
    let explicit_grpc_bind_from_env = env_string("REDDB_GRPC_BIND_ADDR");
    let explicit_grpc_bind = explicit_grpc_bind_from_flag
        .clone()
        .or_else(|| explicit_grpc_bind_from_env.clone());
    let explicit_http_bind_from_flag = flag_nonempty(flags, "http-bind");
    let explicit_http_bind_from_env = env_string("REDDB_HTTP_BIND_ADDR");
    let explicit_http_bind = explicit_http_bind_from_flag
        .clone()
        .or_else(|| explicit_http_bind_from_env.clone());
    let legacy_bind_from_flag = flag_nonempty(flags, "bind");
    let legacy_bind_from_env = (explicit_grpc_bind.is_none() && explicit_http_bind.is_none())
        .then(|| env_string("REDDB_BIND_ADDR"))
        .flatten();
    let legacy_bind = legacy_bind_from_flag
        .clone()
        .or_else(|| legacy_bind_from_env.clone());
    let explicit_wire_bind_from_flag = flag_nonempty(flags, "wire-bind");
    let explicit_wire_bind_from_env = env_string("REDDB_WIRE_BIND_ADDR");
    let mut wire_bind_addr = explicit_wire_bind_from_flag
        .clone()
        .or_else(|| explicit_wire_bind_from_env.clone());
    let wire_tls_bind_addr = flag_nonempty(flags, "wire-tls-bind");
    // Plaintext/TLS wire-port collision (follow-up to #1588, found via
    // reddb-io/rio-lair#255): suppress the env-derived plaintext default when
    // an explicit CLI `--wire-tls-bind` targets the same port; two explicit
    // flags on one port remain a hard error.
    if let (Some(tls_addr), Some(wire_addr)) = (&wire_tls_bind_addr, &wire_bind_addr) {
        let same_port = matches!(
            (bind_addr_port(tls_addr), bind_addr_port(wire_addr)),
            (Some(a), Some(b)) if a == b
        );
        if same_port {
            if explicit_wire_bind_from_flag.is_some() {
                return Err(format!(
                    "--wire-bind {wire_addr} and --wire-tls-bind {tls_addr} target the same port; pick distinct ports"
                ));
            }
            eprintln!(
                "warning: REDDB_WIRE_BIND_ADDR={wire_addr} targets the same port as --wire-tls-bind {tls_addr}; \
                 suppressing the plaintext wire listener (the TLS listener owns the port)"
            );
            wire_bind_addr = None;
        }
    }
    let pg_bind_addr = flag_nonempty(flags, "pg-bind");
    let router_bind_addr = if explicit_grpc_bind.is_none()
        && explicit_http_bind.is_none()
        && wire_bind_addr.is_none()
        && wire_tls_bind_addr.is_none()
        && pg_bind_addr.is_none()
        && !grpc_flag
        && !http_flag
    {
        Some(
            legacy_bind
                .clone()
                .unwrap_or_else(|| reddb::service_cli::DEFAULT_ROUTER_BIND_ADDR.to_string()),
        )
    } else {
        None
    };
    let should_resolve_grpc_http = grpc_flag
        || http_flag
        || explicit_grpc_bind.is_some()
        || explicit_http_bind.is_some()
        || legacy_bind.is_some();
    let (grpc_bind_addr, http_bind_addr) =
        if router_bind_addr.is_some() || !should_resolve_grpc_http {
            (None, None)
        } else {
            resolve_server_binds(flags)?
        };
    let legacy_bind_explicit = legacy_bind_from_flag.is_some() || legacy_bind_from_env.is_some();
    let grpc_bind_explicit = explicit_grpc_bind_from_flag.is_some()
        || explicit_grpc_bind_from_env.is_some()
        || (legacy_bind_explicit && grpc_bind_addr.is_some() && http_bind_addr.is_none());
    let http_bind_explicit = explicit_http_bind_from_flag.is_some()
        || explicit_http_bind_from_env.is_some()
        || (legacy_bind_explicit && http_bind_addr.is_some() && grpc_bind_addr.is_none());
    let path = resolve_server_path(flags).map(PathBuf::from);
    let bootstrap = resolve_operational_bootstrap(flags, forced_role)?;
    let storage_profile = bootstrap.storage_profile;
    let role = bootstrap.process_role;
    let no_auth =
        flag_bool(flags, "no-auth") || flag_bool(flags, "dev") || env_truthy("REDDB_NO_AUTH");
    validate_auth_bootstrap_env_for_cluster_shape(bootstrap.topology, storage_profile, no_auth)?;

    let telemetry = build_telemetry_config(flags, path.as_deref());
    let ws_allowed_origins = flag_trimmed(flags, "ws-allowed-origins")
        .or_else(|| flag_trimmed(flags, "ws-allowed-origin"))
        .or_else(|| env_string("REDDB_WS_ALLOWED_ORIGINS"))
        .or_else(|| env_string("RED_WS_ALLOWED_ORIGINS"))
        .map(|raw| reddb::service_cli::parse_ws_allowed_origins(&raw))
        .unwrap_or_default();

    let http_limits_cli = build_http_limits_cli_input(flags)?;
    let bootstrap = build_bootstrap_config(flags)?;

    Ok(ServerCommandConfig {
        path,
        router_bind_addr,
        router_bind_explicit: legacy_bind_explicit,
        grpc_bind_addr,
        grpc_bind_explicit,
        grpc_tls_bind_addr: env_trimmed("REDDB_GRPC_TLS_BIND"),
        grpc_tls_cert: env_trimmed("REDDB_GRPC_TLS_CERT").map(PathBuf::from),
        grpc_tls_key: env_trimmed("REDDB_GRPC_TLS_KEY").map(PathBuf::from),
        grpc_tls_client_ca: env_trimmed("REDDB_GRPC_TLS_CLIENT_CA").map(PathBuf::from),
        http_bind_addr,
        http_bind_explicit,
        http_tls_bind_addr: flag_or_env_trimmed(flags, "http-tls-bind", "REDDB_HTTP_TLS_BIND"),
        http_tls_cert: flag_or_env_trimmed(flags, "http-tls-cert", "REDDB_HTTP_TLS_CERT")
            .map(PathBuf::from),
        http_tls_key: flag_or_env_trimmed(flags, "http-tls-key", "REDDB_HTTP_TLS_KEY")
            .map(PathBuf::from),
        http_tls_client_ca: flag_or_env_trimmed(
            flags,
            "http-tls-client-ca",
            "REDDB_HTTP_TLS_CLIENT_CA",
        )
        .map(PathBuf::from),
        ws_allowed_origins,
        wire_bind_addr,
        wire_bind_explicit: explicit_wire_bind_from_flag.is_some()
            || explicit_wire_bind_from_env.is_some(),
        wire_tls_bind_addr,
        wire_tls_cert: flag_nonempty(flags, "wire-tls-cert").map(PathBuf::from),
        wire_tls_key: flag_nonempty(flags, "wire-tls-key").map(PathBuf::from),
        pg_bind_addr,
        create_if_missing: !flag_bool(flags, "no-create-if-missing"),
        bounded_disk_residency: flag_bool(flags, "bounded-disk-residency"),
        read_only: flag_bool(flags, "read-only"),
        role,
        primary_addr: flag_or_env(flags, "primary-addr", "REDDB_PRIMARY_ADDR"),
        storage_profile,
        auth: flag_bool_or_env(flags, "auth", "REDDB_AUTH"),
        require_auth: flag_bool_or_env(flags, "require-auth", "REDDB_REQUIRE_AUTH"),
        vault: flag_bool_or_env(flags, "vault", "REDDB_VAULT"),
        no_auth,
        workers: flag_parse(flags, "workers"),
        telemetry: Some(telemetry),
        http_limits_cli,
        ui: flag_bool(flags, "ui"),
        ui_dir: flag_nonempty(flags, "ui-dir").map(PathBuf::from),
        bootstrap,
    })
}

/// `RED_DATA_MISSING` (a must-exist boot found no store) exits with its own
/// status so an orchestrator can tell it apart from every other failure.
fn server_failure_exit_code(err: &str) -> i32 {
    use reddb::storage::existing_store::{MISSING_STORE_ERROR_CODE, MISSING_STORE_EXIT_CODE};
    if err.contains(MISSING_STORE_ERROR_CODE) {
        MISSING_STORE_EXIT_CODE
    } else {
        1
    }
}

fn validate_auth_bootstrap_env_for_cluster_shape(
    topology: reddb::operational_bootstrap::OperationalTopology,
    storage_profile: reddb::storage::StorageProfileSelection,
    no_auth: bool,
) -> Result<(), String> {
    let cluster_shape = topology == reddb::operational_bootstrap::OperationalTopology::Cluster
        || storage_profile.deploy_profile == reddb::storage::DeployProfile::Cluster;
    if no_auth || !cluster_shape {
        return Ok(());
    }

    let bootstrap_vars = [
        "REDDB_PRESET",
        "REDDB_BOOTSTRAP_PRESET",
        "REDDB_BOOTSTRAP_MANIFEST",
        "REDDB_USERNAME",
        "REDDB_USERNAME_FILE",
        "REDDB_PASSWORD",
        "REDDB_PASSWORD_FILE",
    ];
    if let Some(var) = bootstrap_vars.iter().find(|var| env_trimmed(var).is_some()) {
        return Err(format!(
            "{var} is not supported in cluster-shaped boots yet; cluster auth bootstrap needs a concrete writer/volume owner. Use --no-auth for anonymous cluster-shaped boot, or bootstrap auth after the cluster writer path exists."
        ));
    }

    Ok(())
}

fn build_bootstrap_config(flags: &HashMap<String, FlagValue>) -> Result<BootstrapConfig, String> {
    Ok(BootstrapConfig {
        preset: flag_or_env(flags, "bootstrap-preset", "REDDB_BOOTSTRAP_PRESET")
            .or_else(|| env_string("REDDB_PRESET")),
        manifest: flag_or_env(flags, "bootstrap-manifest", "REDDB_BOOTSTRAP_MANIFEST")
            .map(PathBuf::from),
        admin_username: flag_nonempty(flags, "bootstrap-admin"),
        admin_password: flag_or_file_secret(
            flags,
            "bootstrap-admin-password",
            "bootstrap-admin-password-file",
        )?,
        cloud_head_admin: flag_nonempty(flags, "cloud-head-admin"),
        cloud_head_admin_password: flag_or_file_secret(
            flags,
            "cloud-head-admin-password",
            "cloud-head-admin-password-file",
        )?,
        customer_admin: flag_nonempty(flags, "customer-admin"),
        customer_admin_password: flag_or_file_secret(
            flags,
            "customer-admin-password",
            "customer-admin-password-file",
        )?,
        cert_out: flag_or_env(flags, "bootstrap-cert-out", "REDDB_BOOTSTRAP_CERT_OUT")
            .map(PathBuf::from),
    })
}

fn flag_or_file_secret(
    flags: &HashMap<String, FlagValue>,
    value_flag: &str,
    file_flag: &str,
) -> Result<Option<String>, String> {
    match (
        flag_nonempty(flags, value_flag),
        flag_nonempty(flags, file_flag),
    ) {
        (Some(_), Some(_)) => Err(format!(
            "--{value_flag} and --{file_flag} cannot both be set"
        )),
        (Some(value), None) => Ok(Some(value)),
        (None, Some(path)) => {
            let value = std::fs::read_to_string(&path)
                .map_err(|err| format!("read --{file_flag} {path}: {err}"))?;
            let value = value.trim_end_matches(['\n', '\r']).to_string();
            if value.is_empty() {
                Err(format!("--{file_flag} {path} is empty"))
            } else {
                Ok(Some(value))
            }
        }
        (None, None) => Ok(None),
    }
}

fn resolve_storage_profile(
    flags: &HashMap<String, FlagValue>,
    role: &str,
) -> Result<reddb::storage::StorageProfileSelection, String> {
    let forced_role =
        matches!(role, "standalone" | "primary" | "replica" | "witness").then_some(role);
    Ok(resolve_operational_bootstrap_without_topology_env(flags, forced_role)?.storage_profile)
}

fn resolve_operational_bootstrap(
    flags: &HashMap<String, FlagValue>,
    forced_role: Option<&str>,
) -> Result<reddb::operational_bootstrap::OperationalBootstrapPlan, String> {
    let mut input = operational_bootstrap_input(flags, forced_role);
    input.topology = env_string("REDDB_TOPOLOGY");
    input.node_role = env_string("REDDB_NODE_ROLE");
    input.config_file_path = env_string("REDDB_CONFIG_FILE");
    reddb::operational_bootstrap::resolve_operational_bootstrap(input)
}

fn resolve_operational_bootstrap_without_topology_env(
    flags: &HashMap<String, FlagValue>,
    forced_role: Option<&str>,
) -> Result<reddb::operational_bootstrap::OperationalBootstrapPlan, String> {
    reddb::operational_bootstrap::resolve_operational_bootstrap(operational_bootstrap_input(
        flags,
        forced_role,
    ))
}

fn operational_bootstrap_input(
    flags: &HashMap<String, FlagValue>,
    forced_role: Option<&str>,
) -> reddb::operational_bootstrap::OperationalBootstrapInput {
    reddb::operational_bootstrap::OperationalBootstrapInput {
        forced_role: forced_role.map(str::to_string),
        role_flag: flag_nonempty(flags, "role"),
        topology: None,
        node_role: None,
        storage_preset: flag_or_env(flags, "storage-preset", "REDDB_STORAGE_PRESET"),
        storage_profile: flag_or_env(flags, "storage-profile", "REDDB_STORAGE_PROFILE")
            .or_else(|| env_string("REDDB_DEPLOY_PROFILE")),
        storage_packaging: flag_or_env(flags, "storage-packaging", "REDDB_STORAGE_PACKAGING"),
        replica_count: flag_or_env(flags, "replica-count", "REDDB_REPLICA_COUNT"),
        managed_backup: flag_bool_or_env(flags, "managed-backup", "REDDB_MANAGED_BACKUP"),
        wal_retention: flag_bool_or_env(flags, "wal-retention", "REDDB_WAL_RETENTION"),
        config_file_path: None,
    }
}

/// Read the HTTP admission/execution knobs from CLI flags and env vars,
/// validate each, and pack them into a `HttpLimitsCliInput` for
/// the resolver. Validation failures abort boot with a clear message
/// (acceptance: "Invalid input fails fast with a clear error").
fn build_http_limits_cli_input(
    flags: &HashMap<String, FlagValue>,
) -> Result<reddb::server::HttpLimitsCliInput, String> {
    use reddb::server::http_limits::{
        validate_execution_workers, validate_handler_timeout_ms, validate_max_handlers,
        validate_max_inflight_per_principal, validate_retry_after_secs,
    };

    fn parse_validated<T, V>(
        source: &str,
        raw: Option<String>,
        validate: &V,
    ) -> Result<Option<T>, String>
    where
        T: std::str::FromStr,
        T::Err: std::fmt::Display,
        V: Fn(T) -> Result<T, String>,
    {
        let Some(raw) = raw else {
            return Ok(None);
        };
        let parsed: T = raw
            .trim()
            .parse()
            .map_err(|err| format!("{source}: invalid integer `{raw}`: {err}"))?;
        validate(parsed)
            .map(Some)
            .map_err(|err| format!("{source}: {err}"))
    }

    fn parse_pair<T, V>(
        flags: &HashMap<String, FlagValue>,
        flag: &str,
        env: &str,
        validate: V,
    ) -> Result<(Option<T>, Option<T>), String>
    where
        T: std::str::FromStr,
        T::Err: std::fmt::Display,
        V: Fn(T) -> Result<T, String>,
    {
        let flag_source = format!("--{flag}");
        Ok((
            parse_validated(&flag_source, flag_nonempty(flags, flag), &validate)?,
            parse_validated(env, env_string(env), &validate)?,
        ))
    }

    let (max_handlers_flag, max_handlers_env) = parse_pair(
        flags,
        "http-max-handlers",
        "REDDB_HTTP_MAX_HANDLERS",
        validate_max_handlers,
    )?;
    let (execution_workers_flag, execution_workers_env) = parse_pair(
        flags,
        "http-execution-workers",
        "REDDB_HTTP_EXECUTION_WORKERS",
        validate_execution_workers,
    )?;
    let (handler_timeout_ms_flag, handler_timeout_ms_env) = parse_pair(
        flags,
        "http-handler-timeout-ms",
        "REDDB_HTTP_HANDLER_TIMEOUT_MS",
        validate_handler_timeout_ms,
    )?;
    let (retry_after_secs_flag, retry_after_secs_env) = parse_pair(
        flags,
        "http-retry-after-secs",
        "REDDB_HTTP_RETRY_AFTER_SECS",
        validate_retry_after_secs,
    )?;
    let (max_inflight_per_principal_flag, max_inflight_per_principal_env) = parse_pair(
        flags,
        "http-max-inflight-per-principal",
        "REDDB_HTTP_MAX_INFLIGHT_PER_PRINCIPAL",
        validate_max_inflight_per_principal,
    )?;

    Ok(reddb::server::HttpLimitsCliInput {
        max_handlers_flag,
        max_handlers_env,
        execution_workers_flag,
        execution_workers_env,
        handler_timeout_ms_flag,
        handler_timeout_ms_env,
        retry_after_secs_flag,
        retry_after_secs_env,
        max_inflight_per_principal_flag,
        max_inflight_per_principal_env,
    })
}

fn build_telemetry_config(
    flags: &HashMap<String, FlagValue>,
    db_path: Option<&std::path::Path>,
) -> reddb::telemetry::TelemetryConfig {
    let mut base = reddb::service_cli::default_telemetry_for_path(db_path);

    if let Some(dir) = flag_nonempty(flags, "log-dir") {
        base.log_dir = Some(PathBuf::from(dir));
        base.log_dir_explicit = true;
    }
    if flag_bool(flags, "no-log-file") {
        base.log_dir = None;
        base.log_file_disabled = true;
    }
    if let Some(level) = flag_nonempty(flags, "log-level") {
        base.level_filter = level;
        base.level_explicit = true;
    }
    if let Some(parsed) =
        flag_nonempty(flags, "log-format").and_then(|fmt| reddb::telemetry::LogFormat::parse(&fmt))
    {
        base.format = parsed;
        base.format_explicit = true;
    }
    if let Some(prefix) = flag_nonempty(flags, "log-file-prefix") {
        base.file_prefix = prefix;
        base.file_prefix_explicit = true;
    }
    if let Some(keep) = flag_parse(flags, "log-keep-days") {
        base.rotation_keep_days = keep;
        base.rotation_keep_days_explicit = true;
    }

    base
}

fn build_systemd_service_config(
    flags: &HashMap<String, FlagValue>,
) -> Result<SystemdServiceConfig, String> {
    let grpc_flag = flag_bool(flags, "grpc");
    let http_flag = flag_bool(flags, "http");
    let legacy_bind = flag_nonempty(flags, "bind");
    let explicit_grpc_bind = flag_nonempty(flags, "grpc-bind");
    let explicit_http_bind = flag_nonempty(flags, "http-bind");
    let router_bind_addr =
        if explicit_grpc_bind.is_none() && explicit_http_bind.is_none() && !grpc_flag && !http_flag
        {
            Some(
                legacy_bind
                    .unwrap_or_else(|| reddb::service_cli::DEFAULT_ROUTER_BIND_ADDR.to_string()),
            )
        } else {
            None
        };
    let (grpc_bind_addr, http_bind_addr) = if router_bind_addr.is_some() {
        (None, None)
    } else {
        resolve_server_binds(flags)?
    };
    let path_or = |key: &str, default: &str| {
        flag_nonempty(flags, key)
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from(default))
    };
    let str_or =
        |key: &str, default: &str| flag_nonempty(flags, key).unwrap_or_else(|| default.to_string());

    Ok(SystemdServiceConfig {
        service_name: str_or("service-name", "reddb"),
        binary_path: path_or("binary", "/usr/local/bin/red"),
        run_user: str_or("user", "reddb"),
        run_group: str_or("group", "reddb"),
        data_path: path_or("path", "/var/lib/reddb/data.rdb"),
        router_bind_addr,
        grpc_bind_addr,
        http_bind_addr,
    })
}

fn resolve_server_binds(
    flags: &HashMap<String, FlagValue>,
) -> Result<(Option<String>, Option<String>), String> {
    let grpc = flag_bool(flags, "grpc");
    let http = flag_bool(flags, "http");
    let mut grpc_bind = flag_or_env(flags, "grpc-bind", "REDDB_GRPC_BIND_ADDR");
    let mut http_bind = flag_or_env(flags, "http-bind", "REDDB_HTTP_BIND_ADDR");
    let legacy_bind = flag_nonempty(flags, "bind").or_else(|| {
        (grpc_bind.is_none() && http_bind.is_none())
            .then(|| env_string("REDDB_BIND_ADDR"))
            .flatten()
    });

    if legacy_bind.is_some() && (grpc_bind.is_some() || http_bind.is_some()) {
        return Err("use either --bind or the explicit --grpc-bind/--http-bind flags".to_string());
    }

    if let Some(bind_addr) = legacy_bind {
        match (grpc, http) {
            (true, true) => {
                return Err(
                    "--bind is ambiguous when both --grpc and --http are enabled; use --grpc-bind and --http-bind".to_string(),
                )
            }
            (false, true) => http_bind = Some(bind_addr),
            _ => grpc_bind = Some(bind_addr),
        }
    } else {
        if grpc {
            grpc_bind.get_or_insert_with(|| ServerTransport::Grpc.default_bind_addr().to_string());
        }
        if http {
            http_bind.get_or_insert_with(|| ServerTransport::Http.default_bind_addr().to_string());
        }
    }

    if grpc_bind.is_none() && http_bind.is_none() {
        grpc_bind = Some(ServerTransport::Grpc.default_bind_addr().to_string());
    }

    Ok((grpc_bind, http_bind))
}

fn select_transport(flags: &HashMap<String, FlagValue>) -> Result<ServerTransport, String> {
    match (flag_bool(flags, "grpc"), flag_bool(flags, "http")) {
        (true, true) => Err("use only one of --grpc or --http".to_string()),
        (false, true) => Ok(ServerTransport::Http),
        _ => Ok(ServerTransport::Grpc),
    }
}

fn flag_bool(flags: &HashMap<String, FlagValue>, name: &str) -> bool {
    flags.get(name).is_some_and(FlagValue::is_truthy)
}

fn flag_string(flags: &HashMap<String, FlagValue>, name: &str) -> Option<String> {
    flags.get(name).map(FlagValue::as_str_value)
}

fn flag_nonempty(flags: &HashMap<String, FlagValue>, name: &str) -> Option<String> {
    flag_string(flags, name).filter(|value| !value.is_empty())
}

fn flag_trimmed(flags: &HashMap<String, FlagValue>, name: &str) -> Option<String> {
    flag_string(flags, name).filter(|value| !value.trim().is_empty())
}

fn flag_parse<T: std::str::FromStr>(flags: &HashMap<String, FlagValue>, name: &str) -> Option<T> {
    flag_string(flags, name).and_then(|value| value.parse().ok())
}

fn admin_token_from_flags_or_env(flags: &HashMap<String, FlagValue>) -> Option<String> {
    flag_string(flags, "token")
        .or_else(|| reddb::utils::env_with_file_fallback("RED_ADMIN_TOKEN"))
        .filter(|token| !token.trim().is_empty())
}

fn env_string(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

fn env_trimmed(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .filter(|value| !value.trim().is_empty())
}

fn env_truthy(name: &str) -> bool {
    env_string(name).is_some_and(|value| {
        matches!(
            value.to_ascii_lowercase().as_str(),
            "1" | "true" | "yes" | "on"
        )
    })
}

fn flag_or_env(flags: &HashMap<String, FlagValue>, flag: &str, env: &str) -> Option<String> {
    flag_nonempty(flags, flag).or_else(|| env_string(env))
}

fn flag_or_env_trimmed(
    flags: &HashMap<String, FlagValue>,
    flag: &str,
    env: &str,
) -> Option<String> {
    flag_nonempty(flags, flag).or_else(|| env_trimmed(env))
}

fn flag_bool_or_env(flags: &HashMap<String, FlagValue>, flag: &str, env: &str) -> bool {
    flag_bool(flags, flag) || env_truthy(env)
}

fn resolve_server_path(flags: &HashMap<String, FlagValue>) -> Option<String> {
    let env_path = env_string("REDDB_DATA_PATH");
    match flag_nonempty(flags, "path") {
        Some(path) if path == "./data/reddb.rdb" => env_path.or(Some(path)),
        Some(path) => Some(path),
        None => env_path,
    }
}

fn json_optional_string(value: Option<&str>) -> String {
    match value {
        Some(value) => format!("\"{}\"", json_escape(value)),
        None => "null".to_string(),
    }
}

fn server_command_json(command: &str, config: &ServerCommandConfig) -> String {
    format!(
        "{{\"ok\":true,\"command\":\"{}\",\"data\":{{\"router_bind\":{},\"grpc_bind\":{},\"http_bind\":{},\"wire_bind\":{}}}}}",
        json_escape(command),
        json_optional_string(config.router_bind_addr.as_deref()),
        json_optional_string(config.grpc_bind_addr.as_deref()),
        json_optional_string(config.http_bind_addr.as_deref()),
        json_optional_string(config.wire_bind_addr.as_deref()),
    )
}

fn build_tick_payload(operations: Option<&str>, dry_run: bool) -> JsonValue {
    let mut fields = Vec::new();
    if let Some(operations) = operations {
        let operations = operations
            .split(',')
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(JsonValue::string)
            .collect::<Vec<_>>();
        if !operations.is_empty() {
            fields.push(("operations", JsonValue::array(operations)));
        }
    }
    fields.push(("dry_run", JsonValue::bool(dry_run)));
    JsonValue::object(fields)
}

// ---------------------------------------------------------------------------
// Inspect command implementation
// ---------------------------------------------------------------------------

/// `red inspect catalog --path <FILE> [--at <SEQ>]`
///
/// Loads the physical metadata for an on-disk database and prints the
/// catalog snapshot as JSON. With `--at <seq>` reads the journal
/// snapshot for that sequence; returns an explicit error when the
/// journal is unavailable. Substitutes the historical auto-written
/// `.meta.json` sidecar for tiers that no longer emit it.
fn run_inspect_command(flags: &HashMap<String, FlagValue>, remaining: &[String]) {
    let json_mode = wants_json(flags);
    if remaining.first().map(String::as_str).unwrap_or("") != "catalog" {
        fail_with(
            "inspect",
            json_mode,
            "",
            "Usage: red inspect catalog --path <FILE> [--at <SEQ>]",
        );
    }

    let Some(path) = flag_nonempty(flags, "path") else {
        fail_error(
            "inspect.catalog",
            json_mode,
            "inspect catalog requires --path <FILE>",
        );
    };

    let data_path = PathBuf::from(&path);
    let at_seq = or_fail_error(
        flag_nonempty(flags, "at")
            .map(|v| {
                v.parse::<u64>()
                    .map_err(|err| format!("--at must be a non-negative integer: {err}"))
            })
            .transpose(),
        "inspect.catalog",
        json_mode,
    );

    let metadata = match at_seq {
        Some(seq) => {
            let journal_path =
                reddb::PhysicalMetadataFile::metadata_journal_path_for(&data_path, seq);
            if !journal_path.exists() {
                fail_error(
                    "inspect.catalog",
                    json_mode,
                    &format!(
                        "catalog snapshot for seq={seq} not available (journal missing: {})",
                        journal_path.display()
                    ),
                );
            }
            or_fail_error(
                reddb::PhysicalMetadataFile::load_from_binary_path(&journal_path).map_err(|err| {
                    format!("failed to load journal {}: {err}", journal_path.display())
                }),
                "inspect.catalog",
                json_mode,
            )
        }
        None => or_fail_error(
            reddb::PhysicalMetadataFile::load_for_data_path(&data_path)
                .map_err(|err| format!("failed to load catalog for {path}: {err}")),
            "inspect.catalog",
            json_mode,
        ),
    };

    let pretty = metadata.to_json_value().to_string_pretty();
    if json_mode {
        json_ok("inspect.catalog", &pretty);
    } else {
        println!("{pretty}");
    }
}

// ---------------------------------------------------------------------------
// Admin command implementation
// ---------------------------------------------------------------------------

fn operator_http_client(
    bind: &str,
    token: Option<&str>,
) -> Result<(tokio::runtime::Runtime, HttpClient), String> {
    let runtime = current_thread_rt("failed to build async runtime")?;
    let base_url = if bind.contains("://") {
        bind.trim_end_matches('/').to_string()
    } else {
        format!("http://{}", bind.trim_end_matches('/'))
    };
    let mut options = HttpOptions::new(base_url);
    if let Some(token) = token {
        options = options.with_token(token);
    }
    let client = HttpClient::new(options).map_err(|err| err.to_string())?;
    Ok((runtime, client))
}

/// Operator HTTP handle that materialises on first request.
///
/// Usage errors, help text, and argument validation must all work with no
/// server reachable, so nothing is built at dispatch time; the runtime and
/// the driver handle appear when a command actually issues a request.
struct OperatorClient {
    bind: String,
    token: Option<String>,
    handle: OnceCell<(tokio::runtime::Runtime, HttpClient)>,
}

impl OperatorClient {
    fn new(bind: &str, token: Option<&str>) -> Self {
        Self {
            bind: bind.to_string(),
            token: token.map(ToString::to_string),
            handle: OnceCell::new(),
        }
    }

    /// Runtime + driver handle for `command`, built on first call.
    /// Terminates the process when the handle cannot be built at all.
    fn get(&self, command: &str, json_mode: bool) -> &(tokio::runtime::Runtime, HttpClient) {
        self.handle.get_or_init(|| {
            or_fail_error(
                operator_http_client(&self.bind, self.token.as_deref()),
                command,
                json_mode,
            )
        })
    }
}

fn run_admin_command(flags: &HashMap<String, FlagValue>, remaining: &[String]) {
    let json_mode = wants_json(flags);
    let bind = flag_string(flags, "bind").unwrap_or_else(|| "127.0.0.1:5000".to_string());
    let token = admin_token_from_flags_or_env(flags);
    let subcommand = remaining.first().map(String::as_str).unwrap_or("help");
    let args: Vec<&str> = remaining.iter().skip(1).map(String::as_str).collect();
    let client = OperatorClient::new(&bind, token.as_deref());

    match subcommand {
        "cache" => run_admin_cache_command(&client, json_mode, &args),
        "collections" => run_admin_collections_command(flags, &client, json_mode, &args),
        "indices" | "policies" => {
            run_admin_catalog_list_command(subcommand, flags, &client, json_mode, &args)
        }
        "query" => run_admin_query_command(flags, &client, json_mode, &args),
        _ => {
            if json_mode {
                json_ok(
                    "admin",
                    "{\"subcommands\":[\"cache\",\"collections\",\"indices\",\"policies\",\"query\"],\"message\":\"use a subcommand, e.g. red admin collections list\"}",
                );
            } else {
                print!(concat!(
                    "Usage: red admin <subcommand>\n\n",
                    "Subcommands:\n",
                    "  cache        Blob cache admin operations\n",
                    "  collections  Collection catalog queries via red.collections/red.columns/red.stats\n",
                    "  indices      Index catalog queries via red.indices\n",
                    "  policies     Policy catalog queries via red.policies\n",
                    "  query        Run a native SQL catalog query via /query\n\n",
                    "Flags:\n",
                    "  --bind <addr>   Server HTTP address (default: 127.0.0.1:5000, env: REDDB_BIND_ADDR)\n",
                    "  --token <tok>   Admin bearer token (env: RED_ADMIN_TOKEN)\n",
                    "  --json          JSON output\n",
                    "  --csv           CSV output for tabular commands\n",
                    "  --limit <n>     Limit rows for list/stats/query commands\n",
                    "  --no-color      Accepted for compatibility; admin output is never colored\n",
                ));
            }
        }
    }
}

fn run_admin_collections_command(
    flags: &HashMap<String, FlagValue>,
    client: &OperatorClient,
    json_mode: bool,
    args: &[&str],
) {
    let subcommand = args.first().copied().unwrap_or("help");
    let sub_args = args.get(1..).unwrap_or_default();
    let format = admin_output_format(flags, json_mode);

    match subcommand {
        "list" => {
            let mut filters = Vec::new();
            if !flag_bool(flags, "include-internal") {
                filters.push("internal = false".to_string());
            }
            if let Some(model) = flag_nonempty(flags, "type") {
                filters.push(format!("model = '{}'", sql_string_literal(&model)));
            }
            let mut sql = "SELECT * FROM red.collections".to_string();
            if !filters.is_empty() {
                sql.push_str(" WHERE ");
                sql.push_str(&filters.join(" AND "));
            }
            push_limit(&mut sql, flags);
            emit_admin_query_result("admin.collections.list", client, &sql, format, json_mode);
        }
        "show" => {
            let Some(name) = sub_args.first().copied().filter(|name| !name.is_empty()) else {
                admin_usage_error(
                    "admin.collections.show",
                    "collection name is required",
                    "usage: red admin collections show <name>",
                    json_mode,
                );
            };
            emit_admin_collection_show(client, name, format, json_mode);
        }
        "stats" => {
            let mut sql = "SELECT * FROM red.stats".to_string();
            if let Some(name) = sub_args.first().copied().filter(|name| !name.is_empty()) {
                sql.push_str(" WHERE collection = '");
                sql.push_str(&sql_string_literal(name));
                sql.push('\'');
            }
            push_limit(&mut sql, flags);
            emit_admin_query_result("admin.collections.stats", client, &sql, format, json_mode);
        }
        "drop" | "truncate" => {
            let command = format!("admin.collections.{subcommand}");
            // `drop` confirms interactively, so only it advertises --yes.
            let usage = if subcommand == "drop" {
                "usage: red admin collections drop <name> [--if-exists] [--yes] [--json]"
            } else {
                "usage: red admin collections truncate <name> [--if-exists] [--json]"
            };
            let Some(name) = sub_args.first().copied().filter(|name| !name.is_empty()) else {
                admin_usage_error(&command, "collection name is required", usage, json_mode);
            };
            if subcommand == "drop" && !flag_bool(flags, "yes") && !json_mode {
                eprint!("Drop collection '{name}'? This is irreversible. Type 'yes' to confirm: ");
                let mut answer = String::new();
                std::io::stdin().read_line(&mut answer).unwrap_or_default();
                if answer.trim() != "yes" {
                    eprintln!("Aborted.");
                    std::process::exit(1);
                }
            }
            let if_exists = if flag_bool(flags, "if-exists") {
                " IF EXISTS"
            } else {
                ""
            };
            let sql = format!(
                "{} COLLECTION{if_exists} {name}",
                subcommand.to_ascii_uppercase()
            );
            admin_execute_ddl_command(
                &command,
                client,
                &sql,
                name,
                if subcommand == "drop" {
                    "dropped"
                } else {
                    "truncated"
                },
                json_mode,
            );
        }
        _ => {
            if json_mode {
                json_ok(
                    "admin.collections",
                    "{\"subcommands\":[\"list\",\"show\",\"stats\",\"drop\",\"truncate\"]}",
                );
            } else {
                print!(concat!(
                    "Usage: red admin collections <list|show|stats|drop|truncate> [args]\n\n",
                    "Subcommands:\n",
                    "  list [--type table|queue|vector|document|timeseries|graph|kv] [--include-internal]\n",
                    "  show <name>\n",
                    "  stats [<name>]\n",
                    "  drop <name> [--if-exists] [--yes]\n",
                    "  truncate <name> [--if-exists]\n\n",
                    "Flags: --json --csv --limit <n> --no-color --bind <addr> --token <tok>\n",
                ));
            }
        }
    }
}

fn run_admin_catalog_list_command(
    group: &str,
    flags: &HashMap<String, FlagValue>,
    client: &OperatorClient,
    json_mode: bool,
    args: &[&str],
) {
    if args.first().copied().unwrap_or("help") != "list" {
        if json_mode {
            json_ok(&format!("admin.{group}"), "{\"subcommands\":[\"list\"]}");
        } else {
            println!("Usage: red admin {group} list [--collection <name>]");
            println!("Flags: --json --csv --limit <n> --no-color --bind <addr> --token <tok>");
        }
        return;
    }
    let mut sql = format!("SELECT * FROM red.{group}");
    if let Some(collection) = flag_nonempty(flags, "collection") {
        sql.push_str(" WHERE collection = '");
        sql.push_str(&sql_string_literal(&collection));
        sql.push('\'');
    }
    push_limit(&mut sql, flags);
    emit_admin_query_result(
        &format!("admin.{group}.list"),
        client,
        &sql,
        admin_output_format(flags, json_mode),
        json_mode,
    );
}

fn run_admin_query_command(
    flags: &HashMap<String, FlagValue>,
    client: &OperatorClient,
    json_mode: bool,
    args: &[&str],
) {
    let Some(sql) = args.first().copied().filter(|sql| !sql.is_empty()) else {
        admin_usage_error(
            "admin.query",
            "SQL argument is required",
            "usage: red admin query \"SELECT * FROM red.collections\"",
            json_mode,
        );
    };
    let mut sql = sql.to_string();
    push_limit(&mut sql, flags);
    emit_admin_query_result(
        "admin.query",
        client,
        &sql,
        admin_output_format(flags, json_mode),
        json_mode,
    );
}

fn admin_output_format(flags: &HashMap<String, FlagValue>, json_mode: bool) -> RowFormat {
    if json_mode {
        RowFormat::Json
    } else if flag_bool(flags, "csv") || flag_string(flags, "output").as_deref() == Some("csv") {
        RowFormat::Csv
    } else {
        RowFormat::Table
    }
}

fn admin_usage_error(command: &str, message: &str, usage: &str, json_mode: bool) -> ! {
    if json_mode {
        json_error(command, message);
    }
    eprintln!("error: {message}");
    eprintln!("{usage}");
    std::process::exit(1);
}

fn sql_string_literal(value: &str) -> String {
    value.replace('\'', "''")
}

fn push_limit(sql: &mut String, flags: &HashMap<String, FlagValue>) {
    let Some(limit) = flag_parse::<u64>(flags, "limit") else {
        return;
    };
    if !sql.to_ascii_lowercase().contains(" limit ") {
        sql.push_str(" LIMIT ");
        sql.push_str(&limit.to_string());
    }
}

fn emit_admin_query_result(
    command: &str,
    client: &OperatorClient,
    sql: &str,
    format: RowFormat,
    json_mode: bool,
) {
    let (runtime, http) = client.get(command, json_mode);
    let result = or_fail_error(runtime.block_on(http.query(sql)), command, json_mode);
    std::io::stdout()
        .write_all(&format_query_result(&result, format))
        .expect("write stdout");
}

fn emit_admin_collection_show(
    client: &OperatorClient,
    name: &str,
    format: RowFormat,
    json_mode: bool,
) {
    let (runtime, http) = client.get("admin.collections.show", json_mode);
    let escaped = sql_string_literal(name);
    let queries = [
        (
            "collection",
            format!("SELECT * FROM red.collections WHERE name = '{escaped}'"),
        ),
        (
            "schema",
            format!("SELECT * FROM red.columns WHERE collection = '{escaped}'"),
        ),
        (
            "indices",
            format!("SELECT * FROM red.indices WHERE collection = '{escaped}'"),
        ),
        (
            "policies",
            format!("SELECT * FROM red.policies WHERE collection = '{escaped}'"),
        ),
        (
            "stats",
            format!("SELECT * FROM red.stats WHERE collection = '{escaped}'"),
        ),
    ];
    let sections: Vec<_> = queries
        .into_iter()
        .map(|(label, sql)| {
            let result = or_fail_error(
                runtime.block_on(http.query(&sql)),
                "admin.collections.show",
                json_mode,
            );
            (label, result)
        })
        .collect();

    if format == RowFormat::Json {
        print!("{{");
        for (index, (label, result)) in sections.iter().enumerate() {
            if index > 0 {
                print!(",");
            }
            let rows = format_query_result(result, RowFormat::Json);
            print!(
                "{}:{}",
                JsonValue::string(*label).to_json_string(),
                String::from_utf8_lossy(&rows).trim_end()
            );
        }
        println!("}}");
        return;
    }

    if format == RowFormat::Csv {
        // Five tables share one CSV stream, so each section carries a leading
        // `section` column; without it the concatenated blocks are ambiguous.
        for (label, result) in sections {
            std::io::stdout()
                .write_all(&format_query_result(
                    &with_section_column(label, &result),
                    RowFormat::Csv,
                ))
                .expect("write stdout");
        }
        return;
    }

    println!("Collection: {name}");
    for (label, result) in sections {
        println!("\n{label}");
        std::io::stdout()
            .write_all(&format_query_result(&result, format))
            .expect("write stdout");
    }
}

/// Prepend a constant `section` column to every row of `result`.
fn with_section_column(section: &str, result: &QueryResult) -> QueryResult {
    // A non-empty column list suppresses the driver's own inference, so
    // inherit the inferred names here when the response carried none.
    let base: Vec<String> = if result.columns.is_empty() {
        result
            .rows
            .first()
            .map(|row| row.iter().map(|(key, _)| key.clone()).collect())
            .unwrap_or_default()
    } else {
        result.columns.clone()
    };
    let mut columns = Vec::with_capacity(base.len() + 1);
    columns.push("section".to_string());
    columns.extend(base);
    let rows = result
        .rows
        .iter()
        .map(|row| {
            let mut out = Vec::with_capacity(row.len() + 1);
            out.push((
                "section".to_string(),
                reddb_client::ValueOut::String(section.to_string()),
            ));
            out.extend(row.iter().cloned());
            out
        })
        .collect();
    QueryResult {
        statement: result.statement.clone(),
        affected: result.affected,
        columns,
        rows,
        notice: result.notice.clone(),
    }
}

fn admin_execute_ddl_command(
    command: &str,
    client: &OperatorClient,
    sql: &str,
    name: &str,
    verb: &str,
    json_mode: bool,
) {
    let (runtime, http) = client.get(command, json_mode);
    let result = or_fail_error(runtime.block_on(http.query(sql)), command, json_mode);
    if json_mode {
        println!(
            "{{\"ok\":true,\"command\":\"{command}\",\"collection\":\"{}\",\"affected_rows\":{}}}",
            json_escape(name),
            result.affected,
        );
    } else {
        println!(
            "Collection '{name}' {verb}. ({} rows affected)",
            result.affected
        );
    }
}

fn run_admin_cache_command(client: &OperatorClient, json_mode: bool, args: &[&str]) {
    let subcommand = args.first().copied().unwrap_or("help");
    let sub_args = args.get(1..).unwrap_or_default();
    let command = format!("admin.cache.{subcommand}");
    let find_arg = |name: &str| {
        sub_args
            .windows(2)
            .find(|pair| pair[0] == name)
            .map(|pair| pair[1])
    };
    // Text mode announces what happened before echoing the server body.
    let mut prelude: Option<String> = None;
    let result = match subcommand {
        "stats" => {
            let (runtime, http) = client.get(&command, json_mode);
            runtime.block_on(http.get_text("/admin/blob_cache/stats"))
        }
        "flush-namespace" => {
            let namespace = sub_args.first().copied().unwrap_or("");
            if namespace.is_empty() {
                admin_usage_error(
                    "admin.cache.flush-namespace",
                    "namespace argument is required",
                    "usage: red admin cache flush-namespace <namespace>",
                    json_mode,
                );
            }
            prelude = Some(format!("flushed namespace: {namespace}"));
            let body = JsonValue::object([("namespace", JsonValue::string(namespace))]);
            let (runtime, http) = client.get(&command, json_mode);
            runtime.block_on(http.post_json("/admin/blob_cache/flush_namespace", &body))
        }
        "sweep" => {
            let mut fields = Vec::new();
            for (flag, field) in [
                ("--limit-entries", "limit_entries"),
                ("--limit-millis", "limit_millis"),
            ] {
                if let Some(limit) = find_arg(flag).and_then(|v| v.parse::<u64>().ok()) {
                    fields.push((field, JsonValue::number(limit as f64)));
                }
            }
            prelude = Some("sweep complete".to_string());
            let (runtime, http) = client.get(&command, json_mode);
            runtime.block_on(http.post_json("/admin/blob_cache/sweep", &JsonValue::object(fields)))
        }
        "compare-and-set" => {
            const USAGE: &str =
                "usage: red admin cache compare-and-set --namespace NS --key KEY --new-version N --value FILE";
            let require = |flag: &str, msg: &str| {
                find_arg(flag).unwrap_or_else(|| admin_usage_error(&command, msg, USAGE, json_mode))
            };
            let namespace = require("--namespace", "--namespace is required");
            let key = require("--key", "--key is required");
            let new_version = find_arg("--new-version")
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or_else(|| {
                    admin_usage_error(
                        &command,
                        "--new-version (u64) is required",
                        USAGE,
                        json_mode,
                    )
                });
            let value_path = require("--value", "--value FILE is required");
            let bytes = or_fail_error(
                std::fs::read(value_path)
                    .map_err(|err| format!("failed to read {value_path}: {err}")),
                &command,
                json_mode,
            );
            let expected_version =
                find_arg("--expected-version").and_then(|v| v.parse::<u64>().ok());
            let (runtime, http) = client.get(&command, json_mode);
            runtime.block_on(http.blob_cache_compare_and_set(
                namespace,
                key,
                &bytes,
                new_version,
                expected_version,
            ))
        }
        _ => {
            if json_mode {
                json_ok(
                    "admin.cache",
                    "{\"subcommands\":[\"stats\",\"flush-namespace\",\"sweep\",\"compare-and-set\"]}",
                );
            } else {
                print!(concat!(
                    "Usage: red admin cache <subcommand>\n\n",
                    "Subcommands:\n",
                    "  stats                          GET /admin/blob_cache/stats\n",
                    "  flush-namespace <ns>           POST /admin/blob_cache/flush_namespace\n",
                    "  sweep [--limit-entries N]      POST /admin/blob_cache/sweep\n",
                    "        [--limit-millis N]\n",
                    "  compare-and-set                POST /admin/cache/compare-and-set\n",
                    "    --namespace ns --key k\n",
                    "    --new-version V --value <file>\n",
                    "    [--expected-version V]\n\n",
                    "Env vars:\n",
                    "  REDDB_BIND_ADDR   Server HTTP address (overrides --bind)\n",
                    "  RED_ADMIN_TOKEN   Admin bearer token (overrides --token)\n",
                ));
            }
            return;
        }
    };

    let body = or_fail_error(result, &command, json_mode);
    if json_mode {
        print!("{body}");
        return;
    }
    if let Some(prelude) = prelude {
        println!("{prelude}");
    }
    if subcommand == "stats" {
        print!("{}", format_cache_stats_pretty(&body));
    } else {
        println!("{body}");
    }
}

/// Aligned `Metric / Value` view of the blob-cache stats body.
///
/// Falls back to the raw body when the response is not a JSON object, so an
/// error page still reaches the operator verbatim.
fn format_cache_stats_pretty(body: &str) -> String {
    let fields: &[(&str, &str)] = &[
        ("hits", "Hits"),
        ("misses", "Misses"),
        ("insertions", "Insertions"),
        ("evictions", "Evictions"),
        ("expirations", "Expirations"),
        ("invalidations", "Invalidations"),
        ("namespace_flushes", "Namespace flushes"),
        ("version_mismatches", "Version mismatches"),
        ("entries", "Entries"),
        ("bytes_in_use", "L1 bytes in use"),
        ("l1_bytes_max", "L1 bytes max"),
        ("namespace_bytes_max", "Namespace bytes max"),
        ("l2_bytes_in_use", "L2 bytes in use"),
        ("l2_bytes_max", "L2 bytes max"),
        ("namespaces", "Namespaces"),
        ("max_namespaces", "Max namespaces"),
        ("l2_compression_ratio_observed", "L2 compression ratio"),
        ("l2_bytes_saved_total", "L2 bytes saved total"),
    ];
    let parsed: Option<reddb::json::Value> = reddb::json::from_str(body).ok();
    if let Some(obj) = parsed.as_ref().and_then(|v| v.as_object()) {
        let mut out = format!("{:<30} {}\n{}\n", "Metric", "Value", "-".repeat(50));
        for (key, label) in fields {
            if let Some(val) = obj.get(*key) {
                out.push_str(&format!("{label:<30} {val}\n"));
            }
        }
        out
    } else {
        format!("{body}\n")
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum DoctorSeverity {
    Ok,
    Warn,
    Crit,
}

impl DoctorSeverity {
    fn label(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Warn => "warn",
            Self::Crit => "crit",
        }
    }
    fn exit_code(self) -> i32 {
        match self {
            Self::Ok => 0,
            Self::Warn => 1,
            Self::Crit => 2,
        }
    }
}

struct DoctorCheck {
    name: &'static str,
    severity: DoctorSeverity,
    detail: String,
}

fn parse_prom_metric_matching(
    body: &str,
    metric_name: &str,
    label_needle: Option<&str>,
) -> Option<f64> {
    for line in body.lines() {
        if line.starts_with('#') || line.is_empty() {
            continue;
        }
        let head = line.split_whitespace().next()?;
        let name = head.split('{').next().unwrap_or(head);
        if name == metric_name && label_needle.is_none_or(|needle| head.contains(needle)) {
            return line.split_whitespace().last().and_then(|v| v.parse().ok());
        }
    }
    None
}

/// Pull a numeric metric line out of a Prometheus exposition body.
/// Returns the first match for `metric_name<labels?> <value>`.
fn parse_prom_metric(body: &str, metric_name: &str) -> Option<f64> {
    parse_prom_metric_matching(body, metric_name, None)
}

fn parse_prom_metric_with_label(
    body: &str,
    metric_name: &str,
    label_key: &str,
    label_value: &str,
) -> Option<f64> {
    let needle = format!("{label_key}=\"{label_value}\"");
    parse_prom_metric_matching(body, metric_name, Some(&needle))
}

/// Dispatcher for `red bootstrap`. Returns the process exit code.
fn run_bootstrap_command(flags: &HashMap<String, FlagValue>) -> i32 {
    use reddb::cli::bootstrap::{render_success, run, BootstrapArgs};

    let json_mode = wants_json(flags);
    let Some(path) = flag_nonempty(flags, "path").map(PathBuf::from) else {
        return fail_status(
            "bootstrap",
            json_mode,
            "error: ",
            "bootstrap requires --path <FILE>",
            2,
        );
    };

    let username = flag_nonempty(flags, "username")
        .or_else(|| std::env::var("REDDB_USERNAME").ok())
        .unwrap_or_default();

    let args = BootstrapArgs {
        path,
        vault: flag_bool(flags, "vault"),
        username,
        password: flag_nonempty(flags, "password"),
        password_stdin: flag_bool(flags, "password-stdin"),
        print_certificate: flag_bool(flags, "print-certificate"),
        json: json_mode,
    };

    match run(args) {
        Ok(outcome) => {
            let render_args = BootstrapArgs {
                path: PathBuf::new(),
                vault: true,
                username: outcome.username.clone(),
                password: None,
                password_stdin: false,
                print_certificate: flag_bool(flags, "print-certificate"),
                json: json_mode,
            };
            render_success(&outcome, &render_args);
            0
        }
        Err(err) => fail_status("bootstrap", json_mode, "bootstrap error: ", &err, 1),
    }
}

/// `red doctor`: hit /admin/status + /metrics against a running server,
/// evaluate operator thresholds, print a rollup, and exit 0/1/2.
fn run_doctor(result: &reddb::cli::schema::SchemaResult) -> i32 {
    let json_mode = wants_json(&result.flags);
    let bind = flag_string(&result.flags, "bind").unwrap_or_else(|| "127.0.0.1:5000".to_string());
    let token = admin_token_from_flags_or_env(&result.flags);

    let flag_f64 = |key: &str, default: f64| flag_parse(&result.flags, key).unwrap_or(default);
    let backup_warn = flag_f64("backup-age-warn-secs", 600.0);
    let backup_crit = flag_f64("backup-age-crit-secs", 3600.0);
    let wal_warn = flag_f64("wal-lag-warn", 1000.0);
    let wal_crit = flag_f64("wal-lag-crit", 10000.0);

    let mut checks: Vec<DoctorCheck> = Vec::new();
    let mut push = |name: &'static str, severity: DoctorSeverity, detail: String| {
        checks.push(DoctorCheck {
            name,
            severity,
            detail,
        });
    };
    let threshold = |val: f64, warn: f64, crit: f64| {
        if val >= crit {
            DoctorSeverity::Crit
        } else if val >= warn {
            DoctorSeverity::Warn
        } else {
            DoctorSeverity::Ok
        }
    };
    let driver = operator_http_client(&bind, token.as_deref());

    // 1) Server reachability via /metrics.
    let metrics = match &driver {
        Ok((runtime, client)) => match runtime.block_on(client.get_text_with_status("/metrics")) {
            Ok((200, body)) => Some(body),
            Ok((status, _)) => {
                push(
                    "reachability",
                    DoctorSeverity::Crit,
                    format!("GET /metrics returned HTTP {status} (token mismatch or service down)"),
                );
                None
            }
            Err(err) => {
                push(
                    "reachability",
                    DoctorSeverity::Crit,
                    format!("connect to {bind} failed: {err}"),
                );
                None
            }
        },
        Err(err) => {
            push(
                "reachability",
                DoctorSeverity::Crit,
                format!("connect to {bind} failed: {err}"),
            );
            None
        }
    };

    // 2) /admin/status JSON.
    let status_json = driver.as_ref().ok().and_then(|(runtime, client)| {
        runtime
            .block_on(client.get_text_with_status("/admin/status"))
            .ok()
            .filter(|(status, _)| *status == 200)
            .and_then(|(_, body)| {
                reddb::serde_json::from_str::<reddb::serde_json::Value>(&body).ok()
            })
    });
    if status_json.is_none() {
        push(
            "admin_status",
            DoctorSeverity::Warn,
            "GET /admin/status not parseable; downstream checks rely on /metrics only".to_string(),
        );
    }

    // 3) Backup age, 4) WAL archive lag, 8) Normal-KV counters.
    if let Some(body) = &metrics {
        if let Some(age) = parse_prom_metric(body, "reddb_backup_age_seconds") {
            push(
                "backup_age",
                threshold(age, backup_warn, backup_crit),
                format!("{age:.0}s since last successful backup (warn={backup_warn}s crit={backup_crit}s)"),
            );
        } else {
            push(
                "backup_age",
                DoctorSeverity::Warn,
                "no successful backup recorded yet (reddb_backup_age_seconds absent)".to_string(),
            );
        }
        if let Some(lag) = parse_prom_metric(body, "reddb_wal_archive_lag_records") {
            push(
                "wal_archive_lag",
                threshold(lag, wal_warn, wal_crit),
                format!(
                    "{lag:.0} records between current LSN and last archived (warn={wal_warn} crit={wal_crit})"
                ),
            );
        }
    }

    // 5) Writer lease state, 6) Replica apply health, 7) Read-only flag.
    if let Some(json) = &status_json {
        if let Some(lease) = json.get("writer_lease").and_then(|v| v.as_str()) {
            let sev = if lease == "not_held" {
                DoctorSeverity::Crit
            } else {
                DoctorSeverity::Ok
            };
            push("writer_lease", sev, format!("lease state: {lease}"));
        }
        if let Some(health) = json
            .get("replica")
            .and_then(|v| v.get("apply_health"))
            .and_then(|v| v.as_str())
        {
            let sev = match health {
                "ok" | "healthy" | "connecting" => DoctorSeverity::Ok,
                "stalled_gap" | "divergence" => DoctorSeverity::Crit,
                _ => DoctorSeverity::Warn,
            };
            push(
                "replica_apply_health",
                sev,
                format!("replica apply state: {health}"),
            );
        }
        if json.get("read_only").and_then(|v| v.as_bool()) == Some(true) {
            push(
                "read_only",
                DoctorSeverity::Warn,
                "instance is read-only; writes will be rejected".to_string(),
            );
        }
    }

    // 8) Normal-KV operation counters.
    if let Some(body) = &metrics {
        let kv = |verb: &str| {
            parse_prom_metric_with_label(body, "reddb_kv_ops_total", "verb", verb).unwrap_or(0.0)
        };
        let puts = kv("put");
        let gets = kv("get");
        let deletes = kv("delete");
        let incrs = kv("incr");
        let watch_active = parse_prom_metric(body, "reddb_kv_watch_streams_active").unwrap_or(0.0);
        let watch_drops = parse_prom_metric(body, "reddb_kv_watch_drops_total").unwrap_or(0.0);
        push(
            "kv_stats",
            DoctorSeverity::Ok,
            format!(
                "puts={puts:.0} gets={gets:.0} deletes={deletes:.0} incrs={incrs:.0} watch_active={watch_active:.0} watch_drops={watch_drops:.0}"
            ),
        );
    }

    let worst = checks
        .iter()
        .map(|c| c.severity)
        .max()
        .unwrap_or(DoctorSeverity::Ok);

    if json_mode {
        let items: Vec<String> = checks
            .iter()
            .map(|c| {
                format!(
                    "{{\"name\":\"{}\",\"severity\":\"{}\",\"detail\":\"{}\"}}",
                    json_escape(c.name),
                    c.severity.label(),
                    json_escape(&c.detail)
                )
            })
            .collect();
        json_ok(
            "doctor",
            &format!(
                "{{\"checks\":[{}],\"worst\":\"{}\"}}",
                items.join(","),
                worst.label()
            ),
        );
    } else {
        for c in &checks {
            let icon = match c.severity {
                DoctorSeverity::Ok => "[ok]  ",
                DoctorSeverity::Warn => "[warn]",
                DoctorSeverity::Crit => "[crit]",
            };
            println!("{icon} {} — {}", c.name, c.detail);
        }
        println!("\nworst: {}", worst.label());
    }
    worst.exit_code()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::io::{self, Read, Write};
    use std::net::TcpListener;
    use std::sync::{mpsc, Mutex, OnceLock};
    use std::thread;

    const BIND_ENVS: &[&str] = &[
        "REDDB_BIND_ADDR",
        "REDDB_GRPC_BIND_ADDR",
        "REDDB_HTTP_BIND_ADDR",
        "REDDB_WIRE_BIND_ADDR",
        "REDDB_DATA_PATH",
        "REDDB_VAULT",
    ];
    const STORAGE_ENVS: &[&str] = &[
        "REDDB_STORAGE_PRESET",
        "REDDB_STORAGE_PROFILE",
        "REDDB_DEPLOY_PROFILE",
        "REDDB_STORAGE_PACKAGING",
        "REDDB_REPLICA_COUNT",
        "REDDB_MANAGED_BACKUP",
        "REDDB_WAL_RETENTION",
        "REDDB_TOPOLOGY",
        "REDDB_NODE_ROLE",
        "REDDB_PRIMARY_ADDR",
        "REDDB_CONFIG_FILE",
    ];
    const AUTH_BOOTSTRAP_ENVS: &[&str] = &[
        "REDDB_AUTH",
        "REDDB_REQUIRE_AUTH",
        "REDDB_VAULT",
        "REDDB_PRESET",
        "REDDB_BOOTSTRAP_PRESET",
        "REDDB_BOOTSTRAP_MANIFEST",
        "REDDB_USERNAME",
        "REDDB_USERNAME_FILE",
        "REDDB_PASSWORD",
        "REDDB_PASSWORD_FILE",
        "REDDB_WS_ALLOWED_ORIGINS",
        "RED_WS_ALLOWED_ORIGINS",
    ];
    const HTTP_LIMIT_ENVS: &[&str] = &[
        "REDDB_HTTP_MAX_HANDLERS",
        "REDDB_HTTP_EXECUTION_WORKERS",
        "REDDB_HTTP_HANDLER_TIMEOUT_MS",
        "REDDB_HTTP_RETRY_AFTER_SECS",
        "REDDB_HTTP_MAX_INFLIGHT_PER_PRINCIPAL",
    ];

    fn bool_flag(value: bool) -> FlagValue {
        FlagValue::Bool(value)
    }

    fn str_flag(value: &str) -> FlagValue {
        FlagValue::Str(value.to_string())
    }

    fn flags_of(entries: &[(&str, FlagValue)]) -> HashMap<String, FlagValue> {
        entries
            .iter()
            .map(|(k, v)| ((*k).to_string(), v.clone()))
            .collect()
    }

    fn parse_cmd(cmd: &str, raw: &[&str]) -> cli::schema::SchemaResult {
        let args: Vec<String> = raw.iter().map(|s| (*s).to_string()).collect();
        let tokens = cli::token::tokenize(&args);
        let parser = cli::schema::SchemaParser::new(cli::commands::flags_for_command(Some(cmd)));
        let result = parser.parse(&tokens);
        assert!(result.errors.is_empty(), "{:?}", result.errors);
        result
    }

    fn env_lock() -> &'static Mutex<()> {
        static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
        LOCK.get_or_init(|| Mutex::new(()))
    }

    struct EnvGuard {
        saved: Vec<(&'static str, Option<String>)>,
    }

    impl EnvGuard {
        fn set(vars: &[(&'static str, &str)]) -> Self {
            let mut dedup = BTreeMap::new();
            for (key, value) in vars {
                dedup.insert(*key, *value);
            }
            let saved = dedup
                .into_iter()
                .map(|(key, value)| {
                    let prev = std::env::var(key).ok();
                    unsafe { std::env::set_var(key, value) };
                    (key, prev)
                })
                .collect();
            Self { saved }
        }

        fn clear(keys: &[&'static str]) -> Self {
            let mut dedup = BTreeMap::new();
            for key in keys {
                dedup.insert(*key, ());
            }
            let saved = dedup
                .into_keys()
                .map(|key| {
                    let prev = std::env::var(key).ok();
                    unsafe { std::env::remove_var(key) };
                    (key, prev)
                })
                .collect();
            Self { saved }
        }
    }

    impl Drop for EnvGuard {
        fn drop(&mut self) {
            for (key, value) in self.saved.drain(..).rev() {
                match value {
                    Some(value) => unsafe { std::env::set_var(key, value) },
                    None => unsafe { std::env::remove_var(key) },
                }
            }
        }
    }

    fn with_env<R>(
        clear: &[&'static str],
        set: &[(&'static str, &str)],
        f: impl FnOnce() -> R,
    ) -> R {
        let _lock = env_lock().lock().unwrap();
        let _clear = EnvGuard::clear(clear);
        let _set = EnvGuard::set(set);
        f()
    }

    fn with_server_env<R>(set: &[(&'static str, &str)], f: impl FnOnce() -> R) -> R {
        let _lock = env_lock().lock().unwrap();
        let _c1 = EnvGuard::clear(BIND_ENVS);
        let _c2 = EnvGuard::clear(STORAGE_ENVS);
        let _c3 = EnvGuard::clear(AUTH_BOOTSTRAP_ENVS);
        let _set = EnvGuard::set(set);
        f()
    }

    struct MockRestoreReader {
        line: &'static [u8],
        emitted: bool,
        error_on_second: Option<&'static str>,
    }

    impl Read for MockRestoreReader {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            if self.emitted {
                if let Some(msg) = self.error_on_second {
                    return Err(io::Error::other(msg));
                }
                panic!("restore input was read eagerly");
            }
            assert!(buf.len() >= self.line.len());
            buf[..self.line.len()].copy_from_slice(self.line);
            self.emitted = true;
            Ok(self.line.len())
        }
    }

    #[test]
    fn restore_input_incremental_and_collision_scan_fail_closed() {
        let mut lines = restore_input_lines(MockRestoreReader {
            line: b"{\"collection\":\"items\",\"fields\":{\"id\":\"1\"}}\n",
            emitted: false,
            error_on_second: None,
        });
        assert_eq!(
            lines.next().expect("first line").expect("read line"),
            r#"{"collection":"items","fields":{"id":"1"}}"#,
        );

        let error = restored_config_key_winners(MockRestoreReader {
            line: b"{\"collection\":\"red.config\",\"fields\":{\"key\":\"red.auth.enabled\"}}\n",
            emitted: false,
            error_on_second: Some("synthetic restore read failure"),
        })
        .expect_err("a partial collision scan must not permit restore writes");
        assert_eq!(error.kind(), io::ErrorKind::Other);
        assert_eq!(error.to_string(), "synthetic restore read failure");
    }

    #[test]
    fn doctor_metric_parsing_and_severity_ordering() {
        let cases = [
            (
                "# HELP reddb_uptime_seconds Seconds since boot.\n# TYPE reddb_uptime_seconds gauge\nreddb_uptime_seconds 12345.6\n",
                "reddb_uptime_seconds",
                Some(12345.6),
            ),
            (
                "# HELP reddb_writer_lease_state ...\n# TYPE reddb_writer_lease_state gauge\nreddb_writer_lease_state{state=\"held\"} 1\n",
                "reddb_writer_lease_state",
                Some(1.0),
            ),
            (
                "reddb_replica_lag_records{replica_id=\"a\"} 100\nreddb_replica_lag_records{replica_id=\"b\"} 250\n",
                "reddb_replica_lag_records",
                Some(100.0),
            ),
            ("reddb_uptime_seconds 1\n", "reddb_does_not_exist", None),
            (
                "# HELP reddb_uptime_seconds Time since boot.\n# TYPE reddb_uptime_seconds gauge\n",
                "reddb_uptime_seconds",
                None,
            ),
        ];
        for (body, name, expected) in cases {
            assert_eq!(parse_prom_metric(body, name), expected, "metric={name}");
        }

        let kv_body = "reddb_kv_ops_total{verb=\"put\"} 2\nreddb_kv_ops_total{verb=\"get\"} 3\n";
        assert_eq!(
            parse_prom_metric_with_label(kv_body, "reddb_kv_ops_total", "verb", "get"),
            Some(3.0)
        );

        assert!(DoctorSeverity::Ok < DoctorSeverity::Warn);
        assert!(DoctorSeverity::Warn < DoctorSeverity::Crit);
        assert_eq!(DoctorSeverity::Ok.exit_code(), 0);
        assert_eq!(DoctorSeverity::Warn.exit_code(), 1);
        assert_eq!(DoctorSeverity::Crit.exit_code(), 2);
    }

    #[test]
    fn migrate_pager_zone_converts_a_closed_legacy_store() {
        let dir = std::env::temp_dir().join(format!(
            "reddb-migrate-pager-zone-cli-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("app.rdb");

        let pager = reddb::storage::engine::pager::Pager::open_default(&path).unwrap();
        pager.sync().unwrap();
        drop(pager);
        reddb::pager_zone_migration::revert_to_sidecars(&path).unwrap();

        let flags = flags_of(&[("path", str_flag(path.to_string_lossy().as_ref()))]);
        assert_eq!(run_migrate_pager_zone_command(&flags), 0);
        assert!(path.with_extension("rdb.pre-migration").exists());
        assert!(!PathBuf::from(format!("{}-hdr", path.display())).exists());
        assert!(!PathBuf::from(format!("{}-meta", path.display())).exists());

        let reopened = reddb::storage::engine::pager::Pager::open_default(&path).unwrap();
        drop(reopened);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn query_short_p_param_parsing() {
        let args: Vec<String> = ["query", "SELECT $1, $2", "-p", "42", "-p=alice"]
            .into_iter()
            .map(str::to_string)
            .collect();
        let params = collect_query_params(&args).unwrap();
        assert_eq!(params[0], reddb_client::Value::Int(42));
        assert_eq!(params[1], reddb_client::Value::Text("alice".to_string()));

        let parsed = parse_cmd(
            "query",
            &["query", "SELECT $1", "-p", "42", "--path", "/tmp/data.rdb"],
        );
        assert_eq!(
            parsed.flags.get("path").unwrap().as_str_value(),
            "/tmp/data.rdb"
        );
        assert_eq!(parsed.flags.get("param").unwrap().as_str_value(), "42");
    }

    #[test]
    fn mcp_client_options_resolution_and_timeouts() {
        with_env(&["REDDB_MCP_URI", "REDDB_MCP_TIMEOUT_S"], &[], || {
            assert!(resolve_mcp_client_options(&HashMap::new())
                .unwrap()
                .is_none());
            let legacy_path = flags_of(&[("path", str_flag("/tmp/reddb-legacy.rdb"))]);
            assert!(resolve_mcp_client_options(&legacy_path).unwrap().is_none());
        });

        with_env(
            &["REDDB_MCP_TIMEOUT_S"],
            &[("REDDB_MCP_URI", "file:///tmp/reddb-env.rdb")],
            || {
                let opts = resolve_mcp_client_options(&HashMap::new())
                    .unwrap()
                    .unwrap();
                assert!(matches!(
                    opts.target,
                    reddb_wire::ConnectionTarget::File { ref path }
                        if path == &PathBuf::from("/tmp/reddb-env.rdb")
                ));
            },
        );

        with_env(&[], &[("REDDB_MCP_URI", "red://env.example:5050")], || {
            let flags = flags_of(&[
                ("uri", str_flag("file:///tmp/reddb-agent.rdb")),
                ("url", str_flag("reds://url.example:5050")),
            ]);
            let opts = resolve_mcp_client_options(&flags).unwrap().unwrap();
            assert!(matches!(
                opts.target,
                reddb_wire::ConnectionTarget::File { ref path }
                    if path == &PathBuf::from("/tmp/reddb-agent.rdb")
            ));
        });

        with_env(
            &["REDDB_MCP_TIMEOUT_S"],
            &[("REDDB_MCP_URI", "https://env.example:443")],
            || {
                let flags = flags_of(&[("url", str_flag("reds://user:pass@cli.example:5050"))]);
                let opts = resolve_mcp_client_options(&flags).unwrap().unwrap();
                assert_eq!(
                    opts.redacted_uri,
                    "reds://<redacted>:<redacted>@cli.example:5050"
                );
                assert_eq!(opts.timeout, Duration::from_secs(20));
            },
        );

        with_env(
            &[],
            &[
                ("REDDB_MCP_URI", "https://user:pass@env.example:443"),
                ("REDDB_MCP_TIMEOUT_S", "7"),
            ],
            || {
                let opts = resolve_mcp_client_options(&HashMap::new())
                    .unwrap()
                    .unwrap();
                assert_eq!(
                    opts.redacted_uri,
                    "https://<redacted>:<redacted>@env.example:443"
                );
                assert_eq!(opts.timeout, Duration::from_secs(7));

                let override_flags =
                    flags_of(&[("url", str_flag("https://user:pass@h?timeout=3"))]);
                let opts = resolve_mcp_client_options(&override_flags)
                    .unwrap()
                    .unwrap();
                assert_eq!(opts.timeout, Duration::from_secs(3));
            },
        );
    }

    #[test]
    fn mcp_client_options_security_and_transport_validation() {
        let rejected = [
            (
                flags_of(&[
                    ("url", str_flag("http://host:5000")),
                    ("token", str_flag("secret-token-1")),
                ]),
                "bearer token requires TLS",
                Some("secret-token-1"),
            ),
            (
                flags_of(&[("url", str_flag("http://secret-api-key@host:5000"))]),
                "API key requires TLS",
                Some("secret-api-key"),
            ),
            (
                flags_of(&[("url", str_flag("https://db.example"))]),
                "remote MCP requires credentials",
                None,
            ),
        ];
        for (flags, expected, redacted) in rejected {
            let err = resolve_mcp_client_options(&flags).unwrap_err();
            assert!(err.contains(expected), "{err}");
            if let Some(secret) = redacted {
                assert!(!err.contains(secret), "{err}");
            }
        }

        let mut basic = McpClientOptions {
            redacted_uri: "https://<redacted>:<redacted>@db.example".to_string(),
            target: reddb_wire::ConnectionTarget::Http {
                base_url: "https://db.example".to_string(),
            },
            auth: reddb_wire::ConnectionAuth::Basic {
                user: "alice".to_string(),
                pass: "secret".to_string(),
            },
            timeout: Duration::from_secs(1),
        };
        let err = validate_mcp_remote_connect(&mut basic).unwrap_err();
        assert!(
            err.contains("HTTP Basic authentication is not supported"),
            "{err}"
        );
        assert!(!err.contains("alice") && !err.contains("secret"), "{err}");

        let secure = mcp_redwire_connect_options(
            "db.example".to_string(),
            5050,
            true,
            reddb_client::redwire::Auth::Anonymous,
        );
        assert!(secure.tls.is_some(), "reds:// must install a TLS config");
        let cleartext = mcp_redwire_connect_options(
            "localhost".to_string(),
            5050,
            false,
            reddb_client::redwire::Auth::Anonymous,
        );
        assert!(
            cleartext.tls.is_none(),
            "red:// must remain explicit plaintext"
        );
    }

    fn remote_mcp_http_server(
        response_body: &'static str,
    ) -> (String, mpsc::Receiver<String>, thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind remote MCP fixture");
        let address = listener.local_addr().expect("remote MCP fixture address");
        let (request_tx, request_rx) = mpsc::channel();
        let handle = thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("accept remote MCP request");
            let mut request = Vec::new();
            let mut buffer = [0_u8; 4096];
            loop {
                let read = stream.read(&mut buffer).expect("read remote MCP request");
                if read == 0 {
                    break;
                }
                request.extend_from_slice(&buffer[..read]);
                let Some(header_end) = request.windows(4).position(|bytes| bytes == b"\r\n\r\n")
                else {
                    continue;
                };
                let headers = String::from_utf8_lossy(&request[..header_end]);
                let content_length = headers
                    .lines()
                    .find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse::<usize>().expect("content length"))
                    })
                    .unwrap_or(0);
                if request.len() >= header_end + 4 + content_length {
                    break;
                }
            }
            request_tx
                .send(String::from_utf8(request).expect("UTF-8 remote MCP request"))
                .expect("capture remote MCP request");
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                response_body.len(),
                response_body
            );
            stream
                .write_all(response.as_bytes())
                .expect("write remote MCP response");
        });
        (format!("http://{address}"), request_rx, handle)
    }

    fn remote_mcp(base_url: String, auth: reddb_wire::ConnectionAuth) -> RemoteMcpServer {
        RemoteMcpServer::new(
            McpClientOptions {
                redacted_uri: base_url.clone(),
                target: reddb_wire::ConnectionTarget::Http { base_url },
                auth,
                timeout: Duration::from_secs(2),
            },
            reddb::mcp::capability::McpCapability::ReadOnly,
        )
    }

    fn remote_mcp_tool_call(
        server: &RemoteMcpServer,
        name: &str,
        arguments: reddb::json::Value,
    ) -> reddb::json::Value {
        let params = reddb::json!({ "name": name, "arguments": arguments });
        let response =
            server.handle_tools_call(Some(&reddb::json::Value::Number(1.0)), Some(&params));
        reddb::json::from_str(&response).expect("valid MCP tool response")
    }

    fn remote_mcp_result_text(response: &reddb::json::Value) -> &str {
        response
            .get("result")
            .and_then(|r| r.get("content"))
            .and_then(reddb::json::Value::as_array)
            .and_then(|c| c.first())
            .and_then(|item| item.get("text"))
            .and_then(reddb::json::Value::as_str)
            .expect("MCP result text")
    }

    fn remote_mcp_is_error(response: &reddb::json::Value) -> Option<bool> {
        response
            .get("result")
            .and_then(|r| r.get("isError"))
            .and_then(reddb::json::Value::as_bool)
    }

    #[test]
    fn remote_mcp_ask_and_metadata_http_forwarding() {
        let ask_body = r#"{"ok":true,"result":{"records":[{"answer":"Only the permitted rows","sources_flat":[{"urn":"urn:row:1","payload":"allowed"}],"citations":[],"validation":{"ok":true,"warnings":[],"errors":[]},"cost_usd":0.001}]}}"#;
        let (base_url, request_rx, handle) = remote_mcp_http_server(ask_body);
        let server = remote_mcp(
            base_url,
            reddb_wire::ConnectionAuth::bearer("session-token"),
        );
        let response = remote_mcp_tool_call(
            &server,
            reddb::runtime::ai::mcp_ask_tool::TOOL_NAME,
            reddb::json!({ "question": "who owns passport O'Reilly?" }),
        );
        assert_eq!(remote_mcp_is_error(&response), None, "{response:?}");
        let answer: reddb::json::Value =
            reddb::json::from_str(remote_mcp_result_text(&response)).expect("canonical ASK JSON");
        assert_eq!(
            answer.get("answer").and_then(reddb::json::Value::as_str),
            Some("Only the permitted rows")
        );
        assert!(answer
            .get("sources_flat")
            .and_then(reddb::json::Value::as_array)
            .is_some());
        assert!(answer
            .get("validation")
            .and_then(|v| v.get("warnings"))
            .and_then(reddb::json::Value::as_array)
            .is_some());
        let request = request_rx.recv().expect("captured ASK request");
        let (headers, body) = request.split_once("\r\n\r\n").expect("HTTP request");
        assert!(headers
            .lines()
            .any(|line| line.eq_ignore_ascii_case("authorization: Bearer session-token")));
        let body: serde_json::Value = serde_json::from_str(body).expect("ASK request JSON");
        assert_eq!(
            body.get("query").and_then(serde_json::Value::as_str),
            Some("ASK 'who owns passport O''Reilly?'")
        );
        assert!(!body.to_string().contains("session-token"));
        handle.join().expect("remote MCP fixture");

        let (base_url, request_rx, handle) =
            remote_mcp_http_server(r#"{"ok":true,"result":{"records":[]}}"#);
        let server = remote_mcp(
            base_url,
            reddb_wire::ConnectionAuth::bearer("session-token"),
        );
        let crafted_name = "people' OR collection = 'secret";
        let response = remote_mcp_tool_call(
            &server,
            "reddb_describe_collection",
            reddb::json!({ "collection": crafted_name }),
        );
        assert_eq!(remote_mcp_is_error(&response), None, "{response:?}");
        let request = request_rx.recv().expect("captured metadata request");
        let (_, body) = request.split_once("\r\n\r\n").expect("HTTP request");
        let body: serde_json::Value = serde_json::from_str(body).expect("metadata request JSON");
        let query = body
            .get("query")
            .and_then(serde_json::Value::as_str)
            .expect("metadata query");
        assert!(
            query.contains("collection = $1") && !query.contains(crafted_name),
            "{query}"
        );
        assert_eq!(
            body.get("params")
                .and_then(serde_json::Value::as_array)
                .and_then(|p| p.first())
                .and_then(serde_json::Value::as_str),
            Some(crafted_name)
        );
        handle.join().expect("remote MCP fixture");
    }

    #[test]
    fn remote_mcp_surface_normalization_read_only_and_anonymous_denial() {
        for response in [
            r#"{"ok":true,"result":{"records":[{"name":"people"},{"name":"visits"}]}}"#,
            r#"{"records":[{"values":{"name":"people"}},{"values":{"name":"visits"}}]}"#,
        ] {
            let names: reddb::json::Value = reddb::json::from_str(
                &normalize_remote_collection_names(response).expect("collection names"),
            )
            .expect("names JSON");
            assert_eq!(names.as_array().map(|v| v.len()), Some(2));
            assert_eq!(
                names
                    .as_array()
                    .and_then(|n| n.first())
                    .and_then(reddb::json::Value::as_str),
                Some("people")
            );
        }

        let authed = remote_mcp(
            "http://127.0.0.1:1".to_string(),
            reddb_wire::ConnectionAuth::bearer("session-token"),
        );
        let mutation = remote_mcp_tool_call(
            &authed,
            "reddb_query",
            reddb::json!({ "sql": "DROP TABLE customers" }),
        );
        assert_eq!(remote_mcp_is_error(&mutation), Some(true), "{mutation:?}");
        assert!(
            remote_mcp_result_text(&mutation).contains("read-only"),
            "{mutation:?}"
        );

        let tools_raw = authed.handle_tools_list(Some(&reddb::json::Value::Number(1.0)));
        let tools_json: reddb::json::Value = reddb::json::from_str(&tools_raw).unwrap();
        let names: Vec<&str> = tools_json
            .get("result")
            .and_then(|r| r.get("tools"))
            .and_then(reddb::json::Value::as_array)
            .expect("MCP tools")
            .iter()
            .filter_map(|tool| tool.get("name").and_then(reddb::json::Value::as_str))
            .collect();
        for expected in [
            "reddb_query",
            "reddb_collections",
            "reddb_catalog",
            "reddb_describe_collection",
            "reddb_find_field",
            reddb::runtime::ai::mcp_ask_tool::TOOL_NAME,
        ] {
            assert!(names.contains(&expected), "missing {expected} in {names:?}");
        }
        assert!(!names.contains(&"reddb_vault_unseal"), "{names:?}");

        let anon = remote_mcp(
            "https://db.example".to_string(),
            reddb_wire::ConnectionAuth::Anonymous,
        );
        for tool_name in [
            "reddb_vault_get",
            "reddb_vault_put",
            "reddb_vault_unseal",
            "reddb_auth_bootstrap",
            "reddb_auth_create_user",
            "reddb_auth_login",
            "reddb_auth_create_api_key",
            "reddb_auth_list_users",
        ] {
            let response = remote_mcp_tool_call(&anon, tool_name, reddb::json!({}));
            assert_eq!(
                remote_mcp_is_error(&response),
                Some(true),
                "anonymous remote call unexpectedly reached {tool_name}: {response:?}"
            );
            assert!(
                remote_mcp_result_text(&response).contains("remote MCP requires credentials"),
                "unexpected denial for {tool_name}"
            );
        }
    }

    #[test]
    fn admin_token_reads_file_env_and_flag_wins() {
        let dir =
            std::env::temp_dir().join(format!("reddb-admin-token-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("token");
        std::fs::write(&path, "file-token\n").unwrap();
        let path_str = path.to_string_lossy().to_string();

        with_env(
            &["RED_ADMIN_TOKEN", "RED_ADMIN_TOKEN_FILE"],
            &[("RED_ADMIN_TOKEN_FILE", path_str.as_str())],
            || {
                assert_eq!(
                    admin_token_from_flags_or_env(&HashMap::new()).as_deref(),
                    Some("file-token")
                );
                let flags = flags_of(&[("token", str_flag("flag-token"))]);
                assert_eq!(
                    admin_token_from_flags_or_env(&flags).as_deref(),
                    Some("flag-token")
                );
            },
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn resolve_server_binds_cases() {
        let grpc_default = reddb::service_cli::ServerTransport::Grpc.default_bind_addr();
        let http_default = reddb::service_cli::ServerTransport::Http.default_bind_addr();
        with_env(BIND_ENVS, &[], || {
            assert_eq!(
                resolve_server_binds(&HashMap::new()).unwrap(),
                (Some(grpc_default.to_string()), None)
            );
            let dual = flags_of(&[("grpc", bool_flag(true)), ("http", bool_flag(true))]);
            assert_eq!(
                resolve_server_binds(&dual).unwrap(),
                (
                    Some(grpc_default.to_string()),
                    Some(http_default.to_string())
                )
            );
            let ambiguous = flags_of(&[
                ("grpc", bool_flag(true)),
                ("http", bool_flag(true)),
                ("bind", str_flag("0.0.0.0:9999")),
            ]);
            assert!(resolve_server_binds(&ambiguous)
                .unwrap_err()
                .contains("--bind is ambiguous"));
            let explicit = flags_of(&[
                ("grpc-bind", str_flag("0.0.0.0:55055")),
                ("http-bind", str_flag("0.0.0.0:5000")),
            ]);
            assert_eq!(
                resolve_server_binds(&explicit).unwrap(),
                (
                    Some("0.0.0.0:55055".to_string()),
                    Some("0.0.0.0:5000".to_string())
                )
            );
        });
    }

    #[test]
    fn build_http_limits_flag_env_and_validation() {
        with_env(
            HTTP_LIMIT_ENVS,
            &[
                ("REDDB_HTTP_MAX_HANDLERS", "99"),
                ("REDDB_HTTP_EXECUTION_WORKERS", "12"),
                ("REDDB_HTTP_HANDLER_TIMEOUT_MS", "7000"),
                ("REDDB_HTTP_RETRY_AFTER_SECS", "9"),
            ],
            || {
                let flags = flags_of(&[
                    ("http-max-handlers", str_flag("16")),
                    ("http-execution-workers", str_flag("4")),
                    ("http-handler-timeout-ms", str_flag("5000")),
                    ("http-retry-after-secs", str_flag("3")),
                ]);
                let limits = build_http_limits_cli_input(&flags).unwrap();
                assert_eq!(limits.max_handlers_flag, Some(16));
                assert_eq!(limits.execution_workers_flag, Some(4));
                assert_eq!(limits.handler_timeout_ms_flag, Some(5_000));
                assert_eq!(limits.retry_after_secs_flag, Some(3));
                assert_eq!(limits.max_handlers_env, Some(99));
                assert_eq!(limits.execution_workers_env, Some(12));
                assert_eq!(limits.handler_timeout_ms_env, Some(7_000));
                assert_eq!(limits.retry_after_secs_env, Some(9));
            },
        );

        let flag_rejects: &[(&str, &str, &[&str])] = &[
            ("http-max-handlers", "0", &["--http-max-handlers", ">= 1"]),
            (
                "http-execution-workers",
                "0",
                &["--http-execution-workers", ">= 1"],
            ),
            ("http-handler-timeout-ms", "10", &["handler_timeout_ms"]),
            (
                "http-retry-after-secs",
                "99",
                &["retry_after_secs", "[1, 30]"],
            ),
        ];
        with_env(HTTP_LIMIT_ENVS, &[], || {
            for &(flag, val, needles) in flag_rejects {
                let err =
                    build_http_limits_cli_input(&flags_of(&[(flag, str_flag(val))])).unwrap_err();
                for needle in needles {
                    assert!(err.contains(needle), "flag={flag} err={err}");
                }
            }
        });

        with_env(
            HTTP_LIMIT_ENVS,
            &[("REDDB_HTTP_MAX_HANDLERS", "not-a-number")],
            || {
                let err = build_http_limits_cli_input(&HashMap::new()).unwrap_err();
                assert!(err.contains("REDDB_HTTP_MAX_HANDLERS"), "got: {err}");
            },
        );
    }

    #[test]
    fn build_server_config_binds_ui_and_wire_tls_cases() {
        with_server_env(&[], || {
            let def = build_server_config(&HashMap::new(), None).unwrap();
            assert_eq!(
                def.router_bind_addr.as_deref(),
                Some(reddb::service_cli::DEFAULT_ROUTER_BIND_ADDR)
            );
            assert_eq!(
                (def.grpc_bind_addr, def.http_bind_addr, def.wire_bind_addr),
                (None, None, None)
            );
            assert!(!def.ui && def.ui_dir.is_none());
            assert!(def.ws_allowed_origins.is_empty());

            let ui = build_server_config(
                &flags_of(&[
                    ("ui", bool_flag(true)),
                    ("ui-dir", str_flag("/srv/red-ui/dist")),
                ]),
                None,
            )
            .unwrap();
            assert!(ui.ui);
            assert_eq!(
                ui.ui_dir.as_deref(),
                Some(std::path::Path::new("/srv/red-ui/dist"))
            );

            let ws = build_server_config(
                &flags_of(&[(
                    "ws-allowed-origins",
                    str_flag("https://app.example.com, https://admin.example.com"),
                )]),
                None,
            )
            .unwrap();
            assert_eq!(
                ws.ws_allowed_origins,
                vec!["https://app.example.com", "https://admin.example.com"]
            );

            let legacy =
                build_server_config(&flags_of(&[("bind", str_flag("0.0.0.0:5050"))]), None)
                    .unwrap();
            assert_eq!(legacy.router_bind_addr.as_deref(), Some("0.0.0.0:5050"));
            assert_eq!((legacy.grpc_bind_addr, legacy.http_bind_addr), (None, None));

            let collision = build_server_config(
                &flags_of(&[
                    ("wire-bind", str_flag("0.0.0.0:5050")),
                    ("wire-tls-bind", str_flag("[::]:5050")),
                ]),
                None,
            )
            .unwrap_err();
            assert!(collision.contains("same port"), "got: {collision}");
        });

        with_server_env(
            &[
                ("REDDB_DATA_PATH", "/data/data.rdb"),
                ("REDDB_WIRE_BIND_ADDR", "0.0.0.0:5050"),
                ("REDDB_GRPC_BIND_ADDR", "0.0.0.0:55055"),
                ("REDDB_HTTP_BIND_ADDR", "0.0.0.0:5000"),
                ("REDDB_VAULT", "true"),
            ],
            || {
                let docker =
                    build_server_config(&flags_of(&[("path", str_flag("./data/reddb.rdb"))]), None)
                        .unwrap();
                assert_eq!(
                    docker.path.as_deref(),
                    Some(std::path::Path::new("/data/data.rdb"))
                );
                assert_eq!(docker.router_bind_addr, None);
                assert_eq!(docker.wire_bind_addr.as_deref(), Some("0.0.0.0:5050"));
                assert_eq!(docker.grpc_bind_addr.as_deref(), Some("0.0.0.0:55055"));
                assert_eq!(docker.http_bind_addr.as_deref(), Some("0.0.0.0:5000"));
                assert!(docker.vault);

                let cli_override = build_server_config(
                    &flags_of(&[
                        ("path", str_flag("/tmp/override.rdb")),
                        ("http-bind", str_flag("127.0.0.1:18080")),
                    ]),
                    None,
                )
                .unwrap();
                assert_eq!(
                    cli_override.path.as_deref(),
                    Some(std::path::Path::new("/tmp/override.rdb"))
                );
                assert_eq!(
                    cli_override.grpc_bind_addr.as_deref(),
                    Some("0.0.0.0:55055")
                );
                assert_eq!(
                    cli_override.http_bind_addr.as_deref(),
                    Some("127.0.0.1:18080")
                );
            },
        );

        // reddb-io/rio-lair#255: env wire bind loses same port to explicit --wire-tls-bind
        // but survives when ports differ.
        with_server_env(&[("REDDB_WIRE_BIND_ADDR", "0.0.0.0:5050")], || {
            let suppressed = build_server_config(
                &flags_of(&[
                    ("http-bind", str_flag("[::]:5055")),
                    ("grpc-bind", str_flag("[::]:5555")),
                    ("wire-tls-bind", str_flag("[::]:5050")),
                ]),
                None,
            )
            .unwrap();
            assert_eq!(suppressed.wire_bind_addr, None);
            assert_eq!(suppressed.wire_tls_bind_addr.as_deref(), Some("[::]:5050"));

            let distinct =
                build_server_config(&flags_of(&[("wire-tls-bind", str_flag("[::]:5051"))]), None)
                    .unwrap();
            assert_eq!(distinct.wire_bind_addr.as_deref(), Some("0.0.0.0:5050"));
            assert_eq!(distinct.wire_tls_bind_addr.as_deref(), Some("[::]:5051"));
        });
    }

    #[test]
    fn build_server_config_auth_bootstrap_and_storage_cases() {
        use reddb::storage::{DeployProfile, StoragePackaging};

        with_server_env(
            &[
                ("REDDB_AUTH", "true"),
                ("REDDB_REQUIRE_AUTH", "true"),
                ("REDDB_VAULT", "true"),
                ("REDDB_BOOTSTRAP_PRESET", "production"),
                ("REDDB_BOOTSTRAP_MANIFEST", "/etc/reddb/bootstrap.json"),
            ],
            || {
                let cfg = build_server_config(&HashMap::new(), None).unwrap();
                assert!(cfg.auth && cfg.require_auth && cfg.vault);
                assert_eq!(cfg.bootstrap.preset.as_deref(), Some("production"));
                assert_eq!(
                    cfg.bootstrap.manifest.as_deref(),
                    Some(std::path::Path::new("/etc/reddb/bootstrap.json"))
                );

                let cli = build_server_config(
                    &flags_of(&[
                        ("bootstrap-preset", str_flag("cloud")),
                        ("bootstrap-admin", str_flag("head")),
                        ("bootstrap-admin-password", str_flag("head-pass")),
                        ("customer-admin", str_flag("customer")),
                        ("customer-admin-password", str_flag("customer-pass")),
                    ]),
                    None,
                )
                .unwrap();
                assert_eq!(cli.bootstrap.preset.as_deref(), Some("cloud"));
                assert_eq!(cli.bootstrap.admin_username.as_deref(), Some("head"));
                assert_eq!(cli.bootstrap.admin_password.as_deref(), Some("head-pass"));
                assert_eq!(cli.bootstrap.customer_admin.as_deref(), Some("customer"));
                assert_eq!(
                    cli.bootstrap.customer_admin_password.as_deref(),
                    Some("customer-pass")
                );
            },
        );

        with_server_env(&[], || {
            let primary =
                build_server_config(&flags_of(&[("role", str_flag("primary"))]), None).unwrap();
            assert_eq!(
                primary.storage_profile.deploy_profile,
                DeployProfile::PrimaryReplica
            );
            assert_eq!(
                primary.storage_profile.packaging,
                StoragePackaging::SingleFile
            );

            let ha = build_server_config(
                &flags_of(&[("storage-preset", str_flag("primary-replica-production-ha"))]),
                None,
            )
            .unwrap();
            assert_eq!(
                ha.storage_profile.deploy_profile,
                DeployProfile::PrimaryReplica
            );
            assert_eq!(
                ha.storage_profile.packaging,
                StoragePackaging::OperationalDirectory
            );
            assert_eq!(ha.storage_profile.replica_count, 2);

            let err = build_server_config(
                &flags_of(&[
                    ("storage-profile", str_flag("primary-replica")),
                    ("storage-packaging", str_flag("single-file")),
                    ("managed-backup", bool_flag(true)),
                ]),
                None,
            )
            .unwrap_err();
            assert!(
                err.contains("production primary-replica") && err.contains("operational-directory"),
                "{err}"
            );

            let err = build_server_config(
                &flags_of(&[
                    ("storage-profile", str_flag("cluster")),
                    ("storage-packaging", str_flag("single-file")),
                ]),
                None,
            )
            .unwrap_err();
            assert!(
                err.contains("cluster") && err.contains("embedded single-file"),
                "{err}"
            );
        });

        with_server_env(
            &[
                ("REDDB_TOPOLOGY", "serverless"),
                ("REDDB_NODE_ROLE", "serverless"),
            ],
            || {
                let cfg = build_server_config(&HashMap::new(), None).unwrap();
                assert_eq!(cfg.role, "standalone");
                assert_eq!(
                    cfg.storage_profile.deploy_profile,
                    DeployProfile::Serverless
                );
            },
        );

        with_server_env(&[("REDDB_CONFIG_FILE", "/etc/reddb/custom.json")], || {
            let plan = resolve_operational_bootstrap(&HashMap::new(), None).unwrap();
            assert_eq!(plan.config_file_path, "/etc/reddb/custom.json");
        });

        with_server_env(
            &[
                ("REDDB_TOPOLOGY", "primary-replica"),
                ("REDDB_NODE_ROLE", "replica"),
            ],
            || {
                let cfg = build_server_config(&HashMap::new(), None).unwrap();
                assert_eq!(cfg.role, "replica");
                assert_eq!(cfg.primary_addr, None);
                assert_eq!(
                    cfg.storage_profile.deploy_profile,
                    DeployProfile::PrimaryReplica
                );
            },
        );

        with_server_env(
            &[
                ("REDDB_TOPOLOGY", "primary-replica"),
                ("REDDB_NODE_ROLE", "replica"),
                ("REDDB_PRIMARY_ADDR", "http://primary:55055"),
            ],
            || {
                let cfg =
                    build_server_config(&parse_cmd("server", &["server"]).flags, None).unwrap();
                assert_eq!(cfg.role, "replica");
                assert_eq!(cfg.primary_addr.as_deref(), Some("http://primary:55055"));

                let flags = parse_cmd("server", &["server", "--role", "standalone"]).flags;
                assert_eq!(
                    build_server_config(&flags, None).unwrap().role,
                    "standalone"
                );
            },
        );

        with_server_env(
            &[
                ("REDDB_TOPOLOGY", "cluster"),
                ("REDDB_NODE_ROLE", "cluster-member"),
            ],
            || {
                let cfg = build_server_config(&HashMap::new(), None).unwrap();
                assert_eq!(cfg.role, "standalone");
                assert_eq!(cfg.storage_profile.deploy_profile, DeployProfile::Cluster);
            },
        );

        with_server_env(
            &[
                ("REDDB_TOPOLOGY", "cluster"),
                ("REDDB_NODE_ROLE", "cluster-member"),
                ("REDDB_PRESET", "production"),
                ("REDDB_USERNAME", "ops"),
                ("REDDB_PASSWORD", "hunter2"),
            ],
            || {
                let err = build_server_config(&HashMap::new(), None).unwrap_err();
                assert!(
                    err.contains("REDDB_PRESET")
                        && err.contains("cluster-shaped boots")
                        && err.contains("writer/volume owner"),
                    "got: {err}"
                );
                let ok =
                    build_server_config(&flags_of(&[("no-auth", bool_flag(true))]), None).unwrap();
                assert_eq!(ok.role, "standalone");
                assert!(ok.no_auth);
                assert_eq!(ok.storage_profile.deploy_profile, DeployProfile::Cluster);
            },
        );

        with_server_env(
            &[
                ("REDDB_STORAGE_PRESET", "cluster"),
                ("REDDB_BOOTSTRAP_MANIFEST", "/etc/reddb/bootstrap.json"),
            ],
            || {
                let err = build_server_config(&HashMap::new(), None).unwrap_err();
                assert!(
                    err.contains("REDDB_BOOTSTRAP_MANIFEST")
                        && err.contains("cluster-shaped boots"),
                    "got: {err}"
                );
            },
        );
    }

    #[test]
    fn parser_server_and_systemd_config_cases() {
        with_server_env(
            &[
                ("REDDB_DATA_PATH", "/data/data.rdb"),
                ("REDDB_WIRE_BIND_ADDR", "0.0.0.0:5050"),
                ("REDDB_GRPC_BIND_ADDR", "0.0.0.0:55055"),
                ("REDDB_HTTP_BIND_ADDR", "0.0.0.0:5000"),
            ],
            || {
                let cfg =
                    build_server_config(&parse_cmd("server", &["server"]).flags, None).unwrap();
                assert_eq!(cfg.role, "standalone");
                assert_eq!(
                    cfg.path.as_deref(),
                    Some(std::path::Path::new("/data/data.rdb"))
                );
                assert_eq!(cfg.wire_bind_addr.as_deref(), Some("0.0.0.0:5050"));
                assert_eq!(cfg.grpc_bind_addr.as_deref(), Some("0.0.0.0:55055"));
                assert_eq!(cfg.http_bind_addr.as_deref(), Some("0.0.0.0:5000"));
            },
        );

        with_server_env(&[], || {
            let pg = build_server_config(
                &parse_cmd(
                    "server",
                    &["server", "--pg-bind", "127.0.0.1:55432", "--no-log-file"],
                )
                .flags,
                None,
            )
            .unwrap();
            assert_eq!(pg.pg_bind_addr.as_deref(), Some("127.0.0.1:55432"));
            assert_eq!(
                (pg.router_bind_addr, pg.grpc_bind_addr, pg.http_bind_addr),
                (None, None, None)
            );
            assert!(
                pg.telemetry
                    .as_ref()
                    .expect("telemetry config")
                    .log_file_disabled
            );

            for enabled in [false, true] {
                let args: &[&str] = if enabled {
                    &["server", "--bounded-disk-residency"]
                } else {
                    &["server"]
                };
                assert_eq!(
                    build_server_config(&parse_cmd("server", args).flags, None)
                        .unwrap()
                        .bounded_disk_residency,
                    enabled
                );
            }

            let boot = build_server_config(
                &parse_cmd(
                    "server",
                    &[
                        "server",
                        "--auth",
                        "--require-auth",
                        "--vault",
                        "--bootstrap-preset",
                        "cloud",
                        "--cloud-head-admin",
                        "head",
                        "--cloud-head-admin-password",
                        "head-pass",
                        "--customer-admin",
                        "customer",
                        "--customer-admin-password",
                        "customer-pass",
                    ],
                )
                .flags,
                None,
            )
            .unwrap();
            assert!(boot.auth && boot.require_auth && boot.vault);
            assert_eq!(boot.bootstrap.preset.as_deref(), Some("cloud"));
            assert_eq!(boot.bootstrap.cloud_head_admin.as_deref(), Some("head"));
            assert_eq!(
                boot.bootstrap.cloud_head_admin_password.as_deref(),
                Some("head-pass")
            );
            assert_eq!(boot.bootstrap.customer_admin.as_deref(), Some("customer"));

            let def_sys = build_systemd_service_config(&HashMap::new()).unwrap();
            assert_eq!(
                def_sys.router_bind_addr.as_deref(),
                Some(reddb::service_cli::DEFAULT_ROUTER_BIND_ADDR)
            );
            assert_eq!(
                (def_sys.grpc_bind_addr, def_sys.http_bind_addr),
                (None, None)
            );

            let http_sys =
                build_systemd_service_config(&flags_of(&[("http-bind", str_flag("0.0.0.0:5000"))]))
                    .unwrap();
            assert_eq!(
                (http_sys.router_bind_addr, http_sys.grpc_bind_addr),
                (None, None)
            );
            assert_eq!(http_sys.http_bind_addr.as_deref(), Some("0.0.0.0:5000"));
        });
    }

    #[test]
    fn canonicalize_file_uri_cases() {
        let cwd = std::env::current_dir().unwrap();
        let rel = canonicalize_file_uri("file://./relative.rdb").expect("canonicalizes");
        assert!(
            rel.starts_with("file:///") && rel.ends_with("/relative.rdb"),
            "{rel}"
        );
        assert_eq!(
            std::path::Path::new(local_file_path(&rel)),
            cwd.join("relative.rdb")
        );
        let nested = canonicalize_file_uri("./data/x.rdb").expect("canonicalizes");
        assert_eq!(
            std::path::Path::new(local_file_path(&nested)),
            cwd.join("data/x.rdb")
        );
        #[cfg(windows)]
        for path in [r"D:\data\red.rdb", "file:///D:/data/red.rdb"] {
            assert_eq!(
                canonicalize_file_uri(path).unwrap(),
                "file:///D:/data/red.rdb"
            );
        }
        for input in [
            "file:///var/lib/reddb/data.rdb",
            "file:///var/lib/../lib/./reddb/data.rdb",
        ] {
            assert_eq!(
                canonicalize_file_uri(input).unwrap(),
                "file:///var/lib/reddb/data.rdb"
            );
        }
        assert!(canonicalize_file_uri("file://").is_err());
    }

    #[test]
    fn format_cache_stats_pretty_cases() {
        let out = format_cache_stats_pretty(
            r#"{"ok":true,"hits":10,"misses":2,"entries":5,"bytes_in_use":1024}"#,
        );
        for needle in [
            "Metric",
            "Value",
            "Hits",
            "10",
            "Misses",
            "2",
            "Entries",
            "L1 bytes in use",
        ] {
            assert!(out.contains(needle), "missing {needle}");
        }
        assert!(!out.contains("Evictions"), "unexpected Evictions row");
        assert_eq!(
            format_cache_stats_pretty("not json at all").trim(),
            "not json at all"
        );
        assert!(format_cache_stats_pretty(r#"{"hits":0}"#)
            .contains("--------------------------------------------------"));
        assert_eq!(
            format_cache_stats_pretty(r#"{"hits":10,"misses":2}"#),
            format!(
                "{:<30} {}\n{}\n{:<30} {}\n{:<30} {}\n",
                "Metric",
                "Value",
                "-".repeat(50),
                "Hits",
                10,
                "Misses",
                2
            )
        );
    }

    fn sample_admin_result() -> QueryResult {
        let row = |name: &str, model: &str, internal: bool| {
            vec![
                (
                    "name".to_string(),
                    reddb_client::ValueOut::String(name.to_string()),
                ),
                (
                    "model".to_string(),
                    reddb_client::ValueOut::String(model.to_string()),
                ),
                (
                    "internal".to_string(),
                    reddb_client::ValueOut::Bool(internal),
                ),
            ]
        };
        QueryResult {
            statement: "SELECT * FROM red.collections".to_string(),
            affected: 0,
            columns: vec!["name".into(), "model".into(), "internal".into()],
            rows: vec![
                row("users", "table", false),
                row("red.collections", "table", true),
            ],
            notice: None,
        }
    }

    fn rendered(result: &QueryResult, format: RowFormat) -> String {
        String::from_utf8(format_query_result(result, format)).expect("utf-8 output")
    }

    #[test]
    fn admin_query_result_formatting_cases() {
        let sample = sample_admin_result();
        let table = rendered(&sample, RowFormat::Table);
        assert_eq!(
            table,
            concat!(
                "name             model  internal\n",
                "---------------  -----  --------\n",
                "users            table  false\n",
                "red.collections  table  true\n",
            )
        );
        assert!(!table.contains('\u{1b}'), "admin table must not emit ANSI");

        let json = rendered(&sample, RowFormat::Json);
        assert!(
            json.starts_with('[')
                && json.contains(r#""name":"users""#)
                && !json.contains(r#""ok""#)
        );

        let csv_result = QueryResult {
            statement: "SELECT * FROM red.collections".to_string(),
            affected: 0,
            columns: vec!["name".into(), "model".into()],
            rows: vec![vec![
                (
                    "name".into(),
                    reddb_client::ValueOut::String("weird,\"name\"".into()),
                ),
                (
                    "model".into(),
                    reddb_client::ValueOut::String("table".into()),
                ),
            ]],
            notice: None,
        };
        assert_eq!(
            rendered(&csv_result, RowFormat::Csv),
            "name,model\n\"weird,\"\"name\"\"\",table\n"
        );

        let sectioned = with_section_column("schema", &sample);
        assert_eq!(
            rendered(&sectioned, RowFormat::Csv),
            concat!(
                "section,name,model,internal\n",
                "schema,users,table,false\n",
                "schema,red.collections,table,true\n",
            )
        );

        let mut inferred = sample;
        inferred.columns.clear();
        assert_eq!(
            with_section_column("stats", &inferred).columns,
            vec!["section", "name", "model", "internal"]
        );
    }
}
