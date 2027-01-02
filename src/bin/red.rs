#![allow(clippy::unwrap_used)]
#![allow(clippy::too_many_lines)]
#![allow(clippy::cast_possible_truncation)]
use std::cell::OnceCell;
use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::ToSocketAddrs;
use std::path::PathBuf;
use std::time::Duration;

use reddb::cli;
use reddb::cli::types::FlagValue;
use reddb::service_cli::{
    check_health, install_systemd_service, render_systemd_unit, BootstrapConfig,
    ServerCommandConfig, ServerStartup, ServerTransport, SystemdServiceConfig, SERVICE_START_CHECK,
};
use reddb_client::http::{HttpClient, HttpOptions};
use reddb_client::{format_query_result, JsonValue, QueryResult, RowFormat};
use reddb_types::encoding::json_escape;

#[path = "dump/mod.rs"]
mod dump;
#[path = "vcs_impact/mod.rs"]
mod vcs_impact;

#[cfg(all(feature = "mimalloc-allocator", not(target_family = "wasm"), not(test)))]
#[global_allocator]
static GLOBAL_ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[cfg(all(feature = "mimalloc-allocator", not(target_family = "wasm"), not(test)))]
fn trim_global_allocator_pages() {
    extern "C" {
        fn mi_collect(force: bool);
    }
    unsafe {
        mi_collect(true);
    }
}

fn wants_json(flags: &HashMap<String, FlagValue>) -> bool {
    flag_bool(flags, "json") || flag_string(flags, "output").as_deref() == Some("json")
}

fn json_ok(command: &str, data: &str) {
    println!(
        "{{\"ok\":true,\"command\":\"{}\",\"data\":{}}}",
        json_escape(command),
        data
    );
}

fn fail(cmd: &str, json: bool, msg: impl std::fmt::Display) -> ! {
    let msg = msg.to_string();
    if json {
        json_error(cmd, &msg);
    }
    eprintln!("error: {msg}");
    std::process::exit(1);
}

fn fail_cmd(cmd: &str, json: bool, msg: impl std::fmt::Display) -> ! {
    let msg = msg.to_string();
    if json {
        json_error(cmd, &msg);
    }
    eprintln!("{cmd}: {msg}");
    std::process::exit(1);
}

fn fail_err(cmd: &str, json: bool, msg: impl std::fmt::Display) -> ! {
    let msg = msg.to_string();
    if json {
        json_error(cmd, &msg);
    }
    eprintln!("{cmd} error: {msg}");
    std::process::exit(1);
}

fn ok_or_fail<T, E: std::fmt::Display>(r: Result<T, E>, cmd: &str, json: bool) -> T {
    r.unwrap_or_else(|e| fail(cmd, json, e))
}

fn ok_or_cmd<T, E: std::fmt::Display>(r: Result<T, E>, cmd: &str, json: bool) -> T {
    r.unwrap_or_else(|e| fail_cmd(cmd, json, e))
}

fn ok_or_err<T, E: std::fmt::Display>(r: Result<T, E>, cmd: &str, json: bool) -> T {
    r.unwrap_or_else(|e| fail_err(cmd, json, e))
}

fn exit_err(cmd: &str, json: bool, code: i32, msg: impl std::fmt::Display) -> i32 {
    let msg = msg.to_string();
    if json {
        json_error(cmd, &msg);
    }
    eprintln!("{cmd}: {msg}");
    code
}

fn current_thread_rt() -> Result<tokio::runtime::Runtime, String> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("build runtime: {e}"))
}

async fn timed<T, E: std::fmt::Display>(
    timeout: Duration,
    fut: impl std::future::Future<Output = Result<T, E>>,
    on_timeout: &str,
    map_err: impl FnOnce(E) -> String,
) -> Result<T, String> {
    tokio::time::timeout(timeout, fut)
        .await
        .map_err(|_| on_timeout.to_string())?
        .map_err(map_err)
}

fn open_local_runtime(flags: &HashMap<String, FlagValue>) -> Result<reddb::RedDBRuntime, String> {
    open_local_runtime_with_read_only(flags, false)
}

fn open_local_runtime_with_read_only(
    flags: &HashMap<String, FlagValue>,
    read_only: bool,
) -> Result<reddb::RedDBRuntime, String> {
    open_local_runtime_with(flags, |options| options.with_read_only(read_only))
}

fn open_local_runtime_with(
    flags: &HashMap<String, FlagValue>,
    configure: impl FnOnce(reddb::api::RedDBOptions) -> reddb::api::RedDBOptions,
) -> Result<reddb::RedDBRuntime, String> {
    match flag_ne(flags, "path") {
        Some(path) => {
            let profile = resolve_storage_profile(flags, "local")?;
            let mut opts = configure(reddb::api::RedDBOptions::persistent(&path))
                .with_storage_profile(profile)
                .map_err(|e| format!("storage profile: {e}"))?;
            if flag_bool(flags, "bounded-disk-residency") {
                opts = opts.with_bounded_disk_residency(true);
            }
            reddb::RedDBRuntime::with_options(opts).map_err(|e| format!("open {path}: {e}"))
        }
        None => reddb::RedDBRuntime::in_memory().map_err(|e| e.to_string()),
    }
}

fn checkpoint_local_runtime(rt: &reddb::RedDBRuntime) {
    let _ = rt.checkpoint();
}

fn is_ephemeral_data_file(arg: &str) -> bool {
    let lower = arg.to_ascii_lowercase();
    [".csv", ".tsv", ".tab", ".json", ".jsonl", ".ndjson"]
        .iter()
        .any(|ext| lower.ends_with(ext))
}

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
    let params = ok_or_cmd(collect_query_params(args), "query", json_mode);
    let rt = match save_path.as_deref() {
        Some(p) if p.trim().is_empty() => {
            fail_cmd("query", json_mode, "--save requires a non-empty path")
        }
        Some(p) if !dry_run => {
            if Path::new(p).exists() {
                fail_cmd(
                    "query",
                    json_mode,
                    format!("save target '{p}' already exists"),
                );
            }
            ok_or_fail(
                reddb::RedDBRuntime::with_options(reddb::api::RedDBOptions::persistent(p)),
                "query",
                json_mode,
            )
        }
        _ => ok_or_fail(reddb::RedDBRuntime::in_memory(), "query", json_mode),
    };
    let paths: Vec<&Path> = files.iter().map(|f| Path::new(f.as_str())).collect();
    ok_or_err(rt.materialize_data_files(&paths), "query", json_mode);
    let preview_sql = dry_run.then(|| format!("EXPLAIN {sql}"));
    let sql_to_run = preview_sql.as_deref().unwrap_or(sql);
    let qr = ok_or_err(
        if params.is_empty() {
            rt.execute_query(sql_to_run)
        } else {
            let p: Vec<_> = params
                .into_iter()
                .map(reddb_client::Value::into_schema_value)
                .collect();
            rt.execute_query_with_params(sql_to_run, &p)
        },
        "query",
        json_mode,
    );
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

fn parse_row_format(flags: &HashMap<String, FlagValue>) -> Result<RowFormat, String> {
    match flag_string(flags, "format") {
        Some(v) => RowFormat::parse(&v).ok_or_else(|| {
            format!(
                "unknown row format '{v}'; expected {}",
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
    use reddb_wire::{ConnectionAuth, ConnectionTarget};
    let Some(raw_uri) = flag_trimmed(flags, "uri")
        .or_else(|| flag_trimmed(flags, "url"))
        .or_else(|| env_string("REDDB_MCP_URI"))
    else {
        return Ok(None);
    };
    let mut spec =
        reddb_wire::parse_with_auth(&raw_uri).map_err(|e| format!("mcp URI parse error: {e}"))?;
    if matches!(spec.auth, ConnectionAuth::Anonymous) {
        if let Some(token) = flag_trimmed(flags, "token") {
            spec.auth = ConnectionAuth::bearer(token);
        }
    }
    let tls_cred = match &spec.auth {
        ConnectionAuth::Bearer(_) => Some("bearer token"),
        ConnectionAuth::ApiKey(_) => Some("API key"),
        _ => None,
    };
    if let Some(cred) = tls_cred {
        if !mcp_uri_allows_secret(&raw_uri) {
            return Err(format!(
                "{cred} requires TLS transport (reds://, https://, or red+wss://): {}",
                spec.redacted_uri
            ));
        }
    }
    let is_local = matches!(
        spec.target,
        ConnectionTarget::Memory | ConnectionTarget::Temporary | ConnectionTarget::File { .. }
    );
    if !is_local && matches!(spec.auth, ConnectionAuth::Anonymous) {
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
    if let Some(v) = query_param_value(uri, "timeout") {
        return parse_mcp_timeout_s(&v, "timeout");
    }
    if let Some(v) = env_string("REDDB_MCP_TIMEOUT_S") {
        return parse_mcp_timeout_s(&v, "REDDB_MCP_TIMEOUT_S");
    }
    Ok(Duration::from_secs(20))
}

fn parse_mcp_timeout_s(value: &str, source: &str) -> Result<Duration, String> {
    value
        .parse::<u64>()
        .ok()
        .filter(|&s| s > 0)
        .map(Duration::from_secs)
        .ok_or_else(|| format!("{source} must be a positive integer number of seconds"))
}

fn query_param_value(uri: &str, key: &str) -> Option<String> {
    let start = uri.find('?')? + 1;
    let end = uri[start..].find('#').map_or(uri.len(), |o| start + o);
    uri[start..end].split('&').find_map(|part| {
        let (name, val) = part.split_once('=').unwrap_or((part, ""));
        (name == key).then(|| val.to_string())
    })
}

fn mcp_uri_allows_secret(uri: &str) -> bool {
    uri.find(':').is_some_and(|colon| {
        matches!(
            uri[..colon].to_ascii_lowercase().as_str(),
            "reds" | "https" | "red+wss"
        )
    })
}

fn mcp_redwire_connect_options(
    host: String,
    port: u16,
    tls: bool,
    auth: reddb_client::redwire::Auth,
) -> reddb_client::redwire::ConnectOptions {
    let opts = reddb_client::redwire::ConnectOptions::new(host, port).with_auth(auth);
    if tls {
        opts.with_tls(reddb_client::redwire::TlsConfig::new())
    } else {
        opts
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
    RemoteMcpServer::new(options, capability).run_stdio();
    0
}

fn validate_mcp_remote_connect(options: &mut McpClientOptions) -> Result<(), String> {
    use reddb_wire::{ConnectionAuth, ConnectionTarget};
    let uri = &options.redacted_uri;
    match &options.target {
        ConnectionTarget::Grpc { endpoint } => {
            let mut client = connect_mcp_grpc(endpoint, &options.auth, options.timeout)?;
            current_thread_rt()?.block_on(timed(
                options.timeout,
                client.health_status(),
                "connection timeout",
                |e| format!("connect {uri}: {e}"),
            ))?;
            Ok(())
        }
        ConnectionTarget::RedWire { host, port, tls } => {
            let auth = redwire_auth_from_connection_auth(&options.auth)?;
            let opts = mcp_redwire_connect_options(host.clone(), *port, *tls, auth);
            current_thread_rt()?.block_on(timed(
                options.timeout,
                reddb_client::redwire::RedWireClient::connect(opts),
                "connection timeout",
                |e| format!("connect {uri}: {e}"),
            ))?;
            Ok(())
        }
        ConnectionTarget::Http { .. } if matches!(options.auth, ConnectionAuth::Basic { .. }) => {
            Err("HTTP Basic authentication is not supported; use a bearer token or API key".into())
        }
        ConnectionTarget::WsNative { .. } => {
            Err("red mcp: red+ws/red+wss client connector is not implemented yet".into())
        }
        ConnectionTarget::GrpcCluster { .. } => {
            Err("red mcp: clustered MCP client URLs are not supported yet".into())
        }
        _ => Ok(()),
    }
}

fn connect_mcp_grpc(
    endpoint: &str,
    auth: &reddb_wire::ConnectionAuth,
    timeout: Duration,
) -> Result<reddb_client::RedDBClient, String> {
    let token = match auth {
        reddb_wire::ConnectionAuth::Anonymous => None,
        reddb_wire::ConnectionAuth::Bearer(t) => Some(t.clone()),
        _ => return Err("red mcp: gRPC basic/apikey auth codec is not implemented yet".into()),
    };
    current_thread_rt()?.block_on(timed(
        timeout,
        reddb_client::RedDBClient::connect(endpoint, token),
        "connection timeout",
        |e| format!("connect: {e}"),
    ))
}

fn redwire_auth_from_connection_auth(
    auth: &reddb_wire::ConnectionAuth,
) -> Result<reddb_client::redwire::Auth, String> {
    use reddb_client::redwire::Auth as Out;
    use reddb_wire::ConnectionAuth as In;
    Ok(match auth {
        In::Anonymous => Out::Anonymous,
        In::Bearer(t) => Out::Bearer(t.clone()),
        In::Basic { user, pass } => Out::Basic {
            user: user.clone(),
            pass: pass.clone(),
        },
        In::ApiKey(k) => Out::ApiKey(k.clone()),
    })
}

fn http_auth_from_connection_auth(
    auth: &reddb_wire::ConnectionAuth,
) -> reddb_client::connector::http::Auth {
    use reddb_client::connector::http::Auth as Out;
    use reddb_wire::ConnectionAuth as In;
    match auth {
        In::Anonymous => Out::Anonymous,
        In::Bearer(t) => Out::Bearer(t.clone()),
        In::Basic { user, pass } => Out::Basic {
            user: user.clone(),
            pass: pass.clone(),
        },
        In::ApiKey(k) => Out::ApiKey(k.clone()),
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
        use reddb::mcp::protocol;
        let (stdin, stdout) = (std::io::stdin(), std::io::stdout());
        let (mut reader, mut writer) = (
            BufReader::new(stdin.lock()),
            std::io::BufWriter::new(stdout.lock()),
        );
        loop {
            let (payload, framing) = match protocol::read_payload_auto(&mut reader) {
                Ok(Some(pair)) => pair,
                Ok(None) => break,
                Err(err) => {
                    eprintln!("red mcp: read error: {err}");
                    continue;
                }
            };
            let request: reddb::json::Value = match reddb::json::from_str(&payload) {
                Ok(v) => v,
                Err(_) => {
                    let msg = protocol::build_error_message(None, -32700, "parse error");
                    let _ = protocol::write_message_with_framing(&mut writer, &msg, framing);
                    continue;
                }
            };
            if let Some(resp) = self.handle_message(&request) {
                if protocol::write_message_with_framing(&mut writer, &resp, framing).is_err() {
                    break;
                }
            }
        }
    }
    fn handle_message(&mut self, msg: &reddb::json::Value) -> Option<String> {
        use reddb::mcp::protocol;
        let method = msg.get("method").and_then(|v| v.as_str())?;
        let id = msg.get("id");
        match method {
            "initialize" => Some(self.handle_initialize(id)),
            "initialized" | "notifications/initialized" => None,
            "tools/list" => Some(self.handle_tools_list(id)),
            "tools/call" => Some(self.handle_tools_call(id, msg.get("params"))),
            "resources/list" => Some(self.handle_resources_list(id)),
            "resources/read" => Some(self.handle_resources_read(id, msg.get("params"))),
            "ping" => Some(protocol::build_result_message(
                id,
                reddb::json!({ "status": "ok" }),
            )),
            _ => Some(protocol::build_error_message(
                id,
                -32601,
                &format!("unknown method: {method}"),
            )),
        }
    }
    fn handle_initialize(&mut self, id: Option<&reddb::json::Value>) -> String {
        self.initialized = true;
        let res = reddb::json!({
            "protocolVersion": "2024-11-05",
            "capabilities": reddb::json!({
                "tools": reddb::json!({ "listChanged": false }),
                "resources": reddb::json!({ "subscribe": false, "listChanged": false }),
            }),
            "serverInfo": reddb::json!({
                "name": "reddb-mcp",
                "version": env!("CARGO_PKG_VERSION"),
            }),
        });
        reddb::mcp::protocol::build_result_message(id, res)
    }
    fn handle_tools_list(&self, id: Option<&reddb::json::Value>) -> String {
        use reddb::mcp::{capability::tool_capability, protocol, tools};
        let mut tools_json: Vec<reddb::json::Value> = tools::all_tools()
            .into_iter()
            .filter(|d| {
                Self::supports_remote_tool(d.name)
                    && self.capability.permits(tool_capability(d.name))
            })
            .map(|d| {
                reddb::json!({
                    "name": d.name,
                    "description": d.descriptor_description(),
                    "inputSchema": d.input_schema,
                    "annotations": tools::tool_annotations(d.name, self.capability),
                })
            })
            .collect();
        if self
            .capability
            .permits(tool_capability(reddb::runtime::ai::mcp_ask_tool::TOOL_NAME))
        {
            tools_json.push(tools::ask_descriptor());
        }
        protocol::build_result_message(id, reddb::json!({ "tools": tools_json }))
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
        let req = reddb::mcp::capability::tool_capability(tool_name);
        if self.capability.permits(req) {
            Ok(())
        } else {
            Err(reddb::mcp::capability::refusal(
                &format!("tool `{tool_name}`"),
                self.capability,
                req,
            ))
        }
    }
    fn handle_resources_list(&self, id: Option<&reddb::json::Value>) -> String {
        let resources: Vec<_> = reddb::mcp::tools::knowledge_resources()
            .iter()
            .map(|r| reddb::json!({ "uri": r.uri, "name": r.title, "description": r.description, "mimeType": r.mime_type }))
            .collect();
        reddb::mcp::protocol::build_result_message(id, reddb::json!({ "resources": resources }))
    }
    fn handle_resources_read(
        &self,
        id: Option<&reddb::json::Value>,
        params: Option<&reddb::json::Value>,
    ) -> String {
        use reddb::mcp::protocol;
        let Some(uri) = params.and_then(|p| p.get("uri")).and_then(|v| v.as_str()) else {
            return protocol::build_error_message(id, -32602, "missing resource uri");
        };
        let resources = reddb::mcp::tools::knowledge_resources();
        let Some(r) = resources.iter().find(|r| r.uri == uri) else {
            return protocol::build_error_message(id, -32602, &format!("unknown resource: {uri}"));
        };
        let item = reddb::json!({ "uri": r.uri, "mimeType": r.mime_type, "text": (r.body)() });
        protocol::build_result_message(id, reddb::json!({ "contents": vec![item] }))
    }
    fn handle_tools_call(
        &self,
        id: Option<&reddb::json::Value>,
        params: Option<&reddb::json::Value>,
    ) -> String {
        let Some(name) = params.and_then(|p| p.get("name")).and_then(|v| v.as_str()) else {
            return reddb::mcp::protocol::build_error_message(id, -32602, "missing tool name");
        };
        let empty = reddb::json!({});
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
                "reddb_collections" => normalize_remote_collection_names(
                    &self.remote_query("SELECT name FROM red.collections ORDER BY name", &[])?,
                ),
                "reddb_catalog" => self.remote_query("SHOW COLLECTIONS", &[]),
                "reddb_describe_collection" => {
                    let c = required_mcp_string(args, "collection")?;
                    self.remote_query(
                        "SELECT collection, name, type, nullable, default_value, is_primary_key, is_unique FROM red.columns WHERE collection = $1 ORDER BY name",
                        &[reddb_client::Value::Text(c.to_string())],
                    )
                }
                "reddb_find_field" => {
                    let f = required_mcp_string(args, "field")?;
                    self.remote_query(
                        "SELECT collection, name, type, nullable FROM red.columns WHERE name = $1 ORDER BY collection, name",
                        &[reddb_client::Value::Text(f.to_string())],
                    )
                }
                reddb::runtime::ai::mcp_ask_tool::TOOL_NAME => {
                    let inv = reddb::runtime::ai::mcp_ask_tool::parse(args)
                        .map_err(format_remote_mcp_ask_parse_error)?;
                    normalize_remote_ask_response(&self.remote_query(&inv.to_rql(), &[])?)
                }
                _ => Err(format!(
                    "remote MCP client mode does not advertise or implement tool: {name}"
                )),
            });
        mcp_tool_text_result(id, result)
    }
    fn remote_query_tool(&self, args: &reddb::json::Value) -> Result<String, String> {
        let sql = args
            .get("sql")
            .and_then(|v| v.as_str())
            .ok_or("missing required field 'sql'")?;
        let req = reddb::mcp::capability::statement_capability(sql);
        if !self.capability.permits(req) {
            return Err(reddb::mcp::capability::refusal(
                "this statement",
                self.capability,
                req,
            ));
        }
        self.remote_query(sql, &mcp_client_params(args.get("params"))?)
    }
    fn remote_query(&self, sql: &str, params: &[reddb_client::Value]) -> Result<String, String> {
        use reddb_wire::ConnectionTarget;
        match &self.options.target {
            ConnectionTarget::Grpc { endpoint } => {
                let mut client =
                    connect_mcp_grpc(endpoint, &self.options.auth, self.options.timeout)?;
                let gp = reddb_client::connector::params_to_grpc_values(params);
                current_thread_rt()?.block_on(async {
                    timed(
                        self.options.timeout,
                        client.query_reply_with_params(sql, gp),
                        "connection timeout",
                        |e| e.to_string(),
                    )
                    .await
                    .map(|r| r.result_json)
                })
            }
            ConnectionTarget::Http { base_url } => {
                let auth = http_auth_from_connection_auth(&self.options.auth);
                let res = if params.is_empty() {
                    reddb_client::connector::http::query_one_shot(base_url, sql, &auth)
                } else {
                    reddb_client::connector::http::query_one_shot_with_params(
                        base_url, sql, params, &auth,
                    )
                };
                res.map_err(|e| e.to_string())
            }
            ConnectionTarget::RedWire { host, port, tls } => {
                let auth = redwire_auth_from_connection_auth(&self.options.auth)?;
                let opts = mcp_redwire_connect_options(host.clone(), *port, *tls, auth);
                current_thread_rt()?.block_on(async {
                    let mut c = timed(
                        self.options.timeout,
                        reddb_client::redwire::RedWireClient::connect(opts),
                        "connection timeout",
                        |e| e.to_string(),
                    )
                    .await?;
                    timed(
                        self.options.timeout,
                        c.query_envelope_json(sql, params),
                        "query timeout",
                        |e| e.to_string(),
                    )
                    .await
                    .map(|r| r.to_string())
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
        .filter(|v| !v.trim().is_empty())
        .ok_or_else(|| format!("missing required field '{field}'"))
}

fn mcp_client_params(raw: Option<&reddb::json::Value>) -> Result<Vec<reddb_client::Value>, String> {
    let Some(raw) = raw else {
        return Ok(Vec::new());
    };
    raw.as_array()
        .ok_or_else(|| "'params' must be an array".to_string())?
        .iter()
        .map(mcp_client_param)
        .collect()
}

fn mcp_client_param(value: &reddb::json::Value) -> Result<reddb_client::Value, String> {
    use reddb::runtime::query_request::ParamValue as P;
    use reddb_client::Value as V;
    match P::decode_json(value)? {
        P::Null => Ok(V::Null),
        P::Bool(v) => Ok(V::Bool(v)),
        P::Int64(v) => Ok(V::Int(v)),
        P::UInt64(v) => i64::try_from(v)
            .map(V::Int)
            .map_err(|_| "remote MCP parameter exceeds the signed 64-bit client range".into()),
        P::Float64(v) => Ok(V::Float(v)),
        P::DecimalText(_) => Err(
            "remote MCP exact-decimal parameters are not supported by the client connector".into(),
        ),
        P::Text(v) => Ok(V::Text(v)),
        P::Bytes(v) => Ok(V::Bytes(v)),
        P::Vector(v) => Ok(V::Vector(v)),
        P::Array(_) => Err("remote MCP parameters do not support SQL arrays".into()),
        P::Json(v) => {
            let j =
                reddb::json::from_slice(&v).map_err(|e| format!("invalid JSON parameter: {e}"))?;
            Ok(V::Json(mcp_client_json(&j)?))
        }
        P::Timestamp(v) => Ok(V::Timestamp(v)),
        P::TimestampMs(_) => {
            Err("remote MCP parameters support second-precision timestamps".into())
        }
        P::Uuid(v) => Ok(V::Uuid(v)),
    }
}

fn mcp_client_json(value: &reddb::json::Value) -> Result<reddb_client::types::JsonValue, String> {
    use reddb::json::Value as S;
    use reddb_client::types::JsonValue as T;
    match value {
        S::Null => Ok(T::Null),
        S::Bool(v) => Ok(T::Bool(*v)),
        S::Integer(v) => Ok(T::Number(*v as f64)),
        S::Number(v) => Ok(T::Number(*v)),
        S::Decimal(_) => Err(
            "remote MCP nested exact-decimal parameters are not supported by the client connector"
                .into(),
        ),
        S::String(v) => Ok(T::String(v.clone())),
        S::Array(vs) => vs
            .iter()
            .map(mcp_client_json)
            .collect::<Result<Vec<_>, _>>()
            .map(T::Array),
        S::Object(vs) => vs
            .iter()
            .map(|(k, v)| Ok((k.clone(), mcp_client_json(v)?)))
            .collect::<Result<Vec<_>, String>>()
            .map(T::Object),
    }
}

fn format_remote_mcp_ask_parse_error(
    error: reddb::runtime::ai::mcp_ask_tool::ParseError,
) -> String {
    use reddb::runtime::ai::mcp_ask_tool::ParseError as E;
    match error {
        E::NotAnObject => "arguments must be an object".into(),
        E::MissingQuestion => "missing required field 'question'".into(),
        E::QuestionWrongType => "field 'question' must be a string".into(),
        E::WrongType { path, expected } => format!("field '{path}' must be {expected}"),
        E::OutOfRange { path, detail } => format!("field '{path}' {detail}"),
        E::CacheAndNocache => "options.cache and options.nocache cannot be used together".into(),
        E::UnknownOption { path } => format!("unknown field '{path}'"),
    }
}

fn normalize_remote_ask_response(response: &str) -> Result<String, String> {
    let parsed: reddb::json::Value = reddb::json::from_str(response)
        .map_err(|e| format!("remote ASK returned invalid JSON: {e}"))?;
    let cand = if parsed.get("answer").is_some() {
        Some(&parsed)
    } else if let Some(r) = parsed
        .get("result")
        .and_then(|r| r.get("records"))
        .and_then(reddb::json::Value::as_array)
    {
        r.first()
    } else if let Some(r) = parsed.get("rows").and_then(reddb::json::Value::as_array) {
        r.first()
    } else {
        parsed.as_array().and_then(|r| r.first())
    };
    let cand = cand
        .filter(|v| v.get("answer").is_some())
        .ok_or("remote ASK response did not contain the canonical ASK envelope")?;
    reddb::json::to_string(cand)
        .map_err(|e| format!("remote ASK response serialization failed: {e}"))
}

fn normalize_remote_collection_names(response: &str) -> Result<String, String> {
    let parsed: reddb::json::Value = reddb::json::from_str(response)
        .map_err(|e| format!("remote collection listing returned invalid JSON: {e}"))?;
    let records = parsed
        .get("result")
        .and_then(|r| r.get("records"))
        .or_else(|| parsed.get("records"))
        .and_then(reddb::json::Value::as_array)
        .ok_or("remote collection listing did not contain records")?;
    let names = records
        .iter()
        .map(|rec| {
            rec.get("values")
                .unwrap_or(rec)
                .get("name")
                .and_then(reddb::json::Value::as_str)
                .map(|n| reddb::json::Value::String(n.to_string()))
                .ok_or("remote collection record did not contain a name")
        })
        .collect::<Result<Vec<_>, _>>()?;
    reddb::json::to_string(&reddb::json::Value::Array(names))
        .map_err(|e| format!("remote collection listing serialization failed: {e}"))
}

fn mcp_tool_text_result(id: Option<&reddb::json::Value>, result: Result<String, String>) -> String {
    let (text, is_error) = match result {
        Ok(t) => (t, false),
        Err(e) => (e, true),
    };
    let content = reddb::json!({ "type": "text", "text": text });
    let obj = if is_error {
        reddb::json!({ "content": vec![content], "isError": true })
    } else {
        reddb::json!({ "content": vec![content] })
    };
    reddb::mcp::protocol::build_result_message(id, obj)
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
        return if required {
            Err("vault requires a persistent database".into())
        } else {
            Ok(None)
        };
    };
    let has_saved = reddb::auth::vault::Vault::has_saved_state(pager);
    if !has_cli_vault_key() {
        return if required || has_saved {
            Err("vault export/import requires REDDB_CERTIFICATE or REDDB_VAULT_PASSPHRASE (or their _FILE variants)".into())
        } else {
            Ok(None)
        };
    }
    let auth = std::sync::Arc::new(
        reddb::auth::AuthStore::with_vault(
            reddb::auth::AuthConfig::default(),
            std::sync::Arc::clone(pager),
        )
        .map_err(|e| format!("open vault: {e}"))?,
    );
    rt.set_auth_store(std::sync::Arc::clone(&auth));
    Ok(Some(auth))
}

fn collect_query_params(args: &[String]) -> Result<Vec<reddb_client::Value>, String> {
    let mut pairs: Vec<(String, Option<String>)> = Vec::new();
    let mut i = 0;
    while i < args.len() {
        let arg = &args[i];
        if arg == "--param" || arg == "-p" {
            i += 1;
            let v = args.get(i).ok_or("--param/-p requires a value")?.clone();
            pairs.push((v, None));
        } else if let Some(rest) = arg
            .strip_prefix("--param=")
            .or_else(|| arg.strip_prefix("-p="))
        {
            pairs.push((rest.to_string(), None));
        } else if arg == "--param-type" {
            i += 1;
            let ty = args.get(i).ok_or("--param-type requires a value")?.clone();
            pairs
                .last_mut()
                .ok_or("--param-type must follow a --param")?
                .1 = Some(ty);
        } else if let Some(rest) = arg.strip_prefix("--param-type=") {
            pairs
                .last_mut()
                .ok_or("--param-type must follow a --param")?
                .1 = Some(rest.to_string());
        }
        i += 1;
    }
    pairs
        .into_iter()
        .map(|(raw, ty)| parse_cli_param(&raw, ty.as_deref()))
        .collect()
}

fn parse_cli_param(raw: &str, ty: Option<&str>) -> Result<reddb_client::Value, String> {
    use reddb_client::Value;
    let body = match raw.strip_prefix('@') {
        Some(path) => std::fs::read_to_string(path).map_err(|e| format!("--param @{path}: {e}"))?,
        None => raw.to_string(),
    };
    let trimmed = body.trim();
    match ty {
        Some("text" | "string") => Ok(Value::Text(body)),
        Some("int" | "integer") => trimmed
            .parse::<i64>()
            .map(Value::Int)
            .map_err(|e| format!("--param-type int: {e}")),
        Some("float") => trimmed
            .parse::<f64>()
            .map(Value::Float)
            .map_err(|e| format!("--param-type float: {e}")),
        Some("bool" | "boolean") => trimmed
            .parse::<bool>()
            .map(Value::Bool)
            .map_err(|e| format!("--param-type bool: {e}")),
        Some("null") => Ok(Value::Null),
        Some("vec" | "vector") => json_str_to_vector(trimmed),
        Some("json") => {
            let p: reddb::json::Value =
                reddb::json::from_str(trimmed).map_err(|e| format!("--param-type json: {e}"))?;
            Ok(Value::Json(json_value_to_client(p)))
        }
        Some(other) => Err(format!("unknown --param-type: {other}")),
        None => Ok(auto_type_param(&body)),
    }
}

fn json_str_to_vector(s: &str) -> Result<reddb_client::Value, String> {
    use reddb::json::Value as J;
    let J::Array(items) =
        reddb::json::from_str::<J>(s).map_err(|e| format!("--param-type vec: {e}"))?
    else {
        return Err("--param-type vec: expected a JSON array of numbers".into());
    };
    let out = items
        .iter()
        .map(|v| match v {
            J::Number(n) => Ok(*n as f32),
            _ => Err("--param-type vec: array must contain only numbers".into()),
        })
        .collect::<Result<Vec<_>, String>>()?;
    Ok(reddb_client::Value::Vector(out))
}

fn auto_type_param(s: &str) -> reddb_client::Value {
    use reddb::json::Value as J;
    use reddb_client::Value;
    let Ok(parsed) = reddb::json::from_str::<J>(s.trim()) else {
        return Value::Text(s.to_string());
    };
    match parsed {
        J::Null => Value::Null,
        J::Bool(b) => Value::Bool(b),
        J::Integer(n) => Value::Int(n),
        J::Number(n) if n.fract() == 0.0 && n.abs() < i64::MAX as f64 => Value::Int(n as i64),
        J::Number(n) => Value::Float(n),
        J::Decimal(n) | J::String(n) => Value::Text(n),
        J::Array(items)
            if items
                .iter()
                .all(|v| matches!(v, J::Integer(_) | J::Number(_))) =>
        {
            Value::Vector(
                items
                    .iter()
                    .map(|v| v.as_f64().unwrap_or(0.0) as f32)
                    .collect(),
            )
        }
        other => Value::Text(reddb::json::to_string(&other).unwrap_or_default()),
    }
}

fn json_value_to_client(value: reddb::json::Value) -> reddb_client::JsonValue {
    use reddb::json::Value as S;
    use reddb_client::JsonValue as T;
    match value {
        S::Null => T::Null,
        S::Bool(v) => T::Bool(v),
        S::Integer(v) => T::Number(v as f64),
        S::Number(v) => T::Number(v),
        S::Decimal(v) | S::String(v) => T::String(v),
        S::Array(vs) => T::Array(vs.into_iter().map(json_value_to_client).collect()),
        S::Object(vs) => T::Object(
            vs.into_iter()
                .map(|(k, v)| (k, json_value_to_client(v)))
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
    let row_format = ok_or_cmd(parse_row_format(flags), command, json_mode);
    if command == "query" && remaining.len() >= 2 && is_ephemeral_data_file(&remaining[0]) {
        let n = remaining
            .iter()
            .take_while(|a| is_ephemeral_data_file(a))
            .count();
        run_ephemeral_query(
            args,
            &remaining[..n],
            remaining.get(n).map_or("", String::as_str),
            json_mode,
            row_format,
            flag_string(flags, "save"),
            flag_bool(flags, "dry-run"),
        );
    }
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap_or_else(|e| {
            eprintln!("{command}: failed to build async runtime: {e}");
            std::process::exit(1);
        });
    let uri = data_connection_uri(flags, args).unwrap_or_else(|| {
        if command != "query" {
            data_usage_error(
                command,
                &format!("red {command} needs a database: add --path <file> or --bind <host:port>"),
                json_mode,
            );
        }
        eprintln!("note: no --path or --bind, so this runs in an empty database that isn't saved");
        "memory://".to_string()
    });
    let client = ok_or_cmd(
        match flag_ne(flags, "path") {
            Some(path) => resolve_storage_profile(flags, "local")
                .and_then(|p| {
                    reddb::api::RedDBOptions::persistent(&path)
                        .with_storage_profile(p)
                        .map_err(|e| format!("storage profile: {e}"))
                })
                .and_then(|opts| {
                    reddb_client::embedded::EmbeddedClient::open_with_options(opts)
                        .map(reddb_client::Reddb::Embedded)
                        .map_err(|e| e.to_string())
                }),
            None => runtime
                .block_on(reddb_client::Reddb::connect(&uri))
                .map_err(|e| e.to_string()),
        },
        command,
        json_mode,
    );
    let run_q = |sql: &str| {
        runtime
            .block_on(client.query(sql))
            .map_err(|e| e.to_string())
    };
    let (result, dry_run): (Result<QueryResult, String>, Option<(&str, String)>) = match command {
        "query" => {
            let sql = remaining.first().map_or("", String::as_str);
            if sql.is_empty() {
                data_usage_error_with_example(
                    "query",
                    "Usage: red query [--path file] <sql>",
                    "Example: red query \"SELECT * FROM users\"",
                    json_mode,
                );
            }
            let params = ok_or_cmd(collect_query_params(args), "query", json_mode);
            let preview = flag_bool(flags, "dry-run").then(|| format!("EXPLAIN {sql}"));
            let target_sql = preview.as_deref().unwrap_or(sql);
            let res = if params.is_empty() {
                runtime.block_on(client.query(target_sql))
            } else {
                runtime.block_on(client.query_with(target_sql, params))
            };
            (res.map_err(|e| e.to_string()), preview.map(|p| (sql, p)))
        }
        "insert" => {
            if remaining.len() < 2 {
                data_usage_error_with_example(
                    "insert",
                    "Usage: red insert <collection> <json> --path <file>",
                    "Example: red insert users '{\"name\": \"Alice\"}' --path ./data.rdb",
                    json_mode,
                );
            }
            let parsed: reddb::json::Value =
                reddb::json::from_str(&remaining[1]).unwrap_or_else(|e| {
                    data_usage_error("insert", &format!("invalid JSON: {e}"), json_mode)
                });
            let reddb::json::Value::Object(obj) = parsed else {
                data_usage_error("insert", "expected a JSON object", json_mode);
            };
            let (mut cols, mut vals) =
                (Vec::with_capacity(obj.len()), Vec::with_capacity(obj.len()));
            for (k, v) in obj {
                cols.push(k);
                vals.push(match v {
                    reddb::json::Value::String(s) | reddb::json::Value::Decimal(s) => {
                        format!("'{}'", s.replace('\'', "''"))
                    }
                    reddb::json::Value::Integer(n) => n.to_string(),
                    reddb::json::Value::Number(n) => n.to_string(),
                    reddb::json::Value::Bool(b) => b.to_string(),
                    reddb::json::Value::Null => "NULL".into(),
                    other => format!(
                        "'{}'",
                        reddb::json::to_string(&other)
                            .unwrap_or_default()
                            .replace('\'', "''")
                    ),
                });
            }
            let sql = format!(
                "INSERT INTO {} ({}) VALUES ({})",
                remaining[0],
                cols.join(", "),
                vals.join(", ")
            );
            (run_q(&sql), None)
        }
        "get" => {
            if remaining.len() < 2 {
                data_usage_error_with_example(
                    "get",
                    "Usage: red get <collection> <id> --path <file>",
                    "Example: red get users 42 --path ./data.rdb",
                    json_mode,
                );
            }
            (
                run_q(&format!(
                    "SELECT * FROM {} WHERE _entity_id = {}",
                    remaining[0], remaining[1]
                )),
                None,
            )
        }
        "delete" => {
            if remaining.len() < 2 {
                data_usage_error_with_example(
                    "delete",
                    "Usage: red delete <collection> <id> --path <file>",
                    "Example: red delete users 42 --path ./data.rdb",
                    json_mode,
                );
            }
            let (coll, raw_id) = (&remaining[0], &remaining[1]);
            let id: u64 = raw_id.parse().unwrap_or_else(|_| {
                data_usage_error(
                    "delete",
                    &format!("expected the rid of the item as a number, got `{raw_id}`"),
                    json_mode,
                )
            });
            let res = match run_q(&format!("DELETE FROM {coll} WHERE rid = {id}")) {
                Ok(r) if r.affected == 0 => Err(format!("`{coll}` has no item with rid {id}")),
                other => other,
            };
            (res, None)
        }
        other => (Err(format!("unsupported data command: {other}")), None),
    };
    let close_res = runtime.block_on(client.close()).map_err(|e| e.to_string());
    let result = ok_or_err(
        result.and_then(|r| close_res.map(|()| r)),
        command,
        json_mode,
    );
    if command == "query" && !json_mode && row_format == RowFormat::Table && dry_run.is_none() {
        if let Some(answer) = remaining.first().and_then(|sql| {
            reddb_client::row_format::format_ask_answer(sql, &result, flag_bool(flags, "verbose"))
        }) {
            println!("{answer}");
            return;
        }
    }
    emit_data_result(command, &result, row_format, json_mode, dry_run);
}

fn data_connection_uri(flags: &HashMap<String, FlagValue>, args: &[String]) -> Option<String> {
    if let Some(path) = flag_ne(flags, "path") {
        return Some(format!("file://{path}"));
    }
    if cli_flag_supplied(args, "bind", 'b') {
        let bind = bind_default(flags);
        return Some(if bind.contains("://") {
            bind
        } else {
            format!("http://{bind}")
        });
    }
    None
}

fn cli_flag_supplied(args: &[String], long: &str, short: char) -> bool {
    let (l, lp, s, sp) = (
        format!("--{long}"),
        format!("--{long}="),
        format!("-{short}"),
        format!("-{short}="),
    );
    args.iter()
        .any(|a| *a == l || a.starts_with(&lp) || *a == s || a.starts_with(&sp))
}

fn data_usage_error_with_example(command: &str, usage: &str, example: &str, json_mode: bool) -> ! {
    if json_mode {
        json_error(command, usage);
    }
    eprintln!("{usage}\n{example}");
    std::process::exit(1);
}

fn data_usage_error(command: &str, usage: &str, json_mode: bool) -> ! {
    if json_mode {
        json_error(command, usage);
    }
    eprintln!("{usage}");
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
        let notice = result.notice.as_deref().map_or(String::new(), |n| {
            format!(",\"notice\":\"{}\"", json_escape(n))
        });
        let body = format!(
            "{{\"statement\":\"{}\",\"affected\":{},\"rows\":{}{notice}}}",
            json_escape(&result.statement),
            result.affected,
            rows.trim_end(),
        );
        let data = match dry_run {
            Some((stmt, preview)) => format!(
                "{{\"statement\":\"explain\",\"dry_run\":true,\"would_run\":\"{}\",\"preview_statement\":\"{}\",\"preview\":{body}}}",
                json_escape(stmt),
                json_escape(&preview),
            ),
            None => body,
        };
        json_ok(command, &data);
        return;
    }
    if let Some((stmt, preview)) = dry_run {
        println!("dry-run: {stmt}\npreview: {preview}");
    }
    if result.statement != "select" && result.rows.is_empty() {
        let s = if result.affected == 1 { "" } else { "s" };
        println!(
            "{} ok ({} row{s} affected)",
            result.statement, result.affected
        );
        return;
    }
    std::io::stdout()
        .write_all(&format_query_result(result, format))
        .expect("write stdout");
}

// DATA COMMANDS END (issue #2124)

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
    let Some(c) = key
        .strip_prefix("red.config.")
        .or_else(|| key.strip_prefix("red."))
    else {
        return Ok(key);
    };
    if c.is_empty() {
        return Err(format!(
            "config key `{key}` has a redundant `red.` prefix but no canonical suffix"
        ));
    }
    Ok(c)
}

fn restored_config_key_winners<R: Read>(
    reader: R,
    contents: &mut dump::Contents,
) -> std::io::Result<HashMap<String, String>> {
    use std::collections::hash_map::Entry;
    let mut winners = HashMap::<String, String>::new();
    let (mut first_empty, mut empty_rows) = (None, 0usize);
    for (index, line) in restore_input_lines(reader).enumerate() {
        let line = line?;
        let Ok(reddb::json::Value::Object(rec)) = reddb::json::from_str(line.trim()) else {
            continue;
        };
        contents.see(&rec);
        let Some(coll) = rec.get("collection").and_then(|v| v.as_str()) else {
            continue;
        };
        let fields = rec.get("fields").and_then(|v| v.as_object());
        if rec.len() == 2 && fields.is_some_and(|f| f.is_empty()) {
            first_empty.get_or_insert(index + 1);
            empty_rows += 1;
            continue;
        }
        if reddb_engine::storage::system_collection_names::canonical_or_self(coll) != "red.config" {
            continue;
        }
        let Some(orig) = fields.and_then(|f| f.get("key")).and_then(|v| v.as_str()) else {
            continue;
        };
        let Ok(canon) = canonical_restored_config_key(orig) else {
            continue;
        };
        match winners.entry(canon.to_string()) {
            Entry::Vacant(e) => {
                e.insert(orig.to_string());
            }
            Entry::Occupied(mut e) if orig == canon || e.get().as_str() != canon => {
                e.insert(orig.to_string());
            }
            Entry::Occupied(_) => {}
        }
    }
    if let Some(line) = first_empty.filter(|_| !contents.has_definitions()) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!(
                "incomplete export: {empty_rows} row(s) without fields, first at line {line}. \
                 No rows restored. Export again from the original database with a current version. \
                 If it is gone, remove these lines to restore the other rows."
            ),
        ));
    }
    Ok(winners)
}

fn normalize_restored_config_key(
    collection: &str,
    fields: &mut reddb::json::Map<String, reddb::json::Value>,
    winners: &HashMap<String, String>,
) -> Result<bool, String> {
    if collection != "red.config" {
        return Ok(true);
    }
    let Some(reddb::json::Value::String(key)) = fields.get_mut("key") else {
        return Ok(true);
    };
    let orig = key.clone();
    let canon = canonical_restored_config_key(&orig)?;
    if marks_bootstrap(canon) || winners.get(canon).is_some_and(|w| w != &orig) {
        return Ok(false);
    }
    *key = canon.to_string();
    Ok(true)
}

fn marks_bootstrap(key: &str) -> bool {
    matches!(
        key,
        "system.bootstrap.completed"
            | "system.bootstrap.preset"
            | "system.bootstrap.first_admin_id"
    )
}

fn restore_input_lines<R: Read>(reader: R) -> impl Iterator<Item = std::io::Result<String>> {
    BufReader::new(reader).lines()
}

fn json_error(command: &str, error: &str) -> ! {
    eprintln!(
        "{{\"ok\":false,\"command\":\"{}\",\"error\":\"{}\"}}",
        json_escape(command),
        json_escape(error)
    );
    std::process::exit(1);
}

fn main() {
    if std::env::args().nth(1).as_deref() != Some("workspace-store") {
        if let Some(name) = reddb::utils::conflicting_secret_env() {
            eprintln!("error: {name} and {name}_FILE are both set; provide exactly one");
            std::process::exit(2);
        }
    }
    #[cfg(all(feature = "mimalloc-allocator", not(target_family = "wasm"), not(test)))]
    reddb::register_allocator_trim_hook(trim_global_allocator_pages);
    reddb::utils::file_mode::restrict_new_file_permissions();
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

fn emit_version(json: bool) {
    if json {
        json_ok(
            "version",
            &format!("{{\"version\":\"{}\"}}", env!("CARGO_PKG_VERSION")),
        );
    } else {
        println!("reddb {}", env!("CARGO_PKG_VERSION"));
    }
}

fn run_server_cmd(cmd: &str, flags: &HashMap<String, FlagValue>, forced_role: Option<&str>) {
    let json = wants_json(flags);
    let (config, startup) = ok_or_fail(build_server_config(flags, forced_role), cmd, json);
    if json {
        eprintln!("{}", server_command_json(cmd, &config));
    }
    if let Err(err) = startup.run(config) {
        if json {
            json_error(cmd, &err.to_string());
        }
        eprintln!("red {cmd}: {err}");
        std::process::exit(server_failure_exit_code(&err));
    }
}

fn pitr_manager(
    flags: &HashMap<String, FlagValue>,
    allow_incomplete: bool,
) -> reddb::storage::wal::PointInTimeRecovery {
    let backend = std::sync::Arc::new(reddb::storage::backend::local::LocalBackend)
        as std::sync::Arc<dyn reddb::storage::backend::RemoteBackend>;
    let snap = flag_string(flags, "snapshot-prefix").unwrap_or_else(|| "./data/snapshots".into());
    let wal = flag_string(flags, "wal-prefix").unwrap_or_else(|| "./data/wal-archive".into());
    reddb::storage::wal::PointInTimeRecovery::new(backend, snap, wal)
        .allow_incomplete(allow_incomplete)
}

fn run_cli() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.first().is_some_and(|a| a == "workspace-store") {
        if let Err(e) = reddb_engine::query::local_database::service::run(&args[1..]) {
            eprintln!("workspace-store: {e}");
            std::process::exit(1);
        }
        return;
    }
    if args.is_empty() {
        print!("{}", cli::commands::main_help_text());
        return;
    }
    if args.first().map(String::as_str) == Some("--complete") {
        let rest: Vec<&str> = args[1..].iter().map(String::as_str).collect();
        for c in cli::complete::complete_partial(&rest, &build_completion_tree()) {
            println!("{c}");
        }
        return;
    }
    let command = identify_command(&args);
    let result = parse_args(command.as_deref(), &args);
    let flags = &result.flags;
    let json = wants_json(flags);
    if flag_bool(flags, "help") {
        let text = command
            .as_deref()
            .and_then(cli::commands::command_help_text)
            .unwrap_or_else(cli::commands::main_help_text);
        print!("{text}");
        return;
    }
    if flag_bool(flags, "version") {
        emit_version(json);
        return;
    }
    if !result.errors.is_empty() {
        if json {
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
    let Some((cmd_str, remaining)) = result.positionals.split_first() else {
        print!("{}", cli::commands::main_help_text());
        return;
    };
    match cmd_str.as_str() {
        "help" => match remaining.first() {
            Some(name) => match cli::commands::command_help_text(name) {
                Some(text) => print!("{text}"),
                None => {
                    eprintln!("Unknown command: {name}\nRun 'red help' for a list of commands.");
                    std::process::exit(1);
                }
            },
            None => print!("{}", cli::commands::main_help_text()),
        },
        "version" => emit_version(json),
        "rest" => println!(
            "{}",
            ok_or_cmd(cli::rest::run(remaining, flags, json), "rest", json)
        ),
        "doctor" => std::process::exit(run_doctor(&result)),
        "bootstrap" => std::process::exit(run_bootstrap_command(flags)),
        "server" => run_server_cmd("server", flags, None),
        "replica" => run_server_cmd("replica", flags, Some("replica")),
        "service" => match remaining.first().map_or("help", String::as_str) {
            "install" => {
                let cfg = ok_or_fail(build_systemd_service_config(flags), "service.install", json);
                let first_steps = cfg.first_start_steps();
                let started = ok_or_fail(install_systemd_service(&cfg), "service.install", json);
                let unit = format!("{}.service", cfg.service_name);
                if json {
                    json_ok(
                        "service.install",
                        &format!(
                            "{{\"unit\":\"{}\",\"path\":\"{}\",\"router_bind\":{},\"grpc_bind\":{},\"http_bind\":{},\"started\":{started}}}",
                            json_escape(&unit),
                            json_escape(&cfg.unit_path().display().to_string()),
                            json_optional_string(cfg.router_bind_addr.as_deref()),
                            json_optional_string(cfg.grpc_bind_addr.as_deref()),
                            json_optional_string(cfg.http_bind_addr.as_deref())
                        ),
                    );
                } else if let (false, Some(steps)) = (started, first_steps) {
                    println!(
                        "Installed {unit}. It isn't started yet, because the certificate file is missing or empty.\n\
                         Create the database with its first administrator, then start the service:\n\n{steps}\n\n\
                         The first command waits for the new password and shows what you type.\n\
                         Keep a copy of the certificate: without it, nobody can open the vault.\n\
                         Then remove it from this shell: unset certificate"
                    );
                } else {
                    println!(
                        "Installed {unit}. It has been running with these options for {} seconds.\nStatus: systemctl status {unit}",
                        SERVICE_START_CHECK.as_secs()
                    );
                }
            }
            "print-unit" => {
                let cfg = ok_or_fail(
                    build_systemd_service_config(flags),
                    "service.print-unit",
                    json,
                );
                let unit = render_systemd_unit(&cfg);
                if json {
                    json_ok("service.print-unit", &format!("{{\"unit\":{unit:?}}}"));
                } else {
                    print!("{unit}");
                }
            }
            _ => {
                if json {
                    json_ok("service", "{\"subcommands\":[\"install\",\"print-unit\"]}");
                } else {
                    print!(
                        "Usage: red service <install|print-unit> [flags]\n\nExamples:\n  \
                         sudo red service install --binary /usr/local/bin/red --bind 0.0.0.0:5050 --path /var/lib/reddb/data.rdb\n  \
                         red service print-unit --http --path /var/lib/reddb/data.rdb --bind 127.0.0.1:5000\n"
                    );
                }
            }
        },
        "rpc" => {
            if !flag_bool(flags, "stdio") {
                eprintln!(
                    "Usage: red rpc --stdio [--memory | --temporary | --path file | --connect grpc://host:port]\n\
                     Only --stdio mode is currently implemented."
                );
                std::process::exit(1);
            }
            let (memory, temporary) = (flag_bool(flags, "memory"), flag_bool(flags, "temporary"));
            let (connect, path) = (flag_ne(flags, "connect"), flag_ne(flags, "path"));
            if [memory, temporary, connect.is_some(), path.is_some()]
                .into_iter()
                .filter(|b| *b)
                .count()
                > 1
            {
                eprintln!(
                    "rpc: --memory, --temporary, --path and --connect are mutually exclusive"
                );
                std::process::exit(1);
            }
            if let Some(connect) = connect {
                let endpoint = match reddb_wire::parse(&connect) {
                    Ok(reddb_wire::ConnectionTarget::Grpc { endpoint }) => endpoint,
                    Ok(_) => {
                        eprintln!("rpc: --connect requires grpc:// or grpcs://");
                        std::process::exit(1);
                    }
                    Err(e) => {
                        eprintln!("rpc: invalid --connect URI: {e}");
                        std::process::exit(1);
                    }
                };
                std::process::exit(reddb::grpc::stdio_remote::run_remote(
                    &endpoint,
                    flag_ne(flags, "token"),
                ));
            }
            let rt = if memory {
                reddb::RedDBRuntime::memory_only().map_err(|e| e.to_string())
            } else {
                open_local_runtime(flags)
            }
            .unwrap_or_else(|e| {
                eprintln!("rpc: {e}");
                std::process::exit(1);
            });
            let code = reddb::rpc_stdio::run(&rt);
            let _ = rt.checkpoint();
            drop(rt);
            std::process::exit(code);
        }
        "query" | "insert" | "get" | "delete" => {
            run_data_command(
                command.as_deref().unwrap_or_default(),
                flags,
                &args,
                remaining,
            );
        }
        "health" => {
            let explicit = flags.contains_key("grpc") || flags.contains_key("http");
            let transport = ok_or_fail(select_transport(flags), "health", json);
            let bind_addr = flag_string(flags, "bind").unwrap_or_else(|| {
                if explicit {
                    transport.default_bind_addr().to_string()
                } else {
                    reddb::service_cli::DEFAULT_ROUTER_BIND_ADDR.to_string()
                }
            });
            let label = if explicit {
                transport.as_str()
            } else {
                "router"
            };
            let check = match transport {
                _ if remaining.first().is_some_and(|w| w == "ready") => {
                    reddb::service_cli::HealthCheck::HttpReady
                }
                _ if !explicit => reddb::service_cli::HealthCheck::AnyPort,
                ServerTransport::Http => reddb::service_cli::HealthCheck::Http,
                _ => reddb::service_cli::HealthCheck::Grpc,
            };
            let answer = check_health(&bind_addr, check);
            let ok = answer.is_ok();
            if json {
                let reason = answer.err().map_or(String::new(), |r| {
                    format!(",\"reason\":\"{}\"", json_escape(&r))
                });
                json_ok(
                    "health",
                    &format!(
                        "{{\"healthy\":{ok},\"transport\":\"{}\",\"address\":\"{}\"{reason}}}",
                        json_escape(label),
                        json_escape(&bind_addr)
                    ),
                );
                if !ok {
                    std::process::exit(1);
                }
            } else if let Err(reason) = answer {
                eprintln!("unreachable {label} {bind_addr}: {reason}");
                std::process::exit(1);
            } else {
                println!("ok {label} {bind_addr}");
            }
        }
        "tick" => {
            let bind_addr = bind_default(flags);
            let (rt, client) = ok_or_fail(operator_http_client(&bind_addr, None), "tick", json);
            let payload = build_tick_payload(
                flag_string(flags, "operations").as_deref(),
                flag_bool(flags, "dry-run"),
            );
            let body = ok_or_fail(
                rt.block_on(client.post_json("/tick", &payload)),
                "tick",
                json,
            );
            if json {
                json_ok("tick", &body);
            } else {
                println!("{body}");
            }
        }
        "migrate-from-redis" => std::process::exit(run_migrate_from_redis_command(flags)),
        "migrate-pager-zone" => std::process::exit(run_migrate_pager_zone_command(flags)),
        "compact" => std::process::exit(run_paged_copy_cmd(
            "compact",
            flags,
            reddb_server::storage::compact::compact_paged,
            |r| r.machine_json(),
            |r| {
                format!("Compacted {} -> {} bytes; verified {} records across {} trees. Source preserved.", r.source_bytes, r.destination_bytes, r.records, r.trees)
            },
        )),
        "recover-paged-wal" => {
            std::process::exit(run_paged_copy_cmd(
                "recover-paged-wal",
                flags,
                |s, d| {
                    if flag_bool(flags, "reconcile-legacy-runtime-catalogs") {
                        reddb_server::storage::compact::recover_paged_wal_reconciling_legacy_runtime_catalogs(s, d)
                    } else {
                        reddb_server::storage::compact::recover_paged_wal(s, d)
                    }
                },
                |r| r.machine_json(),
                |r| {
                    format!("Replayed WAL on a preserved copy and verified {} records. Source preserved.", r.records)
                },
            ))
        }
        "repair-secrets" => std::process::exit(run_repair_secrets_command(flags)),
        "scrub-paged-trees" => std::process::exit(run_scrub_paged_trees_command(flags)),
        "scrub-paged" => std::process::exit(run_scrub_paged_command(flags)),
        "salvage-paged-indexes" => std::process::exit(run_paged_copy_cmd(
            "salvage-paged-indexes",
            flags,
            reddb_server::storage::compact::salvage_paged_indexes,
            |r| r.machine_json(),
            |r| {
                format!("Recovered verified trees into a new directory; {} secondary indexes were discarded for rebuilding, {} pages without an owner were left out. See salvage.json.", r.indexes.len(), r.lost_pages)
            },
        )),
        "salvage-paged-collections" => std::process::exit(run_paged_copy_cmd(
            "salvage-paged-collections",
            flags,
            reddb_server::storage::compact::salvage_paged_collections,
            |r| r.machine_json(),
            |r| {
                format!("Recovered verified collection records; {} collections had damaged pages, {} pages without an owner were left out. Lost record counts and identity high-water marks are unknown. The output is fenced read-only; export verified data into a new store. See salvage.json.", r.collections.len(), r.lost_pages)
            },
        )),
        "salvage" => std::process::exit(run_salvage_command(flags)),
        "status" => {
            if flag_ne(flags, "path").is_none() {
                run_server_status_command(flags, json);
                return;
            }
            let rt = ok_or_fail(open_local_runtime(flags), "status", json);
            let stats = rt.stats();
            let now_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_millis());
            let uptime_ms = now_ms.saturating_sub(stats.started_at_unix_ms);
            let (j_en, j_ret) = (
                reddb::seqn_journal_enabled(),
                reddb::seqn_journal_retention(),
            );
            let (audit, slow) = reddb::tier_wiring::current_log_destinations();
            let (audit_desc, slow_desc) = (audit.describe(), slow.describe());
            if json {
                json_ok(
                    "status",
                    &format!(
                        "{{\"uptime_ms\":{uptime_ms},\"collections\":{},\"entities\":{},\"pid\":{},\"seqn_journal\":{{\"enabled\":{j_en},\"retention\":{j_ret}}},\"logs\":{{\"audit\":\"{}\",\"slow\":\"{}\"}}}}",
                        stats.store.collection_count,
                        stats.store.total_entities,
                        stats.system.pid,
                        json_escape(&audit_desc),
                        json_escape(&slow_desc),
                    ),
                );
            } else {
                println!(
                    "uptime_ms:   {uptime_ms}\ncollections: {}\nentities:    {}\npid:         {}\nhostname:    {}\nos/arch:     {}/{}\nseqn_journal: {} (retention={j_ret})\naudit_log:   {audit_desc}\nslow_log:    {slow_desc}",
                    stats.store.collection_count,
                    stats.store.total_entities,
                    stats.system.pid,
                    stats.system.hostname,
                    stats.system.os,
                    stats.system.arch,
                    if j_en { "enabled" } else { "disabled" },
                );
            }
        }
        "inspect" => run_inspect_command(flags, remaining),
        "mcp" => {
            use reddb_wire::ConnectionTarget as CT;
            let cap = reddb::mcp::capability::McpCapability::from_flags(
                flag_bool(flags, "allow-write"),
                flag_bool(flags, "allow-admin"),
            );
            let opts = resolve_mcp_client_options(flags).unwrap_or_else(|e| {
                eprintln!("red mcp: {e}");
                std::process::exit(1);
            });
            let runtime = match opts {
                Some(o) => match o.target {
                    CT::Memory => reddb::runtime::RedDBRuntime::memory_only().unwrap(),
                    CT::Temporary => reddb::runtime::RedDBRuntime::in_memory().unwrap(),
                    CT::File { path } => reddb::runtime::RedDBRuntime::with_options(
                        reddb::api::RedDBOptions::persistent(&path),
                    )
                    .unwrap(),
                    _ => std::process::exit(run_mcp_remote(o, cap)),
                },
                None => match flag_ne(flags, "path") {
                    Some(p) => reddb::runtime::RedDBRuntime::with_options(
                        reddb::api::RedDBOptions::persistent(&p),
                    )
                    .unwrap(),
                    None => reddb::runtime::RedDBRuntime::in_memory().unwrap(),
                },
            };
            if cap != reddb::mcp::capability::McpCapability::ReadOnly {
                eprintln!("[reddb] MCP session capability: {cap}");
            }
            reddb::mcp::server::McpServer::new(runtime)
                .with_capability(cap)
                .run_stdio();
        }
        "acp" => {
            let runtime = match flag_ne(flags, "path") {
                Some(p) => reddb::runtime::RedDBRuntime::with_options(
                    reddb::api::RedDBOptions::persistent(&p),
                )
                .unwrap(),
                None => reddb::runtime::RedDBRuntime::in_memory().unwrap(),
            };
            reddb::acp::server::AcpServer::new(runtime).run_stdio();
        }
        "auth" => run_auth_command(flags, remaining),
        "connect" => {
            let addr = remaining
                .first()
                .cloned()
                .unwrap_or_else(|| "localhost:6380".into());
            let token = flag_string(flags, "token");
            let verbose = flag_bool(flags, "verbose");
            let one_shot = flag_string(flags, "query");
            let rt = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .expect("tokio runtime");
            rt.block_on(async {
                let mut client = reddb::client::RedDBClient::connect(&addr, token)
                    .await
                    .unwrap_or_else(|e| {
                        let msg = format!("Failed to connect to {addr}: {e}");
                        if json {
                            json_error("connect", &msg);
                        }
                        eprintln!("{msg}");
                        std::process::exit(1);
                    });
                if let Some(q) = one_shot {
                    let out = ok_or_fail(client.query(&q).await, "connect", json);
                    if json {
                        json_ok("connect", &out);
                    } else {
                        println!("{}", reddb_client::repl::display_reply(&q, out, verbose));
                    }
                } else {
                    reddb_client::repl::run_repl_with_verbosity(&mut client, verbose).await;
                }
            });
        }
        "dump" => {
            let summary = ok_or_err(dump::run(flags), "dump", json);
            if summary.secrets > 0 {
                eprintln!(
                    "warning: {} password or secret value(s) aren't in the dump. `red restore` leaves them empty and names them.",
                    summary.secrets
                );
            }
            eprintln!(
                "note: not in this dump: {}",
                summary.not_included.join("; ")
            );
            if json {
                let path = summary.path.as_ref().map_or(String::new(), |p| {
                    format!("\"path\":\"{}\",", json_escape(p))
                });
                json_ok(
                    "dump",
                    &format!(
                        "{{{path}\"rows\":{},\"collections\":{},\"secret_keys\":{}}}",
                        summary.rows, summary.collections, summary.secret_keys
                    ),
                );
            } else if let Some(path) = &summary.path {
                println!(
                    "dumped {} rows from {} collection(s), {} secret key(s) to {path}",
                    summary.rows, summary.collections, summary.secret_keys
                );
            }
        }
        "restore" => run_restore_command(flags, json),
        "pitr-list" => {
            let points = ok_or_err(
                pitr_manager(flags, false).list_restore_points(),
                "pitr-list",
                json,
            );
            if json {
                let items: Vec<_> = points
                    .iter()
                    .map(|p| format!("{{\"snapshot_id\":{},\"snapshot_time\":{},\"wal_segments\":{},\"latest_recoverable_time\":{}}}", p.snapshot_id, p.snapshot_time, p.wal_segment_count, p.latest_recoverable_time))
                    .collect();
                json_ok("pitr-list", &format!("[{}]", items.join(",")));
            } else if points.is_empty() {
                println!("no restore points found");
            } else {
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
        }
        "pitr-restore" => {
            let target_time: u64 = flag_parse(flags, "target-time").unwrap_or(0);
            let Some(dest) = flag_ne(flags, "dest") else {
                if json {
                    json_error("pitr-restore", "--dest is required");
                }
                eprintln!("Usage: red pitr-restore --dest PATH --target-time MS --snapshot-prefix DIR --wal-prefix DIR");
                std::process::exit(1);
            };
            let pitr = pitr_manager(flags, flag_bool(flags, "allow-incomplete"));
            let res = ok_or_err(
                pitr.restore_to(target_time, std::path::Path::new(&dest)),
                "pitr-restore",
                json,
            );
            if json {
                let warn = res.warning.as_deref().map_or(String::new(), |w| {
                    format!(",\"warning\":\"{}\"", json_escape(w))
                });
                json_ok(
                    "pitr-restore",
                    &format!(
                        "{{\"snapshot_used\":{},\"wal_segments_replayed\":{},\"records_applied\":{},\"recovered_to_lsn\":{},\"recovered_to_time\":{}{warn}}}",
                        res.snapshot_used, res.wal_segments_replayed, res.records_applied, res.recovered_to_lsn, res.recovered_to_time
                    ),
                );
            } else {
                println!(
                    "restored to {} at lsn {} (snapshot {}, {} WAL segments, {} records applied)",
                    res.recovered_to_time,
                    res.recovered_to_lsn,
                    res.snapshot_used,
                    res.wal_segments_replayed,
                    res.records_applied
                );
                if let Some(w) = &res.warning {
                    eprintln!("warning: {w}");
                }
            }
        }
        "vcs" => run_vcs_command(flags, remaining),
        "admin" => run_admin_command(flags, remaining),
        "ui" => run_ui_command(flags, remaining),
        cmd => {
            if json {
                json_error("unknown", &format!("Unknown command: {cmd}"));
            }
            eprintln!("Unknown command: {cmd}\n");
            print!("{}", cli::commands::main_help_text());
            std::process::exit(1);
        }
    }
}

fn run_restore_command(flags: &HashMap<String, FlagValue>, json: bool) {
    let Some(input_path) = flag_ne(flags, "input") else {
        if json {
            json_error("restore", "--input / -i is required");
        }
        eprintln!("Usage: red restore -i FILE [--collection NAME] [--path DB]");
        std::process::exit(1);
    };
    let read_fail = |e: std::io::Error| -> ! {
        let m = format!("read failed: {e}");
        if json {
            json_error("restore", &m);
        }
        eprintln!("{m}");
        std::process::exit(1);
    };
    let override_coll = flag_string(flags, "collection");
    let input = std::fs::File::open(&input_path).unwrap_or_else(|e| read_fail(e));
    let mut contents = dump::Contents::default();
    let winners = std::fs::File::open(&input_path)
        .and_then(|f| restored_config_key_winners(f, &mut contents))
        .unwrap_or_else(|e| read_fail(e));
    let rt = ok_or_fail(open_local_runtime(flags), "restore", json);
    let mut secrets = dump::Secrets::new(!contents.has_definitions());
    let mut odd_vectors = dump::OddVectors::default();
    let prep = contents.prepare(
        &rt,
        override_coll.as_deref(),
        flag_bool(flags, "without-definitions"),
    );
    let notes = ok_or_err(
        prep.map_err(|e| format!("{e}. No row was restored.")),
        "restore",
        json,
    );
    let print_notes = || notes.iter().for_each(|n| eprintln!("note: {n}"));
    let mut identities = HashMap::<String, Vec<(String, i64)>>::new();
    let (mut restored, mut errors, mut expired, mut secret_keys) = (0usize, 0usize, 0usize, 0usize);
    let mut owners = reddb::runtime::RestoredOwners::default();
    let mut auth_store: Option<std::sync::Arc<reddb::auth::AuthStore>> = None;
    for (i, line) in restore_input_lines(input).enumerate() {
        let ln = i + 1;
        let line = match line {
            Ok(l) => l,
            Err(e) => {
                errors += 1;
                eprintln!("line {ln}: read failed: {e}");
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
                eprintln!("line {ln}: invalid JSON");
                continue;
            }
        };
        let reddb::json::Value::Object(map) = &parsed else {
            errors += 1;
            continue;
        };
        match map.get("kind").and_then(|v| v.as_str()) {
            Some(k) if k == dump::DEFINITIONS_KIND => continue,
            Some("reddb.vault_entries.v1") => {
                let res = (|| -> Result<usize, String> {
                    if auth_store.is_none() {
                        auth_store = attach_cli_vault(&rt, true)?;
                    }
                    let blob = map
                        .get("blob")
                        .and_then(|v| v.as_str())
                        .ok_or("vault dump requires an encrypted blob")?;
                    let state = reddb::auth::vault::Vault::unseal_logical_export(blob)
                        .map_err(|e| e.to_string())?;
                    let coll = state
                        .kv
                        .get("collection")
                        .ok_or("vault dump requires a collection")?;
                    if !restore_identifier_is_safe(coll) {
                        return Err("invalid vault collection identifier".into());
                    }
                    if override_coll.as_deref().is_some_and(|n| n != coll) {
                        return Err(
                            "encrypted vault collections cannot be renamed during restore".into(),
                        );
                    }
                    let ver = state
                        .kv
                        .get("format_version")
                        .and_then(|v| v.parse::<u32>().ok())
                        .ok_or("invalid vault dump format version")?;
                    let raw = state
                        .kv
                        .get("records")
                        .ok_or("vault dump requires native records")?;
                    let recs: reddb::json::Value =
                        reddb::json::from_str(raw).map_err(|e| e.to_string())?;
                    let recs = recs
                        .as_array()
                        .ok_or("vault dump requires native records")?
                        .iter()
                        .map(|v| {
                            v.as_str()
                                .map(str::to_owned)
                                .ok_or("invalid vault dump record")
                        })
                        .collect::<Result<Vec<_>, _>>()?;
                    rt.import_vault_collection_records(coll, &recs, ver)
                        .map_err(|e| e.to_string())
                })();
                match res {
                    Ok(n) => restored += n,
                    Err(e) => {
                        errors += 1;
                        eprintln!("line {ln}: vault import failed: {e}");
                    }
                }
                continue;
            }
            Some("reddb.vault_kv.v1") => {
                let keys: Vec<String> = map
                    .get("keys")
                    .and_then(|v| v.as_array())
                    .map(|vs| {
                        vs.iter()
                            .filter_map(|v| v.as_str().map(str::to_owned))
                            .collect()
                    })
                    .unwrap_or_default();
                let Some(blob) = map.get("blob").and_then(|v| v.as_str()) else {
                    errors += 1;
                    eprintln!("line {ln}: missing vault export blob");
                    continue;
                };
                if auth_store.is_none() {
                    match attach_cli_vault(&rt, true) {
                        Ok(s) => auth_store = s,
                        Err(e) => {
                            errors += 1;
                            eprintln!("line {ln}: {e}");
                            continue;
                        }
                    }
                }
                let Some(auth) = auth_store.as_ref() else {
                    errors += 1;
                    eprintln!("line {ln}: vault is unavailable");
                    continue;
                };
                match reddb::auth::vault::Vault::unseal_logical_export(blob) {
                    Ok(state) => match auth.vault_kv_try_import(state.kv) {
                        Ok(n) => secret_keys += n,
                        Err(e) => {
                            errors += 1;
                            eprintln!("line {ln}: vault import failed: {e}");
                        }
                    },
                    Err(e) => {
                        errors += 1;
                        eprintln!(
                            "line {ln}: vault import failed: {e}; importing false placeholders"
                        );
                        match auth.vault_kv_try_import_placeholders(&keys) {
                            Ok(n) => secret_keys += n,
                            Err(pe) => {
                                eprintln!("line {ln}: vault placeholder import failed: {pe}")
                            }
                        }
                    }
                }
                continue;
            }
            _ => {}
        }
        let expiry = match dump::expiry(map) {
            Ok(v) => v,
            Err(e) => {
                errors += 1;
                eprintln!("line {ln}: {e}");
                continue;
            }
        };
        let entity_type = match dump::entity_type(map) {
            Ok(v) => v,
            Err(e) => {
                errors += 1;
                eprintln!("line {ln}: {e}");
                continue;
            }
        };
        let emb = map
            .get("collection")
            .and_then(|v| v.as_str())
            .map(str::to_owned);
        let coll = if emb.as_deref().is_some_and(|n| {
            reddb_engine::storage::system_collection_names::canonical_or_self(n) == "red.config"
        }) {
            Some("red.config".to_string())
        } else {
            override_coll.clone().or(emb)
        };
        let (Some(collection), Some(reddb::json::Value::Object(mut obj))) =
            (coll, map.get("fields").cloned())
        else {
            errors += 1;
            continue;
        };
        match normalize_restored_config_key(&collection, &mut obj, &winners) {
            Ok(true) => {}
            Ok(false) => continue,
            Err(e) => {
                errors += 1;
                eprintln!("line {ln}: {e}");
                continue;
            }
        }
        if collection == "red.config" {
            if let Some(key) = obj.get("key").and_then(|k| k.as_str()) {
                let val = obj
                    .get("value")
                    .map(dump::decode_value)
                    .and_then(Result::ok);
                owners.note(key, &val.unwrap_or(reddb_types::Value::Null));
            }
        }
        let empty = match secrets.find(&rt, &collection, entity_type, &mut obj) {
            dump::FoundSecrets::Empty(fields) => fields,
            dump::FoundSecrets::LeaveOut(key) => {
                secrets.left_out(key);
                continue;
            }
        };
        if !restore_identifier_is_safe(&collection) {
            errors += 1;
            eprintln!("line {ln}: unsupported collection identifier");
            continue;
        }
        let (mut cols, mut values, mut invalid) = (Vec::new(), Vec::new(), false);
        for (k, v) in obj.iter() {
            if !restore_identifier_is_safe(k) {
                invalid = true;
                break;
            }
            cols.push(k.clone());
            match dump::decode_value(v) {
                Ok(val) => values.push(val),
                Err(e) => {
                    eprintln!("line {ln}: {e}");
                    invalid = true;
                    break;
                }
            }
        }
        if invalid || cols.is_empty() {
            errors += 1;
            eprintln!("line {ln}: invalid fields or unsupported identifier");
            continue;
        }
        let identity = identities
            .entry(collection.clone())
            .or_insert_with(|| rt.identity_values(&collection).unwrap_or_default());
        for (col, last) in identity {
            if let Some(v) = cols
                .iter()
                .position(|n| n == col)
                .and_then(|at| values[at].as_integer())
            {
                *last = v.max(*last);
            }
        }
        let own_expiry = expiry.is_some();
        let expiry = expiry.unwrap_or_default();
        if expiry
            .expires_at_ms
            .is_some_and(|d| d <= reddb::utils::now_unix_millis())
        {
            expired += 1;
            continue;
        }
        let odd = odd_vectors.find(&rt, &collection, &cols, &values);
        let insert = reddb_rql::ast::InsertQuery {
            table: collection,
            entity_type,
            columns: cols,
            values: vec![values],
            ttl_ms: expiry.ttl_ms,
            expires_at_ms: expiry.expires_at_ms,
            ..Default::default()
        };
        match rt.import_dump_row(insert, own_expiry) {
            Ok(_) => {
                restored += 1;
                secrets.restored(empty);
                odd_vectors.restored(odd);
            }
            Err(e) => {
                errors += 1;
                eprintln!("line {ln}: {e}");
                if !empty.is_empty() {
                    eprintln!("  without its secret in {}", empty.join(", "));
                }
            }
        }
    }
    if expired > 0 {
        eprintln!("note: {expired} row(s) expired since the dump and weren't restored");
    }
    for (coll, columns) in &identities {
        for (col, last) in columns {
            if let Err(e) = rt.advance_identity(coll, col, *last) {
                errors += 1;
                eprintln!("identity column {col} of '{coll}': {e}");
            }
        }
    }
    for (label, res) in [
        (
            "check of the foreign keys",
            rt.check_imported_references().map_err(|e| e.to_string()),
        ),
        (
            "restore of the owners failed",
            owners.store(&rt).map_err(|e| e.to_string()),
        ),
        (
            "restore checkpoint failed",
            rt.checkpoint().map_err(|e| e.to_string()),
        ),
    ] {
        if let Err(e) = res {
            errors += 1;
            eprintln!("{label}: {e}");
        }
    }
    if let Some(note) = secrets.note() {
        eprintln!("note: {note}");
    }
    for w in odd_vectors.warnings() {
        eprintln!("warning: {w}");
    }
    let to_set = secrets.to_set();
    if (errors > 0 || to_set.is_some()) && json {
        let tail = to_set.map(|t| format!(". {t}")).unwrap_or_default();
        print_notes();
        json_error("restore", &format!("partial restore: {restored} rows, {secret_keys} secret key(s), {errors} errors{tail}"));
    }
    if json {
        json_ok(
            "restore",
            &format!(
                "{{\"restored\":{restored},\"secret_keys\":{secret_keys},\"errors\":{errors}}}"
            ),
        );
    } else {
        println!("restored {restored} rows, {secret_keys} secret key(s) ({errors} errors)");
    }
    if let Some(t) = &to_set {
        eprintln!("incomplete: {t}.");
    }
    print_notes();
    if errors > 0 || to_set.is_some() {
        std::process::exit(1);
    }
}

fn canonicalize_file_uri(input: &str) -> Result<String, String> {
    let cwd = std::env::current_dir().map_err(|e| format!("resolve current directory: {e}"))?;
    reddb::server::ui_deeplink::canonicalize_target_uri(input, &cwd)
}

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
        .map_err(|e| e.to_string())
}

enum UiBackend {
    Embedded(Box<reddb::server::RedDBServer>),
    Remote(reddb::server::ui_bridge::RemoteRedwireTarget),
    Direct { ws_url: String },
}

fn ui_handoff_wait_duration() -> Duration {
    env_string("RED_UI_HANDOFF_WAIT_MS")
        .and_then(|v| v.parse::<u64>().ok())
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

fn run_ui_command(flags: &HashMap<String, FlagValue>, remaining: &[String]) {
    use reddb::server::{ui_bridge, ui_deeplink};
    let json = wants_json(flags);
    let token = flag_or_env(flags, "token", "RED_UI_TOKEN");
    let Some(uri) = remaining.first().cloned() else {
        let msg = "red ui requires a <uri> positional (e.g. file://./data.rdb)";
        if json {
            json_error("ui", msg);
        }
        eprintln!("error: {msg}\nRun 'red ui --help' for usage.");
        std::process::exit(1);
    };
    let emit_desktop = |deep_link: &str, canonical: &str, handoff: bool| {
        if json {
            let auth = if handoff { ",\"auth\":\"handoff\"" } else { "" };
            json_ok(
                "ui",
                &format!(
                    "{{\"dispatch\":\"desktop\"{auth},\"deep_link\":\"{}\",\"target\":\"{}\"}}",
                    json_escape(deep_link),
                    json_escape(canonical)
                ),
            );
        } else {
            println!("red ui: handing off to the desktop app\n  {deep_link}");
        }
    };
    let mode = ui_deeplink::DispatchMode::from_flags(
        flag_bool(flags, "server"),
        flag_bool(flags, "desktop"),
    );
    if mode != ui_deeplink::DispatchMode::Server {
        let cwd = ok_or_fail(
            std::env::current_dir().map_err(|e| format!("resolve current directory: {e}")),
            "ui",
            json,
        );
        let canonical = ok_or_fail(ui_deeplink::canonicalize_target_uri(&uri, &cwd), "ui", json);
        let env = ui_deeplink::OsDeepLinkEnv;
        if let Some(tok) = token.clone() {
            if ui_deeplink::DeepLinkEnv::handler_registered(&env) {
                let rt = current_thread_rt().expect("tokio runtime");
                let handoff = rt.block_on(async {
                    let srv = reddb::server::ui_auth::spawn_handoff_server(tok)
                        .await
                        .map_err(|e| format!("start UI credential handoff: {e}"))?;
                    let deep_link =
                        ui_deeplink::build_deep_link_with_handoff(&canonical, &srv.handoff_url());
                    if let Err(e) = ui_deeplink::DeepLinkEnv::open_url(&env, &deep_link) {
                        srv.shutdown().await;
                        return Err(e);
                    }
                    wait_for_ui_handoff(&srv).await;
                    srv.shutdown().await;
                    Ok::<_, String>(deep_link)
                });
                let deep_link = ok_or_fail(
                    handoff.map_err(|e| format!("deep-link dispatch: {e}")),
                    "ui",
                    json,
                );
                emit_desktop(&deep_link, &canonical, true);
                return;
            }
        }
        match ok_or_fail(ui_deeplink::dispatch(mode, &canonical, &env).map_err(|e| format!("deep-link dispatch: {e}")), "ui", json) {
            ui_deeplink::DispatchOutcome::HandedOff { deep_link } => {
                emit_desktop(&deep_link, &canonical, false);
                return;
            }
            ui_deeplink::DispatchOutcome::DesktopNotInstalled => fail(
                "ui",
                json,
                "no redui:// handler registered; the desktop app is not installed. \
                 Install it from https://reddb.io/download, or run `red ui --server <uri>` to use the browser.",
            ),
            ui_deeplink::DispatchOutcome::ServeBrowser { upsell } => {
                if upsell && !json {
                    eprintln!(
                        "note: desktop app not installed — serving the browser UI. \
                         Install it from https://reddb.io/download for a faster native shell."
                    );
                }
            }
        }
    }
    let (target_label, backend) = match ok_or_fail(ui_bridge::classify_ui_target(&uri), "ui", json)
    {
        ui_bridge::UiTarget::File => {
            let file_uri = ok_or_fail(canonicalize_file_uri(&uri), "ui", json);
            let db_path = file_uri
                .strip_prefix("file://")
                .unwrap_or(&file_uri)
                .to_string();
            let runtime = ok_or_fail(
                reddb::RedDBRuntime::with_options(reddb::api::RedDBOptions::persistent(&db_path))
                    .map_err(|e| format!("open {db_path}: {e}")),
                "ui",
                json,
            );
            (
                file_uri,
                UiBackend::Embedded(Box::new(reddb::server::RedDBServer::new(runtime))),
            )
        }
        ui_bridge::UiTarget::Remote(spec) => {
            let ca_pem = flag_ne(flags, "tls-ca").map(|p| {
                ok_or_fail(
                    std::fs::read(&p).map_err(|e| format!("read --tls-ca {p}: {e}")),
                    "ui",
                    json,
                )
            });
            let remote = ui_bridge::RemoteRedwireTarget {
                host: spec.host,
                port: spec.port,
                tls: spec.tls,
                ca_pem,
            };
            (uri.clone(), UiBackend::Remote(remote))
        }
        ui_bridge::UiTarget::Direct { ws_url } => {
            if token.is_some() {
                fail(
                    "ui",
                    json,
                    "red ui --token cannot be injected for red+ws:// direct targets; \
                     use red:// or reds:// so the loopback bridge can hold the token",
                );
            }
            (uri.clone(), UiBackend::Direct { ws_url })
        }
    };
    let ui_dir = Some(match flag_ne(flags, "ui-dir") {
        Some(p) => PathBuf::from(p),
        None => {
            let cache_root = reddb::server::ui_bundle_resolver::reddb_user_cache_root()
                .unwrap_or_else(|_| std::env::temp_dir().join("reddb"));
            ok_or_fail(
                reddb::server::ui_bundle_resolver::resolve_ui_bundle(
                    &cache_root,
                    &reddb::server::ui_bundle_resolver::HttpFetcher,
                )
                .map_err(|e| format!("fetch red-ui bundle: {e}")),
                "ui",
                json,
            )
        }
    });
    let config = ui_bridge::UiBridgeConfig {
        ui_dir,
        port: flag_parse(flags, "port").unwrap_or(0),
        auth_mode: reddb::server::ui_auth::UiAuthMode::resolve(token.is_some(), false),
        injected_token: token,
    };
    let no_browser = flag_bool_env(flags, "no-browser", "RED_UI_NO_BROWSER");
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");
    rt.block_on(async move {
        let spawn = match backend {
            UiBackend::Embedded(s) => ui_bridge::spawn_ui_bridge(*s, config).await,
            UiBackend::Remote(r) => ui_bridge::spawn_ui_bridge_remote(r, config).await,
            UiBackend::Direct { ws_url } => ui_bridge::spawn_direct_ui_server(ws_url, config).await,
        };
        let bridge = ok_or_fail(spawn.map_err(|e| format!("start ui bridge: {e}")), "ui", json);
        let (ui_url, ws_url) = (bridge.ui_url(), bridge.ws_url());
        if json {
            json_ok(
                "ui",
                &format!(
                    "{{\"target\":\"{}\",\"ui_url\":\"{}\",\"ws_url\":\"{}\"}}",
                    json_escape(&target_label),
                    json_escape(&ui_url),
                    json_escape(&ws_url)
                ),
            );
        } else {
            println!("red ui: serving {target_label}\n  UI:      {ui_url}\n  RedWire: {ws_url}\nPress Ctrl-C to stop.");
        }
        if !no_browser {
            if let Err(e) = open_in_browser(&ui_url) {
                eprintln!("note: could not open browser ({e}); open {ui_url} manually");
            }
        }
        let _ = tokio::signal::ctrl_c().await;
        if !json {
            println!("\nred ui: shutting down…");
        }
        bridge.shutdown().await;
    });
}

fn run_migrate_from_redis_command(flags: &HashMap<String, FlagValue>) -> i32 {
    let json = wants_json(flags);
    let phase = flag_ne(flags, "phase").unwrap_or_else(|| "dry-run".into());
    let namespace = flag_ne(flags, "namespace").unwrap_or_else(|| "redis-migration".into());
    if phase == "dual-write" {
        return exit_err(
            "migrate-from-redis",
            json,
            2,
            "red migrate-from-redis does not own the dual-write shadow phase; use the documented application-owned helper pattern in docs/legacy/guides/migrate-redis-to-blob-cache.md",
        );
    }
    if phase != "dry-run" {
        return exit_err(
            "migrate-from-redis",
            json,
            2,
            format!("unsupported migration phase '{phase}'; supported phases: dry-run, dual-write"),
        );
    }
    if !flag_bool(flags, "dry-run") {
        return exit_err(
            "migrate-from-redis",
            json,
            2,
            "only --dry-run is supported; dual-write must stay in the application-owned helper",
        );
    }
    let Some(redis_url) = flag_ne(flags, "redis-url") else {
        return exit_err(
            "migrate-from-redis",
            json,
            2,
            "--redis-url is required for migrate-from-redis --dry-run",
        );
    };
    if let Err(err) = validate_redis_tcp_connectivity(&redis_url) {
        return exit_err(
            "migrate-from-redis",
            json,
            1,
            format!("Redis connectivity check failed: {err}"),
        );
    }
    if let Err(err) = open_local_runtime(flags) {
        return exit_err(
            "migrate-from-redis",
            json,
            1,
            format!("RedDB connectivity check failed: {err}"),
        );
    }
    if json {
        json_ok(
            "migrate-from-redis",
            &format!(
                "{{\"mode\":\"dry-run\",\"redis_reachable\":true,\"reddb_reachable\":true,\"namespace\":\"{}\",\"entries_scanned\":0,\"entries_written\":0,\"mismatch_count\":0}}",
                json_escape(&namespace)
            ),
        );
    } else {
        println!(
            "migrate-from-redis dry-run ok\nredis_reachable: true\nreddb_reachable: true\n\
             namespace: {namespace}\nentries_scanned: 0\nentries_written: 0\nmismatch_count: 0"
        );
    }
    0
}

fn run_paged_copy_cmd<R>(
    cmd: &str,
    flags: &HashMap<String, FlagValue>,
    run: impl FnOnce(&std::path::Path, &std::path::Path) -> Result<R, Box<dyn std::error::Error>>,
    to_json: impl FnOnce(&R) -> String,
    to_human: impl FnOnce(&R) -> String,
) -> i32 {
    let json = wants_json(flags);
    let res = (|| {
        let src = flag_ne(flags, "source").ok_or("--source is required")?;
        let dst = flag_ne(flags, "destination-dir")
            .ok_or("--destination-dir is required and must not exist")?;
        run(std::path::Path::new(&src), std::path::Path::new(&dst))
    })();
    match res {
        Ok(report) => {
            if json {
                json_ok(cmd, &to_json(&report));
            } else {
                println!("{}", to_human(&report));
            }
            0
        }
        Err(e) => exit_err(cmd, json, 1, e),
    }
}

fn run_repair_secrets_command(flags: &HashMap<String, FlagValue>) -> i32 {
    let json = wants_json(flags);
    let destination = flag_ne(flags, "destination-dir");
    let open = |path: &std::path::Path, read_only: bool| {
        let mut flags = flags.clone();
        flags.insert(
            "path".to_string(),
            FlagValue::Str(path.to_string_lossy().into_owned()),
        );
        open_local_runtime_with(&flags, |o| {
            o.with_read_only(read_only).with_background_work(false)
        })
    };
    let result = (|| -> Result<_, Box<dyn std::error::Error>> {
        let source = flag_ne(flags, "source").ok_or("--source is required")?;
        let source = std::path::Path::new(&source);
        if !source.is_file() {
            return Err(format!("{} is not a file", source.display()).into());
        }
        let Some(destination) = &destination else {
            return Ok(open(source, true)?.plaintext_secret_report()?);
        };
        reddb_server::runtime::repair_secrets::repair_plaintext_secrets(
            source,
            std::path::Path::new(destination),
            &|path, read_only| {
                let rt = open(path, read_only)?;
                if !read_only {
                    if let Some(auth) = attach_cli_vault(&rt, false)? {
                        auth.ensure_vault_secret_key();
                    }
                }
                Ok(rt)
            },
        )
    })();
    let report = match result {
        Ok(r) => r,
        Err(e) => return exit_err("repair-secrets", json, 1, e),
    };
    if json {
        json_ok("repair-secrets", &report.machine_json());
        return i32::from(!report.is_clean());
    }
    let state = if destination.is_some() {
        "repaired"
    } else {
        "readable"
    };
    println!(
        "{} rows with readable secrets or passwords in {} collections",
        report.rows.values().sum::<u64>(),
        report.rows.len()
    );
    for (coll, rows) in &report.rows {
        println!("  {coll}: {rows} {state}");
    }
    for (coll, rows) in &report.unknown {
        println!("  {coll}: {rows} not repaired, check these rows yourself");
    }
    for file in &report.files {
        println!("  {} still contains a readable secret", file.display());
    }
    match destination {
        Some(dst) => println!(
            "The repaired database is in {dst}. The old folder, its replicas and \
             its backups still contain the readable values: replace and delete them."
        ),
        None if report.rows.is_empty() => {}
        None => println!("Nothing was changed. Add --destination-dir to write a repaired copy."),
    }
    i32::from(!report.is_clean())
}

fn scrub_findings_json(
    findings: &[reddb_server::storage::compact::PagedTreeFinding],
) -> Vec<reddb::json::Value> {
    findings
        .iter()
        .map(|f| {
            reddb::json!({
                "collection": f.collection.clone(),
                "tree": f.tree.clone(),
                "root_page": f.root_page,
                "reason": f.reason.clone(),
            })
        })
        .collect()
}

fn print_scrub_findings(findings: &[reddb_server::storage::compact::PagedTreeFinding]) {
    for f in findings {
        println!(
            "{} / {} (root {}): {}",
            f.collection, f.tree, f.root_page, f.reason
        );
    }
}

fn run_scrub_paged_trees_command(flags: &HashMap<String, FlagValue>) -> i32 {
    let json = wants_json(flags);
    let res = (|| {
        let src = flag_ne(flags, "source").ok_or("--source is required")?;
        reddb_server::storage::compact::scrub_paged_trees(std::path::Path::new(&src))
    })();
    let report = match res {
        Ok(r) => r,
        Err(e) => return exit_err("scrub-paged-trees", json, 1, e),
    };
    if json {
        let val = reddb::json!({
            "scope": "paged_trees_only",
            "trees_verified": report.trees_verified,
            "records_verified": report.records_verified,
            "findings": scrub_findings_json(&report.findings),
        });
        json_ok("scrub-paged-trees", &val.to_string_compact());
    } else {
        println!(
            "Tree-only diagnostic: {} trees and {} records verified; {} findings.\n\
             Vault, physical assets, logical index correctness and replica state were not checked.",
            report.trees_verified,
            report.records_verified,
            report.findings.len()
        );
        print_scrub_findings(&report.findings);
    }
    i32::from(!report.findings.is_empty())
}

fn run_scrub_paged_command(flags: &HashMap<String, FlagValue>) -> i32 {
    let json = wants_json(flags);
    let res = (|| {
        let src = flag_ne(flags, "source").ok_or("--source is required")?;
        reddb_server::storage::compact::scrub_paged(std::path::Path::new(&src))
    })();
    let report = match res {
        Ok(r) => r,
        Err(e) => return exit_err("scrub-paged", json, 1, e),
    };
    if json {
        let val = reddb::json!({
            "scope": "supported_offline_paged_layout",
            "trees_verified": report.trees.trees_verified,
            "records_verified": report.trees.records_verified,
            "assets_verified": report.assets_verified,
            "unclassified_pages": report.unclassified_pages,
            "page_generation_freshness_verified": false,
            "findings": scrub_findings_json(&report.trees.findings),
        });
        json_ok("scrub-paged", &val.to_string_compact());
    } else {
        println!(
            "Verified {} trees and {} records; {} findings. Auxiliary assets verified: {}; unclassified pages: {}.\n\
             Checksums do not establish that every page is the latest published generation.",
            report.trees.trees_verified,
            report.trees.records_verified,
            report.trees.findings.len(),
            report.assets_verified,
            report.unclassified_pages
        );
        print_scrub_findings(&report.trees.findings);
    }
    i32::from(
        !(report.trees.findings.is_empty()
            && report.assets_verified
            && report.unclassified_pages == 0),
    )
}

fn run_salvage_command(flags: &HashMap<String, FlagValue>) -> i32 {
    let json = wants_json(flags);
    let Some(source) = flag_ne(flags, "source") else {
        return exit_err("salvage", json, 2, "--source is required for salvage");
    };
    let Some(destination) = flag_ne(flags, "destination") else {
        return exit_err("salvage", json, 2, "--destination is required for salvage");
    };
    match reddb_file::salvage_embedded_store(&source, &destination) {
        Ok(report) => {
            if json {
                match report.machine_json() {
                    Ok(data) => json_ok("salvage", &data),
                    Err(e) => json_error("salvage", &e.to_string()),
                }
            } else {
                println!("{}", report.human_summary());
            }
            0
        }
        Err(e) => exit_err("salvage", json, 1, e),
    }
}

fn run_migrate_pager_zone_command(flags: &HashMap<String, FlagValue>) -> i32 {
    let json = wants_json(flags);
    let Some(path) = flag_ne(flags, "path") else {
        return exit_err(
            "migrate-pager-zone",
            json,
            2,
            "--path is required for migrate-pager-zone",
        );
    };
    match reddb::pager_zone_migration::migrate_to_zoned(std::path::Path::new(&path)) {
        Ok(r) => {
            if json {
                json_ok(
                    "migrate-pager-zone",
                    &format!(
                        "{{\"data_path\":\"{}\",\"backup_path\":\"{}\",\"removed_sidecars\":{},\"header_recovered_from_shadow\":{},\"manifest_recovered_from_shadow\":{}}}",
                        json_escape(&r.data_path.to_string_lossy()),
                        json_escape(&r.backup_path.to_string_lossy()),
                        r.removed_sidecars.len(),
                        r.header_recovered_from_shadow,
                        r.manifest_recovered_from_shadow,
                    ),
                );
            } else {
                println!(
                    "migrated {} to the zoned .rdb format; rollback copy retained at {}",
                    r.data_path.display(),
                    r.backup_path.display()
                );
            }
            0
        }
        Err(e) => exit_err("migrate-pager-zone", json, 1, e),
    }
}

fn validate_redis_tcp_connectivity(redis_url: &str) -> Result<(), String> {
    let addr = redis_socket_addr(redis_url)?;
    let sockaddr = addr
        .to_socket_addrs()
        .map_err(|e| format!("resolve {addr}: {e}"))?
        .next()
        .ok_or_else(|| format!("resolve {addr}: no addresses"))?;
    std::net::TcpStream::connect_timeout(&sockaddr, Duration::from_secs(1))
        .map(|_| ())
        .map_err(|e| format!("connect {addr}: {e}"))
}

fn redis_socket_addr(redis_url: &str) -> Result<String, String> {
    let without_scheme = if let Some(rest) = redis_url.strip_prefix("redis://") {
        rest
    } else if redis_url.contains("://") {
        return Err("only redis:// URLs are supported for dry-run validation".into());
    } else {
        redis_url
    };
    let host_port = without_scheme
        .split('/')
        .next()
        .unwrap_or_default()
        .rsplit('@')
        .next()
        .unwrap_or_default();
    if host_port.is_empty() {
        return Err("missing Redis host".into());
    }
    if !host_port
        .rsplit(':')
        .next()
        .is_some_and(|p| !p.is_empty() && p.as_bytes().iter().all(u8::is_ascii_digit))
    {
        return Err("Redis URL must include host:port".into());
    }
    Ok(host_port.to_string())
}

fn run_vcs_command(flags: &HashMap<String, FlagValue>, remaining: &[String]) {
    use reddb::application::*;
    let json = wants_json(flags);
    let sub = remaining.first().map_or("help", String::as_str);
    let args: Vec<&str> = remaining.iter().skip(1).map(String::as_str).collect();
    if sub == "impact" {
        match vcs_impact::run(flags, &args) {
            Ok(text) if json => json_ok("vcs.impact", &text),
            Ok(text) => print!("{text}"),
            Err(e) => {
                if json {
                    json_error("vcs.impact", &e);
                }
                eprintln!("vcs impact error: {e}");
                std::process::exit(1);
            }
        }
        return;
    }
    let rt = ok_or_err(open_local_runtime(flags), "vcs", json);
    let connection_id: u64 = flag_parse(flags, "connection").unwrap_or(1);
    let author = Author {
        name: flag_string(flags, "author").unwrap_or_else(|| "reddb".into()),
        email: flag_string(flags, "email").unwrap_or_else(|| "reddb@localhost".into()),
    };
    let vcs = VcsUseCases::new(&rt);
    let str_arr = |xs: &[String]| {
        format!(
            "[{}]",
            xs.iter()
                .map(|s| format!("\"{}\"", json_escape(s)))
                .collect::<Vec<_>>()
                .join(",")
        )
    };
    let ref_json = |r: &Ref| {
        format!(
            "{{\"name\":\"{}\",\"target\":\"{}\"}}",
            json_escape(&r.name),
            json_escape(&r.target)
        )
    };
    let fmt_ref = |kind: &str, r: Ref| {
        if json {
            ref_json(&r)
        } else {
            format!("{kind} {} -> {}\n", r.name, r.target)
        }
    };
    let fmt_refs = |refs: Vec<Ref>| {
        if json {
            format!(
                "[{}]",
                refs.iter().map(ref_json).collect::<Vec<_>>().join(",")
            )
        } else {
            refs.into_iter()
                .map(|r| format!("{}\t{}\n", r.name, r.target))
                .collect()
        }
    };
    let outcome: Result<String, String> = match sub {
        "commit" => {
            let message = flag_string(flags, "message")
                .or_else(|| args.first().map(|s| (*s).to_string()))
                .unwrap_or_else(|| "no message".into());
            vcs.commit(CreateCommitInput { connection_id, message, author, allow_empty: true, ..Default::default() })
                .map(|c| {
                    if json {
                        format!("{{\"hash\":\"{}\",\"height\":{},\"parents\":{}}}", json_escape(&c.hash), c.height, str_arr(&c.parents))
                    } else {
                        format!("commit {}\nHeight {}\nMessage: {}\n", c.hash, c.height, c.message)
                    }
                })
                .map_err(|e| e.to_string())
        }
        "branch" => match args.first() {
            None => Err("usage: red vcs branch <name> [--from ref]".into()),
            Some(&name) => vcs
                .branch_create(CreateBranchInput { name: name.into(), from: flag_string(flags, "from"), connection_id })
                .map(|r| fmt_ref("branch", r))
                .map_err(|e| e.to_string()),
        },
        "branches" => vcs.branch_list().map(fmt_refs).map_err(|e| e.to_string()),
        "tag" => match args.first() {
            None => Err("usage: red vcs tag <name> [target]".into()),
            Some(&name) => {
                let target = args.get(1).map(|s| (*s).to_string()).or_else(|| flag_string(flags, "from")).unwrap_or_else(|| "main".into());
                vcs.tag(CreateTagInput { name: name.into(), target, annotation: None })
                    .map(|r| fmt_ref("tag", r))
                    .map_err(|e| e.to_string())
            }
        },
        "tags" => vcs.tag_list().map(fmt_refs).map_err(|e| e.to_string()),
        "checkout" => match args.first() {
            None => Err("usage: red vcs checkout <branch|tag|commit>".into()),
            Some(&t) => {
                let target = if t.len() == 64 && t.chars().all(|c| c.is_ascii_hexdigit()) {
                    CheckoutTarget::Commit(t.into())
                } else if t.starts_with("refs/tags/") {
                    CheckoutTarget::Tag(t.into())
                } else {
                    CheckoutTarget::Branch(t.into())
                };
                vcs.checkout(CheckoutInput { connection_id, target, force: false })
                    .map(|r| if json { format!("{{\"ref\":\"{}\"}}", json_escape(&r.name)) } else { format!("switched to {}\n", r.name) })
                    .map_err(|e| e.to_string())
            }
        },
        "merge" => match args.first().map(|s| (*s).to_string()).or_else(|| flag_string(flags, "from")) {
            None => Err("usage: red vcs merge <branch>".into()),
            Some(from) => {
                let strategy = if flag_bool(flags, "ff-only") {
                    MergeStrategy::FastForwardOnly
                } else if flag_bool(flags, "no-ff") {
                    MergeStrategy::NoFastForward
                } else {
                    MergeStrategy::Auto
                };
                vcs.merge(MergeInput {
                    connection_id,
                    from,
                    opts: MergeOpts { strategy, message: flag_string(flags, "message"), abort_on_conflict: false },
                    author,
                })
                .map(|o| {
                    if json {
                        format!(
                            "{{\"fast_forward\":{},\"conflicts\":{},\"commit\":{}}}",
                            o.fast_forward,
                            o.conflicts.len(),
                            json_optional_string(o.merge_commit.as_ref().map(|c| c.hash.as_str()))
                        )
                    } else if o.fast_forward {
                        "fast-forward\n".into()
                    } else {
                        format!(
                            "merged (non-ff)\ncommit {}\nmerge_state {}\n",
                            o.merge_commit.as_ref().map_or("?", |c| c.hash.as_str()),
                            o.merge_state_id.as_deref().unwrap_or("?")
                        )
                    }
                })
                .map_err(|e| e.to_string())
            }
        },
        "log" => vcs
            .log(LogInput {
                connection_id,
                range: LogRange {
                    to: flag_string(flags, "to").or_else(|| flag_string(flags, "branch")),
                    from: flag_string(flags, "from"),
                    limit: Some(flag_parse(flags, "limit").unwrap_or(20)),
                    ..Default::default()
                },
            })
            .map(|commits| {
                if json {
                    let items: Vec<_> = commits
                        .iter()
                        .map(|c| format!("{{\"hash\":\"{}\",\"height\":{},\"message\":\"{}\",\"author\":\"{}\"}}", json_escape(&c.hash), c.height, json_escape(&c.message), json_escape(&c.author.name)))
                        .collect();
                    format!("[{}]", items.join(","))
                } else {
                    commits
                        .into_iter()
                        .map(|c| format!("commit {}\nAuthor: {} <{}>\n\n    {}\n\n", c.hash, c.author.name, c.author.email, c.message))
                        .collect()
                }
            })
            .map_err(|e| e.to_string()),
        "status" => vcs
            .status(StatusInput { connection_id })
            .map(|s| {
                if json {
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
            (Some(&a), Some(&b)) => vcs
                .lca(a, b)
                .map(|h| {
                    if json {
                        format!("{{\"lca\":{}}}", json_optional_string(h.as_deref()))
                    } else {
                        h.map_or_else(|| "(no common ancestor)\n".into(), |h| format!("{h}\n"))
                    }
                })
                .map_err(|e| e.to_string()),
            _ => Err("usage: red vcs lca <a> <b>".into()),
        },
        "resolve" => match args.first() {
            None => Err("usage: red vcs resolve <ref|hash|prefix>".into()),
            Some(&spec) => vcs
                .resolve_commitish(spec)
                .map(|h| if json { format!("{{\"hash\":\"{}\"}}", json_escape(&h)) } else { format!("{h}\n") })
                .map_err(|e| e.to_string()),
        },
        "versioned" => {
            let action = args.first().copied().unwrap_or("list");
            match action {
                "list" => vcs
                    .list_versioned()
                    .map(|list| {
                        if json {
                            str_arr(&list)
                        } else if list.is_empty() {
                            "(no versioned collections)\n".into()
                        } else {
                            list.into_iter().map(|s| format!("{s}\n")).collect()
                        }
                    })
                    .map_err(|e| e.to_string()),
                "on" | "enable" | "add" | "off" | "disable" | "remove" => {
                    let on = matches!(action, "on" | "enable" | "add");
                    match args.get(1) {
                        None => Err(format!("usage: red vcs versioned {} <collection>", if on { "on" } else { "off" })),
                        Some(&coll) => vcs
                            .set_versioned(coll, on)
                            .map(|()| {
                                if json {
                                    format!("{{\"collection\":\"{}\",\"versioned\":{on}}}", json_escape(coll))
                                } else {
                                    format!("opted {}: {coll}\n", if on { "in" } else { "out" })
                                }
                            })
                            .map_err(|e| e.to_string()),
                    }
                }
                "check" => match args.get(1) {
                    None => Err("usage: red vcs versioned check <collection>".into()),
                    Some(&coll) => vcs
                        .is_versioned(coll)
                        .map(|b| {
                            if json {
                                format!("{{\"collection\":\"{}\",\"versioned\":{b}}}", json_escape(coll))
                            } else if b {
                                format!("{coll}: versioned\n")
                            } else {
                                format!("{coll}: NOT versioned\n")
                            }
                        })
                        .map_err(|e| e.to_string()),
                },
                _ => Err(format!("usage: red vcs versioned [list|on|off|check] <collection>\ngot: {action}")),
            }
        }
        "reset" => match args.first() {
            None => Err("usage: red vcs reset <ref|hash> [--mode soft|mixed|hard]".into()),
            Some(&target) => {
                let mode_str = flag_string(flags, "mode").unwrap_or_else(|| "mixed".into());
                let mode = match mode_str.as_str() {
                    "soft" => ResetMode::Soft,
                    "hard" => ResetMode::Hard,
                    _ => ResetMode::Mixed,
                };
                vcs.reset(ResetInput { connection_id, target: target.into(), mode })
                    .map(|()| if json { "{\"ok\":true}".into() } else { format!("reset ({mode_str}) to {target}\n") })
                    .map_err(|e| e.to_string())
            }
        },
        _ => Err(format!(
            "Unknown vcs subcommand `{sub}`\n\n\
             Usage: red vcs <commit|branch|branches|tag|tags|checkout|merge|reset|log|status|lca|resolve|versioned|impact> [args] [flags]\n"
        )),
    };
    emit_vcs_result(&rt, sub, json, outcome);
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
        Err(err) => {
            if json_mode {
                json_error(&format!("vcs.{subcommand}"), &err);
            }
            eprintln!("vcs {subcommand} error: {err}");
            std::process::exit(1);
        }
    }
}

fn identify_command(args: &[String]) -> Option<String> {
    args.iter()
        .take_while(|a| *a != "--")
        .find(|a| !a.starts_with('-'))
        .cloned()
}

#[allow(clippy::type_complexity)]
fn build_completion_tree() -> Vec<(String, Vec<(String, Vec<String>)>)> {
    fn leaf<T>(s: &str) -> (String, Vec<T>) {
        (s.to_string(), vec![])
    }
    let pre = "server service replica query insert get delete tick migrate-from-redis migrate-pager-zone salvage compact recover-paged-wal repair-secrets scrub-paged-trees scrub-paged salvage-paged-indexes salvage-paged-collections health";
    let mut tree: Vec<_> = pre.split_whitespace().map(leaf).collect();
    let colls = "list show stats drop truncate"
        .split_whitespace()
        .map(str::to_string)
        .collect();
    tree.push((
        "admin".into(),
        vec![
            ("collections".into(), colls),
            ("indices".into(), vec!["list".into()]),
            ("policies".into(), vec!["list".into()]),
            leaf("query"),
            leaf("cache"),
        ],
    ));
    tree.extend(
        "status mcp acp connect version"
            .split_whitespace()
            .map(leaf),
    );
    tree
}

fn parse_args(command: Option<&str>, args: &[String]) -> cli::schema::SchemaResult {
    let mut flags = cli::commands::flags_for_command(command);
    if command == Some("server") {
        flags = reddb::cli::types::without_role_default(flags);
    }
    cli::schema::SchemaParser::new(flags).parse(&cli::token::tokenize(args))
}

fn bind_addr_port(addr: &str) -> Option<u16> {
    addr.rsplit(':').next().and_then(|p| p.parse::<u16>().ok())
}

fn build_server_config(
    flags: &HashMap<String, FlagValue>,
    forced_role: Option<&str>,
) -> Result<(ServerCommandConfig, ServerStartup), String> {
    let (grpc_flag, http_flag) = (flag_bool(flags, "grpc"), flag_bool(flags, "http"));
    let (grpc_f, grpc_e) = (
        flag_ne(flags, "grpc-bind"),
        env_string("REDDB_GRPC_BIND_ADDR"),
    );
    let (http_f, http_e) = (
        flag_ne(flags, "http-bind"),
        env_string("REDDB_HTTP_BIND_ADDR"),
    );
    let (explicit_grpc_bind, explicit_http_bind) = (
        grpc_f.clone().or(grpc_e.clone()),
        http_f.clone().or(http_e.clone()),
    );
    let legacy_f = flag_ne(flags, "bind");
    let legacy_e = (explicit_grpc_bind.is_none() && explicit_http_bind.is_none())
        .then(|| env_string("REDDB_BIND_ADDR"))
        .flatten();
    let legacy_bind = legacy_f.clone().or_else(|| legacy_e.clone());
    let (wire_f, wire_e) = (
        flag_ne(flags, "wire-bind"),
        env_string("REDDB_WIRE_BIND_ADDR"),
    );
    let mut wire_bind_addr = wire_f.clone().or(wire_e.clone());
    let wire_tls_bind_addr = flag_ne(flags, "wire-tls-bind");
    if let (Some(tls_addr), Some(wire_addr)) = (&wire_tls_bind_addr, &wire_bind_addr) {
        if matches!((bind_addr_port(tls_addr), bind_addr_port(wire_addr)), (Some(a), Some(b)) if a == b)
        {
            if wire_f.is_some() {
                return Err(format!("--wire-bind {wire_addr} and --wire-tls-bind {tls_addr} target the same port; pick distinct ports"));
            }
            eprintln!(
                "warning: REDDB_WIRE_BIND_ADDR={wire_addr} targets the same port as --wire-tls-bind {tls_addr}; \
                 suppressing the plaintext wire listener (the TLS listener owns the port)"
            );
            wire_bind_addr = None;
        }
    }
    let pg_bind_addr = flag_ne(flags, "pg-bind");
    let op_boot = resolve_operational_bootstrap(flags, forced_role)?;
    let data_only = op_boot.node_role == reddb::operational_bootstrap::OperationalNodeRole::Data;
    let grpc_tls_bind_addr = env_trimmed("REDDB_GRPC_TLS_BIND");
    if data_only
        && (legacy_bind.is_some() || explicit_grpc_bind.is_none() && grpc_tls_bind_addr.is_none())
    {
        return Err(
            "data requires --grpc-bind or REDDB_GRPC_TLS_BIND without a shared --bind".into(),
        );
    }
    let router_bind_addr = (!data_only
        && explicit_grpc_bind.is_none()
        && explicit_http_bind.is_none()
        && wire_bind_addr.is_none()
        && wire_tls_bind_addr.is_none()
        && pg_bind_addr.is_none()
        && !grpc_flag
        && !http_flag)
        .then(|| {
            legacy_bind
                .clone()
                .unwrap_or_else(|| reddb::service_cli::DEFAULT_ROUTER_BIND_ADDR.to_string())
        });
    let should_resolve_grpc_http = grpc_flag
        || http_flag
        || explicit_grpc_bind.is_some()
        || explicit_http_bind.is_some()
        || legacy_bind.is_some();
    let (grpc_bind_addr, http_bind_addr) = if router_bind_addr.is_none() && should_resolve_grpc_http
    {
        resolve_server_binds(flags)?
    } else {
        (None, None)
    };
    let legacy_explicit = legacy_f.is_some() || legacy_e.is_some();
    let grpc_bind_explicit = grpc_f.is_some()
        || grpc_e.is_some()
        || (legacy_explicit && grpc_bind_addr.is_some() && http_bind_addr.is_none());
    let http_bind_explicit = http_f.is_some()
        || http_e.is_some()
        || (legacy_explicit && http_bind_addr.is_some() && grpc_bind_addr.is_none());
    let path = resolve_server_path(flags).map(PathBuf::from);
    let primary_addr = flag_or_env(flags, "primary-addr", "REDDB_PRIMARY_ADDR");
    if op_boot.node_role == reddb::operational_bootstrap::OperationalNodeRole::Sensor
        && primary_addr.is_some()
    {
        return Err("sensor cannot use --primary-addr or REDDB_PRIMARY_ADDR".into());
    }
    let startup = ServerStartup::resolve(&op_boot, flag_ne(flags, "startup-policy").as_deref())?;
    let no_auth =
        flag_bool(flags, "no-auth") || flag_bool(flags, "dev") || env_truthy("REDDB_NO_AUTH");
    validate_auth_bootstrap_env_for_cluster_shape(
        op_boot.topology,
        op_boot.storage_profile,
        no_auth,
    )?;
    let mut telemetry = build_telemetry_config(flags, path.as_deref());
    if forced_role != Some("replica") && !telemetry.format_explicit {
        telemetry.format = reddb::telemetry::LogFormat::Pretty;
    }
    let ws_allowed_origins = flag_trimmed(flags, "ws-allowed-origins")
        .or_else(|| flag_trimmed(flags, "ws-allowed-origin"))
        .or_else(|| env_string("REDDB_WS_ALLOWED_ORIGINS"))
        .or_else(|| env_string("RED_WS_ALLOWED_ORIGINS"))
        .map(|raw| reddb::service_cli::parse_ws_allowed_origins(&raw))
        .unwrap_or_default();
    let config = ServerCommandConfig {
        path,
        router_bind_addr,
        router_bind_explicit: legacy_explicit,
        grpc_bind_addr,
        grpc_bind_explicit,
        grpc_tls_bind_addr,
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
        wire_bind_explicit: wire_f.is_some() || wire_e.is_some(),
        wire_tls_bind_addr,
        wire_tls_cert: flag_ne(flags, "wire-tls-cert").map(PathBuf::from),
        wire_tls_key: flag_ne(flags, "wire-tls-key").map(PathBuf::from),
        pg_bind_addr,
        create_if_missing: !flag_bool(flags, "no-create-if-missing"),
        bounded_disk_residency: flag_bool(flags, "bounded-disk-residency"),
        read_only: flag_bool(flags, "read-only"),
        role: op_boot.process_role,
        primary_addr,
        storage_profile: op_boot.storage_profile,
        auth: flag_bool_env(flags, "auth", "REDDB_AUTH"),
        require_auth: flag_bool_env(flags, "require-auth", "REDDB_REQUIRE_AUTH"),
        vault: flag_bool_env(flags, "vault", "REDDB_VAULT"),
        no_auth,
        workers: flag_parse(flags, "workers"),
        telemetry: Some(telemetry),
        http_limits_cli: build_http_limits_cli_input(flags)?,
        ui: flag_bool(flags, "ui"),
        ui_dir: flag_ne(flags, "ui-dir").map(PathBuf::from),
        bootstrap: build_bootstrap_config(flags)?,
    };
    Ok((config, startup))
}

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
    let vars = [
        "REDDB_PRESET",
        "REDDB_BOOTSTRAP_PRESET",
        "REDDB_BOOTSTRAP_MANIFEST",
        "REDDB_USERNAME",
        "REDDB_USERNAME_FILE",
        "REDDB_PASSWORD",
        "REDDB_PASSWORD_FILE",
    ];
    if let Some(var) = vars.iter().find(|v| env_trimmed(v).is_some()) {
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
        admin_username: flag_ne(flags, "bootstrap-admin"),
        admin_password: flag_or_file_secret(
            flags,
            "bootstrap-admin-password",
            "bootstrap-admin-password-file",
        )?,
        cloud_head_admin: flag_ne(flags, "cloud-head-admin"),
        cloud_head_admin_password: flag_or_file_secret(
            flags,
            "cloud-head-admin-password",
            "cloud-head-admin-password-file",
        )?,
        customer_admin: flag_ne(flags, "customer-admin"),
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
    match (flag_ne(flags, value_flag), flag_ne(flags, file_flag)) {
        (Some(_), Some(_)) => Err(format!(
            "--{value_flag} and --{file_flag} cannot both be set"
        )),
        (Some(v), None) => Ok(Some(v)),
        (None, Some(path)) => {
            let raw = std::fs::read_to_string(&path)
                .map_err(|e| format!("read --{file_flag} {path}: {e}"))?;
            let val = raw.trim_end_matches(['\n', '\r']).to_string();
            if val.is_empty() {
                Err(format!("--{file_flag} {path} is empty"))
            } else {
                Ok(Some(val))
            }
        }
        (None, None) => Ok(None),
    }
}

fn resolve_storage_profile(
    flags: &HashMap<String, FlagValue>,
    role: &str,
) -> Result<reddb::storage::StorageProfileSelection, String> {
    let forced = matches!(
        role,
        "standalone" | "primary" | "replica" | "witness" | "router" | "data"
    )
    .then_some(role);
    Ok(resolve_operational_bootstrap_without_topology_env(flags, forced)?.storage_profile)
}

fn resolve_operational_bootstrap(
    flags: &HashMap<String, FlagValue>,
    forced_role: Option<&str>,
) -> Result<reddb::operational_bootstrap::OperationalBootstrapPlan, String> {
    let mut input = operational_bootstrap_input(flags, forced_role);
    input.topology = flag_or_env(flags, "topology", "REDDB_TOPOLOGY");
    input.node_role = flag_or_env(flags, "node-role", "REDDB_NODE_ROLE");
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
        role_flag: flag_ne(flags, "role"),
        topology: None,
        node_role: None,
        storage_preset: flag_or_env(flags, "storage-preset", "REDDB_STORAGE_PRESET"),
        storage_profile: flag_or_env(flags, "storage-profile", "REDDB_STORAGE_PROFILE")
            .or_else(|| env_string("REDDB_DEPLOY_PROFILE")),
        storage_packaging: flag_or_env(flags, "storage-packaging", "REDDB_STORAGE_PACKAGING"),
        replica_count: flag_or_env(flags, "replica-count", "REDDB_REPLICA_COUNT"),
        managed_backup: flag_bool_env(flags, "managed-backup", "REDDB_MANAGED_BACKUP"),
        wal_retention: flag_bool_env(flags, "wal-retention", "REDDB_WAL_RETENTION"),
        config_file_path: None,
    }
}

fn build_http_limits_cli_input(
    flags: &HashMap<String, FlagValue>,
) -> Result<reddb::server::HttpLimitsCliInput, String> {
    use reddb::server::http_limits as hl;
    fn one<T: std::str::FromStr>(
        src: &str,
        raw: Option<String>,
        val: impl Fn(T) -> Result<T, String>,
    ) -> Result<Option<T>, String>
    where
        T::Err: std::fmt::Display,
    {
        let Some(raw) = raw else { return Ok(None) };
        let n: T = raw
            .trim()
            .parse()
            .map_err(|e| format!("{src}: invalid integer `{raw}`: {e}"))?;
        val(n).map(Some).map_err(|e| format!("{src}: {e}"))
    }
    fn pair<T: std::str::FromStr>(
        f: &HashMap<String, FlagValue>,
        flag: &str,
        env: &str,
        val: impl Fn(T) -> Result<T, String>,
    ) -> Result<(Option<T>, Option<T>), String>
    where
        T::Err: std::fmt::Display,
    {
        Ok((
            one(&format!("--{flag}"), flag_ne(f, flag), &val)?,
            one(env, env_string(env), &val)?,
        ))
    }
    let (mh_f, mh_e) = pair(
        flags,
        "http-max-handlers",
        "REDDB_HTTP_MAX_HANDLERS",
        hl::validate_max_handlers,
    )?;
    let (ew_f, ew_e) = pair(
        flags,
        "http-execution-workers",
        "REDDB_HTTP_EXECUTION_WORKERS",
        hl::validate_execution_workers,
    )?;
    let (ht_f, ht_e) = pair(
        flags,
        "http-handler-timeout-ms",
        "REDDB_HTTP_HANDLER_TIMEOUT_MS",
        hl::validate_handler_timeout_ms,
    )?;
    let (ra_f, ra_e) = pair(
        flags,
        "http-retry-after-secs",
        "REDDB_HTTP_RETRY_AFTER_SECS",
        hl::validate_retry_after_secs,
    )?;
    let (mp_f, mp_e) = pair(
        flags,
        "http-max-inflight-per-principal",
        "REDDB_HTTP_MAX_INFLIGHT_PER_PRINCIPAL",
        hl::validate_max_inflight_per_principal,
    )?;
    Ok(reddb::server::HttpLimitsCliInput {
        max_handlers_flag: mh_f,
        max_handlers_env: mh_e,
        execution_workers_flag: ew_f,
        execution_workers_env: ew_e,
        handler_timeout_ms_flag: ht_f,
        handler_timeout_ms_env: ht_e,
        retry_after_secs_flag: ra_f,
        retry_after_secs_env: ra_e,
        max_inflight_per_principal_flag: mp_f,
        max_inflight_per_principal_env: mp_e,
    })
}

fn build_telemetry_config(
    flags: &HashMap<String, FlagValue>,
    db_path: Option<&std::path::Path>,
) -> reddb::telemetry::TelemetryConfig {
    let mut base = reddb::service_cli::default_telemetry_for_path(db_path);
    if let Some(dir) = flag_ne(flags, "log-dir") {
        base.log_dir = Some(PathBuf::from(dir));
        base.log_dir_explicit = true;
    }
    if flag_bool(flags, "no-log-file") {
        base.log_dir = None;
        base.log_file_disabled = true;
    }
    if let Some(level) = flag_ne(flags, "log-level") {
        base.level_filter = level;
        base.level_explicit = true;
    }
    if let Some(parsed) =
        flag_ne(flags, "log-format").and_then(|f| reddb::telemetry::LogFormat::parse(&f))
    {
        base.format = parsed;
        base.format_explicit = true;
    }
    if let Some(prefix) = flag_ne(flags, "log-file-prefix") {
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
    let router_bind_addr = (flag_ne(flags, "grpc-bind").is_none()
        && flag_ne(flags, "http-bind").is_none()
        && !flag_bool(flags, "grpc")
        && !flag_bool(flags, "http"))
    .then(|| {
        flag_ne(flags, "bind")
            .unwrap_or_else(|| reddb::service_cli::DEFAULT_ROUTER_BIND_ADDR.into())
    });
    let (grpc_bind_addr, http_bind_addr) = if router_bind_addr.is_some() {
        (None, None)
    } else {
        resolve_server_binds(flags)?
    };
    let certificate_file = flag_ne(flags, "certificate-file");
    let login = [
        ("--vault", flag_bool(flags, "vault")),
        ("--require-auth", flag_bool(flags, "require-auth")),
        ("--certificate-file <path>", certificate_file.is_some()),
    ];
    let missing: Vec<_> = login.iter().filter(|(_, g)| !g).map(|(n, _)| *n).collect();
    if !missing.is_empty() && missing.len() < login.len() {
        return Err(format!(
            "a service with a login also needs {}",
            missing.join(" and ")
        ));
    }
    if certificate_file
        .as_ref()
        .is_some_and(|p| !p.starts_with('/') || p.contains(char::is_control))
    {
        return Err("--certificate-file needs a full path, such as /etc/reddb/certificate".into());
    }
    let hidden = ["/home", "/root", "/run/user", "/tmp", "/var/tmp"];
    if certificate_file.as_ref().is_some_and(|p| {
        hidden
            .iter()
            .any(|d| std::path::Path::new(p).starts_with(d))
    }) {
        return Err(format!(
            "the service can't read a certificate file below {}. Use a path such as /etc/reddb/certificate",
            hidden.join(", ")
        ));
    }
    Ok(SystemdServiceConfig {
        service_name: flag_ne(flags, "service-name").unwrap_or_else(|| "reddb".into()),
        binary_path: PathBuf::from(
            flag_ne(flags, "binary").unwrap_or_else(|| "/usr/local/bin/red".into()),
        ),
        run_user: flag_ne(flags, "user").unwrap_or_else(|| "reddb".into()),
        run_group: flag_ne(flags, "group").unwrap_or_else(|| "reddb".into()),
        data_path: PathBuf::from(
            flag_ne(flags, "path").unwrap_or_else(|| "/var/lib/reddb/data.rdb".into()),
        ),
        router_bind_addr,
        grpc_bind_addr,
        http_bind_addr,
        login_certificate_file: certificate_file.map(PathBuf::from),
    })
}

fn resolve_server_binds(
    flags: &HashMap<String, FlagValue>,
) -> Result<(Option<String>, Option<String>), String> {
    let (grpc, http) = (flag_bool(flags, "grpc"), flag_bool(flags, "http"));
    let mut grpc_bind = flag_or_env(flags, "grpc-bind", "REDDB_GRPC_BIND_ADDR");
    let mut http_bind = flag_or_env(flags, "http-bind", "REDDB_HTTP_BIND_ADDR");
    let legacy_bind = flag_ne(flags, "bind").or_else(|| {
        (grpc_bind.is_none() && http_bind.is_none())
            .then(|| env_string("REDDB_BIND_ADDR"))
            .flatten()
    });
    if legacy_bind.is_some() && (grpc_bind.is_some() || http_bind.is_some()) {
        return Err("use either --bind or the explicit --grpc-bind/--http-bind flags".into());
    }
    if let Some(bind_addr) = legacy_bind {
        match (grpc, http) {
            (true, true) => return Err("--bind is ambiguous when both --grpc and --http are enabled; use --grpc-bind and --http-bind".into()),
            (false, true) => http_bind = Some(bind_addr),
            _ => grpc_bind = Some(bind_addr),
        }
    } else {
        if grpc {
            grpc_bind.get_or_insert_with(|| ServerTransport::Grpc.default_bind_addr().into());
        }
        if http {
            http_bind.get_or_insert_with(|| ServerTransport::Http.default_bind_addr().into());
        }
    }
    if grpc_bind.is_none() && http_bind.is_none() {
        grpc_bind = Some(ServerTransport::Grpc.default_bind_addr().into());
    }
    Ok((grpc_bind, http_bind))
}

fn select_transport(flags: &HashMap<String, FlagValue>) -> Result<ServerTransport, String> {
    match (flag_bool(flags, "grpc"), flag_bool(flags, "http")) {
        (true, true) => Err("use only one of --grpc or --http".into()),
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

fn flag_ne(flags: &HashMap<String, FlagValue>, name: &str) -> Option<String> {
    flag_string(flags, name).filter(|v| !v.is_empty())
}

fn flag_trimmed(flags: &HashMap<String, FlagValue>, name: &str) -> Option<String> {
    flag_string(flags, name).filter(|v| !v.trim().is_empty())
}

fn env_trimmed(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.trim().is_empty())
}

fn flag_or_env(flags: &HashMap<String, FlagValue>, flag: &str, env: &str) -> Option<String> {
    flag_ne(flags, flag).or_else(|| env_string(env))
}

fn flag_or_env_trimmed(
    flags: &HashMap<String, FlagValue>,
    flag: &str,
    env: &str,
) -> Option<String> {
    flag_ne(flags, flag).or_else(|| env_trimmed(env))
}

fn flag_parse<T: std::str::FromStr>(flags: &HashMap<String, FlagValue>, name: &str) -> Option<T> {
    flag_string(flags, name).and_then(|v| v.parse().ok())
}

fn flag_bool_env(flags: &HashMap<String, FlagValue>, flag: &str, env: &str) -> bool {
    flag_bool(flags, flag) || env_truthy(env)
}

fn bind_default(flags: &HashMap<String, FlagValue>) -> String {
    flag_string(flags, "bind").unwrap_or_else(|| "127.0.0.1:5000".into())
}

fn admin_token_from_flags_or_env(flags: &HashMap<String, FlagValue>) -> Option<String> {
    flag_string(flags, "token")
        .or_else(|| reddb::utils::env_with_file_fallback("RED_ADMIN_TOKEN"))
        .filter(|t| !t.trim().is_empty())
}

fn env_string(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}

fn env_truthy(name: &str) -> bool {
    env_string(name)
        .is_some_and(|v| matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on"))
}

fn resolve_server_path(flags: &HashMap<String, FlagValue>) -> Option<String> {
    let env_path = env_string("REDDB_DATA_PATH");
    match flag_ne(flags, "path") {
        Some(path) if path == "./data/reddb.rdb" => env_path.or(Some(path)),
        Some(path) => Some(path),
        None => env_path,
    }
}

fn json_optional_string(value: Option<&str>) -> String {
    value.map_or_else(|| "null".into(), |v| format!("\"{}\"", json_escape(v)))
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
    if let Some(ops) = operations {
        let ops: Vec<_> = ops
            .split(',')
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(JsonValue::string)
            .collect();
        if !ops.is_empty() {
            fields.push(("operations", JsonValue::array(ops)));
        }
    }
    fields.push(("dry_run", JsonValue::bool(dry_run)));
    JsonValue::object(fields)
}

fn run_inspect_command(flags: &HashMap<String, FlagValue>, remaining: &[String]) {
    let json = wants_json(flags);
    if remaining.first().map(String::as_str) != Some("catalog") {
        let msg = "Usage: red inspect catalog --path <FILE> [--at <SEQ>]";
        if json {
            json_error("inspect", msg);
        }
        eprintln!("{msg}");
        std::process::exit(1);
    }
    let path = flag_ne(flags, "path").unwrap_or_else(|| {
        fail(
            "inspect.catalog",
            json,
            "inspect catalog requires --path <FILE>",
        )
    });
    let data_path = PathBuf::from(&path);
    let at_seq = ok_or_fail(
        flag_ne(flags, "at")
            .map(|v| v.parse::<u64>())
            .transpose()
            .map_err(|e| format!("--at must be a non-negative integer: {e}")),
        "inspect.catalog",
        json,
    );
    let metadata = match at_seq {
        Some(seq) => {
            let jp = reddb::PhysicalMetadataFile::metadata_journal_path_for(&data_path, seq);
            if !jp.exists() {
                fail(
                    "inspect.catalog",
                    json,
                    format!(
                        "catalog snapshot for seq={seq} not available (journal missing: {})",
                        jp.display()
                    ),
                );
            }
            ok_or_fail(
                reddb::PhysicalMetadataFile::load_from_binary_path(&jp)
                    .map_err(|e| format!("failed to load journal {}: {e}", jp.display())),
                "inspect.catalog",
                json,
            )
        }
        None => ok_or_fail(
            reddb::PhysicalMetadataFile::load_for_data_path(&data_path)
                .map_err(|e| format!("failed to load catalog for {path}: {e}")),
            "inspect.catalog",
            json,
        ),
    };
    let pretty = metadata.to_json_value().to_string_pretty();
    if json {
        json_ok("inspect.catalog", &pretty);
    } else {
        println!("{pretty}");
    }
}

fn operator_http_client(
    bind: &str,
    token: Option<&str>,
) -> Result<(tokio::runtime::Runtime, HttpClient), String> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("failed to build async runtime: {e}"))?;
    let trimmed = bind.trim_end_matches('/');
    let base_url = if bind.contains("://") {
        trimmed.to_string()
    } else {
        format!("http://{trimmed}")
    };
    let mut options = HttpOptions::new(base_url);
    if let Some(t) = token {
        options = options.with_token(t);
    }
    let client = HttpClient::new(options).map_err(|e| e.to_string())?;
    Ok((runtime, client))
}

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
    fn get(&self, command: &str, json: bool) -> &(tokio::runtime::Runtime, HttpClient) {
        self.handle.get_or_init(|| {
            ok_or_fail(
                operator_http_client(&self.bind, self.token.as_deref()),
                command,
                json,
            )
        })
    }
}

fn run_auth_command(flags: &HashMap<String, FlagValue>, remaining: &[String]) {
    const USAGE: &str = "Usage: red auth <subcommand> [--bind <host:port>] [--token <token>]

Subcommands:
  bootstrap    Create the first administrator (needs --password)
  create-user  Create a user (needs --user and --password; --role is read, write or admin)
  list-users   List the users
  login        Get a login token (needs --user and --password)

Examples:
  red auth login --user admin --password s3cret! --bind 127.0.0.1:5000
  red auth create-user --user alice --password pass --role write --token <token>";
    let json = wants_json(flags);
    let sub = remaining.first().map_or("help", String::as_str);
    let command = format!("auth.{sub}");
    let required = |name: &str| {
        flag_ne(flags, name).unwrap_or_else(|| {
            admin_usage_error(&command, &format!("--{name} is required"), USAGE, json)
        })
    };
    let account = |user: String| {
        vec![
            ("username", JsonValue::string(user)),
            ("password", JsonValue::string(required("password"))),
        ]
    };
    let (path, body) = match sub {
        "bootstrap" => (
            "/auth/bootstrap",
            Some(account(
                flag_string(flags, "user").unwrap_or_else(|| "admin".into()),
            )),
        ),
        "create-user" => {
            let mut body = account(required("user"));
            if let Some(role) = flag_string(flags, "role") {
                body.push(("role", JsonValue::string(role)));
            }
            ("/auth/users", Some(body))
        }
        "list-users" => ("/auth/users", None),
        "login" => ("/auth/login", Some(account(required("user")))),
        "help" if json => {
            return json_ok(
                "auth",
                "{\"subcommands\":[\"bootstrap\",\"create-user\",\"list-users\",\"login\"]}",
            )
        }
        "help" => return println!("{USAGE}"),
        other => admin_usage_error(
            "auth",
            &format!("unknown subcommand `{other}`"),
            USAGE,
            json,
        ),
    };
    let bind = bind_default(flags);
    let client = OperatorClient::new(&bind, admin_token_from_flags_or_env(flags).as_deref());
    let (rt, http) = client.get(&command, json);
    let answer = match body {
        Some(b) => rt.block_on(http.post_json(path, &JsonValue::object(b))),
        None => rt.block_on(http.get_text(path)),
    };
    let out = ok_or_fail(answer, &command, json);
    if json {
        json_ok(&command, out.trim_end());
    } else {
        println!("{}", out.trim_end());
    }
}

fn run_server_status_command(flags: &HashMap<String, FlagValue>, json: bool) {
    let bind = bind_default(flags);
    let client = OperatorClient::new(&bind, admin_token_from_flags_or_env(flags).as_deref());
    let (rt, http) = client.get("status", json);
    let body = ok_or_fail(
        rt.block_on(http.get_text("/stats"))
            .map_err(|e| format!("{bind}: {e}")),
        "status",
        json,
    );
    let stats: reddb::json::Value = ok_or_fail(
        reddb::json::from_str(&body).map_err(|e| format!("{bind} answered with invalid JSON: {e}")),
        "status",
        json,
    );
    let num = |v: Option<&reddb::json::Value>| v.and_then(reddb::json::Value::as_u64);
    let store = stats.get("store");
    let (Some(started), Some(collections), Some(entities)) = (
        num(stats.get("started_at_unix_ms")),
        num(store.and_then(|s| s.get("collection_count"))),
        num(store.and_then(|s| s.get("total_entities"))),
    ) else {
        fail(
            "status",
            json,
            format!("{bind} answered without the numbers of a RedDB server"),
        );
    };
    let uptime_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |now| (now.as_millis() as u64).saturating_sub(started));
    if json {
        json_ok("status", &format!("{{\"server\":\"{}\",\"uptime_ms\":{uptime_ms},\"collections\":{collections},\"entities\":{entities}}}", json_escape(&bind)));
    } else {
        println!("server:      {bind}\nuptime_ms:   {uptime_ms}\ncollections: {collections}\nentities:    {entities}");
    }
}

fn run_admin_command(flags: &HashMap<String, FlagValue>, remaining: &[String]) {
    let json = wants_json(flags);
    let bind = bind_default(flags);
    let token = admin_token_from_flags_or_env(flags);
    let sub = remaining.first().map_or("help", String::as_str);
    let args: Vec<&str> = remaining.iter().skip(1).map(String::as_str).collect();
    let client = OperatorClient::new(&bind, token.as_deref());
    match sub {
        "cache" => run_admin_cache_command(flags, &client, json, &args),
        "collections" => run_admin_collections_command(flags, &client, json, &args),
        "indices" | "policies" => run_admin_catalog_list(sub, flags, &client, json, &args),
        "query" => run_admin_query_command(flags, &client, json, &args),
        _ => {
            reject_unknown_subcommand("admin", sub, json);
            if json {
                json_ok("admin", "{\"subcommands\":[\"cache\",\"collections\",\"indices\",\"policies\",\"query\"],\"message\":\"use a subcommand, e.g. red admin collections list\"}");
            } else {
                println!(
                    "Usage: red admin <subcommand>\n\nSubcommands:\n  \
                     cache        Blob cache admin operations\n  \
                     collections  Collection catalog queries via red.collections/red.columns/red.stats\n  \
                     indices      Index catalog queries via red.indices\n  \
                     policies     Policy catalog queries via red.policies\n  \
                     query        Run a native SQL catalog query via /query\n\nFlags:\n  \
                     --bind <addr>   Server HTTP address (default: 127.0.0.1:5000, env: REDDB_BIND_ADDR)\n  \
                     --token <tok>   Admin bearer token (env: RED_ADMIN_TOKEN)\n  \
                     --json          JSON output\n  \
                     --csv           CSV output for tabular commands\n  \
                     --limit <n>     Limit rows for list/stats/query commands\n  \
                     --no-color      Accepted for compatibility; admin output is never colored"
                );
            }
        }
    }
}

fn run_admin_collections_command(
    flags: &HashMap<String, FlagValue>,
    client: &OperatorClient,
    json: bool,
    args: &[&str],
) {
    let sub = args.first().copied().unwrap_or("help");
    let sub_args = args.get(1..).unwrap_or_default();
    let format = admin_output_format(flags, json);
    match sub {
        "list" => {
            let mut filters = Vec::new();
            if !flag_bool(flags, "include-internal") {
                filters.push("internal = false".to_string());
            }
            if let Some(model) = flag_ne(flags, "type") {
                filters.push(format!("model = '{}'", sql_string_literal(&model)));
            }
            let mut sql = "SELECT * FROM red.collections".to_string();
            if !filters.is_empty() {
                sql.push_str(" WHERE ");
                sql.push_str(&filters.join(" AND "));
            }
            push_limit(&mut sql, flags);
            emit_admin_query_result("admin.collections.list", client, &sql, format, json);
        }
        "show" => {
            let Some(name) = sub_args.first().copied().filter(|n| !n.is_empty()) else {
                admin_usage_error(
                    "admin.collections.show",
                    "collection name is required",
                    "usage: red admin collections show <name>",
                    json,
                );
            };
            emit_admin_collection_show(client, name, format, json);
        }
        "stats" => {
            let mut sql = "SELECT * FROM red.stats".to_string();
            if let Some(name) = sub_args.first().copied().filter(|n| !n.is_empty()) {
                sql.push_str(&format!(
                    " WHERE collection = '{}'",
                    sql_string_literal(name)
                ));
            }
            push_limit(&mut sql, flags);
            emit_admin_query_result("admin.collections.stats", client, &sql, format, json);
        }
        "drop" | "truncate" => {
            let command = format!("admin.collections.{sub}");
            let usage = if sub == "drop" {
                "usage: red admin collections drop <name> [--if-exists] [--yes] [--json]"
            } else {
                "usage: red admin collections truncate <name> [--if-exists] [--json]"
            };
            let Some(name) = sub_args.first().copied().filter(|n| !n.is_empty()) else {
                admin_usage_error(&command, "collection name is required", usage, json);
            };
            if sub == "drop" && !flag_bool(flags, "yes") && !json {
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
            let sql = format!("{} COLLECTION{if_exists} {name}", sub.to_ascii_uppercase());
            admin_execute_ddl_command(
                &command,
                client,
                &sql,
                name,
                if sub == "drop" {
                    "dropped"
                } else {
                    "truncated"
                },
                json,
            );
        }
        _ => {
            reject_unknown_subcommand("admin.collections", sub, json);
            if json {
                json_ok(
                    "admin.collections",
                    "{\"subcommands\":[\"list\",\"show\",\"stats\",\"drop\",\"truncate\"]}",
                );
            } else {
                println!(
                    "Usage: red admin collections <list|show|stats|drop|truncate> [args]\n\nSubcommands:\n  \
                     list [--type table|queue|vector|document|timeseries|graph|kv] [--include-internal]\n  \
                     show <name>\n  stats [<name>]\n  drop <name> [--if-exists] [--yes]\n  \
                     truncate <name> [--if-exists]\n\n\
                     Flags: --json --csv --limit <n> --no-color --bind <addr> --token <tok>"
                );
            }
        }
    }
}

fn run_admin_catalog_list(
    group: &str,
    flags: &HashMap<String, FlagValue>,
    client: &OperatorClient,
    json: bool,
    args: &[&str],
) {
    if args.first().copied().unwrap_or("help") != "list" {
        if json {
            json_ok(&format!("admin.{group}"), "{\"subcommands\":[\"list\"]}");
        } else {
            println!("Usage: red admin {group} list [--collection <name>]\nFlags: --json --csv --limit <n> --no-color --bind <addr> --token <tok>");
        }
        return;
    }
    let mut sql = format!("SELECT * FROM red.{group}");
    if let Some(coll) = flag_ne(flags, "collection") {
        sql.push_str(&format!(
            " WHERE collection = '{}'",
            sql_string_literal(&coll)
        ));
    }
    push_limit(&mut sql, flags);
    emit_admin_query_result(
        &format!("admin.{group}.list"),
        client,
        &sql,
        admin_output_format(flags, json),
        json,
    );
}

fn run_admin_query_command(
    flags: &HashMap<String, FlagValue>,
    client: &OperatorClient,
    json: bool,
    args: &[&str],
) {
    let Some(sql) = args.first().copied().filter(|s| !s.is_empty()) else {
        admin_usage_error(
            "admin.query",
            "SQL argument is required",
            "usage: red admin query \"SELECT * FROM red.collections\"",
            json,
        );
    };
    let mut sql = sql.to_string();
    push_limit(&mut sql, flags);
    emit_admin_query_result(
        "admin.query",
        client,
        &sql,
        admin_output_format(flags, json),
        json,
    );
}

fn admin_output_format(flags: &HashMap<String, FlagValue>, json: bool) -> RowFormat {
    if json {
        RowFormat::Json
    } else if flag_bool(flags, "csv") || flag_string(flags, "output").as_deref() == Some("csv") {
        RowFormat::Csv
    } else {
        RowFormat::Table
    }
}

fn admin_usage_error(command: &str, message: &str, usage: &str, json: bool) -> ! {
    if json {
        json_error(command, message);
    }
    eprintln!("error: {message}\n{usage}");
    std::process::exit(1);
}

fn reject_unknown_subcommand(command: &str, subcommand: &str, json: bool) {
    if subcommand != "help" {
        admin_usage_error(
            command,
            &format!("unknown subcommand `{subcommand}`"),
            &format!("run `red {} help`", command.replace('.', " ")),
            json,
        );
    }
}

fn sql_string_literal(value: &str) -> String {
    value.replace('\'', "''")
}

fn push_limit(sql: &mut String, flags: &HashMap<String, FlagValue>) {
    if let Some(limit) = flag_parse::<u64>(flags, "limit") {
        if !sql.to_ascii_lowercase().contains(" limit ") {
            sql.push_str(&format!(" LIMIT {limit}"));
        }
    }
}

fn emit_admin_query_result(
    command: &str,
    client: &OperatorClient,
    sql: &str,
    format: RowFormat,
    json: bool,
) {
    let (rt, http) = client.get(command, json);
    let result = ok_or_fail(rt.block_on(http.query(sql)), command, json);
    std::io::stdout()
        .write_all(&format_query_result(&result, format))
        .expect("write stdout");
}

fn emit_admin_collection_show(client: &OperatorClient, name: &str, format: RowFormat, json: bool) {
    let (rt, http) = client.get("admin.collections.show", json);
    let esc = sql_string_literal(name);
    let queries = [
        (
            "collection",
            format!("SELECT * FROM red.collections WHERE name = '{esc}'"),
        ),
        (
            "schema",
            format!("SELECT * FROM red.columns WHERE collection = '{esc}'"),
        ),
        (
            "indices",
            format!("SELECT * FROM red.indices WHERE collection = '{esc}'"),
        ),
        (
            "policies",
            format!("SELECT * FROM red.policies WHERE collection = '{esc}'"),
        ),
        (
            "stats",
            format!("SELECT * FROM red.stats WHERE collection = '{esc}'"),
        ),
    ];
    let sections: Vec<_> = queries
        .into_iter()
        .map(|(label, sql)| {
            (
                label,
                ok_or_fail(
                    rt.block_on(http.query(&sql)),
                    "admin.collections.show",
                    json,
                ),
            )
        })
        .collect();
    if format == RowFormat::Json {
        let body: Vec<_> = sections
            .iter()
            .map(|(label, r)| {
                let rows = format_query_result(r, RowFormat::Json);
                format!(
                    "{}:{}",
                    JsonValue::string(*label).to_json_string(),
                    String::from_utf8_lossy(&rows).trim_end()
                )
            })
            .collect();
        println!("{{{}}}", body.join(","));
        return;
    }
    if format == RowFormat::Csv {
        for (label, r) in sections {
            std::io::stdout()
                .write_all(&format_query_result(
                    &with_section_column(label, &r),
                    RowFormat::Csv,
                ))
                .expect("write stdout");
        }
        return;
    }
    println!("Collection: {name}");
    for (label, r) in sections {
        println!("\n{label}");
        std::io::stdout()
            .write_all(&format_query_result(&r, format))
            .expect("write stdout");
    }
}

fn with_section_column(section: &str, result: &QueryResult) -> QueryResult {
    let base: Vec<String> = if result.columns.is_empty() {
        result
            .rows
            .first()
            .map(|r| r.iter().map(|(k, _)| k.clone()).collect())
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
    json: bool,
) {
    let (rt, http) = client.get(command, json);
    let r = ok_or_fail(rt.block_on(http.query(sql)), command, json);
    if json {
        println!(
            "{{\"ok\":true,\"command\":\"{command}\",\"collection\":\"{}\",\"affected_rows\":{}}}",
            json_escape(name),
            r.affected
        );
    } else {
        println!("Collection '{name}' {verb}. ({} rows affected)", r.affected);
    }
}

fn run_admin_cache_command(
    flags: &HashMap<String, FlagValue>,
    client: &OperatorClient,
    json: bool,
    args: &[&str],
) {
    let sub = args.first().copied().unwrap_or("help");
    let sub_args = args.get(1..).unwrap_or_default();
    let command = format!("admin.cache.{sub}");
    let number = |name: &str| -> Option<u64> {
        flag_string(flags, name).map(|t| {
            t.parse().unwrap_or_else(|_| {
                admin_usage_error(
                    &command,
                    &format!("--{name} must be a whole number, got `{t}`"),
                    "run `red admin cache help`",
                    json,
                )
            })
        })
    };
    let mut prelude = None;
    let result = match sub {
        "stats" => {
            let (rt, http) = client.get(&command, json);
            rt.block_on(http.get_text("/admin/blob_cache/stats"))
        }
        "flush-namespace" => {
            let ns = sub_args.first().copied().unwrap_or("");
            if ns.is_empty() {
                admin_usage_error(
                    "admin.cache.flush-namespace",
                    "namespace argument is required",
                    "usage: red admin cache flush-namespace <namespace>",
                    json,
                );
            }
            prelude = Some(format!("flushed namespace: {ns}"));
            let (rt, http) = client.get(&command, json);
            rt.block_on(http.post_json(
                "/admin/blob_cache/flush_namespace",
                &JsonValue::object([("namespace", JsonValue::string(ns))]),
            ))
        }
        "sweep" => {
            let fields: Vec<_> = [
                ("limit-entries", "limit_entries"),
                ("limit-millis", "limit_millis"),
            ]
            .into_iter()
            .filter_map(|(f, k)| number(f).map(|v| (k, JsonValue::number(v as f64))))
            .collect();
            prelude = Some("sweep complete".into());
            let (rt, http) = client.get(&command, json);
            rt.block_on(http.post_json("/admin/blob_cache/sweep", &JsonValue::object(fields)))
        }
        "compare-and-set" => {
            let required = |name: &str| {
                flag_ne(flags, name).unwrap_or_else(|| {
                    admin_usage_error(
                        &command,
                        &format!("--{name} is required"),
                        "usage: red admin cache compare-and-set --namespace NS --key KEY --new-version N --value FILE [--expected-version N]",
                        json,
                    )
                })
            };
            let (ns, key) = (required("namespace"), required("key"));
            required("new-version");
            let new_ver = number("new-version").unwrap_or_default();
            let exp_ver = number("expected-version");
            let val_path = required("value");
            let bytes = ok_or_fail(
                std::fs::read(&val_path).map_err(|e| format!("failed to read {val_path}: {e}")),
                &command,
                json,
            );
            let (rt, http) = client.get(&command, json);
            rt.block_on(http.blob_cache_compare_and_set(&ns, &key, &bytes, new_ver, exp_ver))
        }
        _ => {
            reject_unknown_subcommand("admin.cache", sub, json);
            if json {
                json_ok("admin.cache", "{\"subcommands\":[\"stats\",\"flush-namespace\",\"sweep\",\"compare-and-set\"]}");
            } else {
                println!(
                    "Usage: red admin cache <subcommand>\n\nSubcommands:\n  \
                     stats                          GET /admin/blob_cache/stats\n  \
                     flush-namespace <ns>           POST /admin/blob_cache/flush_namespace\n  \
                     sweep [--limit-entries N]      POST /admin/blob_cache/sweep\n        \
                           [--limit-millis N]\n  \
                     compare-and-set                POST /admin/cache/compare-and-set\n    \
                       --namespace ns --key k\n    \
                       --new-version V --value <file>\n    \
                       [--expected-version V]\n\nEnv vars:\n  \
                     REDDB_BIND_ADDR   Server HTTP address (overrides --bind)\n  \
                     RED_ADMIN_TOKEN   Admin bearer token (overrides --token)"
                );
            }
            return;
        }
    };
    let body = ok_or_fail(result, &command, json);
    if json {
        print!("{body}");
        return;
    }
    if let Some(p) = prelude {
        println!("{p}");
    }
    if sub == "stats" {
        print!("{}", format_cache_stats_pretty(&body));
    } else {
        println!("{body}");
    }
}

fn format_cache_stats_pretty(body: &str) -> String {
    const SPEC: &str = "hits|Hits;misses|Misses;insertions|Insertions;evictions|Evictions;\
        expirations|Expirations;invalidations|Invalidations;namespace_flushes|Namespace flushes;\
        version_mismatches|Version mismatches;entries|Entries;bytes_in_use|L1 bytes in use;\
        l1_bytes_max|L1 bytes max;namespace_bytes_max|Namespace bytes max;\
        l2_bytes_in_use|L2 bytes in use;l2_bytes_max|L2 bytes max;namespaces|Namespaces;\
        max_namespaces|Max namespaces;l2_compression_ratio_observed|L2 compression ratio;\
        l2_bytes_saved_total|L2 bytes saved total";
    let parsed: Option<reddb::json::Value> = reddb::json::from_str(body).ok();
    let Some(obj) = parsed.as_ref().and_then(|v| v.as_object()) else {
        return format!("{body}\n");
    };
    let mut out = format!("{:<30} {}\n{}\n", "Metric", "Value", "-".repeat(50));
    for (key, label) in SPEC.split(';').filter_map(|p| p.split_once('|')) {
        if let Some(val) = obj.get(key) {
            out.push_str(&format!("{label:<30} {val}\n"));
        }
    }
    out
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

fn parse_prom_metric_filtered(body: &str, metric_name: &str, needle: Option<&str>) -> Option<f64> {
    for line in body.lines() {
        if line.starts_with('#') || line.is_empty() {
            continue;
        }
        let head = line.split_whitespace().next()?;
        let name = head.split('{').next().unwrap_or(head);
        if name == metric_name && needle.is_none_or(|n| head.contains(n)) {
            return line.split_whitespace().last().and_then(|v| v.parse().ok());
        }
    }
    None
}

fn parse_prom_metric(body: &str, metric_name: &str) -> Option<f64> {
    parse_prom_metric_filtered(body, metric_name, None)
}

fn parse_prom_metric_with_label(
    body: &str,
    metric_name: &str,
    key: &str,
    val: &str,
) -> Option<f64> {
    parse_prom_metric_filtered(body, metric_name, Some(&format!("{key}=\"{val}\"")))
}

fn run_bootstrap_command(flags: &HashMap<String, FlagValue>) -> i32 {
    use reddb::cli::bootstrap::{render_success, run, BootstrapArgs};
    let json = wants_json(flags);
    let Some(path) = flag_ne(flags, "path").map(PathBuf::from) else {
        let msg = "bootstrap requires --path <FILE>";
        if json {
            json_error("bootstrap", msg);
        }
        eprintln!("error: {msg}");
        return 2;
    };
    let print_certificate = flag_bool(flags, "print-certificate");
    let args = BootstrapArgs {
        path,
        vault: flag_bool(flags, "vault"),
        username: flag_ne(flags, "username")
            .or_else(|| std::env::var("REDDB_USERNAME").ok())
            .unwrap_or_default(),
        password: flag_ne(flags, "password"),
        password_stdin: flag_bool(flags, "password-stdin"),
        print_certificate,
        json,
    };
    match run(args) {
        Ok(outcome) => {
            let render_args = BootstrapArgs {
                path: PathBuf::new(),
                vault: true,
                username: outcome.username.clone(),
                password: None,
                password_stdin: false,
                print_certificate,
                json,
            };
            render_success(&outcome, &render_args);
            0
        }
        Err(err) => {
            if json {
                json_error("bootstrap", &err);
            }
            eprintln!("bootstrap error: {err}");
            1
        }
    }
}

fn run_doctor(result: &reddb::cli::schema::SchemaResult) -> i32 {
    use DoctorSeverity as DS;
    let f = &result.flags;
    let (json, bind, token) = (
        wants_json(f),
        bind_default(f),
        admin_token_from_flags_or_env(f),
    );
    let (b_warn, b_crit) = (
        flag_parse(f, "backup-age-warn-secs").unwrap_or(600.0),
        flag_parse(f, "backup-age-crit-secs").unwrap_or(3600.0),
    );
    let (w_warn, w_crit) = (
        flag_parse(f, "wal-lag-warn").unwrap_or(1000.0),
        flag_parse(f, "wal-lag-crit").unwrap_or(10000.0),
    );
    let mut checks = Vec::new();
    let mut add = |name, severity, detail: String| {
        checks.push(DoctorCheck {
            name,
            severity,
            detail,
        })
    };
    let sev = |v: f64, w: f64, c: f64| {
        if v >= c {
            DS::Crit
        } else if v >= w {
            DS::Warn
        } else {
            DS::Ok
        }
    };
    let driver = operator_http_client(&bind, token.as_deref());
    let metrics_res = driver.as_ref().map_err(String::clone).and_then(|(rt, c)| {
        rt.block_on(c.get_text_with_status("/metrics"))
            .map_err(|e| e.to_string())
    });
    let metrics = match metrics_res {
        Ok((200, body)) => Some(body),
        Ok((st, _)) => {
            add(
                "reachability",
                DS::Crit,
                format!("GET /metrics returned HTTP {st} (token mismatch or service down)"),
            );
            None
        }
        Err(e) => {
            add(
                "reachability",
                DS::Crit,
                format!("connect to {bind} failed: {e}"),
            );
            None
        }
    };
    let status_json = driver.as_ref().ok().and_then(|(rt, c)| {
        rt.block_on(c.get_text_with_status("/admin/status"))
            .ok()
            .filter(|(s, _)| *s == 200)
            .and_then(|(_, b)| reddb::serde_json::from_str::<reddb::serde_json::Value>(&b).ok())
    });
    if status_json.is_none() {
        let msg = "GET /admin/status not parseable; downstream checks rely on /metrics only";
        add("admin_status", DS::Warn, msg.into());
    }
    if let Some(body) = &metrics {
        match parse_prom_metric(body, "reddb_backup_age_seconds") {
            Some(age) => add(
                "backup_age",
                sev(age, b_warn, b_crit),
                format!("{age:.0}s since last successful backup (warn={b_warn}s crit={b_crit}s)"),
            ),
            None => add(
                "backup_age",
                DS::Warn,
                "no successful backup recorded yet (reddb_backup_age_seconds absent)".into(),
            ),
        }
        if let Some(lag) = parse_prom_metric(body, "reddb_wal_archive_lag_records") {
            add("wal_archive_lag", sev(lag, w_warn, w_crit), format!("{lag:.0} records between current LSN and last archived (warn={w_warn} crit={w_crit})"));
        }
    }
    if let Some(j) = &status_json {
        if let Some(lease) = j.get("writer_lease").and_then(|v| v.as_str()) {
            let s = if lease == "not_held" {
                DS::Crit
            } else {
                DS::Ok
            };
            add("writer_lease", s, format!("lease state: {lease}"));
        }
        if let Some(h) = j
            .get("replica")
            .and_then(|v| v.get("apply_health"))
            .and_then(|v| v.as_str())
        {
            let s = match h {
                "ok" | "healthy" | "connecting" => DS::Ok,
                "stalled_gap" | "divergence" => DS::Crit,
                _ => DS::Warn,
            };
            add(
                "replica_apply_health",
                s,
                format!("replica apply state: {h}"),
            );
        }
        if j.get("read_only").and_then(|v| v.as_bool()) == Some(true) {
            add(
                "read_only",
                DS::Warn,
                "instance is read-only; writes will be rejected".into(),
            );
        }
    }
    if let Some(body) = &metrics {
        let kv = |verb| {
            parse_prom_metric_with_label(body, "reddb_kv_ops_total", "verb", verb).unwrap_or(0.0)
        };
        let wa = parse_prom_metric(body, "reddb_kv_watch_streams_active").unwrap_or(0.0);
        let wd = parse_prom_metric(body, "reddb_kv_watch_drops_total").unwrap_or(0.0);
        let d = format!("puts={:.0} gets={:.0} deletes={:.0} incrs={:.0} watch_active={wa:.0} watch_drops={wd:.0}", kv("put"), kv("get"), kv("delete"), kv("incr"));
        add("kv_stats", DS::Ok, d);
    }
    let worst = checks.iter().map(|c| c.severity).max().unwrap_or(DS::Ok);
    if json {
        let items: Vec<_> = checks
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
                DS::Ok => "[ok]  ",
                DS::Warn => "[warn]",
                DS::Crit => "[crit]",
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
    use reddb::storage::{DeployProfile, StoragePackaging};
    use std::collections::BTreeMap;
    use std::io::{self, Read, Write};
    use std::net::TcpListener;
    use std::path::Path;
    use std::sync::{mpsc, Mutex, MutexGuard, OnceLock};
    use std::thread;
    const BIND_ENVS: &str = "REDDB_BIND_ADDR REDDB_GRPC_BIND_ADDR REDDB_HTTP_BIND_ADDR REDDB_WIRE_BIND_ADDR REDDB_VAULT";
    const STORAGE_ENVS: &str = "REDDB_STORAGE_PRESET REDDB_STORAGE_PROFILE REDDB_DEPLOY_PROFILE REDDB_STORAGE_PACKAGING REDDB_REPLICA_COUNT REDDB_MANAGED_BACKUP REDDB_WAL_RETENTION REDDB_TOPOLOGY REDDB_NODE_ROLE REDDB_PRIMARY_ADDR";
    const AUTH_ENVS: &str = "REDDB_AUTH REDDB_REQUIRE_AUTH REDDB_VAULT REDDB_BOOTSTRAP_PRESET REDDB_PRESET REDDB_BOOTSTRAP_MANIFEST REDDB_USERNAME REDDB_USERNAME_FILE REDDB_PASSWORD REDDB_PASSWORD_FILE";
    struct OneReadThenPanic {
        emitted: bool,
    }
    impl Read for OneReadThenPanic {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            assert!(!self.emitted);
            let line = b"{\"collection\":\"items\",\"fields\":{\"id\":\"1\"}}\n";
            assert!(buf.len() >= line.len());
            buf[..line.len()].copy_from_slice(line);
            self.emitted = true;
            Ok(line.len())
        }
    }
    #[test]
    fn restore_input_is_consumed_incrementally() {
        let mut lines = restore_input_lines(OneReadThenPanic { emitted: false });
        let expected = r#"{"collection":"items","fields":{"id":"1"}}"#;
        assert_eq!(lines.next().expect("").expect(""), expected);
    }
    struct OneConfigLineThenError {
        emitted: bool,
    }
    impl Read for OneConfigLineThenError {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            if self.emitted {
                return Err(io::Error::other("synthetic restore read failure"));
            }
            let line =
                b"{\"collection\":\"red.config\",\"fields\":{\"key\":\"red.auth.enabled\"}}\n";
            assert!(buf.len() >= line.len());
            buf[..line.len()].copy_from_slice(line);
            self.emitted = true;
            Ok(line.len())
        }
    }
    #[test]
    fn restore_config_collision_scan_fails_closed_on_read_error() {
        let err = restored_config_key_winners(
            OneConfigLineThenError { emitted: false },
            &mut dump::Contents::default(),
        )
        .expect_err("a partial collision scan must not permit restore writes");
        assert_eq!(err.kind(), io::ErrorKind::Other);
        assert_eq!(err.to_string(), "synthetic restore read failure");
    }
    #[test]
    fn doctor_parses_simple_metric_line() {
        let b = "# HELP reddb_uptime_seconds Seconds since boot.\n# TYPE reddb_uptime_seconds gauge\nreddb_uptime_seconds 12345.6\n";
        assert_eq!(parse_prom_metric(b, "reddb_uptime_seconds"), Some(12345.6));
    }
    #[test]
    fn doctor_parses_metric_with_labels() {
        let b = "# HELP reddb_writer_lease_state ...\n# TYPE reddb_writer_lease_state gauge\nreddb_writer_lease_state{state=\"held\"} 1\n";
        assert_eq!(parse_prom_metric(b, "reddb_writer_lease_state"), Some(1.0));
    }
    #[test]
    fn doctor_parses_metric_with_specific_label() {
        let b = "reddb_kv_ops_total{verb=\"put\"} 2\nreddb_kv_ops_total{verb=\"get\"} 3\n";
        let got = parse_prom_metric_with_label(b, "reddb_kv_ops_total", "verb", "get");
        assert_eq!(got, Some(3.0));
    }
    #[test]
    fn doctor_returns_first_match_when_multiple_label_sets() {
        let b = "reddb_replica_lag_records{replica_id=\"a\"} 100\nreddb_replica_lag_records{replica_id=\"b\"} 250\n";
        assert_eq!(
            parse_prom_metric(b, "reddb_replica_lag_records"),
            Some(100.0)
        );
    }
    #[test]
    fn doctor_misses_unknown_metric() {
        assert_eq!(
            parse_prom_metric("reddb_uptime_seconds 1\n", "reddb_does_not_exist"),
            None
        );
    }
    #[test]
    fn doctor_skips_help_and_type_lines() {
        let b = "# HELP reddb_uptime_seconds Time since boot.\n# TYPE reddb_uptime_seconds gauge\n";
        assert_eq!(parse_prom_metric(b, "reddb_uptime_seconds"), None);
    }
    #[test]
    fn doctor_severity_orders_ok_warn_crit() {
        assert!(
            DoctorSeverity::Ok < DoctorSeverity::Warn
                && DoctorSeverity::Warn < DoctorSeverity::Crit
        );
        assert_eq!(
            (
                DoctorSeverity::Ok.exit_code(),
                DoctorSeverity::Warn.exit_code(),
                DoctorSeverity::Crit.exit_code()
            ),
            (0, 1, 2)
        );
    }
    fn bool_flag(v: bool) -> FlagValue {
        FlagValue::Bool(v)
    }
    fn str_flag(v: &str) -> FlagValue {
        FlagValue::Str(v.to_string())
    }
    fn empty() -> HashMap<String, FlagValue> {
        HashMap::new()
    }
    fn f1(k: &str, v: &str) -> HashMap<String, FlagValue> {
        HashMap::from([(k.to_string(), str_flag(v))])
    }
    fn sflags(entries: &[(&str, &str)]) -> HashMap<String, FlagValue> {
        entries
            .iter()
            .map(|(k, v)| ((*k).to_string(), str_flag(v)))
            .collect()
    }
    fn flags_of<const N: usize>(entries: [(&str, FlagValue); N]) -> HashMap<String, FlagValue> {
        entries
            .into_iter()
            .map(|(k, v)| (k.to_string(), v))
            .collect()
    }
    fn srv_cfg(f: &HashMap<String, FlagValue>) -> ServerCommandConfig {
        build_server_config(f, None)
            .expect("valid server configuration")
            .0
    }
    fn srv_err(f: &HashMap<String, FlagValue>) -> String {
        build_server_config(f, None).unwrap_err()
    }
    fn sys_cfg(f: &HashMap<String, FlagValue>) -> SystemdServiceConfig {
        build_systemd_service_config(f).unwrap()
    }
    fn lim_err(f: &HashMap<String, FlagValue>) -> String {
        build_http_limits_cli_input(f).unwrap_err()
    }
    fn mcp_opts(f: &HashMap<String, FlagValue>) -> McpClientOptions {
        resolve_mcp_client_options(f).unwrap().unwrap()
    }
    fn mcp_err(f: &HashMap<String, FlagValue>) -> String {
        resolve_mcp_client_options(f).unwrap_err()
    }
    fn parsed_flags(cmd: &str, opts: &[&str]) -> HashMap<String, FlagValue> {
        let args: Vec<String> = std::iter::once(&cmd)
            .chain(opts)
            .map(|a| a.to_string())
            .collect();
        let res = cli::schema::SchemaParser::new(cli::commands::flags_for_command(Some(cmd)))
            .parse(&cli::token::tokenize(&args));
        assert!(res.errors.is_empty());
        res.flags
    }
    fn parsed_srv_cfg(opts: &[&str]) -> ServerCommandConfig {
        srv_cfg(&parsed_flags("server", opts))
    }
    fn jstr(s: &str) -> reddb::json::Value {
        reddb::json::Value::String(s.into())
    }
    fn is_tool_err(r: &reddb::json::Value) -> Option<bool> {
        r.get("result")?.get("isError")?.as_bool()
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
        assert_eq!(
            run_migrate_pager_zone_command(&f1("path", &path.to_string_lossy())),
            0
        );
        assert!(path.with_extension("rdb.pre-migration").exists());
        assert!(!PathBuf::from(format!("{}-hdr", path.display())).exists());
        assert!(!PathBuf::from(format!("{}-meta", path.display())).exists());
        drop(reddb::storage::engine::pager::Pager::open_default(&path).unwrap());
        std::fs::remove_dir_all(&dir).unwrap();
    }
    fn env_lock() -> &'static Mutex<()> {
        static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
        LOCK.get_or_init(|| Mutex::new(()))
    }
    struct EnvGuard {
        saved: Vec<(&'static str, Option<String>)>,
    }
    impl EnvGuard {
        fn apply(vars: &[(&'static str, Option<&str>)]) -> Self {
            let mut dedup = BTreeMap::new();
            for &(k, v) in vars {
                dedup.insert(k, v);
            }
            let mut saved = Vec::with_capacity(dedup.len());
            for (k, v) in dedup {
                saved.push((k, std::env::var(k).ok()));
                match v {
                    Some(val) => unsafe { std::env::set_var(k, val) },
                    None => unsafe { std::env::remove_var(k) },
                }
            }
            Self { saved }
        }
        fn set(vars: &[(&'static str, &str)]) -> Self {
            Self::apply(&vars.iter().map(|&(k, v)| (k, Some(v))).collect::<Vec<_>>())
        }
        fn clear(keys: &[&'static str]) -> Self {
            Self::apply(&keys.iter().map(|&k| (k, None)).collect::<Vec<_>>())
        }
    }
    impl Drop for EnvGuard {
        fn drop(&mut self) {
            for (k, v) in self.saved.drain(..).rev() {
                match v {
                    Some(val) => unsafe { std::env::set_var(k, val) },
                    None => unsafe { std::env::remove_var(k) },
                }
            }
        }
    }
    struct EnvScope {
        _set: EnvGuard,
        _clear: EnvGuard,
        _lock: MutexGuard<'static, ()>,
    }
    fn env_scope(clear: &[&'static str], set: &[(&'static str, &str)]) -> EnvScope {
        let _lock = env_lock().lock().unwrap();
        let keys: Vec<&'static str> = clear.iter().flat_map(|s| s.split_whitespace()).collect();
        let _clear = EnvGuard::clear(&keys);
        let _set = EnvGuard::set(set);
        EnvScope {
            _set,
            _clear,
            _lock,
        }
    }
    fn env_clr(clear: &'static str) -> EnvScope {
        env_scope(&[clear], &[])
    }
    fn env_set(set: &[(&'static str, &str)]) -> EnvScope {
        env_scope(&[], set)
    }
    #[test]
    fn query_params_accept_short_p_alias() {
        let args = ["query", "SELECT $1, $2", "-p", "42", "-p=alice"]
            .map(str::to_string)
            .to_vec();
        let params = collect_query_params(&args).unwrap();
        assert_eq!(params[0], reddb_client::Value::Int(42));
        assert_eq!(params[1], reddb_client::Value::Text("alice".into()));
    }
    #[test]
    fn query_short_p_parses_as_param_not_path() {
        let f = parsed_flags(
            "query",
            &["SELECT $1", "-p", "42", "--path", "/tmp/data.rdb"],
        );
        assert_eq!(f.get("path").unwrap().as_str_value(), "/tmp/data.rdb");
        assert_eq!(f.get("param").unwrap().as_str_value(), "42");
    }
    #[test]
    fn mcp_without_uri_or_env_uses_legacy_runtime_fallback() {
        let _e = env_clr("REDDB_MCP_URI");
        assert!(resolve_mcp_client_options(&empty()).unwrap().is_none());
    }
    #[test]
    fn mcp_uri_reads_env_file_target() {
        let _e = env_set(&[("REDDB_MCP_URI", "file:///tmp/reddb-env.rdb")]);
        let opts = mcp_opts(&empty());
        assert!(
            matches!(opts.target, reddb_wire::ConnectionTarget::File { ref path } if path == Path::new("/tmp/reddb-env.rdb"))
        );
    }
    #[test]
    fn mcp_uri_prefers_flag_over_url_and_env() {
        let _e = env_set(&[("REDDB_MCP_URI", "red://env.example:5050")]);
        let opts = mcp_opts(&sflags(&[
            ("uri", "file:///tmp/reddb-agent.rdb"),
            ("url", "reds://url.example:5050"),
        ]));
        assert!(
            matches!(opts.target, reddb_wire::ConnectionTarget::File { ref path } if path == Path::new("/tmp/reddb-agent.rdb"))
        );
    }
    #[test]
    fn mcp_path_fallback_does_not_mask_uri_resolution() {
        let _e = env_clr("REDDB_MCP_URI");
        assert!(
            resolve_mcp_client_options(&f1("path", "/tmp/reddb-legacy.rdb"))
                .unwrap()
                .is_none()
        );
    }
    #[test]
    fn mcp_url_flag_wins_over_env_and_defaults_timeout() {
        let _e = env_set(&[("REDDB_MCP_URI", "https://env.example:443")]);
        let o = mcp_opts(&f1("url", "reds://user:pass@cli.example:5050"));
        assert_eq!(
            o.redacted_uri,
            "reds://<redacted>:<redacted>@cli.example:5050"
        );
        assert_eq!(o.timeout, Duration::from_secs(20));
    }
    #[test]
    fn mcp_url_env_is_used_when_flag_absent_and_timeout_env_overrides_default() {
        let _e = env_set(&[
            ("REDDB_MCP_URI", "https://user:pass@env.example:443"),
            ("REDDB_MCP_TIMEOUT_S", "7"),
        ]);
        let o = mcp_opts(&empty());
        assert_eq!(
            o.redacted_uri,
            "https://<redacted>:<redacted>@env.example:443"
        );
        assert_eq!(o.timeout, Duration::from_secs(7));
    }
    #[test]
    fn mcp_url_query_timeout_overrides_env_timeout() {
        let _e = env_set(&[("REDDB_MCP_TIMEOUT_S", "7")]);
        let o = mcp_opts(&f1("url", "https://user:pass@h?timeout=3"));
        assert_eq!(o.timeout, Duration::from_secs(3));
    }
    #[test]
    fn mcp_bearer_token_rejects_cleartext_and_redacts_error() {
        let err = mcp_err(&sflags(&[
            ("url", "http://host:5000"),
            ("token", "secret-token-1"),
        ]));
        assert!(err.contains("bearer token requires TLS") && !err.contains("secret-token-1"));
    }
    #[test]
    fn mcp_api_key_rejects_cleartext_and_redacts_error() {
        let err = mcp_err(&f1("url", "http://secret-api-key@host:5000"));
        assert!(err.contains("API key requires TLS") && !err.contains("secret-api-key"));
    }
    #[test]
    fn mcp_http_basic_auth_is_rejected_before_dispatch() {
        let mut opts = McpClientOptions {
            redacted_uri: "https://<redacted>:<redacted>@db.example".into(),
            target: reddb_wire::ConnectionTarget::Http {
                base_url: "https://db.example".into(),
            },
            auth: reddb_wire::ConnectionAuth::Basic {
                user: "alice".into(),
                pass: "secret".into(),
            },
            timeout: Duration::from_secs(1),
        };
        let err = validate_mcp_remote_connect(&mut opts).unwrap_err();
        assert!(err.contains("HTTP Basic authentication is not supported"));
        assert!(!err.contains("alice") && !err.contains("secret"));
    }
    #[test]
    fn mcp_redwire_connect_options_honor_secure_scheme() {
        let anon = reddb_client::redwire::Auth::Anonymous;
        assert!(
            mcp_redwire_connect_options("db.example".into(), 5050, true, anon.clone())
                .tls
                .is_some()
        );
        assert!(
            mcp_redwire_connect_options("localhost".into(), 5050, false, anon)
                .tls
                .is_none()
        );
    }
    #[test]
    fn mcp_remote_uri_requires_credentials() {
        assert!(
            mcp_err(&f1("url", "https://db.example")).contains("remote MCP requires credentials")
        );
    }
    fn assert_anonymous_remote_mcp_tools_are_denied(tool_names: &[&str]) {
        let opts = McpClientOptions {
            redacted_uri: "https://db.example".into(),
            target: reddb_wire::ConnectionTarget::Http {
                base_url: "https://db.example".into(),
            },
            auth: reddb_wire::ConnectionAuth::Anonymous,
            timeout: Duration::from_secs(1),
        };
        let srv = RemoteMcpServer::new(opts, reddb::mcp::capability::McpCapability::ReadOnly);
        for name in tool_names {
            let parsed =
                remote_mcp_tool_call(&srv, name, reddb::json::Value::Object(Default::default()));
            assert_eq!(is_tool_err(&parsed), Some(true));
            assert!(remote_mcp_result_text(&parsed).contains("remote MCP requires credentials"));
        }
    }
    fn remote_mcp_http_server(
        response_body: &'static str,
    ) -> (String, mpsc::Receiver<String>, thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("");
        let addr = listener.local_addr().expect("");
        let (tx, rx) = mpsc::channel();
        let handle = thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("");
            let (mut req, mut buf) = (Vec::new(), [0_u8; 4096]);
            loop {
                let n = stream.read(&mut buf).expect("");
                if n == 0 {
                    break;
                }
                req.extend_from_slice(&buf[..n]);
                let Some(end) = req.windows(4).position(|b| b == b"\r\n\r\n") else {
                    continue;
                };
                let cl = String::from_utf8_lossy(&req[..end])
                    .lines()
                    .find_map(|l| {
                        let (k, v) = l.split_once(':')?;
                        k.eq_ignore_ascii_case("content-length")
                            .then(|| v.trim().parse::<usize>().expect(""))
                    })
                    .unwrap_or(0);
                if req.len() >= end + 4 + cl {
                    break;
                }
            }
            tx.send(String::from_utf8(req).expect("")).expect("");
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response_body}",
                response_body.len()
            );
            stream.write_all(resp.as_bytes()).expect("");
        });
        (format!("http://{addr}"), rx, handle)
    }
    fn authenticated_remote_mcp(base_url: String) -> RemoteMcpServer {
        RemoteMcpServer::new(
            McpClientOptions {
                redacted_uri: base_url.clone(),
                target: reddb_wire::ConnectionTarget::Http { base_url },
                auth: reddb_wire::ConnectionAuth::bearer("session-token"),
                timeout: Duration::from_secs(2),
            },
            reddb::mcp::capability::McpCapability::ReadOnly,
        )
    }
    fn json_object<const N: usize>(entries: [(&str, reddb::json::Value); N]) -> reddb::json::Value {
        reddb::json::Value::Object(
            entries
                .into_iter()
                .map(|(k, v)| (k.to_string(), v))
                .collect(),
        )
    }
    fn remote_mcp_tool_call(
        srv: &RemoteMcpServer,
        name: &str,
        args: reddb::json::Value,
    ) -> reddb::json::Value {
        let params = json_object([("name", jstr(name)), ("arguments", args)]);
        let resp = srv.handle_tools_call(Some(&reddb::json::Value::Number(1.0)), Some(&params));
        reddb::json::from_str(&resp).expect("")
    }
    fn remote_mcp_result_text(r: &reddb::json::Value) -> &str {
        r.get("result")
            .and_then(|r| r.get("content"))
            .and_then(reddb::json::Value::as_array)
            .and_then(|c| c.first())
            .and_then(|i| i.get("text"))
            .and_then(reddb::json::Value::as_str)
            .expect("")
    }
    #[test]
    fn remote_mcp_ask_uses_the_callers_authenticated_http_session() {
        let body = r#"{"ok":true,"result":{"records":[{"answer":"Only the permitted rows","sources_flat":[{"urn":"urn:row:1","payload":"allowed"}],"citations":[],"validation":{"ok":true,"warnings":[],"errors":[]},"cost_usd":0.001}]}}"#;
        let (url, rx, h) = remote_mcp_http_server(body);
        let resp = remote_mcp_tool_call(
            &authenticated_remote_mcp(url),
            reddb::runtime::ai::mcp_ask_tool::TOOL_NAME,
            json_object([("question", jstr("who owns passport O'Reilly?"))]),
        );
        assert_eq!(is_tool_err(&resp), None);
        let ans: reddb::json::Value =
            reddb::json::from_str(remote_mcp_result_text(&resp)).expect("");
        assert_eq!(
            ans.get("answer").and_then(reddb::json::Value::as_str),
            Some("Only the permitted rows")
        );
        assert!(ans
            .get("sources_flat")
            .and_then(reddb::json::Value::as_array)
            .is_some());
        assert!(ans
            .get("validation")
            .and_then(|v| v.get("warnings"))
            .and_then(reddb::json::Value::as_array)
            .is_some());
        let req = rx.recv().expect("");
        let (hdrs, req_body) = req.split_once("\r\n\r\n").expect("");
        assert!(hdrs
            .lines()
            .any(|l| l.eq_ignore_ascii_case("authorization: Bearer session-token")));
        let parsed: serde_json::Value = serde_json::from_str(req_body).expect("");
        assert_eq!(
            parsed.get("query").and_then(serde_json::Value::as_str),
            Some("ASK 'who owns passport O''Reilly?'")
        );
        assert!(!parsed.to_string().contains("session-token"));
        h.join().expect("");
    }
    #[test]
    fn remote_mcp_metadata_discovery_uses_bound_parameters() {
        let (url, rx, h) = remote_mcp_http_server(r#"{"ok":true,"result":{"records":[]}}"#);
        let crafted = "people' OR collection = 'secret";
        let resp = remote_mcp_tool_call(
            &authenticated_remote_mcp(url),
            "reddb_describe_collection",
            json_object([("collection", jstr(crafted))]),
        );
        assert_eq!(is_tool_err(&resp), None);
        let req = rx.recv().expect("");
        let (_, req_body) = req.split_once("\r\n\r\n").expect("");
        let parsed: serde_json::Value = serde_json::from_str(req_body).expect("");
        let q = parsed
            .get("query")
            .and_then(serde_json::Value::as_str)
            .expect("");
        assert!(q.contains("collection = $1") && !q.contains(crafted));
        let p0 = parsed
            .get("params")
            .and_then(serde_json::Value::as_array)
            .and_then(|p| p.first())
            .and_then(serde_json::Value::as_str);
        assert_eq!(p0, Some(crafted));
        h.join().expect("");
    }
    #[test]
    fn remote_mcp_collection_names_keep_the_legacy_array_contract() {
        for r in [
            r#"{"ok":true,"result":{"records":[{"name":"people"},{"name":"visits"}]}}"#,
            r#"{"records":[{"values":{"name":"people"}},{"values":{"name":"visits"}}]}"#,
        ] {
            let names: reddb::json::Value =
                reddb::json::from_str(&normalize_remote_collection_names(r).expect("")).expect("");
            assert_eq!(names.as_array().map(|a| a.len()), Some(2));
            assert_eq!(
                names
                    .as_array()
                    .and_then(|n| n.first())
                    .and_then(reddb::json::Value::as_str),
                Some("people")
            );
        }
    }
    #[test]
    fn remote_mcp_read_only_mode_rejects_mutation_before_connecting() {
        let srv = authenticated_remote_mcp("http://127.0.0.1:1".into());
        let resp = remote_mcp_tool_call(
            &srv,
            "reddb_query",
            json_object([("sql", jstr("DROP TABLE customers"))]),
        );
        assert_eq!(is_tool_err(&resp), Some(true));
        assert!(remote_mcp_result_text(&resp).contains("read-only"));
    }
    #[test]
    fn remote_mcp_only_advertises_implemented_tools() {
        let srv = authenticated_remote_mcp("http://127.0.0.1:1".into());
        let raw = srv.handle_tools_list(Some(&reddb::json::Value::Number(1.0)));
        let resp: reddb::json::Value = reddb::json::from_str(&raw).expect("");
        let names: Vec<&str> = resp
            .get("result")
            .and_then(|r| r.get("tools"))
            .and_then(reddb::json::Value::as_array)
            .expect("")
            .iter()
            .filter_map(|t| t.get("name").and_then(reddb::json::Value::as_str))
            .collect();
        for exp in [
            "reddb_query",
            "reddb_collections",
            "reddb_catalog",
            "reddb_describe_collection",
            "reddb_find_field",
            reddb::runtime::ai::mcp_ask_tool::TOOL_NAME,
        ] {
            assert!(names.contains(&exp));
        }
        assert!(!names.contains(&"reddb_vault_unseal"));
    }
    #[test]
    fn anonymous_remote_mcp_rejects_every_vault_tool() {
        assert_anonymous_remote_mcp_tools_are_denied(&[
            "reddb_vault_get",
            "reddb_vault_put",
            "reddb_vault_unseal",
        ]);
    }
    #[test]
    fn anonymous_remote_mcp_rejects_every_auth_tool() {
        assert_anonymous_remote_mcp_tools_are_denied(&[
            "reddb_auth_bootstrap",
            "reddb_auth_create_user",
            "reddb_auth_login",
            "reddb_auth_create_api_key",
            "reddb_auth_list_users",
        ]);
    }
    #[test]
    fn admin_token_reads_file_env_and_flag_wins() {
        let dir =
            std::env::temp_dir().join(format!("reddb-admin-token-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("token");
        std::fs::write(&path, "file-token\n").unwrap();
        let ps = path.to_string_lossy().to_string();
        let _e = env_scope(
            &["RED_ADMIN_TOKEN RED_ADMIN_TOKEN_FILE"],
            &[("RED_ADMIN_TOKEN_FILE", ps.as_str())],
        );
        assert_eq!(
            admin_token_from_flags_or_env(&empty()).as_deref(),
            Some("file-token")
        );
        assert_eq!(
            admin_token_from_flags_or_env(&f1("token", "flag-token")).as_deref(),
            Some("flag-token")
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
    #[test]
    fn resolve_server_binds_defaults_to_grpc() {
        let _e = env_clr(BIND_ENVS);
        let (grpc, http) = resolve_server_binds(&empty()).unwrap();
        assert_eq!(
            grpc.as_deref(),
            Some(ServerTransport::Grpc.default_bind_addr())
        );
        assert_eq!(http, None);
    }
    #[test]
    fn resolve_server_binds_supports_dual_stack_defaults() {
        let _e = env_clr(BIND_ENVS);
        let (grpc, http) = resolve_server_binds(&flags_of([
            ("grpc", bool_flag(true)),
            ("http", bool_flag(true)),
        ]))
        .unwrap();
        assert_eq!(
            grpc.as_deref(),
            Some(ServerTransport::Grpc.default_bind_addr())
        );
        assert_eq!(
            http.as_deref(),
            Some(ServerTransport::Http.default_bind_addr())
        );
    }
    #[test]
    fn resolve_server_binds_rejects_ambiguous_legacy_bind() {
        let _e = env_clr(BIND_ENVS);
        let f = flags_of([
            ("grpc", bool_flag(true)),
            ("http", bool_flag(true)),
            ("bind", str_flag("0.0.0.0:9999")),
        ]);
        assert!(resolve_server_binds(&f)
            .unwrap_err()
            .contains("--bind is ambiguous"));
    }
    #[test]
    fn resolve_server_binds_accepts_explicit_dual_addresses() {
        let (grpc, http) = resolve_server_binds(&sflags(&[
            ("grpc-bind", "0.0.0.0:55055"),
            ("http-bind", "0.0.0.0:5000"),
        ]))
        .unwrap();
        assert_eq!(
            (grpc.as_deref(), http.as_deref()),
            (Some("0.0.0.0:55055"), Some("0.0.0.0:5000"))
        );
    }
    #[test]
    fn build_http_limits_flag_overrides_env() {
        let _e = env_set(&[
            ("REDDB_HTTP_MAX_HANDLERS", "99"),
            ("REDDB_HTTP_EXECUTION_WORKERS", "12"),
            ("REDDB_HTTP_HANDLER_TIMEOUT_MS", "7000"),
            ("REDDB_HTTP_RETRY_AFTER_SECS", "9"),
        ]);
        let f = sflags(&[
            ("http-max-handlers", "16"),
            ("http-execution-workers", "4"),
            ("http-handler-timeout-ms", "5000"),
            ("http-retry-after-secs", "3"),
        ]);
        let l = build_http_limits_cli_input(&f).unwrap();
        assert_eq!(
            (
                l.max_handlers_flag,
                l.execution_workers_flag,
                l.handler_timeout_ms_flag,
                l.retry_after_secs_flag
            ),
            (Some(16), Some(4), Some(5_000), Some(3))
        );
        assert_eq!(
            (
                l.max_handlers_env,
                l.execution_workers_env,
                l.handler_timeout_ms_env,
                l.retry_after_secs_env
            ),
            (Some(99), Some(12), Some(7_000), Some(9))
        );
    }
    #[test]
    fn http_limits_that_are_not_given_leave_the_variables_in_charge() {
        let _e = env_set(&[
            ("REDDB_HTTP_HANDLER_TIMEOUT_MS", "7000"),
            ("REDDB_HTTP_RETRY_AFTER_SECS", "9"),
        ]);
        for cmd in ["server", "replica"] {
            let l = build_http_limits_cli_input(&parsed_flags(cmd, &[])).unwrap();
            assert_eq!(
                (l.handler_timeout_ms_flag, l.handler_timeout_ms_env),
                (None, Some(7_000))
            );
            assert_eq!(
                (l.retry_after_secs_flag, l.retry_after_secs_env),
                (None, Some(9))
            );
        }
    }
    #[test]
    fn log_options_that_are_not_given_leave_the_stored_settings_in_charge() {
        use reddb::telemetry::LogFormat;
        let _lock = env_lock().lock().unwrap();
        let u = parsed_srv_cfg(&[]).telemetry.unwrap();
        assert!(!u.level_explicit && !u.format_explicit && !u.rotation_keep_days_explicit);
        assert_eq!((u.format, u.rotation_keep_days), (LogFormat::Pretty, 14));
        let g = parsed_srv_cfg(&[
            "--log-level=debug",
            "--log-format=json",
            "--log-keep-days=3",
        ])
        .telemetry
        .unwrap();
        assert!(g.level_explicit && g.format_explicit && g.rotation_keep_days_explicit);
        assert_eq!(
            (g.level_filter.as_str(), g.format, g.rotation_keep_days),
            ("debug", LogFormat::Json, 3)
        );
    }
    #[test]
    fn build_http_limits_rejects_zero_cap_flag() {
        let _e = env_clr("REDDB_HTTP_MAX_HANDLERS");
        let err = lim_err(&f1("http-max-handlers", "0"));
        assert!(err.contains("--http-max-handlers") && err.contains(">= 1"));
    }
    #[test]
    fn build_http_limits_rejects_zero_execution_workers_flag() {
        let _e = env_clr("REDDB_HTTP_EXECUTION_WORKERS");
        let err = lim_err(&f1("http-execution-workers", "0"));
        assert!(err.contains("--http-execution-workers") && err.contains(">= 1"));
    }
    #[test]
    fn build_http_limits_rejects_too_short_timeout_flag() {
        let _e = env_clr("REDDB_HTTP_HANDLER_TIMEOUT_MS");
        assert!(lim_err(&f1("http-handler-timeout-ms", "10")).contains("handler_timeout_ms"));
    }
    #[test]
    fn build_http_limits_rejects_out_of_range_retry_after_flag() {
        let _e = env_clr("REDDB_HTTP_RETRY_AFTER_SECS");
        let err = lim_err(&f1("http-retry-after-secs", "99"));
        assert!(err.contains("retry_after_secs") && err.contains("[1, 30]"));
    }
    #[test]
    fn build_http_limits_rejects_garbage_env() {
        let _e = env_set(&[("REDDB_HTTP_MAX_HANDLERS", "not-a-number")]);
        assert!(lim_err(&empty()).contains("REDDB_HTTP_MAX_HANDLERS"));
    }
    #[test]
    fn build_server_config_defaults_to_router_on_5050() {
        let _e = env_clr(BIND_ENVS);
        let c = srv_cfg(&empty());
        assert_eq!(
            c.router_bind_addr.as_deref(),
            Some(reddb::service_cli::DEFAULT_ROUTER_BIND_ADDR)
        );
        assert_eq!(
            (c.grpc_bind_addr, c.http_bind_addr, c.wire_bind_addr),
            (None, None, None)
        );
    }
    #[test]
    fn build_server_config_defaults_ui_off() {
        let _e = env_clr(BIND_ENVS);
        let c = srv_cfg(&empty());
        assert!(!c.ui && c.ui_dir.is_none());
    }
    #[test]
    fn build_server_config_threads_ui_flags() {
        let _e = env_clr(BIND_ENVS);
        let c = srv_cfg(&flags_of([
            ("ui", bool_flag(true)),
            ("ui-dir", str_flag("/srv/red-ui/dist")),
        ]));
        assert!(c.ui && c.ui_dir.as_deref() == Some(Path::new("/srv/red-ui/dist")));
    }
    #[test]
    fn build_server_config_threads_ws_allowed_origins() {
        let _e = env_scope(
            &[BIND_ENVS, "REDDB_WS_ALLOWED_ORIGINS RED_WS_ALLOWED_ORIGINS"],
            &[],
        );
        assert!(srv_cfg(&empty()).ws_allowed_origins.is_empty());
        let c = srv_cfg(&f1(
            "ws-allowed-origins",
            "https://app.example.com, https://admin.example.com",
        ));
        assert_eq!(
            c.ws_allowed_origins,
            vec!["https://app.example.com", "https://admin.example.com"]
        );
    }
    #[test]
    fn build_server_config_maps_legacy_bind_to_router_when_no_transport_is_selected() {
        let _e = env_clr(BIND_ENVS);
        let c = srv_cfg(&f1("bind", "0.0.0.0:5050"));
        assert_eq!(c.router_bind_addr.as_deref(), Some("0.0.0.0:5050"));
        assert_eq!((c.grpc_bind_addr, c.http_bind_addr), (None, None));
    }
    #[test]
    fn build_server_config_uses_docker_env_defaults() {
        let _e = env_set(&[
            ("REDDB_DATA_PATH", "/data/data.rdb"),
            ("REDDB_WIRE_BIND_ADDR", "0.0.0.0:5050"),
            ("REDDB_GRPC_BIND_ADDR", "0.0.0.0:55055"),
            ("REDDB_HTTP_BIND_ADDR", "0.0.0.0:5000"),
            ("REDDB_VAULT", "true"),
        ]);
        let c = srv_cfg(&f1("path", "./data/reddb.rdb"));
        assert_eq!(c.path.as_deref(), Some(Path::new("/data/data.rdb")));
        assert_eq!(c.router_bind_addr, None);
        assert_eq!(c.wire_bind_addr.as_deref(), Some("0.0.0.0:5050"));
        assert_eq!(c.grpc_bind_addr.as_deref(), Some("0.0.0.0:55055"));
        assert_eq!(c.http_bind_addr.as_deref(), Some("0.0.0.0:5000"));
        assert!(c.vault);
    }
    #[test]
    fn build_server_config_suppresses_env_wire_bind_when_wire_tls_flag_owns_the_port() {
        let _e = env_scope(&[BIND_ENVS], &[("REDDB_WIRE_BIND_ADDR", "0.0.0.0:5050")]);
        let c = srv_cfg(&sflags(&[
            ("http-bind", "[::]:5055"),
            ("grpc-bind", "[::]:5555"),
            ("wire-tls-bind", "[::]:5050"),
        ]));
        assert_eq!(
            (c.wire_bind_addr, c.wire_tls_bind_addr.as_deref()),
            (None, Some("[::]:5050"))
        );
    }
    #[test]
    fn build_server_config_keeps_env_wire_bind_when_ports_differ_from_wire_tls() {
        let _e = env_scope(&[BIND_ENVS], &[("REDDB_WIRE_BIND_ADDR", "0.0.0.0:5050")]);
        let c = srv_cfg(&f1("wire-tls-bind", "[::]:5051"));
        assert_eq!(
            (c.wire_bind_addr.as_deref(), c.wire_tls_bind_addr.as_deref()),
            (Some("0.0.0.0:5050"), Some("[::]:5051"))
        );
    }
    #[test]
    fn build_server_config_rejects_explicit_wire_and_wire_tls_flags_on_same_port() {
        let _e = env_clr(BIND_ENVS);
        let err = srv_err(&sflags(&[
            ("wire-bind", "0.0.0.0:5050"),
            ("wire-tls-bind", "[::]:5050"),
        ]));
        assert!(err.contains("same port"));
    }
    #[test]
    fn build_server_config_prefers_cli_flags_over_env_defaults() {
        let _e = env_set(&[
            ("REDDB_DATA_PATH", "/data/data.rdb"),
            ("REDDB_GRPC_BIND_ADDR", "0.0.0.0:55055"),
            ("REDDB_HTTP_BIND_ADDR", "0.0.0.0:5000"),
        ]);
        let c = srv_cfg(&sflags(&[
            ("path", "/tmp/override.rdb"),
            ("http-bind", "127.0.0.1:18080"),
        ]));
        assert_eq!(c.path.as_deref(), Some(Path::new("/tmp/override.rdb")));
        assert_eq!(
            (c.grpc_bind_addr.as_deref(), c.http_bind_addr.as_deref()),
            (Some("0.0.0.0:55055"), Some("127.0.0.1:18080"))
        );
    }
    #[test]
    fn build_server_config_reads_auth_and_bootstrap_env() {
        let _e = env_set(&[
            ("REDDB_AUTH", "true"),
            ("REDDB_REQUIRE_AUTH", "true"),
            ("REDDB_VAULT", "true"),
            ("REDDB_BOOTSTRAP_PRESET", "production"),
            ("REDDB_BOOTSTRAP_MANIFEST", "/etc/reddb/bootstrap.json"),
        ]);
        let c = srv_cfg(&empty());
        assert!(c.auth && c.require_auth && c.vault);
        assert_eq!(c.bootstrap.preset.as_deref(), Some("production"));
        assert_eq!(
            c.bootstrap.manifest.as_deref(),
            Some(Path::new("/etc/reddb/bootstrap.json"))
        );
    }
    #[test]
    fn build_server_config_prefers_cli_bootstrap_preset_over_env() {
        let _e = env_set(&[("REDDB_BOOTSTRAP_PRESET", "production")]);
        let c = srv_cfg(&sflags(&[
            ("bootstrap-preset", "cloud"),
            ("bootstrap-admin", "head"),
            ("bootstrap-admin-password", "head-pass"),
            ("customer-admin", "customer"),
            ("customer-admin-password", "customer-pass"),
        ]));
        assert_eq!(c.bootstrap.preset.as_deref(), Some("cloud"));
        assert_eq!(c.bootstrap.admin_username.as_deref(), Some("head"));
        assert_eq!(c.bootstrap.admin_password.as_deref(), Some("head-pass"));
        assert_eq!(c.bootstrap.customer_admin.as_deref(), Some("customer"));
        assert_eq!(
            c.bootstrap.customer_admin_password.as_deref(),
            Some("customer-pass")
        );
    }
    #[test]
    fn build_server_config_defaults_primary_role_to_dev_primary_replica_profile() {
        let _e = env_clr(STORAGE_ENVS);
        let c = srv_cfg(&f1("role", "primary"));
        assert_eq!(
            c.storage_profile.deploy_profile,
            DeployProfile::PrimaryReplica
        );
        assert_eq!(c.storage_profile.packaging, StoragePackaging::SingleFile);
    }
    #[test]
    fn build_server_config_uses_topology_env_for_storage_default() {
        let _e = env_scope(
            &[STORAGE_ENVS, AUTH_ENVS],
            &[
                ("REDDB_TOPOLOGY", "serverless"),
                ("REDDB_NODE_ROLE", "serverless"),
            ],
        );
        let c = srv_cfg(&empty());
        assert_eq!(
            (c.role.as_str(), c.storage_profile.deploy_profile),
            ("standalone", DeployProfile::Serverless)
        );
    }
    #[test]
    fn operational_bootstrap_uses_config_file_env() {
        let _e = env_scope(
            &[STORAGE_ENVS],
            &[("REDDB_CONFIG_FILE", "/etc/reddb/custom.json")],
        );
        let plan = resolve_operational_bootstrap(&empty(), None).unwrap();
        assert_eq!(plan.config_file_path, "/etc/reddb/custom.json");
    }
    #[test]
    fn startup_policy_cli_flag_overrides_env_then_json() {
        use reddb::startup::StartupMode;

        let dir = tempfile::tempdir().expect("temporary configuration directory");
        let path = dir.path().join("config.json");
        std::fs::write(
            &path,
            r#"{"startup":{"policy":"lazy","overrides":{"graph":"lazy"}}}"#,
        )
        .expect("write startup configuration");
        let _env = env_scope(
            &[
                BIND_ENVS,
                STORAGE_ENVS,
                AUTH_ENVS,
                "REDDB_STARTUP_POLICY REDDB_STARTUP_POLICY_FILE",
            ],
            &[("REDDB_CONFIG_FILE", path.to_str().expect("UTF-8 path"))],
        );
        let policy = |args: &[&str]| {
            let (_, startup) = build_server_config(&parsed_flags("server", args), None)
                .expect("valid startup configuration");
            assert_eq!(startup.policy.overrides.graph, Some(StartupMode::Lazy));
            startup.policy.policy
        };
        assert_eq!(policy(&[]), StartupMode::Lazy);
        let _override = EnvGuard::set(&[("REDDB_STARTUP_POLICY", "eager")]);
        assert_eq!(policy(&[]), StartupMode::Eager);
        assert_eq!(
            policy(&["--startup-policy", "adaptive"]),
            StartupMode::Adaptive
        );
    }
    #[test]
    fn build_server_config_uses_node_role_env_for_primary_replica() {
        let _e = env_scope(
            &[STORAGE_ENVS],
            &[
                ("REDDB_TOPOLOGY", "primary-replica"),
                ("REDDB_NODE_ROLE", "replica"),
            ],
        );
        let c = srv_cfg(&empty());
        assert_eq!((c.role.as_str(), c.primary_addr), ("replica", None));
        assert_eq!(
            c.storage_profile.deploy_profile,
            DeployProfile::PrimaryReplica
        );
    }
    #[test]
    fn b137_server_args_honour_node_role_env_unless_role_is_passed() {
        let _e = env_clr(STORAGE_ENVS);
        let role = |args: &[&str]| {
            let args: Vec<String> = args.iter().map(|a| a.to_string()).collect();
            let res = parse_args(identify_command(&args).as_deref(), &args);
            assert!(res.errors.is_empty());
            srv_cfg(&res.flags).role
        };
        assert_eq!(role(&["server"]), "standalone");
        for (topo, nr) in [
            ("primary-replica", "primary"),
            ("primary-replica", "replica"),
            ("primary-replica", "witness"),
            ("cluster", "router"),
        ] {
            let _g = EnvGuard::set(&[
                ("REDDB_TOPOLOGY", topo),
                ("REDDB_NODE_ROLE", nr),
                ("REDDB_NO_AUTH", "true"),
            ]);
            assert_eq!(role(&["server"]), nr);
        }
        let _g = EnvGuard::set(&[("REDDB_NODE_ROLE", "primary")]);
        assert_eq!(role(&["server", "--role", "replica"]), "replica");
        assert_eq!(role(&["server", "--role=standalone"]), "standalone");
        assert_eq!(role(&["server", "-r", "replica"]), "replica");
    }
    #[test]
    fn server_sensor_role_accepts_flags_or_environment_and_rejects_peers() {
        let _env = env_scope(
            &[
                STORAGE_ENVS,
                BIND_ENVS,
                AUTH_ENVS,
                "REDDB_CLUSTER_VOTERS REDDB_CLUSTER_PEERS REDDB_CLUSTER_PEERS_FILE",
                "REDDB_SUPERVISOR_PEERS REDDB_SUPERVISOR_PEERS_FILE",
            ],
            &[],
        );
        let parse = |args: &[&str]| {
            let args: Vec<_> = args.iter().map(|s| s.to_string()).collect();
            let parsed = parse_args(Some("server"), &args);
            assert!(parsed.errors.is_empty(), "{:?}", parsed.errors);
            parsed.flags
        };
        let defaults = parse(&["server"]);
        assert_eq!(srv_cfg(&defaults).role, "standalone");
        for flag in ["--role", "--node-role", "-r"] {
            let config = srv_cfg(&parse(&["server", flag, "sensor"]));
            assert_eq!(config.role, "sensor");
            assert_eq!(
                config.storage_profile.deploy_profile,
                DeployProfile::Embedded
            );
        }
        let _sensor = EnvGuard::set(&[
            ("REDDB_NODE_ROLE", "sensor"),
            ("REDDB_TOPOLOGY", "standalone"),
        ]);
        assert_eq!(srv_cfg(&defaults).role, "sensor");
        let err = srv_err(&parse(&["server", "--primary-addr", "http://n1:55055"]));
        assert!(err.contains("--primary-addr"), "{err}");
        for key in ["REDDB_CLUSTER_PEERS", "REDDB_SUPERVISOR_PEERS"] {
            let _peer = EnvGuard::set(&[(key, "n1=http://n1:55055")]);
            let err = srv_err(&defaults);
            assert!(err.contains("sensor") && err.contains("peers"), "{err}");
        }
    }
    #[test]
    fn build_server_config_reads_primary_addr_env_for_replica() {
        let _e = env_scope(
            &[STORAGE_ENVS],
            &[
                ("REDDB_TOPOLOGY", "primary-replica"),
                ("REDDB_NODE_ROLE", "replica"),
                ("REDDB_PRIMARY_ADDR", "http://primary:55055"),
            ],
        );
        let c = srv_cfg(&empty());
        assert_eq!(
            (c.role.as_str(), c.primary_addr.as_deref()),
            ("replica", Some("http://primary:55055"))
        );
    }
    #[test]
    fn server_data_role_never_defaults_to_the_shared_listener() {
        let _env = env_scope(
            &[
                STORAGE_ENVS,
                BIND_ENVS,
                AUTH_ENVS,
                "REDDB_GRPC_TLS_BIND REDDB_CLUSTER_VOTERS REDDB_CLUSTER_PEERS_FILE",
            ],
            &[(
                "REDDB_CLUSTER_PEERS",
                "n1=http://n1:55055,n2=http://n2:55055",
            )],
        );
        let flags = f1("role", "data");
        assert!(srv_err(&flags).contains("--grpc-bind"));
        assert!(
            srv_err(&sflags(&[("role", "data"), ("bind", "127.0.0.1:5000")]))
                .contains("--grpc-bind")
        );
        let config = srv_cfg(&sflags(&[
            ("role", "data"),
            ("grpc-bind", "127.0.0.1:55055"),
        ]));
        assert_eq!(config.role, "data");
        assert_eq!(config.grpc_bind_addr.as_deref(), Some("127.0.0.1:55055"));
        assert!(config.router_bind_addr.is_none() && config.http_bind_addr.is_none());
        let _tls = EnvGuard::set(&[("REDDB_GRPC_TLS_BIND", "127.0.0.1:55056")]);
        let config = srv_cfg(&flags);
        assert!(config.router_bind_addr.is_none() && config.grpc_bind_addr.is_none());
        assert_eq!(
            config.grpc_tls_bind_addr.as_deref(),
            Some("127.0.0.1:55056")
        );
    }
    #[test]
    fn build_server_config_keeps_cluster_member_on_standalone_process_role() {
        let _e = env_scope(
            &[STORAGE_ENVS],
            &[
                ("REDDB_TOPOLOGY", "cluster"),
                ("REDDB_NODE_ROLE", "cluster-member"),
            ],
        );
        let c = srv_cfg(&empty());
        assert_eq!(
            (c.role.as_str(), c.storage_profile.deploy_profile),
            ("standalone", DeployProfile::Cluster)
        );
    }
    #[test]
    fn build_server_config_rejects_cluster_auth_bootstrap_env() {
        let _e = env_scope(
            &[STORAGE_ENVS],
            &[
                ("REDDB_TOPOLOGY", "cluster"),
                ("REDDB_NODE_ROLE", "cluster-member"),
                ("REDDB_PRESET", "production"),
                ("REDDB_USERNAME", "ops"),
                ("REDDB_PASSWORD", "hunter2"),
            ],
        );
        let err = srv_err(&empty());
        assert!(
            err.contains("REDDB_PRESET")
                && err.contains("cluster-shaped boots")
                && err.contains("writer/volume owner")
        );
    }
    #[test]
    fn build_server_config_rejects_auth_bootstrap_env_with_cluster_storage_preset() {
        let _e = env_scope(
            &[STORAGE_ENVS, AUTH_ENVS],
            &[
                ("REDDB_STORAGE_PRESET", "cluster"),
                ("REDDB_BOOTSTRAP_MANIFEST", "/etc/reddb/bootstrap.json"),
            ],
        );
        let err = srv_err(&empty());
        assert!(err.contains("REDDB_BOOTSTRAP_MANIFEST") && err.contains("cluster-shaped boots"));
    }
    #[test]
    fn build_server_config_allows_cluster_bootstrap_env_under_no_auth() {
        let _e = env_scope(
            &[STORAGE_ENVS],
            &[
                ("REDDB_TOPOLOGY", "cluster"),
                ("REDDB_NODE_ROLE", "cluster-member"),
                ("REDDB_PRESET", "production"),
                ("REDDB_USERNAME", "ops"),
                ("REDDB_PASSWORD", "hunter2"),
            ],
        );
        let c = srv_cfg(&flags_of([("no-auth", bool_flag(true))]));
        assert!(c.no_auth && c.role == "standalone");
        assert_eq!(c.storage_profile.deploy_profile, DeployProfile::Cluster);
    }
    #[test]
    fn build_server_config_accepts_production_ha_storage_preset() {
        let _e = env_clr(STORAGE_ENVS);
        let c = srv_cfg(&f1("storage-preset", "primary-replica-production-ha"));
        assert_eq!(
            c.storage_profile.deploy_profile,
            DeployProfile::PrimaryReplica
        );
        assert_eq!(
            c.storage_profile.packaging,
            StoragePackaging::OperationalDirectory
        );
        assert_eq!(c.storage_profile.replica_count, 2);
    }
    #[test]
    fn build_server_config_rejects_primary_replica_backup_single_file() {
        let _e = env_clr(STORAGE_ENVS);
        let f = flags_of([
            ("storage-profile", str_flag("primary-replica")),
            ("storage-packaging", str_flag("single-file")),
            ("managed-backup", bool_flag(true)),
        ]);
        let err = srv_err(&f);
        assert!(
            err.contains("production primary-replica") && err.contains("operational-directory")
        );
    }
    #[test]
    fn build_server_config_rejects_cluster_single_file() {
        let _e = env_clr(STORAGE_ENVS);
        let err = srv_err(&sflags(&[
            ("storage-profile", "cluster"),
            ("storage-packaging", "single-file"),
        ]));
        assert!(err.contains("cluster") && err.contains("embedded single-file"));
    }
    #[test]
    fn parser_default_path_yields_to_docker_env_path() {
        let _e = env_set(&[
            ("REDDB_DATA_PATH", "/data/data.rdb"),
            ("REDDB_WIRE_BIND_ADDR", "0.0.0.0:5050"),
            ("REDDB_GRPC_BIND_ADDR", "0.0.0.0:55055"),
            ("REDDB_HTTP_BIND_ADDR", "0.0.0.0:5000"),
        ]);
        let c = parsed_srv_cfg(&[]);
        assert_eq!(c.path.as_deref(), Some(Path::new("/data/data.rdb")));
        assert_eq!(c.wire_bind_addr.as_deref(), Some("0.0.0.0:5050"));
        assert_eq!(c.grpc_bind_addr.as_deref(), Some("0.0.0.0:55055"));
        assert_eq!(c.http_bind_addr.as_deref(), Some("0.0.0.0:5000"));
    }
    #[test]
    fn parser_accepts_pg_bind_and_no_log_file_server_flags() {
        let _e = env_clr(BIND_ENVS);
        let c = parsed_srv_cfg(&["--pg-bind", "127.0.0.1:55432", "--no-log-file"]);
        assert_eq!(c.pg_bind_addr.as_deref(), Some("127.0.0.1:55432"));
        assert_eq!(
            (c.router_bind_addr, c.grpc_bind_addr, c.http_bind_addr),
            (None, None, None)
        );
        assert!(c.telemetry.as_ref().expect("").log_file_disabled);
    }
    #[test]
    fn parser_threads_explicit_disk_residency_into_server_config() {
        let _lock = env_lock().lock().unwrap();
        assert!(!parsed_srv_cfg(&[]).bounded_disk_residency);
        assert!(parsed_srv_cfg(&["--bounded-disk-residency"]).bounded_disk_residency);
    }
    #[test]
    fn parser_accepts_first_boot_server_flags() {
        let _e = env_clr(AUTH_ENVS);
        let c = parsed_srv_cfg(&[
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
        ]);
        assert!(c.auth && c.require_auth && c.vault);
        assert_eq!(c.bootstrap.preset.as_deref(), Some("cloud"));
        assert_eq!(c.bootstrap.cloud_head_admin.as_deref(), Some("head"));
        assert_eq!(
            c.bootstrap.cloud_head_admin_password.as_deref(),
            Some("head-pass")
        );
        assert_eq!(c.bootstrap.customer_admin.as_deref(), Some("customer"));
    }
    #[test]
    fn build_systemd_service_config_defaults_to_router_on_5050() {
        let _e = env_clr(BIND_ENVS);
        let c = sys_cfg(&empty());
        assert_eq!(
            c.router_bind_addr.as_deref(),
            Some(reddb::service_cli::DEFAULT_ROUTER_BIND_ADDR)
        );
        assert_eq!((c.grpc_bind_addr, c.http_bind_addr), (None, None));
    }
    #[test]
    fn build_systemd_service_config_keeps_explicit_http_bind() {
        let _e = env_clr(BIND_ENVS);
        let c = sys_cfg(&f1("http-bind", "0.0.0.0:5000"));
        assert_eq!(
            (
                c.router_bind_addr,
                c.grpc_bind_addr,
                c.login_certificate_file
            ),
            (None, None, None)
        );
        assert_eq!(c.http_bind_addr.as_deref(), Some("0.0.0.0:5000"));
    }
    #[test]
    fn a_service_with_a_login_needs_its_three_flags_together() {
        let _e = env_clr(BIND_ENVS);
        let build = |vault: bool, login: bool, file: Option<&str>| {
            let mut flags = empty();
            if vault {
                flags.insert("vault".into(), bool_flag(true));
            }
            if login {
                flags.insert("require-auth".into(), bool_flag(true));
            }
            if let Some(f) = file {
                flags.insert("certificate-file".into(), str_flag(f));
            }
            build_systemd_service_config(&flags)
        };
        let file = "/etc/reddb/certificate";
        assert_eq!(
            build(true, true, Some(file))
                .unwrap()
                .login_certificate_file,
            Some(PathBuf::from(file))
        );
        for (v, l, f, says) in [
            (true, false, None, "--require-auth and --certificate-file"),
            (false, true, None, "--vault and --certificate-file"),
            (true, true, None, "needs --certificate-file"),
            (false, false, Some(file), "--vault and --require-auth"),
            (true, false, Some(file), "needs --require-auth"),
            (false, true, Some(file), "needs --vault"),
            (true, true, Some("certificate"), "full path"),
            (true, true, Some("/root/certificate"), "can't read"),
            (
                true,
                true,
                Some("/etc/a\nExecStartPre=/bin/true"),
                "full path",
            ),
        ] {
            assert!(build(v, l, f).expect_err(says).contains(says));
        }
    }
    #[test]
    fn file_uri_relative_is_resolved_to_absolute() {
        let out = canonicalize_file_uri("file://./relative.rdb").expect("");
        assert!(out.starts_with("file:///") && out.ends_with("/relative.rdb"));
        let reddb_wire::ConnectionTarget::File { path } = reddb_wire::parse(&out).unwrap() else {
            panic!()
        };
        assert_eq!(path, std::env::current_dir().unwrap().join("relative.rdb"));
    }
    #[test]
    fn file_uri_bare_relative_path_is_resolved() {
        let out = canonicalize_file_uri("./data/x.rdb").expect("");
        let reddb_wire::ConnectionTarget::File { path } = reddb_wire::parse(&out).unwrap() else {
            panic!()
        };
        assert_eq!(path, std::env::current_dir().unwrap().join("data/x.rdb"));
    }
    #[test]
    fn file_uri_absolute_is_preserved_and_normalized() {
        assert_eq!(
            canonicalize_file_uri("file:///var/lib/reddb/data.rdb").unwrap(),
            "file:///var/lib/reddb/data.rdb"
        );
        assert_eq!(
            canonicalize_file_uri("file:///var/lib/../lib/./reddb/data.rdb").unwrap(),
            "file:///var/lib/reddb/data.rdb"
        );
    }
    #[test]
    fn file_uri_empty_path_is_rejected() {
        assert!(canonicalize_file_uri("file://").is_err());
    }
    #[test]
    fn format_cache_stats_pretty_renders_header_and_known_fields() {
        let out = format_cache_stats_pretty(
            r#"{"ok":true,"hits":10,"misses":2,"entries":5,"bytes_in_use":1024}"#,
        );
        for s in [
            "Metric",
            "Value",
            "Hits",
            "10",
            "Misses",
            "2",
            "Entries",
            "L1 bytes in use",
        ] {
            assert!(out.contains(s));
        }
        assert!(!out.contains("Evictions"));
    }
    #[test]
    fn format_cache_stats_pretty_falls_back_to_raw_on_invalid_json() {
        assert_eq!(
            format_cache_stats_pretty("not json at all").trim(),
            "not json at all"
        );
    }
    #[test]
    fn format_cache_stats_pretty_renders_separator_line() {
        assert!(format_cache_stats_pretty(r#"{"hits":0}"#)
            .contains("--------------------------------------------------"));
    }
    #[test]
    fn format_cache_stats_pretty_aligns_metric_and_value_columns() {
        let exp = format!(
            "{:<30} {}\n{}\n{:<30} {}\n{:<30} {}\n",
            "Metric",
            "Value",
            "-".repeat(50),
            "Hits",
            10,
            "Misses",
            2
        );
        assert_eq!(format_cache_stats_pretty(r#"{"hits":10,"misses":2}"#), exp);
    }
    fn sample_admin_result() -> QueryResult {
        QueryResult {
            statement: "SELECT * FROM red.collections".into(),
            affected: 0,
            columns: ["name", "model", "internal"].map(str::to_string).to_vec(),
            rows: vec![
                admin_row("users", "table", false),
                admin_row("red.collections", "table", true),
            ],
            notice: None,
        }
    }
    fn admin_row(name: &str, model: &str, internal: bool) -> Vec<(String, reddb_client::ValueOut)> {
        vec![
            ("name".into(), reddb_client::ValueOut::String(name.into())),
            ("model".into(), reddb_client::ValueOut::String(model.into())),
            ("internal".into(), reddb_client::ValueOut::Bool(internal)),
        ]
    }
    fn rendered(result: &QueryResult, format: RowFormat) -> String {
        String::from_utf8(format_query_result(result, format)).expect("")
    }
    #[test]
    fn admin_table_renders_aligned_plain_columns() {
        let out = rendered(&sample_admin_result(), RowFormat::Table);
        let exp = "name             model  internal\n---------------  -----  --------\nusers            table  false\nred.collections  table  true\n";
        assert_eq!(out, exp);
        assert!(!out.contains('\u{1b}'));
    }
    #[test]
    fn admin_rows_json_outputs_bare_array_for_jq() {
        let out = rendered(&sample_admin_result(), RowFormat::Json);
        assert!(
            out.starts_with('[') && out.contains(r#""name":"users""#) && !out.contains(r#""ok""#)
        );
    }
    #[test]
    fn admin_csv_escapes_commas_and_quotes() {
        let res = QueryResult {
            statement: "SELECT * FROM red.collections".into(),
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
            rendered(&res, RowFormat::Csv),
            "name,model\n\"weird,\"\"name\"\"\",table\n"
        );
    }
    #[test]
    fn admin_section_csv_carries_a_leading_section_column() {
        let s = with_section_column("schema", &sample_admin_result());
        let exp = "section,name,model,internal\nschema,users,table,false\nschema,red.collections,table,true\n";
        assert_eq!(rendered(&s, RowFormat::Csv), exp);
    }
    #[test]
    fn admin_section_csv_infers_columns_when_the_response_omits_them() {
        let mut r = sample_admin_result();
        r.columns.clear();
        assert_eq!(
            with_section_column("stats", &r).columns,
            vec!["section", "name", "model", "internal"]
        );
    }
}
