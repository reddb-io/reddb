/// RedDB command definitions.
///
/// Defines the command tree, Flag and Route types used by help and completion
/// generators, and the schema for each built-in command.
use std::fmt::Write;

use super::types::FlagSchema;

/// Lightweight flag descriptor used by the help generator.
#[derive(Debug, Clone)]
pub struct Flag {
    pub short: Option<char>,
    pub long: String,
    pub description: String,
    pub default: Option<String>,
    pub arg: Option<String>,
}

impl Flag {
    pub fn new(long: &str, desc: &str) -> Self {
        Self {
            short: None,
            long: long.to_string(),
            description: desc.to_string(),
            default: None,
            arg: None,
        }
    }

    builder_methods! {
        with_short(short: char) => short = Some(short);
        with_default(default: &str) => default = Some(default.to_string());
        with_arg(arg: &str) => arg = Some(arg.to_string());
    }
}

/// A single routable verb within a resource.
#[derive(Debug, Clone)]
pub struct Route {
    pub verb: &'static str,
    pub summary: &'static str,
    pub usage: &'static str,
}

/// Command descriptor for a top-level RedDB command.
pub struct CommandDef {
    pub name: &'static str,
    pub summary: &'static str,
    pub usage: &'static str,
    pub flags: Vec<FlagSchema>,
}

macro_rules! flag_defs {
    (@push $v:ident,) => {};
    (@push $v:ident, @extend $expr:expr $(, $($rest:tt)*)?) => {
        $v.extend($expr);
        flag_defs!(@push $v, $($($rest)*)?);
    };
    (@push $v:ident, bool $name:literal $(, $short:literal)? => $desc:expr $(, $($rest:tt)*)?) => {
        let f = FlagSchema::boolean($name).with_description($desc);
        $(let f = f.with_short($short);)?
        $v.push(f);
        flag_defs!(@push $v, $($($rest)*)?);
    };
    (@push $v:ident, opt $name:literal $(, $short:literal)? $(in [$($ch:literal),+])? $(= $def:expr)? => $desc:expr $(, $($rest:tt)*)?) => {
        let f = FlagSchema::new($name).with_description($desc);
        $(let f = f.with_short($short);)?
        $(let f = f.with_choices(&[$($ch),+]);)?
        $(let f = f.with_default($def);)?
        $v.push(f);
        flag_defs!(@push $v, $($($rest)*)?);
    };
    ($($body:tt)*) => {{
        let mut v = Vec::new();
        flag_defs!(@push v, $($body)*);
        v
    }};
}

fn cmd(
    name: &'static str,
    summary: &'static str,
    usage: &'static str,
    flags: Vec<FlagSchema>,
) -> CommandDef {
    CommandDef {
        name,
        summary,
        usage,
        flags,
    }
}

/// Return all RedDB commands.
pub fn all_commands() -> Vec<CommandDef> {
    vec![
        cmd(
            "server",
            "Start the database server (router/HTTP/gRPC/wire)",
            "red server [--grpc] [--http] [--grpc-bind 127.0.0.1:55055] [--http-bind 127.0.0.1:5000] [--wire-bind 127.0.0.1:5050] [--path ./data/reddb.rdb]",
            server_flags(),
        ),
        cmd(
            "service",
            "Install or inspect a systemd service",
            "red service <install|print-unit> [--binary /usr/local/bin/red] [--grpc-bind 0.0.0.0:55055] [--http-bind 0.0.0.0:5000] [--path /var/lib/reddb/data.rdb]",
            service_flags(),
        ),
        cmd(
            "rest",
            "Publish a table and inspect or revoke visitor access",
            "red rest <publish|describe|allow-visitor|revoke-visitor> <collection> [--url URL]",
            rest_flags(),
        ),
        cmd(
            "query",
            "Execute a query against the database",
            "red query \"SELECT * FROM users WHERE age > $1\" -p 21",
            query_flags(),
        ),
        cmd("insert", "Insert an entity into a collection", "red insert users '{\"name\": \"Alice\", \"age\": 30}'", data_target_flags(Some('p'))),
        cmd("get", "Get an entity by ID from a collection", "red get users abc123", data_target_flags(Some('p'))),
        cmd("delete", "Delete an entity by ID from a collection", "red delete users abc123", data_target_flags(Some('p'))),
        cmd(
            "health",
            "Run a health check against the server",
            "red health [--bind 127.0.0.1:5050] [--grpc|--http]",
            flag_defs!(
                opt "bind", 'b' => "Server address; defaults by transport",
                bool "grpc" => "Probe a gRPC listener (default transport)",
                bool "http" => "Probe an HTTP listener",
            ),
        ),
        cmd(
            "tick",
            "Run maintenance/reclaim tick operations",
            "red tick [--bind 127.0.0.1:5000] [--operations maintenance,retention,checkpoint] [--dry-run]",
            flag_defs!(
                opt "bind", 'b' = "127.0.0.1:5000" => "Server HTTP bind address",
                opt "operations" => "Comma-separated operations: maintenance,retention,checkpoint",
                bool "dry-run" => "Validate operations without applying changes",
            ),
        ),
        cmd(
            "migrate-from-redis",
            "Validate Redis to Blob Cache migration readiness; dual-write uses the documented application-owned helper pattern",
            "red migrate-from-redis --dry-run --redis-url redis://127.0.0.1:6379/0 [--path ./data/reddb.rdb]",
            flag_defs!(
                bool "dry-run" => "Validate Redis and RedDB connectivity without cache writes",
                opt "redis-url" => "Redis URL to validate, for example redis://127.0.0.1:6379/0",
                opt "path", 'd' => "Local RedDB .rdb file to open for connectivity validation",
                opt "phase" = "dry-run" => "Migration phase: dry-run | dual-write",
                opt "namespace" = "redis-migration" => "Blob Cache namespace recorded in dry-run output",
            ),
        ),
        cmd(
            "migrate-pager-zone",
            "Convert a closed legacy sidecar-backed store to the zoned .rdb format",
            "red migrate-pager-zone --path ./data/reddb.rdb [--json]",
            flag_defs!(opt "path", 'd' => "Closed legacy sidecar-backed .rdb file to convert"),
        ),
        cmd(
            "compact",
            "Rewrite a closed checkpointed native paged database into a fresh directory",
            "red compact --source data.rdb --destination-dir compacted [--json]",
            paged_source_dest_flags(),
        ),
        cmd(
            "recover-paged-wal",
            "Replay a supported pending WAL against an isolated copy",
            "red recover-paged-wal --source data.rdb --destination-dir recovered [--reconcile-legacy-runtime-catalogs] [--json]",
            flag_defs!(
                opt "source" => "Closed source .rdb; preserved unchanged",
                opt "destination-dir" => "New output directory; must not exist",
                bool "reconcile-legacy-runtime-catalogs" => "On the isolated copy, reconcile duplicate legacy/canonical runtime catalogs (planner stats, index descriptors, queue groups, materialized-view definitions); also runs without pending WAL",
            ),
        ),
        cmd(
            "scrub-paged-trees",
            "Check tree structure in a closed checkpointed paged database",
            "red scrub-paged-trees --source data.rdb [--json]",
            paged_source_flag(),
        ),
        cmd(
            "scrub-paged",
            "Verify a supported closed checkpointed paged store",
            "red scrub-paged --source data.rdb [--json]",
            paged_source_flag(),
        ),
        cmd(
            "salvage-paged-indexes",
            "Recover a paged store with corrupt secondary indexes into a fresh directory",
            "red salvage-paged-indexes --source data.rdb --destination-dir recovered [--json]",
            paged_source_dest_flags(),
        ),
        cmd(
            "salvage-paged-collections",
            "Recover intact collections from a restricted legacy paged store",
            "red salvage-paged-collections --source data.rdb --destination-dir recovered [--json]",
            paged_source_dest_flags(),
        ),
        cmd(
            "salvage",
            "Extract verified data from a damaged embedded store into a fresh .rdb",
            "red salvage --source damaged.rdb --destination recovered.rdb [--json]",
            flag_defs!(
                opt "source" => "Damaged source .rdb file to read",
                opt "destination" => "Fresh destination .rdb file to create",
            ),
        ),
        cmd(
            "replica",
            "Start as a read replica connected to a primary",
            "red replica --primary-addr http://primary:55055 [--grpc] [--http] [--grpc-bind 127.0.0.1:55055] [--http-bind 127.0.0.1:5000] [--path ./data/reddb.rdb]",
            replica_flags(),
        ),
        cmd("status", "Show replication status", "red status [--bind 0.0.0.0:6380]", data_target_flags(Some('p'))),
        cmd(
            "inspect",
            "Inspect on-disk database state (catalog snapshot)",
            "red inspect catalog --path <FILE> [--at <SEQ>] [--json]",
            flag_defs!(
                opt "path", 'd' => "Path to the on-disk database file",
                opt "at" => "Catalog at snapshot sequence (requires metadata journal)",
            ),
        ),
        cmd(
            "mcp",
            "Start MCP server for AI agent integration",
            "red mcp [--path /data | --url <URI>] [--token <token>]",
            mcp_flags(),
        ),
        cmd(
            "acp",
            "Start an embedded ACP agent backed by ASK",
            "red acp [--path /data/reddb.rdb]",
            flag_defs!(opt "path", 'd' = "" => "Path to the embedded database file (omit for in-memory)"),
        ),
        cmd("auth", "Manage authentication (users, tokens, roles)", "red auth <subcommand>", auth_flags()),
        cmd(
            "connect",
            "Connect to a remote RedDB server (interactive REPL)",
            "red connect [--token <token>] [--query <sql>] <addr>",
            flag_defs!(
                opt "token", 't' => "Auth token (session or API key)",
                opt "query", 'q' => "Execute a single query and exit",
                opt "user", 'u' => "Username for login",
                opt "password", 'p' => "Password for login",
            ),
        ),
        cmd(
            "dump",
            "Export one or all collections as JSONL for backup/migration",
            "red dump [--path file] [--collection NAME] [-o FILE]",
            flag_defs!(
                opt "path" = "./data/reddb.rdb" => "Local database file to dump from",
                @extend storage_profile_flags(),
                opt "collection", 'c' => "Single collection to dump (omit for all)",
                opt "output", 'o' => "Destination file (defaults to stdout)",
            ),
        ),
        cmd(
            "restore",
            "Import a previously dumped JSONL file into the database",
            "red restore [--path file] -i FILE [--collection NAME]",
            flag_defs!(
                opt "path" = "./data/reddb.rdb" => "Local database file to restore into",
                @extend storage_profile_flags(),
                bool "bounded-disk-residency" => "Keep restored rows within the resolved memory budget",
                opt "input", 'i' => "Dump file to read (required)",
                opt "collection", 'c' => "Override target collection name",
            ),
        ),
        cmd(
            "pitr-list",
            "List available point-in-time restore points from a snapshot archive",
            "red pitr-list --snapshot-prefix DIR --wal-prefix DIR",
            pitr_prefix_flags(),
        ),
        cmd(
            "pitr-restore",
            "Restore a database to a specific point in time from snapshots + WAL archive",
            "red pitr-restore --target-time UNIX_MS --dest PATH --snapshot-prefix DIR --wal-prefix DIR",
            flag_defs!(
                opt "target-time" => "Recovery target — UNIX ms (0 = latest available)",
                opt "dest" => "Destination database file path for the restored DB",
                @extend pitr_prefix_flags(),
            ),
        ),
        cmd(
            "doctor",
            "Health-check a running server against operator thresholds (PLAN.md Phase 5.5)",
            "red doctor [--bind 127.0.0.1:5000] [--token <admin>] [--json] [--backup-age-warn-secs 600] [--backup-age-crit-secs 3600] [--wal-lag-warn 1000] [--wal-lag-crit 10000]",
            flag_defs!(
                opt "bind" = "127.0.0.1:5000" => "HTTP address of the server to probe",
                opt "token" => "Admin bearer token; defaults to RED_ADMIN_TOKEN env",
                opt "backup-age-warn-secs" = "600" => "Warn when last successful backup is older than N seconds",
                opt "backup-age-crit-secs" = "3600" => "Critical when last successful backup is older than N seconds",
                opt "wal-lag-warn" = "1000" => "Warn when WAL archive lag exceeds N records",
                opt "wal-lag-crit" = "10000" => "Critical when WAL archive lag exceeds N records",
            ),
        ),
        cmd(
            "bootstrap",
            "One-shot first-admin bootstrap for headless containers / K8s Jobs",
            "red bootstrap --path PATH --vault [--username USER] [--password-stdin] [--print-certificate] [--json]",
            flag_defs!(
                opt "path", 'd' => "Persistent database file path",
                bool "vault" => "Required: seal credentials in the encrypted vault",
                opt "username", 'u' => "Admin username (defaults to REDDB_USERNAME)",
                opt "password" => "Admin password (DEV ONLY; prefer --password-stdin)",
                bool "password-stdin" => "Read the admin password from stdin (one line)",
                bool "print-certificate" => "Print only the certificate to stdout",
            ),
        ),
        cmd("version", "Show RedDB version information", "red version", vec![]),
        cmd(
            "vcs",
            "Version-control operations (Git for Data)",
            "red vcs <commit|branch|branches|tag|tags|checkout|merge|log|status|lca|resolve|impact> [args] [flags]",
            vcs_flags(),
        ),
        cmd(
            "ui",
            "Open a graphical UI against a local .rdb or a remote red:///reds:// instance over a RedWire-over-WS bridge",
            "red ui file://./data.rdb | red ui red://host:port [--token TOKEN] [--ui-dir DIR] [--port N] [--tls-ca PEM] [--no-browser]",
            ui_flags(),
        ),
    ]
}

/// Build the parser schema for one top-level command.
///
/// This is the single argv-schema authority used by the `red` binary and the
/// help/completion surfaces in this module.
pub fn flags_for_command(command: Option<&str>) -> Vec<FlagSchema> {
    let mut flags = super::types::global_flags();
    if matches!(command, Some("dump")) {
        flags.retain(|flag| flag.long != "output" && flag.short != Some('o'));
    }
    match command {
        Some("admin") => flags.extend(admin_flags()),
        Some("rpc") => flags.extend(rpc_flags()),
        _ => {
            if let Some(def) = all_commands().into_iter().find(|d| Some(d.name) == command) {
                flags.extend(def.flags);
            }
        }
    }
    flags
}

/// Return the help text for the main `red` command.
pub fn main_help_text() -> String {
    let mut out = String::from(
        "reddb -- unified multi-model database engine\n\n\
         Usage: red <command> [args] [flags]\n\n\
         Commands:\n",
    );
    for cmd in all_commands() {
        let _ = writeln!(out, "  {:<14} {}", cmd.name, cmd.summary);
    }
    let _ = writeln!(out, "  {:<14} Show help for a command", "help");
    out.push_str("\nGlobal flags:\n");
    for (label, desc) in [
        ("-h, --help", "Show help"),
        ("-j, --json", "Force JSON output"),
        ("-o, --output FORMAT", "Output format [text|json|yaml]"),
        ("-v, --verbose", "Verbose output"),
        ("    --no-color", "Disable colors"),
        ("    --version", "Show version"),
    ] {
        let _ = writeln!(out, "  {label:<24} {desc}");
    }
    out.push_str(concat!(
        "\nExamples:\n",
        "  red server --path ./data/reddb.rdb\n",
        "  red server --grpc-bind 127.0.0.1:55055 --http-bind 127.0.0.1:5000 --path ./data/reddb.rdb\n",
        "  red server --wire-bind 127.0.0.1:5050 --path ./data/reddb.rdb\n",
        "  sudo red service install --binary /usr/local/bin/red --grpc-bind 0.0.0.0:55055 --http-bind 0.0.0.0:5000 --path /var/lib/reddb/data.rdb\n",
        "  red replica --primary-addr http://primary:55055 --path ./data/replica.rdb\n",
        "  red query \"SELECT * FROM users\"\n",
        "  red insert users '{\"name\": \"Alice\"}'\n",
        "  red get users abc123\n",
        "  red health\n",
        "  red tick --bind 127.0.0.1:5000 --operations maintenance,retention,checkpoint\n",
        "  red auth create-user alice --password secret --role admin\n",
        "  red auth create-api-key alice --name \"ci-token\" --role write\n",
        "  red auth list-users\n",
        "  red auth login alice --password secret\n",
        "  red connect 127.0.0.1:5050\n",
        "  red connect --query \"SELECT * FROM users\" 127.0.0.1:5050\n",
        "\nRun 'red <command> --help' for more information on a command.\n",
    ));
    out
}

/// Return help text for a specific command.
pub fn command_help_text(name: &str) -> Option<String> {
    let cmds = all_commands();
    let cmd = cmds.iter().find(|c| c.name == name)?;
    let mut out = format!(
        "red {} -- {}\n\nUsage: {}\n\n",
        cmd.name, cmd.summary, cmd.usage
    );
    if !cmd.flags.is_empty() {
        out.push_str("Flags:\n");
        for flag in &cmd.flags {
            let short_part = match flag.short {
                Some(ch) => format!("-{ch}, "),
                None => "    ".to_string(),
            };
            let value_part = if flag.expects_value {
                format!(" <{}>", flag.long.to_uppercase())
            } else {
                String::new()
            };
            let label = format!("{short_part}--{}{value_part}", flag.long);
            let padding = if label.len() < 24 {
                24 - label.len()
            } else {
                2
            };
            let default_text = match &flag.default {
                Some(d) => format!(" (default: {d})"),
                None => String::new(),
            };
            let _ = writeln!(
                out,
                "  {label}{}{}{default_text}",
                " ".repeat(padding),
                flag.description
            );
        }
        out.push('\n');
    }
    Some(out)
}

// Per-command and shared flag schemas

fn server_flags() -> Vec<FlagSchema> {
    flag_defs!(
        opt "path", 'd' = "./data/reddb.rdb" => "Persistent database file path (omit for in-memory)",
        @extend common_transport_flags(),
        opt "http-tls-bind" => "HTTPS bind address (host:port). Runs alongside --http-bind",
        opt "http-tls-cert" => "Path to HTTPS server certificate PEM",
        opt "http-tls-key" => "Path to HTTPS server private key PEM",
        opt "http-tls-client-ca" => "Path to PEM CA bundle for client cert verification (mTLS)",
        opt "ws-allowed-origins" => "Comma-separated Origin allowlist for RedWire-over-WSS (/redwire); env REDDB_WS_ALLOWED_ORIGINS (default-deny when unset)",
        opt "ws-allowed-origin" => "Alias for --ws-allowed-origins (single or comma-separated Origin allowlist for /redwire)",
        opt "wire-bind" => "Explicit wire bind address (host:port or unix:///path/to/socket)",
        opt "wire-tls-bind" => "Explicit wire TLS bind address (host:port)",
        opt "wire-tls-cert" => "Path to TLS certificate PEM for wire TLS",
        opt "wire-tls-key" => "Path to TLS private key PEM for wire TLS",
        opt "pg-bind" => "PostgreSQL wire protocol bind address (enables psql / JDBC / DBeaver clients)",
        opt "role", 'r' in ["standalone", "primary", "replica", "witness", "cluster-member"] => "Replication role (defaults to REDDB_NODE_ROLE or the topology default)",
        @extend storage_validation_flags(),
        opt "primary-addr" => "Primary gRPC address for replica mode",
        bool "read-only" => "Open the database in read-only mode",
        bool "bounded-disk-residency" => "Opt into bounded disk residency for standalone single-file databases; upgrades the writer format",
        bool "no-create-if-missing" => "Refuse to start unless --path already holds a store (env REDDB_NO_CREATE_IF_MISSING)",
        @extend core_auth_flags(),
        bool "no-auth" => "Hard-disable auth: anonymous access, ignores REDDB_USERNAME/PASSWORD/vault, prints a startup warning. Local-dev shortcut — NEVER use in production.",
        bool "dev" => "Alias for --no-auth (local development convenience).",
        opt "bootstrap-preset" in ["simple", "production", "regulated", "cloud"] => "First-boot preset. With --vault on a fresh --path, red server self-bootstraps the paged vault in place (no separate `red bootstrap`) then applies the preset and serves; a re-boot against the existing vault just serves (idempotent — no re-bootstrap, no new certificate).",
        opt "bootstrap-manifest" => "Path to manifest-driven first boot JSON. Applied once on a fresh database before serving; later boots observe bootstrap state and skip re-applying the manifest (idempotent).",
        opt "bootstrap-admin" => "First admin username for production/cloud bootstrap",
        opt "bootstrap-admin-password" => "First admin password (DEV ONLY; prefer --bootstrap-admin-password-file)",
        opt "bootstrap-admin-password-file" => "File containing first admin password",
        opt "cloud-head-admin" => "Cloud preset head/platform admin username",
        opt "cloud-head-admin-password" => "Cloud preset head/platform admin password (DEV ONLY; prefer file flag)",
        opt "cloud-head-admin-password-file" => "File containing cloud head admin password",
        opt "customer-admin" => "Cloud preset customer admin username",
        opt "customer-admin-password" => "Cloud preset customer admin password (DEV ONLY; prefer file flag)",
        opt "customer-admin-password-file" => "File containing cloud customer admin password",
        opt "bootstrap-cert-out" => "Write the first-boot unseal certificate to this file (e.g. /run/reddb/cert.pem) without emitting it to logs, so a distroless init can read it back for the next boot's REDDB_CERTIFICATE_FILE unseal. Written only on the bootstrap-creating boot; a re-boot against the existing vault does not rewrite it.",
        bool "ui" => "Serve the pinned red-ui bundle as static assets",
        opt "ui-dir" => "Directory containing the red-ui bundle",
        opt "workers", 'w' => "Worker thread count (default: auto-detect from CPUs)",
        opt "log-dir" => "Directory for rotating log files (defaults to the parent of --path / ./logs)",
        opt "log-level" = "info" => "Log level filter — trace / debug / info / warn / error, or a RUST_LOG expression",
        opt "log-format" in ["pretty", "json"] = "pretty" => "Log output format",
        opt "log-keep-days" = "14" => "Number of rotated log files to keep",
        bool "no-log-file" => "Disable rotating file logs (stderr only)",
        opt "http-max-handlers" => "Max admitted in-flight HTTP requests, including queued execution (env: REDDB_HTTP_MAX_HANDLERS; red.config: http.max_handlers; default: (2 x num_cpus).clamp(8, 256))",
        opt "http-execution-workers" => "Max buffered non-health HTTP engine calls executed concurrently; excess admitted requests wait FIFO (env: REDDB_HTTP_EXECUTION_WORKERS; red.config: http.execution_workers; default: num_cpus)",
        opt "http-handler-timeout-ms" = "30000" => "Per-handler total-time budget in ms (env: REDDB_HTTP_HANDLER_TIMEOUT_MS; red.config: http.handler_timeout_ms)",
        opt "http-retry-after-secs" = "5" => "Retry-After seconds on limiter 503 (env: REDDB_HTTP_RETRY_AFTER_SECS; red.config: http.retry_after_secs; clamped to [1, 30])",
        opt "http-max-inflight-per-principal" => "Max concurrent in-flight HTTP requests per principal; over-cap requests get a structured 429 (env: REDDB_HTTP_MAX_INFLIGHT_PER_PRINCIPAL; red.config: http.max_inflight_per_principal; 0 disables; default: min(64, max_handlers - 1))",
    )
}

fn replica_flags() -> Vec<FlagSchema> {
    flag_defs!(
        opt "primary-addr", 'p' => "Primary gRPC address (e.g. http://primary:55055)",
        opt "path", 'd' = "./data/reddb.rdb" => "Local replica database file path",
        @extend common_transport_flags(),
        opt "wire-bind" => "Explicit wire bind address (host:port or unix:///path/to/socket)",
        @extend storage_validation_flags(),
        @extend core_auth_flags(),
        bool "no-auth" => "Hard-disable auth: anonymous access, ignores vault",
    )
}

fn ui_flags() -> Vec<FlagSchema> {
    flag_defs!(
        bool "server" => "Force the browser-served bridge path (skip the desktop deep link)",
        bool "desktop" => "Force the desktop app via the redui:// deep link (no browser fallback)",
        opt "ui-dir" => "Directory to serve the UI bundle from (defaults to the built-in fixture)",
        opt "port" => "Loopback port for the bridge (0 / omit picks an ephemeral port)",
        opt "tls-ca" => "PEM CA bundle to trust for a reds:// target (on top of system roots)",
        opt "token", 't' => "Bearer token (session/API key). Held by red and injected into the RedWire handshake — the UI never sees it (env: RED_UI_TOKEN)",
        bool "no-browser" => "Do not open the default browser (also honoured via RED_UI_NO_BROWSER)",
    )
}

fn vcs_flags() -> Vec<FlagSchema> {
    flag_defs!(
        opt "path", 'd' => "Persistent database file path (omit for in-memory)",
        opt "connection", 'c' = "1" => "Connection id for workset scoping",
        opt "branch" => "Branch name (for log/checkout/merge)",
        opt "from" => "Source ref or commit (branch create / merge)",
        opt "to" => "Upper bound for log range",
        opt "author" = "reddb" => "Commit author name",
        opt "email" = "reddb@localhost" => "Commit author email",
        opt "message", 'm' => "Commit message",
        opt "limit" = "20" => "Max log entries",
        opt "mode" = "mixed" => "Reset mode: soft | mixed | hard",
        bool "ff-only" => "Merge only if fast-forward",
        bool "no-ff" => "Always create a merge commit",
    )
}

fn service_flags() -> Vec<FlagSchema> {
    flag_defs!(
        opt "binary" = "/usr/local/bin/red" => "Path to the red binary",
        opt "service-name" = "reddb" => "systemd unit name",
        opt "user" = "reddb" => "Service user",
        opt "group" = "reddb" => "Service group",
        opt "path", 'd' = reddb_file::DEFAULT_SERVICE_DATABASE_PATH => "Persistent database file path",
        opt "bind", 'b' => "Bind address (host:port) for the routed front-door or legacy single-transport mode",
        bool "grpc" => "Enable the gRPC API in the service",
        bool "http" => "Install an HTTP service",
        opt "grpc-bind" => "Explicit gRPC bind address (host:port)",
        opt "http-bind" => "Explicit HTTP bind address (host:port)",
    )
}

fn query_flags() -> Vec<FlagSchema> {
    flag_defs!(
        @extend data_target_flags(None),
        opt "param", 'p' => "Positional parameter for $1, $2, ... (repeatable)",
        opt "param-type" => "Type override for the preceding --param",
        opt "format" => "Row output format for query results (table|json|ndjson|csv|tsv|toon)",
        opt "save" => "Persist an ephemeral data-file query session as a new .rdb file",
        bool "dry-run" => "Preview the statement via EXPLAIN without executing it",
    )
}

fn mcp_flags() -> Vec<FlagSchema> {
    flag_defs!(
        opt "uri" => "Connection URI (overrides --url and REDDB_MCP_URI)",
        opt "path", 'd' = "" => "Data directory path (omit for in-memory)",
        opt "url" => "Remote or embedded MCP connection URI; overrides REDDB_MCP_URI",
        opt "token" => "Bearer token fallback when --url has no userinfo",
        // Mutating and credential-bearing MCP tools are opt-in by default.
        bool "allow-write" => "Permit tools and statements that modify data or schema",
        bool "allow-admin" => "Permit vault and auth tools (implies --allow-write)",
    )
}

fn rest_flags() -> Vec<FlagSchema> {
    flag_defs!(
        opt "url" => "HTTP origin (default REDDB_HTTP_URL or local port 5000)",
        opt "fields" => "Published fields, comma-separated",
        opt "key" => "Unique public item key",
        bool "generate-key" => "Generate a UUID for new items",
        opt "insert" => "Required insert fields, comma-separated",
        opt "update" => "Writable update fields, comma-separated",
        bool "delete" => "Publish DELETE for individual items",
        opt "to-one" => "alias:local:target:foreign (comma-separated)",
        opt "to-many" => "alias:local:target:foreign (comma-separated)",
        opt "visitor-from" => "Take the visitor tenant from this to-one relation",
        opt "open-field" => "Boolean field that opens the parent for visitor intake",
        opt "deduplicate-by" => "Deduplicate this input field within each form and tenant",
        opt "tenant" => "Evaluate the visitor IAM rules for this tenant",
    )
}

fn auth_flags() -> Vec<FlagSchema> {
    flag_defs!(
        opt "bind", 'b' = "0.0.0.0:6380" => "Server address",
        opt "password", 'p' => "User password",
        opt "role", 'r' in ["read", "write", "admin"] => "User role",
        opt "name", 'n' => "API key name",
        opt "user", 'u' => "Target username",
    )
}

fn admin_flags() -> Vec<FlagSchema> {
    flag_defs!(
        opt "bind", 'b' = "127.0.0.1:5000" => "Server HTTP address",
        opt "token", 't' => "Admin bearer token (env: RED_ADMIN_TOKEN)",
        bool "csv" => "Emit CSV for tabular admin catalog commands",
        opt "limit" => "Max rows for list/stats/query commands",
        opt "type" => "Filter collections by model",
        bool "include-internal" => "Include internal collections",
        opt "collection" => "Filter by collection",
        bool "yes", 'y' => "Skip destructive-command confirmation",
        bool "if-exists" => "Suppress errors for a missing collection",
    )
}

fn rpc_flags() -> Vec<FlagSchema> {
    flag_defs!(
        bool "stdio" => "Speak JSON-RPC 2.0 line-delimited over stdin/stdout",
        bool "memory" => "Open a database in RAM",
        bool "temporary" => "Open a temporary database file",
        opt "path", 'd' => "Persistent database file path",
        opt "connect", 'c' => "Proxy to a remote gRPC server",
        opt "token", 't' => "Auth token forwarded to the remote server",
    )
}

fn common_transport_flags() -> Vec<FlagSchema> {
    flag_defs!(
        opt "bind", 'b' => "Bind address (host:port) for the routed front-door or legacy single-transport mode",
        bool "grpc" => "Enable the gRPC API",
        bool "http" => "Serve the HTTP API",
        opt "grpc-bind" => "Explicit gRPC bind address (host:port)",
        opt "http-bind" => "Explicit HTTP bind address (host:port)",
    )
}

fn core_auth_flags() -> Vec<FlagSchema> {
    flag_defs!(
        bool "auth" => "Enable authentication for this boot",
        bool "require-auth" => "Reject anonymous requests; implies --auth",
        bool "vault" => "Enable encrypted auth vault (reserved pages in main .rdb file)",
    )
}

fn storage_profile_flags() -> Vec<FlagSchema> {
    flag_defs!(
        opt "storage-profile" in ["embedded", "serverless", "primary-replica", "cluster"] => "Storage deploy profile",
        opt "storage-packaging" in ["single-file", "operational-directory"] => "Storage packaging contract",
        opt "storage-preset" in [
            "embedded", "serverless", "primary-replica-dev", "primary-replica-small",
            "primary-replica-production-ha", "primary-replica-backup",
            "primary-replica-wal-retention", "cluster"
        ] => "Storage/deploy preset",
    )
}

fn storage_validation_flags() -> Vec<FlagSchema> {
    flag_defs!(
        @extend storage_profile_flags(),
        opt "replica-count" => "Expected replica count for storage profile validation",
        bool "managed-backup" => "Declare managed backup for storage profile validation",
        bool "wal-retention" => "Declare WAL retention for storage profile validation",
    )
}

fn paged_source_flag() -> Vec<FlagSchema> {
    flag_defs!(opt "source" => "Closed, checkpointed source .rdb; preserved unchanged")
}

fn paged_source_dest_flags() -> Vec<FlagSchema> {
    flag_defs!(
        @extend paged_source_flag(),
        opt "destination-dir" => "New output directory; must not exist",
    )
}

fn pitr_prefix_flags() -> Vec<FlagSchema> {
    flag_defs!(
        opt "snapshot-prefix" => "Directory (or remote prefix) holding .snapshot files",
        opt "wal-prefix" => "Directory (or remote prefix) holding archived WAL segments",
    )
}

fn data_target_flags(path_short: Option<char>) -> Vec<FlagSchema> {
    let mut path =
        FlagSchema::new("path").with_description("Open a local .rdb file in embedded mode");
    if let Some(short) = path_short {
        path = path.with_short(short);
    }
    vec![
        FlagSchema::new("bind")
            .with_short('b')
            .with_description("Server address")
            .with_default("0.0.0.0:6380"),
        path,
    ]
}

/// Return domain data for completion scripts.
pub fn completion_domains() -> Vec<(String, Vec<String>)> {
    let defs: &[(&str, &[&str])] = &[
        ("server", &[]),
        ("service", &[]),
        ("replica", &[]),
        ("tick", &[]),
        ("rest", &[]),
        ("query", &["q"]),
        ("insert", &["i"]),
        ("get", &[]),
        ("delete", &["del"]),
        ("health", &[]),
        ("status", &[]),
        ("inspect", &[]),
        ("migrate-from-redis", &[]),
        ("salvage", &[]),
        ("compact", &[]),
        ("recover-paged-wal", &[]),
        ("scrub-paged-trees", &[]),
        ("scrub-paged", &[]),
        ("salvage-paged-indexes", &[]),
        ("salvage-paged-collections", &[]),
        ("mcp", &[]),
        ("acp", &[]),
        ("auth", &[]),
        ("connect", &[]),
        ("version", &[]),
    ];
    defs.iter()
        .map(|(name, aliases)| {
            (
                (*name).to_string(),
                aliases.iter().map(|a| (*a).to_string()).collect(),
            )
        })
        .collect()
}

/// Return global flag data for completion scripts.
pub fn completion_global_flags() -> Vec<(&'static str, Option<char>)> {
    vec![
        ("help", Some('h')),
        ("json", Some('j')),
        ("output", Some('o')),
        ("verbose", Some('v')),
        ("no-color", None),
        ("version", None),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn commands_flags_and_help_text_contracts() {
        let cmds = all_commands();
        let names: Vec<&str> = cmds.iter().map(|c| c.name).collect();
        for expected in [
            "server",
            "query",
            "insert",
            "get",
            "delete",
            "health",
            "tick",
            "migrate-from-redis",
            "salvage",
            "status",
            "inspect",
            "connect",
            "version",
        ] {
            assert!(names.contains(&expected), "missing command {expected}");
        }

        for (cmd_name, required_flags) in [
            ("inspect", &["path", "at"][..]),
            (
                "server",
                &[
                    "path",
                    "bind",
                    "http-max-handlers",
                    "http-execution-workers",
                    "http-handler-timeout-ms",
                    "http-retry-after-secs",
                ][..],
            ),
            ("replica", &["primary-addr", "path", "bind"][..]),
        ] {
            let def = cmds.iter().find(|c| c.name == cmd_name).expect(cmd_name);
            let flag_names: Vec<&str> = def.flags.iter().map(|f| f.long.as_str()).collect();
            for flag in required_flags {
                assert!(flag_names.contains(flag), "{cmd_name} missing --{flag}");
            }
        }

        let main_help = main_help_text();
        for needle in [
            "reddb",
            "Usage: red",
            "Commands:",
            "server",
            "query",
            "Global flags:",
            "--help",
            "Examples:",
        ] {
            assert!(main_help.contains(needle), "main_help missing {needle:?}");
        }

        for (cmd_name, needles) in [
            (
                "server",
                &[
                    "red server",
                    "--path",
                    "--bind",
                    "--http-max-handlers",
                    "--http-execution-workers",
                    "--http-handler-timeout-ms",
                    "--http-retry-after-secs",
                    "REDDB_HTTP_MAX_HANDLERS",
                    "REDDB_HTTP_EXECUTION_WORKERS",
                ][..],
            ),
            ("replica", &["red replica", "--primary-addr"][..]),
            (
                "migrate-from-redis",
                &[
                    "red migrate-from-redis",
                    "--dry-run",
                    "--redis-url",
                    "application-owned helper",
                ][..],
            ),
            (
                "migrate-pager-zone",
                &["red migrate-pager-zone", "--path", "legacy sidecar-backed"][..],
            ),
        ] {
            let help = command_help_text(cmd_name).expect(cmd_name);
            for needle in needles {
                assert!(help.contains(needle), "{cmd_name} help missing {needle:?}");
            }
        }
        assert!(command_help_text("nonexistent").is_none());
    }

    #[test]
    fn flag_builder_and_completion_metadata() {
        let flag = Flag::new("output", "Output format")
            .with_short('o')
            .with_default("text")
            .with_arg("FORMAT");
        assert_eq!(flag.long, "output");
        assert_eq!(flag.short, Some('o'));
        assert_eq!(flag.description, "Output format");
        assert_eq!(flag.default.as_deref(), Some("text"));
        assert_eq!(flag.arg.as_deref(), Some("FORMAT"));

        let domains = completion_domains();
        let names: Vec<&str> = domains.iter().map(|(n, _)| n.as_str()).collect();
        for d in ["server", "query", "health"] {
            assert!(names.contains(&d));
        }

        let gflags = completion_global_flags();
        for entry in [
            ("help", Some('h')),
            ("json", Some('j')),
            ("verbose", Some('v')),
            ("no-color", None),
        ] {
            assert!(gflags.contains(&entry));
        }
    }
}
