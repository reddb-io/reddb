use super::types::FlagSchema;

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

    pub fn with_short(mut self, short: char) -> Self {
        self.short = Some(short);
        self
    }

    pub fn with_default(mut self, default: &str) -> Self {
        self.default = Some(default.to_string());
        self
    }

    pub fn with_arg(mut self, arg: &str) -> Self {
        self.arg = Some(arg.to_string());
        self
    }
}

#[derive(Debug, Clone)]
pub struct Route {
    pub verb: &'static str,
    pub summary: &'static str,
    pub usage: &'static str,
}

pub struct CommandDef {
    pub name: &'static str,
    pub summary: &'static str,
    pub usage: &'static str,
    pub flags: Vec<FlagSchema>,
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

fn flag(name: &'static str, desc: &'static str) -> FlagSchema {
    FlagSchema::new(name).with_description(desc)
}

fn bflag(name: &'static str, desc: &'static str) -> FlagSchema {
    FlagSchema::boolean(name).with_description(desc)
}

fn http_limit_flags() -> [FlagSchema; 5] {
    [
        flag(
            "http-max-handlers",
            "Max admitted in-flight HTTP requests, including queued execution \
             (env: REDDB_HTTP_MAX_HANDLERS; \
             red.config: http.max_handlers; default: (2 x num_cpus).clamp(8, 256))",
        ),
        flag(
            "http-execution-workers",
            "Max buffered non-health HTTP engine calls executed concurrently; excess admitted \
             requests wait FIFO (env: REDDB_HTTP_EXECUTION_WORKERS; \
             red.config: http.execution_workers; default: num_cpus)",
        ),
        flag(
            "http-handler-timeout-ms",
            "Per-handler total-time budget in ms (env: REDDB_HTTP_HANDLER_TIMEOUT_MS; \
             red.config: http.handler_timeout_ms; default: 30000)",
        ),
        flag(
            "http-retry-after-secs",
            "Retry-After seconds on limiter 503 (env: REDDB_HTTP_RETRY_AFTER_SECS; \
             red.config: http.retry_after_secs; clamped to [1, 30]; default: 5)",
        ),
        flag(
            "http-max-inflight-per-principal",
            "Max concurrent in-flight HTTP requests per principal; over-cap requests \
             get a structured 429 (env: REDDB_HTTP_MAX_INFLIGHT_PER_PRINCIPAL; \
             red.config: http.max_inflight_per_principal; 0 disables; default: \
             min(64, max_handlers - 1))",
        ),
    ]
}

pub fn all_commands() -> Vec<CommandDef> {
    vec![
    cmd("server", "Start the database server (router/HTTP/gRPC/wire)", "red server [--grpc] [--http] [--grpc-bind 127.0.0.1:55055] [--http-bind 127.0.0.1:5000] [--wire-bind 127.0.0.1:5050] [--path ./data/reddb.rdb]", server_flags()),
    cmd("service", "Install or inspect a systemd service", "red service <install|print-unit> [--binary /usr/local/bin/red] [--grpc-bind 0.0.0.0:55055] [--http-bind 0.0.0.0:5000] [--path /var/lib/reddb/data.rdb]", service_flags()),
    cmd("rest", "Publish a table and inspect or revoke visitor access", "red rest <publish|describe|allow-visitor|revoke-visitor> <collection> [--url URL]", rest_flags()),
    cmd("query", "Execute a query against the database", "red query \"SELECT * FROM users WHERE age > $1\" -p 21", query_flags()),
    cmd("insert", "Insert an entity into a collection", "red insert users '{\"name\": \"Alice\", \"age\": 30}'", insert_flags()),
    cmd("get", "Get an entity by ID from a collection", "red get users abc123", get_flags()),
    cmd("delete", "Delete an entity by ID from a collection", "red delete users abc123", delete_flags()),
    cmd("health", "Run a health check against the server", "red health [ready] [--bind 127.0.0.1:5050] [--grpc|--http]", health_flags()),
    cmd("tick", "Run maintenance/reclaim tick operations", "red tick [--bind 127.0.0.1:5000] [--operations maintenance,retention,checkpoint] [--dry-run]", tick_flags()),
    cmd("migrate-from-redis", "Validate Redis to Blob Cache migration readiness; dual-write uses the documented application-owned helper pattern", "red migrate-from-redis --dry-run --redis-url redis://127.0.0.1:6379/0 [--path ./data/reddb.rdb]", migrate_from_redis_flags()),
    cmd("migrate-pager-zone", "Convert a closed legacy sidecar-backed store to the zoned .rdb format", "red migrate-pager-zone --path ./data/reddb.rdb [--json]", migrate_pager_zone_flags()),
    CommandDef {
      name: "compact",
      summary: "Rewrite a closed checkpointed native paged database into a fresh directory",
      usage: "red compact --source data.rdb --destination-dir compacted [--json]",
      flags: vec![
        flag("source", "Closed, checkpointed source .rdb; preserved unchanged"),
        flag("destination-dir", "New output directory; must not exist"),
      ],
    },
    CommandDef {
      name: "recover-paged-wal",
      summary: "Replay a supported pending WAL against an isolated copy",
      usage: "red recover-paged-wal --source data.rdb --destination-dir recovered [--reconcile-legacy-runtime-catalogs] [--json]",
      flags: vec![
        flag("source", "Closed source .rdb; preserved unchanged"),
        flag("destination-dir", "New output directory; must not exist"),
        bflag("reconcile-legacy-runtime-catalogs", "On the isolated copy, reconcile duplicate legacy/canonical runtime catalogs (planner stats, index descriptors, queue groups, materialized-view definitions); also runs without pending WAL"),
      ],
    },
    CommandDef {
      name: "repair-secrets",
      summary: "Check how secrets and passwords are stored and write a repaired copy",
      usage: "red repair-secrets --source data.rdb [--destination-dir repaired] [--json]",
      flags: vec![
        flag("source", "Closed source .rdb; preserved unchanged"),
        flag("destination-dir", "New output directory; must not exist. Leave out to only count the affected rows"),
      ],
    },
    CommandDef {
      name: "scrub-paged-trees",
      summary: "Check tree structure in a closed checkpointed paged database",
      usage: "red scrub-paged-trees --source data.rdb [--json]",
      flags: vec![flag("source", "Closed, checkpointed source .rdb; preserved unchanged")],
    },
    CommandDef {
      name: "scrub-paged",
      summary: "Verify a supported closed checkpointed paged store",
      usage: "red scrub-paged --source data.rdb [--json]",
      flags: vec![flag("source", "Closed, checkpointed source .rdb; preserved unchanged")],
    },
    CommandDef {
      name: "salvage-paged-indexes",
      summary: "Recover a paged store with corrupt secondary indexes into a fresh directory",
      usage: "red salvage-paged-indexes --source data.rdb --destination-dir recovered [--json]",
      flags: vec![
        flag("source", "Closed, checkpointed source .rdb; preserved unchanged"),
        flag("destination-dir", "New output directory; must not exist"),
      ],
    },
    CommandDef {
      name: "salvage-paged-collections",
      summary: "Recover intact collections from a restricted legacy paged store",
      usage: "red salvage-paged-collections --source data.rdb --destination-dir recovered [--json]",
      flags: vec![
        flag("source", "Closed, checkpointed source .rdb; preserved unchanged"),
        flag("destination-dir", "New output directory; must not exist"),
      ],
    },
    cmd("salvage", "Extract verified data from a damaged embedded store into a fresh .rdb", "red salvage --source damaged.rdb --destination recovered.rdb [--json]", salvage_flags()),
    cmd("replica", "Start as a read replica connected to a primary", "red replica --primary-addr http://primary:55055 [--grpc] [--http] [--grpc-bind 127.0.0.1:55055] [--http-bind 127.0.0.1:5000] [--path ./data/reddb.rdb]", replica_flags()),
    cmd("status", "Show the uptime and size of a server or of a local file", "red status [--bind 127.0.0.1:5000 | --path ./data.rdb]", status_flags()),
    cmd("inspect", "Inspect on-disk database state (catalog snapshot)", "red inspect catalog --path <FILE> [--at <SEQ>] [--json]", inspect_flags()),
    cmd("mcp", "Start MCP server for AI agent integration", "red mcp [--path /data | --url <URI>] [--token <token>]", mcp_flags()),
    cmd("acp", "Start an embedded ACP agent backed by ASK", "red acp [--path /data/reddb.rdb]", acp_flags()),
    cmd("auth", "Manage the users and logins of a running server", "red auth <bootstrap|create-user|list-users|login> [--bind 127.0.0.1:5000]", auth_flags()),
    cmd("connect", "Connect to a remote RedDB server (interactive REPL)", "red connect [--token <token>] [--query <sql>] <addr>", connect_flags()),
    cmd("dump", "Export one or all collections as JSONL for backup/migration", "red dump [--path file] [--collection NAME] [-o FILE]", dump_flags()),
    cmd("restore", "Import a previously dumped JSONL file into the database", "red restore [--path file] -i FILE [--collection NAME] [--without-definitions]", restore_flags()),
    cmd("pitr-list", "List available point-in-time restore points from a snapshot archive", "red pitr-list --snapshot-prefix DIR --wal-prefix DIR", pitr_list_flags()),
    cmd("pitr-restore", "Restore a database to a specific point in time from snapshots + WAL archive", "red pitr-restore --target-time UNIX_MS --dest PATH --snapshot-prefix DIR --wal-prefix DIR [--allow-incomplete]", pitr_restore_flags()),
    cmd("doctor", "Health-check a running server against operator thresholds (PLAN.md Phase 5.5)", "red doctor [--bind 127.0.0.1:5000] [--token <admin>] [--json] [--backup-age-warn-secs 600] [--backup-age-crit-secs 3600] [--wal-lag-warn 1000] [--wal-lag-crit 10000]", doctor_flags()),
    cmd("bootstrap", "One-shot first-admin bootstrap for headless containers / K8s Jobs", "red bootstrap --path PATH --vault [--username USER] [--password-stdin] [--print-certificate] [--json]", bootstrap_flags()),
    cmd("version", "Show RedDB version information", "red version", vec![]),
    cmd("vcs", "Version-control operations (Git for Data)", "red vcs <commit|branch|branches|tag|tags|checkout|merge|log|status|lca|resolve|impact> [args] [flags]", vcs_flags()),
    cmd("ui", "Open a graphical UI against a local .rdb or a remote red:///reds:// instance over a RedWire-over-WS bridge", "red ui file://./data.rdb | red ui red://host:port [--token TOKEN] [--ui-dir DIR] [--port N] [--tls-ca PEM] [--no-browser]", ui_flags()),
  ]
}

pub fn flags_for_command(command: Option<&str>) -> Vec<FlagSchema> {
    let mut flags = super::types::global_flags();
    if matches!(command, Some("dump")) {
        flags.retain(|flag| flag.long != "output" && flag.short != Some('o'));
    }

    if command == Some("admin") {
        flags.extend(admin_flags());
        return flags;
    }
    if command == Some("rpc") {
        flags.extend(rpc_flags());
        return flags;
    }
    if let Some(definition) = all_commands()
        .into_iter()
        .find(|definition| Some(definition.name) == command)
    {
        flags.extend(definition.flags);
    }
    flags
}

pub fn main_help_text() -> String {
    let mut out = String::with_capacity(1024);

    out.push_str("reddb -- unified multi-model database engine\n");
    out.push('\n');
    out.push_str("Usage: red <command> [args] [flags]\n");
    out.push('\n');

    out.push_str("Commands:\n");
    for cmd in all_commands() {
        out.push_str(&format!("  {:<14} {}\n", cmd.name, cmd.summary));
    }
    out.push_str(&format!("  {:<14} {}\n", "help", "Show help for a command"));
    out.push('\n');

    out.push_str("Global flags:\n");
    out.push_str(&format!("  {:<24} {}\n", "-h, --help", "Show help"));
    out.push_str(&format!("  {:<24} {}\n", "-j, --json", "Force JSON output"));
    out.push_str(&format!(
        "  {:<24} {}\n",
        "-o, --output FORMAT", "Output format [text|json|yaml]"
    ));
    out.push_str(&format!("  {:<24} {}\n", "-v, --verbose", "Verbose output"));
    out.push_str(&format!(
        "  {:<24} {}\n",
        "    --no-color", "Disable colors"
    ));
    out.push_str(&format!("  {:<24} {}\n", "    --version", "Show version"));
    out.push('\n');

    out.push_str("Examples:\n");
    out.push_str("  red server --path ./data/reddb.rdb\n");
    out.push_str("  red server --grpc-bind 127.0.0.1:55055 --http-bind 127.0.0.1:5000 --path ./data/reddb.rdb\n");
    out.push_str("  red server --wire-bind 127.0.0.1:5050 --path ./data/reddb.rdb\n");
    out.push_str("  sudo red service install --binary /usr/local/bin/red --grpc-bind 0.0.0.0:55055 --http-bind 0.0.0.0:5000 --path /var/lib/reddb/data.rdb\n");
    out.push_str("  red replica --primary-addr http://primary:55055 --path ./data/replica.rdb\n");
    out.push_str("  red query \"SELECT * FROM users\"\n");
    out.push_str("  red insert users '{\"name\": \"Alice\"}'\n");
    out.push_str("  red get users abc123\n");
    out.push_str("  red health\n");
    out.push_str(
        "  red tick --bind 127.0.0.1:5000 --operations maintenance,retention,checkpoint\n",
    );
    out.push_str("  red auth create-user alice --password secret --role admin\n");
    out.push_str("  red auth create-api-key alice --name \"ci-token\" --role write\n");
    out.push_str("  red auth list-users\n");
    out.push_str("  red auth login alice --password secret\n");
    out.push_str("  red connect 127.0.0.1:5050\n");
    out.push_str("  red connect --query \"SELECT * FROM users\" 127.0.0.1:5050\n");
    out.push('\n');

    out.push_str("Run 'red <command> --help' for more information on a command.\n");
    out
}

pub fn command_help_text(name: &str) -> Option<String> {
    let cmds = all_commands();
    let cmd = cmds.iter().find(|c| c.name == name)?;

    let mut out = String::with_capacity(512);

    out.push_str(&format!("red {} -- {}\n", cmd.name, cmd.summary));
    out.push('\n');
    out.push_str(&format!("Usage: {}\n", cmd.usage));
    out.push('\n');

    if !cmd.flags.is_empty() {
        out.push_str("Flags:\n");
        for flag in &cmd.flags {
            let short_part = match flag.short {
                Some(ch) => format!("-{}, ", ch),
                None => "    ".to_string(),
            };
            let value_part = if flag.expects_value {
                format!(" <{}>", flag.long.to_uppercase())
            } else {
                String::new()
            };
            let label = format!("{}--{}{}", short_part, flag.long, value_part);
            let padding = if label.len() < 24 {
                24 - label.len()
            } else {
                2
            };
            let default_text = match &flag.default {
                Some(d) => format!(" (default: {})", d),
                None => String::new(),
            };
            out.push_str(&format!(
                "  {}{}{}{}\n",
                label,
                " ".repeat(padding),
                flag.description,
                default_text,
            ));
        }
        out.push('\n');
    }

    Some(out)
}

fn server_flags() -> Vec<FlagSchema> {
    let mut flags = vec![
        flag("path", "Persistent database file path (omit for in-memory)").with_short('d')
            .with_default("./data/reddb.rdb"),
        flag("bind", "Bind address (host:port) for the routed front-door or legacy single-transport mode").with_short('b'),
        bflag("grpc", "Enable the gRPC API"),
        bflag("http", "Serve the HTTP API"),
        flag("grpc-bind", "Explicit gRPC bind address (host:port)"),
        flag("http-bind", "Explicit HTTP bind address (host:port)"),
        flag("http-tls-bind", "HTTPS bind address (host:port). Runs alongside --http-bind"),
        flag("http-tls-cert", "Path to HTTPS server certificate PEM"),
        flag("http-tls-key", "Path to HTTPS server private key PEM"),
        flag("http-tls-client-ca", "Path to PEM CA bundle for client cert verification (mTLS)"),
        flag("ws-allowed-origins", "Comma-separated Origin allowlist for RedWire-over-WSS (/redwire); env REDDB_WS_ALLOWED_ORIGINS (default-deny when unset)"),
        flag("ws-allowed-origin", "Alias for --ws-allowed-origins (single or comma-separated Origin allowlist for /redwire)"),
        flag("wire-bind", "Explicit wire bind address (host:port or unix:///path/to/socket)"),
        flag("wire-tls-bind", "Explicit wire TLS bind address (host:port)"),
        flag("wire-tls-cert", "Path to TLS certificate PEM for wire TLS"),
        flag("wire-tls-key", "Path to TLS private key PEM for wire TLS"),
        flag("pg-bind", "PostgreSQL wire protocol bind address (enables psql / JDBC / DBeaver clients)"),
        flag("topology", "Deployment topology (env REDDB_TOPOLOGY)")
            .with_choices(&["standalone", "primary-replica", "cluster", "serverless"]),
        flag("node-role", "Operational node role (env REDDB_NODE_ROLE)")
            .with_choices(&[
                "standalone",
                "serverless",
                "primary",
                "replica",
                "witness",
                "cluster-member",
                "router",
            ]),
        flag("role", "Replication role").with_short('r')
            .with_choices(&[
                "standalone",
                "serverless",
                "primary",
                "replica",
                "witness",
                "cluster-member",
                "router",
            ])
            .with_default("standalone"),
        storage_profile_flag(),
        storage_packaging_flag(),
        storage_preset_flag(),
        flag("replica-count", "Expected replica count for storage profile validation"),
        bflag("managed-backup", "Declare managed backup for storage profile validation"),
        bflag("wal-retention", "Declare WAL retention for storage profile validation"),
        flag("primary-addr", "Primary gRPC address for replica mode"),
        bflag("read-only", "Open the database in read-only mode"),
        bflag("bounded-disk-residency", "Prepare an existing standalone native file for disk residency (automatic for new local databases). Upgrades the writer format"),
        bflag("no-create-if-missing", "Refuse to start unless --path already holds a store (env REDDB_NO_CREATE_IF_MISSING)"),
        bflag("auth", "Enable authentication for this boot"),
        bflag("require-auth", "Reject anonymous requests; implies --auth"),
        bflag("vault", "Enable encrypted auth vault (reserved pages in main .rdb file)"),
        bflag("no-auth", "Hard-disable auth: anonymous access, ignores REDDB_USERNAME/PASSWORD/vault, \
             prints a startup warning. Local-dev shortcut — NEVER use in production."),
        bflag("dev", "Alias for --no-auth (local development convenience)."),
        flag("bootstrap-preset", "First-boot preset. With --vault on a fresh --path, red server \
                 self-bootstraps the paged vault in place (no separate `red bootstrap`) \
                 then applies the preset and serves; a re-boot against the existing \
                 vault just serves (idempotent — no re-bootstrap, no new certificate).")
            .with_choices(&["simple", "production", "regulated", "cloud"]),
        flag("bootstrap-manifest", "Path to manifest-driven first boot JSON. Applied once on a fresh database \
                 before serving; later boots observe bootstrap state and skip re-applying \
                 the manifest (idempotent)."),
        flag("bootstrap-admin", "First admin username for production/cloud bootstrap"),
        flag("bootstrap-admin-password", "First admin password (DEV ONLY; prefer --bootstrap-admin-password-file)"),
        flag("bootstrap-admin-password-file", "File containing first admin password"),
        flag("cloud-head-admin", "Cloud preset head/platform admin username"),
        flag("cloud-head-admin-password", "Cloud preset head/platform admin password (DEV ONLY; prefer file flag)"),
        flag("cloud-head-admin-password-file", "File containing cloud head admin password"),
        flag("customer-admin", "Cloud preset customer admin username"),
        flag("customer-admin-password", "Cloud preset customer admin password (DEV ONLY; prefer file flag)"),
        flag("customer-admin-password-file", "File containing cloud customer admin password"),
        flag("bootstrap-cert-out", "Write the first-boot unseal certificate to this file (e.g. /run/reddb/cert.pem) \
             without emitting it to logs, so a distroless init can read it back for the next \
             boot's REDDB_CERTIFICATE_FILE unseal. Written only on the bootstrap-creating boot; \
             a re-boot against the existing vault does not rewrite it."),
        bflag("ui", "Serve the pinned red-ui bundle as static assets"),
        flag("ui-dir", "Directory containing the red-ui bundle"),
        flag("workers", "Worker thread count (default: auto-detect from CPUs)").with_short('w'),
        flag("log-dir", "Directory for rotating log files (defaults to the parent of --path / ./logs)"),
        flag("log-level", "Log level filter — trace / debug / info / warn / error, or a RUST_LOG expression \
             (red.config: logging.level; default: info)"),
        flag("log-format", "Log output format (red.config: logging.format; default: pretty)")
            .with_choices(&["pretty", "json"]),
        flag("log-keep-days", "Number of rotated log files to keep (red.config: logging.keep_days; default: 14)"),
        bflag("no-log-file", "Disable rotating file logs (stderr only)"),
    ];
    flags.extend(http_limit_flags());
    flags
}

fn replica_flags() -> Vec<FlagSchema> {
    let mut flags =
        vec![
        flag(
            "primary-addr",
            "Primary gRPC address (e.g. http://primary:55055)",
        )
        .with_short('p'),
        flag("path", "Local replica database file path")
            .with_short('d')
            .with_default("./data/reddb.rdb"),
        flag(
            "bind",
            "Bind address (host:port) for the routed front-door or legacy single-transport mode",
        )
        .with_short('b'),
        bflag("grpc", "Enable the gRPC API"),
        bflag("http", "Serve the HTTP API"),
        flag("grpc-bind", "Explicit gRPC bind address (host:port)"),
        flag("http-bind", "Explicit HTTP bind address (host:port)"),
        flag(
            "wire-bind",
            "Explicit wire bind address (host:port or unix:///path/to/socket)",
        ),
        storage_profile_flag(),
        storage_packaging_flag(),
        storage_preset_flag(),
        flag(
            "replica-count",
            "Expected replica count for storage profile validation",
        ),
        bflag(
            "managed-backup",
            "Declare managed backup for storage profile validation",
        ),
        bflag(
            "wal-retention",
            "Declare WAL retention for storage profile validation",
        ),
        bflag("auth", "Enable authentication for this boot"),
        bflag("require-auth", "Reject anonymous requests; implies --auth"),
        bflag(
            "vault",
            "Enable encrypted auth vault (reserved pages in main .rdb file)",
        ),
        bflag("no-auth", "Hard-disable auth: anonymous access, ignores vault"),
        flag("workers", "Worker thread count (default: auto-detect from CPUs)").with_short('w'),
    ];
    flags.extend(http_limit_flags());
    flags
}

fn ui_flags() -> Vec<FlagSchema> {
    vec![
        bflag(
            "server",
            "Force the browser-served bridge path (skip the desktop deep link)",
        ),
        bflag(
            "desktop",
            "Force the desktop app via the redui:// deep link (no browser fallback)",
        ),
        flag(
            "ui-dir",
            "Directory to serve the UI bundle from (defaults to the built-in fixture)",
        ),
        flag(
            "port",
            "Loopback port for the bridge (0 / omit picks an ephemeral port)",
        ),
        flag(
            "tls-ca",
            "PEM CA bundle to trust for a reds:// target (on top of system roots)",
        ),
        flag(
            "token",
            "Bearer token (session/API key). Held by red and injected into the \
             RedWire handshake — the UI never sees it (env: RED_UI_TOKEN)",
        )
        .with_short('t'),
        bflag(
            "no-browser",
            "Do not open the default browser (also honoured via RED_UI_NO_BROWSER)",
        ),
    ]
}

fn vcs_flags() -> Vec<FlagSchema> {
    vec![
        flag("path", "Persistent database file path (omit for in-memory)").with_short('d'),
        flag("connection", "Connection id for workset scoping")
            .with_short('c')
            .with_default("1"),
        flag("branch", "Branch name (for log/checkout/merge)"),
        flag("from", "Source ref or commit (branch create / merge)"),
        flag("to", "Upper bound for log range"),
        flag("author", "Commit author name").with_default("reddb"),
        flag("email", "Commit author email").with_default("reddb@localhost"),
        flag("message", "Commit message").with_short('m'),
        flag("limit", "Max log entries").with_default("20"),
        flag("mode", "Reset mode: soft | mixed | hard").with_default("mixed"),
        bflag("ff-only", "Merge only if fast-forward"),
        bflag("no-ff", "Always create a merge commit"),
    ]
}

fn service_flags() -> Vec<FlagSchema> {
    vec![
        flag("binary", "Path to the red binary")
            .with_default("/usr/local/bin/red"),
        flag("service-name", "systemd unit name")
            .with_default("reddb"),
        flag("user", "Service user")
            .with_default("reddb"),
        flag("group", "Service group")
            .with_default("reddb"),
        flag("path", "Persistent database file path").with_short('d')
            .with_default(reddb_file::DEFAULT_SERVICE_DATABASE_PATH),
        flag("bind", "Bind address (host:port) for the routed front-door or legacy single-transport mode").with_short('b'),
        bflag("grpc", "Enable the gRPC API in the service"),
        bflag("http", "Install an HTTP service"),
        flag("grpc-bind", "Explicit gRPC bind address (host:port)"),
        flag("http-bind", "Explicit HTTP bind address (host:port)"),
        bflag("vault", "Keep users in the encrypted vault. For a login, use it with --require-auth and --certificate-file"),
        bflag("require-auth", "Require a login"),
        flag("certificate-file", "Full path of the file with the vault certificate. The unit contains only the path"),
    ]
}

fn query_flags() -> Vec<FlagSchema> {
    vec![
        flag("bind", "HTTP address of a running server").with_short('b'),
        flag("path", "Open a local .rdb file in embedded mode"),
        flag("param", "Positional parameter for $1, $2, ... (repeatable)").with_short('p'),
        flag("param-type", "Type override for the preceding --param"),
        flag(
            "format",
            "Row output format for query results (table|json|ndjson|csv|tsv|toon)",
        ),
        flag(
            "save",
            "Persist an ephemeral data-file query session as a new .rdb file",
        ),
        bflag(
            "dry-run",
            "Preview the statement via EXPLAIN without executing it",
        ),
    ]
}

fn insert_flags() -> Vec<FlagSchema> {
    data_target_flags(Some('p'))
}

fn get_flags() -> Vec<FlagSchema> {
    data_target_flags(Some('p'))
}

fn delete_flags() -> Vec<FlagSchema> {
    data_target_flags(Some('p'))
}

fn health_flags() -> Vec<FlagSchema> {
    vec![
        flag("bind", "Server address; defaults by transport").with_short('b'),
        bflag("grpc", "Probe a gRPC listener (default transport)"),
        bflag("http", "Probe an HTTP listener"),
    ]
}

fn bootstrap_flags() -> Vec<FlagSchema> {
    vec![
        flag("path", "Persistent database file path").with_short('d'),
        bflag("vault", "Required: seal credentials in the encrypted vault"),
        flag("username", "Admin username (defaults to REDDB_USERNAME)").with_short('u'),
        flag(
            "password",
            "Admin password (DEV ONLY; prefer --password-stdin)",
        ),
        bflag(
            "password-stdin",
            "Read the admin password from stdin (one line)",
        ),
        bflag("print-certificate", "Print only the certificate to stdout"),
    ]
}

fn doctor_flags() -> Vec<FlagSchema> {
    vec![
        flag("bind", "HTTP address of the server to probe").with_default("127.0.0.1:5000"),
        flag(
            "token",
            "Admin bearer token; defaults to RED_ADMIN_TOKEN env",
        ),
        flag(
            "backup-age-warn-secs",
            "Warn when last successful backup is older than N seconds",
        )
        .with_default("600"),
        flag(
            "backup-age-crit-secs",
            "Critical when last successful backup is older than N seconds",
        )
        .with_default("3600"),
        flag(
            "wal-lag-warn",
            "Warn when WAL archive lag exceeds N records",
        )
        .with_default("1000"),
        flag(
            "wal-lag-crit",
            "Critical when WAL archive lag exceeds N records",
        )
        .with_default("10000"),
    ]
}

fn dump_flags() -> Vec<FlagSchema> {
    vec![
        flag("path", "Local database file to dump from").with_default("./data/reddb.rdb"),
        storage_profile_flag(),
        storage_packaging_flag(),
        storage_preset_flag(),
        flag("collection", "Single collection to dump (omit for all)").with_short('c'),
        flag("output", "Destination file (defaults to stdout)").with_short('o'),
    ]
}

fn restore_flags() -> Vec<FlagSchema> {
    vec![
        flag("path", "Local database file to restore into").with_default("./data/reddb.rdb"),
        storage_profile_flag(),
        storage_packaging_flag(),
        storage_preset_flag(),
        bflag(
            "bounded-disk-residency",
            "Keep restored rows within the resolved memory budget",
        ),
        flag("input", "Dump file to read (required)").with_short('i'),
        flag("collection", "Override target collection name").with_short('c'),
        bflag(
            "without-definitions",
            "Restore only rows: create missing tables without types, keys, indexes and protections",
        ),
    ]
}

fn pitr_list_flags() -> Vec<FlagSchema> {
    vec![
        flag(
            "snapshot-prefix",
            "Directory (or remote prefix) holding .snapshot files",
        ),
        flag(
            "wal-prefix",
            "Directory (or remote prefix) holding archived WAL segments",
        ),
    ]
}

fn pitr_restore_flags() -> Vec<FlagSchema> {
    vec![
        flag(
            "target-time",
            "Recovery target — UNIX ms (0 = latest available)",
        ),
        flag("dest", "Destination database file path for the restored DB"),
        bflag(
            "allow-incomplete",
            "Restore what is there, even if a part of the backup is missing",
        ),
        flag(
            "snapshot-prefix",
            "Directory (or remote prefix) holding .snapshot files",
        ),
        flag(
            "wal-prefix",
            "Directory (or remote prefix) holding archived WAL segments",
        ),
    ]
}

fn tick_flags() -> Vec<FlagSchema> {
    vec![
        flag("bind", "Server HTTP bind address")
            .with_short('b')
            .with_default("127.0.0.1:5000"),
        flag(
            "operations",
            "Comma-separated operations: maintenance,retention,checkpoint",
        ),
        bflag("dry-run", "Validate operations without applying changes"),
    ]
}

fn migrate_from_redis_flags() -> Vec<FlagSchema> {
    vec![
        bflag(
            "dry-run",
            "Validate Redis and RedDB connectivity without cache writes",
        ),
        flag(
            "redis-url",
            "Redis URL to validate, for example redis://127.0.0.1:6379/0",
        ),
        flag(
            "path",
            "Local RedDB .rdb file to open for connectivity validation",
        )
        .with_short('d'),
        flag("phase", "Migration phase: dry-run | dual-write").with_default("dry-run"),
        flag(
            "namespace",
            "Blob Cache namespace recorded in dry-run output",
        )
        .with_default("redis-migration"),
    ]
}

fn migrate_pager_zone_flags() -> Vec<FlagSchema> {
    vec![flag("path", "Closed legacy sidecar-backed .rdb file to convert").with_short('d')]
}

fn salvage_flags() -> Vec<FlagSchema> {
    vec![
        flag("source", "Damaged source .rdb file to read"),
        flag("destination", "Fresh destination .rdb file to create"),
    ]
}

fn status_flags() -> Vec<FlagSchema> {
    let mut flags = data_target_flags(Some('p'));
    flags.push(flag("token", "Login token (env: RED_ADMIN_TOKEN)").with_short('t'));
    flags
}

fn inspect_flags() -> Vec<FlagSchema> {
    vec![
        flag("path", "Path to the on-disk database file").with_short('d'),
        flag(
            "at",
            "Catalog at snapshot sequence (requires metadata journal)",
        ),
    ]
}

fn mcp_flags() -> Vec<FlagSchema> {
    vec![
        flag("uri", "Connection URI (overrides --url and REDDB_MCP_URI)"),
        flag("path", "Data directory path (omit for in-memory)")
            .with_short('d')
            .with_default(""),
        flag(
            "url",
            "Remote or embedded MCP connection URI; overrides REDDB_MCP_URI",
        ),
        flag("token", "Bearer token fallback when --url has no userinfo"),
        bflag(
            "allow-write",
            "Permit tools and statements that modify data or schema",
        ),
        bflag(
            "allow-admin",
            "Permit vault and auth tools (implies --allow-write)",
        ),
    ]
}

fn acp_flags() -> Vec<FlagSchema> {
    vec![flag(
        "path",
        "Path to the embedded database file (omit for in-memory)",
    )
    .with_short('d')
    .with_default("")]
}

fn rest_flags() -> Vec<FlagSchema> {
    vec![
        flag(
            "url",
            "HTTP origin (default REDDB_HTTP_URL or local port 5000)",
        ),
        flag("fields", "Published fields, comma-separated"),
        flag("key", "Unique public item key"),
        bflag("generate-key", "Generate a UUID for new items"),
        flag("insert", "Required insert fields, comma-separated"),
        flag("update", "Writable update fields, comma-separated"),
        bflag("delete", "Publish DELETE for individual items"),
        flag("to-one", "alias:local:target:foreign (comma-separated)"),
        flag("to-many", "alias:local:target:foreign (comma-separated)"),
        flag(
            "visitor-from",
            "Take the visitor tenant from this to-one relation",
        ),
        flag(
            "open-field",
            "Boolean field that opens the parent for visitor intake",
        ),
        flag(
            "deduplicate-by",
            "Deduplicate this input field within each form and tenant",
        ),
        flag("tenant", "Evaluate the visitor IAM rules for this tenant"),
    ]
}

fn connect_flags() -> Vec<FlagSchema> {
    vec![
        flag("token", "Auth token (session or API key)").with_short('t'),
        flag("query", "Execute a single query and exit").with_short('q'),
        flag("user", "Username for login").with_short('u'),
        flag("password", "Password for login").with_short('p'),
    ]
}

fn auth_flags() -> Vec<FlagSchema> {
    vec![
        flag("bind", "HTTP address of the server")
            .with_short('b')
            .with_default("127.0.0.1:5000"),
        flag(
            "token",
            "Login token of an administrator (env: RED_ADMIN_TOKEN)",
        )
        .with_short('t'),
        flag("password", "User password").with_short('p'),
        flag("role", "User role")
            .with_short('r')
            .with_choices(&["read", "write", "admin"]),
        flag("user", "Username").with_short('u'),
    ]
}

fn admin_flags() -> Vec<FlagSchema> {
    vec![
        flag("bind", "Server HTTP address")
            .with_short('b')
            .with_default("127.0.0.1:5000"),
        flag("token", "Admin bearer token (env: RED_ADMIN_TOKEN)").with_short('t'),
        bflag("csv", "Emit CSV for tabular admin catalog commands"),
        flag("limit", "Max rows for list/stats/query commands"),
        flag("type", "Filter collections by model"),
        bflag("include-internal", "Include internal collections"),
        flag("collection", "Filter by collection"),
        bflag("yes", "Skip destructive-command confirmation").with_short('y'),
        bflag("if-exists", "Suppress errors for a missing collection"),
        flag("limit-entries", "Most entries of one cache sweep"),
        flag("limit-millis", "Most milliseconds of one cache sweep"),
        flag("namespace", "Cache namespace of compare-and-set"),
        flag("key", "Cache key of compare-and-set"),
        flag("value", "File with the new value of compare-and-set"),
        flag("new-version", "New version of compare-and-set"),
        flag(
            "expected-version",
            "Write only if the cache has this version (compare-and-set)",
        ),
    ]
}

fn rpc_flags() -> Vec<FlagSchema> {
    vec![
        bflag(
            "stdio",
            "Speak JSON-RPC 2.0 line-delimited over stdin/stdout",
        ),
        bflag("memory", "Open a database in RAM"),
        bflag("temporary", "Open a temporary database file"),
        flag("path", "Persistent database file path").with_short('d'),
        flag("connect", "Proxy to a remote gRPC server").with_short('c'),
        flag("token", "Auth token forwarded to the remote server").with_short('t'),
    ]
}

fn data_target_flags(path_short: Option<char>) -> Vec<FlagSchema> {
    let path = flag("path", "Open a local .rdb file in embedded mode");
    let path = match path_short {
        Some(short) => path.with_short(short),
        None => path,
    };
    vec![
        flag("bind", "HTTP address of a running server").with_short('b'),
        path,
    ]
}

fn storage_profile_flag() -> FlagSchema {
    flag("storage-profile", "Storage deploy profile").with_choices(&[
        "standalone",
        "embedded",
        "serverless",
        "primary-replica",
        "cluster",
    ])
}

fn storage_packaging_flag() -> FlagSchema {
    flag("storage-packaging", "Storage packaging contract")
        .with_choices(&["single-file", "operational-directory"])
}

fn storage_preset_flag() -> FlagSchema {
    flag("storage-preset", "Storage/deploy preset").with_choices(&[
        "embedded",
        "serverless",
        "primary-replica-dev",
        "primary-replica-small",
        "primary-replica-production-ha",
        "primary-replica-backup",
        "primary-replica-wal-retention",
        "cluster",
    ])
}

pub fn completion_domains() -> Vec<(String, Vec<String>)> {
    vec![
        ("server".to_string(), vec![]),
        ("service".to_string(), vec![]),
        ("replica".to_string(), vec![]),
        ("tick".to_string(), vec![]),
        ("rest".to_string(), vec![]),
        ("query".to_string(), vec!["q".to_string()]),
        ("insert".to_string(), vec!["i".to_string()]),
        ("get".to_string(), vec![]),
        ("delete".to_string(), vec!["del".to_string()]),
        ("health".to_string(), vec![]),
        ("status".to_string(), vec![]),
        ("inspect".to_string(), vec![]),
        ("migrate-from-redis".to_string(), vec![]),
        ("salvage".to_string(), vec![]),
        ("compact".to_string(), vec![]),
        ("recover-paged-wal".to_string(), vec![]),
        ("repair-secrets".to_string(), vec![]),
        ("scrub-paged-trees".to_string(), vec![]),
        ("scrub-paged".to_string(), vec![]),
        ("salvage-paged-indexes".to_string(), vec![]),
        ("salvage-paged-collections".to_string(), vec![]),
        ("mcp".to_string(), vec![]),
        ("acp".to_string(), vec![]),
        ("auth".to_string(), vec![]),
        ("connect".to_string(), vec![]),
        ("version".to_string(), vec![]),
    ]
}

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
    fn test_all_commands_defined() {
        let cmds = all_commands();
        let names: Vec<&str> = cmds.iter().map(|c| c.name).collect();
        assert!(names.contains(&"server"));
        assert!(names.contains(&"query"));
        assert!(names.contains(&"insert"));
        assert!(names.contains(&"get"));
        assert!(names.contains(&"delete"));
        assert!(names.contains(&"health"));
        assert!(names.contains(&"tick"));
        assert!(names.contains(&"migrate-from-redis"));
        assert!(names.contains(&"salvage"));
        assert!(names.contains(&"status"));
        assert!(names.contains(&"inspect"));
        assert!(names.contains(&"connect"));
        assert!(names.contains(&"version"));
    }

    #[test]
    fn test_inspect_has_flags() {
        let cmds = all_commands();
        let inspect = cmds.iter().find(|c| c.name == "inspect").unwrap();
        let flag_names: Vec<&str> = inspect.flags.iter().map(|f| f.long.as_str()).collect();
        assert!(flag_names.contains(&"path"));
        assert!(flag_names.contains(&"at"));
    }

    #[test]
    fn test_server_has_flags() {
        let cmds = all_commands();
        let server = cmds.iter().find(|c| c.name == "server").unwrap();
        let flag_names: Vec<&str> = server.flags.iter().map(|f| f.long.as_str()).collect();
        assert!(flag_names.contains(&"path"));
        assert!(flag_names.contains(&"bind"));
        assert!(flag_names.contains(&"http-max-handlers"));
        assert!(flag_names.contains(&"http-execution-workers"));
        assert!(flag_names.contains(&"http-handler-timeout-ms"));
        assert!(flag_names.contains(&"http-retry-after-secs"));
    }

    #[test]
    fn test_server_help_text_lists_http_limit_flags() {
        let help = command_help_text("server").unwrap();
        assert!(help.contains("--http-max-handlers"));
        assert!(help.contains("--http-execution-workers"));
        assert!(help.contains("--http-handler-timeout-ms"));
        assert!(help.contains("--http-retry-after-secs"));
        assert!(help.contains("REDDB_HTTP_MAX_HANDLERS"));
        assert!(help.contains("REDDB_HTTP_EXECUTION_WORKERS"));
    }

    #[test]
    fn test_replica_has_flags() {
        let cmds = all_commands();
        let replica = cmds.iter().find(|c| c.name == "replica").unwrap();
        let flag_names: Vec<&str> = replica.flags.iter().map(|f| f.long.as_str()).collect();
        assert!(flag_names.contains(&"primary-addr"));
        assert!(flag_names.contains(&"path"));
        assert!(flag_names.contains(&"bind"));
        assert!(flag_names.contains(&"workers"));
        assert!(flag_names.contains(&"http-max-handlers"));
        assert!(flag_names.contains(&"http-execution-workers"));
        assert!(flag_names.contains(&"http-handler-timeout-ms"));
        assert!(flag_names.contains(&"http-retry-after-secs"));
        assert!(flag_names.contains(&"http-max-inflight-per-principal"));
    }

    #[test]
    fn test_main_help_text() {
        let help = main_help_text();
        assert!(help.contains("reddb"));
        assert!(help.contains("Usage: red"));
        assert!(help.contains("Commands:"));
        assert!(help.contains("server"));
        assert!(help.contains("query"));
        assert!(help.contains("Global flags:"));
        assert!(help.contains("--help"));
        assert!(help.contains("Examples:"));
    }

    #[test]
    fn test_command_help_text() {
        let help = command_help_text("server").unwrap();
        assert!(help.contains("red server"));
        assert!(help.contains("--path"));
        assert!(help.contains("--bind"));
    }

    #[test]
    fn test_replica_command_help() {
        let help = command_help_text("replica").unwrap();
        assert!(help.contains("red replica"));
        assert!(help.contains("--primary-addr"));
    }

    #[test]
    fn test_migrate_from_redis_command_help() {
        let help = command_help_text("migrate-from-redis").unwrap();
        assert!(help.contains("red migrate-from-redis"));
        assert!(help.contains("--dry-run"));
        assert!(help.contains("--redis-url"));
        assert!(help.contains("application-owned helper"));
    }

    #[test]
    fn test_migrate_pager_zone_command_help() {
        let help = command_help_text("migrate-pager-zone").unwrap();
        assert!(help.contains("red migrate-pager-zone"));
        assert!(help.contains("--path"));
        assert!(help.contains("legacy sidecar-backed"));
    }

    #[test]
    fn test_command_help_text_unknown() {
        assert!(command_help_text("nonexistent").is_none());
    }

    #[test]
    fn test_flag_builder() {
        let flag = Flag::new("output", "Output format")
            .with_short('o')
            .with_default("text")
            .with_arg("FORMAT");

        assert_eq!(flag.long, "output");
        assert_eq!(flag.short, Some('o'));
        assert_eq!(flag.description, "Output format");
        assert_eq!(flag.default, Some("text".to_string()));
        assert_eq!(flag.arg, Some("FORMAT".to_string()));
    }

    #[test]
    fn test_completion_domains() {
        let domains = completion_domains();
        let names: Vec<&str> = domains.iter().map(|(n, _)| n.as_str()).collect();
        assert!(names.contains(&"server"));
        assert!(names.contains(&"query"));
        assert!(names.contains(&"health"));
    }

    #[test]
    fn test_completion_global_flags() {
        let flags = completion_global_flags();
        assert!(flags.contains(&("help", Some('h'))));
        assert!(flags.contains(&("json", Some('j'))));
        assert!(flags.contains(&("verbose", Some('v'))));
        assert!(flags.contains(&("no-color", None)));
    }
}
