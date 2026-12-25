/// RedDB command definitions.
///
/// Defines the command tree, Flag and Route types used by help and completion
/// generators, and the schema for each built-in command.
use super::types::FlagSchema;

// ============================================================================
// Help-layer types (used by help.rs and complete.rs)
// ============================================================================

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

/// A single routable verb within a resource.
#[derive(Debug, Clone)]
pub struct Route {
    pub verb: &'static str,
    pub summary: &'static str,
    pub usage: &'static str,
}

// ============================================================================
// RedDB command definitions
// ============================================================================

/// Command descriptor for a top-level RedDB command.
pub struct CommandDef {
    pub name: &'static str,
    pub summary: &'static str,
    pub usage: &'static str,
    pub flags: Vec<FlagSchema>,
}

/// Return all RedDB commands.
pub fn all_commands() -> Vec<CommandDef> {
    vec![
    CommandDef {
      name: "server",
      summary: "Start the database server (router/HTTP/gRPC/wire)",
      usage: "red server [--grpc] [--http] [--grpc-bind 127.0.0.1:55055] [--http-bind 127.0.0.1:5000] [--wire-bind 127.0.0.1:5050] [--path ./data/reddb.rdb]",
      flags: server_flags(),
    },
    CommandDef {
      name: "service",
      summary: "Install or inspect a systemd service",
      usage: "red service <install|print-unit> [--binary /usr/local/bin/red] [--grpc-bind 0.0.0.0:55055] [--http-bind 0.0.0.0:5000] [--path /var/lib/reddb/data.rdb]",
      flags: service_flags(),
    },
    CommandDef {
      name: "rest",
      summary: "Publish a table and inspect or revoke visitor access",
      usage: "red rest <publish|describe|allow-visitor|revoke-visitor> <collection> [--url URL]",
      flags: rest_flags(),
    },
    CommandDef {
      name: "query",
      summary: "Execute a query against the database",
      usage: "red query \"SELECT * FROM users WHERE age > $1\" -p 21",
      flags: query_flags(),
    },
    CommandDef {
      name: "insert",
      summary: "Insert an entity into a collection",
      usage: "red insert users '{\"name\": \"Alice\", \"age\": 30}'",
      flags: insert_flags(),
    },
    CommandDef {
      name: "get",
      summary: "Get an entity by ID from a collection",
      usage: "red get users abc123",
      flags: get_flags(),
    },
    CommandDef {
      name: "delete",
      summary: "Delete an entity by ID from a collection",
      usage: "red delete users abc123",
      flags: delete_flags(),
    },
    CommandDef {
      name: "health",
      summary: "Run a health check against the server",
      usage: "red health [ready] [--bind 127.0.0.1:5050] [--grpc|--http]",
      flags: health_flags(),
    },
    CommandDef {
      name: "tick",
      summary: "Run maintenance/reclaim tick operations",
      usage: "red tick [--bind 127.0.0.1:5000] [--operations maintenance,retention,checkpoint] [--dry-run]",
      flags: tick_flags(),
    },
    CommandDef {
      name: "migrate-from-redis",
      summary: "Validate Redis to Blob Cache migration readiness; dual-write uses the documented application-owned helper pattern",
      usage: "red migrate-from-redis --dry-run --redis-url redis://127.0.0.1:6379/0 [--path ./data/reddb.rdb]",
      flags: migrate_from_redis_flags(),
    },
    CommandDef {
      name: "migrate-pager-zone",
      summary: "Convert a closed legacy sidecar-backed store to the zoned .rdb format",
      usage: "red migrate-pager-zone --path ./data/reddb.rdb [--json]",
      flags: migrate_pager_zone_flags(),
    },
    CommandDef {
      name: "compact",
      summary: "Rewrite a closed checkpointed native paged database into a fresh directory",
      usage: "red compact --source data.rdb --destination-dir compacted [--json]",
      flags: vec![
        FlagSchema::new("source").with_description("Closed, checkpointed source .rdb; preserved unchanged"),
        FlagSchema::new("destination-dir").with_description("New output directory; must not exist"),
      ],
    },
    CommandDef {
      name: "recover-paged-wal",
      summary: "Replay a supported pending WAL against an isolated copy",
      usage: "red recover-paged-wal --source data.rdb --destination-dir recovered [--reconcile-legacy-runtime-catalogs] [--json]",
      flags: vec![
        FlagSchema::new("source").with_description("Closed source .rdb; preserved unchanged"),
        FlagSchema::new("destination-dir").with_description("New output directory; must not exist"),
        FlagSchema::boolean("reconcile-legacy-runtime-catalogs").with_description("On the isolated copy, reconcile duplicate legacy/canonical runtime catalogs (planner stats, index descriptors, queue groups, materialized-view definitions); also runs without pending WAL"),
      ],
    },
    CommandDef {
      name: "repair-secrets",
      summary: "Check how secrets and passwords are stored and write a repaired copy",
      usage: "red repair-secrets --source data.rdb [--destination-dir repaired] [--json]",
      flags: vec![
        FlagSchema::new("source").with_description("Closed source .rdb; preserved unchanged"),
        FlagSchema::new("destination-dir").with_description("New output directory; must not exist. Leave out to only count the affected rows"),
      ],
    },
    CommandDef {
      name: "scrub-paged-trees",
      summary: "Check tree structure in a closed checkpointed paged database",
      usage: "red scrub-paged-trees --source data.rdb [--json]",
      flags: vec![FlagSchema::new("source").with_description("Closed, checkpointed source .rdb; preserved unchanged")],
    },
    CommandDef {
      name: "scrub-paged",
      summary: "Verify a supported closed checkpointed paged store",
      usage: "red scrub-paged --source data.rdb [--json]",
      flags: vec![FlagSchema::new("source").with_description("Closed, checkpointed source .rdb; preserved unchanged")],
    },
    CommandDef {
      name: "salvage-paged-indexes",
      summary: "Recover a paged store with corrupt secondary indexes into a fresh directory",
      usage: "red salvage-paged-indexes --source data.rdb --destination-dir recovered [--json]",
      flags: vec![
        FlagSchema::new("source").with_description("Closed, checkpointed source .rdb; preserved unchanged"),
        FlagSchema::new("destination-dir").with_description("New output directory; must not exist"),
      ],
    },
    CommandDef {
      name: "salvage-paged-collections",
      summary: "Recover intact collections from a restricted legacy paged store",
      usage: "red salvage-paged-collections --source data.rdb --destination-dir recovered [--json]",
      flags: vec![
        FlagSchema::new("source").with_description("Closed, checkpointed source .rdb; preserved unchanged"),
        FlagSchema::new("destination-dir").with_description("New output directory; must not exist"),
      ],
    },
    CommandDef {
      name: "salvage",
      summary: "Extract verified data from a damaged embedded store into a fresh .rdb",
      usage: "red salvage --source damaged.rdb --destination recovered.rdb [--json]",
      flags: salvage_flags(),
    },
    CommandDef {
      name: "replica",
      summary: "Start as a read replica connected to a primary",
      usage: "red replica --primary-addr http://primary:55055 [--grpc] [--http] [--grpc-bind 127.0.0.1:55055] [--http-bind 127.0.0.1:5000] [--path ./data/reddb.rdb]",
      flags: replica_flags(),
    },
    CommandDef {
      name: "status",
      summary: "Show the uptime and size of a server or of a local file",
      usage: "red status [--bind 127.0.0.1:5000 | --path ./data.rdb]",
      flags: status_flags(),
    },
    CommandDef {
      name: "inspect",
      summary: "Inspect on-disk database state (catalog snapshot)",
      usage: "red inspect catalog --path <FILE> [--at <SEQ>] [--json]",
      flags: inspect_flags(),
    },
    CommandDef {
      name: "mcp",
      summary: "Start MCP server for AI agent integration",
      usage: "red mcp [--path /data | --url <URI>] [--token <token>]",
      flags: mcp_flags(),
    },
    CommandDef {
      name: "acp",
      summary: "Start an embedded ACP agent backed by ASK",
      usage: "red acp [--path /data/reddb.rdb]",
      flags: acp_flags(),
    },
    CommandDef {
      name: "auth",
      summary: "Manage the users and logins of a running server",
      usage: "red auth <bootstrap|create-user|list-users|login> [--bind 127.0.0.1:5000]",
      flags: auth_flags(),
    },
    CommandDef {
      name: "connect",
      summary: "Connect to a remote RedDB server (interactive REPL)",
      usage: "red connect [--token <token>] [--query <sql>] <addr>",
      flags: connect_flags(),
    },
    CommandDef {
      name: "dump",
      summary: "Export one or all collections as JSONL for backup/migration",
      usage: "red dump [--path file] [--collection NAME] [-o FILE]",
      flags: dump_flags(),
    },
    CommandDef {
      name: "restore",
      summary: "Import a previously dumped JSONL file into the database",
      usage: "red restore [--path file] -i FILE [--collection NAME] [--without-definitions]",
      flags: restore_flags(),
    },
    CommandDef {
      name: "pitr-list",
      summary: "List available point-in-time restore points from a snapshot archive",
      usage: "red pitr-list --snapshot-prefix DIR --wal-prefix DIR",
      flags: pitr_list_flags(),
    },
    CommandDef {
      name: "pitr-restore",
      summary: "Restore a database to a specific point in time from snapshots + WAL archive",
      usage: "red pitr-restore --target-time UNIX_MS --dest PATH --snapshot-prefix DIR --wal-prefix DIR [--allow-incomplete]",
      flags: pitr_restore_flags(),
    },
    CommandDef {
      name: "doctor",
      summary: "Health-check a running server against operator thresholds (PLAN.md Phase 5.5)",
      usage: "red doctor [--bind 127.0.0.1:5000] [--token <admin>] [--json] [--backup-age-warn-secs 600] [--backup-age-crit-secs 3600] [--wal-lag-warn 1000] [--wal-lag-crit 10000]",
      flags: doctor_flags(),
    },
    CommandDef {
      name: "bootstrap",
      summary: "One-shot first-admin bootstrap for headless containers / K8s Jobs",
      usage: "red bootstrap --path PATH --vault [--username USER] [--password-stdin] [--print-certificate] [--json]",
      flags: bootstrap_flags(),
    },
    CommandDef {
      name: "version",
      summary: "Show RedDB version information",
      usage: "red version",
      flags: vec![],
    },
    CommandDef {
      name: "vcs",
      summary: "Version-control operations (Git for Data)",
      usage: "red vcs <commit|branch|branches|tag|tags|checkout|merge|log|status|lca|resolve|impact> [args] [flags]",
      flags: vcs_flags(),
    },
    CommandDef {
      name: "ui",
      summary: "Open a graphical UI against a local .rdb or a remote red:///reds:// instance over a RedWire-over-WS bridge",
      usage: "red ui file://./data.rdb | red ui red://host:port [--token TOKEN] [--ui-dir DIR] [--port N] [--tls-ca PEM] [--no-browser]",
      flags: ui_flags(),
    },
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

/// Return the help text for the main `red` command.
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

/// Return help text for a specific command.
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

// ============================================================================
// Per-command flag schemas
// ============================================================================

fn server_flags() -> Vec<FlagSchema> {
    vec![
        FlagSchema::new("path")
            .with_short('d')
            .with_description("Persistent database file path (omit for in-memory)")
            .with_default("./data/reddb.rdb"),
        FlagSchema::new("bind").with_short('b').with_description(
            "Bind address (host:port) for the routed front-door or legacy single-transport mode",
        ),
        FlagSchema::boolean("grpc").with_description("Enable the gRPC API"),
        FlagSchema::boolean("http").with_description("Serve the HTTP API"),
        FlagSchema::new("grpc-bind").with_description("Explicit gRPC bind address (host:port)"),
        FlagSchema::new("http-bind").with_description("Explicit HTTP bind address (host:port)"),
        FlagSchema::new("http-tls-bind")
            .with_description("HTTPS bind address (host:port). Runs alongside --http-bind"),
        FlagSchema::new("http-tls-cert").with_description("Path to HTTPS server certificate PEM"),
        FlagSchema::new("http-tls-key").with_description("Path to HTTPS server private key PEM"),
        FlagSchema::new("http-tls-client-ca")
            .with_description("Path to PEM CA bundle for client cert verification (mTLS)"),
        FlagSchema::new("ws-allowed-origins").with_description(
            "Comma-separated Origin allowlist for RedWire-over-WSS (/redwire); env REDDB_WS_ALLOWED_ORIGINS (default-deny when unset)",
        ),
        FlagSchema::new("ws-allowed-origin").with_description(
            "Alias for --ws-allowed-origins (single or comma-separated Origin allowlist for /redwire)",
        ),
        FlagSchema::new("wire-bind")
            .with_description("Explicit wire bind address (host:port or unix:///path/to/socket)"),
        FlagSchema::new("wire-tls-bind")
            .with_description("Explicit wire TLS bind address (host:port)"),
        FlagSchema::new("wire-tls-cert")
            .with_description("Path to TLS certificate PEM for wire TLS"),
        FlagSchema::new("wire-tls-key")
            .with_description("Path to TLS private key PEM for wire TLS"),
        FlagSchema::new("pg-bind").with_description(
            "PostgreSQL wire protocol bind address (enables psql / JDBC / DBeaver clients)",
        ),
        FlagSchema::new("topology")
            .with_description("Deployment topology (env REDDB_TOPOLOGY)")
            .with_choices(&["standalone", "primary-replica", "cluster", "serverless"]),
        FlagSchema::new("node-role")
            .with_description("Operational node role (env REDDB_NODE_ROLE)")
            .with_choices(&[
                "standalone",
                "serverless",
                "primary",
                "replica",
                "witness",
                "cluster-member",
                "router",
            ]),
        FlagSchema::new("role")
            .with_short('r')
            .with_description("Replication role")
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
        FlagSchema::new("replica-count")
            .with_description("Expected replica count for storage profile validation"),
        FlagSchema::boolean("managed-backup")
            .with_description("Declare managed backup for storage profile validation"),
        FlagSchema::boolean("wal-retention")
            .with_description("Declare WAL retention for storage profile validation"),
        FlagSchema::new("primary-addr").with_description("Primary gRPC address for replica mode"),
        FlagSchema::boolean("read-only").with_description("Open the database in read-only mode"),
        FlagSchema::boolean("bounded-disk-residency").with_description(
            "Prepare an existing standalone native file for disk residency (automatic for new local databases). Upgrades the writer format",
        ),
        FlagSchema::boolean("no-create-if-missing")
            .with_description(
                "Refuse to start unless --path already holds a store (env REDDB_NO_CREATE_IF_MISSING)",
            ),
        FlagSchema::boolean("auth").with_description("Enable authentication for this boot"),
        FlagSchema::boolean("require-auth")
            .with_description("Reject anonymous requests; implies --auth"),
        FlagSchema::boolean("vault")
            .with_description("Enable encrypted auth vault (reserved pages in main .rdb file)"),
        FlagSchema::boolean("no-auth").with_description(
            "Hard-disable auth: anonymous access, ignores REDDB_USERNAME/PASSWORD/vault, \
             prints a startup warning. Local-dev shortcut — NEVER use in production.",
        ),
        FlagSchema::boolean("dev")
            .with_description("Alias for --no-auth (local development convenience)."),
        FlagSchema::new("bootstrap-preset")
            .with_description(
                "First-boot preset. With --vault on a fresh --path, red server \
                 self-bootstraps the paged vault in place (no separate `red bootstrap`) \
                 then applies the preset and serves; a re-boot against the existing \
                 vault just serves (idempotent — no re-bootstrap, no new certificate).",
            )
            .with_choices(&["simple", "production", "regulated", "cloud"]),
        FlagSchema::new("bootstrap-manifest").with_description(
            "Path to manifest-driven first boot JSON. Applied once on a fresh database \
                 before serving; later boots observe bootstrap state and skip re-applying \
                 the manifest (idempotent).",
        ),
        FlagSchema::new("bootstrap-admin")
            .with_description("First admin username for production/cloud bootstrap"),
        FlagSchema::new("bootstrap-admin-password").with_description(
            "First admin password (DEV ONLY; prefer --bootstrap-admin-password-file)",
        ),
        FlagSchema::new("bootstrap-admin-password-file")
            .with_description("File containing first admin password"),
        FlagSchema::new("cloud-head-admin")
            .with_description("Cloud preset head/platform admin username"),
        FlagSchema::new("cloud-head-admin-password").with_description(
            "Cloud preset head/platform admin password (DEV ONLY; prefer file flag)",
        ),
        FlagSchema::new("cloud-head-admin-password-file")
            .with_description("File containing cloud head admin password"),
        FlagSchema::new("customer-admin").with_description("Cloud preset customer admin username"),
        FlagSchema::new("customer-admin-password")
            .with_description("Cloud preset customer admin password (DEV ONLY; prefer file flag)"),
        FlagSchema::new("customer-admin-password-file")
            .with_description("File containing cloud customer admin password"),
        FlagSchema::new("bootstrap-cert-out").with_description(
            "Write the first-boot unseal certificate to this file (e.g. /run/reddb/cert.pem) \
             without emitting it to logs, so a distroless init can read it back for the next \
             boot's REDDB_CERTIFICATE_FILE unseal. Written only on the bootstrap-creating boot; \
             a re-boot against the existing vault does not rewrite it.",
        ),
        FlagSchema::boolean("ui")
            .with_description("Serve the pinned red-ui bundle as static assets"),
        FlagSchema::new("ui-dir").with_description("Directory containing the red-ui bundle"),
        FlagSchema::new("workers")
            .with_short('w')
            .with_description("Worker thread count (default: auto-detect from CPUs)"),
        FlagSchema::new("log-dir").with_description(
            "Directory for rotating log files (defaults to the parent of --path / ./logs)",
        ),
        FlagSchema::new("log-level")
            .with_description(
                "Log level filter — trace / debug / info / warn / error, or a RUST_LOG expression",
            )
            .with_default("info"),
        FlagSchema::new("log-format")
            .with_description("Log output format")
            .with_choices(&["pretty", "json"])
            .with_default("pretty"),
        FlagSchema::new("log-keep-days")
            .with_description("Number of rotated log files to keep")
            .with_default("14"),
        FlagSchema::boolean("no-log-file")
            .with_description("Disable rotating file logs (stderr only)"),
        FlagSchema::new("http-max-handlers").with_description(
            "Max admitted in-flight HTTP requests, including queued execution \
             (env: REDDB_HTTP_MAX_HANDLERS; \
             red.config: http.max_handlers; default: (2 x num_cpus).clamp(8, 256))",
        ),
        FlagSchema::new("http-execution-workers").with_description(
            "Max buffered non-health HTTP engine calls executed concurrently; excess admitted \
             requests wait FIFO (env: REDDB_HTTP_EXECUTION_WORKERS; \
             red.config: http.execution_workers; default: num_cpus)",
        ),
        FlagSchema::new("http-handler-timeout-ms")
            .with_description(
                "Per-handler total-time budget in ms (env: REDDB_HTTP_HANDLER_TIMEOUT_MS; \
             red.config: http.handler_timeout_ms)",
            )
            .with_default("30000"),
        FlagSchema::new("http-retry-after-secs")
            .with_description(
                "Retry-After seconds on limiter 503 (env: REDDB_HTTP_RETRY_AFTER_SECS; \
             red.config: http.retry_after_secs; clamped to [1, 30])",
            )
            .with_default("5"),
        FlagSchema::new("http-max-inflight-per-principal").with_description(
            "Max concurrent in-flight HTTP requests per principal; over-cap requests \
             get a structured 429 (env: REDDB_HTTP_MAX_INFLIGHT_PER_PRINCIPAL; \
             red.config: http.max_inflight_per_principal; 0 disables; default: \
             min(64, max_handlers - 1))",
        ),
    ]
}

fn replica_flags() -> Vec<FlagSchema> {
    vec![
        FlagSchema::new("primary-addr")
            .with_short('p')
            .with_description("Primary gRPC address (e.g. http://primary:55055)"),
        FlagSchema::new("path")
            .with_short('d')
            .with_description("Local replica database file path")
            .with_default("./data/reddb.rdb"),
        FlagSchema::new("bind").with_short('b').with_description(
            "Bind address (host:port) for the routed front-door or legacy single-transport mode",
        ),
        FlagSchema::boolean("grpc").with_description("Enable the gRPC API"),
        FlagSchema::boolean("http").with_description("Serve the HTTP API"),
        FlagSchema::new("grpc-bind").with_description("Explicit gRPC bind address (host:port)"),
        FlagSchema::new("http-bind").with_description("Explicit HTTP bind address (host:port)"),
        FlagSchema::new("wire-bind")
            .with_description("Explicit wire bind address (host:port or unix:///path/to/socket)"),
        storage_profile_flag(),
        storage_packaging_flag(),
        storage_preset_flag(),
        FlagSchema::new("replica-count")
            .with_description("Expected replica count for storage profile validation"),
        FlagSchema::boolean("managed-backup")
            .with_description("Declare managed backup for storage profile validation"),
        FlagSchema::boolean("wal-retention")
            .with_description("Declare WAL retention for storage profile validation"),
        FlagSchema::boolean("auth").with_description("Enable authentication for this boot"),
        FlagSchema::boolean("require-auth")
            .with_description("Reject anonymous requests; implies --auth"),
        FlagSchema::boolean("vault")
            .with_description("Enable encrypted auth vault (reserved pages in main .rdb file)"),
        FlagSchema::boolean("no-auth")
            .with_description("Hard-disable auth: anonymous access, ignores vault"),
        FlagSchema::new("workers")
            .with_short('w')
            .with_description("Worker thread count (default: auto-detect from CPUs)"),
        FlagSchema::new("http-max-handlers").with_description(
            "Max admitted in-flight HTTP requests, including queued execution \
             (env: REDDB_HTTP_MAX_HANDLERS; \
             red.config: http.max_handlers; default: (2 x num_cpus).clamp(8, 256))",
        ),
        FlagSchema::new("http-execution-workers").with_description(
            "Max buffered non-health HTTP engine calls executed concurrently; excess admitted \
             requests wait FIFO (env: REDDB_HTTP_EXECUTION_WORKERS; \
             red.config: http.execution_workers; default: num_cpus)",
        ),
        FlagSchema::new("http-handler-timeout-ms")
            .with_description(
                "Per-handler total-time budget in ms (env: REDDB_HTTP_HANDLER_TIMEOUT_MS; \
                 red.config: http.handler_timeout_ms)",
            )
            .with_default("30000"),
        FlagSchema::new("http-retry-after-secs")
            .with_description(
                "Retry-After seconds on limiter 503 (env: REDDB_HTTP_RETRY_AFTER_SECS; \
                 red.config: http.retry_after_secs; clamped to [1, 30])",
            )
            .with_default("5"),
        FlagSchema::new("http-max-inflight-per-principal").with_description(
            "Max concurrent in-flight HTTP requests per principal; over-cap requests \
             get a structured 429 (env: REDDB_HTTP_MAX_INFLIGHT_PER_PRINCIPAL; \
             red.config: http.max_inflight_per_principal; 0 disables; default: \
             min(64, max_handlers - 1))",
        ),
    ]
}

fn ui_flags() -> Vec<FlagSchema> {
    vec![
        FlagSchema::boolean("server")
            .with_description("Force the browser-served bridge path (skip the desktop deep link)"),
        FlagSchema::boolean("desktop").with_description(
            "Force the desktop app via the redui:// deep link (no browser fallback)",
        ),
        FlagSchema::new("ui-dir").with_description(
            "Directory to serve the UI bundle from (defaults to the built-in fixture)",
        ),
        FlagSchema::new("port")
            .with_description("Loopback port for the bridge (0 / omit picks an ephemeral port)"),
        FlagSchema::new("tls-ca").with_description(
            "PEM CA bundle to trust for a reds:// target (on top of system roots)",
        ),
        FlagSchema::new("token").with_short('t').with_description(
            "Bearer token (session/API key). Held by red and injected into the \
             RedWire handshake — the UI never sees it (env: RED_UI_TOKEN)",
        ),
        FlagSchema::boolean("no-browser").with_description(
            "Do not open the default browser (also honoured via RED_UI_NO_BROWSER)",
        ),
    ]
}

fn vcs_flags() -> Vec<FlagSchema> {
    vec![
        FlagSchema::new("path")
            .with_short('d')
            .with_description("Persistent database file path (omit for in-memory)"),
        FlagSchema::new("connection")
            .with_short('c')
            .with_description("Connection id for workset scoping")
            .with_default("1"),
        FlagSchema::new("branch").with_description("Branch name (for log/checkout/merge)"),
        FlagSchema::new("from").with_description("Source ref or commit (branch create / merge)"),
        FlagSchema::new("to").with_description("Upper bound for log range"),
        FlagSchema::new("author")
            .with_description("Commit author name")
            .with_default("reddb"),
        FlagSchema::new("email")
            .with_description("Commit author email")
            .with_default("reddb@localhost"),
        FlagSchema::new("message")
            .with_short('m')
            .with_description("Commit message"),
        FlagSchema::new("limit")
            .with_description("Max log entries")
            .with_default("20"),
        FlagSchema::new("mode")
            .with_description("Reset mode: soft | mixed | hard")
            .with_default("mixed"),
        FlagSchema::boolean("ff-only").with_description("Merge only if fast-forward"),
        FlagSchema::boolean("no-ff").with_description("Always create a merge commit"),
    ]
}

fn service_flags() -> Vec<FlagSchema> {
    vec![
        FlagSchema::new("binary")
            .with_description("Path to the red binary")
            .with_default("/usr/local/bin/red"),
        FlagSchema::new("service-name")
            .with_description("systemd unit name")
            .with_default("reddb"),
        FlagSchema::new("user")
            .with_description("Service user")
            .with_default("reddb"),
        FlagSchema::new("group")
            .with_description("Service group")
            .with_default("reddb"),
        FlagSchema::new("path")
            .with_short('d')
            .with_description("Persistent database file path")
            .with_default(reddb_file::DEFAULT_SERVICE_DATABASE_PATH),
        FlagSchema::new("bind").with_short('b').with_description(
            "Bind address (host:port) for the routed front-door or legacy single-transport mode",
        ),
        FlagSchema::boolean("grpc").with_description("Enable the gRPC API in the service"),
        FlagSchema::boolean("http").with_description("Install an HTTP service"),
        FlagSchema::new("grpc-bind").with_description("Explicit gRPC bind address (host:port)"),
        FlagSchema::new("http-bind").with_description("Explicit HTTP bind address (host:port)"),
        FlagSchema::boolean("vault").with_description(
            "Keep users in the encrypted vault. For a login, use it with --require-auth and --certificate-file",
        ),
        FlagSchema::boolean("require-auth").with_description("Require a login"),
        FlagSchema::new("certificate-file").with_description(
            "Full path of the file with the vault certificate. The unit contains only the path",
        ),
    ]
}

fn query_flags() -> Vec<FlagSchema> {
    vec![
        FlagSchema::new("bind")
            .with_short('b')
            .with_description("HTTP address of a running server"),
        FlagSchema::new("path").with_description("Open a local .rdb file in embedded mode"),
        FlagSchema::new("param")
            .with_short('p')
            .with_description("Positional parameter for $1, $2, ... (repeatable)"),
        FlagSchema::new("param-type").with_description("Type override for the preceding --param"),
        FlagSchema::new("format").with_description(
            "Row output format for query results (table|json|ndjson|csv|tsv|toon)",
        ),
        FlagSchema::new("save")
            .with_description("Persist an ephemeral data-file query session as a new .rdb file"),
        FlagSchema::boolean("dry-run")
            .with_description("Preview the statement via EXPLAIN without executing it"),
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
        FlagSchema::new("bind")
            .with_short('b')
            .with_description("Server address; defaults by transport"),
        FlagSchema::boolean("grpc").with_description("Probe a gRPC listener (default transport)"),
        FlagSchema::boolean("http").with_description("Probe an HTTP listener"),
    ]
}

fn bootstrap_flags() -> Vec<FlagSchema> {
    vec![
        FlagSchema::new("path")
            .with_short('d')
            .with_description("Persistent database file path"),
        FlagSchema::boolean("vault")
            .with_description("Required: seal credentials in the encrypted vault"),
        FlagSchema::new("username")
            .with_short('u')
            .with_description("Admin username (defaults to REDDB_USERNAME)"),
        FlagSchema::new("password")
            .with_description("Admin password (DEV ONLY; prefer --password-stdin)"),
        FlagSchema::boolean("password-stdin")
            .with_description("Read the admin password from stdin (one line)"),
        FlagSchema::boolean("print-certificate")
            .with_description("Print only the certificate to stdout"),
    ]
}

fn doctor_flags() -> Vec<FlagSchema> {
    vec![
        FlagSchema::new("bind")
            .with_description("HTTP address of the server to probe")
            .with_default("127.0.0.1:5000"),
        FlagSchema::new("token")
            .with_description("Admin bearer token; defaults to RED_ADMIN_TOKEN env"),
        FlagSchema::new("backup-age-warn-secs")
            .with_description("Warn when last successful backup is older than N seconds")
            .with_default("600"),
        FlagSchema::new("backup-age-crit-secs")
            .with_description("Critical when last successful backup is older than N seconds")
            .with_default("3600"),
        FlagSchema::new("wal-lag-warn")
            .with_description("Warn when WAL archive lag exceeds N records")
            .with_default("1000"),
        FlagSchema::new("wal-lag-crit")
            .with_description("Critical when WAL archive lag exceeds N records")
            .with_default("10000"),
    ]
}

fn dump_flags() -> Vec<FlagSchema> {
    vec![
        FlagSchema::new("path")
            .with_description("Local database file to dump from")
            .with_default("./data/reddb.rdb"),
        storage_profile_flag(),
        storage_packaging_flag(),
        storage_preset_flag(),
        FlagSchema::new("collection")
            .with_short('c')
            .with_description("Single collection to dump (omit for all)"),
        FlagSchema::new("output")
            .with_short('o')
            .with_description("Destination file (defaults to stdout)"),
    ]
}

fn restore_flags() -> Vec<FlagSchema> {
    vec![
        FlagSchema::new("path")
            .with_description("Local database file to restore into")
            .with_default("./data/reddb.rdb"),
        storage_profile_flag(),
        storage_packaging_flag(),
        storage_preset_flag(),
        FlagSchema::boolean("bounded-disk-residency")
            .with_description("Keep restored rows within the resolved memory budget"),
        FlagSchema::new("input")
            .with_short('i')
            .with_description("Dump file to read (required)"),
        FlagSchema::new("collection")
            .with_short('c')
            .with_description("Override target collection name"),
        FlagSchema::boolean("without-definitions").with_description(
            "Restore only rows: create missing tables without types, keys, indexes and protections",
        ),
    ]
}

fn pitr_list_flags() -> Vec<FlagSchema> {
    vec![
        FlagSchema::new("snapshot-prefix")
            .with_description("Directory (or remote prefix) holding .snapshot files"),
        FlagSchema::new("wal-prefix")
            .with_description("Directory (or remote prefix) holding archived WAL segments"),
    ]
}

fn pitr_restore_flags() -> Vec<FlagSchema> {
    vec![
        FlagSchema::new("target-time")
            .with_description("Recovery target — UNIX ms (0 = latest available)"),
        FlagSchema::new("dest")
            .with_description("Destination database file path for the restored DB"),
        FlagSchema::boolean("allow-incomplete")
            .with_description("Restore what is there, even if a part of the backup is missing"),
        FlagSchema::new("snapshot-prefix")
            .with_description("Directory (or remote prefix) holding .snapshot files"),
        FlagSchema::new("wal-prefix")
            .with_description("Directory (or remote prefix) holding archived WAL segments"),
    ]
}

fn tick_flags() -> Vec<FlagSchema> {
    vec![
        FlagSchema::new("bind")
            .with_short('b')
            .with_description("Server HTTP bind address")
            .with_default("127.0.0.1:5000"),
        FlagSchema::new("operations")
            .with_description("Comma-separated operations: maintenance,retention,checkpoint"),
        FlagSchema::boolean("dry-run")
            .with_description("Validate operations without applying changes"),
    ]
}

fn migrate_from_redis_flags() -> Vec<FlagSchema> {
    vec![
        FlagSchema::boolean("dry-run")
            .with_description("Validate Redis and RedDB connectivity without cache writes"),
        FlagSchema::new("redis-url")
            .with_description("Redis URL to validate, for example redis://127.0.0.1:6379/0"),
        FlagSchema::new("path")
            .with_short('d')
            .with_description("Local RedDB .rdb file to open for connectivity validation"),
        FlagSchema::new("phase")
            .with_description("Migration phase: dry-run | dual-write")
            .with_default("dry-run"),
        FlagSchema::new("namespace")
            .with_description("Blob Cache namespace recorded in dry-run output")
            .with_default("redis-migration"),
    ]
}

fn migrate_pager_zone_flags() -> Vec<FlagSchema> {
    vec![FlagSchema::new("path")
        .with_short('d')
        .with_description("Closed legacy sidecar-backed .rdb file to convert")]
}

fn salvage_flags() -> Vec<FlagSchema> {
    vec![
        FlagSchema::new("source").with_description("Damaged source .rdb file to read"),
        FlagSchema::new("destination").with_description("Fresh destination .rdb file to create"),
    ]
}

fn status_flags() -> Vec<FlagSchema> {
    let mut flags = data_target_flags(Some('p'));
    flags.push(
        FlagSchema::new("token")
            .with_short('t')
            .with_description("Login token (env: RED_ADMIN_TOKEN)"),
    );
    flags
}

fn inspect_flags() -> Vec<FlagSchema> {
    vec![
        FlagSchema::new("path")
            .with_short('d')
            .with_description("Path to the on-disk database file"),
        FlagSchema::new("at")
            .with_description("Catalog at snapshot sequence (requires metadata journal)"),
    ]
}

fn mcp_flags() -> Vec<FlagSchema> {
    vec![
        FlagSchema::new("uri")
            .with_description("Connection URI (overrides --url and REDDB_MCP_URI)"),
        FlagSchema::new("path")
            .with_short('d')
            .with_description("Data directory path (omit for in-memory)")
            .with_default(""),
        FlagSchema::new("url")
            .with_description("Remote or embedded MCP connection URI; overrides REDDB_MCP_URI"),
        FlagSchema::new("token")
            .with_description("Bearer token fallback when --url has no userinfo"),
        // MCP tools are driven by a model reading rows, documents and error
        // strings other people wrote, so the tool list is the security
        // boundary. Mutating and credential-bearing tools are therefore
        // opt-in rather than on by default.
        FlagSchema::boolean("allow-write")
            .with_description("Permit tools and statements that modify data or schema"),
        FlagSchema::boolean("allow-admin")
            .with_description("Permit vault and auth tools (implies --allow-write)"),
    ]
}

fn acp_flags() -> Vec<FlagSchema> {
    vec![FlagSchema::new("path")
        .with_short('d')
        .with_description("Path to the embedded database file (omit for in-memory)")
        .with_default("")]
}

fn rest_flags() -> Vec<FlagSchema> {
    vec![
        FlagSchema::new("url")
            .with_description("HTTP origin (default REDDB_HTTP_URL or local port 5000)"),
        FlagSchema::new("fields").with_description("Published fields, comma-separated"),
        FlagSchema::new("key").with_description("Unique public item key"),
        FlagSchema::boolean("generate-key").with_description("Generate a UUID for new items"),
        FlagSchema::new("insert").with_description("Required insert fields, comma-separated"),
        FlagSchema::new("update").with_description("Writable update fields, comma-separated"),
        FlagSchema::boolean("delete").with_description("Publish DELETE for individual items"),
        FlagSchema::new("to-one").with_description("alias:local:target:foreign (comma-separated)"),
        FlagSchema::new("to-many").with_description("alias:local:target:foreign (comma-separated)"),
        FlagSchema::new("visitor-from")
            .with_description("Take the visitor tenant from this to-one relation"),
        FlagSchema::new("open-field")
            .with_description("Boolean field that opens the parent for visitor intake"),
        FlagSchema::new("deduplicate-by")
            .with_description("Deduplicate this input field within each form and tenant"),
        FlagSchema::new("tenant")
            .with_description("Evaluate the visitor IAM rules for this tenant"),
    ]
}

fn connect_flags() -> Vec<FlagSchema> {
    vec![
        FlagSchema::new("token")
            .with_short('t')
            .with_description("Auth token (session or API key)"),
        FlagSchema::new("query")
            .with_short('q')
            .with_description("Execute a single query and exit"),
        FlagSchema::new("user")
            .with_short('u')
            .with_description("Username for login"),
        FlagSchema::new("password")
            .with_short('p')
            .with_description("Password for login"),
    ]
}

fn auth_flags() -> Vec<FlagSchema> {
    vec![
        FlagSchema::new("bind")
            .with_short('b')
            .with_description("HTTP address of the server")
            .with_default("127.0.0.1:5000"),
        FlagSchema::new("token")
            .with_short('t')
            .with_description("Login token of an administrator (env: RED_ADMIN_TOKEN)"),
        FlagSchema::new("password")
            .with_short('p')
            .with_description("User password"),
        FlagSchema::new("role")
            .with_short('r')
            .with_description("User role")
            .with_choices(&["read", "write", "admin"]),
        FlagSchema::new("user")
            .with_short('u')
            .with_description("Username"),
    ]
}

fn admin_flags() -> Vec<FlagSchema> {
    vec![
        FlagSchema::new("bind")
            .with_short('b')
            .with_description("Server HTTP address")
            .with_default("127.0.0.1:5000"),
        FlagSchema::new("token")
            .with_short('t')
            .with_description("Admin bearer token (env: RED_ADMIN_TOKEN)"),
        FlagSchema::boolean("csv").with_description("Emit CSV for tabular admin catalog commands"),
        FlagSchema::new("limit").with_description("Max rows for list/stats/query commands"),
        FlagSchema::new("type").with_description("Filter collections by model"),
        FlagSchema::boolean("include-internal").with_description("Include internal collections"),
        FlagSchema::new("collection").with_description("Filter by collection"),
        FlagSchema::boolean("yes")
            .with_short('y')
            .with_description("Skip destructive-command confirmation"),
        FlagSchema::boolean("if-exists")
            .with_description("Suppress errors for a missing collection"),
        FlagSchema::new("limit-entries").with_description("Most entries of one cache sweep"),
        FlagSchema::new("limit-millis").with_description("Most milliseconds of one cache sweep"),
        FlagSchema::new("namespace").with_description("Cache namespace of compare-and-set"),
        FlagSchema::new("key").with_description("Cache key of compare-and-set"),
        FlagSchema::new("value").with_description("File with the new value of compare-and-set"),
        FlagSchema::new("new-version").with_description("New version of compare-and-set"),
        FlagSchema::new("expected-version")
            .with_description("Write only if the cache has this version (compare-and-set)"),
    ]
}

fn rpc_flags() -> Vec<FlagSchema> {
    vec![
        FlagSchema::boolean("stdio")
            .with_description("Speak JSON-RPC 2.0 line-delimited over stdin/stdout"),
        FlagSchema::boolean("memory").with_description("Open a database in RAM"),
        FlagSchema::boolean("temporary").with_description("Open a temporary database file"),
        FlagSchema::new("path")
            .with_short('d')
            .with_description("Persistent database file path"),
        FlagSchema::new("connect")
            .with_short('c')
            .with_description("Proxy to a remote gRPC server"),
        FlagSchema::new("token")
            .with_short('t')
            .with_description("Auth token forwarded to the remote server"),
    ]
}

fn data_target_flags(path_short: Option<char>) -> Vec<FlagSchema> {
    let path = FlagSchema::new("path").with_description("Open a local .rdb file in embedded mode");
    let path = match path_short {
        Some(short) => path.with_short(short),
        None => path,
    };
    vec![
        FlagSchema::new("bind")
            .with_short('b')
            .with_description("HTTP address of a running server"),
        path,
    ]
}

fn storage_profile_flag() -> FlagSchema {
    FlagSchema::new("storage-profile")
        .with_description("Storage deploy profile")
        .with_choices(&[
            "standalone",
            "embedded",
            "serverless",
            "primary-replica",
            "cluster",
        ])
}

fn storage_packaging_flag() -> FlagSchema {
    FlagSchema::new("storage-packaging")
        .with_description("Storage packaging contract")
        .with_choices(&["single-file", "operational-directory"])
}

fn storage_preset_flag() -> FlagSchema {
    FlagSchema::new("storage-preset")
        .with_description("Storage/deploy preset")
        .with_choices(&[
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

// ============================================================================
// Completion data helpers
// ============================================================================

/// Return domain data for completion scripts.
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
        // HTTP admission and execution knobs.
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
