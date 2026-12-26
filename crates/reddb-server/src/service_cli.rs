use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use crate::auth::store::AuthStore;
use crate::replication::ReplicationConfig;
use crate::runtime::RedDBRuntime;
use crate::service_router::{serve_tcp_router, InProcessRouterConfig};
use crate::storage::StorageProfileSelection;
pub use crate::transport::{TransportListenerFailure, TransportListenerState, TransportReadiness};
use crate::{
    GrpcServerOptions, RedDBGrpcServer, RedDBOptions, RedDBServer, ServerOptions, StorageMode,
};

mod health_check;
mod server_bootstrap;
mod starting_port;
pub use health_check::{check_health, HealthCheck};
pub use server_bootstrap::{bootstrap_server, run_server, transport_set, BootedNode};

pub const DEFAULT_ROUTER_BIND_ADDR: &str = "127.0.0.1:5050";

fn suggested_worker_count(cpus: usize) -> usize {
    match cpus {
        0 | 1 => 1,
        2 => 2,
        _ => cpus - 1,
    }
}

/// Detect available CPU cores (honoring Linux cgroup v2/v1 CPU quotas) and
/// suggest worker thread count.
pub fn detect_runtime_config() -> RuntimeConfig {
    let (effective_vcpus, _, _) = crate::utils::cgroup_cpu::resolve_effective_vcpus();
    let cpus = (effective_vcpus.ceil().max(1.0) as usize).max(1);

    // Two-core instances need both workers to avoid a single blocked query
    // serialising all engine work. Larger hosts still reserve one core.
    let suggested_workers = suggested_worker_count(cpus);

    RuntimeConfig {
        available_cpus: cpus,
        suggested_workers,
        stack_size: 8 * 1024 * 1024, // 16MB default
    }
}

#[derive(Debug, Clone)]
pub struct RuntimeConfig {
    pub available_cpus: usize,
    pub suggested_workers: usize,
    pub stack_size: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServerTransport {
    Grpc,
    Http,
    Wire,
}

impl ServerTransport {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Grpc => "gRPC",
            Self::Http => "HTTP",
            Self::Wire => "wire",
        }
    }

    pub const fn default_bind_addr(self) -> &'static str {
        match self {
            Self::Grpc => "127.0.0.1:55055",
            Self::Http => "127.0.0.1:5000",
            Self::Wire => "127.0.0.1:5050",
        }
    }
}

#[derive(Debug, Clone)]
pub struct ServerCommandConfig {
    pub path: Option<PathBuf>,
    pub router_bind_addr: Option<String>,
    pub router_bind_explicit: bool,
    pub grpc_bind_addr: Option<String>,
    pub grpc_bind_explicit: bool,
    /// TLS-encrypted gRPC bind address. Can run side-by-side with
    /// `grpc_bind_addr` (e.g. `:55055` plain + `:55555` TLS) or
    /// stand alone for TLS-only deploys. Defaults to `None`.
    pub grpc_tls_bind_addr: Option<String>,
    /// Path to PEM-encoded gRPC server certificate. Resolved through
    /// `REDDB_GRPC_TLS_CERT` (with `_FILE` companion for k8s secret
    /// mounts). When `None` and dev-mode is enabled
    /// (`RED_GRPC_TLS_DEV=1`) the server auto-generates a self-signed
    /// cert and prints its SHA-256 fingerprint to stderr.
    pub grpc_tls_cert: Option<PathBuf>,
    /// Path to PEM-encoded gRPC server private key. Same env-var
    /// pattern as `grpc_tls_cert`.
    pub grpc_tls_key: Option<PathBuf>,
    /// Optional path to a PEM bundle of trust anchors used to verify
    /// client certificates. When set, the gRPC listener requires
    /// every client to present a cert that chains to this CA — i.e.
    /// mutual TLS. When unset, one-way TLS only.
    pub grpc_tls_client_ca: Option<PathBuf>,
    pub http_bind_addr: Option<String>,
    pub http_bind_explicit: bool,
    /// HTTPS bind address. When set, the HTTP server also serves a
    /// TLS-terminated listener on this addr. Plain HTTP and HTTPS can
    /// run side by side (e.g. 5000 plain + 55555 TLS).
    pub http_tls_bind_addr: Option<String>,
    /// PEM cert for HTTPS. Reads `REDDB_HTTP_TLS_CERT` / its `_FILE`
    /// companion when not set explicitly.
    pub http_tls_cert: Option<PathBuf>,
    /// PEM key for HTTPS. Reads `REDDB_HTTP_TLS_KEY` / its `_FILE`
    /// companion when not set explicitly.
    pub http_tls_key: Option<PathBuf>,
    /// Optional PEM CA bundle. When set, the HTTPS listener requires
    /// every client to present a cert that chains to a CA in this
    /// bundle (mTLS). When unset, plain server-side TLS only.
    pub http_tls_client_ca: Option<PathBuf>,
    /// Explicit `Origin` allowlist enabling the RedWire-over-WSS upgrade
    /// endpoint (`/redwire`, ADR 0036). Empty preserves default-deny unless
    /// `REDDB_WS_ALLOWED_ORIGINS` / `RED_WS_ALLOWED_ORIGINS` is set.
    pub ws_allowed_origins: Vec<String>,
    pub wire_bind_addr: Option<String>,
    pub wire_bind_explicit: bool,
    /// TLS-encrypted wire protocol bind address
    pub wire_tls_bind_addr: Option<String>,
    /// Path to TLS cert PEM (if None + wire_tls_bind, auto-generate)
    pub wire_tls_cert: Option<PathBuf>,
    /// Path to TLS key PEM
    pub wire_tls_key: Option<PathBuf>,
    /// PostgreSQL wire protocol bind address (Phase 3.1 PG parity).
    /// When set the server accepts psql / JDBC / DBeaver clients on
    /// this port via the v3 protocol. Defaults to None (disabled).
    pub pg_bind_addr: Option<String>,
    pub create_if_missing: bool,
    pub bounded_disk_residency: bool,
    pub read_only: bool,
    pub role: String,
    pub primary_addr: Option<String>,
    pub storage_profile: StorageProfileSelection,
    /// Explicit auth enable switch from CLI/env. `--no-auth` remains
    /// the final override and forces this off at option resolution time.
    pub auth: bool,
    /// Require authenticated requests. Implies `auth = true` when set.
    pub require_auth: bool,
    pub vault: bool,
    /// Issue #663 — explicit `--no-auth` / `--dev` flag for local
    /// no-password mode. When `true`, the boot pipeline force-disables
    /// auth (`auth.enabled = false`, `auth.require_auth = false`,
    /// `auth.vault_enabled = false`) and skips
    /// `AuthStore::bootstrap_from_env`, so an explicit
    /// `REDDB_USERNAME` + `REDDB_PASSWORD` pair cannot accidentally
    /// turn anonymous access into a logged-in admin. An unmissable
    /// warning is emitted at startup. Default `false` — the existing
    /// implicit no-auth behaviour (just don't set the envs) is
    /// unchanged.
    pub no_auth: bool,
    /// Override worker thread count (None = auto-detect from CPUs)
    pub workers: Option<usize>,
    /// Telemetry config (Phase 6 logging). `None` falls back to the
    /// built-in default derived from `path` + stderr-only.
    pub telemetry: Option<crate::telemetry::TelemetryConfig>,
    /// HTTP handler-pool knobs from the CLI layer (issue #574 slice 5).
    /// Carries flag and env values; red.config and built-in defaults
    /// are applied later by [`crate::server::http_limits::resolve_http_limits`]
    /// once the runtime is open.
    pub http_limits_cli: crate::server::HttpLimitsCliInput,
    /// `red server --ui` (issue #1047, ADR 0051). When `true`, the HTTP
    /// listener also serves the pinned red-ui bundle as static assets.
    /// The bundle directory is resolved at boot from the local cache
    /// (downloading on first use, ADR 0050) unless `ui_dir` overrides it.
    pub ui: bool,
    /// Explicit bundle directory for `--ui` (`--ui-dir <DIR>`). When set,
    /// it is served as-is with no download — the seam tests and an
    /// air-gapped deploy use this. `None` resolves the pinned bundle.
    pub ui_dir: Option<PathBuf>,
    /// First-boot bootstrap settings resolved from CLI flags and, when
    /// unset here, from environment variables by the bootstrap layer.
    pub bootstrap: BootstrapConfig,
}

#[derive(Debug, Clone, Default)]
pub struct BootstrapConfig {
    pub preset: Option<String>,
    pub manifest: Option<PathBuf>,
    pub admin_username: Option<String>,
    pub admin_password: Option<String>,
    pub cloud_head_admin: Option<String>,
    pub cloud_head_admin_password: Option<String>,
    pub customer_admin: Option<String>,
    pub customer_admin_password: Option<String>,
    /// `--bootstrap-cert-out <path>` (issue #1589). When set and the
    /// first-boot self-bootstrap mints an unseal certificate, that
    /// certificate hex is written only to this file so a distroless
    /// single-machine init can
    /// read it back for the subsequent unseal via `REDDB_CERTIFICATE_FILE`
    /// without scraping machine logs. Written only on the
    /// bootstrap-creating boot; a re-boot against an existing vault does
    /// not rewrite it.
    pub cert_out: Option<PathBuf>,
}

#[derive(Debug, Clone)]
pub struct SystemdServiceConfig {
    pub service_name: String,
    pub binary_path: PathBuf,
    pub run_user: String,
    pub run_group: String,
    pub data_path: PathBuf,
    pub router_bind_addr: Option<String>,
    pub grpc_bind_addr: Option<String>,
    pub http_bind_addr: Option<String>,
    /// The file with the vault certificate. With it, the service has a vault and
    /// requires a login. The unit names the file, never its content.
    pub login_certificate_file: Option<PathBuf>,
}

impl SystemdServiceConfig {
    pub fn data_dir(&self) -> PathBuf {
        self.data_path
            .parent()
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("."))
    }

    pub fn unit_path(&self) -> PathBuf {
        PathBuf::from(format!("/etc/systemd/system/{}.service", self.service_name))
    }

    /// The commands that create the database with its first administrator, and
    /// then start the service. `None` without a login, or when the certificate
    /// file has content.
    pub fn first_start_steps(&self) -> Option<String> {
        let certificate = self.login_certificate_file.as_ref()?;
        if std::fs::metadata(certificate).is_ok_and(|file| file.len() > 0) {
            return None;
        }
        let quoted = |path: &std::path::Path| {
            format!("'{}'", path.display().to_string().replace('\'', r"'\''"))
        };
        Some(format!(
            // A failed bootstrap must not replace the file.
            "certificate=$(sudo -u {user} {red} bootstrap --path {data} --vault --username <name> --password-stdin --print-certificate) &&\n  \
             printf '%s\\n' \"$certificate\" | sudo install -D -m 0400 -o {user} -g {group} /dev/stdin {certificate}\n\
             sudo systemctl start {service}.service",
            user = self.run_user,
            group = self.run_group,
            red = quoted(&self.binary_path),
            data = quoted(&self.data_path),
            certificate = quoted(certificate),
            service = self.service_name,
        ))
    }
}

/// Build a sane default `TelemetryConfig` from a server path when the
/// caller didn't set one explicitly. Writes rotating logs into the
/// parent directory of the DB file (or `./logs` for in-memory /
/// pathless runs). Level defaults to `info`, pretty stderr format.
pub fn default_telemetry_for_path(
    path: Option<&std::path::Path>,
) -> crate::telemetry::TelemetryConfig {
    let log_dir = match path {
        Some(p) => p
            .parent()
            .map(|parent| parent.join("logs"))
            .or_else(|| Some(std::path::PathBuf::from("./logs"))),
        None => None, // in-memory — no file, stderr-only
    };
    crate::telemetry::TelemetryConfig {
        log_dir,
        file_prefix: "reddb.log".to_string(),
        level_filter: std::env::var("RUST_LOG").unwrap_or_else(|_| "info".to_string()),
        format: if std::io::IsTerminal::is_terminal(&std::io::stderr()) {
            crate::telemetry::LogFormat::Pretty
        } else {
            crate::telemetry::LogFormat::Json
        },
        rotation_keep_days: 14,
        service_name: "reddb",
        // Implicit defaults — no CLI flag has claimed these values yet.
        level_explicit: false,
        format_explicit: false,
        rotation_keep_days_explicit: false,
        file_prefix_explicit: false,
        log_dir_explicit: false,
        log_file_disabled: false,
    }
}

/// Metadata key used to thread the parsed backup config from
/// `to_db_options` down to runner threads. The runner reads it back
/// (via `runner_backup_intervals`) to spawn the periodic checkpointer
/// and WAL-flush tasks. Threading through `metadata` avoids extending
/// `RedDBOptions` with a public field that has no meaning for
/// library consumers.
const BACKUP_INTERVAL_META_CHECKPOINT: &str = "red.boot.backup.checkpoint_interval_secs";
const BACKUP_INTERVAL_META_WAL_FLUSH: &str = "red.boot.backup.wal_flush_interval_secs";
const BACKUP_KIND_META: &str = "red.boot.backup.backend_kind";
/// Issue #519 — threaded through `metadata` like the existing interval
/// values. `0` (default) means "feature disabled" and the runner skips
/// the lag-monitor wiring entirely.
const BACKUP_PAUSE_ON_LAG_META: &str = "red.boot.backup.pause_on_lag_secs";

use crate::api::{NO_AUTH_META, REMOTE_BACKEND_PROBLEM_META};

/// Loud, unmissable warning printed when the operator opts into
/// anonymous access via `--no-auth` / `--dev`. Goes to stderr (always
/// visible at startup) **and** the tracing layer (captured by file
/// logs once telemetry is wired).
const NO_AUTH_WARNING: &str =
    "⚠ auth disabled (--no-auth) — anonymous access, do NOT use in production";

const LOGIN_NO_LONGER_REQUIRED_WARNING: &str =
    "This database was set up with a login, but login isn't required now. Start with `--vault --require-auth` to require it.";
const ADMIN_NOT_CREATED_WARNING: &str =
    "REDDB_USERNAME and REDDB_PASSWORD have no effect, because this database was started before without an administrator; create one with POST /auth/bootstrap";

const OPTIONAL_LOGIN_WARNING: &str =
    "login is on but not required, so anyone who can reach this server can use every table without logging in, and only row policies and tenancy limit them; start it with --require-auth (or REDDB_REQUIRE_AUTH=true) if the data is private";

/// Keep a writable server's transient files and audit log on its data
/// volume. The library defaults put both in the system temp dir: embedded
/// single-file mode keeps the `.rdb` free of siblings (#1375), which for a
/// server meant an unbounded audit log in a container's small `/tmp`.
fn apply_server_volume_paths(options: &mut RedDBOptions) {
    let Some(data_path) = options.data_path.clone() else {
        return;
    };
    if options.read_only
        || options
            .metadata
            .contains_key(crate::api::EPHEMERAL_RUNTIME_METADATA_KEY)
    {
        return;
    }
    options.scratch_dir = Some(reddb_file::host::server_scratch_dir_for(&data_path));
    let embedded_single_file = options.storage_profile.deploy_profile
        == crate::storage::DeployProfile::Embedded
        && options.storage_profile.packaging == crate::storage::StoragePackaging::SingleFile;
    if embedded_single_file && options.layout_overrides.logs.audit_log.is_none() {
        options.layout_overrides.logs.audit_log = Some(
            crate::storage::layout::LogDestination::File(reddb_file::layout::audit_log_path_in(
                &reddb_file::layout::support_dir_for(&data_path),
            )),
        );
    }
}

/// Earlier versions kept a server's audit log under the system temp dir.
/// Name what is left there so an operator can move it next to the new log.
fn warn_legacy_temp_audit_logs(options: &RedDBOptions) {
    let legacy = reddb_file::host::temp_dir().join("reddb-embedded-runtime");
    let Ok(entries) = std::fs::read_dir(&legacy) else {
        return;
    };
    let current = options.data_path.as_deref().map(|path| {
        reddb_file::layout::audit_log_path_in(&reddb_file::layout::support_dir_for(path))
    });
    for entry in entries.flatten() {
        if entry
            .file_name()
            .to_str()
            .is_some_and(|name| name.starts_with("audit-"))
        {
            tracing::warn!(
                target: "reddb::audit",
                legacy = %entry.path().display(),
                current = ?current,
                "audit log from an earlier version found in the system temp dir; this server now writes it on the data volume; archive and remove the old directory"
            );
        }
    }
}

impl ServerCommandConfig {
    fn to_db_options(&self) -> Result<RedDBOptions, String> {
        let mut options = match &self.path {
            Some(path) => RedDBOptions::persistent(path),
            None => RedDBOptions::in_memory(),
        };

        options.mode = StorageMode::Persistent;
        // `--no-create-if-missing` / `REDDB_NO_CREATE_IF_MISSING=true`: the
        // data must already exist. No later step (first-boot self-bootstrap,
        // preset, vault) may flip this back on.
        let create_if_missing = self.create_if_missing && !env_truthy("REDDB_NO_CREATE_IF_MISSING");
        options.create_if_missing = create_if_missing;
        options.bounded_disk_residency = self.bounded_disk_residency;
        // PLAN.md Phase 4.3 — read_only resolution priority:
        //   1. CLI flag (`--readonly`) — explicit operator intent.
        //   2. `RED_READONLY=true` env — orchestrator override.
        //   3. Persisted `<data>/.runtime-state.json` from a prior
        //      `POST /admin/readonly` — survives restart.
        //   4. Default `false`.
        options.read_only = self.read_only
            || env_nonempty("RED_READONLY")
                .or_else(|| env_nonempty("REDDB_READONLY"))
                .map(|v| matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on"))
                .unwrap_or(false)
            || self.path.as_ref().is_some_and(|data_path| {
                crate::server::handlers_admin::load_runtime_readonly(std::path::Path::new(
                    data_path,
                ))
                .unwrap_or(false)
            });

        let replication_term = replication_term_from_env()?;
        let replication_quorum = replication_quorum_from_env()?;
        let replication_region = replication_region_from_env();
        let mut replication = match self.role.as_str() {
            "primary" => ReplicationConfig::primary(),
            "replica" => {
                let primary_addr = self
                    .primary_addr
                    .clone()
                    .unwrap_or_else(|| "http://127.0.0.1:55055".to_string());
                // Public-mutation rejection on replicas is enforced by
                // `WriteGate` at the runtime/RPC boundary (PLAN.md W1).
                // Leaving `options.read_only = false` keeps the pager
                // writable so the internal logical-WAL apply path can
                // ingest records from the primary; WriteGate ensures no
                // client request reaches storage.
                ReplicationConfig::replica(primary_addr)
            }
            _ => ReplicationConfig::standalone(),
        }
        .with_term(replication_term)
        .with_quorum(replication_quorum);
        if let Some(region) = replication_region {
            replication = replication.with_region(region);
        }
        options.replication = replication;
        options.storage_profile = self.storage_profile.validate()?;

        let no_auth = self.no_auth || env_truthy("REDDB_NO_AUTH") || env_truthy("REDDB_DEV");
        let preset = self.bootstrap.resolved_preset_for_options()?;
        if !no_auth {
            // Also the one that another setting overrides.
            for name in [BOOTSTRAP_PRESET_ENV, PRESET_ENV] {
                env_nonempty(name).map_or(Ok(()), |preset| check_preset(&preset))?;
            }
            check_preset(&preset)?;
        }
        let preset_requires_auth = preset_requires_login(&preset);

        if self.auth || env_truthy("REDDB_AUTH") || preset_requires_auth {
            options.auth.enabled = true;
        }
        if self.require_auth || env_truthy("REDDB_REQUIRE_AUTH") || preset_requires_auth {
            options.auth.enabled = true;
            options.auth.require_auth = true;
        }
        if self.vault || env_truthy("REDDB_VAULT") || preset_requires_auth {
            options.auth.vault_enabled = true;
        }

        // Issue #663 — `--no-auth` / `--dev` is the last word on auth
        // for this boot: force every auth knob off, regardless of any
        // env-derived config (`--vault`, `REDDB_USERNAME`/`PASSWORD`,
        // OAuth, cert) the operator may also have
        // set. We *also* stamp [`NO_AUTH_META`] so the auth-store
        // builder downstream knows to skip `bootstrap_from_env`
        // (which would otherwise auto-create an admin from
        // `REDDB_USERNAME`/`REDDB_PASSWORD` even with auth disabled,
        // a footgun for the local-dev workflow this flag exists to
        // support).
        if no_auth {
            options.auth.enabled = false;
            options.auth.require_auth = false;
            options.auth.vault_enabled = false;
            options
                .metadata
                .insert(NO_AUTH_META.to_string(), "true".to_string());
        }

        // Issue #652 — Control Event Ledger Compliance Mode.
        // `REDDB_COMPLIANCE_MODE=true|1|yes|on` makes the producer
        // slices (652b/c/d) fail-closed on ledger persistence
        // failures. Default `false` — log-and-continue on emit error.
        if let Some(raw) = env_nonempty("REDDB_COMPLIANCE_MODE") {
            options.control_events.compliance_mode = matches!(
                raw.to_ascii_lowercase().as_str(),
                "1" | "true" | "yes" | "on"
            );
        }
        if preset == PRESET_REGULATED {
            options.control_events.compliance_mode = true;
            options.query_audit = crate::runtime::query_audit::QueryAuditConfig::regulated();
        }

        // Issue #517 — canonical `REDDB_BACKUP_*` contract takes
        // precedence. On Err, surface the partial-config message so
        // boot exits non-zero with a clear operator message. On
        // Ok(None), fall through to the legacy backend-from-env path.
        let backend = match crate::backup_bootstrap::from_env(|k| std::env::var(k).ok()) {
            Err(msg) => {
                return Err(format!("backup bootstrap: {msg}"));
            }
            Ok(Some(cfg)) => {
                apply_backup_config(&mut options, &cfg);
                "s3".to_string()
            }
            Ok(None) => {
                configure_remote_backend_from_env(&mut options);
                remote_backend_name()
            }
        };
        if options.remote_backend.is_none() && !matches!(backend.as_str(), "none" | "") {
            options.metadata.insert(
                REMOTE_BACKEND_PROBLEM_META.to_string(),
                remote_backend_problem(&backend),
            );
        }

        // A remote backend can be lease-only. Only explicit backup-task
        // configuration turns on the managed-backup storage constraint.
        if options
            .metadata
            .contains_key(BACKUP_INTERVAL_META_CHECKPOINT)
        {
            let mut selection = options.storage_profile;
            selection.managed_backup = true;
            options.storage_profile = selection.validate()?;
        }

        // Resolve remote backends before choosing storage. A lease-only
        // backend also precludes automatic paging, but the vault still needs a pager.
        let bootstrap_intent_present = !matches!(
            self.bootstrap.auth_bootstrap_input(),
            crate::cluster::AuthBootstrapInput::None
        );
        let path_absent = self.path.as_ref().is_some_and(|path| !path.exists());
        let embedded_single_file = options.storage_profile.deploy_profile
            == crate::storage::DeployProfile::Embedded
            && options.storage_profile.packaging == crate::storage::StoragePackaging::SingleFile;
        if options.auth.vault_enabled && path_absent && embedded_single_file && create_if_missing {
            if !bootstrap_intent_present && options.supports_disk_residency() {
                return Err("vault requires a paged database with an existing vault or explicit bootstrap credentials".into());
            }
            if bootstrap_intent_present {
                // Explicit disk residency already creates a native pager. Keep its
                // single-file selection instead of routing it through the legacy
                // snapshot factory's operational-directory bootstrap workaround.
                if !(options.bounded_disk_residency
                    || (options.automatic_disk_residency && options.supports_disk_residency()))
                {
                    options.storage_profile.packaging =
                        crate::storage::StoragePackaging::OperationalDirectory;
                }
                tracing::info!(
                    target: "reddb::bootstrap",
                    "first-boot self-bootstrap: creating paged vault in place for a fresh database with a bootstrap intent"
                );
            }
        }

        apply_server_volume_paths(&mut options);

        Ok(options)
    }

    pub fn enabled_transports(&self) -> Vec<ServerTransport> {
        let mut transports = Vec::with_capacity(3);
        if self.router_bind_addr.is_some() || self.grpc_bind_addr.is_some() {
            transports.push(ServerTransport::Grpc);
        }
        if self.router_bind_addr.is_some() || self.http_bind_addr.is_some() {
            transports.push(ServerTransport::Http);
        }
        if self.router_bind_addr.is_some() || self.wire_bind_addr.is_some() {
            transports.push(ServerTransport::Wire);
        }
        transports
    }
}

/// Read an env var, treating empty / whitespace-only as `None`.
/// Honors the `<NAME>_FILE` convention. Re-exports the shared
/// `crate::utils::env_with_file_fallback` helper so call sites in
/// this module can keep their short local name.
/// A non-empty env value, also honouring the `<NAME>_FILE` companion for
/// mounted secrets. Reads the file on demand instead of copying its
/// contents into the process environment, so the secret never appears in
/// `/proc/<pid>/environ` or in a child's inherited env.
fn env_nonempty(name: &str) -> Option<String> {
    if let Some(value) = crate::utils::env_with_file_fallback(name) {
        let trimmed = value.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_string());
        }
        return None;
    }
    env_nonempty_plain(name)
}

fn env_nonempty_plain(name: &str) -> Option<String> {
    crate::utils::env_with_file_fallback(name)
}

fn env_truthy(name: &str) -> bool {
    env_nonempty(name)
        .map(|v| matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on"))
        .unwrap_or(false)
}

fn replication_term_from_env() -> Result<u64, String> {
    let raw =
        env_nonempty("RED_REPLICATION_TERM").or_else(|| env_nonempty("REDDB_REPLICATION_TERM"));
    parse_replication_term(raw.as_deref())
}

fn parse_replication_term(raw: Option<&str>) -> Result<u64, String> {
    let Some(raw) = raw else {
        return Ok(crate::replication::DEFAULT_REPLICATION_TERM);
    };
    raw.parse::<u64>()
        .ok()
        .filter(|term| *term > 0)
        .ok_or_else(|| format!("RED_REPLICATION_TERM must be a positive integer, got `{raw}`"))
}

fn replication_region_from_env() -> Option<String> {
    env_nonempty("RED_REPLICATION_REGION").or_else(|| env_nonempty("REDDB_REPLICATION_REGION"))
}

fn replication_quorum_from_env() -> Result<crate::replication::QuorumConfig, String> {
    let mode = env_nonempty("RED_REPLICATION_QUORUM_MODE")
        .or_else(|| env_nonempty("REDDB_REPLICATION_QUORUM_MODE"));
    let min_replicas = env_nonempty("RED_REPLICATION_QUORUM_MIN_REPLICAS")
        .or_else(|| env_nonempty("REDDB_REPLICATION_QUORUM_MIN_REPLICAS"));
    let regions = env_nonempty("RED_REPLICATION_QUORUM_REGIONS")
        .or_else(|| env_nonempty("REDDB_REPLICATION_QUORUM_REGIONS"));
    let timeout_ms = env_nonempty("RED_REPLICATION_QUORUM_TIMEOUT_MS")
        .or_else(|| env_nonempty("REDDB_REPLICATION_QUORUM_TIMEOUT_MS"));
    parse_replication_quorum(
        mode.as_deref(),
        min_replicas.as_deref(),
        regions.as_deref(),
        timeout_ms.as_deref(),
    )
}

fn parse_replication_quorum(
    mode: Option<&str>,
    min_replicas: Option<&str>,
    regions: Option<&str>,
    timeout_ms: Option<&str>,
) -> Result<crate::replication::QuorumConfig, String> {
    use crate::replication::QuorumConfig;

    let mut config = match mode.map(|m| m.trim().to_ascii_lowercase()).as_deref() {
        None | Some("async") => QuorumConfig::async_commit(),
        Some("sync") => {
            let n = match min_replicas {
                Some(raw) => raw
                    .trim()
                    .parse::<usize>()
                    .ok()
                    .filter(|n| *n > 0)
                    .ok_or_else(|| {
                        format!(
                            "RED_REPLICATION_QUORUM_MIN_REPLICAS must be a positive integer, got `{raw}`"
                        )
                    })?,
                None => 1,
            };
            QuorumConfig::sync(n)
        }
        Some("regions") => {
            let parsed: Vec<String> = regions
                .unwrap_or("")
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned)
                .collect();
            if parsed.is_empty() {
                return Err(
                    "RED_REPLICATION_QUORUM_REGIONS must list at least one region when RED_REPLICATION_QUORUM_MODE=regions"
                        .to_string(),
                );
            }
            QuorumConfig::regions(parsed)
        }
        Some(other) => {
            return Err(format!(
                "RED_REPLICATION_QUORUM_MODE must be `async`, `sync`, or `regions`, got `{other}`"
            ));
        }
    };
    if let Some(raw_timeout) = timeout_ms {
        let ms = raw_timeout.trim().parse::<u64>().map_err(|_| {
            format!(
                "RED_REPLICATION_QUORUM_TIMEOUT_MS must be an unsigned integer, got `{raw_timeout}`"
            )
        })?;
        if ms == 0 {
            config = config.without_timeout();
        } else {
            config = config.with_timeout(std::time::Duration::from_millis(ms));
        }
    }
    Ok(config)
}

impl BootstrapConfig {
    fn resolved_preset(&self) -> String {
        self.preset
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .or_else(|| env_nonempty(BOOTSTRAP_PRESET_ENV).or_else(|| env_nonempty(PRESET_ENV)))
            .unwrap_or_else(|| PRESET_SIMPLE.to_string())
    }

    fn resolved_preset_for_options(&self) -> Result<String, String> {
        if let Some(path) = self.selected_manifest() {
            if let Some(manifest_bootstrap) =
                crate::cli::bootstrap_manifest::bootstrap_config_from_manifest_file(&path)?
            {
                return Ok(manifest_bootstrap.resolved_preset());
            }
        }
        Ok(self.resolved_preset())
    }

    fn selected_manifest(&self) -> Option<PathBuf> {
        self.manifest.clone().or_else(|| {
            env_nonempty(crate::cli::bootstrap_manifest::MANIFEST_ENV).map(PathBuf::from)
        })
    }

    /// Resolve the `--bootstrap-cert-out` target (issue #1589): the CLI
    /// flag wins, else the `REDDB_BOOTSTRAP_CERT_OUT` env (with its
    /// `_FILE` companion) — matching the flag/env pattern used by the
    /// other bootstrap inputs.
    fn selected_cert_out(&self) -> Option<PathBuf> {
        self.cert_out
            .clone()
            .or_else(|| env_nonempty(BOOTSTRAP_CERT_OUT_ENV).map(PathBuf::from))
    }

    /// Classify the auth bootstrap this config would perform, for the
    /// cluster bootstrap authority seam (ADR 0058). A manifest wins over
    /// preset/credential env because it is the broadest authority input.
    fn auth_bootstrap_input(&self) -> crate::cluster::AuthBootstrapInput {
        use crate::cluster::AuthBootstrapInput;
        if self.selected_manifest().is_some() {
            return AuthBootstrapInput::Manifest;
        }
        let preset = self.resolved_preset();
        let preset_creates_auth = matches!(
            preset.as_str(),
            PRESET_PRODUCTION | PRESET_CLOUD | PRESET_REGULATED
        );
        // Even the `simple` preset auto-creates an admin when
        // `REDDB_USERNAME` + `REDDB_PASSWORD` are present (see
        // `AuthStore::bootstrap_from_env`), so treat credential env as
        // auth bootstrap input too.
        let credentials_present =
            self.production_username().is_some() && self.production_password().is_some();
        if preset_creates_auth || credentials_present {
            AuthBootstrapInput::Env
        } else {
            AuthBootstrapInput::None
        }
    }

    fn explicit_value(value: &Option<String>) -> Option<String> {
        value
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
    }

    fn value_or_env(value: &Option<String>, env: &str) -> Option<String> {
        Self::explicit_value(value).or_else(|| env_nonempty(env))
    }

    /// Without the environment, so for a manifest: does the manifest name one?
    fn names_admin(&self) -> bool {
        self.admin_username.is_some()
            || self.cloud_head_admin.is_some()
            || self.customer_admin.is_some()
    }

    fn production_username(&self) -> Option<String> {
        Self::value_or_env(&self.admin_username, "REDDB_USERNAME")
    }

    fn production_password(&self) -> Option<String> {
        Self::value_or_env(&self.admin_password, "REDDB_PASSWORD")
    }

    fn cloud_head_username(&self) -> Option<String> {
        Self::explicit_value(&self.cloud_head_admin)
            .or_else(|| Self::explicit_value(&self.admin_username))
            .or_else(|| env_nonempty("REDDB_CLOUD_HEAD_ADMIN"))
            .or_else(|| env_nonempty("REDDB_USERNAME"))
    }

    fn cloud_head_password(&self) -> Option<String> {
        Self::explicit_value(&self.cloud_head_admin_password)
            .or_else(|| Self::explicit_value(&self.admin_password))
            .or_else(|| env_nonempty("REDDB_CLOUD_HEAD_ADMIN_PASSWORD"))
            .or_else(|| env_nonempty("REDDB_PASSWORD"))
    }

    fn customer_username(&self) -> Option<String> {
        Self::value_or_env(&self.customer_admin, "REDDB_CUSTOMER_ADMIN")
    }

    fn customer_password(&self) -> Option<String> {
        Self::value_or_env(
            &self.customer_admin_password,
            "REDDB_CUSTOMER_ADMIN_PASSWORD",
        )
    }
}

/// Apply a parsed [`BackupConfig`] to `options`. Wires the S3
/// backend via `with_remote_backend` + `with_atomic_remote_backend`
/// when the `backend-s3` feature is on, stashes intervals + backend
/// kind in `metadata` so the runner can spawn the periodic tasks,
/// and emits the startup INFO log required by #517.
fn apply_backup_config(options: &mut RedDBOptions, cfg: &crate::backup_bootstrap::BackupConfig) {
    let endpoint_host = endpoint_host(&cfg.endpoint);

    options.metadata.insert(
        BACKUP_INTERVAL_META_CHECKPOINT.to_string(),
        cfg.checkpoint_interval_secs.to_string(),
    );
    options.metadata.insert(
        BACKUP_INTERVAL_META_WAL_FLUSH.to_string(),
        cfg.wal_flush_interval_secs.to_string(),
    );
    options
        .metadata
        .insert(BACKUP_KIND_META.to_string(), "s3".to_string());
    options.metadata.insert(
        BACKUP_PAUSE_ON_LAG_META.to_string(),
        cfg.pause_on_lag_secs.to_string(),
    );

    #[cfg(feature = "backend-s3")]
    {
        let s3_cfg = crate::storage::backend::S3Config {
            endpoint: cfg.endpoint.clone(),
            bucket: cfg.bucket.clone(),
            key_prefix: cfg.prefix.clone(),
            access_key: cfg.access_key_id.clone(),
            secret_key: cfg.secret_access_key.clone(),
            region: cfg.region.clone(),
            path_style: true,
        };
        let mut backend = crate::storage::backend::S3Backend::new(s3_cfg);
        if let Some(path) = &cfg.credentials_file {
            backend = backend.with_credentials_file(path);
        }
        let backend = Arc::new(backend);
        options.remote_backend = Some(backend.clone());
        options.remote_backend_atomic = Some(backend);
        // Use the operator-supplied prefix as the snapshot key root.
        // The existing helpers (`default_snapshot_prefix`,
        // `default_wal_archive_prefix`) derive sub-prefixes from the
        // parent of `remote_key`.
        let trimmed = cfg.prefix.trim_end_matches('/');
        options.remote_key = Some(reddb_file::remote_database_key(trimmed));

        tracing::info!(
            backend = "s3",
            endpoint = %endpoint_host,
            bucket = %cfg.bucket,
            prefix = %cfg.prefix,
            checkpoint_interval_secs = cfg.checkpoint_interval_secs,
            wal_flush_interval_secs = cfg.wal_flush_interval_secs,
            "backup backend configured from REDDB_BACKUP_* env"
        );
    }

    #[cfg(not(feature = "backend-s3"))]
    {
        tracing::warn!(
            backend = "s3",
            endpoint = %endpoint_host,
            bucket = %cfg.bucket,
            prefix = %cfg.prefix,
            "REDDB_BACKUP_S3_* configured but binary built without `backend-s3` feature; \
             backend wiring skipped (archiver/checkpointer also disabled)"
        );
    }
}

fn endpoint_host(endpoint: &str) -> &str {
    let after_scheme = endpoint
        .split_once("://")
        .map(|(_, r)| r)
        .unwrap_or(endpoint);
    after_scheme.split('/').next().unwrap_or(after_scheme)
}

/// If `options` carry backup-task intervals threaded in via
/// [`apply_backup_config`], spawn periodic checkpointer + WAL-flush
/// tasks against `runtime`. Returns a `BackupTasksHandle` that
/// stops the tasks when dropped; runners keep it alive for the
/// server lifetime.
fn spawn_backup_tasks_if_configured(
    options: &RedDBOptions,
    runtime: &RedDBRuntime,
) -> Option<BackupTasksHandle> {
    let checkpoint_secs: u64 = options
        .metadata
        .get(BACKUP_INTERVAL_META_CHECKPOINT)?
        .parse()
        .ok()?;
    let wal_secs: u64 = options
        .metadata
        .get(BACKUP_INTERVAL_META_WAL_FLUSH)?
        .parse()
        .ok()?;
    // Issue #519 — opt-in graceful read-only when remote archive lag
    // exceeds the threshold. `0` (default) keeps legacy behaviour.
    let pause_on_lag_secs: u64 = options
        .metadata
        .get(BACKUP_PAUSE_ON_LAG_META)
        .and_then(|raw| raw.parse().ok())
        .unwrap_or(0);
    options.remote_backend.as_ref()?;

    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));

    // Stamp the gate with the threshold + a "now" baseline so the
    // first auto-pause can only fire after `pause_on_lag_secs` of
    // archive silence. The poller below re-evaluates on the same
    // clock the archive-task wrapper uses.
    if pause_on_lag_secs > 0 {
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        runtime
            .write_gate()
            .configure_archive_lag_pause(pause_on_lag_secs, now_ms);
        tracing::info!(
            pause_on_lag_secs,
            "archive-lag pause enabled — engine will transition to read-only after threshold seconds of archiver silence"
        );
    }

    let checkpoint_handle = {
        let stop = Arc::clone(&stop);
        let runtime = runtime.clone();
        let interval = Duration::from_secs(checkpoint_secs);
        thread::Builder::new()
            .name("red-checkpointer".into())
            .stack_size(crate::utils::BACKGROUND_THREAD_STACK_BYTES)
            .spawn(move || {
                if runtime.auto_tuning_plan().bg_maintenance_low_priority {
                    let _ = crate::utils::apply_background_thread_priority();
                }
                periodic_loop(stop, interval, move || {
                    if let Err(err) = runtime.checkpoint() {
                        tracing::warn!(error = %err, "periodic checkpoint failed");
                    }
                })
            })
            .ok()
    };

    let archiver_handle = {
        let stop = Arc::clone(&stop);
        let runtime = runtime.clone();
        let interval = Duration::from_secs(wal_secs);
        let lag_enabled = pause_on_lag_secs > 0;
        thread::Builder::new()
            .name("red-wal-archiver".into())
            .stack_size(crate::utils::BACKGROUND_THREAD_STACK_BYTES)
            .spawn(move || {
                if runtime.auto_tuning_plan().bg_maintenance_low_priority {
                    let _ = crate::utils::apply_background_thread_priority();
                }
                periodic_loop(stop, interval, move || match runtime.trigger_backup() {
                    Ok(_) if lag_enabled => {
                        let now_ms = std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .map(|d| d.as_millis() as u64)
                            .unwrap_or(0);
                        runtime.write_gate().record_archive_success(now_ms);
                        // Same-tick re-evaluation: catching up while
                        // already auto-paused must auto-resume without
                        // waiting for the poller's cadence.
                        runtime.write_gate().evaluate_archive_lag(now_ms);
                    }
                    Ok(_) => {}
                    Err(err) => {
                        tracing::warn!(error = %err, "periodic WAL archive/backup failed");
                    }
                })
            })
            .ok()
    };

    // Issue #519 — lag poller. Wakes on a short cadence so a frozen
    // archiver (the worst case) still flips the gate within ~5s of
    // crossing the threshold, instead of waiting up to a full
    // `wal_secs` for the next archive attempt that may never come.
    let lag_monitor_handle = if pause_on_lag_secs > 0 {
        let stop = Arc::clone(&stop);
        let runtime = runtime.clone();
        // 5s is short enough that the threshold is honoured tightly
        // and long enough that the atomic loads stay invisible at the
        // process level.
        let interval = Duration::from_secs(5);
        thread::Builder::new()
            .name("red-archive-lag-monitor".into())
            .spawn(move || {
                periodic_loop(stop, interval, move || {
                    let now_ms = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map(|d| d.as_millis() as u64)
                        .unwrap_or(0);
                    let was_paused = runtime.write_gate().is_auto_paused();
                    let now_paused = runtime.write_gate().evaluate_archive_lag(now_ms);
                    if now_paused && !was_paused {
                        tracing::warn!(
                            pause_on_lag_secs,
                            last_archive_at_ms = runtime.write_gate().last_archive_at_ms(),
                            "WAL archive lag exceeded threshold — entering graceful read-only mode (issue #519)"
                        );
                    } else if !now_paused && was_paused {
                        tracing::info!(
                            "WAL archive caught up — exiting graceful read-only mode (issue #519)"
                        );
                    }
                })
            })
            .ok()
    } else {
        None
    };

    tracing::info!(
        checkpoint_interval_secs = checkpoint_secs,
        wal_flush_interval_secs = wal_secs,
        "backup tasks spawned (checkpointer + WAL archiver)"
    );

    Some(BackupTasksHandle {
        stop,
        _checkpoint_handle: checkpoint_handle,
        _archiver_handle: archiver_handle,
        _lag_monitor_handle: lag_monitor_handle,
    })
}

/// Shutdown handle for the periodic checkpointer + archiver tasks.
/// Drop signals both loops to exit on their next wake.
pub struct BackupTasksHandle {
    stop: Arc<std::sync::atomic::AtomicBool>,
    _checkpoint_handle: Option<thread::JoinHandle<()>>,
    _archiver_handle: Option<thread::JoinHandle<()>>,
    /// Issue #519 — periodic archive-lag poller, only spawned when
    /// `REDDB_BACKUP_PAUSE_ON_LAG_SECS > 0`.
    _lag_monitor_handle: Option<thread::JoinHandle<()>>,
}

impl Drop for BackupTasksHandle {
    fn drop(&mut self) {
        self.stop.store(true, std::sync::atomic::Ordering::Release);
    }
}

fn periodic_loop<F: FnMut()>(
    stop: Arc<std::sync::atomic::AtomicBool>,
    interval: Duration,
    mut tick: F,
) {
    // Wake on a short cadence so shutdown is responsive even when the
    // operator-configured interval is large (e.g. 1h checkpoint).
    let wake = Duration::from_secs(1);
    let mut elapsed = Duration::ZERO;
    while !stop.load(std::sync::atomic::Ordering::Acquire) {
        thread::sleep(wake);
        elapsed += wake;
        if elapsed >= interval {
            tick();
            elapsed = Duration::ZERO;
        }
    }
}

fn remote_backend_name() -> String {
    env_nonempty("RED_BACKEND")
        .or_else(|| env_nonempty("REDDB_REMOTE_BACKEND"))
        .unwrap_or_else(|| "none".to_string())
        .to_ascii_lowercase()
}

/// Explain why `backend` was named in the environment but not set up.
fn remote_backend_problem(backend: &str) -> String {
    let reason = match backend {
        "s3" | "minio" | "r2" if cfg!(not(feature = "backend-s3")) => {
            "this build has no S3 support (Cargo feature `backend-s3`)"
        }
        "s3" | "minio" | "r2" => {
            "RED_S3_ENDPOINT, RED_S3_BUCKET, RED_S3_ACCESS_KEY and RED_S3_SECRET_KEY are required"
        }
        "nfs" | "efs" => "RED_NFS_PATH or RED_REMOTE_KEY is required",
        "fs" | "local" => "RED_FS_PATH or RED_REMOTE_KEY is required",
        "http" => "RED_HTTP_BACKEND_URL is required",
        _ => "the supported values are s3, nfs, fs, http and none",
    };
    format!("the remote store `{backend}` can't be used: {reason}")
}

fn configure_remote_backend_from_env(options: &mut RedDBOptions) {
    // PLAN.md (cloud-agnostic) — prefer the new spelling
    // `RED_BACKEND`; accept the legacy `REDDB_REMOTE_BACKEND` for
    // existing dev installs. `none` (default) means standalone — no
    // remote backend, valid for development and on-prem without
    // remote.
    let backend = remote_backend_name();

    match backend.as_str() {
        // Universal S3-compatible — covers AWS, R2, MinIO, Ceph,
        // GCS-interop, B2, DO Spaces, Wasabi, Garage, SeaweedFS,
        // IDrive, Storj. The `path_style` toggle in S3Config picks
        // the right addressing for self-hosted vs hosted.
        "s3" | "minio" | "r2" => {
            #[cfg(feature = "backend-s3")]
            {
                if let Some(config) = s3_config_from_env() {
                    let remote_key = env_nonempty("RED_REMOTE_KEY")
                        .or_else(|| env_nonempty("REDDB_REMOTE_KEY"))
                        .unwrap_or_else(|| reddb_file::remote_database_key("clusters/dev"));
                    let backend = Arc::new(crate::storage::backend::S3Backend::new(config));
                    options.remote_backend = Some(backend.clone());
                    options.remote_backend_atomic = Some(backend);
                    options.remote_key = Some(remote_key);
                }
            }
            #[cfg(not(feature = "backend-s3"))]
            {
                tracing::warn!(
                    backend = %backend,
                    "RED_BACKEND={backend} requested but binary was built without `backend-s3` feature"
                );
            }
        }
        // Shared-network-filesystem backend (NFSv3/v4, AWS EFS, GCP Filestore,
        // Azure Files, CephFS) using atomic `O_CREAT | O_EXCL` lockfile CAS so
        // serverless leases and generation publishes stay split-brain-free even
        // on `nolock` NFS mounts.
        "nfs" | "efs" => {
            let base_path = env_nonempty("RED_NFS_PATH")
                .or_else(|| env_nonempty("REDDB_NFS_PATH"))
                .or_else(|| env_nonempty("RED_FS_PATH"))
                .or_else(|| env_nonempty("REDDB_FS_PATH"));
            let remote_key = match (
                base_path,
                env_nonempty("RED_REMOTE_KEY").or_else(|| env_nonempty("REDDB_REMOTE_KEY")),
            ) {
                (Some(base), Some(rel)) => Some(format!(
                    "{}/{}",
                    base.trim_end_matches('/'),
                    rel.trim_start_matches('/')
                )),
                (Some(base), None) => Some(reddb_file::remote_database_key(&format!(
                    "{}/clusters/dev",
                    base.trim_end_matches('/')
                ))),
                (None, Some(rel)) => Some(rel),
                (None, None) => None,
            };
            if let Some(key) = remote_key {
                let backend = Arc::new(crate::storage::backend::NfsBackend);
                options.remote_backend = Some(backend.clone());
                options.remote_backend_atomic = Some(backend);
                options.remote_key = Some(key);
            }
        }
        // Local filesystem backend (`fs` / `local`).
        "fs" | "local" => {
            let base_path = env_nonempty("RED_FS_PATH").or_else(|| env_nonempty("REDDB_FS_PATH"));
            let remote_key = match (
                base_path,
                env_nonempty("RED_REMOTE_KEY").or_else(|| env_nonempty("REDDB_REMOTE_KEY")),
            ) {
                (Some(base), Some(rel)) => Some(format!(
                    "{}/{}",
                    base.trim_end_matches('/'),
                    rel.trim_start_matches('/')
                )),
                (Some(base), None) => Some(reddb_file::remote_database_key(&format!(
                    "{}/clusters/dev",
                    base.trim_end_matches('/')
                ))),
                (None, Some(rel)) => Some(rel),
                (None, None) => None,
            };
            if let Some(key) = remote_key {
                let backend = Arc::new(crate::storage::backend::LocalBackend);
                options.remote_backend = Some(backend.clone());
                options.remote_backend_atomic = Some(backend);
                options.remote_key = Some(key);
            }
        }
        // Generic HTTP backend (PLAN.md Phase 2.3). Maximum
        // portability: any service exposing PUT/GET/DELETE serves
        // as a backup target. Optional auth via *_FILE secret
        // path keeps the token out of the env.
        "http" => {
            let base_url = match env_nonempty("RED_HTTP_BACKEND_URL")
                .or_else(|| env_nonempty("REDDB_HTTP_BACKEND_URL"))
            {
                Some(u) => u,
                None => {
                    tracing::warn!(
                        "RED_BACKEND=http requires RED_HTTP_BACKEND_URL — backend disabled"
                    );
                    return;
                }
            };
            let prefix = env_nonempty("RED_HTTP_BACKEND_PREFIX")
                .or_else(|| env_nonempty("REDDB_HTTP_BACKEND_PREFIX"))
                .unwrap_or_default();
            let auth_header = if let Some(path) = env_nonempty("RED_HTTP_BACKEND_AUTH_HEADER_FILE")
                .or_else(|| env_nonempty("REDDB_HTTP_BACKEND_AUTH_HEADER_FILE"))
            {
                std::fs::read_to_string(&path)
                    .ok()
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
            } else {
                env_nonempty("RED_HTTP_BACKEND_AUTH_HEADER")
                    .or_else(|| env_nonempty("REDDB_HTTP_BACKEND_AUTH_HEADER"))
            };

            let mut config =
                crate::storage::backend::HttpBackendConfig::new(base_url).with_prefix(prefix);
            if let Some(auth) = auth_header {
                config = config.with_auth_header(auth);
            }
            let conditional_writes = env_truthy("RED_HTTP_CONDITIONAL_WRITES")
                || env_truthy("RED_HTTP_BACKEND_CONDITIONAL_WRITES")
                || env_truthy("REDDB_HTTP_BACKEND_CONDITIONAL_WRITES");
            config = config.with_conditional_writes(conditional_writes);
            // Always populate the snapshot-transport handle. When the
            // operator confirmed CAS support, also populate the atomic
            // handle via AtomicHttpBackend — without that flag,
            // LeaseStore must remain unreachable on this backend.
            if conditional_writes {
                match crate::storage::backend::AtomicHttpBackend::try_new(config.clone()) {
                    Ok(atomic) => {
                        let atomic_arc = Arc::new(atomic);
                        options.remote_backend = Some(atomic_arc.clone());
                        options.remote_backend_atomic = Some(atomic_arc);
                    }
                    Err(err) => {
                        tracing::warn!(error = %err, "AtomicHttpBackend init failed; falling back to plain HTTP (no CAS)");
                        options.remote_backend =
                            Some(Arc::new(crate::storage::backend::HttpBackend::new(config)));
                    }
                }
            } else {
                options.remote_backend =
                    Some(Arc::new(crate::storage::backend::HttpBackend::new(config)));
            }
            options.remote_key = env_nonempty("RED_REMOTE_KEY")
                .or_else(|| env_nonempty("REDDB_REMOTE_KEY"))
                .or_else(|| Some(reddb_file::remote_database_key("clusters/dev")));
        }
        // `none` is the explicit standalone — no remote, no backup
        // pipeline. Boot never blocks on network reachability.
        "none" | "" => {}
        other => {
            tracing::warn!(
                backend = %other,
                "unknown RED_BACKEND value — supported: s3 | nfs | fs | http | none"
            );
        }
    }
}

/// Resolve a value from env, accepting both the cloud-agnostic
/// `RED_S3_*` family (PLAN.md spec) and the legacy `REDDB_S3_*` form
/// kept for existing dev installs. The new spelling wins; the
/// legacy spelling is read with a warning hint in callers' logs.
#[cfg(feature = "backend-s3")]
fn env_s3(suffix: &str) -> Option<String> {
    env_nonempty(&format!("RED_S3_{suffix}"))
        .or_else(|| env_nonempty(&format!("REDDB_S3_{suffix}")))
}

/// Read a secret value from either the literal env var or a file
/// path supplied via `*_FILE` (PLAN.md spec — compatible with
/// Kubernetes / Docker Secrets, HashiCorp Vault Agent, sealed-
/// secrets). The `_FILE` variant wins so an operator can set it to
/// override the inline value without touching the inline env.
#[cfg(feature = "backend-s3")]
fn env_s3_secret(suffix: &str) -> Option<String> {
    let file_key_red = format!("RED_S3_{suffix}_FILE");
    let file_key_legacy = format!("REDDB_S3_{suffix}_FILE");
    if let Some(path) = env_nonempty(&file_key_red).or_else(|| env_nonempty(&file_key_legacy)) {
        return std::fs::read_to_string(&path)
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
    }
    env_s3(suffix)
}

#[cfg(feature = "backend-s3")]
fn s3_config_from_env() -> Option<crate::storage::backend::S3Config> {
    let endpoint = env_s3("ENDPOINT")?;
    let bucket = env_s3("BUCKET")?;
    let access_key = env_s3_secret("ACCESS_KEY")?;
    let secret_key = env_s3_secret("SECRET_KEY")?;
    let region = env_s3("REGION").unwrap_or_else(|| "us-east-1".to_string());
    let key_prefix = env_s3("KEY_PREFIX")
        .or_else(|| env_s3("PREFIX"))
        .unwrap_or_default();
    let path_style = env_s3("PATH_STYLE")
        .map(|v| matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on"))
        .unwrap_or(true);
    Some(crate::storage::backend::S3Config {
        endpoint,
        bucket,
        key_prefix,
        access_key,
        secret_key,
        region,
        path_style,
    })
}

pub fn render_systemd_unit(config: &SystemdServiceConfig) -> String {
    let data_dir = config.data_dir();
    let exec_start = render_systemd_exec_start(config);
    let environment = config
        .login_certificate_file
        .as_ref()
        .map(|path| {
            let path = systemd_quoted(&path.display().to_string());
            format!("Environment=\"REDDB_CERTIFICATE_FILE={path}\"\n")
        })
        .unwrap_or_default();
    format!(
        "[Unit]\n\
Description=RedDB unified database service\n\
After=network-online.target\n\
Wants=network-online.target\n\
\n\
[Service]\n\
Type=simple\n\
User={user}\n\
Group={group}\n\
WorkingDirectory={workdir}\n\
{environment}\
ExecStart={exec_start}\n\
Restart=always\n\
RestartSec=2\n\
LimitSTACK=16M\n\
NoNewPrivileges=true\n\
PrivateTmp=true\n\
ProtectSystem=strict\n\
ProtectHome=true\n\
ProtectControlGroups=true\n\
ProtectKernelTunables=true\n\
ProtectKernelModules=true\n\
RestrictNamespaces=true\n\
LockPersonality=true\n\
MemoryDenyWriteExecute=true\n\
ReadWritePaths={workdir}\n\
\n\
[Install]\n\
WantedBy=multi-user.target\n",
        user = config.run_user,
        group = config.run_group,
        workdir = data_dir.display(),
        exec_start = exec_start,
    )
}

/// `value` for a place between double quotes in a unit, where `%`, `"` and `\\`
/// have a meaning.
fn systemd_quoted(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('%', "%%")
}

/// Install a systemd unit + start the service.
///
/// Linux-only. The helper shells out to `systemctl`, `useradd`,
/// `groupadd`, `install`, `getent`, and `id` — none of which exist on
/// Windows or macOS. The Windows/macOS branch returns a hard error so
/// callers (the CLI) surface a clear message instead of a confusing
/// syscall failure. A proper Windows-service equivalent (sc.exe /
/// NSSM) is a Phase 3.6 follow-up.
///
/// Returns whether the service was started. With a login and no certificate file
/// it isn't: the server opens its vault with that file, see
/// [`SystemdServiceConfig::first_start_steps`]. A service that runs already is
/// restarted, so that it uses the new unit. Without that file it stays as it is.
#[cfg(target_os = "linux")]
pub fn install_systemd_service(config: &SystemdServiceConfig) -> Result<bool, String> {
    ensure_root()?;
    ensure_command_available("systemctl")?;
    ensure_command_available("getent")?;
    ensure_command_available("groupadd")?;
    ensure_command_available("useradd")?;
    ensure_command_available("install")?;
    ensure_executable(&config.binary_path)?;

    let unit = format!("{}.service", config.service_name);
    let waits_for_certificate = config.first_start_steps().is_some();
    if waits_for_certificate && !service_is_stopped(&service_state(&unit)?) {
        return Err(format!(
            "{unit} is running, and the certificate file is missing or empty. Nothing was changed. \
             Save the certificate of this server's vault in that file, then run the command again. \
             A database without a vault can't get one this way: create a new database with a login \
             and move the data."
        ));
    }

    if !command_success("getent", ["group", config.run_group.as_str()])? {
        run_command("groupadd", ["--system", config.run_group.as_str()])?;
    }

    if !command_success("id", ["-u", config.run_user.as_str()])? {
        let data_dir = config.data_dir();
        run_command(
            "useradd",
            [
                "--system",
                "--gid",
                config.run_group.as_str(),
                "--home-dir",
                data_dir.to_string_lossy().as_ref(),
                "--shell",
                "/usr/sbin/nologin",
                config.run_user.as_str(),
            ],
        )?;
    }

    let data_dir = config.data_dir();
    run_command(
        "install",
        [
            "-d",
            "-o",
            config.run_user.as_str(),
            "-g",
            config.run_group.as_str(),
            "-m",
            "0750",
            data_dir.to_string_lossy().as_ref(),
        ],
    )?;

    std::fs::write(config.unit_path(), render_systemd_unit(config))
        .map_err(|err| format!("failed to write systemd unit: {err}"))?;

    run_command("systemctl", ["daemon-reload"])?;
    run_command("systemctl", ["enable", unit.as_str()])?;
    if waits_for_certificate {
        return Ok(false);
    }
    // Also starts a stopped service. `enable --now` leaves a running one alone.
    run_command("systemctl", ["restart", unit.as_str()])?;
    let started = service_state(&unit)?;
    std::thread::sleep(SERVICE_START_CHECK);
    if service_stays_up(&started, &service_state(&unit)?) {
        return Ok(true);
    }
    Err(format!(
        "{unit} is installed with the new options, but the server stopped within {} seconds. \
         The reason: journalctl -u {unit} -n 50",
        SERVICE_START_CHECK.as_secs()
    ))
}

/// How long a started service must keep running before it counts as started.
/// systemd starts one that stopped again after 2 seconds.
pub const SERVICE_START_CHECK: Duration = Duration::from_secs(5);

#[cfg(target_os = "linux")]
fn service_state(unit: &str) -> Result<String, String> {
    let output = Command::new("systemctl")
        .args(["show", "--property=ActiveState,MainPID", unit])
        .output()
        .map_err(|err| format!("failed to run systemctl: {err}"))?;
    if !output.status.success() {
        let detail = String::from_utf8_lossy(&output.stderr);
        return Err(format!("systemctl show failed: {}", detail.trim()));
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

/// One that systemd is about to start again isn't stopped.
#[cfg(any(target_os = "linux", test))]
fn service_is_stopped(state: &str) -> bool {
    state
        .lines()
        .any(|line| matches!(line, "ActiveState=inactive" | "ActiveState=failed"))
}

/// The same process still runs.
#[cfg(any(target_os = "linux", test))]
fn service_stays_up(started: &str, later: &str) -> bool {
    started == later && later.lines().any(|line| line == "ActiveState=active")
}

/// Non-Linux fallback — systemd is Linux-specific. Keep the signature
/// identical so callers compile on every platform; surface a clear
/// error at runtime. Windows/macOS service-manager integration is a
/// Phase 3.6 follow-up (sc.exe + NSSM on Windows, launchd on macOS).
#[cfg(not(target_os = "linux"))]
pub fn install_systemd_service(_config: &SystemdServiceConfig) -> Result<bool, String> {
    Err("systemd install is Linux-only — use sc.exe (Windows) or \
         launchd (macOS) to install the service manually using the \
         unit printed by `red service print-unit`"
        .to_string())
}

#[cfg(target_os = "linux")]
fn ensure_root() -> Result<(), String> {
    let output = Command::new("id")
        .arg("-u")
        .output()
        .map_err(|err| format!("failed to determine current uid: {err}"))?;
    if !output.status.success() {
        return Err("failed to determine current uid".to_string());
    }
    let uid = String::from_utf8_lossy(&output.stdout);
    if uid.trim() != "0" {
        return Err("run this command as root (sudo)".to_string());
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn ensure_command_available(command: &str) -> Result<(), String> {
    let status = Command::new("sh")
        .args(["-lc", &format!("command -v {command} >/dev/null 2>&1")])
        .status()
        .map_err(|err| format!("failed to check command '{command}': {err}"))?;
    if status.success() {
        Ok(())
    } else {
        Err(format!("required command not found: {command}"))
    }
}

#[cfg(target_os = "linux")]
fn ensure_executable(path: &std::path::Path) -> Result<(), String> {
    let metadata = std::fs::metadata(path)
        .map_err(|err| format!("binary not found '{}': {err}", path.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if metadata.permissions().mode() & 0o111 == 0 {
            return Err(format!("binary is not executable: {}", path.display()));
        }
    }
    #[cfg(not(unix))]
    {
        if !metadata.is_file() {
            return Err(format!("binary is not a file: {}", path.display()));
        }
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn command_success<const N: usize>(program: &str, args: [&str; N]) -> Result<bool, String> {
    Command::new(program)
        .args(args)
        .status()
        .map(|status| status.success())
        .map_err(|err| format!("failed to run {program}: {err}"))
}

#[cfg(target_os = "linux")]
fn run_command<const N: usize>(program: &str, args: [&str; N]) -> Result<(), String> {
    let output = Command::new(program)
        .args(args)
        .output()
        .map_err(|err| format!("failed to run {program}: {err}"))?;
    if output.status.success() {
        return Ok(());
    }

    let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
    let stdout = String::from_utf8_lossy(&output.stdout).trim().to_string();
    let detail = if !stderr.is_empty() {
        stderr
    } else if !stdout.is_empty() {
        stdout
    } else {
        format!("exit status {}", output.status)
    };
    Err(format!("{program} failed: {detail}"))
}

fn render_systemd_exec_start(config: &SystemdServiceConfig) -> String {
    let mut parts = vec![
        config.binary_path.display().to_string(),
        "server".to_string(),
        "--path".to_string(),
        config.data_path.display().to_string(),
    ];

    if let Some(bind_addr) = &config.router_bind_addr {
        parts.push("--bind".to_string());
        parts.push(bind_addr.clone());
    } else if let Some(bind_addr) = &config.grpc_bind_addr {
        parts.push("--grpc-bind".to_string());
        parts.push(bind_addr.clone());
    }
    if let Some(bind_addr) = &config.http_bind_addr {
        parts.push("--http-bind".to_string());
        parts.push(bind_addr.clone());
    }
    if config.login_certificate_file.is_some() {
        parts.push("--vault".to_string());
        parts.push("--require-auth".to_string());
    }

    parts.join(" ")
}

/// Serve the connections that came in while the server was starting.
async fn serve_kept_connections(server: RedDBServer, kept: Vec<TcpStream>) {
    for stream in kept {
        if let Ok(stream) = tokio::net::TcpStream::from_std(stream) {
            tokio::spawn(server.clone().serve_edge_one(stream));
        }
    }
}

/// Bind a TCP listener for a transport at startup and record the
/// outcome in the shared [`TransportReadiness`] state.
///
/// The split between *explicit* and *implicit/default* binds is the
/// contract from issue #545:
///
/// * `explicit == true` — the operator named this transport on the
///   CLI / env / config. A failed bind is fatal: this returns `Err`
///   and the boot path must propagate the error so the process exits
///   non-zero with the recorded `reason`.
/// * `explicit == false` — this is a default listener the server
///   would have spun up regardless. A failed bind degrades: this
///   returns `Ok(None)` (no listener) but the failure is still
///   recorded in `readiness.failed`, so the server keeps running and
///   the next `/health` probe enumerates the degraded listener.
///
/// On success the bound listener lands in `readiness.active`.
pub fn bind_listener_for_startup(
    readiness: &mut TransportReadiness,
    transport: &str,
    bind_addr: &str,
    explicit: bool,
) -> Result<Option<TcpListener>, String> {
    match TcpListener::bind(bind_addr) {
        Ok(listener) => {
            let bind_addr = bound_addr(bind_addr, listener.local_addr());
            readiness.active(transport, &bind_addr, explicit);
            Ok(Some(listener))
        }
        Err(err) => {
            let reason = format!("{transport} listener bind {bind_addr}: {err}");
            readiness.failed(transport, bind_addr, explicit, reason.clone());
            if explicit {
                tracing::error!(
                    transport,
                    bind = %bind_addr,
                    error = %err,
                    "fatal explicit bind failure"
                );
                Err(format!("explicit {reason}"))
            } else {
                tracing::warn!(
                    transport,
                    bind = %bind_addr,
                    error = %err,
                    "non-fatal implicit bind failure; listener degraded"
                );
                Ok(None)
            }
        }
    }
}

/// The address that a listener got. With port 0, the system picks the port.
fn bound_addr(requested: &str, got: std::io::Result<std::net::SocketAddr>) -> String {
    match (requested.strip_suffix(":0"), got) {
        (Some(host), Ok(got)) => format!("{host}:{}", got.port()),
        _ => requested.to_string(),
    }
}

/// Wire SIGTERM and SIGINT to `RedDBRuntime::graceful_shutdown`.
///
/// PLAN.md Phase 1.1 — orchestrators (K8s preStop, Fly autostop, ECS
/// drain, systemd, plain `docker stop`) all rely on SIGTERM with a
/// grace window. SIGKILL after that grace window is the OS's
/// fallback; we are responsible for finishing in time.
///
/// Spawns a tokio task on the caller's runtime that:
///   1. Awaits the first of SIGTERM / SIGINT.
///   2. Calls `runtime.graceful_shutdown(backup_on_shutdown)`. The
///      runtime moves to `Stopped` on its own; this just runs the
///      flush + checkpoint pipeline and (optionally) a final backup.
///   3. Calls `std::process::exit(0)` so the orchestrator sees a
///      clean exit code.
///
/// `RED_BACKUP_ON_SHUTDOWN` (default `true` if a remote backend is
/// configured) toggles step 3's backup branch. The flush + checkpoint
/// always run.
///
/// Idempotent across signal storms — `graceful_shutdown` returns the
/// cached report on second call, but we exit on the first one
/// regardless, so the second SIGTERM never reaches the handler.
async fn spawn_lifecycle_signal_handler(runtime: RedDBRuntime) {
    let backup_on_shutdown = std::env::var("RED_BACKUP_ON_SHUTDOWN")
        .ok()
        .map(|v| matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on"))
        .unwrap_or(true);

    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};

        let mut sigterm = match signal(SignalKind::terminate()) {
            Ok(s) => s,
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    "could not install SIGTERM handler; orchestrator graceful shutdown will fall back to SIGKILL"
                );
                return;
            }
        };
        let mut sigint = match signal(SignalKind::interrupt()) {
            Ok(s) => s,
            Err(err) => {
                tracing::warn!(error = %err, "could not install SIGINT handler");
                return;
            }
        };
        // PLAN.md Phase 6.4 — SIGHUP triggers a reload of secrets from
        // their `_FILE` companions without restarting the process.
        // Useful for credential rotation pipelines (kubectl create
        // secret + kubectl rollout restart, but for systemd / Nomad /
        // bare-metal where rolling the process is heavier).
        let mut sighup = match signal(SignalKind::hangup()) {
            Ok(s) => Some(s),
            Err(err) => {
                tracing::warn!(error = %err, "could not install SIGHUP handler; secret reload via signal disabled");
                None
            }
        };

        let reload_runtime = runtime.clone();
        tokio::spawn(async move {
            loop {
                let signal_name = match &mut sighup {
                    Some(hup) => tokio::select! {
                        _ = sigterm.recv() => "SIGTERM",
                        _ = sigint.recv() => "SIGINT",
                        _ = hup.recv() => "SIGHUP",
                    },
                    None => tokio::select! {
                        _ = sigterm.recv() => "SIGTERM",
                        _ = sigint.recv() => "SIGINT",
                    },
                };

                if signal_name == "SIGHUP" {
                    handle_sighup_reload(&reload_runtime);
                    continue; // stay alive; SIGHUP isn't a shutdown
                }

                tracing::info!(
                    signal = signal_name,
                    "lifecycle signal received; shutting down"
                );
                match runtime.graceful_shutdown(backup_on_shutdown) {
                    Ok(report) => {
                        tracing::info!(
                            duration_ms = report.duration_ms,
                            flushed_wal = report.flushed_wal,
                            final_checkpoint = report.final_checkpoint,
                            backup_uploaded = report.backup_uploaded,
                            "graceful shutdown complete"
                        );
                    }
                    Err(err) => {
                        tracing::error!(error = %err, "graceful shutdown failed");
                        // Issue #205 — graceful shutdown returning Err
                        // means the runtime is exiting without a clean
                        // flush/checkpoint. Operator-grade event so the
                        // operator notices the dirty exit even when the
                        // process restarts before they read tracing logs.
                        crate::telemetry::operator_event::OperatorEvent::ShutdownForced {
                            reason: format!("graceful shutdown failed: {err}"),
                        }
                        .emit_global();
                    }
                }
                std::process::exit(0);
            }
        });
    }

    #[cfg(not(unix))]
    {
        tokio::spawn(async move {
            let interrupted = tokio::signal::ctrl_c().await;
            if let Err(err) = interrupted {
                tracing::warn!(error = %err, "could not install Ctrl+C handler");
                return;
            }

            tracing::info!(
                signal = "Ctrl+C",
                "lifecycle signal received; shutting down"
            );
            match runtime.graceful_shutdown(backup_on_shutdown) {
                Ok(report) => {
                    tracing::info!(
                        duration_ms = report.duration_ms,
                        flushed_wal = report.flushed_wal,
                        final_checkpoint = report.final_checkpoint,
                        backup_uploaded = report.backup_uploaded,
                        "graceful shutdown complete"
                    );
                }
                Err(err) => {
                    tracing::error!(error = %err, "graceful shutdown failed");
                }
            }
            std::process::exit(0);
        });
    }
}

/// PLAN.md Phase 6.4 — re-read secrets from `*_FILE` companion env
/// vars. Today this only refreshes the audit log + records the
/// reload event; the runtime modules that hold cached secret
/// material (S3 backend credentials, admin token, JWT keys) read
/// the env on each request so the next call after SIGHUP picks up
/// the new file contents automatically. A future extension can
/// punch through to the LeaseStore / AuthStore for in-memory
/// caches that don't re-read on each call.
fn handle_sighup_reload(runtime: &RedDBRuntime) {
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);
    tracing::info!(
        target: "reddb::secrets",
        ts_unix_ms = now_ms,
        "SIGHUP received; secrets will be re-read from *_FILE on next access"
    );
    // Routed through AuditFieldEscaper (ADR 0010 / issue #177) so
    // every emission goes through the typed-field guard. The
    // arguments here are static, but using the typed entry point
    // keeps the discipline uniform across call sites.
    use crate::runtime::audit_log::{AuditAuthSource, AuditEvent, AuditFieldEscaper, Outcome};
    runtime.audit_log().record_event(
        AuditEvent::builder("config/sighup_reload")
            .source(AuditAuthSource::System)
            .resource("secrets")
            .outcome(Outcome::Success)
            .field(AuditFieldEscaper::field("ts_unix_ms", now_ms))
            .build(),
    );
}

/// Resolve the TLS material the PG-Wire listener shares with the native
/// wire transport, if any.
///
/// Policy: when the operator has enabled wire TLS — an explicit cert/key
/// pair or a `--wire-tls-bind` that auto-generates a self-signed dev cert
/// — the PG-Wire listener answers `SSLRequest` with `'S'` over the *same*
/// cert config (`resolve_wire_tls_config`) rather than inventing a
/// parallel surface. With no wire TLS configured the listener stays
/// plaintext and declines `SSLRequest` with `'N'`. A config error degrades
/// to plaintext rather than killing the listener.
fn resolve_pg_wire_tls(config: &ServerCommandConfig) -> Option<crate::wire::WireTlsConfig> {
    let tls_configured = config.wire_tls_bind_addr.is_some()
        || (config.wire_tls_cert.is_some() && config.wire_tls_key.is_some());
    if !tls_configured {
        return None;
    }
    match resolve_wire_tls_config(config) {
        Ok(cfg) => Some(cfg),
        Err(e) => {
            tracing::error!(
                err = %e,
                "pg wire TLS config error; listener will run plaintext"
            );
            None
        }
    }
}

/// Resolve gRPC TLS material into PEM bytes.
///
/// Lookup order, in priority:
///   1. Explicit `config.grpc_tls_cert` / `config.grpc_tls_key` (paths
///      passed via CLI/env). Both must be present together.
///   2. `RED_GRPC_TLS_DEV=1` — auto-generate a self-signed cert next
///      to the data dir. Refuses to run without the env flag so an
///      operator can't accidentally ship a dev cert in prod.
///
/// `client_ca` is loaded when `config.grpc_tls_client_ca` is set,
/// turning the listener into a mutual-TLS endpoint that requires
/// every client to present a chain that anchors at one of the CAs
/// in the bundle.
fn resolve_grpc_tls_options(config: &ServerCommandConfig) -> Result<crate::GrpcTlsOptions, String> {
    let (cert_pem, key_pem) = match (&config.grpc_tls_cert, &config.grpc_tls_key) {
        (Some(cert), Some(key)) => {
            let cert_pem = std::fs::read(cert)
                .map_err(|e| format!("read grpc cert {}: {e}", cert.display()))?;
            let key_pem =
                std::fs::read(key).map_err(|e| format!("read grpc key {}: {e}", key.display()))?;
            (cert_pem, key_pem)
        }
        _ => {
            // No explicit material → only proceed when dev-mode is on.
            let dev = std::env::var("RED_GRPC_TLS_DEV")
                .ok()
                .map(|v| matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on"))
                .unwrap_or(false);
            if !dev {
                return Err("gRPC TLS configured but no cert/key supplied — set \
                     REDDB_GRPC_TLS_CERT / REDDB_GRPC_TLS_KEY (or \
                     RED_GRPC_TLS_DEV=1 to auto-generate a self-signed cert)"
                    .to_string());
            }
            let dir = config
                .path
                .as_ref()
                .and_then(|p| p.parent())
                .map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from("."));
            let cert_path = dir.join("grpc-tls-cert.pem");
            let key_path = dir.join("grpc-tls-key.pem");
            crate::wire::tls::ensure_dev_tls_cert_pair(
                &cert_path,
                &key_path,
                "RedDB Wire",
                Some("RedDB"),
            )
            .map_err(|e| format!("load or generate dev grpc cert: {e}"))?;
            let cert_pem = std::fs::read(&cert_path)
                .map_err(|e| format!("read grpc dev cert {}: {e}", cert_path.display()))?;
            let key_pem = std::fs::read(&key_path)
                .map_err(|e| format!("read grpc dev key {}: {e}", key_path.display()))?;

            // Log the fingerprint of the certificate that the listener will serve.
            let fp = sha256_pem_fingerprint(&cert_pem);
            tracing::warn!(
                target: "reddb::security",
                transport = "grpc",
                cert_sha256 = %fp,
                "RED_GRPC_TLS_DEV=1: using auto-generated self-signed cert; \
                 DO NOT use in production"
            );
            (cert_pem, key_pem)
        }
    };

    let client_ca_pem = match &config.grpc_tls_client_ca {
        Some(path) => Some(
            std::fs::read(path)
                .map_err(|e| format!("read grpc client CA {}: {e}", path.display()))?,
        ),
        None => None,
    };

    Ok(crate::GrpcTlsOptions {
        cert_pem,
        key_pem,
        client_ca_pem,
    })
}

/// Hex-encoded SHA-256 of a PEM blob, used for cert-pin operator log
/// lines. Constant-time hash; no token contents leave this fn.
fn sha256_pem_fingerprint(pem: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    let mut h = Sha256::new();
    h.update(pem);
    let d = h.finalize();
    let mut buf = String::with_capacity(64);
    for b in d.iter() {
        buf.push_str(&format!("{b:02x}"));
    }
    buf
}

/// Resolve TLS config: use provided cert/key or auto-generate.
fn resolve_wire_tls_config(
    config: &ServerCommandConfig,
) -> Result<crate::wire::WireTlsConfig, String> {
    match (&config.wire_tls_cert, &config.wire_tls_key) {
        (Some(cert), Some(key)) => Ok(crate::wire::WireTlsConfig {
            cert_path: cert.clone(),
            key_path: key.clone(),
        }),
        _ => {
            // Auto-generate self-signed cert
            let dir = config
                .path
                .as_ref()
                .and_then(|p| p.parent())
                .map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from("."));
            crate::wire::tls::auto_generate_cert(&dir).map_err(|e| e.to_string())
        }
    }
}

#[inline(never)]
fn build_runtime_and_auth_store(
    config: &ServerCommandConfig,
    db_options: RedDBOptions,
) -> Result<
    (
        RedDBRuntime,
        Arc<AuthStore>,
        Option<crate::telemetry::TelemetryGuard>,
    ),
    String,
> {
    // Return the TelemetryGuard so server runners can bind it for
    // their full lifetime. Dropping the guard tears down the
    // non-blocking log writer thread and, because that writer is
    // built with `.lossy(true)`, any subsequent log event routed to
    // the file sink is silently dropped — so callers MUST keep the
    // returned `Option<TelemetryGuard>` alive until shutdown.
    build_runtime_with_bootstrap(db_options, config.telemetry.clone(), &config.bootstrap)
}

/// Open the runtime, initialise structured logging from merged CLI +
/// `red.config` settings, and return a guard the caller must keep
/// alive for the server lifetime (drop flushes pending log writes).
///
/// Merge priority: CLI flag (explicit `Some`) beats `logging.*`
/// in red.config, beats the built-in default. A CLI-flag value of
/// `None` / empty means "inherit from config or default" — never
/// "disable". The one exception is `--no-log-file` which forces
/// `log_dir = None` regardless of config.
pub(crate) fn build_runtime_with_telemetry(
    db_options: RedDBOptions,
    cli_telemetry: Option<crate::telemetry::TelemetryConfig>,
) -> Result<
    (
        RedDBRuntime,
        Arc<AuthStore>,
        Option<crate::telemetry::TelemetryGuard>,
    ),
    String,
> {
    let bootstrap = BootstrapConfig::default();
    build_runtime_with_bootstrap(db_options, cli_telemetry, &bootstrap)
}

fn build_runtime_with_bootstrap(
    db_options: RedDBOptions,
    cli_telemetry: Option<crate::telemetry::TelemetryConfig>,
    bootstrap: &BootstrapConfig,
) -> Result<
    (
        RedDBRuntime,
        Arc<AuthStore>,
        Option<crate::telemetry::TelemetryGuard>,
    ),
    String,
> {
    crate::utils::check_secret_files(false)?;
    crate::utils::check_protecting_switches()?;
    // From here on this value stays valid when its file can't be read.
    crate::utils::guarding_secret("RED_ADMIN_TOKEN");
    let mut db_options = db_options;
    db_options.metadata.insert(
        crate::api::SERVER_METADATA_KEY.to_string(),
        "true".to_string(),
    );
    let lease_boot = crate::runtime::lease_loop::prepare_lease_loop_if_required(&mut db_options)
        .map_err(|err| {
            let msg = err.to_string();
            crate::telemetry::operator_event::OperatorEvent::StartupFailed {
                phase: "lease_prepare".to_string(),
                error: msg.clone(),
            }
            .emit_global();
            msg
        })?;
    if db_options.scratch_dir.is_some() {
        warn_legacy_temp_audit_logs(&db_options);
    }
    let telemetry = cli_telemetry
        .unwrap_or_else(|| default_telemetry_for_path(db_options.data_path.as_deref()));
    let log_while_opening = crate::telemetry::log_while_opening(&telemetry);
    let runtime = RedDBRuntime::with_options(db_options.clone()).map_err(|err| {
        // Issue #205 — runtime construction failure is the canonical
        // StartupFailed phase. The audit sink isn't installed yet
        // (it would have been registered inside `with_options`), so
        // the emit falls through to tracing+eprintln only — operator
        // still sees it on stderr.
        let msg = err.to_string();
        crate::telemetry::operator_event::OperatorEvent::StartupFailed {
            phase: "runtime_construction".to_string(),
            error: msg.clone(),
        }
        .emit_global();
        msg
    })?;

    // PLAN.md Phase 5 / W6 — opt into serverless writer-lease fencing
    // when `RED_LEASE_REQUIRED=true`. Failure here aborts boot: the
    // operator asked for a fence; running unfenced would silently
    // expose split-brain risk.
    crate::runtime::lease_loop::start_prepared_lease_loop(&runtime, lease_boot).map_err(|err| {
        let msg = err.to_string();
        crate::telemetry::operator_event::OperatorEvent::StartupFailed {
            phase: "lease_loop".to_string(),
            error: msg.clone(),
        }
        .emit_global();
        msg
    })?;

    // #213 — edge-triggered disk-space watchdog. Watches the data
    // directory; falls back to polling when fanotify is unavailable
    // (non-Linux or unprivileged container).
    if let Some(data_path) = db_options.data_path.as_deref() {
        let watch_dir = data_path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or(std::path::Path::new("."));
        use crate::runtime::disk_space_monitor::{
            DiskSpaceMonitor, CRITICAL_PCT_KEY, DEFAULT_CRITICAL_PCT,
        };
        let config = runtime.clone();
        DiskSpaceMonitor::new(watch_dir, move || {
            config.config_u64(CRITICAL_PCT_KEY, DEFAULT_CRITICAL_PCT)
        })
        .spawn();
    }

    // #214 — inotify config hot-reload watcher. Watches the config file
    // (REDDB_CONFIG_FILE or /etc/reddb/config.json) for changes and
    // applies hot-reloadable keys without restart.
    {
        let config_path = crate::runtime::config_overlay::config_file_path();
        let watcher_runtime = runtime.clone();
        crate::runtime::config_watcher::ConfigWatcher::with_store_provider(
            config_path,
            move || watcher_runtime.db().store(),
        )
        .spawn();
    }

    // Phase 6 logging: merge red.config overrides onto the CLI-built
    // telemetry config, then install the global subscriber.
    let merged = merge_telemetry_with_config(telemetry, &runtime);
    drop(log_while_opening);
    let telemetry_guard = crate::telemetry::init(merged);
    crate::runtime::config_overlay::log_unused_settings(
        &runtime.db().store(),
        &crate::runtime::config_overlay::config_file_path(),
    );
    for warning in crate::utils::ignored_variable_warnings() {
        tracing::warn!("{warning}");
    }
    // The options are resolved before logging starts, so repeat it here.
    if let Some(problem) = db_options.metadata.get(REMOTE_BACKEND_PROBLEM_META) {
        tracing::warn!(target: "reddb::backup", "{problem}; no backup will be uploaded");
    }
    if let Some(warning) = db_options.misplaced_backups() {
        tracing::warn!(target: "reddb::backup", "{warning}");
    }
    runtime.log_backup_schedule();
    if let Some(limit) = runtime.db().store().config().resident_memory_bytes_max {
        tracing::info!(
            target: "reddb::storage::residency",
            resident_memory_bytes_max = limit,
            "bounded disk residency enabled"
        );
    }

    let no_auth = db_options.no_auth_active();
    let auth_store =
        if db_options.auth.vault_enabled {
            let pager =
                runtime.db().store().pager().cloned().ok_or_else(|| {
                    "vault requires a paged database (persistent mode)".to_string()
                })?;
            let store = AuthStore::with_vault(db_options.auth.clone(), pager)
                .map_err(|err| err.to_string())?;
            Arc::new(store)
        } else {
            Arc::new(AuthStore::new(db_options.auth.clone()))
        };
    auth_store.configure_control_events(
        runtime.control_event_ledger(),
        runtime.control_event_config(),
    );
    if let Some(archive) = runtime.serverless_wal_archive() {
        let archive = Arc::clone(archive);
        auth_store.set_vault_persist_hook(Arc::new(move || archive.note_out_of_wal_write()));
    }
    // ADR 0058 — cluster bootstrap authority fail-closed seam. A
    // cluster-shaped boot may only run auth bootstrap when a concrete
    // reserved-range owner can be proven; none is implemented yet, so the
    // seam rejects credentialled cluster boots and allows only the explicit
    // `--no-auth` / `--dev` development carveout. Issue #663 — when
    // `--no-auth` is active, deliberately skip the preset machinery so a
    // stray `REDDB_USERNAME`+`REDDB_PASSWORD` pair cannot silently create an
    // admin, defeating the point of anonymous mode.
    //
    // Issue #1230 — the durable bootstrap completion marker
    // (`system.bootstrap.completed`) is the authority path's record that
    // first boot already produced global auth state. Observing it makes a
    // restart or duplicate bootstrap attempt idempotent: the seam returns
    // `AlreadyComplete` and the caller rehydrates read-only state only,
    // recreating no users, reissuing no vault certificate, and reapplying no
    // mutable config over operator changes.
    let bootstrap_already_completed = runtime
        .db()
        .store()
        .try_get_config(BOOTSTRAP_COMPLETED_KEY)
        .map_err(|error| error.to_string())?
        .is_some();
    ensure_persisted_auth_state(
        bootstrap_already_completed,
        db_options.auth.require_auth,
        auth_store.needs_bootstrap(),
    )?;
    let disposition = crate::cluster::authorize_cluster_bootstrap(
        db_options.storage_profile.deploy_profile,
        no_auth,
        bootstrap.auth_bootstrap_input(),
        bootstrap_already_completed,
    )?;
    // Issue #1231 — wire cluster vault first boot through the bootstrap
    // authority. The authorized disposition selects the vault plan: the owner
    // path (`ProceedLocal`) opens the vault against the real cluster-global
    // auth store (`auth_store`, backed by the runtime pager) and consumes the
    // env/`_FILE` secret inputs to mint the certificate; a restart after
    // completion (`AlreadyComplete`) reopens and unseals that same store
    // without consuming secret inputs. A non-owner cluster boot already failed
    // closed above, so no scratch or per-member vault is minted.
    let vault_plan = crate::cluster::plan_vault_bootstrap(disposition);
    match disposition {
        crate::cluster::BootstrapDisposition::SkipDevBypass => {
            debug_assert_eq!(vault_plan, crate::cluster::VaultBootstrapPlan::SkipNoVault);
            eprintln!("{NO_AUTH_WARNING}");
            tracing::warn!("{NO_AUTH_WARNING}");
        }
        crate::cluster::BootstrapDisposition::AlreadyComplete => {
            // First boot is over. Rehydrate the read-only manifest registry
            // so config-derived state is observable, but create no users,
            // reissue no vault material, and reapply no mutable config
            // (issue #1230). `apply_preset_from_config` does exactly this
            // when the completion marker is present — matching the unseal-only
            // vault plan (no secret inputs consumed).
            debug_assert_eq!(
                vault_plan,
                crate::cluster::VaultBootstrapPlan::OpenClusterGlobalStore {
                    consume_secret_inputs: false,
                }
            );
            apply_preset_from_config(&runtime, &auth_store, bootstrap)?;
            tracing::info!("bootstrap already completed, unsealing existing cluster auth store");
        }
        crate::cluster::BootstrapDisposition::ProceedLocal => {
            // Owner first boot: open the vault against the real cluster-global
            // auth store and consume the secret inputs to mint the certificate.
            debug_assert_eq!(
                vault_plan,
                crate::cluster::VaultBootstrapPlan::OpenClusterGlobalStore {
                    consume_secret_inputs: true,
                }
            );
            if auth_store.needs_bootstrap() {
                crate::utils::check_secret_files(true)?;
            }
            apply_preset_from_config(&runtime, &auth_store, bootstrap)?;
            maybe_apply_policy_break_glass(&auth_store);
        }
    }
    if !(auth_store.is_enabled() && auth_store.config().require_auth) {
        let path = crate::runtime::config_overlay::config_file_path();
        let store = runtime.db().store();
        if disposition != crate::cluster::BootstrapDisposition::SkipDevBypass
            && was_set_up_with_login(&store)
        {
            tracing::warn!("{LOGIN_NO_LONGER_REQUIRED_WARNING}");
        }
        if let Some((setting, place)) =
            crate::runtime::config_overlay::setting_that_asks_for_login(&store, &path)
        {
            tracing::warn!(
                "`{setting}` in {place} can't require a login, so none is required; start the server with `--require-auth` (with a vault: `--vault --require-auth`)"
            );
        }
    }
    // With login off the server may never have accounts, so only a change warns.
    if auth_store.is_enabled() {
        if bootstrap_already_completed
            && auth_store.needs_bootstrap()
            && bootstrap.production_username().is_some()
        {
            tracing::warn!("{ADMIN_NOT_CREATED_WARNING}");
        }
        if let Some(warning) = crate::auth::unsaved_accounts::unsaved_accounts_warning(&auth_store)
        {
            tracing::warn!("login is on, but {warning}");
        }
        if !auth_store.config().require_auth {
            tracing::warn!("{OPTIONAL_LOGIN_WARNING}");
        }
    } else if runtime.oauth_validator().is_none() {
        if let Some(setting) = crate::utils::empty_admin_token_setting() {
            tracing::warn!("{setting} is set, but empty, so the admin routes need no token");
        }
    }

    // Background session purge (every 5 minutes)
    {
        let store = Arc::clone(&auth_store);
        std::thread::Builder::new()
            .name("reddb-session-purge".into())
            .spawn(move || loop {
                std::thread::sleep(std::time::Duration::from_secs(300));
                store.purge_expired_sessions();
            })
            .ok();
    }

    // Bootstrap writes the auth vault outside the WAL. Capture it in a
    // generation before serving so the archive can resume immediately.
    if let Some(archive) = runtime.serverless_wal_archive() {
        if let Err(err) = archive.publish_if_out_of_wal_pending(&runtime) {
            tracing::warn!(
                target: "reddb::serverless::archive",
                error = %err,
                "boot-time generation for auth vault changes failed; the archive retries it"
            );
        }
    }

    // Native wire listeners obtain their authentication authority from the
    // runtime, including deployments without an HTTP or gRPC server object.
    runtime.set_auth_store(Arc::clone(&auth_store));
    if let Some(secret) = crate::utils::env_with_file_fallback("REDDB_BROWSER_TOKEN_SECRET") {
        use crate::auth::browser_token::{BrowserTokenAuthority, BrowserTokenConfig};
        let authority = BrowserTokenAuthority::new(BrowserTokenConfig::new(secret.into_bytes()))?;
        runtime.set_browser_token_authority(Some(Arc::new(authority)));
    }
    Ok((runtime, auth_store, telemetry_guard))
}

/// Honour `REDDB_POLICY_BREAK_GLASS=1` at boot — see issue #713 and
/// the [`crate::auth::self_lock_guard`] module. Anything other than
/// `1`/`true`/`yes` (case-insensitive) is treated as not set.
fn maybe_apply_policy_break_glass(auth_store: &Arc<AuthStore>) {
    use crate::auth::self_lock_guard::BREAK_GLASS_ENV;

    let enabled = std::env::var(BREAK_GLASS_ENV)
        .ok()
        .map(|v| {
            let trimmed = v.trim().to_ascii_lowercase();
            matches!(trimmed.as_str(), "1" | "true" | "yes")
        })
        .unwrap_or(false);
    if !enabled {
        return;
    }
    let now = crate::utils::now_unix_millis() as u128;
    match auth_store.apply_policy_break_glass(now) {
        Ok(()) => {
            tracing::warn!(env = BREAK_GLASS_ENV, "policy break-glass recovery applied");
        }
        Err(err) => {
            tracing::error!(env = BREAK_GLASS_ENV, %err, "policy break-glass recovery failed");
        }
    }
}

/// Reserved config keys describing first-boot bootstrap state (issue #650).
/// Presence of [`BOOTSTRAP_COMPLETED_KEY`] is the idempotency hinge: when
/// it is set, [`apply_preset`] silently no-ops on subsequent boots so a
/// container restart with the same env is a no-op.
pub(crate) const BOOTSTRAP_COMPLETED_KEY: &str = "system.bootstrap.completed";
pub(crate) const BOOTSTRAP_PRESET_KEY: &str = "system.bootstrap.preset";
pub(crate) const BOOTSTRAP_FIRST_ADMIN_KEY: &str = "system.bootstrap.first_admin_id";

/// Env vars selecting the bootstrap preset. `REDDB_BOOTSTRAP_PRESET`
/// is canonical; `REDDB_PRESET` remains accepted for compatibility.
pub(crate) const BOOTSTRAP_PRESET_ENV: &str = "REDDB_BOOTSTRAP_PRESET";
pub(crate) const PRESET_ENV: &str = "REDDB_PRESET";
/// Env equivalent of `--bootstrap-cert-out` (issue #1589). Honours the
/// `_FILE` companion via [`env_nonempty`].
pub(crate) const BOOTSTRAP_CERT_OUT_ENV: &str = "REDDB_BOOTSTRAP_CERT_OUT";
pub(crate) const PRESET_SIMPLE: &str = "simple";
pub(crate) const PRESET_PRODUCTION: &str = "production";
pub(crate) const PRESET_REGULATED: &str = "regulated";
pub(crate) const PRESET_CLOUD: &str = "cloud";

pub(crate) use crate::auth::store::FIRST_ADMIN_ALLOW_ALL_POLICY;
pub(crate) const REGULATED_PROTECT_MANAGED_POLICY: &str = "system.regulated.protect-managed";
pub(crate) const CLOUD_PROTECT_MANAGED_POLICY: &str = "system.cloud.protect-managed";
pub(crate) const CLOUD_CONFIG_NAMESPACE: &str = "red.config.cloud";
pub(crate) const REGULATED_AUDIT_CONFIG_NAMESPACE: &str = "red.config.audit";
pub(crate) const REGULATED_EVIDENCE_CONFIG_NAMESPACE: &str = "red.config.evidence";
pub(crate) const REGULATED_QUERY_AUDIT_CONFIG_NAMESPACE: &str = "red.config.query_audit";

fn preset_requires_login(preset: &str) -> bool {
    matches!(preset, PRESET_PRODUCTION | PRESET_CLOUD)
}

/// Whether the first start used a preset that requires a login.
fn was_set_up_with_login(store: &crate::storage::UnifiedStore) -> bool {
    store
        .get_config(BOOTSTRAP_PRESET_KEY)
        .is_some_and(|preset| preset.as_text().is_some_and(preset_requires_login))
}

/// The preset also decides on every later start whether login is required.
fn check_preset(preset: &str) -> Result<(), String> {
    match preset {
        PRESET_SIMPLE | PRESET_PRODUCTION | PRESET_REGULATED | PRESET_CLOUD => Ok(()),
        other => Err(format!(
            "bootstrap preset {other:?} is not recognised (expected `simple`, `production`, `regulated`, or `cloud`)"
        )),
    }
}

/// Apply the bootstrap preset selected by `REDDB_BOOTSTRAP_PRESET` (or
/// legacy `REDDB_PRESET`; default `simple`). Idempotent — if
/// `system.bootstrap.completed` is already set, this is a one-line
/// `tracing::info!` no-op and the server proceeds (issue #650
/// acceptance #5).
///
/// Caller must have already short-circuited the `--no-auth` / `--dev`
/// path (issue #663): when that flag is set, the preset must be skipped
/// entirely — no admin created, no bootstrap state written.
pub(crate) fn apply_preset(
    runtime: &RedDBRuntime,
    auth_store: &Arc<AuthStore>,
) -> Result<(), String> {
    let bootstrap = BootstrapConfig::default();
    apply_preset_from_config(runtime, auth_store, &bootstrap)
}

fn apply_preset_from_config(
    runtime: &RedDBRuntime,
    auth_store: &Arc<AuthStore>,
    bootstrap: &BootstrapConfig,
) -> Result<(), String> {
    let store = runtime.db().store();

    if store
        .try_get_config(BOOTSTRAP_COMPLETED_KEY)
        .map_err(|error| error.to_string())?
        .is_some()
    {
        crate::cli::bootstrap_manifest::rehydrate_manifest_registry(
            runtime,
            &runtime.config_registry(),
        )?;
        tracing::info!("bootstrap state present, skipping preset application");
        return Ok(());
    }

    if let Some(path) = bootstrap.selected_manifest() {
        if let Some(mut manifest_bootstrap) =
            crate::cli::bootstrap_manifest::bootstrap_config_from_manifest_file(&path)?
        {
            // The manifest has no place for the certificate file, so the option
            // counts here too.
            manifest_bootstrap.cert_out = bootstrap.cert_out.clone();
            // `production` and `cloud` turn the login on themselves.
            if manifest_bootstrap.names_admin() {
                // `simple` writes no administrator into a vault without a
                // certificate file, `regulated` needs its own setup.
                let way_out = match manifest_bootstrap.resolved_preset().as_str() {
                    PRESET_SIMPLE => Some("Use the preset `production`, or start it with --vault --require-auth and --bootstrap-cert-out <file>"),
                    PRESET_REGULATED => Some("Use the preset `production`"),
                    _ => None,
                };
                if let Some(way_out) = way_out {
                    require_login_for_manifest_admin(auth_store, way_out)?;
                }
            }
            return apply_named_preset(runtime, auth_store, &manifest_bootstrap);
        }
        require_login_for_manifest_admin(auth_store, "Start it with --vault --require-auth")?;
        let first_admin_id = crate::cli::bootstrap_manifest::apply_manifest_file(
            runtime,
            auth_store,
            &runtime.config_registry(),
            &path,
        )?;
        persist_bootstrap_state(runtime, "manifest", Some(&first_admin_id))?;
        tracing::info!("bootstrap manifest applied");
        return Ok(());
    }

    apply_named_preset(runtime, auth_store, bootstrap)
}

/// A manifest that names an administrator asks for a login. Without one,
/// everybody would have all rights.
fn require_login_for_manifest_admin(auth_store: &AuthStore, way_out: &str) -> Result<(), String> {
    if auth_store.config().require_auth || !auth_store.needs_bootstrap() {
        return Ok(());
    }
    Err(format!("the bootstrap manifest names an administrator, but this server doesn't require a login. {way_out}"))
}

/// Apply the preset of `bootstrap`, without looking for a manifest: the values of
/// a manifest arrive here too, and `REDDB_BOOTSTRAP_MANIFEST` still names it.
fn apply_named_preset(
    runtime: &RedDBRuntime,
    auth_store: &Arc<AuthStore>,
    bootstrap: &BootstrapConfig,
) -> Result<(), String> {
    let preset = bootstrap.resolved_preset();

    // The encrypted auth state is independently durable. If it already says
    // bootstrap completed, never reopen preset bootstrap merely because the
    // adjacent config marker was not flushed before an abrupt process exit.
    if !auth_store.needs_bootstrap() {
        persist_bootstrap_state(runtime, &preset, None)?;
        tracing::info!(preset = %preset, "durable auth state present, skipping preset bootstrap");
        return Ok(());
    }

    // The simple preset creates an administrator only from credentials that the
    // operator gave. With auth on, leave the completion marker absent until a
    // durable vault user exists so a crash before the first HTTP/gRPC bootstrap,
    // or a later start with required auth, does not turn into a permanent
    // lockout. Older volatile-auth installs that already carry the marker still
    // fail closed in `ensure_persisted_auth_state` above.
    let require_auth = auth_store.config().require_auth;
    if preset == PRESET_SIMPLE && (require_auth || auth_store.is_enabled()) {
        if !bootstrap_simple_admin(auth_store, bootstrap)? && require_auth {
            tracing::warn!(
                "required-auth simple preset is awaiting first-admin bootstrap; without REDDB_BOOTSTRAP_TOKEN it is accepted from loopback only"
            );
        }
        return Ok(());
    }

    let mut certificate_output = if matches!(preset.as_str(), PRESET_PRODUCTION | PRESET_CLOUD)
        && auth_store.bootstrap_requires_certificate_delivery()
    {
        require_bootstrap_certificate_output(bootstrap, &preset)?;
        Some(open_bootstrap_certificate_output(bootstrap)?)
    } else {
        None
    };
    let first_admin_id = match preset.as_str() {
        PRESET_SIMPLE => {
            // `simple` is the default low-friction preset. Auth knobs
            // remain whatever the CLI/env set; we only persist the
            // bootstrap state so subsequent boots are idempotent.
            None
        }
        PRESET_PRODUCTION => Some(apply_production_preset_from_config(
            auth_store,
            bootstrap,
            &mut certificate_output,
        )?),
        PRESET_CLOUD => Some(apply_cloud_preset(
            runtime,
            auth_store,
            bootstrap,
            &mut certificate_output,
        )?),
        PRESET_REGULATED => {
            apply_regulated_preset(runtime, auth_store)?;
            None
        }
        _ => return check_preset(&preset),
    };

    // Every preset mutation must be durable before the adjacent completion
    // marker can make bootstrap permanently ineligible on a later restart.
    auth_store
        .persist_to_vault_result()
        .map_err(|err| format!("persist bootstrap auth state: {err}"))?;
    persist_bootstrap_state(runtime, &preset, first_admin_id.as_deref())?;
    tracing::info!(preset = %preset, "bootstrap preset applied");
    Ok(())
}

/// Create the first administrator from operator-supplied credentials under the
/// `simple` preset. Returns `false` when there is nothing to apply.
///
/// The completion marker stays absent on purpose: a vault-backed store proves
/// completion by itself on the next boot, while a volatile store has to create
/// the administrator again.
fn bootstrap_simple_admin(
    auth_store: &Arc<AuthStore>,
    bootstrap: &BootstrapConfig,
) -> Result<bool, String> {
    let (username, password) = match (
        bootstrap.production_username(),
        bootstrap.production_password(),
    ) {
        (Some(username), Some(password)) => (username, password),
        (None, None) => return Ok(false),
        _ => {
            tracing::error!(
                "first-admin credentials are incomplete: both REDDB_USERNAME and REDDB_PASSWORD are required"
            );
            return Ok(false);
        }
    };
    let mut certificate_output = if auth_store.bootstrap_requires_certificate_delivery() {
        if bootstrap.selected_cert_out().is_none() {
            tracing::error!(
                "first-admin credentials were not applied: the vault is enabled and needs REDDB_BOOTSTRAP_CERT_OUT to deliver its certificate"
            );
            return Ok(false);
        }
        Some(open_bootstrap_certificate_output(bootstrap)?)
    } else {
        None
    };
    bootstrap_with_certificate_output(auth_store, &username, &password, &mut certificate_output)?;
    auth_store
        .persist_to_vault_result()
        .map_err(|err| format!("persist bootstrap auth state: {err}"))?;
    tracing::info!("first administrator created from operator-supplied credentials");
    Ok(true)
}

struct BootstrapCertificateOutput {
    path: PathBuf,
    file: Option<std::fs::File>,
    committed: bool,
}

impl Drop for BootstrapCertificateOutput {
    fn drop(&mut self) {
        if self.committed {
            return;
        }
        self.file.take();
        let _ = std::fs::remove_file(&self.path);
    }
}

/// Reserve the secure certificate destination before mutating bootstrap state.
/// A failed preset application removes the empty reservation on drop.
fn open_bootstrap_certificate_output(
    bootstrap: &BootstrapConfig,
) -> Result<BootstrapCertificateOutput, String> {
    let Some(path) = bootstrap.selected_cert_out() else {
        return Err("bootstrap certificate output is not configured".to_string());
    };
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let file = options
        .open(&path)
        .map_err(|err| format!("create --bootstrap-cert-out {}: {err}", path.display()))?;
    Ok(BootstrapCertificateOutput {
        path,
        file: Some(file),
        committed: false,
    })
}

fn stage_bootstrap_certificate(
    output: &mut BootstrapCertificateOutput,
    certificate_hex: &str,
) -> Result<(), String> {
    use std::io::Write;
    let path = output.path.clone();
    let file = output
        .file
        .as_mut()
        .ok_or_else(|| "bootstrap certificate output is closed".to_string())?;
    writeln!(file, "{certificate_hex}")
        .map_err(|err| format!("write --bootstrap-cert-out {}: {err}", path.display()))?;
    file.sync_all()
        .map_err(|err| format!("sync --bootstrap-cert-out {}: {err}", path.display()))?;
    Ok(())
}

fn commit_bootstrap_certificate(mut output: BootstrapCertificateOutput) {
    let path = output.path.clone();
    output.committed = true;
    tracing::info!(
        target: "reddb::bootstrap",
        path = %path.display(),
        "first-boot self-bootstrap: wrote unseal certificate to --bootstrap-cert-out (consume via REDDB_CERTIFICATE_FILE on the next boot)"
    );
}

fn bootstrap_with_certificate_output(
    auth_store: &Arc<AuthStore>,
    username: &str,
    password: &str,
    certificate_output: &mut Option<BootstrapCertificateOutput>,
) -> Result<crate::auth::store::BootstrapResult, String> {
    let mut certificate_staged = false;
    let result = auth_store
        .bootstrap_with_certificate_delivery(username, password, |certificate| {
            let output = certificate_output.as_mut().ok_or_else(|| {
                crate::auth::AuthError::Internal(
                    "bootstrap certificate output was not prepared".to_string(),
                )
            })?;
            stage_bootstrap_certificate(output, certificate)
                .map_err(crate::auth::AuthError::Internal)?;
            certificate_staged = true;
            Ok(())
        })
        .map_err(|err| format!("bootstrap first admin: {err}"))?;

    // When the store was opened with an operator-supplied certificate there
    // is no newly generated seal to deliver before activation. Mirror that
    // existing credential into the requested file after bootstrap.
    if !certificate_staged {
        if let (Some(certificate), Some(output)) =
            (result.certificate.as_deref(), certificate_output.as_mut())
        {
            stage_bootstrap_certificate(output, certificate)?;
            certificate_staged = true;
        }
    }
    if certificate_staged {
        let output = certificate_output
            .take()
            .ok_or_else(|| "bootstrap certificate output was not prepared".to_string())?;
        commit_bootstrap_certificate(output);
    }
    Ok(result)
}

fn ensure_persisted_auth_state(
    bootstrap_completed: bool,
    require_auth: bool,
    needs_bootstrap: bool,
) -> Result<(), String> {
    if bootstrap_completed && require_auth && needs_bootstrap {
        return Err(
            "persistent database is marked bootstrapped but its authentication state is empty; refusing to reopen public bootstrap"
                .to_string(),
        );
    }
    Ok(())
}

fn require_bootstrap_certificate_output(
    bootstrap: &BootstrapConfig,
    preset: &str,
) -> Result<(), String> {
    if bootstrap.selected_cert_out().is_some() {
        return Ok(());
    }
    Err(format!(
        "bootstrap preset `{preset}` requires --bootstrap-cert-out (or REDDB_BOOTSTRAP_CERT_OUT); vault certificates are never written to logs"
    ))
}

fn apply_production_preset_from_config(
    auth_store: &Arc<AuthStore>,
    bootstrap: &BootstrapConfig,
    certificate_output: &mut Option<BootstrapCertificateOutput>,
) -> Result<String, String> {
    use crate::auth::store::PrincipalRef;
    use crate::auth::UserId;

    let username = bootstrap.production_username().ok_or_else(|| {
        "production preset requires --bootstrap-admin or REDDB_USERNAME (or REDDB_USERNAME_FILE)"
            .to_string()
    })?;
    let password = bootstrap.production_password().ok_or_else(|| {
        "production preset requires --bootstrap-admin-password or REDDB_PASSWORD (or REDDB_PASSWORD_FILE)"
            .to_string()
    })?;

    // (1) Create the first admin as an ordinary platform-scoped user.
    // Managed guardrails are policy-derived; bootstrap does not stamp a
    // parallel ownership flag.
    let result =
        bootstrap_with_certificate_output(auth_store, &username, &password, certificate_output)?;
    if result.certificate.is_some() {
        tracing::warn!(
            "vault certificate issued by REDDB_PRESET=production and written to the configured certificate output"
        );
    }
    let first_admin = UserId::platform(result.user.username.clone());

    // (2) Install the allow-all policy as an ordinary policy row.
    install_allow_all_policy(auth_store)?;

    // (3) Attach the policy to the first admin.
    auth_store
        .attach_policy(
            PrincipalRef::User(first_admin.clone()),
            FIRST_ADMIN_ALLOW_ALL_POLICY,
        )
        .map_err(|err| format!("attach allow-all policy: {err}"))?;

    Ok(first_admin.to_string())
}

fn apply_cloud_preset(
    runtime: &RedDBRuntime,
    auth_store: &Arc<AuthStore>,
    bootstrap: &BootstrapConfig,
    certificate_output: &mut Option<BootstrapCertificateOutput>,
) -> Result<String, String> {
    use crate::auth::store::PrincipalRef;
    use crate::auth::{Role, UserId};

    let head_username = bootstrap.cloud_head_username().ok_or_else(|| {
        "cloud preset requires --cloud-head-admin or REDDB_CLOUD_HEAD_ADMIN (or REDDB_USERNAME)"
            .to_string()
    })?;
    let head_password = bootstrap.cloud_head_password().ok_or_else(|| {
        "cloud preset requires --cloud-head-admin-password or REDDB_CLOUD_HEAD_ADMIN_PASSWORD (or REDDB_PASSWORD)"
            .to_string()
    })?;
    let customer_username = bootstrap.customer_username().ok_or_else(|| {
        "cloud preset requires --customer-admin or REDDB_CUSTOMER_ADMIN".to_string()
    })?;
    let customer_password = bootstrap.customer_password().ok_or_else(|| {
        "cloud preset requires --customer-admin-password or REDDB_CUSTOMER_ADMIN_PASSWORD"
            .to_string()
    })?;
    if head_username == customer_username {
        return Err("cloud preset requires distinct head and customer admin usernames".to_string());
    }

    let head = bootstrap_with_certificate_output(
        auth_store,
        &head_username,
        &head_password,
        certificate_output,
    )
    .map_err(|err| format!("bootstrap cloud head admin: {err}"))?;
    let head_id = UserId::platform(head.user.username.clone());

    auth_store
        .create_user(&customer_username, &customer_password, Role::Admin)
        .map_err(|err| format!("create cloud customer admin: {err}"))?;
    let customer_id = UserId::platform(customer_username.clone());

    install_allow_all_policy(auth_store)?;
    for user_id in [&head_id, &customer_id] {
        auth_store
            .attach_policy(
                PrincipalRef::User(user_id.clone()),
                FIRST_ADMIN_ALLOW_ALL_POLICY,
            )
            .map_err(|err| format!("attach allow-all policy: {err}"))?;
    }
    install_cloud_guardrails(runtime, auth_store, &head_id)?;
    auth_store
        .attach_policy(
            PrincipalRef::User(customer_id),
            CLOUD_PROTECT_MANAGED_POLICY,
        )
        .map_err(|err| format!("attach cloud guardrail policy: {err}"))?;

    Ok(head_id.to_string())
}

pub(crate) fn install_allow_all_policy(auth_store: &AuthStore) -> Result<(), String> {
    auth_store
        .put_policy(crate::auth::store::first_admin_allow_all_policy())
        .map_err(|err| format!("install allow-all policy: {err}"))
}

fn install_cloud_guardrails(
    runtime: &RedDBRuntime,
    auth_store: &Arc<AuthStore>,
    head_admin: &crate::auth::UserId,
) -> Result<(), String> {
    use crate::auth::policies::Policy;
    use crate::auth::registry::EvidenceRequirement;

    let policy = Policy::from_json_str(&format!(
        r#"{{
            "id": "{id}",
            "version": 1,
            "statements": [
                {{
                    "effect": "deny",
                    "actions": ["policy:put", "policy:drop", "policy:attach", "policy:detach"],
                    "resources": ["policy:{id}"]
                }},
                {{
                    "effect": "deny",
                    "actions": [
                        "user:delete",
                        "user:disable",
                        "user:password:change",
                        "user:role:update"
                    ],
                    "resources": ["user:{head_admin}"]
                }},
                {{
                    "effect": "deny",
                    "actions": ["config:write"],
                    "resources": ["config:{cloud}.*"]
                }}
            ]
        }}"#,
        id = CLOUD_PROTECT_MANAGED_POLICY,
        head_admin = head_admin,
        cloud = CLOUD_CONFIG_NAMESPACE,
    ))
    .map_err(|err| format!("compile cloud guardrail policy: {err}"))?;
    auth_store
        .put_policy(policy)
        .map_err(|err| format!("install cloud guardrail policy: {err}"))?;

    let now_ms = crate::utils::now_unix_millis() as u128;
    let entries = vec![
        regulated_registry_entry(
            CLOUD_PROTECT_MANAGED_POLICY,
            crate::auth::managed_policy::RESOURCE_TYPE_POLICY,
            "policy",
            "policy:*",
            &format!("policy:{CLOUD_PROTECT_MANAGED_POLICY}"),
            EvidenceRequirement::Metadata,
            now_ms,
        ),
        regulated_registry_entry(
            CLOUD_CONFIG_NAMESPACE,
            crate::auth::managed_config::RESOURCE_TYPE_CONFIG_NAMESPACE,
            "config_namespace",
            "config:write",
            &format!("config:{CLOUD_CONFIG_NAMESPACE}.*"),
            EvidenceRequirement::Metadata,
            now_ms,
        ),
    ];
    for entry in entries.iter().cloned() {
        runtime
            .config_registry()
            .restore_bootstrap_entry(entry)
            .map_err(|err| format!("install cloud registry entry: {err}"))?;
    }
    crate::cli::bootstrap_manifest::persist_registry_state(runtime, &entries)?;
    Ok(())
}

fn apply_regulated_preset(
    runtime: &RedDBRuntime,
    auth_store: &Arc<AuthStore>,
) -> Result<(), String> {
    use crate::auth::policies::Policy;
    use crate::auth::registry::EvidenceRequirement;
    use crate::auth::store::{PrincipalRef, PUBLIC_IAM_GROUP};

    runtime.query_audit().enable_infrastructure();

    let policy = Policy::from_json_str(&format!(
        r#"{{
            "id": "{id}",
            "version": 1,
            "statements": [
                {{
                    "effect": "deny",
                    "actions": ["policy:put", "policy:drop", "policy:attach", "policy:detach"],
                    "resources": ["policy:{id}"]
                }},
                {{
                    "effect": "deny",
                    "actions": ["config:write"],
                    "resources": [
                        "config:{audit}.*",
                        "config:{evidence}.*",
                        "config:{query_audit}.*"
                    ]
                }}
            ]
        }}"#,
        id = REGULATED_PROTECT_MANAGED_POLICY,
        audit = REGULATED_AUDIT_CONFIG_NAMESPACE,
        evidence = REGULATED_EVIDENCE_CONFIG_NAMESPACE,
        query_audit = REGULATED_QUERY_AUDIT_CONFIG_NAMESPACE,
    ))
    .map_err(|err| format!("compile regulated guardrail policy: {err}"))?;
    auth_store
        .put_policy(policy)
        .map_err(|err| format!("install regulated guardrail policy: {err}"))?;
    auth_store
        .attach_policy(
            PrincipalRef::Group(PUBLIC_IAM_GROUP.to_string()),
            REGULATED_PROTECT_MANAGED_POLICY,
        )
        .map_err(|err| format!("attach regulated guardrail policy: {err}"))?;

    let now_ms = crate::utils::now_unix_millis() as u128;
    let entries = vec![
        regulated_registry_entry(
            REGULATED_PROTECT_MANAGED_POLICY,
            crate::auth::managed_policy::RESOURCE_TYPE_POLICY,
            "iam_policy",
            "policy:*",
            &format!("policy:{REGULATED_PROTECT_MANAGED_POLICY}"),
            EvidenceRequirement::Metadata,
            now_ms,
        ),
        regulated_registry_entry(
            REGULATED_AUDIT_CONFIG_NAMESPACE,
            crate::auth::managed_config::RESOURCE_TYPE_CONFIG_NAMESPACE,
            "config_namespace",
            "config:write",
            &format!("config:{REGULATED_AUDIT_CONFIG_NAMESPACE}.*"),
            EvidenceRequirement::Metadata,
            now_ms,
        ),
        regulated_registry_entry(
            REGULATED_EVIDENCE_CONFIG_NAMESPACE,
            crate::auth::managed_config::RESOURCE_TYPE_CONFIG_NAMESPACE,
            "config_namespace",
            "config:write",
            &format!("config:{REGULATED_EVIDENCE_CONFIG_NAMESPACE}.*"),
            EvidenceRequirement::Metadata,
            now_ms,
        ),
        regulated_registry_entry(
            REGULATED_QUERY_AUDIT_CONFIG_NAMESPACE,
            crate::auth::managed_config::RESOURCE_TYPE_CONFIG_NAMESPACE,
            "config_namespace",
            "config:write",
            &format!("config:{REGULATED_QUERY_AUDIT_CONFIG_NAMESPACE}.*"),
            EvidenceRequirement::Metadata,
            now_ms,
        ),
    ];

    for entry in entries.iter().cloned() {
        runtime
            .config_registry()
            .restore_bootstrap_entry(entry)
            .map_err(|err| format!("install regulated registry entry: {err}"))?;
    }
    crate::cli::bootstrap_manifest::persist_registry_state(runtime, &entries)?;
    Ok(())
}

fn regulated_registry_entry(
    id: &str,
    resource_type: &str,
    schema: &str,
    required_action: &str,
    required_resource: &str,
    evidence_requirement: crate::auth::registry::EvidenceRequirement,
    updated_at_ms: u128,
) -> crate::auth::registry::ConfigRegistryEntry {
    crate::auth::registry::ConfigRegistryEntry {
        id: id.to_string(),
        version: 1,
        resource_type: resource_type.to_string(),
        schema: schema.to_string(),
        mutability: crate::auth::registry::Mutability::Immutable,
        sensitivity: crate::auth::registry::Sensitivity::Internal,
        managed: true,
        required_action: required_action.to_string(),
        required_resource: required_resource.to_string(),
        evidence_requirement,
        updated_by: "system:regulated-preset".to_string(),
        updated_at_ms,
    }
}

fn persist_bootstrap_state(
    runtime: &RedDBRuntime,
    preset: &str,
    first_admin_id: Option<&str>,
) -> Result<(), String> {
    let store = runtime.db().store();
    let mut tree = crate::serde_json::Map::new();
    tree.insert(
        BOOTSTRAP_COMPLETED_KEY.to_string(),
        crate::serde_json::Value::Bool(true),
    );
    tree.insert(
        BOOTSTRAP_PRESET_KEY.to_string(),
        crate::serde_json::Value::String(preset.to_string()),
    );
    if let Some(id) = first_admin_id {
        tree.insert(
            BOOTSTRAP_FIRST_ADMIN_KEY.to_string(),
            crate::serde_json::Value::String(id.to_string()),
        );
    }
    let json = crate::serde_json::Value::Object(tree);
    store
        .try_set_config_tree("", &json)
        .map_err(|error| error.to_string())?;
    Ok(())
}

/// Read `logging.*` keys from the persistent config store and
/// merge them into the CLI-built `TelemetryConfig`. Merge priority:
/// explicit CLI flag > red.config > built-in default.
///
/// The "was a flag passed" signal comes from the `*_explicit` bools
/// on `TelemetryConfig`, populated by the CLI parser. This replaces
/// an earlier equality-to-default heuristic that silently dropped
/// config whenever the CLI-derived default diverged from
/// `TelemetryConfig::default()` (e.g. path-derived `log_dir`,
/// non-TTY `format`) and that silently overrode `--no-log-file`.
pub(crate) fn merge_telemetry_with_config(
    mut cli: crate::telemetry::TelemetryConfig,
    runtime: &RedDBRuntime,
) -> crate::telemetry::TelemetryConfig {
    use reddb_types::Value;

    let store = runtime.db().store();

    if !cli.level_explicit {
        if let Some(Value::Text(v)) = store.get_config("logging.level") {
            cli.level_filter = v.to_string();
        }
    }
    if !cli.format_explicit {
        if let Some(Value::Text(v)) = store.get_config("logging.format") {
            if let Some(parsed) = crate::telemetry::LogFormat::parse(&v) {
                cli.format = parsed;
            }
        }
    }
    if !cli.rotation_keep_days_explicit {
        match store.get_config("logging.keep_days") {
            Some(Value::Integer(n)) if n >= 0 && n <= u16::MAX as i64 => {
                cli.rotation_keep_days = n as u16
            }
            Some(Value::UnsignedInteger(n)) if n <= u16::MAX as u64 => {
                cli.rotation_keep_days = n as u16
            }
            Some(Value::Text(v)) => {
                if let Ok(n) = v.parse::<u16>() {
                    cli.rotation_keep_days = n;
                }
            }
            _ => {}
        }
    }
    if !cli.file_prefix_explicit {
        if let Some(Value::Text(v)) = store.get_config("logging.file_prefix") {
            if !v.is_empty() {
                cli.file_prefix = v.to_string();
            }
        }
    }
    // --no-log-file is a kill-switch: config cannot resurrect the
    // file sink. Explicit --log-dir also wins.
    if !cli.log_dir_explicit && !cli.log_file_disabled {
        if let Some(Value::Text(v)) = store.get_config("logging.dir") {
            if !v.is_empty() {
                cli.log_dir = Some(std::path::PathBuf::from(v.as_ref()));
            }
        }
    }

    cli
}

#[cfg(test)]
mod telemetry_merge_tests {
    use super::*;
    use crate::telemetry::{LogFormat, TelemetryConfig};

    fn fresh_runtime() -> RedDBRuntime {
        RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime")
    }

    fn set_str(runtime: &RedDBRuntime, key: &str, value: &str) {
        runtime
            .db()
            .store()
            .set_config_tree(key, &crate::serde_json::Value::String(value.to_string()));
    }

    fn cli_base() -> TelemetryConfig {
        // Emulate default_telemetry_for_path(Some(path)) on a non-TTY host:
        // log_dir = Some(...), format = Json. Nothing marked explicit.
        TelemetryConfig {
            log_dir: Some(std::path::PathBuf::from("/tmp/reddb-default/logs")),
            format: LogFormat::Json,
            ..Default::default()
        }
    }

    #[test]
    fn config_log_dir_promoted_when_flag_absent() {
        let runtime = fresh_runtime();
        set_str(&runtime, "logging.dir", "/var/log/reddb");
        let merged = merge_telemetry_with_config(cli_base(), &runtime);
        assert_eq!(
            merged.log_dir.as_deref(),
            Some(std::path::Path::new("/var/log/reddb"))
        );
    }

    #[test]
    fn explicit_log_dir_wins_over_config() {
        let runtime = fresh_runtime();
        set_str(&runtime, "logging.dir", "/var/log/reddb");
        let mut cli = cli_base();
        cli.log_dir = Some(std::path::PathBuf::from("/custom/dir"));
        cli.log_dir_explicit = true;
        let merged = merge_telemetry_with_config(cli, &runtime);
        assert_eq!(
            merged.log_dir.as_deref(),
            Some(std::path::Path::new("/custom/dir"))
        );
    }

    #[test]
    fn no_log_file_beats_config_log_dir() {
        let runtime = fresh_runtime();
        set_str(&runtime, "logging.dir", "/var/log/reddb");
        let mut cli = cli_base();
        cli.log_dir = None;
        cli.log_file_disabled = true;
        let merged = merge_telemetry_with_config(cli, &runtime);
        assert!(
            merged.log_dir.is_none(),
            "--no-log-file must veto config dir"
        );
    }

    #[test]
    fn config_format_promoted_on_non_tty_default() {
        // On non-TTY, default_telemetry_for_path yields format=Json even
        // though TelemetryConfig::default() is Pretty. The old equality
        // check silently dropped config here.
        let runtime = fresh_runtime();
        set_str(&runtime, "logging.format", "pretty");
        let merged = merge_telemetry_with_config(cli_base(), &runtime);
        assert_eq!(merged.format, LogFormat::Pretty);
    }

    #[test]
    fn explicit_format_wins_over_config() {
        let runtime = fresh_runtime();
        set_str(&runtime, "logging.format", "pretty");
        let mut cli = cli_base();
        cli.format = LogFormat::Json;
        cli.format_explicit = true;
        let merged = merge_telemetry_with_config(cli, &runtime);
        assert_eq!(merged.format, LogFormat::Json);
    }
}

#[inline(never)]
fn build_http_server(
    runtime: RedDBRuntime,
    auth_store: Arc<AuthStore>,
    bind_addr: String,
) -> RedDBServer {
    build_http_server_with_transport_readiness(
        runtime,
        auth_store,
        bind_addr,
        TransportReadiness::default(),
    )
}

/// Apply the resolved HTTP limits to a freshly-built `RedDBServer`.
///
/// Centralised here so every `run_*` path goes through the same
/// resolver and the structured startup log line carries the same
/// `http_limits.*` fields regardless of transport combination.
fn apply_http_limits(
    server: RedDBServer,
    config: &ServerCommandConfig,
    runtime: &RedDBRuntime,
) -> RedDBServer {
    let store = runtime.db().store();
    let tuning_plan = runtime.auto_tuning_plan();
    let resolved = crate::server::http_limits::resolve_http_limits_with_plan(
        &config.http_limits_cli,
        &tuning_plan,
        |key| match store.get_config(key) {
            Some(reddb_types::Value::Text(v)) => Some(v.to_string()),
            Some(reddb_types::Value::Integer(n)) if n >= 0 => Some(n.to_string()),
            Some(reddb_types::Value::UnsignedInteger(n)) => Some(n.to_string()),
            _ => None,
        },
    );
    tracing::info!(
        target: "reddb::http_limits",
        max_handlers = resolved.max_handlers,
        execution_workers = resolved.execution_workers,
        write_workers = resolved.write_workers,
        handler_timeout_ms = resolved.handler_timeout_ms,
        retry_after_secs = resolved.retry_after_secs,
        max_inflight_per_principal = resolved.max_inflight_per_principal,
        "http_limits resolved"
    );
    server.with_http_limits(resolved)
}

/// Parse a comma-separated list of WebSocket `Origin` values, trimming
/// whitespace and dropping empty entries.
pub fn parse_ws_allowed_origins(raw: &str) -> Vec<String> {
    let mut origins = Vec::new();
    for entry in raw.split(',') {
        let trimmed = entry.trim();
        if !trimmed.is_empty() && !origins.iter().any(|existing| existing == trimmed) {
            origins.push(trimmed.to_string());
        }
    }
    origins
}

/// Resolve and apply the RedWire-over-WSS `Origin` allowlist (ADR 0036).
/// Preserves default-deny (route unmounted -> 404) when neither CLI nor
/// `REDDB_WS_ALLOWED_ORIGINS` / `RED_WS_ALLOWED_ORIGINS` specifies an origin.
fn apply_websocket_allowed_origins(
    server: RedDBServer,
    config: &ServerCommandConfig,
) -> RedDBServer {
    let origins = if !config.ws_allowed_origins.is_empty() {
        config
            .ws_allowed_origins
            .iter()
            .flat_map(|entry| parse_ws_allowed_origins(entry))
            .collect()
    } else if let Some(raw) =
        env_nonempty("REDDB_WS_ALLOWED_ORIGINS").or_else(|| env_nonempty("RED_WS_ALLOWED_ORIGINS"))
    {
        parse_ws_allowed_origins(&raw)
    } else {
        Vec::new()
    };

    if origins.is_empty() {
        server
    } else {
        tracing::info!(
            target: "reddb::ws",
            allowed_origins = origins.len(),
            path = reddb_wire::redwire::REDWIRE_WS_PATH,
            "redwire websocket upgrade route enabled"
        );
        server.with_websocket_allowed_origins(origins)
    }
}

/// `red server --ui` (issue #1047, ADR 0051): attach the resolved red-ui
/// bundle directory to an HTTP server so it also serves the bundle as
/// static assets. No-op when `--ui` is off.
///
/// An explicit `--ui-dir <DIR>` is served as-is (no download); otherwise
/// the pinned bundle is resolved from the local cache, downloading on
/// first use (ADR 0050). A resolution failure is fatal: the operator
/// explicitly asked for the UI, so silently serving API-only would be
/// surprising and would mask an offline/checksum problem.
fn apply_ui_bundle(
    server: RedDBServer,
    config: &ServerCommandConfig,
) -> Result<RedDBServer, String> {
    if !config.ui {
        return Ok(server);
    }
    let ui_dir = match &config.ui_dir {
        Some(dir) => dir.clone(),
        None => {
            let cache_root = crate::server::ui_bundle_resolver::reddb_user_cache_root()
                .unwrap_or_else(|_| std::env::temp_dir().join("reddb"));
            crate::server::ui_bundle_resolver::resolve_ui_bundle(
                &cache_root,
                &crate::server::ui_bundle_resolver::HttpFetcher,
            )
            .map_err(|err| format!("resolve red-ui bundle for --ui: {err}"))?
        }
    };
    tracing::info!(target: "reddb::ui", dir = %ui_dir.display(), "serving red-ui bundle on HTTP surface");
    Ok(server.with_ui_dir(ui_dir))
}

#[inline(never)]
fn build_http_server_with_transport_readiness(
    runtime: RedDBRuntime,
    auth_store: Arc<AuthStore>,
    bind_addr: String,
    transport_readiness: TransportReadiness,
) -> RedDBServer {
    RedDBServer::with_options(
        runtime,
        ServerOptions {
            bind_addr,
            transport_readiness,
            ..ServerOptions::default()
        },
    )
    .with_auth(auth_store)
}

/// PLAN.md Phase 6.2 — build a listener that only serves
/// `/admin/*` + `/metrics` + `/health/*`. Defaults to `127.0.0.1`
/// when the env var has no host (loopback-only by default per spec).
#[inline(never)]
fn build_admin_only_server(
    runtime: RedDBRuntime,
    auth_store: Arc<AuthStore>,
    bind_addr: String,
) -> RedDBServer {
    RedDBServer::with_options(
        runtime,
        ServerOptions {
            bind_addr,
            surface: crate::server::ServerSurface::AdminOnly,
            ..ServerOptions::default()
        },
    )
    .with_auth(auth_store)
}

/// PLAN.md Phase 6.2 — build a listener that only serves `/metrics`
/// + `/health/*`. Suitable for Prometheus scrape ports that may be
///   exposed wider than the admin port.
#[inline(never)]
fn build_metrics_only_server(
    runtime: RedDBRuntime,
    auth_store: Arc<AuthStore>,
    bind_addr: String,
) -> RedDBServer {
    RedDBServer::with_options(
        runtime,
        ServerOptions {
            bind_addr,
            surface: crate::server::ServerSurface::MetricsOnly,
            ..ServerOptions::default()
        },
    )
    .with_auth(auth_store)
}

/// Spawn dedicated admin / metrics listeners when the operator set
/// `RED_ADMIN_BIND` / `RED_METRICS_BIND`. Both are optional; when
/// unset the existing listener keeps serving everything (back-compat).
fn spawn_admin_metrics_listeners(runtime: &RedDBRuntime, auth_store: &Arc<AuthStore>) {
    if let Some(addr) = env_nonempty("RED_ADMIN_BIND") {
        let server = build_admin_only_server(runtime.clone(), auth_store.clone(), addr.clone());
        let _ = server.serve_in_background();
        tracing::info!(transport = "http", surface = "admin", bind = %addr, "listener online");
    }
    if let Some(addr) = env_nonempty("RED_METRICS_BIND") {
        let server = build_metrics_only_server(runtime.clone(), auth_store.clone(), addr.clone());
        let _ = server.serve_in_background();
        tracing::info!(transport = "http", surface = "metrics", bind = %addr, "listener online");
    }
}

/// Resolve the HTTP TLS config from CLI / env / dev defaults.
fn resolve_http_tls_config(
    config: &ServerCommandConfig,
) -> Result<crate::server::tls::HttpTlsConfig, String> {
    match (&config.http_tls_cert, &config.http_tls_key) {
        (Some(cert), Some(key)) => Ok(crate::server::tls::HttpTlsConfig {
            cert_path: cert.clone(),
            key_path: key.clone(),
            client_ca_path: config.http_tls_client_ca.clone(),
        }),
        (None, None) => {
            // Dev-mode auto-generate next to the data directory.
            let dir = config
                .path
                .as_ref()
                .and_then(|p| p.parent().map(std::path::PathBuf::from))
                .unwrap_or_else(|| std::path::PathBuf::from("."));
            let auto = crate::server::tls::auto_generate_dev_cert(&dir)
                .map_err(|err| format!("HTTP TLS dev: {err}"))?;
            Ok(crate::server::tls::HttpTlsConfig {
                cert_path: auto.cert_path,
                key_path: auto.key_path,
                client_ca_path: config.http_tls_client_ca.clone(),
            })
        }
        _ => Err("HTTP TLS requires both --http-tls-cert and --http-tls-key (or neither, with RED_HTTP_TLS_DEV=1)".to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn server_runtime_receives_the_bootstrapped_auth_authority() {
        let mut options = RedDBOptions::in_memory();
        options.auth.enabled = true;
        let (runtime, store, _telemetry) =
            build_runtime_with_telemetry(options, None).expect("server runtime");
        let installed = runtime.auth_store().expect("runtime auth authority");
        assert!(Arc::ptr_eq(&store, &installed));
    }

    #[test]
    fn runtime_workers_use_both_cores_on_small_instances() {
        assert_eq!(suggested_worker_count(1), 1);
        assert_eq!(suggested_worker_count(2), 2);
        assert_eq!(suggested_worker_count(4), 3);
    }

    #[test]
    fn render_systemd_unit_contains_expected_execstart() {
        let config = SystemdServiceConfig {
            service_name: "reddb".to_string(),
            binary_path: PathBuf::from("/usr/local/bin/red"),
            run_user: "reddb".to_string(),
            run_group: "reddb".to_string(),
            data_path: reddb_file::default_service_database_path(),
            router_bind_addr: None,
            grpc_bind_addr: Some("0.0.0.0:55055".to_string()),
            http_bind_addr: None,
            login_certificate_file: None,
        };

        let unit = render_systemd_unit(&config);
        assert!(unit.contains("ExecStart=/usr/local/bin/red server --path /var/lib/reddb/data.rdb --grpc-bind 0.0.0.0:55055"));
        assert!(unit.contains("ReadWritePaths=/var/lib/reddb"));
        for word in ["Environment", "--vault", "--require-auth"] {
            assert!(!unit.contains(word), "{word}");
        }
    }

    #[test]
    fn a_unit_with_a_login_names_the_certificate_file() {
        let config = SystemdServiceConfig {
            service_name: "reddb".to_string(),
            binary_path: PathBuf::from("/usr/local/bin/red"),
            run_user: "reddb".to_string(),
            run_group: "reddb".to_string(),
            data_path: reddb_file::default_service_database_path(),
            router_bind_addr: None,
            grpc_bind_addr: None,
            http_bind_addr: Some("127.0.0.1:5000".to_string()),
            login_certificate_file: Some(PathBuf::from(r#"/etc/reddb/100% "my" cert"#)),
        };

        let unit = render_systemd_unit(&config);
        let lines: Vec<_> = unit.lines().collect();
        assert!(
            lines.contains(&r#"Environment="REDDB_CERTIFICATE_FILE=/etc/reddb/100%% \"my\" cert""#)
        );
        assert!(lines.contains(
            &"ExecStart=/usr/local/bin/red server --path /var/lib/reddb/data.rdb --http-bind 127.0.0.1:5000 --vault --require-auth"
        ));
    }

    #[test]
    fn a_service_with_a_login_names_the_first_steps_until_the_certificate_exists() {
        let folder = tempfile::tempdir().expect("folder");
        let certificate = folder.path().join("my certificate");
        let mut config = SystemdServiceConfig {
            service_name: "reddb-api".to_string(),
            binary_path: PathBuf::from("/usr/local/bin/red"),
            run_user: "reddb".to_string(),
            run_group: "staff".to_string(),
            data_path: PathBuf::from("/srv/reddb/data.rdb"),
            router_bind_addr: None,
            grpc_bind_addr: None,
            http_bind_addr: Some("127.0.0.1:5000".to_string()),
            login_certificate_file: Some(certificate.clone()),
        };
        let steps = config.first_start_steps().expect("no certificate yet");
        for part in [
            "sudo -u reddb '/usr/local/bin/red' bootstrap --path '/srv/reddb/data.rdb' --vault",
            "--print-certificate) &&\n  printf '%s\\n' \"$certificate\" | sudo install",
            "-m 0400 -o reddb -g staff /dev/stdin",
            &format!("'{}'", certificate.display()),
            "sudo systemctl start reddb-api.service",
        ] {
            assert!(steps.contains(part), "{part}: {steps}");
        }

        std::fs::write(&certificate, "").expect("empty file");
        assert_eq!(config.first_start_steps(), Some(steps));
        std::fs::write(&certificate, "certificate").expect("certificate");
        assert_eq!(config.first_start_steps(), None);
        config.login_certificate_file = None;
        assert_eq!(config.first_start_steps(), None);
    }

    #[test]
    fn a_started_service_must_keep_its_process() {
        let active = "MainPID=41\nActiveState=active\n";
        assert!(service_stays_up(active, active));
        for later in [
            "MainPID=42\nActiveState=active\n",
            "MainPID=0\nActiveState=activating\n",
            "MainPID=0\nActiveState=failed\n",
        ] {
            assert!(!service_stays_up(active, later), "{later}");
            assert!(!service_stays_up(later, active), "{later}");
        }
        let waiting = "MainPID=0\nActiveState=activating\n";
        assert!(!service_stays_up(waiting, waiting));
        assert!(!service_is_stopped(waiting) && !service_is_stopped(active));
        for state in ["inactive", "failed"] {
            assert!(service_is_stopped(&format!(
                "MainPID=0\nActiveState={state}\n"
            )));
        }
    }

    #[test]
    fn systemd_service_config_derives_paths() {
        let config = SystemdServiceConfig {
            service_name: "reddb-api".to_string(),
            binary_path: PathBuf::from("/usr/local/bin/red"),
            run_user: "reddb".to_string(),
            run_group: "reddb".to_string(),
            data_path: PathBuf::from("/srv/reddb/live/data.rdb"),
            router_bind_addr: None,
            grpc_bind_addr: None,
            http_bind_addr: Some("127.0.0.1:5000".to_string()),
            login_certificate_file: None,
        };

        assert_eq!(config.data_dir(), PathBuf::from("/srv/reddb/live"));
        assert_eq!(
            config.unit_path(),
            PathBuf::from("/etc/systemd/system/reddb-api.service")
        );
    }

    #[test]
    fn render_systemd_unit_supports_dual_transport() {
        let config = SystemdServiceConfig {
            service_name: "reddb".to_string(),
            binary_path: PathBuf::from("/usr/local/bin/red"),
            run_user: "reddb".to_string(),
            run_group: "reddb".to_string(),
            data_path: reddb_file::default_service_database_path(),
            router_bind_addr: None,
            grpc_bind_addr: Some("0.0.0.0:55055".to_string()),
            http_bind_addr: Some("0.0.0.0:5000".to_string()),
            login_certificate_file: None,
        };

        let unit = render_systemd_unit(&config);
        assert!(unit.contains("--grpc-bind 0.0.0.0:55055"));
        assert!(unit.contains("--http-bind 0.0.0.0:5000"));
    }

    #[test]
    fn render_systemd_unit_supports_router_mode() {
        let config = SystemdServiceConfig {
            service_name: "reddb".to_string(),
            binary_path: PathBuf::from("/usr/local/bin/red"),
            run_user: "reddb".to_string(),
            run_group: "reddb".to_string(),
            data_path: reddb_file::default_service_database_path(),
            router_bind_addr: Some(DEFAULT_ROUTER_BIND_ADDR.to_string()),
            grpc_bind_addr: None,
            http_bind_addr: None,
            login_certificate_file: None,
        };

        let unit = render_systemd_unit(&config);
        assert!(unit.contains("--bind 127.0.0.1:5050"));
        assert!(!unit.contains("--grpc-bind"));
        assert!(!unit.contains("--http-bind"));
    }

    #[test]
    fn explicit_bind_collision_is_fatal() {
        let held = TcpListener::bind("127.0.0.1:0").expect("hold test port");
        let addr = held.local_addr().expect("held addr").to_string();
        let mut readiness = TransportReadiness::default();

        let error = bind_listener_for_startup(&mut readiness, "http", &addr, true).unwrap_err();

        assert!(error.contains("explicit http listener bind"));
        assert_eq!(readiness.active.len(), 0);
        assert_eq!(readiness.failed.len(), 1);
        assert!(readiness.failed[0].explicit);
        assert_eq!(readiness.failed[0].bind_addr, addr);
    }

    // ---------- Issue #663 — `--no-auth` / `--dev` ----------

    // Env access in tests is process-global; serialise the two
    // `--no-auth` tests so the REDDB_USERNAME / REDDB_PASSWORD pair
    // one of them sets cannot leak into the other under cargo's
    // default parallel runner.
    fn no_auth_env_lock() -> &'static std::sync::Mutex<()> {
        static LOCK: std::sync::OnceLock<std::sync::Mutex<()>> = std::sync::OnceLock::new();
        LOCK.get_or_init(|| std::sync::Mutex::new(()))
    }

    fn bootstrap_cert_path(label: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "reddb-{label}-{}-{}.cert",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ))
    }

    #[test]
    fn secure_presets_require_certificate_file_delivery() {
        let _guard = no_auth_env_lock().lock().unwrap_or_else(|e| e.into_inner());
        unsafe {
            std::env::remove_var(BOOTSTRAP_CERT_OUT_ENV);
        }
        let missing = BootstrapConfig::default();
        assert!(require_bootstrap_certificate_output(&missing, PRESET_PRODUCTION).is_err());

        let configured = BootstrapConfig {
            cert_out: Some(bootstrap_cert_path("required-output")),
            ..BootstrapConfig::default()
        };
        assert!(require_bootstrap_certificate_output(&configured, PRESET_PRODUCTION).is_ok());
    }

    #[test]
    fn official_images_enable_persistent_vault_auth() {
        for dockerfile in [
            include_str!("../../../Dockerfile"),
            include_str!("../../../docker/Dockerfile.release"),
            include_str!("../../../docker/Dockerfile.musl"),
        ] {
            assert!(dockerfile.contains("REDDB_AUTH=true"));
            assert!(dockerfile.contains("REDDB_REQUIRE_AUTH=true"));
            assert!(dockerfile.contains("REDDB_VAULT=true"));
            assert!(!dockerfile.contains("REDDB_VAULT=false"));
        }
    }

    #[test]
    fn completed_required_auth_database_cannot_reenter_bootstrap() {
        let error = ensure_persisted_auth_state(true, true, true)
            .expect_err("empty auth state after durable completion must fail closed");
        assert!(error.contains("refusing to reopen public bootstrap"));

        assert!(ensure_persisted_auth_state(false, true, true).is_ok());
        assert!(ensure_persisted_auth_state(true, false, true).is_ok());
        assert!(ensure_persisted_auth_state(true, true, false).is_ok());
    }

    /// A database from before v1.48.5 without a vault has no users left. Its
    /// "bootstrap is complete" must not refuse the start that requires a login.
    #[test]
    fn a_database_with_old_settings_starts_with_required_auth() {
        use crate::storage::{EntityData, EntityId, UnifiedEntity, UnifiedStore};
        use reddb_types::Value;
        let _guard = no_auth_env_lock().lock().unwrap_or_else(|e| e.into_inner());
        let directory = tempfile::tempdir().expect("fixture");
        let path = directory.path().join("old.rdb");
        {
            let store = UnifiedStore::open(&path).expect("old store");
            for (key, value) in [
                ("system.bootstrap.completed", Value::Boolean(true)),
                ("my.setting", Value::text("kept")),
            ] {
                let mut row =
                    UnifiedEntity::table_row(EntityId::new(0), "red_config", 1, Vec::new());
                if let EntityData::Row(data) = &mut row.data {
                    let named = [("key", Value::text(key)), ("value", value)];
                    let named = named.map(|(name, value)| (name.to_string(), value));
                    data.named = Some(Box::new(named.into_iter().collect()));
                }
                store.insert_auto("red_config", row).expect("old setting");
            }
            store.persist().expect("checkpoint");
        }
        let mut read_only = RedDBOptions::persistent(&path).with_read_only(true);
        drop(RedDBRuntime::with_options(read_only.clone()).expect("a tool may read it"));
        read_only.auth.require_auth = true;
        let error = build_runtime_with_telemetry(read_only, None)
            .err()
            .expect("a read-only server is refused");
        assert!(error.contains("read-only server"), "{error}");
        for start in 1..=2 {
            let mut options = RedDBOptions::persistent(&path);
            options.auth.enabled = true;
            options.auth.require_auth = true;
            let auth = Arc::new(AuthStore::new(options.auth.clone()));
            let runtime = RedDBRuntime::with_options(options).expect("open");
            let store = runtime.db().store();
            assert_eq!(store.get_config("my.setting"), Some(Value::text("kept")));
            let completed = store.get_config(BOOTSTRAP_COMPLETED_KEY).is_some();
            assert!(!completed, "start {start}");
            ensure_persisted_auth_state(completed, true, auth.needs_bootstrap()).expect("start");
            apply_preset(&runtime, &auth).expect("preset");
            auth.bootstrap("root", "local-root").expect("administrator");
            runtime.flush().expect("checkpoint");
        }
    }

    #[test]
    fn failed_certificate_delivery_reservation_is_removed() {
        let path = bootstrap_cert_path("failed-reservation");
        let bootstrap = BootstrapConfig {
            cert_out: Some(path.clone()),
            ..BootstrapConfig::default()
        };

        let output = open_bootstrap_certificate_output(&bootstrap).expect("reserve output");
        assert!(path.exists());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path)
                .expect("certificate metadata")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600);
        }
        drop(output);
        assert!(!path.exists());
    }

    #[test]
    fn configured_vault_credentials_do_not_require_certificate_output() {
        use crate::storage::engine::pager::{Pager, PagerConfig};

        let config = crate::auth::AuthConfig {
            enabled: true,
            require_auth: true,
            vault_enabled: true,
            ..crate::auth::AuthConfig::default()
        };

        let passphrase_dir = bootstrap_cert_path("passphrase-vault");
        std::fs::create_dir_all(&passphrase_dir).expect("passphrase temp directory");
        let passphrase_pager = Arc::new(
            Pager::open(passphrase_dir.join("test.rdb"), PagerConfig::default())
                .expect("passphrase pager"),
        );
        let passphrase_store = Arc::new(
            AuthStore::with_vault_passphrase(
                config.clone(),
                Arc::clone(&passphrase_pager),
                "test-passphrase",
            )
            .expect("passphrase vault"),
        );
        assert!(!passphrase_store.bootstrap_requires_certificate_delivery());
        bootstrap_with_certificate_output(&passphrase_store, "admin", "secret", &mut None)
            .expect("passphrase bootstrap without certificate output");
        drop(passphrase_store);
        drop(passphrase_pager);
        let _ = std::fs::remove_dir_all(passphrase_dir);

        let certificate_dir = bootstrap_cert_path("certificate-vault");
        std::fs::create_dir_all(&certificate_dir).expect("certificate temp directory");
        let certificate_pager = Arc::new(
            Pager::open(certificate_dir.join("test.rdb"), PagerConfig::default())
                .expect("certificate pager"),
        );
        let certificate = "11".repeat(32);
        let certificate_store = Arc::new(
            AuthStore::with_vault_certificate(config, Arc::clone(&certificate_pager), &certificate)
                .expect("certificate vault"),
        );
        assert!(!certificate_store.bootstrap_requires_certificate_delivery());
        bootstrap_with_certificate_output(&certificate_store, "admin", "secret", &mut None)
            .expect("certificate bootstrap without duplicate output");
        drop(certificate_store);
        drop(certificate_pager);
        let _ = std::fs::remove_dir_all(certificate_dir);
    }

    #[test]
    fn required_auth_simple_preset_waits_for_durable_admin() {
        let _guard = no_auth_env_lock().lock().unwrap_or_else(|e| e.into_inner());
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        let auth_store = Arc::new(AuthStore::new(crate::auth::AuthConfig {
            enabled: true,
            require_auth: true,
            vault_enabled: true,
            ..crate::auth::AuthConfig::default()
        }));

        apply_preset(&runtime, &auth_store).expect("pending simple preset");
        assert!(runtime
            .db()
            .store()
            .try_get_config(BOOTSTRAP_COMPLETED_KEY)
            .expect("completion lookup")
            .is_none());
    }

    fn row_count(runtime: &RedDBRuntime) -> usize {
        runtime
            .execute_query("SELECT * FROM t")
            .expect("select")
            .result
            .records
            .len()
    }

    fn server_with_one_row(config: &ServerCommandConfig, checkpoint: bool) {
        let runtime =
            RedDBRuntime::with_options(config.to_db_options().expect("options")).expect("runtime");
        runtime
            .execute_query("CREATE TABLE t (id INTEGER)")
            .expect("create");
        runtime
            .execute_query("INSERT INTO t (id) VALUES (1)")
            .expect("insert");
        runtime.audit_log().record_event(
            crate::runtime::audit_log::AuditEvent::builder("test/server_run")
                .principal("operator")
                .build(),
        );
        assert!(runtime
            .audit_log()
            .wait_idle(std::time::Duration::from_secs(10)));
        if checkpoint {
            runtime.checkpoint().expect("checkpoint");
        }
    }

    #[test]
    fn temp_dir_env_on_the_data_volume_never_touches_the_database() {
        let _guard = no_auth_env_lock().lock().unwrap_or_else(|e| e.into_inner());
        let volume = tempfile::tempdir().expect("data volume");
        let data_path = volume.path().join("reddb.rdb");
        let mut config = no_auth_test_config(true);
        config.path = Some(data_path.clone());
        server_with_one_row(&config, true);
        let operator_file = volume.path().join("precious-operator-file.txt");
        std::fs::write(&operator_file, b"keep me").expect("operator file");
        let support = reddb_file::layout::support_dir_for(&data_path);

        // SAFETY: env serialised by `no_auth_env_lock`.
        unsafe { std::env::set_var(reddb_file::host::SCRATCH_DIR_ENV, volume.path()) };
        let options = config.to_db_options();
        unsafe { std::env::remove_var(reddb_file::host::SCRATCH_DIR_ENV) };
        let options = options.expect("options");
        let scratch = options.scratch_dir.clone().expect("scratch dir");
        assert_eq!(scratch.parent(), Some(volume.path()));
        assert!(scratch
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name.starts_with(reddb_file::host::SCRATCH_ENTRY_PREFIX)));

        let runtime = RedDBRuntime::with_options(options).expect("reopen");
        assert_eq!(row_count(&runtime), 1);
        assert_eq!(
            std::fs::read(&operator_file).expect("operator file"),
            b"keep me"
        );
        assert!(support.join("logs").join("audit.log").is_file());
    }

    /// A paged store written by a writable server, the format the deployed
    /// control stores run with. Without a checkpoint its WAL stays pending.
    fn writable_server_store(checkpoint: bool) -> (tempfile::TempDir, std::path::PathBuf) {
        let volume = tempfile::tempdir().expect("data volume");
        let data_path = volume.path().join("reddb.rdb");
        let mut config = no_auth_test_config(true);
        config.path = Some(data_path.clone());
        config.bounded_disk_residency = true;
        server_with_one_row(&config, checkpoint);
        let support = reddb_file::layout::support_dir_for(&data_path);
        assert!(support.join(reddb_file::host::SCRATCH_DIR_NAME).is_dir());
        assert!(support.join("logs").join("audit.log").is_file());
        #[cfg(unix)]
        for dir in [
            support.join(reddb_file::host::SCRATCH_DIR_NAME),
            support.join("logs"),
        ] {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&dir).expect("mode").permissions().mode();
            assert_eq!(mode & 0o777, 0o700, "{}", dir.display());
        }
        (volume, data_path)
    }

    /// Both tools write `<destination dir>/<source file name>`.
    fn assert_offline_output(destination: &std::path::Path) {
        let output = destination.join("reddb.rdb");
        let support = reddb_file::layout::support_dir_for(&output);
        assert!(!support.join(reddb_file::host::SCRATCH_DIR_NAME).exists());
        let audit = std::fs::read_to_string(support.join("logs").join("audit.log"))
            .expect("audit log copied");
        assert!(audit.contains("test/server_run"));
        let runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(&output).with_bounded_disk_residency(true),
        )
        .expect("reopen output");
        assert_eq!(row_count(&runtime), 1);
    }

    #[test]
    fn compaction_and_recovery_accept_a_writable_server_store() {
        let _guard = no_auth_env_lock().lock().unwrap_or_else(|e| e.into_inner());

        let (volume, data_path) = writable_server_store(true);
        let destination = volume.path().join("compacted");
        crate::storage::compact::compact_paged(&data_path, &destination).expect("compact");
        assert_offline_output(&destination);

        let (volume, data_path) = writable_server_store(false);
        let destination = volume.path().join("recovered");
        crate::storage::compact::recover_paged_wal(&data_path, &destination).expect("recover");
        assert_offline_output(&destination);

        // A file the audit flow does not know is not silently dropped.
        let support = reddb_file::layout::support_dir_for(&data_path);
        std::fs::write(support.join("logs").join("notes.txt"), b"x").expect("foreign log");
        let err =
            crate::storage::compact::recover_paged_wal(&data_path, &volume.path().join("rejected"))
                .expect_err("unknown log file");
        assert!(err.to_string().contains("support logs"), "{err}");
    }

    #[test]
    fn writable_server_slow_query_log_never_lands_in_the_temp_dir() {
        let _guard = no_auth_env_lock().lock().unwrap_or_else(|e| e.into_inner());
        let legacy = reddb_file::host::temp_dir()
            .join("reddb-embedded-runtime")
            .join(format!("slow-{}", reddb_file::host::instance_id()));
        let legacy_existed = legacy.exists();
        // SAFETY: env serialised by `no_auth_env_lock`.
        unsafe { std::env::set_var("RED_SLOW_QUERY_THRESHOLD_MS", "0") };
        let (volume, data_path) = writable_server_store(true);
        unsafe { std::env::remove_var("RED_SLOW_QUERY_THRESHOLD_MS") };

        // Every statement crossed the zero threshold; the default destination
        // is stderr, so no slow-log file exists anywhere.
        assert_eq!(legacy.exists(), legacy_existed);
        let logs = reddb_file::layout::support_dir_for(&data_path).join("logs");
        let names: Vec<_> = std::fs::read_dir(&logs)
            .expect("logs")
            .map(|entry| entry.expect("entry").file_name())
            .collect();
        assert_eq!(names, [std::ffi::OsString::from("audit.log")]);
        drop(volume);
    }

    #[test]
    fn writable_server_keeps_scratch_and_audit_log_on_the_data_volume() {
        let _guard = no_auth_env_lock().lock().unwrap_or_else(|e| e.into_inner());
        let volume = tempfile::tempdir().expect("data volume");
        let data_path = volume.path().join("reddb.rdb");
        let support = reddb_file::layout::support_dir_for(&data_path);
        let scratch = support.join(reddb_file::host::SCRATCH_DIR_NAME);
        let mut config = no_auth_test_config(true);
        config.path = Some(data_path.clone());

        let options = config.to_db_options().expect("server options");
        assert_eq!(options.scratch_dir.as_deref(), Some(scratch.as_path()));
        assert_eq!(
            options.layout_overrides.logs.audit_log,
            Some(crate::storage::layout::LogDestination::File(
                support.join("logs").join("audit.log")
            ))
        );

        // A first run marks the directory as RedDB's; a crashed successor
        // then leaves a spill batch behind.
        drop(RedDBRuntime::with_options(options.clone()).expect("first run"));
        let stale = scratch.join("reddb-agg-stale");
        std::fs::create_dir_all(&stale).expect("stale spill directory");
        std::fs::write(stale.join("spill_0.bin"), b"batch").expect("stale spill");

        let runtime = RedDBRuntime::with_options(options.clone()).expect("runtime");
        assert!(!stale.exists(), "open must empty the scratch directory");
        assert_eq!(reddb_file::host::scratch_dir(), scratch);
        let Err(second) = RedDBRuntime::with_options(options) else {
            panic!("a second runtime must not claim the same scratch directory");
        };
        assert!(second.to_string().contains("scratch directory"), "{second}");
        drop(runtime);
        assert_ne!(reddb_file::host::scratch_dir(), scratch);

        config.read_only = true;
        let read_only = config.to_db_options().expect("read-only options");
        assert_eq!(read_only.scratch_dir, None);
    }

    #[test]
    fn server_options_preserve_explicit_disk_residency() {
        let _guard = no_auth_env_lock().lock().unwrap();
        let mut config = no_auth_test_config(true);
        assert!(!config.to_db_options().unwrap().bounded_disk_residency);
        config.bounded_disk_residency = true;
        assert!(config.to_db_options().unwrap().bounded_disk_residency);
    }

    #[test]
    fn replication_term_parser_defaults_and_rejects_unsafe_values() {
        assert_eq!(
            parse_replication_term(None).expect("default term"),
            crate::replication::DEFAULT_REPLICATION_TERM
        );
        assert_eq!(parse_replication_term(Some("8")).expect("explicit term"), 8);
        for raw in ["", "0", "-1", "abc"] {
            let error = parse_replication_term(Some(raw)).expect_err("invalid term");
            assert!(error.contains("positive integer"), "{error}");
        }
    }

    #[test]
    fn replication_quorum_parser_handles_async_sync_regions_timeout_and_rejects_invalid() {
        use crate::replication::quorum::QuorumMode;

        let default_q = parse_replication_quorum(None, None, None, None).expect("default async");
        assert!(default_q.is_async());

        let sync_q = parse_replication_quorum(Some("sync"), Some("2"), None, Some("7500"))
            .expect("sync quorum");
        assert_eq!(sync_q.mode, QuorumMode::Sync { min_replicas: 2 });
        assert_eq!(sync_q.timeout, Some(std::time::Duration::from_millis(7500)));

        let regions_q = parse_replication_quorum(
            Some("regions"),
            None,
            Some(" us-east-1 , eu-west-1 "),
            Some("0"),
        )
        .expect("regions quorum");
        match regions_q.mode {
            QuorumMode::Regions { required } => {
                assert!(required.contains("us-east-1"));
                assert!(required.contains("eu-west-1"));
                assert_eq!(required.len(), 2);
            }
            other => panic!("expected regions quorum, got {other:?}"),
        }
        assert_eq!(regions_q.timeout, None);

        assert!(parse_replication_quorum(Some("invalid"), None, None, None).is_err());
        assert!(parse_replication_quorum(Some("sync"), Some("0"), None, None).is_err());
        assert!(parse_replication_quorum(Some("regions"), None, Some(" , "), None).is_err());
        assert!(parse_replication_quorum(Some("sync"), Some("1"), None, Some("nan")).is_err());
    }

    #[test]
    fn ws_allowed_origins_parse_and_wire_with_default_deny() {
        let _g = no_auth_env_lock().lock().unwrap_or_else(|e| e.into_inner());
        // SAFETY: serialised by `no_auth_env_lock`.
        unsafe {
            std::env::remove_var("REDDB_WS_ALLOWED_ORIGINS");
            std::env::remove_var("RED_WS_ALLOWED_ORIGINS");
        }
        assert_eq!(
            parse_ws_allowed_origins(
                " https://app.example.com , , https://admin.example.com, https://app.example.com "
            ),
            vec![
                "https://app.example.com".to_string(),
                "https://admin.example.com".to_string(),
            ]
        );

        let runtime =
            RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory runtime");
        // Default-deny: unset config + unset env keeps allowlist empty.
        let mut config = no_auth_test_config(true);
        let server = apply_websocket_allowed_origins(RedDBServer::new(runtime.clone()), &config);
        assert!(server.websocket_allowed_origins().is_empty());

        // Env fallback populates allowlist when CLI list is empty.
        // SAFETY: serialised by `no_auth_env_lock`.
        unsafe {
            std::env::set_var(
                "REDDB_WS_ALLOWED_ORIGINS",
                "https://env.example.com, https://two.example.com",
            );
        }
        let server = apply_websocket_allowed_origins(RedDBServer::new(runtime.clone()), &config);
        assert_eq!(
            server.websocket_allowed_origins(),
            &[
                "https://env.example.com".to_string(),
                "https://two.example.com".to_string(),
            ]
        );

        // Explicit CLI config takes precedence over env.
        config.ws_allowed_origins = vec!["https://cli.example.com".to_string()];
        let server = apply_websocket_allowed_origins(RedDBServer::new(runtime), &config);
        assert_eq!(
            server.websocket_allowed_origins(),
            &["https://cli.example.com".to_string()]
        );

        // SAFETY: serialised by `no_auth_env_lock`.
        unsafe {
            std::env::remove_var("REDDB_WS_ALLOWED_ORIGINS");
        }
    }

    fn no_auth_test_config(no_auth: bool) -> ServerCommandConfig {
        ServerCommandConfig {
            path: None,
            router_bind_addr: Some(DEFAULT_ROUTER_BIND_ADDR.to_string()),
            router_bind_explicit: false,
            grpc_bind_addr: None,
            grpc_bind_explicit: false,
            grpc_tls_bind_addr: None,
            grpc_tls_cert: None,
            grpc_tls_key: None,
            grpc_tls_client_ca: None,
            http_bind_addr: None,
            http_bind_explicit: false,
            http_tls_bind_addr: None,
            http_tls_cert: None,
            http_tls_key: None,
            http_tls_client_ca: None,
            ws_allowed_origins: Vec::new(),
            wire_bind_addr: None,
            wire_bind_explicit: false,
            wire_tls_bind_addr: None,
            wire_tls_cert: None,
            wire_tls_key: None,
            pg_bind_addr: None,
            create_if_missing: true,
            bounded_disk_residency: false,
            read_only: false,
            role: "standalone".to_string(),
            primary_addr: None,
            storage_profile: StorageProfileSelection::embedded_single_file(),
            auth: false,
            require_auth: false,
            // Operator-set `--vault`: `--no-auth` must override this
            // alongside REDDB_USERNAME/PASSWORD.
            vault: true,
            no_auth,
            workers: None,
            telemetry: None,
            http_limits_cli: crate::server::HttpLimitsCliInput::default(),
            ui: false,
            ui_dir: None,
            bootstrap: BootstrapConfig::default(),
        }
    }

    #[test]
    fn no_auth_flag_disables_every_auth_knob_and_stamps_metadata() {
        let _g = no_auth_env_lock().lock().unwrap_or_else(|e| e.into_inner());
        // Pre-existing env that *would* turn auth on if `--no-auth`
        // weren't the last word. The acceptance criterion is that
        // the flag wins over env.
        // SAFETY: serialised by `no_auth_env_lock` above.
        unsafe {
            std::env::set_var("REDDB_USERNAME", "admin");
            std::env::set_var("REDDB_PASSWORD", "hunter2");
        }
        let config = no_auth_test_config(true);
        let options = config.to_db_options().expect("to_db_options");

        assert!(options.no_auth_active(), "metadata should be stamped");
        assert!(!options.auth.enabled, "auth.enabled must be forced off");
        assert!(
            !options.auth.require_auth,
            "require_auth must be forced off"
        );
        assert!(
            !options.auth.vault_enabled,
            "vault_enabled must be forced off (overrides --vault)"
        );
        assert_eq!(
            options.metadata.get(NO_AUTH_META).map(String::as_str),
            Some("true"),
        );

        // SAFETY: serialised by `no_auth_env_lock` above.
        unsafe {
            std::env::remove_var("REDDB_USERNAME");
            std::env::remove_var("REDDB_PASSWORD");
        }
    }

    #[test]
    fn default_behaviour_without_no_auth_flag_is_unchanged() {
        let _g = no_auth_env_lock().lock().unwrap_or_else(|e| e.into_inner());
        let config = no_auth_test_config(false);
        let options = config.to_db_options().expect("to_db_options");

        assert!(
            !options.no_auth_active(),
            "default boot must not be marked no-auth"
        );
        assert!(
            options.metadata.get(NO_AUTH_META).is_none(),
            "metadata key must be absent when flag is off"
        );
        // `--vault` should still take effect when `--no-auth` is not set.
        assert!(options.auth.vault_enabled);
    }

    #[test]
    fn no_auth_active_blocks_bootstrap_from_env() {
        let _g = no_auth_env_lock().lock().unwrap_or_else(|e| e.into_inner());
        // SAFETY: serialised by `no_auth_env_lock` above. The pair
        // would normally cause `AuthStore::bootstrap_from_env` to
        // create an admin; the boot pipeline must suppress that call
        // whenever `no_auth_active` is true.
        unsafe {
            std::env::set_var("REDDB_USERNAME", "admin");
            std::env::set_var("REDDB_PASSWORD", "hunter2");
        }

        let options = no_auth_test_config(true)
            .to_db_options()
            .expect("to_db_options");

        // Mirror the exact branch in `build_runtime_with_telemetry`:
        // build a non-vault AuthStore from `options.auth`, then call
        // `bootstrap_from_env` *only* when the no-auth gate is off.
        let auth_store = AuthStore::new(options.auth.clone());
        if !options.no_auth_active() {
            auth_store.bootstrap_from_env();
        }

        assert!(
            auth_store.needs_bootstrap(),
            "no admin user must be bootstrapped under --no-auth even with REDDB_USERNAME/PASSWORD set"
        );

        // SAFETY: serialised by `no_auth_env_lock` above.
        unsafe {
            std::env::remove_var("REDDB_USERNAME");
            std::env::remove_var("REDDB_PASSWORD");
        }
    }

    // ---------- Issue #650 — bootstrap presets ----------

    // Preset tests mutate process-global env (`REDDB_PRESET`,
    // `REDDB_USERNAME`, `REDDB_PASSWORD`) and the global tracing
    // subscriber. Share the no_auth lock so they don't race with each
    // other or with the --no-auth tests above.
    fn clear_preset_env() {
        // SAFETY: callers hold `no_auth_env_lock()`.
        unsafe {
            std::env::remove_var(BOOTSTRAP_PRESET_ENV);
            std::env::remove_var(PRESET_ENV);
            std::env::remove_var("REDDB_BOOTSTRAP_MANIFEST");
            std::env::remove_var("REDDB_AUTH");
            std::env::remove_var("REDDB_REQUIRE_AUTH");
            std::env::remove_var("REDDB_NO_AUTH");
            std::env::remove_var("REDDB_DEV");
            std::env::remove_var("REDDB_VAULT");
            std::env::remove_var("REDDB_USERNAME");
            std::env::remove_var("REDDB_PASSWORD");
            std::env::remove_var("REDDB_USERNAME_FILE");
            std::env::remove_var("REDDB_PASSWORD_FILE");
            std::env::remove_var(BOOTSTRAP_CERT_OUT_ENV);
            std::env::remove_var("REDDB_CLOUD_HEAD_ADMIN");
            std::env::remove_var("REDDB_CLOUD_HEAD_ADMIN_PASSWORD");
            std::env::remove_var("REDDB_CLOUD_HEAD_ADMIN_PASSWORD_FILE");
            std::env::remove_var("REDDB_CUSTOMER_ADMIN");
            std::env::remove_var("REDDB_CUSTOMER_ADMIN_PASSWORD");
            std::env::remove_var("REDDB_CUSTOMER_ADMIN_PASSWORD_FILE");
        }
    }

    fn clear_backup_env() {
        // SAFETY: callers hold `no_auth_env_lock()`.
        unsafe {
            std::env::remove_var("REDDB_BACKUP_S3_ENDPOINT");
            std::env::remove_var("REDDB_BACKUP_S3_BUCKET");
            std::env::remove_var("REDDB_BACKUP_S3_PREFIX");
            std::env::remove_var("REDDB_BACKUP_S3_ACCESS_KEY_ID");
            std::env::remove_var("REDDB_BACKUP_S3_SECRET_ACCESS_KEY");
            std::env::remove_var("REDDB_BACKUP_S3_REGION");
            std::env::remove_var("REDDB_BACKUP_CHECKPOINT_INTERVAL_SECS");
            std::env::remove_var("REDDB_BACKUP_WAL_FLUSH_INTERVAL_SECS");
            std::env::remove_var("REDDB_BACKUP_PAUSE_ON_LAG_SECS");
        }
    }

    fn fresh_runtime_and_store() -> (RedDBRuntime, Arc<AuthStore>) {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        let auth_store = Arc::new(AuthStore::new(crate::auth::AuthConfig::default()));
        (runtime, auth_store)
    }

    #[test]
    fn auth_env_knobs_enable_auth_require_auth_and_vault() {
        let _g = no_auth_env_lock().lock().unwrap_or_else(|e| e.into_inner());
        clear_preset_env();
        // SAFETY: env serialised by `no_auth_env_lock`.
        unsafe {
            std::env::set_var("REDDB_AUTH", "true");
            std::env::set_var("REDDB_REQUIRE_AUTH", "true");
            std::env::set_var("REDDB_VAULT", "true");
        }

        let mut config = no_auth_test_config(false);
        config.vault = false;
        let options = config.to_db_options().expect("to_db_options");

        assert!(options.auth.enabled);
        assert!(options.auth.require_auth);
        assert!(options.auth.vault_enabled);

        clear_preset_env();
    }

    #[test]
    fn production_and_cloud_presets_force_auth_require_auth_and_vault() {
        let _g = no_auth_env_lock().lock().unwrap_or_else(|e| e.into_inner());
        clear_preset_env();

        for preset in [PRESET_PRODUCTION, PRESET_CLOUD] {
            let mut config = no_auth_test_config(false);
            config.vault = false;
            config.bootstrap.preset = Some(preset.to_string());

            let options = config.to_db_options().expect("to_db_options");
            assert!(options.auth.enabled, "{preset} should enable auth");
            assert!(
                options.auth.require_auth,
                "{preset} should require authenticated requests"
            );
            assert!(options.auth.vault_enabled, "{preset} should enable vault");
            assert!(!options.no_auth_active());
        }

        clear_preset_env();
    }

    #[test]
    fn no_auth_env_overrides_preset_forced_auth() {
        let _g = no_auth_env_lock().lock().unwrap_or_else(|e| e.into_inner());
        clear_preset_env();
        // SAFETY: env serialised by `no_auth_env_lock`.
        unsafe {
            std::env::set_var("REDDB_NO_AUTH", "true");
            std::env::set_var(BOOTSTRAP_PRESET_ENV, PRESET_CLOUD);
        }

        let mut config = no_auth_test_config(false);
        config.auth = true;
        config.require_auth = true;
        let options = config.to_db_options().expect("to_db_options");

        assert!(options.no_auth_active());
        assert!(!options.auth.enabled);
        assert!(!options.auth.require_auth);
        assert!(!options.auth.vault_enabled);

        clear_preset_env();
    }

    #[test]
    fn simple_preset_is_default_and_persists_state() {
        let _g = no_auth_env_lock().lock().unwrap_or_else(|e| e.into_inner());
        clear_preset_env();

        let (runtime, auth_store) = fresh_runtime_and_store();
        apply_preset(&runtime, &auth_store).expect("simple preset applies cleanly");

        // No admin was created — `simple` is anonymous-friendly.
        assert!(
            auth_store.needs_bootstrap(),
            "simple preset must not create an admin"
        );

        // Bootstrap state persisted so the next boot is a no-op.
        let store = runtime.db().store();
        let completed = store
            .get_config(BOOTSTRAP_COMPLETED_KEY)
            .expect("completed key persisted");
        assert!(matches!(completed, reddb_types::Value::Boolean(true)));
        let preset = store
            .get_config(BOOTSTRAP_PRESET_KEY)
            .expect("preset key persisted");
        match preset {
            reddb_types::Value::Text(s) => assert_eq!(s.as_ref(), PRESET_SIMPLE),
            other => panic!("expected Text(simple), got {other:?}"),
        }
        assert!(!was_set_up_with_login(&store));
        for (preset, login) in [
            (PRESET_PRODUCTION, true),
            (PRESET_CLOUD, true),
            (PRESET_REGULATED, false),
        ] {
            let other = crate::storage::UnifiedStore::new();
            other.set_config_tree(BOOTSTRAP_PRESET_KEY, &crate::json!(preset));
            assert_eq!(was_set_up_with_login(&other), login, "{preset}");
        }
        assert!(
            store.get_config(BOOTSTRAP_FIRST_ADMIN_KEY).is_none(),
            "simple preset must not record a first admin"
        );

        clear_preset_env();
    }

    #[test]
    fn b140_b415_simple_preset_with_auth_honours_operator_credentials() {
        let _g = no_auth_env_lock().lock().unwrap_or_else(|e| e.into_inner());
        let with_auth = |require_auth| {
            Arc::new(AuthStore::new(crate::auth::AuthConfig {
                enabled: true,
                require_auth,
                ..crate::auth::AuthConfig::default()
            }))
        };

        for (require_auth, username, password, created) in
            [true, false].into_iter().flat_map(|require_auth| {
                [
                    (require_auth, Some("ops"), Some("test-password"), true),
                    (require_auth, Some("ops"), None, false),
                    (require_auth, None, Some("test-password"), false),
                    (require_auth, None, None, false),
                ]
            })
        {
            clear_preset_env();
            // SAFETY: env serialised by `no_auth_env_lock`.
            unsafe {
                if let Some(username) = username {
                    std::env::set_var("REDDB_USERNAME", username);
                }
                if let Some(password) = password {
                    std::env::set_var("REDDB_PASSWORD", password);
                }
            }
            let (runtime, _) = fresh_runtime_and_store();
            // The second pass is a restart: a volatile store starts empty.
            for boot in ["first", "restart"] {
                let auth_store = with_auth(require_auth);
                apply_preset(&runtime, &auth_store).expect("simple preset applies");
                // A later start can still require the login.
                let store = runtime.db().store();
                assert!(store.get_config(BOOTSTRAP_COMPLETED_KEY).is_none());
                assert_eq!(!auth_store.needs_bootstrap(), created, "{boot}");
                if created {
                    assert!(auth_store.authenticate("ops", "test-password").is_ok());
                    assert!(auth_store.bootstrap("other", "other-password").is_err());
                }
            }
        }
        clear_preset_env();
    }

    #[test]
    fn production_preset_creates_first_admin_with_allow_all_policy() {
        use crate::auth::policies::{EvalContext, ResourceRef};
        use crate::auth::UserId;

        let _g = no_auth_env_lock().lock().unwrap_or_else(|e| e.into_inner());
        clear_preset_env();
        let cert_out = bootstrap_cert_path("production-admin");
        // SAFETY: env serialised by `no_auth_env_lock`.
        unsafe {
            std::env::set_var(PRESET_ENV, PRESET_PRODUCTION);
            std::env::set_var("REDDB_USERNAME", "ops");
            std::env::set_var("REDDB_PASSWORD", "hunter2");
            std::env::set_var(BOOTSTRAP_CERT_OUT_ENV, &cert_out);
        }

        let (runtime, auth_store) = fresh_runtime_and_store();
        apply_preset(&runtime, &auth_store).expect("production preset applies cleanly");

        // Admin exists and the auth store is sealed.
        assert!(
            !auth_store.needs_bootstrap(),
            "production preset must seal bootstrap"
        );
        let users = auth_store.list_users();
        assert_eq!(users.len(), 1);
        let admin = &users[0];
        assert_eq!(admin.username, "ops");
        assert!(
            admin.tenant_id.is_none(),
            "first admin must be platform-scoped (tenant=None)"
        );

        // Allow-all policy was installed and attached to the first admin.
        let policy = auth_store
            .get_policy(FIRST_ADMIN_ALLOW_ALL_POLICY)
            .expect("allow-all policy installed");
        assert!(!policy.statements.is_empty());

        // Verify policy-derived authority via the policy evaluator —
        // not a bypass. Any action on any resource must Allow.
        let actor = UserId::platform("ops");
        let ctx = EvalContext {
            principal_tenant: None,
            current_tenant: None,
            peer_ip: None,
            mfa_present: false,
            now_ms: 1_700_000_000_000,
            principal_is_admin_role: true,
            principal_is_platform_scoped: true,
        };
        let arbitrary_resource = ResourceRef::new("config", "red.config.audit.enabled");
        assert!(
            auth_store.check_policy_authz(&actor, "config:write", &arbitrary_resource, &ctx),
            "allow-all policy must grant arbitrary actions via the evaluator"
        );

        // Persisted state records the first admin id.
        let store = runtime.db().store();
        match store
            .get_config(BOOTSTRAP_FIRST_ADMIN_KEY)
            .expect("first_admin_id persisted")
        {
            reddb_types::Value::Text(s) => assert_eq!(s.as_ref(), "ops"),
            other => panic!("expected Text(ops), got {other:?}"),
        }
        match store.get_config(BOOTSTRAP_PRESET_KEY).unwrap() {
            reddb_types::Value::Text(s) => assert_eq!(s.as_ref(), PRESET_PRODUCTION),
            other => panic!("expected Text(production), got {other:?}"),
        }

        clear_preset_env();
        let _ = std::fs::remove_file(cert_out);
    }

    #[test]
    fn bootstrap_preset_env_takes_precedence_over_legacy_preset_env() {
        let _g = no_auth_env_lock().lock().unwrap_or_else(|e| e.into_inner());
        clear_preset_env();
        // SAFETY: env serialised by `no_auth_env_lock`.
        unsafe {
            std::env::set_var(BOOTSTRAP_PRESET_ENV, PRESET_REGULATED);
            std::env::set_var(PRESET_ENV, PRESET_SIMPLE);
        }

        let options = no_auth_test_config(false)
            .to_db_options()
            .expect("regulated options");
        assert!(
            options.control_events.compliance_mode,
            "canonical REDDB_BOOTSTRAP_PRESET should win over REDDB_PRESET"
        );
        assert!(options.query_audit.enabled);

        clear_preset_env();
    }

    #[test]
    fn cloud_preset_creates_system_head_and_customer_admins() {
        use crate::auth::policies::{EvalContext, ResourceRef};
        use crate::auth::UserId;

        let _g = no_auth_env_lock().lock().unwrap_or_else(|e| e.into_inner());
        clear_preset_env();
        let cert_out = bootstrap_cert_path("cloud-admins");
        // SAFETY: env serialised by `no_auth_env_lock`.
        unsafe {
            std::env::set_var(BOOTSTRAP_PRESET_ENV, PRESET_CLOUD);
            std::env::set_var("REDDB_CLOUD_HEAD_ADMIN", "head");
            std::env::set_var("REDDB_CLOUD_HEAD_ADMIN_PASSWORD", "head-pass");
            std::env::set_var("REDDB_CUSTOMER_ADMIN", "customer");
            std::env::set_var("REDDB_CUSTOMER_ADMIN_PASSWORD", "customer-pass");
            std::env::set_var(BOOTSTRAP_CERT_OUT_ENV, &cert_out);
        }

        let (runtime, auth_store) = fresh_runtime_and_store();
        apply_preset(&runtime, &auth_store).expect("cloud preset applies cleanly");

        let head = auth_store
            .get_user(None, "head")
            .expect("head admin should exist");
        assert_eq!(head.tenant_id, None);
        let customer = auth_store
            .get_user(None, "customer")
            .expect("customer admin should exist");
        assert_eq!(customer.tenant_id, None);

        let ctx = EvalContext {
            principal_tenant: None,
            current_tenant: None,
            peer_ip: None,
            mfa_present: false,
            now_ms: 1_700_000_000_000,
            principal_is_admin_role: true,
            principal_is_platform_scoped: true,
        };
        assert!(auth_store.check_policy_authz(
            &UserId::platform("customer"),
            "config:write",
            &ResourceRef::new("config", "red.config.customer.enabled"),
            &ctx,
        ));
        assert!(
            auth_store.check_policy_authz(
                &UserId::platform("head"),
                "config:write",
                &ResourceRef::new("config", "red.config.cloud.enabled"),
                &ctx,
            ),
            "cloud head keeps allow-all authority over managed cloud config"
        );
        assert!(
            !auth_store.check_policy_authz(
                &UserId::platform("customer"),
                "config:write",
                &ResourceRef::new("config", "red.config.cloud.enabled"),
                &ctx,
            ),
            "cloud customer must be denied managed cloud config writes"
        );
        assert!(
            !auth_store.check_policy_authz(
                &UserId::platform("customer"),
                "policy:drop",
                &ResourceRef::new("policy", CLOUD_PROTECT_MANAGED_POLICY),
                &ctx,
            ),
            "cloud customer must be denied mutations of the managed guardrail policy"
        );

        assert!(auth_store.get_user(None, "head").is_some());
        assert!(auth_store
            .get_policy(CLOUD_PROTECT_MANAGED_POLICY)
            .is_some());
        assert!(runtime
            .config_registry()
            .get_active(CLOUD_CONFIG_NAMESPACE)
            .is_some());

        let store = runtime.db().store();
        match store
            .get_config(BOOTSTRAP_FIRST_ADMIN_KEY)
            .expect("head admin id persisted")
        {
            reddb_types::Value::Text(s) => assert_eq!(s.as_ref(), "head"),
            other => panic!("expected Text(head), got {other:?}"),
        }
        match store.get_config(BOOTSTRAP_PRESET_KEY).unwrap() {
            reddb_types::Value::Text(s) => assert_eq!(s.as_ref(), PRESET_CLOUD),
            other => panic!("expected Text(cloud), got {other:?}"),
        }

        clear_preset_env();
        let _ = std::fs::remove_file(cert_out);
    }

    #[test]
    fn cloud_preset_customer_cannot_disable_head_admin_or_drop_guardrail_policy() {
        use crate::auth::Role;
        use crate::runtime::mvcc::{clear_current_auth_identity, set_current_auth_identity};

        let _g = no_auth_env_lock().lock().unwrap_or_else(|e| e.into_inner());
        clear_preset_env();

        let bootstrap = BootstrapConfig {
            preset: Some(PRESET_CLOUD.to_string()),
            cloud_head_admin: Some("red_admin".to_string()),
            cloud_head_admin_password: Some("head-pass".to_string()),
            customer_admin: Some("admin".to_string()),
            customer_admin_password: Some("customer-pass".to_string()),
            cert_out: Some(bootstrap_cert_path("cloud-guardrail")),
            ..BootstrapConfig::default()
        };
        let (runtime, auth_store) = fresh_runtime_and_store();
        apply_preset_from_config(&runtime, &auth_store, &bootstrap)
            .expect("cloud preset applies cleanly");
        runtime.set_auth_store(Arc::clone(&auth_store));

        set_current_auth_identity("admin".to_string(), Role::Admin);
        let disable_head = runtime.execute_query("ALTER USER red_admin DISABLE");
        let drop_guardrail =
            runtime.execute_query(&format!("DROP POLICY '{}'", CLOUD_PROTECT_MANAGED_POLICY));
        let create_user = runtime.execute_query("CREATE USER app_user WITH PASSWORD 'p' ROLE read");
        let disable_user = runtime.execute_query("ALTER USER app_user DISABLE");
        clear_current_auth_identity();

        let disable_head_err = disable_head.expect_err("customer admin must not disable red_admin");
        assert!(
            disable_head_err.to_string().contains("user:disable"),
            "error should name the denied lifecycle action: {disable_head_err}"
        );
        assert!(
            auth_store
                .get_user(None, "red_admin")
                .expect("red_admin should still exist")
                .enabled,
            "denied mutation must leave red_admin enabled"
        );

        let drop_guardrail_err =
            drop_guardrail.expect_err("customer admin must not drop cloud guardrail policy");
        assert!(
            drop_guardrail_err.to_string().contains("managed policy"),
            "error should name the managed policy guardrail: {drop_guardrail_err}"
        );
        assert!(auth_store
            .get_policy(CLOUD_PROTECT_MANAGED_POLICY)
            .is_some());

        create_user.expect("customer admin should retain normal create-user authority");
        disable_user.expect("customer admin should retain normal user-disable authority");
        assert!(
            !auth_store
                .get_user(None, "app_user")
                .expect("app_user should exist")
                .enabled,
            "normal capability should still apply outside the reserved head admin"
        );

        let _ = bootstrap.cert_out.as_ref().map(std::fs::remove_file);
        clear_preset_env();
    }

    #[test]
    fn cloud_preset_cli_admin_alias_wins_over_cloud_env_password() {
        let _g = no_auth_env_lock().lock().unwrap_or_else(|e| e.into_inner());
        clear_preset_env();
        // SAFETY: env serialised by `no_auth_env_lock`.
        unsafe {
            std::env::set_var("REDDB_CLOUD_HEAD_ADMIN_PASSWORD", "env-head-pass");
        }

        let bootstrap = BootstrapConfig {
            preset: Some(PRESET_CLOUD.to_string()),
            admin_username: Some("head".to_string()),
            admin_password: Some("cli-head-pass".to_string()),
            customer_admin: Some("customer".to_string()),
            customer_admin_password: Some("customer-pass".to_string()),
            cert_out: Some(bootstrap_cert_path("cloud-alias")),
            ..BootstrapConfig::default()
        };
        let (runtime, auth_store) = fresh_runtime_and_store();
        apply_preset_from_config(&runtime, &auth_store, &bootstrap)
            .expect("cloud preset applies cleanly");

        auth_store
            .authenticate("head", "cli-head-pass")
            .expect("CLI alias password should win");
        assert!(
            auth_store.authenticate("head", "env-head-pass").is_err(),
            "cloud-specific env password must not beat CLI alias"
        );

        let _ = bootstrap.cert_out.as_ref().map(std::fs::remove_file);
        clear_preset_env();
    }

    #[test]
    fn bootstrap_intent_manifest_matches_cloud_flag_path() {
        let _g = no_auth_env_lock().lock().unwrap_or_else(|e| e.into_inner());
        clear_preset_env();

        let manifest_dir = tempfile::tempdir().expect("create manifest test dir");
        let head_password = manifest_dir.path().join("head.secret");
        let customer_password = manifest_dir.path().join("customer.secret");
        let manifest_path = manifest_dir.path().join("intent.json");
        std::fs::write(&head_password, "head-pass\n").expect("write head secret");
        std::fs::write(&customer_password, "customer-pass\n").expect("write customer secret");
        let manifest = ::serde_json::json!({
            "bootstrap": {
                "preset": "cloud",
                "cloud_head_admin": {
                    "username": "head",
                    "password_file": head_password,
                },
                "customer_admin": {
                    "username": "customer",
                    "password_file": customer_password,
                },
            },
        });
        std::fs::write(
            &manifest_path,
            ::serde_json::to_vec(&manifest).expect("serialize manifest"),
        )
        .expect("write manifest");

        let mut config = no_auth_test_config(false);
        config.bootstrap.manifest = Some(manifest_path.clone());
        let options = config.to_db_options().expect("manifest options");
        assert!(options.auth.enabled);
        assert!(options.auth.require_auth);
        assert!(options.auth.vault_enabled);

        let (runtime, auth_store) = fresh_runtime_and_store();
        apply_preset_from_config(&runtime, &auth_store, &config.bootstrap)
            .expect("manifest intent applies cleanly");

        auth_store
            .authenticate("head", "head-pass")
            .expect("head password comes from file");
        auth_store
            .authenticate("customer", "customer-pass")
            .expect("customer password comes from file");
        assert!(auth_store.get_user(None, "head").is_some());
        assert!(auth_store.get_user(None, "customer").is_some());
        assert!(auth_store
            .get_policy(CLOUD_PROTECT_MANAGED_POLICY)
            .is_some());
        match runtime
            .db()
            .store()
            .get_config(BOOTSTRAP_PRESET_KEY)
            .expect("preset key persisted")
        {
            reddb_types::Value::Text(s) => assert_eq!(s.as_ref(), PRESET_CLOUD),
            other => panic!("expected Text(cloud), got {other:?}"),
        }

        apply_preset_from_config(&runtime, &auth_store, &config.bootstrap)
            .expect("second boot is idempotent");

        clear_preset_env();
    }

    #[test]
    fn regulated_preset_enables_query_audit_infrastructure_without_rules() {
        let _g = no_auth_env_lock().lock().unwrap_or_else(|e| e.into_inner());
        clear_preset_env();
        // SAFETY: env serialised by `no_auth_env_lock`.
        unsafe {
            std::env::set_var(PRESET_ENV, PRESET_REGULATED);
        }

        let (runtime, auth_store) = fresh_runtime_and_store();
        apply_preset(&runtime, &auth_store).expect("regulated preset applies cleanly");

        assert!(runtime.query_audit().is_enabled());
        assert!(runtime.query_audit().rules().is_empty());
        assert!(
            runtime
                .db()
                .store()
                .get_collection(crate::runtime::query_audit::QUERY_AUDIT_COLLECTION)
                .is_some(),
            "regulated preset should create the query-audit stream"
        );

        runtime
            .execute_query("CREATE TABLE docs (id INT)")
            .expect("create table");
        runtime
            .execute_query("INSERT INTO docs (id) VALUES (1)")
            .expect("insert");
        runtime.execute_query("SELECT * FROM docs").expect("select");
        let rows = runtime
            .db()
            .store()
            .get_collection(crate::runtime::query_audit::QUERY_AUDIT_COLLECTION)
            .expect("query audit collection")
            .query_all(|_| true);
        assert!(
            rows.is_empty(),
            "regulated preset must not globally audit every query"
        );

        clear_preset_env();
    }

    #[test]
    fn managed_backup_env_rejects_primary_replica_single_file_storage() {
        let _g = no_auth_env_lock().lock().unwrap_or_else(|e| e.into_inner());
        clear_backup_env();
        // SAFETY: env serialised by `no_auth_env_lock`.
        unsafe {
            std::env::set_var("REDDB_BACKUP_S3_ENDPOINT", "https://s3.example.test");
            std::env::set_var("REDDB_BACKUP_S3_BUCKET", "reddb");
            std::env::set_var("REDDB_BACKUP_S3_PREFIX", "clusters/prod");
            std::env::set_var("REDDB_BACKUP_S3_ACCESS_KEY_ID", "AK");
            std::env::set_var("REDDB_BACKUP_S3_SECRET_ACCESS_KEY", "SK");
        }

        let mut config = no_auth_test_config(false);
        config.role = "primary".to_string();
        config.storage_profile = crate::storage::StorageDeployPreset::PrimaryReplicaDev.selection();

        let err = config.to_db_options().unwrap_err();
        assert!(err.contains("managed backup"), "got: {err}");
        assert!(err.contains("operational-directory"), "got: {err}");

        clear_backup_env();
    }

    #[test]
    fn lease_only_backend_preserves_primary_replica_single_file_storage() {
        let _g = no_auth_env_lock().lock().unwrap_or_else(|e| e.into_inner());
        clear_backup_env();
        // SAFETY: env serialised by `no_auth_env_lock`.
        unsafe {
            std::env::set_var("RED_BACKEND", "fs");
            std::env::set_var("RED_REMOTE_KEY", "lease-only-test");
        }

        let mut config = no_auth_test_config(false);
        config.role = "primary".to_string();
        config.storage_profile = crate::storage::StorageDeployPreset::PrimaryReplicaDev.selection();

        let options = config.to_db_options().expect("lease-only backend options");
        assert!(options.remote_backend_atomic.is_some());
        assert_eq!(
            options.storage_profile,
            crate::storage::StorageDeployPreset::PrimaryReplicaDev.selection()
        );

        // SAFETY: env serialised by `no_auth_env_lock`.
        unsafe {
            std::env::remove_var("RED_BACKEND");
            std::env::remove_var("RED_REMOTE_KEY");
        }
    }

    #[test]
    fn regulated_preset_installs_managed_evidence_guardrails_end_to_end() {
        use crate::auth::policies::{EvalContext, Policy, ResourceRef};
        use crate::auth::store::PrincipalRef;
        use crate::auth::{Role, UserId};
        use crate::runtime::mvcc::{clear_current_auth_identity, set_current_auth_identity};
        use reddb_types::Value;

        let _g = no_auth_env_lock().lock().unwrap_or_else(|e| e.into_inner());
        clear_preset_env();
        // SAFETY: env serialised by `no_auth_env_lock`.
        unsafe {
            std::env::set_var(PRESET_ENV, PRESET_REGULATED);
        }

        let options = no_auth_test_config(false)
            .to_db_options()
            .expect("regulated options");
        assert!(
            options.control_events.compliance_mode,
            "regulated preset must enable fail-closed control evidence before runtime boot"
        );
        assert!(
            options.query_audit.enabled && options.query_audit.rules.is_empty(),
            "regulated preset must enable query-audit infrastructure without global rules"
        );

        let runtime = RedDBRuntime::with_options(options).expect("runtime");
        let auth_store = Arc::new(AuthStore::new(crate::auth::AuthConfig::default()));
        apply_preset(&runtime, &auth_store).expect("regulated preset applies cleanly");
        runtime.set_auth_store(Arc::clone(&auth_store));

        assert!(runtime.control_events_require_persistence());
        assert!(runtime.query_audit().is_enabled());
        assert!(runtime.query_audit().rules().is_empty());
        assert!(auth_store
            .get_policy(REGULATED_PROTECT_MANAGED_POLICY)
            .is_some());

        let managed_policy = runtime
            .config_registry()
            .get_active(REGULATED_PROTECT_MANAGED_POLICY)
            .expect("regulated managed policy registry entry");
        assert!(managed_policy.managed);
        assert_eq!(managed_policy.resource_type, "policy");
        assert!(
            runtime
                .config_registry()
                .get_active(REGULATED_AUDIT_CONFIG_NAMESPACE)
                .expect("regulated audit config namespace")
                .managed
        );

        let registry_rows = runtime
            .execute_query(&format!(
                "SELECT id, managed FROM red.registry WHERE id = '{}'",
                REGULATED_PROTECT_MANAGED_POLICY
            ))
            .expect("red.registry query");
        assert_eq!(registry_rows.result.records.len(), 1);
        assert_eq!(
            registry_rows.result.records[0].get("managed"),
            Some(&Value::Boolean(true))
        );

        let managed_policy_rows = runtime
            .execute_query(&format!(
                "SELECT policy_id FROM red.managed_policies WHERE policy_id = '{}'",
                REGULATED_PROTECT_MANAGED_POLICY
            ))
            .expect("red.managed_policies query");
        assert_eq!(managed_policy_rows.result.records.len(), 1);

        let capability_rows = runtime
            .execute_query(
                "SELECT action FROM red.control_capabilities WHERE action = 'evidence:export'",
            )
            .expect("red.control_capabilities query");
        assert_eq!(capability_rows.result.records.len(), 1);

        auth_store
            .create_user("alice", "p", Role::Admin)
            .expect("create ordinary admin");
        let allow_all = Policy::from_json_str(
            r#"{
                "id": "alice-allow-all",
                "version": 1,
                "statements": [{
                    "effect": "allow",
                    "actions": ["*"],
                    "resources": ["*"]
                }]
            }"#,
        )
        .expect("allow-all policy");
        auth_store.put_policy(allow_all).expect("install allow-all");
        auth_store
            .attach_policy(
                PrincipalRef::User(UserId::platform("alice")),
                "alice-allow-all",
            )
            .expect("attach allow-all");
        let ctx = EvalContext {
            principal_tenant: None,
            current_tenant: None,
            peer_ip: None,
            mfa_present: false,
            now_ms: 1_700_000_000_000,
            principal_is_admin_role: true,
            principal_is_platform_scoped: true,
        };
        assert!(
            !auth_store.check_policy_authz(
                &UserId::platform("alice"),
                "policy:drop",
                &ResourceRef::new("policy", REGULATED_PROTECT_MANAGED_POLICY),
                &ctx,
            ),
            "managed guardrail deny policy must be effective for ordinary admins"
        );

        set_current_auth_identity("alice".to_string(), Role::Admin);
        let denied = runtime.execute_query(&format!(
            "DROP POLICY '{}'",
            REGULATED_PROTECT_MANAGED_POLICY
        ));
        clear_current_auth_identity();
        let err = denied.expect_err("managed policy guardrail must deny ordinary admin");
        assert!(
            err.to_string().contains("managed policy"),
            "error should name the managed guardrail: {err}"
        );
        assert!(
            auth_store
                .get_policy(REGULATED_PROTECT_MANAGED_POLICY)
                .is_some(),
            "denied mutation must leave managed policy installed"
        );

        let denied_events = runtime
            .execute_query(&format!(
                "SELECT action, resource, outcome FROM red.control_events \
                 WHERE action = 'policy:drop' AND resource = 'policy:{}'",
                REGULATED_PROTECT_MANAGED_POLICY
            ))
            .expect("red.control_events denied policy drop");
        assert_eq!(denied_events.result.records.len(), 1);
        assert_eq!(
            denied_events.result.records[0].get("outcome"),
            Some(&Value::text("denied"))
        );

        set_current_auth_identity("alice".to_string(), Role::Admin);
        let config_denied = runtime.execute_query("SET CONFIG audit.enabled = true");
        clear_current_auth_identity();
        let err = config_denied.expect_err("managed config guardrail must deny ordinary admin");
        assert!(
            err.to_string().contains("managed config"),
            "error should name the managed config guardrail: {err}"
        );

        let denied_config_events = runtime
            .execute_query(
                "SELECT action, resource, outcome FROM red.control_events \
                 WHERE action = 'config:write' AND resource = 'config:red.config/audit.enabled'",
            )
            .expect("red.control_events denied config write");
        assert_eq!(denied_config_events.result.records.len(), 1);
        assert_eq!(
            denied_config_events.result.records[0].get("outcome"),
            Some(&Value::text("denied"))
        );

        runtime
            .execute_query("CREATE TABLE regulated_docs (id INT)")
            .expect("create user table");
        runtime
            .execute_query("SELECT * FROM regulated_docs")
            .expect("select user table");
        let audit_rows = runtime
            .db()
            .store()
            .get_collection(crate::runtime::query_audit::QUERY_AUDIT_COLLECTION)
            .expect("query audit collection")
            .query_all(|_| true);
        assert!(
            audit_rows.is_empty(),
            "regulated preset must not globally audit data-plane queries"
        );

        clear_preset_env();
    }

    #[test]
    fn bootstrap_manifest_installs_initial_users_policies_guardrails_and_config() {
        use crate::auth::policies::{EvalContext, ResourceRef};
        use crate::auth::UserId;
        use reddb_types::Value;

        let _g = no_auth_env_lock().lock().unwrap_or_else(|e| e.into_inner());
        clear_preset_env();

        let manifest_dir = tempfile::tempdir().expect("create manifest test dir");
        let manifest_path = manifest_dir.path().join("reddb-bootstrap-manifest.json");
        std::fs::write(
            &manifest_path,
            r#"{
                "users": [
                    {
                        "username": "ops",
                        "password": "hunter2",
                        "role": "admin"
                    }
                ],
                "policies": [
                    {
                        "id": "bootstrap-registry-admin",
                        "version": 1,
                        "statements": [
                            {
                                "effect": "allow",
                                "actions": ["red.registry:*", "policy:*", "config:write", "select"],
                                "resources": ["registry:*", "policy:*", "config:*", "collection:docs"]
                            }
                        ]
                    }
                ],
                "managed_policies": [
                    {
                        "id": "managed-deny-drop",
                        "version": 1,
                        "statements": [
                            {
                                "effect": "deny",
                                "actions": ["policy:drop"],
                                "resources": ["policy:managed-deny-drop"]
                            }
                        ],
                        "required_resource": "policy:managed-deny-drop",
                        "evidence": "full"
                    }
                ],
                "attachments": [
                    {"user": "ops", "policy": "bootstrap-registry-admin"}
                ],
                "managed_config_namespaces": [
                    {
                        "id": "red.ai",
                        "required_action": "config:write",
                        "required_resource": "config:red.ai.*",
                        "evidence": "metadata"
                    }
                ],
                "config": [
                    {"key": "ai.default.provider", "value": "openai"},
                    {
                        "key": "ai.openai.default.secret_ref",
                        "secret_ref": {"collection": "red.vault", "key": "openai"}
                    }
                ],
                "actor": "ops"
            }"#,
        )
        .expect("write manifest");
        // SAFETY: env serialised by `no_auth_env_lock`.
        unsafe {
            std::env::set_var("REDDB_BOOTSTRAP_MANIFEST", &manifest_path);
        }

        let (runtime, _) = fresh_runtime_and_store();
        let auth_store = Arc::new(AuthStore::new(crate::auth::AuthConfig {
            enabled: true,
            require_auth: true,
            ..crate::auth::AuthConfig::default()
        }));
        apply_preset(&runtime, &auth_store).expect("manifest applies cleanly");

        let users = auth_store.list_users();
        assert_eq!(users.len(), 1);
        assert_eq!(users[0].username, "ops");
        assert!(users[0].tenant_id.is_none());

        let actor = UserId::platform("ops");
        let ctx = EvalContext {
            principal_tenant: None,
            current_tenant: None,
            peer_ip: None,
            mfa_present: false,
            now_ms: 1_700_000_000_000,
            principal_is_admin_role: true,
            principal_is_platform_scoped: true,
        };
        // Manifest fixture pins a canonical data-plane read action.
        assert!(auth_store.check_policy_authz(
            &actor,
            "select",
            &ResourceRef::new("collection", "docs"),
            &ctx
        ));

        let managed_policy = runtime
            .config_registry()
            .get_active("managed-deny-drop")
            .expect("managed policy registry entry");
        assert!(managed_policy.managed);
        assert_eq!(managed_policy.resource_type, "policy");
        let managed_config = runtime
            .config_registry()
            .get_active("red.ai")
            .expect("managed config namespace registry entry");
        assert!(managed_config.managed);
        assert_eq!(managed_config.resource_type, "config_namespace");

        let store = runtime.db().store();
        match store
            .get_config("ai.default.provider")
            .expect("plain config persisted")
        {
            Value::Text(s) => assert_eq!(s.as_ref(), "openai"),
            other => panic!("expected provider text, got {other:?}"),
        }
        let Value::Json(bytes) = store
            .get_config("ai.openai.default.secret_ref")
            .expect("secret ref config persisted")
        else {
            panic!("secret ref must be stored as structured JSON");
        };
        let reference: crate::serde_json::Value =
            crate::serde_json::from_slice(&bytes).expect("secret ref json");
        assert_eq!(
            reference.get("type").and_then(|v| v.as_str()),
            Some("secret_ref")
        );
        assert!(
            !String::from_utf8_lossy(&bytes).contains("hunter2"),
            "manifest password must not leak into secret ref config"
        );

        let completed = store
            .get_config(BOOTSTRAP_COMPLETED_KEY)
            .expect("bootstrap completion persisted");
        assert!(matches!(completed, Value::Boolean(true)));
        assert!(
            store
                .get_config("system.bootstrap.manifest.registry_entries")
                .is_some(),
            "managed registry entries must be persisted internally"
        );

        std::fs::remove_file(&manifest_path).expect("remove manifest after first boot");
        let restored_registry = Arc::new(crate::auth::registry::ConfigRegistry::new());
        crate::cli::bootstrap_manifest::rehydrate_manifest_registry(&runtime, &restored_registry)
            .expect("registry rehydrates without manifest file");
        assert!(restored_registry.get_active("managed-deny-drop").is_some());
        assert!(restored_registry.get_active("red.ai").is_some());

        let fresh = Arc::new(AuthStore::new(crate::auth::AuthConfig::default()));
        apply_preset(&runtime, &fresh).expect("re-run must not need manifest file");
        assert!(fresh.needs_bootstrap());

        clear_preset_env();
    }

    /// Loading a preset from the environment honors `--bootstrap-cert-out`
    /// just like the command-line option.
    #[test]
    fn a_manifest_with_a_preset_works_as_option_and_as_variable() {
        let _g = no_auth_env_lock().lock().unwrap_or_else(|e| e.into_inner());
        let directory = tempfile::tempdir().expect("directory");
        let password = directory.path().join("password");
        std::fs::write(&password, "hunter2\n").expect("password");
        let manifest = directory.path().join("manifest.json");
        let content = ::serde_json::json!({"bootstrap": {
            "preset": "production",
            "admin": {"username": "ops", "password_file": password},
        }});
        std::fs::write(&manifest, content.to_string()).expect("manifest");

        for (name, as_variable) in [("option", false), ("variable", true)] {
            clear_preset_env();
            let cert_out = directory.path().join(name);
            let mut bootstrap = BootstrapConfig {
                cert_out: Some(cert_out.clone()),
                ..BootstrapConfig::default()
            };
            if as_variable {
                // SAFETY: env serialised by `no_auth_env_lock`.
                unsafe {
                    std::env::set_var("REDDB_BOOTSTRAP_MANIFEST", &manifest);
                }
            } else {
                bootstrap.manifest = Some(manifest.clone());
            }
            let runtime = RedDBRuntime::with_options(
                RedDBOptions::persistent(directory.path().join(format!("{name}.rdb")))
                    .with_storage_profile(
                        crate::storage::StorageDeployPreset::Serverless.selection(),
                    )
                    .expect("profile"),
            )
            .expect("runtime");
            let pager = runtime.db().store().pager().cloned().expect("pager");
            let auth_store = Arc::new(
                AuthStore::with_vault(crate::auth::AuthConfig::default(), pager).expect("vault"),
            );
            apply_preset_from_config(&runtime, &auth_store, &bootstrap).expect(name);
            assert!(auth_store.authenticate("ops", "hunter2").is_ok(), "{name}");
            assert!(cert_out.exists(), "{name}");
        }
        clear_preset_env();
    }

    #[test]
    fn a_manifest_with_an_administrator_needs_a_login() {
        let _g = no_auth_env_lock().lock().unwrap_or_else(|e| e.into_inner());
        let directory = tempfile::tempdir().expect("directory");
        let password = directory.path().join("password");
        std::fs::write(&password, "hunter2\n").expect("password");
        let path = directory.path().join("manifest.json");
        let admin = ::serde_json::json!({"username": "ops", "password_file": password});
        let users = ::serde_json::json!({
            "users": [{"username": "ops", "password": "hunter2", "role": "admin"}],
        });
        let intent = |fields: ::serde_json::Value| ::serde_json::json!({ "bootstrap": fields });
        let by_intent = intent(::serde_json::json!({"admin": admin}));
        let required = || crate::auth::AuthConfig {
            enabled: true,
            require_auth: true,
            ..crate::auth::AuthConfig::default()
        };
        // As option and as variable.
        let start = |runtime: &RedDBRuntime, auth_store: &Arc<AuthStore>, as_variable: bool| {
            clear_preset_env();
            let mut bootstrap = BootstrapConfig {
                cert_out: Some(directory.path().join("certificate")),
                ..BootstrapConfig::default()
            };
            if as_variable {
                // SAFETY: env serialised by `no_auth_env_lock`.
                unsafe {
                    std::env::set_var("REDDB_BOOTSTRAP_MANIFEST", &path);
                }
            } else {
                bootstrap.manifest = Some(path.clone());
            }
            let result = apply_preset_from_config(runtime, auth_store, &bootstrap);
            clear_preset_env();
            result
        };
        let completed = |runtime: &RedDBRuntime| {
            let store = runtime.db().store();
            store.get_config(BOOTSTRAP_COMPLETED_KEY).is_some()
        };

        // Without a login.
        for (manifest, refused) in [
            (by_intent.clone(), true),
            (
                intent(::serde_json::json!({"preset": "simple", "admin": admin})),
                true,
            ),
            (
                intent(::serde_json::json!({"preset": "regulated", "admin": admin})),
                true,
            ),
            (users.clone(), true),
            // This preset turns the login on.
            (
                intent(::serde_json::json!({"preset": "production", "admin": admin})),
                false,
            ),
            // No administrator: as before.
            (intent(::serde_json::json!({"preset": "simple"})), false),
            (intent(::serde_json::json!({"preset": "regulated"})), false),
        ] {
            std::fs::write(&path, manifest.to_string()).expect("manifest");
            for as_variable in [false, true] {
                let (runtime, auth_store) = fresh_runtime_and_store();
                let result = start(&runtime, &auth_store, as_variable);
                assert_eq!(result.is_err(), refused, "{manifest}: {result:?}");
                assert_eq!(completed(&runtime), !refused, "{manifest}");
                if let Err(error) = result {
                    assert!(error.contains("doesn't require a login"), "{error}");
                    assert!(auth_store.list_users().is_empty(), "{manifest}");
                }
            }
        }

        // With `--require-auth`, without and with a vault.
        for manifest in [&by_intent, &users] {
            std::fs::write(&path, manifest.to_string()).expect("manifest");
            for as_variable in [false, true] {
                let (runtime, _) = fresh_runtime_and_store();
                let auth_store = Arc::new(AuthStore::new(required()));
                start(&runtime, &auth_store, as_variable).expect("without a vault");
                assert!(auth_store.authenticate("ops", "hunter2").is_ok());
            }
        }
        std::fs::write(&path, by_intent.to_string()).expect("manifest");
        for (name, as_variable) in [("option", false), ("variable", true)] {
            let _ = std::fs::remove_file(directory.path().join("certificate"));
            let runtime = RedDBRuntime::with_options(
                RedDBOptions::persistent(directory.path().join(format!("{name}.rdb")))
                    .with_storage_profile(
                        crate::storage::StorageDeployPreset::Serverless.selection(),
                    )
                    .expect("profile"),
            )
            .expect("runtime");
            let pager = runtime.db().store().pager().cloned().expect("pager");
            let auth_store = Arc::new(AuthStore::with_vault(required(), pager).expect("vault"));
            start(&runtime, &auth_store, as_variable).expect(name);
            assert!(auth_store.authenticate("ops", "hunter2").is_ok(), "{name}");
        }

        // A database that is set up already starts as before, with this
        // manifest too.
        let (runtime, auth_store) = fresh_runtime_and_store();
        clear_preset_env();
        apply_preset(&runtime, &auth_store).expect("first start");
        for manifest in [&by_intent, &users] {
            std::fs::write(&path, manifest.to_string()).expect("manifest");
            let (_, auth_store) = fresh_runtime_and_store();
            start(&runtime, &auth_store, true).expect("second start");
            assert!(auth_store.list_users().is_empty());
        }
    }

    #[test]
    fn production_preset_refuses_to_start_without_password() {
        let _g = no_auth_env_lock().lock().unwrap_or_else(|e| e.into_inner());
        clear_preset_env();
        let cert_out = bootstrap_cert_path("production-missing-password");
        // SAFETY: env serialised by `no_auth_env_lock`.
        unsafe {
            std::env::set_var(PRESET_ENV, PRESET_PRODUCTION);
            std::env::set_var("REDDB_USERNAME", "ops");
            std::env::set_var(BOOTSTRAP_CERT_OUT_ENV, &cert_out);
        }

        let (runtime, auth_store) = fresh_runtime_and_store();
        let err = apply_preset(&runtime, &auth_store).expect_err("must reject missing password");
        assert!(
            err.contains("REDDB_PASSWORD"),
            "error must name the missing env: {err}"
        );

        // Nothing was persisted; nothing was created.
        assert!(auth_store.needs_bootstrap());
        assert!(runtime
            .db()
            .store()
            .get_config(BOOTSTRAP_COMPLETED_KEY)
            .is_none());
        assert!(!cert_out.exists());

        clear_preset_env();
    }

    #[test]
    fn re_running_production_after_first_boot_is_a_silent_skip() {
        let _g = no_auth_env_lock().lock().unwrap_or_else(|e| e.into_inner());
        clear_preset_env();
        let cert_out = bootstrap_cert_path("production-rerun");
        // SAFETY: env serialised by `no_auth_env_lock`.
        unsafe {
            std::env::set_var(PRESET_ENV, PRESET_PRODUCTION);
            std::env::set_var("REDDB_USERNAME", "ops");
            std::env::set_var("REDDB_PASSWORD", "hunter2");
            std::env::set_var(BOOTSTRAP_CERT_OUT_ENV, &cert_out);
        }

        let (runtime, auth_store) = fresh_runtime_and_store();
        apply_preset(&runtime, &auth_store).expect("first apply");
        assert_eq!(auth_store.list_users().len(), 1);

        // Second invocation: same runtime/store, same env. Must be a
        // no-op — no error, no duplicate admin, no duplicate policy.
        // We do NOT reuse `auth_store` because production sealed it; the
        // idempotency hinge is the persisted config key, not the auth
        // store's in-memory seal. Build a fresh `AuthStore` as a restart
        // would and confirm `apply_preset` is a silent skip.
        let fresh = Arc::new(AuthStore::new(crate::auth::AuthConfig::default()));
        apply_preset(&runtime, &fresh).expect("re-run is silent-skip");
        assert!(
            fresh.needs_bootstrap(),
            "re-run must not create a second admin"
        );
        assert!(
            fresh.get_policy(FIRST_ADMIN_ALLOW_ALL_POLICY).is_none(),
            "re-run must not re-install the allow-all policy on the fresh store"
        );

        clear_preset_env();
        let _ = std::fs::remove_file(cert_out);
    }

    #[test]
    fn unrecognised_preset_value_is_rejected() {
        let _g = no_auth_env_lock().lock().unwrap_or_else(|e| e.into_inner());
        clear_preset_env();
        // SAFETY: env serialised by `no_auth_env_lock`.
        unsafe {
            std::env::set_var(PRESET_ENV, "weird");
        }

        let (runtime, auth_store) = fresh_runtime_and_store();
        let err = apply_preset(&runtime, &auth_store).expect_err("must reject unknown preset");
        assert!(err.contains("weird"), "error must echo the value: {err}");
        assert!(auth_store.needs_bootstrap());

        // A later start doesn't apply the preset, but takes the login from it.
        let error = no_auth_test_config(false).to_db_options().err();
        assert_eq!(error, Some(err));
        assert!(no_auth_test_config(true).to_db_options().is_ok());

        // One wrong name is enough, also when the other one decides.
        for (first, second, starts) in [
            (PRESET_PRODUCTION, "weird", false),
            ("weird", PRESET_PRODUCTION, false),
            (PRESET_PRODUCTION, PRESET_SIMPLE, true),
            (PRESET_CLOUD, "", true),
            ("", PRESET_REGULATED, true),
            ("", "", true),
        ] {
            // SAFETY: env serialised by `no_auth_env_lock`.
            unsafe {
                std::env::set_var(BOOTSTRAP_PRESET_ENV, first);
                std::env::set_var(PRESET_ENV, second);
            }
            let options = no_auth_test_config(false).to_db_options();
            assert_eq!(options.is_ok(), starts, "{first:?} {second:?}");
            let login = options.is_ok_and(|options| options.auth.require_auth);
            let wanted = starts && preset_requires_login(first);
            assert_eq!(login, wanted, "{first:?} {second:?}");
        }

        clear_preset_env();
    }

    #[test]
    fn no_auth_short_circuits_preset_entirely() {
        let _g = no_auth_env_lock().lock().unwrap_or_else(|e| e.into_inner());
        clear_preset_env();
        // SAFETY: env serialised by `no_auth_env_lock`. Production creds
        // are set but `--no-auth` must win — no admin, no bootstrap state.
        unsafe {
            std::env::set_var(PRESET_ENV, PRESET_PRODUCTION);
            std::env::set_var("REDDB_USERNAME", "ops");
            std::env::set_var("REDDB_PASSWORD", "hunter2");
        }

        let options = no_auth_test_config(true)
            .to_db_options()
            .expect("to_db_options");
        assert!(options.no_auth_active());

        // Mirror `build_runtime_with_telemetry`: when no_auth_active,
        // `apply_preset` is never called.
        let (runtime, auth_store) = fresh_runtime_and_store();
        if !options.no_auth_active() {
            apply_preset(&runtime, &auth_store).expect("would apply preset");
        }

        assert!(
            auth_store.needs_bootstrap(),
            "--no-auth must prevent any admin creation"
        );
        assert!(
            runtime
                .db()
                .store()
                .get_config(BOOTSTRAP_COMPLETED_KEY)
                .is_none(),
            "--no-auth must skip bootstrap-state persistence"
        );

        clear_preset_env();
    }

    #[test]
    fn implicit_bind_collision_degrades() {
        let held = TcpListener::bind("127.0.0.1:0").expect("hold test port");
        let addr = held.local_addr().expect("held addr").to_string();
        let mut readiness = TransportReadiness::default();

        let listener =
            bind_listener_for_startup(&mut readiness, "http", &addr, false).expect("nonfatal");

        assert!(listener.is_none());
        assert_eq!(readiness.active.len(), 0);
        assert_eq!(readiness.failed.len(), 1);
        assert!(!readiness.failed[0].explicit);
        assert_eq!(readiness.failed[0].bind_addr, addr);
    }

    #[test]
    fn b369_a_store_that_cannot_be_used_fails_the_backup() {
        const KEYS: [&str; 11] = [
            "RED_BACKEND",
            "REDDB_REMOTE_BACKEND",
            "RED_FS_PATH",
            "REDDB_FS_PATH",
            "RED_NFS_PATH",
            "REDDB_NFS_PATH",
            "RED_REMOTE_KEY",
            "REDDB_REMOTE_KEY",
            "RED_HTTP_BACKEND_URL",
            "REDDB_HTTP_BACKEND_URL",
            "RED_S3_ENDPOINT",
        ];
        let _g = no_auth_env_lock().lock().unwrap_or_else(|e| e.into_inner());
        let clear = || {
            clear_preset_env();
            clear_backup_env();
            for key in KEYS {
                // SAFETY: env serialised by `no_auth_env_lock`.
                unsafe { std::env::remove_var(key) };
            }
        };
        let s3 = if cfg!(feature = "backend-s3") {
            "RED_S3_ENDPOINT"
        } else {
            "this build has no S3 support"
        };
        for (backend, expected) in [
            ("s3", s3),
            ("R2", s3),
            ("fs", "RED_FS_PATH"),
            ("nfs", "RED_NFS_PATH"),
            ("http", "RED_HTTP_BACKEND_URL"),
            ("turso", "supported values"),
        ] {
            clear();
            // SAFETY: env serialised by `no_auth_env_lock`.
            unsafe { std::env::set_var("RED_BACKEND", backend) };
            let options = no_auth_test_config(true).to_db_options().expect("options");
            let runtime = RedDBRuntime::with_options(options).expect("the server still starts");
            let error = runtime.trigger_backup().expect_err(backend).to_string();
            assert!(
                error.contains(&format!("`{}`", backend.to_lowercase()))
                    && error.contains(expected),
                "{backend}: {error}"
            );
            assert_eq!(runtime.backup_status().total_backups, 0, "{backend}");
        }

        // Without a remote store the local snapshot is still a success.
        for backend in [None, Some("none")] {
            clear();
            if let Some(backend) = backend {
                // SAFETY: env serialised by `no_auth_env_lock`.
                unsafe { std::env::set_var("RED_BACKEND", backend) };
            }
            let options = no_auth_test_config(true).to_db_options().expect("options");
            let runtime = RedDBRuntime::with_options(options).expect("runtime");
            assert!(!runtime.trigger_backup().expect("snapshot").uploaded);
        }
        clear();
    }

    #[test]
    fn red_backend_nfs_configures_atomic_nfs_backend_for_serverless() {
        let _g = no_auth_env_lock().lock().unwrap_or_else(|e| e.into_inner());
        unsafe {
            std::env::set_var("RED_BACKEND", "nfs");
            std::env::set_var("RED_NFS_PATH", "/mnt/efs/reddb");
            std::env::remove_var("RED_REMOTE_KEY");
            std::env::remove_var("REDDB_REMOTE_KEY");
        }

        let mut options = RedDBOptions::in_memory();
        configure_remote_backend_from_env(&mut options);

        assert_eq!(
            options.remote_backend.as_ref().map(|b| b.name()),
            Some("nfs")
        );
        assert_eq!(
            options.remote_backend_atomic.as_ref().map(|b| b.name()),
            Some("nfs")
        );
        assert_eq!(
            options.remote_key.as_deref(),
            Some(reddb_file::remote_database_key("/mnt/efs/reddb/clusters/dev").as_str())
        );

        unsafe {
            std::env::remove_var("RED_BACKEND");
            std::env::remove_var("RED_NFS_PATH");
        }
    }
}
