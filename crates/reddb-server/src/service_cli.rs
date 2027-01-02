use crate::auth::registry::ConfigRegistryEntry;
use crate::cluster::{BootstrapDisposition, VaultBootstrapPlan};
use crate::server_ports::RedDBRuntimeServerExt;
use crate::runtime::config_watcher::ConfigWatcher;
use crate::runtime::query_audit::QueryAuditConfig;
use crate::storage::backend::AtomicHttpBackend;
use crate::storage::backend::{HttpBackend, HttpBackendConfig};
#[cfg(feature = "backend-s3")]
use crate::storage::backend::{S3Backend, S3Config};
use crate::storage::layout::LogDestination;
use crate::storage::{DeployProfile, StoragePackaging};
use crate::telemetry::operator_event::OperatorEvent;
use crate::telemetry::{LogFormat, TelemetryConfig, TelemetryGuard};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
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
pub use server_bootstrap::{
    bootstrap_server, run_server, transport_set, BootedNode, ServerStartup,
};

pub const DEFAULT_ROUTER_BIND_ADDR: &str = "127.0.0.1:5050";

fn suggested_worker_count(cpus: usize) -> usize {
    match cpus {
        0 | 1 => 1,
        2 => 2,
        _ => cpus - 1,
    }
}

pub fn detect_runtime_config() -> RuntimeConfig {
    let (effective_vcpus, _, _) = crate::utils::cgroup_cpu::resolve_effective_vcpus();
    let cpus = (effective_vcpus.ceil().max(1.0) as usize).max(1);
    RuntimeConfig {
        available_cpus: cpus,
        suggested_workers: suggested_worker_count(cpus),
        stack_size: 8 * 1024 * 1024,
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
    pub grpc_tls_bind_addr: Option<String>,
    pub grpc_tls_cert: Option<PathBuf>,
    pub grpc_tls_key: Option<PathBuf>,
    pub grpc_tls_client_ca: Option<PathBuf>,
    pub http_bind_addr: Option<String>,
    pub http_bind_explicit: bool,
    pub http_tls_bind_addr: Option<String>,
    pub http_tls_cert: Option<PathBuf>,
    pub http_tls_key: Option<PathBuf>,
    pub http_tls_client_ca: Option<PathBuf>,
    pub ws_allowed_origins: Vec<String>,
    pub wire_bind_addr: Option<String>,
    pub wire_bind_explicit: bool,
    pub wire_tls_bind_addr: Option<String>,
    pub wire_tls_cert: Option<PathBuf>,
    pub wire_tls_key: Option<PathBuf>,
    pub pg_bind_addr: Option<String>,
    pub create_if_missing: bool,
    pub bounded_disk_residency: bool,
    pub read_only: bool,
    pub role: String,
    pub primary_addr: Option<String>,
    pub storage_profile: StorageProfileSelection,
    pub auth: bool,
    pub require_auth: bool,
    pub vault: bool,
    pub no_auth: bool,
    pub workers: Option<usize>,
    pub telemetry: Option<TelemetryConfig>,
    pub http_limits_cli: crate::server::HttpLimitsCliInput,
    pub ui: bool,
    pub ui_dir: Option<PathBuf>,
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
    pub fn first_start_steps(&self) -> Option<String> {
        let cert = self.login_certificate_file.as_ref()?;
        if std::fs::metadata(cert).is_ok_and(|f| f.len() > 0) {
            return None;
        }
        let q =
            |p: &std::path::Path| format!("'{}'", p.display().to_string().replace('\'', r"'\''"));
        Some(format!(
            "certificate=$(sudo -u {u} {r} bootstrap --path {d} --vault --username <name> --password-stdin --print-certificate) &&\n  \
             printf '%s\\n' \"$certificate\" | sudo install -D -m 0400 -o {u} -g {g} /dev/stdin {c}\n\
             sudo systemctl start {s}.service",
            u = self.run_user,
            g = self.run_group,
            r = q(&self.binary_path),
            d = q(&self.data_path),
            c = q(cert),
            s = self.service_name,
        ))
    }
}

pub fn default_telemetry_for_path(path: Option<&std::path::Path>) -> TelemetryConfig {
    let log_dir = path.map(|p| {
        p.parent()
            .map(|d| d.join("logs"))
            .unwrap_or_else(|| PathBuf::from("./logs"))
    });
    TelemetryConfig {
        log_dir,
        file_prefix: "reddb.log".into(),
        level_filter: std::env::var("RUST_LOG").unwrap_or_else(|_| "info".to_string()),
        format: if std::io::IsTerminal::is_terminal(&std::io::stderr()) {
            LogFormat::Pretty
        } else {
            LogFormat::Json
        },
        rotation_keep_days: 14,
        service_name: "reddb",
        level_explicit: false,
        format_explicit: false,
        rotation_keep_days_explicit: false,
        file_prefix_explicit: false,
        log_dir_explicit: false,
        log_file_disabled: false,
    }
}

const BACKUP_INTERVAL_META_CHECKPOINT: &str = "red.boot.backup.checkpoint_interval_secs";
const BACKUP_INTERVAL_META_WAL_FLUSH: &str = "red.boot.backup.wal_flush_interval_secs";
const BACKUP_KIND_META: &str = "red.boot.backup.backend_kind";
const BACKUP_PAUSE_ON_LAG_META: &str = "red.boot.backup.pause_on_lag_secs";

use crate::api::{NO_AUTH_META, REMOTE_BACKEND_PROBLEM_META};

const NO_AUTH_WARNING: &str =
    "⚠ auth disabled (--no-auth) — anonymous access, do NOT use in production";

const LOGIN_NO_LONGER_REQUIRED_WARNING: &str =
    "This database was set up with a login, but login isn't required now. Start with `--vault --require-auth` to require it.";
const ADMIN_NOT_CREATED_WARNING: &str =
    "REDDB_USERNAME and REDDB_PASSWORD have no effect, because this database was started before without an administrator; create one with POST /auth/bootstrap";

const OPTIONAL_LOGIN_WARNING: &str =
    "login is on but not required, so anyone who can reach this server can use every table without logging in, and only row policies and tenancy limit them; start it with --require-auth (or REDDB_REQUIRE_AUTH=true) if the data is private";

fn is_embedded_single_file(options: &RedDBOptions) -> bool {
    options.storage_profile.deploy_profile == DeployProfile::Embedded
        && options.storage_profile.packaging == StoragePackaging::SingleFile
}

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
    if is_embedded_single_file(options) && options.layout_overrides.logs.audit_log.is_none() {
        options.layout_overrides.logs.audit_log = Some(LogDestination::File(
            reddb_file::layout::audit_log_path_in(&reddb_file::layout::support_dir_for(&data_path)),
        ));
    }
}

fn warn_legacy_temp_audit_logs(options: &RedDBOptions) {
    let Ok(entries) =
        std::fs::read_dir(reddb_file::host::temp_dir().join("reddb-embedded-runtime"))
    else {
        return;
    };
    let current = options
        .data_path
        .as_deref()
        .map(|p| reddb_file::layout::audit_log_path_in(&reddb_file::layout::support_dir_for(p)));
    for entry in entries.flatten() {
        if entry
            .file_name()
            .to_str()
            .is_some_and(|n| n.starts_with("audit-"))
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
        let mut opts = self
            .path
            .as_ref()
            .map_or_else(RedDBOptions::in_memory, RedDBOptions::persistent);
        opts.mode = StorageMode::Persistent;
        let create_if_missing = self.create_if_missing && !env_truthy("REDDB_NO_CREATE_IF_MISSING");
        opts.create_if_missing = create_if_missing;
        opts.bounded_disk_residency = self.bounded_disk_residency;
        opts.read_only = self.read_only
            || env_red("READONLY").is_some_and(|v| is_truthy(&v))
            || self.path.as_deref().is_some_and(|p| {
                crate::server::handlers_admin::load_runtime_readonly(p).unwrap_or(false)
            });
        let mut repl = match self.role.as_str() {
            "primary" => ReplicationConfig::primary(),
            "replica" => ReplicationConfig::replica(
                self.primary_addr
                    .clone()
                    .unwrap_or_else(|| "http://127.0.0.1:55055".into()),
            ),
            _ => ReplicationConfig::standalone(),
        }
        .with_term(replication_term_from_env()?)
        .with_quorum(replication_quorum_from_env()?);
        if let Some(region) = env_red("REPLICATION_REGION") {
            repl = repl.with_region(region);
        }
        opts.replication = repl;
        opts.storage_profile = self.storage_profile.validate()?;
        let no_auth = self.no_auth || env_truthy("REDDB_NO_AUTH") || env_truthy("REDDB_DEV");
        let preset = self.bootstrap.resolved_preset_for_options()?;
        if !no_auth {
            for name in [BOOTSTRAP_PRESET_ENV, PRESET_ENV] {
                env_nonempty(name).map_or(Ok(()), |p| check_preset(&p))?;
            }
            check_preset(&preset)?;
        }
        let preset_login = preset_requires_login(&preset);
        if no_auth {
            (
                opts.auth.enabled,
                opts.auth.require_auth,
                opts.auth.vault_enabled,
            ) = (false, false, false);
            opts.metadata.insert(NO_AUTH_META.into(), "true".into());
        } else {
            let req = self.require_auth || env_truthy("REDDB_REQUIRE_AUTH") || preset_login;
            if self.auth || env_truthy("REDDB_AUTH") || req {
                opts.auth.enabled = true;
            }
            if req {
                opts.auth.require_auth = true;
            }
            if self.vault || env_truthy("REDDB_VAULT") || preset_login {
                opts.auth.vault_enabled = true;
            }
        }
        if let Some(raw) = env_nonempty("REDDB_COMPLIANCE_MODE") {
            opts.control_events.compliance_mode = is_truthy(&raw);
        }
        if preset == PRESET_REGULATED {
            opts.control_events.compliance_mode = true;
            opts.query_audit = QueryAuditConfig::regulated();
        }
        let backend = match crate::backup_bootstrap::from_env(|k| std::env::var(k).ok()) {
            Err(msg) => return Err(format!("backup bootstrap: {msg}")),
            Ok(Some(cfg)) => {
                apply_backup_config(&mut opts, &cfg);
                "s3".to_string()
            }
            Ok(None) => {
                configure_remote_backend_from_env(&mut opts);
                remote_backend_name()
            }
        };
        if opts.remote_backend.is_none() && !matches!(backend.as_str(), "none" | "") {
            opts.metadata.insert(
                REMOTE_BACKEND_PROBLEM_META.into(),
                remote_backend_problem(&backend),
            );
        }
        if opts.metadata.contains_key(BACKUP_INTERVAL_META_CHECKPOINT) {
            let mut sel = opts.storage_profile;
            sel.managed_backup = true;
            opts.storage_profile = sel.validate()?;
        }
        let intent = !matches!(
            self.bootstrap.auth_bootstrap_input(),
            crate::cluster::AuthBootstrapInput::None
        );
        if opts.auth.vault_enabled
            && self.path.as_ref().is_some_and(|p| !p.exists())
            && is_embedded_single_file(&opts)
            && create_if_missing
        {
            crate::bail_if!(
                !intent && opts.supports_disk_residency(),
                "vault requires a paged database with an existing vault or explicit bootstrap credentials".into()
            );
            if intent {
                if !(opts.bounded_disk_residency
                    || (opts.automatic_disk_residency && opts.supports_disk_residency()))
                {
                    opts.storage_profile.packaging = StoragePackaging::OperationalDirectory;
                }
                tracing::info!(
                    target: "reddb::bootstrap",
                    "first-boot self-bootstrap: creating paged vault in place for a fresh database with a bootstrap intent"
                );
            }
        }
        apply_server_volume_paths(&mut opts);
        Ok(opts)
    }
    pub fn enabled_transports(&self) -> Vec<ServerTransport> {
        [
            (ServerTransport::Grpc, &self.grpc_bind_addr),
            (ServerTransport::Http, &self.http_bind_addr),
            (ServerTransport::Wire, &self.wire_bind_addr),
        ]
        .into_iter()
        .filter(|(_, addr)| self.router_bind_addr.is_some() || addr.is_some())
        .map(|(t, _)| t)
        .collect()
    }
}

fn is_truthy(v: &str) -> bool {
    matches!(
        v.trim().to_ascii_lowercase().as_str(),
        "1" | "true" | "yes" | "on"
    )
}

fn env_nonempty(name: &str) -> Option<String> {
    crate::utils::env_with_file_fallback(name)
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

fn env_any(names: &[&str]) -> Option<String> {
    names.iter().find_map(|n| env_nonempty(n))
}

fn env_red(suffix: &str) -> Option<String> {
    env_any(&[&format!("RED_{suffix}"), &format!("REDDB_{suffix}")])
}

fn env_truthy(name: &str) -> bool {
    env_nonempty(name).is_some_and(|v| is_truthy(&v))
}

fn env_file_or_var(file_vars: &[&str], val_vars: &[&str]) -> Option<String> {
    if let Some(path) = env_any(file_vars) {
        std::fs::read_to_string(&path)
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
    } else {
        env_any(val_vars)
    }
}

fn now_unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn config_parent_dir(config: &ServerCommandConfig) -> PathBuf {
    config
        .path
        .as_ref()
        .and_then(|p| p.parent())
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."))
}

fn replication_term_from_env() -> Result<u64, String> {
    parse_replication_term(env_red("REPLICATION_TERM").as_deref())
}

fn parse_replication_term(raw: Option<&str>) -> Result<u64, String> {
    let Some(raw) = raw else {
        return Ok(crate::replication::DEFAULT_REPLICATION_TERM);
    };
    raw.parse::<u64>()
        .ok()
        .filter(|t| *t > 0)
        .ok_or_else(|| format!("RED_REPLICATION_TERM must be a positive integer, got `{raw}`"))
}

fn replication_quorum_from_env() -> Result<crate::replication::QuorumConfig, String> {
    parse_replication_quorum(
        env_red("REPLICATION_QUORUM_MODE").as_deref(),
        env_red("REPLICATION_QUORUM_MIN_REPLICAS").as_deref(),
        env_red("REPLICATION_QUORUM_REGIONS").as_deref(),
        env_red("REPLICATION_QUORUM_TIMEOUT_MS").as_deref(),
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
            let n = min_replicas.map_or(Ok(1), |raw| {
                raw.trim().parse::<usize>().ok().filter(|n| *n > 0).ok_or_else(|| {
                    format!("RED_REPLICATION_QUORUM_MIN_REPLICAS must be a positive integer, got `{raw}`")
                })
            })?;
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
            crate::bail_if!(
                parsed.is_empty(),
                "RED_REPLICATION_QUORUM_REGIONS must list at least one region when RED_REPLICATION_QUORUM_MODE=regions".into()
            );
            QuorumConfig::regions(parsed)
        }
        Some(other) => {
            return Err(format!(
                "RED_REPLICATION_QUORUM_MODE must be `async`, `sync`, or `regions`, got `{other}`"
            ));
        }
    };
    if let Some(raw) = timeout_ms {
        let ms = raw.trim().parse::<u64>().map_err(|_| {
            format!("RED_REPLICATION_QUORUM_TIMEOUT_MS must be an unsigned integer, got `{raw}`")
        })?;
        config = if ms == 0 {
            config.without_timeout()
        } else {
            config.with_timeout(Duration::from_millis(ms))
        };
    }
    Ok(config)
}

impl BootstrapConfig {
    fn resolved_preset(&self) -> String {
        Self::explicit_value(&self.preset)
            .or_else(|| env_any(&[BOOTSTRAP_PRESET_ENV, PRESET_ENV]))
            .unwrap_or_else(|| PRESET_SIMPLE.to_string())
    }
    fn resolved_preset_for_options(&self) -> Result<String, String> {
        if let Some(path) = self.selected_manifest() {
            if let Some(m) =
                crate::cli::bootstrap_manifest::bootstrap_config_from_manifest_file(&path)?
            {
                return Ok(m.resolved_preset());
            }
        }
        Ok(self.resolved_preset())
    }
    fn selected_manifest(&self) -> Option<PathBuf> {
        self.manifest.clone().or_else(|| {
            env_nonempty(crate::cli::bootstrap_manifest::MANIFEST_ENV).map(PathBuf::from)
        })
    }
    fn selected_cert_out(&self) -> Option<PathBuf> {
        self.cert_out
            .clone()
            .or_else(|| env_nonempty(BOOTSTRAP_CERT_OUT_ENV).map(PathBuf::from))
    }
    fn auth_bootstrap_input(&self) -> crate::cluster::AuthBootstrapInput {
        use crate::cluster::AuthBootstrapInput;
        if self.selected_manifest().is_some() {
            return AuthBootstrapInput::Manifest;
        }
        let creates = matches!(
            self.resolved_preset().as_str(),
            PRESET_PRODUCTION | PRESET_CLOUD | PRESET_REGULATED
        );
        if creates || (self.production_username().is_some() && self.production_password().is_some())
        {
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
            .or_else(|| env_any(&["REDDB_CLOUD_HEAD_ADMIN", "REDDB_USERNAME"]))
    }
    fn cloud_head_password(&self) -> Option<String> {
        Self::explicit_value(&self.cloud_head_admin_password)
            .or_else(|| Self::explicit_value(&self.admin_password))
            .or_else(|| env_any(&["REDDB_CLOUD_HEAD_ADMIN_PASSWORD", "REDDB_PASSWORD"]))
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

fn attach_atomic_backend<B: crate::storage::backend::AtomicRemoteBackend + 'static>(
    options: &mut RedDBOptions,
    backend: B,
    key: Option<String>,
) {
    let backend = Arc::new(backend);
    options.remote_backend = Some(backend.clone());
    options.remote_backend_atomic = Some(backend);
    if let Some(key) = key {
        options.remote_key = Some(key);
    }
}

fn apply_backup_config(options: &mut RedDBOptions, cfg: &crate::backup_bootstrap::BackupConfig) {
    let host = cfg
        .endpoint
        .split_once("://")
        .map_or(cfg.endpoint.as_str(), |(_, r)| r);
    let host = host.split('/').next().unwrap_or(host);
    for (k, v) in [
        (
            BACKUP_INTERVAL_META_CHECKPOINT,
            cfg.checkpoint_interval_secs.to_string(),
        ),
        (
            BACKUP_INTERVAL_META_WAL_FLUSH,
            cfg.wal_flush_interval_secs.to_string(),
        ),
        (BACKUP_KIND_META, "s3".to_string()),
        (BACKUP_PAUSE_ON_LAG_META, cfg.pause_on_lag_secs.to_string()),
    ] {
        options.metadata.insert(k.to_string(), v);
    }
    #[cfg(feature = "backend-s3")]
    {
        let mut backend = S3Backend::new(S3Config {
            endpoint: cfg.endpoint.clone(),
            bucket: cfg.bucket.clone(),
            key_prefix: cfg.prefix.clone(),
            access_key: cfg.access_key_id.clone(),
            secret_key: cfg.secret_access_key.clone(),
            region: cfg.region.clone(),
            path_style: true,
        });
        if let Some(path) = &cfg.credentials_file {
            backend = backend.with_credentials_file(path);
        }
        attach_atomic_backend(
            options,
            backend,
            Some(reddb_file::remote_database_key(
                cfg.prefix.trim_end_matches('/'),
            )),
        );
        tracing::info!(
            backend = "s3", endpoint = %host, bucket = %cfg.bucket, prefix = %cfg.prefix,
            checkpoint_interval_secs = cfg.checkpoint_interval_secs,
            wal_flush_interval_secs = cfg.wal_flush_interval_secs,
            "backup backend configured from REDDB_BACKUP_* env"
        );
    }
    #[cfg(not(feature = "backend-s3"))]
    {
        tracing::warn!(
            backend = "s3", endpoint = %host, bucket = %cfg.bucket, prefix = %cfg.prefix,
            "REDDB_BACKUP_S3_* configured but binary built without `backend-s3` feature; \
             backend wiring skipped (archiver/checkpointer also disabled)"
        );
    }
}

fn spawn_periodic_task(
    name: &str,
    bg_stack: bool,
    stop: &Arc<AtomicBool>,
    runtime: &RedDBRuntime,
    interval: Duration,
    mut tick: impl FnMut(&RedDBRuntime) + Send + 'static,
) -> Option<thread::JoinHandle<()>> {
    let stop = Arc::clone(stop);
    let runtime = runtime.clone();
    let mut builder = thread::Builder::new().name(name.into());
    if bg_stack {
        builder = builder.stack_size(crate::utils::BACKGROUND_THREAD_STACK_BYTES);
    }
    builder
        .spawn(move || {
            if bg_stack && runtime.auto_tuning_plan().bg_maintenance_low_priority {
                let _ = crate::utils::apply_background_thread_priority();
            }
            periodic_loop(stop, interval, move || tick(&runtime));
        })
        .ok()
}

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
    let pause_on_lag_secs: u64 = options
        .metadata
        .get(BACKUP_PAUSE_ON_LAG_META)
        .and_then(|r| r.parse().ok())
        .unwrap_or(0);
    options.remote_backend.as_ref()?;
    let stop = Arc::new(AtomicBool::new(false));
    if pause_on_lag_secs > 0 {
        runtime
            .write_gate()
            .configure_archive_lag_pause(pause_on_lag_secs, now_unix_ms());
        tracing::info!(
            pause_on_lag_secs,
            "archive-lag pause enabled — engine will transition to read-only after threshold seconds of archiver silence"
        );
    }
    let checkpoint_handle = spawn_periodic_task(
        "red-checkpointer",
        true,
        &stop,
        runtime,
        Duration::from_secs(checkpoint_secs),
        |rt| {
            if let Err(err) = rt.checkpoint() {
                tracing::warn!(error = %err, "periodic checkpoint failed");
            }
        },
    );
    let lag_enabled = pause_on_lag_secs > 0;
    let archiver_handle = spawn_periodic_task(
        "red-wal-archiver",
        true,
        &stop,
        runtime,
        Duration::from_secs(wal_secs),
        move |rt| match rt.trigger_backup() {
            Ok(_) if lag_enabled => {
                let now = now_unix_ms();
                rt.write_gate().record_archive_success(now);
                rt.write_gate().evaluate_archive_lag(now);
            }
            Ok(_) => {}
            Err(err) => tracing::warn!(error = %err, "periodic WAL archive/backup failed"),
        },
    );
    let lag_monitor_handle = lag_enabled.then(|| {
        spawn_periodic_task(
            "red-archive-lag-monitor", false, &stop, runtime, Duration::from_secs(5),
            move |rt| {
                let was_paused = rt.write_gate().is_auto_paused();
                let now_paused = rt.write_gate().evaluate_archive_lag(now_unix_ms());
                if now_paused && !was_paused {
                    tracing::warn!(
                        pause_on_lag_secs,
                        last_archive_at_ms = rt.write_gate().last_archive_at_ms(),
                        "WAL archive lag exceeded threshold — entering graceful read-only mode (issue #519)"
                    );
                } else if !now_paused && was_paused {
                    tracing::info!("WAL archive caught up — exiting graceful read-only mode (issue #519)");
                }
            },
        )
    }).flatten();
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

pub struct BackupTasksHandle {
    stop: Arc<AtomicBool>,
    _checkpoint_handle: Option<thread::JoinHandle<()>>,
    _archiver_handle: Option<thread::JoinHandle<()>>,
    _lag_monitor_handle: Option<thread::JoinHandle<()>>,
}

impl Drop for BackupTasksHandle {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
    }
}

fn periodic_loop<F: FnMut()>(stop: Arc<AtomicBool>, interval: Duration, mut tick: F) {
    let wake = Duration::from_secs(1);
    let mut elapsed = Duration::ZERO;
    while !stop.load(Ordering::Acquire) {
        thread::sleep(wake);
        elapsed += wake;
        if elapsed >= interval {
            tick();
            elapsed = Duration::ZERO;
        }
    }
}

fn remote_backend_name() -> String {
    env_any(&["RED_BACKEND", "REDDB_REMOTE_BACKEND"])
        .unwrap_or_else(|| "none".to_string())
        .to_ascii_lowercase()
}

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

fn path_remote_key(base_path: Option<String>) -> Option<String> {
    match (base_path, env_red("REMOTE_KEY")) {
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
    }
}

fn configure_remote_backend_from_env(options: &mut RedDBOptions) {
    let backend = remote_backend_name();
    match backend.as_str() {
        "s3" | "minio" | "r2" => {
            #[cfg(feature = "backend-s3")]
            if let Some(config) = s3_config_from_env() {
                let key = env_red("REMOTE_KEY")
                    .unwrap_or_else(|| reddb_file::remote_database_key("clusters/dev"));
                attach_atomic_backend(options, S3Backend::new(config), Some(key));
            }
            #[cfg(not(feature = "backend-s3"))]
            tracing::warn!(
                backend = %backend,
                "RED_BACKEND={backend} requested but binary was built without `backend-s3` feature"
            );
        }
        "nfs" | "efs" => {
            if let Some(key) = path_remote_key(env_red("NFS_PATH").or_else(|| env_red("FS_PATH"))) {
                attach_atomic_backend(options, crate::storage::backend::NfsBackend, Some(key));
            }
        }
        "fs" | "local" => {
            if let Some(key) = path_remote_key(env_red("FS_PATH")) {
                attach_atomic_backend(options, crate::storage::backend::LocalBackend, Some(key));
            }
        }
        "http" => {
            let Some(base_url) = env_red("HTTP_BACKEND_URL") else {
                tracing::warn!("RED_BACKEND=http requires RED_HTTP_BACKEND_URL — backend disabled");
                return;
            };
            let prefix = env_red("HTTP_BACKEND_PREFIX").unwrap_or_default();
            let auth_header = env_file_or_var(
                &[
                    "RED_HTTP_BACKEND_AUTH_HEADER_FILE",
                    "REDDB_HTTP_BACKEND_AUTH_HEADER_FILE",
                ],
                &[
                    "RED_HTTP_BACKEND_AUTH_HEADER",
                    "REDDB_HTTP_BACKEND_AUTH_HEADER",
                ],
            );
            let mut config = HttpBackendConfig::new(base_url).with_prefix(prefix);
            if let Some(auth) = auth_header {
                config = config.with_auth_header(auth);
            }
            let conditional = [
                "RED_HTTP_CONDITIONAL_WRITES",
                "RED_HTTP_BACKEND_CONDITIONAL_WRITES",
                "REDDB_HTTP_BACKEND_CONDITIONAL_WRITES",
            ]
            .into_iter()
            .any(env_truthy);
            config = config.with_conditional_writes(conditional);
            if conditional {
                match AtomicHttpBackend::try_new(config.clone()) {
                    Ok(atomic) => attach_atomic_backend(options, atomic, None),
                    Err(err) => {
                        tracing::warn!(error = %err, "AtomicHttpBackend init failed; falling back to plain HTTP (no CAS)");
                        options.remote_backend = Some(Arc::new(HttpBackend::new(config)));
                    }
                }
            } else {
                options.remote_backend = Some(Arc::new(HttpBackend::new(config)));
            }
            options.remote_key = env_red("REMOTE_KEY")
                .or_else(|| Some(reddb_file::remote_database_key("clusters/dev")));
        }
        "none" | "" => {}
        other => {
            tracing::warn!(backend = %other, "unknown RED_BACKEND value — supported: s3 | nfs | fs | http | none")
        }
    }
}

#[cfg(feature = "backend-s3")]
fn env_s3(suffix: &str) -> Option<String> {
    env_red(&format!("S3_{suffix}"))
}

#[cfg(feature = "backend-s3")]
fn env_s3_secret(suffix: &str) -> Option<String> {
    env_file_or_var(
        &[
            &format!("RED_S3_{suffix}_FILE"),
            &format!("REDDB_S3_{suffix}_FILE"),
        ],
        &[&format!("RED_S3_{suffix}"), &format!("REDDB_S3_{suffix}")],
    )
}

#[cfg(feature = "backend-s3")]
fn s3_config_from_env() -> Option<S3Config> {
    Some(S3Config {
        endpoint: env_s3("ENDPOINT")?,
        bucket: env_s3("BUCKET")?,
        access_key: env_s3_secret("ACCESS_KEY")?,
        secret_key: env_s3_secret("SECRET_KEY")?,
        region: env_s3("REGION").unwrap_or_else(|| "us-east-1".to_string()),
        key_prefix: env_s3("KEY_PREFIX")
            .or_else(|| env_s3("PREFIX"))
            .unwrap_or_default(),
        path_style: env_s3("PATH_STYLE").is_none_or(|v| is_truthy(&v)),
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

fn systemd_quoted(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('%', "%%")
}

#[cfg(target_os = "linux")]
pub fn install_systemd_service(config: &SystemdServiceConfig) -> Result<bool, String> {
    ensure_root()?;
    for cmd in ["systemctl", "getent", "groupadd", "useradd", "install"] {
        ensure_command_available(cmd)?;
    }
    ensure_executable(&config.binary_path)?;
    let unit = format!("{}.service", config.service_name);
    let waits_for_certificate = config.first_start_steps().is_some();
    crate::bail_if!(
        waits_for_certificate && !service_is_stopped(&service_state(&unit)?),
        format!(
            "{unit} is running, and the certificate file is missing or empty. Nothing was changed. \
             Save the certificate of this server's vault in that file, then run the command again. \
             A database without a vault can't get one this way: create a new database with a login \
             and move the data."
        )
    );
    let data_dir = config.data_dir();
    let dir = data_dir.to_string_lossy();
    let (u, g) = (config.run_user.as_str(), config.run_group.as_str());
    if !command_success("getent", ["group", g])? {
        run_command("groupadd", ["--system", g])?;
    }
    if !command_success("id", ["-u", u])? {
        run_command(
            "useradd",
            [
                "--system",
                "--gid",
                g,
                "--home-dir",
                dir.as_ref(),
                "--shell",
                "/usr/sbin/nologin",
                u,
            ],
        )?;
    }
    run_command(
        "install",
        ["-d", "-o", u, "-g", g, "-m", "0750", dir.as_ref()],
    )?;
    std::fs::write(config.unit_path(), render_systemd_unit(config))
        .map_err(|err| format!("failed to write systemd unit: {err}"))?;
    run_command("systemctl", ["daemon-reload"])?;
    run_command("systemctl", ["enable", unit.as_str()])?;
    if waits_for_certificate {
        return Ok(false);
    }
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

pub const SERVICE_START_CHECK: Duration = Duration::from_secs(5);

#[cfg(target_os = "linux")]
fn service_state(unit: &str) -> Result<String, String> {
    let output = Command::new("systemctl")
        .args(["show", "--property=ActiveState,MainPID", unit])
        .output()
        .map_err(|err| format!("failed to run systemctl: {err}"))?;
    if !output.status.success() {
        return Err(format!(
            "systemctl show failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

#[cfg(any(target_os = "linux", test))]
fn service_is_stopped(state: &str) -> bool {
    state
        .lines()
        .any(|l| matches!(l, "ActiveState=inactive" | "ActiveState=failed"))
}

#[cfg(any(target_os = "linux", test))]
fn service_stays_up(started: &str, later: &str) -> bool {
    started == later && later.lines().any(|l| l == "ActiveState=active")
}

#[cfg(not(target_os = "linux"))]
pub fn install_systemd_service(_config: &SystemdServiceConfig) -> Result<bool, String> {
    Err("systemd install is Linux-only — use sc.exe (Windows) or \
         launchd (macOS) to install the service manually using the \
         unit printed by `red service print-unit`"
        .to_string())
}

#[cfg(target_os = "linux")]
fn ensure_root() -> Result<(), String> {
    let out = Command::new("id")
        .arg("-u")
        .output()
        .map_err(|e| format!("failed to determine current uid: {e}"))?;
    crate::bail_if!(
        !out.status.success(),
        "failed to determine current uid".into()
    );
    crate::bail_if!(
        String::from_utf8_lossy(&out.stdout).trim() != "0",
        "run this command as root (sudo)".into()
    );
    Ok(())
}

#[cfg(target_os = "linux")]
fn ensure_command_available(command: &str) -> Result<(), String> {
    let status = Command::new("sh")
        .args(["-lc", &format!("command -v {command} >/dev/null 2>&1")])
        .status()
        .map_err(|err| format!("failed to check command '{command}': {err}"))?;
    crate::bail_if!(
        !status.success(),
        format!("required command not found: {command}")
    );
    Ok(())
}

#[cfg(target_os = "linux")]
fn ensure_executable(path: &std::path::Path) -> Result<(), String> {
    let meta = std::fs::metadata(path)
        .map_err(|e| format!("binary not found '{}': {e}", path.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        crate::bail_if!(
            meta.permissions().mode() & 0o111 == 0,
            format!("binary is not executable: {}", path.display())
        );
    }
    #[cfg(not(unix))]
    crate::bail_if!(
        !meta.is_file(),
        format!("binary is not a file: {}", path.display())
    );
    Ok(())
}

#[cfg(target_os = "linux")]
fn command_success<const N: usize>(program: &str, args: [&str; N]) -> Result<bool, String> {
    Command::new(program)
        .args(args)
        .status()
        .map(|s| s.success())
        .map_err(|e| format!("failed to run {program}: {e}"))
}

#[cfg(target_os = "linux")]
fn run_command<const N: usize>(program: &str, args: [&str; N]) -> Result<(), String> {
    let out = Command::new(program)
        .args(args)
        .output()
        .map_err(|e| format!("failed to run {program}: {e}"))?;
    if out.status.success() {
        return Ok(());
    }
    let stderr = String::from_utf8_lossy(&out.stderr).trim().to_string();
    let stdout = String::from_utf8_lossy(&out.stdout).trim().to_string();
    let detail = if !stderr.is_empty() {
        stderr
    } else if !stdout.is_empty() {
        stdout
    } else {
        format!("exit status {}", out.status)
    };
    Err(format!("{program} failed: {detail}"))
}

fn render_systemd_exec_start(config: &SystemdServiceConfig) -> String {
    let mut parts = vec![
        config.binary_path.display().to_string(),
        "server".into(),
        "--path".into(),
        config.data_path.display().to_string(),
    ];
    if let Some(a) = &config.router_bind_addr {
        parts.extend(["--bind".into(), a.clone()]);
    } else if let Some(a) = &config.grpc_bind_addr {
        parts.extend(["--grpc-bind".into(), a.clone()]);
    }
    if let Some(a) = &config.http_bind_addr {
        parts.extend(["--http-bind".into(), a.clone()]);
    }
    if config.login_certificate_file.is_some() {
        parts.extend(["--vault".into(), "--require-auth".into()]);
    }
    parts.join(" ")
}

async fn serve_kept_connections(server: RedDBServer, kept: Vec<TcpStream>) {
    for stream in kept {
        if let Ok(stream) = tokio::net::TcpStream::from_std(stream) {
            tokio::spawn(server.clone().serve_edge_one(stream));
        }
    }
}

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
                tracing::error!(transport, bind = %bind_addr, error = %err, "fatal explicit bind failure");
                Err(format!("explicit {reason}"))
            } else {
                tracing::warn!(transport, bind = %bind_addr, error = %err, "non-fatal implicit bind failure; listener degraded");
                Ok(None)
            }
        }
    }
}

fn bound_addr(requested: &str, got: std::io::Result<std::net::SocketAddr>) -> String {
    match (requested.strip_suffix(":0"), got) {
        (Some(host), Ok(got)) => format!("{host}:{}", got.port()),
        _ => requested.to_string(),
    }
}

fn run_graceful_shutdown(
    runtime: &RedDBRuntime,
    signal_name: &str,
    backup_on_shutdown: bool,
    emit_forced: bool,
) -> ! {
    tracing::info!(
        signal = signal_name,
        "lifecycle signal received; shutting down"
    );
    match runtime.graceful_shutdown(backup_on_shutdown) {
        Ok(report) => tracing::info!(
            duration_ms = report.duration_ms,
            flushed_wal = report.flushed_wal,
            final_checkpoint = report.final_checkpoint,
            backup_uploaded = report.backup_uploaded,
            "graceful shutdown complete"
        ),
        Err(err) => {
            tracing::error!(error = %err, "graceful shutdown failed");
            if emit_forced {
                OperatorEvent::ShutdownForced {
                    reason: format!("graceful shutdown failed: {err}"),
                }
                .emit_global();
            }
        }
    }
    std::process::exit(0);
}

async fn spawn_lifecycle_signal_handler(runtime: RedDBRuntime) {
    let backup_on_shutdown = std::env::var("RED_BACKUP_ON_SHUTDOWN")
        .ok()
        .is_none_or(|v| is_truthy(&v));
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut sigterm = match signal(SignalKind::terminate()) {
            Ok(s) => s,
            Err(err) => {
                tracing::warn!(error = %err, "could not install SIGTERM handler; orchestrator graceful shutdown will fall back to SIGKILL");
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
                    continue;
                }
                run_graceful_shutdown(&runtime, signal_name, backup_on_shutdown, true);
            }
        });
    }
    #[cfg(not(unix))]
    {
        tokio::spawn(async move {
            if let Err(err) = tokio::signal::ctrl_c().await {
                tracing::warn!(error = %err, "could not install Ctrl+C handler");
                return;
            }
            run_graceful_shutdown(&runtime, "Ctrl+C", backup_on_shutdown, false);
        });
    }
}

fn handle_sighup_reload(runtime: &RedDBRuntime) {
    let now_ms = now_unix_ms();
    tracing::info!(
        target: "reddb::secrets",
        ts_unix_ms = now_ms,
        "SIGHUP received; secrets will be re-read from *_FILE on next access and registered TLS hooks will reload"
    );
    let tls_report = crate::server::tls_reload::trigger_global_tls_reload();
    if tls_report.failed.is_empty() {
        tracing::info!(
            target: "reddb::tls_reload",
            generation = tls_report.generation,
            reloaded_hooks = tls_report.succeeded.len(),
            "SIGHUP TLS reload completed"
        );
    } else {
        for (hook, error) in &tls_report.failed {
            tracing::error!(
                target: "reddb::tls_reload",
                generation = tls_report.generation,
                hook = %hook,
                error = %error,
                "SIGHUP TLS reload hook failed; active TLS config preserved"
            );
        }
        tracing::error!(
            target: "reddb::tls_reload",
            generation = tls_report.generation,
            reloaded_hooks = tls_report.succeeded.len(),
            failed_hooks = tls_report.failed.len(),
            "SIGHUP TLS reload completed with hook failures"
        );
    }
    use crate::runtime::audit_log::{AuditAuthSource, AuditEvent, AuditFieldEscaper, Outcome};
    let outcome = if tls_report.failed.is_empty() {
        Outcome::Success
    } else {
        Outcome::Error
    };
    runtime.audit_log().record_event(
        AuditEvent::builder("config/sighup_reload")
            .source(AuditAuthSource::System)
            .resource("secrets")
            .outcome(outcome)
            .field(AuditFieldEscaper::field("ts_unix_ms", now_ms))
            .field(AuditFieldEscaper::field(
                "tls_reload_generation",
                tls_report.generation,
            ))
            .field(AuditFieldEscaper::field(
                "tls_reloaded_hooks",
                tls_report.succeeded.len(),
            ))
            .field(AuditFieldEscaper::field(
                "tls_failed_hooks",
                tls_report.failed.len(),
            ))
            .build(),
    );
}

fn read_pem(label: &str, path: &std::path::Path) -> Result<Vec<u8>, String> {
    std::fs::read(path).map_err(|e| format!("read {label} {}: {e}", path.display()))
}

fn resolve_pg_wire_tls(config: &ServerCommandConfig) -> Option<crate::wire::WireTlsConfig> {
    let tls_configured = config.wire_tls_bind_addr.is_some()
        || (config.wire_tls_cert.is_some() && config.wire_tls_key.is_some());
    if !tls_configured {
        return None;
    }
    resolve_wire_tls_config(config)
        .map_err(|e| {
            tracing::error!(err = %e, "pg wire TLS config error; listener will run plaintext");
        })
        .ok()
}

fn resolve_grpc_tls_options(config: &ServerCommandConfig) -> Result<crate::GrpcTlsOptions, String> {
    let (cert_pem, key_pem) = match (&config.grpc_tls_cert, &config.grpc_tls_key) {
        (Some(cert), Some(key)) => (read_pem("grpc cert", cert)?, read_pem("grpc key", key)?),
        _ => {
            let dev = std::env::var("RED_GRPC_TLS_DEV")
                .ok()
                .is_some_and(|v| is_truthy(&v));
            crate::bail_if!(
                !dev,
                "gRPC TLS configured but no cert/key supplied — set \
                     REDDB_GRPC_TLS_CERT / REDDB_GRPC_TLS_KEY (or \
                     RED_GRPC_TLS_DEV=1 to auto-generate a self-signed cert)"
                    .to_string()
            );
            let dir = config_parent_dir(config);
            let (cert_path, key_path) =
                (dir.join("grpc-tls-cert.pem"), dir.join("grpc-tls-key.pem"));
            crate::wire::tls::ensure_dev_tls_cert_pair(
                &cert_path,
                &key_path,
                "RedDB Wire",
                Some("RedDB"),
            )
            .map_err(|e| format!("load or generate dev grpc cert: {e}"))?;
            let cert_pem = read_pem("grpc dev cert", &cert_path)?;
            let key_pem = read_pem("grpc dev key", &key_path)?;
            let fp = sha256_pem_fingerprint(&cert_pem);
            tracing::warn!(
                target: "reddb::security", transport = "grpc", cert_sha256 = %fp,
                "RED_GRPC_TLS_DEV=1: using auto-generated self-signed cert; DO NOT use in production"
            );
            (cert_pem, key_pem)
        }
    };
    let client_ca_pem = config
        .grpc_tls_client_ca
        .as_deref()
        .map(|p| read_pem("grpc client CA", p))
        .transpose()?;
    Ok(crate::GrpcTlsOptions {
        cert_pem,
        key_pem,
        client_ca_pem,
    })
}

fn sha256_pem_fingerprint(pem: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    Sha256::digest(pem)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

fn resolve_wire_tls_config(
    config: &ServerCommandConfig,
) -> Result<crate::wire::WireTlsConfig, String> {
    match (&config.wire_tls_cert, &config.wire_tls_key) {
        (Some(cert), Some(key)) => Ok(crate::wire::WireTlsConfig {
            cert_path: cert.clone(),
            key_path: key.clone(),
        }),
        _ => crate::wire::tls::auto_generate_cert(&config_parent_dir(config))
            .map_err(|e| e.to_string()),
    }
}

#[inline(never)]
fn build_runtime_and_auth_store(
    config: &ServerCommandConfig,
    db_options: RedDBOptions,
) -> Result<(RedDBRuntime, Arc<AuthStore>, Option<TelemetryGuard>), String> {
    build_runtime_with_bootstrap(db_options, config.telemetry.clone(), &config.bootstrap)
}

pub(crate) fn build_runtime_with_telemetry(
    db_options: RedDBOptions,
    cli_telemetry: Option<TelemetryConfig>,
) -> Result<(RedDBRuntime, Arc<AuthStore>, Option<TelemetryGuard>), String> {
    build_runtime_with_bootstrap(db_options, cli_telemetry, &BootstrapConfig::default())
}

fn bootstrap_completed(runtime: &RedDBRuntime) -> Result<bool, String> {
    Ok(runtime
        .db()
        .store()
        .try_get_config(BOOTSTRAP_COMPLETED_KEY)
        .map_err(|e| e.to_string())?
        .is_some())
}

fn persist_bootstrap_auth(auth_store: &AuthStore) -> Result<(), String> {
    auth_store
        .persist_to_vault_result()
        .map_err(|e| format!("persist bootstrap auth state: {e}"))
}

fn startup_err(phase: &str, err: impl std::fmt::Display) -> String {
    let msg = err.to_string();
    OperatorEvent::StartupFailed {
        phase: phase.into(),
        error: msg.clone(),
    }
    .emit_global();
    msg
}

fn build_runtime_with_bootstrap(
    mut db_options: RedDBOptions,
    cli_telemetry: Option<TelemetryConfig>,
    bootstrap: &BootstrapConfig,
) -> Result<(RedDBRuntime, Arc<AuthStore>, Option<TelemetryGuard>), String> {
    crate::utils::check_secret_files(false)?;
    crate::utils::check_protecting_switches()?;
    crate::utils::guarding_secret("RED_ADMIN_TOKEN");
    db_options.metadata.insert(
        crate::api::SERVER_METADATA_KEY.to_string(),
        "true".to_string(),
    );
    let lease_boot = crate::runtime::lease_loop::prepare_lease_loop_if_required(&mut db_options)
        .map_err(|e| startup_err("lease_prepare", e))?;
    if db_options.scratch_dir.is_some() {
        warn_legacy_temp_audit_logs(&db_options);
    }
    let telemetry = cli_telemetry
        .unwrap_or_else(|| default_telemetry_for_path(db_options.data_path.as_deref()));
    let log_while_opening = crate::telemetry::log_while_opening(&telemetry);
    let runtime = RedDBRuntime::with_options(db_options.clone())
        .map_err(|e| startup_err("runtime_construction", e))?;
    crate::runtime::lease_loop::start_prepared_lease_loop(&runtime, lease_boot)
        .map_err(|e| startup_err("lease_loop", e))?;
    let config_path = crate::runtime::config_overlay::config_file_path();
    let merged = merge_telemetry_with_config(telemetry, &runtime);
    drop(log_while_opening);
    let telemetry_guard = crate::telemetry::init(merged);
    crate::runtime::config_overlay::log_unused_settings(&runtime.db().store(), &config_path);
    for warning in crate::utils::ignored_variable_warnings() {
        tracing::warn!("{warning}");
    }
    if let Some(problem) = db_options.metadata.get(REMOTE_BACKEND_PROBLEM_META) {
        tracing::warn!(target: "reddb::backup", "{problem}; no backup will be uploaded");
    }
    if let Some(warning) = db_options.misplaced_backups() {
        tracing::warn!(target: "reddb::backup", "{warning}");
    }
    runtime.log_backup_schedule();
    if let Some(limit) = runtime.db().store().config().resident_memory_bytes_max {
        tracing::info!(target: "reddb::storage::residency", resident_memory_bytes_max = limit, "bounded disk residency enabled");
    }
    let no_auth = db_options.no_auth_active();
    let auth_store = if db_options.auth.vault_enabled {
        let pager = runtime
            .db()
            .store()
            .pager()
            .cloned()
            .ok_or_else(|| "vault requires a paged database (persistent mode)".to_string())?;
        Arc::new(AuthStore::with_vault(db_options.auth.clone(), pager).map_err(|e| e.to_string())?)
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
    let bootstrap_already_completed = bootstrap_completed(&runtime)?;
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
    let vault_plan = crate::cluster::plan_vault_bootstrap(disposition);
    match disposition {
        BootstrapDisposition::SkipDevBypass => {
            debug_assert_eq!(vault_plan, VaultBootstrapPlan::SkipNoVault);
            eprintln!("{NO_AUTH_WARNING}");
            tracing::warn!("{NO_AUTH_WARNING}");
        }
        BootstrapDisposition::AlreadyComplete => {
            debug_assert_eq!(
                vault_plan,
                VaultBootstrapPlan::OpenClusterGlobalStore {
                    consume_secret_inputs: false
                }
            );
            apply_preset_from_config(&runtime, &auth_store, bootstrap)?;
            tracing::info!("bootstrap already completed, unsealing existing cluster auth store");
        }
        BootstrapDisposition::ProceedLocal => {
            debug_assert_eq!(
                vault_plan,
                VaultBootstrapPlan::OpenClusterGlobalStore {
                    consume_secret_inputs: true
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
        let store = runtime.db().store();
        if disposition != BootstrapDisposition::SkipDevBypass && was_set_up_with_login(&store) {
            tracing::warn!("{LOGIN_NO_LONGER_REQUIRED_WARNING}");
        }
        if let Some((setting, place)) =
            crate::runtime::config_overlay::setting_that_asks_for_login(&store, &config_path)
        {
            tracing::warn!(
                "`{setting}` in {place} can't require a login, so none is required; start the server with `--require-auth` (with a vault: `--vault --require-auth`)"
            );
        }
    }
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
    if let Some(archive) = runtime.serverless_wal_archive() {
        if let Err(err) = archive.publish_if_out_of_wal_pending(&runtime) {
            tracing::warn!(
                target: "reddb::serverless::archive", error = %err,
                "boot-time generation for auth vault changes failed; the archive retries it"
            );
        }
    }
    runtime.set_auth_store(Arc::clone(&auth_store));
    if let Some(secret) = crate::utils::env_with_file_fallback("REDDB_BROWSER_TOKEN_SECRET") {
        use crate::auth::browser_token::{BrowserTokenAuthority, BrowserTokenConfig};
        let authority = BrowserTokenAuthority::new(BrowserTokenConfig::new(secret.into_bytes()))?;
        runtime.set_browser_token_authority(Some(Arc::new(authority)));
    }
    runtime.enable_view_scheduler(db_options.startup_policy.materialized_views());
    Ok((runtime, auth_store, telemetry_guard))
}

const SESSION_PURGE_INTERVAL: Duration = Duration::from_secs(300);

fn start_server_maintenance(
    runtime: &RedDBRuntime,
    auth_store: &Arc<AuthStore>,
) -> tokio::task::JoinSet<()> {
    use crate::runtime::disk_space_monitor::{
        DiskSpaceMonitor, CRITICAL_PCT_KEY, DEFAULT_CRITICAL_PCT,
    };
    let mut tasks = tokio::task::JoinSet::new();
    let disk = runtime
        .db()
        .options()
        .data_path
        .as_deref()
        .map(|data_path| {
            let watch_dir = data_path
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(std::path::Path::new("."));
            let config = runtime.clone();
            let monitor = DiskSpaceMonitor::new(watch_dir, move || {
                config.config_u64(CRITICAL_PCT_KEY, DEFAULT_CRITICAL_PCT)
            });
            tasks.spawn(monitor.run())
        });
    let config_path = crate::runtime::config_overlay::config_file_path();
    let watcher_runtime = runtime.clone();
    let watcher =
        ConfigWatcher::with_store_provider(config_path, move || watcher_runtime.db().store());
    runtime.register_shutdown_hook(watcher.stop_handle());
    let config = tasks.spawn(watcher.run());
    let sessions = tasks.spawn(run_session_purge(
        Arc::clone(auth_store),
        SESSION_PURGE_INTERVAL,
    ));
    runtime.register_shutdown_hook(move || {
        if let Some(disk) = disk {
            disk.abort();
        }
        config.abort();
        sessions.abort();
    });
    tasks
}

async fn run_session_purge(store: Arc<AuthStore>, interval: Duration) {
    loop {
        tokio::time::sleep(interval).await;
        let store = Arc::clone(&store);
        if let Err(error) =
            tokio::task::spawn_blocking(move || store.purge_expired_sessions()).await
        {
            tracing::warn!(%error, "session purge failed");
            return;
        }
    }
}

fn maybe_apply_policy_break_glass(auth_store: &Arc<AuthStore>) {
    use crate::auth::self_lock_guard::BREAK_GLASS_ENV;
    let enabled = std::env::var(BREAK_GLASS_ENV)
        .ok()
        .is_some_and(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"));
    if !enabled {
        return;
    }
    let now = crate::utils::now_unix_millis() as u128;
    match auth_store.apply_policy_break_glass(now) {
        Ok(()) => tracing::warn!(env = BREAK_GLASS_ENV, "policy break-glass recovery applied"),
        Err(err) => {
            tracing::error!(env = BREAK_GLASS_ENV, %err, "policy break-glass recovery failed")
        }
    }
}

pub(crate) const BOOTSTRAP_COMPLETED_KEY: &str = "system.bootstrap.completed";
pub(crate) const BOOTSTRAP_PRESET_KEY: &str = "system.bootstrap.preset";
pub(crate) const BOOTSTRAP_FIRST_ADMIN_KEY: &str = "system.bootstrap.first_admin_id";

pub(crate) const BOOTSTRAP_PRESET_ENV: &str = "REDDB_BOOTSTRAP_PRESET";
pub(crate) const PRESET_ENV: &str = "REDDB_PRESET";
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

fn was_set_up_with_login(store: &crate::storage::UnifiedStore) -> bool {
    store
        .get_config(BOOTSTRAP_PRESET_KEY)
        .is_some_and(|p| p.as_text().is_some_and(preset_requires_login))
}

fn check_preset(preset: &str) -> Result<(), String> {
    match preset {
        PRESET_SIMPLE | PRESET_PRODUCTION | PRESET_REGULATED | PRESET_CLOUD => Ok(()),
        other => Err(format!(
            "bootstrap preset {other:?} is not recognised (expected `simple`, `production`, `regulated`, or `cloud`)"
        )),
    }
}

pub(crate) fn apply_preset(
    runtime: &RedDBRuntime,
    auth_store: &Arc<AuthStore>,
) -> Result<(), String> {
    apply_preset_from_config(runtime, auth_store, &BootstrapConfig::default())
}

fn apply_preset_from_config(
    runtime: &RedDBRuntime,
    auth_store: &Arc<AuthStore>,
    bootstrap: &BootstrapConfig,
) -> Result<(), String> {
    if bootstrap_completed(runtime)? {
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
            manifest_bootstrap.cert_out = bootstrap.cert_out.clone();
            if manifest_bootstrap.names_admin() {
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

fn require_login_for_manifest_admin(auth_store: &AuthStore, way_out: &str) -> Result<(), String> {
    crate::bail_if!(
        !auth_store.config().require_auth && auth_store.needs_bootstrap(),
        format!("the bootstrap manifest names an administrator, but this server doesn't require a login. {way_out}")
    );
    Ok(())
}

fn apply_named_preset(
    runtime: &RedDBRuntime,
    auth_store: &Arc<AuthStore>,
    bootstrap: &BootstrapConfig,
) -> Result<(), String> {
    let preset = bootstrap.resolved_preset();
    if !auth_store.needs_bootstrap() {
        persist_bootstrap_state(runtime, &preset, None)?;
        tracing::info!(preset = %preset, "durable auth state present, skipping preset bootstrap");
        return Ok(());
    }
    let require_auth = auth_store.config().require_auth;
    if preset == PRESET_SIMPLE && (require_auth || auth_store.is_enabled()) {
        if !bootstrap_simple_admin(auth_store, bootstrap)? && require_auth {
            tracing::warn!(
                "required-auth simple preset is awaiting first-admin bootstrap; without REDDB_BOOTSTRAP_TOKEN it is accepted from loopback only"
            );
        }
        return Ok(());
    }
    let mut cert_out =
        if preset_requires_login(&preset) && auth_store.bootstrap_requires_certificate_delivery() {
            require_bootstrap_certificate_output(bootstrap, &preset)?;
            Some(open_bootstrap_certificate_output(bootstrap)?)
        } else {
            None
        };
    let first_admin_id = match preset.as_str() {
        PRESET_SIMPLE => None,
        PRESET_PRODUCTION => Some(apply_production_preset_from_config(
            auth_store,
            bootstrap,
            &mut cert_out,
        )?),
        PRESET_CLOUD => Some(apply_cloud_preset(
            runtime,
            auth_store,
            bootstrap,
            &mut cert_out,
        )?),
        PRESET_REGULATED => {
            apply_regulated_preset(runtime, auth_store)?;
            None
        }
        _ => return check_preset(&preset),
    };
    persist_bootstrap_auth(auth_store)?;
    persist_bootstrap_state(runtime, &preset, first_admin_id.as_deref())?;
    tracing::info!(preset = %preset, "bootstrap preset applied");
    Ok(())
}

fn bootstrap_simple_admin(
    auth_store: &Arc<AuthStore>,
    bootstrap: &BootstrapConfig,
) -> Result<bool, String> {
    let (username, password) = match (
        bootstrap.production_username(),
        bootstrap.production_password(),
    ) {
        (Some(u), Some(p)) => (u, p),
        (None, None) => return Ok(false),
        _ => {
            tracing::error!("first-admin credentials are incomplete: both REDDB_USERNAME and REDDB_PASSWORD are required");
            return Ok(false);
        }
    };
    let mut cert_out = if auth_store.bootstrap_requires_certificate_delivery() {
        if bootstrap.selected_cert_out().is_none() {
            tracing::error!("first-admin credentials were not applied: the vault is enabled and needs REDDB_BOOTSTRAP_CERT_OUT to deliver its certificate");
            return Ok(false);
        }
        Some(open_bootstrap_certificate_output(bootstrap)?)
    } else {
        None
    };
    bootstrap_with_certificate_output(auth_store, &username, &password, &mut cert_out)?;
    persist_bootstrap_auth(auth_store)?;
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
        if !self.committed {
            self.file.take();
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

fn open_bootstrap_certificate_output(
    bootstrap: &BootstrapConfig,
) -> Result<BootstrapCertificateOutput, String> {
    let path = bootstrap
        .selected_cert_out()
        .ok_or_else(|| "bootstrap certificate output is not configured".to_string())?;
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let file = options
        .open(&path)
        .map_err(|e| format!("create --bootstrap-cert-out {}: {e}", path.display()))?;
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
    let file = output
        .file
        .as_mut()
        .ok_or_else(|| "bootstrap certificate output is closed".to_string())?;
    writeln!(file, "{certificate_hex}")
        .map_err(|e| format!("write --bootstrap-cert-out {}: {e}", output.path.display()))?;
    file.sync_all()
        .map_err(|e| format!("sync --bootstrap-cert-out {}: {e}", output.path.display()))
}

fn bootstrap_with_certificate_output(
    auth_store: &Arc<AuthStore>,
    username: &str,
    password: &str,
    certificate_output: &mut Option<BootstrapCertificateOutput>,
) -> Result<crate::auth::store::BootstrapResult, String> {
    let mut staged = false;
    let result = auth_store
        .bootstrap_with_certificate_delivery(username, password, |certificate| {
            let output = certificate_output.as_mut().ok_or_else(|| {
                crate::auth::AuthError::Internal(
                    "bootstrap certificate output was not prepared".to_string(),
                )
            })?;
            stage_bootstrap_certificate(output, certificate)
                .map_err(crate::auth::AuthError::Internal)?;
            staged = true;
            Ok(())
        })
        .map_err(|e| format!("bootstrap first admin: {e}"))?;
    if !staged {
        if let (Some(cert), Some(output)) =
            (result.certificate.as_deref(), certificate_output.as_mut())
        {
            stage_bootstrap_certificate(output, cert)?;
            staged = true;
        }
    }
    if staged {
        let mut output = certificate_output
            .take()
            .ok_or_else(|| "bootstrap certificate output was not prepared".to_string())?;
        output.committed = true;
        tracing::info!(
            target: "reddb::bootstrap",
            path = %output.path.display(),
            "first-boot self-bootstrap: wrote unseal certificate to --bootstrap-cert-out (consume via REDDB_CERTIFICATE_FILE on the next boot)"
        );
    }
    Ok(result)
}

fn ensure_persisted_auth_state(
    bootstrap_completed: bool,
    require_auth: bool,
    needs_bootstrap: bool,
) -> Result<(), String> {
    crate::bail_if!(
        bootstrap_completed && require_auth && needs_bootstrap,
        "persistent database is marked bootstrapped but its authentication state is empty; refusing to reopen public bootstrap".to_string()
    );
    Ok(())
}

fn require_bootstrap_certificate_output(
    bootstrap: &BootstrapConfig,
    preset: &str,
) -> Result<(), String> {
    crate::bail_if!(
        bootstrap.selected_cert_out().is_none(),
        format!("bootstrap preset `{preset}` requires --bootstrap-cert-out (or REDDB_BOOTSTRAP_CERT_OUT); vault certificates are never written to logs")
    );
    Ok(())
}

fn attach_allow_all(auth_store: &AuthStore, users: &[&crate::auth::UserId]) -> Result<(), String> {
    install_allow_all_policy(auth_store)?;
    for user in users {
        auth_store
            .attach_policy(
                crate::auth::store::PrincipalRef::User((*user).clone()),
                FIRST_ADMIN_ALLOW_ALL_POLICY,
            )
            .map_err(|e| format!("attach allow-all policy: {e}"))?;
    }
    Ok(())
}

fn require_opt(value: Option<String>, msg: &str) -> Result<String, String> {
    value.ok_or_else(|| msg.to_string())
}

fn apply_production_preset_from_config(
    auth_store: &Arc<AuthStore>,
    bootstrap: &BootstrapConfig,
    certificate_output: &mut Option<BootstrapCertificateOutput>,
) -> Result<String, String> {
    let username = require_opt(
        bootstrap.production_username(),
        "production preset requires --bootstrap-admin or REDDB_USERNAME (or REDDB_USERNAME_FILE)",
    )?;
    let password = require_opt(
        bootstrap.production_password(),
        "production preset requires --bootstrap-admin-password or REDDB_PASSWORD (or REDDB_PASSWORD_FILE)",
    )?;
    let result =
        bootstrap_with_certificate_output(auth_store, &username, &password, certificate_output)?;
    if result.certificate.is_some() {
        tracing::warn!("vault certificate issued by REDDB_PRESET=production and written to the configured certificate output");
    }
    let first_admin = crate::auth::UserId::platform(result.user.username.clone());
    attach_allow_all(auth_store, &[&first_admin])?;
    Ok(first_admin.to_string())
}

fn apply_cloud_preset(
    runtime: &RedDBRuntime,
    auth_store: &Arc<AuthStore>,
    bootstrap: &BootstrapConfig,
    certificate_output: &mut Option<BootstrapCertificateOutput>,
) -> Result<String, String> {
    use crate::auth::{Role, UserId};
    let head_user = require_opt(
        bootstrap.cloud_head_username(),
        "cloud preset requires --cloud-head-admin or REDDB_CLOUD_HEAD_ADMIN (or REDDB_USERNAME)",
    )?;
    let head_pass = require_opt(
        bootstrap.cloud_head_password(),
        "cloud preset requires --cloud-head-admin-password or REDDB_CLOUD_HEAD_ADMIN_PASSWORD (or REDDB_PASSWORD)",
    )?;
    let cust_user = require_opt(
        bootstrap.customer_username(),
        "cloud preset requires --customer-admin or REDDB_CUSTOMER_ADMIN",
    )?;
    let cust_pass = require_opt(
        bootstrap.customer_password(),
        "cloud preset requires --customer-admin-password or REDDB_CUSTOMER_ADMIN_PASSWORD",
    )?;
    crate::bail_if!(
        head_user == cust_user,
        "cloud preset requires distinct head and customer admin usernames".into()
    );
    let head =
        bootstrap_with_certificate_output(auth_store, &head_user, &head_pass, certificate_output)
            .map_err(|e| format!("bootstrap cloud head admin: {e}"))?;
    let head_id = UserId::platform(head.user.username.clone());
    auth_store
        .create_user(&cust_user, &cust_pass, Role::Admin)
        .map_err(|e| format!("create cloud customer admin: {e}"))?;
    let customer_id = UserId::platform(cust_user);
    attach_allow_all(auth_store, &[&head_id, &customer_id])?;
    install_cloud_guardrails(runtime, auth_store, &head_id)?;
    auth_store
        .attach_policy(
            crate::auth::store::PrincipalRef::User(customer_id),
            CLOUD_PROTECT_MANAGED_POLICY,
        )
        .map_err(|e| format!("attach cloud guardrail policy: {e}"))?;
    Ok(head_id.to_string())
}

pub(crate) fn install_allow_all_policy(auth_store: &AuthStore) -> Result<(), String> {
    auth_store
        .put_policy(crate::auth::store::first_admin_allow_all_policy())
        .map_err(|e| format!("install allow-all policy: {e}"))
}

fn install_guardrail_policy(auth_store: &AuthStore, label: &str, json: &str) -> Result<(), String> {
    let policy = crate::auth::policies::Policy::from_json_str(json)
        .map_err(|err| format!("compile {label} guardrail policy: {err}"))?;
    auth_store
        .put_policy(policy)
        .map_err(|err| format!("install {label} guardrail policy: {err}"))
}

fn install_guardrail_entries(
    runtime: &RedDBRuntime,
    label: &str,
    entries: Vec<ConfigRegistryEntry>,
) -> Result<(), String> {
    for entry in entries.iter().cloned() {
        runtime
            .config_registry()
            .restore_bootstrap_entry(entry)
            .map_err(|err| format!("install {label} registry entry: {err}"))?;
    }
    crate::cli::bootstrap_manifest::persist_registry_state(runtime, &entries)
}

fn policy_registry_entry(id: &str, schema: &str, updated_at_ms: u128) -> ConfigRegistryEntry {
    regulated_registry_entry(
        id,
        crate::auth::managed_policy::RESOURCE_TYPE_POLICY,
        schema,
        "policy:*",
        &format!("policy:{id}"),
        updated_at_ms,
    )
}

fn namespace_registry_entry(ns: &str, updated_at_ms: u128) -> ConfigRegistryEntry {
    regulated_registry_entry(
        ns,
        crate::auth::managed_config::RESOURCE_TYPE_CONFIG_NAMESPACE,
        "config_namespace",
        "config:write",
        &format!("config:{ns}.*"),
        updated_at_ms,
    )
}

fn install_cloud_guardrails(
    runtime: &RedDBRuntime,
    auth_store: &Arc<AuthStore>,
    head_admin: &crate::auth::UserId,
) -> Result<(), String> {
    install_guardrail_policy(
        auth_store,
        "cloud",
        &format!(
            r#"{{"id":"{id}","version":1,"statements":[{{"effect":"deny","actions":["policy:put","policy:drop","policy:attach","policy:detach"],"resources":["policy:{id}"]}},{{"effect":"deny","actions":["user:delete","user:disable","user:password:change","user:role:update"],"resources":["user:{head_admin}"]}},{{"effect":"deny","actions":["config:write"],"resources":["config:{cloud}.*"]}}]}}"#,
            id = CLOUD_PROTECT_MANAGED_POLICY,
            cloud = CLOUD_CONFIG_NAMESPACE,
        ),
    )?;
    let now_ms = crate::utils::now_unix_millis() as u128;
    install_guardrail_entries(
        runtime,
        "cloud",
        vec![
            policy_registry_entry(CLOUD_PROTECT_MANAGED_POLICY, "policy", now_ms),
            namespace_registry_entry(CLOUD_CONFIG_NAMESPACE, now_ms),
        ],
    )
}

fn apply_regulated_preset(
    runtime: &RedDBRuntime,
    auth_store: &Arc<AuthStore>,
) -> Result<(), String> {
    use crate::auth::store::{PrincipalRef, PUBLIC_IAM_GROUP};
    runtime.query_audit().enable_infrastructure();
    install_guardrail_policy(
        auth_store,
        "regulated",
        &format!(
            r#"{{"id":"{id}","version":1,"statements":[{{"effect":"deny","actions":["policy:put","policy:drop","policy:attach","policy:detach"],"resources":["policy:{id}"]}},{{"effect":"deny","actions":["config:write"],"resources":["config:{audit}.*","config:{evidence}.*","config:{query_audit}.*"]}}]}}"#,
            id = REGULATED_PROTECT_MANAGED_POLICY,
            audit = REGULATED_AUDIT_CONFIG_NAMESPACE,
            evidence = REGULATED_EVIDENCE_CONFIG_NAMESPACE,
            query_audit = REGULATED_QUERY_AUDIT_CONFIG_NAMESPACE,
        ),
    )?;
    auth_store
        .attach_policy(
            PrincipalRef::Group(PUBLIC_IAM_GROUP.into()),
            REGULATED_PROTECT_MANAGED_POLICY,
        )
        .map_err(|err| format!("attach regulated guardrail policy: {err}"))?;
    let now_ms = crate::utils::now_unix_millis() as u128;
    install_guardrail_entries(
        runtime,
        "regulated",
        vec![
            policy_registry_entry(REGULATED_PROTECT_MANAGED_POLICY, "iam_policy", now_ms),
            namespace_registry_entry(REGULATED_AUDIT_CONFIG_NAMESPACE, now_ms),
            namespace_registry_entry(REGULATED_EVIDENCE_CONFIG_NAMESPACE, now_ms),
            namespace_registry_entry(REGULATED_QUERY_AUDIT_CONFIG_NAMESPACE, now_ms),
        ],
    )
}

fn regulated_registry_entry(
    id: &str,
    resource_type: &str,
    schema: &str,
    required_action: &str,
    required_resource: &str,
    updated_at_ms: u128,
) -> ConfigRegistryEntry {
    ConfigRegistryEntry {
        id: id.to_string(),
        version: 1,
        resource_type: resource_type.to_string(),
        schema: schema.to_string(),
        mutability: crate::auth::registry::Mutability::Immutable,
        sensitivity: crate::auth::registry::Sensitivity::Internal,
        managed: true,
        required_action: required_action.to_string(),
        required_resource: required_resource.to_string(),
        evidence_requirement: crate::auth::registry::EvidenceRequirement::Metadata,
        updated_by: "system:regulated-preset".into(),
        updated_at_ms,
    }
}

fn persist_bootstrap_state(
    runtime: &RedDBRuntime,
    preset: &str,
    first_admin_id: Option<&str>,
) -> Result<(), String> {
    let mut tree = crate::serde_json::Map::new();
    tree.insert(
        BOOTSTRAP_COMPLETED_KEY.into(),
        crate::serde_json::Value::Bool(true),
    );
    tree.insert(
        BOOTSTRAP_PRESET_KEY.into(),
        crate::serde_json::Value::String(preset.into()),
    );
    if let Some(id) = first_admin_id {
        tree.insert(
            BOOTSTRAP_FIRST_ADMIN_KEY.into(),
            crate::serde_json::Value::String(id.into()),
        );
    }
    runtime
        .db()
        .store()
        .try_set_config_tree("", &crate::serde_json::Value::Object(tree))
        .map_err(|e| e.to_string())?;
    Ok(())
}

pub(crate) fn merge_telemetry_with_config(
    mut cli: crate::telemetry::TelemetryConfig,
    runtime: &RedDBRuntime,
) -> TelemetryConfig {
    use reddb_types::Value;
    let store = runtime.db().store();
    let cfg_text = |key| match store.get_config(key) {
        Some(Value::Text(v)) => Some(v.to_string()),
        _ => None,
    };
    if !cli.level_explicit {
        if let Some(v) = cfg_text("logging.level") {
            cli.level_filter = v;
        }
    }
    if !cli.format_explicit {
        if let Some(p) = cfg_text("logging.format").and_then(|v| LogFormat::parse(&v)) {
            cli.format = p;
        }
    }
    if !cli.rotation_keep_days_explicit {
        if let Some(n) = match store.get_config("logging.keep_days") {
            Some(Value::Integer(n)) => u16::try_from(n).ok(),
            Some(Value::UnsignedInteger(n)) => u16::try_from(n).ok(),
            Some(Value::Text(v)) => v.parse::<u16>().ok(),
            _ => None,
        } {
            cli.rotation_keep_days = n;
        }
    }
    if !cli.file_prefix_explicit {
        if let Some(v) = cfg_text("logging.file_prefix").filter(|v| !v.is_empty()) {
            cli.file_prefix = v;
        }
    }
    if !cli.log_dir_explicit && !cli.log_file_disabled {
        if let Some(v) = cfg_text("logging.dir").filter(|v| !v.is_empty()) {
            cli.log_dir = Some(PathBuf::from(v));
        }
    }
    cli
}

#[cfg(test)]
mod telemetry_merge_tests {
    use super::*;
    use crate::telemetry::{LogFormat, TelemetryConfig};
    use std::path::Path;
    fn merged_with(
        key: &str,
        val: &str,
        tweak: impl FnOnce(&mut TelemetryConfig),
    ) -> TelemetryConfig {
        let rt = RedDBRuntime::mem();
        rt.db()
            .store()
            .set_config_tree(key, &crate::serde_json::Value::String(val.into()));
        let mut cli = TelemetryConfig {
            log_dir: Some(PathBuf::from("/tmp/reddb-default/logs")),
            format: LogFormat::Json,
            ..Default::default()
        };
        tweak(&mut cli);
        merge_telemetry_with_config(cli, &rt)
    }
    #[test]
    fn config_log_dir_promoted_when_flag_absent() {
        assert_eq!(
            merged_with("logging.dir", "/var/log/reddb", |_| {})
                .log_dir
                .as_deref(),
            Some(Path::new("/var/log/reddb"))
        );
    }
    #[test]
    fn explicit_log_dir_wins_over_config() {
        let m = merged_with("logging.dir", "/var/log/reddb", |c| {
            c.log_dir = Some(PathBuf::from("/custom/dir"));
            c.log_dir_explicit = true;
        });
        assert_eq!(m.log_dir.as_deref(), Some(Path::new("/custom/dir")));
    }
    #[test]
    fn no_log_file_beats_config_log_dir() {
        let m = merged_with("logging.dir", "/var/log/reddb", |c| {
            c.log_dir = None;
            c.log_file_disabled = true;
        });
        assert!(m.log_dir.is_none());
    }
    #[test]
    fn config_format_promoted_on_non_tty_default() {
        assert_eq!(
            merged_with("logging.format", "pretty", |_| {}).format,
            LogFormat::Pretty
        );
    }
    #[test]
    fn explicit_format_wins_over_config() {
        let m = merged_with("logging.format", "pretty", |c| {
            c.format = LogFormat::Json;
            c.format_explicit = true;
        });
        assert_eq!(m.format, LogFormat::Json);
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

fn configure_http_budget(
    config: &ServerCommandConfig,
    runtime: &RedDBRuntime,
) -> crate::server::HttpLimitsResolved {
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
        handler_timeout_ms = resolved.handler_timeout_ms,
        retry_after_secs = resolved.retry_after_secs,
        max_inflight_per_principal = resolved.max_inflight_per_principal,
        "http_limits resolved"
    );
    runtime.configure_execution_admission(
        resolved.execution_workers,
        resolved
            .max_handlers
            .saturating_sub(resolved.execution_workers),
        resolved.handler_timeout_ms,
    );
    resolved
}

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

fn apply_websocket_allowed_origins(
    server: RedDBServer,
    config: &ServerCommandConfig,
) -> RedDBServer {
    let origins: Vec<String> = if !config.ws_allowed_origins.is_empty() {
        config
            .ws_allowed_origins
            .iter()
            .flat_map(|e| parse_ws_allowed_origins(e))
            .collect()
    } else if let Some(raw) = env_any(&["REDDB_WS_ALLOWED_ORIGINS", "RED_WS_ALLOWED_ORIGINS"]) {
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

fn spawn_admin_metrics_listeners(runtime: &RedDBRuntime, auth_store: &Arc<AuthStore>) {
    use crate::server::ServerSurface;
    for (env_var, surface, label) in [
        ("RED_ADMIN_BIND", ServerSurface::AdminOnly, "admin"),
        ("RED_METRICS_BIND", ServerSurface::MetricsOnly, "metrics"),
    ] {
        if let Some(addr) = env_nonempty(env_var) {
            let server = RedDBServer::with_options(
                runtime.clone(),
                ServerOptions {
                    bind_addr: addr.clone(),
                    surface,
                    ..ServerOptions::default()
                },
            )
            .with_auth(auth_store.clone());
            let _ = server.serve_in_background();
            tracing::info!(transport = "http", surface = label, bind = %addr, "listener online");
        }
    }
}

fn resolve_http_tls_config(
    config: &ServerCommandConfig,
) -> Result<crate::server::tls::HttpTlsConfig, String> {
    let (cert_path, key_path) = match (&config.http_tls_cert, &config.http_tls_key) {
        (Some(cert), Some(key)) => (cert.clone(), key.clone()),
        (None, None) => {
            let auto = crate::server::tls::auto_generate_dev_cert(&config_parent_dir(config))
                .map_err(|err| format!("HTTP TLS dev: {err}"))?;
            (auto.cert_path, auto.key_path)
        }
        _ => {
            return Err("HTTP TLS requires both --http-tls-cert and --http-tls-key (or neither, with RED_HTTP_TLS_DEV=1)".into());
        }
    };
    Ok(crate::server::tls::HttpTlsConfig {
        cert_path,
        key_path,
        client_ca_path: config.http_tls_client_ca.clone(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::policies::{EvalContext, Policy, ResourceRef};
    use crate::auth::store::PrincipalRef;
    use crate::auth::{AuthConfig, Role, UserId};
    use crate::runtime::mvcc::{clear_current_auth_identity, set_current_auth_identity};
    use crate::storage::StorageDeployPreset;
    use reddb_types::Value;
    struct EnvGuard {
        _lock: std::sync::MutexGuard<'static, ()>,
        clear: fn(),
    }
    impl Drop for EnvGuard {
        fn drop(&mut self) {
            (self.clear)();
        }
    }
    fn no_auth_env_lock() -> &'static std::sync::Mutex<()> {
        static LOCK: std::sync::OnceLock<std::sync::Mutex<()>> = std::sync::OnceLock::new();
        LOCK.get_or_init(|| std::sync::Mutex::new(()))
    }
    fn lock_env() -> std::sync::MutexGuard<'static, ()> {
        no_auth_env_lock().lock().unwrap_or_else(|e| e.into_inner())
    }
    fn set_env(k: &str, v: impl AsRef<std::ffi::OsStr>) {
        unsafe { std::env::set_var(k, v) };
    }
    fn set_envs(vars: &[(&str, &str)]) {
        for &(k, v) in vars {
            set_env(k, v);
        }
    }
    fn remove_envs(keys: &[&str]) {
        unsafe {
            for &k in keys {
                std::env::remove_var(k);
            }
        }
    }
    fn remove_env_words(keys: &str) {
        unsafe {
            for k in keys.split_whitespace() {
                std::env::remove_var(k);
            }
        }
    }
    fn clear_preset_env() {
        remove_envs(&[BOOTSTRAP_PRESET_ENV, PRESET_ENV, BOOTSTRAP_CERT_OUT_ENV]);
        remove_env_words(
            "REDDB_BOOTSTRAP_MANIFEST REDDB_AUTH REDDB_REQUIRE_AUTH REDDB_NO_AUTH REDDB_DEV \
             REDDB_VAULT REDDB_USERNAME REDDB_PASSWORD REDDB_USERNAME_FILE REDDB_PASSWORD_FILE \
             REDDB_CLOUD_HEAD_ADMIN REDDB_CLOUD_HEAD_ADMIN_PASSWORD REDDB_CLOUD_HEAD_ADMIN_PASSWORD_FILE \
             REDDB_CUSTOMER_ADMIN REDDB_CUSTOMER_ADMIN_PASSWORD REDDB_CUSTOMER_ADMIN_PASSWORD_FILE",
        );
    }
    fn clear_backup_env() {
        remove_env_words(
            "REDDB_BACKUP_S3_ENDPOINT REDDB_BACKUP_S3_BUCKET REDDB_BACKUP_S3_PREFIX \
             REDDB_BACKUP_S3_ACCESS_KEY_ID REDDB_BACKUP_S3_SECRET_ACCESS_KEY REDDB_BACKUP_S3_REGION \
             REDDB_BACKUP_CHECKPOINT_INTERVAL_SECS REDDB_BACKUP_WAL_FLUSH_INTERVAL_SECS \
             REDDB_BACKUP_PAUSE_ON_LAG_SECS",
        );
    }
    fn lock_preset_env() -> EnvGuard {
        let lock = lock_env();
        clear_preset_env();
        EnvGuard {
            _lock: lock,
            clear: clear_preset_env,
        }
    }
    fn lock_backup_env() -> EnvGuard {
        let lock = lock_env();
        clear_backup_env();
        EnvGuard {
            _lock: lock,
            clear: clear_backup_env,
        }
    }
    fn bootstrap_cert_path(label: &str) -> PathBuf {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        std::env::temp_dir().join(format!("reddb-{label}-{}-{nanos}.cert", std::process::id()))
    }
    fn test_systemd_with(f: impl FnOnce(&mut SystemdServiceConfig)) -> SystemdServiceConfig {
        let mut cfg = SystemdServiceConfig {
            service_name: "reddb".into(),
            binary_path: PathBuf::from("/usr/local/bin/red"),
            run_user: "reddb".into(),
            run_group: "reddb".into(),
            data_path: reddb_file::default_service_database_path(),
            router_bind_addr: None,
            grpc_bind_addr: None,
            http_bind_addr: None,
            login_certificate_file: None,
        };
        f(&mut cfg);
        cfg
    }
    pub(super) fn no_auth_test_config(no_auth: bool) -> ServerCommandConfig {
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
            role: "standalone".into(),
            primary_addr: None,
            storage_profile: StorageProfileSelection::embedded_single_file(),
            auth: false,
            require_auth: false,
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
    fn fresh_runtime_and_store() -> (RedDBRuntime, Arc<AuthStore>) {
        (
            RedDBRuntime::mem(),
            Arc::new(AuthStore::new(AuthConfig::default())),
        )
    }
    fn policy_ok(s: &AuthStore, user: &str, act: &str, kind: &str, res: &str) -> bool {
        let ctx = EvalContext {
            now_ms: 1_700_000_000_000,
            principal_is_admin_role: true,
            principal_is_platform_scoped: true,
            ..Default::default()
        };
        s.check_policy_authz(
            &UserId::platform(user),
            act,
            &ResourceRef::new(kind, res),
            &ctx,
        )
    }
    fn assert_auth_flags(o: &RedDBOptions, enabled: bool, req: bool, vault: bool) {
        assert_eq!(
            (o.auth.enabled, o.auth.require_auth, o.auth.vault_enabled),
            (enabled, req, vault)
        );
    }
    fn is_bootstrapped(rt: &RedDBRuntime) -> bool {
        rt.db()
            .store()
            .get_config(BOOTSTRAP_COMPLETED_KEY)
            .is_some()
    }
    fn exec_as(
        rt: &RedDBRuntime,
        user: &str,
        sql: &str,
    ) -> crate::RedDBResult<crate::runtime::RuntimeQueryResult> {
        set_current_auth_identity(user.to_string(), Role::Admin);
        let res = rt.execute_query(sql);
        clear_current_auth_identity();
        res
    }
    fn assert_config_text(runtime: &RedDBRuntime, key: &str, expected: &str) {
        match runtime.db().store().get_config(key).unwrap() {
            Value::Text(s) => assert_eq!(s.as_ref(), expected),
            other => panic!("{other:?}"),
        }
    }
    fn serverless_vault_runtime(path: PathBuf, auth: AuthConfig) -> (RedDBRuntime, Arc<AuthStore>) {
        let rt = RedDBRuntime::with_options(
            RedDBOptions::persistent(path)
                .with_storage_profile(StorageDeployPreset::Serverless.selection())
                .unwrap(),
        )
        .unwrap();
        let pager = rt.db().store().pager().cloned().unwrap();
        let store = Arc::new(AuthStore::with_vault(auth, pager).unwrap());
        (rt, store)
    }
    fn try_colliding_bind(
        explicit: bool,
    ) -> (
        String,
        TransportReadiness,
        Result<Option<TcpListener>, String>,
    ) {
        let held = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = held.local_addr().unwrap().to_string();
        let mut r = TransportReadiness::default();
        let res = bind_listener_for_startup(&mut r, "http", &addr, explicit);
        drop(held);
        (addr, r, res)
    }
    #[test]
    fn server_runtime_receives_the_bootstrapped_auth_authority() {
        let mut opts = RedDBOptions::in_memory();
        opts.auth.enabled = true;
        let (rt, store, _tel) = build_runtime_with_telemetry(opts, None).unwrap();
        assert!(Arc::ptr_eq(&store, &rt.auth_store().unwrap()));
        let weak = Arc::downgrade(&store);
        drop((rt, store));
        assert!(weak.upgrade().is_none());
    }
    #[tokio::test]
    async fn session_purge_waits_before_releasing_an_expired_session_slot() {
        use crate::auth::privileges::UserAttributes;
        assert_eq!(SESSION_PURGE_INTERVAL, Duration::from_secs(300));
        let store = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            session_ttl_secs: 0,
            ..AuthConfig::default()
        }));
        let id = UserId::platform("expired");
        store
            .create_user("expired", "secret", Role::Read)
            .expect("create user");
        store
            .set_user_attributes(
                &id,
                UserAttributes {
                    connection_limit: Some(1),
                    ..Default::default()
                },
            )
            .expect("limit connections");
        store
            .authenticate_with_attrs(None, "expired", "secret")
            .expect("create counted session");
        assert!(store.acquire_connection_lease(&id).is_err());
        let interval = Duration::from_millis(50);
        let start = tokio::time::Instant::now();
        let purge = tokio::spawn(run_session_purge(Arc::clone(&store), interval));
        tokio::time::timeout(Duration::from_secs(5), async {
            while store.acquire_connection_lease(&id).is_err() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("purge frees the slot");
        assert!(start.elapsed() >= interval);
        purge.abort();
        assert!(purge.await.expect_err("cancel timer").is_cancelled());
    }
    #[tokio::test]
    async fn graceful_shutdown_cancels_server_maintenance_without_auth() {
        let runtime =
            RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("temporary store");
        let auth = Arc::new(AuthStore::new(AuthConfig {
            enabled: false,
            ..Default::default()
        }));
        let weak = Arc::downgrade(&auth);
        let mut tasks = start_server_maintenance(&runtime, &auth);
        assert_eq!(tasks.len(), 3);
        drop(auth);
        tokio::task::yield_now().await;
        assert!(weak.upgrade().is_some());
        let stopping = runtime.clone();
        tokio::task::spawn_blocking(move || stopping.graceful_shutdown(false))
            .await
            .expect("shutdown worker")
            .expect("graceful shutdown");
        tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(result) = tasks.join_next().await {
                assert!(result.expect_err("maintenance cancelled").is_cancelled());
            }
        })
        .await
        .expect("maintenance stops even with listeners still running");
        assert!(weak.upgrade().is_none());
    }
    #[test]
    fn runtime_workers_use_both_cores_on_small_instances() {
        assert_eq!(
            (
                suggested_worker_count(1),
                suggested_worker_count(2),
                suggested_worker_count(4)
            ),
            (1, 2, 3)
        );
    }
    #[test]
    fn render_systemd_unit_contains_expected_execstart() {
        let unit = render_systemd_unit(&test_systemd_with(|c| {
            c.grpc_bind_addr = Some("0.0.0.0:55055".into())
        }));
        assert!(unit.contains("ExecStart=/usr/local/bin/red server --path /var/lib/reddb/data.rdb --grpc-bind 0.0.0.0:55055"));
        assert!(unit.contains("ReadWritePaths=/var/lib/reddb"));
        for word in ["Environment", "--vault", "--require-auth"] {
            assert!(!unit.contains(word));
        }
    }
    #[test]
    fn a_unit_with_a_login_names_the_certificate_file() {
        let unit = render_systemd_unit(&test_systemd_with(|c| {
            c.http_bind_addr = Some("127.0.0.1:5000".into());
            c.login_certificate_file = Some(PathBuf::from(r#"/etc/reddb/100% "my" cert"#));
        }));
        let lines: Vec<_> = unit.lines().collect();
        assert!(
            lines.contains(&r#"Environment="REDDB_CERTIFICATE_FILE=/etc/reddb/100%% \"my\" cert""#)
        );
        assert!(lines.contains(&"ExecStart=/usr/local/bin/red server --path /var/lib/reddb/data.rdb --http-bind 127.0.0.1:5000 --vault --require-auth"));
    }
    #[test]
    fn a_service_with_a_login_names_the_first_steps_until_the_certificate_exists() {
        let folder = tempfile::tempdir().unwrap();
        let cert = folder.path().join("my certificate");
        let mut cfg = test_systemd_with(|c| {
            c.service_name = "reddb-api".into();
            c.run_group = "staff".into();
            c.data_path = PathBuf::from("/srv/reddb/data.rdb");
            c.http_bind_addr = Some("127.0.0.1:5000".into());
            c.login_certificate_file = Some(cert.clone());
        });
        let steps = cfg.first_start_steps().unwrap();
        for part in [
            "sudo -u reddb '/usr/local/bin/red' bootstrap --path '/srv/reddb/data.rdb' --vault",
            "--print-certificate) &&\n  printf '%s\\n' \"$certificate\" | sudo install",
            "-m 0400 -o reddb -g staff /dev/stdin",
            &format!("'{}'", cert.display()),
            "sudo systemctl start reddb-api.service",
        ] {
            assert!(steps.contains(part));
        }
        std::fs::write(&cert, "").unwrap();
        assert_eq!(cfg.first_start_steps(), Some(steps));
        std::fs::write(&cert, "certificate").unwrap();
        assert_eq!(cfg.first_start_steps(), None);
        cfg.login_certificate_file = None;
        assert_eq!(cfg.first_start_steps(), None);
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
            assert!(!service_stays_up(active, later) && !service_stays_up(later, active));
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
        let cfg = test_systemd_with(|c| {
            c.service_name = "reddb-api".into();
            c.data_path = PathBuf::from("/srv/reddb/live/data.rdb");
            c.http_bind_addr = Some("127.0.0.1:5000".into());
        });
        assert_eq!(cfg.data_dir(), PathBuf::from("/srv/reddb/live"));
        assert_eq!(
            cfg.unit_path(),
            PathBuf::from("/etc/systemd/system/reddb-api.service")
        );
    }
    #[test]
    fn render_systemd_unit_supports_dual_transport() {
        let unit = render_systemd_unit(&test_systemd_with(|c| {
            c.grpc_bind_addr = Some("0.0.0.0:55055".into());
            c.http_bind_addr = Some("0.0.0.0:5000".into());
        }));
        assert!(
            unit.contains("--grpc-bind 0.0.0.0:55055") && unit.contains("--http-bind 0.0.0.0:5000")
        );
    }
    #[test]
    fn render_systemd_unit_supports_router_mode() {
        let unit = render_systemd_unit(&test_systemd_with(|c| {
            c.router_bind_addr = Some(DEFAULT_ROUTER_BIND_ADDR.into())
        }));
        assert!(unit.contains("--bind 127.0.0.1:5050"));
        assert!(!unit.contains("--grpc-bind") && !unit.contains("--http-bind"));
    }
    #[test]
    fn explicit_bind_collision_is_fatal() {
        let (addr, r, res) = try_colliding_bind(true);
        assert!(res.unwrap_err().contains("explicit http listener bind"));
        assert_eq!((r.active.len(), r.failed.len()), (0, 1));
        assert!(r.failed[0].explicit && r.failed[0].bind_addr == addr);
    }
    #[test]
    fn secure_presets_require_certificate_file_delivery() {
        let _g = lock_env();
        remove_envs(&[BOOTSTRAP_CERT_OUT_ENV]);
        assert!(require_bootstrap_certificate_output(
            &BootstrapConfig::default(),
            PRESET_PRODUCTION
        )
        .is_err());
        let cfg = BootstrapConfig {
            cert_out: Some(bootstrap_cert_path("required-output")),
            ..Default::default()
        };
        assert!(require_bootstrap_certificate_output(&cfg, PRESET_PRODUCTION).is_ok());
    }
    #[test]
    fn official_images_enable_persistent_vault_auth() {
        for df in [
            include_str!("../../../Dockerfile"),
            include_str!("../../../docker/Dockerfile.release"),
            include_str!("../../../docker/Dockerfile.musl"),
        ] {
            assert!(df.contains("REDDB_AUTH=true") && df.contains("REDDB_REQUIRE_AUTH=true"));
            assert!(df.contains("REDDB_VAULT=true") && !df.contains("REDDB_VAULT=false"));
        }
    }
    #[test]
    fn completed_required_auth_database_cannot_reenter_bootstrap() {
        let err = ensure_persisted_auth_state(true, true, true).unwrap_err();
        assert!(err.contains("refusing to reopen public bootstrap"));
        assert!(ensure_persisted_auth_state(false, true, true).is_ok());
        assert!(ensure_persisted_auth_state(true, false, true).is_ok());
        assert!(ensure_persisted_auth_state(true, true, false).is_ok());
    }
    #[test]
    fn a_database_with_old_settings_starts_with_required_auth() {
        use crate::storage::{EntityData, EntityId, UnifiedEntity, UnifiedStore};
        let _g = lock_env();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("old.rdb");
        {
            let store = UnifiedStore::open(&path).unwrap();
            for (k, v) in [
                ("system.bootstrap.completed", Value::Boolean(true)),
                ("my.setting", Value::text("kept")),
            ] {
                let mut row =
                    UnifiedEntity::table_row(EntityId::new(0), "red_config", 1, Vec::new());
                if let EntityData::Row(d) = &mut row.data {
                    let named = [("key", Value::text(k)), ("value", v)].map(|(n, v)| (n.into(), v));
                    d.named = Some(Box::new(named.into_iter().collect()));
                }
                store.insert_auto("red_config", row).unwrap();
            }
            store.persist().unwrap();
        }
        let mut ro = RedDBOptions::persistent(&path).with_read_only(true);
        drop(RedDBRuntime::with_options(ro.clone()).unwrap());
        ro.auth.require_auth = true;
        assert!(build_runtime_with_telemetry(ro, None)
            .err()
            .unwrap()
            .contains("read-only server"));
        for _ in 1..=2 {
            let mut opts = RedDBOptions::persistent(&path);
            (opts.auth.enabled, opts.auth.require_auth) = (true, true);
            let auth = Arc::new(AuthStore::new(opts.auth.clone()));
            let rt = RedDBRuntime::with_options(opts).unwrap();
            let store = rt.db().store();
            assert_eq!(store.get_config("my.setting"), Some(Value::text("kept")));
            let completed = is_bootstrapped(&rt);
            assert!(!completed);
            ensure_persisted_auth_state(completed, true, auth.needs_bootstrap()).unwrap();
            apply_preset(&rt, &auth).unwrap();
            auth.bootstrap("root", "local-root").unwrap();
            rt.flush().unwrap();
        }
    }
    #[test]
    fn failed_certificate_delivery_reservation_is_removed() {
        let path = bootstrap_cert_path("failed-reservation");
        let bs = BootstrapConfig {
            cert_out: Some(path.clone()),
            ..Default::default()
        };
        let out = open_bootstrap_certificate_output(&bs).unwrap();
        assert!(path.exists());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
        drop(out);
        assert!(!path.exists());
    }
    #[test]
    fn configured_vault_credentials_do_not_require_certificate_output() {
        use crate::storage::engine::pager::{Pager, PagerConfig};
        let cfg = AuthConfig {
            enabled: true,
            require_auth: true,
            vault_enabled: true,
            ..Default::default()
        };
        let check = |make: fn(AuthConfig, Arc<Pager>) -> AuthStore| {
            let dir = tempfile::tempdir().unwrap();
            let pager =
                Arc::new(Pager::open(dir.path().join("test.rdb"), PagerConfig::default()).unwrap());
            let store = Arc::new(make(cfg.clone(), Arc::clone(&pager)));
            assert!(!store.bootstrap_requires_certificate_delivery());
            bootstrap_with_certificate_output(&store, "admin", "secret", &mut None).unwrap();
        };
        check(|c, p| AuthStore::with_vault_passphrase(c, p, "test-passphrase").unwrap());
        check(|c, p| AuthStore::with_vault_certificate(c, p, &"11".repeat(32)).unwrap());
    }
    #[test]
    fn required_auth_simple_preset_waits_for_durable_admin() {
        let _g = lock_env();
        let rt = RedDBRuntime::mem();
        let store = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            vault_enabled: true,
            ..Default::default()
        }));
        apply_preset(&rt, &store).unwrap();
        assert!(rt
            .db()
            .store()
            .try_get_config(BOOTSTRAP_COMPLETED_KEY)
            .unwrap()
            .is_none());
    }
    fn row_count(runtime: &RedDBRuntime) -> usize {
        runtime.rows("SELECT * FROM t").len()
    }
    fn server_with_one_row(config: &ServerCommandConfig, checkpoint: bool) {
        let rt = RedDBRuntime::with_options(config.to_db_options().unwrap()).unwrap();
        rt.exec("CREATE TABLE t (id INTEGER)");
        rt.exec("INSERT INTO t (id) VALUES (1)");
        rt.audit_log().record_event(
            crate::runtime::audit_log::AuditEvent::builder("test/server_run")
                .principal("operator")
                .build(),
        );
        assert!(rt.audit_log().wait_idle(Duration::from_secs(10)));
        if checkpoint {
            rt.checkpoint().unwrap();
        }
    }
    #[test]
    fn temp_dir_env_on_the_data_volume_never_touches_the_database() {
        let _g = lock_env();
        let vol = tempfile::tempdir().unwrap();
        let path = vol.path().join("reddb.rdb");
        let mut cfg = no_auth_test_config(true);
        cfg.path = Some(path.clone());
        server_with_one_row(&cfg, true);
        let op_file = vol.path().join("precious-operator-file.txt");
        std::fs::write(&op_file, b"keep me").unwrap();
        let support = reddb_file::layout::support_dir_for(&path);
        set_env(reddb_file::host::SCRATCH_DIR_ENV, vol.path());
        let opts = cfg.to_db_options();
        remove_envs(&[reddb_file::host::SCRATCH_DIR_ENV]);
        let opts = opts.unwrap();
        let scratch = opts.scratch_dir.clone().unwrap();
        assert_eq!(scratch.parent(), Some(vol.path()));
        assert!(scratch
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.starts_with(reddb_file::host::SCRATCH_ENTRY_PREFIX)));
        let rt = RedDBRuntime::with_options(opts).unwrap();
        assert_eq!(row_count(&rt), 1);
        assert_eq!(std::fs::read(&op_file).unwrap(), b"keep me");
        assert!(support.join("logs").join("audit.log").is_file());
    }
    fn writable_server_store(checkpoint: bool) -> (tempfile::TempDir, PathBuf) {
        let vol = tempfile::tempdir().unwrap();
        let path = vol.path().join("reddb.rdb");
        let mut cfg = no_auth_test_config(true);
        cfg.path = Some(path.clone());
        cfg.bounded_disk_residency = true;
        server_with_one_row(&cfg, checkpoint);
        let support = reddb_file::layout::support_dir_for(&path);
        assert!(support.join(reddb_file::host::SCRATCH_DIR_NAME).is_dir());
        assert!(support.join("logs").join("audit.log").is_file());
        #[cfg(unix)]
        for dir in [
            support.join(reddb_file::host::SCRATCH_DIR_NAME),
            support.join("logs"),
        ] {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(&dir).unwrap().permissions().mode() & 0o777,
                0o700
            );
        }
        (vol, path)
    }
    fn assert_offline_output(dest: &std::path::Path) {
        let out = dest.join("reddb.rdb");
        let support = reddb_file::layout::support_dir_for(&out);
        assert!(!support.join(reddb_file::host::SCRATCH_DIR_NAME).exists());
        assert!(
            std::fs::read_to_string(support.join("logs").join("audit.log"))
                .unwrap()
                .contains("test/server_run")
        );
        let rt = RedDBRuntime::with_options(
            RedDBOptions::persistent(&out).with_bounded_disk_residency(true),
        )
        .unwrap();
        assert_eq!(row_count(&rt), 1);
    }
    #[test]
    fn compaction_and_recovery_accept_a_writable_server_store() {
        let _g = lock_env();
        let (vol, path) = writable_server_store(true);
        let dest = vol.path().join("compacted");
        crate::storage::compact::compact_paged(&path, &dest).unwrap();
        assert_offline_output(&dest);
        let (vol, path) = writable_server_store(false);
        let dest = vol.path().join("recovered");
        crate::storage::compact::recover_paged_wal(&path, &dest).unwrap();
        assert_offline_output(&dest);
        let support = reddb_file::layout::support_dir_for(&path);
        std::fs::write(support.join("logs").join("notes.txt"), b"x").unwrap();
        let err = crate::storage::compact::recover_paged_wal(&path, &vol.path().join("rejected"))
            .unwrap_err();
        assert!(err.to_string().contains("support logs"));
    }
    #[test]
    fn writable_server_slow_query_log_never_lands_in_the_temp_dir() {
        let _g = lock_env();
        let legacy = reddb_file::host::temp_dir()
            .join("reddb-embedded-runtime")
            .join(format!("slow-{}", reddb_file::host::instance_id()));
        let existed = legacy.exists();
        set_env("RED_SLOW_QUERY_THRESHOLD_MS", "0");
        let (vol, path) = writable_server_store(true);
        remove_envs(&["RED_SLOW_QUERY_THRESHOLD_MS"]);
        assert_eq!(legacy.exists(), existed);
        let logs = reddb_file::layout::support_dir_for(&path).join("logs");
        let names: Vec<_> = std::fs::read_dir(&logs)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(names, [std::ffi::OsString::from("audit.log")]);
        drop(vol);
    }
    #[test]
    fn writable_server_keeps_scratch_and_audit_log_on_the_data_volume() {
        let _g = lock_env();
        let vol = tempfile::tempdir().unwrap();
        let path = vol.path().join("reddb.rdb");
        let support = reddb_file::layout::support_dir_for(&path);
        let scratch = support.join(reddb_file::host::SCRATCH_DIR_NAME);
        let mut cfg = no_auth_test_config(true);
        cfg.path = Some(path);
        let opts = cfg.to_db_options().unwrap();
        assert_eq!(opts.scratch_dir.as_deref(), Some(scratch.as_path()));
        assert_eq!(
            opts.layout_overrides.logs.audit_log,
            Some(LogDestination::File(support.join("logs").join("audit.log")))
        );
        drop(RedDBRuntime::with_options(opts.clone()).unwrap());
        let stale = scratch.join("reddb-agg-stale");
        std::fs::create_dir_all(&stale).unwrap();
        std::fs::write(stale.join("spill_0.bin"), b"batch").unwrap();
        let rt = RedDBRuntime::with_options(opts.clone()).unwrap();
        assert!(!stale.exists());
        assert_eq!(reddb_file::host::scratch_dir(), scratch);
        let Err(second) = RedDBRuntime::with_options(opts) else {
            panic!()
        };
        assert!(second.to_string().contains("scratch directory"));
        drop(rt);
        assert_ne!(reddb_file::host::scratch_dir(), scratch);
        cfg.read_only = true;
        assert_eq!(cfg.to_db_options().unwrap().scratch_dir, None);
    }
    #[test]
    fn server_options_preserve_explicit_disk_residency() {
        let _g = lock_env();
        let mut cfg = no_auth_test_config(true);
        assert!(!cfg.to_db_options().unwrap().bounded_disk_residency);
        cfg.bounded_disk_residency = true;
        assert!(cfg.to_db_options().unwrap().bounded_disk_residency);
    }
    #[test]
    fn replication_term_parser_defaults_and_rejects_unsafe_values() {
        assert_eq!(
            parse_replication_term(None).unwrap(),
            crate::replication::DEFAULT_REPLICATION_TERM
        );
        assert_eq!(parse_replication_term(Some("8")).unwrap(), 8);
        for raw in ["", "0", "-1", "abc"] {
            assert!(parse_replication_term(Some(raw))
                .unwrap_err()
                .contains("positive integer"));
        }
    }
    #[test]
    fn replication_quorum_parser_handles_async_sync_regions_timeout_and_rejects_invalid() {
        use crate::replication::quorum::QuorumMode;
        let q = parse_replication_quorum;
        assert!(q(None, None, None, None).unwrap().is_async());
        let sq = q(Some("sync"), Some("2"), None, Some("7500")).unwrap();
        assert_eq!(sq.mode, QuorumMode::Sync { min_replicas: 2 });
        assert_eq!(sq.timeout, Some(Duration::from_millis(7500)));
        let rq = q(
            Some("regions"),
            None,
            Some(" us-east-1 , eu-west-1 "),
            Some("0"),
        )
        .unwrap();
        match rq.mode {
            QuorumMode::Regions { required } => {
                assert!(
                    required.contains("us-east-1")
                        && required.contains("eu-west-1")
                        && required.len() == 2
                );
            }
            other => panic!("{other:?}"),
        }
        assert_eq!(rq.timeout, None);
        for args in [
            (Some("invalid"), None, None, None),
            (Some("sync"), Some("0"), None, None),
            (Some("regions"), None, Some(" , "), None),
            (Some("sync"), Some("1"), None, Some("nan")),
        ] {
            assert!(q(args.0, args.1, args.2, args.3).is_err());
        }
    }
    #[test]
    fn ws_allowed_origins_parse_and_wire_with_default_deny() {
        let _g = lock_env();
        remove_envs(&["REDDB_WS_ALLOWED_ORIGINS", "RED_WS_ALLOWED_ORIGINS"]);
        assert_eq!(
            parse_ws_allowed_origins(
                " https://app.example.com , , https://admin.example.com, https://app.example.com "
            ),
            vec![
                "https://app.example.com".to_string(),
                "https://admin.example.com".to_string()
            ]
        );
        let rt = RedDBRuntime::mem();
        let mut cfg = no_auth_test_config(true);
        let wired = |c: &ServerCommandConfig| {
            apply_websocket_allowed_origins(RedDBServer::new(rt.clone()), c)
        };
        assert!(wired(&cfg).websocket_allowed_origins().is_empty());
        set_env(
            "REDDB_WS_ALLOWED_ORIGINS",
            "https://env.example.com, https://two.example.com",
        );
        assert_eq!(
            wired(&cfg).websocket_allowed_origins(),
            &[
                "https://env.example.com".to_string(),
                "https://two.example.com".to_string()
            ]
        );
        cfg.ws_allowed_origins = vec!["https://cli.example.com".into()];
        assert_eq!(
            wired(&cfg).websocket_allowed_origins(),
            &["https://cli.example.com".to_string()]
        );
        remove_envs(&["REDDB_WS_ALLOWED_ORIGINS"]);
    }
    #[test]
    fn no_auth_flag_disables_every_auth_knob_and_stamps_metadata() {
        let _g = lock_preset_env();
        set_envs(&[("REDDB_USERNAME", "admin"), ("REDDB_PASSWORD", "hunter2")]);
        let opts = no_auth_test_config(true).to_db_options().unwrap();
        assert!(opts.no_auth_active());
        assert_auth_flags(&opts, false, false, false);
        assert_eq!(
            opts.metadata.get(NO_AUTH_META).map(String::as_str),
            Some("true")
        );
    }
    #[test]
    fn default_behaviour_without_no_auth_flag_is_unchanged() {
        let _g = lock_env();
        let opts = no_auth_test_config(false).to_db_options().unwrap();
        assert!(
            !opts.no_auth_active()
                && opts.metadata.get(NO_AUTH_META).is_none()
                && opts.auth.vault_enabled
        );
    }
    #[test]
    fn no_auth_active_blocks_bootstrap_from_env() {
        let _g = lock_preset_env();
        set_envs(&[("REDDB_USERNAME", "admin"), ("REDDB_PASSWORD", "hunter2")]);
        let opts = no_auth_test_config(true).to_db_options().unwrap();
        let store = AuthStore::new(opts.auth.clone());
        if !opts.no_auth_active() {
            store.bootstrap_from_env();
        }
        assert!(store.needs_bootstrap());
    }
    #[test]
    fn auth_env_knobs_enable_auth_require_auth_and_vault() {
        let _g = lock_preset_env();
        set_envs(&[
            ("REDDB_AUTH", "true"),
            ("REDDB_REQUIRE_AUTH", "true"),
            ("REDDB_VAULT", "true"),
        ]);
        let mut cfg = no_auth_test_config(false);
        cfg.vault = false;
        assert_auth_flags(&cfg.to_db_options().unwrap(), true, true, true);
    }
    #[test]
    fn production_and_cloud_presets_force_auth_require_auth_and_vault() {
        let _g = lock_preset_env();
        for preset in [PRESET_PRODUCTION, PRESET_CLOUD] {
            let mut cfg = no_auth_test_config(false);
            cfg.vault = false;
            cfg.bootstrap.preset = Some(preset.into());
            let opts = cfg.to_db_options().unwrap();
            assert_auth_flags(&opts, true, true, true);
            assert!(!opts.no_auth_active());
        }
    }
    #[test]
    fn no_auth_env_overrides_preset_forced_auth() {
        let _g = lock_preset_env();
        set_envs(&[
            ("REDDB_NO_AUTH", "true"),
            (BOOTSTRAP_PRESET_ENV, PRESET_CLOUD),
        ]);
        let mut cfg = no_auth_test_config(false);
        (cfg.auth, cfg.require_auth) = (true, true);
        let opts = cfg.to_db_options().unwrap();
        assert!(opts.no_auth_active());
        assert_auth_flags(&opts, false, false, false);
    }
    #[test]
    fn simple_preset_is_default_and_persists_state() {
        let _g = lock_preset_env();
        let (rt, auth) = fresh_runtime_and_store();
        apply_preset(&rt, &auth).unwrap();
        assert!(auth.needs_bootstrap());
        let store = rt.db().store();
        assert!(matches!(
            store.get_config(BOOTSTRAP_COMPLETED_KEY).unwrap(),
            Value::Boolean(true)
        ));
        assert_config_text(&rt, BOOTSTRAP_PRESET_KEY, PRESET_SIMPLE);
        assert!(!was_set_up_with_login(&store));
        for (preset, login) in [
            (PRESET_PRODUCTION, true),
            (PRESET_CLOUD, true),
            (PRESET_REGULATED, false),
        ] {
            let other = crate::storage::UnifiedStore::new();
            other.set_config_tree(BOOTSTRAP_PRESET_KEY, &crate::json!(preset));
            assert_eq!(was_set_up_with_login(&other), login);
        }
        assert!(store.get_config(BOOTSTRAP_FIRST_ADMIN_KEY).is_none());
    }
    #[test]
    fn b140_b415_simple_preset_with_auth_honours_operator_credentials() {
        let _g = lock_preset_env();
        for (require_auth, user, pass, created) in [true, false].into_iter().flat_map(|r| {
            [
                (r, Some("ops"), Some("test-password"), true),
                (r, Some("ops"), None, false),
                (r, None, Some("test-password"), false),
                (r, None, None, false),
            ]
        }) {
            clear_preset_env();
            if let Some(u) = user {
                set_env("REDDB_USERNAME", u);
            }
            if let Some(p) = pass {
                set_env("REDDB_PASSWORD", p);
            }
            let (rt, _) = fresh_runtime_and_store();
            for _ in ["first", "restart"] {
                let auth = Arc::new(AuthStore::new(AuthConfig {
                    enabled: true,
                    require_auth,
                    ..Default::default()
                }));
                apply_preset(&rt, &auth).unwrap();
                assert!(!is_bootstrapped(&rt));
                assert_eq!(!auth.needs_bootstrap(), created);
                if created {
                    assert!(auth.authenticate("ops", "test-password").is_ok());
                    assert!(auth.bootstrap("other", "other-password").is_err());
                }
            }
        }
    }
    fn assert_one_row(rt: &RedDBRuntime, sql: &str, col: Option<(&str, Value)>) {
        let res = rt.exec(sql);
        assert_eq!(res.result.records.len(), 1);
        if let Some((k, v)) = col {
            assert_eq!(res.result.records[0].get(k), Some(&v));
        }
    }
    fn assert_managed(rt: &RedDBRuntime, id: &str, kind: &str) {
        let e = rt.config_registry().get_active(id).unwrap();
        assert!(e.managed && e.resource_type == kind);
    }
    #[test]
    fn production_preset_creates_first_admin_with_allow_all_policy() {
        let _g = lock_preset_env();
        let cert = bootstrap_cert_path("production-admin");
        set_envs(&[
            (PRESET_ENV, PRESET_PRODUCTION),
            ("REDDB_USERNAME", "ops"),
            ("REDDB_PASSWORD", "hunter2"),
        ]);
        set_env(BOOTSTRAP_CERT_OUT_ENV, &cert);
        let (rt, auth) = fresh_runtime_and_store();
        apply_preset(&rt, &auth).unwrap();
        assert!(!auth.needs_bootstrap());
        let users = auth.list_users();
        assert!(users.len() == 1 && users[0].username == "ops" && users[0].tenant_id.is_none());
        let allow = auth.get_policy(FIRST_ADMIN_ALLOW_ALL_POLICY).unwrap();
        assert!(!allow.statements.is_empty());
        let ok = policy_ok(
            &auth,
            "ops",
            "config:write",
            "config",
            "red.config.audit.enabled",
        );
        assert!(ok);
        assert_config_text(&rt, BOOTSTRAP_FIRST_ADMIN_KEY, "ops");
        assert_config_text(&rt, BOOTSTRAP_PRESET_KEY, PRESET_PRODUCTION);
        let _ = std::fs::remove_file(cert);
    }
    #[test]
    fn bootstrap_preset_env_takes_precedence_over_legacy_preset_env() {
        let _g = lock_preset_env();
        set_envs(&[
            (BOOTSTRAP_PRESET_ENV, PRESET_REGULATED),
            (PRESET_ENV, PRESET_SIMPLE),
        ]);
        let opts = no_auth_test_config(false).to_db_options().unwrap();
        assert!(opts.control_events.compliance_mode && opts.query_audit.enabled);
    }
    #[test]
    fn cloud_preset_creates_system_head_and_customer_admins() {
        let _g = lock_preset_env();
        let cert = bootstrap_cert_path("cloud-admins");
        set_envs(&[
            (BOOTSTRAP_PRESET_ENV, PRESET_CLOUD),
            ("REDDB_CLOUD_HEAD_ADMIN", "head"),
            ("REDDB_CLOUD_HEAD_ADMIN_PASSWORD", "head-pass"),
            ("REDDB_CUSTOMER_ADMIN", "customer"),
            ("REDDB_CUSTOMER_ADMIN_PASSWORD", "customer-pass"),
        ]);
        set_env(BOOTSTRAP_CERT_OUT_ENV, &cert);
        let (rt, auth) = fresh_runtime_and_store();
        apply_preset(&rt, &auth).unwrap();
        assert_eq!(auth.get_user(None, "head").unwrap().tenant_id, None);
        assert_eq!(auth.get_user(None, "customer").unwrap().tenant_id, None);
        for (u, act, kind, res, allow) in [
            (
                "customer",
                "config:write",
                "config",
                "red.config.customer.enabled",
                true,
            ),
            (
                "head",
                "config:write",
                "config",
                "red.config.cloud.enabled",
                true,
            ),
            (
                "customer",
                "config:write",
                "config",
                "red.config.cloud.enabled",
                false,
            ),
            (
                "customer",
                "policy:drop",
                "policy",
                CLOUD_PROTECT_MANAGED_POLICY,
                false,
            ),
        ] {
            assert_eq!(policy_ok(&auth, u, act, kind, res), allow);
        }
        assert!(auth.get_user(None, "head").is_some());
        assert!(auth.get_policy(CLOUD_PROTECT_MANAGED_POLICY).is_some());
        assert!(rt
            .config_registry()
            .get_active(CLOUD_CONFIG_NAMESPACE)
            .is_some());
        assert_config_text(&rt, BOOTSTRAP_FIRST_ADMIN_KEY, "head");
        assert_config_text(&rt, BOOTSTRAP_PRESET_KEY, PRESET_CLOUD);
        let _ = std::fs::remove_file(cert);
    }
    #[test]
    fn cloud_preset_customer_cannot_disable_head_admin_or_drop_guardrail_policy() {
        let _g = lock_preset_env();
        let bs = BootstrapConfig {
            preset: Some(PRESET_CLOUD.into()),
            cloud_head_admin: Some("red_admin".into()),
            cloud_head_admin_password: Some("head-pass".into()),
            customer_admin: Some("admin".into()),
            customer_admin_password: Some("customer-pass".into()),
            cert_out: Some(bootstrap_cert_path("cloud-guardrail")),
            ..Default::default()
        };
        let (rt, auth) = fresh_runtime_and_store();
        apply_preset_from_config(&rt, &auth, &bs).unwrap();
        rt.set_auth_store(Arc::clone(&auth));
        let err = exec_as(&rt, "admin", "ALTER USER red_admin DISABLE")
            .unwrap_err()
            .to_string();
        assert!(err.contains("user:disable") && auth.get_user(None, "red_admin").unwrap().enabled);
        let drop_sql = format!("DROP POLICY '{CLOUD_PROTECT_MANAGED_POLICY}'");
        let err = exec_as(&rt, "admin", &drop_sql).unwrap_err().to_string();
        assert!(err.contains("managed policy"));
        assert!(auth.get_policy(CLOUD_PROTECT_MANAGED_POLICY).is_some());
        exec_as(
            &rt,
            "admin",
            "CREATE USER app_user WITH PASSWORD 'p' ROLE read",
        )
        .unwrap();
        exec_as(&rt, "admin", "ALTER USER app_user DISABLE").unwrap();
        assert!(!auth.get_user(None, "app_user").unwrap().enabled);
        let _ = bs.cert_out.as_ref().map(std::fs::remove_file);
    }
    #[test]
    fn cloud_preset_cli_admin_alias_wins_over_cloud_env_password() {
        let _g = lock_preset_env();
        set_env("REDDB_CLOUD_HEAD_ADMIN_PASSWORD", "env-head-pass");
        let bs = BootstrapConfig {
            preset: Some(PRESET_CLOUD.into()),
            admin_username: Some("head".into()),
            admin_password: Some("cli-head-pass".into()),
            customer_admin: Some("customer".into()),
            customer_admin_password: Some("customer-pass".into()),
            cert_out: Some(bootstrap_cert_path("cloud-alias")),
            ..Default::default()
        };
        let (rt, auth) = fresh_runtime_and_store();
        apply_preset_from_config(&rt, &auth, &bs).unwrap();
        auth.authenticate("head", "cli-head-pass").unwrap();
        assert!(auth.authenticate("head", "env-head-pass").is_err());
        let _ = bs.cert_out.as_ref().map(std::fs::remove_file);
    }
    #[test]
    fn bootstrap_intent_manifest_matches_cloud_flag_path() {
        let _g = lock_preset_env();
        let dir = tempfile::tempdir().unwrap();
        let (head_pw, cust_pw, path) = (
            dir.path().join("head.secret"),
            dir.path().join("customer.secret"),
            dir.path().join("intent.json"),
        );
        std::fs::write(&head_pw, "head-pass\n").unwrap();
        std::fs::write(&cust_pw, "customer-pass\n").unwrap();
        let manifest = ::serde_json::json!({
            "bootstrap": {
                "preset": "cloud",
                "cloud_head_admin": { "username": "head", "password_file": head_pw },
                "customer_admin": { "username": "customer", "password_file": cust_pw },
            },
        });
        std::fs::write(&path, ::serde_json::to_vec(&manifest).unwrap()).unwrap();
        let mut cfg = no_auth_test_config(false);
        cfg.bootstrap.manifest = Some(path);
        assert_auth_flags(&cfg.to_db_options().unwrap(), true, true, true);
        let (rt, auth) = fresh_runtime_and_store();
        apply_preset_from_config(&rt, &auth, &cfg.bootstrap).unwrap();
        auth.authenticate("head", "head-pass").unwrap();
        auth.authenticate("customer", "customer-pass").unwrap();
        assert!(auth.get_user(None, "head").is_some() && auth.get_user(None, "customer").is_some());
        assert!(auth.get_policy(CLOUD_PROTECT_MANAGED_POLICY).is_some());
        assert_config_text(&rt, BOOTSTRAP_PRESET_KEY, PRESET_CLOUD);
        apply_preset_from_config(&rt, &auth, &cfg.bootstrap).unwrap();
    }
    #[test]
    fn regulated_preset_enables_query_audit_infrastructure_without_rules() {
        let _g = lock_preset_env();
        set_env(PRESET_ENV, PRESET_REGULATED);
        let (rt, auth) = fresh_runtime_and_store();
        apply_preset(&rt, &auth).unwrap();
        assert!(rt.query_audit().is_enabled() && rt.query_audit().rules().is_empty());
        let coll = crate::runtime::query_audit::QUERY_AUDIT_COLLECTION;
        assert!(rt.db().store().get_collection(coll).is_some());
        for sql in [
            "CREATE TABLE docs (id INT)",
            "INSERT INTO docs (id) VALUES (1)",
            "SELECT * FROM docs",
        ] {
            rt.exec(sql);
        }
        let rows = rt
            .db()
            .store()
            .get_collection(coll)
            .unwrap()
            .query_all(|_| true);
        assert!(rows.is_empty());
    }
    #[test]
    fn managed_backup_env_rejects_primary_replica_single_file_storage() {
        let _g = lock_backup_env();
        set_envs(&[
            ("REDDB_BACKUP_S3_ENDPOINT", "https://s3.example.test"),
            ("REDDB_BACKUP_S3_BUCKET", "reddb"),
            ("REDDB_BACKUP_S3_PREFIX", "clusters/prod"),
            ("REDDB_BACKUP_S3_ACCESS_KEY_ID", "AK"),
            ("REDDB_BACKUP_S3_SECRET_ACCESS_KEY", "SK"),
        ]);
        let mut cfg = no_auth_test_config(false);
        cfg.role = "primary".into();
        cfg.storage_profile = StorageDeployPreset::PrimaryReplicaDev.selection();
        let err = cfg.to_db_options().unwrap_err();
        assert!(err.contains("managed backup") && err.contains("operational-directory"));
    }
    #[test]
    fn lease_only_backend_preserves_primary_replica_single_file_storage() {
        let _g = lock_backup_env();
        set_envs(&[("RED_BACKEND", "fs"), ("RED_REMOTE_KEY", "lease-only-test")]);
        let mut cfg = no_auth_test_config(false);
        cfg.role = "primary".into();
        cfg.storage_profile = StorageDeployPreset::PrimaryReplicaDev.selection();
        let opts = cfg.to_db_options().unwrap();
        assert!(opts.remote_backend_atomic.is_some());
        assert_eq!(
            opts.storage_profile,
            StorageDeployPreset::PrimaryReplicaDev.selection()
        );
        remove_envs(&["RED_BACKEND", "RED_REMOTE_KEY"]);
    }
    #[test]
    fn regulated_preset_installs_managed_evidence_guardrails_end_to_end() {
        let _g = lock_preset_env();
        set_env(PRESET_ENV, PRESET_REGULATED);
        let opts = no_auth_test_config(false).to_db_options().unwrap();
        assert!(opts.control_events.compliance_mode && opts.query_audit.enabled);
        assert!(opts.query_audit.rules.is_empty());
        let rt = RedDBRuntime::with_options(opts).unwrap();
        let auth = Arc::new(AuthStore::new(AuthConfig::default()));
        apply_preset(&rt, &auth).unwrap();
        rt.set_auth_store(Arc::clone(&auth));
        let pol = REGULATED_PROTECT_MANAGED_POLICY;
        assert!(rt.control_events_require_persistence());
        assert!(rt.query_audit().is_enabled() && rt.query_audit().rules().is_empty());
        assert!(auth.get_policy(pol).is_some());
        assert_managed(&rt, pol, "policy");
        assert!(
            rt.config_registry()
                .get_active(REGULATED_AUDIT_CONFIG_NAMESPACE)
                .unwrap()
                .managed
        );
        assert_one_row(
            &rt,
            &format!("SELECT id, managed FROM red.registry WHERE id = '{pol}'"),
            Some(("managed", Value::Boolean(true))),
        );
        assert_one_row(
            &rt,
            &format!("SELECT policy_id FROM red.managed_policies WHERE policy_id = '{pol}'"),
            None,
        );
        assert_one_row(
            &rt,
            "SELECT action FROM red.control_capabilities WHERE action = 'evidence:export'",
            None,
        );
        auth.create_user("alice", "p", Role::Admin).unwrap();
        let allow = Policy::from_json_str(
            r#"{"id":"alice-allow-all","version":1,"statements":[{"effect":"allow","actions":["*"],"resources":["*"]}]}"#,
        )
        .unwrap();
        auth.put_policy(allow).unwrap();
        auth.attach_policy(
            PrincipalRef::User(UserId::platform("alice")),
            "alice-allow-all",
        )
        .unwrap();
        assert!(!policy_ok(&auth, "alice", "policy:drop", "policy", pol));
        let err = exec_as(&rt, "alice", &format!("DROP POLICY '{pol}'"))
            .unwrap_err()
            .to_string();
        assert!(err.contains("managed policy") && auth.get_policy(pol).is_some());
        assert_one_row(
            &rt,
            &format!("SELECT action, resource, outcome FROM red.control_events WHERE action = 'policy:drop' AND resource = 'policy:{pol}'"),
            Some(("outcome", Value::text("denied"))),
        );
        let err = exec_as(&rt, "alice", "SET CONFIG audit.enabled = true")
            .unwrap_err()
            .to_string();
        assert!(err.contains("managed config"));
        assert_one_row(
            &rt,
            "SELECT action, resource, outcome FROM red.control_events WHERE action = 'config:write' AND resource = 'config:red.config/audit.enabled'",
            Some(("outcome", Value::text("denied"))),
        );
        rt.exec("CREATE TABLE regulated_docs (id INT)");
        rt.exec("SELECT * FROM regulated_docs");
        let coll = crate::runtime::query_audit::QUERY_AUDIT_COLLECTION;
        assert!(rt
            .db()
            .store()
            .get_collection(coll)
            .unwrap()
            .query_all(|_| true)
            .is_empty());
    }
    #[test]
    fn bootstrap_manifest_installs_initial_users_policies_guardrails_and_config() {
        let _g = lock_preset_env();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("reddb-bootstrap-manifest.json");
        std::fs::write(
            &path,
            concat!(
                r#"{"users":[{"username":"ops","password":"hunter2","role":"admin"}],"#,
                r#""policies":[{"id":"bootstrap-registry-admin","version":1,"statements":[{"effect":"allow","actions":["red.registry:*","policy:*","config:write","select"],"resources":["registry:*","policy:*","config:*","collection:docs"]}]}],"#,
                r#""managed_policies":[{"id":"managed-deny-drop","version":1,"statements":[{"effect":"deny","actions":["policy:drop"],"resources":["policy:managed-deny-drop"]}],"required_resource":"policy:managed-deny-drop","evidence":"full"}],"#,
                r#""attachments":[{"user":"ops","policy":"bootstrap-registry-admin"}],"#,
                r#""managed_config_namespaces":[{"id":"red.ai","required_action":"config:write","required_resource":"config:red.ai.*","evidence":"metadata"}],"#,
                r#""config":[{"key":"ai.default.provider","value":"openai"},{"key":"ai.openai.default.secret_ref","secret_ref":{"collection":"red.vault","key":"openai"}}],"#,
                r#""actor":"ops"}"#,
            ),
        )
        .unwrap();
        set_env("REDDB_BOOTSTRAP_MANIFEST", &path);
        let (rt, _) = fresh_runtime_and_store();
        let auth = Arc::new(AuthStore::new(AuthConfig::strict()));
        apply_preset(&rt, &auth).unwrap();
        let users = auth.list_users();
        assert!(users.len() == 1 && users[0].username == "ops" && users[0].tenant_id.is_none());
        assert!(policy_ok(&auth, "ops", "select", "collection", "docs"));
        assert_managed(&rt, "managed-deny-drop", "policy");
        assert_managed(&rt, "red.ai", "config_namespace");
        assert_config_text(&rt, "ai.default.provider", "openai");
        let store = rt.db().store();
        let Value::Json(bytes) = store.get_config("ai.openai.default.secret_ref").unwrap() else {
            panic!()
        };
        let r: crate::serde_json::Value = crate::serde_json::from_slice(&bytes).unwrap();
        assert_eq!(r.get("type").and_then(|v| v.as_str()), Some("secret_ref"));
        assert!(!String::from_utf8_lossy(&bytes).contains("hunter2"));
        assert!(matches!(
            store.get_config(BOOTSTRAP_COMPLETED_KEY).unwrap(),
            Value::Boolean(true)
        ));
        assert!(store
            .get_config("system.bootstrap.manifest.registry_entries")
            .is_some());
        std::fs::remove_file(&path).unwrap();
        let restored = Arc::new(crate::auth::registry::ConfigRegistry::new());
        crate::cli::bootstrap_manifest::rehydrate_manifest_registry(&rt, &restored).unwrap();
        assert!(restored.get_active("managed-deny-drop").is_some());
        assert!(restored.get_active("red.ai").is_some());
        let fresh = Arc::new(AuthStore::new(AuthConfig::default()));
        apply_preset(&rt, &fresh).unwrap();
        assert!(fresh.needs_bootstrap());
    }
    #[test]
    fn a_manifest_with_a_preset_works_as_option_and_as_variable() {
        let _g = lock_preset_env();
        let dir = tempfile::tempdir().unwrap();
        let pw = dir.path().join("password");
        std::fs::write(&pw, "hunter2\n").unwrap();
        let manifest = dir.path().join("manifest.json");
        let content = ::serde_json::json!({"bootstrap": {"preset": "production", "admin": {"username": "ops", "password_file": pw}}});
        std::fs::write(&manifest, content.to_string()).unwrap();
        for (name, as_var) in [("option", false), ("variable", true)] {
            clear_preset_env();
            let cert_out = dir.path().join(name);
            let mut bs = BootstrapConfig {
                cert_out: Some(cert_out.clone()),
                ..Default::default()
            };
            if as_var {
                set_env("REDDB_BOOTSTRAP_MANIFEST", &manifest);
            } else {
                bs.manifest = Some(manifest.clone());
            }
            let (rt, auth) = serverless_vault_runtime(
                dir.path().join(format!("{name}.rdb")),
                AuthConfig::default(),
            );
            apply_preset_from_config(&rt, &auth, &bs).expect(name);
            assert!(auth.authenticate("ops", "hunter2").is_ok() && cert_out.exists());
        }
    }
    #[test]
    fn a_manifest_with_an_administrator_needs_a_login() {
        use ::serde_json::json;
        let _g = lock_preset_env();
        let dir = tempfile::tempdir().unwrap();
        let pw = dir.path().join("password");
        std::fs::write(&pw, "hunter2\n").unwrap();
        let path = dir.path().join("manifest.json");
        let admin = json!({"username": "ops", "password_file": pw});
        let users = json!({"users": [{"username": "ops", "password": "hunter2", "role": "admin"}]});
        let intent = |f: ::serde_json::Value| json!({ "bootstrap": f });
        let by_intent = intent(json!({"admin": admin}));
        let start = |rt: &RedDBRuntime, auth: &Arc<AuthStore>, as_var: bool| {
            clear_preset_env();
            let mut bs = BootstrapConfig {
                cert_out: Some(dir.path().join("certificate")),
                ..Default::default()
            };
            if as_var {
                set_env("REDDB_BOOTSTRAP_MANIFEST", &path);
            } else {
                bs.manifest = Some(path.clone());
            }
            let res = apply_preset_from_config(rt, auth, &bs);
            clear_preset_env();
            res
        };
        for (manifest, refused) in [
            (by_intent.clone(), true),
            (intent(json!({"preset": "simple", "admin": admin})), true),
            (intent(json!({"preset": "regulated", "admin": admin})), true),
            (users.clone(), true),
            (
                intent(json!({"preset": "production", "admin": admin})),
                false,
            ),
            (intent(json!({"preset": "simple"})), false),
            (intent(json!({"preset": "regulated"})), false),
        ] {
            std::fs::write(&path, manifest.to_string()).unwrap();
            for as_var in [false, true] {
                let (rt, auth) = fresh_runtime_and_store();
                let res = start(&rt, &auth, as_var);
                assert_eq!((res.is_err(), is_bootstrapped(&rt)), (refused, !refused));
                if let Err(err) = res {
                    assert!(
                        err.contains("doesn't require a login") && auth.list_users().is_empty()
                    );
                }
            }
        }
        for manifest in [&by_intent, &users] {
            std::fs::write(&path, manifest.to_string()).unwrap();
            for as_var in [false, true] {
                let (rt, _) = fresh_runtime_and_store();
                let auth = Arc::new(AuthStore::new(AuthConfig::strict()));
                start(&rt, &auth, as_var).unwrap();
                assert!(auth.authenticate("ops", "hunter2").is_ok());
            }
        }
        std::fs::write(&path, by_intent.to_string()).unwrap();
        for (name, as_var) in [("option", false), ("variable", true)] {
            let _ = std::fs::remove_file(dir.path().join("certificate"));
            let p = dir.path().join(format!("{name}.rdb"));
            let (rt, auth) = serverless_vault_runtime(p, AuthConfig::strict());
            start(&rt, &auth, as_var).expect(name);
            assert!(auth.authenticate("ops", "hunter2").is_ok());
        }
        let (rt, auth) = fresh_runtime_and_store();
        clear_preset_env();
        apply_preset(&rt, &auth).unwrap();
        for manifest in [&by_intent, &users] {
            std::fs::write(&path, manifest.to_string()).unwrap();
            let (_, auth) = fresh_runtime_and_store();
            start(&rt, &auth, true).unwrap();
            assert!(auth.list_users().is_empty());
        }
    }
    #[test]
    fn production_preset_refuses_to_start_without_password() {
        let _g = lock_preset_env();
        let cert = bootstrap_cert_path("production-missing-password");
        set_envs(&[(PRESET_ENV, PRESET_PRODUCTION), ("REDDB_USERNAME", "ops")]);
        set_env(BOOTSTRAP_CERT_OUT_ENV, &cert);
        let (rt, auth) = fresh_runtime_and_store();
        let err = apply_preset(&rt, &auth).unwrap_err();
        assert!(
            err.contains("REDDB_PASSWORD")
                && auth.needs_bootstrap()
                && !is_bootstrapped(&rt)
                && !cert.exists()
        );
    }
    #[test]
    fn re_running_production_after_first_boot_is_a_silent_skip() {
        let _g = lock_preset_env();
        let cert = bootstrap_cert_path("production-rerun");
        set_envs(&[
            (PRESET_ENV, PRESET_PRODUCTION),
            ("REDDB_USERNAME", "ops"),
            ("REDDB_PASSWORD", "hunter2"),
        ]);
        set_env(BOOTSTRAP_CERT_OUT_ENV, &cert);
        let (rt, auth) = fresh_runtime_and_store();
        apply_preset(&rt, &auth).unwrap();
        assert_eq!(auth.list_users().len(), 1);
        let fresh = Arc::new(AuthStore::new(AuthConfig::default()));
        apply_preset(&rt, &fresh).unwrap();
        assert!(
            fresh.needs_bootstrap() && fresh.get_policy(FIRST_ADMIN_ALLOW_ALL_POLICY).is_none()
        );
        let _ = std::fs::remove_file(cert);
    }
    #[test]
    fn unrecognised_preset_value_is_rejected() {
        let _g = lock_preset_env();
        set_env(PRESET_ENV, "weird");
        let (rt, auth) = fresh_runtime_and_store();
        let err = apply_preset(&rt, &auth).unwrap_err();
        assert!(err.contains("weird") && auth.needs_bootstrap());
        assert_eq!(no_auth_test_config(false).to_db_options().err(), Some(err));
        assert!(no_auth_test_config(true).to_db_options().is_ok());
        for (first, second, starts) in [
            (PRESET_PRODUCTION, "weird", false),
            ("weird", PRESET_PRODUCTION, false),
            (PRESET_PRODUCTION, PRESET_SIMPLE, true),
            (PRESET_CLOUD, "", true),
            ("", PRESET_REGULATED, true),
            ("", "", true),
        ] {
            set_envs(&[(BOOTSTRAP_PRESET_ENV, first), (PRESET_ENV, second)]);
            let opts = no_auth_test_config(false).to_db_options();
            assert_eq!(opts.is_ok(), starts);
            assert_eq!(
                opts.is_ok_and(|o| o.auth.require_auth),
                starts && preset_requires_login(first)
            );
        }
    }
    #[test]
    fn no_auth_short_circuits_preset_entirely() {
        let _g = lock_preset_env();
        set_envs(&[
            (PRESET_ENV, PRESET_PRODUCTION),
            ("REDDB_USERNAME", "ops"),
            ("REDDB_PASSWORD", "hunter2"),
        ]);
        let opts = no_auth_test_config(true).to_db_options().unwrap();
        assert!(opts.no_auth_active());
        let (rt, auth) = fresh_runtime_and_store();
        if !opts.no_auth_active() {
            apply_preset(&rt, &auth).unwrap();
        }
        assert!(auth.needs_bootstrap() && !is_bootstrapped(&rt));
    }
    #[test]
    fn implicit_bind_collision_degrades() {
        let (addr, r, res) = try_colliding_bind(false);
        assert!(res.unwrap().is_none());
        assert_eq!((r.active.len(), r.failed.len()), (0, 1));
        assert!(!r.failed[0].explicit && r.failed[0].bind_addr == addr);
    }
    #[test]
    fn b369_a_store_that_cannot_be_used_fails_the_backup() {
        const KEYS: &str = "RED_BACKEND REDDB_REMOTE_BACKEND RED_FS_PATH REDDB_FS_PATH \
            RED_NFS_PATH REDDB_NFS_PATH RED_REMOTE_KEY REDDB_REMOTE_KEY \
            RED_HTTP_BACKEND_URL REDDB_HTTP_BACKEND_URL RED_S3_ENDPOINT";
        let _g = lock_env();
        let clear = || {
            clear_preset_env();
            clear_backup_env();
            remove_env_words(KEYS);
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
            set_env("RED_BACKEND", backend);
            let rt = RedDBRuntime::with_options(no_auth_test_config(true).to_db_options().unwrap())
                .unwrap();
            let err = rt.trigger_backup().expect_err(backend).to_string();
            assert!(
                err.contains(&format!("`{}`", backend.to_lowercase())) && err.contains(expected)
            );
            assert_eq!(rt.backup_status().total_backups, 0);
        }
        for backend in [None, Some("none")] {
            clear();
            if let Some(b) = backend {
                set_env("RED_BACKEND", b);
            }
            let rt = RedDBRuntime::with_options(no_auth_test_config(true).to_db_options().unwrap())
                .unwrap();
            assert!(!rt.trigger_backup().unwrap().uploaded);
        }
        clear();
    }
    #[test]
    fn red_backend_nfs_configures_atomic_nfs_backend_for_serverless() {
        let _g = lock_env();
        set_envs(&[("RED_BACKEND", "nfs"), ("RED_NFS_PATH", "/mnt/efs/reddb")]);
        remove_envs(&["RED_REMOTE_KEY", "REDDB_REMOTE_KEY"]);
        let mut opts = RedDBOptions::in_memory();
        configure_remote_backend_from_env(&mut opts);
        assert_eq!(opts.remote_backend.as_ref().map(|b| b.name()), Some("nfs"));
        assert_eq!(
            opts.remote_backend_atomic.as_ref().map(|b| b.name()),
            Some("nfs")
        );
        assert_eq!(
            opts.remote_key.as_deref(),
            Some(reddb_file::remote_database_key("/mnt/efs/reddb/clusters/dev").as_str())
        );
        remove_envs(&["RED_BACKEND", "RED_NFS_PATH"]);
    }
    #[test]
    fn handle_sighup_reload_triggers_registered_tls_hooks_and_unregisters_on_drop() {
        let runtime = RedDBRuntime::mem();
        let invocations = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = Arc::clone(&invocations);
        let guard = crate::server::tls_reload::register_tls_reload_hook(
            "service-cli-sighup-test-hook",
            move || {
                counter.fetch_add(1, Ordering::Relaxed);
                Ok(())
            },
        );
        let before = invocations.load(Ordering::Relaxed);
        handle_sighup_reload(&runtime);
        assert!(invocations.load(Ordering::Relaxed) > before);
        drop(guard);
        let after_drop = invocations.load(Ordering::Relaxed);
        handle_sighup_reload(&runtime);
        assert_eq!(invocations.load(Ordering::Relaxed), after_drop);
    }
}
