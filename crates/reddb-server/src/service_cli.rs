use std::net::{SocketAddr, TcpListener, TcpStream, ToSocketAddrs};
use std::path::{Path, PathBuf};
#[cfg(target_os = "linux")]
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use crate::api::NO_AUTH_META;
use crate::auth::store::AuthStore;
use crate::replication::ReplicationConfig;
use crate::runtime::RedDBRuntime;
use crate::storage::StorageProfileSelection;
pub use crate::transport::{TransportListenerFailure, TransportListenerState, TransportReadiness};
use crate::{RedDBOptions, RedDBServer, ServerOptions, StorageMode};

mod server_bootstrap;
pub use server_bootstrap::{bootstrap_server, run_server, transport_set, BootedNode};

pub const DEFAULT_ROUTER_BIND_ADDR: &str = "127.0.0.1:5050";

const BACKUP_INTERVAL_META_CHECKPOINT: &str = "red.boot.backup.checkpoint_interval_secs";
const BACKUP_INTERVAL_META_WAL_FLUSH: &str = "red.boot.backup.wal_flush_interval_secs";
const BACKUP_KIND_META: &str = "red.boot.backup.backend_kind";
const BACKUP_PAUSE_ON_LAG_META: &str = "red.boot.backup.pause_on_lag_secs";

const NO_AUTH_WARNING: &str =
    "⚠ auth disabled (--no-auth) — anonymous access, do NOT use in production";

/// Reserved config keys describing first-boot bootstrap state (issue #650).
pub(crate) const BOOTSTRAP_COMPLETED_KEY: &str = "system.bootstrap.completed";
pub(crate) const BOOTSTRAP_PRESET_KEY: &str = "system.bootstrap.preset";
pub(crate) const BOOTSTRAP_FIRST_ADMIN_KEY: &str = "system.bootstrap.first_admin_id";

/// Env vars selecting the bootstrap preset (`REDDB_BOOTSTRAP_PRESET` is canonical).
pub(crate) const BOOTSTRAP_PRESET_ENV: &str = "REDDB_BOOTSTRAP_PRESET";
pub(crate) const PRESET_ENV: &str = "REDDB_PRESET";
pub(crate) const BOOTSTRAP_CERT_OUT_ENV: &str = "REDDB_BOOTSTRAP_CERT_OUT";
pub(crate) const PRESET_SIMPLE: &str = "simple";
pub(crate) const PRESET_PRODUCTION: &str = "production";
pub(crate) const PRESET_REGULATED: &str = "regulated";
pub(crate) const PRESET_CLOUD: &str = "cloud";

pub(crate) const FIRST_ADMIN_ALLOW_ALL_POLICY: &str = "system.bootstrap.first-admin-allow-all";
pub(crate) const REGULATED_PROTECT_MANAGED_POLICY: &str = "system.regulated.protect-managed";
pub(crate) const CLOUD_PROTECT_MANAGED_POLICY: &str = "system.cloud.protect-managed";
pub(crate) const CLOUD_CONFIG_NAMESPACE: &str = "red.config.cloud";
pub(crate) const REGULATED_AUDIT_CONFIG_NAMESPACE: &str = "red.config.audit";
pub(crate) const REGULATED_EVIDENCE_CONFIG_NAMESPACE: &str = "red.config.evidence";
pub(crate) const REGULATED_QUERY_AUDIT_CONFIG_NAMESPACE: &str = "red.config.query_audit";

fn suggested_worker_count(cpus: usize) -> usize {
    match cpus {
        0 | 1 => 1,
        2 => 2,
        _ => cpus - 1,
    }
}

/// Detect available CPU cores and suggest worker thread count.
pub fn detect_runtime_config() -> RuntimeConfig {
    let cpus = thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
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
    pub telemetry: Option<crate::telemetry::TelemetryConfig>,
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
}

/// Build a sane default `TelemetryConfig` from a server path.
pub fn default_telemetry_for_path(path: Option<&Path>) -> crate::telemetry::TelemetryConfig {
    let log_dir = path.map(|p| {
        p.parent()
            .map(|parent| parent.join("logs"))
            .unwrap_or_else(|| PathBuf::from("./logs"))
    });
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
        level_explicit: false,
        format_explicit: false,
        rotation_keep_days_explicit: false,
        file_prefix_explicit: false,
        log_dir_explicit: false,
        log_file_disabled: false,
    }
}

fn is_embedded_single_file(options: &RedDBOptions) -> bool {
    options.storage_profile.deploy_profile == crate::storage::DeployProfile::Embedded
        && options.storage_profile.packaging == crate::storage::StoragePackaging::SingleFile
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
        options.layout_overrides.logs.audit_log = Some(
            crate::storage::layout::LogDestination::File(reddb_file::layout::audit_log_path_in(
                &reddb_file::layout::support_dir_for(&data_path),
            )),
        );
    }
}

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
        let create_if_missing = self.create_if_missing && !env_truthy("REDDB_NO_CREATE_IF_MISSING");
        options.create_if_missing = create_if_missing;
        options.bounded_disk_residency = self.bounded_disk_residency;
        options.read_only = self.read_only
            || env_pair("RED_READONLY", "REDDB_READONLY").is_some_and(|v| is_truthy(&v))
            || self.path.as_ref().is_some_and(|data_path| {
                crate::server::handlers_admin::load_runtime_readonly(Path::new(data_path))
                    .unwrap_or(false)
            });

        let replication_term = replication_term_from_env()?;
        let replication_quorum = replication_quorum_from_env()?;
        let mut replication = match self.role.as_str() {
            "primary" => ReplicationConfig::primary(),
            "replica" => ReplicationConfig::replica(
                self.primary_addr
                    .clone()
                    .unwrap_or_else(|| "http://127.0.0.1:55055".to_string()),
            ),
            _ => ReplicationConfig::standalone(),
        }
        .with_term(replication_term)
        .with_quorum(replication_quorum);
        if let Some(region) = env_pair("RED_REPLICATION_REGION", "REDDB_REPLICATION_REGION") {
            replication = replication.with_region(region);
        }
        options.replication = replication;
        options.storage_profile = self.storage_profile.validate()?;

        let no_auth = self.no_auth || env_truthy("REDDB_NO_AUTH") || env_truthy("REDDB_DEV");
        let preset = self.bootstrap.resolved_preset_for_options()?;
        let preset_requires_auth = matches!(preset.as_str(), PRESET_PRODUCTION | PRESET_CLOUD);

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

        // `--no-auth` / `--dev` is the last word on auth for this boot.
        if no_auth {
            options.auth.enabled = false;
            options.auth.require_auth = false;
            options.auth.vault_enabled = false;
            options
                .metadata
                .insert(NO_AUTH_META.to_string(), "true".to_string());
        }

        // First-boot self-bootstrap (#1587): promote fresh embedded single-file DBs
        // with vault + bootstrap intent to paged storage so the vault can initialize in place.
        let bootstrap_intent_present = !matches!(
            self.bootstrap.auth_bootstrap_input(),
            crate::cluster::AuthBootstrapInput::None
        );
        let path_absent = self.path.as_ref().is_some_and(|path| !path.exists());
        if options.auth.vault_enabled
            && bootstrap_intent_present
            && path_absent
            && is_embedded_single_file(&options)
            && create_if_missing
        {
            if !options.bounded_disk_residency {
                options.storage_profile.packaging =
                    crate::storage::StoragePackaging::OperationalDirectory;
            }
            options.create_if_missing = true;
            tracing::info!(
                target: "reddb::bootstrap",
                "first-boot self-bootstrap: creating paged vault in place for a fresh database with a bootstrap intent"
            );
        }

        if let Some(raw) = env_nonempty("REDDB_COMPLIANCE_MODE") {
            options.control_events.compliance_mode = is_truthy(&raw);
        }
        if preset == PRESET_REGULATED {
            options.control_events.compliance_mode = true;
            options.query_audit = crate::runtime::query_audit::QueryAuditConfig::regulated();
        }

        match crate::backup_bootstrap::from_env(|k| std::env::var(k).ok()) {
            Err(msg) => return Err(format!("backup bootstrap: {msg}")),
            Ok(Some(cfg)) => apply_backup_config(&mut options, &cfg),
            Ok(None) => configure_remote_backend_from_env(&mut options),
        }

        if options
            .metadata
            .contains_key(BACKUP_INTERVAL_META_CHECKPOINT)
        {
            let mut selection = options.storage_profile;
            selection.managed_backup = true;
            options.storage_profile = selection.validate()?;
        }

        apply_server_volume_paths(&mut options);
        Ok(options)
    }

    pub fn enabled_transports(&self) -> Vec<ServerTransport> {
        let mut transports = Vec::with_capacity(3);
        let has_router = self.router_bind_addr.is_some();
        for (enabled, transport) in [
            (
                has_router || self.grpc_bind_addr.is_some(),
                ServerTransport::Grpc,
            ),
            (
                has_router || self.http_bind_addr.is_some(),
                ServerTransport::Http,
            ),
            (
                has_router || self.wire_bind_addr.is_some(),
                ServerTransport::Wire,
            ),
        ] {
            if enabled {
                transports.push(transport);
            }
        }
        transports
    }
}

/// Non-empty trimmed env value, honouring the `<NAME>_FILE` companion for mounted secrets.
fn env_nonempty(name: &str) -> Option<String> {
    crate::utils::env_with_file_fallback(name)
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

fn env_pair(primary: &str, legacy: &str) -> Option<String> {
    env_nonempty(primary).or_else(|| env_nonempty(legacy))
}

fn is_truthy(v: &str) -> bool {
    matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on")
}

fn env_truthy(name: &str) -> bool {
    env_nonempty(name).is_some_and(|v| is_truthy(&v))
}

fn read_trimmed_file(path: &str) -> Option<String> {
    std::fs::read_to_string(path)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn data_parent_dir(config: &ServerCommandConfig) -> PathBuf {
    config
        .path
        .as_ref()
        .and_then(|p| p.parent())
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."))
}

fn read_pem_file(label: &str, path: &Path) -> Result<Vec<u8>, String> {
    std::fs::read(path).map_err(|e| format!("read {label} {}: {e}", path.display()))
}

fn replication_term_from_env() -> Result<u64, String> {
    parse_replication_term(env_pair("RED_REPLICATION_TERM", "REDDB_REPLICATION_TERM").as_deref())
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

fn replication_quorum_from_env() -> Result<crate::replication::QuorumConfig, String> {
    let mode = env_pair(
        "RED_REPLICATION_QUORUM_MODE",
        "REDDB_REPLICATION_QUORUM_MODE",
    );
    let min_replicas = env_pair(
        "RED_REPLICATION_QUORUM_MIN_REPLICAS",
        "REDDB_REPLICATION_QUORUM_MIN_REPLICAS",
    );
    let regions = env_pair(
        "RED_REPLICATION_QUORUM_REGIONS",
        "REDDB_REPLICATION_QUORUM_REGIONS",
    );
    let timeout_ms = env_pair(
        "RED_REPLICATION_QUORUM_TIMEOUT_MS",
        "REDDB_REPLICATION_QUORUM_TIMEOUT_MS",
    );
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
            .or_else(|| env_pair(BOOTSTRAP_PRESET_ENV, PRESET_ENV))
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
        let preset = self.resolved_preset();
        let preset_creates_auth = matches!(
            preset.as_str(),
            PRESET_PRODUCTION | PRESET_CLOUD | PRESET_REGULATED
        );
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

    fn production_username(&self) -> Option<String> {
        Self::value_or_env(&self.admin_username, "REDDB_USERNAME")
    }

    fn production_password(&self) -> Option<String> {
        Self::value_or_env(&self.admin_password, "REDDB_PASSWORD")
    }

    fn cloud_head_username(&self) -> Option<String> {
        Self::explicit_value(&self.cloud_head_admin)
            .or_else(|| Self::explicit_value(&self.admin_username))
            .or_else(|| env_pair("REDDB_CLOUD_HEAD_ADMIN", "REDDB_USERNAME"))
    }

    fn cloud_head_password(&self) -> Option<String> {
        Self::explicit_value(&self.cloud_head_admin_password)
            .or_else(|| Self::explicit_value(&self.admin_password))
            .or_else(|| env_pair("REDDB_CLOUD_HEAD_ADMIN_PASSWORD", "REDDB_PASSWORD"))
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

fn apply_backup_config(options: &mut RedDBOptions, cfg: &crate::backup_bootstrap::BackupConfig) {
    let endpoint_host = endpoint_host(&cfg.endpoint);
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

fn spawn_periodic_task(
    name: &str,
    stop: &Arc<AtomicBool>,
    interval: Duration,
    tick: impl FnMut() + Send + 'static,
) -> Option<thread::JoinHandle<()>> {
    let stop = Arc::clone(stop);
    thread::Builder::new()
        .name(name.into())
        .spawn(move || periodic_loop(stop, interval, tick))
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
        .and_then(|raw| raw.parse().ok())
        .unwrap_or(0);
    options.remote_backend.as_ref()?;

    let stop = Arc::new(AtomicBool::new(false));
    if pause_on_lag_secs > 0 {
        runtime
            .write_gate()
            .configure_archive_lag_pause(pause_on_lag_secs, crate::utils::now_unix_millis());
        tracing::info!(
            pause_on_lag_secs,
            "archive-lag pause enabled — engine will transition to read-only after threshold seconds of archiver silence"
        );
    }

    let rt_cp = runtime.clone();
    let checkpoint_handle = spawn_periodic_task(
        "red-checkpointer",
        &stop,
        Duration::from_secs(checkpoint_secs),
        move || {
            if let Err(err) = rt_cp.checkpoint() {
                tracing::warn!(error = %err, "periodic checkpoint failed");
            }
        },
    );

    let rt_wal = runtime.clone();
    let lag_enabled = pause_on_lag_secs > 0;
    let archiver_handle = spawn_periodic_task(
        "red-wal-archiver",
        &stop,
        Duration::from_secs(wal_secs),
        move || match rt_wal.trigger_backup() {
            Ok(_) if lag_enabled => {
                let now_ms = crate::utils::now_unix_millis();
                rt_wal.write_gate().record_archive_success(now_ms);
                rt_wal.write_gate().evaluate_archive_lag(now_ms);
            }
            Ok(_) => {}
            Err(err) => tracing::warn!(error = %err, "periodic WAL archive/backup failed"),
        },
    );

    let lag_monitor_handle = if pause_on_lag_secs > 0 {
        let rt_lag = runtime.clone();
        spawn_periodic_task(
            "red-archive-lag-monitor",
            &stop,
            Duration::from_secs(5),
            move || {
                let was_paused = rt_lag.write_gate().is_auto_paused();
                let now_paused = rt_lag
                    .write_gate()
                    .evaluate_archive_lag(crate::utils::now_unix_millis());
                if now_paused && !was_paused {
                    tracing::warn!(
                        pause_on_lag_secs,
                        last_archive_at_ms = rt_lag.write_gate().last_archive_at_ms(),
                        "WAL archive lag exceeded threshold — entering graceful read-only mode (issue #519)"
                    );
                } else if !now_paused && was_paused {
                    tracing::info!(
                        "WAL archive caught up — exiting graceful read-only mode (issue #519)"
                    );
                }
            },
        )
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

fn configure_remote_backend_from_env(options: &mut RedDBOptions) {
    let backend = env_pair("RED_BACKEND", "REDDB_REMOTE_BACKEND")
        .unwrap_or_else(|| "none".to_string())
        .to_ascii_lowercase();

    match backend.as_str() {
        // S3-compatible object storage; `path_style` toggles addressing mode.
        "s3" | "minio" | "r2" => {
            #[cfg(feature = "backend-s3")]
            if let Some(config) = s3_config_from_env() {
                let remote_key = env_pair("RED_REMOTE_KEY", "REDDB_REMOTE_KEY")
                    .unwrap_or_else(|| reddb_file::remote_database_key("clusters/dev"));
                let backend = Arc::new(crate::storage::backend::S3Backend::new(config));
                options.remote_backend = Some(backend.clone());
                options.remote_backend_atomic = Some(backend);
                options.remote_key = Some(remote_key);
            }
            #[cfg(not(feature = "backend-s3"))]
            tracing::warn!(
                backend = %backend,
                "RED_BACKEND={backend} requested but binary was built without `backend-s3` feature"
            );
        }
        "fs" | "local" => {
            let remote_key = match (
                env_pair("RED_FS_PATH", "REDDB_FS_PATH"),
                env_pair("RED_REMOTE_KEY", "REDDB_REMOTE_KEY"),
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
        "http" => {
            let Some(base_url) = env_pair("RED_HTTP_BACKEND_URL", "REDDB_HTTP_BACKEND_URL") else {
                tracing::warn!("RED_BACKEND=http requires RED_HTTP_BACKEND_URL — backend disabled");
                return;
            };
            let prefix = env_pair("RED_HTTP_BACKEND_PREFIX", "REDDB_HTTP_BACKEND_PREFIX")
                .unwrap_or_default();
            let auth_header = env_pair(
                "RED_HTTP_BACKEND_AUTH_HEADER_FILE",
                "REDDB_HTTP_BACKEND_AUTH_HEADER_FILE",
            )
            .and_then(|path| read_trimmed_file(&path))
            .or_else(|| {
                env_pair(
                    "RED_HTTP_BACKEND_AUTH_HEADER",
                    "REDDB_HTTP_BACKEND_AUTH_HEADER",
                )
            });

            let mut config =
                crate::storage::backend::HttpBackendConfig::new(base_url).with_prefix(prefix);
            if let Some(auth) = auth_header {
                config = config.with_auth_header(auth);
            }
            let conditional_writes = env_truthy("RED_HTTP_CONDITIONAL_WRITES")
                || env_truthy("RED_HTTP_BACKEND_CONDITIONAL_WRITES")
                || env_truthy("REDDB_HTTP_BACKEND_CONDITIONAL_WRITES");
            config = config.with_conditional_writes(conditional_writes);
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
            options.remote_key = env_pair("RED_REMOTE_KEY", "REDDB_REMOTE_KEY")
                .or_else(|| Some(reddb_file::remote_database_key("clusters/dev")));
        }
        "none" | "" => {}
        other => tracing::warn!(
            backend = %other,
            "unknown RED_BACKEND value — supported: s3 | fs | http | none"
        ),
    }
}

#[cfg(feature = "backend-s3")]
fn env_s3(suffix: &str) -> Option<String> {
    env_pair(&format!("RED_S3_{suffix}"), &format!("REDDB_S3_{suffix}"))
}

#[cfg(feature = "backend-s3")]
fn env_s3_secret(suffix: &str) -> Option<String> {
    if let Some(path) = env_pair(
        &format!("RED_S3_{suffix}_FILE"),
        &format!("REDDB_S3_{suffix}_FILE"),
    ) {
        return read_trimmed_file(&path);
    }
    env_s3(suffix)
}

#[cfg(feature = "backend-s3")]
fn s3_config_from_env() -> Option<crate::storage::backend::S3Config> {
    Some(crate::storage::backend::S3Config {
        endpoint: env_s3("ENDPOINT")?,
        bucket: env_s3("BUCKET")?,
        access_key: env_s3_secret("ACCESS_KEY")?,
        secret_key: env_s3_secret("SECRET_KEY")?,
        region: env_s3("REGION").unwrap_or_else(|| "us-east-1".to_string()),
        key_prefix: env_s3("KEY_PREFIX")
            .or_else(|| env_s3("PREFIX"))
            .unwrap_or_default(),
        path_style: env_s3("PATH_STYLE").map(|v| is_truthy(&v)).unwrap_or(true),
    })
}

pub fn render_systemd_unit(config: &SystemdServiceConfig) -> String {
    let data_dir = config.data_dir();
    let exec_start = render_systemd_exec_start(config);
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

/// Install a systemd unit + start the service (Linux-only).
#[cfg(target_os = "linux")]
pub fn install_systemd_service(config: &SystemdServiceConfig) -> Result<(), String> {
    ensure_root()?;
    for cmd in ["systemctl", "getent", "groupadd", "useradd", "install"] {
        ensure_command_available(cmd)?;
    }
    ensure_executable(&config.binary_path)?;

    if !command_success("getent", ["group", config.run_group.as_str()])? {
        run_command("groupadd", ["--system", config.run_group.as_str()])?;
    }
    let data_dir = config.data_dir();
    let data_dir_str = data_dir.to_string_lossy();
    if !command_success("id", ["-u", config.run_user.as_str()])? {
        run_command(
            "useradd",
            [
                "--system",
                "--gid",
                config.run_group.as_str(),
                "--home-dir",
                data_dir_str.as_ref(),
                "--shell",
                "/usr/sbin/nologin",
                config.run_user.as_str(),
            ],
        )?;
    }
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
            data_dir_str.as_ref(),
        ],
    )?;

    std::fs::write(config.unit_path(), render_systemd_unit(config))
        .map_err(|err| format!("failed to write systemd unit: {err}"))?;
    run_command("systemctl", ["daemon-reload"])?;
    let unit = format!("{}.service", config.service_name);
    run_command("systemctl", ["enable", "--now", unit.as_str()])
}

#[cfg(not(target_os = "linux"))]
pub fn install_systemd_service(_config: &SystemdServiceConfig) -> Result<(), String> {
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
    if String::from_utf8_lossy(&output.stdout).trim() != "0" {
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
fn ensure_executable(path: &Path) -> Result<(), String> {
    use std::os::unix::fs::PermissionsExt;
    let metadata = std::fs::metadata(path)
        .map_err(|err| format!("binary not found '{}': {err}", path.display()))?;
    if metadata.permissions().mode() & 0o111 == 0 {
        return Err(format!("binary is not executable: {}", path.display()));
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
    if let Some(addr) = &config.router_bind_addr {
        parts.extend(["--bind".to_string(), addr.clone()]);
    } else if let Some(addr) = &config.grpc_bind_addr {
        parts.extend(["--grpc-bind".to_string(), addr.clone()]);
    }
    if let Some(addr) = &config.http_bind_addr {
        parts.extend(["--http-bind".to_string(), addr.clone()]);
    }
    parts.join(" ")
}

pub fn probe_listener(target: &str, timeout: Duration) -> bool {
    let Ok(addresses) = target.to_socket_addrs() else {
        return false;
    };
    addresses
        .collect::<Vec<SocketAddr>>()
        .into_iter()
        .any(|address| TcpStream::connect_timeout(&address, timeout).is_ok())
}

/// Bind a TCP listener for startup and record the outcome in [`TransportReadiness`].
pub fn bind_listener_for_startup(
    readiness: &mut TransportReadiness,
    transport: &str,
    bind_addr: &str,
    explicit: bool,
) -> Result<Option<TcpListener>, String> {
    match TcpListener::bind(bind_addr) {
        Ok(listener) => {
            readiness.active(transport, bind_addr, explicit);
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

fn shutdown_on_signal(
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
                crate::telemetry::operator_event::OperatorEvent::ShutdownForced {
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
        .map(|v| is_truthy(&v))
        .unwrap_or(true);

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
                shutdown_on_signal(&runtime, signal_name, backup_on_shutdown, true);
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
            shutdown_on_signal(&runtime, "Ctrl+C", backup_on_shutdown, false);
        });
    }
}

#[cfg(unix)]
fn handle_sighup_reload(runtime: &RedDBRuntime) {
    use crate::runtime::audit_log::{AuditAuthSource, AuditEvent, AuditFieldEscaper, Outcome};
    let now_ms = crate::utils::now_unix_millis();
    tracing::info!(
        target: "reddb::secrets",
        ts_unix_ms = now_ms,
        "SIGHUP received; secrets will be re-read from *_FILE on next access"
    );
    runtime.audit_log().record_event(
        AuditEvent::builder("config/sighup_reload")
            .source(AuditAuthSource::System)
            .resource("secrets")
            .outcome(Outcome::Success)
            .field(AuditFieldEscaper::field("ts_unix_ms", now_ms))
            .build(),
    );
}

fn resolve_pg_wire_tls(config: &ServerCommandConfig) -> Option<crate::wire::WireTlsConfig> {
    let tls_configured = config.wire_tls_bind_addr.is_some()
        || (config.wire_tls_cert.is_some() && config.wire_tls_key.is_some());
    if !tls_configured {
        return None;
    }
    resolve_wire_tls_config(config)
        .map_err(
            |e| tracing::error!(err = %e, "pg wire TLS config error; listener will run plaintext"),
        )
        .ok()
}

fn resolve_grpc_tls_options(config: &ServerCommandConfig) -> Result<crate::GrpcTlsOptions, String> {
    let (cert_pem, key_pem) = match (&config.grpc_tls_cert, &config.grpc_tls_key) {
        (Some(cert), Some(key)) => (
            read_pem_file("grpc cert", cert)?,
            read_pem_file("grpc key", key)?,
        ),
        _ => {
            if !std::env::var("RED_GRPC_TLS_DEV")
                .ok()
                .is_some_and(|v| is_truthy(&v))
            {
                return Err("gRPC TLS configured but no cert/key supplied — set \
                     REDDB_GRPC_TLS_CERT / REDDB_GRPC_TLS_KEY (or \
                     RED_GRPC_TLS_DEV=1 to auto-generate a self-signed cert)"
                    .to_string());
            }
            let dir = data_parent_dir(config);
            let (cert_path, key_path) =
                (dir.join("grpc-tls-cert.pem"), dir.join("grpc-tls-key.pem"));
            crate::wire::tls::ensure_dev_tls_cert_pair(
                &cert_path,
                &key_path,
                "RedDB Wire",
                Some("RedDB"),
            )
            .map_err(|e| format!("load or generate dev grpc cert: {e}"))?;
            let cert_pem = read_pem_file("grpc dev cert", &cert_path)?;
            let key_pem = read_pem_file("grpc dev key", &key_path)?;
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
    let client_ca_pem = config
        .grpc_tls_client_ca
        .as_deref()
        .map(|path| read_pem_file("grpc client CA", path))
        .transpose()?;
    Ok(crate::GrpcTlsOptions {
        cert_pem,
        key_pem,
        client_ca_pem,
    })
}

fn sha256_pem_fingerprint(pem: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    hex::encode(Sha256::digest(pem))
}

fn resolve_wire_tls_config(
    config: &ServerCommandConfig,
) -> Result<crate::wire::WireTlsConfig, String> {
    match (&config.wire_tls_cert, &config.wire_tls_key) {
        (Some(cert), Some(key)) => Ok(crate::wire::WireTlsConfig {
            cert_path: cert.clone(),
            key_path: key.clone(),
        }),
        _ => crate::wire::tls::auto_generate_cert(&data_parent_dir(config))
            .map_err(|e| e.to_string()),
    }
}

type BootstrappedRuntime = (
    RedDBRuntime,
    Arc<AuthStore>,
    Option<crate::telemetry::TelemetryGuard>,
);

#[inline(never)]
fn build_runtime_and_auth_store(
    config: &ServerCommandConfig,
    db_options: RedDBOptions,
) -> Result<BootstrappedRuntime, String> {
    build_runtime_with_bootstrap(db_options, config.telemetry.clone(), &config.bootstrap)
}

#[cfg(test)]
pub(crate) fn build_runtime_with_telemetry(
    db_options: RedDBOptions,
    cli_telemetry: Option<crate::telemetry::TelemetryConfig>,
) -> Result<BootstrappedRuntime, String> {
    build_runtime_with_bootstrap(db_options, cli_telemetry, &BootstrapConfig::default())
}

fn emit_startup_failed(phase: &str, err: impl std::fmt::Display) -> String {
    let msg = err.to_string();
    crate::telemetry::operator_event::OperatorEvent::StartupFailed {
        phase: phase.to_string(),
        error: msg.clone(),
    }
    .emit_global();
    msg
}

fn build_runtime_with_bootstrap(
    mut db_options: RedDBOptions,
    cli_telemetry: Option<crate::telemetry::TelemetryConfig>,
    bootstrap: &BootstrapConfig,
) -> Result<BootstrappedRuntime, String> {
    let lease_boot = crate::runtime::lease_loop::prepare_lease_loop_if_required(&mut db_options)
        .map_err(|err| emit_startup_failed("lease_prepare", err))?;
    if db_options.scratch_dir.is_some() {
        warn_legacy_temp_audit_logs(&db_options);
    }
    let runtime = RedDBRuntime::with_options(db_options.clone())
        .map_err(|err| emit_startup_failed("runtime_construction", err))?;
    crate::runtime::lease_loop::start_prepared_lease_loop(&runtime, lease_boot)
        .map_err(|err| emit_startup_failed("lease_loop", err))?;

    if let Some(data_path) = db_options.data_path.as_deref() {
        let watch_dir = data_path.parent().unwrap_or(data_path);
        crate::runtime::disk_space_monitor::DiskSpaceMonitor::new(watch_dir, 90).spawn();
    }
    {
        let config_path = crate::runtime::config_overlay::config_file_path();
        let watcher_runtime = runtime.clone();
        crate::runtime::config_watcher::ConfigWatcher::with_store_provider(
            config_path,
            move || watcher_runtime.db().store(),
        )
        .spawn();
    }

    let merged = merge_telemetry_with_config(
        cli_telemetry
            .unwrap_or_else(|| default_telemetry_for_path(db_options.data_path.as_deref())),
        &runtime,
    );
    let telemetry_guard = crate::telemetry::init(merged);
    if db_options.bounded_disk_residency {
        tracing::info!(
            target: "reddb::storage::residency",
            resident_memory_bytes_max = runtime.db().store().config().resident_memory_bytes_max,
            "bounded disk residency enabled"
        );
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
    let vault_plan = crate::cluster::plan_vault_bootstrap(disposition);
    match disposition {
        crate::cluster::BootstrapDisposition::SkipDevBypass => {
            debug_assert_eq!(vault_plan, crate::cluster::VaultBootstrapPlan::SkipNoVault);
            eprintln!("{NO_AUTH_WARNING}");
            tracing::warn!("{NO_AUTH_WARNING}");
        }
        crate::cluster::BootstrapDisposition::AlreadyComplete => {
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
            debug_assert_eq!(
                vault_plan,
                crate::cluster::VaultBootstrapPlan::OpenClusterGlobalStore {
                    consume_secret_inputs: true,
                }
            );
            apply_preset_from_config(&runtime, &auth_store, bootstrap)?;
            maybe_apply_policy_break_glass(&auth_store);
        }
    }

    {
        let store = Arc::clone(&auth_store);
        thread::Builder::new()
            .name("reddb-session-purge".into())
            .spawn(move || loop {
                thread::sleep(Duration::from_secs(300));
                store.purge_expired_sessions();
            })
            .ok();
    }

    if let Some(archive) = runtime.serverless_wal_archive() {
        if let Err(err) = archive.publish_if_out_of_wal_pending(&runtime) {
            tracing::warn!(
                target: "reddb::serverless::archive",
                error = %err,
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
    Ok((runtime, auth_store, telemetry_guard))
}

fn maybe_apply_policy_break_glass(auth_store: &Arc<AuthStore>) {
    use crate::auth::self_lock_guard::BREAK_GLASS_ENV;
    let enabled = std::env::var(BREAK_GLASS_ENV)
        .ok()
        .is_some_and(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"));
    if !enabled {
        return;
    }
    match auth_store.apply_policy_break_glass(crate::utils::now_unix_millis() as u128) {
        Ok(()) => tracing::warn!(env = BREAK_GLASS_ENV, "policy break-glass recovery applied"),
        Err(err) => {
            tracing::error!(env = BREAK_GLASS_ENV, %err, "policy break-glass recovery failed")
        }
    }
}

#[cfg(test)]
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

    let preset = bootstrap.resolved_preset();
    if let Some(path) = bootstrap.selected_manifest() {
        if let Some(manifest_bootstrap) =
            crate::cli::bootstrap_manifest::bootstrap_config_from_manifest_file(&path)?
        {
            return apply_preset_from_config(runtime, auth_store, &manifest_bootstrap);
        }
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

    if !auth_store.needs_bootstrap() {
        persist_bootstrap_state(runtime, &preset, None)?;
        tracing::info!(preset = %preset, "durable auth state present, skipping preset bootstrap");
        return Ok(());
    }
    if preset == PRESET_SIMPLE && auth_store.config().require_auth && auth_store.needs_bootstrap() {
        tracing::info!("required-auth simple preset is awaiting durable first-admin bootstrap");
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
        PRESET_SIMPLE => None,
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
        other => {
            return Err(format!(
                "bootstrap preset {other:?} is not recognised (expected `simple`, `production`, `regulated`, or `cloud`)"
            ));
        }
    };

    auth_store
        .persist_to_vault_result()
        .map_err(|err| format!("persist bootstrap auth state: {err}"))?;
    persist_bootstrap_state(runtime, &preset, first_admin_id.as_deref())?;
    tracing::info!(preset = %preset, "bootstrap preset applied");
    Ok(())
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
        .map_err(|err| format!("sync --bootstrap-cert-out {}: {err}", path.display()))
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

    let result =
        bootstrap_with_certificate_output(auth_store, &username, &password, certificate_output)?;
    if result.certificate.is_some() {
        tracing::warn!(
            "vault certificate issued by REDDB_PRESET=production and written to the configured certificate output"
        );
    }
    let first_admin = UserId::platform(result.user.username.clone());
    install_allow_all_policy(auth_store)?;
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
    let customer_id = UserId::platform(customer_username);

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

fn install_policy_json(auth_store: &AuthStore, json: &str, label: &str) -> Result<(), String> {
    let policy = crate::auth::policies::Policy::from_json_str(json)
        .map_err(|err| format!("compile {label}: {err}"))?;
    auth_store
        .put_policy(policy)
        .map_err(|err| format!("install {label}: {err}"))
}

pub(crate) fn install_allow_all_policy(auth_store: &AuthStore) -> Result<(), String> {
    install_policy_json(
        auth_store,
        &format!(
            r#"{{"id":"{FIRST_ADMIN_ALLOW_ALL_POLICY}","version":1,"statements":[{{"effect":"allow","actions":["*"],"resources":["*"]}}]}}"#
        ),
        "allow-all policy",
    )
}

fn install_guardrail_entries(
    runtime: &RedDBRuntime,
    entries: &[crate::auth::registry::ConfigRegistryEntry],
    label: &str,
) -> Result<(), String> {
    for entry in entries.iter().cloned() {
        runtime
            .config_registry()
            .restore_bootstrap_entry(entry)
            .map_err(|err| format!("install {label} registry entry: {err}"))?;
    }
    crate::cli::bootstrap_manifest::persist_registry_state(runtime, entries)
}

fn install_cloud_guardrails(
    runtime: &RedDBRuntime,
    auth_store: &Arc<AuthStore>,
    head_admin: &crate::auth::UserId,
) -> Result<(), String> {
    let policy_json = format!(
        r#"{{"id":"{id}","version":1,"statements":[
            {{"effect":"deny","actions":["policy:put","policy:drop","policy:attach","policy:detach"],"resources":["policy:{id}"]}},
            {{"effect":"deny","actions":["user:delete","user:disable","user:password:change","user:role:update"],"resources":["user:{head_admin}"]}},
            {{"effect":"deny","actions":["config:write"],"resources":["config:{cloud}.*"]}}
        ]}}"#,
        id = CLOUD_PROTECT_MANAGED_POLICY,
        cloud = CLOUD_CONFIG_NAMESPACE,
    );
    install_policy_json(auth_store, &policy_json, "cloud guardrail policy")?;

    let now_ms = crate::utils::now_unix_millis() as u128;
    let entries = [
        managed_policy_entry(CLOUD_PROTECT_MANAGED_POLICY, "policy", now_ms),
        managed_config_ns_entry(CLOUD_CONFIG_NAMESPACE, now_ms),
    ];
    install_guardrail_entries(runtime, &entries, "cloud")
}

fn apply_regulated_preset(
    runtime: &RedDBRuntime,
    auth_store: &Arc<AuthStore>,
) -> Result<(), String> {
    use crate::auth::store::{PrincipalRef, PUBLIC_IAM_GROUP};

    runtime.query_audit().enable_infrastructure();
    let policy_json = format!(
        r#"{{"id":"{id}","version":1,"statements":[
            {{"effect":"deny","actions":["policy:put","policy:drop","policy:attach","policy:detach"],"resources":["policy:{id}"]}},
            {{"effect":"deny","actions":["config:write"],"resources":["config:{audit}.*","config:{evidence}.*","config:{query_audit}.*"]}}
        ]}}"#,
        id = REGULATED_PROTECT_MANAGED_POLICY,
        audit = REGULATED_AUDIT_CONFIG_NAMESPACE,
        evidence = REGULATED_EVIDENCE_CONFIG_NAMESPACE,
        query_audit = REGULATED_QUERY_AUDIT_CONFIG_NAMESPACE,
    );
    install_policy_json(auth_store, &policy_json, "regulated guardrail policy")?;
    auth_store
        .attach_policy(
            PrincipalRef::Group(PUBLIC_IAM_GROUP.to_string()),
            REGULATED_PROTECT_MANAGED_POLICY,
        )
        .map_err(|err| format!("attach regulated guardrail policy: {err}"))?;

    let now_ms = crate::utils::now_unix_millis() as u128;
    let entries = [
        managed_policy_entry(REGULATED_PROTECT_MANAGED_POLICY, "iam_policy", now_ms),
        managed_config_ns_entry(REGULATED_AUDIT_CONFIG_NAMESPACE, now_ms),
        managed_config_ns_entry(REGULATED_EVIDENCE_CONFIG_NAMESPACE, now_ms),
        managed_config_ns_entry(REGULATED_QUERY_AUDIT_CONFIG_NAMESPACE, now_ms),
    ];
    install_guardrail_entries(runtime, &entries, "regulated")
}

fn managed_policy_entry(
    id: &str,
    schema: &str,
    updated_at_ms: u128,
) -> crate::auth::registry::ConfigRegistryEntry {
    regulated_registry_entry(
        id,
        crate::auth::managed_policy::RESOURCE_TYPE_POLICY,
        schema,
        "policy:*",
        &format!("policy:{id}"),
        updated_at_ms,
    )
}

fn managed_config_ns_entry(
    ns: &str,
    updated_at_ms: u128,
) -> crate::auth::registry::ConfigRegistryEntry {
    regulated_registry_entry(
        ns,
        crate::auth::managed_config::RESOURCE_TYPE_CONFIG_NAMESPACE,
        "config_namespace",
        "config:write",
        &format!("config:{ns}.*"),
        updated_at_ms,
    )
}

fn regulated_registry_entry(
    id: &str,
    resource_type: &str,
    schema: &str,
    required_action: &str,
    required_resource: &str,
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
        evidence_requirement: crate::auth::registry::EvidenceRequirement::Metadata,
        updated_by: "system:regulated-preset".to_string(),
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
    runtime
        .db()
        .store()
        .try_set_config_tree("", &crate::serde_json::Value::Object(tree))
        .map(|_| ())
        .map_err(|error| error.to_string())
}

fn merge_telemetry_with_config(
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
    if !cli.log_dir_explicit && !cli.log_file_disabled {
        if let Some(Value::Text(v)) = store.get_config("logging.dir") {
            if !v.is_empty() {
                cli.log_dir = Some(PathBuf::from(v.as_ref()));
            }
        }
    }
    cli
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

fn apply_http_limits(
    server: RedDBServer,
    config: &ServerCommandConfig,
    runtime: &RedDBRuntime,
) -> RedDBServer {
    let store = runtime.db().store();
    let resolved =
        crate::server::http_limits::resolve_http_limits(&config.http_limits_cli, |key| match store
            .get_config(key)
        {
            Some(reddb_types::Value::Text(v)) => Some(v.to_string()),
            Some(reddb_types::Value::Integer(n)) if n >= 0 => Some(n.to_string()),
            Some(reddb_types::Value::UnsignedInteger(n)) => Some(n.to_string()),
            _ => None,
        });
    tracing::info!(
        target: "reddb::http_limits",
        max_handlers = resolved.max_handlers,
        execution_workers = resolved.execution_workers,
        handler_timeout_ms = resolved.handler_timeout_ms,
        retry_after_secs = resolved.retry_after_secs,
        max_inflight_per_principal = resolved.max_inflight_per_principal,
        "http_limits resolved"
    );
    server.with_http_limits(resolved)
}

/// Parse a comma-separated list of WebSocket `Origin` values, trimming
/// whitespace and dropping empty/duplicate entries.
pub fn parse_ws_allowed_origins(raw: &str) -> Vec<String> {
    let mut origins = Vec::new();
    for entry in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        if !origins.iter().any(|existing| existing == entry) {
            origins.push(entry.to_string());
        }
    }
    origins
}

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
    } else if let Some(raw) = env_pair("REDDB_WS_ALLOWED_ORIGINS", "RED_WS_ALLOWED_ORIGINS") {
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

#[inline(never)]
fn build_surface_server(
    runtime: RedDBRuntime,
    auth_store: Arc<AuthStore>,
    bind_addr: String,
    surface: crate::server::ServerSurface,
) -> RedDBServer {
    RedDBServer::with_options(
        runtime,
        ServerOptions {
            bind_addr,
            surface,
            ..ServerOptions::default()
        },
    )
    .with_auth(auth_store)
}

fn spawn_admin_metrics_listeners(runtime: &RedDBRuntime, auth_store: &Arc<AuthStore>) {
    for (env, surface, label) in [
        (
            "RED_ADMIN_BIND",
            crate::server::ServerSurface::AdminOnly,
            "admin",
        ),
        (
            "RED_METRICS_BIND",
            crate::server::ServerSurface::MetricsOnly,
            "metrics",
        ),
    ] {
        if let Some(addr) = env_nonempty(env) {
            let server =
                build_surface_server(runtime.clone(), auth_store.clone(), addr.clone(), surface);
            let _ = server.serve_in_background();
            tracing::info!(transport = "http", surface = label, bind = %addr, "listener online");
        }
    }
}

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
            let auto = crate::server::tls::auto_generate_dev_cert(&data_parent_dir(config))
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
mod telemetry_merge_tests {
    use super::*;
    use crate::telemetry::{LogFormat, TelemetryConfig};

    fn merge_with(
        key: &str,
        value: &str,
        customize: impl FnOnce(&mut TelemetryConfig),
    ) -> TelemetryConfig {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        runtime
            .db()
            .store()
            .set_config_tree(key, &crate::serde_json::Value::String(value.to_string()));
        let mut cli = TelemetryConfig {
            log_dir: Some(PathBuf::from("/tmp/reddb-default/logs")),
            format: LogFormat::Json,
            ..Default::default()
        };
        customize(&mut cli);
        merge_telemetry_with_config(cli, &runtime)
    }

    #[test]
    fn telemetry_merge_precedence_rules() {
        assert_eq!(
            merge_with("logging.dir", "/var/log/reddb", |_| {})
                .log_dir
                .as_deref(),
            Some(Path::new("/var/log/reddb"))
        );
        assert_eq!(
            merge_with("logging.dir", "/var/log/reddb", |c| {
                c.log_dir = Some(PathBuf::from("/custom/dir"));
                c.log_dir_explicit = true;
            })
            .log_dir
            .as_deref(),
            Some(Path::new("/custom/dir"))
        );
        assert!(
            merge_with("logging.dir", "/var/log/reddb", |c| {
                c.log_dir = None;
                c.log_file_disabled = true;
            })
            .log_dir
            .is_none(),
            "--no-log-file must veto config dir"
        );
        assert_eq!(
            merge_with("logging.format", "pretty", |_| {}).format,
            LogFormat::Pretty
        );
        assert_eq!(
            merge_with("logging.format", "pretty", |c| {
                c.format = LogFormat::Json;
                c.format_explicit = true;
            })
            .format,
            LogFormat::Json
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::policies::{EvalContext, Policy, ResourceRef};
    use crate::auth::store::PrincipalRef;
    use crate::auth::{Role, UserId};
    use crate::runtime::mvcc::{clear_current_auth_identity, set_current_auth_identity};
    use reddb_types::Value;

    const PRESET_ENVS: &[&str] = &[
        BOOTSTRAP_PRESET_ENV,
        PRESET_ENV,
        "REDDB_BOOTSTRAP_MANIFEST",
        "REDDB_AUTH",
        "REDDB_REQUIRE_AUTH",
        "REDDB_NO_AUTH",
        "REDDB_DEV",
        "REDDB_VAULT",
        "REDDB_USERNAME",
        "REDDB_PASSWORD",
        "REDDB_USERNAME_FILE",
        "REDDB_PASSWORD_FILE",
        BOOTSTRAP_CERT_OUT_ENV,
        "REDDB_CLOUD_HEAD_ADMIN",
        "REDDB_CLOUD_HEAD_ADMIN_PASSWORD",
        "REDDB_CLOUD_HEAD_ADMIN_PASSWORD_FILE",
        "REDDB_CUSTOMER_ADMIN",
        "REDDB_CUSTOMER_ADMIN_PASSWORD",
        "REDDB_CUSTOMER_ADMIN_PASSWORD_FILE",
        "REDDB_WS_ALLOWED_ORIGINS",
        "RED_WS_ALLOWED_ORIGINS",
        "RED_BACKEND",
        "RED_REMOTE_KEY",
    ];
    const BACKUP_ENVS: &[&str] = &[
        "REDDB_BACKUP_S3_ENDPOINT",
        "REDDB_BACKUP_S3_BUCKET",
        "REDDB_BACKUP_S3_PREFIX",
        "REDDB_BACKUP_S3_ACCESS_KEY_ID",
        "REDDB_BACKUP_S3_SECRET_ACCESS_KEY",
        "REDDB_BACKUP_S3_REGION",
        "REDDB_BACKUP_CHECKPOINT_INTERVAL_SECS",
        "REDDB_BACKUP_WAL_FLUSH_INTERVAL_SECS",
        "REDDB_BACKUP_PAUSE_ON_LAG_SECS",
    ];

    struct EnvLockGuard {
        _lock: std::sync::MutexGuard<'static, ()>,
    }

    impl EnvLockGuard {
        fn lock() -> Self {
            static LOCK: std::sync::OnceLock<std::sync::Mutex<()>> = std::sync::OnceLock::new();
            let guard = LOCK
                .get_or_init(|| std::sync::Mutex::new(()))
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            clear_all_test_envs();
            Self { _lock: guard }
        }

        fn set(&self, vars: &[(&str, &str)]) {
            unsafe {
                for (k, v) in vars {
                    std::env::set_var(k, v);
                }
            }
        }
    }

    impl Drop for EnvLockGuard {
        fn drop(&mut self) {
            clear_all_test_envs();
        }
    }

    fn clear_all_test_envs() {
        unsafe {
            for k in PRESET_ENVS.iter().chain(BACKUP_ENVS) {
                std::env::remove_var(k);
            }
        }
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

    fn admin_eval_ctx() -> EvalContext {
        EvalContext {
            principal_tenant: None,
            current_tenant: None,
            peer_ip: None,
            mfa_present: false,
            now_ms: 1_700_000_000_000,
            principal_is_admin_role: true,
            principal_is_platform_scoped: true,
        }
    }

    fn assert_config_text(runtime: &RedDBRuntime, key: &str, expected: &str) {
        match runtime.db().store().get_config(key).expect(key) {
            Value::Text(s) => assert_eq!(s.as_ref(), expected),
            other => panic!("expected Text({expected}) for {key}, got {other:?}"),
        }
    }

    fn fresh_runtime_and_store() -> (RedDBRuntime, Arc<AuthStore>) {
        (
            RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime"),
            Arc::new(AuthStore::new(crate::auth::AuthConfig::default())),
        )
    }

    fn systemd_cfg(
        service_name: &str,
        data_path: PathBuf,
        router: Option<&str>,
        grpc: Option<&str>,
        http: Option<&str>,
    ) -> SystemdServiceConfig {
        SystemdServiceConfig {
            service_name: service_name.into(),
            binary_path: PathBuf::from("/usr/local/bin/red"),
            run_user: "reddb".into(),
            run_group: "reddb".into(),
            data_path,
            router_bind_addr: router.map(str::to_string),
            grpc_bind_addr: grpc.map(str::to_string),
            http_bind_addr: http.map(str::to_string),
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
    fn runtime_auth_workers_and_systemd_units() {
        let mut options = RedDBOptions::in_memory();
        options.auth.enabled = true;
        let (runtime, store, _telemetry) =
            build_runtime_with_telemetry(options, None).expect("server runtime");
        assert!(Arc::ptr_eq(
            &store,
            &runtime.auth_store().expect("runtime auth authority")
        ));

        assert_eq!(
            (
                suggested_worker_count(1),
                suggested_worker_count(2),
                suggested_worker_count(4)
            ),
            (1, 2, 3)
        );

        let grpc_unit = render_systemd_unit(&systemd_cfg(
            "reddb",
            reddb_file::default_service_database_path(),
            None,
            Some("0.0.0.0:55055"),
            None,
        ));
        assert!(grpc_unit.contains("ExecStart=/usr/local/bin/red server --path /var/lib/reddb/data.rdb --grpc-bind 0.0.0.0:55055"));
        assert!(grpc_unit.contains("ReadWritePaths=/var/lib/reddb"));

        let api_cfg = systemd_cfg(
            "reddb-api",
            PathBuf::from("/srv/reddb/live/data.rdb"),
            None,
            None,
            Some("127.0.0.1:5000"),
        );
        assert_eq!(api_cfg.data_dir(), PathBuf::from("/srv/reddb/live"));
        assert_eq!(
            api_cfg.unit_path(),
            PathBuf::from("/etc/systemd/system/reddb-api.service")
        );

        let dual_unit = render_systemd_unit(&systemd_cfg(
            "reddb",
            reddb_file::default_service_database_path(),
            None,
            Some("0.0.0.0:55055"),
            Some("0.0.0.0:5000"),
        ));
        assert!(
            dual_unit.contains("--grpc-bind 0.0.0.0:55055")
                && dual_unit.contains("--http-bind 0.0.0.0:5000")
        );

        let router_unit = render_systemd_unit(&systemd_cfg(
            "reddb",
            reddb_file::default_service_database_path(),
            Some(DEFAULT_ROUTER_BIND_ADDR),
            None,
            None,
        ));
        assert!(
            router_unit.contains("--bind 127.0.0.1:5050")
                && !router_unit.contains("--grpc-bind")
                && !router_unit.contains("--http-bind")
        );
    }

    #[test]
    fn bind_collision_explicit_fatal_and_implicit_degrades() {
        let held = TcpListener::bind("127.0.0.1:0").expect("hold test port");
        let addr = held.local_addr().expect("held addr").to_string();

        let mut explicit_r = TransportReadiness::default();
        let err =
            bind_listener_for_startup(&mut explicit_r, "http", &addr, true).expect_err("fatal");
        assert!(err.contains("explicit http listener bind"));
        assert!(explicit_r.active.is_empty() && explicit_r.failed.len() == 1);
        assert!(explicit_r.failed[0].explicit && explicit_r.failed[0].bind_addr == addr);

        let mut implicit_r = TransportReadiness::default();
        assert!(
            bind_listener_for_startup(&mut implicit_r, "http", &addr, false)
                .expect("nonfatal")
                .is_none()
        );
        assert!(implicit_r.active.is_empty() && implicit_r.failed.len() == 1);
        assert!(!implicit_r.failed[0].explicit && implicit_r.failed[0].bind_addr == addr);
    }

    #[test]
    fn bootstrap_cert_delivery_and_dockerfiles_contracts() {
        let _env = EnvLockGuard::lock();
        assert!(require_bootstrap_certificate_output(
            &BootstrapConfig::default(),
            PRESET_PRODUCTION
        )
        .is_err());
        let configured = BootstrapConfig {
            cert_out: Some(bootstrap_cert_path("required-output")),
            ..BootstrapConfig::default()
        };
        assert!(require_bootstrap_certificate_output(&configured, PRESET_PRODUCTION).is_ok());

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

        let err = ensure_persisted_auth_state(true, true, true).expect_err("must fail closed");
        assert!(err.contains("refusing to reopen public bootstrap"));
        assert!(ensure_persisted_auth_state(false, true, true).is_ok());
        assert!(ensure_persisted_auth_state(true, false, true).is_ok());
        assert!(ensure_persisted_auth_state(true, true, false).is_ok());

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
            assert_eq!(
                std::fs::metadata(&path).expect("meta").permissions().mode() & 0o777,
                0o600
            );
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
        for (label, use_cert) in [("passphrase-vault", false), ("certificate-vault", true)] {
            let dir = bootstrap_cert_path(label);
            std::fs::create_dir_all(&dir).expect("temp dir");
            let pager =
                Arc::new(Pager::open(dir.join("test.rdb"), PagerConfig::default()).expect("pager"));
            let store = Arc::new(if use_cert {
                let cert = "11".repeat(32);
                AuthStore::with_vault_certificate(config.clone(), Arc::clone(&pager), &cert)
                    .expect("cert vault")
            } else {
                AuthStore::with_vault_passphrase(
                    config.clone(),
                    Arc::clone(&pager),
                    "test-passphrase",
                )
                .expect("pw vault")
            });
            assert!(!store.bootstrap_requires_certificate_delivery());
            bootstrap_with_certificate_output(&store, "admin", "secret", &mut None)
                .expect("bootstrap without certificate output");
            drop(store);
            drop(pager);
            let _ = std::fs::remove_dir_all(dir);
        }
    }

    #[test]
    fn required_auth_simple_preset_waits_for_durable_admin() {
        let _env = EnvLockGuard::lock();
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
            .expect("lookup")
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
        assert!(runtime.audit_log().wait_idle(Duration::from_secs(10)));
        if checkpoint {
            runtime.checkpoint().expect("checkpoint");
        }
    }

    fn writable_server_store(checkpoint: bool) -> (tempfile::TempDir, PathBuf) {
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
            assert_eq!(
                std::fs::metadata(&dir).expect("mode").permissions().mode() & 0o777,
                0o700,
                "{}",
                dir.display()
            );
        }
        (volume, data_path)
    }

    fn assert_offline_output(destination: &Path) {
        let output = destination.join("reddb.rdb");
        let support = reddb_file::layout::support_dir_for(&output);
        assert!(!support.join(reddb_file::host::SCRATCH_DIR_NAME).exists());
        let audit =
            std::fs::read_to_string(support.join("logs").join("audit.log")).expect("audit log");
        assert!(audit.contains("test/server_run"));
        let runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(&output).with_bounded_disk_residency(true),
        )
        .expect("reopen output");
        assert_eq!(row_count(&runtime), 1);
    }

    #[test]
    fn writable_server_volume_scratch_audit_compaction_and_residency() {
        let _env = EnvLockGuard::lock();

        // 1) SCRATCH_DIR_ENV on data volume never touches operator files.
        let volume = tempfile::tempdir().expect("data volume");
        let data_path = volume.path().join("reddb.rdb");
        let mut config = no_auth_test_config(true);
        config.path = Some(data_path.clone());
        server_with_one_row(&config, true);
        let operator_file = volume.path().join("precious-operator-file.txt");
        std::fs::write(&operator_file, b"keep me").expect("operator file");
        let support = reddb_file::layout::support_dir_for(&data_path);
        unsafe { std::env::set_var(reddb_file::host::SCRATCH_DIR_ENV, volume.path()) };
        let options = config.to_db_options();
        unsafe { std::env::remove_var(reddb_file::host::SCRATCH_DIR_ENV) };
        let options = options.expect("options");
        let scratch = options.scratch_dir.clone().expect("scratch dir");
        assert_eq!(scratch.parent(), Some(volume.path()));
        assert!(scratch
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.starts_with(reddb_file::host::SCRATCH_ENTRY_PREFIX)));
        let runtime = RedDBRuntime::with_options(options).expect("reopen");
        assert_eq!(row_count(&runtime), 1);
        assert_eq!(
            std::fs::read(&operator_file).expect("operator file"),
            b"keep me"
        );
        assert!(support.join("logs").join("audit.log").is_file());
        drop(runtime);

        // 2) Compaction & WAL recovery accept writable server stores; unknown log fails closed.
        let (vol_c, dp_c) = writable_server_store(true);
        let compacted = vol_c.path().join("compacted");
        crate::storage::compact::compact_paged(&dp_c, &compacted).expect("compact");
        assert_offline_output(&compacted);

        let (vol_r, dp_r) = writable_server_store(false);
        let recovered = vol_r.path().join("recovered");
        crate::storage::compact::recover_paged_wal(&dp_r, &recovered).expect("recover");
        assert_offline_output(&recovered);
        std::fs::write(
            reddb_file::layout::support_dir_for(&dp_r)
                .join("logs")
                .join("notes.txt"),
            b"x",
        )
        .expect("foreign");
        let err = crate::storage::compact::recover_paged_wal(&dp_r, &vol_r.path().join("rejected"))
            .expect_err("unknown log");
        assert!(err.to_string().contains("support logs"), "{err}");

        // 3) Slow query log never lands in temp dir.
        let legacy = reddb_file::host::temp_dir()
            .join("reddb-embedded-runtime")
            .join(format!("slow-{}", reddb_file::host::instance_id()));
        let legacy_existed = legacy.exists();
        unsafe { std::env::set_var("RED_SLOW_QUERY_THRESHOLD_MS", "0") };
        let (_vol_s, dp_s) = writable_server_store(true);
        unsafe { std::env::remove_var("RED_SLOW_QUERY_THRESHOLD_MS") };
        assert_eq!(legacy.exists(), legacy_existed);
        let names: Vec<_> =
            std::fs::read_dir(reddb_file::layout::support_dir_for(&dp_s).join("logs"))
                .expect("logs")
                .map(|e| e.expect("entry").file_name())
                .collect();
        assert_eq!(names, [std::ffi::OsString::from("audit.log")]);

        // 4) Scratch exclusivity, stale spill cleanup, read-only & bounded_disk_residency flags.
        let vol_l = tempfile::tempdir().expect("data volume");
        let dp_l = vol_l.path().join("reddb.rdb");
        let sup_l = reddb_file::layout::support_dir_for(&dp_l);
        let scr_l = sup_l.join(reddb_file::host::SCRATCH_DIR_NAME);
        let mut cfg_l = no_auth_test_config(true);
        cfg_l.path = Some(dp_l);
        let opts_l = cfg_l.to_db_options().expect("server options");
        assert_eq!(opts_l.scratch_dir.as_deref(), Some(scr_l.as_path()));
        assert_eq!(
            opts_l.layout_overrides.logs.audit_log,
            Some(crate::storage::layout::LogDestination::File(
                sup_l.join("logs").join("audit.log")
            ))
        );
        drop(RedDBRuntime::with_options(opts_l.clone()).expect("first run"));
        let stale = scr_l.join("reddb-agg-stale");
        std::fs::create_dir_all(&stale).expect("stale dir");
        std::fs::write(stale.join("spill_0.bin"), b"batch").expect("stale spill");
        let rt_l = RedDBRuntime::with_options(opts_l.clone()).expect("runtime");
        assert!(!stale.exists() && reddb_file::host::scratch_dir() == scr_l);
        let Err(second) = RedDBRuntime::with_options(opts_l) else {
            panic!("a second runtime must not claim the same scratch directory");
        };
        assert!(second.to_string().contains("scratch directory"), "{second}");
        drop(rt_l);
        assert_ne!(reddb_file::host::scratch_dir(), scr_l);
        cfg_l.read_only = true;
        assert_eq!(cfg_l.to_db_options().expect("ro").scratch_dir, None);

        let mut res_cfg = no_auth_test_config(true);
        assert!(
            !res_cfg
                .to_db_options()
                .expect("opts")
                .bounded_disk_residency
        );
        res_cfg.bounded_disk_residency = true;
        assert!(
            res_cfg
                .to_db_options()
                .expect("opts")
                .bounded_disk_residency
        );
    }

    #[test]
    fn replication_and_ws_allowed_origins_parsers() {
        use crate::replication::quorum::QuorumMode;
        assert_eq!(
            parse_replication_term(None).expect("default"),
            crate::replication::DEFAULT_REPLICATION_TERM
        );
        assert_eq!(parse_replication_term(Some("8")).expect("explicit"), 8);
        for raw in ["", "0", "-1", "abc"] {
            assert!(parse_replication_term(Some(raw))
                .expect_err("invalid")
                .contains("positive integer"));
        }

        assert!(parse_replication_quorum(None, None, None, None)
            .expect("default")
            .is_async());
        let sync_q =
            parse_replication_quorum(Some("sync"), Some("2"), None, Some("7500")).expect("sync");
        assert_eq!(sync_q.mode, QuorumMode::Sync { min_replicas: 2 });
        assert_eq!(sync_q.timeout, Some(Duration::from_millis(7500)));

        let reg_q = parse_replication_quorum(
            Some("regions"),
            None,
            Some(" us-east-1 , eu-west-1 "),
            Some("0"),
        )
        .expect("regions");
        match reg_q.mode {
            QuorumMode::Regions { required } => {
                assert!(
                    required.contains("us-east-1")
                        && required.contains("eu-west-1")
                        && required.len() == 2
                );
            }
            other => panic!("expected regions quorum, got {other:?}"),
        }
        assert_eq!(reg_q.timeout, None);
        for (m, r, reg, t) in [
            (Some("invalid"), None, None, None),
            (Some("sync"), Some("0"), None, None),
            (Some("regions"), None, Some(" , "), None),
            (Some("sync"), Some("1"), None, Some("nan")),
        ] {
            assert!(parse_replication_quorum(m, r, reg, t).is_err());
        }

        let env = EnvLockGuard::lock();
        assert_eq!(
            parse_ws_allowed_origins(
                " https://app.example.com , , https://admin.example.com, https://app.example.com "
            ),
            vec!["https://app.example.com", "https://admin.example.com"]
        );
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("rt");
        let mut cfg = no_auth_test_config(true);
        assert!(
            apply_websocket_allowed_origins(RedDBServer::new(runtime.clone()), &cfg)
                .websocket_allowed_origins()
                .is_empty()
        );
        env.set(&[(
            "REDDB_WS_ALLOWED_ORIGINS",
            "https://env.example.com, https://two.example.com",
        )]);
        assert_eq!(
            apply_websocket_allowed_origins(RedDBServer::new(runtime.clone()), &cfg)
                .websocket_allowed_origins(),
            &["https://env.example.com", "https://two.example.com"]
        );
        cfg.ws_allowed_origins = vec!["https://cli.example.com".into()];
        assert_eq!(
            apply_websocket_allowed_origins(RedDBServer::new(runtime), &cfg)
                .websocket_allowed_origins(),
            &["https://cli.example.com"]
        );
    }

    #[test]
    fn no_auth_and_auth_env_knobs_precedence() {
        let env = EnvLockGuard::lock();
        env.set(&[("REDDB_USERNAME", "admin"), ("REDDB_PASSWORD", "hunter2")]);
        let opts = no_auth_test_config(true).to_db_options().expect("opts");
        assert!(
            opts.no_auth_active()
                && !opts.auth.enabled
                && !opts.auth.require_auth
                && !opts.auth.vault_enabled
        );
        assert_eq!(
            opts.metadata.get(NO_AUTH_META).map(String::as_str),
            Some("true")
        );

        let auth_store = AuthStore::new(opts.auth.clone());
        if !opts.no_auth_active() {
            auth_store.bootstrap_from_env();
        }
        assert!(auth_store.needs_bootstrap());

        clear_all_test_envs();
        let def_opts = no_auth_test_config(false).to_db_options().expect("opts");
        assert!(
            !def_opts.no_auth_active()
                && def_opts.metadata.get(NO_AUTH_META).is_none()
                && def_opts.auth.vault_enabled
        );

        clear_all_test_envs();
        env.set(&[
            ("REDDB_AUTH", "true"),
            ("REDDB_REQUIRE_AUTH", "true"),
            ("REDDB_VAULT", "true"),
        ]);
        let mut cfg = no_auth_test_config(false);
        cfg.vault = false;
        let opts = cfg.to_db_options().expect("opts");
        assert!(opts.auth.enabled && opts.auth.require_auth && opts.auth.vault_enabled);

        clear_all_test_envs();
        for preset in [PRESET_PRODUCTION, PRESET_CLOUD] {
            let mut cfg = no_auth_test_config(false);
            cfg.vault = false;
            cfg.bootstrap.preset = Some(preset.into());
            let opts = cfg.to_db_options().expect("opts");
            assert!(
                opts.auth.enabled
                    && opts.auth.require_auth
                    && opts.auth.vault_enabled
                    && !opts.no_auth_active()
            );
        }

        clear_all_test_envs();
        env.set(&[
            ("REDDB_NO_AUTH", "true"),
            (BOOTSTRAP_PRESET_ENV, PRESET_CLOUD),
        ]);
        let mut cfg = no_auth_test_config(false);
        cfg.auth = true;
        cfg.require_auth = true;
        let opts = cfg.to_db_options().expect("opts");
        assert!(
            opts.no_auth_active()
                && !opts.auth.enabled
                && !opts.auth.require_auth
                && !opts.auth.vault_enabled
        );

        clear_all_test_envs();
        env.set(&[
            (BOOTSTRAP_PRESET_ENV, PRESET_REGULATED),
            (PRESET_ENV, PRESET_SIMPLE),
        ]);
        let opts = no_auth_test_config(false)
            .to_db_options()
            .expect("regulated");
        assert!(opts.control_events.compliance_mode && opts.query_audit.enabled);

        clear_all_test_envs();
        env.set(&[
            (PRESET_ENV, PRESET_PRODUCTION),
            ("REDDB_USERNAME", "ops"),
            ("REDDB_PASSWORD", "hunter2"),
        ]);
        let opts = no_auth_test_config(true).to_db_options().expect("opts");
        let (rt, store) = fresh_runtime_and_store();
        if !opts.no_auth_active() {
            apply_preset(&rt, &store).expect("would apply");
        }
        assert!(
            store.needs_bootstrap()
                && rt
                    .db()
                    .store()
                    .get_config(BOOTSTRAP_COMPLETED_KEY)
                    .is_none()
        );
    }

    #[test]
    fn simple_production_and_error_presets() {
        let env = EnvLockGuard::lock();
        let (rt, store) = fresh_runtime_and_store();
        apply_preset(&rt, &store).expect("simple");
        assert!(store.needs_bootstrap());
        assert!(matches!(
            rt.db().store().get_config(BOOTSTRAP_COMPLETED_KEY),
            Some(Value::Boolean(true))
        ));
        assert_config_text(&rt, BOOTSTRAP_PRESET_KEY, PRESET_SIMPLE);
        assert!(rt
            .db()
            .store()
            .get_config(BOOTSTRAP_FIRST_ADMIN_KEY)
            .is_none());

        // Production preset creates first admin + allow-all policy + idempotent re-run.
        let cert_out = bootstrap_cert_path("production-admin");
        let cert_s = cert_out.to_string_lossy().to_string();
        env.set(&[
            (PRESET_ENV, PRESET_PRODUCTION),
            ("REDDB_USERNAME", "ops"),
            ("REDDB_PASSWORD", "hunter2"),
            (BOOTSTRAP_CERT_OUT_ENV, &cert_s),
        ]);
        let (rt, store) = fresh_runtime_and_store();
        apply_preset(&rt, &store).expect("production");
        assert!(!store.needs_bootstrap());
        let users = store.list_users();
        assert!(users.len() == 1 && users[0].username == "ops" && users[0].tenant_id.is_none());
        assert!(!store
            .get_policy(FIRST_ADMIN_ALLOW_ALL_POLICY)
            .expect("policy")
            .statements
            .is_empty());
        assert!(store.check_policy_authz(
            &UserId::platform("ops"),
            "config:write",
            &ResourceRef::new("config", "red.config.audit.enabled"),
            &admin_eval_ctx(),
        ));
        assert_config_text(&rt, BOOTSTRAP_FIRST_ADMIN_KEY, "ops");
        assert_config_text(&rt, BOOTSTRAP_PRESET_KEY, PRESET_PRODUCTION);
        let fresh = Arc::new(AuthStore::new(crate::auth::AuthConfig::default()));
        apply_preset(&rt, &fresh).expect("re-run silent-skip");
        assert!(
            fresh.needs_bootstrap() && fresh.get_policy(FIRST_ADMIN_ALLOW_ALL_POLICY).is_none()
        );
        let _ = std::fs::remove_file(&cert_out);

        // Missing password rejected with nothing persisted.
        clear_all_test_envs();
        let cert_mp = bootstrap_cert_path("production-missing-password");
        let cert_mp_s = cert_mp.to_string_lossy().to_string();
        env.set(&[
            (PRESET_ENV, PRESET_PRODUCTION),
            ("REDDB_USERNAME", "ops"),
            (BOOTSTRAP_CERT_OUT_ENV, &cert_mp_s),
        ]);
        let (rt, store) = fresh_runtime_and_store();
        let err = apply_preset(&rt, &store).expect_err("reject missing password");
        assert!(err.contains("REDDB_PASSWORD") && store.needs_bootstrap());
        assert!(
            rt.db()
                .store()
                .get_config(BOOTSTRAP_COMPLETED_KEY)
                .is_none()
                && !cert_mp.exists()
        );

        // Unrecognised preset rejected.
        clear_all_test_envs();
        env.set(&[(PRESET_ENV, "weird")]);
        let (rt, store) = fresh_runtime_and_store();
        let err = apply_preset(&rt, &store).expect_err("reject unknown");
        assert!(err.contains("weird") && store.needs_bootstrap());
    }

    #[test]
    fn cloud_preset_admins_guardrails_cli_alias_and_intent_manifest() {
        let env = EnvLockGuard::lock();
        let cert_out = bootstrap_cert_path("cloud-admins");
        let cert_s = cert_out.to_string_lossy().to_string();
        env.set(&[
            (BOOTSTRAP_PRESET_ENV, PRESET_CLOUD),
            ("REDDB_CLOUD_HEAD_ADMIN", "head"),
            ("REDDB_CLOUD_HEAD_ADMIN_PASSWORD", "head-pass"),
            ("REDDB_CUSTOMER_ADMIN", "customer"),
            ("REDDB_CUSTOMER_ADMIN_PASSWORD", "customer-pass"),
            (BOOTSTRAP_CERT_OUT_ENV, &cert_s),
        ]);
        let (rt, store) = fresh_runtime_and_store();
        apply_preset(&rt, &store).expect("cloud preset");
        assert_eq!(store.get_user(None, "head").expect("head").tenant_id, None);
        assert_eq!(
            store
                .get_user(None, "customer")
                .expect("customer")
                .tenant_id,
            None
        );
        let ctx = admin_eval_ctx();
        assert!(store.check_policy_authz(
            &UserId::platform("customer"),
            "config:write",
            &ResourceRef::new("config", "red.config.customer.enabled"),
            &ctx
        ));
        assert!(store.check_policy_authz(
            &UserId::platform("head"),
            "config:write",
            &ResourceRef::new("config", "red.config.cloud.enabled"),
            &ctx
        ));
        assert!(!store.check_policy_authz(
            &UserId::platform("customer"),
            "config:write",
            &ResourceRef::new("config", "red.config.cloud.enabled"),
            &ctx
        ));
        assert!(!store.check_policy_authz(
            &UserId::platform("customer"),
            "policy:drop",
            &ResourceRef::new("policy", CLOUD_PROTECT_MANAGED_POLICY),
            &ctx
        ));
        assert!(store.get_policy(CLOUD_PROTECT_MANAGED_POLICY).is_some());
        assert!(rt
            .config_registry()
            .get_active(CLOUD_CONFIG_NAMESPACE)
            .is_some());
        assert_config_text(&rt, BOOTSTRAP_FIRST_ADMIN_KEY, "head");
        assert_config_text(&rt, BOOTSTRAP_PRESET_KEY, PRESET_CLOUD);
        let _ = std::fs::remove_file(&cert_out);

        // Customer admin cannot disable head admin or drop guardrail policy, retains normal ops.
        clear_all_test_envs();
        let bs = BootstrapConfig {
            preset: Some(PRESET_CLOUD.into()),
            cloud_head_admin: Some("red_admin".into()),
            cloud_head_admin_password: Some("head-pass".into()),
            customer_admin: Some("admin".into()),
            customer_admin_password: Some("customer-pass".into()),
            cert_out: Some(bootstrap_cert_path("cloud-guardrail")),
            ..BootstrapConfig::default()
        };
        let (rt, store) = fresh_runtime_and_store();
        apply_preset_from_config(&rt, &store, &bs).expect("cloud");
        rt.set_auth_store(Arc::clone(&store));
        set_current_auth_identity("admin".into(), Role::Admin);
        let disable_head = rt.execute_query("ALTER USER red_admin DISABLE");
        let drop_guard = rt.execute_query(&format!("DROP POLICY '{CLOUD_PROTECT_MANAGED_POLICY}'"));
        let create_u = rt.execute_query("CREATE USER app_user WITH PASSWORD 'p' ROLE read");
        let disable_u = rt.execute_query("ALTER USER app_user DISABLE");
        clear_current_auth_identity();
        assert!(disable_head
            .expect_err("deny disable head")
            .to_string()
            .contains("user:disable"));
        assert!(store.get_user(None, "red_admin").expect("head").enabled);
        assert!(drop_guard
            .expect_err("deny drop guardrail")
            .to_string()
            .contains("managed policy"));
        assert!(store.get_policy(CLOUD_PROTECT_MANAGED_POLICY).is_some());
        create_u.expect("create user");
        disable_u.expect("disable user");
        assert!(!store.get_user(None, "app_user").expect("app_user").enabled);
        let _ = bs.cert_out.as_ref().map(std::fs::remove_file);

        // CLI admin alias wins over cloud env password.
        clear_all_test_envs();
        env.set(&[("REDDB_CLOUD_HEAD_ADMIN_PASSWORD", "env-head-pass")]);
        let alias_bs = BootstrapConfig {
            preset: Some(PRESET_CLOUD.into()),
            admin_username: Some("head".into()),
            admin_password: Some("cli-head-pass".into()),
            customer_admin: Some("customer".into()),
            customer_admin_password: Some("customer-pass".into()),
            cert_out: Some(bootstrap_cert_path("cloud-alias")),
            ..BootstrapConfig::default()
        };
        let (rt, store) = fresh_runtime_and_store();
        apply_preset_from_config(&rt, &store, &alias_bs).expect("cloud");
        store
            .authenticate("head", "cli-head-pass")
            .expect("CLI wins");
        assert!(store.authenticate("head", "env-head-pass").is_err());
        let _ = alias_bs.cert_out.as_ref().map(std::fs::remove_file);

        // Intent manifest matches cloud flag path and is idempotent.
        clear_all_test_envs();
        let dir = tempfile::tempdir().expect("dir");
        let (hpw, cpw, mpath) = (
            dir.path().join("head.secret"),
            dir.path().join("customer.secret"),
            dir.path().join("intent.json"),
        );
        std::fs::write(&hpw, "head-pass\n").expect("write");
        std::fs::write(&cpw, "customer-pass\n").expect("write");
        let manifest = ::serde_json::json!({
            "bootstrap": {
                "preset": "cloud",
                "cloud_head_admin": { "username": "head", "password_file": hpw },
                "customer_admin": { "username": "customer", "password_file": cpw },
            }
        });
        std::fs::write(&mpath, ::serde_json::to_vec(&manifest).expect("json")).expect("write");
        let mut cfg = no_auth_test_config(false);
        cfg.bootstrap.manifest = Some(mpath);
        let opts = cfg.to_db_options().expect("opts");
        assert!(opts.auth.enabled && opts.auth.require_auth && opts.auth.vault_enabled);
        let (rt, store) = fresh_runtime_and_store();
        apply_preset_from_config(&rt, &store, &cfg.bootstrap).expect("apply intent");
        store.authenticate("head", "head-pass").expect("head auth");
        store
            .authenticate("customer", "customer-pass")
            .expect("customer auth");
        assert!(store.get_policy(CLOUD_PROTECT_MANAGED_POLICY).is_some());
        assert_config_text(&rt, BOOTSTRAP_PRESET_KEY, PRESET_CLOUD);
        apply_preset_from_config(&rt, &store, &cfg.bootstrap).expect("idempotent second boot");
    }

    #[test]
    fn backup_env_and_lease_only_storage_profile_rules() {
        let env = EnvLockGuard::lock();
        env.set(&[
            ("REDDB_BACKUP_S3_ENDPOINT", "https://s3.example.test"),
            ("REDDB_BACKUP_S3_BUCKET", "reddb"),
            ("REDDB_BACKUP_S3_PREFIX", "clusters/prod"),
            ("REDDB_BACKUP_S3_ACCESS_KEY_ID", "AK"),
            ("REDDB_BACKUP_S3_SECRET_ACCESS_KEY", "SK"),
        ]);
        let mut cfg = no_auth_test_config(false);
        cfg.role = "primary".into();
        cfg.storage_profile = crate::storage::StorageDeployPreset::PrimaryReplicaDev.selection();
        let err = cfg
            .to_db_options()
            .expect_err("reject single-file managed backup");
        assert!(
            err.contains("managed backup") && err.contains("operational-directory"),
            "got: {err}"
        );

        clear_all_test_envs();
        env.set(&[("RED_BACKEND", "fs"), ("RED_REMOTE_KEY", "lease-only-test")]);
        let opts = cfg.to_db_options().expect("lease-only backend options");
        assert!(opts.remote_backend_atomic.is_some());
        assert_eq!(
            opts.storage_profile,
            crate::storage::StorageDeployPreset::PrimaryReplicaDev.selection()
        );
    }

    #[test]
    fn regulated_preset_query_audit_and_managed_evidence_guardrails_end_to_end() {
        let env = EnvLockGuard::lock();
        env.set(&[(PRESET_ENV, PRESET_REGULATED)]);

        let options = no_auth_test_config(false)
            .to_db_options()
            .expect("regulated options");
        assert!(
            options.control_events.compliance_mode
                && options.query_audit.enabled
                && options.query_audit.rules.is_empty()
        );

        let runtime = RedDBRuntime::with_options(options).expect("runtime");
        let auth_store = Arc::new(AuthStore::new(crate::auth::AuthConfig::default()));
        apply_preset(&runtime, &auth_store).expect("regulated preset");
        runtime.set_auth_store(Arc::clone(&auth_store));

        assert!(
            runtime.control_events_require_persistence()
                && runtime.query_audit().is_enabled()
                && runtime.query_audit().rules().is_empty()
        );
        assert!(runtime
            .db()
            .store()
            .get_collection(crate::runtime::query_audit::QUERY_AUDIT_COLLECTION)
            .is_some());
        assert!(auth_store
            .get_policy(REGULATED_PROTECT_MANAGED_POLICY)
            .is_some());

        let mp = runtime
            .config_registry()
            .get_active(REGULATED_PROTECT_MANAGED_POLICY)
            .expect("managed policy");
        assert!(mp.managed && mp.resource_type == "policy");
        assert!(
            runtime
                .config_registry()
                .get_active(REGULATED_AUDIT_CONFIG_NAMESPACE)
                .expect("audit ns")
                .managed
        );

        let reg_rows = runtime.execute_query(&format!("SELECT id, managed FROM red.registry WHERE id = '{REGULATED_PROTECT_MANAGED_POLICY}'")).expect("registry");
        assert_eq!(reg_rows.result.records.len(), 1);
        assert_eq!(
            reg_rows.result.records[0].get("managed"),
            Some(&Value::Boolean(true))
        );
        assert_eq!(runtime.execute_query(&format!("SELECT policy_id FROM red.managed_policies WHERE policy_id = '{REGULATED_PROTECT_MANAGED_POLICY}'")).expect("mp").result.records.len(), 1);
        assert_eq!(
            runtime
                .execute_query(
                    "SELECT action FROM red.control_capabilities WHERE action = 'evidence:export'"
                )
                .expect("cap")
                .result
                .records
                .len(),
            1
        );

        auth_store
            .create_user("alice", "p", Role::Admin)
            .expect("alice");
        auth_store.put_policy(Policy::from_json_str(r#"{"id":"alice-allow-all","version":1,"statements":[{"effect":"allow","actions":["*"],"resources":["*"]}]}"#).expect("pol")).expect("put");
        auth_store
            .attach_policy(
                PrincipalRef::User(UserId::platform("alice")),
                "alice-allow-all",
            )
            .expect("attach");
        assert!(!auth_store.check_policy_authz(
            &UserId::platform("alice"),
            "policy:drop",
            &ResourceRef::new("policy", REGULATED_PROTECT_MANAGED_POLICY),
            &admin_eval_ctx()
        ));

        for (statement, guard, action, resource) in [
            (
                format!("DROP POLICY '{REGULATED_PROTECT_MANAGED_POLICY}'"),
                "managed policy",
                "policy:drop",
                format!("policy:{REGULATED_PROTECT_MANAGED_POLICY}"),
            ),
            (
                "SET CONFIG audit.enabled = true".into(),
                "managed config",
                "config:write",
                "config:red.config/audit.enabled".into(),
            ),
        ] {
            set_current_auth_identity("alice".into(), Role::Admin);
            let denied = runtime.execute_query(&statement);
            clear_current_auth_identity();
            let err = denied.expect_err("guardrail must deny ordinary admin");
            assert!(err.to_string().contains(guard), "{statement}: {err}");
            assert!(auth_store
                .get_policy(REGULATED_PROTECT_MANAGED_POLICY)
                .is_some());

            let query = format!(
                "SELECT action, resource, outcome FROM red.control_events \
                 WHERE action = '{action}' AND resource = '{resource}'"
            );
            let ev = runtime.execute_query(&query).expect("control_events");
            assert_eq!(ev.result.records.len(), 1, "{query}");
            assert_eq!(
                ev.result.records[0].get("outcome"),
                Some(&Value::text("denied"))
            );
        }

        runtime
            .execute_query("CREATE TABLE regulated_docs (id INT)")
            .expect("create");
        runtime
            .execute_query("INSERT INTO regulated_docs (id) VALUES (1)")
            .expect("insert");
        runtime
            .execute_query("SELECT * FROM regulated_docs")
            .expect("select");
        let audit_rows = runtime
            .db()
            .store()
            .get_collection(crate::runtime::query_audit::QUERY_AUDIT_COLLECTION)
            .expect("coll")
            .query_all(|_| true);
        assert!(
            audit_rows.is_empty(),
            "regulated preset must not globally audit data-plane queries"
        );
    }

    #[test]
    fn bootstrap_manifest_installs_initial_users_policies_guardrails_and_config() {
        let env = EnvLockGuard::lock();
        let dir = tempfile::tempdir().expect("dir");
        let mpath = dir.path().join("reddb-bootstrap-manifest.json");
        std::fs::write(
            &mpath,
            r#"{
                "users":[{"username":"ops","password":"hunter2","role":"admin"}],
                "policies":[{"id":"bootstrap-registry-admin","version":1,"statements":[{"effect":"allow","actions":["red.registry:*","policy:*","config:write","select"],"resources":["registry:*","policy:*","config:*","collection:docs"]}]}],
                "managed_policies":[{"id":"managed-deny-drop","version":1,"statements":[{"effect":"deny","actions":["policy:drop"],"resources":["policy:managed-deny-drop"]}],"required_resource":"policy:managed-deny-drop","evidence":"full"}],
                "attachments":[{"user":"ops","policy":"bootstrap-registry-admin"}],
                "managed_config_namespaces":[{"id":"red.ai","required_action":"config:write","required_resource":"config:red.ai.*","evidence":"metadata"}],
                "config":[{"key":"ai.default.provider","value":"openai"},{"key":"ai.openai.default.secret_ref","secret_ref":{"collection":"red.vault","key":"openai"}}],
                "actor":"ops"
            }"#,
        )
        .expect("write manifest");
        let mpath_s = mpath.to_string_lossy().to_string();
        env.set(&[("REDDB_BOOTSTRAP_MANIFEST", &mpath_s)]);

        let (rt, auth) = fresh_runtime_and_store();
        apply_preset(&rt, &auth).expect("manifest applies cleanly");
        let users = auth.list_users();
        assert!(users.len() == 1 && users[0].username == "ops" && users[0].tenant_id.is_none());
        assert!(auth.check_policy_authz(
            &UserId::platform("ops"),
            "select",
            &ResourceRef::new("collection", "docs"),
            &admin_eval_ctx()
        ));

        let mp = rt
            .config_registry()
            .get_active("managed-deny-drop")
            .expect("managed policy");
        assert!(mp.managed && mp.resource_type == "policy");
        let mc = rt
            .config_registry()
            .get_active("red.ai")
            .expect("managed config");
        assert!(mc.managed && mc.resource_type == "config_namespace");

        assert_config_text(&rt, "ai.default.provider", "openai");
        let store = rt.db().store();
        let Value::Json(bytes) = store
            .get_config("ai.openai.default.secret_ref")
            .expect("secret ref")
        else {
            panic!("secret ref must be structured JSON");
        };
        let reference: crate::serde_json::Value =
            crate::serde_json::from_slice(&bytes).expect("json");
        assert_eq!(
            reference.get("type").and_then(|v| v.as_str()),
            Some("secret_ref")
        );
        assert!(!String::from_utf8_lossy(&bytes).contains("hunter2"));
        assert!(matches!(
            store.get_config(BOOTSTRAP_COMPLETED_KEY),
            Some(Value::Boolean(true))
        ));
        assert!(store
            .get_config("system.bootstrap.manifest.registry_entries")
            .is_some());

        std::fs::remove_file(&mpath).expect("remove manifest");
        let restored = Arc::new(crate::auth::registry::ConfigRegistry::new());
        crate::cli::bootstrap_manifest::rehydrate_manifest_registry(&rt, &restored)
            .expect("rehydrate");
        assert!(
            restored.get_active("managed-deny-drop").is_some()
                && restored.get_active("red.ai").is_some()
        );

        let fresh = Arc::new(AuthStore::new(crate::auth::AuthConfig::default()));
        apply_preset(&rt, &fresh).expect("re-run without manifest file");
        assert!(fresh.needs_bootstrap());
    }
}
