use std::collections::BTreeMap;
use std::fmt;
use std::io::BufReader;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use parking_lot::{Mutex, RwLock};
use rustls::pki_types::CertificateDer;
use rustls::RootCertStore;
use tonic::transport::{Certificate, ClientTlsConfig, Identity};
use x509_parser::extensions::GeneralName;

use crate::cluster::{NodeIdentity, NodeIdentityError};
use crate::server::tls::sha256_fingerprint_hex;

pub const GRPC_CLIENT_CA_ENV: &str = "REDDB_GRPC_CLIENT_CA";
pub const GRPC_CLIENT_CA_FALLBACK_ENV: &str = "REDDB_GRPC_TLS_CLIENT_CA";
pub const GRPC_CLIENT_CERT_ENV: &str = "REDDB_GRPC_CLIENT_CERT";
pub const GRPC_CLIENT_CERT_FALLBACK_ENV: &str = "REDDB_GRPC_TLS_CERT";
pub const GRPC_CLIENT_KEY_ENV: &str = "REDDB_GRPC_CLIENT_KEY";
pub const GRPC_CLIENT_KEY_FALLBACK_ENV: &str = "REDDB_GRPC_TLS_KEY";
pub const GRPC_CLIENT_DOMAIN_ENV: &str = "REDDB_GRPC_CLIENT_DOMAIN";
pub const CLUSTER_ALLOWED_PEER_IDENTITIES_ENV: &str = "REDDB_CLUSTER_ALLOWED_PEER_IDENTITIES";
pub const CLUSTER_REQUIRE_PEER_CERT_ENV: &str = "REDDB_CLUSTER_REQUIRE_PEER_CERT";

const NODE_ID_PREFIX: &str = "reddb-node-";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GrpcClientTlsFiles {
    pub ca_cert_path: PathBuf,
    pub client_cert_path: Option<PathBuf>,
    pub client_key_path: Option<PathBuf>,
    pub domain_name: Option<String>,
}

#[derive(Debug, Clone)]
struct ValidatedClientTls {
    config: ClientTlsConfig,
    ca_sha256: String,
    client_cert_sha256: Option<String>,
}

impl GrpcClientTlsFiles {
    pub fn from_env() -> Result<Option<Self>, String> {
        Self::from_lookup(read_env_trimmed)
    }

    pub fn from_lookup<F>(lookup: F) -> Result<Option<Self>, String>
    where
        F: Fn(&str) -> Result<Option<String>, String>,
    {
        let explicit_ca = lookup(GRPC_CLIENT_CA_ENV)?;
        let fallback_ca = lookup(GRPC_CLIENT_CA_FALLBACK_ENV)?;
        let explicit_cert = lookup(GRPC_CLIENT_CERT_ENV)?;
        let fallback_cert = lookup(GRPC_CLIENT_CERT_FALLBACK_ENV)?;
        let explicit_key = lookup(GRPC_CLIENT_KEY_ENV)?;
        let fallback_key = lookup(GRPC_CLIENT_KEY_FALLBACK_ENV)?;
        let domain_name = lookup(GRPC_CLIENT_DOMAIN_ENV)?;

        let ca_cert = explicit_ca.or(fallback_ca);
        let Some(ca_cert_path) = ca_cert.map(PathBuf::from) else {
            if explicit_cert.is_some() || explicit_key.is_some() || domain_name.is_some() {
                return Err(format!(
                    "{GRPC_CLIENT_CA_ENV} (or {GRPC_CLIENT_CA_FALLBACK_ENV}) is required when outbound gRPC client TLS variables are set"
                ));
            }
            return Ok(None);
        };

        let client_cert_path = explicit_cert.or(fallback_cert).map(PathBuf::from);
        let client_key_path = explicit_key.or(fallback_key).map(PathBuf::from);
        let files = Self {
            ca_cert_path,
            client_cert_path,
            client_key_path,
            domain_name,
        };
        files.validate_paths_pairing()?;
        Ok(Some(files))
    }

    pub fn validate_paths_pairing(&self) -> Result<(), String> {
        crate::bail_if!(
            self.ca_cert_path.as_os_str().is_empty(),
            "gRPC client TLS CA certificate path must not be empty".to_string()
        );
        match (&self.client_cert_path, &self.client_key_path) {
            (Some(_), None) => {
                return Err(format!(
                    "gRPC client TLS certificate path set without a matching private key ({GRPC_CLIENT_KEY_ENV} or {GRPC_CLIENT_KEY_FALLBACK_ENV})"
                ));
            }
            (None, Some(_)) => {
                return Err(format!(
                    "gRPC client TLS private key path set without a matching certificate ({GRPC_CLIENT_CERT_ENV} or {GRPC_CLIENT_CERT_FALLBACK_ENV})"
                ));
            }
            (Some(cert), Some(key)) => {
                crate::bail_if!(
                    cert.as_os_str().is_empty(),
                    "gRPC client TLS certificate path must not be empty".to_string()
                );
                crate::bail_if!(
                    key.as_os_str().is_empty(),
                    "gRPC client TLS private key path must not be empty".to_string()
                );
            }
            (None, None) => {}
        }
        if let Some(domain) = &self.domain_name {
            crate::bail_if!(
                domain.trim().is_empty(),
                "gRPC client TLS domain_name must not be empty".to_string()
            );
        }
        Ok(())
    }

    pub fn load_tonic_config(&self) -> Result<ClientTlsConfig, String> {
        self.load_validated().map(|validated| validated.config)
    }

    fn load_validated(&self) -> Result<ValidatedClientTls, String> {
        self.validate_paths_pairing()?;
        let _ = rustls::crypto::ring::default_provider().install_default();

        let ca_pem = std::fs::read(&self.ca_cert_path)
            .map_err(|err| format!("read gRPC client CA {}: {err}", self.ca_cert_path.display()))?;
        let ca_certs: Vec<CertificateDer<'static>> =
            rustls_pemfile::certs(&mut BufReader::new(&ca_pem[..]))
                .collect::<Result<Vec<_>, _>>()
                .map_err(|err| {
                    format!(
                        "decode gRPC client CA PEM {}: {err}",
                        self.ca_cert_path.display()
                    )
                })?;
        crate::bail_if!(
            ca_certs.is_empty(),
            format!(
                "gRPC client CA PEM {} contained no certificates",
                self.ca_cert_path.display()
            )
        );
        let ca_sha256 = sha256_fingerprint_hex(&ca_certs[0]);
        let mut roots = RootCertStore::empty();
        for cert in ca_certs {
            roots.add(cert).map_err(|err| {
                format!(
                    "invalid gRPC client CA certificate in {}: {err}",
                    self.ca_cert_path.display()
                )
            })?;
        }

        let mut config = ClientTlsConfig::new().ca_certificate(Certificate::from_pem(&ca_pem));
        let mut client_cert_sha256 = None;

        if let (Some(cert_path), Some(key_path)) = (&self.client_cert_path, &self.client_key_path) {
            let cert_pem = std::fs::read(cert_path)
                .map_err(|err| format!("read gRPC client cert {}: {err}", cert_path.display()))?;
            let key_pem = std::fs::read(key_path)
                .map_err(|err| format!("read gRPC client key {}: {err}", key_path.display()))?;
            let certs: Vec<CertificateDer<'static>> =
                rustls_pemfile::certs(&mut BufReader::new(&cert_pem[..]))
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|err| {
                        format!("decode gRPC client cert PEM {}: {err}", cert_path.display())
                    })?;
            crate::bail_if!(
                certs.is_empty(),
                format!(
                    "gRPC client cert PEM {} contained no certificates",
                    cert_path.display()
                )
            );
            let key = rustls_pemfile::private_key(&mut BufReader::new(&key_pem[..]))
                .map_err(|err| format!("decode gRPC client key PEM {}: {err}", key_path.display()))?
                .ok_or_else(|| {
                    format!(
                        "gRPC client key PEM {} contained no private key",
                        key_path.display()
                    )
                })?;
            let fingerprint = sha256_fingerprint_hex(&certs[0]);
            let provider = rustls::crypto::ring::default_provider();
            rustls::sign::CertifiedKey::from_der(certs, key, &provider).map_err(|err| {
                format!(
                    "validate gRPC client cert/key pair ({}, {}): {err}",
                    cert_path.display(),
                    key_path.display()
                )
            })?;
            config = config.identity(Identity::from_pem(&cert_pem, &key_pem));
            client_cert_sha256 = Some(fingerprint);
        }

        if let Some(domain) = &self.domain_name {
            config = config.domain_name(domain.trim().to_string());
        }

        Ok(ValidatedClientTls {
            config,
            ca_sha256,
            client_cert_sha256,
        })
    }
}

pub struct ReloadableGrpcClientTls {
    files: GrpcClientTlsFiles,
    state: RwLock<ValidatedClientTls>,
    generation: AtomicU64,
    reload_failures_total: AtomicU64,
}

impl fmt::Debug for ReloadableGrpcClientTls {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReloadableGrpcClientTls")
            .field("files", &self.files)
            .field("generation", &self.generation())
            .field("reload_failures_total", &self.reload_failures_total())
            .finish_non_exhaustive()
    }
}

pub(crate) async fn configure_peer_endpoint(
    endpoint: tonic::transport::Endpoint,
) -> Result<tonic::transport::Endpoint, String> {
    if endpoint.uri().scheme_str() != Some("https") {
        return Ok(endpoint);
    }
    let tls = tokio::task::spawn_blocking(ReloadableGrpcClientTls::from_env)
        .await
        .map_err(|err| format!("load gRPC peer TLS: {err}"))??;
    match tls {
        Some(tls) => endpoint
            .tls_config(tls.current_config())
            .map_err(|err| format!("configure gRPC peer TLS: {err}")),
        None => Ok(endpoint),
    }
}

impl ReloadableGrpcClientTls {
    pub fn load(files: GrpcClientTlsFiles) -> Result<Self, String> {
        let validated = files.load_validated()?;
        tracing::info!(
            target: "reddb::grpc_tls",
            ca = %files.ca_cert_path.display(),
            ca_sha256 = %validated.ca_sha256,
            mtls = validated.client_cert_sha256.is_some(),
            "outbound gRPC client TLS configuration loaded"
        );
        Ok(Self {
            files,
            state: RwLock::new(validated),
            generation: AtomicU64::new(1),
            reload_failures_total: AtomicU64::new(0),
        })
    }

    pub fn from_env() -> Result<Option<Self>, String> {
        GrpcClientTlsFiles::from_env()?.map(Self::load).transpose()
    }

    pub fn files(&self) -> &GrpcClientTlsFiles {
        &self.files
    }

    pub fn current_config(&self) -> ClientTlsConfig {
        self.state.read().config.clone()
    }

    pub fn active_ca_fingerprint(&self) -> String {
        self.state.read().ca_sha256.clone()
    }

    pub fn active_client_cert_fingerprint(&self) -> Option<String> {
        self.state.read().client_cert_sha256.clone()
    }

    pub fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    pub fn reload_failures_total(&self) -> u64 {
        self.reload_failures_total.load(Ordering::Relaxed)
    }

    pub fn reload(&self) -> Result<u64, String> {
        match self.files.load_validated() {
            Ok(validated) => {
                let ca_sha256 = validated.ca_sha256.clone();
                let mtls = validated.client_cert_sha256.is_some();
                {
                    let mut guard = self.state.write();
                    *guard = validated;
                }
                let generation = self.generation.fetch_add(1, Ordering::AcqRel) + 1;
                tracing::info!(
                    target: "reddb::grpc_tls",
                    ca = %self.files.ca_cert_path.display(),
                    ca_sha256 = %ca_sha256,
                    mtls,
                    generation,
                    "outbound gRPC client TLS configuration reloaded"
                );
                Ok(generation)
            }
            Err(err) => {
                let failures = self.reload_failures_total.fetch_add(1, Ordering::Relaxed) + 1;
                tracing::error!(
                    target: "reddb::grpc_tls",
                    ca = %self.files.ca_cert_path.display(),
                    reload_failures_total = failures,
                    error = %err,
                    "outbound gRPC client TLS reload failed; preserving active config"
                );
                Err(err)
            }
        }
    }

    pub fn register_reload_hook(self: &Arc<Self>, name: impl Into<String>) -> TlsReloadGuard {
        let client_tls = Arc::clone(self);
        register_tls_reload_hook(name, move || client_tls.reload().map(|_| ()))
    }
}

type TlsReloadCallback = dyn Fn() -> Result<(), String> + Send + Sync + 'static;

struct RegisteredReloadHook {
    name: String,
    callback: Arc<TlsReloadCallback>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TlsReloadReport {
    pub succeeded: Vec<String>,
    pub failed: Vec<(String, String)>,
    pub generation: u64,
}

impl TlsReloadReport {
    pub fn is_ok(&self) -> bool {
        self.failed.is_empty()
    }

    pub fn total_hooks(&self) -> usize {
        self.succeeded.len() + self.failed.len()
    }
}

pub struct TlsReloadRegistry {
    next_id: AtomicU64,
    generation: AtomicU64,
    hooks: Mutex<BTreeMap<u64, RegisteredReloadHook>>,
}

impl fmt::Debug for TlsReloadRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TlsReloadRegistry")
            .field("generation", &self.generation())
            .field("hook_count", &self.hook_count())
            .finish()
    }
}

impl Default for TlsReloadRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl TlsReloadRegistry {
    pub fn new() -> Self {
        Self {
            next_id: AtomicU64::new(1),
            generation: AtomicU64::new(0),
            hooks: Mutex::new(BTreeMap::new()),
        }
    }

    pub fn register<F>(self: &Arc<Self>, name: impl Into<String>, callback: F) -> TlsReloadGuard
    where
        F: Fn() -> Result<(), String> + Send + Sync + 'static,
    {
        let name = name.into();
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let entry = RegisteredReloadHook {
            name: name.clone(),
            callback: Arc::new(callback),
        };
        let previous = self.hooks.lock().insert(id, entry);
        assert!(
            previous.is_none(),
            "invariant: monotonic TLS reload hook IDs must be unique"
        );
        TlsReloadGuard {
            registry: Arc::clone(self),
            id,
            name,
        }
    }

    pub fn trigger_reload(&self) -> TlsReloadReport {
        let generation = self.generation.fetch_add(1, Ordering::AcqRel) + 1;
        let snapshot: Vec<(String, Arc<TlsReloadCallback>)> = {
            let guard = self.hooks.lock();
            guard
                .values()
                .map(|entry| (entry.name.clone(), Arc::clone(&entry.callback)))
                .collect()
        };

        let mut succeeded = Vec::with_capacity(snapshot.len());
        let mut failed = Vec::new();
        for (name, callback) in snapshot {
            match callback() {
                Ok(()) => {
                    tracing::info!(
                        target: "reddb::tls_reload",
                        hook = %name,
                        generation,
                        "TLS reload hook succeeded"
                    );
                    succeeded.push(name);
                }
                Err(error) => {
                    tracing::error!(
                        target: "reddb::tls_reload",
                        hook = %name,
                        generation,
                        error = %error,
                        "TLS reload hook failed; active TLS config preserved"
                    );
                    failed.push((name, error));
                }
            }
        }

        if failed.is_empty() {
            tracing::info!(
                target: "reddb::tls_reload",
                generation,
                reloaded_hooks = succeeded.len(),
                "TLS reload cycle completed"
            );
        } else {
            tracing::error!(
                target: "reddb::tls_reload",
                generation,
                reloaded_hooks = succeeded.len(),
                failed_hooks = failed.len(),
                "TLS reload cycle completed with hook failures"
            );
        }

        TlsReloadReport {
            succeeded,
            failed,
            generation,
        }
    }

    pub fn hook_count(&self) -> usize {
        self.hooks.lock().len()
    }

    pub fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    fn unregister(&self, id: u64) {
        self.hooks.lock().remove(&id);
    }
}

#[must_use = "dropping TlsReloadGuard immediately unregisters the TLS reload hook"]
pub struct TlsReloadGuard {
    registry: Arc<TlsReloadRegistry>,
    id: u64,
    name: String,
}

impl fmt::Debug for TlsReloadGuard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TlsReloadGuard")
            .field("id", &self.id)
            .field("name", &self.name)
            .finish()
    }
}

impl TlsReloadGuard {
    pub fn name(&self) -> &str {
        &self.name
    }
}

impl Drop for TlsReloadGuard {
    fn drop(&mut self) {
        self.registry.unregister(self.id);
    }
}

pub fn global_tls_reload_registry() -> &'static Arc<TlsReloadRegistry> {
    static REGISTRY: OnceLock<Arc<TlsReloadRegistry>> = OnceLock::new();
    REGISTRY.get_or_init(|| Arc::new(TlsReloadRegistry::new()))
}

pub fn register_tls_reload_hook<F>(name: impl Into<String>, callback: F) -> TlsReloadGuard
where
    F: Fn() -> Result<(), String> + Send + Sync + 'static,
{
    global_tls_reload_registry().register(name, callback)
}

pub fn trigger_global_tls_reload() -> TlsReloadReport {
    global_tls_reload_registry().trigger_reload()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PeerCertIdentitySource {
    CommonName,
    SanDns,
    SanUri,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PeerCertMatchKind {
    NodeId,
    AllowedIdentity(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerCertMatch {
    pub claimed_node_id: String,
    pub matched_identity: String,
    pub source: PeerCertIdentitySource,
    pub match_kind: PeerCertMatchKind,
    pub subject_identity: Option<NodeIdentity>,
    pub extracted_identities: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PeerCertError {
    MissingCertificate,
    EmptyCertificate,
    EmptyClaimedNodeId,
    InvalidClaimedNodeId(String),
    MalformedCertificate(String),
    MissingIdentity,
    IdentityMismatch {
        claimed_node_id: String,
        cert_identities: Vec<String>,
    },
}

impl fmt::Display for PeerCertError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingCertificate => write!(f, "mTLS peer certificate missing"),
            Self::EmptyCertificate => write!(f, "mTLS peer certificate DER is empty"),
            Self::EmptyClaimedNodeId => write!(f, "claimed cluster node_id is empty"),
            Self::InvalidClaimedNodeId(id) => {
                write!(f, "claimed cluster node_id '{id}' is invalid")
            }
            Self::MalformedCertificate(err) => {
                write!(f, "malformed peer X.509 certificate: {err}")
            }
            Self::MissingIdentity => {
                write!(
                    f,
                    "peer X.509 certificate contains no usable CN or DNS/URI SAN identity"
                )
            }
            Self::IdentityMismatch {
                claimed_node_id,
                cert_identities,
            } => write!(
                f,
                "peer certificate identities {cert_identities:?} do not match claimed node_id '{claimed_node_id}'"
            ),
        }
    }
}

impl std::error::Error for PeerCertError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterPeerIdentityPolicy {
    pub require_client_cert: bool,
    pub allowed_identities: Vec<String>,
}

impl Default for ClusterPeerIdentityPolicy {
    fn default() -> Self {
        Self::strict()
    }
}

impl ClusterPeerIdentityPolicy {
    pub fn strict() -> Self {
        Self {
            require_client_cert: true,
            allowed_identities: Vec::new(),
        }
    }

    pub fn with_allowed_identities(mut self, identities: impl IntoIterator<Item = String>) -> Self {
        self.allowed_identities = identities
            .into_iter()
            .map(|entry| entry.trim().to_string())
            .filter(|entry| !entry.is_empty())
            .collect();
        self
    }

    pub fn from_env() -> Result<Self, String> {
        Self::from_lookup(read_env_trimmed)
    }

    pub fn from_lookup<F>(lookup: F) -> Result<Self, String>
    where
        F: Fn(&str) -> Result<Option<String>, String>,
    {
        let require_client_cert = match lookup(CLUSTER_REQUIRE_PEER_CERT_ENV)? {
            None => true,
            Some(raw) => match raw.to_ascii_lowercase().as_str() {
                "1" | "true" | "yes" | "on" => true,
                "0" | "false" | "no" | "off" => false,
                _ => {
                    return Err(format!(
                        "{CLUSTER_REQUIRE_PEER_CERT_ENV} must be a boolean, got '{raw}'"
                    ));
                }
            },
        };
        let allowed_identities = lookup(CLUSTER_ALLOWED_PEER_IDENTITIES_ENV)?
            .map(|raw| {
                raw.split(',')
                    .map(str::trim)
                    .filter(|entry| !entry.is_empty())
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default();
        Ok(Self {
            require_client_cert,
            allowed_identities,
        })
    }

    pub fn verify_peer_cert(
        &self,
        cert_der: Option<&[u8]>,
        claimed_node_id: &str,
    ) -> Result<Option<PeerCertMatch>, PeerCertError> {
        let Some(cert_der) = cert_der else {
            if self.require_client_cert {
                return Err(PeerCertError::MissingCertificate);
            }
            return Ok(None);
        };
        let allowlist =
            (!self.allowed_identities.is_empty()).then_some(self.allowed_identities.as_slice());
        verify_peer_cert_matches_node_id(cert_der, claimed_node_id, allowlist).map(Some)
    }

    pub fn verify_peer_certificate_der(
        &self,
        cert: Option<&CertificateDer<'_>>,
        claimed_node_id: &str,
    ) -> Result<Option<PeerCertMatch>, PeerCertError> {
        self.verify_peer_cert(cert.map(AsRef::as_ref), claimed_node_id)
    }
}

pub fn verify_peer_cert_matches_node_id(
    cert_der: &[u8],
    claimed_node_id: &str,
    allowed_identities: Option<&[String]>,
) -> Result<PeerCertMatch, PeerCertError> {
    crate::bail_if!(cert_der.is_empty(), PeerCertError::EmptyCertificate);
    let claimed = claimed_node_id.trim();
    crate::bail_if!(claimed.is_empty(), PeerCertError::EmptyClaimedNodeId);
    crate::bail_if!(
        claimed.contains('*') || claimed.chars().any(|c| c.is_whitespace() || c.is_control()),
        PeerCertError::InvalidClaimedNodeId(claimed.to_string())
    );

    let cert_ref = CertificateDer::from(cert_der);
    let subject_identity = match NodeIdentity::from_peer_certificate_der(&cert_ref) {
        Ok(identity) => Some(identity),
        Err(NodeIdentityError::EmptySubject) => None,
        Err(NodeIdentityError::CertificateParse(err)) => {
            return Err(PeerCertError::MalformedCertificate(err));
        }
    };

    let (remaining, parsed) = x509_parser::parse_x509_certificate(cert_der)
        .map_err(|err| PeerCertError::MalformedCertificate(format!("{err:?}")))?;
    crate::bail_if!(
        !remaining.is_empty(),
        PeerCertError::MalformedCertificate(
            "trailing bytes after X.509 DER certificate".to_string()
        )
    );

    let candidates = extract_peer_identities(&parsed)?;
    crate::bail_if!(candidates.is_empty(), PeerCertError::MissingIdentity);
    let extracted_identities: Vec<String> = candidates
        .iter()
        .map(|(_, identity)| identity.clone())
        .collect();

    for (source, identity) in &candidates {
        if candidate_matches_node_id(*source, identity, claimed) {
            return Ok(PeerCertMatch {
                claimed_node_id: claimed.to_string(),
                matched_identity: identity.clone(),
                source: *source,
                match_kind: PeerCertMatchKind::NodeId,
                subject_identity,
                extracted_identities,
            });
        }
    }

    if let Some(allowlist) = allowed_identities {
        for pattern in allowlist {
            let trimmed_pattern = pattern.trim();
            if trimmed_pattern.is_empty() {
                continue;
            }
            for (source, identity) in &candidates {
                if candidate_matches_allowlist_pattern(*source, identity, trimmed_pattern) {
                    return Ok(PeerCertMatch {
                        claimed_node_id: claimed.to_string(),
                        matched_identity: identity.clone(),
                        source: *source,
                        match_kind: PeerCertMatchKind::AllowedIdentity(trimmed_pattern.to_string()),
                        subject_identity,
                        extracted_identities,
                    });
                }
            }
        }
    }

    Err(PeerCertError::IdentityMismatch {
        claimed_node_id: claimed.to_string(),
        cert_identities: extracted_identities,
    })
}

fn extract_peer_identities(
    parsed: &x509_parser::certificate::X509Certificate<'_>,
) -> Result<Vec<(PeerCertIdentitySource, String)>, PeerCertError> {
    let mut identities = Vec::new();
    let san_ext = parsed
        .subject_alternative_name()
        .map_err(|err| PeerCertError::MalformedCertificate(format!("invalid SAN: {err:?}")))?;
    if let Some(ext) = san_ext {
        for name in &ext.value.general_names {
            match name {
                GeneralName::DNSName(dns) => {
                    let trimmed = dns.trim();
                    if !trimmed.is_empty() {
                        identities.push((PeerCertIdentitySource::SanDns, trimmed.to_string()));
                    }
                }
                GeneralName::URI(uri) => {
                    let trimmed = uri.trim();
                    if !trimmed.is_empty() {
                        identities.push((PeerCertIdentitySource::SanUri, trimmed.to_string()));
                    }
                }
                _ => {}
            }
        }
    }
    for cn in parsed.subject().iter_common_name() {
        if let Ok(value) = cn.as_str() {
            let trimmed = value.trim();
            if !trimmed.is_empty() {
                identities.push((PeerCertIdentitySource::CommonName, trimmed.to_string()));
            }
        }
    }
    Ok(identities)
}

fn candidate_matches_node_id(
    source: PeerCertIdentitySource,
    candidate: &str,
    claimed_node_id: &str,
) -> bool {
    if is_disallowed_cert_identity(candidate) {
        return false;
    }
    match source {
        PeerCertIdentitySource::CommonName => {
            matches_exact_or_prefixed_label(candidate, claimed_node_id, false)
                || first_wildcard_free_dns_label(candidate).is_some_and(|label| {
                    matches_exact_or_prefixed_label(label, claimed_node_id, true)
                })
        }
        PeerCertIdentitySource::SanDns => {
            is_valid_wildcard_free_dns_name(candidate)
                && (matches_exact_or_prefixed_label(candidate, claimed_node_id, true)
                    || first_wildcard_free_dns_label(candidate).is_some_and(|label| {
                        matches_exact_or_prefixed_label(label, claimed_node_id, true)
                    }))
        }
        PeerCertIdentitySource::SanUri => {
            candidate == claimed_node_id
                || trusted_uri_final_segment(candidate).is_some_and(|segment| {
                    matches_exact_or_prefixed_label(segment, claimed_node_id, false)
                })
        }
    }
}

fn candidate_matches_allowlist_pattern(
    source: PeerCertIdentitySource,
    candidate: &str,
    pattern: &str,
) -> bool {
    if is_disallowed_cert_identity(candidate) {
        return false;
    }
    if let Some(prefix) = pattern.strip_suffix('*') {
        // Fail-closed: bare "*" or patterns containing additional wildcards are refused.
        if prefix.is_empty() || prefix.contains('*') {
            return false;
        }
        return match source {
            PeerCertIdentitySource::CommonName => {
                matches_prefix_label(candidate, prefix, false)
                    || first_wildcard_free_dns_label(candidate)
                        .is_some_and(|label| matches_prefix_label(label, prefix, true))
            }
            PeerCertIdentitySource::SanDns => {
                is_valid_wildcard_free_dns_name(candidate)
                    && (matches_prefix_label(candidate, prefix, true)
                        || first_wildcard_free_dns_label(candidate)
                            .is_some_and(|label| matches_prefix_label(label, prefix, true)))
            }
            PeerCertIdentitySource::SanUri => {
                if prefix.starts_with("spiffe://") || prefix.starts_with("reddb://") {
                    trusted_uri_final_segment(candidate).is_some()
                        && candidate.len() > prefix.len()
                        && candidate.starts_with(prefix)
                } else {
                    trusted_uri_final_segment(candidate)
                        .is_some_and(|segment| matches_prefix_label(segment, prefix, false))
                }
            }
        };
    }
    if pattern.contains('*') {
        return false;
    }
    candidate_matches_node_id(source, candidate, pattern)
}

fn is_disallowed_cert_identity(candidate: &str) -> bool {
    candidate.is_empty()
        || candidate.contains('*')
        || candidate
            .chars()
            .any(|c| c.is_whitespace() || c.is_control())
}

fn matches_exact_or_prefixed_label(
    label: &str,
    target: &str,
    ascii_case_insensitive: bool,
) -> bool {
    let eq = |a: &str, b: &str| {
        if ascii_case_insensitive {
            a.eq_ignore_ascii_case(b)
        } else {
            a == b
        }
    };
    if eq(label, target) {
        return true;
    }
    if let (Some(head), Some(rest)) = (
        label.get(..NODE_ID_PREFIX.len()),
        label.get(NODE_ID_PREFIX.len()..),
    ) {
        if !rest.is_empty() && eq(head, NODE_ID_PREFIX) {
            return eq(rest, target);
        }
    }
    false
}

fn matches_prefix_label(label: &str, prefix: &str, ascii_case_insensitive: bool) -> bool {
    if label.len() <= prefix.len() {
        return false;
    }
    let Some(head) = label.get(..prefix.len()) else {
        return false;
    };
    if ascii_case_insensitive {
        head.eq_ignore_ascii_case(prefix)
    } else {
        head == prefix
    }
}

fn is_valid_wildcard_free_dns_name(candidate: &str) -> bool {
    if is_disallowed_cert_identity(candidate) {
        return false;
    }
    let mut saw_label = false;
    for label in candidate.split('.') {
        saw_label = true;
        if label.is_empty()
            || label.len() > 63
            || label.starts_with('-')
            || label.ends_with('-')
            || !label
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        {
            return false;
        }
    }
    saw_label
}

fn first_wildcard_free_dns_label(candidate: &str) -> Option<&str> {
    if !candidate.contains('.') || !is_valid_wildcard_free_dns_name(candidate) {
        return None;
    }
    candidate
        .split('.')
        .next()
        .filter(|label| !label.is_empty())
}

fn trusted_uri_final_segment(uri: &str) -> Option<&str> {
    if is_disallowed_cert_identity(uri) {
        return None;
    }
    let rest = uri
        .strip_prefix("spiffe://")
        .or_else(|| uri.strip_prefix("reddb://"))?;
    if rest.contains('?') || rest.contains('#') || rest.contains('\\') {
        return None;
    }
    let (authority, path) = rest.split_once('/')?;
    if authority.is_empty() || path.is_empty() {
        return None;
    }
    let mut last = None;
    for segment in path.split('/') {
        if segment.is_empty() || segment == "." || segment == ".." {
            return None;
        }
        last = Some(segment);
    }
    last
}

fn read_env_trimmed(name: &str) -> Result<Option<String>, String> {
    match std::env::var(name) {
        Ok(value) => {
            let trimmed = value.trim();
            if trimmed.is_empty() {
                Ok(None)
            } else {
                Ok(Some(trimmed.to_string()))
            }
        }
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(std::env::VarError::NotUnicode(_)) => Err(format!("{name} must be valid UTF-8")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::tls::ReloadableCertResolver;
    use std::collections::HashMap;
    use std::sync::atomic::AtomicUsize;

    fn generate_self_signed_pem_pair(cn: &str, dns_sans: &[&str]) -> (String, String, Vec<u8>) {
        let mut params = rcgen::CertificateParams::new(Vec::new()).expect("rcgen params");
        params.distinguished_name = rcgen::DistinguishedName::new();
        params.distinguished_name.push(
            rcgen::DnType::CommonName,
            rcgen::DnValue::Utf8String(cn.to_string()),
        );
        for dns in dns_sans {
            params.subject_alt_names.push(rcgen::SanType::DnsName(
                (*dns).try_into().expect("valid IA5 DNS SAN"),
            ));
        }
        let key_pair = rcgen::KeyPair::generate().expect("generate key");
        let cert = params.self_signed(&key_pair).expect("self-sign cert");
        (
            cert.pem(),
            key_pair.serialize_pem(),
            cert.der().as_ref().to_vec(),
        )
    }

    fn cert_der_with_identities(cn: Option<&str>, dns_sans: &[&str], uri_sans: &[&str]) -> Vec<u8> {
        let mut params = rcgen::CertificateParams::new(Vec::new()).expect("rcgen params");
        params.distinguished_name = rcgen::DistinguishedName::new();
        if let Some(cn) = cn {
            params.distinguished_name.push(
                rcgen::DnType::CommonName,
                rcgen::DnValue::Utf8String(cn.to_string()),
            );
        }
        for dns in dns_sans {
            params.subject_alt_names.push(rcgen::SanType::DnsName(
                (*dns).try_into().expect("valid IA5 DNS SAN"),
            ));
        }
        for uri in uri_sans {
            params.subject_alt_names.push(rcgen::SanType::URI(
                (*uri).try_into().expect("valid IA5 URI SAN"),
            ));
        }
        let key_pair = rcgen::KeyPair::generate().expect("generate key");
        params
            .self_signed(&key_pair)
            .expect("self-sign cert")
            .der()
            .as_ref()
            .to_vec()
    }

    fn map_lookup(entries: &[(&str, &str)]) -> impl Fn(&str) -> Result<Option<String>, String> {
        let map: HashMap<String, String> = entries
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect();
        move |key| {
            Ok(map
                .get(key)
                .map(|v| v.trim())
                .filter(|v| !v.is_empty())
                .map(str::to_string))
        }
    }

    #[test]
    fn grpc_client_tls_files_from_lookup_supports_explicit_and_fallback_and_fails_closed() {
        assert_eq!(
            GrpcClientTlsFiles::from_lookup(map_lookup(&[])).expect("empty env"),
            None
        );

        let explicit = GrpcClientTlsFiles::from_lookup(map_lookup(&[
            (GRPC_CLIENT_CA_ENV, "/etc/tls/ca.pem"),
            (GRPC_CLIENT_CERT_ENV, "/etc/tls/client.pem"),
            (GRPC_CLIENT_KEY_ENV, "/etc/tls/client.key"),
            (GRPC_CLIENT_DOMAIN_ENV, "cluster.reddb.internal"),
        ]))
        .expect("explicit vars")
        .expect("some");
        assert_eq!(explicit.ca_cert_path, PathBuf::from("/etc/tls/ca.pem"));
        assert_eq!(
            explicit.client_cert_path,
            Some(PathBuf::from("/etc/tls/client.pem"))
        );
        assert_eq!(
            explicit.client_key_path,
            Some(PathBuf::from("/etc/tls/client.key"))
        );
        assert_eq!(
            explicit.domain_name.as_deref(),
            Some("cluster.reddb.internal")
        );

        let fallback = GrpcClientTlsFiles::from_lookup(map_lookup(&[
            (GRPC_CLIENT_CA_FALLBACK_ENV, "/etc/tls/server-ca.pem"),
            (GRPC_CLIENT_CERT_FALLBACK_ENV, "/etc/tls/server.pem"),
            (GRPC_CLIENT_KEY_FALLBACK_ENV, "/etc/tls/server.key"),
        ]))
        .expect("fallback vars")
        .expect("some");
        assert_eq!(
            fallback.ca_cert_path,
            PathBuf::from("/etc/tls/server-ca.pem")
        );
        assert_eq!(
            fallback.client_cert_path,
            Some(PathBuf::from("/etc/tls/server.pem"))
        );
        assert_eq!(
            fallback.client_key_path,
            Some(PathBuf::from("/etc/tls/server.key"))
        );
        assert_eq!(fallback.domain_name, None);

        // Cert without key -> fail closed.
        let cert_only = GrpcClientTlsFiles::from_lookup(map_lookup(&[
            (GRPC_CLIENT_CA_ENV, "/etc/tls/ca.pem"),
            (GRPC_CLIENT_CERT_ENV, "/etc/tls/client.pem"),
        ]))
        .expect_err("cert without key must fail");
        assert!(cert_only.contains("private key"), "{cert_only}");

        // Key without cert -> fail closed.
        let key_only = GrpcClientTlsFiles::from_lookup(map_lookup(&[
            (GRPC_CLIENT_CA_ENV, "/etc/tls/ca.pem"),
            (GRPC_CLIENT_KEY_ENV, "/etc/tls/client.key"),
        ]))
        .expect_err("key without cert must fail");
        assert!(key_only.contains("certificate"), "{key_only}");

        // Client cert without CA -> fail closed.
        let no_ca = GrpcClientTlsFiles::from_lookup(map_lookup(&[(
            GRPC_CLIENT_CERT_ENV,
            "/etc/tls/client.pem",
        )]))
        .expect_err("client cert without CA must fail");
        assert!(no_ca.contains(GRPC_CLIENT_CA_ENV), "{no_ca}");
    }

    #[test]
    fn grpc_client_tls_files_from_env_reads_process_environment() {
        if crate::ran_with_test_env(&[
            (GRPC_CLIENT_CA_ENV, "/tmp/reddb-test-ca.pem"),
            (GRPC_CLIENT_CERT_ENV, "/tmp/reddb-test-client.pem"),
            (GRPC_CLIENT_KEY_ENV, "/tmp/reddb-test-client.key"),
            (GRPC_CLIENT_DOMAIN_ENV, "peer.reddb.local"),
        ]) {
            return;
        }
        let parsed = GrpcClientTlsFiles::from_env()
            .expect("from_env succeeds")
            .expect("configured");
        assert_eq!(parsed.ca_cert_path, PathBuf::from("/tmp/reddb-test-ca.pem"));
        assert_eq!(
            parsed.client_cert_path,
            Some(PathBuf::from("/tmp/reddb-test-client.pem"))
        );
        assert_eq!(
            parsed.client_key_path,
            Some(PathBuf::from("/tmp/reddb-test-client.key"))
        );
        assert_eq!(parsed.domain_name.as_deref(), Some("peer.reddb.local"));
    }

    #[test]
    fn reloadable_grpc_client_tls_loads_reloads_and_preserves_on_corruption() {
        let dir = tempfile::tempdir().expect("tempdir");
        let ca_path = dir.path().join("ca.pem");
        let cert_path = dir.path().join("client.pem");
        let key_path = dir.path().join("client.key");

        let (ca1_pem, _, _) = generate_self_signed_pem_pair("reddb-ca-1", &["ca1.local"]);
        let (cert1_pem, key1_pem, _) = generate_self_signed_pem_pair("node-1", &["node-1.local"]);
        std::fs::write(&ca_path, &ca1_pem).expect("write ca1");
        std::fs::write(&cert_path, &cert1_pem).expect("write cert1");
        std::fs::write(&key_path, &key1_pem).expect("write key1");

        let files = GrpcClientTlsFiles {
            ca_cert_path: ca_path.clone(),
            client_cert_path: Some(cert_path.clone()),
            client_key_path: Some(key_path.clone()),
            domain_name: Some("node-1.local".to_string()),
        };
        let tls = ReloadableGrpcClientTls::load(files).expect("initial load");
        assert_eq!(tls.generation(), 1);
        assert_eq!(tls.reload_failures_total(), 0);
        let initial_ca_fp = tls.active_ca_fingerprint();
        let initial_client_fp = tls
            .active_client_cert_fingerprint()
            .expect("client fingerprint present");

        // Rotate to a new valid CA + client identity.
        let (ca2_pem, _, _) = generate_self_signed_pem_pair("reddb-ca-2", &["ca2.local"]);
        let (cert2_pem, key2_pem, _) = generate_self_signed_pem_pair("node-1", &["node-1.local"]);
        std::fs::write(&ca_path, &ca2_pem).expect("write ca2");
        std::fs::write(&cert_path, &cert2_pem).expect("write cert2");
        std::fs::write(&key_path, &key2_pem).expect("write key2");

        let gen = tls.reload().expect("valid reload");
        assert_eq!(gen, 2);
        assert_eq!(tls.generation(), 2);
        assert_eq!(tls.reload_failures_total(), 0);
        let rotated_ca_fp = tls.active_ca_fingerprint();
        let rotated_client_fp = tls
            .active_client_cert_fingerprint()
            .expect("rotated client fingerprint");
        assert_ne!(rotated_ca_fp, initial_ca_fp);
        assert_ne!(rotated_client_fp, initial_client_fp);

        // Mismatched cert/key pair must fail closed and preserve generation 2.
        std::fs::write(&cert_path, &cert1_pem).expect("write mismatched cert1 with key2");
        let mismatch_err = tls.reload().expect_err("mismatched key pair must fail");
        assert!(
            mismatch_err.contains("validate gRPC client cert/key pair"),
            "{mismatch_err}"
        );
        assert_eq!(tls.generation(), 2);
        assert_eq!(tls.reload_failures_total(), 1);
        assert_eq!(tls.active_ca_fingerprint(), rotated_ca_fp);
        assert_eq!(
            tls.active_client_cert_fingerprint().as_deref(),
            Some(rotated_client_fp.as_str())
        );

        // Corrupted PEM must fail closed and preserve generation 2.
        std::fs::write(&ca_path, b"not-a-pem").expect("corrupt ca");
        let corrupt_err = tls.reload().expect_err("corrupted CA PEM must fail");
        assert!(corrupt_err.contains("no certificates"), "{corrupt_err}");
        assert_eq!(tls.generation(), 2);
        assert_eq!(tls.reload_failures_total(), 2);
        assert_eq!(tls.active_ca_fingerprint(), rotated_ca_fp);
        assert_eq!(
            tls.active_client_cert_fingerprint().as_deref(),
            Some(rotated_client_fp.as_str())
        );
    }

    #[test]
    fn tls_reload_crash_corrupted_pem_preserves_active_identity() {
        let dir = tempfile::tempdir().expect("tempdir");
        let ca_path = dir.path().join("ca.pem");
        let cert_path = dir.path().join("node.pem");
        let key_path = dir.path().join("node.key");

        let (ca1_pem, _, _) = generate_self_signed_pem_pair("cluster-ca-1", &["ca.local"]);
        let (cert1_pem, key1_pem, cert1_der) =
            generate_self_signed_pem_pair("node-a", &["node-a.reddb.internal"]);
        std::fs::write(&ca_path, &ca1_pem).expect("write ca1");
        std::fs::write(&cert_path, &cert1_pem).expect("write cert1");
        std::fs::write(&key_path, &key1_pem).expect("write key1");

        let resolver = Arc::new(
            ReloadableCertResolver::from_files(&cert_path, &key_path)
                .expect("initial server resolver"),
        );
        let client_tls = Arc::new(
            ReloadableGrpcClientTls::load(GrpcClientTlsFiles {
                ca_cert_path: ca_path.clone(),
                client_cert_path: Some(cert_path.clone()),
                client_key_path: Some(key_path.clone()),
                domain_name: None,
            })
            .expect("initial client tls"),
        );
        let initial_client_fp = client_tls
            .active_client_cert_fingerprint()
            .expect("client cert fp");

        let registry = Arc::new(TlsReloadRegistry::new());
        let resolver_ref = Arc::clone(&resolver);
        let _server_guard =
            registry.register("http-server", move || resolver_ref.reload().map(|_| ()));
        let client_ref = Arc::clone(&client_tls);
        let _client_guard =
            registry.register("grpc-client", move || client_ref.reload().map(|_| ()));

        // Simulate crash mid-rotation: truncated/corrupted cert & key PEM on disk.
        let truncated_cert = &cert1_pem.as_bytes()[..cert1_pem.len() / 2];
        std::fs::write(&cert_path, truncated_cert).expect("write truncated cert");
        std::fs::write(&key_path, b"-----BEGIN PRIVATE KEY-----\ntruncated").expect("truncate key");

        let crash_report = registry.trigger_reload();
        assert!(!crash_report.is_ok());
        assert!(crash_report.succeeded.is_empty());
        assert_eq!(crash_report.failed.len(), 2);

        // Both server resolver and outbound client TLS must keep exact active cert1 identity.
        assert_eq!(resolver.generation(), 1);
        assert_eq!(resolver.reload_failures_total(), 1);
        assert_eq!(
            resolver.current_cert_key().cert[0].as_ref(),
            cert1_der.as_slice()
        );
        assert_eq!(client_tls.generation(), 1);
        assert_eq!(client_tls.reload_failures_total(), 1);
        assert_eq!(
            client_tls.active_client_cert_fingerprint().as_deref(),
            Some(initial_client_fp.as_str())
        );

        // Recovery after full atomic cert replacement succeeds cleanly.
        let (cert2_pem, key2_pem, cert2_der) =
            generate_self_signed_pem_pair("node-a", &["node-a.reddb.internal"]);
        std::fs::write(&cert_path, &cert2_pem).expect("write cert2");
        std::fs::write(&key_path, &key2_pem).expect("write key2");

        let recovery_report = registry.trigger_reload();
        assert!(recovery_report.is_ok(), "{recovery_report:?}");
        assert_eq!(
            recovery_report.succeeded,
            vec!["http-server", "grpc-client"]
        );
        assert_eq!(resolver.generation(), 2);
        assert_eq!(
            resolver.current_cert_key().cert[0].as_ref(),
            cert2_der.as_slice()
        );
        assert_eq!(client_tls.generation(), 2);
        assert_ne!(
            client_tls.active_client_cert_fingerprint().as_deref(),
            Some(initial_client_fp.as_str())
        );
    }

    #[test]
    fn tls_reload_registry_isolates_partial_failures_and_unregisters_on_drop() {
        let registry = Arc::new(TlsReloadRegistry::new());
        let ok_calls = Arc::new(AtomicUsize::new(0));
        let ok_calls_hook = Arc::clone(&ok_calls);

        let guard_fail = registry.register("broken-listener", || {
            Err("simulated unreadable pem".to_string())
        });
        let registry_for_reentrancy = Arc::clone(&registry);
        let guard_ok = registry.register("healthy-listener", move || {
            // Must not deadlock when reading registry state inside callback.
            assert_eq!(registry_for_reentrancy.hook_count(), 2);
            ok_calls_hook.fetch_add(1, Ordering::Relaxed);
            Ok(())
        });

        assert_eq!(registry.hook_count(), 2);
        assert_eq!(guard_fail.name(), "broken-listener");
        assert_eq!(guard_ok.name(), "healthy-listener");

        let report1 = registry.trigger_reload();
        assert_eq!(report1.generation, 1);
        assert!(!report1.is_ok());
        assert_eq!(report1.total_hooks(), 2);
        assert_eq!(report1.succeeded, vec!["healthy-listener"]);
        assert_eq!(
            report1.failed,
            vec![(
                "broken-listener".to_string(),
                "simulated unreadable pem".to_string()
            )]
        );
        assert_eq!(ok_calls.load(Ordering::Relaxed), 1);

        // Dropping failing hook cleanly unregisters it; remaining hook still runs.
        drop(guard_fail);
        assert_eq!(registry.hook_count(), 1);
        drop(guard_ok);
        assert_eq!(registry.hook_count(), 0);

        let calls_after = Arc::new(AtomicUsize::new(0));
        let calls_after_hook = Arc::clone(&calls_after);
        let _guard_solo = registry.register("solo-listener", move || {
            calls_after_hook.fetch_add(1, Ordering::Relaxed);
            Ok(())
        });
        let report2 = registry.trigger_reload();
        assert_eq!(report2.generation, 2);
        assert!(report2.is_ok());
        assert_eq!(report2.succeeded, vec!["solo-listener"]);
        assert_eq!(calls_after.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn verify_peer_cert_matches_node_id_accepts_cn_dns_uri_and_prefixed_identities() {
        let cn_exact = cert_der_with_identities(Some("node-1"), &[], &[]);
        let matched = verify_peer_cert_matches_node_id(&cn_exact, "node-1", None)
            .expect("exact CN should match");
        assert_eq!(matched.source, PeerCertIdentitySource::CommonName);
        assert_eq!(matched.match_kind, PeerCertMatchKind::NodeId);
        assert_eq!(
            matched.subject_identity.as_ref().map(NodeIdentity::as_str),
            Some("CN=node-1")
        );

        let cn_prefixed = cert_der_with_identities(Some("reddb-node-node-1"), &[], &[]);
        let matched = verify_peer_cert_matches_node_id(&cn_prefixed, "node-1", None)
            .expect("prefixed CN should match");
        assert_eq!(matched.source, PeerCertIdentitySource::CommonName);

        let dns_fqdn = cert_der_with_identities(
            Some("other-cn"),
            &["node-2.reddb-headless.default.svc.cluster.local"],
            &[],
        );
        let matched = verify_peer_cert_matches_node_id(&dns_fqdn, "node-2", None)
            .expect("leftmost DNS SAN label should match");
        assert_eq!(matched.source, PeerCertIdentitySource::SanDns);
        assert_eq!(
            matched.matched_identity,
            "node-2.reddb-headless.default.svc.cluster.local"
        );

        let dns_prefixed = cert_der_with_identities(None, &["reddb-node-node-2.internal"], &[]);
        let matched = verify_peer_cert_matches_node_id(&dns_prefixed, "node-2", None)
            .expect("prefixed DNS SAN should match even with empty Subject DN");
        assert_eq!(matched.source, PeerCertIdentitySource::SanDns);
        assert_eq!(matched.subject_identity, None);

        let spiffe_uri = cert_der_with_identities(
            Some("workload"),
            &[],
            &["spiffe://cluster.local/ns/reddb/sa/node-3"],
        );
        let matched = verify_peer_cert_matches_node_id(&spiffe_uri, "node-3", None)
            .expect("SPIFFE URI SAN should match");
        assert_eq!(matched.source, PeerCertIdentitySource::SanUri);

        let reddb_uri =
            cert_der_with_identities(None, &[], &["reddb://prod-cluster/reddb-node-node-4"]);
        let matched = verify_peer_cert_matches_node_id(&reddb_uri, "node-4", None)
            .expect("reddb:// URI SAN should match");
        assert_eq!(matched.source, PeerCertIdentitySource::SanUri);
    }

    #[test]
    fn verify_peer_cert_matches_node_id_accepts_router_allowlist_and_rejects_wildcards() {
        let router_cert = cert_der_with_identities(
            Some("router-us-east-1"),
            &["router-us-east-1.reddb.svc.cluster.local"],
            &[],
        );
        let allowlist = vec!["router-*".to_string()];

        let matched =
            verify_peer_cert_matches_node_id(&router_cert, "stateless-router", Some(&allowlist))
                .expect("router allowlist should accept router-*");
        assert_eq!(
            matched.match_kind,
            PeerCertMatchKind::AllowedIdentity("router-*".to_string())
        );

        // Unlisted peer must still be rejected fail-closed.
        let rogue_cert = cert_der_with_identities(Some("rogue-node"), &["rogue.local"], &[]);
        assert!(matches!(
            verify_peer_cert_matches_node_id(&rogue_cert, "node-1", Some(&allowlist)),
            Err(PeerCertError::IdentityMismatch { .. })
        ));

        // Bare "*" allowlist must never match (fail-closed).
        let bare_wildcard_allowlist = vec!["*".to_string()];
        assert!(matches!(
            verify_peer_cert_matches_node_id(&rogue_cert, "node-1", Some(&bare_wildcard_allowlist)),
            Err(PeerCertError::IdentityMismatch { .. })
        ));

        // Wildcard cert must ALWAYS be rejected, even when allowlist is present.
        let wildcard_cert = cert_der_with_identities(Some("router-*"), &["*.reddb.internal"], &[]);
        assert!(matches!(
            verify_peer_cert_matches_node_id(&wildcard_cert, "router-1", Some(&allowlist)),
            Err(PeerCertError::IdentityMismatch { .. })
        ));
    }

    #[test]
    fn verify_peer_cert_matches_node_id_rejects_mismatched_spoofed_and_malformed_der() {
        assert_eq!(
            verify_peer_cert_matches_node_id(&[], "node-1", None),
            Err(PeerCertError::EmptyCertificate)
        );
        assert!(matches!(
            verify_peer_cert_matches_node_id(b"not-valid-der", "node-1", None),
            Err(PeerCertError::MalformedCertificate(_))
        ));

        let valid_der = cert_der_with_identities(Some("node-1"), &[], &[]);
        assert_eq!(
            verify_peer_cert_matches_node_id(&valid_der, "   ", None),
            Err(PeerCertError::EmptyClaimedNodeId)
        );
        assert!(matches!(
            verify_peer_cert_matches_node_id(&valid_der, "node-*", None),
            Err(PeerCertError::InvalidClaimedNodeId(_))
        ));

        // Trailing bytes after valid DER must fail closed.
        let mut smuggled = valid_der.clone();
        smuggled.extend_from_slice(b"junk");
        assert!(matches!(
            verify_peer_cert_matches_node_id(&smuggled, "node-1", None),
            Err(PeerCertError::MalformedCertificate(_))
        ));

        // Mismatched node ID, non-leftmost DNS spoof, prefix spoof, untrusted URI scheme.
        assert!(matches!(
            verify_peer_cert_matches_node_id(&valid_der, "node-2", None),
            Err(PeerCertError::IdentityMismatch { .. })
        ));
        let non_leftmost_dns =
            cert_der_with_identities(None, &["evil.node-1.svc.cluster.local"], &[]);
        assert!(matches!(
            verify_peer_cert_matches_node_id(&non_leftmost_dns, "node-1", None),
            Err(PeerCertError::IdentityMismatch { .. })
        ));
        let prefix_spoof_dns =
            cert_der_with_identities(None, &["node-1-evil.svc.cluster.local"], &[]);
        assert!(matches!(
            verify_peer_cert_matches_node_id(&prefix_spoof_dns, "node-1", None),
            Err(PeerCertError::IdentityMismatch { .. })
        ));
        let untrusted_uri = cert_der_with_identities(None, &[], &["https://evil.example/node-1"]);
        assert!(matches!(
            verify_peer_cert_matches_node_id(&untrusted_uri, "node-1", None),
            Err(PeerCertError::IdentityMismatch { .. })
        ));

        // Certificate with neither CN nor DNS/URI SAN fails closed with MissingIdentity.
        let empty_identity_cert = cert_der_with_identities(None, &[], &[]);
        assert_eq!(
            verify_peer_cert_matches_node_id(&empty_identity_cert, "node-1", None),
            Err(PeerCertError::MissingIdentity)
        );
    }

    #[test]
    fn cluster_peer_identity_policy_fails_closed_without_client_cert() {
        let strict = ClusterPeerIdentityPolicy::strict();
        assert_eq!(
            strict.verify_peer_cert(None, "node-1"),
            Err(PeerCertError::MissingCertificate)
        );

        let policy = ClusterPeerIdentityPolicy::from_lookup(map_lookup(&[
            (CLUSTER_REQUIRE_PEER_CERT_ENV, "true"),
            (CLUSTER_ALLOWED_PEER_IDENTITIES_ENV, "router-*, witness-1"),
        ]))
        .expect("parse policy");
        assert!(policy.require_client_cert);
        assert_eq!(policy.allowed_identities, vec!["router-*", "witness-1"]);

        let router_der = cert_der_with_identities(Some("router-9"), &[], &[]);
        let cert = CertificateDer::from(router_der.as_slice());
        let matched = policy
            .verify_peer_certificate_der(Some(&cert), "router-pool")
            .expect("router matches allowlist")
            .expect("some match");
        assert_eq!(matched.matched_identity, "router-9");
    }
}
