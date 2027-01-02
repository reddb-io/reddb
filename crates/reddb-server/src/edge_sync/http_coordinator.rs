use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::io::Read;
use std::sync::Arc;
use std::time::Duration;

use ::serde_json::{Map as SerdeMap, Value as SerdeValue};
use ed25519_dalek::VerifyingKey;
use reddb_types::encoding::hex;
use reddb_wire::edge_sync::{
    CustodyReceipt, CustodyTier, EdgeSyncError, GapRange, RelayEnvelope, RelayStatus,
    StreamIdentity, StreamStatus, SyncBatch, EDGE_BATCH_RECORDS_MAX,
};

use crate::edge_sync::custody::{validate_edge_identifier, CustodyAuthority, CustodyTrustPolicy};
use crate::edge_sync::durable_store::RedDbEdgeStore;
use crate::edge_sync::receiver::{
    CommitBatchOutcome, EdgeReceiver, EdgeReceiverError, EdgeStreamStore,
};
use crate::edge_sync::uploader::{EdgeUploadError, MeshPeerRelay};
use crate::runtime::RedDBRuntime;

pub const DEFAULT_EDGE_GATEWAY_MIN_QUORUM: usize = 2;

pub const DEFAULT_EDGE_HTTP_TIMEOUT_MS: u64 = 3_000;

pub const EDGE_HTTP_TIMEOUT_MS_MIN: u64 = 100;

pub const EDGE_HTTP_TIMEOUT_MS_MAX: u64 = 60_000;

pub const DEFAULT_EDGE_RELAY_MAX_BUFFERED: usize = 256;

pub const DEFAULT_EDGE_DRAIN_BATCH_RECORDS: usize = 256;

const EDGE_HTTP_RESPONSE_BYTES_MAX: u64 = 4 * 1024 * 1024;
const DEFAULT_GATEWAY_AUTHORITY_ID: &str = "gateway-reddb";
const DEFAULT_RELAY_PEER_ID: &str = "edge-relay";

const _: () = {
    assert!(DEFAULT_EDGE_GATEWAY_MIN_QUORUM >= 2);
    assert!(EDGE_HTTP_TIMEOUT_MS_MIN <= DEFAULT_EDGE_HTTP_TIMEOUT_MS);
    assert!(DEFAULT_EDGE_HTTP_TIMEOUT_MS <= EDGE_HTTP_TIMEOUT_MS_MAX);
    assert!(DEFAULT_EDGE_RELAY_MAX_BUFFERED >= 1);
    assert!(DEFAULT_EDGE_DRAIN_BATCH_RECORDS >= 1);
    assert!(DEFAULT_EDGE_DRAIN_BATCH_RECORDS <= EDGE_BATCH_RECORDS_MAX);
    assert!(EDGE_HTTP_RESPONSE_BYTES_MAX == 4 * 1024 * 1024);
};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum EdgeNodeRole {
    #[default]
    Cloud,
    ReplicatedCloud,
    RedundantGateway,
    PeerRelay,
}

impl EdgeNodeRole {
    pub fn parse_env(raw: &str) -> Result<Self, String> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "cloud" => Ok(Self::Cloud),
            "replicated_cloud" => Ok(Self::ReplicatedCloud),
            "redundant_gateway" | "gateway" => Ok(Self::RedundantGateway),
            "relay" | "peer_relay" => Ok(Self::PeerRelay),
            other => Err(format!(
                "unknown REDDB_EDGE_CUSTODY_TIER `{other}` (expected `cloud`, `replicated_cloud`, \
                 `redundant_gateway`, `gateway`, `relay`, or `peer_relay`)"
            )),
        }
    }
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Cloud => "cloud",
            Self::ReplicatedCloud => "replicated_cloud",
            Self::RedundantGateway => "redundant_gateway",
            Self::PeerRelay => "peer_relay",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EdgeSyncServerConfig {
    pub role: EdgeNodeRole,
    pub authority_id: Option<String>,
    pub gateway_peers: Vec<String>,
    pub gateway_min_quorum: usize,
    pub upstream_url: Option<String>,
    pub upstream_cloud_keys: BTreeMap<String, VerifyingKey>,
    pub peer_token: Option<String>,
    pub upstream_token: Option<String>,
    pub http_timeout_ms: u64,
    pub relay_max_buffered: usize,
}

impl Default for EdgeSyncServerConfig {
    fn default() -> Self {
        Self {
            role: EdgeNodeRole::Cloud,
            authority_id: None,
            gateway_peers: Vec::new(),
            gateway_min_quorum: DEFAULT_EDGE_GATEWAY_MIN_QUORUM,
            upstream_url: None,
            upstream_cloud_keys: BTreeMap::new(),
            peer_token: None,
            upstream_token: None,
            http_timeout_ms: DEFAULT_EDGE_HTTP_TIMEOUT_MS,
            relay_max_buffered: DEFAULT_EDGE_RELAY_MAX_BUFFERED,
        }
    }
}

impl EdgeSyncServerConfig {
    pub fn from_env() -> Result<Self, String> {
        Self::from_env_lookup(|name| std::env::var(name).ok())
    }
    pub(super) fn from_env_lookup<F>(lookup: F) -> Result<Self, String>
    where
        F: Fn(&str) -> Option<String>,
    {
        let role = match non_empty_env(&lookup, "REDDB_EDGE_CUSTODY_TIER") {
            Some(raw) => EdgeNodeRole::parse_env(&raw)?,
            None => EdgeNodeRole::Cloud,
        };
        let authority_id = non_empty_env(&lookup, "REDDB_EDGE_AUTHORITY_ID")
            .or_else(|| non_empty_env(&lookup, "REDDB_NODE_ID"));
        let mut gateway_peers = Vec::new();
        if let Some(raw_peers) = non_empty_env(&lookup, "REDDB_EDGE_GATEWAY_PEERS") {
            for entry in raw_peers.split(',') {
                let trimmed = entry.trim();
                if trimmed.is_empty() {
                    return Err(
                        "REDDB_EDGE_GATEWAY_PEERS contains an empty peer URL entry".to_string()
                    );
                }
                gateway_peers.push(validate_http_base_url("REDDB_EDGE_GATEWAY_PEERS", trimmed)?);
            }
        }
        let gateway_min_quorum = match non_empty_env(&lookup, "REDDB_EDGE_GATEWAY_MIN_QUORUM") {
            Some(raw) => raw.parse::<usize>().map_err(|_| {
                format!("REDDB_EDGE_GATEWAY_MIN_QUORUM `{raw}` must be a positive integer")
            })?,
            None => DEFAULT_EDGE_GATEWAY_MIN_QUORUM,
        };
        let upstream_url = match non_empty_env(&lookup, "REDDB_EDGE_UPSTREAM_URL") {
            Some(raw) => Some(validate_http_base_url("REDDB_EDGE_UPSTREAM_URL", &raw)?),
            None => None,
        };
        let upstream_cloud_keys = match non_empty_env(&lookup, "REDDB_EDGE_UPSTREAM_CLOUD_KEYS") {
            Some(raw) => parse_upstream_cloud_keys(&raw)?,
            None => BTreeMap::new(),
        };
        let peer_token = non_empty_env(&lookup, "REDDB_EDGE_PEER_TOKEN");
        let upstream_token = non_empty_env(&lookup, "REDDB_EDGE_UPSTREAM_TOKEN");
        let http_timeout_ms = match non_empty_env(&lookup, "REDDB_EDGE_HTTP_TIMEOUT_MS") {
            Some(raw) => raw.parse::<u64>().map_err(|_| {
                format!("REDDB_EDGE_HTTP_TIMEOUT_MS `{raw}` must be an unsigned integer")
            })?,
            None => DEFAULT_EDGE_HTTP_TIMEOUT_MS,
        };
        let relay_max_buffered = match non_empty_env(&lookup, "REDDB_EDGE_RELAY_MAX_BUFFERED") {
            Some(raw) => raw.parse::<usize>().map_err(|_| {
                format!("REDDB_EDGE_RELAY_MAX_BUFFERED `{raw}` must be a positive integer")
            })?,
            None => DEFAULT_EDGE_RELAY_MAX_BUFFERED,
        };
        let config = Self {
            role,
            authority_id,
            gateway_peers,
            gateway_min_quorum,
            upstream_url,
            upstream_cloud_keys,
            peer_token,
            upstream_token,
            http_timeout_ms,
            relay_max_buffered,
        };
        config.validate()?;
        Ok(config)
    }
    pub fn validate(&self) -> Result<(), String> {
        if let Some(authority_id) = &self.authority_id {
            validate_edge_identifier("authority_id", authority_id)
                .map_err(|err| format!("invalid REDDB_EDGE_AUTHORITY_ID: {err}"))?;
        }
        if !(EDGE_HTTP_TIMEOUT_MS_MIN..=EDGE_HTTP_TIMEOUT_MS_MAX).contains(&self.http_timeout_ms) {
            return Err(format!(
                "REDDB_EDGE_HTTP_TIMEOUT_MS {} must be within {}..={}",
                self.http_timeout_ms, EDGE_HTTP_TIMEOUT_MS_MIN, EDGE_HTTP_TIMEOUT_MS_MAX
            ));
        }
        if self.relay_max_buffered == 0 {
            return Err("REDDB_EDGE_RELAY_MAX_BUFFERED must be >= 1".to_string());
        }
        let mut endpoints = BTreeSet::new();
        for peer in &self.gateway_peers {
            if !endpoints.insert(validate_http_base_url("REDDB_EDGE_GATEWAY_PEERS", peer)?) {
                return Err("REDDB_EDGE_GATEWAY_PEERS must contain distinct endpoints".into());
            }
        }
        if let Some(upstream_url) = &self.upstream_url {
            let _ = validate_http_base_url("REDDB_EDGE_UPSTREAM_URL", upstream_url)?;
        }
        for key_id in self.upstream_cloud_keys.keys() {
            validate_edge_identifier("key_id", key_id)
                .map_err(|err| format!("invalid REDDB_EDGE_UPSTREAM_CLOUD_KEYS key_id: {err}"))?;
        }
        if self.role == EdgeNodeRole::ReplicatedCloud && self.upstream_url.is_some() {
            return Err("replicated_cloud is a final destination and cannot drain upstream".into());
        }
        if matches!(
            self.role,
            EdgeNodeRole::RedundantGateway | EdgeNodeRole::ReplicatedCloud
        ) {
            if self.gateway_min_quorum < 2 {
                return Err(format!(
                    "REDDB_EDGE_GATEWAY_MIN_QUORUM {} must be >= 2 for replicated custody",
                    self.gateway_min_quorum
                ));
            }
            let total_replicas = 1usize.saturating_add(self.gateway_peers.len());
            if total_replicas < self.gateway_min_quorum {
                return Err(format!(
                    "replicated custody requires at least {} replicas (1 local + {} configured \
                     peers is insufficient)",
                    self.gateway_min_quorum,
                    self.gateway_peers.len()
                ));
            }
        }
        let _ = self.build_upstream_cloud_trust()?;
        Ok(())
    }
    pub fn build_upstream_cloud_trust(&self) -> Result<Option<CustodyTrustPolicy>, String> {
        if self.upstream_cloud_keys.is_empty() {
            return Ok(None);
        }
        let mut policy = CustodyTrustPolicy::new().require_redundancy();
        for (key_id, verifying_key) in &self.upstream_cloud_keys {
            policy
                .add_cloud_key(key_id.as_str(), *verifying_key)
                .map_err(|err| format!("invalid upstream cloud key `{key_id}`: {err}"))?;
        }
        assert!(
            !policy.allow_gateway_custody(),
            "invariant: upstream cloud trust policy must forbid gateway custody"
        );
        Ok(Some(policy))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EdgeCoordinatorError {
    Receiver(EdgeReceiverError),
    Wire(EdgeSyncError),
    InvalidConfig {
        reason: String,
    },
    GatewayQuorumUnavailable {
        acked_replicas: usize,
        required_replicas: usize,
    },
    UpstreamTrustUnconfigured,
    UpstreamUnconfigured,
    UpstreamUnavailable {
        reason: String,
    },
    UpstreamReceiptInvalid {
        reason: String,
    },
    PeerFatalStatus {
        status: u16,
        code: String,
        message: String,
    },
    RelayHopLimitExceeded {
        hop_count: u8,
        max_hops: u8,
    },
    RelayBufferFull,
}

impl fmt::Display for EdgeCoordinatorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Receiver(err) => write!(f, "{err}"),
            Self::Wire(err) => write!(f, "{err}"),
            Self::InvalidConfig { reason } => {
                write!(f, "invalid edge sync configuration: {reason}")
            }
            Self::GatewayQuorumUnavailable {
                acked_replicas,
                required_replicas,
            } => write!(
                f,
                "redundant gateway quorum unavailable: {acked_replicas}/{required_replicas} \
                 durable replicas confirmed"
            ),
            Self::UpstreamTrustUnconfigured => write!(
                f,
                "gateway upstream cloud URL and pinned cloud verifying keys must both be \
                 configured before draining to cloud"
            ),
            Self::UpstreamUnconfigured => {
                write!(f, "upstream edge URL is not configured for drain")
            }
            Self::UpstreamUnavailable { reason } => {
                write!(f, "upstream edge receiver unavailable: {reason}")
            }
            Self::UpstreamReceiptInvalid { reason } => {
                write!(
                    f,
                    "upstream cloud custody receipt failed verification: {reason}"
                )
            }
            Self::PeerFatalStatus { message, .. } => write!(f, "{message}"),
            Self::RelayHopLimitExceeded {
                hop_count,
                max_hops,
            } => write!(
                f,
                "mesh peer relay hop limit exceeded: hop_count {hop_count} >= max {max_hops}"
            ),
            Self::RelayBufferFull => write!(f, "mesh peer relay buffer is full"),
        }
    }
}

impl std::error::Error for EdgeCoordinatorError {}

impl From<EdgeReceiverError> for EdgeCoordinatorError {
    fn from(err: EdgeReceiverError) -> Self {
        Self::Receiver(err)
    }
}

impl From<EdgeSyncError> for EdgeCoordinatorError {
    fn from(err: EdgeSyncError) -> Self {
        Self::Wire(err)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EdgeHttpReply {
    pub status: u16,
    pub body: Vec<u8>,
}

const MAX_TRANSPORT_EINTR_RETRIES: u8 = 64;

#[derive(Debug, Default)]
struct EintrRetryConnector {
    inner: ureq::unversioned::transport::DefaultConnector,
}

impl ureq::unversioned::transport::Connector<()> for EintrRetryConnector {
    type Out = EintrRetryTransport;
    fn connect(
        &self,
        details: &ureq::unversioned::transport::ConnectionDetails,
        chained: Option<()>,
    ) -> Result<Option<Self::Out>, ureq::Error> {
        for tries in 0..MAX_TRANSPORT_EINTR_RETRIES {
            match self.inner.connect(details, chained) {
                Ok(transport) => return Ok(transport.map(EintrRetryTransport::new)),
                Err(ureq::Error::Io(ref io_err))
                    if io_err.kind() == std::io::ErrorKind::Interrupted
                        && tries + 1 < MAX_TRANSPORT_EINTR_RETRIES =>
                {
                    continue;
                }
                Err(err) => return Err(err),
            }
        }
        Err(ureq::Error::Io(std::io::Error::new(
            std::io::ErrorKind::Interrupted,
            "TCP connect interrupted repeatedly (EINTR)",
        )))
    }
}

#[derive(Debug)]
struct EintrRetryTransport {
    inner: Box<dyn ureq::unversioned::transport::Transport>,
}

impl EintrRetryTransport {
    fn new(inner: Box<dyn ureq::unversioned::transport::Transport>) -> Self {
        Self { inner }
    }
}

impl ureq::unversioned::transport::Transport for EintrRetryTransport {
    fn buffers(&mut self) -> &mut dyn ureq::unversioned::transport::Buffers {
        self.inner.buffers()
    }
    fn transmit_output(
        &mut self,
        amount: usize,
        timeout: ureq::unversioned::transport::NextTimeout,
    ) -> Result<(), ureq::Error> {
        self.inner.transmit_output(amount, timeout)
    }
    fn await_input(
        &mut self,
        timeout: ureq::unversioned::transport::NextTimeout,
    ) -> Result<bool, ureq::Error> {
        for tries in 0..MAX_TRANSPORT_EINTR_RETRIES {
            match self.inner.await_input(timeout) {
                Ok(progress) => return Ok(progress),
                Err(ureq::Error::Io(ref io_err))
                    if io_err.kind() == std::io::ErrorKind::Interrupted
                        && tries + 1 < MAX_TRANSPORT_EINTR_RETRIES =>
                {
                    continue;
                }
                Err(err) => return Err(err),
            }
        }
        Err(ureq::Error::Io(std::io::Error::new(
            std::io::ErrorKind::Interrupted,
            "socket read interrupted repeatedly (EINTR)",
        )))
    }
    fn is_open(&mut self) -> bool {
        self.inner.is_open()
    }
    fn is_tls(&self) -> bool {
        self.inner.is_tls()
    }
}

#[derive(Clone, Debug)]
pub struct HttpEdgeClient {
    agent: ureq::Agent,
}

impl HttpEdgeClient {
    pub fn new(timeout_ms: u64) -> Self {
        Self::build(timeout_ms, None)
    }

    pub fn with_peer_ca(timeout_ms: u64, pem: &[u8]) -> Result<Self, String> {
        use ureq::tls::{parse_pem, PemItem, RootCerts, TlsConfig};

        let mut roots = Vec::new();
        let mut store = rustls::RootCertStore::empty();
        for item in parse_pem(pem) {
            let PemItem::Certificate(cert) =
                item.map_err(|e| format!("invalid peer CA PEM: {e}"))?
            else {
                return Err("peer CA bundle must contain only certificates".into());
            };
            let (rest, parsed) = x509_parser::parse_x509_certificate(cert.der())
                .map_err(|_| "invalid peer CA certificate")?;
            if !rest.is_empty() || !parsed.is_ca() {
                return Err("expected a peer CA certificate".into());
            }
            store
                .add(cert.der().into())
                .map_err(|e| format!("invalid peer trust anchor: {e}"))?;
            roots.push(cert);
        }
        if roots.is_empty() {
            return Err("peer CA bundle contains no certificates".into());
        }
        let tls = TlsConfig::builder()
            .root_certs(RootCerts::Specific(Arc::new(roots)))
            .build();
        Ok(Self::build(timeout_ms, Some(tls)))
    }

    fn build(timeout_ms: u64, peer_tls: Option<ureq::tls::TlsConfig>) -> Self {
        let clamped = timeout_ms.clamp(EDGE_HTTP_TIMEOUT_MS_MIN, EDGE_HTTP_TIMEOUT_MS_MAX);
        let timeout = Duration::from_millis(clamped);
        let builder = ureq::Agent::config_builder()
            .timeout_global(Some(timeout))
            .timeout_connect(Some(timeout))
            .timeout_send_request(Some(timeout))
            .timeout_recv_response(Some(timeout))
            .http_status_as_error(false)
            .max_redirects(0)
            .max_idle_connections(0);
        let config = match peer_tls {
            Some(tls) => builder.https_only(true).proxy(None).tls_config(tls),
            None => builder,
        };
        let agent = ureq::Agent::with_parts(
            config.build(),
            EintrRetryConnector::default(),
            ureq::unversioned::resolver::DefaultResolver::default(),
        );
        Self { agent }
    }
    pub fn get_json(
        &self,
        url: &str,
        tenant: &str,
        auth_header: Option<&str>,
    ) -> Result<EdgeHttpReply, String> {
        let mut request = self
            .agent
            .get(url)
            .header("X-RedDB-Tenant", tenant)
            .header("Connection", "close");
        if let Some(auth) = auth_header {
            request = request.header("Authorization", auth);
        }
        let mut response = request.call().map_err(|err| err.to_string())?;
        read_bounded_reply_raw(&mut response)
    }
    pub fn post_json(
        &self,
        url: &str,
        tenant: &str,
        auth_header: Option<&str>,
        body: &[u8],
    ) -> Result<EdgeHttpReply, String> {
        self.post_bounded(
            url,
            tenant,
            auth_header,
            body,
            EDGE_HTTP_RESPONSE_BYTES_MAX as usize,
        )
    }
    pub(super) fn post_bounded(
        &self,
        url: &str,
        tenant: &str,
        auth_header: Option<&str>,
        body: &[u8],
        max_bytes: usize,
    ) -> Result<EdgeHttpReply, String> {
        let mut request = self
            .agent
            .post(url)
            .header("Content-Type", "application/json")
            .header("X-RedDB-Tenant", tenant)
            .header("Connection", "close");
        if let Some(auth) = auth_header {
            request = request.header("Authorization", auth);
        }
        let mut response = request.send(body).map_err(|err| err.to_string())?;
        let status = response.status().as_u16();
        let mut reader = response.body_mut().as_reader();
        let body = read_bounded_body_retry_eintr(&mut reader, max_bytes)?;
        Ok(EdgeHttpReply { status, body })
    }
}

fn read_bounded_reply_raw(
    response: &mut ureq::http::Response<ureq::Body>,
) -> Result<EdgeHttpReply, String> {
    let status = response.status().as_u16();
    let max_bytes = usize::try_from(EDGE_HTTP_RESPONSE_BYTES_MAX)
        .map_err(|_| "edge HTTP response limit overflow".to_string())?;
    let mut reader = response.body_mut().as_reader();
    let body = read_bounded_body_retry_eintr(&mut reader, max_bytes)?;
    Ok(EdgeHttpReply { status, body })
}

fn read_bounded_body_retry_eintr<R: Read>(
    reader: &mut R,
    max_bytes: usize,
) -> Result<Vec<u8>, String> {
    let mut body = Vec::new();
    let mut buf = [0u8; 8192];
    loop {
        match reader.read(&mut buf) {
            Ok(0) => return Ok(body),
            Ok(n) => {
                let next_len = body.len().saturating_add(n);
                if next_len > max_bytes {
                    return Err(format!("HTTP response exceeded {max_bytes}-byte limit"));
                }
                body.extend_from_slice(&buf[..n]);
            }
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err.to_string()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveGatewayIngestOutcome {
    pub accepted_records: usize,
    pub deduplicated_records: usize,
    pub acked_replicas: usize,
    pub durable_replica_count: u16,
    pub contiguous_seq: u64,
    pub last_contact_ms: u64,
    pub known_gaps: Vec<GapRange>,
    pub receipt: CustodyReceipt,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveGatewayDrainOutcome {
    pub forwarded_records: usize,
    pub reclaimed_records: usize,
    pub cloud_acked_seq: u64,
    pub cloud_receipt: Option<CustodyReceipt>,
}

#[derive(Debug)]
pub struct LiveGatewayCoordinator {
    store: RedDbEdgeStore,
    authority: CustodyAuthority,
    peers: Vec<String>,
    min_quorum_replicas: usize,
    upstream_url: Option<String>,
    cloud_trust: Option<CustodyTrustPolicy>,
    peer_auth_header: Option<String>,
    upstream_auth_header: Option<String>,
    http_client: HttpEdgeClient,
}

impl LiveGatewayCoordinator {
    pub fn new(
        store: RedDbEdgeStore,
        authority: CustodyAuthority,
        config: &EdgeSyncServerConfig,
    ) -> Result<Self, EdgeCoordinatorError> {
        config
            .validate()
            .map_err(|reason| EdgeCoordinatorError::InvalidConfig { reason })?;
        if !matches!(
            (config.role, authority.custody_tier()),
            (
                EdgeNodeRole::RedundantGateway,
                CustodyTier::RedundantGateway
            ) | (EdgeNodeRole::ReplicatedCloud, CustodyTier::Cloud)
        ) {
            return Err(EdgeCoordinatorError::InvalidConfig {
                reason: "replication coordinator requires a matching custody authority".to_string(),
            });
        }
        let mut peers = Vec::with_capacity(config.gateway_peers.len());
        for peer in &config.gateway_peers {
            peers.push(
                validate_http_base_url("REDDB_EDGE_GATEWAY_PEERS", peer)
                    .map_err(|reason| EdgeCoordinatorError::InvalidConfig { reason })?,
            );
        }
        let upstream_url = match &config.upstream_url {
            Some(url) => Some(
                validate_http_base_url("REDDB_EDGE_UPSTREAM_URL", url)
                    .map_err(|reason| EdgeCoordinatorError::InvalidConfig { reason })?,
            ),
            None => None,
        };
        let cloud_trust = config
            .build_upstream_cloud_trust()
            .map_err(|reason| EdgeCoordinatorError::InvalidConfig { reason })?;
        if let Some(trust) = &cloud_trust {
            assert!(
                !trust.allow_gateway_custody(),
                "invariant: gateway upstream drain trust must forbid gateway custody"
            );
        }
        Ok(Self {
            store,
            authority,
            peers,
            min_quorum_replicas: config.gateway_min_quorum,
            upstream_url,
            cloud_trust,
            peer_auth_header: config.peer_token.as_deref().map(format_bearer_header),
            upstream_auth_header: config.upstream_token.as_deref().map(format_bearer_header),
            http_client: HttpEdgeClient::new(config.http_timeout_ms),
        })
    }
    pub const fn authority(&self) -> &CustodyAuthority {
        &self.authority
    }
    pub const fn store(&self) -> &RedDbEdgeStore {
        &self.store
    }
    pub fn commit_internal_replica(
        &self,
        caller_tenant: &str,
        batch: &SyncBatch,
        now_ms: u64,
    ) -> Result<CommitBatchOutcome, EdgeCoordinatorError> {
        batch.validate()?;
        ensure_tenant_matches(caller_tenant, &batch.stream)?;
        Ok(self
            .store
            .commit_batch(&batch.stream, &batch.records, now_ms)?)
    }
    pub fn local_status(
        &self,
        caller_tenant: &str,
        stream: &StreamIdentity,
    ) -> Result<StreamStatus, EdgeCoordinatorError> {
        stream.validate()?;
        ensure_tenant_matches(caller_tenant, stream)?;
        Ok(self.store.stream_status(stream)?)
    }
    pub fn ingest_batch(
        &self,
        caller_tenant: &str,
        batch: &SyncBatch,
        caller_auth_header: Option<&str>,
        now_ms: u64,
    ) -> Result<LiveGatewayIngestOutcome, EdgeCoordinatorError> {
        batch.validate()?;
        ensure_tenant_matches(caller_tenant, &batch.stream)?;
        self.store
            .validate_batch_against_store(&batch.stream, &batch.records, now_ms)?;
        let batch_json = ::serde_json::to_vec(&batch.to_json_value()?).map_err(|err| {
            EdgeCoordinatorError::Receiver(EdgeReceiverError::StoreUnavailable {
                reason: format!("failed to serialize gateway replication batch: {err}"),
            })
        })?;
        let auth_header = self.peer_auth_header.as_deref().or(caller_auth_header);
        let replicate_path = internal_replicate_path(&batch.stream);
        let mut peer_acked = Vec::with_capacity(self.peers.len());
        let mut identities = BTreeSet::from([self.authority.verifying_key().to_bytes()]);
        for peer in &self.peers {
            let url = format!("{peer}{replicate_path}");
            let reply =
                match self
                    .http_client
                    .post_json(&url, caller_tenant, auth_header, &batch_json)
                {
                    Ok(reply) => reply,
                    Err(_) => continue,
                };
            match reply.status {
                200 => {
                    if let Ok((key, peer_commit)) =
                        decode_commit_outcome_json(&reply.body, self.authority.custody_tier())
                    {
                        if identities.insert(key) {
                            peer_acked.push(peer_commit);
                        }
                    }
                }
                400 | 403 | 409 => return Err(peer_fatal_error(reply.status, &reply.body)),
                _ => {}
            }
        }
        let potential_replicas = 1usize.saturating_add(peer_acked.len());
        if potential_replicas < self.min_quorum_replicas {
            return Err(EdgeCoordinatorError::GatewayQuorumUnavailable {
                acked_replicas: potential_replicas,
                required_replicas: self.min_quorum_replicas,
            });
        }
        let local_commit = self
            .store
            .commit_batch(&batch.stream, &batch.records, now_ms)?;
        let local_accepted = local_commit.accepted_records;
        let local_deduplicated = local_commit.deduplicated_records;
        let mut acked = Vec::with_capacity(1 + peer_acked.len());
        acked.push(local_commit);
        acked.extend(peer_acked);
        self.finalize_quorum_receipt(
            &batch.stream,
            acked,
            local_accepted,
            local_deduplicated,
            now_ms,
        )
    }
    fn finalize_quorum_receipt(
        &self,
        stream: &StreamIdentity,
        mut acked: Vec<CommitBatchOutcome>,
        accepted_records: usize,
        deduplicated_records: usize,
        now_ms: u64,
    ) -> Result<LiveGatewayIngestOutcome, EdgeCoordinatorError> {
        if acked.len() < self.min_quorum_replicas {
            return Err(EdgeCoordinatorError::GatewayQuorumUnavailable {
                acked_replicas: acked.len(),
                required_replicas: self.min_quorum_replicas,
            });
        }
        acked.sort_by(|a, b| b.contiguous_seq.cmp(&a.contiguous_seq));
        let quorum_outcome = &acked[self.min_quorum_replicas - 1];
        let quorum_contiguous_seq = quorum_outcome.contiguous_seq;
        let known_gaps = quorum_outcome.known_gaps.clone();
        let last_contact_ms = acked
            .iter()
            .map(|outcome| outcome.last_contact_ms)
            .max()
            .unwrap_or(now_ms);
        let durable_count = acked
            .iter()
            .filter(|outcome| outcome.contiguous_seq >= quorum_contiguous_seq)
            .count();
        assert!(
            durable_count >= self.min_quorum_replicas && durable_count >= 2,
            "invariant: quorum contiguous_seq backed by at least 2 durable replicas"
        );
        let durable_replica_count =
            u16::try_from(durable_count).map_err(|_| EdgeCoordinatorError::InvalidConfig {
                reason: "durable_replica_count exceeded u16::MAX".to_string(),
            })?;
        let receipt = self
            .authority
            .sign_receipt(
                stream.clone(),
                quorum_contiguous_seq,
                durable_replica_count,
                now_ms,
            )
            .map_err(EdgeReceiverError::from)?;
        assert_eq!(
            receipt.payload.custody_tier,
            self.authority.custody_tier(),
            "invariant: coordinator signs with its configured custody authority"
        );
        Ok(LiveGatewayIngestOutcome {
            accepted_records,
            deduplicated_records,
            acked_replicas: acked.len(),
            durable_replica_count,
            contiguous_seq: quorum_contiguous_seq,
            last_contact_ms,
            known_gaps,
            receipt,
        })
    }
    pub fn quorum_status(
        &self,
        caller_tenant: &str,
        stream: &StreamIdentity,
        caller_auth_header: Option<&str>,
    ) -> Result<StreamStatus, EdgeCoordinatorError> {
        stream.validate()?;
        ensure_tenant_matches(caller_tenant, stream)?;
        let local = self.store.stream_status(stream)?;
        let auth_header = self.peer_auth_header.as_deref().or(caller_auth_header);
        let status_path = internal_status_path(stream);
        let mut statuses = Vec::with_capacity(1 + self.peers.len());
        let mut identities = BTreeSet::from([self.authority.verifying_key().to_bytes()]);
        statuses.push(local);
        for peer in &self.peers {
            let url = format!("{peer}{status_path}");
            let reply = match self.http_client.get_json(&url, caller_tenant, auth_header) {
                Ok(reply) => reply,
                Err(_) => continue,
            };
            match reply.status {
                200 => {
                    if let Ok((key, status)) = decode_stream_status_json_matching(
                        &reply.body,
                        stream,
                        self.authority.custody_tier(),
                    ) {
                        if identities.insert(key) {
                            statuses.push(status);
                        }
                    }
                }
                400 | 403 => return Err(peer_fatal_error(reply.status, &reply.body)),
                _ => {}
            }
        }
        if statuses.len() < self.min_quorum_replicas {
            return Err(EdgeCoordinatorError::GatewayQuorumUnavailable {
                acked_replicas: statuses.len(),
                required_replicas: self.min_quorum_replicas,
            });
        }
        statuses.sort_by(|a, b| b.last_contiguous_seq.cmp(&a.last_contiguous_seq));
        let quorum_status = &statuses[self.min_quorum_replicas - 1];
        let last_contact_ms = statuses
            .iter()
            .map(|status| status.last_contact_ms)
            .max()
            .unwrap_or(0);
        Ok(StreamStatus {
            stream: stream.clone(),
            last_contiguous_seq: quorum_status.last_contiguous_seq,
            last_contact_ms,
            known_gaps: quorum_status.known_gaps.clone(),
            read_only: true,
        })
    }
    pub fn drain_stream_to_cloud(
        &self,
        caller_tenant: &str,
        stream: &StreamIdentity,
        batch_records_max: usize,
        caller_auth_header: Option<&str>,
    ) -> Result<LiveGatewayDrainOutcome, EdgeCoordinatorError> {
        stream.validate()?;
        ensure_tenant_matches(caller_tenant, stream)?;
        if batch_records_max == 0 || batch_records_max > EDGE_BATCH_RECORDS_MAX {
            return Err(EdgeCoordinatorError::Wire(EdgeSyncError::BatchTooLarge {
                count: batch_records_max,
                max_records: EDGE_BATCH_RECORDS_MAX,
            }));
        }
        let (Some(upstream_url), Some(cloud_trust)) = (&self.upstream_url, &self.cloud_trust)
        else {
            return Err(EdgeCoordinatorError::UpstreamTrustUnconfigured);
        };
        assert!(
            !cloud_trust.allow_gateway_custody(),
            "invariant: gateway cloud drain trust policy forbids gateway custody"
        );
        let auth_header = self.upstream_auth_header.as_deref().or(caller_auth_header);
        let upload_url = format!("{upstream_url}{}", stream_batches_path(stream));
        let mut cursor_seq = self.store.cloud_acked_seq(stream)?;
        let mut forwarded_records = 0usize;
        let mut reclaimed_records = 0usize;
        let mut last_cloud_receipt = None;
        loop {
            let chunk =
                self.store
                    .committed_samples_checked(stream, cursor_seq, batch_records_max)?;
            if chunk.is_empty() {
                break;
            }
            let chunk_len = chunk.len();
            let chunk_last_seq = chunk
                .last()
                .map(|record| record.sequence)
                .expect("invariant: non-empty pending chunk has a last record");
            let batch = SyncBatch::new(stream.clone(), chunk)?;
            let batch_bytes = ::serde_json::to_vec(&batch.to_json_value()?).map_err(|err| {
                EdgeCoordinatorError::Receiver(EdgeReceiverError::StoreUnavailable {
                    reason: format!("failed to encode cloud drain batch: {err}"),
                })
            })?;
            let reply = self
                .http_client
                .post_json(&upload_url, caller_tenant, auth_header, &batch_bytes)
                .map_err(|reason| EdgeCoordinatorError::UpstreamUnavailable { reason })?;
            let receipt = verify_upstream_cloud_reply(&reply, stream, cloud_trust)?;
            assert_eq!(
                receipt.payload.custody_tier,
                CustodyTier::Cloud,
                "invariant: gateway payload reclamation requires verified CustodyTier::Cloud"
            );
            let reclaimed = self.store.record_cloud_ack_and_reclaim(
                stream,
                receipt.payload.contiguous_seq.min(chunk_last_seq),
            )?;
            forwarded_records = forwarded_records.saturating_add(chunk_len);
            reclaimed_records = reclaimed_records.saturating_add(reclaimed);
            last_cloud_receipt = Some(receipt);
            if chunk_last_seq == u64::MAX {
                break;
            }
            cursor_seq = chunk_last_seq;
        }
        let cloud_acked_seq = self.store.cloud_acked_seq(stream)?;
        Ok(LiveGatewayDrainOutcome {
            forwarded_records,
            reclaimed_records,
            cloud_acked_seq,
            cloud_receipt: last_cloud_receipt,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveRelayAcceptOutcome {
    pub relay_peer_id: String,
    pub hop_count: u8,
    pub status: RelayStatus,
    pub authorizes_eviction: bool,
    pub forwarded_upstream: bool,
    pub forwarded_count: usize,
    pub buffered_batches: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveRelayDrainOutcome {
    pub relay_peer_id: String,
    pub status: RelayStatus,
    pub authorizes_eviction: bool,
    pub forwarded_batches: usize,
    pub remaining_buffered: usize,
}

#[derive(Debug)]
pub struct LivePeerRelay {
    relay: MeshPeerRelay,
    upstream_url: Option<String>,
    upstream_auth_header: Option<String>,
    http_client: HttpEdgeClient,
}

impl LivePeerRelay {
    pub fn new(
        relay_peer_id: &str,
        config: &EdgeSyncServerConfig,
    ) -> Result<Self, EdgeCoordinatorError> {
        config
            .validate()
            .map_err(|reason| EdgeCoordinatorError::InvalidConfig { reason })?;
        let upstream_url = match &config.upstream_url {
            Some(url) => Some(
                validate_http_base_url("REDDB_EDGE_UPSTREAM_URL", url)
                    .map_err(|reason| EdgeCoordinatorError::InvalidConfig { reason })?,
            ),
            None => None,
        };
        let relay =
            MeshPeerRelay::new(relay_peer_id, 1, config.relay_max_buffered).map_err(|err| {
                EdgeCoordinatorError::InvalidConfig {
                    reason: err.to_string(),
                }
            })?;
        Ok(Self {
            relay,
            upstream_url,
            upstream_auth_header: config.upstream_token.as_deref().map(format_bearer_header),
            http_client: HttpEdgeClient::new(config.http_timeout_ms),
        })
    }
    pub(crate) fn forward_for_receipt(
        &self,
        caller_tenant: &str,
        batch: SyncBatch,
        hop_count: u8,
        caller_auth_header: Option<&str>,
    ) -> Result<CustodyReceipt, EdgeCoordinatorError> {
        ensure_tenant_matches(caller_tenant, &batch.stream)?;
        let max_hops = crate::edge_sync::uploader::EDGE_RELAY_MAX_HOPS;
        if hop_count >= max_hops {
            return Err(EdgeCoordinatorError::RelayHopLimitExceeded {
                hop_count,
                max_hops,
            });
        }
        let upstream = self
            .upstream_url
            .as_deref()
            .ok_or(EdgeCoordinatorError::UpstreamUnconfigured)?;
        let envelope = RelayEnvelope::new(self.relay.relay_peer_id(), hop_count + 1, batch)?;
        let reply =
            self.send_envelope(upstream, caller_tenant, &envelope, caller_auth_header, true)?;
        let receipt = parse_upstream_receipt(&reply)?;
        if receipt.payload.stream != envelope.batch.stream {
            return Err(EdgeCoordinatorError::UpstreamReceiptInvalid {
                reason: "upstream receipt stream mismatch".into(),
            });
        }
        Ok(receipt)
    }
    pub fn accept_and_maybe_forward(
        &self,
        caller_tenant: &str,
        envelope: &RelayEnvelope,
        caller_auth_header: Option<&str>,
    ) -> Result<LiveRelayAcceptOutcome, EdgeCoordinatorError> {
        envelope.validate()?;
        ensure_tenant_matches(caller_tenant, &envelope.batch.stream)?;
        if envelope.authorizes_eviction() {
            return Err(EdgeCoordinatorError::Wire(
                EdgeSyncError::InvalidRelayStatus {
                    raw: envelope.status.as_wire_str().to_string(),
                },
            ));
        }
        let accept = self
            .relay
            .accept_relayed_envelope(envelope)
            .map_err(map_relay_accept_error)?;
        assert!(
            !accept.authorizes_eviction(),
            "invariant: peer relay accept never authorizes eviction"
        );
        let next_hop_count = envelope
            .hop_count
            .checked_add(1)
            .expect("invariant: accepted relay envelope hop_count < EDGE_RELAY_MAX_HOPS");
        let forwarded_count = match &self.upstream_url {
            Some(upstream_url) => self
                .relay
                .forward_matching_with(Some(&envelope.batch.stream), |buffered_env| {
                    self.post_envelope_upstream(
                        upstream_url,
                        caller_tenant,
                        buffered_env,
                        caller_auth_header,
                    )
                    .map_err(|err| EdgeUploadError::Transport {
                        reason: err.to_string(),
                    })
                })
                .unwrap_or(0),
            None => 0,
        };
        Ok(LiveRelayAcceptOutcome {
            relay_peer_id: accept.relay_peer_id,
            hop_count: next_hop_count,
            status: RelayStatus::ForwardedOnly,
            authorizes_eviction: false,
            forwarded_upstream: forwarded_count > 0,
            forwarded_count,
            buffered_batches: self.relay.buffered_count(),
        })
    }
    pub fn drain_stream(
        &self,
        caller_tenant: &str,
        stream: &StreamIdentity,
        caller_auth_header: Option<&str>,
    ) -> Result<LiveRelayDrainOutcome, EdgeCoordinatorError> {
        stream.validate()?;
        ensure_tenant_matches(caller_tenant, stream)?;
        let Some(upstream_url) = &self.upstream_url else {
            return Err(EdgeCoordinatorError::UpstreamUnconfigured);
        };
        let mut last_error: Option<EdgeCoordinatorError> = None;
        let forwarded_batches = match self.relay.forward_matching_with(Some(stream), |env| {
            match self.post_envelope_upstream(upstream_url, caller_tenant, env, caller_auth_header)
            {
                Ok(()) => Ok(()),
                Err(err) => {
                    let msg = err.to_string();
                    last_error = Some(err);
                    Err(EdgeUploadError::Transport { reason: msg })
                }
            }
        }) {
            Ok(count) => count,
            Err(err) => {
                if let Some(captured) = last_error {
                    return Err(captured);
                }
                return Err(EdgeCoordinatorError::UpstreamUnavailable {
                    reason: err.to_string(),
                });
            }
        };
        Ok(LiveRelayDrainOutcome {
            relay_peer_id: self.relay.relay_peer_id().to_string(),
            status: RelayStatus::ForwardedOnly,
            authorizes_eviction: false,
            forwarded_batches,
            remaining_buffered: self.relay.buffered_count(),
        })
    }
    fn post_envelope_upstream(
        &self,
        upstream_url: &str,
        caller_tenant: &str,
        envelope: &RelayEnvelope,
        caller_auth_header: Option<&str>,
    ) -> Result<(), EdgeCoordinatorError> {
        let reply = self.send_envelope(
            upstream_url,
            caller_tenant,
            envelope,
            caller_auth_header,
            false,
        )?;
        match reply.status {
            200 => Ok(()),
            202 if is_forwarded_only_json(&reply.body) => Ok(()),
            400 | 403 | 409 => Err(peer_fatal_error(reply.status, &reply.body)),
            other => Err(EdgeCoordinatorError::UpstreamUnavailable {
                reason: format!("upstream relay returned HTTP {other}"),
            }),
        }
    }
    fn send_envelope(
        &self,
        upstream_url: &str,
        caller_tenant: &str,
        envelope: &RelayEnvelope,
        caller_auth_header: Option<&str>,
        require_receipt: bool,
    ) -> Result<EdgeHttpReply, EdgeCoordinatorError> {
        let auth_header = self.upstream_auth_header.as_deref().or(caller_auth_header);
        let suffix = if require_receipt {
            "?receipt=required"
        } else {
            ""
        };
        let url = format!(
            "{upstream_url}{}{suffix}",
            stream_relay_path(&envelope.batch.stream)
        );
        let body = ::serde_json::to_vec(&envelope.to_json_value()?).map_err(|err| {
            EdgeCoordinatorError::UpstreamUnavailable {
                reason: format!("failed to serialize relay envelope: {err}"),
            }
        })?;
        self.http_client
            .post_json(&url, caller_tenant, auth_header, &body)
            .map_err(|reason| EdgeCoordinatorError::UpstreamUnavailable { reason })
    }
}

#[derive(Clone, Debug)]
pub enum EdgeSyncService {
    Cloud(Arc<EdgeReceiver<RedDbEdgeStore>>),
    Gateway(Arc<LiveGatewayCoordinator>),
    PeerRelay(Arc<LivePeerRelay>),
}

impl EdgeSyncService {
    pub fn init(
        runtime: &RedDBRuntime,
        config: &EdgeSyncServerConfig,
    ) -> Result<Self, EdgeCoordinatorError> {
        config
            .validate()
            .map_err(|reason| EdgeCoordinatorError::InvalidConfig { reason })?;
        match config.role {
            EdgeNodeRole::Cloud => {
                let authority = RedDbEdgeStore::load_or_init_cloud_authority(runtime)?;
                let store = RedDbEdgeStore::new(Arc::new(runtime.clone()));
                let receiver = Arc::new(EdgeReceiver::new(store, authority, 1)?);
                Ok(Self::Cloud(receiver))
            }
            EdgeNodeRole::ReplicatedCloud => {
                let authority = RedDbEdgeStore::load_or_init_cloud_authority(runtime)?;
                let store = RedDbEdgeStore::new(Arc::new(runtime.clone()));
                let coordinator = LiveGatewayCoordinator::new(store, authority, config)?;
                Ok(Self::Gateway(Arc::new(coordinator)))
            }
            EdgeNodeRole::RedundantGateway => {
                let authority_id = config
                    .authority_id
                    .as_deref()
                    .unwrap_or(DEFAULT_GATEWAY_AUTHORITY_ID);
                let authority =
                    RedDbEdgeStore::load_or_init_gateway_authority(runtime, authority_id)?;
                let store = RedDbEdgeStore::gateway(Arc::new(runtime.clone()));
                let coordinator = Arc::new(LiveGatewayCoordinator::new(store, authority, config)?);
                Ok(Self::Gateway(coordinator))
            }
            EdgeNodeRole::PeerRelay => {
                let peer_id = config
                    .authority_id
                    .as_deref()
                    .unwrap_or(DEFAULT_RELAY_PEER_ID);
                let relay = Arc::new(LivePeerRelay::new(peer_id, config)?);
                Ok(Self::PeerRelay(relay))
            }
        }
    }
}

fn non_empty_env<F>(lookup: &F, name: &str) -> Option<String>
where
    F: Fn(&str) -> Option<String>,
{
    lookup(name)
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

fn validate_http_base_url(field: &str, raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(format!("{field} URL must not be empty"));
    }
    let uri: http::Uri = trimmed
        .parse()
        .map_err(|err| format!("invalid URL `{trimmed}` in {field}: {err}"))?;
    let scheme = uri
        .scheme_str()
        .ok_or_else(|| format!("{field} URL `{trimmed}` must specify http:// or https://"))?;
    if !scheme.eq_ignore_ascii_case("http") && !scheme.eq_ignore_ascii_case("https") {
        return Err(format!(
            "{field} URL `{trimmed}` uses unsupported scheme `{scheme}` (expected http or https)"
        ));
    }
    let authority = uri
        .authority()
        .ok_or_else(|| format!("{field} URL `{trimmed}` is missing host authority"))?;
    if authority.as_str().contains('@') {
        return Err(format!(
            "{field} URL `{trimmed}` must not embed userinfo (`@`)"
        ));
    }
    if authority.host().is_empty() {
        return Err(format!("{field} URL `{trimmed}` has an empty host"));
    }
    if uri.query().is_some() {
        return Err(format!(
            "{field} base URL `{trimmed}` must not contain a query string"
        ));
    }
    Ok(trimmed.trim_end_matches('/').to_string())
}

fn parse_upstream_cloud_keys(raw: &str) -> Result<BTreeMap<String, VerifyingKey>, String> {
    let mut keys = BTreeMap::new();
    for entry in raw.split(',') {
        let trimmed = entry.trim();
        if trimmed.is_empty() {
            return Err("REDDB_EDGE_UPSTREAM_CLOUD_KEYS contains an empty entry".to_string());
        }
        let Some((raw_id, raw_hex)) = trimmed.split_once('=') else {
            return Err(format!(
                "REDDB_EDGE_UPSTREAM_CLOUD_KEYS entry `{trimmed}` must be `<key_id>=<64-hex>`"
            ));
        };
        let key_id = raw_id.trim();
        let key_hex = raw_hex.trim();
        validate_edge_identifier("key_id", key_id)
            .map_err(|err| format!("invalid cloud key_id `{key_id}`: {err}"))?;
        if key_hex.len() != 64 {
            return Err(format!(
                "cloud verifying key `{key_id}` must be 64 hex chars, got {}",
                key_hex.len()
            ));
        }
        let mut bytes = [0u8; 32];
        hex::decode_to_slice(key_hex, &mut bytes)
            .map_err(|_| format!("cloud verifying key `{key_id}` contains invalid hex"))?;
        let verifying_key = VerifyingKey::from_bytes(&bytes)
            .map_err(|err| format!("invalid Ed25519 verifying key `{key_id}`: {err}"))?;
        keys.insert(key_id.to_string(), verifying_key);
    }
    Ok(keys)
}

pub(super) fn format_bearer_header(token: &str) -> String {
    let trimmed = token.trim();
    if trimmed.starts_with("Bearer ") {
        trimmed.to_string()
    } else {
        format!("Bearer {trimmed}")
    }
}

fn ensure_tenant_matches(
    caller_tenant: &str,
    stream: &StreamIdentity,
) -> Result<(), EdgeCoordinatorError> {
    if stream.tenant != caller_tenant {
        return Err(EdgeCoordinatorError::Receiver(
            EdgeReceiverError::TenantMismatch {
                caller_tenant: caller_tenant.to_string(),
                stream_tenant: stream.tenant.clone(),
            },
        ));
    }
    Ok(())
}

fn percent_encode_path_segment(segment: &str) -> String {
    let mut out = String::with_capacity(segment.len());
    for byte in segment.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(char::from(byte));
        } else {
            out.push('%');
            out.push_str(&hex::encode([byte]).to_ascii_uppercase());
        }
    }
    out
}

fn internal_replicate_path(stream: &StreamIdentity) -> String {
    format!(
        "/v1/edge/internal/streams/{}/{}/replicate",
        percent_encode_path_segment(&stream.device),
        percent_encode_path_segment(&stream.stream)
    )
}

fn internal_status_path(stream: &StreamIdentity) -> String {
    format!(
        "/v1/edge/internal/streams/{}/{}/status?generation={}",
        percent_encode_path_segment(&stream.device),
        percent_encode_path_segment(&stream.stream),
        stream.generation
    )
}

fn stream_batches_path(stream: &StreamIdentity) -> String {
    format!(
        "/v1/edge/streams/{}/{}/batches",
        percent_encode_path_segment(&stream.device),
        percent_encode_path_segment(&stream.stream)
    )
}

pub(super) fn stream_relay_path(stream: &StreamIdentity) -> String {
    format!(
        "/v1/edge/streams/{}/{}/relay",
        percent_encode_path_segment(&stream.device),
        percent_encode_path_segment(&stream.stream)
    )
}

fn replica_identity(value: &SerdeValue, tier: CustodyTier) -> Result<[u8; 32], String> {
    if value.get("custody_tier").and_then(SerdeValue::as_str) != Some(tier.as_wire_str()) {
        return Err("replica custody tier mismatch".into());
    }
    let hex_key = value
        .get("replica_key")
        .and_then(SerdeValue::as_str)
        .ok_or("missing replica key")?;
    let mut key = [0; 32];
    hex::decode_to_slice(hex_key, &mut key).map_err(|_| "invalid replica key")?;
    VerifyingKey::from_bytes(&key).map_err(|_| "invalid replica key")?;
    Ok(key)
}

fn decode_commit_outcome_json(
    bytes: &[u8],
    tier: CustodyTier,
) -> Result<([u8; 32], CommitBatchOutcome), String> {
    let value: SerdeValue = ::serde_json::from_slice(bytes).map_err(|err| err.to_string())?;
    let obj = value
        .as_object()
        .ok_or_else(|| "commit outcome must be JSON object".to_string())?;
    let accepted_records = usize_from_json(obj, "accepted_records")?;
    let deduplicated_records = usize_from_json(obj, "deduplicated_records")?;
    let contiguous_seq = u64_from_json(obj, "contiguous_seq")?;
    let last_contact_ms = u64_from_json(obj, "last_contact_ms")?;
    let gaps_arr = obj
        .get("known_gaps")
        .and_then(SerdeValue::as_array)
        .ok_or_else(|| "missing known_gaps array".to_string())?;
    let mut known_gaps = Vec::with_capacity(gaps_arr.len());
    for item in gaps_arr {
        known_gaps.push(GapRange::from_json_value(item).map_err(|err| err.to_string())?);
    }
    Ok((
        replica_identity(&value, tier)?,
        CommitBatchOutcome {
            accepted_records,
            deduplicated_records,
            contiguous_seq,
            last_contact_ms,
            known_gaps,
        },
    ))
}

fn decode_stream_status_json_matching(
    bytes: &[u8],
    expected_stream: &StreamIdentity,
    tier: CustodyTier,
) -> Result<([u8; 32], StreamStatus), String> {
    let value: SerdeValue = ::serde_json::from_slice(bytes).map_err(|err| err.to_string())?;
    let status = StreamStatus::from_json_value(&value).map_err(|err| err.to_string())?;
    if &status.stream != expected_stream {
        return Err("peer internal status stream identity mismatch".to_string());
    }
    Ok((replica_identity(&value, tier)?, status))
}

fn parse_upstream_receipt(reply: &EdgeHttpReply) -> Result<CustodyReceipt, EdgeCoordinatorError> {
    match reply.status {
        200 => {}
        400 | 403 | 409 => return Err(peer_fatal_error(reply.status, &reply.body)),
        other => {
            return Err(EdgeCoordinatorError::UpstreamUnavailable {
                reason: format!(
                    "upstream cloud returned HTTP {other}: {}",
                    String::from_utf8_lossy(&reply.body)
                ),
            });
        }
    }
    let parsed: SerdeValue = ::serde_json::from_slice(&reply.body).map_err(|err| {
        EdgeCoordinatorError::UpstreamReceiptInvalid {
            reason: format!("upstream cloud returned invalid JSON: {err}"),
        }
    })?;
    let receipt_val =
        parsed
            .get("receipt")
            .ok_or_else(|| EdgeCoordinatorError::UpstreamReceiptInvalid {
                reason: "upstream cloud response is missing `receipt` field".to_string(),
            })?;
    let receipt = CustodyReceipt::from_json_value(receipt_val).map_err(|err| {
        EdgeCoordinatorError::UpstreamReceiptInvalid {
            reason: format!("malformed upstream custody receipt: {err}"),
        }
    })?;
    Ok(receipt)
}

fn verify_upstream_cloud_reply(
    reply: &EdgeHttpReply,
    stream: &StreamIdentity,
    cloud_trust: &CustodyTrustPolicy,
) -> Result<CustodyReceipt, EdgeCoordinatorError> {
    let receipt = parse_upstream_receipt(reply)?;
    if receipt.payload.custody_tier != CustodyTier::Cloud {
        return Err(EdgeCoordinatorError::UpstreamReceiptInvalid {
            reason: format!(
                "expected CustodyTier::Cloud receipt, got {:?}",
                receipt.payload.custody_tier
            ),
        });
    }
    cloud_trust
        .verify_for_eviction(&receipt, stream)
        .map_err(|err| EdgeCoordinatorError::UpstreamReceiptInvalid {
            reason: err.to_string(),
        })?;
    Ok(receipt)
}

fn peer_fatal_error(status: u16, body: &[u8]) -> EdgeCoordinatorError {
    let default_code = match status {
        409 => "EDGE_PAYLOAD_CONFLICT",
        403 => "EDGE_TENANT_MISMATCH",
        _ => "EDGE_SYNC_INVALID_REQUEST",
    };
    if let Ok(SerdeValue::Object(obj)) = ::serde_json::from_slice::<SerdeValue>(body) {
        let code = obj
            .get("code")
            .and_then(SerdeValue::as_str)
            .unwrap_or(default_code)
            .to_string();
        let message = obj
            .get("message")
            .or_else(|| obj.get("error"))
            .and_then(SerdeValue::as_str)
            .map(str::to_string)
            .unwrap_or_else(|| format!("peer returned HTTP {status}"));
        return EdgeCoordinatorError::PeerFatalStatus {
            status,
            code,
            message,
        };
    }
    EdgeCoordinatorError::PeerFatalStatus {
        status,
        code: default_code.to_string(),
        message: format!(
            "peer returned HTTP {status}: {}",
            String::from_utf8_lossy(body)
        ),
    }
}

fn map_relay_accept_error(err: EdgeUploadError) -> EdgeCoordinatorError {
    match err {
        EdgeUploadError::RelayHopLimitExceeded {
            hop_count,
            max_hops,
        } => EdgeCoordinatorError::RelayHopLimitExceeded {
            hop_count,
            max_hops,
        },
        EdgeUploadError::Wire(wire) => EdgeCoordinatorError::Wire(wire),
        EdgeUploadError::Receiver(receiver) => EdgeCoordinatorError::Receiver(receiver),
        _ => EdgeCoordinatorError::RelayBufferFull,
    }
}

fn is_forwarded_only_json(body: &[u8]) -> bool {
    ::serde_json::from_slice::<SerdeValue>(body)
        .ok()
        .and_then(|val| {
            val.get("status")
                .and_then(SerdeValue::as_str)
                .map(|s| s == RelayStatus::ForwardedOnly.as_wire_str())
        })
        .unwrap_or(false)
}

fn u64_from_json(obj: &SerdeMap<String, SerdeValue>, field: &str) -> Result<u64, String> {
    obj.get(field)
        .and_then(SerdeValue::as_u64)
        .ok_or_else(|| format!("missing or invalid u64 field `{field}`"))
}

fn usize_from_json(obj: &SerdeMap<String, SerdeValue>, field: &str) -> Result<usize, String> {
    let raw = u64_from_json(obj, field)?;
    usize::try_from(raw).map_err(|_| format!("field `{field}` overflowed usize"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::edge_sync::uploader::EDGE_RELAY_MAX_HOPS;
    use ed25519_dalek::SigningKey;

    #[test]
    fn peer_ca_rejects_empty_and_malformed_certificates() {
        for pem in [
            "",
            "invalid PEM",
            "-----BEGIN CERTIFICATE-----\nAQID\n-----END CERTIFICATE-----\n",
        ] {
            assert!(HttpEdgeClient::with_peer_ca(3000, pem.as_bytes()).is_err());
        }
    }

    #[test]
    fn peer_https_accepts_only_the_configured_ca() -> Result<(), Box<dyn std::error::Error>> {
        use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
        use rustls::{pki_types::PrivatePkcs8KeyDer, ServerConfig, ServerConnection, StreamOwned};
        use std::io::Write;
        use std::net::TcpListener;

        let mut params = CertificateParams::new(Vec::new())?;
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let ca_key = KeyPair::generate()?;
        let ca = params.self_signed(&ca_key)?;
        let other_ca = params.self_signed(&KeyPair::generate()?)?;
        let issuer = Issuer::new(params, ca_key);
        let server_key = KeyPair::generate()?;
        let server_cert =
            CertificateParams::new(vec!["127.0.0.1".into()])?.signed_by(&server_key, &issuer)?;
        assert!(HttpEdgeClient::with_peer_ca(3000, server_cert.pem().as_bytes()).is_err());
        let config =
            ServerConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
                .with_safe_default_protocol_versions()?
                .with_no_client_auth()
                .with_single_cert(
                    vec![server_cert.der().clone()],
                    PrivatePkcs8KeyDer::from(server_key.serialize_der()).into(),
                )?;
        let config = Arc::new(config);
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let url = format!("https://{}/", listener.local_addr()?);
        let server = std::thread::spawn(move || -> std::io::Result<()> {
            for trusted in [false, true] {
                let (socket, _) = listener.accept()?;
                socket.set_read_timeout(Some(Duration::from_secs(3)))?;
                socket.set_write_timeout(Some(Duration::from_secs(3)))?;
                let conn = ServerConnection::new(config.clone()).expect("valid TLS configuration");
                let mut stream = StreamOwned::new(conn, socket);
                let mut verb = [0; 4];
                let read = stream.read_exact(&mut verb);
                if !trusted {
                    assert!(read.is_err(), "unexpected request using the wrong CA");
                    continue;
                }
                read?;
                assert_eq!(&verb, b"GET ");
                stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}")?;
                stream.flush()?;
            }
            Ok(())
        });

        let wrong = HttpEdgeClient::with_peer_ca(3000, other_ca.pem().as_bytes())?;
        assert!(wrong.get_json(&url, "tenant", None).is_err());
        let client = HttpEdgeClient::with_peer_ca(3000, ca.pem().as_bytes())?;
        let reply = client.get_json(&url, "tenant", None)?;
        assert_eq!(reply.status, 200);
        assert_eq!(reply.body, b"{}");
        server.join().expect("loopback TLS server")?;
        Ok(())
    }

    fn sample_key_hex(seed_byte: u8) -> String {
        let sk = SigningKey::from_bytes(&[seed_byte; 32]);
        hex::encode(sk.verifying_key().to_bytes())
    }
    fn lookup_from<'a>(pairs: &'a [(&'a str, &'a str)]) -> impl Fn(&str) -> Option<String> + 'a {
        move |name| {
            pairs
                .iter()
                .find(|(k, _)| *k == name)
                .map(|(_, v)| (*v).to_string())
        }
    }
    #[test]
    fn config_env_parsing_validates_roles_urls_quorum_and_cloud_keys() {
        let default_cfg = EdgeSyncServerConfig::from_env_lookup(lookup_from(&[]))
            .expect("empty env defaults to cloud");
        assert_eq!(default_cfg.role, EdgeNodeRole::Cloud);
        assert_eq!(default_cfg.gateway_min_quorum, 2);
        assert_eq!(default_cfg.http_timeout_ms, DEFAULT_EDGE_HTTP_TIMEOUT_MS);
        assert_eq!(
            default_cfg.relay_max_buffered,
            DEFAULT_EDGE_RELAY_MAX_BUFFERED
        );
        let key_hex = sample_key_hex(7);
        let keys_env = format!("cloud-k-1={key_hex}");
        let gw_cfg = EdgeSyncServerConfig::from_env_lookup(lookup_from(&[
            ("REDDB_EDGE_CUSTODY_TIER", "redundant_gateway"),
            ("REDDB_NODE_ID", "gw-node-1"),
            ("REDDB_EDGE_GATEWAY_PEERS", "http://127.0.0.1:5002/"),
            ("REDDB_EDGE_GATEWAY_MIN_QUORUM", "2"),
            ("REDDB_EDGE_UPSTREAM_URL", "http://127.0.0.1:5000/"),
            ("REDDB_EDGE_UPSTREAM_CLOUD_KEYS", keys_env.as_str()),
            ("REDDB_EDGE_HTTP_TIMEOUT_MS", "1500"),
            ("REDDB_EDGE_RELAY_MAX_BUFFERED", "64"),
        ]))
        .expect("valid gateway config");
        assert_eq!(gw_cfg.role, EdgeNodeRole::RedundantGateway);
        assert_eq!(gw_cfg.authority_id.as_deref(), Some("gw-node-1"));
        assert_eq!(gw_cfg.gateway_peers, vec!["http://127.0.0.1:5002"]);
        assert_eq!(
            gw_cfg.upstream_url.as_deref(),
            Some("http://127.0.0.1:5000")
        );
        assert_eq!(gw_cfg.upstream_cloud_keys.len(), 1);
        let trust = gw_cfg
            .build_upstream_cloud_trust()
            .expect("build trust")
            .expect("non-empty cloud trust");
        assert!(!trust.allow_gateway_custody());
        let relay_cfg = EdgeSyncServerConfig::from_env_lookup(lookup_from(&[
            ("REDDB_EDGE_CUSTODY_TIER", "peer_relay"),
            ("REDDB_EDGE_AUTHORITY_ID", "relay-edge-1"),
        ]))
        .expect("valid relay config");
        assert_eq!(relay_cfg.role, EdgeNodeRole::PeerRelay);
        assert_eq!(relay_cfg.role.as_str(), "peer_relay");
        assert_eq!(EDGE_RELAY_MAX_HOPS, 8);
    }
    #[test]
    fn config_env_parsing_rejects_invalid_tier_quorum_userinfo_and_bounds() {
        assert!(EdgeSyncServerConfig::from_env_lookup(lookup_from(&[(
            "REDDB_EDGE_CUSTODY_TIER",
            "unknown_tier",
        )]))
        .is_err());
        assert!(EdgeSyncServerConfig::from_env_lookup(lookup_from(&[(
            "REDDB_EDGE_CUSTODY_TIER",
            "gateway",
        )]))
        .is_err());
        assert!(EdgeSyncServerConfig::from_env_lookup(lookup_from(&[
            ("REDDB_EDGE_CUSTODY_TIER", "gateway"),
            ("REDDB_EDGE_GATEWAY_PEERS", "http://127.0.0.1:5002"),
            ("REDDB_EDGE_GATEWAY_MIN_QUORUM", "1"),
        ]))
        .is_err());
        assert!(EdgeSyncServerConfig::from_env_lookup(lookup_from(&[
            ("REDDB_EDGE_CUSTODY_TIER", "gateway"),
            (
                "REDDB_EDGE_GATEWAY_PEERS",
                "http://user:pass@127.0.0.1:5002"
            ),
        ]))
        .is_err());
        assert!(EdgeSyncServerConfig::from_env_lookup(lookup_from(&[(
            "REDDB_EDGE_UPSTREAM_URL",
            "http://secret@127.0.0.1:5000",
        )]))
        .is_err());
        assert!(EdgeSyncServerConfig::from_env_lookup(lookup_from(&[(
            "REDDB_EDGE_HTTP_TIMEOUT_MS",
            "50",
        )]))
        .is_err());
        assert!(EdgeSyncServerConfig::from_env_lookup(lookup_from(&[(
            "REDDB_EDGE_RELAY_MAX_BUFFERED",
            "0",
        )]))
        .is_err());
    }
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    #[test]
    fn apply_edge_sync_config_from_env_wires_default_server_cleanly() {
        let runtime = RedDBRuntime::in_memory().expect("in-memory runtime");
        let mut server = crate::server::RedDBServer::new(runtime);
        super::super::sensor::configure_listener(&mut server, None)
            .expect("apply default env edge config");
    }
    #[test]
    fn read_bounded_body_retries_eintr_in_place_and_enforces_byte_limit() {
        struct InterruptedReader<'a> {
            data: &'a [u8],
            pos: usize,
            next_is_eintr: bool,
        }
        impl Read for InterruptedReader<'_> {
            fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
                if self.pos >= self.data.len() {
                    return Ok(0);
                }
                if self.next_is_eintr {
                    self.next_is_eintr = false;
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::Interrupted,
                        "simulated EINTR",
                    ));
                }
                self.next_is_eintr = true;
                let take = buf.len().min(3).min(self.data.len() - self.pos);
                buf[..take].copy_from_slice(&self.data[self.pos..self.pos + take]);
                self.pos += take;
                Ok(take)
            }
        }
        let payload = br#"{"forwarded_records":4,"reclaimed_records":4}"#;
        let mut reader = InterruptedReader {
            data: payload,
            pos: 0,
            next_is_eintr: true,
        };
        let out = read_bounded_body_retry_eintr(&mut reader, 128)
            .expect("EINTR during body read must continue without failing");
        assert_eq!(out, payload);
        let mut capped = InterruptedReader {
            data: payload,
            pos: 0,
            next_is_eintr: true,
        };
        assert!(
            read_bounded_body_retry_eintr(&mut capped, 8).is_err(),
            "body exceeding max_bytes must fail closed"
        );
    }
    #[test]
    fn eintr_retry_transport_retries_await_input_in_place_without_replaying() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use ureq::unversioned::transport::{Buffers, LazyBuffers, NextTimeout, Transport};
        #[derive(Debug)]
        struct InterruptedTransport {
            buffers: LazyBuffers,
            remaining_eintr: usize,
            payload: &'static [u8],
            delivered: bool,
            await_calls: Arc<AtomicUsize>,
        }
        impl Transport for InterruptedTransport {
            fn buffers(&mut self) -> &mut dyn Buffers {
                &mut self.buffers
            }
            fn transmit_output(
                &mut self,
                _amount: usize,
                _timeout: NextTimeout,
            ) -> Result<(), ureq::Error> {
                Ok(())
            }
            fn await_input(&mut self, _timeout: NextTimeout) -> Result<bool, ureq::Error> {
                self.await_calls.fetch_add(1, Ordering::Relaxed);
                if self.remaining_eintr > 0 {
                    self.remaining_eintr -= 1;
                    return Err(ureq::Error::Io(std::io::Error::new(
                        std::io::ErrorKind::Interrupted,
                        "simulated transport EINTR",
                    )));
                }
                if self.delivered {
                    return Ok(false);
                }
                self.delivered = true;
                let dst = self.buffers.input_append_buf();
                dst[..self.payload.len()].copy_from_slice(self.payload);
                self.buffers.input_appended(self.payload.len());
                Ok(true)
            }
            fn is_open(&mut self) -> bool {
                true
            }
        }
        let timeout = NextTimeout {
            after: ureq::unversioned::transport::time::Duration::NotHappening,
            reason: ureq::Timeout::Global,
        };
        let calls = Arc::new(AtomicUsize::new(0));
        let mut transport = EintrRetryTransport::new(Box::new(InterruptedTransport {
            buffers: LazyBuffers::new(128, 128),
            remaining_eintr: 3,
            payload: b"HTTP/1.1 200 OK\r\n\r\n",
            delivered: false,
            await_calls: Arc::clone(&calls),
        }));
        assert!(
            transport
                .await_input(timeout)
                .expect("transient EINTR must retry in-place"),
            "transport should report input progress once EINTR clears"
        );
        assert_eq!(transport.buffers().input(), b"HTTP/1.1 200 OK\r\n\r\n");
        assert_eq!(calls.load(Ordering::Relaxed), 4);
        let stuck_calls = Arc::new(AtomicUsize::new(0));
        let mut stuck = EintrRetryTransport::new(Box::new(InterruptedTransport {
            buffers: LazyBuffers::new(128, 128),
            remaining_eintr: usize::from(MAX_TRANSPORT_EINTR_RETRIES) + 5,
            payload: b"unreachable",
            delivered: false,
            await_calls: Arc::clone(&stuck_calls),
        }));
        let err = stuck
            .await_input(timeout)
            .expect_err("persistent EINTR must stop at bounded retry cap");
        assert!(matches!(
            err,
            ureq::Error::Io(ref io_err) if io_err.kind() == std::io::ErrorKind::Interrupted
        ));
        assert_eq!(
            stuck_calls.load(Ordering::Relaxed),
            usize::from(MAX_TRANSPORT_EINTR_RETRIES)
        );
    }
}
