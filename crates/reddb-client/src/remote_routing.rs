//! One discovery and routing lifecycle for all remote transports.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use reddb_wire::auth::bearer_authorization_value;
use reddb_wire::routing::routing_endpoint;
use reddb_wire::sql_routing::{sql_route, SqlRoute};
use reddb_wire::{ConnectionAuth, ConnectionTarget};
use tokio::sync::Mutex;

use crate::bookmark_routing::{CausalFallback, QueryOptions, ReadConsistency};
use crate::error::{ClientError, ErrorCode, Result};
use crate::params::Value;
use crate::redwire::{Auth, ConnectOptions, RedWireClient};
use crate::router::{HealthAwareRouter, Outcome};
use crate::routing_cache::{ClusterRangeRoute, RoutingCache};
use crate::topology::ClusterMembership;
use crate::transport::{self, DynTransport, Transport};
use crate::types::{BulkInsertResult, InsertResult, JsonValue, KvWatchEvent, QueryResult};

const REFRESH_INTERVAL: Duration = Duration::from_secs(30);
const MAX_MOVED_RETRIES: usize = 4;
type SharedTransport = Arc<dyn Transport>;

/// Replaying a transactional statement on a different node would lose its
/// transaction context. Reject it before mutating either routing cache.
pub(crate) fn check_moved_redirect(moved: &reddb_wire::MovedRedirect) -> Result<()> {
    if moved.reason.trim().eq_ignore_ascii_case("transaction") {
        return Err(ClientError::new(
            ErrorCode::Protocol,
            "MOVED (transaction) is non-retryable",
        ));
    }
    Ok(())
}

/// Per-connection access mode negotiated with the server (`B-118c`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ConnectionMode {
    /// Standard read-write session (default).
    #[default]
    ReadWrite,
    /// Strict read-only session (`Hello.read_only = true` on RedWire,
    /// `X-RedDB-Read-Only: true` on HTTP). Defaults `allow_primary_fallback`
    /// to `false` so read traffic never silently hits the primary.
    ReadOnly,
}

impl ConnectionMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ReadWrite => "read-write",
            Self::ReadOnly => "read-only",
        }
    }

    pub fn parse(raw: &str) -> Result<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "read-write" | "read_write" | "readwrite" | "rw" => Ok(Self::ReadWrite),
            "read-only" | "read_only" | "readonly" | "ro" => Ok(Self::ReadOnly),
            other => Err(ClientError::new(
                ErrorCode::InvalidUri,
                format!("invalid connection mode `{other}` (expected `read-only` or `read-write`)"),
            )),
        }
    }
}

/// Client topology and endpoint routing mode (`B-118c`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RoutingMode {
    /// Probe topology once; use [`Self::Direct`] when advertised peers are
    /// reachable and TLS-safe, otherwise degrade cleanly to
    /// [`Self::SingleEndpoint`] with zero dial storms.
    #[default]
    Auto,
    /// Discover topology (`primary-replica` and/or sharded `/cluster/topology`)
    /// and route directly to replicas, range owners, or `hot_mirror_replicas`.
    Direct,
    /// Never dial advertised peer addresses; pin every request to the seed
    /// endpoint and let the server / LB / router handle internal routing.
    SingleEndpoint,
}

impl RoutingMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Direct => "direct",
            Self::SingleEndpoint => "single-endpoint",
        }
    }

    pub fn parse(raw: &str) -> Result<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "auto" => Ok(Self::Auto),
            "direct" => Ok(Self::Direct),
            "single-endpoint" | "single_endpoint" | "single" => Ok(Self::SingleEndpoint),
            other => Err(ClientError::new(
                ErrorCode::InvalidUri,
                format!(
                    "invalid routing mode `{other}` (expected `auto`, `direct`, or `single-endpoint`)"
                ),
            )),
        }
    }

    fn to_u8(self) -> u8 {
        match self {
            Self::Auto => 0,
            Self::Direct => 1,
            Self::SingleEndpoint => 2,
        }
    }

    fn from_u8(raw: u8) -> Self {
        match raw {
            1 => Self::Direct,
            2 => Self::SingleEndpoint,
            _ => Self::Auto,
        }
    }
}

/// Unified client connection options across URI query parameters and
/// programmatic builders (`B-118c`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ClientConnectOptions {
    pub mode: Option<ConnectionMode>,
    pub routing: Option<RoutingMode>,
    pub max_lag_ms: Option<u64>,
    pub allow_primary_fallback: Option<bool>,
    pub cluster_http_seed: Option<String>,
}

impl ClientConnectOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_mode(mut self, mode: ConnectionMode) -> Self {
        self.mode = Some(mode);
        self
    }

    pub fn with_routing(mut self, routing: RoutingMode) -> Self {
        self.routing = Some(routing);
        self
    }

    pub fn with_max_lag_ms(mut self, max_lag_ms: u64) -> Self {
        self.max_lag_ms = Some(max_lag_ms);
        self
    }

    pub fn with_allow_primary_fallback(mut self, allow: bool) -> Self {
        self.allow_primary_fallback = Some(allow);
        self
    }

    pub fn with_cluster_http_seed(mut self, seed: impl Into<String>) -> Self {
        self.cluster_http_seed = Some(seed.into());
        self
    }

    /// Resolve effective primary-fallback policy: defaults to `false` when
    /// `mode == ConnectionMode::ReadOnly` and `true` otherwise.
    pub fn effective_allow_primary_fallback(&self) -> bool {
        self.allow_primary_fallback
            .unwrap_or(self.mode.unwrap_or_default() != ConnectionMode::ReadOnly)
    }
}

#[derive(Debug, Clone)]
struct ResolvedConnectOptions {
    mode: ConnectionMode,
    routing: RoutingMode,
    max_lag_ms: Option<u64>,
    allow_primary_fallback: bool,
    cluster_http_seed: Option<String>,
}

fn parse_bool_param(key: &str, raw: &str) -> Result<bool> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "on" | "yes" => Ok(true),
        "false" | "0" | "off" | "no" => Ok(false),
        other => Err(ClientError::new(
            ErrorCode::InvalidUri,
            format!("invalid boolean value `{other}` for `{key}`"),
        )),
    }
}

fn resolve_connect_options<'a>(
    query_pairs: impl Iterator<Item = (&'a str, &'a str)>,
    overrides: Option<ClientConnectOptions>,
) -> Result<ResolvedConnectOptions> {
    let mut opts = ClientConnectOptions::default();
    for (key, value) in query_pairs {
        match key.to_ascii_lowercase().as_str() {
            "mode" => opts.mode = Some(ConnectionMode::parse(value)?),
            "routing" => opts.routing = Some(RoutingMode::parse(value)?),
            "maxlagms" | "max_lag_ms" => {
                let parsed = value.trim().parse::<u64>().map_err(|_| {
                    ClientError::new(
                        ErrorCode::InvalidUri,
                        format!("invalid `maxLagMs` value `{value}`"),
                    )
                })?;
                opts.max_lag_ms = Some(parsed);
            }
            "allowprimaryfallback" | "allow_primary_fallback" => {
                opts.allow_primary_fallback = Some(parse_bool_param(key, value)?);
            }
            "clusterhttpseed" | "cluster_http_seed" => {
                let trimmed = value.trim();
                if !trimmed.is_empty() {
                    opts.cluster_http_seed = Some(trimmed.to_string());
                }
            }
            _ => {}
        }
    }
    if let Some(ov) = overrides {
        if ov.mode.is_some() {
            opts.mode = ov.mode;
        }
        if ov.routing.is_some() {
            opts.routing = ov.routing;
        }
        if ov.max_lag_ms.is_some() {
            opts.max_lag_ms = ov.max_lag_ms;
        }
        if ov.allow_primary_fallback.is_some() {
            opts.allow_primary_fallback = ov.allow_primary_fallback;
        }
        if ov.cluster_http_seed.is_some() {
            opts.cluster_http_seed = ov.cluster_http_seed;
        }
    }
    let mode = opts.mode.unwrap_or_default();
    let routing = opts.routing.unwrap_or_default();
    let allow_primary_fallback = opts
        .allow_primary_fallback
        .unwrap_or(mode != ConnectionMode::ReadOnly);
    Ok(ResolvedConnectOptions {
        mode,
        routing,
        max_lag_ms: opts.max_lag_ms,
        allow_primary_fallback,
        cluster_http_seed: opts.cluster_http_seed,
    })
}

#[derive(Clone)]
struct ConnectionTemplate {
    protocol: String,
    auth: ConnectionAuth,
    read_only: bool,
    #[cfg(feature = "redwire-tls")]
    tls: crate::redwire::TlsConfig,
}

impl std::fmt::Debug for ConnectionTemplate {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ConnectionTemplate")
            .field("protocol", &self.protocol)
            .field("auth", &self.auth)
            .field("read_only", &self.read_only)
            .finish_non_exhaustive()
    }
}

impl ConnectionTemplate {
    async fn open(&self, address: &str) -> Result<SharedTransport> {
        let target = crate::connect::parse(address)?;
        match target {
            #[cfg(feature = "grpc")]
            ConnectionTarget::Grpc { endpoint } => {
                #[cfg(feature = "redwire-tls")]
                let tls = if self.protocol == "grpcs" {
                    let mut config = tonic::transport::ClientTlsConfig::new().with_webpki_roots();
                    if let Some(ca) = &self.tls.ca_pem {
                        config = config.ca_certificate(tonic::transport::Certificate::from_pem(ca));
                    }
                    if let (Some(cert), Some(key)) =
                        (&self.tls.client_cert_pem, &self.tls.client_key_pem)
                    {
                        config = config.identity(tonic::transport::Identity::from_pem(cert, key));
                    }
                    if let Some(servername) = &self.tls.servername {
                        config = config.domain_name(servername);
                    }
                    Some(config)
                } else {
                    None
                };
                #[cfg(not(feature = "redwire-tls"))]
                let tls = None;
                let mut client = crate::grpc::GrpcClient::connect_with_tls(
                    endpoint,
                    crate::grpc::DEFAULT_POOL_SIZE,
                    tls,
                )
                .await?;
                client.authenticate(&self.auth).await?;
                Ok(Arc::from(transport::grpc(client)))
            }
            #[cfg(feature = "http")]
            ConnectionTarget::Http { .. } => {
                let mut options =
                    crate::http::HttpOptions::new(address).with_read_only(self.read_only);
                match &self.auth {
                    ConnectionAuth::Bearer(token) | ConnectionAuth::ApiKey(token) => {
                        options.token = Some(token.clone())
                    }
                    _ => {}
                }
                #[cfg(feature = "redwire-tls")]
                let identity = match (&self.tls.client_cert_pem, &self.tls.client_key_pem) {
                    (Some(cert), Some(key)) => Some([cert.as_slice(), key.as_slice()].concat()),
                    (None, None) => None,
                    _ => {
                        return Err(ClientError::new(
                            ErrorCode::InvalidArgument,
                            "mTLS requires a certificate and private key",
                        ))
                    }
                };
                #[cfg(feature = "redwire-tls")]
                let mut client = crate::http::HttpClient::new_with_pem(
                    options,
                    self.tls.ca_pem.as_deref(),
                    identity.as_deref(),
                )?;
                #[cfg(not(feature = "redwire-tls"))]
                let mut client = crate::http::HttpClient::new(options)?;
                client.health().await?;
                if let ConnectionAuth::Basic { user, pass } = &self.auth {
                    client.login(user, pass).await?;
                }
                Ok(Arc::from(transport::http(client)))
            }
            ConnectionTarget::RedWire { host, port, tls }
            | ConnectionTarget::WsNative { host, port, tls } => {
                let websocket = matches!(self.protocol.as_str(), "ws" | "wss");
                let auth = match &self.auth {
                    ConnectionAuth::Anonymous => Auth::Anonymous,
                    ConnectionAuth::Bearer(token) | ConnectionAuth::ApiKey(token) => {
                        Auth::Bearer(token.clone())
                    }
                    ConnectionAuth::Basic { user, pass } => Auth::Basic {
                        user: user.clone(),
                        pass: pass.clone(),
                    },
                };
                let options = ConnectOptions::new(host, port)
                    .with_auth(auth)
                    .with_read_only(self.read_only);
                #[cfg(feature = "redwire-tls")]
                let options = if tls {
                    options.with_tls(self.tls.clone())
                } else {
                    options
                };
                #[cfg(not(feature = "redwire-tls"))]
                if tls {
                    return Err(ClientError::feature_disabled("redwire-tls"));
                }
                if websocket {
                    #[cfg(feature = "redwire-websocket")]
                    {
                        let url = reddb_wire::routing::websocket_routing_url(address).ok_or_else(
                            || ClientError::new(ErrorCode::InvalidUri, "invalid WebSocket URI"),
                        )?;
                        return Ok(Arc::from(transport::redwire(
                            RedWireClient::connect_websocket(&url, options).await?,
                        )));
                    }
                    #[cfg(not(feature = "redwire-websocket"))]
                    return Err(ClientError::feature_disabled("redwire-websocket"));
                }
                Ok(Arc::from(transport::redwire(
                    RedWireClient::connect(options).await?,
                )))
            }
            other => Ok(Arc::from(transport::connect(other).await?)),
        }
    }
}

pub(crate) async fn connect(uri: &str) -> Result<DynTransport> {
    connect_with_options(uri, None).await
}

pub(crate) async fn connect_with_options(
    uri: &str,
    overrides: Option<ClientConnectOptions>,
) -> Result<DynTransport> {
    let spec = reddb_wire::parse_with_auth(uri).map_err(|error| {
        ClientError::new(
            if error.kind == reddb_wire::ParseErrorKind::UnsupportedScheme {
                ErrorCode::UnsupportedScheme
            } else {
                ErrorCode::InvalidUri
            },
            error.message,
        )
    })?;
    if matches!(
        spec.target,
        ConnectionTarget::Memory | ConnectionTarget::Temporary | ConnectionTarget::File { .. }
    ) {
        return transport::connect(spec.target).await;
    }
    let parsed = reddb_wire::routing::routing_uri(uri, &spec.target)
        .map_err(|error| ClientError::new(ErrorCode::InvalidUri, error.message))?;
    let resolved = resolve_connect_options(parsed.query_pairs(), overrides)?;
    let protocol = parsed.protocol.clone();
    let mut auth = spec.auth;
    if matches!(auth, ConnectionAuth::Anonymous) {
        if let Some((_, token)) = parsed
            .query_pairs()
            .find(|(key, _)| matches!(*key, "token" | "apiKey" | "api_key"))
        {
            auth = ConnectionAuth::Bearer(token.to_owned());
        }
    }
    let mut replicas = Vec::new();
    let mut seed = match spec.target {
        ConnectionTarget::Grpc { endpoint } => grpc_address(&endpoint, &protocol),
        ConnectionTarget::GrpcCluster {
            primary,
            replicas: addresses,
            ..
        } => {
            replicas = addresses
                .iter()
                .map(|address| grpc_address(address, &protocol))
                .collect();
            grpc_address(&primary, &protocol)
        }
        ConnectionTarget::Http { base_url } => base_url,
        ConnectionTarget::RedWire { host, port, .. }
        | ConnectionTarget::WsNative { host, port, .. } => format!("{protocol}://{host}:{port}"),
        _ => unreachable!("embedded targets returned before remote parsing"),
    };
    if matches!(protocol.as_str(), "http" | "https" | "ws" | "wss")
        && !matches!(parsed.path(), "" | "/")
    {
        seed.push_str(parsed.path());
    }
    let force_primary = parsed.query_pairs().any(|(key, value)| {
        key.eq_ignore_ascii_case("route") && value.eq_ignore_ascii_case("primary")
    });
    #[cfg(feature = "redwire-tls")]
    let tls = {
        let parameter = |name: &str| {
            parsed
                .query_pairs()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| value.to_owned())
        };
        let ca = parameter("ca");
        let cert = parameter("cert");
        let key = parameter("key");
        let mut tls = crate::redwire::TlsConfig::from_files(
            ca.as_deref().map(std::path::Path::new),
            cert.as_deref().map(std::path::Path::new),
            key.as_deref().map(std::path::Path::new),
        )?;
        tls.servername = parameter("servername");
        tls
    };
    let template = ConnectionTemplate {
        protocol,
        auth,
        read_only: resolved.mode == ConnectionMode::ReadOnly,
        #[cfg(feature = "redwire-tls")]
        tls,
    };
    let client = template.open(&seed).await?;
    let initial_effective = match resolved.routing {
        RoutingMode::SingleEndpoint => RoutingMode::SingleEndpoint,
        RoutingMode::Direct | RoutingMode::Auto => RoutingMode::Direct,
    };
    let membership = ClusterMembership::from_uri_addresses(seed.clone(), replicas);
    let health = HealthAwareRouter::new(membership.clone());
    let router = RemoteRouter {
        template,
        force_primary,
        mode: resolved.mode,
        requested_routing: resolved.routing,
        effective_routing: AtomicU8::new(initial_effective.to_u8()),
        max_lag_ms: resolved.max_lag_ms,
        allow_primary_fallback: resolved.allow_primary_fallback,
        cluster_http_seed: resolved.cluster_http_seed,
        replica_rr: AtomicUsize::new(0),
        state: Mutex::new(RoutingState {
            seed: seed.clone(),
            membership,
            clients: BTreeMap::from([(seed, client)]),
            cluster_cache: RoutingCache::new(),
            last_refresh: None,
            health,
            transaction: None,
            session: None,
            closed: false,
        }),
    };
    match resolved.routing {
        RoutingMode::SingleEndpoint => {
            // Single-endpoint mode pins strictly to the seed and never dials
            // advertised peer addresses.
        }
        RoutingMode::Direct => {
            let mut state = router.state.lock().await;
            router.refresh(&mut state).await;
        }
        RoutingMode::Auto => {
            let mut state = router.state.lock().await;
            router.probe_auto_routing(&mut state).await;
        }
    }
    Ok(Box::new(router))
}

fn grpc_address(address: &str, protocol: &str) -> String {
    format!(
        "{protocol}://{}",
        address
            .strip_prefix("http://")
            .or_else(|| address.strip_prefix("https://"))
            .unwrap_or(address)
    )
}

#[derive(Debug)]
struct RoutingState {
    seed: String,
    membership: ClusterMembership,
    clients: BTreeMap<String, SharedTransport>,
    cluster_cache: RoutingCache,
    last_refresh: Option<Instant>,
    health: HealthAwareRouter,
    transaction: Option<String>,
    session: Option<String>,
    closed: bool,
}

#[derive(Debug)]
struct RemoteRouter {
    template: ConnectionTemplate,
    force_primary: bool,
    mode: ConnectionMode,
    requested_routing: RoutingMode,
    effective_routing: AtomicU8,
    max_lag_ms: Option<u64>,
    allow_primary_fallback: bool,
    cluster_http_seed: Option<String>,
    replica_rr: AtomicUsize,
    state: Mutex<RoutingState>,
}

#[derive(Debug, Default)]
struct ProbeSummary {
    saw_topology: bool,
    advertised_remote_peers: usize,
    reachable_remote_peers: usize,
}

struct SelectedEndpoint {
    address: String,
    endpoint: SharedTransport,
    is_primary: bool,
    fell_back: bool,
}

fn parse_topology_range_json(
    raw: &serde_json::Value,
    owner_addr: String,
    hot_mirror_replica_addrs: Vec<String>,
) -> Result<ClusterRangeRoute> {
    ClusterRangeRoute::from_topology_json(raw, owner_addr, hot_mirror_replica_addrs)
        .map_err(|err| ClientError::new(ErrorCode::Protocol, err))
}

fn is_rebootstrap_error(error: &ClientError) -> bool {
    error
        .message
        .to_ascii_lowercase()
        .contains("re-bootstrapping")
}

impl RemoteRouter {
    fn current_routing_mode(&self) -> RoutingMode {
        RoutingMode::from_u8(self.effective_routing.load(Ordering::Acquire))
    }

    fn is_single_endpoint(&self) -> bool {
        self.current_routing_mode() == RoutingMode::SingleEndpoint
    }

    fn reject_if_read_only_mutation(&self, reason: &str) -> Result<()> {
        if self.mode == ConnectionMode::ReadOnly {
            return Err(ClientError::new(ErrorCode::ReadOnly, reason));
        }
        Ok(())
    }

    fn check_sql_for_connection_mode(&self, sql: &str) -> Result<()> {
        if self.mode != ConnectionMode::ReadOnly {
            return Ok(());
        }
        let route = sql_route(sql);
        if route == SqlRoute::Replica || route == SqlRoute::End {
            return Ok(());
        }
        if route == SqlRoute::Begin {
            let upper = sql.to_ascii_uppercase();
            if upper.contains("READ ONLY") && !upper.contains("READ WRITE") {
                return Ok(());
            }
        }
        Err(ClientError::new(
            ErrorCode::ReadOnly,
            "read-only connection rejected mutating or read-write SQL statement",
        ))
    }

    fn supports_causal_queries(&self) -> bool {
        matches!(self.template.protocol.as_str(), "grpc" | "grpcs")
    }

    fn ensure_causal_supported(&self, options: Option<&QueryOptions>) -> Result<()> {
        if let Some(QueryOptions {
            consistency: ReadConsistency::Causal { .. },
        }) = options
        {
            if !self.supports_causal_queries() {
                return Err(ClientError::new(
                    ErrorCode::ConsistencyUnsupported,
                    format!(
                        "the {} transport cannot verify causal read bookmarks (term + LSN) server-side; use grpc:// or grpcs:// for ReadConsistency::Causal",
                        self.template.protocol
                    ),
                ));
            }
        }
        Ok(())
    }
    async fn endpoint(&self, state: &mut RoutingState, address: &str) -> Result<SharedTransport> {
        if state.closed {
            return Err(ClientError::new(
                ErrorCode::ClientClosed,
                "connection is closed",
            ));
        }
        if let Some(client) = state.clients.get(address) {
            return Ok(Arc::clone(client));
        }
        let client = tokio::time::timeout(Duration::from_secs(5), self.template.open(address))
            .await
            .map_err(|_| ClientError::new(ErrorCode::Network, "endpoint connection timed out"))??;
        state
            .clients
            .insert(address.to_string(), Arc::clone(&client));
        Ok(client)
    }

    async fn refresh(&self, state: &mut RoutingState) {
        if self.is_single_endpoint()
            || state.closed
            || state.transaction.is_some()
            || state.session.is_some()
        {
            return;
        }
        state.last_refresh = Some(Instant::now());
        let pr_probe = self.refresh_membership(state).await;
        if self.cluster_http_seed.is_some() || !pr_probe.saw_topology {
            let _ = self.refresh_cluster_topology(state).await;
        }
    }

    async fn probe_auto_routing(&self, state: &mut RoutingState) {
        state.last_refresh = Some(Instant::now());
        let pr_probe = self.refresh_membership(state).await;
        let cluster_probe = if self.cluster_http_seed.is_some() || !pr_probe.saw_topology {
            self.refresh_cluster_topology(state).await
        } else {
            ProbeSummary::default()
        };
        let saw_any = pr_probe.saw_topology || cluster_probe.saw_topology;
        let advertised_remote =
            pr_probe.advertised_remote_peers + cluster_probe.advertised_remote_peers;
        let reachable_remote =
            pr_probe.reachable_remote_peers + cluster_probe.reachable_remote_peers;

        if !saw_any || (advertised_remote > 0 && reachable_remote == 0) {
            // Degrade cleanly to SingleEndpoint when topology is unavailable or
            // every advertised remote peer is unreachable / TLS-unsafe (e.g.
            // private VPC IPs behind a load balancer) so subsequent queries
            // pin to the seed with zero dial storms.
            self.effective_routing
                .store(RoutingMode::SingleEndpoint.to_u8(), Ordering::Release);
            let seed = state.seed.clone();
            state.membership = ClusterMembership::from_uri_addresses(seed.clone(), Vec::new());
            state.health.update_membership(state.membership.clone());
            state.cluster_cache = RoutingCache::new();
            state
                .clients
                .retain(|addr, client| addr == &seed || Arc::strong_count(client) > 1);
        } else {
            self.effective_routing
                .store(RoutingMode::Direct.to_u8(), Ordering::Release);
        }
    }

    async fn refresh_membership(&self, state: &mut RoutingState) -> ProbeSummary {
        let mut summary = ProbeSummary::default();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let mut candidates = vec![state.membership.primary.addr.clone(), state.seed.clone()];
        candidates.extend(state.membership.replica_addrs());
        let mut index = 0;
        while index < candidates.len().min(258) && tokio::time::Instant::now() < deadline {
            let address = candidates[index].clone();
            index += 1;
            // Discovery owns a separate connection: a cancelled refresh must
            // never leave a topology response queued ahead of a user query.
            let discovery = async {
                let client = self.template.open(&address).await?;
                client.topology(&self.template.protocol).await
            };
            let Ok(Ok(Some(mut membership))) = tokio::time::timeout_at(deadline, discovery).await
            else {
                continue;
            };
            summary.saw_topology = true;
            let raw_primary = membership.primary.addr.clone();
            let raw_replica_count = membership.replicas.len();
            let primary = match routing_endpoint(&self.template.protocol, &raw_primary) {
                Some(valid) => valid,
                None => {
                    if raw_primary != state.seed {
                        summary.advertised_remote_peers += 1;
                    }
                    summary.advertised_remote_peers += raw_replica_count;
                    continue;
                }
            };
            if primary != state.seed {
                summary.advertised_remote_peers += 1;
            }
            membership.primary.addr = primary.clone();
            let mut valid_replicas = Vec::with_capacity(membership.replicas.len());
            for mut replica in std::mem::take(&mut membership.replicas) {
                if replica.addr != state.seed {
                    summary.advertised_remote_peers += 1;
                }
                if let Some(normalized) = routing_endpoint(&self.template.protocol, &replica.addr) {
                    replica.addr = normalized;
                    valid_replicas.push(replica);
                }
            }
            membership.replicas = valid_replicas;
            if primary != address && !candidates.contains(&primary) {
                candidates.push(primary.clone());
            }
            // Connect the next writer before publishing its membership.
            if !matches!(
                tokio::time::timeout_at(deadline, self.endpoint(state, &primary)).await,
                Ok(Ok(_))
            ) {
                continue;
            }
            if primary != state.seed {
                summary.reachable_remote_peers += 1;
            }
            let mut ready_replicas = Vec::with_capacity(membership.replicas.len());
            for replica in std::mem::take(&mut membership.replicas) {
                if tokio::time::Instant::now() >= deadline {
                    break;
                }
                if replica.healthy
                    && !replica.rebootstrapping
                    && matches!(
                        tokio::time::timeout_at(deadline, self.endpoint(state, &replica.addr))
                            .await,
                        Ok(Ok(_))
                    )
                {
                    if replica.addr != state.seed {
                        summary.reachable_remote_peers += 1;
                    }
                    ready_replicas.push(replica);
                }
            }
            membership.replicas = ready_replicas;
            state.health.update_membership(membership.clone());
            state.membership = membership;
            state.clients.retain(|address, client| {
                address == &state.seed
                    || address == &state.membership.primary.addr
                    || state
                        .membership
                        .replicas
                        .iter()
                        .any(|replica| &replica.addr == address)
                    || Arc::strong_count(client) > 1
            });
            if primary == address {
                for probe in state.health.endpoints_due_for_probe() {
                    if tokio::time::Instant::now() >= deadline {
                        break;
                    }
                    let success = matches!(
                        tokio::time::timeout_at(deadline, async {
                            let client = self.template.open(&probe.url).await?;
                            client.topology(&self.template.protocol).await
                        })
                        .await,
                        Ok(Ok(_))
                    );
                    state.health.record_probe_result(probe.index, success);
                }
                break;
            }
        }
        summary
    }

    async fn fetch_cluster_topology_json(&self, state: &RoutingState) -> Option<serde_json::Value> {
        let protocol = self.template.protocol.as_str();
        if matches!(protocol, "http" | "https") {
            let seed_client = state.clients.get(&state.seed)?;
            return tokio::time::timeout(
                Duration::from_secs(3),
                seed_client.cluster_topology_json(),
            )
            .await
            .ok()?
            .ok()?;
        }
        let http_seed = self.cluster_http_seed.as_deref()?;
        let base = http_seed.trim_end_matches('/').to_string();
        let url = format!("{base}/cluster/topology");
        let token = match &self.template.auth {
            ConnectionAuth::Bearer(t) | ConnectionAuth::ApiKey(t) => Some(t.clone()),
            _ => None,
        };
        tokio::task::spawn_blocking(move || {
            let config = ureq::Agent::config_builder()
                .timeout_global(Some(Duration::from_secs(3)))
                .timeout_connect(Some(Duration::from_millis(500)))
                .http_status_as_error(false)
                .build();
            let agent = ureq::Agent::new_with_config(config);
            let mut req = agent.get(&url);
            if let Some(tok) = &token {
                req = req.header("Authorization", &bearer_authorization_value(tok));
            }
            let mut resp = req.call().ok()?;
            if resp.status().as_u16() != 200 {
                return None;
            }
            let body = resp.body_mut().read_to_string().ok()?;
            serde_json::from_str::<serde_json::Value>(&body).ok()
        })
        .await
        .ok()?
    }

    async fn refresh_cluster_topology(&self, state: &mut RoutingState) -> ProbeSummary {
        let mut summary = ProbeSummary::default();
        let Some(json) = self.fetch_cluster_topology_json(state).await else {
            return summary;
        };
        let Some(ranges) = json.get("ranges").and_then(serde_json::Value::as_array) else {
            return summary;
        };
        if ranges.is_empty() {
            return summary;
        }
        summary.saw_topology = true;
        let protocol = self.template.protocol.as_str();
        let peer_addr_field = match protocol {
            "http" | "https" => "http_addr",
            "grpc" | "grpcs" => "grpc_addr",
            _ => "redwire_addr",
        };
        let owner_addr_field = match protocol {
            "http" | "https" => "owner_http_addr",
            "grpc" | "grpcs" => "owner_grpc_addr",
            _ => "owner_redwire_addr",
        };

        let mut peer_addr_by_id = HashMap::new();
        if let Some(peers) = json.get("peers").and_then(serde_json::Value::as_array) {
            for p in peers {
                if let (Some(id), Some(raw_addr)) = (
                    p.get("node_id").and_then(serde_json::Value::as_str),
                    p.get(peer_addr_field).and_then(serde_json::Value::as_str),
                ) {
                    if let Some(valid) = routing_endpoint(protocol, raw_addr) {
                        peer_addr_by_id.insert(id.to_string(), valid);
                    }
                }
            }
        }

        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        let mut parsed_routes = Vec::with_capacity(ranges.len());
        let mut probed_addrs: HashMap<String, bool> = HashMap::new();

        for r in ranges {
            let raw_owner = r
                .get(owner_addr_field)
                .and_then(serde_json::Value::as_str)
                .filter(|s| !s.is_empty())
                .or_else(|| r.get("owner_addr").and_then(serde_json::Value::as_str))
                .unwrap_or("");
            if raw_owner.is_empty() {
                continue;
            }
            let Some(owner_addr) = routing_endpoint(protocol, raw_owner) else {
                // TLS downgrade or invalid endpoint advertised: count as
                // unreachable remote peer so Auto mode degrades cleanly.
                summary.advertised_remote_peers += 1;
                continue;
            };
            if owner_addr != state.seed {
                let entry = probed_addrs.get(&owner_addr).copied();
                let ok = match entry {
                    Some(v) => v,
                    None => {
                        summary.advertised_remote_peers += 1;
                        let connected = matches!(
                            tokio::time::timeout_at(deadline, self.endpoint(state, &owner_addr))
                                .await,
                            Ok(Ok(_))
                        );
                        if connected {
                            summary.reachable_remote_peers += 1;
                        }
                        probed_addrs.insert(owner_addr.clone(), connected);
                        connected
                    }
                };
                if !ok && self.requested_routing == RoutingMode::Auto {
                    continue;
                }
            }

            let mut hot_mirror_replica_addrs = Vec::new();
            if let Some(reps) = r
                .get("hot_mirror_replicas")
                .and_then(serde_json::Value::as_array)
            {
                for rep in reps {
                    let Some(rep_str) = rep.as_str() else {
                        continue;
                    };
                    let resolved = peer_addr_by_id
                        .get(rep_str)
                        .cloned()
                        .or_else(|| routing_endpoint(protocol, rep_str));
                    let Some(rep_addr) = resolved else {
                        summary.advertised_remote_peers += 1;
                        continue;
                    };
                    if rep_addr != state.seed {
                        let entry = probed_addrs.get(&rep_addr).copied();
                        let ok = match entry {
                            Some(v) => v,
                            None => {
                                summary.advertised_remote_peers += 1;
                                let connected = matches!(
                                    tokio::time::timeout_at(
                                        deadline,
                                        self.endpoint(state, &rep_addr),
                                    )
                                    .await,
                                    Ok(Ok(_))
                                );
                                if connected {
                                    summary.reachable_remote_peers += 1;
                                }
                                probed_addrs.insert(rep_addr.clone(), connected);
                                connected
                            }
                        };
                        if !ok {
                            continue;
                        }
                    }
                    hot_mirror_replica_addrs.push(rep_addr);
                }
            }

            let Ok(parsed_route) =
                parse_topology_range_json(r, owner_addr, hot_mirror_replica_addrs)
            else {
                // Fail closed on malformed/odd-length hex bounds rather than
                // installing a partial or corrupted routing snapshot.
                return ProbeSummary::default();
            };
            parsed_routes.push(parsed_route);
        }

        if !parsed_routes.is_empty() {
            state.cluster_cache.apply_topology_ranges(parsed_routes);
        }
        summary
    }

    async fn select(
        &self,
        route: SqlRoute,
        options: Option<&QueryOptions>,
    ) -> Result<SelectedEndpoint> {
        let mut state = self.state.lock().await;
        if state.closed {
            return Err(ClientError::new(
                ErrorCode::ClientClosed,
                "connection is closed",
            ));
        }
        self.ensure_causal_supported(options)?;
        if !self.is_single_endpoint()
            && state
                .last_refresh
                .is_none_or(|last| last.elapsed() >= REFRESH_INTERVAL)
        {
            self.refresh(&mut state).await;
        }
        if self.is_single_endpoint() {
            let seed = state.seed.clone();
            if route == SqlRoute::Begin {
                state.transaction = Some(seed.clone());
            }
            if route == SqlRoute::Session {
                state.session = Some(seed.clone());
            }
            let endpoint = self.endpoint(&mut state, &seed).await?;
            return Ok(SelectedEndpoint {
                address: seed,
                endpoint,
                is_primary: true,
                fell_back: false,
            });
        }
        let primary_addr = state.membership.primary.addr.clone();
        let mut address = state
            .transaction
            .clone()
            .or_else(|| state.session.clone())
            .unwrap_or_else(|| primary_addr.clone());
        let mut picked_replica = false;
        if route == SqlRoute::Replica
            && state.transaction.is_none()
            && state.session.is_none()
            && !self.force_primary
        {
            let consistency = options.map(|options| &options.consistency);
            let mut replicas: Vec<_> = state
                .membership
                .replicas
                .iter()
                .filter(|replica| {
                    if !replica.healthy || replica.rebootstrapping {
                        return false;
                    }
                    if let Some(max_lag_ms) = self.max_lag_ms {
                        if u64::from(replica.lag_ms) > max_lag_ms {
                            return false;
                        }
                    }
                    match consistency {
                        Some(ReadConsistency::Strong) => false,
                        Some(ReadConsistency::Causal { .. }) => self.supports_causal_queries(),
                        Some(ReadConsistency::BoundedStaleness { max_lag }) => {
                            u128::from(replica.lag_ms) <= max_lag.as_millis()
                        }
                        _ => true,
                    }
                })
                .map(|replica| replica.addr.clone())
                .collect();
            if let Some(ReadConsistency::Causal { bookmark, opts }) = consistency {
                if let Some(region) = &opts.preferred_region {
                    let preferred: Vec<_> = state
                        .membership
                        .replicas
                        .iter()
                        .filter(|replica| {
                            &replica.region == region && replicas.contains(&replica.addr)
                        })
                        .map(|replica| replica.addr.clone())
                        .collect();
                    if !preferred.is_empty() {
                        replicas = preferred;
                    }
                }
                // Latency hint only: prefer replicas whose advertised frontier
                // already covers the bookmark LSN, while the server still
                // enforces exact `(term, commit_lsn)` on `QueryCausal`.
                let caught_up: Vec<_> = state
                    .membership
                    .replicas
                    .iter()
                    .filter(|replica| {
                        replica.last_applied_lsn >= bookmark.commit_lsn()
                            && replicas.contains(&replica.addr)
                    })
                    .map(|replica| replica.addr.clone())
                    .collect();
                if !caught_up.is_empty() {
                    replicas = caught_up;
                }
            }
            if !replicas.is_empty() {
                if let Some(replica_addr) = state
                    .health
                    .pick_read_url_where(|url| replicas.iter().any(|addr| addr == url))
                {
                    address = replica_addr;
                    picked_replica = true;
                }
            }
            if !picked_replica
                && self.mode == ConnectionMode::ReadOnly
                && !self.allow_primary_fallback
            {
                return Err(ClientError::new(
                    ErrorCode::ReadOnly,
                    "no healthy replica satisfies read-only routing policy and allowPrimaryFallback=false",
                ));
            }
        }
        if route == SqlRoute::Begin {
            state.transaction = Some(address.clone());
        }
        if route == SqlRoute::Session {
            state.session = Some(address.clone());
        }
        let causal_fail_closed = matches!(
            options.map(|o| &o.consistency),
            Some(ReadConsistency::Causal { opts, .. }) if opts.fallback == CausalFallback::FailClosed
        );
        let forbid_primary_fallback = causal_fail_closed || !self.allow_primary_fallback;
        let mut fell_back = false;
        let endpoint = match self.endpoint(&mut state, &address).await {
            Ok(endpoint) => endpoint,
            Err(error)
                if route == SqlRoute::Replica
                    && state.transaction.is_none()
                    && state.session.is_none()
                    && address != state.membership.primary.addr =>
            {
                state.last_refresh = None;
                state.health.observe_url(&address, Outcome::Timeout);
                state
                    .membership
                    .replicas
                    .retain(|replica| replica.addr != address);
                if forbid_primary_fallback {
                    if self.mode == ConnectionMode::ReadOnly {
                        return Err(ClientError::new(
                            ErrorCode::ReadOnly,
                            format!(
                                "replica `{address}` unavailable and allowPrimaryFallback=false: {error}"
                            ),
                        ));
                    }
                    return Err(error);
                }
                self.refresh(&mut state).await;
                address = state.membership.primary.addr.clone();
                fell_back = true;
                self.endpoint(&mut state, &address).await?
            }
            Err(error) => return Err(error),
        };
        let is_primary = address == state.membership.primary.addr;
        Ok(SelectedEndpoint {
            address,
            endpoint,
            is_primary,
            fell_back,
        })
    }

    async fn write_result<T>(&self, address: &str, result: Result<T>) -> Result<T> {
        if result
            .as_ref()
            .is_err_and(|error| matches!(error.code, ErrorCode::Network | ErrorCode::IoError))
        {
            let mut state = self.state.lock().await;
            state.last_refresh = None;
            if state.transaction.is_none() && state.session.is_none() {
                state.clients.remove(address);
            }
        }
        result
    }

    async fn query_routed(
        &self,
        sql: &str,
        params: &[Value],
        options: Option<&QueryOptions>,
    ) -> Result<QueryResult> {
        self.query_operation(sql, options, |endpoint, fallback| async move {
            match self.grpc_causal_options(options, fallback) {
                Some(options) => {
                    endpoint
                        .query_with_params_and_options(sql, params, options)
                        .await
                }
                None => endpoint.query_with(sql, params).await,
            }
        })
        .await
    }

    fn grpc_causal_options(
        &self,
        options: Option<&QueryOptions>,
        fallback: bool,
    ) -> Option<QueryOptions> {
        if !self.supports_causal_queries() {
            return None;
        }
        let ReadConsistency::Causal { bookmark, opts } = &options?.consistency else {
            return None;
        };
        let mut opts = opts.clone();
        if fallback {
            opts.deadline = Duration::ZERO;
        }
        Some(QueryOptions::causal(*bookmark, opts))
    }

    async fn query_operation<T, F, Fut>(
        &self,
        sql: &str,
        options: Option<&QueryOptions>,
        operation: F,
    ) -> Result<T>
    where
        F: Fn(SharedTransport, bool) -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        {
            let state = self.state.lock().await;
            if state.closed {
                return Err(ClientError::new(
                    ErrorCode::ClientClosed,
                    "connection is closed",
                ));
            }
        }
        self.check_sql_for_connection_mode(sql)?;
        self.ensure_causal_supported(options)?;
        let default_ro_opts =
            (options.is_none() && self.mode == ConnectionMode::ReadOnly).then(|| {
                match self.max_lag_ms {
                    Some(ms) => QueryOptions::bounded_staleness(Duration::from_millis(ms)),
                    None => QueryOptions::local(),
                }
            });
        let effective_options = options.or(default_ro_opts.as_ref());
        let route = match sql_route(sql) {
            SqlRoute::Replica if effective_options.is_none() => SqlRoute::Primary,
            route => route,
        };
        let is_causal = matches!(
            effective_options.map(|o| &o.consistency),
            Some(ReadConsistency::Causal { .. })
        );
        let causal_fail_closed = matches!(
            effective_options.map(|o| &o.consistency),
            Some(ReadConsistency::Causal { opts, .. }) if opts.fallback == CausalFallback::FailClosed
        );
        let selected = self.select(route, effective_options).await?;
        let started = Instant::now();
        let result = operation(selected.endpoint, selected.fell_back).await;
        match result {
            Ok(result) => {
                let mut state = self.state.lock().await;
                state
                    .health
                    .observe_url(&selected.address, Outcome::Rtt(started.elapsed()));
                if route == SqlRoute::End {
                    state.transaction = None;
                }
                Ok(result)
            }
            Err(error)
                if matches!(error.code, ErrorCode::Network | ErrorCode::IoError)
                    || (is_causal && is_rebootstrap_error(&error)) =>
            {
                let is_network = matches!(error.code, ErrorCode::Network | ErrorCode::IoError);
                let mut state = self.state.lock().await;
                state.last_refresh = None;
                if is_network {
                    state
                        .health
                        .observe_url(&selected.address, Outcome::Timeout);
                }
                if self.is_single_endpoint()
                    || state.transaction.is_some()
                    || state.session.is_some()
                {
                    return Err(error);
                }
                if is_network {
                    state.clients.remove(&selected.address);
                }
                // Never auto-retry writes or non-replica-routed statements.
                if route != SqlRoute::Replica {
                    return Err(error);
                }
                // Honor explicit fail-closed causal policy on deadline expiry,
                // network loss, or replica re-bootstrap.
                if causal_fail_closed {
                    return Err(error);
                }
                if !selected.is_primary {
                    state
                        .membership
                        .replicas
                        .retain(|replica| replica.addr != selected.address);
                }
                // Never fall back to primary when `allowPrimaryFallback=false`.
                if !self.allow_primary_fallback {
                    if self.mode == ConnectionMode::ReadOnly {
                        return Err(ClientError::new(
                            ErrorCode::ReadOnly,
                            format!(
                                "replica `{}` failed and allowPrimaryFallback=false: {error}",
                                selected.address
                            ),
                        ));
                    }
                    return Err(error);
                }
                // If we already fell back to primary, fail closed immediately.
                if selected.fell_back {
                    return Err(error);
                }
                self.refresh(&mut state).await;
                let primary = state.membership.primary.addr.clone();
                // Do not re-issue on the exact same primary (e.g. a primary
                // behind the causal token or rejecting a causal read).
                if selected.is_primary && primary == selected.address {
                    return Err(error);
                }
                let endpoint = self.endpoint(&mut state, &primary).await?;
                drop(state);
                operation(endpoint, true).await
            }
            Err(error) => Err(error),
        }
    }

    async fn query_for_key_routed(
        &self,
        collection: &str,
        shard_key: &[u8],
        sql: &str,
        params: &[Value],
    ) -> Result<serde_json::Value> {
        self.check_sql_for_connection_mode(sql)?;
        if self.is_single_endpoint() {
            return self.query_json(sql, params, None).await;
        }
        let is_safe_read = sql_route(sql) == SqlRoute::Replica;
        let pick_target = |state: &RoutingState| -> Result<Option<String>> {
            let Some(route) = state.cluster_cache.route_key(collection, shard_key) else {
                return Ok(None);
            };
            if self.mode == ConnectionMode::ReadOnly {
                if !route.hot_mirror_replica_addrs.is_empty() {
                    let idx = self.replica_rr.fetch_add(1, Ordering::Relaxed)
                        % route.hot_mirror_replica_addrs.len();
                    return Ok(Some(route.hot_mirror_replica_addrs[idx].clone()));
                }
                if !self.allow_primary_fallback {
                    return Err(ClientError::new(
                        ErrorCode::ReadOnly,
                        format!(
                            "no hot_mirror_replicas available for collection `{collection}` and allowPrimaryFallback=false"
                        ),
                    ));
                }
            }
            Ok(Some(route.owner_addr.clone()))
        };

        let mut target = {
            let mut state = self.state.lock().await;
            if state.closed {
                return Err(ClientError::new(
                    ErrorCode::ClientClosed,
                    "connection is closed",
                ));
            }
            if state
                .cluster_cache
                .ranges_for_collection(collection)
                .is_empty()
            {
                let _ = self.refresh_cluster_topology(&mut state).await;
            }
            match pick_target(&state)? {
                Some(addr) => addr,
                None => {
                    drop(state);
                    return self.query_json(sql, params, None).await;
                }
            }
        };

        let mut attempts = 0usize;
        loop {
            attempts += 1;
            let endpoint = {
                let mut state = self.state.lock().await;
                self.endpoint(&mut state, &target).await?
            };
            match endpoint.query_envelope_or_moved(sql, params).await {
                Ok(Ok(val)) => return Ok(val),
                Ok(Err(moved)) => {
                    crate::remote_routing::check_moved_redirect(&moved)?;
                    let next_owner = {
                        let mut state = self.state.lock().await;
                        let updated = state
                            .cluster_cache
                            .retry_owner_after_moved(&moved)
                            .to_string();
                        routing_endpoint(&self.template.protocol, &updated)
                    };
                    if attempts > MAX_MOVED_RETRIES {
                        return Err(ClientError::new(
                            ErrorCode::Protocol,
                            format!("MOVED retry budget exhausted (owner {})", moved.owner_addr),
                        ));
                    }
                    if self.mode == ConnectionMode::ReadOnly && !self.allow_primary_fallback {
                        let mut state = self.state.lock().await;
                        let _ = self.refresh_cluster_topology(&mut state).await;
                        if let Some(next_replica) = pick_target(&state)? {
                            if next_replica != target {
                                target = next_replica;
                                continue;
                            }
                        }
                        return Err(ClientError::new(
                            ErrorCode::ReadOnly,
                            format!(
                                "route MOVED to owner {} with no healthy hot_mirror_replicas and allowPrimaryFallback=false",
                                moved.owner_addr
                            ),
                        ));
                    }
                    if let Some(next) = next_owner {
                        target = next;
                        continue;
                    }
                    return Err(ClientError::new(
                        ErrorCode::Protocol,
                        format!(
                            "MOVED target `{}` violated transport/TLS boundary for `{}`",
                            moved.owner_addr, self.template.protocol
                        ),
                    ));
                }
                Err(error) => {
                    let is_network = matches!(
                        error.code,
                        ErrorCode::Network | ErrorCode::IoError | ErrorCode::ClientClosed
                    );
                    if is_network {
                        let mut state = self.state.lock().await;
                        state.clients.remove(&target);
                    }
                    // NEVER auto-retry ambiguous writes after a transport error.
                    if !is_safe_read || !is_network || attempts > MAX_MOVED_RETRIES {
                        return Err(error);
                    }
                    let mut state = self.state.lock().await;
                    let _ = self.refresh_cluster_topology(&mut state).await;
                    match pick_target(&state)? {
                        Some(next) if next != target => {
                            target = next;
                            continue;
                        }
                        _ => return Err(error),
                    }
                }
            }
        }
    }
}

#[async_trait]
impl Transport for RemoteRouter {
    async fn health_json(&self) -> Result<serde_json::Value> {
        let selected = self.select(SqlRoute::Primary, None).await?;
        self.write_result(&selected.address, selected.endpoint.health_json().await)
            .await
    }
    async fn bulk_insert_json(
        &self,
        collection: &str,
        rows: &[serde_json::Value],
    ) -> Result<BulkInsertResult> {
        self.reject_if_read_only_mutation("read-only connection rejected bulk_insert")?;
        let selected = self.select(SqlRoute::Primary, None).await?;
        self.write_result(
            &selected.address,
            selected.endpoint.bulk_insert_json(collection, rows).await,
        )
        .await
    }
    async fn query_json(
        &self,
        sql: &str,
        params: &[Value],
        options: Option<QueryOptions>,
    ) -> Result<serde_json::Value> {
        let options = options.as_ref();
        self.query_operation(sql, options, |endpoint, fallback| async move {
            endpoint
                .query_json(sql, params, self.grpc_causal_options(options, fallback))
                .await
        })
        .await
    }
    async fn query_for_key(
        &self,
        collection: &str,
        shard_key: &[u8],
        sql: &str,
        params: &[Value],
    ) -> Result<QueryResult> {
        let json = self
            .query_for_key_routed(collection, shard_key, sql, params)
            .await?;
        Ok(QueryResult::from_envelope(json))
    }
    async fn query_for_key_json(
        &self,
        collection: &str,
        shard_key: &[u8],
        sql: &str,
        params: &[Value],
    ) -> Result<serde_json::Value> {
        self.query_for_key_routed(collection, shard_key, sql, params)
            .await
    }
    fn connection_mode(&self) -> ConnectionMode {
        self.mode
    }
    fn effective_routing_mode(&self) -> Option<RoutingMode> {
        Some(self.current_routing_mode())
    }
    fn name(&self) -> &'static str {
        "remote"
    }
    async fn query(&self, sql: &str) -> Result<QueryResult> {
        self.query_routed(sql, &[], None).await
    }
    async fn query_with(&self, sql: &str, params: &[Value]) -> Result<QueryResult> {
        self.query_routed(sql, params, None).await
    }
    async fn query_with_options(&self, sql: &str, options: QueryOptions) -> Result<QueryResult> {
        self.query_routed(sql, &[], Some(&options)).await
    }
    async fn query_with_params_and_options(
        &self,
        sql: &str,
        params: &[Value],
        options: QueryOptions,
    ) -> Result<QueryResult> {
        self.query_routed(sql, params, Some(&options)).await
    }
    async fn insert(&self, collection: &str, payload: &JsonValue) -> Result<InsertResult> {
        self.reject_if_read_only_mutation("read-only connection rejected insert")?;
        let selected = self.select(SqlRoute::Primary, None).await?;
        self.write_result(
            &selected.address,
            selected.endpoint.insert(collection, payload).await,
        )
        .await
    }
    async fn bulk_insert(
        &self,
        collection: &str,
        payloads: &[JsonValue],
    ) -> Result<BulkInsertResult> {
        self.reject_if_read_only_mutation("read-only connection rejected bulk_insert")?;
        let selected = self.select(SqlRoute::Primary, None).await?;
        self.write_result(
            &selected.address,
            selected.endpoint.bulk_insert(collection, payloads).await,
        )
        .await
    }
    async fn delete(&self, collection: &str, rid: &str) -> Result<u64> {
        self.reject_if_read_only_mutation("read-only connection rejected delete")?;
        let selected = self.select(SqlRoute::Primary, None).await?;
        self.write_result(
            &selected.address,
            selected.endpoint.delete(collection, rid).await,
        )
        .await
    }
    async fn watch_kv(
        &self,
        collection: &str,
        key: &str,
        from_lsn: Option<u64>,
    ) -> Result<Vec<KvWatchEvent>> {
        self.select(SqlRoute::Primary, None)
            .await?
            .endpoint
            .watch_kv(collection, key, from_lsn)
            .await
    }
    async fn close(&self) -> Result<()> {
        let mut state = self.state.lock().await;
        state.closed = true;
        let clients = std::mem::take(&mut state.clients);
        drop(state);
        let mut result = Ok(());
        for client in clients.into_values() {
            if let Err(error) = client.close().await {
                result = Err(error);
            }
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_topology_range_json_defaults_legacy_fields_and_decodes_ordered_hex_bounds() {
        let legacy = serde_json::json!({
            "collection": "orders",
            "range_id": 1,
            "slot_start": 0,
            "slot_end": 8192,
            "owner_id": "node-1",
            "ownership_epoch": 2,
            "catalog_version": 5,
            "shard_column": "id"
        });
        let route =
            parse_topology_range_json(&legacy, "http://127.0.0.1:8001".to_string(), Vec::new())
                .expect("legacy range parses");
        assert_eq!(route.shard_key_mode, "hash");
        assert_eq!(route.lower_bound, None);
        assert_eq!(route.upper_bound, None);
        assert_eq!(route.logical_partition_id, None);

        let ordered = serde_json::json!({
            "collection": "telemetry",
            "range_id": 42,
            "shard_key_mode": "ordered",
            "lower_bound_hex": "",
            "upper_bound_hex": "657500008000000000000000",
            "logical_partition_id": "eu:h0",
            "owner_id": "node-2",
            "ownership_epoch": 3,
            "catalog_version": 7,
            "shard_column": "pk"
        });
        let ordered_route = parse_topology_range_json(
            &ordered,
            "http://127.0.0.1:8002".to_string(),
            vec!["http://127.0.0.1:8003".to_string()],
        )
        .expect("ordered range parses");
        assert!(ordered_route.is_ordered());
        assert_eq!(ordered_route.lower_bound, Some(Vec::new()));
        assert_eq!(
            ordered_route.upper_bound,
            Some(vec![
                0x65, 0x75, 0x00, 0x00, 0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00
            ])
        );
        assert_eq!(ordered_route.logical_partition_id.as_deref(), Some("eu:h0"));

        // Fail closed on odd-length or non-hex bounds.
        let bad_odd = serde_json::json!({
            "collection": "telemetry",
            "shard_key_mode": "ordered",
            "lower_bound_hex": "abc"
        });
        let err =
            parse_topology_range_json(&bad_odd, "http://127.0.0.1:8002".to_string(), Vec::new())
                .expect_err("odd-length hex must fail closed");
        assert_eq!(err.code, ErrorCode::Protocol);

        let bad_chars = serde_json::json!({
            "collection": "telemetry",
            "shard_key_mode": "ordered",
            "upper_bound_hex": "not-hex!"
        });
        let err =
            parse_topology_range_json(&bad_chars, "http://127.0.0.1:8002".to_string(), Vec::new())
                .expect_err("non-hex must fail closed");
        assert_eq!(err.code, ErrorCode::Protocol);
    }
}
