//! gRPC backend — wraps the workspace-internal connector
//! ([`crate::connector::RedDBClient`]) under the `grpc` feature.
//!
//! Design note: the connector itself is engine-free (tonic-only),
//! but the published `grpc` feature still pulls `reddb` as an
//! `optional` dep so downstream callers can use `JsonValue` shapes
//! interchangeably between embedded and remote builds. A leaner
//! proto-only path is tracked in `PLAN_DRIVERS.md`.
//!
//! All methods are genuinely async — they `.await` directly on tonic
//! futures. Callers must be in a tokio runtime (any runtime actually,
//! as long as tonic's transport stack is happy there). This crate
//! does not spin up its own runtime.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::RwLock;
use std::time::{Duration, Instant};

use crate::connector::RedDBClient;

use crate::bookmark_routing::{
    BookmarkTarget, BookmarkWaiter, CausalFallback, CausalReadOptions, QueryOptions,
    ReadConsistency, RoutingTable,
};
use crate::error::{ClientError, ErrorCode, Result};
use crate::params::Value as ParamValue;
use crate::router::{HealthAwareRouter, Outcome};
use crate::topology::ClusterMembership;
use crate::types::{BulkInsertResult, InsertResult, JsonValue, QueryResult, ValueOut};
use tokio::sync::Mutex as AsyncMutex;

/// Default per-endpoint pool size when callers don't specify one.
/// Each pooled `RedDBClient` is a clone of the same tonic channel,
/// so this controls client-side dispatch parallelism, not the
/// number of TCP connections (tonic multiplexes internally).
pub const DEFAULT_POOL_SIZE: usize = 4;

/// Async handle to a remote RedDB server over gRPC.
///
/// Internally either a single-endpoint client or a primary +
/// read-replica cluster. Writes and arbitrary queries always go to the
/// primary. Explicitly local reads use health-aware replica selection (or the
/// primary when the replica pool is empty / `force_primary` is set).
pub struct GrpcClient {
    /// Active primary, replica pools, and the membership that names them.
    /// They move under one lock so a request cannot observe a promoted
    /// primary paired with the previous membership (or vice versa).
    topology: RwLock<TopologyState>,
    /// URI seed retained for the backwards-compatible `endpoint()` diagnostic.
    seed_endpoint: String,
    /// Serializes endpoint dialing and topology publication. No synchronous
    /// topology lock is held while a new endpoint is being connected.
    topology_update: AsyncMutex<()>,
    /// Round-robin counter for replica selection. Wraps cleanly
    /// (`Relaxed` is fine — exact ordering doesn't matter; spreading
    /// load across replicas does).
    ///
    /// Retained as a fallback for the all-equal-weight cold-start
    /// path; the primary selection logic now lives in
    /// [`crate::router::HealthAwareRouter`].
    #[allow(dead_code)]
    next_replica: AtomicUsize,
    /// `?route=primary` opt-out. When true, every operation hits the
    /// primary regardless of method type.
    force_primary: bool,
    /// Per-endpoint pool size, threaded through topology discovery so
    /// newly-discovered replicas inherit the same `Endpoint::connect`
    /// pool size the original cluster was built with.
    pool_size: usize,
    /// Health-aware routing state (issue #171). Replaces the dumb
    /// modulo round-robin with EWMA-RTT + circuit breaker per
    /// endpoint. Behind an `RwLock` so [`update_membership`] can
    /// swap the membership snapshot without poisoning hot reads.
    router: RwLock<HealthAwareRouter>,
}

struct TopologyState {
    primary: Endpoint,
    replicas: Vec<Endpoint>,
    membership: ClusterMembership,
}

/// One remote endpoint plus a fixed pool of `RedDBClient` clones.
///
/// Each call picks `pool[next.fetch_add(1) % pool.len()]` and
/// dispatches against a fresh clone of that slot. Tonic clients are
/// cheap to clone (just an `Arc`-bumped channel handle), so the per-
/// call clone is effectively free; the pool gives N-way client-side
/// parallelism that the legacy `Mutex<RedDBClient>` couldn't.
struct Endpoint {
    url: String,
    pool: Vec<RedDBClient>,
    next: AtomicUsize,
}

impl Endpoint {
    async fn connect(url: String, pool_size: usize) -> Result<Self> {
        Self::connect_with_tls(url, pool_size, None).await
    }

    async fn connect_with_tls(
        url: String,
        pool_size: usize,
        tls: Option<tonic::transport::ClientTlsConfig>,
    ) -> Result<Self> {
        // `pool_size == 0` is a misconfiguration; clamp to 1 so we
        // still return a working client (matches the legacy single-
        // mutex path).
        let n = pool_size.max(1);
        let head = if let Some(tls) = tls {
            let endpoint = tonic::transport::Endpoint::from_shared(url.clone())
                .and_then(|endpoint| endpoint.tcp_nodelay(true).tls_config(tls))
                .map_err(|error| ClientError::new(ErrorCode::IoError, error.to_string()))?;
            let channel = endpoint
                .connect()
                .await
                .map_err(|error| ClientError::new(ErrorCode::IoError, error.to_string()))?;
            RedDBClient::from_channel(url.clone(), None, channel)
        } else {
            RedDBClient::connect(&url, None).await.map_err(|error| {
                ClientError::new(ErrorCode::IoError, format!("connect {url}: {error}"))
            })?
        };
        let mut pool = Vec::with_capacity(n);
        for _ in 0..(n - 1) {
            pool.push(head.clone());
        }
        pool.push(head);
        Ok(Self {
            url,
            pool,
            next: AtomicUsize::new(0),
        })
    }

    /// Round-robin pick + clone. Returns an owned `RedDBClient` so
    /// callers can `&mut` it without holding any lock.
    fn pick(&self) -> RedDBClient {
        // Length is >= 1 by construction (see `connect`).
        let idx = self.next.fetch_add(1, Ordering::Relaxed) % self.pool.len();
        self.pool[idx].clone()
    }

    fn clone_pool(&self) -> Self {
        Self {
            url: self.url.clone(),
            pool: self.pool.clone(),
            next: AtomicUsize::new(self.next.load(Ordering::Relaxed)),
        }
    }
}

fn take_endpoint(endpoints: &mut Vec<Endpoint>, url: &str) -> Option<Endpoint> {
    let index = endpoints.iter().position(|endpoint| endpoint.url == url)?;
    Some(endpoints.swap_remove(index))
}

impl std::fmt::Debug for GrpcClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let topology = self.topology.read().unwrap();
        let replicas: Vec<&str> = topology.replicas.iter().map(|e| e.url.as_str()).collect();
        f.debug_struct("GrpcClient")
            .field("primary", &topology.primary.url)
            .field("replicas", &replicas)
            .field("force_primary", &self.force_primary)
            .finish()
    }
}

impl GrpcClient {
    pub(crate) async fn authenticate(&mut self, auth: &reddb_wire::ConnectionAuth) -> Result<()> {
        use reddb_wire::ConnectionAuth;
        let token = match auth {
            ConnectionAuth::Anonymous => return Ok(()),
            ConnectionAuth::Bearer(token) | ConnectionAuth::ApiKey(token) => token.clone(),
            ConnectionAuth::Basic { user, pass } => {
                let result = self.topology.get_mut().unwrap().primary.pool[0]
                    .login(user, pass)
                    .await
                    .map_err(|error| ClientError::new(ErrorCode::AuthRefused, error.to_string()))?;
                serde_json::from_str::<serde_json::Value>(&result)
                    .ok()
                    .and_then(|value| {
                        value
                            .get("token")
                            .and_then(serde_json::Value::as_str)
                            .map(str::to_string)
                    })
                    .ok_or_else(|| {
                        ClientError::new(ErrorCode::AuthRefused, "login omitted token")
                    })?
            }
        };
        for client in &mut self.topology.get_mut().unwrap().primary.pool {
            client.set_token(token.clone());
        }
        Ok(())
    }

    pub(crate) async fn topology_for_transport(
        &self,
        protocol: &str,
    ) -> Result<Option<ClusterMembership>> {
        let bytes = self
            .primary_client()
            .topology_for_transport(protocol)
            .await
            .map_err(|error| ClientError::new(ErrorCode::Network, error.to_string()))?;
        reddb_wire::decode_topology(&bytes)
            .map(|topology| {
                topology.map(|topology| crate::topology::TopologyConsumer::consume(topology, None))
            })
            .map_err(|error| ClientError::new(ErrorCode::Protocol, error.to_string()))
    }

    /// Single-host gRPC client. Equivalent to
    /// `connect_cluster(endpoint, &[], false)` with the default pool
    /// size.
    pub async fn connect(endpoint: String) -> Result<Self> {
        Self::connect_with_pool_size(endpoint, DEFAULT_POOL_SIZE).await
    }

    /// Single-host gRPC client with an explicit per-endpoint pool
    /// size. `pool_size = 1` is kept as a sanity fallback that
    /// disables the round-robin pool (one client clone per
    /// endpoint); the underlying tonic channel still multiplexes
    /// requests, so it behaves like the legacy single-channel path
    /// without the legacy `Mutex` serialization.
    pub async fn connect_with_pool_size(endpoint: String, pool_size: usize) -> Result<Self> {
        Self::connect_with_tls(endpoint, pool_size, None).await
    }

    pub(crate) async fn connect_with_tls(
        endpoint: String,
        pool_size: usize,
        tls: Option<tonic::transport::ClientTlsConfig>,
    ) -> Result<Self> {
        let primary = Endpoint::connect_with_tls(endpoint, pool_size, tls).await?;
        let membership = ClusterMembership::from_uri_addresses(primary.url.clone(), Vec::new());
        let seed_endpoint = primary.url.clone();
        let router = RwLock::new(HealthAwareRouter::with_force_primary(
            membership.clone(),
            true,
        ));
        Ok(Self {
            topology: RwLock::new(TopologyState {
                primary,
                replicas: Vec::new(),
                membership,
            }),
            seed_endpoint,
            topology_update: AsyncMutex::new(()),
            next_replica: AtomicUsize::new(0),
            force_primary: true,
            pool_size,
            router,
        })
    }

    /// Multi-host gRPC client. Writes and arbitrary queries go to `primary`;
    /// explicitly local reads use health-aware selection across `replicas`
    /// unless `force_primary` is set (equivalent to passing
    /// `?route=primary` in the URI).
    pub async fn connect_cluster(
        primary: String,
        replicas: Vec<String>,
        force_primary: bool,
    ) -> Result<Self> {
        Self::connect_cluster_with_pool_size(primary, replicas, force_primary, DEFAULT_POOL_SIZE)
            .await
    }

    /// Multi-host gRPC client with an explicit per-endpoint pool
    /// size. The same `pool_size` is applied to every endpoint
    /// (primary + replicas).
    pub async fn connect_cluster_with_pool_size(
        primary: String,
        replicas: Vec<String>,
        force_primary: bool,
        pool_size: usize,
    ) -> Result<Self> {
        let primary_ep = Endpoint::connect(primary, pool_size).await?;
        let mut replica_eps = Vec::with_capacity(replicas.len());
        for url in replicas {
            replica_eps.push(Endpoint::connect(url, pool_size).await?);
        }
        let membership = ClusterMembership::from_uri_addresses(
            primary_ep.url.clone(),
            replica_eps.iter().map(|e| e.url.clone()).collect(),
        );
        let seed_endpoint = primary_ep.url.clone();
        let router = RwLock::new(HealthAwareRouter::with_force_primary(
            membership.clone(),
            force_primary,
        ));
        Ok(Self {
            topology: RwLock::new(TopologyState {
                primary: primary_ep,
                replicas: replica_eps,
                membership,
            }),
            seed_endpoint,
            topology_update: AsyncMutex::new(()),
            next_replica: AtomicUsize::new(0),
            force_primary,
            pool_size,
            router,
        })
    }

    /// Diagnostic: URI seed used to create this client.
    ///
    /// Use [`Self::active_endpoint`] when topology refresh may have promoted a
    /// different primary. This method retains its borrowed return type for
    /// source compatibility with existing callers.
    pub fn endpoint(&self) -> &str {
        &self.seed_endpoint
    }

    /// Diagnostic: primary URL from the latest applied topology.
    pub fn active_endpoint(&self) -> String {
        self.topology.read().unwrap().primary.url.clone()
    }

    /// Diagnostic: replica URLs in declaration order. Cloned because
    /// the inner pool sits behind an `RwLock` that we don't want to
    /// hand out a borrow of.
    pub fn replica_endpoints(&self) -> Vec<String> {
        self.topology
            .read()
            .unwrap()
            .replicas
            .iter()
            .map(|e| e.url.clone())
            .collect()
    }

    /// Pick a healthy endpoint for an explicitly declared local read.
    fn read_endpoint(&self) -> (RedDBClient, usize) {
        let idx = self.router.read().unwrap().pick_read_index();
        let topology = self.topology.read().unwrap();
        if idx == 0 {
            return (topology.primary.pick(), 0);
        }
        match topology.replicas.get(idx - 1) {
            Some(endpoint) => (endpoint.pick(), idx),
            // Topology and health publication use separate locks. A reader in
            // the narrow hand-off window fails safe to the active primary.
            None => (topology.primary.pick(), 0),
        }
    }

    fn endpoint_by_addr(&self, addr: &str) -> (RedDBClient, usize) {
        let topology = self.topology.read().unwrap();
        if addr == topology.primary.url {
            return (topology.primary.pick(), 0);
        }
        match topology
            .replicas
            .iter()
            .enumerate()
            .find(|(_, ep)| ep.url == addr)
        {
            Some((idx, ep)) => (ep.pick(), idx + 1),
            None => (topology.primary.pick(), 0),
        }
    }

    fn primary_client(&self) -> RedDBClient {
        self.topology.read().unwrap().primary.pick()
    }

    /// Refresh routing state from a new canonical cluster membership.
    pub fn update_membership(&self, new_membership: ClusterMembership) {
        self.router
            .write()
            .unwrap()
            .update_membership(new_membership.clone());
        self.topology.write().unwrap().membership = new_membership;
    }

    /// Refresh the live replica pool from a topology advertisement.
    ///
    /// Walks `addrs` (the canonical "primary-first, then replicas"
    /// order from `crate::topology::ClusterMembership`), opens any
    /// new endpoints that aren't already in the pool, and drops the
    /// ones that disappeared. Existing endpoints keep their pool +
    /// connection state untouched. The router is then updated in
    /// lockstep so `pick_read_index()` only returns indices that map
    /// onto live `Endpoint`s.
    ///
    /// This is the only hook the topology refresh loop needs: the
    /// caller decodes `TopologyReply.topology_bytes` via
    /// [`crate::topology::TopologyConsumer`] and hands the resulting
    /// [`ClusterMembership`] straight in here.
    pub async fn apply_membership(&self, membership: &ClusterMembership) -> Result<()> {
        let _update = self.topology_update.lock().await;
        let replica_addrs = membership.replica_addrs();
        let mut existing = {
            let topology = self.topology.read().unwrap();
            let mut endpoints = Vec::with_capacity(topology.replicas.len() + 1);
            endpoints.push(topology.primary.clone_pool());
            endpoints.extend(topology.replicas.iter().map(Endpoint::clone_pool));
            endpoints
        };

        let next_primary =
            if let Some(endpoint) = take_endpoint(&mut existing, &membership.primary.addr) {
                endpoint
            } else {
                Endpoint::connect(membership.primary.addr.clone(), self.pool_size).await?
            };

        // Preserve existing tonic channels and dial only new addresses.
        let mut next: Vec<Endpoint> = Vec::with_capacity(replica_addrs.len());
        for url in &replica_addrs {
            if let Some(endpoint) = take_endpoint(&mut existing, url) {
                next.push(endpoint);
            } else {
                next.push(Endpoint::connect(url.clone(), self.pool_size).await?);
            }
        }
        // Publish the endpoint pools and the membership that names them as one
        // snapshot. In-flight RPCs already own a channel clone and may finish.
        {
            let mut topology = self.topology.write().unwrap();
            *topology = TopologyState {
                primary: next_primary,
                replicas: next,
                membership: membership.clone(),
            };
        }
        // Sync the router's view of membership so its index space
        // matches the pool's index space.
        self.router
            .write()
            .unwrap()
            .update_membership(membership.clone());
        Ok(())
    }

    /// Backwards-compatible adapter for callers that still hand the
    /// topology in split string form. The canonical path is
    /// [`Self::apply_membership`].
    pub async fn apply_topology(&self, primary_addr: &str, replica_addrs: &[String]) -> Result<()> {
        let membership =
            ClusterMembership::from_uri_addresses(primary_addr.to_string(), replica_addrs.to_vec());
        self.apply_membership(&membership).await
    }

    /// Fetch a topology snapshot from the primary and apply it via
    /// [`Self::apply_membership`]. Convenience for tests and the
    /// background refresh loop.
    pub async fn refresh_topology(&self) -> Result<()> {
        let mut client = self.primary_client();
        let bytes = client
            .topology()
            .await
            .map_err(|e| ClientError::new(ErrorCode::IoError, format!("topology rpc: {e}")))?;
        let membership =
            crate::topology::TopologyConsumer::consume_bytes(&bytes, None).map_err(|e| {
                ClientError::new(ErrorCode::QueryError, format!("decode topology: {e}"))
            })?;
        self.apply_membership(&membership).await
    }

    /// Record an observation against an endpoint by index. Exposed
    /// for the probe loop and integration tests.
    pub(crate) fn observe(&self, idx: usize, outcome: Outcome) {
        self.router.read().unwrap().observe_index(idx, outcome);
    }

    /// Execute SQL against the primary.
    ///
    /// RedDB permits effectful statements whose first token is `SELECT`
    /// (for example operational registration and refresh functions), so a
    /// thin client cannot safely infer whether arbitrary SQL is read-only.
    /// Call [`Self::query_with_options`] to explicitly opt a read into replica
    /// routing.
    pub async fn query(&self, sql: &str) -> Result<QueryResult> {
        let mut client = self.primary_client();
        self.query_on_endpoint(&mut client, 0, sql).await
    }

    pub async fn query_with_options(
        &self,
        sql: &str,
        options: QueryOptions,
    ) -> Result<QueryResult> {
        self.query_with_params_and_options(sql, &[], options).await
    }

    pub async fn query_with_params_and_options(
        &self,
        sql: &str,
        params: &[ParamValue],
        options: QueryOptions,
    ) -> Result<QueryResult> {
        if matches!(
            &options.consistency,
            crate::bookmark_routing::ReadConsistency::Local
        ) {
            let (mut client, idx) = self.read_endpoint();
            return self
                .query_on_endpoint_with_params(&mut client, idx, sql, params)
                .await;
        }
        if let ReadConsistency::Causal { bookmark, opts } = options.consistency {
            return decode_query_reply(
                self.causal_query_reply(sql, params, bookmark, &opts)
                    .await?,
            );
        }
        let membership = self.topology.read().unwrap().membership.clone();
        let table = RoutingTable::from_membership(membership, 0);
        let mut waiter = MembershipFrontierWaiter::new(&self.topology);
        let decision = table.route_read(&options, &mut waiter);
        let (mut client, idx) = self.endpoint_by_addr(&decision.endpoint.addr);
        self.query_on_endpoint_with_params(&mut client, idx, sql, params)
            .await
    }

    pub async fn query_causal(
        &self,
        sql: &str,
        bookmark: BookmarkTarget,
        opts: CausalReadOptions,
    ) -> Result<QueryResult> {
        decode_query_reply(self.causal_query_reply(sql, &[], bookmark, &opts).await?)
    }

    async fn causal_query_reply(
        &self,
        sql: &str,
        params: &[ParamValue],
        bookmark: BookmarkTarget,
        opts: &CausalReadOptions,
    ) -> Result<reddb_grpc_proto::QueryReply> {
        let (mut client, index, fallback) = if self.force_primary {
            (self.primary_client(), 0, None)
        } else {
            let membership = self.topology.read().unwrap().membership.clone();
            let table = RoutingTable::from_membership(membership, bookmark.term());
            let (target, fallback) =
                table.causal_rpc_endpoints(bookmark, opts.preferred_region.as_deref());
            let (client, index) = self.endpoint_by_addr(&target.addr);
            let fallback = match opts.fallback {
                CausalFallback::Primary => fallback,
                CausalFallback::FailClosed => None,
            };
            (client, index, fallback)
        };
        let started = Instant::now();
        let reply = match client
            .query_causal_reply(sql, params_to_grpc_values(params), bookmark, opts.deadline)
            .await
        {
            Ok(reply) => {
                self.observe(index, Outcome::Rtt(started.elapsed()));
                reply
            }
            Err(error)
                if fallback.is_some()
                    && (error.code() == tonic::Code::DeadlineExceeded
                        || is_rebootstrap_status(&error)) =>
            {
                let target = fallback.expect("fallback selected for timed out target");
                let (mut client, index) = self.endpoint_by_addr(&target.addr);
                let started = Instant::now();
                let reply = client
                    .query_causal_reply(
                        sql,
                        params_to_grpc_values(params),
                        bookmark,
                        Duration::ZERO,
                    )
                    .await
                    .map_err(causal_rpc_error)?;
                self.observe(index, Outcome::Rtt(started.elapsed()));
                reply
            }
            Err(error) => return Err(causal_rpc_error(error)),
        };
        reply
            .query
            .ok_or_else(|| ClientError::new(ErrorCode::Protocol, "missing causal query result"))
    }

    async fn query_on_endpoint_with_params(
        &self,
        client: &mut RedDBClient,
        idx: usize,
        sql: &str,
        params: &[ParamValue],
    ) -> Result<QueryResult> {
        if params.is_empty() {
            return self.query_on_endpoint(client, idx, sql).await;
        }
        let grpc_params = params_to_grpc_values(params);
        let started = Instant::now();
        let reply = match client.query_reply_with_params(sql, grpc_params).await {
            Ok(r) => {
                self.observe(idx, Outcome::Rtt(started.elapsed()));
                r
            }
            Err(e) => {
                self.observe(idx, Outcome::Timeout);
                return Err(query_rpc_error(e));
            }
        };
        decode_query_reply(reply)
    }

    async fn query_on_endpoint(
        &self,
        client: &mut RedDBClient,
        idx: usize,
        sql: &str,
    ) -> Result<QueryResult> {
        let started = Instant::now();
        let reply = match client.query_reply(sql).await {
            Ok(r) => {
                self.observe(idx, Outcome::Rtt(started.elapsed()));
                r
            }
            Err(e) => {
                // Treat any RPC error as a wire-level failure for
                // the circuit breaker. Tonic does not expose a
                // dedicated timeout variant we can match on without
                // pulling more deps; the breaker's K=3 threshold
                // tolerates the occasional false positive (a
                // QueryError that happens to be application-level).
                self.observe(idx, Outcome::Timeout);
                return Err(query_rpc_error(e));
            }
        };
        decode_query_reply(reply)
    }

    pub async fn query_with(&self, sql: &str, params: &[ParamValue]) -> Result<QueryResult> {
        if params.is_empty() {
            return self.query(sql).await;
        }
        let grpc_params = params_to_grpc_values(params);
        // Parameter binding does not make arbitrary SQL safe to classify as a
        // read. Keep the same primary-only contract as `query`; callers that
        // need replica routing use `query_with_options`.
        let mut client = self.primary_client();
        let started = Instant::now();
        let reply = match client.query_reply_with_params(sql, grpc_params).await {
            Ok(r) => {
                self.observe(0, Outcome::Rtt(started.elapsed()));
                r
            }
            Err(e) => {
                self.observe(0, Outcome::Timeout);
                return Err(query_rpc_error(e));
            }
        };
        let mut result = parse_query_json(&reply.result_json)?;
        if result.affected == 0 {
            result.affected = reply.affected_rows;
        }
        Ok(result)
    }

    pub async fn query_json(&self, sql: &str, params: &[ParamValue]) -> Result<serde_json::Value> {
        self.query_json_with_options(sql, params, None).await
    }

    pub(crate) async fn query_json_with_options(
        &self,
        sql: &str,
        params: &[ParamValue],
        options: Option<QueryOptions>,
    ) -> Result<serde_json::Value> {
        let reply = match options.map(|options| options.consistency) {
            Some(ReadConsistency::Causal { bookmark, opts }) => {
                self.causal_query_reply(sql, params, bookmark, &opts)
                    .await?
            }
            _ => self
                .primary_client()
                .query_reply_with_params(sql, params_to_grpc_values(params))
                .await
                .map_err(query_rpc_error)?,
        };
        let mut value: serde_json::Value = serde_json::from_str(&reply.result_json)
            .map_err(|error| ClientError::new(ErrorCode::Protocol, error.to_string()))?;
        if let Some(object) = value.as_object_mut() {
            if object
                .get("affected")
                .or_else(|| object.get("affected_rows"))
                .and_then(serde_json::Value::as_u64)
                .unwrap_or(0)
                == 0
            {
                object.insert("affected".into(), reply.affected_rows.into());
            }
            object
                .entry("statement")
                .or_insert_with(|| reply.statement.into());
            object
                .entry("columns")
                .or_insert_with(|| serde_json::json!(reply.columns));
        }
        Ok(value)
    }

    pub async fn health_json(&self) -> Result<serde_json::Value> {
        let reply = self
            .primary_client()
            .health_status()
            .await
            .map_err(query_rpc_error)?;
        Ok(
            serde_json::json!({"healthy": reply.healthy, "state": reply.state, "checked_at_unix_ms": reply.checked_at_unix_ms}),
        )
    }

    pub async fn insert(&self, collection: &str, payload: &JsonValue) -> Result<InsertResult> {
        if payload.as_object().is_none() {
            return Err(ClientError::new(
                ErrorCode::QueryError,
                "insert payload must be a JSON object".to_string(),
            ));
        }
        // The `create_row` RPC expects the row columns under a top-level
        // `fields` object (server: `parse_create_row_input`). The embedded
        // path wraps implicitly via the columnar port; wrap here so both
        // transports honour the same `db.insert(collection, {col: val})`
        // contract (spec §3.3).
        let json_payload = JsonValue::object([("fields", payload.clone())]).to_json_string();
        // Writes always go to the primary.
        let mut client = self.primary_client();
        let reply = client
            .create_row_entity(collection, &json_payload)
            .await
            .map_err(query_rpc_error)?;
        Ok(InsertResult {
            affected: 1,
            rid: Some(reply.id.to_string()),
            id: Some(reply.id.to_string()),
        })
    }

    pub async fn bulk_insert(
        &self,
        collection: &str,
        payloads: &[JsonValue],
    ) -> Result<BulkInsertResult> {
        // Spec §3.4: empty input is a local no-op; never hit the wire (the
        // server rejects an empty payload list).
        if payloads.is_empty() {
            return Ok(BulkInsertResult {
                affected: 0,
                rids: Vec::new(),
                ids: Vec::new(),
            });
        }
        let mut encoded = Vec::with_capacity(payloads.len());
        for payload in payloads {
            if payload.as_object().is_none() {
                return Err(ClientError::new(
                    ErrorCode::QueryError,
                    "bulk_insert payloads must be JSON objects".to_string(),
                ));
            }
            // Same `fields` wrapper the server's per-row create path requires
            // (`bulk_create_reply` delegates to `create_row_reply`).
            encoded.push(JsonValue::object([("fields", payload.clone())]).to_json_string());
        }
        let mut client = self.primary_client();
        let reply = client
            .bulk_create_rows(collection, encoded)
            .await
            .map_err(query_rpc_error)?;
        let rids = reply
            .items
            .into_iter()
            .map(|item| item.id.to_string())
            .collect::<Vec<_>>();
        Ok(BulkInsertResult {
            affected: reply.count,
            rids: rids.clone(),
            ids: rids,
        })
    }

    pub async fn bulk_insert_json(
        &self,
        collection: &str,
        rows: &[serde_json::Value],
    ) -> Result<BulkInsertResult> {
        let encoded = rows
            .iter()
            .map(|row| serde_json::json!({"fields": row}).to_string())
            .collect();
        let reply = self
            .primary_client()
            .bulk_create_rows(collection, encoded)
            .await
            .map_err(query_rpc_error)?;
        let ids: Vec<_> = reply
            .items
            .into_iter()
            .map(|row| row.id.to_string())
            .collect();
        Ok(BulkInsertResult {
            affected: reply.count,
            rids: ids.clone(),
            ids,
        })
    }

    pub async fn delete(&self, collection: &str, id: &str) -> Result<u64> {
        let id = id.parse::<u64>().map_err(|_| {
            ClientError::new(
                ErrorCode::InvalidUri,
                "id must be a numeric string".to_string(),
            )
        })?;
        let mut client = self.primary_client();
        client
            .delete_entity(collection, id)
            .await
            .map_err(query_rpc_error)?;
        Ok(1)
    }

    pub async fn close(&self) -> Result<()> {
        // The tonic channels close when the inner clients drop with
        // `self`. Nothing explicit to do here.
        Ok(())
    }

    /// Topology refresh hook (issue #168, ADR 0008).
    ///
    /// Single integration point between `GrpcClient` and the
    /// [`crate::topology`] deep module. Callers pass topology bytes
    /// straight in here and get back a merged
    /// [`crate::topology::ClusterMembership`] that can be handed to
    /// [`HealthAwareRouter`] or [`Self::apply_membership`].
    ///
    /// `uri_seed` is the parsed `grpc://primary,replica1,...` host
    /// list from the connection string. It's a hint, not a
    /// constraint: advertised topology wins on every collision
    /// (see [`crate::topology::TopologyConsumer::consume`]).
    ///
    /// Recoverable errors (`UnknownVersion`, `MalformedEnvelope`)
    /// are surfaced typed; the caller is expected to log a one-line
    /// warning and fall back to URI-only routing per ADR 0008 §4.
    pub fn ingest_topology_bytes(
        &self,
        bytes: &[u8],
        uri_seed: Option<crate::topology::UriSeed>,
    ) -> std::result::Result<crate::topology::ClusterMembership, crate::topology::ConsumeError>
    {
        crate::topology::TopologyConsumer::consume_bytes(bytes, uri_seed)
    }
}

struct MembershipFrontierWaiter<'a> {
    topology: &'a RwLock<TopologyState>,
    started: Instant,
}

impl<'a> MembershipFrontierWaiter<'a> {
    fn new(topology: &'a RwLock<TopologyState>) -> Self {
        Self {
            topology,
            started: Instant::now(),
        }
    }
}

impl BookmarkWaiter for MembershipFrontierWaiter<'_> {
    fn elapsed(&self) -> Duration {
        self.started.elapsed()
    }

    fn poll(&mut self, target_addr: &str) -> u64 {
        std::thread::sleep(Duration::from_millis(1));
        self.topology
            .read()
            .unwrap()
            .membership
            .replicas
            .iter()
            .find(|replica| replica.addr == target_addr)
            .map(|replica| replica.last_applied_lsn)
            .unwrap_or(0)
    }
}

fn decode_query_reply(reply: reddb_grpc_proto::QueryReply) -> Result<QueryResult> {
    let mut result = parse_query_json(&reply.result_json)?;
    // QueryReply.result_json carries the records. DML's affected-row count
    // travels in the dedicated protobuf field.
    if result.affected == 0 {
        result.affected = reply.affected_rows;
    }
    Ok(result)
}

fn is_rebootstrap_status(error: &tonic::Status) -> bool {
    error
        .message()
        .to_ascii_lowercase()
        .contains("re-bootstrapping")
}

fn causal_rpc_error(error: tonic::Status) -> ClientError {
    if error.code() == tonic::Code::Unimplemented {
        return ClientError::new(
            ErrorCode::ConsistencyUnsupported,
            "server does not support causal gRPC queries",
        );
    }
    query_rpc_error(Box::new(error))
}

fn query_rpc_error(error: Box<dyn std::error::Error>) -> ClientError {
    let code = match error
        .downcast_ref::<tonic::Status>()
        .map(tonic::Status::code)
    {
        Some(tonic::Code::Unavailable | tonic::Code::DeadlineExceeded) => ErrorCode::Network,
        Some(tonic::Code::Unauthenticated | tonic::Code::PermissionDenied) => {
            ErrorCode::AuthRefused
        }
        _ => ErrorCode::QueryError,
    };
    ClientError::new(code, error.to_string())
}

fn parse_query_json(s: &str) -> Result<QueryResult> {
    let parsed: serde_json::Value = serde_json::from_str(s)
        .map_err(|e| ClientError::new(ErrorCode::QueryError, format!("bad server JSON: {e}")))?;
    let statement = parsed
        .get("statement")
        .and_then(|v| v.as_str())
        .unwrap_or("select")
        .to_string();
    let affected = parsed
        .get("affected")
        .and_then(|v| v.as_f64())
        .unwrap_or(0.0) as u64;
    let columns = parsed
        .get("columns")
        .and_then(|v| v.as_array())
        .map(|cols| {
            cols.iter()
                .filter_map(|col| col.as_str().map(ToString::to_string))
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let rows = parsed
        .get("rows")
        .or_else(|| parsed.get("records"))
        .and_then(|v| v.as_array())
        .map(|rows| rows.iter().map(parse_row_value).collect())
        .unwrap_or_default();
    Ok(QueryResult {
        statement,
        affected,
        columns,
        rows,
        notice: parsed
            .get("notice")
            .and_then(|v| v.as_str())
            .map(ToOwned::to_owned),
    })
}

fn parse_row_value(value: &serde_json::Value) -> Vec<(String, ValueOut)> {
    value
        .as_object()
        .map(|row| {
            row.iter()
                .map(|(key, value)| (key.clone(), parse_scalar(value)))
                .collect()
        })
        .unwrap_or_default()
}

fn parse_scalar(value: &serde_json::Value) -> ValueOut {
    match value {
        serde_json::Value::Null => ValueOut::Null,
        serde_json::Value::Bool(b) => ValueOut::Bool(*b),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                ValueOut::Integer(i)
            } else if let Some(f) = n.as_f64() {
                if f.fract() == 0.0 {
                    ValueOut::Integer(f as i64)
                } else {
                    ValueOut::Float(f)
                }
            } else {
                ValueOut::String(n.to_string())
            }
        }
        serde_json::Value::String(s) => ValueOut::String(s.clone()),
        other => ValueOut::String(other.to_string()),
    }
}

fn params_to_grpc_values(params: &[ParamValue]) -> Vec<reddb_grpc_proto::QueryValue> {
    crate::connector::params_to_grpc_values(params)
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;

    #[test]
    fn parse_query_json_extracts_rows_and_columns() {
        let input = r#"{"statement":"select","affected":0,"columns":["id","name"],"rows":[{"id":1,"name":"Alice"},{"id":2,"name":"Bob"}]}"#;
        let qr = parse_query_json(input).unwrap();
        assert_eq!(qr.statement, "select");
        assert_eq!(qr.affected, 0);
        assert_eq!(qr.columns, vec!["id".to_string(), "name".to_string()]);
        assert_eq!(qr.rows.len(), 2);
        assert_eq!(qr.rows[0][0].0, "id");
        assert!(matches!(qr.rows[0][0].1, ValueOut::Integer(1)));
        assert_eq!(qr.rows[1][1].0, "name");
        assert!(matches!(&qr.rows[1][1].1, ValueOut::String(s) if s == "Bob"));
    }

    #[test]
    fn parse_query_json_handles_empty_rows() {
        let input = r#"{"statement":"select","affected":0,"columns":[],"rows":[]}"#;
        let qr = parse_query_json(input).unwrap();
        assert!(qr.rows.is_empty());
        assert!(qr.columns.is_empty());
    }

    #[test]
    fn grpc_params_match_shared_fixtures() {
        let manifest: serde_json::Value = serde_json::from_str(include_str!(
            "../../../testdata/conformance/redwire/params/manifest.json"
        ))
        .expect("manifest json");

        for fixture in manifest["values"].as_array().expect("values array") {
            let name = fixture["name"].as_str().expect("fixture name");
            let expected = fixture["grpc_hex"].as_str().expect("fixture grpc_hex");
            let encoded = params_to_grpc_values(&[fixture_param_value(name)]);
            assert_eq!(expected, hex(&encoded[0].encode_to_vec()), "{name}");
        }

        for query in manifest["queries"].as_array().expect("queries array") {
            let params = query["params"]
                .as_array()
                .expect("query params")
                .iter()
                .map(|param| fixture_param_value(param.as_str().expect("param name")))
                .collect::<Vec<_>>();
            let request = reddb_grpc_proto::QueryRequest {
                query: query["sql"].as_str().expect("query sql").to_string(),
                entity_types: Vec::new(),
                capabilities: Vec::new(),
                params: params_to_grpc_values(&params),
            };
            assert_eq!(
                query["grpc_request_hex"]
                    .as_str()
                    .expect("query grpc_request_hex"),
                hex(&request.encode_to_vec()),
                "{}",
                query["name"].as_str().unwrap()
            );
        }
    }

    fn fixture_param_value(name: &str) -> ParamValue {
        match name {
            "null" => ParamValue::Null,
            "bool_true" => ParamValue::Bool(true),
            "bool_false" => ParamValue::Bool(false),
            "int_min" => ParamValue::Int(i64::MIN),
            "int_max" => ParamValue::Int(i64::MAX),
            "int_42" => ParamValue::Int(42),
            "float_nan" => ParamValue::Float(f64::from_bits(0x7ff8000000000000)),
            "float_pos_inf" => ParamValue::Float(f64::INFINITY),
            "float_neg_inf" => ParamValue::Float(f64::NEG_INFINITY),
            "float_subnormal_min" => ParamValue::Float(f64::from_bits(1)),
            "text_unicode" => ParamValue::Text("h\u{e9}llo".to_string()),
            "text_x" => ParamValue::Text("x".to_string()),
            "bytes_empty" => ParamValue::Bytes(Vec::new()),
            "bytes_deadbeef" => ParamValue::Bytes(vec![0xde, 0xad, 0xbe, 0xef]),
            "bytes_256" => ParamValue::Bytes((0..=255).map(|value| value as u8).collect()),
            "json_nested" => ParamValue::Json(JsonValue::object([
                ("a", JsonValue::Null),
                (
                    "z",
                    JsonValue::array([
                        JsonValue::Number(1.0),
                        JsonValue::object([(
                            "deep",
                            JsonValue::array([JsonValue::Bool(true), JsonValue::Bool(false)]),
                        )]),
                    ]),
                ),
            ])),
            "timestamp_zero" => ParamValue::Timestamp(0),
            "timestamp_max" => ParamValue::Timestamp(i64::MAX),
            "uuid_001122" => ParamValue::Uuid([
                0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd,
                0xee, 0xff,
            ]),
            "vector_empty" => ParamValue::Vector(Vec::new()),
            "vector_three" => ParamValue::Vector(vec![1.0, 2.0, -0.5]),
            "vector_128" => ParamValue::Vector((0..128).map(|value| value as f32).collect()),
            other => panic!("unknown fixture {other}"),
        }
    }

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|byte| format!("{byte:02x}")).collect()
    }

    #[test]
    fn parse_query_json_tolerates_missing_fields() {
        // If server omits fields we fall back to empty defaults.
        let qr = parse_query_json("{}").unwrap();
        assert_eq!(qr.affected, 0);
        assert!(qr.rows.is_empty());
    }

    #[test]
    fn grpc_params_preserve_wire_value_variants() {
        use reddb_grpc_proto::query_value::Kind;

        let uuid = [0x11; 16];
        let params = vec![
            crate::params::Value::Null,
            crate::params::Value::Bool(true),
            crate::params::Value::Int(42),
            crate::params::Value::Float(1.5),
            crate::params::Value::Text("alice".into()),
            crate::params::Value::Bytes(vec![0, 1, 2]),
            crate::params::Value::Vector(vec![0.25, 0.5]),
            crate::params::Value::Json(crate::types::JsonValue::object([(
                "role",
                crate::types::JsonValue::string("admin"),
            )])),
            crate::params::Value::Timestamp(1_779_999_000),
            crate::params::Value::Uuid(uuid),
        ];

        let encoded = params_to_grpc_values(&params);
        assert_eq!(encoded.len(), 10);
        assert!(matches!(encoded[0].kind, Some(Kind::NullValue(_))));
        assert!(matches!(encoded[1].kind, Some(Kind::BoolValue(true))));
        assert!(matches!(encoded[2].kind, Some(Kind::IntValue(42))));
        assert!(matches!(encoded[3].kind, Some(Kind::FloatValue(1.5))));
        assert!(matches!(&encoded[4].kind, Some(Kind::TextValue(v)) if v == "alice"));
        assert!(matches!(&encoded[5].kind, Some(Kind::BytesValue(v)) if v == &[0, 1, 2]));
        assert!(
            matches!(&encoded[6].kind, Some(Kind::VectorValue(v)) if v.values == vec![0.25, 0.5])
        );
        assert!(
            matches!(&encoded[7].kind, Some(Kind::JsonValue(v)) if v == "{\"role\":\"admin\"}")
        );
        assert!(matches!(
            encoded[8].kind,
            Some(Kind::TimestampValue(1_779_999_000))
        ));
        assert!(matches!(&encoded[9].kind, Some(Kind::UuidValue(v)) if v == &uuid));
    }
}
