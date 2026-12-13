//! Topology-aware smart binary RedWire cluster client backed by [`RoutingCache`].
//!
//! Fetches `GET /cluster/topology` from HTTP seed endpoints, resolves each
//! range's `owner_redwire_addr` (binary TCP, `TCP_NODELAY`), computes 16,384
//! `blake3` hash slots locally for **1-hop owner routing**, handles canonical
//! RedWire `MessageKind::MovedRedirect` (`0x31`) frames transparently, and
//! reconnects / refreshes topology automatically on owner failover.

use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use reddb_wire::auth::{bearer_authorization_value, AUTHORIZATION_HEADER};
use serde_json::Value as SerdeValue;
use tokio::sync::Mutex as AsyncMutex;

use crate::error::{ClientError, ErrorCode, Result};
use crate::redwire::{Auth, ConnectOptions, RedWireClient};
use crate::routing_cache::{ClusterRangeRoute, RoutingCache};

const DEFAULT_FAILOVER_RETRY_BUDGET: Duration = Duration::from_millis(2_500);
const FAILOVER_RETRY_BACKOFF: Duration = Duration::from_millis(30);

/// Topology-aware smart binary RedWire client for sharded RedDB clusters.
#[derive(Debug, Clone)]
pub struct ClusterRedWireClient {
    http_seeds: Arc<RwLock<Vec<String>>>,
    cache: Arc<RwLock<RoutingCache>>,
    auth: Auth,
    bearer_token: Option<String>,
    http_agent: ureq::Agent,
    conns: Arc<AsyncMutex<HashMap<String, Arc<AsyncMutex<RedWireClient>>>>>,
    failover_retry_budget: Duration,
}

impl ClusterRedWireClient {
    /// Construct a smart binary cluster client from one or more HTTP seed URLs
    /// (used to poll `GET /cluster/topology` for `owner_redwire_addr` slots).
    pub fn new(http_seeds: impl IntoIterator<Item = impl Into<String>>, auth: Auth) -> Self {
        let normalized: Vec<String> = http_seeds
            .into_iter()
            .map(|s| normalize_http_base(&s.into()))
            .filter(|s| !s.is_empty())
            .collect();
        let bearer_token = match &auth {
            Auth::Bearer(tok) => Some(tok.clone()),
            _ => None,
        };
        let config = ureq::Agent::config_builder()
            .timeout_global(Some(Duration::from_secs(10)))
            .timeout_connect(Some(Duration::from_millis(400)))
            .http_status_as_error(false)
            .build();
        Self {
            http_seeds: Arc::new(RwLock::new(normalized)),
            cache: Arc::new(RwLock::new(RoutingCache::new())),
            auth,
            bearer_token,
            http_agent: ureq::Agent::new_with_config(config),
            conns: Arc::new(AsyncMutex::new(HashMap::new())),
            failover_retry_budget: DEFAULT_FAILOVER_RETRY_BUDGET,
        }
    }

    /// Configure how long [`Self::query_for_key`] refreshes topology and retries
    /// transient owner disconnect / range-failover errors before returning an
    /// error (`Duration::ZERO` disables multi-attempt failover retries).
    pub fn with_failover_retry_budget(mut self, budget: Duration) -> Self {
        self.failover_retry_budget = budget;
        self
    }

    /// Snapshot of the local [`RoutingCache`].
    pub fn routing_cache(&self) -> RoutingCache {
        self.cache.read().expect("routing cache lock").clone()
    }

    /// Poll `GET /cluster/topology` from the first reachable HTTP seed and
    /// populate [`RoutingCache`] with each range's `owner_redwire_addr`.
    pub async fn refresh_topology(&self) -> Result<usize> {
        let seeds = self.http_seeds.read().expect("seeds lock").clone();
        let agent = self.http_agent.clone();
        let token = self.bearer_token.clone();
        let (routes, discovered_http) = tokio::task::spawn_blocking(move || {
            let mut last_err = None;
            for seed in &seeds {
                let url = format!("{seed}/cluster/topology");
                let mut req = agent.get(&url);
                if let Some(tok) = &token {
                    req = req.header(AUTHORIZATION_HEADER, bearer_authorization_value(tok));
                }
                match req.call() {
                    Ok(mut resp) if resp.status().as_u16() == 200 => {
                        let body = resp.body_mut().read_to_string().map_err(|e| {
                            ClientError::new(ErrorCode::Network, format!("read topology: {e}"))
                        })?;
                        let json: SerdeValue = serde_json::from_str(&body).map_err(|e| {
                            ClientError::new(ErrorCode::Protocol, format!("parse topology: {e}"))
                        })?;
                        let mut routes = Vec::new();
                        if let Some(ranges) = json.get("ranges").and_then(SerdeValue::as_array) {
                            for r in ranges {
                                let rw_addr = r
                                    .get("owner_redwire_addr")
                                    .and_then(SerdeValue::as_str)
                                    .filter(|s| !s.is_empty())
                                    .unwrap_or("")
                                    .to_string();
                                if rw_addr.is_empty() {
                                    continue;
                                }
                                routes.push(ClusterRangeRoute {
                                    collection: r
                                        .get("collection")
                                        .and_then(SerdeValue::as_str)
                                        .unwrap_or_default()
                                        .to_string(),
                                    range_id: r
                                        .get("range_id")
                                        .and_then(SerdeValue::as_u64)
                                        .unwrap_or(0),
                                    slot_start: r
                                        .get("slot_start")
                                        .and_then(SerdeValue::as_u64)
                                        .unwrap_or(0)
                                        as u16,
                                    slot_end: r
                                        .get("slot_end")
                                        .and_then(SerdeValue::as_u64)
                                        .unwrap_or(16_384)
                                        as u16,
                                    owner_id: r
                                        .get("owner_id")
                                        .and_then(SerdeValue::as_str)
                                        .unwrap_or_default()
                                        .to_string(),
                                    owner_addr: normalize_redwire_addr(&rw_addr),
                                    ownership_epoch: r
                                        .get("ownership_epoch")
                                        .and_then(SerdeValue::as_u64)
                                        .unwrap_or(1),
                                    catalog_version: r
                                        .get("catalog_version")
                                        .and_then(SerdeValue::as_u64)
                                        .unwrap_or(1),
                                    shard_column: r
                                        .get("shard_column")
                                        .and_then(SerdeValue::as_str)
                                        .unwrap_or("id")
                                        .to_string(),
                                });
                            }
                        }
                        let mut peers_http = Vec::new();
                        if let Some(peers) = json.get("peers").and_then(SerdeValue::as_array) {
                            for p in peers {
                                if let Some(addr) = p
                                    .get("http_addr")
                                    .and_then(SerdeValue::as_str)
                                    .map(normalize_http_base)
                                    .filter(|s| !s.is_empty())
                                {
                                    peers_http.push(addr);
                                }
                            }
                        }
                        return Ok((routes, peers_http));
                    }
                    Ok(resp) => {
                        last_err = Some(format!("HTTP {} from {url}", resp.status().as_u16()));
                    }
                    Err(err) => {
                        last_err = Some(format!("{url}: {err}"));
                    }
                }
            }
            Err(ClientError::new(
                ErrorCode::Network,
                format!(
                    "failed to refresh RedWire cluster topology: {}",
                    last_err.unwrap_or_else(|| "no seeds configured".into())
                ),
            ))
        })
        .await
        .map_err(|e| ClientError::new(ErrorCode::Network, format!("topology join: {e}")))??;

        if !discovered_http.is_empty() {
            let mut known = self.http_seeds.write().expect("seeds lock");
            for addr in discovered_http {
                if !known.contains(&addr) {
                    known.push(addr);
                }
            }
        }
        let count = routes.len();
        self.cache
            .write()
            .expect("routing cache lock")
            .apply_topology_ranges(routes);
        Ok(count)
    }

    /// Resolve the direct RedWire `host:port` owner for `(collection, shard_key)`.
    pub fn target_redwire_owner_for(&self, collection: &str, shard_key: &[u8]) -> Option<String> {
        self.cache
            .read()
            .expect("routing cache lock")
            .route_key(collection, shard_key)
            .map(|r| r.owner_addr.clone())
    }

    /// Execute a single-key parameterized query in **1 hop** over binary RedWire
    /// TCP directly against the owning node, automatically updating [`RoutingCache`]
    /// on `MessageKind::MovedRedirect` (`0x31`) and transparently retrying owner
    /// disconnect / failover handoff within `failover_retry_budget`.
    pub async fn query_for_key(
        &self,
        collection: &str,
        shard_key: &[u8],
        sql: &str,
        params: &[crate::params::Value],
        commit_policy: Option<&str>,
    ) -> Result<SerdeValue> {
        let deadline = Instant::now() + self.failover_retry_budget;
        let Some(mut target) = self.target_redwire_owner_for(collection, shard_key) else {
            return Err(ClientError::new(
                ErrorCode::InvalidUri,
                format!(
                    "no RedWire route cached for collection `{collection}` (call refresh_topology)"
                ),
            ));
        };
        let mut attempts = 0usize;

        loop {
            attempts += 1;
            match self.send_on(&target, sql, params, commit_policy).await {
                Ok(Ok(val)) => return Ok(val),
                Ok(Err(moved)) => {
                    let retry_addr = {
                        let mut cache = self.cache.write().expect("routing cache lock");
                        normalize_redwire_addr(cache.retry_owner_after_moved(&moved))
                    };
                    if retry_addr != target && (attempts <= 4 || Instant::now() < deadline) {
                        target = retry_addr;
                        continue;
                    }
                    if Instant::now() >= deadline {
                        return Err(ClientError::new(
                            ErrorCode::Protocol,
                            format!("RedWire MOVED retry exhausted (owner {})", moved.owner_addr),
                        ));
                    }
                    tokio::time::sleep(FAILOVER_RETRY_BACKOFF).await;
                    let _ = self.refresh_topology().await;
                    if let Some(next) = self.target_redwire_owner_for(collection, shard_key) {
                        target = next;
                    }
                }
                Err(err) => {
                    if !is_retryable_redwire_failover_error(&err)
                        || (attempts > 1 && Instant::now() >= deadline)
                    {
                        if matches!(err.code, ErrorCode::Network | ErrorCode::ClientClosed) {
                            self.drop_connection(&target).await;
                        }
                        return Err(err);
                    }
                    self.drop_connection(&target).await;
                    let prev_target = target.clone();
                    let _ = self.refresh_topology().await;
                    if let Some(next) = self.target_redwire_owner_for(collection, shard_key) {
                        target = next;
                    }
                    if target == prev_target {
                        let remaining = deadline.saturating_duration_since(Instant::now());
                        if remaining.is_zero() {
                            return Err(err);
                        }
                        tokio::time::sleep(FAILOVER_RETRY_BACKOFF.min(remaining)).await;
                        let _ = self.refresh_topology().await;
                        if let Some(next) = self.target_redwire_owner_for(collection, shard_key) {
                            target = next;
                        }
                    }
                }
            }
        }
    }

    async fn get_or_connect(&self, addr: &str) -> Result<Arc<AsyncMutex<RedWireClient>>> {
        {
            let map = self.conns.lock().await;
            if let Some(conn) = map.get(addr) {
                return Ok(Arc::clone(conn));
            }
        }
        let (host, port) = parse_host_port(addr)?;
        let client = RedWireClient::connect(ConnectOptions {
            host,
            port,
            auth: self.auth.clone(),
            client_name: Some("reddb-cluster-redwire-client".to_string()),
            #[cfg(feature = "redwire-tls")]
            tls: None,
        })
        .await?;
        let wrapped = Arc::new(AsyncMutex::new(client));
        let mut map = self.conns.lock().await;
        map.insert(addr.to_string(), Arc::clone(&wrapped));
        Ok(wrapped)
    }

    async fn drop_connection(&self, addr: &str) {
        self.conns.lock().await.remove(addr);
    }

    async fn send_on(
        &self,
        addr: &str,
        sql: &str,
        params: &[crate::params::Value],
        commit_policy: Option<&str>,
    ) -> Result<std::result::Result<SerdeValue, reddb_wire::MovedRedirect>> {
        let conn = self.get_or_connect(addr).await?;
        let mut guard = conn.lock().await;
        guard
            .query_with_options_or_moved(sql, params, commit_policy)
            .await
    }
}

fn is_retryable_redwire_failover_error(err: &ClientError) -> bool {
    match err.code {
        ErrorCode::Network | ErrorCode::Overloaded | ErrorCode::ClientClosed => true,
        ErrorCode::AuthRefused
        | ErrorCode::NotFound
        | ErrorCode::InvalidArgument
        | ErrorCode::InvalidUri => false,
        ErrorCode::QueryError | ErrorCode::Engine | ErrorCode::Internal | ErrorCode::Protocol => {
            let msg = err.message.to_ascii_lowercase();
            if msg.contains("unique")
                || msg.contains("primary key")
                || msg.contains("syntax")
                || msg.contains("constraint")
            {
                return false;
            }
            msg.contains("fenced")
                || msg.contains("not owner")
                || msg.contains("ownership epoch")
                || msg.contains("quorum")
                || msg.contains("moved")
                || msg.contains("connection refused")
                || msg.contains("connection reset")
                || msg.contains("broken pipe")
                || msg.contains("eof")
        }
        _ => false,
    }
}

fn normalize_http_base(raw: &str) -> String {
    let trimmed = raw.trim().trim_end_matches('/');
    if trimmed.is_empty() {
        return String::new();
    }
    if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        trimmed.to_string()
    } else {
        format!("http://{trimmed}")
    }
}

fn normalize_redwire_addr(raw: &str) -> String {
    raw.trim()
        .trim_start_matches("red://")
        .trim_start_matches("reds://")
        .trim_start_matches("http://")
        .trim_start_matches("https://")
        .trim_end_matches('/')
        .to_string()
}

fn parse_host_port(addr: &str) -> Result<(String, u16)> {
    let clean = normalize_redwire_addr(addr);
    let (host, port_str) = clean.rsplit_once(':').ok_or_else(|| {
        ClientError::new(
            ErrorCode::InvalidUri,
            format!("invalid RedWire address `{addr}` (expected host:port)"),
        )
    })?;
    let port: u16 = port_str.parse().map_err(|_| {
        ClientError::new(
            ErrorCode::InvalidUri,
            format!("invalid RedWire port in `{addr}`"),
        )
    })?;
    Ok((
        host.trim_matches(|c| c == '[' || c == ']').to_string(),
        port,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_redwire_and_parses_host_port() {
        assert_eq!(
            normalize_redwire_addr("red://127.0.0.1:5050/"),
            "127.0.0.1:5050"
        );
        assert_eq!(
            parse_host_port("red://127.0.0.1:5050").unwrap(),
            ("127.0.0.1".to_string(), 5050)
        );
    }

    #[test]
    fn redwire_retry_predicate_distinguishes_failover_from_sql_errors() {
        assert!(is_retryable_redwire_failover_error(&ClientError::new(
            ErrorCode::Network,
            "socket EOF",
        )));
        assert!(is_retryable_redwire_failover_error(&ClientError::new(
            ErrorCode::Engine,
            "fenced during ownership epoch handoff",
        )));
        assert!(!is_retryable_redwire_failover_error(&ClientError::new(
            ErrorCode::Engine,
            "UNIQUE constraint violation on primary key",
        )));
        assert!(!is_retryable_redwire_failover_error(&ClientError::new(
            ErrorCode::AuthRefused,
            "invalid credentials",
        )));
    }
}
