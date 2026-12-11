//! Topology-aware smart cluster HTTP client backed by [`RoutingCache`].
//!
//! Fetches `GET /cluster/topology`, computes 16,384 `blake3` hash slots locally
//! to send point reads/writes straight to the owning node in **1 hop** (zero
//! server-side proxy hop), updates [`RoutingCache`] on HTTP `421` `MOVED`
//! redirects, and fails over automatically across seed endpoints if a node goes
//! down.

use std::sync::{Arc, RwLock};
use std::time::Duration;

use reddb_wire::MovedRedirect;
use serde_json::Value as SerdeValue;

use crate::error::{ClientError, ErrorCode, Result};
use crate::routing_cache::{ClusterRangeRoute, RoutingCache};

/// Topology-aware smart cluster client over HTTP keep-alive connections.
#[derive(Debug, Clone)]
pub struct ClusterHttpClient {
    seeds: Arc<RwLock<Vec<String>>>,
    cache: Arc<RwLock<RoutingCache>>,
    bearer_token: Option<String>,
    agent: ureq::Agent,
}

impl ClusterHttpClient {
    /// Create a smart cluster client from one or more HTTP seed URLs
    /// (e.g. `["http://127.0.0.1:8001", "http://127.0.0.1:8002", "http://127.0.0.1:8003"]`).
    pub fn new(seeds: impl IntoIterator<Item = impl Into<String>>) -> Self {
        let normalized: Vec<String> = seeds
            .into_iter()
            .map(|s| normalize_http_base(&s.into()))
            .filter(|s| !s.is_empty())
            .collect();
        let config = ureq::Agent::config_builder()
            .timeout_global(Some(Duration::from_secs(10)))
            .http_status_as_error(false)
            .build();
        Self {
            seeds: Arc::new(RwLock::new(normalized)),
            cache: Arc::new(RwLock::new(RoutingCache::new())),
            bearer_token: None,
            agent: ureq::Agent::new_with_config(config),
        }
    }

    pub fn with_bearer_token(mut self, token: impl Into<String>) -> Self {
        self.bearer_token = Some(token.into());
        self
    }

    /// Snapshot of the current client [`RoutingCache`].
    pub fn routing_cache(&self) -> RoutingCache {
        self.cache.read().expect("routing cache lock").clone()
    }

    /// Poll `GET /cluster/topology` from the first reachable seed node and
    /// refresh the local [`RoutingCache`] + known peer HTTP addresses.
    pub fn refresh_topology(&self) -> Result<usize> {
        let seeds = self.seeds.read().expect("seeds lock").clone();
        let mut last_err = None;
        for seed in &seeds {
            let url = format!("{seed}/cluster/topology");
            let mut req = self.agent.get(&url);
            if let Some(token) = &self.bearer_token {
                req = req.header("Authorization", &format!("Bearer {token}"));
            }
            match req.call() {
                Ok(mut resp) if resp.status().as_u16() == 200 => {
                    let body = resp.body_mut().read_to_string().map_err(|e| {
                        ClientError::new(ErrorCode::Network, format!("read topology body: {e}"))
                    })?;
                    let json: SerdeValue = serde_json::from_str(&body).map_err(|e| {
                        ClientError::new(ErrorCode::Protocol, format!("parse topology json: {e}"))
                    })?;
                    let mut routes = Vec::new();
                    if let Some(ranges) = json.get("ranges").and_then(SerdeValue::as_array) {
                        for r in ranges {
                            let owner_addr = r
                                .get("owner_http_addr")
                                .and_then(SerdeValue::as_str)
                                .filter(|s| !s.is_empty())
                                .or_else(|| r.get("owner_addr").and_then(SerdeValue::as_str))
                                .unwrap_or("")
                                .to_string();
                            if owner_addr.is_empty() {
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
                                    .unwrap_or(0) as u16,
                                slot_end: r
                                    .get("slot_end")
                                    .and_then(SerdeValue::as_u64)
                                    .unwrap_or(16_384) as u16,
                                owner_id: r
                                    .get("owner_id")
                                    .and_then(SerdeValue::as_str)
                                    .unwrap_or_default()
                                    .to_string(),
                                owner_addr: normalize_http_base(&owner_addr),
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
                    // Discover additional peer HTTP addresses from the topology snapshot.
                    if let Some(peers) = json.get("peers").and_then(SerdeValue::as_array) {
                        let mut known = self.seeds.write().expect("seeds lock");
                        for p in peers {
                            if let Some(addr) = p
                                .get("http_addr")
                                .and_then(SerdeValue::as_str)
                                .map(normalize_http_base)
                                .filter(|s| !s.is_empty())
                            {
                                if !known.contains(&addr) {
                                    known.push(addr);
                                }
                            }
                        }
                    }
                    let count = routes.len();
                    self.cache
                        .write()
                        .expect("routing cache lock")
                        .apply_topology_ranges(routes);
                    return Ok(count);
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
                "failed to refresh cluster topology from all seeds: {}",
                last_err.unwrap_or_else(|| "no seeds configured".into())
            ),
        ))
    }

    /// Resolve the direct owner HTTP address for `(collection, shard_key)` from
    /// the local [`RoutingCache`], falling back to the first seed if unknown.
    pub fn target_owner_for(&self, collection: &str, shard_key: &[u8]) -> Option<String> {
        if let Some(route) = self
            .cache
            .read()
            .expect("routing cache lock")
            .route_key(collection, shard_key)
        {
            return Some(route.owner_addr.clone());
        }
        self.seeds.read().expect("seeds lock").first().cloned()
    }

    /// Execute a single-key SQL/KV query directly against the owning node in
    /// **1 hop** using [`RoutingCache`]. If the target returns HTTP `421`
    /// `MOVED`, updates [`RoutingCache`] and transparently retries once against
    /// the new owner.
    pub fn query_for_key(
        &self,
        collection: &str,
        shard_key: &[u8],
        sql: &str,
        commit_policy: Option<&str>,
    ) -> Result<SerdeValue> {
        let primary_target = self
            .target_owner_for(collection, shard_key)
            .ok_or_else(|| ClientError::new(ErrorCode::InvalidUri, "no cluster seeds configured"))?;

        match self.send_query_to(&primary_target, sql, commit_policy) {
            Ok(QueryAttempt::Ok(json)) => Ok(json),
            Ok(QueryAttempt::Moved(moved)) => {
                let retry_addr = {
                    let mut cache = self.cache.write().expect("routing cache lock");
                    normalize_http_base(cache.retry_owner_after_moved(&moved))
                };
                match self.send_query_to(&retry_addr, sql, commit_policy)? {
                    QueryAttempt::Ok(json) => Ok(json),
                    QueryAttempt::Moved(m2) => Err(ClientError::new(
                        ErrorCode::Protocol,
                        format!("query redirected twice (latest owner {})", m2.owner_addr),
                    )),
                }
            }
            Err(_transport_err) => {
                // Target owner may have crashed — refresh topology from a
                // surviving seed and retry against the newly promoted owner.
                let _ = self.refresh_topology();
                let fallback = self
                    .target_owner_for(collection, shard_key)
                    .unwrap_or(primary_target);
                match self.send_query_to(&fallback, sql, commit_policy)? {
                    QueryAttempt::Ok(json) => Ok(json),
                    QueryAttempt::Moved(moved) => {
                        let retry_addr = {
                            let mut cache = self.cache.write().expect("routing cache lock");
                            normalize_http_base(cache.retry_owner_after_moved(&moved))
                        };
                        match self.send_query_to(&retry_addr, sql, commit_policy)? {
                            QueryAttempt::Ok(json) => Ok(json),
                            QueryAttempt::Moved(m2) => Err(ClientError::new(
                                ErrorCode::Protocol,
                                format!("MOVED retry exhausted (owner {})", m2.owner_addr),
                            )),
                        }
                    }
                }
            }
        }
    }

    /// Execute a DDL or scatter-gather query against any reachable seed node.
    pub fn query_any(&self, sql: &str, commit_policy: Option<&str>) -> Result<SerdeValue> {
        let seeds = self.seeds.read().expect("seeds lock").clone();
        let mut last_err = None;
        for seed in &seeds {
            match self.send_query_to(seed, sql, commit_policy) {
                Ok(QueryAttempt::Ok(json)) => return Ok(json),
                Ok(QueryAttempt::Moved(moved)) => {
                    let retry_addr = {
                        let mut cache = self.cache.write().expect("routing cache lock");
                        normalize_http_base(cache.retry_owner_after_moved(&moved))
                    };
                    if let Ok(QueryAttempt::Ok(json)) =
                        self.send_query_to(&retry_addr, sql, commit_policy)
                    {
                        return Ok(json);
                    }
                }
                Err(err) => last_err = Some(err),
            }
        }
        Err(last_err
            .unwrap_or_else(|| ClientError::new(ErrorCode::Network, "no cluster seeds reachable")))
    }

    fn send_query_to(
        &self,
        base_url: &str,
        sql: &str,
        commit_policy: Option<&str>,
    ) -> Result<QueryAttempt> {
        let url = format!("{}/query", normalize_http_base(base_url));
        let mut payload = serde_json::Map::new();
        payload.insert("query".into(), SerdeValue::String(sql.to_string()));
        if let Some(cp) = commit_policy {
            payload.insert("commit_policy".into(), SerdeValue::String(cp.to_string()));
        }
        let body_str = serde_json::to_string(&SerdeValue::Object(payload))
            .map_err(|e| ClientError::new(ErrorCode::InvalidArgument, e.to_string()))?;

        let mut req = self
            .agent
            .post(&url)
            .header("Content-Type", "application/json");
        if let Some(token) = &self.bearer_token {
            req = req.header("Authorization", &format!("Bearer {token}"));
        }
        let mut resp = req
            .send(body_str.as_bytes())
            .map_err(|e| ClientError::new(ErrorCode::Network, format!("{url}: {e}")))?;
        let status = resp.status().as_u16();
        let moved_header = resp
            .headers()
            .get("x-reddb-moved")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        let text = resp
            .body_mut()
            .read_to_string()
            .map_err(|e| ClientError::new(ErrorCode::Network, format!("read reply: {e}")))?;

        if status == 421 {
            if let Some(hdr) = moved_header {
                if let Ok(moved) = reddb_wire::decode_moved_redirect(hdr.as_bytes()) {
                    return Ok(QueryAttempt::Moved(moved));
                }
            }
            if let Ok(val) = serde_json::from_str::<SerdeValue>(&text) {
                if let Some(moved_val) = val.get("moved") {
                    if let Ok(bytes) = serde_json::to_vec(moved_val) {
                        if let Ok(moved) = reddb_wire::decode_moved_redirect(&bytes) {
                            return Ok(QueryAttempt::Moved(moved));
                        }
                    }
                }
            }
            return Err(ClientError::new(
                ErrorCode::Protocol,
                format!("HTTP 421 without decodable MOVED payload: {text}"),
            ));
        }

        if status != 200 {
            return Err(ClientError::new(
                ErrorCode::QueryError,
                format!("HTTP {status} from {url}: {text}"),
            ));
        }

        let json: SerdeValue = serde_json::from_str(&text)
            .map_err(|e| ClientError::new(ErrorCode::Protocol, format!("parse query json: {e}")))?;
        Ok(QueryAttempt::Ok(json))
    }
}

enum QueryAttempt {
    Ok(SerdeValue),
    Moved(MovedRedirect),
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
