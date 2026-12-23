//! Topology-aware smart cluster HTTP client backed by [`RoutingCache`].
//!
//! Fetches `GET /cluster/topology`, computes 16,384 `blake3` hash slots locally
//! to send point reads/writes straight to the owning node in **1 hop** (zero
//! server-side proxy hop), updates [`RoutingCache`] on HTTP `421` `MOVED`
//! redirects, and fails over automatically across seed endpoints if a node goes
//! down.

use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use reddb_wire::auth::bearer_authorization_value;
use reddb_wire::MovedRedirect;
use serde_json::Value as SerdeValue;

use crate::error::{ClientError, ErrorCode, Result};
use crate::routing_cache::{ClusterRangeRoute, RoutingCache};

const DEFAULT_FAILOVER_RETRY_BUDGET: Duration = Duration::from_millis(2_500);
const FAILOVER_RETRY_BACKOFF: Duration = Duration::from_millis(30);

/// Topology-aware smart cluster client over HTTP keep-alive connections.
#[derive(Debug, Clone)]
pub struct ClusterHttpClient {
    seeds: Arc<RwLock<Vec<String>>>,
    cache: Arc<RwLock<RoutingCache>>,
    bearer_token: Option<String>,
    agent: ureq::Agent,
    failover_retry_budget: Duration,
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
            .timeout_connect(Some(Duration::from_millis(400)))
            .http_status_as_error(false)
            .build();
        Self {
            seeds: Arc::new(RwLock::new(normalized)),
            cache: Arc::new(RwLock::new(RoutingCache::new())),
            bearer_token: None,
            agent: ureq::Agent::new_with_config(config),
            failover_retry_budget: DEFAULT_FAILOVER_RETRY_BUDGET,
        }
    }

    pub fn with_bearer_token(mut self, token: impl Into<String>) -> Self {
        self.bearer_token = Some(token.into());
        self
    }

    /// Configure how long [`Self::query_for_key`] refreshes topology and retries
    /// transient owner disconnect / range-failover errors before returning an
    /// error (`Duration::ZERO` disables multi-attempt failover retries).
    pub fn with_failover_retry_budget(mut self, budget: Duration) -> Self {
        self.failover_retry_budget = budget;
        self
    }

    /// Snapshot of the current client [`RoutingCache`].
    pub fn routing_cache(&self) -> RoutingCache {
        self.cache.read().expect("routing cache lock").clone()
    }

    /// Poll `GET /cluster/topology` from the first reachable seed node and
    /// refresh the local [`RoutingCache`] + known peer HTTP addresses.
    pub fn refresh_topology(&self) -> Result<usize> {
        self.refresh_topology_avoiding(None)
    }

    fn refresh_topology_avoiding(&self, avoid_seed: Option<&str>) -> Result<usize> {
        let mut seeds = self.seeds.read().expect("seeds lock").clone();
        if let Some(dead) = avoid_seed {
            // Try surviving seeds first so topology refresh never wastes a
            // TCP connect timeout on the node that just failed.
            seeds.sort_by_key(|s| usize::from(s == dead));
        }
        let mut last_err = None;
        for seed in &seeds {
            let url = format!("{seed}/cluster/topology");
            let mut req = self.agent.get(&url);
            if let Some(token) = &self.bearer_token {
                req = req.header("Authorization", &bearer_authorization_value(token));
            }
            match req.call() {
                Ok(mut resp) if resp.status().as_u16() == 200 => {
                    let body = resp.body_mut().read_to_string().map_err(|e| {
                        ClientError::new(ErrorCode::Network, format!("read topology body: {e}"))
                    })?;
                    let json: SerdeValue = serde_json::from_str(&body).map_err(|e| {
                        ClientError::new(ErrorCode::Protocol, format!("parse topology json: {e}"))
                    })?;
                    let mut peer_http_by_id = std::collections::HashMap::new();
                    if let Some(peers) = json.get("peers").and_then(SerdeValue::as_array) {
                        for p in peers {
                            if let (Some(id), Some(addr)) = (
                                p.get("node_id").and_then(SerdeValue::as_str),
                                p.get("http_addr")
                                    .and_then(SerdeValue::as_str)
                                    .map(normalize_http_base)
                                    .filter(|s| !s.is_empty()),
                            ) {
                                peer_http_by_id.insert(id.to_string(), addr);
                            }
                        }
                    }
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
                            let hot_mirror_replica_addrs = r
                                .get("hot_mirror_replicas")
                                .and_then(SerdeValue::as_array)
                                .map(|arr| {
                                    arr.iter()
                                        .filter_map(SerdeValue::as_str)
                                        .filter_map(|rep| {
                                            peer_http_by_id.get(rep).cloned().or_else(|| {
                                                let norm = normalize_http_base(rep);
                                                (rep.contains(':') && !norm.is_empty())
                                                    .then_some(norm)
                                            })
                                        })
                                        .collect::<Vec<_>>()
                                })
                                .unwrap_or_default();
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
                                owner_addr: normalize_http_base(&owner_addr),
                                hot_mirror_replica_addrs,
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
    /// `MOVED`, updates [`RoutingCache`] and transparently retries against the
    /// new owner. On transient owner disconnect / range failover errors, polls
    /// surviving seeds and retries within `failover_retry_budget` (genuine SQL
    /// / constraint / auth errors are returned immediately without retrying).
    pub fn query_for_key(
        &self,
        collection: &str,
        shard_key: &[u8],
        sql: &str,
        commit_policy: Option<&str>,
    ) -> Result<SerdeValue> {
        let deadline = Instant::now() + self.failover_retry_budget;
        let mut target = self
            .target_owner_for(collection, shard_key)
            .ok_or_else(|| {
                ClientError::new(ErrorCode::InvalidUri, "no cluster seeds configured")
            })?;
        let mut attempts = 0usize;

        loop {
            attempts += 1;
            match self.send_query_to(&target, sql, commit_policy) {
                Ok(QueryAttempt::Ok(json)) => return Ok(json),
                Ok(QueryAttempt::RequiresIdempotency(err)) => return Err(err),
                Ok(QueryAttempt::Moved(moved)) => {
                    let retry_addr = {
                        let mut cache = self.cache.write().expect("routing cache lock");
                        normalize_http_base(cache.retry_owner_after_moved(&moved))
                    };
                    if retry_addr != target {
                        target = retry_addr;
                        if attempts <= 4 || Instant::now() < deadline {
                            continue;
                        }
                    }
                    if Instant::now() >= deadline {
                        return Err(ClientError::new(
                            ErrorCode::Protocol,
                            format!("MOVED retry exhausted (owner {})", moved.owner_addr),
                        ));
                    }
                    std::thread::sleep(FAILOVER_RETRY_BACKOFF);
                    let _ = self.refresh_topology();
                    if let Some(next) = self.target_owner_for(collection, shard_key) {
                        target = next;
                    }
                }
                Err(err) => {
                    if !is_retryable_http_failover_error(&err)
                        || (attempts > 1 && Instant::now() >= deadline)
                    {
                        return Err(err);
                    }
                    // Target owner may have crashed or be transitioning ownership —
                    // refresh topology from surviving seeds first and retry once
                    // the promoted owner takes over.
                    let prev_target = target.clone();
                    let _ = self.refresh_topology_avoiding(Some(&prev_target));
                    if let Some(next) = self.target_owner_for(collection, shard_key) {
                        target = next;
                    }
                    if target == prev_target {
                        let remaining = deadline.saturating_duration_since(Instant::now());
                        if remaining.is_zero() {
                            return Err(err);
                        }
                        std::thread::sleep(FAILOVER_RETRY_BACKOFF.min(remaining));
                        let _ = self.refresh_topology_avoiding(Some(&prev_target));
                        if let Some(next) = self.target_owner_for(collection, shard_key) {
                            target = next;
                        }
                    }
                }
            }
        }
    }

    /// Execute a DDL or scatter-gather query against any reachable seed node.
    pub fn query_any(&self, sql: &str, commit_policy: Option<&str>) -> Result<SerdeValue> {
        self.query_seeds(sql, commit_policy, false)
    }

    /// Retry even after a lost response. Only use for operations whose repeated
    /// execution is safe, such as an immutable, uniquely keyed INSERT with
    /// ON CONFLICT DO NOTHING. A retry can return a different affected count.
    pub fn query_any_idempotent(
        &self,
        sql: &str,
        commit_policy: Option<&str>,
    ) -> Result<SerdeValue> {
        self.query_seeds(sql, commit_policy, true)
    }

    fn query_seeds(
        &self,
        sql: &str,
        commit_policy: Option<&str>,
        replay: bool,
    ) -> Result<SerdeValue> {
        let seeds = self.seeds.read().expect("seeds lock").clone();
        let deadline = Instant::now() + self.failover_retry_budget;
        for (i, seed) in seeds.iter().cycle().enumerate() {
            let result = match self.send_query_to(seed, sql, commit_policy) {
                Ok(QueryAttempt::Moved(moved)) => {
                    let retry_addr = {
                        let mut cache = self.cache.write().expect("routing cache lock");
                        normalize_http_base(cache.retry_owner_after_moved(&moved))
                    };
                    self.send_query_to(&retry_addr, sql, commit_policy)
                }
                other => other,
            };
            let err = match result {
                Ok(QueryAttempt::Ok(json)) => return Ok(json),
                Ok(QueryAttempt::RequiresIdempotency(err)) if !replay => return Err(err),
                Ok(QueryAttempt::RequiresIdempotency(err)) => err,
                Ok(QueryAttempt::Moved(_)) => ClientError::new(ErrorCode::Protocol, "MOVED twice"),
                Err(err) if err.code == ErrorCode::Network => err,
                Err(err) => return Err(err),
            };
            if !replay && i + 1 == seeds.len() {
                return Err(err);
            }
            if replay {
                if deadline.saturating_duration_since(Instant::now()) <= FAILOVER_RETRY_BACKOFF {
                    return Err(err);
                }
                std::thread::sleep(FAILOVER_RETRY_BACKOFF);
            }
        }
        Err(ClientError::new(
            ErrorCode::Network,
            "no cluster seeds reachable",
        ))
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
            req = req.header("Authorization", &bearer_authorization_value(token));
        }
        let mut resp = match req.send(body_str.as_bytes()) {
            Ok(resp) => resp,
            Err(e) => {
                let err = ClientError::new(ErrorCode::Network, format!("{url}: {e}"));
                // A reset or a timeout after dispatch does not prove rollback.
                if matches!(
                    e,
                    ureq::Error::HostNotFound
                        | ureq::Error::ConnectionFailed
                        | ureq::Error::Timeout(ureq::Timeout::Connect | ureq::Timeout::Resolve)
                ) || matches!(&e, ureq::Error::Io(io) if io.kind() == std::io::ErrorKind::ConnectionRefused)
                {
                    return Err(err);
                }
                return Ok(QueryAttempt::RequiresIdempotency(err));
            }
        };
        let status = resp.status().as_u16();
        let moved_header = resp
            .headers()
            .get("x-reddb-moved")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        let text = match resp.body_mut().read_to_string() {
            Ok(text) => text,
            Err(e) => {
                return Ok(QueryAttempt::RequiresIdempotency(ClientError::new(
                    ErrorCode::Network,
                    format!("read reply: {e}"),
                )))
            }
        };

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

        // A forwarded pre-execution admission refusal is wrapped as a query
        // error by the owner. Do not classify arbitrary 400/403s as failover.
        if status == 400 {
            if let Ok(body) = serde_json::from_str::<SerdeValue>(&text) {
                let msg = body["error"].as_str().unwrap_or_default();
                if msg == "query error: read-only violation: waiting for cluster admission and a valid lease" {
                    return Err(ClientError::new(ErrorCode::Network, "cluster not admitted"));
                }
                // A fenced owner must remain unavailable until quorum returns.
                if msg.starts_with(
                    "query error: read-only violation: cluster owner lease expired for ",
                ) && msg.ends_with(" — self-fenced until quorum is restored")
                {
                    return Ok(QueryAttempt::RequiresIdempotency(ClientError::new(
                        ErrorCode::QueryError,
                        format!("HTTP {status} from {url}: {text}"),
                    )));
                }
            }
        }
        if status == 401 || status == 403 {
            return Err(ClientError::new(
                ErrorCode::AuthRefused,
                format!("HTTP {status} from {url}: {text}"),
            ));
        }
        if status == 404 {
            return Err(ClientError::new(
                ErrorCode::NotFound,
                format!("HTTP {status} from {url}: {text}"),
            ));
        }
        // A no-op on conflict cannot prove that a previous local commit
        // reached the requested replication quorum.
        if status == 504 && text.contains("commit_uncertain") {
            return Err(ClientError::new(
                ErrorCode::QueryError,
                format!("HTTP {status} from {url}: {text}"),
            ));
        }
        if matches!(status, 502..=504) {
            let err = ClientError::new(
                ErrorCode::Network,
                format!("HTTP {status} from {url}: {text}"),
            );
            if status == 503
                && serde_json::from_str::<SerdeValue>(&text)
                    .is_ok_and(|body| body["code"] == "cluster_unavailable")
            {
                return Err(err);
            }
            return Ok(QueryAttempt::RequiresIdempotency(err));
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
    RequiresIdempotency(ClientError),
}

fn is_retryable_http_failover_error(err: &ClientError) -> bool {
    match err.code {
        ErrorCode::Network | ErrorCode::Overloaded => true,
        ErrorCode::AuthRefused
        | ErrorCode::NotFound
        | ErrorCode::InvalidArgument
        | ErrorCode::InvalidUri
        | ErrorCode::ClientClosed => false,
        ErrorCode::QueryError | ErrorCode::Engine | ErrorCode::Internal | ErrorCode::Protocol => {
            let msg = err.message.to_ascii_lowercase();
            // Retry only transient cluster ownership/failover errors — NEVER
            // syntax errors, unique violations, or application-level rejections.
            if msg.contains("commit_uncertain")
                || msg.contains("unique")
                || msg.contains("primary key")
                || msg.contains("syntax")
                || msg.contains("constraint")
            {
                return false;
            }
            msg.contains("fenced")
                || msg.contains("not owner")
                || msg.contains("ownership epoch")
                || msg.contains("moved")
                || msg.contains("connection refused")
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn retry_predicate_distinguishes_failover_from_sql_errors() {
        assert!(is_retryable_http_failover_error(&ClientError::new(
            ErrorCode::Network,
            "connection refused",
        )));
        assert!(is_retryable_http_failover_error(&ClientError::new(
            ErrorCode::QueryError,
            "HTTP 500: write fenced during ownership epoch handoff",
        )));
        assert!(!is_retryable_http_failover_error(&ClientError::new(
            ErrorCode::QueryError,
            "HTTP 400: syntax error near VALUES",
        )));
        assert!(!is_retryable_http_failover_error(&ClientError::new(
            ErrorCode::QueryError,
            "HTTP 409: UNIQUE constraint failed on primary key",
        )));
        assert!(!is_retryable_http_failover_error(&ClientError::new(
            ErrorCode::AuthRefused,
            "HTTP 401: unauthorized",
        )));
    }

    #[test]
    fn query_for_key_retries_across_failover_and_does_not_retry_syntax_errors() {
        // Closed port simulates a hard-killed owner node.
        let dead_port = {
            let l = TcpListener::bind("127.0.0.1:0").unwrap();
            l.local_addr().unwrap().port()
        };
        let dead_addr = format!("http://127.0.0.1:{dead_port}");

        // Surviving seed serves topology promoting itself on the 2nd refresh,
        // then answers `/query` with 200 OK (and 400 for syntax errors).
        let live_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let live_port = live_listener.local_addr().unwrap().port();
        let live_addr = format!("http://127.0.0.1:{live_port}");
        let topo_polls = Arc::new(AtomicUsize::new(0));
        let bad_queries = Arc::new(AtomicUsize::new(0));
        let uncertain = Arc::new(AtomicUsize::new(0));
        let fenced = Arc::new(AtomicUsize::new(0));
        let fenced_srv = Arc::clone(&fenced);
        let uncertain_srv = Arc::clone(&uncertain);
        let topo_polls_srv = Arc::clone(&topo_polls);
        let bad_queries_srv = Arc::clone(&bad_queries);
        let live_addr_srv = live_addr.clone();
        let dead_addr_srv = dead_addr.clone();

        let server = std::thread::spawn(move || {
            live_listener.set_nonblocking(false).unwrap();
            for _ in 0..16 {
                let Ok((mut stream, _)) = live_listener.accept() else {
                    break;
                };
                let mut req_buf = Vec::new();
                let mut tmp = [0u8; 4096];
                let mut content_len = 0usize;
                let mut header_end = None;
                loop {
                    let n = stream.read(&mut tmp).unwrap_or(0);
                    if n == 0 {
                        break;
                    }
                    req_buf.extend_from_slice(&tmp[..n]);
                    if header_end.is_none() {
                        if let Some(pos) = req_buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            header_end = Some(pos + 4);
                            let hdrs = String::from_utf8_lossy(&req_buf[..pos]);
                            for line in hdrs.lines() {
                                if let Some((k, v)) = line.split_once(':') {
                                    if k.trim().eq_ignore_ascii_case("content-length") {
                                        content_len = v.trim().parse().unwrap_or(0);
                                    }
                                }
                            }
                        }
                    }
                    if let Some(hend) = header_end {
                        if req_buf.len() >= hend + content_len {
                            break;
                        }
                    }
                }
                let req = String::from_utf8_lossy(&req_buf);
                let (status, body) = if req.starts_with("GET /cluster/topology") {
                    let poll = topo_polls_srv.fetch_add(1, Ordering::SeqCst) + 1;
                    let owner = if poll >= 2 {
                        &live_addr_srv
                    } else {
                        &dead_addr_srv
                    };
                    let epoch = if poll >= 2 { 2 } else { 1 };
                    let json = format!(
                        r#"{{"ranges":[{{"collection":"kv","range_id":0,"slot_start":0,"slot_end":16384,"owner_id":"n1","owner_http_addr":"{owner}","ownership_epoch":{epoch},"catalog_version":{epoch},"shard_column":"id"}}],"peers":[{{"http_addr":"{live_addr_srv}"}}]}}"#
                    );
                    ("200 OK", json)
                } else if req.contains("LEASE_PENDING")
                    && bad_queries_srv.fetch_add(1, Ordering::SeqCst) == 3
                {
                    ("400 Bad Request", r#"{"ok":false,"error":"query error: read-only violation: waiting for cluster admission and a valid lease"}"#.into())
                } else if req.contains("OWNER_FENCED")
                    && fenced_srv.fetch_add(1, Ordering::SeqCst) < 2
                {
                    ("400 Bad Request", r#"{"ok":false,"error":"query error: read-only violation: cluster owner lease expired for clientes/10 — self-fenced until quorum is restored"}"#.into())
                } else if req.contains("QUORUM_UNKNOWN") {
                    bad_queries_srv.fetch_add(1, Ordering::SeqCst);
                    (
                        "504 Gateway Timeout",
                        r#"{"ok":false,"code":"commit_uncertain"}"#.into(),
                    )
                } else if req.contains("LOST_REPLY")
                    && uncertain_srv.fetch_add(1, Ordering::SeqCst) < 3
                {
                    (
                        "504 Gateway Timeout",
                        r#"{"ok":false,"code":"forward_uncertain"}"#.into(),
                    )
                } else if req.contains("SYNTAX_BROKEN") {
                    bad_queries_srv.fetch_add(1, Ordering::SeqCst);
                    (
                        "400 Bad Request",
                        r#"{"ok":false,"error":"syntax error"}"#.into(),
                    )
                } else {
                    ("200 OK", r#"{"ok":true,"result":{"records":[]}}"#.into())
                };
                let resp = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes());
            }
        });

        let client = ClusterHttpClient::new([&dead_addr, &live_addr])
            .with_failover_retry_budget(Duration::from_millis(1_500));
        // Poll 1 caches dead_addr as owner.
        assert_eq!(client.refresh_topology().unwrap(), 1);
        assert_eq!(client.target_owner_for("kv", b"k1").unwrap(), dead_addr);

        // `query_for_key` hits dead_addr, refreshes topology, discovers live_addr
        // on poll 2, and succeeds with ZERO client-visible errors!
        let ok = client
            .query_for_key("kv", b"k1", "INSERT INTO kv VALUES (1)", Some("quorum"))
            .expect("failover retry should succeed");
        assert_eq!(ok["ok"], SerdeValue::Bool(true));
        assert!(topo_polls.load(Ordering::SeqCst) >= 2);

        // Genuine SQL syntax error must NEVER be retried.
        let err = client
            .query_for_key("kv", b"k1", "SYNTAX_BROKEN", None)
            .expect_err("syntax error must fail immediately");
        assert_eq!(err.code, ErrorCode::QueryError);
        assert_eq!(bad_queries.load(Ordering::SeqCst), 1);

        // A cached owner and a seed can both lose the acknowledgement.
        // Neither API may replay implicitly, even with another seed available.
        client
            .query_for_key("kv", b"k1", "LOST_REPLY", None)
            .unwrap_err();
        assert_eq!(uncertain.load(Ordering::SeqCst), 1);
        let seeds = ClusterHttpClient::new([&live_addr, &live_addr]);
        seeds.query_any("LOST_REPLY", None).unwrap_err();
        assert_eq!(uncertain.load(Ordering::SeqCst), 2);
        seeds.query_any_idempotent("LOST_REPLY", None).unwrap();
        assert_eq!(uncertain.load(Ordering::SeqCst), 4);
        seeds
            .query_any_idempotent("SYNTAX_BROKEN", None)
            .unwrap_err();
        assert_eq!(bad_queries.load(Ordering::SeqCst), 2);
        seeds
            .query_any_idempotent("QUORUM_UNKNOWN", None)
            .unwrap_err();
        assert_eq!(bad_queries.load(Ordering::SeqCst), 3);
        seeds.query_any_idempotent("LEASE_PENDING", None).unwrap();
        assert_eq!(bad_queries.load(Ordering::SeqCst), 5);
        seeds.query_any("OWNER_FENCED", None).unwrap_err();
        assert_eq!(fenced.load(Ordering::SeqCst), 1);
        seeds.query_any_idempotent("OWNER_FENCED", None).unwrap();
        assert_eq!(fenced.load(Ordering::SeqCst), 3);

        drop(server);
    }
}
