use super::*;
use reddb_types::encoding::hex;
use sha2::{Digest, Sha256};
use std::time::{SystemTime, UNIX_EPOCH};

impl RedDBServer {
    pub(super) fn charge_rest_request(&self, user: &crate::auth::UserId) -> Result<()> {
        let quota = integer(&self.runtime, "rest.rate_limit.max_requests", 0)?;
        self.charge_rest_scope((&user.tenant, &user.username), quota)
    }

    pub(super) fn charge_visitor_request(&self, publication: &str, headers: &Args) -> Result<()> {
        // Only the transport can supply this pseudo-header from the socket.
        let peer = headers
            .get(":rest-peer")
            .map(String::as_str)
            .unwrap_or("unknown");
        let per_ip = integer(&self.runtime, "rest.rate_limit.visitor_per_ip", 60)?;
        let total = integer(
            &self.runtime,
            "rest.rate_limit.visitor_per_publication",
            1000,
        )?;
        self.charge_rest_scope(("visitor-ip", (publication, peer)), per_ip)?;
        self.charge_rest_scope((("visitor", "publication"), publication), total)
    }

    fn charge_rest_scope<A: serde::Serialize, B: serde::Serialize>(
        &self,
        scope: (A, B),
        quota: i64,
    ) -> Result<()> {
        if quota == 0 {
            return Ok(());
        }
        let window = integer(&self.runtime, "rest.rate_limit.window_seconds", 60)?;
        if quota < 0 || !(1..=i64::MAX / 2000).contains(&window) {
            return Err(config_error());
        }
        let seconds = window as u64;
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| config_error())?
            .as_secs();
        let scope = serde_json::to_vec(&(scope.0, scope.1, seconds, now / seconds))
            .map_err(|_| config_error())?;
        let key = hex::encode(Sha256::digest(scope));
        let unavailable = || json_error(503, "REST rate limit store unavailable");
        let count = match (
            std::env::var_os("REDDB_REST_COUNTER_ORIGIN"),
            std::env::var_os("REDDB_REST_COUNTER_TOKEN"),
        ) {
            (None, None) => self.increment_private_meter(&key, seconds)?,
            (Some(origin), Some(token)) => shared_increment(
                origin.to_str().ok_or_else(unavailable)?,
                token.to_str().ok_or_else(unavailable)?,
                &key,
                seconds,
            )
            .ok_or_else(unavailable)?,
            _ => return Err(unavailable()),
        };
        if count > quota {
            let wait = seconds - now % seconds;
            return Err(header(
                json_error(429, "REST rate limit exceeded"),
                "retry-after",
                &wait.to_string(),
            )?);
        }
        Ok(())
    }

    fn increment_private_meter(&self, key: &str, seconds: u64) -> Result<i64> {
        let unavailable = || json_error(503, "REST rate limit store unavailable");
        // The private meter has its own catalog and WAL. Runtime bootstrap and
        // KV maintenance run under its embedded identity. Drop the guard here,
        // before returning to the caller's application database.
        let _meter_identity = crate::server::request_identity::RequestIdentityGuard::install(None);
        let increment = |rt: &RedDBRuntime| {
            crate::runtime::impl_kv::KvAtomicOps::new(rt)
                .incr(
                    crate::catalog::CollectionModel::KV,
                    "rest_counters",
                    key,
                    1,
                    Some(seconds * 2000),
                )
                .map_err(|err| {
                    tracing::warn!(error = %err, "REST meter increment failed");
                    unavailable()
                })
        };
        // The private counter database has no HTTP listener, users or published
        // collections. Opening it lazily keeps disabled meters off the write path.
        let mut slot = self.rest_meter.lock().map_err(|_| unavailable())?;
        if let Some(rt) = slot.as_ref() {
            let rt = rt.clone();
            drop(slot);
            increment(&rt)
        } else {
            let db = self.runtime.db();
            let options = match &db.options().data_path {
                Some(path) if db.options().mode.is_persistent() => {
                    let mut filename = path.as_os_str().to_owned();
                    filename.push(".rest-quota");
                    let directory = std::path::PathBuf::from(filename);
                    std::fs::create_dir_all(&directory).map_err(|_| unavailable())?;
                    crate::api::RedDBOptions::persistent(directory.join("counters.rdb"))
                }
                _ => crate::api::RedDBOptions::memory_only(),
            };
            let rt = RedDBRuntime::with_options(options).map_err(|err| {
                tracing::warn!(error = %err, "REST meter open failed");
                unavailable()
            })?;
            if rt.db().collection_contract("rest_counters").is_none() {
                rt.execute_query("CREATE KV rest_counters").map_err(|err| {
                    tracing::warn!(error = %err, "REST meter initialization failed");
                    unavailable()
                })?;
            }
            let count = increment(&rt)?;
            *slot = Some(rt);
            Ok(count)
        }
    }
}

// Multiple RedDB frontends may charge the same private KV writer. Only the
// meter credential leaves the server, and the POST target is the native INCR verb.
fn shared_increment(origin: &str, token: &str, key: &str, seconds: u64) -> Option<i64> {
    use std::sync::OnceLock;
    static AGENT: OnceLock<ureq::Agent> = OnceLock::new();
    let url: http::Uri = origin.parse().ok()?;
    let host = url.host()?;
    let local = host == "localhost"
        || host
            .trim_matches(['[', ']'])
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback());
    if token.is_empty()
        || url.authority()?.as_str().contains('@')
        || url.query().is_some()
        || !matches!(url.path(), "" | "/")
        || !(url.scheme_str() == Some("https") || (local && url.scheme_str() == Some("http")))
    {
        return None;
    }
    let agent = AGENT.get_or_init(|| {
        ureq::Agent::config_builder()
            .max_redirects(0)
            .timeout_global(Some(std::time::Duration::from_secs(5)))
            .build()
            .into()
    });
    let endpoint = format!(
        "{}/v1/kv/rest_counters/w_{key}/incr",
        origin.trim_end_matches('/')
    );
    let body = serde_json::json!({"by": 1, "expire_ms": seconds * 2000}).to_string();
    let mut response = agent
        .post(&endpoint)
        .header(
            "Authorization",
            reddb_wire::auth::bearer_authorization_value(token),
        )
        .header("Content-Type", "application/json")
        .send(body.as_bytes())
        .ok()?;
    if !response.status().is_success() {
        return None;
    }
    let raw = response
        .body_mut()
        .with_config()
        .limit(8192)
        .read_to_vec()
        .ok()?;
    let parsed: serde_json::Value = serde_json::from_slice(&raw).ok()?;
    let value = parsed.pointer("/result/records/0/values/value")?;
    value
        .as_i64()
        .or_else(|| value.get("$int")?.as_str()?.parse().ok())
        .filter(|n| *n > 0)
}
