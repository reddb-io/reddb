//! Remote, tenant-scoped access to the existing native Blob Cache.
//! Application namespaces never address the runtime's internal result cache.
use super::*;
use crate::auth::policies::{EvalContext, ResourceRef};
use crate::presentation::cache::{
    self, cache_field, cache_fields, cache_integer, CachePolicyInput, CachePutInput, KEY_BYTES_MAX,
    NAMESPACE_BYTES_MAX, VALUE_BYTES_MAX,
};
use crate::serde_json::JsonDecode;
use crate::server::handlers_auth::resolve_auth_caller;
use crate::server::route_catalog::RouteRequest;
use crate::storage::cache::blob::{BlobCachePolicy, BlobCachePut, CacheError, CachePresence};
use crate::storage::cache::sweeper::BlobCacheSweeper;
#[cfg(test)]
use reddb_types::encoding::base64::Base64;

const BATCH_ITEMS_MAX: usize = 256;
const BATCH_VALUE_BYTES_MAX: usize = 8 * 1024 * 1024;
const BATCH_KEYS_BODY_BYTES_MAX: usize = BATCH_ITEMS_MAX * (KEY_BYTES_MAX + 16);

struct CacheTagsInput {
    tags: Vec<String>,
}

struct CacheMgetInput {
    keys: Vec<String>,
}

struct CacheMputInput {
    entries: Vec<CacheMputEntryInput>,
}

struct CacheMputEntryInput {
    key: String,
    value: String,
    ttl_ms: Option<u64>,
    tags: Vec<String>,
    policy: CachePolicyInput,
}

#[derive(Default)]
struct CacheExpiryInput {
    ttl_ms: Option<u64>,
    expires_at_unix_ms: Option<u64>,
    persist: Option<bool>,
}

impl JsonDecode for CacheTagsInput {
    fn from_json_value(value: JsonValue) -> Result<Self, String> {
        cache_fields(&value, &["tags"])?;
        Ok(Self {
            tags: cache_field(&value, "tags")?.ok_or("cache tags are required")?,
        })
    }
}

impl JsonDecode for CacheMgetInput {
    fn from_json_value(value: JsonValue) -> Result<Self, String> {
        cache_fields(&value, &["keys"])?;
        Ok(Self {
            keys: cache_field(&value, "keys")?.ok_or("cache keys are required")?,
        })
    }
}

impl JsonDecode for CacheMputInput {
    fn from_json_value(value: JsonValue) -> Result<Self, String> {
        cache_fields(&value, &["entries"])?;
        Ok(Self {
            entries: cache_field(&value, "entries")?.ok_or("cache entries are required")?,
        })
    }
}

impl JsonDecode for CacheMputEntryInput {
    fn from_json_value(value: JsonValue) -> Result<Self, String> {
        cache_fields(&value, &["key", "value", "ttl_ms", "tags", "policy"])?;
        Ok(Self {
            key: cache_field(&value, "key")?.ok_or("cache key is required")?,
            value: cache_field(&value, "value")?.ok_or("cache value is required")?,
            ttl_ms: cache_integer(&value, "ttl_ms")?,
            tags: cache_field(&value, "tags")?.unwrap_or_default(),
            policy: cache_field(&value, "policy")?.unwrap_or_default(),
        })
    }
}

impl JsonDecode for CacheExpiryInput {
    fn from_json_value(value: JsonValue) -> Result<Self, String> {
        cache_fields(&value, &["ttl_ms", "expires_at_unix_ms", "persist"])?;
        Ok(Self {
            ttl_ms: cache_integer(&value, "ttl_ms")?,
            expires_at_unix_ms: cache_integer(&value, "expires_at_unix_ms")?,
            persist: cache_field(&value, "persist")?,
        })
    }
}

impl RedDBServer {
    pub(crate) fn handle_cache(
        &self,
        request: &RouteRequest<'_>,
        operation: &str,
        action: &str,
    ) -> HttpResponse {
        let mut response = cache_segment(
            request.matched.params.get("namespace").map(String::as_str),
            NAMESPACE_BYTES_MAX,
        )
        .and_then(|namespace| {
            self.cache_operation(
                request,
                &namespace,
                request.matched.params.get("key").map(String::as_str),
                operation,
                action,
            )
        })
        .unwrap_or_else(|response| response);
        response.extra_headers.push((
            "Cache-Control",
            header_escape_guard::HeaderEscapeGuard::header_value("no-store")
                .expect("static cache-control header is safe"),
        ));
        response
    }

    pub(super) fn cache_operation(
        &self,
        request: &RouteRequest<'_>,
        logical_namespace: &str,
        key: Option<&str>,
        operation: &str,
        action: &str,
    ) -> Result<HttpResponse, HttpResponse> {
        let namespace = self.cache_namespace(request.headers, logical_namespace, action)?;
        let cache = self.runtime.result_blob_cache();
        let result = match operation {
            "put" => {
                // Bound base64 before decoding or allocating the raw payload.
                if request.body.len() > VALUE_BYTES_MAX * 2 {
                    return Err(json_error(413, "cache request is too large"));
                }
                let input: CachePutInput = cache_json(request.body)?;
                let value = cache::decode_blob(&input.value)
                    .map_err(|(code, msg)| json_error(code, msg))?;
                validate_tags(&input.tags)?;
                let policy = cache_policy(input.ttl_ms, input.policy)?;
                let key = cache_segment(key, KEY_BYTES_MAX)?;
                cache
                    .put(
                        namespace,
                        key,
                        BlobCachePut::new(value)
                            .with_tags(input.tags)
                            .with_policy(policy),
                    )
                    .map_err(cache_error)?;
                crate::json!({ "ok": true })
            }
            "get" => {
                let key = cache_segment(key, KEY_BYTES_MAX)?;
                let body = match cache.get(&namespace, &key) {
                    Some(hit) => cache::cache_hit_body(&key, &hit, crate::utils::now_unix_millis()),
                    None => cache::cache_miss_body(&key),
                };
                return Ok(HttpResponse {
                    status: 200,
                    body: body.into(),
                    content_type: "application/json",
                    extra_headers: Vec::new(),
                });
            }
            "mget" => {
                if request.body.len() > BATCH_KEYS_BODY_BYTES_MAX {
                    return Err(json_error(413, "cache batch request is too large"));
                }
                let input: CacheMgetInput = cache_json(request.body)?;
                validate_batch_count(input.keys.len())?;
                let mut key_bytes = 0usize;
                for key in &input.keys {
                    validate_cache_text(key, KEY_BYTES_MAX, false)?;
                    key_bytes = key_bytes.saturating_add(key.len());
                }
                let now_ms = crate::utils::now_unix_millis();
                let mut body = String::with_capacity(
                    16usize
                        .saturating_add(key_bytes)
                        .saturating_add(input.keys.len().saturating_mul(256)),
                );
                body.push_str(r#"{"entries":["#);
                for (idx, key) in input.keys.iter().enumerate() {
                    if idx > 0 {
                        body.push(',');
                    }
                    match cache.get(&namespace, key) {
                        Some(hit) => cache::write_cache_hit(&mut body, key, &hit, now_ms),
                        None => cache::write_cache_miss(&mut body, key),
                    }
                    .expect("writing JSON to a String cannot fail");
                }
                body.push_str("]}");
                return Ok(HttpResponse {
                    status: 200,
                    body: body.into(),
                    content_type: "application/json",
                    extra_headers: Vec::new(),
                });
            }
            "mput" => {
                if request.body.len() > BATCH_VALUE_BYTES_MAX * 2 {
                    return Err(json_error(413, "cache batch request is too large"));
                }
                let input: CacheMputInput = cache_json(request.body)?;
                validate_batch_count(input.entries.len())?;
                let mut decoded = Vec::with_capacity(input.entries.len());
                let mut total_bytes = 0usize;
                for entry in input.entries {
                    validate_cache_text(&entry.key, KEY_BYTES_MAX, false)?;
                    validate_tags(&entry.tags)?;
                    let value = cache::decode_blob(&entry.value)
                        .map_err(|(code, msg)| json_error(code, msg))?;
                    total_bytes = total_bytes.saturating_add(value.len());
                    if total_bytes > BATCH_VALUE_BYTES_MAX {
                        return Err(json_error(413, "cache batch values are too large"));
                    }
                    decoded.push((
                        entry.key,
                        value,
                        entry.tags,
                        cache_policy(entry.ttl_ms, entry.policy)?,
                    ));
                }
                let stored = decoded.len();
                for (key, value, tags, policy) in decoded {
                    cache
                        .put(
                            namespace.clone(),
                            key,
                            BlobCachePut::new(value).with_tags(tags).with_policy(policy),
                        )
                        .map_err(cache_error)?;
                }
                crate::json!({ "stored": stored })
            }
            "exists" => {
                let key = cache_segment(key, KEY_BYTES_MAX)?;
                let presence = match cache.exists(&namespace, &key) {
                    CachePresence::Present => "present",
                    CachePresence::Absent => "absent",
                    CachePresence::MaybePresent => "maybe",
                };
                crate::json!({ "status": presence })
            }
            "expiry" => {
                let key = cache_segment(key, KEY_BYTES_MAX)?;
                let input: CacheExpiryInput = cache_json(request.body)?;
                let choices = usize::from(input.ttl_ms.is_some())
                    + usize::from(input.expires_at_unix_ms.is_some())
                    + usize::from(input.persist == Some(true));
                if choices != 1 || input.persist == Some(false) {
                    return Err(json_error(
                        400,
                        "set exactly one of ttl_ms, expires_at_unix_ms or persist=true",
                    ));
                }
                let updated = if let Some(ttl_ms) = input.ttl_ms {
                    cache.expire(&namespace, &key, ttl_ms)
                } else if let Some(expires_at) = input.expires_at_unix_ms {
                    cache.expire_at(&namespace, &key, expires_at)
                } else {
                    cache.persist(&namespace, &key)
                }
                .map_err(cache_error)?;
                crate::json!({ "updated": updated })
            }
            "invalidate" => {
                let key = cache_segment(key, KEY_BYTES_MAX)?;
                crate::json!({ "removed": cache.invalidate_key(&namespace, &key) })
            }
            "invalidate_prefix" => {
                let prefix = request
                    .query
                    .get("prefix")
                    .ok_or_else(|| json_error(400, "prefix is required"))?;
                // The transport keeps query values encoded; decode exactly once,
                // including form-style spaces, before matching literal key bytes.
                let prefix = percent_decode_path_segment(&prefix.replace('+', " "))
                    .map_err(|_| json_error(400, "invalid cache prefix encoding"))?;
                validate_cache_text(&prefix, KEY_BYTES_MAX, true)?;
                crate::json!({ "removed": cache.invalidate_prefix(&namespace, &prefix) })
            }
            "invalidate_tags" => {
                let input: CacheTagsInput = cache_json(request.body)?;
                validate_tags(&input.tags)?;
                let tags: Vec<&str> = input.tags.iter().map(String::as_str).collect();
                crate::json!({ "removed": cache.invalidate_tags(&namespace, &tags) })
            }
            "flush" => {
                BlobCacheSweeper::flush_namespace(cache, &namespace);
                crate::json!({ "ok": true })
            }
            _ => return Err(json_error(404, "unknown cache operation")),
        };
        Ok(json_response(200, result))
    }

    fn cache_namespace(
        &self,
        headers: &BTreeMap<String, String>,
        namespace: &str,
        action: &str,
    ) -> Result<String, HttpResponse> {
        let caller = resolve_auth_caller(self, headers).or_else(|| {
            let validator = self.runtime.oauth_validator()?;
            let token = headers.get("authorization")?.strip_prefix("Bearer ")?;
            let (tenant, username, role) =
                crate::wire::redwire::auth::validate_oauth_jwt_full(&validator, token).ok()?;
            Some(crate::server::handlers_auth::AuthCaller {
                id: crate::auth::UserId::from_parts(tenant.as_deref(), &username),
                role,
            })
        });
        if (self
            .auth_store
            .as_ref()
            .is_some_and(|store| store.is_enabled())
            || self.runtime.oauth_validator().is_some())
            && caller.is_none()
        {
            return Err(json_error(
                401,
                "cache access requires an authenticated user",
            ));
        }
        let tenant = caller
            .as_ref()
            .and_then(|caller| caller.id.tenant.as_deref());
        if let Some(caller) = &caller {
            let allowed = if action == "cache:read" {
                caller.role.can_read()
            } else {
                caller.role.can_write()
            };
            if !allowed {
                return Err(json_error(
                    403,
                    "cache operation is not allowed for this role",
                ));
            }
            if let Some(store) = self
                .auth_store
                .as_ref()
                .filter(|store| store.iam_authorization_enabled())
            {
                let resource = match tenant {
                    Some(tenant) => ResourceRef::new("cache", namespace).with_tenant(tenant),
                    None => ResourceRef::new("cache", namespace),
                };
                let now_ms = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |time| time.as_millis());
                let context = EvalContext {
                    principal_tenant: caller.id.tenant.clone(),
                    current_tenant: caller.id.tenant.clone(),
                    peer_ip: None,
                    mfa_present: false,
                    now_ms,
                    principal_is_admin_role: caller.role.can_admin(),
                    principal_is_platform_scoped: tenant.is_none(),
                };
                if !store.check_policy_authz_with_role(
                    &caller.id,
                    action,
                    &resource,
                    &context,
                    caller.role,
                ) {
                    return Err(json_error(403, "cache operation denied by IAM policy"));
                }
            }
        }
        // A length-delimited tenant prefix distinguishes platform scope, empty
        // tenant IDs and caller-controlled namespaces, including separator bytes.
        Ok(match tenant {
            Some(tenant) => format!("http-cache:t{}:{tenant}:{namespace}", tenant.len()),
            None => format!("http-cache:p:{namespace}"),
        })
    }
}

fn cache_segment(value: Option<&str>, limit: usize) -> Result<String, HttpResponse> {
    let value = value.ok_or_else(|| json_error(400, "cache path segment is required"))?;
    let value = percent_decode_path_segment(value)
        .map_err(|_| json_error(400, "invalid cache path encoding"))?;
    validate_cache_text(&value, limit, false)?;
    Ok(value)
}

fn validate_batch_count(count: usize) -> Result<(), HttpResponse> {
    if count == 0 || count > BATCH_ITEMS_MAX {
        return Err(json_error(
            400,
            "cache batch must contain between 1 and 256 items",
        ));
    }
    Ok(())
}

fn cache_json<T: JsonDecode>(body: &[u8]) -> Result<T, HttpResponse> {
    crate::serde_json::from_slice(body).map_err(|_| json_error(400, "invalid cache JSON body"))
}

fn validate_cache_text(value: &str, limit: usize, allow_empty: bool) -> Result<(), HttpResponse> {
    cache::validate_cache_text(value, limit, allow_empty).map_err(|msg| json_error(400, msg))
}

fn validate_tags(tags: &[String]) -> Result<(), HttpResponse> {
    cache::validate_tags(tags).map_err(|msg| json_error(400, msg))
}

fn cache_policy(
    ttl_ms: Option<u64>,
    input: CachePolicyInput,
) -> Result<BlobCachePolicy, HttpResponse> {
    cache::cache_policy(ttl_ms, input).map_err(|msg| json_error(400, msg))
}

fn cache_error(error: CacheError) -> HttpResponse {
    match error {
        CacheError::BlobTooLarge { .. } | CacheError::MetadataTooLarge { .. } => {
            json_error(413, "cache value or metadata is too large")
        }
        CacheError::VersionMismatch { .. } => json_error(409, "cache version conflict"),
        CacheError::TooManyNamespaces { .. } => {
            json_error(429, "cache namespace capacity exceeded")
        }
        CacheError::L2Full { .. } | CacheError::L2Io(_) => {
            json_error(503, "cache storage is unavailable")
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::policies::Policy;
    use crate::auth::store::PrincipalRef;
    use crate::auth::{AuthConfig, AuthStore, Role, UserId};

    fn server() -> RedDBServer {
        RedDBServer::new(
            RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("test runtime"),
        )
    }

    fn request(
        server: &RedDBServer,
        method: &str,
        path: &str,
        body: &str,
        token: Option<&str>,
    ) -> HttpResponse {
        let (path, prefix) = path
            .split_once("?prefix=")
            .map_or((path, None), |(path, prefix)| (path, Some(prefix)));
        let mut headers = BTreeMap::new();
        if let Some(token) = token {
            headers.insert("authorization".into(), format!("Bearer {token}"));
        }
        // Caller-controlled tenant headers cannot select another cache partition.
        headers.insert("x-reddb-tenant".into(), "foreign".into());
        let query = prefix
            .map(|prefix| BTreeMap::from([("prefix".into(), prefix.into())]))
            .unwrap_or_default();
        server.route(HttpRequest {
            method: method.into(),
            path: path.into(),
            query,
            headers,
            body: body.as_bytes().to_vec(),
        })
    }

    fn value(response: HttpResponse) -> ::serde_json::Value {
        assert_eq!(
            response.status,
            200,
            "{}",
            String::from_utf8_lossy(&response.body)
        );
        ::serde_json::from_slice(&response.body).expect("JSON cache response")
    }

    fn put(server: &RedDBServer, namespace: &str, key: &str, bytes: &[u8], token: Option<&str>) {
        let body = ::serde_json::json!({ "value": Base64::Standard.encode(bytes), "ttl_ms": 600_000, "tags": ["daily"] }).to_string();
        value(request(
            server,
            "PUT",
            &format!("/cache/ns/{namespace}/{key}"),
            &body,
            token,
        ));
    }

    #[test]
    fn native_cache_http_binary_roundtrip_ttl_and_reserved_key_names() {
        let server = server();
        for key in [
            "tokens",
            "tags",
            "flush",
            "invalidate-tags",
            "a%2Fb%3Ac%25%20%E2%98%83",
        ] {
            put(&server, "bigquery", key, &[0, 255, 128, 13, 10], None);
            let response = request(
                &server,
                "GET",
                &format!("/cache/ns/bigquery/{key}"),
                "",
                None,
            );
            assert!(response
                .extra_headers
                .iter()
                .any(|(name, value)| *name == "Cache-Control" && value == "no-store"));
            assert_eq!(
                value(response)["value"],
                Base64::Standard.encode([0, 255, 128, 13, 10])
            );
            value(request(
                &server,
                "DELETE",
                &format!("/cache/ns/bigquery/{key}"),
                "",
                None,
            ));
            assert!(value(request(
                &server,
                "GET",
                &format!("/cache/ns/bigquery/{key}"),
                "",
                None
            ))["value"]
                .is_null());
        }
        value(request(
            &server,
            "PUT",
            "/cache/ns/bigquery/short",
            r#"{"value":"YQ==","ttl_ms":1}"#,
            None,
        ));
        std::thread::sleep(Duration::from_millis(10));
        assert!(value(request(
            &server,
            "GET",
            "/cache/ns/bigquery/short",
            "",
            None
        ))["value"]
            .is_null());
        // The authoritative GET removed the expired L2 metadata, but the
        // no-false-negative Bloom synopsis cannot clear its insertion bits.
        assert_eq!(
            value(request(
                &server,
                "GET",
                "/cache/ns/bigquery/short/exists",
                "",
                None
            ))["status"],
            "maybe"
        );
    }

    #[test]
    fn native_cache_http_batches_values_and_reports_ttl_metadata() {
        let server = server();
        let body = ::serde_json::json!({
            "entries": [
                { "key": "a", "value": Base64::Standard.encode(b"one"), "ttl_ms": 60_000 },
                { "key": "b", "value": Base64::Standard.encode([0, 255]), "tags": ["batch"] }
            ]
        })
        .to_string();
        assert_eq!(
            value(request(
                &server,
                "POST",
                "/cache/ns/batched/mput",
                &body,
                None,
            ))["stored"],
            2
        );

        let response = value(request(
            &server,
            "POST",
            "/cache/ns/batched/mget",
            r#"{"keys":["a","missing","b"]}"#,
            None,
        ));
        let entries = response["entries"].as_array().expect("batch entries");
        assert_eq!(entries.len(), 3);
        assert_eq!(entries[0]["key"], "a");
        assert_eq!(entries[0]["value"], Base64::Standard.encode(b"one"));
        assert_eq!(entries[0]["size_bytes"], 3);
        assert!(entries[0]["ttl_ms"]
            .as_i64()
            .is_some_and(|ttl| ttl <= 60_000));
        assert!(entries[0]["expires_at_unix_ms"].as_i64().is_some());
        assert!(entries[1]["value"].is_null());
        assert_eq!(entries[2]["value"], Base64::Standard.encode([0, 255]));
    }

    #[test]
    fn native_cache_http_updates_and_removes_ttl_without_rewriting_value() {
        let server = server();
        put(&server, "sessions", "token", b"secret", None);

        assert_eq!(
            value(request(
                &server,
                "PATCH",
                "/cache/ns/sessions/token/ttl",
                r#"{"ttl_ms":25}"#,
                None,
            ))["updated"],
            true
        );
        let expiring = value(request(
            &server,
            "GET",
            "/cache/ns/sessions/token",
            "",
            None,
        ));
        assert_eq!(expiring["value"], Base64::Standard.encode(b"secret"));
        assert!(expiring["ttl_ms"].as_i64().is_some_and(|ttl| ttl <= 25));

        assert_eq!(
            value(request(
                &server,
                "PATCH",
                "/cache/ns/sessions/token/ttl",
                r#"{"persist":true}"#,
                None,
            ))["updated"],
            true
        );
        assert!(value(request(
            &server,
            "GET",
            "/cache/ns/sessions/token",
            "",
            None,
        ))["ttl_ms"]
            .is_null());
        assert_eq!(
            value(request(
                &server,
                "PATCH",
                "/cache/ns/sessions/missing/ttl",
                r#"{"ttl_ms":10}"#,
                None,
            ))["updated"],
            false
        );
        for body in [
            r#"{}"#,
            r#"{"persist":false}"#,
            r#"{"ttl_ms":1,"persist":true}"#,
        ] {
            assert_eq!(
                request(&server, "PATCH", "/cache/ns/sessions/token/ttl", body, None,).status,
                400
            );
        }
    }

    #[test]
    fn native_cache_http_rejects_empty_and_oversized_batches() {
        let server = server();
        for body in [r#"{"keys":[]}"#, r#"{"entries":[]}"#] {
            let operation = if body.contains("keys") {
                "mget"
            } else {
                "mput"
            };
            assert_eq!(
                request(
                    &server,
                    "POST",
                    &format!("/cache/ns/batched/{operation}"),
                    body,
                    None,
                )
                .status,
                400
            );
        }
        let keys = (0..=BATCH_ITEMS_MAX)
            .map(|index| format!("k{index}"))
            .collect::<Vec<_>>();
        let body = ::serde_json::json!({ "keys": keys }).to_string();
        assert_eq!(
            request(&server, "POST", "/cache/ns/batched/mget", &body, None,).status,
            400
        );
        let oversized_body = format!(
            r#"{{"keys":["{}"]}}"#,
            "a".repeat(BATCH_KEYS_BODY_BYTES_MAX)
        );
        assert_eq!(
            request(
                &server,
                "POST",
                "/cache/ns/batched/mget",
                &oversized_body,
                None,
            )
            .status,
            413
        );
    }

    #[test]
    fn native_cache_http_invalidations_never_address_internal_or_other_namespaces() {
        let server = server();
        server
            .runtime
            .result_blob_cache()
            .put(
                "runtime.result_cache",
                "secret",
                BlobCachePut::new(b"internal".to_vec()),
            )
            .expect("internal cache value");
        assert!(value(request(
            &server,
            "GET",
            "/cache/ns/runtime.result_cache/secret",
            "",
            None
        ))["value"]
            .is_null());
        for namespace in ["reports", "other"] {
            for key in ["daily:1", "daily:2", "monthly"] {
                put(&server, namespace, key, b"ok", None);
            }
        }
        assert_eq!(
            value(request(
                &server,
                "DELETE",
                "/cache/ns/reports?prefix=daily%3A",
                "",
                None
            ))["removed"],
            2
        );
        assert_eq!(
            value(request(
                &server,
                "POST",
                "/cache/ns/reports/invalidate-tags",
                r#"{"tags":["daily"]}"#,
                None
            ))["removed"],
            1
        );
        assert!(value(request(
            &server,
            "GET",
            "/cache/ns/reports/monthly",
            "",
            None
        ))["value"]
            .is_null());
        put(&server, "reports", "again", b"ok", None);
        value(request(
            &server,
            "POST",
            "/cache/ns/reports/flush",
            "",
            None,
        ));
        assert!(
            value(request(&server, "GET", "/cache/ns/reports/again", "", None))["value"].is_null()
        );
        assert_eq!(
            value(request(&server, "GET", "/cache/ns/other/monthly", "", None))["value"],
            "b2s="
        );
        value(request(
            &server,
            "POST",
            "/cache/ns/runtime.result_cache/flush",
            "",
            None,
        ));
        assert_eq!(
            server
                .runtime
                .result_blob_cache()
                .get("runtime.result_cache", "secret")
                .expect("internal value survived")
                .value(),
            b"internal"
        );
    }

    #[test]
    fn native_cache_http_validates_input_before_touching_cache() {
        let server = server();
        for body in [
            "not JSON",
            r#"{"value":"??"}"#,
            r#"{"value":"YQ==","ttl_ms":-1}"#,
            r#"{"value":"YQ==","ttl_ms":10,"policy":{"ttl_ms":20}}"#,
            r#"{"value":"YQ==","tags":["\u0000"]}"#,
            r#"{"value":"YQ==","policy":{"unknown":true}}"#,
        ] {
            assert_eq!(
                request(&server, "PUT", "/cache/ns/reports/key", body, None).status,
                400,
                "{body}"
            );
        }
        for path in [
            "/cache/ns/bad%00/key",
            "/cache/ns/reports/%FF",
            "/cache/ns/reports/%0A",
        ] {
            assert_eq!(
                request(&server, "PUT", path, r#"{"value":"YQ=="}"#, None).status,
                400
            );
        }
        let large =
            ::serde_json::json!({ "value": Base64::Standard.encode(vec![0; VALUE_BYTES_MAX + 1]) })
                .to_string();
        assert_eq!(
            request(&server, "PUT", "/cache/ns/reports/large", &large, None).status,
            413
        );
        assert_eq!(
            request(&server, "DELETE", "/cache/ns/reports", "", None).status,
            400
        );
        for prefix in ["%FF", "%00", "%GG"] {
            assert_eq!(
                request(
                    &server,
                    "DELETE",
                    &format!("/cache/ns/reports?prefix={prefix}"),
                    "",
                    None,
                )
                .status,
                400
            );
        }
        assert!(
            value(request(&server, "GET", "/cache/ns/reports/key", "", None))["value"].is_null()
        );
    }

    #[test]
    fn native_cache_http_scopes_tenants_and_honors_roles_and_iam_denies() {
        let store = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        let mut keys = Vec::new();
        for (tenant, role) in [
            (Some("acme"), Role::Write),
            (Some("globex"), Role::Write),
            (None, Role::Write),
            (Some("acme"), Role::Read),
        ] {
            let username = if role == Role::Read {
                "reader"
            } else {
                "writer"
            };
            store
                .create_user_in_tenant(tenant, username, "password", role)
                .expect("test user");
            keys.push(
                store
                    .create_api_key_in_tenant(tenant, username, "test", role)
                    .expect("test key")
                    .key,
            );
        }
        let server = server().with_auth(Arc::clone(&store));
        assert_eq!(
            request(&server, "GET", "/cache/ns/reports/key", "", None).status,
            401
        );
        for (key, bytes) in keys.iter().take(3).zip([
            b"acme".as_slice(),
            b"globex".as_slice(),
            b"platform".as_slice(),
        ]) {
            put(&server, "reports", "key", bytes, Some(key));
        }
        assert_eq!(
            value(request(
                &server,
                "GET",
                "/cache/ns/reports/key",
                "",
                Some(&keys[0])
            ))["value"],
            Base64::Standard.encode(b"acme")
        );
        assert_eq!(
            value(request(
                &server,
                "GET",
                "/cache/ns/reports/key",
                "",
                Some(&keys[1])
            ))["value"],
            Base64::Standard.encode(b"globex")
        );
        assert_eq!(
            value(request(
                &server,
                "GET",
                "/cache/ns/reports/key",
                "",
                Some(&keys[3])
            ))["value"],
            Base64::Standard.encode(b"acme")
        );
        assert!(matches!(
            request(
                &server,
                "PUT",
                "/cache/ns/reports/key",
                r#"{"value":"YQ=="}"#,
                Some(&keys[3])
            )
            .status,
            401 | 403
        ));
        value(request(
            &server,
            "POST",
            "/cache/ns/reports/flush",
            "",
            Some(&keys[0]),
        ));
        assert_eq!(
            value(request(
                &server,
                "GET",
                "/cache/ns/reports/key",
                "",
                Some(&keys[1])
            ))["value"],
            Base64::Standard.encode(b"globex")
        );
        let policy = Policy::from_json_str(r#"{"id":"cache-deny","version":1,"statements":[{"effect":"deny","actions":["cache:read","cache:write","cache:invalidate"],"resources":["cache:reports"]}]}"#).expect("cache policy");
        store.put_policy(policy).expect("put policy");
        store
            .attach_policy(
                PrincipalRef::User(UserId::from_parts(Some("globex"), "writer")),
                "cache-deny",
            )
            .expect("attach policy");
        for (method, path, body) in [
            ("GET", "/cache/ns/reports/key", ""),
            ("PUT", "/cache/ns/reports/key", r#"{"value":"YQ=="}"#),
            ("POST", "/cache/ns/reports/mget", r#"{"keys":["key"]}"#),
            (
                "POST",
                "/cache/ns/reports/mput",
                r#"{"entries":[{"key":"key","value":"YQ=="}]}"#,
            ),
            ("PATCH", "/cache/ns/reports/key/ttl", r#"{"ttl_ms":1000}"#),
            ("POST", "/cache/ns/reports/flush", ""),
        ] {
            assert_eq!(
                request(&server, method, path, body, Some(&keys[1])).status,
                403
            );
        }
    }

    #[test]
    fn b101_http_mget_direct_json_parity_order_dups_escapes_expiry_binary_and_headers() {
        let server = server();
        let binary_payload: Vec<u8> = (0u8..=255u8).collect();
        let escaped_key = "a/\"quote\"\\slash:café-東京";
        let mput_body = ::serde_json::json!({
            "entries": [
                {
                    "key": "k_bin",
                    "value": Base64::Standard.encode(&binary_payload),
                    "policy": { "version": 7 }
                },
                {
                    "key": escaped_key,
                    "value": Base64::Standard.encode(b"escaped-val"),
                    "ttl_ms": 600_000,
                    "policy": { "version": 42 }
                },
                {
                    "key": "k_expiring",
                    "value": Base64::Standard.encode(b"ephemeral"),
                    "ttl_ms": 1
                },
                {
                    "key": "k_empty",
                    "value": Base64::Standard.encode([])
                }
            ]
        })
        .to_string();
        assert_eq!(
            value(request(
                &server,
                "POST",
                "/cache/ns/b101/mput",
                &mput_body,
                None,
            ))["stored"],
            4
        );

        // Wait for `k_expiring` to expire so it exercises expired -> miss conversion in mget.
        std::thread::sleep(Duration::from_millis(15));

        // 1. All-miss batch + Content-Type & Cache-Control header parity.
        let miss_resp = request(
            &server,
            "POST",
            "/cache/ns/b101/mget",
            r#"{"keys":["absent_1","absent_2","absent_1"]}"#,
            None,
        );
        assert_eq!(miss_resp.status, 200);
        assert_eq!(miss_resp.content_type, "application/json");
        assert!(miss_resp
            .extra_headers
            .iter()
            .any(|(name, v)| *name == "Cache-Control" && v == "no-store"));
        let miss_json = value(miss_resp);
        let miss_entries = miss_json["entries"].as_array().expect("miss entries");
        assert_eq!(miss_entries.len(), 3);
        for (idx, expected_key) in ["absent_1", "absent_2", "absent_1"].iter().enumerate() {
            assert_eq!(miss_entries[idx]["key"], *expected_key);
            assert!(miss_entries[idx]["value"].is_null());
            assert!(miss_entries[idx]["size_bytes"].is_null());
            assert!(miss_entries[idx]["expires_at_unix_ms"].is_null());
            assert!(miss_entries[idx]["ttl_ms"].is_null());
            assert!(miss_entries[idx]["version"].is_null());
            assert_eq!(miss_entries[idx]["stale"], false);
        }

        // 2. Mixed batch with exact order, duplicate hits & misses, escaped/Unicode keys,
        //    binary payload, empty payload, and expired key.
        let query_keys = vec![
            escaped_key,
            "k_bin",
            "missing_mid",
            "k_bin",
            "k_expiring",
            "k_empty",
            escaped_key,
            "missing_mid",
        ];
        let req_body = ::serde_json::json!({ "keys": query_keys }).to_string();
        let resp = request(&server, "POST", "/cache/ns/b101/mget", &req_body, None);
        assert_eq!(resp.status, 200);
        assert_eq!(resp.content_type, "application/json");
        assert!(resp
            .extra_headers
            .iter()
            .any(|(name, v)| *name == "Cache-Control" && v == "no-store"));

        // Verify compact JSON keys are in canonical BTreeMap order by re-serializing via crate::json!
        let raw_body = String::from_utf8(resp.body.to_vec()).expect("utf8 json");
        let parsed = value(resp);
        let entries = parsed["entries"].as_array().expect("mixed entries");
        assert_eq!(entries.len(), query_keys.len());

        // Entry 0 & 6: escaped/Unicode key hit with TTL & version.
        for idx in [0, 6] {
            assert_eq!(entries[idx]["key"], escaped_key);
            assert_eq!(
                entries[idx]["value"],
                Base64::Standard.encode(b"escaped-val")
            );
            assert_eq!(entries[idx]["size_bytes"], 11);
            assert_eq!(entries[idx]["version"], 42);
            assert_eq!(entries[idx]["stale"], false);
            assert!(entries[idx]["expires_at_unix_ms"].as_i64().is_some());
            assert!(entries[idx]["ttl_ms"]
                .as_i64()
                .is_some_and(|ttl| (0..=600_000).contains(&ttl)));
        }
        // Entry 0 and Entry 6 must share the same batch logical timestamp (identical ttl_ms).
        assert_eq!(entries[0]["ttl_ms"], entries[6]["ttl_ms"]);

        // Entry 1 & 3: duplicate binary payload hits.
        for idx in [1, 3] {
            assert_eq!(entries[idx]["key"], "k_bin");
            assert_eq!(
                entries[idx]["value"],
                Base64::Standard.encode(&binary_payload)
            );
            assert_eq!(entries[idx]["size_bytes"], 256);
            assert_eq!(entries[idx]["version"], 7);
            assert!(entries[idx]["expires_at_unix_ms"].is_null());
            assert!(entries[idx]["ttl_ms"].is_null());
            assert_eq!(entries[idx]["stale"], false);
        }

        // Entry 2, 4 (expired), 7: misses.
        for (idx, expected_key) in [(2, "missing_mid"), (4, "k_expiring"), (7, "missing_mid")] {
            assert_eq!(entries[idx]["key"], expected_key);
            assert!(entries[idx]["value"].is_null());
            assert!(entries[idx]["size_bytes"].is_null());
            assert!(entries[idx]["expires_at_unix_ms"].is_null());
            assert!(entries[idx]["ttl_ms"].is_null());
            assert!(entries[idx]["version"].is_null());
            assert_eq!(entries[idx]["stale"], false);
        }

        // Entry 5: 0-byte payload hit.
        assert_eq!(entries[5]["key"], "k_empty");
        assert_eq!(entries[5]["value"], "");
        assert_eq!(entries[5]["size_bytes"], 0);
        assert_eq!(entries[5]["stale"], false);

        // Canonical JSON round-trip check via crate::json::Value (BTreeMap-sorted keys).
        let canonical = crate::serde_json::from_str::<JsonValue>(&raw_body)
            .expect("valid crate json")
            .to_string_compact();
        assert_eq!(raw_body, canonical);

        // 3. Invalid key inside batch (empty or control char) fails closed with 400.
        for bad_body in [
            r#"{"keys":["k_bin",""]}"#,
            r#"{"keys":["k_bin","bad\u0000key"]}"#,
            r#"{"keys":[]}"#,
        ] {
            assert_eq!(
                request(&server, "POST", "/cache/ns/b101/mget", bad_body, None).status,
                400,
                "expected 400 for {bad_body}"
            );
        }

        // 4. Single GET miss also uses direct JSON writer with exact header & JSON parity.
        let single_miss = request(&server, "GET", "/cache/ns/b101/not-here", "", None);
        assert_eq!(single_miss.status, 200);
        assert_eq!(single_miss.content_type, "application/json");
        assert!(single_miss
            .extra_headers
            .iter()
            .any(|(name, v)| *name == "Cache-Control" && v == "no-store"));
        assert_eq!(
            String::from_utf8(single_miss.body.to_vec()).expect("utf8"),
            crate::presentation::cache::cache_miss_json("not-here").to_string_compact()
        );
    }
}
