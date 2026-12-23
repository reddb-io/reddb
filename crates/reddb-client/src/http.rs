//! HTTP / HTTPS transport for the Rust client.
//!
//! Mirrors `drivers/js/src/http.js` so JS + Rust drivers agree on
//! the same REST endpoints. Uses `reqwest` with `rustls-tls`
//! to share the same crypto stack the redwire-tls feature
//! already pulls in.
//!
//! Endpoint mapping (server-side at `src/server/routing.rs`):
//!   query              → POST /query
//!   insert             → POST /collections/:name/rows
//!   bulk_insert        → POST /collections/:name/bulk/rows
//!   get                → GET  /collections/:name/entities/{id}
//!   delete             → DELETE /collections/:name/entities/{id}
//!   health             → GET  /health
//!   version            → GET  /admin/version
//!   auth.login         → POST /auth/login
//!   auth.whoami        → GET  /auth/whoami

use reddb_types::encoding::base64_encode;
use reddb_wire::auth::bearer_authorization_value;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue, AUTHORIZATION, CONTENT_TYPE};
use reqwest::{Client, ClientBuilder, Method, StatusCode};
use serde_json::Value;

use crate::error::{ClientError, ErrorCode, Result};
use crate::types::{BulkInsertResult, InsertResult, JsonValue, KvWatchEvent, QueryResult};

/// HTTP/HTTPS client. Talks the REST surface at the configured
/// `base_url`. `Authorization: Bearer <token>` set when the user
/// supplied a session token (or completed `/auth/login`).
#[derive(Debug, Clone)]
pub struct HttpClient {
    base_url: String,
    inner: Client,
    token: Option<String>,
    read_only: bool,
}

/// Configuration accepted by `HttpClient::connect`.
#[derive(Debug, Clone)]
pub struct HttpOptions {
    pub base_url: String,
    pub token: Option<String>,
    /// Skip TLS server-cert verification (dev only).
    pub dangerous_accept_invalid_certs: bool,
    /// Send `X-RedDB-Read-Only: true` on every HTTP request (`B-118c`).
    pub read_only: bool,
}

impl HttpOptions {
    pub fn new(base_url: impl Into<String>) -> Self {
        Self {
            base_url: base_url.into().trim_end_matches('/').to_string(),
            token: None,
            dangerous_accept_invalid_certs: false,
            read_only: false,
        }
    }

    pub fn with_token(mut self, token: impl Into<String>) -> Self {
        self.token = Some(token.into());
        self
    }

    pub fn with_dangerous_accept_invalid_certs(mut self, accept: bool) -> Self {
        self.dangerous_accept_invalid_certs = accept;
        self
    }

    pub fn with_read_only(mut self, read_only: bool) -> Self {
        self.read_only = read_only;
        self
    }
}

impl HttpClient {
    /// Build a handle without touching the network.
    ///
    /// Callers that must not pay a round-trip up front (one-shot CLI
    /// commands) use this and let the first real request report failure.
    pub fn new(opts: HttpOptions) -> Result<Self> {
        Self::new_with_pem(opts, None, None)
    }

    pub(crate) fn new_with_pem(
        opts: HttpOptions,
        ca: Option<&[u8]>,
        identity: Option<&[u8]>,
    ) -> Result<Self> {
        let mut builder = ClientBuilder::new()
            .tcp_nodelay(true)
            .user_agent(format!("reddb-rs/{}", env!("CARGO_PKG_VERSION")));
        if let Some(ca) = ca {
            for certificate in reqwest::Certificate::from_pem_bundle(ca)
                .map_err(|error| ClientError::new(ErrorCode::InvalidArgument, error.to_string()))?
            {
                builder = builder.add_root_certificate(certificate);
            }
        }
        if let Some(identity) = identity {
            builder = builder.identity(reqwest::Identity::from_pem(identity).map_err(|error| {
                ClientError::new(ErrorCode::InvalidArgument, error.to_string())
            })?);
        }
        if opts.dangerous_accept_invalid_certs {
            builder = builder.danger_accept_invalid_certs(true);
        }
        let client = builder
            .build()
            .map_err(|e| ClientError::new(ErrorCode::Network, format!("reqwest: {e}")))?;
        Ok(Self {
            base_url: opts.base_url,
            inner: client,
            token: opts.token,
            read_only: opts.read_only,
        })
    }

    pub async fn connect(opts: HttpOptions) -> Result<Self> {
        let handle = Self::new(opts)?;
        // Sanity check before returning.
        handle.health().await?;
        Ok(handle)
    }

    /// Exchange username + password at `POST /auth/login` for a
    /// bearer token, then store it for subsequent calls. Returns
    /// the full login envelope so callers can see role + expiry.
    pub async fn login(&mut self, username: &str, password: &str) -> Result<Value> {
        let body = serde_json::json!({
            "username": username,
            "password": password,
        });
        let url = format!("{}/auth/login", self.base_url);
        let response = self
            .inner
            .post(&url)
            .json(&body)
            .send()
            .await
            .map_err(net_err)?;
        let value = decode_envelope(response).await?;
        if let Some(token) = value
            .as_object()
            .and_then(|o| o.get("token"))
            .and_then(|v| v.as_str())
        {
            self.token = Some(token.to_string());
        }
        Ok(value)
    }

    pub async fn health(&self) -> Result<Value> {
        let url = format!("{}/health", self.base_url);
        let resp = self.inner.get(&url).send().await.map_err(net_err)?;
        decode_envelope(resp).await
    }

    /// Fetch sharded cluster topology (`GET /cluster/topology`) if exposed by
    /// this endpoint. Returns `Ok(None)` when the endpoint is not a sharded
    /// cluster coordinator (HTTP 404).
    pub async fn cluster_topology_json(&self) -> Result<Option<Value>> {
        let url = format!("{}/cluster/topology", self.base_url);
        let response = self
            .inner
            .get(&url)
            .headers(self.headers())
            .send()
            .await
            .map_err(net_err)?;
        if response.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        decode_envelope(response).await.map(Some)
    }

    /// Send a JSON request to an HTTP endpoint and return its response body.
    ///
    /// This is the driver-owned escape hatch used by operator CLI commands
    /// whose endpoints do not yet have a transport-neutral method. Request
    /// construction and bearer-header validation stay inside the driver.
    pub async fn post_json(&self, path: &str, body: &JsonValue) -> Result<String> {
        self.post_json_value(path, &json_value_to_serde(body)).await
    }

    /// Fetch a non-streaming HTTP endpoint through the driver's authenticated
    /// request path and return the response body unchanged.
    pub async fn get_text(&self, path: &str) -> Result<String> {
        let url = format!("{}{}", self.base_url, path);
        let response = self
            .inner
            .get(&url)
            .headers(self.headers())
            .send()
            .await
            .map_err(net_err)?;
        decode_text(response).await
    }

    /// Fetch a non-streaming HTTP endpoint and return the raw status code
    /// alongside the body.
    ///
    /// Operator probes (`red doctor`) diagnose on the status itself — a gated
    /// `/metrics` answers 401 rather than failing to connect — so they need
    /// the code instead of a mapped [`ClientError`].
    pub async fn get_text_with_status(&self, path: &str) -> Result<(u16, String)> {
        let url = format!("{}{}", self.base_url, path);
        let response = self
            .inner
            .get(&url)
            .headers(self.headers())
            .send()
            .await
            .map_err(net_err)?;
        let status = response.status().as_u16();
        let text = response
            .text()
            .await
            .map_err(|e| ClientError::new(ErrorCode::Network, format!("read body: {e}")))?;
        Ok((status, text))
    }

    /// Compare-and-set a blob-cache value without exposing the wire-level
    /// base64 representation to callers.
    pub async fn blob_cache_compare_and_set(
        &self,
        namespace: &str,
        key: &str,
        new_value: &[u8],
        new_version: u64,
        expected_version: Option<u64>,
    ) -> Result<String> {
        let mut body = serde_json::json!({
            "namespace": namespace,
            "key": key,
            "new_value_b64": base64_encode(new_value),
            "new_version": new_version,
        });
        if let Some(version) = expected_version {
            body["expected_version"] = Value::from(version);
        }
        self.post_json_value("/admin/cache/compare-and-set", &body)
            .await
    }

    pub async fn query(&self, sql: &str) -> Result<QueryResult> {
        let body = serde_json::json!({ "query": sql });
        let value = self.send_json(Method::POST, "/query", &body).await?;
        Ok(QueryResult::from_envelope(value))
    }

    /// Parameterized HTTP query — sends `{"query": sql, "params": [...]}`
    /// to `POST /query`. The server-side binder (`#358`) accepts the
    /// same JSON envelope shape `Value::into_json_param` emits.
    pub async fn query_with(
        &self,
        sql: &str,
        params: &[crate::params::Value],
    ) -> Result<QueryResult> {
        Ok(QueryResult::from_envelope(
            self.query_json(sql, params).await?,
        ))
    }

    pub async fn query_json(
        &self,
        sql: &str,
        params: &[crate::params::Value],
    ) -> Result<serde_json::Value> {
        let json_params: Vec<serde_json::Value> = params
            .iter()
            .cloned()
            .map(crate::params::Value::into_json_param)
            .collect();
        let body = serde_json::json!({ "query": sql, "params": json_params });
        self.send_json(Method::POST, "/query", &body).await
    }

    pub async fn insert(&self, collection: &str, payload: &JsonValue) -> Result<InsertResult> {
        let url_path = format!("/collections/{}/rows", urlencoded(collection),);
        let row = json_value_to_serde(payload);
        // The server reads the columns from `fields`. Earlier versions of this
        // client left that to the caller, so a row in this form is sent as it is.
        let is_request = row.get("fields").is_some_and(Value::is_object)
            && row.as_object().is_some_and(|row| {
                row.keys().all(|key| {
                    matches!(
                        key.as_str(),
                        "fields" | "metadata" | "links" | "ttl" | "ttl_ms" | "expires_at"
                    )
                })
            });
        let body = if is_request {
            row
        } else {
            serde_json::json!({ "fields": row })
        };
        let value = self.send_json(Method::POST, &url_path, &body).await?;
        let affected = value
            .as_object()
            .and_then(|o| o.get("affected"))
            .and_then(|v| v.as_u64())
            .unwrap_or_else(|| {
                value
                    .as_object()
                    .and_then(|o| o.get("id"))
                    .map(|_| 1)
                    .unwrap_or(0)
            });
        let rid = value
            .as_object()
            .and_then(|o| o.get("rid").or_else(|| o.get("id")))
            .and_then(json_id_to_string);
        let id = value
            .as_object()
            .and_then(|o| o.get("id"))
            .and_then(json_id_to_string)
            .or_else(|| rid.clone());
        Ok(InsertResult { affected, rid, id })
    }

    pub async fn bulk_insert(
        &self,
        collection: &str,
        payloads: &[JsonValue],
    ) -> Result<BulkInsertResult> {
        // An empty list is no request, as over the other transports.
        if payloads.is_empty() {
            return Ok(BulkInsertResult {
                affected: 0,
                rids: Vec::new(),
                ids: Vec::new(),
            });
        }
        let rows: Vec<_> = payloads.iter().map(json_value_to_serde).collect();
        self.bulk_insert_json(collection, &rows).await
    }

    pub async fn bulk_insert_json(
        &self,
        collection: &str,
        rows: &[serde_json::Value],
    ) -> Result<BulkInsertResult> {
        let path = format!("/collections/{}/bulk/rows", urlencoded(collection));
        let rows: Vec<_> = rows
            .iter()
            .map(|row| serde_json::json!({"fields": row}))
            .collect();
        let value = self
            .send_json(Method::POST, &path, &serde_json::json!({"rows": rows}))
            .await?;
        Ok(bulk_insert_result_from_json(value))
    }

    pub async fn delete(&self, collection: &str, id: &str) -> Result<u64> {
        let url_path = format!(
            "/collections/{}/entities/{}",
            urlencoded(collection),
            urlencoded(id),
        );
        let url = format!("{}{}", self.base_url, url_path);
        let resp = self
            .inner
            .delete(&url)
            .headers(self.headers())
            .send()
            .await
            .map_err(net_err)?;
        let missing = resp.status() == StatusCode::NOT_FOUND;
        match decode_envelope(resp).await {
            Ok(_) => Ok(1),
            // A missing row is no error, as over RedWire.
            Err(error) if missing && error.message.contains("entity not found") => Ok(0),
            Err(error) => Err(error),
        }
    }

    pub async fn watch_kv(
        &self,
        collection: &str,
        key: &str,
        since_lsn: Option<u64>,
        limit: Option<u64>,
    ) -> Result<Vec<KvWatchEvent>> {
        let mut path = format!(
            "/collections/{}/kv/{}/watch",
            urlencoded(collection),
            urlencoded(key)
        );
        let mut parts = Vec::new();
        if let Some(lsn) = since_lsn {
            parts.push(format!("since_lsn={lsn}"));
        }
        if let Some(limit) = limit {
            parts.push(format!("limit={limit}"));
        }
        if !parts.is_empty() {
            path.push('?');
            path.push_str(&parts.join("&"));
        }
        let url = format!("{}{}", self.base_url, path);
        let resp = self
            .inner
            .request(Method::GET, &url)
            .headers(self.headers())
            .send()
            .await
            .map_err(net_err)?;
        let status = resp.status();
        let text = resp
            .text()
            .await
            .map_err(|e| ClientError::new(ErrorCode::Network, format!("read body: {e}")))?;
        if !status.is_success() {
            return Err(http_err(status, Some(Value::String(text))));
        }
        let mut out = Vec::new();
        for block in text.split("\n\n") {
            let Some(line) = block.lines().find(|line| line.starts_with("data: ")) else {
                continue;
            };
            let value = serde_json::from_str::<Value>(&line[6..]).map_err(|e| {
                ClientError::new(ErrorCode::Protocol, format!("decode kv watch event: {e}"))
            })?;
            out.push(KvWatchEvent {
                key: value
                    .get("key")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string(),
                op: value
                    .get("op")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string(),
                before: value.get("before").cloned().unwrap_or(Value::Null),
                after: value.get("after").cloned().unwrap_or(Value::Null),
                lsn: value.get("lsn").and_then(Value::as_u64).unwrap_or(0),
                committed_at: value
                    .get("committed_at")
                    .and_then(Value::as_u64)
                    .unwrap_or(0),
                dropped_event_count: value
                    .get("dropped_event_count")
                    .and_then(Value::as_u64)
                    .unwrap_or(0),
            });
        }
        Ok(out)
    }

    pub async fn close(&self) -> Result<()> {
        // HTTP is stateless — nothing to close.
        Ok(())
    }

    async fn send_json(&self, method: Method, path: &str, body: &Value) -> Result<Value> {
        let url = format!("{}{}", self.base_url, path);
        let resp = self
            .inner
            .request(method, &url)
            .headers(self.headers())
            .json(body)
            .send()
            .await
            .map_err(net_err)?;
        decode_envelope(resp).await
    }

    async fn post_json_value(&self, path: &str, body: &Value) -> Result<String> {
        let url = format!("{}{}", self.base_url, path);
        let response = self
            .inner
            .post(&url)
            .headers(self.headers())
            .json(body)
            .send()
            .await
            .map_err(net_err)?;
        decode_text(response).await
    }

    fn headers(&self) -> HeaderMap {
        let mut h = HeaderMap::new();
        h.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        if let Some(t) = &self.token {
            if let Ok(v) = HeaderValue::from_str(&bearer_authorization_value(t)) {
                h.insert(AUTHORIZATION, v);
            }
        }
        if self.read_only {
            h.insert(
                HeaderName::from_static("x-reddb-read-only"),
                HeaderValue::from_static("true"),
            );
        }
        h
    }
}

async fn decode_envelope(response: reqwest::Response) -> Result<Value> {
    let status = response.status();
    let text = response
        .text()
        .await
        .map_err(|e| ClientError::new(ErrorCode::Network, format!("read body: {e}")))?;
    let body: Option<Value> = if text.is_empty() {
        None
    } else {
        match serde_json::from_str::<Value>(&text) {
            Ok(v) => Some(v),
            Err(_) => Some(Value::String(text.clone())),
        }
    };
    if !status.is_success() {
        return Err(http_err(status, body));
    }
    // RedDB envelope is `{ ok, result, error? }` for most endpoints
    // and bare JSON for some; unwrap when present.
    if let Some(Value::Object(map)) = &body {
        if let Some(Value::Bool(false)) = map.get("ok") {
            let msg = map
                .get("error")
                .and_then(|v| v.as_str())
                .unwrap_or("server returned ok=false")
                .to_string();
            return Err(ClientError::new(ErrorCode::Engine, msg));
        }
        // A canonical query keeps affected_rows and statement_type beside
        // result. Unwrapping it loses DML feedback even though the write ran.
        let canonical_query =
            map.contains_key("query") && map.contains_key("mode") && map.contains_key("statement");
        if !canonical_query {
            if let Some(result) = map.get("result") {
                return Ok(result.clone());
            }
        }
    }
    Ok(body.unwrap_or(Value::Null))
}

async fn decode_text(response: reqwest::Response) -> Result<String> {
    let status = response.status();
    let text = response
        .text()
        .await
        .map_err(|e| ClientError::new(ErrorCode::Network, format!("read body: {e}")))?;
    if status.is_success() {
        return Ok(text);
    }
    let body = serde_json::from_str::<Value>(&text).unwrap_or(Value::String(text));
    Err(http_err(status, Some(body)))
}

fn http_err(status: StatusCode, body: Option<Value>) -> ClientError {
    let server_code = body.as_ref().and_then(|v| v.as_object()).and_then(|o| {
        o.get("error_code")
            .and_then(|value| value.as_str())
            .or_else(|| {
                o.get("error")
                    .and_then(|value| value.as_object())
                    .and_then(|error| error.get("code"))
                    .and_then(|value| value.as_str())
            })
    });
    let mut msg = body
        .as_ref()
        .and_then(|v| v.as_object())
        .and_then(|o| {
            o.get("detail")
                .and_then(|value| value.as_str())
                .or_else(|| o.get("error").and_then(|value| value.as_str()))
                .or_else(|| {
                    o.get("error")
                        .and_then(|value| value.as_object())
                        .and_then(|error| error.get("message"))
                        .and_then(|value| value.as_str())
                })
        })
        .map(String::from)
        .or_else(|| body.as_ref().and_then(|v| v.as_str()).map(String::from))
        .unwrap_or_else(|| format!("request failed with status {status}"));
    let overloaded = server_code.is_some_and(|code| {
        matches!(
            code,
            "global_inflight_exhausted"
                | "health_reserve_exhausted"
                | "execution_queue_full"
                | "execution_queue_timeout"
                | "handler_deadline_exceeded"
                | "principal_inflight_exhausted"
        )
    });
    if overloaded {
        if let Some(code) = server_code {
            msg = format!("{code}: {msg}");
        }
        if let Some(retry_after_secs) = body
            .as_ref()
            .and_then(|value| value.as_object())
            .and_then(|object| object.get("retry_after_secs"))
            .and_then(|value| value.as_u64())
        {
            msg.push_str(&format!("; retry after {retry_after_secs}s"));
        }
    }
    let is_read_only = status == StatusCode::FORBIDDEN
        && (server_code == Some("read_only") || msg.to_ascii_lowercase().contains("read-only"));
    let code = match status.as_u16() {
        _ if overloaded => ErrorCode::Overloaded,
        _ if is_read_only => ErrorCode::ReadOnly,
        401 | 403 => ErrorCode::AuthRefused,
        404 => ErrorCode::NotFound,
        _ if status.is_server_error() => ErrorCode::Engine,
        _ => ErrorCode::Protocol,
    };
    ClientError::new(code, msg)
}

fn net_err(err: reqwest::Error) -> ClientError {
    ClientError::new(ErrorCode::Network, err.to_string())
}

fn urlencoded(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for byte in s.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char)
            }
            _ => {
                use std::fmt::Write;
                let _ = write!(out, "%{:02X}", byte);
            }
        }
    }
    out
}

fn json_value_to_serde(v: &JsonValue) -> Value {
    // Bridge our minimal JsonValue to serde_json::Value via the
    // owned-string round-trip. The driver's JsonValue API is
    // intentionally simple; this saves duplicating its match.
    match serde_json::from_str::<Value>(&v.to_json_string()) {
        Ok(v) => v,
        Err(_) => Value::Null,
    }
}

fn bulk_insert_result_from_json(value: Value) -> BulkInsertResult {
    let affected = value
        .as_object()
        .and_then(|o| o.get("affected"))
        .and_then(|v| v.as_u64())
        .unwrap_or(0);
    let rids: Vec<String> = value
        .as_object()
        .and_then(|o| o.get("rids").or_else(|| o.get("ids")))
        .and_then(|v| v.as_array())
        .map(|items| items.iter().filter_map(json_id_to_string).collect())
        .unwrap_or_default();
    let ids = value
        .as_object()
        .and_then(|o| o.get("ids"))
        .and_then(|v| v.as_array())
        .map(|items| items.iter().filter_map(json_id_to_string).collect())
        .unwrap_or_else(|| rids.clone());
    BulkInsertResult {
        affected,
        rids,
        ids,
    }
}

fn json_id_to_string(value: &Value) -> Option<String> {
    value
        .as_str()
        .map(String::from)
        .or_else(|| value.as_u64().map(|n| n.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn structured_capacity_response_maps_to_overloaded() {
        let body = serde_json::json!({
            "error": "server at capacity",
            "error_code": "execution_queue_full",
            "detail": "engine execution queue is full",
            "retry_after_secs": 5
        });
        let error = http_err(StatusCode::SERVICE_UNAVAILABLE, Some(body));
        assert_eq!(error.code, ErrorCode::Overloaded);
        assert!(error.message.contains("execution_queue_full"));
        assert!(error.message.contains("retry after 5s"));
    }

    #[test]
    fn principal_capacity_response_maps_to_overloaded() {
        let body = serde_json::json!({
            "error": {
                "code": "principal_inflight_exhausted",
                "message": "per-principal in-flight request cap exceeded"
            }
        });
        let error = http_err(StatusCode::TOO_MANY_REQUESTS, Some(body));
        assert_eq!(error.code, ErrorCode::Overloaded);
    }
}
