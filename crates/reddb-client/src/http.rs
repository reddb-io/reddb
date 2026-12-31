use reddb_types::encoding::base64_encode;
use reddb_wire::auth::bearer_authorization_value;
use serde_json::Value;
use ureq::http::{HeaderValue, Method, StatusCode};

use crate::error::{ClientError, ErrorCode, Result};
use crate::types::{BulkInsertResult, InsertResult, JsonValue, KvWatchEvent, QueryResult};

const MAX_HTTP_RESPONSE_BYTES: u64 = 128 * 1024 * 1024;

#[derive(Debug, Clone)]
pub struct HttpClient {
    base_url: String,
    agent: ureq::Agent,
    token: Option<String>,
    read_only: bool,
}

#[derive(Debug, Clone)]
pub struct HttpOptions {
    pub base_url: String,
    pub token: Option<String>,
    pub dangerous_accept_invalid_certs: bool,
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
    pub fn new(opts: HttpOptions) -> Result<Self> {
        Self::new_with_pem(opts, None, None)
    }
    pub(crate) fn new_with_pem(
        opts: HttpOptions,
        ca: Option<&[u8]>,
        identity: Option<&[u8]>,
    ) -> Result<Self> {
        let mut tls_builder = ureq::tls::TlsConfig::builder()
            .provider(ureq::tls::TlsProvider::Rustls)
            .disable_verification(opts.dangerous_accept_invalid_certs);
        if let Some(ca) = ca {
            let certs = parse_pem_certificates(ca)?;
            tls_builder = tls_builder.root_certs(ureq::tls::RootCerts::new_with_certs(&certs));
        }
        if let Some(identity) = identity {
            let client_cert = parse_pem_client_cert(identity)?;
            tls_builder = tls_builder.client_cert(Some(client_cert));
        }
        let config = ureq::Agent::config_builder()
            .no_delay(true)
            .http_status_as_error(false)
            .user_agent(format!("reddb-rs/{}", env!("CARGO_PKG_VERSION")))
            .tls_config(tls_builder.build())
            .build();
        let agent = ureq::Agent::new_with_config(config);
        Ok(Self {
            base_url: opts.base_url,
            agent,
            token: opts.token,
            read_only: opts.read_only,
        })
    }
    pub async fn connect(opts: HttpOptions) -> Result<Self> {
        let handle = Self::new(opts)?;
        handle.health().await?;
        Ok(handle)
    }
    pub async fn login(&mut self, username: &str, password: &str) -> Result<Value> {
        let body = serde_json::json!({
            "username": username,
            "password": password,
        });
        let (status, text) = self
            .execute(Method::POST, "/auth/login", false, Some(body.to_string()))
            .await?;
        let value = decode_envelope(status, text)?;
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
        let (status, text) = self.execute(Method::GET, "/health", false, None).await?;
        decode_envelope(status, text)
    }
    pub async fn cluster_topology_json(&self) -> Result<Option<Value>> {
        let (status, text) = self
            .execute(Method::GET, "/cluster/topology", true, None)
            .await?;
        if status == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        decode_envelope(status, text).map(Some)
    }
    pub async fn post_json(&self, path: &str, body: &JsonValue) -> Result<String> {
        self.post_json_value(path, &json_value_to_serde(body)).await
    }
    pub async fn get_text(&self, path: &str) -> Result<String> {
        let (status, text) = self.execute(Method::GET, path, true, None).await?;
        decode_text(status, text)
    }
    pub async fn get_text_with_status(&self, path: &str) -> Result<(u16, String)> {
        let (status, text) = self.execute(Method::GET, path, true, None).await?;
        Ok((status.as_u16(), text))
    }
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
        let value = self
            .send_json(Method::POST, &url_path, &json_value_to_serde(payload))
            .await?;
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
        let url_path = format!("/collections/{}/bulk/rows", urlencoded(collection),);
        let body = serde_json::json!({
            "rows": payloads.iter().map(json_value_to_serde).collect::<Vec<_>>(),
        });
        let value = self.send_json(Method::POST, &url_path, &body).await?;
        Ok(bulk_insert_result_from_json(value))
    }
    pub async fn bulk_insert_json(
        &self,
        collection: &str,
        rows: &[serde_json::Value],
    ) -> Result<BulkInsertResult> {
        let path = format!("/collections/{}/bulk/rows", urlencoded(collection));
        let value = self
            .send_json(Method::POST, &path, &serde_json::json!({"rows": rows}))
            .await?;
        Ok(bulk_insert_result_from_json(value))
    }
    pub async fn delete(&self, collection: &str, id: &str) -> Result<u64> {
        let url_path = format!("/collections/{}/{}", urlencoded(collection), urlencoded(id),);
        let (status, text) = self.execute(Method::DELETE, &url_path, true, None).await?;
        let value = decode_envelope(status, text)?;
        Ok(value
            .as_object()
            .and_then(|o| o.get("affected"))
            .and_then(|v| v.as_u64())
            .unwrap_or(0))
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
        let (status, text) = self.execute(Method::GET, &path, true, None).await?;
        crate::bail_if!(
            !status.is_success(),
            http_err(status, Some(Value::String(text)))
        );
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
        Ok(())
    }
    async fn send_json(&self, method: Method, path: &str, body: &Value) -> Result<Value> {
        let (status, text) = self
            .execute(method, path, true, Some(body.to_string()))
            .await?;
        decode_envelope(status, text)
    }
    async fn post_json_value(&self, path: &str, body: &Value) -> Result<String> {
        let (status, text) = self
            .execute(Method::POST, path, true, Some(body.to_string()))
            .await?;
        decode_text(status, text)
    }
    async fn execute(
        &self,
        method: Method,
        path: &str,
        include_headers: bool,
        json_body: Option<String>,
    ) -> Result<(StatusCode, String)> {
        let url = format!("{}{}", self.base_url, path);
        let agent = self.agent.clone();
        let auth_header = include_headers
            .then(|| {
                self.token
                    .as_deref()
                    .and_then(|t| HeaderValue::from_str(&bearer_authorization_value(t)).ok())
            })
            .flatten();
        let read_only = include_headers && self.read_only;
        tokio::task::spawn_blocking(move || {
            execute_blocking(
                &agent,
                method,
                &url,
                include_headers,
                auth_header,
                read_only,
                json_body,
            )
        })
        .await
        .map_err(|e| ClientError::new(ErrorCode::Network, format!("http worker: {e}")))?
    }
}

fn execute_blocking(
    agent: &ureq::Agent,
    method: Method,
    url: &str,
    include_headers: bool,
    auth_header: Option<HeaderValue>,
    read_only: bool,
    json_body: Option<String>,
) -> Result<(StatusCode, String)> {
    let mut resp = match method {
        Method::GET => {
            let mut req = agent.get(url);
            if include_headers {
                req = req.header("Content-Type", "application/json");
                if let Some(auth) = auth_header {
                    req = req.header("Authorization", auth);
                }
                if read_only {
                    req = req.header("x-reddb-read-only", "true");
                }
            }
            req.call().map_err(net_err)?
        }
        Method::DELETE => {
            let mut req = agent.delete(url);
            if include_headers {
                req = req.header("Content-Type", "application/json");
                if let Some(auth) = auth_header {
                    req = req.header("Authorization", auth);
                }
                if read_only {
                    req = req.header("x-reddb-read-only", "true");
                }
            }
            req.call().map_err(net_err)?
        }
        Method::POST => {
            let mut req = agent.post(url).header("Content-Type", "application/json");
            if include_headers {
                if let Some(auth) = auth_header {
                    req = req.header("Authorization", auth);
                }
                if read_only {
                    req = req.header("x-reddb-read-only", "true");
                }
            }
            let payload = json_body.unwrap_or_default();
            req.send(payload.as_bytes()).map_err(net_err)?
        }
        other => {
            return Err(ClientError::new(
                ErrorCode::InvalidArgument,
                format!("unsupported HTTP method: {other}"),
            ))
        }
    };
    let status = resp.status();
    let text = resp
        .body_mut()
        .with_config()
        .limit(MAX_HTTP_RESPONSE_BYTES)
        .lossy_utf8(true)
        .read_to_string()
        .map_err(|e| ClientError::new(ErrorCode::Network, format!("read body: {e}")))?;
    Ok((status, text))
}

fn parse_pem_certificates(ca: &[u8]) -> Result<Vec<ureq::tls::Certificate<'static>>> {
    let mut certs = Vec::new();
    for item in ureq::tls::parse_pem(ca) {
        let item =
            item.map_err(|error| ClientError::new(ErrorCode::InvalidArgument, error.to_string()))?;
        if let ureq::tls::PemItem::Certificate(cert) = item {
            certs.push(cert);
        }
    }
    crate::bail_if!(
        certs.is_empty(),
        ClientError::new(
            ErrorCode::InvalidArgument,
            "no PEM certificates found in CA bundle",
        )
    );
    Ok(certs)
}

fn parse_pem_client_cert(identity: &[u8]) -> Result<ureq::tls::ClientCert> {
    let mut certs = Vec::new();
    let mut key = None;
    for item in ureq::tls::parse_pem(identity) {
        let item =
            item.map_err(|error| ClientError::new(ErrorCode::InvalidArgument, error.to_string()))?;
        match item {
            ureq::tls::PemItem::Certificate(cert) => certs.push(cert),
            ureq::tls::PemItem::PrivateKey(parsed_key) if key.is_none() => {
                key = Some(parsed_key);
            }
            _ => {}
        }
    }
    crate::bail_if!(
        certs.is_empty(),
        ClientError::new(
            ErrorCode::InvalidArgument,
            "no client certificate found in identity PEM",
        )
    );
    let key = key.ok_or_else(|| {
        ClientError::new(
            ErrorCode::InvalidArgument,
            "no private key found in identity PEM",
        )
    })?;
    #[cfg(feature = "redwire-tls")]
    validate_client_cert_pair(identity)?;
    Ok(ureq::tls::ClientCert::new_with_certs(&certs, key))
}

#[cfg(feature = "redwire-tls")]
fn validate_client_cert_pair(identity: &[u8]) -> Result<()> {
    let mut cert_reader = std::io::BufReader::new(identity);
    let cert_chain = rustls_pemfile::certs(&mut cert_reader)
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|e| ClientError::new(ErrorCode::InvalidArgument, e.to_string()))?;
    let mut key_reader = std::io::BufReader::new(identity);
    let key_der = rustls_pemfile::private_key(&mut key_reader)
        .map_err(|e| ClientError::new(ErrorCode::InvalidArgument, e.to_string()))?
        .ok_or_else(|| {
            ClientError::new(
                ErrorCode::InvalidArgument,
                "no private key found in identity PEM",
            )
        })?;
    let provider = std::sync::Arc::new(rustls::crypto::ring::default_provider());
    rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| ClientError::new(ErrorCode::InvalidArgument, e.to_string()))?
        .with_root_certificates(rustls::RootCertStore::empty())
        .with_client_auth_cert(cert_chain, key_der)
        .map_err(|e| ClientError::new(ErrorCode::InvalidArgument, e.to_string()))?;
    Ok(())
}

fn decode_envelope(status: StatusCode, text: String) -> Result<Value> {
    let body: Option<Value> = if text.is_empty() {
        None
    } else {
        match serde_json::from_str::<Value>(&text) {
            Ok(v) => Some(v),
            Err(_) => Some(Value::String(text)),
        }
    };
    crate::bail_if!(!status.is_success(), http_err(status, body));
    if let Some(Value::Object(map)) = &body {
        if let Some(Value::Bool(false)) = map.get("ok") {
            let msg = map
                .get("error")
                .and_then(|v| v.as_str())
                .unwrap_or("server returned ok=false")
                .to_string();
            return Err(ClientError::new(ErrorCode::Engine, msg));
        }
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

fn decode_text(status: StatusCode, text: String) -> Result<String> {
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

fn net_err(err: ureq::Error) -> ClientError {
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
    #[test]
    fn invalid_pem_bundle_or_identity_returns_invalid_argument() {
        let err = HttpClient::new_with_pem(
            HttpOptions::new("https://127.0.0.1:1"),
            Some(b"not a pem"),
            None,
        )
        .expect_err("invalid CA PEM must fail");
        assert_eq!(err.code, ErrorCode::InvalidArgument);

        let err = HttpClient::new_with_pem(
            HttpOptions::new("https://127.0.0.1:1"),
            None,
            Some(b"not an identity"),
        )
        .expect_err("invalid identity PEM must fail");
        assert_eq!(err.code, ErrorCode::InvalidArgument);
    }
}
