use super::*;

pub(crate) fn status_text(status: u16) -> &'static str {
    match status {
        200 => "OK",
        201 => "Created",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        409 => "Conflict",
        413 => "Payload Too Large",
        500 => "Internal Server Error",
        501 => "Not Implemented",
        503 => "Service Unavailable",
        504 => "Gateway Timeout",
        507 => "Insufficient Storage",
        _ => "OK",
    }
}

pub(crate) struct HttpRequest {
    pub(crate) method: String,
    pub(crate) path: String,
    pub(crate) query: BTreeMap<String, String>,
    pub(crate) headers: BTreeMap<String, String>,
    pub(crate) body: Vec<u8>,
}

impl HttpRequest {
    pub(crate) fn read_from<S: Read>(stream: &mut S, max_body_bytes: usize) -> io::Result<Self> {
        let mut buffer = Vec::with_capacity(4096);
        let mut chunk = [0_u8; 2048];
        let header_end = loop {
            let read = stream.read(&mut chunk)?;
            if read == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "connection closed before request headers",
                ));
            }
            buffer.extend_from_slice(&chunk[..read]);
            if buffer.len() > max_body_bytes.saturating_add(16 * 1024) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "request headers too large",
                ));
            }
            if let Some(position) = find_header_end(&buffer) {
                break position;
            }
        };

        let (method, target, headers) = {
            let head = String::from_utf8_lossy(&buffer[..header_end]);
            let mut lines = head.lines();
            let request_line = lines.next().ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "missing request line")
            })?;
            let mut request_parts = request_line.split_whitespace();
            let method = request_parts
                .next()
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing method"))?
                .to_string();
            let target = request_parts
                .next()
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing path"))?
                .to_string();

            let mut headers = BTreeMap::new();
            for line in lines {
                if let Some((name, value)) = line.split_once(':') {
                    headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_string());
                }
            }
            (method, target, headers)
        };

        let content_length = headers
            .get("content-length")
            .and_then(|value| value.parse::<usize>().ok())
            .unwrap_or(0);
        if content_length > max_body_bytes {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "request body exceeds configured limit",
            ));
        }

        let total_needed = header_end + 4 + content_length;
        while buffer.len() < total_needed {
            let read = stream.read(&mut chunk)?;
            if read == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "connection closed before request body",
                ));
            }
            buffer.extend_from_slice(&chunk[..read]);
        }

        let body = buffer[header_end + 4..total_needed].to_vec();
        let (path, query) = split_target(&target);

        Ok(Self {
            method,
            path,
            query,
            headers,
            body,
        })
    }
}

pub(crate) struct HttpResponse {
    pub(crate) status: u16,
    pub(crate) body: bytes::Bytes,
    pub(crate) content_type: &'static str,
    /// Extra response headers beyond the hard-coded
    /// Content-Type / Content-Length / Connection trio. Values are
    /// `http::HeaderValue` rather than raw strings so the only path
    /// to populate this collection is through
    /// [`super::header_escape_guard::HeaderEscapeGuard`] (issue #176,
    /// ADR 0010). Header *names* live in source code and are
    /// accepted as `&'static str` — the guard owns *value* escape,
    /// not name escape.
    pub(crate) extra_headers: Vec<(&'static str, http::HeaderValue)>,
}

/// Canonical permissive CORS posture for the HTTP edge (ADR 0010, issue
/// #931 / PRD #930). RedDB is an API, not a website: it authenticates by
/// `Authorization` header / API key, never cookies, so a wildcard
/// `Access-Control-Allow-Origin: *` is the correct, credential-safe
/// posture (the browser only forbids `*` paired with
/// `Access-Control-Allow-Credentials: true`, which we never send).
///
/// This is the **single source of truth** for the CORS header set. Every
/// response serializer emits exactly these pairs so the posture cannot
/// drift per-path: [`HttpResponse::write_to`] (buffered responses),
/// [`super::output_stream::write_chunked_response_header`] (streaming
/// NDJSON), and the async axum edge ([`super::axum_edge`], buffered
/// responses). Streaming/SSE heads carry these inline and the axum edge
/// forwards them verbatim, so the choke point stays singular.
/// CORS response headers, resolved from `RED_HTTP_CORS_ORIGINS`.
///
/// `Access-Control-Allow-Origin` used to be a hardcoded `*`. No
/// `Allow-Credentials` rides with it, so a browser cannot replay a cookie —
/// but a token-authenticated (or, on a default install, unauthenticated)
/// database was still readable and writable cross-origin by any page the
/// operator's browser happened to load. The value is now operator-controlled:
///
///   * unset — `*`, preserving today's behaviour for local development and
///     for deployments that front RedDB with their own CORS policy;
///   * `none` — omit the CORS headers entirely, so browsers refuse
///     cross-origin reads;
///   * a single origin — emit exactly that origin.
///
/// A comma-separated allowlist would need the request's `Origin` echoed back
/// per response, which these serialization choke points do not see; rather
/// than silently accept a value it cannot honour, a multi-origin setting
/// fails closed (no CORS headers) and warns once.
pub(crate) fn cors_header_pairs() -> Vec<(&'static str, String)> {
    let Some(origin) = cors_allow_origin() else {
        return Vec::new();
    };
    vec![
        ("Access-Control-Allow-Origin", origin),
        (
            "Access-Control-Allow-Methods",
            "GET, POST, PUT, PATCH, DELETE, OPTIONS".to_string(),
        ),
        ("Access-Control-Allow-Headers", "*".to_string()),
        ("Access-Control-Max-Age", "86400".to_string()),
    ]
}

/// Resolve the configured `Access-Control-Allow-Origin`, or `None` to send no
/// CORS headers at all. See [`cors_header_pairs`].
fn cors_allow_origin() -> Option<String> {
    #[cfg(not(test))]
    {
        static CACHED: std::sync::OnceLock<Option<String>> = std::sync::OnceLock::new();
        return CACHED.get_or_init(resolve_cors_allow_origin).clone();
    }
    #[cfg(test)]
    {
        resolve_cors_allow_origin()
    }
}

fn resolve_cors_allow_origin() -> Option<String> {
    let Ok(configured) = std::env::var("RED_HTTP_CORS_ORIGINS") else {
        return Some("*".to_string());
    };
    let configured = configured.trim();
    if configured.is_empty() || configured.eq_ignore_ascii_case("none") {
        return None;
    }
    if configured == "*" {
        return Some("*".to_string());
    }
    let mut origins = configured
        .split(',')
        .map(str::trim)
        .filter(|o| !o.is_empty());
    let first = origins.next()?;
    if origins.next().is_some() {
        static WARNED: std::sync::Once = std::sync::Once::new();
        WARNED.call_once(|| {
            tracing::warn!(
                target: "reddb::security",
                "RED_HTTP_CORS_ORIGINS lists multiple origins, which requires echoing the \
                 request Origin per response and is not supported; sending no CORS headers. \
                 Use a single origin, `*`, or `none`."
            );
        });
        return None;
    }
    Some(first.to_string())
}

impl HttpResponse {
    #[cfg(test)]
    pub(crate) fn to_http_bytes(&self) -> Vec<u8> {
        let mut bytes = Vec::new();
        self.write_to(&mut bytes)
            .expect("writing to a Vec cannot fail");
        bytes
    }

    /// Write framing and the owned body directly, without duplicating the body
    /// into an unaccounted transport allocation.
    pub(crate) fn write_to(&self, writer: &mut impl Write) -> io::Result<()> {
        // Permissive CORS rides on every response through this single
        // serialization choke point (see `cors_header_pairs`) so browser
        // clients can call the HTTP API cross-origin without a reverse
        // proxy. The OPTIONS preflight is answered in `routing::route`
        // before auth.
        let mut header = format!(
            "HTTP/1.1 {} {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\n",
            self.status,
            status_text(self.status),
            self.content_type,
            self.body.len()
        )
        .into_bytes();
        for (name, value) in cors_header_pairs() {
            header.extend_from_slice(name.as_bytes());
            header.extend_from_slice(b": ");
            header.extend_from_slice(value.as_bytes());
            header.extend_from_slice(b"\r\n");
        }
        for (name, value) in &self.extra_headers {
            header.extend_from_slice(name.as_bytes());
            header.extend_from_slice(b": ");
            header.extend_from_slice(value.as_bytes());
            header.extend_from_slice(b"\r\n");
        }
        header.extend_from_slice(b"\r\n");
        // TCP can send both slices in one syscall. Handle writers that accept
        // only a prefix without copying the body or losing its budget owner.
        let mut buffers = [io::IoSlice::new(&header), io::IoSlice::new(&self.body)];
        let mut pending = &mut buffers[..];
        while !pending.is_empty() {
            match writer.write_vectored(pending) {
                Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                Ok(written) => io::IoSlice::advance_slices(&mut pending, written),
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    /// Attach a guard-validated header to this response.
    ///
    /// The value is already typed as `http::HeaderValue`, which means
    /// the only callers that can reach this method are ones who
    /// routed through `HeaderEscapeGuard::header_value`. There is no
    /// raw-string overload by design (#176 / ADR 0010).
    #[allow(dead_code)]
    pub(crate) fn with_header(mut self, name: &'static str, value: http::HeaderValue) -> Self {
        self.extra_headers.push((name, value));
        self
    }
}

pub(crate) fn json_ok(message: impl Into<String>) -> HttpResponse {
    let mut object = Map::new();
    object.insert("ok".to_string(), JsonValue::Bool(true));
    // `message` is caller-influenced in many call sites (it surfaces
    // request-derived strings back to the client). Route through the
    // JSON-boundary guard so the field round-trips through the
    // canonical encoder rather than being string-concatenated. See
    // ADR 0010 §3 / issue #178.
    let message = message.into();
    object.insert(
        "message".to_string(),
        crate::json_field::SerializedJsonField::tainted(&message),
    );
    json_response(200, JsonValue::Object(object))
}

pub(crate) fn json_error(status: u16, message: impl Into<String>) -> HttpResponse {
    let mut object = Map::new();
    object.insert("ok".to_string(), JsonValue::Bool(false));
    // `message` is caller-influenced in nearly every call site —
    // notably SQL parser errors (F-05) interpolate user fragments via
    // bare `format!` upstream, and the resulting `Display` string
    // reaches us here. Route through the JSON-boundary guard so the
    // field round-trips and any embedded `"`, control bytes, or
    // CRLF cannot terminate the field early. See ADR 0010 §3,
    // F-05 in `docs/security/serialization-boundary-audit-2026-05-06.md`,
    // and issue #178.
    let message = message.into();
    object.insert(
        "error".to_string(),
        crate::json_field::SerializedJsonField::tainted(&message),
    );
    json_response(status, JsonValue::Object(object))
}

pub(crate) fn json_error_code(
    status: u16,
    code: impl Into<String>,
    message: impl Into<String>,
) -> HttpResponse {
    let code = code.into();
    let message = message.into();
    let mut object = Map::new();
    object.insert("ok".to_string(), JsonValue::Bool(false));
    object.insert("code".to_string(), JsonValue::String(code));
    object.insert(
        "error".to_string(),
        crate::json_field::SerializedJsonField::tainted(&message),
    );
    object.insert(
        "message".to_string(),
        crate::json_field::SerializedJsonField::tainted(&message),
    );
    json_response(status, JsonValue::Object(object))
}

pub(crate) fn json_response(status: u16, value: JsonValue) -> HttpResponse {
    HttpResponse {
        status,
        body: value.to_string_compact().into_bytes().into(),
        content_type: "application/json",
        extra_headers: Vec::new(),
    }
}

fn is_iam_policy_denial(message: &str) -> bool {
    let has_marker =
        message.contains("denied by IAM policy") || message.contains("denied by IAM column policy");
    has_marker
        && [
            "principal=`",
            "permission denied: principal=`",
            "CREATE USER denied by IAM policy",
            "ALTER USER denied by IAM policy",
        ]
        .iter()
        .any(|prefix| message.starts_with(prefix))
}

/// Map a `RedDBError` to an HTTP status + display string.
///
/// Single source of truth for the engine's error → HTTP-status table.
/// Handlers that route through `run_use_case` get this mapping for
/// free; handlers that hand-roll status codes should migrate to keep
/// the wire surface uniform.
///
/// `QuotaExceeded` payloads are expected to follow the
/// `quota_exceeded:<bucket>:<current>:<max>` shape — the bucket
/// prefix decides which 4xx/5xx the operator sees:
/// - `:storage:*` → 507
/// - `:rate:*`    → 429
/// - `:duration:*`→ 504
/// - `:payload:*` → 413
pub(crate) fn map_runtime_error(err: &crate::api::RedDBError) -> (u16, String) {
    use crate::api::RedDBError::*;
    if matches!(err, Query(message) if is_iam_policy_denial(message)
        || message == "permission denied: updated row violates row-level security")
    {
        return (403, "forbidden".to_string());
    }
    let msg = err.to_string();
    let status = match err {
        NotFound(_) => 404,
        ReadOnly(_) => 403,
        CommitUncertain { .. } => 504,
        MovedRedirect(_) => 421,
        // Issue #524 — chain-INSERT conflict surfaces as a 409 so a polite
        // client can retry against the advanced tip. The body still carries
        // the marker so deeper handlers can parse the tip payload back out.
        InvalidOperation(msg) if msg.starts_with("BlockchainConflict:") => 409,
        InvalidOperation(msg) if msg.starts_with("BlockchainCollectionImmutable") => 409,
        // Issue #522 — Signed Writes verification failures. 401 for the
        // three "the request is well-formed but the credential check
        // failed" cases; 400 for the bytes-on-the-wire problems
        // (missing/length/encoding).
        InvalidOperation(msg) if msg.starts_with("SignedWriteError:UnknownSigner") => 401,
        InvalidOperation(msg) if msg.starts_with("SignedWriteError:RevokedSigner") => 401,
        InvalidOperation(msg) if msg.starts_with("SignedWriteError:InvalidSignature") => 401,
        InvalidConfig(_) | InvalidOperation(_) => 400,
        Query(msg) if msg.starts_with("ask_provider_failover_exhausted:") => 503,
        Query(msg) if msg.starts_with("ask_primary_sync_unavailable:") => 503,
        Query(_) => 400,
        Validation { .. } => 422,
        StorageIntegrity(_) => 500,
        FeatureNotEnabled(_) => 501,
        SchemaVersionMismatch { .. } => 409,
        QuotaExceeded(payload) => {
            let body = payload.strip_prefix("quota_exceeded:").unwrap_or(payload);
            if body.starts_with("storage") {
                507
            } else if body.starts_with("rate") {
                429
            } else if body.starts_with("duration") {
                504
            } else if body.starts_with("payload") {
                413
            } else {
                429
            }
        }
        // Issue #769 — an aggregating executor blew its in-memory row
        // ceiling. 507 Insufficient Storage matches the storage-quota
        // class: the server ran out of room to hold the result, and the
        // client's recourse (redesign / raise the limit / pre-aggregate)
        // is the same shape as a storage cap.
        MaterializationLimitExceeded { .. } => 507,
        Engine(_) | Catalog(_) | Io(_) | VersionUnavailable | Internal(_) => 500,
    };
    (status, msg)
}

/// Run a use-case closure and format the result.
///
/// Collapses the `parse → run → match → present` boilerplate scattered
/// across handler files into one Adapter. Cross-cutting concerns
/// (status mapping, latency tracing, audit hooks) live here, not
/// duplicated 14 ways.
pub(crate) fn run_use_case<O, F, P>(run: F, present: P) -> HttpResponse
where
    F: FnOnce() -> crate::api::RedDBResult<O>,
    P: FnOnce(&O) -> JsonValue,
{
    match run() {
        Ok(output) => json_response(200, present(&output)),
        Err(err) => {
            let (status, msg) = map_runtime_error(&err);
            json_error(status, msg)
        }
    }
}

#[cfg(test)]
mod transport_tests {
    use super::*;
    use crate::api::RedDBError;

    #[test]
    fn map_runtime_error_covers_each_variant() {
        // Spot-check: status code is the contract, not the message.
        assert_eq!(map_runtime_error(&RedDBError::NotFound("x".into())).0, 404);
        assert_eq!(map_runtime_error(&RedDBError::ReadOnly("x".into())).0, 403);
        assert_eq!(
            map_runtime_error(&RedDBError::MovedRedirect(reddb_wire::MovedRedirect {
                slot: Some(42),
                collection: "orders".into(),
                range_id: 1,
                owner_addr: "http://127.0.0.1:8002".into(),
                ownership_epoch: 2,
                catalog_version: 2,
                reason: "forwarding_disabled".into(),
            }))
            .0,
            421
        );
        assert_eq!(
            map_runtime_error(&RedDBError::InvalidConfig("x".into())).0,
            400
        );
        assert_eq!(map_runtime_error(&RedDBError::Query("x".into())).0, 400);
        let policy_deny = map_runtime_error(&RedDBError::Query(
            "permission denied: principal=`alice` action=`kv:write` resource=`kv:private.key` denied by IAM policy".into()
        ));
        assert_eq!(policy_deny, (403, "forbidden".to_string()));
        assert_eq!(
            map_runtime_error(&RedDBError::Query(
                "parser input says denied by IAM policy".into()
            ))
            .0,
            400,
            "user-controlled query text must not be reclassified as authorization"
        );
        assert_eq!(
            map_runtime_error(&RedDBError::Query(
                "ask_primary_sync_unavailable: connect failed".into()
            ))
            .0,
            503
        );
        assert_eq!(
            map_runtime_error(&RedDBError::Validation {
                message: "x".into(),
                validation: JsonValue::Object(Map::new()),
            })
            .0,
            422
        );
        assert_eq!(
            map_runtime_error(&RedDBError::FeatureNotEnabled("x".into())).0,
            501
        );
        assert_eq!(
            map_runtime_error(&RedDBError::SchemaVersionMismatch {
                expected: 1,
                found: 2
            })
            .0,
            409
        );
        assert_eq!(
            map_runtime_error(&RedDBError::QuotaExceeded("storage:1:0".into())).0,
            507
        );
        assert_eq!(
            map_runtime_error(&RedDBError::QuotaExceeded("rate:1:0".into())).0,
            429
        );
        assert_eq!(
            map_runtime_error(&RedDBError::QuotaExceeded("duration:1:0".into())).0,
            504
        );
        assert_eq!(
            map_runtime_error(&RedDBError::QuotaExceeded("payload:1:0".into())).0,
            413
        );
        assert_eq!(map_runtime_error(&RedDBError::Internal("x".into())).0, 500);
        assert_eq!(map_runtime_error(&RedDBError::Engine("x".into())).0, 500);
        assert_eq!(map_runtime_error(&RedDBError::Catalog("x".into())).0, 500);
        assert_eq!(map_runtime_error(&RedDBError::VersionUnavailable).0, 500);
        // Issue #769 — materialization ceiling maps to 507.
        assert_eq!(
            map_runtime_error(&RedDBError::MaterializationLimitExceeded {
                executor: "aggregation",
                limit: 1_000_000,
                current: 1_000_001,
            })
            .0,
            507
        );
    }

    #[test]
    fn run_use_case_returns_200_with_presented_body() {
        let resp = run_use_case::<i32, _, _>(
            || Ok(7),
            |n| {
                let mut m = Map::new();
                m.insert("count".into(), JsonValue::Number(*n as f64));
                JsonValue::Object(m)
            },
        );
        assert_eq!(resp.status, 200);
        assert!(String::from_utf8_lossy(&resp.body).contains("\"count\":7"));
    }

    #[test]
    fn run_use_case_maps_err_through_helper() {
        let resp = run_use_case::<i32, _, _>(
            || Err(crate::api::RedDBError::NotFound("missing".into())),
            |_| JsonValue::Null,
        );
        assert_eq!(resp.status, 404);
        assert!(String::from_utf8_lossy(&resp.body).contains("not found"));
    }

    #[test]
    fn response_write_handles_short_vectored_writes_without_copying_the_body() {
        struct PartialWriter {
            value: Vec<u8>,
            interrupt: bool,
            body_pointer: *const u8,
            saw_owned_body: bool,
        }
        impl Write for PartialWriter {
            fn write(&mut self, _: &[u8]) -> io::Result<usize> {
                panic!("response must use the vectored writer");
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
            fn write_vectored(&mut self, buffers: &[io::IoSlice<'_>]) -> io::Result<usize> {
                self.saw_owned_body |= buffers
                    .iter()
                    .any(|buffer| buffer.as_ptr() == self.body_pointer);
                if std::mem::take(&mut self.interrupt) {
                    return Err(io::ErrorKind::Interrupted.into());
                }
                let mut written = 0;
                for buffer in buffers {
                    let length = buffer.len().min(7 - written);
                    self.value.extend_from_slice(&buffer[..length]);
                    written += length;
                    if written == 7 {
                        break;
                    }
                }
                Ok(written)
            }
        }
        let response = json_ok("retained payload");
        let mut writer = PartialWriter {
            value: Vec::new(),
            interrupt: true,
            body_pointer: response.body.as_ptr(),
            saw_owned_body: false,
        };
        response
            .write_to(&mut writer)
            .expect("interrupted and short writes are retried");
        assert!(
            writer.saw_owned_body,
            "transport borrows the admitted body allocation"
        );
        assert_eq!(writer.value, response.to_http_bytes());
        assert!(writer.value.ends_with(&response.body));
    }

    #[test]
    fn to_http_bytes_emits_extra_header_after_hardcoded_trio() {
        // The wire-format check: a guard-validated header lands on
        // the response between the Connection line and the body
        // separator, framed with `Name: value\r\n`. This test
        // pins the *byte sequence* so a future refactor that
        // reorders the framing surfaces here.
        use super::super::header_escape_guard::HeaderEscapeGuard;

        let value = HeaderEscapeGuard::header_value("max-age=31536000").unwrap();
        let resp = json_ok("hello").with_header("Strict-Transport-Security", value);
        let bytes = resp.to_http_bytes();
        let head = String::from_utf8_lossy(&bytes);
        assert!(
            head.contains("\r\nStrict-Transport-Security: max-age=31536000\r\n"),
            "expected guard-validated header in wire output, got: {head}"
        );
        // The canonical hardcoded headers still appear and the
        // header / body boundary is still a single double-CRLF.
        assert!(head.starts_with("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"));
        assert_eq!(head.matches("\r\n\r\n").count(), 1);
    }

    #[test]
    fn to_http_bytes_with_no_extra_headers_matches_legacy_framing() {
        // Regression guard: empty extra_headers must not emit
        // a stray blank line — the legacy callers all default to
        // `Vec::new()` and must produce byte-identical output to
        // the pre-#176 framing.
        let resp = json_ok("hi");
        let bytes = resp.to_http_bytes();
        let head = String::from_utf8_lossy(&bytes);
        // Exactly one CRLFCRLF separator between headers and body.
        assert_eq!(head.matches("\r\n\r\n").count(), 1);
        assert!(head
            .starts_with("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: "));
    }

    #[test]
    fn to_http_bytes_always_emits_permissive_cors() {
        // RedDB is an API authenticated by header / API key, never
        // cookies — so a wildcard CORS posture is correct and rides on
        // *every* response so browser clients reach the HTTP API
        // cross-origin without a reverse proxy. Wildcard origin must
        // never be paired with Allow-Credentials (the browser rejects
        // that combination), so this also pins its absence.
        let head = String::from_utf8_lossy(&json_ok("hi").to_http_bytes()).into_owned();
        assert!(
            head.contains("\r\nAccess-Control-Allow-Origin: *\r\n"),
            "got: {head}"
        );
        assert!(head.contains(
            "\r\nAccess-Control-Allow-Methods: GET, POST, PUT, PATCH, DELETE, OPTIONS\r\n"
        ));
        assert!(head.contains("\r\nAccess-Control-Allow-Headers: *\r\n"));
        assert!(!head
            .to_ascii_lowercase()
            .contains("access-control-allow-credentials"));
        // Framing invariant survives: still exactly one header/body split.
        assert_eq!(head.matches("\r\n\r\n").count(), 1);
    }
}
pub(crate) fn split_target(target: &str) -> (String, BTreeMap<String, String>) {
    match target.split_once('?') {
        Some((path, raw_query)) => (path.to_string(), query_for_path(path, raw_query)),
        None => (target.to_string(), BTreeMap::new()),
    }
}

pub(crate) fn query_for_path(path: &str, raw: &str) -> BTreeMap<String, String> {
    if super::rest::is_collection_path(path) || super::rest::is_publication_path(path) {
        return BTreeMap::from([(String::new(), raw.to_owned())]);
    }
    parse_query_string(raw)
}

pub(crate) fn parse_query_string(input: &str) -> BTreeMap<String, String> {
    let mut params = BTreeMap::new();
    for pair in input.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        params.insert(key.to_string(), value.to_string());
    }
    params
}

pub(crate) fn find_header_end(buffer: &[u8]) -> Option<usize> {
    buffer.windows(4).position(|window| window == b"\r\n\r\n")
}
