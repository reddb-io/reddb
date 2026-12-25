use crate::json::{Map, Value as JsonValue};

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

impl HttpResponse {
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
    // These tell the caller what to do instead.
    if let Query(message) = err {
        if message.starts_with(crate::runtime::DENIED_COLUMN)
            || message.contains(crate::runtime::ASK_ADMINISTRATOR)
        {
            return (403, message.clone());
        }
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
        InvalidOperation(msg) if msg.starts_with(crate::runtime::memory_line::AT_MEMORY_LIMIT) => {
            507
        }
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
