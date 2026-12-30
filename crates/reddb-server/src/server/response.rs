use crate::json::{Map, Value as JsonValue};

pub(crate) struct HttpResponse {
    pub(crate) status: u16,
    pub(crate) body: bytes::Bytes,
    pub(crate) content_type: &'static str,
    pub(crate) extra_headers: Vec<(&'static str, http::HeaderValue)>,
}

impl HttpResponse {
    #[allow(dead_code)]
    pub(crate) fn with_header(mut self, name: &'static str, value: http::HeaderValue) -> Self {
        self.extra_headers.push((name, value));
        self
    }
}

pub(crate) fn json_error(status: u16, message: impl Into<String>) -> HttpResponse {
    let mut object = Map::new();
    object.insert("ok".to_string(), JsonValue::Bool(false));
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

pub(crate) fn map_runtime_error(err: &crate::api::RedDBError) -> (u16, String) {
    use crate::api::RedDBError::*;
    if matches!(err, Query(message) if is_iam_policy_denial(message)
        || message == "permission denied: updated row violates row-level security")
    {
        return (403, "forbidden".to_string());
    }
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
        InvalidOperation(msg) if msg.starts_with("BlockchainConflict:") => 409,
        InvalidOperation(msg) if msg.starts_with("BlockchainCollectionImmutable") => 409,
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
        MaterializationLimitExceeded { .. } => 507,
        Engine(_) | Catalog(_) | Io(_) | VersionUnavailable | Internal(_) => 500,
    };
    (status, msg)
}
