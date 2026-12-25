use super::*;

impl GrpcRuntime {
    /// Resolve the auth result for an incoming request.
    ///
    /// Checks (in order):
    /// 1. OAuth/OIDC JWT validation (when the bearer is JWT-shaped and an
    ///    `OAuthValidator` is configured). Hard-rejects malformed-or-bad-JWTs
    ///    when both OAuth + AuthStore.require_auth are on so attackers
    ///    can't downgrade to AuthStore.
    /// 2. Session/API-key tokens via the `AuthStore`.
    /// 3. Anonymous (when auth is not required).
    /// 4. Denied.
    pub(crate) fn resolve_auth(&self, metadata: &MetadataMap) -> AuthResult {
        self.resolve_auth_with_identity(metadata).result
    }

    pub(crate) fn resolve_auth_with_identity(&self, metadata: &MetadataMap) -> ResolvedGrpcAuth {
        let token = grpc_token(metadata);

        // 1. OAuth/OIDC: only attempt when (a) a validator is wired up,
        //    (b) a token is present, and (c) the token has 3-part JWT
        //    shape. Non-JWT-shaped bearers fall straight through to the
        //    AuthStore session/api-key path.
        if let Some(token_str) = token {
            let log_prefix = bearer_token_fingerprint_prefix(token_str);
            if is_jwt_shape(token_str) {
                if let Some(validator) = self.oauth_validator() {
                    match crate::wire::redwire::auth::validate_oauth_jwt_full(&validator, token_str)
                    {
                        Ok((tenant, username, role)) => {
                            // F-04: `username` is JWT-claim controlled
                            // (federated case), `role` is a stable enum
                            // string. Strip CR/LF/control bytes from
                            // username so a forged claim cannot smuggle
                            // a second log line. See ADR 0010.
                            tracing::info!(
                                target: "reddb::security",
                                transport = "grpc",
                                token_sha256_prefix = %log_prefix,
                                username = %reddb_wire::audit_safe_log_field(&username),
                                role = %role.as_str(),
                                "gRPC OAuth JWT accepted"
                            );
                            // Use AuthSource::Oauth so audit/who-am-i emits the
                            // right tag (service_impl.rs:2886).
                            let identity = crate::auth::OAuthIdentity {
                                username: username.clone(),
                                tenant: tenant.clone(),
                                role,
                                issuer: validator.config().issuer.clone(),
                                subject: None,
                                expires_at_unix_secs: None,
                            };
                            return ResolvedGrpcAuth {
                                result: AuthResult::from_oauth(identity),
                                identity: Some((
                                    crate::auth::UserId::from_parts(tenant.as_deref(), &username),
                                    role,
                                )),
                            };
                        }
                        Err(reason) => {
                            // JWT-shaped + validator configured + failed
                            // validation = hard reject. Falling back to
                            // AuthStore would let an attacker forge a JWT
                            // and ride a session-id collision.
                            // F-04: `reason` may quote the token-shape
                            // it rejected; route through the LogField
                            // escaper so a hostile token cannot ride
                            // CR/LF into the log shipper.
                            tracing::warn!(
                                target: "reddb::security",
                                transport = "grpc",
                                token_sha256_prefix = %log_prefix,
                                reason = %reddb_wire::audit_safe_log_field(&reason),
                                "gRPC OAuth JWT rejected"
                            );
                            return ResolvedGrpcAuth {
                                result: AuthResult::Denied(format!("oauth jwt: {reason}")),
                                identity: None,
                            };
                        }
                    }
                }
                // No validator configured but token IS JWT-shaped — fall
                // through to AuthStore. A deployment may carry both
                // session tokens that happen to be 3-segment AND no JWT
                // validator; we don't ban that combination.
            }
        }

        // 2. Try AuthStore (session tokens / API keys) when auth is enabled.
        if self.auth_store.is_enabled() {
            if let Some(token) = token {
                if let Some((id, role)) = self.auth_store.validate_token_full(token) {
                    return ResolvedGrpcAuth {
                        result: AuthResult::password_principal(id.clone(), role),
                        identity: Some((id, role)),
                    };
                }
                // A presented-but-invalid credential is always a hard
                // reject: degrading a revoked or forged token to
                // `Anonymous` (which may read *and* write when
                // `require_auth` is off) would let it keep working.
                return ResolvedGrpcAuth {
                    result: AuthResult::Denied("invalid or expired token".into()),
                    identity: None,
                };
            } else if self.auth_store.config().require_auth {
                return ResolvedGrpcAuth {
                    result: AuthResult::Denied("authentication required".into()),
                    identity: None,
                };
            }
        }

        if self.oauth_validator().is_some() {
            return ResolvedGrpcAuth {
                result: AuthResult::Denied(if token.is_some() {
                    "invalid or unsupported bearer token".into()
                } else {
                    "authentication required".into()
                }),
                identity: None,
            };
        }

        // 3. No token or auth not enabled -> anonymous.
        ResolvedGrpcAuth {
            result: AuthResult::Anonymous,
            identity: None,
        }
    }

    /// Return the lazily-constructed gRPC OAuth validator, when one is
    /// configured on the embedded `AuthStore`. The validator is built
    /// once per `GrpcRuntime` (cloned across requests) and re-used.
    pub(crate) fn oauth_validator(&self) -> Option<std::sync::Arc<crate::auth::OAuthValidator>> {
        self.oauth_validator.clone()
    }

    /// PLAN.md Phase 11.4 — call after a successful gRPC write to
    /// enforce the configured commit policy. When policy is `Local`
    /// (default) this returns immediately. When policy is
    /// `AckN(n)` and `RED_COMMIT_FAIL_ON_TIMEOUT=true`, a missed
    /// ack window is mapped to `Status::deadline_exceeded` so
    /// clients map it to a retry.
    ///
    /// Each create_* / update / delete RPC runs its write in here, so that
    /// post_lsn is the LSN of that write and not of another connection's.
    pub(crate) async fn replicated_write<T: Send + 'static>(
        &self,
        write: impl FnOnce() -> Result<T, Status> + Send + 'static,
    ) -> Result<T, Status> {
        let runtime = self.runtime.clone();
        let (result, post_lsn) =
            grpc_spawn_blocking(&self.runtime, move || runtime.with_commit_lsn(write)).await?;
        let reply = result?;
        self.runtime
            .enforce_commit_policy(post_lsn)
            .map_err(|err| Status::deadline_exceeded(err.to_string()))?;
        Ok(reply)
    }

    pub(crate) fn start_graph_analytics_job(
        &self,
        kind: impl Into<String>,
        projection: Option<String>,
        metadata: BTreeMap<String, String>,
    ) -> Result<(), Status> {
        let kind = kind.into();
        self.admin_use_cases()
            .queue_analytics_job(kind.clone(), projection.clone(), metadata.clone())
            .map_err(to_status)?;
        self.admin_use_cases()
            .start_analytics_job(kind, projection, metadata)
            .map(|_| ())
            .map_err(to_status)
    }

    pub(crate) fn complete_graph_analytics_job(
        &self,
        kind: impl Into<String>,
        projection: Option<String>,
        metadata: BTreeMap<String, String>,
    ) -> Result<(), Status> {
        self.admin_use_cases()
            .complete_analytics_job(kind, projection, metadata)
            .map(|_| ())
            .map_err(to_status)
    }

    pub(crate) fn fail_graph_analytics_job(
        &self,
        kind: impl Into<String>,
        projection: Option<String>,
        metadata: BTreeMap<String, String>,
    ) -> Result<(), Status> {
        self.admin_use_cases()
            .fail_analytics_job(kind, projection, metadata)
            .map(|_| ())
            .map_err(to_status)
    }
}

pub(crate) fn to_status(err: crate::api::RedDBError) -> Status {
    match err {
        error @ crate::api::RedDBError::CommitUncertain { .. } => {
            Status::deadline_exceeded(error.to_string())
        }
        crate::api::RedDBError::MovedRedirect(moved) => {
            let msg = format!(
                "MOVED {}/{} to {} (epoch={}, version={}, reason={})",
                moved.collection,
                moved.range_id,
                moved.owner_addr,
                moved.ownership_epoch,
                moved.catalog_version,
                moved.reason
            );
            let encoded = reddb_wire::encode_moved_redirect(&moved);
            let mut meta = tonic::metadata::MetadataMap::new();
            if let Ok(json_str) = std::str::from_utf8(&encoded) {
                if let Ok(val) = tonic::metadata::MetadataValue::try_from(json_str) {
                    meta.insert("x-reddb-moved", val);
                }
            }
            Status::with_metadata(tonic::Code::FailedPrecondition, msg, meta)
        }
        crate::api::RedDBError::Query(msg) if msg.starts_with("ask_primary_sync_unavailable:") => {
            Status::unavailable(msg)
        }
        crate::api::RedDBError::Query(msg) if msg.starts_with(crate::runtime::DENIED_COLUMN) => {
            Status::permission_denied(msg)
        }
        crate::api::RedDBError::QuotaExceeded(msg) => Status::resource_exhausted(msg),
        error @ crate::api::RedDBError::MaterializationLimitExceeded { .. } => {
            Status::resource_exhausted(error.to_string())
        }
        crate::api::RedDBError::ReadOnly(msg) => Status::failed_precondition(msg),
        crate::api::RedDBError::FeatureNotEnabled(msg) => Status::failed_precondition(msg),
        crate::api::RedDBError::Validation { message, .. } => Status::invalid_argument(message),
        other => redacted_internal(other),
    }
}

/// `Status::internal` for a runtime error, showing the peer only what
/// [`crate::api::client_facing_message`] allows: statement-level messages
/// verbatim (clients act on them), `Io` / `Internal` detail to the log.
pub(crate) fn redacted_internal(err: crate::api::RedDBError) -> Status {
    let shown = crate::api::client_facing_message(&err);
    if shown != err.to_string() {
        tracing::error!(target: "reddb::grpc", detail = %err, "internal error");
    }
    Status::internal(shown)
}

/// Map an unexpected failure to `Status::internal` without handing the
/// caller the internal message: those carry filesystem paths, storage
/// invariants and `Debug` dumps. The detail goes to the server log, the
/// peer gets a stable generic text.
pub(crate) fn internal_status(detail: impl std::fmt::Display) -> Status {
    tracing::error!(target: "reddb::grpc", detail = %detail, "internal error");
    Status::internal("internal error; see the server log")
}

/// The status of a refused account call. HTTP and gRPC share the rules, and
/// these name an HTTP status.
pub(crate) fn account_refusal_status(
    (status, message): crate::server::handlers_auth::AccountRefusal,
) -> Status {
    let code = match status {
        400 => tonic::Code::InvalidArgument,
        401 => tonic::Code::Unauthenticated,
        403 => tonic::Code::PermissionDenied,
        404 => tonic::Code::NotFound,
        409 => tonic::Code::AlreadyExists,
        503 => tonic::Code::Unavailable,
        _ => tonic::Code::Internal,
    };
    Status::new(code, message)
}

/// The tenant that an account call names. These calls once ignored the field, so
/// an empty name is refused here instead of being taken for a tenant.
pub(crate) fn grpc_account_tenant(payload: &JsonValue) -> Result<Option<String>, Status> {
    let tenant =
        crate::server::handlers_auth::account_tenant(payload).map_err(account_refusal_status)?;
    if tenant.as_deref() == Some("") {
        return Err(Status::invalid_argument("'tenant_id' must not be empty"));
    }
    Ok(tenant)
}

pub(crate) fn grpc_token(metadata: &MetadataMap) -> Option<&str> {
    if let Some(value) = metadata.get("authorization") {
        let value = value.to_str().ok()?;
        // Case-insensitive "Bearer " prefix per RFC 6750 §2.1.
        let prefix = "Bearer ";
        if value.len() > prefix.len() && value[..prefix.len()].eq_ignore_ascii_case(prefix) {
            return Some(value[prefix.len()..].trim());
        }
    }

    metadata.get("x-reddb-token")?.to_str().ok()
}

/// Return true when `token` looks like a compact-serialized JWT
/// (header.payload.signature). The gRPC interceptor uses this as a
/// cheap classifier so non-JWT bearers (RedDB session tokens like
/// `rs_<hex32>`, API keys like `rk_<hex32>`) skip the JWT path.
pub(crate) fn is_jwt_shape(token: &str) -> bool {
    let mut segments = 0usize;
    for seg in token.split('.') {
        if seg.is_empty() {
            return false;
        }
        // base64url alphabet: a-z A-Z 0-9 - _ ; padding '=' optional.
        if !seg
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_' || b == b'=')
        {
            return false;
        }
        segments += 1;
        if segments > 3 {
            return false;
        }
    }
    segments == 3
}

/// Compute the first 8 hex chars of `sha256(token)` so audit logs
/// can correlate failed/successful auth events without leaking the
/// token itself.
pub(crate) fn bearer_token_fingerprint_prefix(token: &str) -> String {
    use sha2::{Digest, Sha256};
    let mut h = Sha256::new();
    h.update(token.as_bytes());
    let digest = h.finalize();
    // 4 bytes = 8 hex chars; cheap to eyeball, useless for replay.
    format!(
        "{:02x}{:02x}{:02x}{:02x}",
        digest[0], digest[1], digest[2], digest[3]
    )
}

pub(crate) fn none_if_empty(value: &str) -> Option<&str> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed)
    }
}

pub(crate) fn json_payload_reply(value: JsonValue) -> PayloadReply {
    PayloadReply {
        ok: true,
        payload: json_to_string(&value).unwrap_or_else(|_| "{}".to_string()),
    }
}

pub(crate) fn parse_json_payload_allow_empty(payload_json: &str) -> Result<JsonValue, Status> {
    if payload_json.trim().is_empty() {
        return Ok(JsonValue::Object(Map::new()));
    }
    parse_json_payload(payload_json)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum GrpcServerlessWarmupScope {
    Indexes,
    GraphProjections,
    AnalyticsJobs,
    NativeArtifacts,
}

pub(crate) fn grpc_parse_serverless_readiness_requirements(
    payload: &JsonValue,
) -> Result<Vec<String>, String> {
    crate::application::serverless_payload::parse_serverless_readiness_requirements(payload)
}

pub(crate) fn grpc_parse_serverless_reclaim_operations(
    payload: &JsonValue,
) -> Result<Vec<String>, String> {
    crate::application::serverless_payload::parse_serverless_reclaim_operations(payload)
}

pub(crate) fn grpc_parse_serverless_warmup_scopes(
    payload: &JsonValue,
) -> Result<Vec<GrpcServerlessWarmupScope>, String> {
    crate::application::serverless_payload::parse_serverless_warmup_scopes(payload).map(
        |scopes| {
            scopes
                .into_iter()
                .map(|scope| match scope {
                    crate::application::serverless_payload::ServerlessWarmupScopeToken::Indexes => {
                        GrpcServerlessWarmupScope::Indexes
                    }
                    crate::application::serverless_payload::ServerlessWarmupScopeToken::GraphProjections => {
                        GrpcServerlessWarmupScope::GraphProjections
                    }
                    crate::application::serverless_payload::ServerlessWarmupScopeToken::AnalyticsJobs => {
                        GrpcServerlessWarmupScope::AnalyticsJobs
                    }
                    crate::application::serverless_payload::ServerlessWarmupScopeToken::NativeArtifacts => {
                        GrpcServerlessWarmupScope::NativeArtifacts
                    }
                })
                .collect()
        },
    )
}

pub(crate) fn grpc_serverless_readiness_summary_to_json(
    query_ready: bool,
    write_ready: bool,
    repair_ready: bool,
    health: &crate::health::HealthReport,
    authority: &crate::storage::unified::devx::PhysicalAuthorityStatus,
) -> JsonValue {
    crate::presentation::serverless_json::serverless_readiness_summary_json(
        query_ready,
        write_ready,
        repair_ready,
        health,
        authority,
        crate::presentation::ops_json::health_json,
        crate::presentation::ops_json::physical_authority_status_json,
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum GrpcDeploymentProfile {
    Embedded,
    Server,
    Serverless,
}

pub(crate) fn grpc_deployment_profile_from_token(value: &str) -> Option<GrpcDeploymentProfile> {
    crate::application::serverless_payload::deployment_profile_from_token(value).map(|profile| {
        match profile {
            crate::application::serverless_payload::DeploymentProfileToken::Embedded => {
                GrpcDeploymentProfile::Embedded
            }
            crate::application::serverless_payload::DeploymentProfileToken::Server => {
                GrpcDeploymentProfile::Server
            }
            crate::application::serverless_payload::DeploymentProfileToken::Serverless => {
                GrpcDeploymentProfile::Serverless
            }
        }
    })
}
