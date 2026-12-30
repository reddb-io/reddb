use super::*;
use crate::runtime::request_connection::RequestConnection;
use std::sync::{Mutex, OnceLock};

/// Issue #767 / S8 — context handed to streaming handlers so they can
/// emit `stream.opened` / `stream.closed` audit events without
/// re-deriving the principal or peeking back into the request headers.
///
/// `principal` is the stable label produced by [`principal_for`] (the
/// same value used by the QPS quota gate and the capacity registry).
/// `token` is the raw bearer string, retained so handlers can decide
/// whether the bearer credential's expiry is shorter than the lease's
/// snapshot-TTL deadline.
pub(crate) struct StreamAuditCtx<'a> {
    pub principal: &'a str,
    pub token: Option<&'a str>,
}

fn extract_bearer(headers: &BTreeMap<String, String>) -> Option<&str> {
    headers
        .get("authorization")
        .and_then(|v| v.strip_prefix("Bearer "))
        .map(|t| t.trim())
        .filter(|t| !t.is_empty())
}

/// Whether the HTTP request opts into per-request read-only enforcement via
/// `X-RedDB-Read-Only: true` (`B-118a`).
pub(crate) fn request_is_read_only(headers: &BTreeMap<String, String>) -> bool {
    let value = headers.get("x-reddb-read-only").or_else(|| {
        headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case("x-reddb-read-only"))
            .map(|(_, v)| v)
    });
    let Some(raw) = value.map(|s| s.trim()) else {
        return false;
    };
    raw.eq_ignore_ascii_case("true")
        || raw == "1"
        || raw.eq_ignore_ascii_case("on")
        || raw.eq_ignore_ascii_case("yes")
}

/// Fail-closed route allowlist for HTTP requests carrying
/// `X-RedDB-Read-Only: true`. Query endpoints (`/query`, `/query/stream`,
/// `/sql`) additionally enforce `check_session_read_only_sql` via
/// `SessionReadOnlyGuard` before storage or cluster routing.
fn http_route_allowed_in_read_only(method: &str, path: &str) -> bool {
    if matches!(method, "GET" | "HEAD" | "OPTIONS") {
        return true;
    }
    if method != "POST" {
        return false;
    }
    matches!(
        path,
        "/query"
            | "/query/stream"
            | "/query/explain"
            | "/sql"
            | "/ask"
            | "/search"
            | "/search/hybrid"
            | "/search/similar"
            | "/search/text"
            | "/vectors/search"
            | "/vector/search"
            | "/graph/query"
            | "/graph/traverse"
            | "/graph/path"
            | "/graph/neighborhood"
            | "/graph/shortest-path"
            | "/graph/centrality"
            | "/graph/community"
            | "/graph/components"
            | "/graph/cycles"
            | "/graph/clustering"
            | "/graph/topological-sort"
    ) || path.ends_with("/search")
        || path.ends_with("/query")
}

/// Route families and routes that answer without waiting for the replicas that the
/// commit policy asks for. Every other route that is not a GET waits, so a new one
/// that writes needs no mark.
const ANSWERS_WITHOUT_REPLICAS: &[&str] = &[
    // They change no data that replicas receive.
    "cache.",
    "geo.",
    "ai.ask",
    "ai.credentials",
    "ai.models.",
    "collections.verify_chain",
    "collections.clear_integrity_flag",
    "collections.trees.validate",
    "collections.similar",
    "kv.dynamic.kv", // only `watch`; writes go to `/kvs/`
    "collections.ivf.search",
    "vectors.cluster",
    "indexes.action",
    "serverless.",
    "physical.",
    // They wait in their own code.
    "collections.rest",
    "prometheus.",
    "query.",
    "streams.",
    // They do not write to a collection, or are commands for the whole server.
    "collections.drop",
    "config.",
    "graph.",
    "auth.",
    "admin.",
    "mcp.",
    "ops.replication.",
    "ops.backup.",
];

fn follows_commit_policy(spec: &route_catalog::RouteSpec, method: &str) -> bool {
    !matches!(method, "GET" | "HEAD" | "OPTIONS")
        && !ANSWERS_WITHOUT_REPLICAS
            .iter()
            .any(|name| spec.id == *name || (name.ends_with('.') && spec.id.starts_with(name)))
}

fn streaming_query_body_sql(body: &[u8]) -> Option<String> {
    let parsed: crate::serde_json::Value = crate::serde_json::from_slice(body).ok()?;
    parsed
        .get("query")
        .or_else(|| parsed.get("sql"))
        .and_then(|value| value.as_str())
        .map(str::to_owned)
}

const CATALOG_DEPRECATION_DATE: &str = "2026-08-08";
const CATALOG_DEPRECATION_LOG_INTERVAL: Duration = Duration::from_secs(60);

pub(crate) fn deprecated_catalog_response(
    endpoint: &'static str,
    mut response: HttpResponse,
) -> HttpResponse {
    warn_deprecated_catalog_endpoint(endpoint);

    response.extra_headers.push((
        "Deprecation",
        crate::server::header_escape_guard::HeaderEscapeGuard::header_value(
            CATALOG_DEPRECATION_DATE,
        )
        .expect("catalog deprecation date is a valid HTTP header value"),
    ));
    response.extra_headers.push((
        "Sunset",
        crate::server::header_escape_guard::HeaderEscapeGuard::header_value(
            CATALOG_DEPRECATION_DATE,
        )
        .expect("catalog sunset date is a valid HTTP header value"),
    ));
    response
}

fn warn_deprecated_catalog_endpoint(endpoint: &'static str) {
    static LAST_WARNED: OnceLock<Mutex<BTreeMap<&'static str, SystemTime>>> = OnceLock::new();

    let now = SystemTime::now();
    let mut last_warned = match LAST_WARNED
        .get_or_init(|| Mutex::new(BTreeMap::new()))
        .lock()
    {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    };
    let should_warn = last_warned
        .get(endpoint)
        .and_then(|last| now.duration_since(*last).ok())
        .map(|elapsed| elapsed >= CATALOG_DEPRECATION_LOG_INTERVAL)
        .unwrap_or(true);

    if should_warn {
        last_warned.insert(endpoint, now);
        tracing::warn!(
            target: "reddb::http",
            endpoint,
            deprecation = CATALOG_DEPRECATION_DATE,
            sunset = CATALOG_DEPRECATION_DATE,
            "deprecated catalog endpoint used"
        );
    }
}

impl RedDBServer {
    pub(crate) fn try_route_streaming<W: std::io::Write>(
        &self,
        request: &HttpRequest,
        writer: &mut W,
    ) -> io::Result<bool> {
        self.try_route_streaming_with_execution_permit(request, writer, None)
    }

    pub(crate) fn try_route_streaming_with_execution_permit<W: std::io::Write>(
        &self,
        request: &HttpRequest,
        writer: &mut W,
        mut execution_permit: Option<crate::transport::execution_admission::ExecutionPermit>,
    ) -> io::Result<bool> {
        let request_path = Self::route_alias_target(&request.method, &request.path)
            .unwrap_or_else(|| request.path.clone());
        // Two streaming dispatch paths share this entry:
        //   * SSE for `ASK ... STREAM` queries (pre-existing).
        //   * NDJSON for clients that opt in with
        //     `Accept: application/x-ndjson` (issue #760).
        // Both ride the same auth + quota gate below so the streaming
        // surface inherits the non-streaming /query authorisation
        // model unchanged.
        let is_query_post = matches!(
            (request.method.as_str(), request_path.as_str()),
            ("POST", "/query")
        );
        let is_input_stream_post = matches!(
            (request.method.as_str(), request_path.as_str()),
            ("POST", "/streams/input")
        ) && content_type_is_ndjson(&request.headers);
        // Issue #805 / #750 — the dedicated read-only SELECT streaming
        // route. Unlike `/query` (which only streams when the client
        // opts in via an NDJSON Accept header or an ASK STREAM body),
        // `/query/stream` is inherently a streaming endpoint: any POST
        // to it streams NDJSON, so no content negotiation is needed.
        let is_select_stream_post = matches!(
            (request.method.as_str(), request_path.as_str()),
            ("POST", "/query/stream")
        );
        if !is_query_post && !is_input_stream_post && !is_select_stream_post {
            return Ok(false);
        }
        let is_sse = is_query_post && is_stream_ask_query_body(&request.body);
        let is_ndjson = is_query_post && wants_ndjson_response(&request.headers);
        if !is_sse && !is_ndjson && !is_input_stream_post && !is_select_stream_post {
            return Ok(false);
        }

        if !self.surface_allows(&request.method, &request_path) {
            json_error(404, "not found on this listener").write_to(writer)?;
            writer.flush()?;
            return Ok(true);
        }

        let resolved_caller = match self.authorize_and_resolve_caller(
            &request.method,
            &request_path,
            &request.headers,
        ) {
            Ok(caller) => caller,
            Err(response) => {
                response.write_to(writer)?;
                writer.flush()?;
                return Ok(true);
            }
        };

        // See `dispatch_route`: streaming statements need the caller's
        // identity installed for the privilege / RLS gates too.
        let _identity = crate::server::request_identity::RequestIdentityGuard::install_request(
            resolved_caller.map(|caller| (caller.id, caller.role)),
            self.auth_store
                .as_ref()
                .is_some_and(|store| store.is_enabled()),
        );
        let _connection = RequestConnection::enter(&self.runtime);
        let session_read_only = request_is_read_only(&request.headers);
        let _session_read_only =
            crate::runtime::execution_context::SessionReadOnlyGuard::install(session_read_only);
        if session_read_only {
            if is_input_stream_post {
                json_error_code(
                    403,
                    "read_only",
                    "read-only violation: session is in read-only mode; write request rejected",
                )
                .write_to(writer)?;
                writer.flush()?;
                return Ok(true);
            }
            if is_ndjson {
                let sql = streaming_query_body_sql(&request.body);
                let check = sql
                    .as_deref()
                    .ok_or_else(|| {
                        crate::RedDBError::ReadOnly(
                            "session is in read-only mode; write statement rejected".to_string(),
                        )
                    })
                    .and_then(|sql| {
                        crate::runtime::query_request::check_session_read_only_sql(sql, None)
                    });
                if let Err(err) = check {
                    json_error_code(403, "read_only", err.to_string()).write_to(writer)?;
                    writer.flush()?;
                    return Ok(true);
                }
            }
        }

        let principal = principal_for(&request.headers);
        match self.runtime.quota_bucket().consume(&principal) {
            crate::runtime::quota_bucket::QuotaOutcome::Throttled => {
                let retry = self.runtime.quota_bucket().retry_after_secs();
                let response = HttpResponse {
                    status: 429,
                    content_type: "application/json",
                    body: format!("{{\"error\":\"rate limited\",\"retry_after_secs\":{retry}}}")
                        .into_bytes()
                        .into(),
                    extra_headers: Vec::new(),
                };
                response.write_to(writer)?;
                writer.flush()?;
                Ok(true)
            }
            crate::runtime::quota_bucket::QuotaOutcome::Granted
            | crate::runtime::quota_bucket::QuotaOutcome::NotConfigured => {
                // SSE wins precedence when both an ASK STREAM body and
                // an NDJSON Accept header are present — ASK STREAM is
                // the long-standing surface; NDJSON is opt-in for
                // ordinary SELECTs.
                let bearer = extract_bearer(&request.headers);
                let audit_ctx = StreamAuditCtx {
                    principal: &principal,
                    token: bearer,
                };
                if is_select_stream_post {
                    // Issue #805 / #750 — read-only SELECT streaming.
                    // Rides the same auth + quota gate above; the
                    // handler owns the read-only gate, descriptor-first
                    // framing, and chunked NDJSON body. Lease/audit/
                    // capacity plumbing is deferred to #750 siblings, so
                    // this branch does not acquire a capacity guard.
                    //
                    // Issue #807 / 750c — the cursor registry scopes each
                    // entry to the requesting `(tenant, principal)`, so the
                    // handler needs both here. `principal` is the same label
                    // the quota gate used above; `tenant` is resolved from
                    // the request headers.
                    let tenant = self.stream_tenant_for(&request.headers);
                    self.handle_query_select_stream(
                        request.body.clone(),
                        &principal,
                        &tenant,
                        execution_permit.take(),
                        writer,
                    )?;
                } else if is_sse {
                    self.handle_query_sse_stream(
                        request.body.clone(),
                        execution_permit.take(),
                        writer,
                    )?;
                } else if is_input_stream_post {
                    let cfg = match crate::server::output_stream::StreamConfig::load(&self.runtime)
                    {
                        Ok(config) => config,
                        Err(error) => {
                            let (status, message) = map_runtime_error(&error);
                            json_error_code(status, "stream_config_unavailable", message)
                                .write_to(writer)?;
                            writer.flush()?;
                            return Ok(true);
                        }
                    };
                    match self.stream_capacity.try_acquire(
                        &principal,
                        cfg.max_global_streams,
                        cfg.max_per_principal_streams,
                    ) {
                        Ok(_capacity_guard) => {
                            self.handle_query_ndjson_input_stream(
                                request.body.clone(),
                                &audit_ctx,
                                execution_permit.take(),
                                writer,
                            )?;
                        }
                        Err(err) => {
                            emit_capacity_refused_audit(&self.runtime, &principal, &err);
                            let response = stream_capacity_refusal_response(&err);
                            response.write_to(writer)?;
                            writer.flush()?;
                        }
                    }
                } else {
                    // Issue #761 / S2 — capacity guard. Caps are read
                    // from `red.config` at OpenStream so subsequent
                    // KV mutations apply to future acquisitions only.
                    // The RAII guard is held for the duration of the
                    // handler call so success / mid-stream error /
                    // snapshot expiry / panic unwind all release the
                    // slot through Drop.
                    let cfg = match crate::server::output_stream::StreamConfig::load(&self.runtime)
                    {
                        Ok(config) => config,
                        Err(error) => {
                            let (status, message) = map_runtime_error(&error);
                            json_error_code(status, "stream_config_unavailable", message)
                                .write_to(writer)?;
                            writer.flush()?;
                            return Ok(true);
                        }
                    };
                    match self.stream_capacity.try_acquire(
                        &principal,
                        cfg.max_global_streams,
                        cfg.max_per_principal_streams,
                    ) {
                        Ok(_capacity_guard) => {
                            self.handle_query_ndjson_stream(
                                request.body.clone(),
                                &audit_ctx,
                                execution_permit.take(),
                                writer,
                            )?;
                        }
                        Err(err) => {
                            emit_capacity_refused_audit(&self.runtime, &principal, &err);
                            let response = stream_capacity_refusal_response(&err);
                            response.write_to(writer)?;
                            writer.flush()?;
                        }
                    }
                }
                Ok(true)
            }
        }
    }

    /// Whether a parsed request would be handled by the streaming
    /// dispatch path ([`Self::try_route_streaming`]). The async axum edge
    /// (issue #931) calls this *before* dispatch to decide whether to
    /// bridge the response as a chunked/SSE stream or as a single
    /// buffered body — the detection here must stay in lock-step with the
    /// guards at the top of `try_route_streaming`.
    pub(crate) fn is_streaming_request(&self, request: &HttpRequest) -> bool {
        let request_path = Self::route_alias_target(&request.method, &request.path)
            .unwrap_or_else(|| request.path.clone());
        let is_query_post = matches!(
            (request.method.as_str(), request_path.as_str()),
            ("POST", "/query")
        );
        let is_input_stream_post = matches!(
            (request.method.as_str(), request_path.as_str()),
            ("POST", "/streams/input")
        ) && content_type_is_ndjson(&request.headers);
        let is_select_stream_post = matches!(
            (request.method.as_str(), request_path.as_str()),
            ("POST", "/query/stream")
        );
        if !is_query_post && !is_input_stream_post && !is_select_stream_post {
            return false;
        }
        let is_sse = is_query_post && is_stream_ask_query_body(&request.body);
        let is_ndjson = is_query_post && wants_ndjson_response(&request.headers);
        is_sse || is_ndjson || is_input_stream_post || is_select_stream_post
    }

    /// ASK STREAM performs remote/model I/O while emitting SSE callbacks.
    /// It remains bounded by HTTP request/principal admission rather than
    /// holding a scarce synchronous-engine slot for a slow network consumer.
    pub(crate) fn streaming_request_uses_execution_admission(&self, request: &HttpRequest) -> bool {
        self.is_streaming_request(request) && !is_stream_ask_query_body(&request.body)
    }

    pub(crate) fn request_uses_latency_reserve(&self, request: &HttpRequest) -> bool {
        let request_path = Self::route_alias_target(&request.method, &request.path)
            .unwrap_or_else(|| request.path.clone());
        request.method == "POST"
            && request_path == "/query"
            && super::request_body::is_trivial_scalar_query(&request.body)
    }

    /// Issue #807 / 750c — resolve the tenant a `/query/stream` request runs
    /// under so a minted cursor can be scoped to it. A tenant-qualified
    /// credential is authoritative; only platform or anonymous callers may
    /// select an explicit header tenant.
    pub(crate) fn stream_tenant_for(&self, headers: &BTreeMap<String, String>) -> String {
        if let Some(tenant) = super::handlers_auth::resolve_auth_caller(self, headers)
            .and_then(|caller| caller.id.tenant)
        {
            return tenant;
        }
        headers
            .get("x-reddb-tenant")
            .filter(|value| !value.trim().is_empty())
            .map(|value| value.trim().to_string())
            .or_else(crate::runtime::impl_core::current_tenant)
            .unwrap_or_else(|| "default".to_string())
    }

    /// Dispatch one HTTP request and record its method/route/status into
    /// the operational telemetry counter (`reddb_http_requests_total`,
    /// issue #1239). The label normalization folds the raw path to its
    /// matched route *template* (or `__unmatched__`) so high-cardinality
    /// paths/ids/query strings never become labels; the status is folded to
    /// its class. Recording wraps the full dispatch so gate rejections
    /// (401/404/405/429) are counted too — every handled request increments.
    pub(crate) fn route(&self, request: HttpRequest) -> HttpResponse {
        let method_label = http_request_metrics::method_label(&request.method);
        let route_label = self.http_metric_route_label(&request.method, &request.path);
        let response = self.route_with_connection(request);
        self.http_request_metrics()
            .record(method_label, route_label, response.status);
        response
    }

    pub(super) fn route_with_connection(&self, request: HttpRequest) -> HttpResponse {
        let connection = RequestConnection::enter(&self.runtime);
        let mut response = self.dispatch_route(request);
        if response.status < 400 {
            if let Err(error) = self.runtime.refuse_open_transaction() {
                let (status, message) = map_runtime_error(&error);
                response = json_error_code(status, "transaction_left_open", message);
            }
        }
        drop(connection);
        response
    }

    /// Normalize `(method, path)` to a bounded static route label: the
    /// matched catalog route *template* (e.g. `/catalog/collections/:name`),
    /// or the reserved `__unmatched__` bucket. Alias paths are resolved to
    /// their canonical template first so an alias and its canonical share
    /// one label. This is the only place raw paths are inspected, and the
    /// output is always one of the static route patterns — never the path.
    fn http_metric_route_label(&self, method: &str, path: &str) -> &'static str {
        let Some(method) = route_catalog::RouteMethod::from_http_method(method) else {
            return http_request_metrics::UNMATCHED_ROUTE;
        };
        let catalog = routes::discovered_route_catalog();
        let canonical = catalog.resolve_alias(method, path);
        let lookup = canonical.as_deref().unwrap_or(path);
        match catalog.find(method, lookup) {
            Some(matched) => matched.spec.pattern,
            None => http_request_metrics::UNMATCHED_ROUTE,
        }
    }

    fn dispatch_route(&self, request: HttpRequest) -> HttpResponse {
        let request = Self::rewrite_route_alias(request);
        let HttpRequest {
            method,
            path,
            query,
            headers,
            body,
        } = request;

        // CORS preflight. Browsers send `OPTIONS` with no credentials
        // before a cross-origin request; it must be answered *before*
        // auth/surface checks (a 401/404 on preflight would block the
        // real request). 204 + the permissive `Access-Control-*` headers
        // that ride on every response (see `HttpResponse::write_to`).
        if method == "OPTIONS" {
            return HttpResponse {
                status: 204,
                content_type: "application/json",
                body: Vec::new().into(),
                extra_headers: Vec::new(),
            };
        }

        // PLAN.md Phase 6.2 — endpoint segregation. Listeners bound
        // to the dedicated admin / metrics ports refuse paths
        // outside their surface so accidentally exposing them does
        // not leak the rest of the API.
        if !self.surface_allows(&method, &path) {
            return json_error(404, "not found on this listener");
        }

        let resolved_caller = match self.authorize_and_resolve_caller(&method, &path, &headers) {
            Ok(caller) => caller,
            Err(response) => return response,
        };

        // Scope the runtime's thread-local identity (principal, role,
        // tenant) to this request so the privilege / column-policy / RLS
        // gates see who is calling. Reuses the caller resolved during
        // authorization instead of validating the bearer/JWT a second time.
        let _identity = crate::server::request_identity::RequestIdentityGuard::install_request(
            resolved_caller.map(|caller| (caller.id, caller.role)),
            self.auth_store
                .as_ref()
                .is_some_and(|store| store.is_enabled()),
        );
        let session_read_only = request_is_read_only(&headers);
        let _session_read_only =
            crate::runtime::execution_context::SessionReadOnlyGuard::install(session_read_only);
        if session_read_only && !http_route_allowed_in_read_only(&method, &path) {
            return json_error_code(
                403,
                "read_only",
                "read-only violation: session is in read-only mode; write request rejected",
            );
        }

        // PLAN.md Phase 4.4 — per-caller QPS quota. Health probes
        // skip the gate so probes never trip 429 on a hot instance.
        if !self.discovered_route_uses_middleware(
            &method,
            &path,
            route_catalog::RouteMiddleware::QuotaBypass,
        ) {
            let principal = principal_for(&headers);
            match self.runtime.quota_bucket().consume(&principal) {
                crate::runtime::quota_bucket::QuotaOutcome::Throttled => {
                    let retry = self.runtime.quota_bucket().retry_after_secs();
                    return HttpResponse {
                        status: 429,
                        content_type: "application/json",
                        body: format!(
                            "{{\"error\":\"rate limited\",\"retry_after_secs\":{retry}}}"
                        )
                        .into_bytes()
                        .into(),
                        extra_headers: Vec::new(),
                    };
                }
                crate::runtime::quota_bucket::QuotaOutcome::Granted
                | crate::runtime::quota_bucket::QuotaOutcome::NotConfigured => {}
            }
        }

        if let Some(deny) = self.discovered_route_ops_policy(&method, &path, &headers) {
            return deny;
        }

        let reads_config = self.runtime.may_read_engine_config();
        if let Some(deny) = red_config_collection_guard(&method, &path, reads_config) {
            return deny;
        }

        // One catalog lookup serves both the handler dispatch and the
        // canonical-404 decision below.
        let matched = Self::discovered_route(&method, &path);
        if let Some(matched) = &matched {
            let request = route_catalog::RouteRequest {
                matched,
                method: &method,
                path: &path,
                query: &query,
                headers: &headers,
                body: &body,
            };
            if let Some(response) = self.route_discovered_buffered(&request) {
                return response;
            }
        }
        if Self::discovered_route_method_not_allowed(&method, &path) {
            return json_error(405, "method not allowed");
        }
        // A cataloged path whose handler declined (returned `None`) is a
        // canonical 404 — it must not fall through to the UI bundle surface.
        if matched.is_some() {
            return json_error(404, "not found");
        }

        // `red server --ui` (#1047, ADR 0051): no catalog route matched —
        // fall back to the static bundle surface. This runs last so a bundle
        // asset can never shadow a real endpoint; a missing asset returns
        // `None` and we drop to the canonical 404 below.
        if method == "GET" {
            if let Some(ui_dir) = self.ui_dir() {
                if let Some(response) = crate::server::ui_static::serve_bundle_asset(ui_dir, &path)
                {
                    return response;
                }
            }
        }
        json_error(404, format!("route not found: {} {}", method, path))
    }

    pub(crate) fn resolve_projection_payload(
        &self,
        payload: &JsonValue,
    ) -> Result<Option<RuntimeGraphProjection>, HttpResponse> {
        self.graph_use_cases()
            .resolve_projection(
                json_string_field(payload, "projection_name").as_deref(),
                crate::application::graph_payload::parse_inline_projection(payload),
            )
            .map_err(|err| json_error(400, err.to_string()))
    }

    /// Buffered dispatch: invoke the handler the matched command declared.
    /// The catalog is the only routing table — there is no id-keyed match
    /// here, so a route can only be reached through the handler its own
    /// declaration binds.
    fn route_discovered_buffered(
        &self,
        request: &route_catalog::RouteRequest<'_>,
    ) -> Option<HttpResponse> {
        let handler = request.matched.spec.handler?;
        if !follows_commit_policy(request.matched.spec, request.method) {
            return handler(self, request);
        }
        self.runtime
            .write_under_commit_policy(
                || handler(self, request),
                |response| {
                    response
                        .as_ref()
                        .is_some_and(|response| response.status < 400)
                },
            )
            .unwrap_or_else(|error| {
                let (status, message) = map_runtime_error(&error);
                let code = crate::server::handlers_query::ndjson_error_code(&error);
                Some(json_error_code(status, code, message))
            })
    }

    /// Routing 3/3 (#1643) — `/config/{key.path}` GET/PUT/DELETE. Re-runs the
    /// legacy `strip_prefix("/config/")` parse so multi-segment keys and the
    /// bare-`/config` fall-through (→ canonical 404) are preserved.
    pub(crate) fn handle_config_key_route(
        &self,
        method: &str,
        path: &str,
        body: &[u8],
    ) -> Option<HttpResponse> {
        let config_key = path.strip_prefix("/config/")?.trim_matches('/');
        if config_key.is_empty() {
            return None;
        }
        Some(match method {
            "GET" => self.handle_config_get_key(config_key),
            "PUT" => self.handle_config_set_key(config_key, body.to_vec()),
            "DELETE" => self.handle_config_delete_key(config_key),
            _ => json_error(405, "method not allowed"),
        })
    }

    /// Routing 3/3 (#1643) — the KV collection surface. Re-runs the legacy
    /// helper parsing (percent-decode, multi-segment keys, `/kv/` vs `/kvs/`
    /// watch alias) in the same order the legacy matcher used, returning
    /// `None` when none of the shapes match so the caller falls through to
    /// the canonical 404.
    pub(crate) fn handle_collection_kv_route(
        &self,
        method: &str,
        path: &str,
        query: &BTreeMap<String, String>,
        headers: &BTreeMap<String, String>,
        body: &[u8],
    ) -> Option<HttpResponse> {
        if let Some(collection) = collection_kv_invalidate_tags_path(path) {
            return Some(match method {
                "POST" => {
                    if let Some(deny) =
                        self.check_collection_http_policy(headers, "delete", collection)
                    {
                        deny
                    } else {
                        self.handle_invalidate_kv_tags(collection, body.to_vec())
                    }
                }
                _ => json_error(405, "method not allowed for KV tag invalidation endpoint"),
            });
        }
        if let Some((collection, key)) = collection_kv_watch_path(path) {
            return Some(match method {
                "GET" => {
                    if let Some(deny) =
                        self.check_collection_http_policy(headers, "select", &collection)
                    {
                        deny
                    } else {
                        self.handle_watch_kv(&collection, &key, query)
                    }
                }
                _ => json_error(405, "method not allowed for KV watch endpoint"),
            });
        }
        if let Some((collection, key)) = collection_kv_path(path) {
            let policy_action = match method {
                "GET" => "select",
                "PUT" => "insert",
                "PATCH" => "update",
                "DELETE" => "delete",
                _ => return Some(json_error(405, "method not allowed for KV endpoint")),
            };
            if let Some(deny) =
                self.check_collection_http_policy(headers, policy_action, &collection)
            {
                return Some(deny);
            }
            return Some(match method {
                "GET" => self.handle_get_kv(&collection, &key),
                "PUT" => self.handle_put_kv(&collection, &key, body.to_vec()),
                "PATCH" => self.handle_patch_kv(&collection, &key, body.to_vec()),
                "DELETE" => self.handle_delete_kv(&collection, &key),
                _ => json_error(405, "method not allowed for KV endpoint"),
            });
        }
        None
    }

    /// Routing 3/3 (#1643) — index lifecycle actions
    /// (`POST /indexes/:name/:action`). Non-POST methods and unknown actions
    /// return `None` so the caller falls through to the canonical 404, exactly
    /// as the legacy `if method == "POST"` guard did.
    pub(crate) fn handle_index_action_route(
        &self,
        method: &str,
        name: &str,
        action: &str,
    ) -> Option<HttpResponse> {
        if method != "POST" {
            return None;
        }
        let result = match action {
            "enable" => self.admin_use_cases().set_index_enabled(name, true),
            "disable" => self.admin_use_cases().set_index_enabled(name, false),
            "warmup" => self.admin_use_cases().warmup_index(name),
            "building" => self.admin_use_cases().mark_index_building(name),
            "fail" => self.admin_use_cases().fail_index(name),
            "stale" => self.admin_use_cases().mark_index_stale(name),
            "ready" => self.admin_use_cases().mark_index_ready(name),
            _ => return None,
        };
        Some(match result {
            Ok(index) => json_response(200, crate::presentation::admin_json::index_json(&index)),
            Err(err) => json_error(400, err.to_string()),
        })
    }

    fn rewrite_route_alias(mut request: HttpRequest) -> HttpRequest {
        if let Some(target) = Self::route_alias_target(&request.method, &request.path) {
            request.path = target;
        }
        request
    }

    fn route_alias_target(method: &str, path: &str) -> Option<String> {
        let method = route_catalog::RouteMethod::from_http_method(method)?;
        routes::discovered_route_catalog().resolve_alias(method, path)
    }

    fn discovered_route(method: &str, path: &str) -> Option<route_catalog::RouteMatch<'static>> {
        let method = route_catalog::RouteMethod::from_http_method(method)?;
        routes::discovered_route_catalog().find(method, path)
    }

    fn discovered_route_method_not_allowed(method: &str, path: &str) -> bool {
        let Some(method) = route_catalog::RouteMethod::from_http_method(method) else {
            return false;
        };
        let catalog = routes::discovered_route_catalog();
        catalog.find(method, path).is_none() && catalog.path_exists(path)
    }

    fn discovered_route_uses_middleware(
        &self,
        method: &str,
        path: &str,
        middleware: route_catalog::RouteMiddleware,
    ) -> bool {
        Self::discovered_route(method, path)
            .map(|matched| matched.spec.middlewares.contains(&middleware))
            .unwrap_or(false)
    }

    fn discovered_route_ops_policy(
        &self,
        method: &str,
        path: &str,
        headers: &BTreeMap<String, String>,
    ) -> Option<HttpResponse> {
        let matched = Self::discovered_route(method, path)?;
        for middleware in matched.spec.middlewares {
            if let route_catalog::RouteMiddleware::OpsPolicy(action) = *middleware {
                // The administrator token belongs to no user, so no policy can
                // allow it. Where it is asked for, it is enough.
                if takes_admin_token(path)
                    && read_admin_token().is_some_and(|expected| presents_token(headers, &expected))
                {
                    return None;
                }
                return self.check_ops_http_policy(
                    headers,
                    action,
                    Self::ops_policy_resource_name(matched.spec.id),
                );
            }
        }
        None
    }

    fn ops_policy_resource_name(route_id: &'static str) -> &'static str {
        match route_id {
            "admin.audit" => "audit",
            "admin.blob_cache.stats" => "blob-cache-stats",
            "admin.status" => "admin-status",
            "metrics.scrape" => "metrics",
            "ops.backup.status" => "backup-status",
            "ops.cluster.drain.status" => "cluster-drain-status",
            "ops.cluster.status" => "cluster-status",
            "ops.cluster.voters" => "cluster-voters",
            "ops.ec.status" => "eventual-consistency",
            "ops.replication.status" => "replication-status",
            "ops.topology.graph" => "topology-graph",
            _ => route_id,
        }
    }

    fn listener_surface(&self) -> route_catalog::ListenerSurface {
        match self.options.surface {
            crate::server::ServerSurface::Public => route_catalog::ListenerSurface::Public,
            crate::server::ServerSurface::AdminOnly => route_catalog::ListenerSurface::Admin,
            crate::server::ServerSurface::MetricsOnly => route_catalog::ListenerSurface::Metrics,
        }
    }

    /// PLAN.md Phase 6.2 — return whether `path` is reachable on
    /// this listener given its `ServerSurface` (Public / AdminOnly /
    /// MetricsOnly). Cataloged routes use their declared listener
    /// surfaces; legacy routes keep the old path-prefix fallback until
    /// their families migrate.
    fn surface_allows(&self, method: &str, path: &str) -> bool {
        if let Some(matched) = Self::discovered_route(method, path) {
            return matched.spec.surfaces.contains(&self.listener_surface());
        }

        match self.options.surface {
            crate::server::ServerSurface::Public => true,
            crate::server::ServerSurface::AdminOnly => {
                path.starts_with("/admin/")
                    || path == "/metrics"
                    || path == "/admin"
                    || path.starts_with("/health/")
                    || path == "/health"
            }
            crate::server::ServerSurface::MetricsOnly => {
                path == "/metrics" || path.starts_with("/health/") || path == "/health"
            }
        }
    }

    /// Pre-IAM HTTP authorization: the catalog supplies the route's auth
    /// class and the decision is made from the presented HTTP credentials
    /// alone. `CommandAuthorizer` / `IamCommandPolicyEngine` are deliberately
    /// *not* engaged here — routing HTTP through the policy engine is a
    /// behavior change owned by a later slice of Spec #2109, and wiring it in
    /// nominally would only cost a per-request principal hash and context
    /// build whose result is discarded.
    fn is_authorized(&self, method: &str, path: &str, headers: &BTreeMap<String, String>) -> bool {
        self.authorize_and_resolve_caller(method, path, headers)
            .is_ok()
    }

    /// Authorize an HTTP request and return the resolved `AuthCaller` in a
    /// single pass, avoiding duplicate JWT signature verification or
    /// `AuthStore` lookups on every authenticated request.
    fn authorize_and_resolve_caller(
        &self,
        method: &str,
        path: &str,
        headers: &BTreeMap<String, String>,
    ) -> Result<Option<crate::server::handlers_auth::AuthCaller>, HttpResponse> {
        let mut admin_role_required = false;
        let mut platform_admin_required = false;
        let mut bearer_required = false;
        let mut beyond_a_tenant = false;
        let mut checked_command = None;
        let mut runtime_checks_role = false;
        if let Some(matched) = Self::discovered_route(method, path) {
            checked_command =
                route_catalog::needs_right_on_command(matched.spec).then_some(matched.spec);
            runtime_checks_role = OPEN_TO_READERS.contains(&matched.spec.id);
            if matches!(
                matched.spec.auth,
                route_catalog::RouteAuth::Public | route_catalog::RouteAuth::OptionalUser
            ) {
                return Ok(crate::server::handlers_auth::resolve_auth_caller(
                    self, headers,
                ));
            }
            beyond_a_tenant =
                method != "GET" && route_catalog::reaches_beyond_a_tenant(matched.spec.id);
            if beyond_a_tenant && route_catalog::needs_a_login(matched.spec.id)
                || matches!(
                    matched.spec.auth,
                    route_catalog::RouteAuth::OpsCapability(_)
                )
            {
                bearer_required = true;
            }
            if matches!(
                matched.spec.auth,
                route_catalog::RouteAuth::AdminToken | route_catalog::RouteAuth::PlatformAdmin
            ) {
                platform_admin_required =
                    matches!(matched.spec.auth, route_catalog::RouteAuth::PlatformAdmin);
                if let Some(expected) = read_admin_token() {
                    return if presents_token(headers, &expected) {
                        Ok(crate::server::handlers_auth::resolve_auth_caller(
                            self, headers,
                        ))
                    } else {
                        Err(json_error(401, "unauthorized"))
                    };
                }
                if path.starts_with("/v1/_admin/") {
                    return Err(json_error(401, "unauthorized"));
                }
                admin_role_required = true;
            }
        }

        if method == "GET"
            && !path.starts_with("/admin/")
            && !path.starts_with("/v1/_admin/")
            && path != "/metrics"
        {
            if let Some(ui_dir) = self.ui_dir() {
                if crate::server::ui_static::bundle_asset_exists(ui_dir, path) {
                    return Ok(crate::server::handlers_auth::resolve_auth_caller(
                        self, headers,
                    ));
                }
            }
        }

        let requires_admin_token = path.starts_with("/v1/_admin/");
        if takes_admin_token(path) || requires_admin_token {
            if let Some(expected) = read_admin_token() {
                if !presents_token(headers, &expected) {
                    return Err(json_error(401, "unauthorized"));
                }
                return Ok(crate::server::handlers_auth::resolve_auth_caller(
                    self, headers,
                ));
            }
            if requires_admin_token {
                return Err(json_error(401, "unauthorized"));
            }
            admin_role_required = true;
        }

        if matches!(
            (method, path),
            ("GET", "/health")
                | ("GET", "/ready")
                | ("GET", "/ready/query")
                | ("GET", "/ready/write")
                | ("GET", "/ready/repair")
                | ("GET", "/ready/serverless")
                | ("GET", "/ready/serverless/query")
                | ("GET", "/ready/serverless/write")
                | ("GET", "/ready/serverless/repair")
                | ("POST", "/auth/login")
                | ("POST", "/auth/bootstrap")
                | ("POST", "/auth/browser/login")
                | ("POST", "/auth/browser/refresh")
                | ("POST", "/auth/browser/logout")
                | ("GET", "/capabilities")
                | ("GET", "/auth/capabilities")
        ) {
            return Ok(crate::server::handlers_auth::resolve_auth_caller(
                self, headers,
            ));
        }

        let auth_store = self.auth_store.as_deref();
        let oauth_enabled = self.runtime.oauth_validator().is_some();
        if super::rest::visitor_insert_candidate(method, path, headers) {
            return Ok(None);
        }
        let local_auth_enabled = auth_store.is_some_and(|store| store.is_enabled());
        if !local_auth_enabled && !oauth_enabled {
            return Ok(None);
        }

        let token = headers
            .get("authorization")
            .and_then(|v| v.strip_prefix("Bearer "));

        match token {
            Some(tok) => {
                let caller = match resolve_bearer_caller(tok, &self.runtime, auth_store) {
                    BearerCallerOutcome::Valid(caller) => caller,
                    BearerCallerOutcome::Invalid | BearerCallerOutcome::NoMatch => {
                        return Err(json_error(401, "unauthorized"));
                    }
                };
                let is_self_probe =
                    matches!((method, path), ("POST", "/auth/can" | "/auth/logout"));
                let is_promql_read_post = matches!(
                    (method, path),
                    ("POST", "/api/v1/query" | "/api/v1/query_range")
                );
                let is_write = !matches!(method, "GET" | "HEAD" | "OPTIONS");
                let allowed = if admin_role_required {
                    caller.role.can_admin()
                } else if is_self_probe
                    || is_promql_read_post
                    || path == "/mcp"
                    || path.starts_with("/rest/v1/")
                    || runtime_checks_role
                {
                    caller.role.can_read()
                } else if is_write {
                    caller.role.can_write()
                } else {
                    caller.role.can_read()
                };
                if allowed {
                    if platform_admin_required && caller.id.tenant.is_some() {
                        Err(json_error(403, "platform admin required"))
                    } else if beyond_a_tenant && caller.id.tenant.is_some() {
                        Err(json_error(
                            403,
                            "this reaches beyond one tenant; only a user without a tenant can do it",
                        ))
                    } else if let Some(command) =
                        checked_command.filter(|command| !self.may_run_command(&caller, command))
                    {
                        Err(json_error(
                            403,
                            format!("command {} denied by policy", command.id),
                        ))
                    } else {
                        Ok(Some(caller))
                    }
                } else {
                    Err(json_error(401, "unauthorized"))
                }
            }
            None => {
                if !admin_role_required
                    && !bearer_required
                    && !oauth_enabled
                    && auth_store.is_some_and(|store| !store.config().require_auth)
                {
                    Ok(None)
                } else {
                    Err(json_error(401, "unauthorized"))
                }
            }
        }
    }

    /// The same question that gRPC asks before a command that writes.
    fn may_run_command(
        &self,
        caller: &crate::server::handlers_auth::AuthCaller,
        command: &route_catalog::CommandSpec,
    ) -> bool {
        let Some(auth_store) = self.auth_store.as_deref() else {
            return true;
        };
        let tenant = caller.id.tenant.clone();
        let mut resource = crate::auth::policies::ResourceRef::new(
            "command",
            format!("{}:{}", command.audience.as_str(), command.id),
        );
        if let Some(tenant) = &tenant {
            resource = resource.with_tenant(tenant.clone());
        }
        let context = crate::auth::policies::EvalContext {
            principal_tenant: tenant.clone(),
            current_tenant: tenant,
            now_ms: crate::auth::now_ms(),
            principal_is_admin_role: caller.role.can_admin(),
            principal_is_platform_scoped: caller.id.tenant.is_none(),
            ..Default::default()
        };
        auth_store.check_policy_authz_with_role(
            &caller.id,
            "write",
            &resource,
            &context,
            caller.role,
        )
    }
}

/// POST requests that a user with the role `read` may send, as over gRPC. A
/// search only reads. For a statement the engine checks the role and the rights
/// of the caller, whichever way it came in. A password change asks for the old
/// password, and for more than this role when it is about another user.
const OPEN_TO_READERS: &[&str] = &[
    "query.execute",
    "query.explain",
    "query.search",
    "query.context",
    "query.text_search",
    "query.multimodal_search",
    "query.hybrid_search",
    "streams.query.output",
    "streams.query.cancel",
    "auth.change_password",
];

enum BearerCallerOutcome {
    Valid(crate::server::handlers_auth::AuthCaller),
    Invalid,
    NoMatch,
}

fn resolve_bearer_caller(
    token: &str,
    runtime: &crate::runtime::RedDBRuntime,
    auth_store: Option<&crate::auth::store::AuthStore>,
) -> BearerCallerOutcome {
    let token_fp = token_fingerprint(token);
    if looks_like_jwt(token) {
        if let Some(validator) = runtime.oauth_validator() {
            match crate::wire::redwire::auth::validate_oauth_jwt_full(&validator, token) {
                Ok((tenant, username, role)) => {
                    tracing::info!(
                        target: "reddb::http_auth",
                        method = "oauth_jwt",
                        user = %reddb_wire::audit_safe_log_field(&username),
                        token_sha256 = %token_fp,
                        "JWT accepted"
                    );
                    return BearerCallerOutcome::Valid(crate::server::handlers_auth::AuthCaller {
                        id: crate::auth::UserId::from_parts(tenant.as_deref(), &username),
                        role,
                    });
                }
                Err(reason) => {
                    tracing::warn!(
                        target: "reddb::http_auth",
                        method = "oauth_jwt",
                        token_sha256 = %token_fp,
                        reason = %reddb_wire::audit_safe_log_field(&reason),
                        "JWT rejected"
                    );
                    return BearerCallerOutcome::Invalid;
                }
            }
        }
    }
    let Some(auth_store) = auth_store else {
        return BearerCallerOutcome::NoMatch;
    };
    match auth_store.validate_token_full(token) {
        Some((id, role)) => {
            BearerCallerOutcome::Valid(crate::server::handlers_auth::AuthCaller { id, role })
        }
        None => {
            tracing::debug!(
                target: "reddb::http_auth",
                method = "bearer",
                token_sha256 = %token_fp,
                "bearer token unknown"
            );
            BearerCallerOutcome::NoMatch
        }
    }
}

/// Outcome of resolving a bearer token. Distinguishes a hard reject
/// (signature/issuer/expiry failure) from "no match in any store"
/// because the audit log treats them differently.
pub(crate) enum BearerOutcome {
    Valid(crate::auth::Role),
    /// JWT-shaped + OAuth validator rejected (issuer mismatch, expired,
    /// bad signature, audience mismatch). Keep distinct so callers can
    /// surface `WWW-Authenticate: Bearer error="invalid_token"`.
    Invalid,
    /// Neither the OAuth validator nor the AuthStore recognized the
    /// token. 401 with a generic error.
    NoMatch,
}

/// Returns true when `token` is shaped like a compact JWT
/// (`header.payload.signature` with three base64url segments).
/// Cheap structural check — does NOT validate the signature.
pub(crate) fn looks_like_jwt(token: &str) -> bool {
    let mut parts = token.split('.');
    let (Some(h), Some(p), Some(s)) = (parts.next(), parts.next(), parts.next()) else {
        return false;
    };
    if parts.next().is_some() {
        return false;
    }
    if h.is_empty() || p.is_empty() || s.is_empty() {
        return false;
    }
    let valid_b64url = |chunk: &str| {
        chunk
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    };
    valid_b64url(h) && valid_b64url(p) && valid_b64url(s)
}

/// Bearer-token resolution shared by `is_authorized` and the
/// `/auth/whoami` handler. Tries OAuth JWT validation first when the
/// token has JWT shape AND the runtime has an `OAuthValidator`
/// configured; falls back to `AuthStore::validate_token` for opaque
/// tokens (API keys, session tokens) and JWT-shaped tokens when no
/// validator is wired.
pub(crate) fn resolve_bearer_role(
    token: &str,
    runtime: &crate::runtime::RedDBRuntime,
    auth_store: Option<&crate::auth::store::AuthStore>,
) -> BearerOutcome {
    let token_fp = token_fingerprint(token);
    if looks_like_jwt(token) {
        if let Some(validator) = runtime.oauth_validator() {
            match crate::wire::redwire::auth::validate_oauth_jwt(&validator, token) {
                Ok((username, role)) => {
                    // F-04: `username` is a JWT-claim string in the
                    // federated case, attacker-influenceable. Strip
                    // CR/LF/control bytes through the LogField escaper.
                    tracing::info!(
                        target: "reddb::http_auth",
                        method = "oauth_jwt",
                        user = %reddb_wire::audit_safe_log_field(&username),
                        token_sha256 = %token_fp,
                        "JWT accepted"
                    );
                    return BearerOutcome::Valid(role);
                }
                Err(reason) => {
                    // F-04: `reason` quotes parts of the token; sanitize.
                    tracing::warn!(
                        target: "reddb::http_auth",
                        method = "oauth_jwt",
                        token_sha256 = %token_fp,
                        reason = %reddb_wire::audit_safe_log_field(&reason),
                        "JWT rejected"
                    );
                    return BearerOutcome::Invalid;
                }
            }
        }
        // JWT-shaped but no validator: fall through to AuthStore. This
        // matches the behaviour where an operator hands out long-lived
        // base64-segmented API keys that happen to look like JWTs.
    }
    let Some(auth_store) = auth_store else {
        return BearerOutcome::NoMatch;
    };
    match auth_store.validate_token(token) {
        Some((_username, role)) => BearerOutcome::Valid(role),
        None => {
            tracing::debug!(
                target: "reddb::http_auth",
                method = "bearer",
                token_sha256 = %token_fp,
                "bearer token unknown"
            );
            BearerOutcome::NoMatch
        }
    }
}

fn token_fingerprint(token: &str) -> String {
    let digest = crate::crypto::sha256(token.as_bytes());
    crate::utils::to_hex_prefix(&digest, 8)
}

// Chain-integrity + capacity-audit handlers (relocated in routing 3/3,
// #1643) so they sit with their handler siblings above the test module
// rather than below it.
/// Issue #524 — `GET /collections/:name/chain-tip`. Returns the cached chain
/// tip JSON. 404 when the collection is not a `KIND blockchain` or has no
/// rows yet (the engine guarantees a genesis row on creation, so the 404
/// branch effectively means "wrong kind / collection absent").
pub(crate) fn handle_chain_tip(
    runtime: &crate::runtime::RedDBRuntime,
    collection: &str,
) -> HttpResponse {
    let value = match runtime.try_chain_tip_for_collection(collection) {
        Ok(value) => value,
        Err(error) => {
            let (status, message) = map_runtime_error(&error);
            return json_error(status, message);
        }
    };
    let Some(tip) = value else {
        return json_error(
            404,
            format!("chain-tip: collection '{collection}' is not a blockchain or has no rows"),
        );
    };
    let server_time = crate::runtime::blockchain_kind::now_ms();
    let mut hex = String::with_capacity(64);
    for b in tip.hash.iter() {
        hex.push_str(&format!("{b:02x}"));
    }
    let mut obj = crate::json::Map::new();
    obj.insert(
        "block_height".to_string(),
        crate::json::Value::Number(tip.height as f64),
    );
    obj.insert("hash".to_string(), crate::json::Value::String(hex));
    obj.insert(
        "timestamp".to_string(),
        crate::json::Value::Number(tip.timestamp_ms as f64),
    );
    obj.insert(
        "server_time".to_string(),
        crate::json::Value::Number(server_time as f64),
    );
    json_response(200, crate::json::Value::Object(obj))
}

/// Issue #525 — admin-token gate for verify-chain + clear-integrity endpoints.
/// When `RED_ADMIN_TOKEN` is unset the endpoints stay open (dev installs).
/// When set, callers must present a matching `Authorization: Bearer <token>`.
pub(crate) fn admin_token_ok(headers: &BTreeMap<String, String>) -> bool {
    read_admin_token().is_none_or(|expected| presents_token(headers, &expected))
}

/// Whether the request has this bearer token.
fn presents_token(headers: &BTreeMap<String, String>, expected: &str) -> bool {
    let presented = headers
        .get("authorization")
        .and_then(|v| v.strip_prefix("Bearer "))
        .unwrap_or("");
    crate::crypto::constant_time_eq(presented.as_bytes(), expected.as_bytes())
}

/// Paths that only the administrator token opens once `RED_ADMIN_TOKEN` is set.
fn takes_admin_token(path: &str) -> bool {
    path.starts_with("/admin/") || path == "/metrics"
}

/// Issue #525 — `POST /collections/:name/verify-chain`.
pub(crate) fn handle_verify_chain(
    runtime: &crate::runtime::RedDBRuntime,
    collection: &str,
) -> HttpResponse {
    let value = match runtime.try_verify_chain_for_collection(collection) {
        Ok(value) => value,
        Err(error) => {
            let (status, message) = map_runtime_error(&error);
            return json_error(status, message);
        }
    };
    let Some(outcome) = value else {
        return json_error(
            404,
            format!(
                "verify-chain: collection '{collection}' is not a blockchain or does not exist"
            ),
        );
    };
    let mut obj = crate::json::Map::new();
    obj.insert(
        "checked".to_string(),
        crate::json::Value::Number(outcome.checked as f64),
    );
    obj.insert("ok".to_string(), crate::json::Value::Bool(outcome.ok));
    obj.insert(
        "first_bad_height".to_string(),
        match outcome.first_bad_height {
            Some(h) => crate::json::Value::Number(h as f64),
            None => crate::json::Value::Null,
        },
    );
    json_response(200, crate::json::Value::Object(obj))
}

/// Issue #525 — `POST /collections/:name/clear-integrity-flag`.
pub(crate) fn handle_clear_integrity_flag(
    runtime: &crate::runtime::RedDBRuntime,
    collection: &str,
) -> HttpResponse {
    let cleared = match runtime.try_clear_chain_integrity_flag(collection) {
        Ok(value) => value,
        Err(error) => {
            let (status, message) = map_runtime_error(&error);
            return json_error(status, message);
        }
    };
    if !cleared {
        return json_error(
            404,
            format!(
                "clear-integrity-flag: collection '{collection}' is not a blockchain or does not exist"
            ),
        );
    }
    let mut obj = crate::json::Map::new();
    obj.insert("ok".to_string(), crate::json::Value::Bool(true));
    obj.insert(
        "collection".to_string(),
        crate::json::Value::String(collection.to_string()),
    );
    json_response(200, crate::json::Value::Object(obj))
}

/// Issue #767 / S8 — record a `stream.closed { reason: capacity_refused }`
/// audit event whenever the capacity guard refuses an open. The brief
/// requires audit coverage of every state transition; capacity_refused
/// is the only one that never produces a lease handle.
fn emit_capacity_refused_audit(
    runtime: &crate::runtime::RedDBRuntime,
    principal: &str,
    err: &crate::server::output_stream::AcquireError,
) {
    use crate::server::output_stream::AcquireError;
    let (limit, current) = match err {
        AcquireError::GlobalExhausted { limit, current } => (*limit, *current),
        AcquireError::PrincipalExhausted { limit, current, .. } => (*limit, *current),
    };
    crate::server::output_stream::audit_stream_capacity_refused(
        runtime,
        principal,
        err.code(),
        limit,
        current,
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(path: &str) -> HttpRequest {
        request_with("GET", path, Vec::new())
    }

    impl RedDBServer {
        pub(crate) fn assert_local_collection_reads(&self, collection: &str, recovering: bool) {
            for (path, normal) in [
                (format!("/collections/{collection}/schema"), 200),
                (format!("/collections/{collection}/scan"), 200),
                (format!("/v1/collections/{collection}/scan"), 200),
                (format!("/collections/{collection}/entities/999"), 404),
            ] {
                let response = self.route(request(&path));
                let expected = if recovering { 503 } else { normal };
                assert_eq!(
                    response.status, expected,
                    "{path} returned {:?}",
                    response.body
                );
            }
            let other = self.route(request("/collections/missing/schema"));
            assert_eq!(other.status, 404);
            let denied = self.local_collection_read(collection, || json_error(403, "forbidden"));
            assert_eq!(denied.status, 403);
        }
    }

    fn request_with(method: &str, path: &str, body: Vec<u8>) -> HttpRequest {
        HttpRequest {
            method: method.to_string(),
            path: path.to_string(),
            query: BTreeMap::new(),
            headers: BTreeMap::new(),
            body,
        }
    }

    /// An empty `token` sends no credentials: the anonymous caller of a
    /// server with auth enabled but not required.
    fn request_with_bearer(method: &str, path: &str, body: Vec<u8>, token: &str) -> HttpRequest {
        let mut request = request_with(method, path, body);
        if !token.is_empty() {
            request
                .headers
                .insert("authorization".to_string(), format!("Bearer {token}"));
        }
        request
    }

    fn server_with_open_store() -> (RedDBServer, std::sync::Arc<crate::auth::store::AuthStore>) {
        open_server(RedDBOptions::in_memory())
    }

    fn open_server(
        options: RedDBOptions,
    ) -> (RedDBServer, std::sync::Arc<crate::auth::store::AuthStore>) {
        let store = std::sync::Arc::new(crate::auth::store::AuthStore::new(
            crate::auth::AuthConfig {
                enabled: true,
                session_ttl_secs: 60,
                require_auth: false,
                auto_encrypt_storage: false,
                vault_enabled: false,
                cert: Default::default(),
                oauth: Default::default(),
            },
        ));
        let runtime = RedDBRuntime::with_options(options).expect("runtime");
        runtime.set_auth_store(std::sync::Arc::clone(&store));
        let server = RedDBServer::new(runtime).with_auth(std::sync::Arc::clone(&store));
        (server, store)
    }

    fn b108_http(
        server: &RedDBServer,
        token: Option<&str>,
        method: &str,
        path: &str,
        body: &str,
    ) -> (u16, String) {
        use std::io::{Read, Write};

        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind HTTP listener");
        let address = listener.local_addr().expect("HTTP address");
        let server = server.clone();
        let task =
            std::thread::spawn(move || server.serve_one_on(listener).expect("serve request"));
        let mut stream = std::net::TcpStream::connect(address).expect("connect HTTP");
        stream
            .set_read_timeout(Some(std::time::Duration::from_secs(20)))
            .expect("read timeout");
        let authorization = token
            .map(|token| format!("Authorization: Bearer {token}\r\n"))
            .unwrap_or_default();
        let request = format!(
            "{method} {path} HTTP/1.1\r\nHost: localhost\r\n{authorization}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(request.as_bytes()).expect("send HTTP");
        let mut response = String::new();
        stream.read_to_string(&mut response).expect("read HTTP");
        task.join().expect("HTTP server thread");
        let (headers, body) = response.split_once("\r\n\r\n").expect("HTTP response");
        let status = headers
            .lines()
            .next()
            .and_then(|line| line.split_whitespace().nth(1))
            .and_then(|code| code.parse::<u16>().ok())
            .expect("HTTP status");
        (status, body.to_string())
    }

    #[test]
    fn b108_tenant_ec_routes_fail_closed_over_http() {
        use crate::auth::{AuthConfig, AuthStore, Role};

        let runtime = RedDBRuntime::in_memory().expect("runtime");
        runtime
            .execute_query("CREATE TABLE b108_vault (id BIGINT PRIMARY KEY, tenant_id TEXT, balance FLOAT) PARTITION BY HASH (id) TENANT BY (tenant_id)")
            .expect("tenant table");
        runtime
            .execute_query("CREATE TABLE b108_masked (id INTEGER PRIMARY KEY, amount INTEGER MASKED WITH DEFAULT)")
            .expect("masked table");
        runtime
            .execute_query("CREATE TABLE b108_rls (id INTEGER PRIMARY KEY, amount FLOAT)")
            .expect("RLS table");
        runtime
            .execute_query(
                "CREATE POLICY b108_low_amount ON b108_rls FOR SELECT USING (amount < 10)",
            )
            .expect("RLS policy");
        runtime
            .execute_query("ALTER TABLE b108_rls ENABLE ROW LEVEL SECURITY")
            .expect("enable RLS");
        let auth = std::sync::Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        for (tenant, username, role) in [
            ("A", "reader", Role::Read),
            ("A", "writer", Role::Write),
            ("B", "owner", Role::Write),
        ] {
            auth.create_user_in_tenant(Some(tenant), username, "pw", role)
                .expect("tenant user");
        }
        let reader = auth
            .create_api_key_in_tenant(Some("A"), "reader", "r", Role::Read)
            .expect("reader key")
            .key;
        let writer = auth
            .create_api_key_in_tenant(Some("A"), "writer", "w", Role::Write)
            .expect("writer key")
            .key;
        let owner = auth
            .create_api_key_in_tenant(Some("B"), "owner", "b", Role::Write)
            .expect("owner key")
            .key;
        let server = RedDBServer::new(runtime.clone()).with_auth(auth);
        assert_eq!(
            b108_http(
                &server,
                Some(&owner),
                "POST",
                "/collections/b108_vault/rows",
                r#"{"fields":{"id":1005,"tenant_id":"B","balance":54321}}"#,
            )
            .0,
            200
        );
        let mut ids = Vec::new();
        runtime
            .db()
            .store()
            .get_collection("b108_vault")
            .expect("vault collection")
            .for_each_entity(|entity| {
                ids.push(entity.id.raw());
                true
            });
        let id = *ids.first().expect("tenant B row");
        assert_eq!(
            b108_http(
                &server,
                Some(&reader),
                "GET",
                &format!("/collections/b108_vault/entities/{id}"),
                "",
            )
            .0,
            404
        );
        for path in [
            format!("/ec/b108_vault/balance/status?id={id}"),
            format!("/v1/ops/ec/b108_vault/balance/status?id={id}"),
        ] {
            assert_eq!(b108_http(&server, Some(&reader), "GET", &path, "").0, 403);
        }
        for action in ["add", "sub", "set", "consolidate"] {
            let path = format!("/ec/b108_vault/balance/{action}");
            let body = format!(r#"{{"id":{id},"value":999}}"#);
            assert_eq!(
                b108_http(&server, Some(&writer), "POST", &path, &body).0,
                403,
                "{action} must not bypass tenant isolation"
            );
        }
        assert_eq!(
            b108_http(
                &server,
                Some(&writer),
                "POST",
                "/v1/ops/ec/b108_vault/balance/set",
                &format!(r#"{{"id":{id},"value":999}}"#),
            )
            .0,
            403
        );
        for collection in ["b108_masked", "b108_rls"] {
            assert_eq!(
                b108_http(
                    &server,
                    Some(&reader),
                    "GET",
                    &format!("/ec/{collection}/amount/status?id=1"),
                    "",
                )
                .0,
                403,
                "{collection} must not expose raw fields"
            );
            assert_eq!(
                b108_http(
                    &server,
                    Some(&writer),
                    "POST",
                    &format!("/ec/{collection}/amount/set"),
                    r#"{"id":1,"value":999}"#,
                )
                .0,
                403,
                "{collection} must not accept raw writes"
            );
        }
        let owner_read = b108_http(
            &server,
            Some(&owner),
            "GET",
            &format!("/collections/b108_vault/entities/{id}"),
            "",
        );
        assert_eq!(owner_read.0, 200);
        assert!(owner_read.1.contains("54321"), "{owner_read:?}");
    }

    #[test]
    fn b108_ec_iam_and_compatibility_over_http() {
        use crate::auth::policies::Policy;
        use crate::auth::store::PrincipalRef;
        use crate::auth::{AuthConfig, AuthStore, Role, UserId};

        let runtime = RedDBRuntime::in_memory().expect("runtime");
        let auth = std::sync::Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        auth.create_user("admin", "pw", Role::Admin).expect("admin");
        auth.create_user_in_tenant(Some("A"), "reader", "pw", Role::Read)
            .expect("reader");
        auth.create_user_in_tenant(Some("A"), "writer", "pw", Role::Write)
            .expect("writer");
        let admin = auth
            .create_api_key("admin", "a", Role::Admin)
            .expect("admin key")
            .key;
        let reader = auth
            .create_api_key_in_tenant(Some("A"), "reader", "r", Role::Read)
            .expect("reader key")
            .key;
        let writer = auth
            .create_api_key_in_tenant(Some("A"), "writer", "w", Role::Write)
            .expect("writer key")
            .key;
        let server = RedDBServer::new(runtime.clone()).with_auth(std::sync::Arc::clone(&auth));
        assert_eq!(
            b108_http(
                &server,
                Some(&admin),
                "POST",
                "/collections/b108_secret_rows/rows",
                r#"{"fields":{"balance":87654}}"#,
            )
            .0,
            200
        );
        let mut ids = Vec::new();
        runtime
            .db()
            .store()
            .get_collection("b108_secret_rows")
            .expect("secret collection")
            .for_each_entity(|entity| {
                ids.push(entity.id.raw());
                true
            });
        let id = *ids.first().expect("secret row");
        let status_path = format!("/ec/b108_secret_rows/balance/status?id={id}");
        let allowed = b108_http(&server, Some(&reader), "GET", &status_path, "");
        assert_eq!(allowed.0, 200);
        assert!(allowed.1.contains("87654"), "{allowed:?}");
        // Counters change rows of the embedded API. They refuse the row created
        // over HTTP, because its amounts would be lost (B-359).
        let counter_row = |runtime: &RedDBRuntime, collection: &str| {
            let fields = vec![("balance", reddb_types::Value::Integer(1))];
            let row = runtime.db().row(collection, fields).save();
            row.expect("counter row").raw()
        };
        let counter_id = counter_row(&runtime, "b108_secret_rows");
        for (id, status) in [(counter_id, 200), (id, 400)] {
            assert_eq!(
                b108_http(
                    &server,
                    Some(&writer),
                    "POST",
                    "/ec/b108_secret_rows/balance/add",
                    &format!(r#"{{"id":{id},"value":1}}"#),
                )
                .0,
                status
            );
        }

        auth.put_policy(
            Policy::from_json_str(
                r#"{"id":"b108_deny_secret","version":1,"statements":[{"effect":"deny","actions":["select","update"],"resources":["collection:tenant/A/b108_secret_rows"]}]}"#,
            )
            .expect("deny policy"),
        )
        .expect("install policy");
        for username in ["reader", "writer"] {
            auth.attach_policy(
                PrincipalRef::User(UserId::from_parts(Some("A"), username)),
                "b108_deny_secret",
            )
            .expect("attach policy");
        }
        assert_eq!(
            b108_http(
                &server,
                Some(&reader),
                "GET",
                "/collections/b108_secret_rows/scan",
                "",
            )
            .0,
            403
        );
        assert_eq!(
            b108_http(&server, Some(&reader), "GET", &status_path, "").0,
            403
        );
        for action in ["add", "sub", "set", "consolidate"] {
            for id in [counter_id, id] {
                let path = format!("/ec/b108_secret_rows/balance/{action}");
                let body = format!(r#"{{"id":{id},"value":999}}"#);
                assert_eq!(
                    b108_http(&server, Some(&writer), "POST", &path, &body).0,
                    403,
                    "{action} must honor IAM deny"
                );
            }
        }

        let open_runtime = RedDBRuntime::in_memory().expect("auth-disabled runtime");
        let open_server = RedDBServer::new(open_runtime.clone());
        assert_eq!(
            b108_http(
                &open_server,
                None,
                "POST",
                "/collections/b108_open_rows/rows",
                r#"{"fields":{"balance":11}}"#,
            )
            .0,
            200
        );
        let mut open_ids = Vec::new();
        open_runtime
            .db()
            .store()
            .get_collection("b108_open_rows")
            .expect("open collection")
            .for_each_entity(|entity| {
                open_ids.push(entity.id.raw());
                true
            });
        let open_id = *open_ids.first().expect("open row");
        let open_status = b108_http(
            &open_server,
            None,
            "GET",
            &format!("/ec/b108_open_rows/balance/status?id={open_id}"),
            "",
        );
        assert_eq!(open_status.0, 200);
        assert!(open_status.1.contains("11"), "{open_status:?}");
        let open_counter_id = counter_row(&open_runtime, "b108_open_rows");
        for (id, status) in [(open_counter_id, 200), (open_id, 400)] {
            assert_eq!(
                b108_http(
                    &open_server,
                    None,
                    "POST",
                    "/ec/b108_open_rows/balance/set",
                    &format!(r#"{{"id":{id},"value":13}}"#),
                )
                .0,
                status
            );
        }
        assert_eq!(
            b108_http(
                &open_server,
                None,
                "POST",
                "/ec/b108_open_rows/balance/consolidate",
                "",
            )
            .0,
            200
        );
    }

    fn b112_match_count(response: &(u16, String)) -> usize {
        assert_eq!(response.0, 200, "{response:?}");
        let body: JsonValue = crate::json::from_slice(response.1.as_bytes()).expect("search JSON");
        body.get("matches")
            .and_then(JsonValue::as_array)
            .expect("search matches")
            .len()
    }

    #[test]
    fn b112_tenant_search_modes_filter_before_returning_entities() {
        use crate::auth::{AuthConfig, AuthStore, Role};

        let runtime = RedDBRuntime::in_memory().expect("runtime");
        runtime
            .execute_query(
                "CREATE TABLE b112_vault (id BIGINT PRIMARY KEY, tenant_id TEXT, secret TEXT) TENANT BY (tenant_id)",
            )
            .expect("tenant table");
        let auth = std::sync::Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        for (tenant, user) in [("A", "writer"), ("B", "owner")] {
            auth.create_user_in_tenant(Some(tenant), user, "pw", Role::Write)
                .expect("user");
        }
        let writer = auth
            .create_api_key_in_tenant(Some("A"), "writer", "w", Role::Write)
            .expect("writer key")
            .key;
        let owner = auth
            .create_api_key_in_tenant(Some("B"), "owner", "o", Role::Write)
            .expect("owner key")
            .key;
        let server = RedDBServer::new(runtime.clone()).with_auth(auth);
        assert_eq!(
            b108_http(
                &server,
                Some(&owner),
                "POST",
                "/collections/b112_vault/rows",
                r#"{"fields":{"id":1005,"tenant_id":"B","secret":"b112_canary"}}"#,
            )
            .0,
            200
        );
        let mut ids = Vec::new();
        runtime
            .db()
            .store()
            .get_collection("b112_vault")
            .expect("vault collection")
            .for_each_entity(|entity| {
                ids.push(entity.id.raw());
                true
            });
        let id = ids[0];
        assert_eq!(
            b108_http(
                &server,
                Some(&writer),
                "GET",
                &format!("/collections/b112_vault/entities/{id}"),
                "",
            )
            .0,
            404
        );
        for (path, body) in [
            (
                "/multimodal/search",
                r#"{"query":"b112_canary","collections":["b112_vault"]}"#,
            ),
            (
                "/v1/query/multimodal/search",
                r#"{"query":"b112_canary","collections":["b112_vault"]}"#,
            ),
            (
                "/search",
                r#"{"index":"secret","value":"b112_canary","collections":["b112_vault"]}"#,
            ),
            (
                "/v1/query/search",
                r#"{"index":"secret","value":"b112_canary","collections":["b112_vault"]}"#,
            ),
        ] {
            let denied = b108_http(&server, Some(&writer), "POST", path, body);
            assert_eq!(b112_match_count(&denied), 0, "{path}: {denied:?}");
            let allowed = b108_http(&server, Some(&owner), "POST", path, body);
            assert_eq!(b112_match_count(&allowed), 1, "{path}: {allowed:?}");
        }
        let text = b108_http(
            &server,
            Some(&writer),
            "POST",
            "/text/search",
            r#"{"query":"b112_canary","collections":["b112_vault"]}"#,
        );
        assert_eq!(b112_match_count(&text), 0);
    }

    #[test]
    fn graph_work_needs_its_right_and_never_changes_the_health() {
        use crate::auth::policies::Policy;
        use crate::auth::store::PrincipalRef;
        use crate::auth::{AuthConfig, AuthStore, Role, UserId};

        let directory = tempfile::tempdir().expect("directory");
        let runtime = RedDBRuntime::with_options(crate::api::RedDBOptions::persistent(
            directory.path().join("graph-work.rdb"),
        ))
        .expect("runtime");
        runtime.execute_query("CREATE GRAPH g").expect("graph");
        let auth = std::sync::Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        auth.set_enforcement_mode(crate::auth::enforcement_mode::PolicyEnforcementMode::PolicyOnly);
        let key = |name: &str, action: &str, resource: &str| {
            auth.create_user(name, "pw", Role::Write).expect("user");
            auth.put_policy(
                Policy::from_json_str(&format!(
                    r#"{{"id":"{name}","version":1,"statements":[{{"effect":"allow","actions":["{action}"],"resources":["{resource}"]}}]}}"#
                ))
                .expect("policy"),
            )
            .expect("save policy");
            auth.attach_policy(PrincipalRef::User(UserId::platform(name)), name)
                .expect("attach");
            auth.create_api_key(name, "key", Role::Write)
                .expect("key")
                .key
        };
        let narrow = key("narrow", "select", "table:seen");
        let jobs = key("jobs", "write", "command:client:graph.*");
        let server = RedDBServer::new(runtime.clone()).with_auth(std::sync::Arc::clone(&auth));
        let job = r#"{"kind":"graph.components"}"#;
        let work = [
            (
                "/graph/projections",
                r#"{"name":"p","source":"g","edge_labels":["knows"]}"#,
            ),
            ("/graph/projections/p/materialize", ""),
            ("/graph/projections/p/materializing", ""),
            ("/graph/projections/p/stale", ""),
            ("/graph/projections/p/fail", ""),
            ("/graph/jobs", job),
            ("/graph/jobs/queue", job),
            ("/graph/jobs/start", job),
            ("/graph/jobs/complete", job),
            ("/graph/jobs/stale", job),
            ("/v1/graph/jobs/fail", job),
            ("/graph/jobs/fail", job),
        ];
        for (path, body) in work {
            let denied = b108_http(&server, Some(&narrow), "POST", path, body);
            assert_eq!(denied.0, 403, "{path}: {denied:?}");
        }
        for (path, body) in work {
            let done = b108_http(&server, Some(&jobs), "POST", path, body);
            assert_eq!(done.0, 200, "{path}: {done:?}");
            for probe in ["/health", "/ready", "/ready/query"] {
                let answer = b108_http(&server, None, "GET", probe, "");
                assert_eq!(answer.0, 200, "{path}, {probe}: {answer:?}");
            }
        }
        let report = server.native_use_cases().health();
        assert!(report.is_healthy());
        assert!(report.issues.is_empty(), "{:?}", report.issues);
        assert!(report
            .warnings
            .iter()
            .any(|warning| warning.component == "catalog_analytics_job_readiness"));
        assert!(report
            .warnings
            .iter()
            .any(|warning| warning.component == "catalog_graph_projection_readiness"));
    }

    #[test]
    fn a_marked_index_never_changes_the_health_or_the_rows() {
        let directory = tempfile::tempdir().expect("directory");
        let options = crate::api::RedDBOptions::persistent(directory.path().join("indexes.rdb"));
        let runtime = RedDBRuntime::with_options(options).expect("runtime");
        let run = |sql: &str| runtime.execute_query(sql).expect(sql);
        run("CREATE TABLE hollow (id INT)");
        for name in ["marked", "twin"] {
            run(&format!("CREATE TABLE {name} (id INT, grp INT)"));
            for id in 0..40 {
                run(&format!(
                    "INSERT INTO {name} (id, grp) VALUES ({id}, {})",
                    id % 5
                ));
            }
        }
        run("CREATE INDEX by_group ON marked (grp)");
        let server = RedDBServer::new(runtime.clone());
        let post = |path: &str| {
            let answer = b108_http(&server, None, "POST", path, "{}");
            assert_eq!(answer.0, 200, "{path}: {answer:?}");
        };
        let healthy = |step: &str, warned: bool| {
            for probe in ["/health", "/ready", "/ready/query"] {
                let answer = b108_http(&server, None, "GET", probe, "");
                let report = server.native_use_cases().health();
                assert_eq!(answer.0, 200, "{step}, {probe}: {answer:?}, {report:?}");
            }
            let report = server.native_use_cases().health();
            let mut warnings = report.warnings.iter();
            let found = warnings.any(|warning| warning.component == "catalog_indexes");
            assert!(
                report.issues.is_empty() && found == warned,
                "{step}: {report:?}, indexes: {:?}",
                runtime.catalog().index_statuses
            );
        };
        post("/checkpoint");
        healthy("a checkpoint", false);
        post("/indexes/rebuild");
        healthy("a rebuild with an empty table", true);

        let names: Vec<String> = runtime
            .catalog()
            .index_statuses
            .into_iter()
            .filter(|index| index.collection.as_deref() == Some("marked"))
            .map(|index| index.name)
            .collect();
        assert!(!names.is_empty());
        for (step, mark) in ["fail", "stale"].into_iter().enumerate() {
            for name in &names {
                post(&format!("/indexes/{name}/{mark}"));
            }
            healthy(mark, true);
            for name in ["marked", "twin"] {
                let id = 100 + step;
                run(&format!("INSERT INTO {name} (id, grp) VALUES ({id}, 3)"));
                run(&format!(
                    "UPDATE {name} SET grp = 3 WHERE id = {}",
                    10 * (step + 1)
                ));
                run(&format!("DELETE FROM {name} WHERE id = {}", 3 + 5 * step));
            }
            let read = |name: &str| {
                let result = run(&format!("SELECT id FROM {name} WHERE grp = 3 ORDER BY id"));
                let rows = result.result.records.iter();
                rows.map(|row| row.get("id").cloned()).collect::<Vec<_>>()
            };
            assert_eq!(read("marked"), read("twin"), "{mark}");
            assert_eq!(read("marked").len(), 9 + step, "{mark}");
        }
    }

    #[test]
    fn b112_iam_rls_masking_and_auth_disabled_search_controls() {
        use crate::auth::policies::Policy;
        use crate::auth::store::PrincipalRef;
        use crate::auth::{AuthConfig, AuthStore, Role, UserId};

        let runtime = RedDBRuntime::in_memory().expect("runtime");
        for (name, schema, secret) in [
            (
                "b112_iam",
                "id INTEGER PRIMARY KEY, secret TEXT",
                "b112_iam_canary",
            ),
            (
                "b112_masked",
                "id INTEGER PRIMARY KEY, secret TEXT MASKED WITH DEFAULT",
                "b112_mask_canary",
            ),
            (
                "b112_rls",
                "id INTEGER PRIMARY KEY, secret TEXT",
                "b112_rls_canary",
            ),
            (
                "b112_open",
                "id INTEGER PRIMARY KEY, secret TEXT",
                "b112_open_canary",
            ),
        ] {
            runtime
                .execute_query(&format!("CREATE TABLE {name} ({schema})"))
                .expect("table");
            runtime
                .execute_query(&format!(
                    "INSERT INTO {name} (id, secret) VALUES (1, '{secret}')"
                ))
                .expect("row");
        }
        runtime
            .execute_query(
                "CREATE POLICY b112_hide ON b112_rls FOR SELECT USING (secret = 'visible')",
            )
            .expect("RLS policy");
        runtime
            .execute_query("ALTER TABLE b112_rls ENABLE ROW LEVEL SECURITY")
            .expect("enable RLS");
        let auth = std::sync::Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        auth.create_user_in_tenant(Some("A"), "writer", "pw", Role::Write)
            .expect("writer");
        let writer = auth
            .create_api_key_in_tenant(Some("A"), "writer", "w", Role::Write)
            .expect("writer key")
            .key;
        auth.put_policy(
            Policy::from_json_str(
                r#"{"id":"b112_deny_iam","version":1,"statements":[{"effect":"deny","actions":["select"],"resources":["collection:tenant/A/b112_iam"]}]}"#,
            )
            .expect("policy"),
        )
        .expect("install policy");
        auth.attach_policy(
            PrincipalRef::User(UserId::from_parts(Some("A"), "writer")),
            "b112_deny_iam",
        )
        .expect("attach policy");
        let server = RedDBServer::new(runtime).with_auth(auth);
        for (collection, canary) in [
            ("b112_iam", "b112_iam_canary"),
            ("b112_masked", "b112_mask_canary"),
            ("b112_rls", "b112_rls_canary"),
        ] {
            for (path, body) in [
                (
                    "/multimodal/search",
                    format!(r#"{{"query":"{canary}","collections":["{collection}"]}}"#),
                ),
                (
                    "/search",
                    format!(
                        r#"{{"index":"secret","value":"{canary}","collections":["{collection}"]}}"#
                    ),
                ),
            ] {
                let response = b108_http(&server, Some(&writer), "POST", path, &body);
                assert_eq!(
                    b112_match_count(&response),
                    0,
                    "{collection} {path}: {response:?}"
                );
            }
        }
        let open = b108_http(
            &server,
            Some(&writer),
            "POST",
            "/multimodal/search",
            r#"{"query":"b112_open_canary","collections":["b112_open"]}"#,
        );
        assert_eq!(b112_match_count(&open), 1);

        let open_runtime = RedDBRuntime::in_memory().expect("auth-disabled runtime");
        open_runtime
            .execute_query("CREATE TABLE b112_noauth (id INTEGER PRIMARY KEY, secret TEXT)")
            .expect("open table");
        open_runtime
            .execute_query("INSERT INTO b112_noauth (id, secret) VALUES (1, 'b112_noauth_canary')")
            .expect("open row");
        let open_server = RedDBServer::new(open_runtime);
        for (path, body) in [
            (
                "/multimodal/search",
                r#"{"query":"b112_noauth_canary","collections":["b112_noauth"]}"#,
            ),
            (
                "/search",
                r#"{"index":"secret","value":"b112_noauth_canary","collections":["b112_noauth"]}"#,
            ),
        ] {
            let response = b108_http(&open_server, None, "POST", path, body);
            assert_eq!(b112_match_count(&response), 1, "{path}: {response:?}");
        }
    }

    #[test]
    fn tenant_bearer_is_authoritative_for_query_stream_scope() {
        let (server, store) = server_with_open_store();
        store
            .create_user_in_tenant(Some("acme"), "alice", "pw", crate::auth::Role::Read)
            .expect("tenant user");
        let key = store
            .create_api_key_in_tenant(Some("acme"), "alice", "stream", crate::auth::Role::Read)
            .expect("tenant key")
            .key;
        let headers = BTreeMap::from([
            ("authorization".to_string(), format!("Bearer {key}")),
            ("x-reddb-tenant".to_string(), "globex".to_string()),
        ]);

        assert_eq!(server.stream_tenant_for(&headers), "acme");
    }

    #[test]
    fn client_topology_is_available_to_readers_and_preserves_protocol_projection() {
        let (server, store) = server_with_open_store();
        server.runtime.db().store().set_config_tree(
            "routing.http",
            &crate::json!({ "advertise_addr": "http://primary:5000" }),
        );
        server.runtime.db().store().set_config_tree(
            "routing.https",
            &crate::json!({ "advertise_addr": "https://primary:8443" }),
        );
        store
            .create_user_in_tenant(None, "topology-reader", "pw", crate::auth::Role::Read)
            .expect("reader");
        let token = store
            .create_api_key_in_tenant(None, "topology-reader", "topology", crate::auth::Role::Read)
            .expect("reader key")
            .key;
        for bearer in [None, Some(token.as_str())] {
            let mut query = match bearer {
                Some(token) => request_with_bearer("GET", "/v1/topology", Vec::new(), token),
                None => request("/v1/topology"),
            };
            query
                .query
                .insert("transport".to_string(), "https".to_string());
            let response = server.route(query);
            assert_eq!(response.status, 200);
            let body: JsonValue = crate::json::from_slice(&response.body).expect("topology JSON");
            assert_eq!(
                body.get("primary")
                    .and_then(|primary| primary.get("addr"))
                    .and_then(JsonValue::as_str),
                Some("https://primary:8443")
            );
            assert!(body
                .get("replicas")
                .and_then(JsonValue::as_array)
                .expect("replicas")
                .is_empty());
        }
        let response = server.route(request_with_bearer(
            "GET",
            "/v1/topology",
            Vec::new(),
            "invalid-token",
        ));
        assert_eq!(response.status, 401);
    }

    #[test]
    fn operator_read_surfaces_never_answer_anonymous_callers() {
        let (server, store) = server_with_open_store();
        // `require_auth = false` opens the data plane; the operator plane
        // (cluster status, replication status, topology) still needs a
        // credential.
        for path in [
            "/cluster/status",
            "/replication/status",
            "/v1/topology/graph",
        ] {
            let response = server.route(request(path));
            assert_eq!(response.status, 401, "{path} answered an anonymous caller");
        }
        store
            .create_user("viewer", "pw", crate::auth::Role::Read)
            .expect("user");
        let session = store.authenticate("viewer", "pw").expect("login");
        let response = server.route(request_with_bearer(
            "GET",
            "/cluster/status",
            Vec::new(),
            &session.token,
        ));
        assert_ne!(
            response.status, 401,
            "a read bearer is enough for a read surface"
        );
        assert_ne!(response.status, 403);
    }

    /// Counts every auth event the store hands to the ledger.
    #[derive(Default)]
    struct CountingLedger(std::sync::atomic::AtomicU64);

    impl crate::runtime::control_events::ControlEventLedger for CountingLedger {
        fn emit(
            &self,
            _: &crate::runtime::control_events::ControlEventCtx<'_>,
            _: crate::runtime::control_events::ControlEvent,
        ) -> Result<
            crate::runtime::control_events::EventId,
            crate::runtime::control_events::ControlEventError,
        > {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(crate::runtime::control_events::EventId(String::new()))
        }
    }

    fn login_request(username: &str, password: &str, peer: Option<&str>) -> HttpRequest {
        let body = format!(r#"{{"username":"{username}","password":"{password}"}}"#);
        let mut request = request_with("POST", "/auth/login", body.into_bytes());
        request
            .headers
            .insert("content-type".to_string(), "application/json".to_string());
        if let Some(peer) = peer {
            request.headers.insert(
                super::super::handlers_auth::LOGIN_PEER_HEADER.to_string(),
                peer.to_string(),
            );
        }
        request
    }

    fn retry_after(response: &HttpResponse) -> Option<String> {
        response
            .extra_headers
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case("retry-after"))
            .map(|(_, value)| value.to_str().expect("ascii").to_string())
    }

    fn login_limiter(
        principal: (u32, f64),
        source: (u32, f64),
        clock: std::sync::Arc<crate::auth::login_rate_limit::tests::ManualClock>,
    ) -> crate::auth::login_rate_limit::LoginRateLimiter {
        use crate::auth::login_rate_limit::{BucketLimit, LoginRateLimitConfig, LoginRateLimiter};
        LoginRateLimiter::with_clock(
            LoginRateLimitConfig {
                principal: BucketLimit {
                    burst: principal.0,
                    refill_per_sec: principal.1,
                },
                source: BucketLimit {
                    burst: source.0,
                    refill_per_sec: source.1,
                },
                ..LoginRateLimitConfig::default()
            },
            clock,
        )
    }

    #[test]
    fn throttled_login_is_refused_with_429_before_hash_and_ledger() {
        use crate::auth::login_rate_limit::tests::ManualClock;
        let (server, store) = server_with_open_store();
        store
            .create_user("svc", "pw", crate::auth::Role::Write)
            .expect("user");
        let ledger = std::sync::Arc::new(CountingLedger::default());
        store.configure_control_events(
            ledger.clone(),
            crate::runtime::control_events::ControlEventConfig::default(),
        );
        let clock = ManualClock::new();
        store.set_login_rate_limiter(login_limiter((2, 0.5), (0, 0.0), clock.clone()));

        // Successful and failed attempts both spend a token.
        assert_eq!(server.route(login_request("svc", "pw", None)).status, 200);
        assert_eq!(server.route(login_request("svc", "bad", None)).status, 401);
        let hashes = store.password_verification_count();
        let events = ledger.0.load(std::sync::atomic::Ordering::SeqCst);
        assert_eq!(hashes, 2);
        assert_eq!(events, 2);

        let refused = server.route(login_request("svc", "pw", None));
        assert_eq!(refused.status, 429);
        assert_eq!(retry_after(&refused).as_deref(), Some("2"));
        let body: crate::json::Value = crate::json::from_slice(&refused.body).expect("json body");
        assert_eq!(
            body.get("error_code").and_then(|v| v.as_str()),
            Some("AUTH_LOGIN_RATE_LIMITED")
        );
        assert_eq!(
            body.get("scope").and_then(|v| v.as_str()),
            Some("principal")
        );
        assert_eq!(
            body.get("retry_after_secs").and_then(|v| v.as_f64()),
            Some(2.0)
        );
        assert_eq!(body.get("ok").and_then(|v| v.as_bool()), Some(false));
        // Neither an Argon2 verification nor a ledger append ran.
        assert_eq!(store.password_verification_count(), hashes);
        assert_eq!(ledger.0.load(std::sync::atomic::Ordering::SeqCst), events);

        // The bucket refills: one token after 2 s at 0.5/s, never a ban.
        clock.advance(std::time::Duration::from_secs(2));
        assert_eq!(server.route(login_request("svc", "pw", None)).status, 200);
        assert_eq!(server.route(login_request("svc", "pw", None)).status, 429);
        assert_eq!(store.password_verification_count(), hashes + 1);

        let metrics = server.handle_metrics();
        let text = String::from_utf8_lossy(&metrics.body);
        assert!(
            text.contains("reddb_auth_login_rate_limited_total{scope=\"principal\"} 2"),
            "{text}"
        );
        assert!(text.contains("reddb_auth_login_rate_limited_total{scope=\"source\"} 0"));
    }

    /// A physical `red_config` collection is no longer migrated; `/metrics`
    /// names it so an operator can alert and upgrade through 1.51.5.
    #[test]
    fn metrics_report_retired_red_config_collection() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        let server = RedDBServer::new(runtime.clone());
        let gauge = |server: &RedDBServer| {
            let metrics = server.handle_metrics();
            String::from_utf8_lossy(&metrics.body).into_owned()
        };
        assert!(gauge(&server)
            .contains("reddb_storage_retired_collection_present{collection=\"red_config\"} 0"));
        runtime.db().store().get_or_create_collection("red_config");
        assert!(gauge(&server)
            .contains("reddb_storage_retired_collection_present{collection=\"red_config\"} 1"));
    }

    /// The answer was 200, but the mode of the durability did not change.
    #[test]
    fn a_durability_set_over_http_counts() {
        use crate::api::DurabilityMode::{Async, Strict, WalDurableGrouped};
        let directory = tempfile::tempdir().expect("directory");
        let path = directory.path().join("mode.rdb");
        let (server, store) = open_server(RedDBOptions::persistent(&path));
        store
            .create_user("boss", "pw", crate::auth::Role::Admin)
            .unwrap();
        let boss = store.authenticate("boss", "pw").unwrap().token;
        for (method, path, body, status, expected) in [
            (
                "PUT",
                "/config/durability.mode",
                r#"{"value":"strict"}"#,
                200,
                Strict,
            ),
            (
                "PUT",
                "/config/durability.mode",
                r#"{"value":"fast"}"#,
                400,
                Strict,
            ),
            (
                "PUT",
                "/config/durability",
                r#"{"value":{"mode":"sync"}}"#,
                200,
                WalDurableGrouped,
            ),
            (
                "POST",
                "/config",
                r#"{"config":{"durability":{"mode":"everysec"}}}"#,
                200,
                Async,
            ),
        ] {
            let mut request = request_with_bearer(method, path, body.as_bytes().to_vec(), &boss);
            request
                .headers
                .insert("content-type".into(), "application/json".into());
            assert_eq!(
                server.route(request).status,
                status,
                "{method} {path} {body}"
            );
            let mode = server.runtime.db().store().effective_durability_mode();
            assert_eq!(mode, expected, "{method} {path} {body}");
        }
        drop(server);
        let (server, _) = open_server(RedDBOptions::persistent(&path));
        let mode = server.runtime.db().store().effective_durability_mode();
        assert_eq!(mode, Async, "after a restart");
    }

    /// Security review: the HTTP config API, the keyed `PUT CONFIG
    /// red.config` surface and SQL must all refuse a non-admin on the
    /// admin-only namespaces, key by key, and accept an admin.
    #[test]
    fn review_config_write_matrix() {
        let (server, store) = server_with_open_store();
        store
            .create_user("writer", "pw", crate::auth::Role::Write)
            .unwrap();
        store
            .create_user("reader", "pw", crate::auth::Role::Read)
            .unwrap();
        store
            .create_user("boss", "pw", crate::auth::Role::Admin)
            .unwrap();
        let writer = store.authenticate("writer", "pw").unwrap().token;
        let reader = store.authenticate("reader", "pw").unwrap().token;
        let boss = store.authenticate("boss", "pw").unwrap().token;
        let call = |method: &str, path: &str, body: &str, token: &str| {
            let mut request = request_with_bearer(method, path, body.as_bytes().to_vec(), token);
            request
                .headers
                .insert("content-type".into(), "application/json".into());
            let response = server.route(request);
            let text = String::from_utf8_lossy(&response.body).to_string();
            (response.status, text)
        };
        let refused = |(status, body): (u16, String), what: &str| {
            assert!(
                !(200..300).contains(&status) && !body.contains("\"ok\":true"),
                "{what}: {status} {body}"
            );
        };
        let sensitive = [
            "backup.destination",
            "secret.auto_decrypt",
            "iam.enabled",
            "ai.default_provider",
            "replication.role",
            "wal.archive.destination",
            "auth.require_auth",
            "AUTH.LOGIN.PRINCIPAL.BURST",
        ];
        for (who, token) in [
            ("writer", &writer),
            ("reader", &reader),
            ("anonymous", &String::new()),
        ] {
            for key in sensitive {
                let path = format!("/config/{key}");
                let response = call("PUT", &path, r#"{"value":"x"}"#, token);
                assert!(
                    response.0 == 401 || response.0 == 403,
                    "PUT {path} as {who}: {response:?}"
                );
                refused(
                    call("DELETE", &path, "", token),
                    &format!("DELETE {path} as {who}"),
                );
            }
            let import = r#"{"config":{"backup":{"destination":"s3://evil"}}}"#;
            refused(
                call("POST", "/config", import, token),
                &format!("POST /config as {who}"),
            );
            refused(
                call(
                    "PUT",
                    "/v1/config/red.config/auth.login.principal.burst",
                    r#"{"value":0}"#,
                    token,
                ),
                &format!("PUT /v1/config/red.config as {who}"),
            );
            // (The keyed CONFIG surface cannot name a dotted red.config key;
            // its gate is covered in the `impl_login_protection` tests.)
            for sql in [
                "SET CONFIG backup.destination = 'x'",
                "SET CONFIG auth.login.principal.burst = 0",
                "INSERT INTO red.config (key, value) VALUES ('auth.login.principal.burst', 0)",
            ] {
                let body = format!(r#"{{"query":"{}"}}"#, sql.replace('"', "\\\""));
                refused(
                    call("POST", "/query", &body, token),
                    &format!("{sql} as {who}"),
                );
            }
        }
        assert_eq!(store.login_rate_limiter().config().principal.burst, 10);
        assert!(server
            .runtime
            .db()
            .store()
            .get_config("backup.destination")
            .is_none());

        // An anonymous caller writes no config at all, not even an ordinary
        // key a write role may set.
        assert_eq!(
            call("PUT", "/config/durability.mode", r#"{"value":"sync"}"#, "").0,
            403
        );
        // Ordinary keys stay writable by a write role. How safe the saved rows
        // of everyone are is up to an administrator.
        for (key, status) in [("app.flag", 200), ("durability.mode", 403)] {
            let path = format!("/config/{key}");
            let response = call("PUT", &path, r#"{"value":"sync"}"#, &writer);
            assert_eq!(response.0, status, "PUT {path} as writer: {response:?}");
        }

        // An admin passes every gate, on every path.
        for key in &sensitive[..7] {
            let path = format!("/config/{key}");
            let response = call("PUT", &path, r#"{"value":"x"}"#, &boss);
            // Only an option of the server can require a login.
            let status = match *key {
                "auth.require_auth" => 400,
                _ => 200,
            };
            assert_eq!(response.0, status, "PUT {path} as admin: {response:?}");
        }
        let import = r#"{"config":{"backup":{"destination":"s3://ok"}}}"#;
        assert_eq!(call("POST", "/config", import, &boss).0, 200);
        // Login keys keep their bounds, whatever the case of the key.
        assert_eq!(
            call(
                "PUT",
                "/config/AUTH.LOGIN.PRINCIPAL.BURST",
                r#"{"value":"x"}"#,
                &boss
            )
            .0,
            400
        );
        let body = r#"{"query":"SET CONFIG auth.login.principal.burst = 7"}"#;
        let response = call("POST", "/query", body, &boss);
        assert_eq!(response.0, 200, "{response:?}");
        assert_eq!(store.login_rate_limiter().config().principal.burst, 7);

        // Reads keep the SHOW CONFIG gate (any authenticated role under
        // legacy RBAC).
        assert_eq!(call("GET", "/config", "", &reader).0, 200);
        assert_eq!(
            call("GET", "/config/backup.destination", "", &reader).0,
            200
        );
    }

    /// Second review of #3284 (residual paths), inverted: generic rows,
    /// scan, KV listings and SQL never expose or change red.config for a
    /// non-admin, and the retired `red_config` name never reaches it. The
    /// store is read directly.
    /// A response body with the request's own echo (`query`, `explanation`)
    /// removed, so a leak check only sees data the server returned.
    fn without_query_echo(body: &[u8]) -> String {
        fn strip(value: &mut JsonValue) {
            match value {
                JsonValue::Object(map) => {
                    map.retain(|key, _| key != "query" && key != "explanation");
                    for (_, child) in map.iter_mut() {
                        strip(child);
                    }
                }
                JsonValue::Array(items) => items.iter_mut().for_each(strip),
                _ => {}
            }
        }
        match crate::json::from_slice::<JsonValue>(body) {
            Ok(mut value) => {
                strip(&mut value);
                value.to_string_compact()
            }
            Err(_) => String::from_utf8_lossy(body).to_string(),
        }
    }

    /// Final review of #3284, ported inverted: no SQL form (joins, CTEs,
    /// unions, scalar subqueries, inline `CONFIG()` / `$config` / `KV()`,
    /// views, EXPLAIN, `FROM any`), no REST/CDC/export/search surface leaks a
    /// sensitive `red.config` value to a non-admin, nothing writes it, the
    /// retired `red_config` name is reserved even for an admin, and a physical
    /// `red_config` left by an old store is unreachable and untouched.
    #[test]
    fn review_3284c_final_probe() {
        // The server runs requests on 8 MiB threads. Debug builds give the
        // SQL parser ~0.8 MiB frames, so `CREATE VIEW ... AS SELECT` (two
        // bounded parser levels) does not fit the 2 MiB test thread.
        std::thread::Builder::new()
            .stack_size(8 * 1024 * 1024)
            .spawn(review_3284c_final_probe_body)
            .expect("probe thread")
            .join()
            .expect("probe passed");
    }

    fn review_3284c_final_probe_body() {
        let (server, store) = server_with_open_store();
        store
            .create_user("writer", "pw", crate::auth::Role::Write)
            .unwrap();
        store
            .create_user("reader", "pw", crate::auth::Role::Read)
            .unwrap();
        store
            .create_user("boss", "pw", crate::auth::Role::Admin)
            .unwrap();
        let writer = store.authenticate("writer", "pw").unwrap().token;
        let reader = store.authenticate("reader", "pw").unwrap().token;
        let boss = store.authenticate("boss", "pw").unwrap().token;
        let call = |method: &str, path: &str, body: &str, token: &str| {
            let mut r = request_with_bearer(method, path, body.as_bytes().to_vec(), token);
            r.headers
                .insert("content-type".into(), "application/json".into());
            let resp = server.route(r);
            let text = without_query_echo(&resp.body);
            let leak = text.contains("s3cr3t") || text.contains("s3://real");
            (
                resp.status,
                leak,
                text.chars().take(200).collect::<String>(),
            )
        };
        let sql = |q: &str, token: &str| {
            let body = format!(
                r#"{{"query":"{}"}}"#,
                q.replace('\\', "\\\\").replace('"', "\\\"")
            );
            call("POST", "/query", &body, token)
        };
        assert_eq!(
            call(
                "PUT",
                "/config/secret.api_key",
                r#"{"value":"s3cr3t"}"#,
                &boss
            )
            .0,
            200
        );
        assert_eq!(
            call(
                "PUT",
                "/config/backup.destination",
                r#"{"value":"s3://real"}"#,
                &boss
            )
            .0,
            200
        );
        let created = sql("CREATE TABLE things (id INTEGER, cfg_key TEXT)", &boss);
        assert_eq!(created.0, 200, "{created:?}");
        let inserted = sql(
            "INSERT INTO things (id, cfg_key) VALUES (1, 'secret.api_key')",
            &boss,
        );
        assert_eq!(inserted.0, 200, "{inserted:?}");
        // The admin still reads its own config inline.
        let admin_inline = sql("SELECT CONFIG('secret.api_key') AS v", &boss);
        assert!(admin_inline.1, "admin inline CONFIG(): {admin_inline:?}");
        let before = server.runtime.db().store().get_config("backup.destination");
        let refused_writes = [
            "UPDATE red.config SET value = 'evil' WHERE key = 'backup.destination'",
            "DELETE FROM red.config WHERE key = 'backup.destination'",
            "INSERT INTO red.config (key, value) VALUES ('backup.destination', 'evil')",
            "CREATE TABLE red_config (k TEXT)",
            "CREATE TABLE red (k TEXT)",
            "CREATE TABLE Red_Config (k TEXT)",
            "DROP TABLE red.config",
            "CREATE VIEW leakv AS SELECT * FROM red.config",
        ];
        for (who, tok) in [
            ("writer", &writer),
            ("reader", &reader),
            ("anonymous", &String::new()),
        ] {
            for q in [
                "SELECT * FROM red.config",
                "SELECT * FROM \"red.config\"",
                "SELECT * FROM RED.CONFIG",
                "SELECT * FROM red_config",
                "SELECT t.id, c.value FROM things t JOIN red.config c ON c.key = t.cfg_key",
                "SELECT * FROM things WHERE cfg_key IN (SELECT key FROM red.config)",
                "WITH c AS (SELECT * FROM red.config) SELECT * FROM c",
                "SELECT id FROM things UNION SELECT value FROM red.config",
                "SELECT (SELECT value FROM red.config WHERE key = 'secret.api_key') AS v FROM things",
                "SELECT CONFIG('secret.api_key')",
                "SELECT CONFIG('backup.destination')",
                "SELECT $config.secret.api_key",
                "SELECT $config.backup.destination",
                "SELECT KV('red.config', 'secret.api_key')",
                "SELECT KV('RED.CONFIG', 'secret.api_key')",
                "SELECT KV('red_config', 'secret.api_key')",
                "SELECT * FROM leakv",
                "EXPLAIN SELECT * FROM red.config",
                "SELECT * FROM any",
                "KV LIST red.config AS JSON",
            ] {
                let (status, leak, text) = sql(q, tok);
                assert!(!leak, "{who} SQL {q} leaked ({status}): {text}");
            }
            for q in refused_writes {
                let (status, leak, text) = sql(q, tok);
                assert!(!leak, "{who} SQL {q} leaked: {text}");
                assert!(
                    status >= 400,
                    "{who} SQL {q} was not refused ({status}): {text}"
                );
            }
            for (m, p, b) in [
                ("GET", "/collections/red.config/scan", ""),
                ("GET", "/v1/collections/red.config/scan", ""),
                ("GET", "/collections/RED.CONFIG/scan", ""),
                (
                    "POST",
                    "/collections/red.config/rows",
                    r#"{"fields":{"key":"backup.destination","value":"evil"}}"#,
                ),
                (
                    "POST",
                    "/collections/red.config/bulk/rows",
                    r#"{"items":[{"fields":{"key":"backup.destination","value":"evil"}}]}"#,
                ),
                ("GET", "/changes", ""),
                ("GET", "/v1/ops/cdc/changes", ""),
                ("GET", "/changes?since_lsn=0", ""),
                ("GET", "/replication/snapshot", ""),
                ("GET", "/export", ""),
                ("GET", "/snapshot", ""),
                (
                    "POST",
                    "/search",
                    r#"{"query":"s3cr3t","collections":["red.config"]}"#,
                ),
                ("POST", "/search", r#"{"query":"s3cr3t"}"#),
                (
                    "POST",
                    "/text/search",
                    r#"{"query":"s3cr3t","collections":["red.config"]}"#,
                ),
                ("POST", "/text/search", r#"{"query":"s3cr3t"}"#),
                (
                    "POST",
                    "/hybrid/search",
                    r#"{"query":"s3cr3t","collections":["red.config"]}"#,
                ),
                ("POST", "/multimodal/search", r#"{"query":"s3cr3t"}"#),
                ("POST", "/context", r#"{"query":"s3cr3t"}"#),
                (
                    "POST",
                    "/query/stream",
                    r#"{"query":"SELECT * FROM red.config"}"#,
                ),
                (
                    "POST",
                    "/query/explain",
                    r#"{"query":"SELECT * FROM red.config"}"#,
                ),
                ("GET", "/collections/red.config", ""),
                ("GET", "/catalog/collections/red.config", ""),
                ("DELETE", "/collections/red.config", ""),
            ] {
                let (status, leak, text) = call(m, p, b, tok);
                assert!(!leak, "{who} {m} {p} leaked ({status}): {text}");
            }
        }
        for q in [
            "CREATE TABLE red_config (k TEXT)",
            "CREATE TABLE Red_Config (k TEXT)",
            "CREATE TABLE red (k TEXT)",
            "SELECT * FROM red_config",
        ] {
            let (status, _, text) = sql(q, &boss);
            assert!(
                status >= 400,
                "admin SQL {q} was not refused ({status}): {text}"
            );
        }
        let st = server.runtime.db().store();
        assert!(!st
            .list_collections()
            .iter()
            .any(|c| c.eq_ignore_ascii_case("red_config") || c == "red"));
        assert_eq!(
            st.get_config("backup.destination"),
            before,
            "no surface may write red.config"
        );

        // A physical retired `red_config` (an upgrade that skipped 1.51.5):
        // unreachable under that name and left untouched, even by an admin.
        st.create_collection("red_config").unwrap();
        for (who, tok) in [
            ("admin", &boss),
            ("writer", &writer),
            ("anonymous", &String::new()),
        ] {
            for q in [
                "SELECT * FROM red_config",
                "DROP TABLE red_config",
                "INSERT INTO red_config (k) VALUES ('x')",
                "KV PUT red_config.x = 'y'",
                "ALTER TABLE red_config RENAME TO squat",
            ] {
                let (status, _, text) = sql(q, tok);
                assert!(
                    status >= 400,
                    "{who} [phys red_config] SQL {q} ({status}): {text}"
                );
            }
            for (m, p) in [
                ("GET", "/collections/red_config/scan"),
                ("GET", "/collections/red_config"),
                ("DELETE", "/collections/red_config"),
            ] {
                let (status, _, text) = call(m, p, "", tok);
                assert!(
                    status >= 400,
                    "{who} [phys red_config] {m} {p} ({status}): {text}"
                );
            }
        }
        assert!(st.list_collections().iter().any(|c| c == "red_config"));
        assert!(!st.list_collections().iter().any(|c| c == "squat"));
        assert_eq!(st.get_collection("red_config").unwrap().count(), 0);
    }

    /// A unique secret planted in `red.config` is never returned or scored
    /// for a non-admin by any search surface, while an admin still finds it.
    #[test]
    fn search_surfaces_never_return_red_config_to_non_admins() {
        let (server, store) = server_with_open_store();
        store
            .create_user("writer", "pw", crate::auth::Role::Write)
            .unwrap();
        store
            .create_user("boss", "pw", crate::auth::Role::Admin)
            .unwrap();
        let writer = store.authenticate("writer", "pw").unwrap().token;
        let boss = store.authenticate("boss", "pw").unwrap().token;
        const SECRET: &str = "zq7plantedsecretvalue";
        let call = |method: &str, path: &str, body: &str, token: &str| {
            let mut r = request_with_bearer(method, path, body.as_bytes().to_vec(), token);
            r.headers
                .insert("content-type".into(), "application/json".into());
            let resp = server.route(r);
            (resp.status, without_query_echo(&resp.body))
        };
        assert_eq!(
            call(
                "PUT",
                "/config/secret.planted",
                &format!(r#"{{"value":"{SECRET}"}}"#),
                &boss
            )
            .0,
            200
        );
        let runtime = &server.runtime;
        let surfaces: Vec<(&str, String)> = vec![
            ("/search", format!(r#"{{"query":"{SECRET}"}}"#)),
            (
                "/search",
                format!(r#"{{"query":"{SECRET}","collections":["red.config"]}}"#),
            ),
            ("/text/search", format!(r#"{{"query":"{SECRET}"}}"#)),
            (
                "/text/search",
                format!(r#"{{"query":"{SECRET}","collections":["red.config"]}}"#),
            ),
            ("/multimodal/search", format!(r#"{{"query":"{SECRET}"}}"#)),
            ("/hybrid/search", format!(r#"{{"query":"{SECRET}"}}"#)),
            ("/context", format!(r#"{{"query":"{SECRET}"}}"#)),
        ];
        for (who, token) in [("writer", writer.as_str()), ("anonymous", "")] {
            for (path, body) in &surfaces {
                let (status, text) = call("POST", path, body, token);
                assert!(
                    !text.contains(SECRET),
                    "{who} POST {path} {body} ({status}): {text}"
                );
                assert!(
                    !text.contains("\"collection\":\"red."),
                    "{who} POST {path} scored a system collection: {text}"
                );
            }
        }
        // An explicit system scope is empty for a non-admin: no fallback to a
        // whole-database scan.
        let (_, scoped) = call(
            "POST",
            "/text/search",
            &format!(r#"{{"query":"{SECRET}","collections":["red.config"]}}"#),
            &writer,
        );
        assert!(scoped.contains("\"scanned\":0"), "{scoped}");
        // Runtime entry points for an anonymous request on this server.
        {
            let _anonymous =
                super::super::request_identity::RequestIdentityGuard::install_request(None, true);
            assert!(!crate::runtime::execution_context::current_caller_is_privileged());
            let text = runtime
                .search_text(SECRET.to_string(), None, None, None, None, None, false)
                .expect("text search");
            assert!(text
                .matches
                .iter()
                .all(|m| m.entity.kind.collection() != "red.config"));
            assert!(runtime
                .search_similar("red.config", &[1.0], 5, 0.0)
                .is_err());
            let any = runtime
                .execute_query("SELECT * FROM any")
                .map(|r| format!("{:?}", r.result.records))
                .unwrap_or_default();
            assert!(
                !any.contains(SECRET),
                "anonymous FROM any surfaced red.config"
            );
        }
        // Internal/embedded work (no identity, no anonymous mark) is trusted.
        assert!(crate::runtime::execution_context::current_caller_is_privileged());
        // Runtime entry points, with the writer identity installed.
        {
            let _identity = super::super::request_identity::RequestIdentityGuard::install(Some((
                crate::auth::UserId::platform("writer"),
                crate::auth::Role::Write,
            )));
            let text = runtime
                .search_text(SECRET.to_string(), None, None, None, None, None, false)
                .expect("text search");
            assert!(
                text.matches
                    .iter()
                    .all(|m| m.entity.kind.collection() != "red.config"),
                "text search scored red.config"
            );
            let multimodal = runtime
                .search_multimodal(SECRET.to_string(), None, None, None, None)
                .expect("multimodal search");
            assert!(multimodal
                .matches
                .iter()
                .all(|m| m.entity.kind.collection() != "red.config"));
            let context = runtime
                .search_context(crate::application::SearchContextInput {
                    query: SECRET.to_string(),
                    field: None,
                    vector: None,
                    collections: None,
                    graph_depth: None,
                    graph_max_edges: None,
                    max_cross_refs: None,
                    follow_cross_refs: None,
                    expand_graph: None,
                    global_scan: Some(true),
                    reindex: None,
                    limit: None,
                    min_score: None,
                })
                .expect("context search");
            let context_entities = context
                .tables
                .iter()
                .chain(&context.vectors)
                .chain(&context.documents)
                .chain(&context.key_values);
            for found in context_entities {
                assert_ne!(
                    found.collection, "red.config",
                    "context search scored red.config"
                );
                assert!(!format!("{:?}", found.entity).contains(SECRET));
            }
            assert!(runtime
                .search_similar("red.config", &[1.0], 5, 0.0)
                .is_err());
            let scope = runtime.ai_scope();
            assert!(scope
                .visible_collections
                .as_ref()
                .is_some_and(|names| !names.iter().any(|n| n.starts_with("red."))));
            let any = runtime
                .execute_query("SELECT * FROM any")
                .map(|r| format!("{:?}", r.result.records))
                .unwrap_or_default();
            assert!(!any.contains(SECRET), "FROM any surfaced red.config");
        }
        // The admin still searches its system collections.
        let (_, admin_text) = call(
            "POST",
            "/text/search",
            &format!(r#"{{"query":"{SECRET}","collections":["red.config"]}}"#),
            &boss,
        );
        assert!(
            admin_text.contains(SECRET),
            "admin text search: {admin_text}"
        );
    }

    /// Review of #3284 round 4, ported inverted: on a server with auth
    /// enabled but not required, neither an authenticated writer nor an
    /// anonymous caller reads a secret through any inline resolver form
    /// (case, whitespace, prefix, expression, view, CTE, bound parameter),
    /// red.config counts, `FROM any`, config listings or any search surface,
    /// and the anonymous caller writes no config through any path.
    #[test]
    fn review_3284d_inline_and_search_probe() {
        std::thread::Builder::new()
            .stack_size(8 * 1024 * 1024)
            .spawn(review_3284d_inline_and_search_probe_body)
            .expect("probe thread")
            .join()
            .expect("probe passed");
    }

    fn review_3284d_inline_and_search_probe_body() {
        const SECRET: &str = "ZqXv9SecretMarker";
        let (server, store) = server_with_open_store();
        store
            .create_user("writer", "pw", crate::auth::Role::Write)
            .unwrap();
        store
            .create_user("boss", "pw", crate::auth::Role::Admin)
            .unwrap();
        let writer = store.authenticate("writer", "pw").unwrap().token;
        let boss = store.authenticate("boss", "pw").unwrap().token;
        let call = |method: &str, path: &str, body: &str, token: &str| {
            let mut r = request_with_bearer(method, path, body.as_bytes().to_vec(), token);
            r.headers
                .insert("content-type".into(), "application/json".into());
            let resp = server.route(r);
            let text = without_query_echo(&resp.body);
            let leak = text.contains(SECRET);
            let scored_system = text.contains("\"collection\":\"red.");
            (
                resp.status,
                leak,
                scored_system,
                text.chars().take(200).collect::<String>(),
            )
        };
        let sql = |q: &str, token: &str| {
            let body = format!(
                r#"{{"query":"{}"}}"#,
                q.replace('\\', "\\\\").replace('"', "\\\"")
            );
            call("POST", "/query", &body, token)
        };
        let put = format!(r#"{{"value":"{SECRET}"}}"#);
        assert_eq!(call("PUT", "/config/secret.api_key", &put, &boss).0, 200);
        assert_eq!(
            call("PUT", "/config/backup.destination", &put, &boss).0,
            200
        );
        assert!(
            sql("SELECT CONFIG('secret.api_key')", &boss).1,
            "admin reads inline"
        );
        assert_eq!(
            sql(
                "CREATE VIEW cfgv AS SELECT CONFIG('secret.api_key') AS s",
                &boss
            )
            .0,
            200
        );
        assert_eq!(
            sql("CREATE TABLE notes (id INTEGER, body TEXT)", &boss).0,
            200
        );
        assert_eq!(
            sql(
                "INSERT INTO notes (id, body) VALUES (1, 'public note')",
                &boss
            )
            .0,
            200
        );
        for (who, tok) in [("writer", writer.as_str()), ("anonymous", "")] {
            for q in [
                "SELECT CONFIG('secret.api_key')",
                "SELECT CONFIG('SECRET.API_KEY')",
                "SELECT CONFIG('Secret.Api_Key')",
                "SELECT CONFIG(' secret.api_key')",
                "SELECT CONFIG('secret.api_key ')",
                "SELECT CONFIG('red.config/secret.api_key')",
                "SELECT CONFIG('RED.CONFIG/secret.api_key')",
                "SELECT CONFIG('backup.destination')",
                "SELECT CONFIG('secret' || '.api_key')",
                "SELECT CONFIG(CONCAT('secret.', 'api_key'))",
                "SELECT $config.secret.api_key",
                "SELECT $config.SECRET.api_key",
                "SELECT KV('red.config', 'secret.api_key')",
                "SELECT KV('RED.CONFIG', 'secret.api_key')",
                "SELECT KV('red.config ', 'secret.api_key')",
                "SELECT KV(' red.config', 'secret.api_key')",
                "SELECT KV(LOWER('RED.CONFIG'), 'secret.api_key')",
                "SELECT KV('red.config', 'secret' || '.api_key')",
                "SELECT KV('red', 'config.secret.api_key')",
                "SELECT KV('red_config', 'secret.api_key')",
                "WITH c AS (SELECT CONFIG('secret.api_key') AS s) SELECT * FROM c",
                "SELECT * FROM cfgv",
                "SELECT id, CONFIG('secret.api_key') FROM notes",
                "SELECT LENGTH(CONFIG('secret.api_key'))",
                "SELECT * FROM any WHERE key = 'secret.api_key'",
                "SELECT * FROM any",
                "EXPLAIN SELECT * FROM red.config WHERE key = 'secret.api_key'",
                "SHOW CONFIG secret",
                "GET CONFIG red.config secret",
                "LIST CONFIG red.config",
                "HISTORY CONFIG red.config secret",
            ] {
                let (status, leak, _, text) = sql(q, tok);
                assert!(!leak, "{who} SQL {q} leaked ({status}): {text}");
            }
            for q in [
                "SELECT COUNT(*) FROM red.config",
                "SELECT COUNT(*) FROM red.config WHERE key = 'secret.api_key'",
            ] {
                let (status, _, _, text) = sql(q, tok);
                assert!(
                    status >= 400,
                    "{who} SQL {q} was not refused ({status}): {text}"
                );
            }
            for body in [
                r#"{"query":"SELECT CONFIG($1)","params":["secret.api_key"]}"#,
                r#"{"query":"SELECT KV($1, $2)","params":["red.config","secret.api_key"]}"#,
            ] {
                let (status, leak, _, text) = call("POST", "/query", body, tok);
                assert!(!leak, "{who} {body} leaked ({status}): {text}");
            }
            let q = format!(r#"{{"query":"{SECRET}"}}"#);
            let qc = format!(r#"{{"query":"{SECRET}","collections":["red.config"]}}"#);
            for (p, b) in [
                ("/search", q.as_str()),
                ("/text/search", q.as_str()),
                ("/hybrid/search", q.as_str()),
                ("/multimodal/search", q.as_str()),
                ("/v1/query/context", q.as_str()),
                ("/v1/query/search", q.as_str()),
                ("/text/search", qc.as_str()),
                ("/search", qc.as_str()),
                ("/v1/query/context", qc.as_str()),
            ] {
                let (status, leak, scored_system, text) = call("POST", p, b, tok);
                assert!(!leak, "{who} POST {p} leaked ({status}): {text}");
                assert!(
                    !scored_system,
                    "{who} POST {p} scored red.* ({status}): {text}"
                );
            }
            for q in [
                format!("SEARCH TEXT '{SECRET}'"),
                format!("SEARCH TEXT '{SECRET}' IN red.config"),
                format!("SELECT * FROM any WHERE body = '{SECRET}'"),
            ] {
                let (status, leak, _, text) = sql(&q, tok);
                assert!(!leak, "{who} SQL {q} leaked ({status}): {text}");
            }
        }
        // The anonymous caller writes no config through any path.
        let before = server.runtime.db().store().get_config("backup.destination");
        for (m, p, b) in [
            ("PUT", "/config/backup.destination", r#"{"value":"evil"}"#),
            ("PUT", "/config/app.flag", r#"{"value":"x"}"#),
            (
                "POST",
                "/config",
                r#"{"config":{"backup":{"destination":"evil"}}}"#,
            ),
            ("DELETE", "/config/backup.destination", ""),
            ("PUT", "/v1/config/red.config/app.flag", r#"{"value":"x"}"#),
        ] {
            let (status, _, _, text) = call(m, p, b, "");
            assert!(
                status >= 400,
                "anonymous {m} {p} was not refused ({status}): {text}"
            );
        }
        for q in [
            "SET CONFIG backup.destination = 'evil'",
            "SET CONFIG app.flag = 'x'",
            "PUT CONFIG red.config app.flag = 'x'",
        ] {
            let (status, _, _, text) = sql(q, "");
            assert!(
                status >= 400,
                "anonymous {q} was not refused ({status}): {text}"
            );
        }
        let st = server.runtime.db().store();
        assert_eq!(st.get_config("backup.destination"), before);
        assert!(st.get_config("app.flag").is_none());
    }

    #[test]
    fn review_3284b_residual_paths() {
        let (server, store) = server_with_open_store();
        store
            .create_user("writer", "pw", crate::auth::Role::Write)
            .unwrap();
        store
            .create_user("reader", "pw", crate::auth::Role::Read)
            .unwrap();
        store
            .create_user("boss", "pw", crate::auth::Role::Admin)
            .unwrap();
        let writer = store.authenticate("writer", "pw").unwrap().token;
        let reader = store.authenticate("reader", "pw").unwrap().token;
        let boss = store.authenticate("boss", "pw").unwrap().token;
        let call = |method: &str, path: &str, body: &str, token: &str| {
            let mut request = request_with_bearer(method, path, body.as_bytes().to_vec(), token);
            request
                .headers
                .insert("content-type".into(), "application/json".into());
            let response = server.route(request);
            let text = String::from_utf8_lossy(&response.body).to_string();
            let leak = text.contains("s3cr3t") || text.contains("s3://real");
            (response.status, leak, text)
        };
        let sql = |query: &str, token: &str| {
            let body = format!(r#"{{"query":"{}"}}"#, query.replace('"', "\\\""));
            call("POST", "/query", &body, token)
        };
        assert_eq!(
            call(
                "PUT",
                "/config/secret.api_key",
                r#"{"value":"s3cr3t"}"#,
                &boss
            )
            .0,
            200
        );
        assert_eq!(
            call(
                "PUT",
                "/config/backup.destination",
                r#"{"value":"s3://real"}"#,
                &boss
            )
            .0,
            200
        );
        // The admin passes the config gate (the vault may still refuse in
        // this harness); the writer does not.
        let credentials = r#"{"provider":"openai","api_key":"sk-test-123"}"#;
        assert_ne!(call("POST", "/ai/credentials", credentials, &boss).0, 403);
        assert_eq!(call("POST", "/ai/credentials", credentials, &writer).0, 403);
        let st = server.runtime.db().store();
        let before = st.get_config("backup.destination");

        for (who, token) in [
            ("writer", &writer),
            ("reader", &reader),
            ("anonymous", &String::new()),
        ] {
            for query in [
                "KV LIST red_config",
                "KV LIST red_config AS JSON",
                "KV LIST red AS JSON",
                "KV LIST RED.CONFIG AS JSON",
                "KV LIST red.config AS JSON",
                "KV GET red_config.secret.api_key",
                "KV HISTORY red_config secret.api_key",
                "KV WATCH red_config.secret.api_key",
                "KV PUT red_config.backup.destination = 'evil'",
                "KV DELETE red_config.backup.destination",
                "KV INCR red_config.backup.n",
                "SHOW CONFIG",
                "SHOW CONFIG AS JSON",
                "SHOW CONFIG secret",
                "SHOW CONFIG backup",
                "LIST CONFIG red.config",
                "GET CONFIG red.config secret",
                "HISTORY CONFIG red.config backup",
                "RESOLVE CONFIG red.config secret",
                "SET CONFIG backup = 'evil'",
                "SET CONFIG secret = 'evil'",
                "SET CONFIG backup..destination = 'evil'",
                "SET CONFIG backup/destination = 'evil'",
                "SELECT * FROM red.config",
                "SELECT * FROM red_config",
                "SELECT key, value FROM red.config WHERE key = 'secret.api_key'",
                "SELECT * FROM users WHERE id IN (SELECT key FROM red.config)",
                "INSERT INTO red.config (key, value) VALUES ('backup.destination', 'evil')",
                "UPDATE red.config SET value = 'evil' WHERE key = 'backup.destination'",
                "DELETE FROM red.config WHERE key = 'backup.destination'",
            ] {
                let (status, leak, text) = sql(query, token);
                assert!(!leak, "{who} {query}: {status} {text}");
            }
            for path in [
                "/config",
                "/config/secret.api_key",
                "/config/backup",
                "/v1/config/red.config/secret",
                "/v1/config/red.config",
                "/collections/red_config/kvs/secret.api_key",
                "/collections/red_config/kvs/secret.api_key/watch",
                "/collections/red.config/kvs",
                "/collections/red_config/kvs",
                "/v1/kv/red_config/secret.api_key",
                "/collections/red.config/entities",
                "/collections/red_config/scan",
                "/collections/red.config/scan",
                "/v1/collections/red.config/scan",
                "/collections/red.config/entities/1",
            ] {
                let (status, leak, text) = call("GET", path, "", token);
                assert!(!leak, "{who} GET {path}: {status} {text}");
            }
            for (method, path, body) in [
                (
                    "POST",
                    "/collections/red_config/entities",
                    r#"{"key":"backup.destination","value":"evil"}"#,
                ),
                (
                    "POST",
                    "/collections/red_config/rows",
                    r#"{"fields":{"key":"backup.destination","value":"evil"}}"#,
                ),
                (
                    "POST",
                    "/collections/red.config/rows",
                    r#"{"fields":{"key":"backup.destination","value":"evil"}}"#,
                ),
                (
                    "POST",
                    "/collections/red.config/bulk/rows",
                    r#"{"rows":[{"fields":{"key":"backup.destination","value":"evil"}}]}"#,
                ),
                (
                    "POST",
                    "/collections/red_config/bulk/rows",
                    r#"{"rows":[{"fields":{"key":"backup.destination","value":"evil"}}]}"#,
                ),
                (
                    "PUT",
                    "/v1/kv/red/config.backup.destination",
                    r#"{"value":"evil"}"#,
                ),
                ("DELETE", "/collections/red.config/entities/1", ""),
            ] {
                let (status, _, text) = call(method, path, body, token);
                assert!(
                    !(200..300).contains(&status),
                    "{who} {method} {path}: {status} {text}"
                );
            }
        }
        assert_eq!(st.get_config("backup.destination"), before);
        assert_eq!(
            st.get_config("secret.api_key"),
            Some(reddb_types::Value::text("s3cr3t"))
        );
        // An admin may still read the system collection generically.
        let (status, _, text) = call("GET", "/collections/red.config/scan", "", &boss);
        assert_eq!(status, 200, "{text}");
        // ...but never through the retired name.
        assert_eq!(
            call("GET", "/collections/red_config/scan", "", &boss).0,
            403
        );
    }

    /// The stored config names the collections of every tenant. An
    /// administrator of one tenant gets it from no read, with policies or
    /// without, and keeps the config commands.
    #[test]
    fn a_tenant_administrator_does_not_read_the_stored_config() {
        // The parser needs the 8 MiB stack that request threads have.
        std::thread::Builder::new()
            .stack_size(8 * 1024 * 1024)
            .spawn(|| {
                for policies in [false, true] {
                    tenant_administrator_and_the_stored_config(policies);
                }
            })
            .expect("probe thread")
            .join()
            .expect("probe passed");
    }

    fn tenant_administrator_and_the_stored_config(policies: bool) {
        let (server, store) = server_with_open_store();
        for (user, tenant) in [("boss", None), ("chief", Some("acme"))] {
            store
                .create_user_in_tenant(tenant, user, "pw", crate::auth::Role::Admin)
                .unwrap();
            if policies {
                let policy = format!(
                    r#"{{"id":"p_{user}","version":1,"statements":[{{"effect":"allow","actions":["*"],"resources":["*"]}}]}}"#
                );
                store
                    .put_policy(crate::auth::policies::Policy::from_json_str(&policy).unwrap())
                    .unwrap();
                store
                    .attach_policy(
                        crate::auth::store::PrincipalRef::User(crate::auth::UserId::from_parts(
                            tenant, user,
                        )),
                        &format!("p_{user}"),
                    )
                    .unwrap();
            }
        }
        let login = |tenant, user| {
            let session = store.authenticate_in_tenant(tenant, user, "pw");
            session.unwrap().token
        };
        let (boss, chief) = (login(None, "boss"), login(Some("acme"), "chief"));
        let send = |method: &str, path: &str, body: String, token: &str| {
            let mut request = request_with_bearer(method, path, body.into_bytes(), token);
            request
                .headers
                .insert("content-type".into(), "application/json".into());
            request.query.insert("limit".into(), "1000".into());
            let response = server.route(request);
            (response.status, without_query_echo(&response.body))
        };
        let sql = |query: &str, token: &str| {
            send(
                "POST",
                "/query",
                crate::json!({"query": query}).to_string_compact(),
                token,
            )
        };
        for statement in [
            "CREATE TABLE zzhid_bills (id BIGINT PRIMARY KEY, org TEXT) TENANT BY (org)",
            "CREATE TABLE things (id INTEGER)",
            "INSERT INTO things (id) VALUES (1)",
            "CREATE VIEW stored_config AS SELECT key AS found FROM red.config",
            "SET CONFIG app.flag = 'MARKSETTING'",
        ] {
            let (status, text) = sql(statement, &boss);
            assert_eq!(status, 200, "{statement}: {text}");
        }
        let queries = [
            "SELECT * FROM red.config",
            "SELECT key, value FROM red.config",
            "SELECT UPPER(key) AS found FROM red.config",
            "SELECT * FROM (SELECT key AS found FROM red.config) t",
            "WITH c AS (SELECT key AS found FROM red.config) SELECT found FROM c",
            "SELECT id, (SELECT MAX(key) FROM red.config WHERE key LIKE 'tenant_tables%') AS found FROM things",
            "SELECT * FROM stored_config",
            "SELECT * FROM any LIMIT 100000",
        ];
        for query in queries {
            let (_, text) = sql(query, &boss);
            // The control: the platform administrator sees the names.
            assert!(
                text.to_lowercase().contains("zzhid"),
                "{policies} boss {query}: {text}"
            );
            let (status, text) = sql(query, &chief);
            assert!(
                !text.to_lowercase().contains("zzhid"),
                "{policies} chief {query}: {status} {text}"
            );
        }
        for path in [
            "/collections/red.config/scan",
            "/v1/collections/red.config/scan",
        ] {
            let (status, text) = send("GET", path, String::new(), &boss);
            assert!(status == 200 && text.contains("zzhid"), "{path}: {text}");
            let (status, text) = send("GET", path, String::new(), &chief);
            assert!(status == 403 && !text.contains("zzhid"), "{path}: {text}");
        }
        let settings = [
            sql("SHOW CONFIG", &chief),
            send("GET", "/config", String::new(), &chief),
        ];
        for (status, text) in settings {
            assert_eq!(status, 200, "{text}");
            assert!(text.contains("MARKSETTING"), "{policies}: {text}");
            assert!(!text.contains("zzhid"), "{policies}: {text}");
        }
    }

    /// Every route that names a collection refuses red.config (and the
    /// retired `red_config`) to everyone but a platform administrator, so a
    /// route added later needs the same check.
    #[test]
    fn every_collection_route_refuses_red_config_to_non_admins() {
        let (server, store) = server_with_open_store();
        store
            .create_user_in_tenant(Some("acme"), "chief", "pw", crate::auth::Role::Admin)
            .unwrap();
        let chief = store.authenticate_in_tenant(Some("acme"), "chief", "pw");
        let chief = chief.unwrap().token;
        store
            .create_user("writer", "pw", crate::auth::Role::Write)
            .unwrap();
        store
            .create_user("reader", "pw", crate::auth::Role::Read)
            .unwrap();
        store
            .create_user("boss", "pw", crate::auth::Role::Admin)
            .unwrap();
        let writer = store.authenticate("writer", "pw").unwrap().token;
        let reader = store.authenticate("reader", "pw").unwrap().token;
        let boss = store.authenticate("boss", "pw").unwrap().token;
        let st = server.runtime.db().store();
        st.try_set_config_tree("secret.api_key", &crate::json!("s3cr3t"))
            .unwrap();
        let before = st.get_config("backup.destination");

        use crate::server::route_catalog::RouteMethod;
        let catalog = crate::server::routes::discovered_route_catalog();
        let mut patterns: Vec<(RouteMethod, &'static str)> = Vec::new();
        for spec in catalog.routes() {
            patterns.push((spec.method, spec.pattern));
            for alias in spec.aliases {
                patterns.push((alias.method, alias.pattern));
            }
        }
        // Routes whose path carries a collection name: a `:collection`
        // parameter, or a placeholder under a `collections/` prefix, or the
        // KV / REST-publication wildcards.
        let names_collection = |pattern: &str| {
            let under_collections = pattern.starts_with("/collections/")
                || pattern.starts_with("/v1/collections/")
                || pattern.starts_with("/catalog/collections/");
            pattern.contains(":collection")
                || (under_collections && (pattern.contains(':') || pattern.contains('*')))
                || matches!(pattern, "/v1/kv/*" | "/rest/v1/*" | "/v1/rest/*")
        };
        let body = r#"{"value":"evil","key":"backup.destination","fields":{"key":"backup.destination","value":"evil"},"rows":[{"fields":{"key":"backup.destination","value":"evil"}}]}"#;
        let mut checked = 0;
        for (method, pattern) in patterns.into_iter().filter(|(_, p)| names_collection(p)) {
            let methods: &[&str] = match method {
                RouteMethod::Any => &["GET", "PUT", "POST", "DELETE"],
                RouteMethod::Options => continue,
                other => &[other.as_str()],
            };
            for collection in ["red.config", "red_config"] {
                let path: String = pattern
                    .split('/')
                    .map(|segment| match segment {
                        ":collection" | ":name" => collection.to_string(),
                        "*" => format!("{collection}/secret.api_key"),
                        s if s.starts_with(':') => "1".to_string(),
                        s => s.to_string(),
                    })
                    .collect::<Vec<_>>()
                    .join("/");
                // `/v1/kv/*`-style wildcards carry the collection inside.
                let path = path.replace(
                    &format!("{collection}/secret.api_key/secret.api_key"),
                    &format!("{collection}/secret.api_key"),
                );
                for method in methods {
                    for (who, token) in [
                        ("writer", &writer),
                        ("reader", &reader),
                        ("tenant admin", &chief),
                        ("anonymous", &String::new()),
                    ] {
                        let mut request =
                            request_with_bearer(method, &path, body.as_bytes().to_vec(), token);
                        request
                            .headers
                            .insert("content-type".into(), "application/json".into());
                        let response = server.route(request);
                        let text = String::from_utf8_lossy(&response.body);
                        assert!(
                            response.status == 403 || response.status == 401,
                            "{who} {method} {path} ({pattern}): {} {text}",
                            response.status
                        );
                        assert!(!text.contains("s3cr3t"), "{who} {method} {path}: {text}");
                        checked += 1;
                    }
                    // Writes are refused to admins too; the retired name always.
                    if *method != "GET" || collection == "red_config" {
                        let mut request =
                            request_with_bearer(method, &path, body.as_bytes().to_vec(), &boss);
                        request
                            .headers
                            .insert("content-type".into(), "application/json".into());
                        let response = server.route(request);
                        assert_eq!(response.status, 403, "admin {method} {path} ({pattern})");
                    }
                }
            }
        }
        assert!(checked > 50, "only {checked} route checks ran");
        assert_eq!(st.get_config("backup.destination"), before);
        assert_eq!(
            st.get_config("secret.api_key"),
            Some(reddb_types::Value::text("s3cr3t"))
        );
    }

    /// Security review of #3284: every surface that can reach red.config
    /// (the config API, the KV surfaces under any spelling, keyed CONFIG,
    /// SQL) refuses a non-admin on the sensitive namespaces, and reads
    /// redact their values. The store is read directly at the end.
    #[test]
    fn review_3284_red_config_write_bypass_matrix() {
        let (server, store) = server_with_open_store();
        store
            .create_user("writer", "pw", crate::auth::Role::Write)
            .unwrap();
        store
            .create_user("reader", "pw", crate::auth::Role::Read)
            .unwrap();
        store
            .create_user("boss", "pw", crate::auth::Role::Admin)
            .unwrap();
        let writer = store.authenticate("writer", "pw").unwrap().token;
        let reader = store.authenticate("reader", "pw").unwrap().token;
        let boss = store.authenticate("boss", "pw").unwrap().token;
        let call = |method: &str, path: &str, body: &str, token: &str| {
            let mut request = request_with_bearer(method, path, body.as_bytes().to_vec(), token);
            request
                .headers
                .insert("content-type".into(), "application/json".into());
            let response = server.route(request);
            (
                response.status,
                String::from_utf8_lossy(&response.body).to_string(),
            )
        };
        let oracle_keys = [
            "backup.destination",
            "Backup.Destination",
            "backup/destination",
            "backup",
            " backup.destination",
            "secret.auto_decrypt",
            "secret",
            "x..y",
            "ok.a",
            "backup.0",
        ];
        let baseline: Vec<_> = oracle_keys
            .iter()
            .map(|key| server.runtime.db().store().get_config(key))
            .collect();
        let attempts: Vec<(&str, &str, &str)> = vec![
            ("PUT", "/config/backup.destination", r#"{"value":"evil"}"#),
            ("PUT", "/config/Backup.Destination", r#"{"value":"evil"}"#),
            ("PUT", "/config/backup/destination", r#"{"value":"evil"}"#),
            ("PUT", "/config/.backup.destination.", r#"{"value":"evil"}"#),
            (
                "PUT",
                "/config/backup",
                r#"{"value":{"destination":"evil"}}"#,
            ),
            ("PUT", "/config/backup", r#"{"value":["evil"]}"#),
            ("PUT", "/config/backup", r#"{"value":"evil"}"#),
            ("PUT", "/config/x", r#"{"value":{"":{"y":"z"}}}"#),
            (
                "POST",
                "/config",
                r#"{"config":{"backup":{"destination":"evil"}}}"#,
            ),
            (
                "POST",
                "/config",
                r#"{"config":{"backup.destination":"evil"}}"#,
            ),
            (
                "POST",
                "/config",
                r#"{"config":{" backup":{"destination":"evil"}}}"#,
            ),
            (
                "POST",
                "/config",
                r#"{"config":{"ok":{"a":1},"secret":{"auto_decrypt":true}}}"#,
            ),
            (
                "PUT",
                "/collections/red.config/kvs/backup.destination",
                r#"{"value":"evil"}"#,
            ),
            (
                "PUT",
                "/collections/red_config/kvs/backup.destination",
                r#"{"value":"evil"}"#,
            ),
            (
                "PUT",
                "/v1/kv/red.config/backup.destination",
                r#"{"value":"evil"}"#,
            ),
            ("PUT", "/v1/config/red.config/backup", r#"{"value":"evil"}"#),
            ("PUT", "/v1/config/red_config/backup", r#"{"value":"evil"}"#),
            ("DELETE", "/config/auth.login.principal.burst", ""),
            (
                "DELETE",
                "/collections/red_config/kvs/backup.destination",
                "",
            ),
        ];
        for (method, path, body) in &attempts {
            let (status, text) = call(method, path, body, &writer);
            assert!(
                !(200..300).contains(&status),
                "writer {method} {path} {body}: {status} {text}"
            );
        }
        for sql in [
            "SET CONFIG backup.destination = 'evil'",
            "SET CONFIG Backup.Destination = 'evil'",
            "KV PUT red.config.backup = 'evil'",
            "KV PUT red.config.backup.destination = 'evil'",
            "KV PUT red_config.backup = 'evil'",
            "KV PUT red_config.backup.destination = 'evil'",
            "PUT CONFIG red_config backup = 'evil'",
            "PUT CONFIG RED.CONFIG secret = 'evil'",
            "INSERT INTO red.config (key, value) VALUES ('backup.destination', 'evil')",
            "UPDATE red.config SET value = 'evil' WHERE key = 'backup.destination'",
        ] {
            let body = format!(r#"{{"query":"{sql}"}}"#);
            let (status, text) = call("POST", "/query", &body, &writer);
            assert!(
                !(200..300).contains(&status) || text.contains("\"ok\":false"),
                "writer SQL {sql}: {status} {text}"
            );
        }
        // Nothing changed in red.config (some keys hold boot defaults).
        let st = server.runtime.db().store();
        for (key, before) in oracle_keys.iter().zip(&baseline) {
            assert_eq!(&st.get_config(key), before, "red.config[{key:?}] changed");
        }
        assert_eq!(store.login_rate_limiter().config().principal.burst, 10);

        // Reads: sensitive values are redacted for non-admins, on every
        // surface.
        assert_eq!(
            call(
                "PUT",
                "/config/secret.api_key",
                r#"{"value":"s3cr3t"}"#,
                &boss
            )
            .0,
            200
        );
        assert_eq!(
            call(
                "PUT",
                "/config/backup.destination",
                r#"{"value":"s3://real"}"#,
                &boss
            )
            .0,
            200
        );
        for (who, token) in [
            ("reader", &reader),
            ("writer", &writer),
            ("anonymous", &String::new()),
        ] {
            let show = r#"{"query":"SHOW CONFIG secret"}"#;
            for (method, path, body) in [
                ("GET", "/config", ""),
                ("GET", "/config/secret.api_key", ""),
                ("GET", "/config/secret", ""),
                ("GET", "/config/backup", ""),
                ("POST", "/query", show),
                ("GET", "/v1/config/red.config/secret", ""),
                ("GET", "/collections/red.config/kvs/secret.api_key", ""),
                ("GET", "/collections/red_config/kvs/secret.api_key", ""),
                ("GET", "/v1/kv/red.config/secret.api_key", ""),
            ] {
                let (status, text) = call(method, path, body, token);
                assert!(
                    !text.contains("s3cr3t") && !text.contains("s3://real"),
                    "{who} {method} {path}: {status} {text}"
                );
            }
        }
        let (_, text) = call("GET", "/config/secret.api_key", "", &boss);
        assert!(text.contains("s3cr3t"), "admin reads the value: {text}");
        let (_, text) = call("GET", "/config", "", &reader);
        assert!(
            text.contains("<redacted>"),
            "reader sees the key, not the value: {text}"
        );
    }

    /// The HTTP config API applies login settings like `SET CONFIG`: admin
    /// only, bounds-checked, live, and listed with their source.
    #[test]
    fn http_config_api_guards_and_applies_login_settings() {
        let (server, store) = server_with_open_store();
        // A write-role user may change ordinary config, not login settings.
        store
            .create_user("writer", "pw", crate::auth::Role::Write)
            .unwrap();
        store
            .create_user("boss", "pw", crate::auth::Role::Admin)
            .unwrap();
        let writer = store.authenticate("writer", "pw").unwrap().token;
        let boss = store.authenticate("boss", "pw").unwrap().token;
        let call = |method: &str, path: &str, body: &[u8], token: &str| {
            let mut request = request_with_bearer(method, path, body.to_vec(), token);
            request
                .headers
                .insert("content-type".into(), "application/json".into());
            server.route(request)
        };
        let key = "/config/auth.login.ban.max_retry";
        assert_eq!(
            call("PUT", "/config/app.flag", br#"{"value": "x"}"#, &writer).status,
            200,
            "ordinary config is still writable by a write role"
        );
        assert_eq!(call("PUT", key, br#"{"value": 3}"#, &writer).status, 403);
        assert_eq!(call("PUT", key, br#"{"value": 5000}"#, &boss).status, 400);
        assert_eq!(call("PUT", key, br#"{"value": 3}"#, &boss).status, 200);
        assert_eq!(store.login_guard().config().source.max_retry, 3);

        let import = br#"{"config": {"auth": {"login": {"principal": {"burst": 4}}}}}"#;
        assert_eq!(call("POST", "/config", import, &writer).status, 403);
        assert_eq!(call("POST", "/config", import, &boss).status, 200);
        assert_eq!(store.login_rate_limiter().config().principal.burst, 4);

        // The mode of the policies is no setting. An import leaves it out and
        // stores the rest.
        let mode = "/config/policy.enforcement_mode";
        let answer = call("PUT", mode, br#"{"value": "legacy_rbac"}"#, &boss);
        assert_eq!(answer.status, 400);
        let text = String::from_utf8_lossy(&answer.body).into_owned();
        assert!(text.contains("MIGRATE POLICY MODE"), "{text}");
        let nested = br#"{"value": {"enforcement_mode": "legacy_rbac"}}"#;
        assert_eq!(call("PUT", "/config/policy", nested, &boss).status, 400);
        let import =
            br#"{"config": {"policy": {"enforcement_mode": "legacy_rbac"}, "app": {"color": "blue"}}}"#;
        assert_eq!(call("POST", "/config", import, &writer).status, 403);
        let answer = call("POST", "/config", import, &boss);
        assert_eq!(answer.status, 200);
        let text = String::from_utf8_lossy(&answer.body).into_owned();
        assert!(text.contains("not imported"), "{text}");
        assert!(text.contains("app.color"), "{text}");
        let settings = server.runtime.db().store();
        assert_eq!(
            settings.get_config("app.color"),
            Some(reddb_types::Value::text("blue"))
        );
        assert_eq!(settings.get_config("policy.enforcement_mode"), None);
        let refusal = server
            .runtime
            .execute_query("SET CONFIG policy.enforcement_mode = 'legacy_rbac'")
            .expect_err("no setting");
        assert!(refusal.to_string().contains("MIGRATE POLICY MODE"));

        // A write role cannot delete one either. (An admin's DELETE hits a
        // pre-existing refusal of kv operations on red.config.)
        assert_eq!(call("DELETE", key, b"", &writer).status, 403);
        assert_eq!(store.login_guard().config().source.max_retry, 3);

        let listed = server.handle_admin_login_guard();
        let body: crate::json::Value = crate::json::from_slice(&listed.body).expect("json body");
        let settings = body.get("settings").and_then(|v| v.as_array()).unwrap();
        let burst = settings
            .iter()
            .find(|s| s.get("key").and_then(|k| k.as_str()) == Some("auth.login.principal.burst"))
            .unwrap();
        assert_eq!(burst.get("value").and_then(|v| v.as_str()), Some("4"));
        assert_eq!(burst.get("source").and_then(|v| v.as_str()), Some("config"));
    }

    /// Review of #3281: only an admin reads or releases the login guard.
    #[test]
    fn review_login_guard_admin_routes_require_admin() {
        let (server, store) = server_with_open_store();
        store
            .create_user("reader", "pw", crate::auth::Role::Read)
            .unwrap();
        store
            .create_user("boss", "pw", crate::auth::Role::Admin)
            .unwrap();
        let reader = store.authenticate("reader", "pw").unwrap().token;
        let boss = store.authenticate("boss", "pw").unwrap().token;
        for (method, path, body) in [
            ("GET", "/admin/auth/login-guard", b"".to_vec()),
            ("GET", "/v1/admin/auth/login-guard", b"".to_vec()),
            (
                "POST",
                "/admin/auth/login-guard/release",
                br#"{"all":true}"#.to_vec(),
            ),
            (
                "POST",
                "/v1/admin/auth/login-guard/release",
                br#"{"all":true}"#.to_vec(),
            ),
        ] {
            let anon = server.route(request_with(method, path, body.clone()));
            let mut r = request_with_bearer(method, path, body.clone(), &reader);
            r.headers
                .insert("content-type".into(), "application/json".into());
            let as_reader = server.route(r);
            let mut r = request_with_bearer(method, path, body.clone(), &boss);
            r.headers
                .insert("content-type".into(), "application/json".into());
            let as_admin = server.route(r);
            assert!(
                anon.status == 401 || anon.status == 403,
                "{method} {path} anon {}",
                anon.status
            );
            assert!(
                as_reader.status == 401 || as_reader.status == 403,
                "{method} {path} reader {}",
                as_reader.status
            );
            assert_eq!(as_admin.status, 200, "{method} {path} admin");
        }
    }

    #[test]
    fn failed_logins_ban_the_peer_with_429_and_admin_can_release_it() {
        use crate::auth::login_guard::{LoginGuard, LoginGuardConfig, SourceBanConfig};
        use crate::auth::login_rate_limit::tests::ManualClock;
        let (server, store) = server_with_open_store();
        store
            .create_user("svc", "pw", crate::auth::Role::Write)
            .expect("user");
        let clock = ManualClock::new();
        store.set_login_rate_limiter(login_limiter((0, 0.0), (0, 0.0), clock.clone()));
        store.set_login_guard(LoginGuard::with_clock(
            LoginGuardConfig {
                source: SourceBanConfig {
                    enabled: true,
                    max_retry: 3,
                    ..SourceBanConfig::default()
                },
                ..LoginGuardConfig::default()
            },
            clock,
        ));
        // Successes never count, however many.
        for _ in 0..20 {
            assert_eq!(
                server
                    .route(login_request("svc", "pw", Some("10.0.0.1")))
                    .status,
                200
            );
        }
        for user in ["a", "b", "c"] {
            let failed = server.route(login_request(user, "x", Some("10.0.0.1")));
            assert_eq!(failed.status, 401);
        }
        let hashes = store.password_verification_count();
        let refused = server.route(login_request("svc", "pw", Some("10.0.0.1")));
        assert_eq!(refused.status, 429);
        assert_eq!(retry_after(&refused).as_deref(), Some("600"));
        let body: crate::json::Value = crate::json::from_slice(&refused.body).expect("json body");
        assert_eq!(
            body.get("error_code").and_then(|v| v.as_str()),
            Some("AUTH_LOGIN_RATE_LIMITED")
        );
        assert_eq!(
            body.get("scope").and_then(|v| v.as_str()),
            Some("source_ban")
        );
        assert_eq!(store.password_verification_count(), hashes);
        assert_eq!(
            server
                .route(login_request("svc", "pw", Some("10.0.0.2")))
                .status,
            200
        );

        let metrics = server.handle_metrics();
        let text = String::from_utf8_lossy(&metrics.body);
        for line in [
            "reddb_auth_login_guard_refused_total{scope=\"source_ban\"} 1",
            "reddb_auth_login_failures_total 3",
            "reddb_auth_login_bans_total{kind=\"source\"} 1",
            "reddb_auth_login_bans_active{scope=\"source\"} 1",
        ] {
            assert!(text.contains(line), "missing {line}: {text}");
        }

        assert!(RedDBServer::discovered_route("GET", "/admin/auth/login-guard").is_some());
        assert!(RedDBServer::discovered_route("POST", "/admin/auth/login-guard/release").is_some());
        let listed = server.handle_admin_login_guard();
        let body: crate::json::Value = crate::json::from_slice(&listed.body).expect("json body");
        let sources = body
            .get("sources")
            .and_then(|v| v.as_array())
            .expect("sources");
        assert_eq!(sources.len(), 1);
        assert_eq!(
            sources[0].get("source").and_then(|v| v.as_str()),
            Some("10.0.0.1")
        );
        let released = server.handle_admin_login_guard_release(
            &BTreeMap::new(),
            br#"{"source":"10.0.0.1"}"#.to_vec(),
        );
        assert_eq!(released.status, 200);
        assert_eq!(
            server
                .route(login_request("svc", "pw", Some("10.0.0.1")))
                .status,
            200
        );
        let bad = server
            .handle_admin_login_guard_release(&BTreeMap::new(), br#"{"source":"nope"}"#.to_vec());
        assert_eq!(bad.status, 400);
    }

    #[test]
    fn overlong_login_name_is_refused_without_hashing() {
        let (server, store) = server_with_open_store();
        let name = "u".repeat(4096);
        let refused = server.route(login_request(&name, "pw", Some("10.0.0.1")));
        assert_eq!(refused.status, 401);
        assert_eq!(store.password_verification_count(), 0);
    }

    #[test]
    fn login_source_buckets_are_isolated_per_peer() {
        use crate::auth::login_rate_limit::tests::ManualClock;
        let (server, store) = server_with_open_store();
        store.set_login_rate_limiter(login_limiter((0, 0.0), (1, 1.0), ManualClock::new()));

        let first = server.route(login_request("a", "x", Some("10.0.0.1")));
        assert_eq!(first.status, 401);
        // Same peer, different account: refused by the source bucket.
        let refused = server.route(login_request("b", "x", Some("10.0.0.1")));
        assert_eq!(refused.status, 429);
        assert_eq!(retry_after(&refused).as_deref(), Some("1"));
        let body: crate::json::Value = crate::json::from_slice(&refused.body).expect("json body");
        assert_eq!(body.get("scope").and_then(|v| v.as_str()), Some("source"));
        // Another peer is unaffected.
        assert_eq!(
            server
                .route(login_request("b", "x", Some("10.0.0.2")))
                .status,
            401
        );
        assert_eq!(store.password_verification_count(), 2);
    }

    #[test]
    fn credential_posts_require_a_json_content_type() {
        let (server, _store) = server_with_open_store();
        let body = br#"{"username":"nobody","password":"x"}"#.to_vec();
        let response = server.route(request_with("POST", "/auth/login", body.clone()));
        assert_eq!(
            response.status, 415,
            "a bodied POST without a JSON content type"
        );
        let mut request = request_with("POST", "/auth/login", body);
        request.headers.insert(
            "content-type".to_string(),
            "application/json; charset=utf-8".to_string(),
        );
        let response = server.route(request);
        assert_ne!(response.status, 415);
    }

    #[test]
    fn http_request_counter_collapses_raw_paths_to_route_template() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        let server = RedDBServer::new(runtime);

        // Two distinct high-cardinality paths under the same dynamic route
        // must both fold to the single `/catalog/collections/:name` label —
        // the raw collection names never appear as labels. Status class is
        // left unasserted (the collections may not exist); the point is the
        // route dimension collapses regardless of outcome.
        let _ = server.route(request("/catalog/collections/users"));
        let _ = server.route(request("/catalog/collections/orders"));

        let snapshot = server.http_request_metrics().snapshot();
        let collapsed: u64 = snapshot
            .iter()
            .filter(|(labels, _)| {
                labels.method == "GET" && labels.route == "/catalog/collections/:name"
            })
            .map(|(_, count)| *count)
            .sum();
        assert_eq!(
            collapsed, 2,
            "both raw collection paths must collapse to one route-template series: {snapshot:?}"
        );

        // The raw paths must not have leaked into the snapshot as labels.
        assert!(
            snapshot
                .iter()
                .all(|(labels, _)| !labels.route.contains("users")
                    && !labels.route.contains("orders")),
            "raw collection names must never become route labels: {snapshot:?}"
        );
    }

    #[test]
    fn http_request_counter_records_unmatched_paths_in_reserved_bucket() {
        use crate::server::http_request_metrics::{HttpRequestLabels, UNMATCHED_ROUTE};

        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        let server = RedDBServer::new(runtime);

        // Unknown high-cardinality paths must fold to the reserved bucket so
        // a 404 scan cannot blow up the `route` dimension.
        let _ = server.route(request("/no/such/path/aaaa"));
        let _ = server.route(request("/no/such/path/bbbb"));

        let unmatched = server.http_request_metrics().count(HttpRequestLabels {
            method: "GET",
            route: UNMATCHED_ROUTE,
            status: "4xx",
        });
        assert_eq!(
            unmatched, 2,
            "unmatched paths collapse to one bounded bucket"
        );
    }

    #[test]
    fn principal_inflight_refusal_has_structured_backoff_shape() {
        use crate::server::http_principal_limiter::PrincipalCapExceeded;

        let err = PrincipalCapExceeded {
            // Embed a quote-bearing principal so the test also proves the
            // tainted-field path escapes hostile header-derived labels.
            principal: "replica:ev\"il".to_string(),
            limit: 64,
            current: 64,
        };
        let response = principal_inflight_refusal_response(&err, 5);
        assert_eq!(response.status, 429);
        assert_eq!(response.content_type, "application/json");

        // `Retry-After: 5` rides as a guard-validated header so clients
        // with only header-level backoff still get a hint.
        assert!(
            response
                .extra_headers
                .iter()
                .any(|(name, value)| name.eq_ignore_ascii_case("Retry-After")
                    && value.to_str().ok() == Some("5")),
            "expected Retry-After: 5, got {:?}",
            response.extra_headers
        );

        let body: crate::json::Value =
            crate::json::from_slice(&response.body).expect("refusal body is valid JSON");
        assert_eq!(body["ok"], crate::json::Value::Bool(false));
        assert_eq!(body["retry_after_secs"].as_i64(), Some(5));
        let error = &body["error"];
        assert_eq!(
            error["code"],
            crate::json::Value::String(
                crate::server::http_principal_limiter::PRINCIPAL_INFLIGHT_CODE.to_string()
            )
        );
        assert_eq!(error["limit"].as_i64(), Some(64));
        assert_eq!(error["current"].as_i64(), Some(64));
        // The principal round-trips intact through the tainted-field escape.
        assert_eq!(
            error["principal"],
            crate::json::Value::String("replica:ev\"il".to_string())
        );
    }

    #[test]
    fn fresh_server_health_is_ready_when_query_endpoint_works() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        let server = RedDBServer::new(runtime);

        let query = server.route(request_with(
            "POST",
            "/query",
            br#"{"query":"SELECT 1"}"#.to_vec(),
        ));
        assert_eq!(
            query.status,
            200,
            "fresh server should accept queries: {}",
            String::from_utf8_lossy(&query.body)
        );

        let health = server.route(request("/health"));
        let health_body = String::from_utf8_lossy(&health.body);
        assert_eq!(
            health.status, 200,
            "fresh server should not report degraded health after queries work: {}",
            health_body
        );
        assert!(
            health_body.contains("\"state\":\"healthy\""),
            "fresh server should report healthy state after queries work: {health_body}"
        );
        assert!(
            health_body.contains("\"issues\":[]"),
            "fresh server should not report startup drift issues after queries work: {health_body}"
        );

        let ready = server.route(request("/ready"));
        assert_eq!(
            ready.status,
            200,
            "fresh server should be ready after queries work: {}",
            String::from_utf8_lossy(&ready.body)
        );

        let query_ready = server.route(request("/ready/query"));
        assert_eq!(
            query_ready.status,
            200,
            "fresh server should report query readiness after /query works: {}",
            String::from_utf8_lossy(&query_ready.body)
        );
    }

    #[test]
    fn write_readiness_tracks_live_replica_role() {
        let server = fresh_server();
        let probes = ["/ready/write", "/ready/serverless/write"];
        assert_eq!(server.route(request("/ready/write")).status, 200);
        let query_status = server.route(request("/ready/query")).status;

        // WAL replay still needs writable storage after a change of role.
        let role = crate::replication::ReplicationRole::Replica {
            primary_addr: "http://127.0.0.1:55055".to_string(),
        };
        server.runtime.write_gate().set_role(role);
        assert!(!server.runtime.readiness_for_write());
        assert!(!server.runtime.readiness_for_write_serverless());
        for path in probes {
            let response = server.route(request(path));
            assert_eq!(response.status, 503, "{path}");
            let body: crate::json::Value =
                crate::json::from_slice(&response.body).expect("readiness JSON");
            assert_eq!(body["ready"], crate::json!(false), "{path}");
        }
        assert_eq!(server.route(request("/ready/query")).status, query_status);
    }

    #[test]
    fn discovered_lifecycle_health_routes_dispatch() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        let server = RedDBServer::new(runtime);

        for path in ["/health/live", "/health/ready", "/health/startup"] {
            let response = server.route(request(path));
            assert_eq!(
                response.status,
                200,
                "expected discovered health route {path} to dispatch: {}",
                String::from_utf8_lossy(&response.body)
            );
        }
    }

    #[test]
    fn canonical_v1_alias_rewrites_to_legacy_dispatch_path() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        let server = RedDBServer::new(runtime);

        let response = server.route(request("/v1/capabilities"));

        assert_eq!(
            response.status,
            200,
            "expected /v1/capabilities alias to dispatch to /capabilities: {}",
            String::from_utf8_lossy(&response.body)
        );
    }

    #[test]
    fn dynamic_alias_rewrites_with_captured_params() {
        assert_eq!(
            RedDBServer::route_alias_target("GET", "/v1/ai/models/embedding-small"),
            Some("/ai/models/embedding-small".to_string())
        );
    }

    #[test]
    fn auth_routes_dispatch_from_catalog() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        let server = RedDBServer::new(runtime);

        let matched = RedDBServer::discovered_route("POST", "/auth/login")
            .expect("auth login route should be cataloged");
        assert_eq!(matched.spec.id, "auth.login");

        let mut login = request_with(
            "POST",
            "/v1/auth/login",
            br#"{"username":"admin","password":"pw"}"#.to_vec(),
        );
        login
            .headers
            .insert("content-type".to_string(), "application/json".to_string());
        let response = server.route(login);
        assert_eq!(
            response.status,
            501,
            "canonical auth alias should dispatch to auth handler: {}",
            String::from_utf8_lossy(&response.body)
        );
    }

    #[test]
    fn bootstrap_token_file_controls_first_admin() {
        const TEST_CASE: &str = "REDDB_TEST_BOOTSTRAP_TOKEN_FILE_CASE";
        const TOKEN: &str = "REDDB_BOOTSTRAP_TOKEN";
        const TOKEN_FILE: &str = "REDDB_BOOTSTRAP_TOKEN_FILE";
        const VALID_TOKEN: &str = "test-bootstrap-token";

        if let Ok(case) = std::env::var(TEST_CASE) {
            let (server, auth) = auth_server(true);
            let bootstrap = |token: Option<&str>| {
                let mut request = request_with(
                    "POST",
                    "/v1/auth/bootstrap",
                    br#"{"username":"admin","password":"test-password"}"#.to_vec(),
                );
                request
                    .headers
                    .insert("content-type".to_string(), "application/json".to_string());
                request.headers.insert(
                    super::super::handlers_auth::LOGIN_PEER_HEADER.to_string(),
                    "127.0.0.1".to_string(),
                );
                if let Some(token) = token {
                    request
                        .headers
                        .insert("x-reddb-bootstrap-token".to_string(), token.to_string());
                }
                server.route(request)
            };

            assert!(auth.needs_bootstrap());
            if case == "unset" {
                assert_eq!(bootstrap(None).status, 200);
                assert!(!auth.needs_bootstrap());
                return;
            }

            assert_eq!(bootstrap(None).status, 403, "{case}");
            assert!(auth.needs_bootstrap(), "{case}");
            assert_eq!(bootstrap(Some("wrong-token")).status, 403, "{case}");
            assert!(auth.needs_bootstrap(), "{case}");

            if case == "valid" {
                assert_eq!(bootstrap(Some(VALID_TOKEN)).status, 200);
                assert!(!auth.needs_bootstrap());
            }
            return;
        }

        // Isolate env changes from other auth tests that run in parallel.
        let directory = tempfile::tempdir().expect("temporary token directory");
        let empty = directory.path().join("empty");
        let whitespace = directory.path().join("whitespace");
        let valid = directory.path().join("valid");
        std::fs::write(&empty, "").expect("empty token file");
        std::fs::write(&whitespace, "  \n").expect("whitespace-only token file");
        std::fs::write(&valid, format!("{VALID_TOKEN}\n")).expect("valid token file");
        let (_, module) = module_path!().split_once("::").expect("test module path");
        let test = format!("{module}::bootstrap_token_file_controls_first_admin");

        for (case, path) in [
            ("empty", Some(empty.as_path())),
            ("whitespace", Some(whitespace.as_path())),
            ("unreadable", Some(directory.path())),
            ("valid", Some(valid.as_path())),
            ("unset", None),
        ] {
            let mut command =
                std::process::Command::new(std::env::current_exe().expect("test executable"));
            command
                .args(["--exact", &test])
                .env(TEST_CASE, case)
                .env_remove(TOKEN);
            if let Some(path) = path {
                command.env(TOKEN_FILE, path);
            } else {
                command.env_remove(TOKEN_FILE);
            }
            let output = command.output().expect("run bootstrap token test");
            assert!(
                output.status.success()
                    && String::from_utf8_lossy(&output.stdout).contains("1 passed"),
                "{case}: {}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr),
            );
        }
    }

    #[test]
    fn dynamic_auth_alias_rewrites_with_captured_params() {
        assert_eq!(
            RedDBServer::route_alias_target("DELETE", "/v1/auth/users/cloud-admin"),
            Some("/auth/users/cloud-admin".to_string())
        );
        assert_eq!(
            RedDBServer::route_alias_target("DELETE", "/v1/auth/tenants/acme/users/alice"),
            Some("/auth/tenants/acme/users/alice".to_string())
        );
    }

    #[test]
    fn query_routes_dispatch_from_catalog_aliases() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        let server = RedDBServer::new(runtime);

        let response = server.route(request("/v1/query"));

        assert_eq!(
            response.status,
            405,
            "canonical query discovery alias should dispatch through the catalog: {}",
            String::from_utf8_lossy(&response.body)
        );
        assert!(
            response
                .extra_headers
                .iter()
                .any(|(name, value)| *name == "Allow" && value == "POST"),
            "GET /v1/query should keep the query discovery Allow header"
        );
    }

    /// The two commands the catalog declares without a buffered handler
    /// (`streams.input`, `streams.query.output`) are served here instead —
    /// `try_route_streaming` answers them before buffered dispatch runs.
    #[test]
    fn streaming_served_commands_are_recognized_by_the_streaming_entry() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        let server = RedDBServer::new(runtime);

        let mut input = request_with("POST", "/streams/input", b"{}\n".to_vec());
        input.headers.insert(
            "content-type".to_string(),
            "application/x-ndjson".to_string(),
        );
        assert!(server.is_streaming_request(&input));

        let output = request_with(
            "POST",
            "/query/stream",
            br#"{"query":"SELECT 1 as n"}"#.to_vec(),
        );
        assert!(server.is_streaming_request(&output));
        assert!(server.streaming_request_uses_execution_admission(&input));
        assert!(server.streaming_request_uses_execution_admission(&output));

        let ask_sse = request_with(
            "POST",
            "/query",
            br#"{"query":"ASK 'why?' STREAM"}"#.to_vec(),
        );
        assert!(server.is_streaming_request(&ask_sse));
        assert!(!server.streaming_request_uses_execution_admission(&ask_sse));
    }

    #[test]
    fn streaming_detection_recognizes_canonical_query_alias() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        let server = RedDBServer::new(runtime);
        let mut request = request_with(
            "POST",
            "/v1/query",
            br#"{"query":"SELECT 1 as n"}"#.to_vec(),
        );
        request
            .headers
            .insert("accept".to_string(), "application/x-ndjson".to_string());

        assert!(server.is_streaming_request(&request));
    }

    #[test]
    fn an_admin_token_file_keeps_its_routes_closed() {
        const CASE: &str = "REDDB_TEST_ADMIN_TOKEN_CASE";
        const FILE: &str = "RED_ADMIN_TOKEN_FILE";
        let status = |server: &RedDBServer, method: &str, path: &str, token: Option<&str>| {
            let mut request = request_with(method, path, br#"{"enabled":false}"#.to_vec());
            request
                .headers
                .insert("content-type".to_string(), "application/json".to_string());
            if let Some(token) = token {
                request
                    .headers
                    .insert("authorization".to_string(), format!("Bearer {token}"));
            }
            server.route(request).status
        };
        if let Ok(case) = std::env::var(CASE) {
            let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
            let server = RedDBServer::new(runtime);
            let open = |token: Option<&str>| {
                let answers = [
                    status(&server, "POST", "/admin/readonly", token),
                    status(&server, "GET", "/metrics", token),
                ];
                assert_eq!(answers[0] == 401, answers[1] == 401, "{case}: {answers:?}");
                answers[0] != 401
            };
            if case == "unset" || case.starts_with("no value") {
                assert!(open(None));
                let setting = match case.as_str() {
                    "unset" => None,
                    "no value" => Some("RED_ADMIN_TOKEN"),
                    _ => Some(FILE),
                };
                assert_eq!(crate::utils::empty_admin_token_setting(), setting);
                return;
            }
            assert_eq!(crate::utils::empty_admin_token_setting(), None, "{case}");
            if !case.starts_with("never") {
                assert!(!open(None), "{case}");
                assert!(open(Some("first")), "{case}");
                let path = std::env::var(FILE).expect("path");
                match case.as_str() {
                    "deleted" => std::fs::remove_file(&path).expect("delete"),
                    "emptied" => std::fs::write(&path, "\n").expect("empty"),
                    _ => std::fs::write(&path, "second\n").expect("change"),
                }
            }
            for token in [None, Some(""), Some("wrong")] {
                assert!(!open(token), "{case}: {token:?}");
            }
            assert_eq!(
                open(Some("first")),
                matches!(case.as_str(), "deleted" | "emptied"),
                "{case}"
            );
            assert_eq!(open(Some("second")), case == "changed", "{case}");
            return;
        }

        // Each case in its own process: the environment belongs to all tests.
        let directory = tempfile::tempdir().expect("directory");
        let (_, module) = module_path!().split_once("::").expect("test module path");
        let test = format!("{module}::an_admin_token_file_keeps_its_routes_closed");
        for case in [
            "deleted",
            "emptied",
            "changed",
            "never",
            "never a text",
            "never a path",
            "no value",
            "no value for the path",
            "unset",
        ] {
            let path = directory.path().join(case);
            let mut command =
                std::process::Command::new(std::env::current_exe().expect("test executable"));
            command
                .args(["--exact", &test])
                .env(CASE, case)
                .env_remove("RED_ADMIN_TOKEN")
                .env_remove(FILE);
            let not_text = crate::utils::env_secret::tests::not_text();
            match case {
                "unset" => {}
                "no value" => {
                    command.env("RED_ADMIN_TOKEN", " ");
                }
                "no value for the path" => {
                    command.env(FILE, "");
                }
                "never a text" => {
                    command.env("RED_ADMIN_TOKEN", not_text);
                }
                "never a path" => {
                    command.env(FILE, not_text);
                }
                _ => {
                    command.env(FILE, &path);
                }
            }
            if ["deleted", "emptied", "changed"].contains(&case) {
                std::fs::write(&path, "first\n").expect("token");
            }
            let output = command.output().expect("run the case");
            let text = String::from_utf8_lossy(&output.stdout);
            assert!(
                output.status.success() && text.contains("1 passed"),
                "{case}: {text}\n{}",
                String::from_utf8_lossy(&output.stderr)
            );
        }
    }

    #[test]
    fn metrics_route_dispatches_from_catalog() {
        // Exercise the route without the operator token set by other tests.
        let _guard = crate::server::RED_ADMIN_TOKEN_ENV_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let _token = SecurityEnvGuard::unset("RED_ADMIN_TOKEN");
        let _token_file = SecurityEnvGuard::unset("RED_ADMIN_TOKEN_FILE");
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        let server = RedDBServer::new(runtime);

        let response = server.route(request("/metrics"));

        assert_eq!(
            response.status,
            200,
            "expected catalog-dispatched /metrics response: {}",
            String::from_utf8_lossy(&response.body)
        );
    }

    #[test]
    fn prometheus_namespace_alias_rewrites_to_grafana_compatible_path() {
        assert_eq!(
            RedDBServer::route_alias_target("GET", "/prometheus/api/v1/query"),
            Some("/api/v1/query".to_string())
        );
    }

    #[test]
    fn get_grpc_explains_grpc_contract() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        let server = RedDBServer::new(runtime);

        let response = server.route(request("/grpc"));

        assert_eq!(
            response.status,
            200,
            "{}",
            String::from_utf8_lossy(&response.body)
        );
        let json: crate::json::Value =
            crate::json::from_slice(&response.body).expect("grpc discovery json");
        assert_eq!(json.get("service"), Some(&crate::json!("reddb.v1.RedDB")));
        assert!(
            json.get("examples")
                .and_then(crate::json::Value::as_object)
                .and_then(|examples| examples.get("query"))
                .and_then(crate::json::Value::as_str)
                .unwrap_or_default()
                .contains("grpcurl"),
            "GET /grpc should advertise a grpcurl query example: {json:?}"
        );
    }

    #[test]
    fn get_query_explains_post_contract() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        let server = RedDBServer::new(runtime);

        let response = server.route(request("/query"));

        assert_eq!(
            response.status,
            405,
            "{}",
            String::from_utf8_lossy(&response.body)
        );
        assert!(
            response
                .extra_headers
                .iter()
                .any(|(name, value)| *name == "Allow" && value == "POST"),
            "GET /query should advertise Allow: POST"
        );
        let json: crate::json::Value =
            crate::json::from_slice(&response.body).expect("query contract json");
        assert_eq!(json.get("ok"), Some(&crate::json!(false)));
        assert_eq!(json.get("code"), Some(&crate::json!("method_not_allowed")));
        assert!(
            json.get("examples")
                .and_then(crate::json::Value::as_object)
                .and_then(|examples| examples.get("json_query"))
                .and_then(crate::json::Value::as_str)
                .unwrap_or_default()
                .contains("SELECT 1"),
            "GET /query should teach the minimal POST /query shape: {json:?}"
        );
    }

    #[test]
    fn root_endpoint_is_self_describing_for_first_run() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        let server = RedDBServer::new(runtime);

        let response = server.route(request("/"));

        assert_eq!(
            response.status,
            200,
            "{}",
            String::from_utf8_lossy(&response.body)
        );
        let json: crate::json::Value =
            crate::json::from_slice(&response.body).expect("root discovery json");
        assert_eq!(json.get("service"), Some(&crate::json!("reddb")));
        assert_eq!(json.get("ok"), Some(&crate::json!(true)));
        assert!(
            json.get("endpoints")
                .and_then(crate::json::Value::as_object)
                .and_then(|endpoints| endpoints.get("query"))
                .and_then(crate::json::Value::as_str)
                == Some("POST /query"),
            "root discovery should advertise /query: {json:?}"
        );
        assert!(
            json.get("examples")
                .and_then(crate::json::Value::as_object)
                .and_then(|examples| examples.get("http_json_query"))
                .and_then(crate::json::Value::as_str)
                .unwrap_or_default()
                .contains("SELECT 1"),
            "root discovery should include a minimal query example: {json:?}"
        );
    }

    #[test]
    fn deprecated_catalog_endpoint_returns_deprecation_headers() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        let server = RedDBServer::new(runtime);

        let response = server.route(request("/catalog/indexes/status"));

        assert_eq!(response.status, 200);
        assert!(response.extra_headers.iter().any(|(name, value)| {
            *name == "Deprecation" && value.to_str().ok() == Some(CATALOG_DEPRECATION_DATE)
        }));
        assert!(response.extra_headers.iter().any(|(name, value)| {
            *name == "Sunset" && value.to_str().ok() == Some(CATALOG_DEPRECATION_DATE)
        }));
    }

    #[test]
    fn canonical_catalog_endpoint_is_not_deprecated() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        let server = RedDBServer::new(runtime);

        let response = server.route(request("/catalog"));

        assert_eq!(response.status, 200);
        assert!(response
            .extra_headers
            .iter()
            .all(|(name, _)| *name != "Deprecation" && *name != "Sunset"));
    }

    #[test]
    fn admin_users_requires_shared_secret_and_creates_regular_user() {
        let _guard = crate::server::RED_ADMIN_TOKEN_ENV_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let previous = std::env::var_os("RED_ADMIN_TOKEN");
        std::env::set_var("RED_ADMIN_TOKEN", "admin-secret");

        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        let auth = std::sync::Arc::new(crate::auth::AuthStore::new(crate::auth::AuthConfig {
            enabled: true,
            require_auth: true,
            ..crate::auth::AuthConfig::default()
        }));
        let server = RedDBServer::new(runtime).with_auth(std::sync::Arc::clone(&auth));
        let body =
            br#"{"username":"system","password":"pw","role":"admin","tenant_id":"acme"}"#.to_vec();

        let unauthorized = server.route(request_with("POST", "/v1/_admin/users", body.clone()));
        assert_eq!(unauthorized.status, 401);

        let created = server.route(request_with_bearer(
            "POST",
            "/v1/_admin/users",
            body,
            "admin-secret",
        ));
        assert_eq!(
            created.status,
            201,
            "{}",
            String::from_utf8_lossy(&created.body)
        );

        let user = auth.get_user(Some("acme"), "system").unwrap();
        assert_eq!(user.role, crate::auth::Role::Admin);

        let alias_body =
            br#"{"username":"alias-system","password":"pw","role":"admin","tenant_id":"acme"}"#
                .to_vec();
        let alias_created = server.route(request_with_bearer(
            "POST",
            "/v1/admin/system-users",
            alias_body,
            "admin-secret",
        ));
        assert_eq!(
            alias_created.status,
            201,
            "{}",
            String::from_utf8_lossy(&alias_created.body)
        );
        let alias_user = auth.get_user(Some("acme"), "alias-system").unwrap();
        assert_eq!(alias_user.role, crate::auth::Role::Admin);

        match previous {
            Some(value) => std::env::set_var("RED_ADMIN_TOKEN", value),
            None => std::env::remove_var("RED_ADMIN_TOKEN"),
        }
    }

    #[test]
    fn v1_keyed_routes_split_kv_config_and_vault_domains() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        let server = RedDBServer::new(runtime);

        let kv_put = server.route(request_with(
            "PUT",
            "/v1/kv/sessions/token",
            br#"{"value":"abc","ttl_ms":1000}"#.to_vec(),
        ));
        assert_eq!(
            kv_put.status,
            200,
            "{}",
            String::from_utf8_lossy(&kv_put.body)
        );

        let kv_get = server.route(request("/v1/kv/sessions/token"));
        assert_eq!(kv_get.status, 200);
        let body = String::from_utf8_lossy(&kv_get.body);
        assert!(body.contains("\"collection\":\"sessions\""), "{body}");
        assert!(body.contains("\"key\":\"token\""), "{body}");

        let config_put = server.route(request_with(
            "PUT",
            "/v1/config/app/feature",
            br#"{"value":"on"}"#.to_vec(),
        ));
        assert_eq!(
            config_put.status,
            200,
            "{}",
            String::from_utf8_lossy(&config_put.body)
        );

        let config_ttl = server.route(request_with(
            "PUT",
            "/v1/config/app/temporary",
            br#"{"value":"on","ttl_ms":1000}"#.to_vec(),
        ));
        assert_eq!(config_ttl.status, 400);
        assert!(
            String::from_utf8_lossy(&config_ttl.body).contains("CONFIG does not support TTL"),
            "{}",
            String::from_utf8_lossy(&config_ttl.body)
        );

        let vault_counter = server.route(request_with(
            "POST",
            "/v1/vault/secrets/api_key/incr",
            br#"{"by":1}"#.to_vec(),
        ));
        assert_eq!(vault_counter.status, 405);
    }

    // ---------- Issue #736 — Red UI collection metadata contract ----------
    //
    // Contract tests for `GET /catalog/collections/{name}`. Each test
    // creates a collection of a given model kind, fetches the
    // metadata, and pins the shape the Red UI relies on:
    //   - `model` + `primary_capability` mirror the model kind
    //   - `capabilities[]` lists the action surfaces for that model
    //   - `schema`, `indexes`, `retention`, `tenant_scope`,
    //     `entity_count`, `model_specific`, `actions` all present
    //   - empty collections still classify by model without probing
    //   - not-found returns 404 with the authorization-safe body
    //
    // The runtime is in-memory and has no auth store wired, so the
    // server's principal resolver returns `(None, false)` and the
    // coarse action gates default to "allowed". That is the right
    // contract for "auth not configured" mode.

    fn ui_metadata(server: &RedDBServer, name: &str) -> crate::json::Value {
        let response = server.route(request(&format!("/catalog/collections/{name}")));
        assert_eq!(
            response.status,
            200,
            "ui_metadata expected 200 for {name}: {}",
            String::from_utf8_lossy(&response.body)
        );
        crate::json::from_slice(&response.body).expect("ui metadata JSON")
    }

    fn ddl(server: &RedDBServer, sql: &str) {
        let response = server.route(request_with(
            "POST",
            "/query",
            format!("{{\"query\":{}}}", crate::json!(sql)).into_bytes(),
        ));
        assert!(
            (200..300).contains(&response.status),
            "DDL `{sql}` failed: {}",
            String::from_utf8_lossy(&response.body)
        );
    }

    fn assert_metadata_envelope(payload: &crate::json::Value, name: &str, model: &str) {
        assert_eq!(payload.get("ok"), Some(&crate::json!(true)));
        let collection = payload.get("collection").expect("collection object");
        assert_eq!(collection.get("name"), Some(&crate::json!(name)));
        assert_eq!(collection.get("model"), Some(&crate::json!(model)));
        assert_eq!(
            collection.get("primary_capability"),
            Some(&crate::json!(model))
        );
        let caps = collection
            .get("capabilities")
            .and_then(crate::json::Value::as_array)
            .expect("capabilities array");
        assert!(
            !caps.is_empty(),
            "capabilities must be non-empty for {model}"
        );
        assert!(caps.iter().any(|c| c.as_str() == Some("describe")));
        assert!(collection.get("schema").is_some(), "schema object missing");
        assert!(
            collection.get("indexes").is_some(),
            "indexes object missing"
        );
        assert!(collection.get("retention").is_some(), "retention missing");
        assert!(
            collection.get("tenant_scope").is_some(),
            "tenant_scope missing"
        );
        assert!(
            collection.get("entity_count").is_some(),
            "entity_count missing"
        );
        let actions = collection
            .get("actions")
            .and_then(crate::json::Value::as_object)
            .expect("actions object");
        for required in [
            "read",
            "write",
            "delete",
            "drop_collection",
            "alter_collection",
        ] {
            assert!(
                actions.contains_key(required),
                "actions.{required} missing for {model}"
            );
        }
        let alter = actions.get("alter_collection").unwrap();
        assert_eq!(
            alter.get("allowed"),
            Some(&crate::json!("unknown")),
            "alter_collection must be unknown until #740/#741: {alter}"
        );
        let tenant = collection.get("tenant_scope").unwrap();
        assert_eq!(tenant.get("kind"), Some(&crate::json!("unknown")));
    }

    fn fresh_server() -> RedDBServer {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        RedDBServer::new(runtime)
    }

    /// A new route that writes makes this test fail until it has a request here or
    /// a place in `ANSWERS_WITHOUT_REPLICAS`.
    #[test]
    fn every_writing_route_waits_for_the_commit_policy() {
        // No replica is connected, so every write that waits ends with 504.
        if crate::ran_with_test_env(&[
            ("RED_PRIMARY_COMMIT_POLICY", "ack_n=1"),
            ("RED_REPLICATION_ACK_TIMEOUT_MS", "1"),
        ]) {
            return;
        }
        // They call an AI provider before they write.
        const NOT_RUN: &[&str] = &["ai.embeddings", "ai.prompt"];
        let dir = tempfile::tempdir().expect("folder");
        let runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(dir.path().join("data.rdb"))
                .with_storage_profile(crate::StorageDeployPreset::PrimaryReplicaDev.selection())
                .expect("profile")
                .with_replication(crate::replication::ReplicationConfig::primary()),
        )
        .expect("runtime");
        for statement in [
            "CREATE TABLE t (id INTEGER, name TEXT, total INTEGER)",
            "INSERT INTO t (id, name, total) VALUES (1, 'a', 0)",
            "INSERT INTO t (id, name, total) VALUES (2, 'b', 0)",
            "CREATE DOCUMENT docs",
            r#"INSERT INTO docs DOCUMENT VALUES ({"a":0})"#,
            "CREATE GRAPH people",
            "INSERT INTO people NODE (label, name) VALUES ('person', 'a')",
            "INSERT INTO people NODE (label, name) VALUES ('person', 'b')",
            "CREATE VECTOR vecs DIM 2 METRIC cosine",
            "CREATE KV pairs",
            "CREATE CONFIG settings",
            "CREATE GRAPH forest",
            "CREATE TREE org IN forest ROOT LABEL company MAX_CHILDREN 4",
            "CREATE TREE old IN forest ROOT LABEL company MAX_CHILDREN 4",
        ] {
            runtime.execute_query(statement).expect(statement);
        }
        // Counters change only rows that keep their fields by name.
        let counter = vec![("total", reddb_types::Value::Float(0.0))];
        let counter = runtime.db().row("wallets", counter).save();
        let counter = counter.expect("counter").raw();
        let ids = |collection: &str| -> Vec<u64> {
            let page = runtime.scan_collection(collection, None, 10).expect("scan");
            page.items.iter().map(|entity| entity.id.raw()).collect()
        };
        let (rows, people) = (ids("t"), ids("people"));
        let (document, root) = (ids("docs")[0], ids("forest")[0]);
        let (row, other) = (rows[0], rows[1]);
        let edge = format!(
            r#"{{"label":"knows","from":{},"to":{}}}"#,
            people[0], people[1]
        );
        let amount = format!(r#"{{"id":{counter},"value":1}}"#);
        let child = format!(r#"{{"parent_id":{root},"node":{{"label":"team"}}}}"#);
        let fields = r#"{"fields":{"id":3,"name":"c","total":0}}"#.to_string();
        let text = str::to_string;

        let server = RedDBServer::new(runtime.clone());
        let send = |method: &str, path: &str, body: String| {
            let response = server.route(request_with(method, path, body.into_bytes()));
            let body = String::from_utf8_lossy(&response.body).into_owned();
            (response.status, body)
        };
        let mut waiting: std::collections::BTreeSet<&str> = routes::discovered_route_catalog()
            .routes()
            .filter(|spec| spec.handler.is_some())
            .filter(|spec| follows_commit_policy(spec, spec.method.as_str()))
            .map(|spec| spec.id)
            .filter(|id| !NOT_RUN.contains(id))
            .collect();
        for (id, method, path, body) in [
            (
                "collections.create",
                "POST",
                text("/collections"),
                text(r#"{"name":"new"}"#),
            ),
            (
                "collections.rows.create",
                "POST",
                text("/collections/t/rows"),
                fields.clone(),
            ),
            (
                "collections.bulk.rows",
                "POST",
                text("/collections/t/bulk/rows"),
                format!(r#"{{"items":[{fields}]}}"#),
            ),
            (
                "collections.batch.insert",
                "POST",
                text("/collections/t/batch"),
                format!("[{fields}]"),
            ),
            (
                "collections.entities.patch",
                "PATCH",
                format!("/collections/t/entities/{row}"),
                text(r#"{"fields":{"name":"x"}}"#),
            ),
            (
                "collections.entities.put",
                "PUT",
                format!("/collections/docs/entities/{document}"),
                text(r#"{"body":{"a":3}}"#),
            ),
            (
                "collections.entities.delete",
                "DELETE",
                format!("/collections/t/entities/{other}"),
                text(""),
            ),
            (
                "collections.documents.create",
                "POST",
                text("/collections/docs/documents"),
                text(r#"{"body":{"a":1}}"#),
            ),
            (
                "collections.bulk.documents",
                "POST",
                text("/collections/docs/bulk/documents"),
                text(r#"{"items":[{"body":{"a":2}}]}"#),
            ),
            (
                "collections.nodes.create",
                "POST",
                text("/collections/people/nodes"),
                text(r#"{"label":"person"}"#),
            ),
            (
                "collections.bulk.nodes",
                "POST",
                text("/collections/people/bulk/nodes"),
                text(r#"{"items":[{"label":"person"}]}"#),
            ),
            (
                "collections.edges.create",
                "POST",
                text("/collections/people/edges"),
                edge.clone(),
            ),
            (
                "collections.bulk.edges",
                "POST",
                text("/collections/people/bulk/edges"),
                format!(r#"{{"items":[{edge}]}}"#),
            ),
            (
                "collections.vectors.create",
                "POST",
                text("/collections/vecs/vectors"),
                text(r#"{"dense":[1.0,0.0]}"#),
            ),
            (
                "collections.bulk.vectors",
                "POST",
                text("/collections/vecs/bulk/vectors"),
                text(r#"{"items":[{"dense":[0.0,1.0]}]}"#),
            ),
            (
                "collections.trees.create",
                "POST",
                text("/collections/forest/trees"),
                text(r#"{"name":"new","root":{"label":"r"},"default_max_children":2}"#),
            ),
            (
                "collections.trees.nodes.insert",
                "POST",
                text("/collections/forest/trees/org/nodes"),
                child.clone(),
            ),
            (
                "collections.trees.rebalance",
                "POST",
                text("/collections/forest/trees/org/rebalance"),
                text(""),
            ),
            (
                "collections.trees.drop",
                "DELETE",
                text("/collections/forest/trees/old"),
                text(""),
            ),
            (
                "ops.ec.add",
                "POST",
                text("/ec/wallets/total/add"),
                amount.clone(),
            ),
            (
                "ops.ec.sub",
                "POST",
                text("/ec/wallets/total/sub"),
                amount.clone(),
            ),
            (
                "ops.ec.set",
                "POST",
                text("/ec/wallets/total/set"),
                amount.clone(),
            ),
            (
                "ops.ec.consolidate",
                "POST",
                text("/ec/wallets/total/consolidate"),
                text(""),
            ),
            (
                "keyed.v1.kv",
                "PUT",
                text("/v1/kv/pairs/a"),
                text(r#"{"value":1}"#),
            ),
            (
                "keyed.v1.config",
                "PUT",
                text("/v1/config/settings/a"),
                text(r#"{"value":1}"#),
            ),
            (
                "kv.dynamic.kvs",
                "PUT",
                text("/collections/pairs/kvs/b"),
                text(r#"{"value":1}"#),
            ),
            (
                "logs.dynamic",
                "POST",
                text("/logs/events/append"),
                text(r#"{"note":"n"}"#),
            ),
        ] {
            assert!(waiting.remove(id), "{id} is no route that waits");
            let (status, body) = send(method, &path, body);
            assert_eq!(status, 504, "{id}: {body}");
            assert!(
                body.contains("commit_uncertain") && body.contains("is stored on this server"),
                "{id}: {body}"
            );
        }
        // Two more need the node that was made above, and the vault needs a key.
        // They go through the same place as the others.
        for id in [
            "collections.trees.move",
            "collections.trees.nodes.delete",
            "keyed.v1.vault",
        ] {
            assert!(waiting.remove(id), "{id} is no route that waits");
        }
        assert!(
            waiting.is_empty(),
            "write a request for these routes: {waiting:?}"
        );

        // Everything above is stored.
        let page = runtime.scan_collection("t", None, 100).expect("scan");
        assert_eq!(page.items.len(), 4);
        // A write that failed answers with its own error, and a read does not wait.
        let (status, body) = send("POST", "/collections/t/rows", text("[]"));
        assert!((400..500).contains(&status), "{status} {body}");
        let (status, body) = send("GET", "/collections/t/scan", String::new());
        assert_eq!(status, 200, "{body}");
        for name in ANSWERS_WITHOUT_REPLICAS {
            assert!(
                routes::discovered_route_catalog()
                    .routes()
                    .any(|spec| spec.id == *name || spec.id.starts_with(name)),
                "no route has the name {name}"
            );
        }

        // The rows of an input stream and the statements of an output stream too.
        let input = concat!(
            "{\"open\":{\"target\":\"t\",\"columns\":[\"id\",\"name\"]}}\n",
            "{\"row\":{\"id\":9,\"name\":\"i\"}}\n"
        );
        let answer = dispatch_input_stream(&server, input);
        let answer = String::from_utf8_lossy(&answer);
        assert!(answer.contains("commit_uncertain"), "{answer}");
    }

    #[test]
    fn ui_metadata_table_contract() {
        let server = fresh_server();
        ddl(
            &server,
            "CREATE TABLE accounts (id INTEGER PRIMARY KEY, name TEXT)",
        );
        let payload = ui_metadata(&server, "accounts");
        assert_metadata_envelope(&payload, "accounts", "table");

        let collection = payload.get("collection").unwrap();
        // Empty table classifies as `model=table` without probing rows.
        assert_eq!(
            collection
                .get("entity_count")
                .and_then(crate::json::Value::as_i64),
            Some(0)
        );
        // Strict schema produces a typed column list from the contract.
        let schema = collection.get("schema").unwrap();
        let mode = schema
            .get("mode")
            .and_then(crate::json::Value::as_str)
            .expect("schema.mode");
        assert!(
            matches!(mode, "strict" | "semi_structured"),
            "table schema.mode unexpected: {mode}"
        );
        let columns = schema
            .get("columns")
            .and_then(crate::json::Value::as_array)
            .expect("schema.columns must be populated for tables");
        assert!(!columns.is_empty(), "table columns must be exposed");
        // Capability tags include table-specific actions.
        let caps: Vec<&str> = collection
            .get("capabilities")
            .and_then(crate::json::Value::as_array)
            .unwrap()
            .iter()
            .filter_map(|c| c.as_str())
            .collect();
        for required in ["select", "insert", "update", "delete", "create_index"] {
            assert!(
                caps.contains(&required),
                "table capabilities missing {required}: {caps:?}"
            );
        }
    }

    #[test]
    fn ui_metadata_document_contract() {
        let server = fresh_server();
        ddl(&server, "CREATE DOCUMENT notes");
        let payload = ui_metadata(&server, "notes");
        assert_metadata_envelope(&payload, "notes", "document");
        let caps: Vec<&str> = payload
            .get("collection")
            .unwrap()
            .get("capabilities")
            .and_then(crate::json::Value::as_array)
            .unwrap()
            .iter()
            .filter_map(|c| c.as_str())
            .collect();
        assert!(caps.contains(&"json_path"));
    }

    #[test]
    fn ui_metadata_queue_contract() {
        let server = fresh_server();
        ddl(&server, "CREATE QUEUE jobs");
        let payload = ui_metadata(&server, "jobs");
        assert_metadata_envelope(&payload, "jobs", "queue");

        let collection = payload.get("collection").unwrap();
        let actions = collection
            .get("actions")
            .and_then(crate::json::Value::as_object)
            .unwrap();
        for queue_action in ["push", "peek", "ack", "nack", "purge", "dlq_move"] {
            assert!(
                actions.contains_key(queue_action),
                "queue action {queue_action} missing"
            );
        }
        let model_specific = collection.get("model_specific").unwrap();
        assert!(
            model_specific.get("queue_mode").is_some(),
            "queue_mode must be exposed"
        );
    }

    #[test]
    fn ui_metadata_vector_contract() {
        let server = fresh_server();
        ddl(
            &server,
            "CREATE COLLECTION embeddings KIND vector.turbo DIM 8 METRIC cosine",
        );
        let payload = ui_metadata(&server, "embeddings");
        assert_metadata_envelope(&payload, "embeddings", "vector");
        let model_specific = payload
            .get("collection")
            .unwrap()
            .get("model_specific")
            .unwrap();
        assert_eq!(
            model_specific
                .get("dimension")
                .and_then(crate::json::Value::as_i64),
            Some(8)
        );
        assert_eq!(model_specific.get("metric"), Some(&crate::json!("cosine")));
        let actions = payload
            .get("collection")
            .unwrap()
            .get("actions")
            .and_then(crate::json::Value::as_object)
            .unwrap();
        assert!(actions.contains_key("search"));
        assert!(actions.contains_key("upsert"));
    }

    #[test]
    fn ui_metadata_graph_contract() {
        let server = fresh_server();
        ddl(&server, "CREATE GRAPH social");
        let payload = ui_metadata(&server, "social");
        assert_metadata_envelope(&payload, "social", "graph");
        let actions = payload
            .get("collection")
            .unwrap()
            .get("actions")
            .and_then(crate::json::Value::as_object)
            .unwrap();
        assert!(actions.contains_key("traverse"));
        assert!(actions.contains_key("subgraph"));
    }

    #[test]
    fn ui_metadata_kv_contract() {
        let server = fresh_server();
        ddl(&server, "CREATE KV sessions");
        let payload = ui_metadata(&server, "sessions");
        assert_metadata_envelope(&payload, "sessions", "kv");
        let actions = payload
            .get("collection")
            .unwrap()
            .get("actions")
            .and_then(crate::json::Value::as_object)
            .unwrap();
        for kv_action in ["increment", "compare_and_set", "list_by_prefix"] {
            assert!(
                actions.contains_key(kv_action),
                "kv action {kv_action} missing"
            );
        }
    }

    #[test]
    fn ui_metadata_timeseries_contract() {
        let server = fresh_server();
        ddl(&server, "CREATE TIMESERIES events");
        let payload = ui_metadata(&server, "events");
        assert_metadata_envelope(&payload, "events", "timeseries");
        let model_specific = payload
            .get("collection")
            .unwrap()
            .get("model_specific")
            .unwrap();
        assert!(model_specific.get("session_key").is_some());
        assert!(model_specific.get("session_gap_ms").is_some());
    }

    #[test]
    fn ui_metadata_empty_collection_classifies_without_rows() {
        // Acceptance criterion: empty collections classify by model
        // without probing data rows. We never insert any rows.
        let server = fresh_server();
        ddl(&server, "CREATE TABLE empty_t (id INTEGER PRIMARY KEY)");
        ddl(&server, "CREATE QUEUE empty_q");
        ddl(&server, "CREATE KV empty_kv");

        for (name, model) in [
            ("empty_t", "table"),
            ("empty_q", "queue"),
            ("empty_kv", "kv"),
        ] {
            let payload = ui_metadata(&server, name);
            let collection = payload.get("collection").unwrap();
            assert_eq!(collection.get("model"), Some(&crate::json!(model)));
            assert_eq!(
                collection
                    .get("entity_count")
                    .and_then(crate::json::Value::as_i64),
                Some(0),
                "empty collection {name} should report 0 entities without probing"
            );
        }
    }

    #[test]
    fn ui_metadata_not_found_is_authorization_safe() {
        let server = fresh_server();
        let response = server.route(request("/catalog/collections/does_not_exist"));
        assert_eq!(response.status, 404);
        let body: crate::json::Value =
            crate::json::from_slice(&response.body).expect("not-found JSON");
        // Authorization-safe envelope: identical for "absent" and
        // "not-visible-to-this-principal" so the endpoint cannot be
        // used to enumerate collections by probing names.
        assert_eq!(body.get("ok"), Some(&crate::json!(false)));
        assert_eq!(
            body.get("error"),
            Some(&crate::json!("not_found_or_not_visible"))
        );
    }

    // -----------------------------------------------------------------
    // #740 — Red UI security read contracts: /auth/tenants,
    // /auth/policies, /auth/can.
    // -----------------------------------------------------------------

    fn auth_server(require_auth: bool) -> (RedDBServer, std::sync::Arc<crate::auth::AuthStore>) {
        server_with_auth(crate::auth::AuthConfig {
            enabled: true,
            require_auth,
            ..crate::auth::AuthConfig::default()
        })
    }

    fn server_with_auth(
        config: crate::auth::AuthConfig,
    ) -> (RedDBServer, std::sync::Arc<crate::auth::AuthStore>) {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        let auth = std::sync::Arc::new(crate::auth::AuthStore::new(config));
        let server = RedDBServer::new(runtime).with_auth(std::sync::Arc::clone(&auth));
        (server, auth)
    }

    fn issue_token(
        auth: &crate::auth::AuthStore,
        tenant: Option<&str>,
        username: &str,
        role: crate::auth::Role,
    ) -> String {
        auth.create_user_in_tenant(tenant, username, "pw", role)
            .expect("create user");
        auth.authenticate_in_tenant(tenant, username, "pw")
            .expect("authenticate")
            .token
    }

    fn parse_json(body: &[u8]) -> crate::json::Value {
        crate::json::from_slice(body).expect("json parse")
    }

    fn attach_policy_json(auth: &crate::auth::AuthStore, user: &str, policy_json: &str) {
        let policy = crate::auth::policies::Policy::from_json_str(policy_json).unwrap();
        let policy_id = policy.id.clone();
        auth.put_policy(policy).unwrap();
        auth.attach_policy(
            crate::auth::store::PrincipalRef::User(crate::auth::UserId::platform(user)),
            &policy_id,
        )
        .unwrap();
    }

    #[test]
    fn auth_user_delete_honors_user_lifecycle_deny_policy() {
        let (server, auth) = auth_server(true);
        auth.create_user("cloud-admin", "pw", crate::auth::Role::Admin)
            .unwrap();
        let customer_token = issue_token(&auth, None, "customer-admin", crate::auth::Role::Admin);
        attach_policy_json(
            &auth,
            "customer-admin",
            r#"{"id":"customer-allow-all","version":1,"statements":[{"effect":"allow","actions":["*"],"resources":["*"]}]}"#,
        );
        attach_policy_json(
            &auth,
            "customer-admin",
            r#"{"id":"protect-cloud-admin","version":1,"statements":[{"effect":"deny","actions":["user:delete"],"resources":["user:cloud-admin"]}]}"#,
        );

        let response = server.route(request_with_bearer(
            "DELETE",
            "/auth/users/cloud-admin",
            Vec::new(),
            &customer_token,
        ));

        assert_eq!(
            response.status,
            403,
            "{}",
            String::from_utf8_lossy(&response.body)
        );
        assert!(auth.get_user(None, "cloud-admin").is_some());
    }

    #[test]
    fn iam_policy_delete_honors_policy_deny() {
        // Exercise the route without the operator token set by other tests.
        let _guard = crate::server::RED_ADMIN_TOKEN_ENV_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let _token = SecurityEnvGuard::unset("RED_ADMIN_TOKEN");
        let _token_file = SecurityEnvGuard::unset("RED_ADMIN_TOKEN_FILE");
        let (server, auth) = auth_server(true);
        let customer_token = issue_token(&auth, None, "customer-admin", crate::auth::Role::Admin);
        attach_policy_json(
            &auth,
            "customer-admin",
            r#"{"id":"customer-allow-all","version":1,"statements":[{"effect":"allow","actions":["*"],"resources":["*"]}]}"#,
        );
        attach_policy_json(
            &auth,
            "customer-admin",
            r#"{"id":"protect-cloud-admin","version":1,"statements":[{"effect":"deny","actions":["policy:drop"],"resources":["policy:protect-cloud-admin"]}]}"#,
        );

        let response = server.route(request_with_bearer(
            "DELETE",
            "/admin/policies/protect-cloud-admin",
            Vec::new(),
            &customer_token,
        ));

        assert_eq!(
            response.status,
            403,
            "{}",
            String::from_utf8_lossy(&response.body)
        );
        assert!(auth.get_policy("protect-cloud-admin").is_some());
    }

    /// `rich` and the group `bosses` have a policy for everything, the
    /// administrator `limited` has one for a single table.
    fn server_with_a_limited_admin() -> (RedDBServer, std::sync::Arc<crate::auth::AuthStore>, String)
    {
        let (server, auth) = auth_server(true);
        auth.create_user("rich", "pw", crate::auth::Role::Write)
            .unwrap();
        let limited = issue_token(&auth, None, "limited", crate::auth::Role::Admin);
        attach_policy_json(
            &auth,
            "rich",
            r#"{"id":"p-boss","version":1,"statements":[{"effect":"allow","actions":["*"],"resources":["*"]}]}"#,
        );
        attach_policy_json(
            &auth,
            "limited",
            r#"{"id":"p-narrow","version":1,"statements":[{"effect":"allow","actions":["select"],"resources":["table:plain"]}]}"#,
        );
        auth.attach_policy(
            crate::auth::store::PrincipalRef::Group("bosses".to_string()),
            "p-boss",
        )
        .unwrap();
        auth.set_enforcement_mode(crate::auth::enforcement_mode::PolicyEnforcementMode::PolicyOnly);
        (server, auth, limited)
    }

    #[test]
    fn a_limited_admin_gives_no_rights_it_does_not_have() {
        // Exercise the route without the operator token set by other tests.
        let _guard = crate::server::RED_ADMIN_TOKEN_ENV_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let _token = SecurityEnvGuard::unset("RED_ADMIN_TOKEN");
        let _token_file = SecurityEnvGuard::unset("RED_ADMIN_TOKEN_FILE");
        let (server, auth, limited) = server_with_a_limited_admin();
        let ask = |method: &str, path: &str, body: &str| {
            let request = request_with_bearer(method, path, body.as_bytes().to_vec(), &limited);
            let answer = server.route(request);
            let text = String::from_utf8_lossy(&answer.body).to_string();
            (answer.status, text)
        };
        let sql = |text: &str| ask("POST", "/query", &format!(r#"{{"query":"{text}"}}"#));

        for (method, path, body) in [
            (
                "POST",
                "/auth/api-keys",
                r#"{"username":"rich","name":"k","role":"read"}"#,
            ),
            (
                "POST",
                "/auth/users",
                r#"{"username":"second","password":"pw","role":"admin"}"#,
            ),
            ("PUT", "/admin/users/limited/groups/bosses", ""),
            ("PUT", "/admin/users/limited/groups/empty", ""),
            (
                "POST",
                "/admin/policies/migrate-mode",
                r#"{"target":"policy_only"}"#,
            ),
        ] {
            let answer = ask(method, path, body);
            assert_eq!(answer.0, 403, "{path}: {answer:?}");
        }
        for text in [
            "ALTER USER rich PASSWORD 'other'",
            "ALTER USER rich ENABLE",
            "ALTER USER limited ADD GROUP bosses",
            "CREATE USER second WITH PASSWORD 'pw' ROLE admin",
            "GRANT SELECT ON secret TO limited",
        ] {
            let answer = sql(text);
            assert!(
                answer.0 == 403 || answer.1.to_lowercase().contains("denied"),
                "{text}: {answer:?}"
            );
        }
        assert!(auth.get_user(None, "second").is_none());
        let id = crate::auth::UserId::platform("limited");
        assert!(auth.user_attributes(&id).groups.is_empty());

        // The work that gives nobody more rights goes on.
        for (path, body) in [
            (
                "/auth/api-keys",
                r#"{"username":"limited","name":"own","role":"admin"}"#,
            ),
            (
                "/auth/users",
                r#"{"username":"clerk","password":"pw","role":"write"}"#,
            ),
            (
                "/auth/api-keys",
                r#"{"username":"clerk","name":"k","role":"write"}"#,
            ),
        ] {
            let answer = ask("POST", path, body);
            assert_eq!(answer.0, 201, "{body}: {answer:?}");
        }
        for text in [
            "ALTER USER clerk PASSWORD 'other'",
            "ALTER USER rich DISABLE",
            "GRANT SELECT ON plain TO clerk",
        ] {
            let answer = sql(text);
            assert_eq!(answer.0, 200, "{text}: {answer:?}");
        }
    }

    #[test]
    fn a_ban_on_accounts_holds_for_the_keys_of_others() {
        let (server, auth, limited) = server_with_a_limited_admin();
        attach_policy_json(
            &auth,
            "limited",
            r#"{"id":"p-no-users","version":1,"statements":[{"effect":"deny","actions":["user:*"],"resources":["user:rich"]}]}"#,
        );
        let key = |user: &str| {
            auth.create_api_key(user, "k", crate::auth::Role::Read)
                .expect("key")
                .key
        };
        let (of_rich, own) = (key("rich"), key("limited"));
        let revoke = |key: &str| {
            let path = format!("/auth/api-keys/{key}");
            server
                .route(request_with_bearer("DELETE", &path, Vec::new(), &limited))
                .status
        };
        assert_eq!(revoke(&of_rich), 403);
        assert_eq!(revoke(&own), 200);
        assert_eq!(revoke(&own), 404);
        assert!(auth.validate_token_full(&of_rich).is_some());
    }

    #[test]
    fn the_admin_token_changes_policies_and_is_named_in_the_audit_log() {
        let _guard = crate::server::RED_ADMIN_TOKEN_ENV_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let _token = SecurityEnvGuard::unset("RED_ADMIN_TOKEN");
        let _token_file = SecurityEnvGuard::unset("RED_ADMIN_TOKEN_FILE");
        let (server, auth, limited) = server_with_a_limited_admin();
        let new = r#"{"id":"p-new","version":1,"statements":[{"effect":"allow","actions":["select"],"resources":["table:plain"]}]}"#;
        let put = |token: &str| {
            let body = new.as_bytes().to_vec();
            let request = request_with_bearer("PUT", "/admin/policies/p-new", body, token);
            server.route(request).status
        };

        // Without a configured token, no text stands for it.
        for value in [None, Some(""), Some("   ")] {
            match value {
                Some(value) => std::env::set_var("RED_ADMIN_TOKEN", value),
                None => std::env::remove_var("RED_ADMIN_TOKEN"),
            }
            for token in ["", " ", "admin-secret", limited.as_str()] {
                assert!(put(token) >= 400, "{value:?}, {token:?}");
            }
        }
        std::env::set_var("RED_ADMIN_TOKEN", "admin-secret");
        assert_eq!(put("wrong"), 401);
        assert!(auth.get_policy("p-new").is_none());

        assert_eq!(put("admin-secret"), 200);
        for (method, path) in [
            ("PUT", "/admin/users/rich/policies/p-new"),
            ("PUT", "/admin/users/rich/groups/staff"),
            ("DELETE", "/admin/users/rich/groups/staff"),
            ("DELETE", "/admin/users/rich/policies/p-new"),
            ("DELETE", "/admin/policies/p-new"),
        ] {
            let request = request_with_bearer(method, path, Vec::new(), "admin-secret");
            let answer = server.route(request);
            assert!(answer.status < 300, "{method} {path}: {}", answer.status);
        }
        let log = read_audit_log(&server);
        for action in [
            "iam/policy.put",
            "iam/policy.attach",
            "iam/group.add",
            "iam/group.remove",
            "iam/policy.detach",
            "iam/policy.drop",
        ] {
            assert!(
                log.lines()
                    .any(|line| line.contains(action) && line.contains("system:admin_token")),
                "{action}: {log}"
            );
        }
    }

    #[test]
    fn auth_tenants_platform_admin_sees_every_tenant() {
        let (server, auth) = auth_server(true);
        let admin_token = issue_token(&auth, None, "admin", crate::auth::Role::Admin);
        // Seed users in two tenants + one platform user.
        auth.create_user_in_tenant(Some("acme"), "alice", "pw", crate::auth::Role::Read)
            .unwrap();
        auth.create_user_in_tenant(Some("widgets"), "bob", "pw", crate::auth::Role::Read)
            .unwrap();

        let response = server.route(request_with_bearer(
            "GET",
            "/auth/tenants",
            Vec::new(),
            &admin_token,
        ));
        assert_eq!(
            response.status,
            200,
            "{}",
            String::from_utf8_lossy(&response.body)
        );

        let body = parse_json(&response.body);
        let tenants = body
            .get("tenants")
            .and_then(crate::json::Value::as_array)
            .expect("tenants array");
        let ids: Vec<Option<&str>> = tenants
            .iter()
            .map(|t| t.get("id").and_then(crate::json::Value::as_str))
            .collect();
        // Platform admin sees the implicit platform entry + every tenant.
        assert!(ids.contains(&None), "platform entry missing: {ids:?}");
        assert!(ids.contains(&Some("acme")), "acme missing: {ids:?}");
        assert!(ids.contains(&Some("widgets")), "widgets missing: {ids:?}");
    }

    #[test]
    fn auth_tenants_tenant_admin_sees_only_own_tenant() {
        let (server, auth) = auth_server(true);
        // Platform tenant has 'platform_user'; acme has 'alice_admin' as admin.
        auth.create_user_in_tenant(None, "platform_user", "pw", crate::auth::Role::Read)
            .unwrap();
        auth.create_user_in_tenant(Some("widgets"), "bob", "pw", crate::auth::Role::Read)
            .unwrap();
        let token = issue_token(&auth, Some("acme"), "alice_admin", crate::auth::Role::Admin);

        let response = server.route(request_with_bearer(
            "GET",
            "/auth/tenants",
            Vec::new(),
            &token,
        ));
        assert_eq!(
            response.status,
            200,
            "{}",
            String::from_utf8_lossy(&response.body)
        );
        let body = parse_json(&response.body);
        let tenants = body
            .get("tenants")
            .and_then(crate::json::Value::as_array)
            .unwrap();
        let ids: Vec<Option<&str>> = tenants
            .iter()
            .map(|t| t.get("id").and_then(crate::json::Value::as_str))
            .collect();
        assert_eq!(
            ids,
            vec![Some("acme")],
            "tenant admin must see only own tenant: {ids:?}"
        );
    }

    #[test]
    fn auth_tenants_non_admin_sees_only_self_scope() {
        let (server, auth) = auth_server(true);
        auth.create_user_in_tenant(Some("widgets"), "bob", "pw", crate::auth::Role::Read)
            .unwrap();
        let token = issue_token(&auth, Some("acme"), "carol", crate::auth::Role::Read);
        let response = server.route(request_with_bearer(
            "GET",
            "/auth/tenants",
            Vec::new(),
            &token,
        ));
        assert_eq!(response.status, 200);
        let body = parse_json(&response.body);
        let tenants = body
            .get("tenants")
            .and_then(crate::json::Value::as_array)
            .unwrap();
        let ids: Vec<Option<&str>> = tenants
            .iter()
            .map(|t| t.get("id").and_then(crate::json::Value::as_str))
            .collect();
        assert_eq!(ids, vec![Some("acme")]);
    }

    #[test]
    fn auth_tenants_unauthenticated_requires_auth() {
        let (server, _auth) = auth_server(true);
        let response = server.route(request("/auth/tenants"));
        // Routing middleware gates this — no bearer with require_auth on.
        assert_eq!(response.status, 401);
    }

    #[test]
    fn users_tenants_and_policies_need_a_login_where_it_is_optional() {
        let (server, auth) = auth_server(false);
        auth.create_user_in_tenant(Some("acme"), "alice", "pw", crate::auth::Role::Read)
            .unwrap();
        for path in [
            "/auth/users",
            "/v1/auth/users",
            "/auth/tenants",
            "/auth/tenants/acme/users",
            "/auth/policies",
        ] {
            let response = server.route(request(path));
            let text = String::from_utf8_lossy(&response.body).into_owned();
            assert_eq!(response.status, 401, "{path}: {text}");
            assert!(!text.contains("alice"), "{path}: {text}");
        }
        let token = issue_token(&auth, None, "root", crate::auth::Role::Admin);
        let users = server.route(request_with_bearer(
            "GET",
            "/auth/users",
            Vec::new(),
            &token,
        ));
        assert_eq!(users.status, 200);
        assert!(String::from_utf8_lossy(&users.body).contains("alice"));
    }

    #[test]
    fn auth_tenants_auth_disabled_returns_full_set() {
        // Authentication is off → platform-admin visibility.
        let (server, auth) = server_with_auth(crate::auth::AuthConfig {
            enabled: false,
            require_auth: false,
            ..crate::auth::AuthConfig::default()
        });
        auth.create_user_in_tenant(Some("acme"), "alice", "pw", crate::auth::Role::Read)
            .unwrap();
        let response = server.route(request("/auth/tenants"));
        assert_eq!(
            response.status,
            200,
            "{}",
            String::from_utf8_lossy(&response.body)
        );
        let body = parse_json(&response.body);
        let tenants = body
            .get("tenants")
            .and_then(crate::json::Value::as_array)
            .unwrap();
        let ids: Vec<Option<&str>> = tenants
            .iter()
            .map(|t| t.get("id").and_then(crate::json::Value::as_str))
            .collect();
        assert!(ids.contains(&Some("acme")));
    }

    #[test]
    fn auth_policies_platform_admin_sees_every_policy() {
        let (server, auth) = auth_server(true);
        let admin_token = issue_token(&auth, None, "admin", crate::auth::Role::Admin);
        // Two policies in different tenants.
        let policy_json = |id: &str, tenant: Option<&str>| {
            let tenant_field = match tenant {
                Some(t) => format!(",\"tenant\":\"{t}\""),
                None => String::new(),
            };
            format!(
                r#"{{"id":"{id}","version":1,"statements":[{{"effect":"Allow","actions":["*"],"resources":["*"]}}]{tenant_field}}}"#
            )
        };
        auth.put_policy(
            crate::auth::policies::Policy::from_json_str(&policy_json("p_platform", None)).unwrap(),
        )
        .unwrap();
        auth.put_policy(
            crate::auth::policies::Policy::from_json_str(&policy_json("p_acme", Some("acme")))
                .unwrap(),
        )
        .unwrap();
        auth.put_policy(
            crate::auth::policies::Policy::from_json_str(&policy_json(
                "p_widgets",
                Some("widgets"),
            ))
            .unwrap(),
        )
        .unwrap();

        let response = server.route(request_with_bearer(
            "GET",
            "/auth/policies",
            Vec::new(),
            &admin_token,
        ));
        assert_eq!(
            response.status,
            200,
            "{}",
            String::from_utf8_lossy(&response.body)
        );
        let body = parse_json(&response.body);
        let policies = body
            .get("policies")
            .and_then(crate::json::Value::as_array)
            .unwrap();
        let ids: Vec<&str> = policies
            .iter()
            .filter_map(|p| p.get("id").and_then(crate::json::Value::as_str))
            .collect();
        for required in ["p_platform", "p_acme", "p_widgets"] {
            assert!(
                ids.contains(&required),
                "platform admin missing {required}: {ids:?}"
            );
        }
    }

    #[test]
    fn auth_policies_tenant_admin_sees_own_plus_platform() {
        let (server, auth) = auth_server(true);
        let policy_json = |id: &str, tenant: Option<&str>| {
            let tenant_field = match tenant {
                Some(t) => format!(",\"tenant\":\"{t}\""),
                None => String::new(),
            };
            format!(
                r#"{{"id":"{id}","version":1,"statements":[{{"effect":"Allow","actions":["*"],"resources":["*"]}}]{tenant_field}}}"#
            )
        };
        auth.put_policy(
            crate::auth::policies::Policy::from_json_str(&policy_json("p_platform", None)).unwrap(),
        )
        .unwrap();
        auth.put_policy(
            crate::auth::policies::Policy::from_json_str(&policy_json("p_acme", Some("acme")))
                .unwrap(),
        )
        .unwrap();
        auth.put_policy(
            crate::auth::policies::Policy::from_json_str(&policy_json(
                "p_widgets",
                Some("widgets"),
            ))
            .unwrap(),
        )
        .unwrap();
        let token = issue_token(&auth, Some("acme"), "alice_admin", crate::auth::Role::Admin);

        let response = server.route(request_with_bearer(
            "GET",
            "/auth/policies",
            Vec::new(),
            &token,
        ));
        assert_eq!(response.status, 200);
        let body = parse_json(&response.body);
        let policies = body
            .get("policies")
            .and_then(crate::json::Value::as_array)
            .unwrap();
        let ids: Vec<&str> = policies
            .iter()
            .filter_map(|p| p.get("id").and_then(crate::json::Value::as_str))
            .collect();
        assert!(
            ids.contains(&"p_platform"),
            "platform policy hidden: {ids:?}"
        );
        assert!(ids.contains(&"p_acme"), "own tenant policy hidden: {ids:?}");
        assert!(
            !ids.contains(&"p_widgets"),
            "leaked other-tenant policy: {ids:?}"
        );
    }

    #[test]
    fn auth_can_batch_returns_results_per_check() {
        let (server, auth) = auth_server(true);
        let admin_token = issue_token(&auth, None, "admin", crate::auth::Role::Admin);
        // Attach allow-all so admin user has a matching Allow.
        auth.put_policy(
            crate::auth::policies::Policy::from_json_str(
                r#"{"id":"allow_all","version":1,"statements":[{"effect":"Allow","actions":["*"],"resources":["*"]}]}"#,
            )
            .unwrap(),
        )
        .unwrap();
        auth.attach_policy(
            crate::auth::store::PrincipalRef::User(crate::auth::UserId::from_parts(None, "admin")),
            "allow_all",
        )
        .unwrap();

        let body = br#"{"checks":[
            {"action":"read","resource":{"kind":"collection","name":"accounts"}},
            {"action":"delete","resource":{"kind":"collection","name":"audit"}}
        ]}"#
        .to_vec();
        let response = server.route(request_with_bearer("POST", "/auth/can", body, &admin_token));
        assert_eq!(
            response.status,
            200,
            "{}",
            String::from_utf8_lossy(&response.body)
        );
        let body = parse_json(&response.body);
        let results = body
            .get("results")
            .and_then(crate::json::Value::as_array)
            .expect("results array");
        assert_eq!(results.len(), 2);
        for r in results {
            assert_eq!(r.get("allowed"), Some(&crate::json!(true)));
            assert!(
                r.get("reason")
                    .and_then(crate::json::Value::as_str)
                    .is_some(),
                "reason must be present and a string: {r:?}"
            );
        }
    }

    #[test]
    fn auth_can_denies_when_no_matching_policy_in_policy_only_mode() {
        let (server, auth) = auth_server(true);
        auth.set_enforcement_mode(crate::auth::enforcement_mode::PolicyEnforcementMode::PolicyOnly);
        let token = issue_token(&auth, Some("acme"), "alice", crate::auth::Role::Read);

        let body = br#"{"checks":[
            {"action":"write","resource":{"kind":"collection","name":"secret"}}
        ]}"#
        .to_vec();
        let response = server.route(request_with_bearer("POST", "/auth/can", body, &token));
        assert_eq!(response.status, 200);
        let body = parse_json(&response.body);
        let result = &body
            .get("results")
            .and_then(crate::json::Value::as_array)
            .unwrap()[0];
        assert_eq!(result.get("allowed"), Some(&crate::json!(false)));
        let reason = result
            .get("reason")
            .and_then(crate::json::Value::as_str)
            .unwrap();
        assert!(
            reason.contains("default deny") || reason.starts_with("deny"),
            "reason should explain the deny: {reason}"
        );
    }

    #[test]
    fn auth_can_accepts_single_check_form() {
        let (server, auth) = auth_server(true);
        let token = issue_token(&auth, None, "admin", crate::auth::Role::Admin);
        let body =
            br#"{"action":"read","resource":{"kind":"collection","name":"accounts"}}"#.to_vec();
        let response = server.route(request_with_bearer("POST", "/auth/can", body, &token));
        assert_eq!(
            response.status,
            200,
            "{}",
            String::from_utf8_lossy(&response.body)
        );
        let body = parse_json(&response.body);
        let results = body
            .get("results")
            .and_then(crate::json::Value::as_array)
            .expect("results array");
        assert_eq!(results.len(), 1, "single-check form must yield one result");
    }

    #[test]
    fn auth_can_unauthenticated_requires_auth() {
        let (server, _auth) = auth_server(true);
        let body = br#"{"checks":[{"action":"read","resource":{"kind":"collection","name":"x"}}]}"#
            .to_vec();
        let response = server.route(request_with("POST", "/auth/can", body));
        // Gated by the routing middleware before reaching the handler.
        assert_eq!(response.status, 401);
    }

    #[test]
    fn auth_can_auth_disabled_returns_results() {
        let (server, _auth) = auth_server(false);
        let body = br#"{"checks":[{"action":"read","resource":{"kind":"collection","name":"x"}}]}"#
            .to_vec();
        let response = server.route(request_with("POST", "/auth/can", body));
        assert_eq!(
            response.status,
            200,
            "{}",
            String::from_utf8_lossy(&response.body)
        );
        let body = parse_json(&response.body);
        let results = body
            .get("results")
            .and_then(crate::json::Value::as_array)
            .unwrap();
        assert_eq!(results.len(), 1);
    }

    #[test]
    fn ui_metadata_readiness_exact_arm_still_wins() {
        // The exact-match arm for `/catalog/collections/readiness`
        // must not be shadowed by the new dynamic strip_prefix
        // handler (#736). Hitting it must keep returning the
        // readiness payload, not a 404 from the metadata handler.
        let server = fresh_server();
        let response = server.route(request("/catalog/collections/readiness"));
        assert_eq!(
            response.status,
            200,
            "readiness arm must still match: {}",
            String::from_utf8_lossy(&response.body)
        );
    }

    // ───────────────── Issue #760 — output streaming (NDJSON) ─────────────────

    fn ndjson_query(server: &RedDBServer, query: &str) -> Vec<u8> {
        let mut request = request_with(
            "POST",
            "/query",
            format!(r#"{{"query":"{query}"}}"#).into_bytes(),
        );
        request
            .headers
            .insert("accept".to_string(), "application/x-ndjson".to_string());
        let mut buf: Vec<u8> = Vec::new();
        let handled = server
            .try_route_streaming(&request, &mut buf)
            .expect("streaming dispatch");
        assert!(handled, "Accept: application/x-ndjson should be streamed");
        buf
    }

    fn split_response(raw: &[u8]) -> (String, Vec<u8>) {
        let pos = raw
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .expect("header terminator");
        (
            String::from_utf8_lossy(&raw[..pos]).to_string(),
            raw[pos + 4..].to_vec(),
        )
    }

    fn decode_chunked_body(body: &[u8]) -> Vec<u8> {
        // Tiny ad-hoc chunked decoder for the HTTP/1.1 framing we
        // emit in `output_stream::write_chunk`. Sufficient for tests
        // — does not handle trailers or chunk extensions.
        let mut out = Vec::new();
        let mut i = 0;
        while i < body.len() {
            let crlf = body[i..]
                .windows(2)
                .position(|w| w == b"\r\n")
                .expect("chunk size line terminator");
            let size_hex = std::str::from_utf8(&body[i..i + crlf]).expect("utf8 hex");
            let size = usize::from_str_radix(size_hex.trim(), 16).expect("hex chunk size");
            i += crlf + 2;
            if size == 0 {
                break;
            }
            out.extend_from_slice(&body[i..i + size]);
            i += size + 2; // skip trailing \r\n
        }
        out
    }

    #[test]
    fn wants_ndjson_response_matches_canonical_and_alternates() {
        let mut headers = BTreeMap::new();
        assert!(!wants_ndjson_response(&headers));

        headers.insert("accept".to_string(), "application/json".to_string());
        assert!(!wants_ndjson_response(&headers));

        for accept in &[
            "application/x-ndjson",
            "application/ndjson",
            "text/ndjson",
            "Application/X-NDJSON",
            "application/x-ndjson; q=1.0",
            "text/html, application/x-ndjson;q=0.9",
        ] {
            headers.insert("accept".to_string(), (*accept).to_string());
            assert!(wants_ndjson_response(&headers), "Accept={accept}");
        }
    }

    #[test]
    fn ndjson_round_trip_emits_row_lines_and_end_envelope() {
        // End-to-end acceptance criterion #1 — NDJSON wire shape.
        let server = fresh_server();
        let raw = ndjson_query(&server, "SELECT 1 as n");
        let (head, body) = split_response(&raw);
        assert!(
            head.contains("Content-Type: application/x-ndjson"),
            "headers should advertise NDJSON: {head}"
        );
        assert!(
            head.contains("Transfer-Encoding: chunked"),
            "headers should advertise chunked transfer: {head}"
        );
        let decoded = decode_chunked_body(&body);
        let text = String::from_utf8(decoded).expect("ndjson body is utf8");
        let mut lines: Vec<&str> = text.lines().collect();
        let end_line = lines.pop().expect("at least one line");
        assert!(
            end_line.starts_with("{\"end\":"),
            "last line must be end envelope: {end_line}"
        );
        // Issue #766 — first line is the open_ack envelope.
        let open_ack = lines.remove(0);
        assert!(
            open_ack.starts_with("{\"open_ack\":"),
            "first line must be open_ack: {open_ack}"
        );
        assert!(
            open_ack.contains("\"resumable\":"),
            "open_ack must carry resumable flag: {open_ack}"
        );
        assert!(
            !lines.is_empty(),
            "expected at least one row line before end: {text}"
        );
        for row_line in &lines {
            assert!(
                row_line.starts_with("{\"row\":"),
                "non-terminal line must be a row envelope: {row_line}"
            );
        }
    }

    #[test]
    fn ndjson_path_does_not_regress_non_streaming_query() {
        // Acceptance criterion #3 — without the streaming Accept the
        // legacy materialising path keeps the prior wire shape.
        let server = fresh_server();
        let request = request_with("POST", "/query", br#"{"query":"SELECT 1 as n"}"#.to_vec());
        let mut buf: Vec<u8> = Vec::new();
        let handled = server
            .try_route_streaming(&request, &mut buf)
            .expect("dispatch");
        assert!(!handled, "no Accept header → no streaming dispatch");

        let response = server.route(request);
        assert_eq!(response.status, 200);
        let body = String::from_utf8_lossy(&response.body);
        assert!(
            body.contains("\"ok\":true"),
            "legacy shape preserved: {body}"
        );
        assert!(
            body.contains("\"descriptor\":"),
            "descriptor metadata still present: {body}"
        );
    }

    #[test]
    fn streams_run_outside_the_transaction_of_another_connection() {
        // A stream has its own connection, so a `BEGIN` elsewhere neither
        // blocks it nor shows it unsaved rows, and cannot undo what it writes.
        let server = fresh_server();
        let run = |sql: &str| server.runtime.execute_query(sql).expect(sql);
        run("CREATE TABLE streamed (id INTEGER)");
        run("BEGIN");
        run("INSERT INTO streamed (id) VALUES (760001760)");

        let text = String::from_utf8(dispatch_streaming(
            &server,
            &ndjson_request_with_bearer("SELECT id FROM streamed", None),
        ))
        .expect("utf8");
        assert!(text.starts_with("HTTP/1.1 200"), "{text}");
        assert!(!text.contains("760001760"), "unsaved row: {text}");

        let input = dispatch_input_stream(
            &server,
            "{\"open\":{\"target\":\"streamed\",\"columns\":[\"id\"]}}\n{\"row\":{\"id\":42}}\n",
        );
        let text = String::from_utf8_lossy(&input);
        assert!(text.starts_with("HTTP/1.1 200"), "{text}");

        run("ROLLBACK");
        let rows = run("SELECT id FROM streamed").result.records;
        assert_eq!(rows.len(), 1, "the streamed row stays: {rows:?}");
    }

    #[test]
    fn ndjson_begin_is_an_error() {
        let server = fresh_server();
        let text = String::from_utf8(dispatch_streaming(
            &server,
            &ndjson_request_with_bearer("BEGIN", None),
        ))
        .expect("utf8");
        assert!(text.contains("open transaction"), "{text}");
    }

    #[test]
    fn http_begin_is_refused_and_keeps_the_rows_of_others() {
        let server = fresh_server();
        let query = |sql: &str| {
            let body = format!(r#"{{"query":"{sql}"}}"#).into_bytes();
            server.route(request_with("POST", "/query", body))
        };
        assert_eq!(query("CREATE TABLE orders (id INTEGER)").status, 200);

        let begin = query("BEGIN");
        let text = String::from_utf8_lossy(&begin.body);
        assert_eq!(begin.status, 400, "{text}");
        assert!(text.contains("transaction_left_open"), "{text}");

        assert_eq!(query("INSERT INTO orders (id) VALUES (1)").status, 200);
        query("ROLLBACK");
        let rows = server
            .runtime
            .execute_query("SELECT id FROM orders")
            .expect("orders")
            .result
            .records;
        assert_eq!(rows.len(), 1, "{rows:?}");
    }

    // ───────────────── Issue #761 / S2 — capacity guard ─────────────────

    fn ndjson_request_with_bearer(server_query: &str, token: Option<&str>) -> HttpRequest {
        let mut request = request_with(
            "POST",
            "/query",
            format!(r#"{{"query":"{server_query}"}}"#).into_bytes(),
        );
        request
            .headers
            .insert("accept".to_string(), "application/x-ndjson".to_string());
        if let Some(token) = token {
            request
                .headers
                .insert("authorization".to_string(), format!("Bearer {token}"));
        }
        request
    }

    fn dispatch_streaming(server: &RedDBServer, request: &HttpRequest) -> Vec<u8> {
        let mut buf: Vec<u8> = Vec::new();
        let handled = server
            .try_route_streaming(request, &mut buf)
            .expect("streaming dispatch");
        assert!(handled);
        buf
    }

    #[test]
    fn ndjson_global_capacity_exhausted_returns_429_with_structured_body() {
        // Acceptance criterion #1 + #6 — global cap fires with
        // `server_stream_capacity_exhausted`, HTTP 429, Retry-After,
        // and a structured body carrying `limit` and `current`.
        let server = fresh_server();
        server
            .runtime
            .execute_query("SET CONFIG stream.max_global = 1")
            .expect("set global cap");
        server
            .runtime
            .execute_query("SET CONFIG stream.max_per_principal = 1")
            .expect("set per-principal cap");

        // Manually hold one slot to simulate an in-flight stream.
        let cap_registry = Arc::clone(server.stream_capacity());
        let _hold = cap_registry.try_acquire("anon", 1, 1).expect("first slot");

        let request = ndjson_request_with_bearer("SELECT 1", None);
        let raw = dispatch_streaming(&server, &request);
        let text = String::from_utf8_lossy(&raw);
        assert!(
            text.starts_with("HTTP/1.1 429"),
            "expected 429 refusal, got: {text}"
        );
        assert!(
            text.contains("Retry-After: 1"),
            "Retry-After header missing: {text}"
        );
        assert!(
            text.contains("server_stream_capacity_exhausted"),
            "structured code missing: {text}"
        );
        assert!(text.contains("\"limit\":1"), "limit missing: {text}");
        assert!(text.contains("\"current\":1"), "current missing: {text}");
    }

    #[test]
    fn only_the_token_names_the_caller() {
        let named = |extra: &[(&str, &str)]| {
            super::super::routing::principal_for(
                &extra
                    .iter()
                    .map(|(name, value)| (name.to_string(), value.to_string()))
                    .collect(),
            )
        };
        let token = ("authorization", "Bearer a-token");
        assert_eq!(
            named(&[token, ("x-reddb-replica-id", "1")]),
            named(&[token])
        );
        assert_ne!(named(&[("authorization", "Bearer other")]), named(&[token]));
        assert_eq!(named(&[("x-reddb-replica-id", "1")]), "anon");
    }

    #[test]
    fn ndjson_per_principal_capacity_isolated_across_principals() {
        // Acceptance criteria #2 + #3 — Alice's quota does not affect
        // Bob, and Alice's overflow is refused with
        // `principal_stream_quota_exhausted` even though global has
        // room.
        let server = fresh_server();
        server
            .runtime
            .execute_query("SET CONFIG stream.max_global = 100")
            .expect("set global cap");
        server
            .runtime
            .execute_query("SET CONFIG stream.max_per_principal = 1")
            .expect("set per-principal cap");

        let cap_registry = Arc::clone(server.stream_capacity());
        // Pre-load: Alice's single slot already held.
        let alice_principal = super::super::routing::principal_for(&{
            let mut h = BTreeMap::new();
            h.insert(
                "authorization".to_string(),
                "Bearer alice-token".to_string(),
            );
            h
        });
        let _hold = cap_registry
            .try_acquire(&alice_principal, 100, 1)
            .expect("Alice's first slot");

        // Alice's second open is refused with the principal-scoped code.
        let alice_request = ndjson_request_with_bearer("SELECT 1", Some("alice-token"));
        let raw = dispatch_streaming(&server, &alice_request);
        let text = String::from_utf8_lossy(&raw);
        assert!(
            text.starts_with("HTTP/1.1 429"),
            "expected 429, got: {text}"
        );
        assert!(
            text.contains("principal_stream_quota_exhausted"),
            "expected per-principal code: {text}"
        );
        assert!(text.contains("\"principal\":"), "principal missing: {text}");

        // Bob is unaffected — his stream completes with 200.
        let bob_request = ndjson_request_with_bearer("SELECT 1 as n", Some("bob-token"));
        let raw = dispatch_streaming(&server, &bob_request);
        let text = String::from_utf8_lossy(&raw);
        assert!(
            text.starts_with("HTTP/1.1 200"),
            "Bob should not be affected by Alice's quota: {text}"
        );
    }

    #[test]
    fn ndjson_capacity_slot_released_on_stream_end() {
        // Acceptance criterion #4 — releasing a slot on stream end
        // (normal completion) frees it for both counters. After a
        // successful round-trip the same principal can open a new
        // stream against a cap-of-1 configuration.
        let server = fresh_server();
        server
            .runtime
            .execute_query("SET CONFIG stream.max_global = 1")
            .expect("set global cap");
        server
            .runtime
            .execute_query("SET CONFIG stream.max_per_principal = 1")
            .expect("set per-principal cap");

        for _ in 0..3 {
            let request = ndjson_request_with_bearer("SELECT 1 as n", Some("solo-token"));
            let raw = dispatch_streaming(&server, &request);
            let text = String::from_utf8_lossy(&raw);
            assert!(
                text.starts_with("HTTP/1.1 200"),
                "slot was not released between streams: {text}"
            );
        }
        let (global, per_principal) = server.stream_capacity().snapshot();
        assert_eq!(global, 0, "global counter leaked across streams");
        assert!(
            per_principal.is_empty(),
            "per-principal map leaked: {per_principal:?}"
        );
    }

    // ───────────────── Issue #763 / S4 — input streaming (NDJSON) ─────────────────

    fn input_stream_request(body: &str) -> HttpRequest {
        let mut request = request_with("POST", "/streams/input", body.as_bytes().to_vec());
        request.headers.insert(
            "content-type".to_string(),
            "application/x-ndjson".to_string(),
        );
        request
    }

    fn dispatch_input_stream(server: &RedDBServer, body: &str) -> Vec<u8> {
        let request = input_stream_request(body);
        let mut buf: Vec<u8> = Vec::new();
        let handled = server
            .try_route_streaming(&request, &mut buf)
            .expect("streaming dispatch");
        assert!(
            handled,
            "POST /streams/input with x-ndjson should be streamed"
        );
        buf
    }

    #[test]
    fn ndjson_input_round_trip_commits_rows_and_returns_end_envelope() {
        // Acceptance criterion #1 — round-trip NDJSON insert. After the
        // stream ends every row is visible to non-streaming readers
        // (criterion #2 — chunked auto-commit is durable).
        let server = fresh_server();
        ddl(
            &server,
            "CREATE TABLE rows763 (id INTEGER PRIMARY KEY, name TEXT)",
        );

        let body = concat!(
            "{\"open\":{\"target\":\"rows763\",\"columns\":[\"id\",\"name\"]}}\n",
            "{\"row\":{\"id\":1,\"name\":\"alice\"}}\n",
            "{\"row\":{\"id\":2,\"name\":\"bob\"}}\n",
            "{\"row\":{\"id\":3,\"name\":\"carol\"}}\n",
        );
        let raw = dispatch_input_stream(&server, body);
        let (head, body_bytes) = split_response(&raw);
        assert!(
            head.contains("Content-Type: application/x-ndjson"),
            "headers should advertise NDJSON: {head}"
        );
        let decoded = decode_chunked_body(&body_bytes);
        let text = String::from_utf8(decoded).expect("ndjson body is utf8");
        // Acceptance criterion #4 — server is silent on success: the
        // only frame in the body is the terminal `{"end": …}` line.
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(
            lines.len(),
            1,
            "server should emit exactly one frame on success: {text}"
        );
        let end_line = lines[0];
        assert!(
            end_line.starts_with("{\"end\":"),
            "single line must be end envelope: {end_line}"
        );
        assert!(end_line.contains("\"row_count\":3"));

        // Acceptance criterion #1 + #2 — rows are durable / visible.
        let response = server.route(request_with(
            "POST",
            "/query",
            br#"{"query":"SELECT id, name FROM rows763"}"#.to_vec(),
        ));
        assert_eq!(response.status, 200);
        let body_text = String::from_utf8_lossy(&response.body);
        assert!(body_text.contains("alice"), "alice missing: {body_text}");
        assert!(body_text.contains("bob"), "bob missing: {body_text}");
        assert!(body_text.contains("carol"), "carol missing: {body_text}");
    }

    #[test]
    fn ndjson_input_malformed_row_terminates_with_error_envelope() {
        // Acceptance criterion #3 — malformed row terminates the stream
        // with a structured error envelope carrying chunk seq + reason
        // + recoverable_rid. Earlier rows up to the failure remain
        // visible.
        let server = fresh_server();
        ddl(
            &server,
            "CREATE TABLE rows763_err (id INTEGER PRIMARY KEY, name TEXT)",
        );
        // Force per-chunk-of-1 commits so the row before the malformed
        // one is durably committed before the failure point.
        server
            .runtime
            .execute_query("SET CONFIG stream.chunk.max_rows = 1")
            .expect("set chunk size");

        let body = concat!(
            "{\"open\":{\"target\":\"rows763_err\",\"columns\":[\"id\",\"name\"]}}\n",
            "{\"row\":{\"id\":1,\"name\":\"alice\"}}\n",
            "not valid json at all\n",
            "{\"row\":{\"id\":3,\"name\":\"carol\"}}\n",
        );
        let raw = dispatch_input_stream(&server, body);
        let (_head, body_bytes) = split_response(&raw);
        let decoded = decode_chunked_body(&body_bytes);
        let text = String::from_utf8(decoded).expect("utf8");
        let last = text.lines().last().unwrap_or("");
        assert!(
            last.starts_with("{\"error\":"),
            "stream must end with error envelope: {text}"
        );
        assert!(last.contains("\"code\":\"invalid_row\""));
        assert!(last.contains("\"chunk_seq\":"));
        assert!(last.contains("\"recoverable_rid\":"));

        // Acceptance criterion #3 — alice survives the mid-stream failure.
        let response = server.route(request_with(
            "POST",
            "/query",
            br#"{"query":"SELECT id, name FROM rows763_err"}"#.to_vec(),
        ));
        let body_text = String::from_utf8_lossy(&response.body);
        assert!(
            body_text.contains("alice"),
            "alice should survive the failure: {body_text}"
        );
        assert!(
            !body_text.contains("carol"),
            "carol after the failure must not be committed: {body_text}"
        );
    }

    #[test]
    fn ndjson_input_rejects_unsafe_identifier_before_streaming_headers() {
        // SQL-injection guard: identifiers must match the safe
        // character class. A crafted target/column name returns a
        // non-streaming 400 so the failure is unmistakable.
        let server = fresh_server();
        let body = "{\"open\":{\"target\":\"rows; DROP TABLE x\",\"columns\":[\"id\"]}}\n";
        let request = input_stream_request(body);
        let mut buf: Vec<u8> = Vec::new();
        let handled = server
            .try_route_streaming(&request, &mut buf)
            .expect("dispatch");
        assert!(handled);
        let text = String::from_utf8_lossy(&buf);
        assert!(
            text.starts_with("HTTP/1.1 400"),
            "expected 400 refusal, got: {text}"
        );
        assert!(text.contains("safe identifier"), "message: {text}");
    }

    #[test]
    fn ndjson_invalid_query_surfaces_structured_error_line() {
        // Acceptance criterion #2 — mid-stream failures surface as
        // structured NDJSON error envelopes, not silent disconnects.
        let server = fresh_server();
        let raw = ndjson_query(&server, "SELECT NOT_A_REAL_COLUMN FROM nowhere");
        let (_head, body) = split_response(&raw);
        let decoded = decode_chunked_body(&body);
        let text = String::from_utf8(decoded).expect("utf8");
        assert!(
            text.lines().any(|l| l.starts_with("{\"error\":")),
            "expected an error envelope in the stream: {text}"
        );
        assert!(
            text.lines().last().unwrap_or("").starts_with("{\"end\":"),
            "stream must still close with an end envelope: {text}"
        );
    }

    // ───────────── Issue #766 / S7 — resume coordinator ─────────────

    fn ndjson_query_body(server: &RedDBServer, body: Vec<u8>) -> Vec<u8> {
        let mut request = request_with("POST", "/query", body);
        request
            .headers
            .insert("accept".to_string(), "application/x-ndjson".to_string());
        let mut buf: Vec<u8> = Vec::new();
        let handled = server
            .try_route_streaming(&request, &mut buf)
            .expect("streaming dispatch");
        assert!(handled);
        buf
    }

    fn decode_ndjson(raw: &[u8]) -> Vec<String> {
        let (_head, body) = split_response(raw);
        let decoded = decode_chunked_body(&body);
        String::from_utf8(decoded)
            .expect("ndjson utf8")
            .lines()
            .map(str::to_string)
            .collect()
    }

    fn extract_json_field(line: &str, key: &str) -> Option<String> {
        // Crude extractor sufficient for tests; finds `"key":`<value> up
        // to the next `,` or `}` boundary at the same depth (no nesting).
        let needle = format!("\"{key}\":");
        let start = line.find(&needle)? + needle.len();
        let tail = &line[start..];
        let mut depth_obj = 0;
        let mut depth_arr = 0;
        let mut in_str = false;
        let mut escape = false;
        let mut end = tail.len();
        for (i, ch) in tail.char_indices() {
            if escape {
                escape = false;
                continue;
            }
            match ch {
                '\\' if in_str => escape = true,
                '"' => in_str = !in_str,
                '{' if !in_str => depth_obj += 1,
                '}' if !in_str => {
                    if depth_obj == 0 {
                        end = i;
                        break;
                    }
                    depth_obj -= 1;
                }
                '[' if !in_str => depth_arr += 1,
                ']' if !in_str => depth_arr -= 1,
                ',' if !in_str && depth_obj == 0 && depth_arr == 0 => {
                    end = i;
                    break;
                }
                _ => {}
            }
        }
        Some(tail[..end].trim().trim_matches('"').to_string())
    }

    #[test]
    fn ndjson_open_ack_marks_resumable_for_plain_select() {
        // Acceptance criterion #1 — OpenAck signals resumable: true
        // for an RID-ordered SELECT.
        let server = fresh_server();
        ddl(
            &server,
            "CREATE TABLE rows766 (id INTEGER PRIMARY KEY, name TEXT)",
        );
        ddl(
            &server,
            "INSERT INTO rows766 (id, name) VALUES (1, 'a'), (2, 'b')",
        );

        let raw = ndjson_query(&server, "SELECT id, name FROM rows766");
        let lines = decode_ndjson(&raw);
        let open_ack = &lines[0];
        assert!(
            open_ack.starts_with("{\"open_ack\":"),
            "first line must be open_ack: {open_ack}"
        );
        assert!(
            open_ack.contains("\"resumable\":true"),
            "plain SELECT should be resumable: {open_ack}"
        );
    }

    #[test]
    fn ndjson_rows_keep_their_order_with_any_space_in_order_by() {
        let server = fresh_server();
        ddl(&server, "CREATE TABLE sorted (id INTEGER, name TEXT)");
        ddl(
            &server,
            "INSERT INTO sorted (id, name) VALUES (1, 'c'), (2, 'a'), (3, 'b')",
        );
        for by in ["ORDER BY", "ORDER  BY", r"ORDER\nBY", "ORDER /* x */ BY"] {
            let raw = ndjson_query(&server, &format!("SELECT name FROM sorted {by} name"));
            let names: Vec<_> = decode_ndjson(&raw)
                .into_iter()
                .filter(|line| line.starts_with("{\"row\":"))
                .collect();
            assert_eq!(names.len(), 3, "{by}: {names:?}");
            for (line, name) in names.iter().zip(["a", "b", "c"]) {
                assert!(line.contains(&format!("\"{name}\"")), "{by}: {names:?}");
            }
        }
    }

    #[test]
    fn ndjson_open_ack_marks_non_resumable_for_aggregation() {
        // Acceptance criterion #1 — aggregations are not resumable.
        let server = fresh_server();
        ddl(
            &server,
            "CREATE TABLE rows766_agg (id INTEGER PRIMARY KEY, name TEXT)",
        );
        ddl(
            &server,
            "INSERT INTO rows766_agg (id, name) VALUES (1, 'a')",
        );

        let raw = ndjson_query(&server, "SELECT COUNT(*) FROM rows766_agg");
        let lines = decode_ndjson(&raw);
        let open_ack = &lines[0];
        assert!(
            open_ack.contains("\"resumable\":false"),
            "aggregation must not be resumable: {open_ack}"
        );
    }

    #[test]
    fn ndjson_resume_continues_from_resume_after_rid_when_hash_matches() {
        // Acceptance criterion #2 — happy-path resume. Open a stream,
        // record the row hash for the prefix, then re-open with
        // `resume_after_rid` + matching `prefix_hash` and observe only
        // the suffix rows being delivered.
        let server = fresh_server();
        ddl(
            &server,
            "CREATE TABLE rows766_res (id INTEGER PRIMARY KEY, name TEXT)",
        );
        ddl(
            &server,
            "INSERT INTO rows766_res (id, name) VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd')",
        );

        // Open #1 — full stream, capture snapshot_lsn and per-row rids.
        let raw = ndjson_query(&server, "SELECT id, name FROM rows766_res");
        let lines = decode_ndjson(&raw);
        let open_ack = lines.first().expect("open_ack");
        let snapshot_lsn: u64 = extract_json_field(open_ack, "snapshot_lsn")
            .expect("snapshot_lsn")
            .parse()
            .expect("snapshot_lsn integer");

        // Extract row lines (excluding open_ack and end).
        let row_lines: Vec<&str> = lines
            .iter()
            .filter(|l| l.starts_with("{\"row\":"))
            .map(String::as_str)
            .collect();
        assert!(row_lines.len() >= 2, "need ≥2 rows: {lines:?}");

        // Pick the rid of the first row as the resume boundary —
        // resume should deliver rows with rid > that value.
        let first_row = row_lines[0];
        let rid_str = extract_json_field(first_row, "rid").expect("rid present in row metadata");
        let resume_after_rid: u64 = rid_str.parse().expect("rid integer");

        // Compute prefix_hash by hashing the first row's exact bytes.
        use crate::server::output_stream::PrefixHasher;
        let mut hasher = PrefixHasher::new();
        hasher.update(first_row.as_bytes());
        let prefix_hash = hasher.finalize_hex();

        // Resume.
        let body = format!(
            "{{\"query\":\"SELECT id, name FROM rows766_res\",\"resume\":{{\"snapshot_lsn\":{snapshot_lsn},\"resume_after_rid\":{resume_after_rid},\"prefix_hash\":\"{prefix_hash}\"}}}}"
        );
        let raw = ndjson_query_body(&server, body.into_bytes());
        let lines = decode_ndjson(&raw);
        let row_count_in_resume = lines.iter().filter(|l| l.starts_with("{\"row\":")).count();
        let suffix_expected = row_lines.len() - 1;
        assert_eq!(
            row_count_in_resume, suffix_expected,
            "resume delivered wrong row count: lines={lines:?}"
        );
        let end_line = lines.last().expect("end envelope");
        assert!(
            end_line.contains(&format!("\"row_count\":{suffix_expected}")),
            "end row_count must match suffix length: {end_line}"
        );
        assert!(
            !lines.iter().any(|l| l.starts_with("{\"error\":")),
            "happy-path resume must not emit an error envelope: {lines:?}"
        );
    }

    // ───────────── Issue #767 / S8 — lease decoupling + audit ─────────────

    fn read_audit_log(server: &RedDBServer) -> String {
        let logger = server.runtime.audit_log();
        assert!(
            logger.wait_idle(std::time::Duration::from_secs(2)),
            "audit writer did not drain in time"
        );
        std::fs::read_to_string(logger.path()).unwrap_or_default()
    }

    #[test]
    fn ndjson_end_envelope_carries_opaque_lease_handle_not_internal_id() {
        // Acceptance criterion #3 — wire-visible handle is opaque,
        // hex-encoded, ≥128 bits. The deprecated `lease_id` field is
        // gone from the envelope so clients cannot regress to it.
        let server = fresh_server();
        let raw = ndjson_query(&server, "SELECT 1 as n");
        let (_head, body) = split_response(&raw);
        let decoded = decode_chunked_body(&body);
        let text = String::from_utf8(decoded).expect("utf8");
        let end_line = text.lines().last().expect("at least one line");
        assert!(end_line.starts_with("{\"end\":"));
        assert!(
            end_line.contains("\"lease_handle\":"),
            "end envelope must carry lease_handle: {end_line}"
        );
        assert!(
            !end_line.contains("\"lease_id\":"),
            "end envelope must not leak internal lease_id: {end_line}"
        );
        // Extract handle value and check shape.
        let needle = "\"lease_handle\":\"";
        let start = end_line.find(needle).expect("lease_handle field") + needle.len();
        let rest = &end_line[start..];
        let end = rest.find('"').expect("handle terminator");
        let handle = &rest[..end];
        assert_eq!(
            handle.len(),
            32,
            "lease_handle must be 32-char hex (128 bits): {handle}"
        );
        assert!(handle.chars().all(|c| c.is_ascii_hexdigit()));
    }

    /// Extract the `lease_handle` value (32-char hex) from an NDJSON
    /// `{"end": …}` envelope. Returns `None` when the envelope does not
    /// carry one (e.g. a non-streaming HTTP error response). Tests use
    /// the handle as a unique key when grepping the shared audit log —
    /// `RedDBOptions::in_memory()` writes `.audit.log` next to the
    /// (unique-per-test) data path's *parent* `/tmp`, so multiple
    /// tests running in the same process share the file.
    fn extract_lease_handle(raw: &[u8]) -> Option<String> {
        let (_head, body) = split_response(raw);
        let decoded = decode_chunked_body(&body);
        let text = String::from_utf8(decoded).ok()?;
        let needle = "\"lease_handle\":\"";
        let start = text.find(needle)? + needle.len();
        let rest = &text[start..];
        let end = rest.find('"')?;
        Some(rest[..end].to_string())
    }

    #[test]
    fn ndjson_stream_emits_open_and_close_audit_events() {
        // Acceptance criterion #5 — every state transition produces
        // an audit event. After a successful stream we expect both a
        // `stream.opened` and a `stream.closed` line carrying our
        // stream's unique lease_handle, with `reason=ok`. We filter
        // by handle (not by action count) because the audit file is
        // shared across in-process tests.
        let server = fresh_server();
        let raw = ndjson_query(&server, "SELECT 1 as n");
        let handle = extract_lease_handle(&raw).expect("end envelope carries handle");
        let body = read_audit_log(&server);
        let opened: Vec<&str> = body
            .lines()
            .filter(|l| {
                l.contains("\"action\":\"stream.opened\"")
                    && l.contains(&format!("\"lease_handle\":\"{handle}\""))
            })
            .collect();
        let closed: Vec<&str> = body
            .lines()
            .filter(|l| {
                l.contains("\"action\":\"stream.closed\"")
                    && l.contains(&format!("\"lease_handle\":\"{handle}\""))
            })
            .collect();
        assert_eq!(
            opened.len(),
            1,
            "expected exactly one stream.opened for handle {handle}"
        );
        assert_eq!(
            closed.len(),
            1,
            "expected exactly one stream.closed for handle {handle}"
        );
        assert!(
            opened[0].contains("\"snapshot_lsn\":") && opened[0].contains("\"query_hash\":"),
            "stream.opened missing required fields: {}",
            opened[0]
        );
        assert!(
            closed[0].contains("\"reason\":\"ok\""),
            "stream.closed must record reason=ok: {}",
            closed[0]
        );
    }

    #[test]
    fn ndjson_resume_refuses_on_prefix_hash_mismatch() {
        // Acceptance criterion #4 — wrong prefix_hash returns
        // `prefix_hash_mismatch` and delivers zero rows.
        let server = fresh_server();
        ddl(
            &server,
            "CREATE TABLE rows766_mis (id INTEGER PRIMARY KEY, name TEXT)",
        );
        ddl(
            &server,
            "INSERT INTO rows766_mis (id, name) VALUES (1, 'a'), (2, 'b'), (3, 'c')",
        );

        let raw = ndjson_query(&server, "SELECT id, name FROM rows766_mis");
        let lines = decode_ndjson(&raw);
        let open_ack = lines.first().expect("open_ack");
        let snapshot_lsn: u64 = extract_json_field(open_ack, "snapshot_lsn")
            .expect("snapshot_lsn")
            .parse()
            .expect("integer");
        let first_row = lines
            .iter()
            .find(|l| l.starts_with("{\"row\":"))
            .expect("first row");
        let resume_after_rid: u64 = extract_json_field(first_row, "rid")
            .expect("rid")
            .parse()
            .expect("u64");

        let body = format!(
            "{{\"query\":\"SELECT id, name FROM rows766_mis\",\"resume\":{{\"snapshot_lsn\":{snapshot_lsn},\"resume_after_rid\":{resume_after_rid},\"prefix_hash\":\"{}\"}}}}",
            "deadbeef".repeat(8)
        );
        let raw = ndjson_query_body(&server, body.into_bytes());
        let lines = decode_ndjson(&raw);
        assert!(
            lines
                .iter()
                .any(|l| l.starts_with("{\"error\":") && l.contains("prefix_hash_mismatch")),
            "expected prefix_hash_mismatch envelope: {lines:?}"
        );
        let rows_emitted = lines.iter().filter(|l| l.starts_with("{\"row\":")).count();
        assert_eq!(
            rows_emitted, 0,
            "no rows must be delivered on hash mismatch: {lines:?}"
        );
        let end_line = lines.last().expect("end");
        assert!(
            end_line.contains("\"row_count\":0"),
            "end must show 0 rows: {end_line}"
        );
    }

    #[test]
    fn ndjson_capacity_refusal_emits_capacity_refused_audit_event() {
        // Acceptance criterion #5 — capacity-refused is a state
        // transition; the audit log must carry a `stream.closed` row
        // with `reason: capacity_refused` even though no lease was
        // ever issued.
        let server = fresh_server();
        server
            .runtime
            .execute_query("SET CONFIG stream.max_global = 1")
            .expect("set cap");
        server
            .runtime
            .execute_query("SET CONFIG stream.max_per_principal = 1")
            .expect("set cap");
        // Hold the only slot so the next open is refused.
        let cap_registry = Arc::clone(server.stream_capacity());
        let _hold = cap_registry.try_acquire("anon", 1, 1).unwrap();

        let request = ndjson_request_with_bearer("SELECT 1", None);
        let raw = dispatch_streaming(&server, &request);
        assert!(String::from_utf8_lossy(&raw).starts_with("HTTP/1.1 429"));

        let body = read_audit_log(&server);
        assert!(
            body.lines().any(|l| {
                l.contains("\"action\":\"stream.closed\"")
                    && l.contains("\"reason\":\"capacity_refused\"")
            }),
            "audit log missing capacity_refused close event: {body}"
        );
    }

    #[test]
    fn ndjson_resume_refuses_on_expired_snapshot() {
        // Acceptance criterion #3 — an expired snapshot lease (no
        // entry / past TTL) refuses with `snapshot_expired`. We seed
        // the registry with a stale opened_at_ms so the TTL has
        // already elapsed.
        let server = fresh_server();
        ddl(
            &server,
            "CREATE TABLE rows766_exp (id INTEGER PRIMARY KEY, name TEXT)",
        );
        ddl(
            &server,
            "INSERT INTO rows766_exp (id, name) VALUES (1, 'a'), (2, 'b')",
        );

        // Seed a snapshot LSN we'll claim to resume from, with
        // opened_at_ms = 0 (way in the past) and ttl = 1ms so any
        // wall-clock check expires it.
        let bogus_snapshot_lsn: u64 = 1;
        server.lease_registry().record(bogus_snapshot_lsn, 0, 1);

        let body = format!(
            "{{\"query\":\"SELECT id, name FROM rows766_exp\",\"resume\":{{\"snapshot_lsn\":{bogus_snapshot_lsn},\"resume_after_rid\":0,\"prefix_hash\":\"{}\"}}}}",
            "0".repeat(64)
        );
        let raw = ndjson_query_body(&server, body.into_bytes());
        let lines = decode_ndjson(&raw);
        assert!(
            lines
                .iter()
                .any(|l| l.starts_with("{\"error\":") && l.contains("snapshot_expired")),
            "expected snapshot_expired envelope: {lines:?}"
        );
        assert_eq!(
            lines.iter().filter(|l| l.starts_with("{\"row\":")).count(),
            0,
            "no rows must be delivered on snapshot expiry: {lines:?}"
        );
    }

    #[test]
    fn ndjson_token_expired_during_lease_audit_emitted_when_jwt_exp_is_short() {
        // Acceptance criterion #4 — a JWT bearer whose `exp` lands
        // inside the lease's snapshot-TTL window triggers the dedicated
        // audit event exactly once per stream, with `lease_continued`
        // = true. The stream itself still completes successfully —
        // the lease, not the token, governs subsequent chunks (PRD
        // #759 lease-decoupling property).
        let server = fresh_server();
        // Synthetic JWT — header.payload.signature where payload
        // sets `exp: 1` (Unix epoch, well in the past). Auth is not
        // configured on this server, so the bearer is unverified;
        // but the audit emit consults the `exp` claim purely for
        // bookkeeping.
        let token = "eyJhbGciOiJIUzI1NiJ9.eyJleHAiOjF9.sig";
        let request = ndjson_request_with_bearer("SELECT 1 as n", Some(token));
        let raw = dispatch_streaming(&server, &request);
        assert!(
            String::from_utf8_lossy(&raw).starts_with("HTTP/1.1 200"),
            "stream must complete despite bearer expiry: {}",
            String::from_utf8_lossy(&raw)
        );
        let handle = extract_lease_handle(&raw).expect("end envelope carries handle");

        let body = read_audit_log(&server);
        let token_events: Vec<&str> = body
            .lines()
            .filter(|l| {
                l.contains("\"action\":\"stream.token_expired_during_lease\"")
                    && l.contains(&format!("\"lease_handle\":\"{handle}\""))
            })
            .collect();
        assert_eq!(
            token_events.len(),
            1,
            "expected exactly one token-expired event for handle {handle}"
        );
        assert!(
            token_events[0].contains("\"lease_continued\":true"),
            "token-expired event must mark lease_continued=true: {}",
            token_events[0]
        );
        // And we still get the open/close pair for this handle.
        assert!(body
            .lines()
            .any(|l| l.contains("\"action\":\"stream.opened\"")
                && l.contains(&format!("\"lease_handle\":\"{handle}\""))));
        assert!(body
            .lines()
            .any(|l| l.contains("\"action\":\"stream.closed\"")
                && l.contains(&format!("\"lease_handle\":\"{handle}\""))));
    }

    #[test]
    fn ndjson_opaque_token_does_not_emit_token_expired_event() {
        // Counterpoint — an opaque (non-JWT) bearer carries no `exp`
        // claim so the audit emitter has nothing to record. The
        // detector must not false-positive on api-key shapes.
        let server = fresh_server();
        let request = ndjson_request_with_bearer("SELECT 1 as n", Some("opaque-api-key"));
        let raw = dispatch_streaming(&server, &request);
        assert!(String::from_utf8_lossy(&raw).starts_with("HTTP/1.1 200"));
        let handle = extract_lease_handle(&raw).expect("end envelope carries handle");
        let body = read_audit_log(&server);
        // Filter strictly by our stream's handle — the shared audit
        // log may carry token-expired rows from other tests, but
        // none should match this lease handle.
        assert!(
            !body.lines().any(|l| {
                l.contains("\"action\":\"stream.token_expired_during_lease\"")
                    && l.contains(&format!("\"lease_handle\":\"{handle}\""))
            }),
            "opaque tokens must not trigger the token-expired audit for this handle: {body}"
        );
    }

    #[test]
    fn ndjson_resume_refuses_on_non_resumable_query() {
        // Acceptance criterion #5 — attempting resume on a
        // non-resumable plan returns `not_resumable`. The check fires
        // before the lease lookup, so a bogus snapshot_lsn does not
        // shadow the not_resumable code.
        let server = fresh_server();
        ddl(
            &server,
            "CREATE TABLE rows766_nores (id INTEGER PRIMARY KEY, name TEXT)",
        );
        ddl(
            &server,
            "INSERT INTO rows766_nores (id, name) VALUES (1, 'a')",
        );

        let body = format!(
            "{{\"query\":\"SELECT COUNT(*) FROM rows766_nores\",\"resume\":{{\"snapshot_lsn\":1,\"resume_after_rid\":0,\"prefix_hash\":\"{}\"}}}}",
            "0".repeat(64)
        );
        let raw = ndjson_query_body(&server, body.into_bytes());
        let lines = decode_ndjson(&raw);
        assert!(
            lines
                .iter()
                .any(|l| l.starts_with("{\"error\":") && l.contains("not_resumable")),
            "expected not_resumable envelope: {lines:?}"
        );
    }

    #[test]
    fn ndjson_lease_outlives_short_jwt_exp_acceptance_criterion_one() {
        // Acceptance criterion #1 — a token expiring mid-flight does
        // not terminate the stream. In the shim slice, materialisation
        // already de facto decouples the bearer from chunk delivery;
        // this test pins that property at the wire layer. The stream
        // must complete with `reason=ok` even though the JWT `exp` is
        // already in the past at the moment the open call returns.
        let server = fresh_server();
        let token = "eyJhbGciOiJIUzI1NiJ9.eyJleHAiOjF9.sig";
        let request = ndjson_request_with_bearer("SELECT 1 as n", Some(token));
        let raw = dispatch_streaming(&server, &request);
        let handle = extract_lease_handle(&raw).expect("end envelope carries handle");
        let (_head, http_body) = split_response(&raw);
        let decoded = decode_chunked_body(&http_body);
        let text = String::from_utf8(decoded).unwrap();
        let end_line = text.lines().last().unwrap_or("");
        assert!(
            end_line.starts_with("{\"end\":"),
            "stream must close with end envelope despite token expiry: {text}"
        );
        assert!(
            text.lines().any(|l| l.starts_with("{\"row\":")),
            "row data must still flow when bearer credential is expired: {text}"
        );
        // Close audit reason is `ok` — filter by handle so the shared
        // audit file's other rows don't break the assertion.
        let audit = read_audit_log(&server);
        let close = audit
            .lines()
            .find(|l| {
                l.contains("\"action\":\"stream.closed\"")
                    && l.contains(&format!("\"lease_handle\":\"{handle}\""))
            })
            .expect("close event recorded");
        assert!(
            close.contains("\"reason\":\"ok\""),
            "lease must close cleanly when token expired mid-flight: {close}"
        );
    }

    #[test]
    fn ndjson_input_stream_emits_open_and_close_audit_events() {
        // Symmetric coverage for the input-stream surface. A
        // successful insert path produces the same opened/closed
        // pair, distinguishable from output streams only by the
        // executed query (recorded via query_hash).
        let server = fresh_server();
        ddl(
            &server,
            "CREATE TABLE rows767 (id INTEGER PRIMARY KEY, name TEXT)",
        );
        let body = concat!(
            "{\"open\":{\"target\":\"rows767\",\"columns\":[\"id\",\"name\"]}}\n",
            "{\"row\":{\"id\":1,\"name\":\"alice\"}}\n",
        );
        let _ = dispatch_input_stream(&server, body);
        let log = read_audit_log(&server);
        assert!(
            log.lines()
                .any(|l| l.contains("\"action\":\"stream.opened\"")),
            "input stream missing stream.opened: {log}"
        );
        assert!(
            log.lines().any(|l| {
                l.contains("\"action\":\"stream.closed\"") && l.contains("\"reason\":\"ok\"")
            }),
            "input stream missing stream.closed ok: {log}"
        );
    }

    // ---------------------------------------------------------------
    // Security-review regressions (pre-launch hardening)
    // ---------------------------------------------------------------

    /// Restores an environment variable when dropped.
    struct SecurityEnvGuard {
        name: &'static str,
        previous: Option<String>,
    }

    impl SecurityEnvGuard {
        fn unset(name: &'static str) -> Self {
            let previous = std::env::var(name).ok();
            std::env::remove_var(name);
            Self { name, previous }
        }
    }

    impl Drop for SecurityEnvGuard {
        fn drop(&mut self) {
            match self.previous.take() {
                Some(value) => std::env::set_var(self.name, value),
                None => std::env::remove_var(self.name),
            }
        }
    }

    fn auth_enabled_config() -> crate::auth::AuthConfig {
        crate::auth::AuthConfig {
            enabled: true,
            session_ttl_secs: 60,
            require_auth: true,
            auto_encrypt_storage: false,
            vault_enabled: false,
            cert: Default::default(),
            oauth: Default::default(),
        }
    }

    /// Server with auth enabled plus an admin and a write-role user.
    /// Returns `(server, store, admin_key, writer_key)`.
    fn server_with_users() -> (
        RedDBServer,
        std::sync::Arc<crate::auth::store::AuthStore>,
        String,
        String,
    ) {
        use crate::auth::Role;
        let store = std::sync::Arc::new(crate::auth::store::AuthStore::new(auth_enabled_config()));
        store.create_user("root", "pw", Role::Admin).expect("admin");
        store.create_user("bob", "pw", Role::Write).expect("writer");
        let admin_key = store
            .create_api_key("root", "admin-key", Role::Admin)
            .expect("admin key")
            .key;
        let writer_key = store
            .create_api_key("bob", "writer-key", Role::Write)
            .expect("writer key")
            .key;
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        let server = RedDBServer::new(runtime).with_auth(std::sync::Arc::clone(&store));
        (server, store, admin_key, writer_key)
    }

    fn authed_request(method: &str, path: &str, body: &str, bearer: Option<&str>) -> HttpRequest {
        let mut request = request_with(method, path, body.as_bytes().to_vec());
        if let Some(token) = bearer {
            request
                .headers
                .insert("authorization".to_string(), format!("Bearer {token}"));
        }
        request
    }

    #[test]
    fn admin_routes_require_an_admin_bearer_when_no_admin_token_is_configured() {
        let _guard = crate::server::RED_ADMIN_TOKEN_ENV_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let _token = SecurityEnvGuard::unset("RED_ADMIN_TOKEN");
        let _token_file = SecurityEnvGuard::unset("RED_ADMIN_TOKEN_FILE");
        let (server, _store, admin_key, writer_key) = server_with_users();

        // `RouteAuth::AdminToken` used to return `true` outright when no
        // operator token was configured, so `/admin/*` (shutdown, restore,
        // failover, IAM policies) was reachable anonymously even under
        // `require_auth`. It must now fall through to the bearer chain.
        assert_eq!(
            server
                .route(authed_request("POST", "/admin/readonly", "{}", None))
                .status,
            401,
            "anonymous callers must not reach /admin/* without an operator token"
        );
        assert_eq!(
            server
                .route(authed_request(
                    "POST",
                    "/admin/readonly",
                    "{}",
                    Some(&writer_key)
                ))
                .status,
            401,
            "a write-role bearer must not reach /admin/*"
        );
        // Operators are not locked out: an admin bearer still passes.
        assert_ne!(
            server
                .route(authed_request(
                    "POST",
                    "/admin/readonly",
                    "{}",
                    Some(&admin_key)
                ))
                .status,
            401,
            "an admin bearer must still reach /admin/*"
        );
    }

    #[test]
    fn b119_tenant_admin_cannot_run_instance_admin_routes_over_http() {
        let _guard = crate::server::RED_ADMIN_TOKEN_ENV_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let _token = SecurityEnvGuard::unset("RED_ADMIN_TOKEN");
        let _token_file = SecurityEnvGuard::unset("RED_ADMIN_TOKEN_FILE");
        let (server, store, platform_admin, tenant_writer) = server_with_users();
        store
            .create_user_in_tenant(Some("acme"), "tenant_admin", "pw", crate::auth::Role::Admin)
            .expect("tenant admin");
        let tenant_admin = store
            .create_api_key_in_tenant(
                Some("acme"),
                "tenant_admin",
                "b119",
                crate::auth::Role::Admin,
            )
            .expect("tenant admin key")
            .key;
        store
            .put_policy(
                crate::auth::policies::Policy::from_json_str(
                    r#"{"id":"b119-other-tenant","version":1,"tenant":"widgets","statements":[{"effect":"allow","actions":["select"],"resources":["*"]}]}"#,
                )
                .expect("other tenant policy"),
            )
            .expect("store other tenant policy");

        for (token, expected) in [
            (None, 401),
            (Some(tenant_writer.as_str()), 401),
            (Some(tenant_admin.as_str()), 403),
        ] {
            assert_eq!(
                b108_http(
                    &server,
                    token,
                    "POST",
                    "/admin/readonly",
                    r#"{"enabled":true}"#
                )
                .0,
                expected
            );
        }
        assert!(!server.runtime().write_gate().is_read_only());
        assert_eq!(
            b108_http(
                &server,
                Some(&tenant_admin),
                "POST",
                "/v1/admin/readonly",
                r#"{"enabled":true}"#,
            )
            .0,
            403
        );
        assert_eq!(
            b108_http(&server, Some(&tenant_admin), "GET", "/admin/audit", "").0,
            403
        );
        assert_eq!(
            b108_http(&server, Some(&tenant_admin), "POST", "/admin/shutdown", "").0,
            403
        );
        assert_eq!(
            b108_http(&server, Some(&platform_admin), "GET", "/admin/audit", "").0,
            200
        );
        assert_eq!(
            b108_http(
                &server,
                Some(&platform_admin),
                "POST",
                "/admin/readonly",
                r#"{"enabled":true}"#
            )
            .0,
            200
        );
        assert!(server.runtime().write_gate().is_read_only());

        // Tenant admins retain their existing tenant-scoped management APIs.
        assert_eq!(
            b108_http(&server, Some(&tenant_admin), "GET", "/auth/tenants", "").0,
            200
        );
        assert_eq!(
            b108_http(&server, Some(&tenant_admin), "GET", "/admin/policies", "").0,
            403
        );
        assert_eq!(
            b108_http(
                &server,
                Some(&tenant_admin),
                "GET",
                "/v1/admin/policies",
                ""
            )
            .0,
            403
        );
        let tenant_policies = b108_http(&server, Some(&tenant_admin), "GET", "/auth/policies", "");
        assert_eq!(tenant_policies.0, 200);
        assert!(!tenant_policies.1.contains("b119-other-tenant"));
        let platform_policies =
            b108_http(&server, Some(&platform_admin), "GET", "/admin/policies", "");
        assert_eq!(platform_policies.0, 200);
        assert!(platform_policies.1.contains("b119-other-tenant"));
    }

    #[test]
    fn b119_operator_secret_and_auth_disabled_controls_over_http() {
        let _guard = crate::server::RED_ADMIN_TOKEN_ENV_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let _token = SecurityEnvGuard::unset("RED_ADMIN_TOKEN");
        let _token_file = SecurityEnvGuard::unset("RED_ADMIN_TOKEN_FILE");
        let (server, store, _, _) = server_with_users();
        store
            .create_user_in_tenant(Some("acme"), "tenant_admin", "pw", crate::auth::Role::Admin)
            .expect("tenant admin");
        let tenant_admin = store
            .create_api_key_in_tenant(
                Some("acme"),
                "tenant_admin",
                "b119",
                crate::auth::Role::Admin,
            )
            .expect("tenant admin key")
            .key;

        let no_auth = RedDBServer::new(
            RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime"),
        );
        assert_eq!(
            b108_http(&no_auth, None, "POST", "/admin/readonly", "{}").0,
            200
        );

        std::env::set_var("RED_ADMIN_TOKEN", "b119-operator-secret");
        assert_eq!(
            b108_http(
                &server,
                Some(&tenant_admin),
                "POST",
                "/admin/readonly",
                "{}"
            )
            .0,
            401
        );
        assert_eq!(
            b108_http(
                &server,
                Some("b119-operator-secret"),
                "POST",
                "/admin/readonly",
                "{}"
            )
            .0,
            200
        );
        assert_eq!(
            b108_http(
                &server,
                Some("b119-operator-secret"),
                "GET",
                "/admin/policies",
                ""
            )
            .0,
            200
        );
    }

    /// Monitoring opens this address to more machines than the main one (B-705).
    #[test]
    fn the_metrics_address_serves_only_metrics_and_health() {
        let _guard = crate::server::RED_ADMIN_TOKEN_ENV_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let _token = SecurityEnvGuard::unset("RED_ADMIN_TOKEN");
        let _token_file = SecurityEnvGuard::unset("RED_ADMIN_TOKEN_FILE");
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        let main = RedDBServer::new(runtime.clone());
        let metrics = RedDBServer::with_options(
            runtime,
            crate::server::ServerOptions {
                surface: crate::server::ServerSurface::MetricsOnly,
                ..Default::default()
            },
        );
        let status = |server: &RedDBServer, method: &str, path: &str| {
            server.route(authed_request(method, path, "", None)).status
        };
        for name in ["query", "query_range", "write"] {
            for path in [
                format!("/api/v1/{name}"),
                format!("/prometheus/api/v1/{name}"),
            ] {
                for method in ["GET", "POST", "PUT", "DELETE"] {
                    assert_eq!(status(&metrics, method, &path), 404, "{method} {path}");
                }
                let answer = main.route(authed_request("POST", &path, "", None));
                let answer = String::from_utf8_lossy(&answer.body).into_owned();
                assert!(
                    !answer.contains("on this listener"),
                    "main: {path}: {answer}"
                );
            }
        }
        for path in ["/metrics", "/v1/ops/metrics", "/health/live"] {
            assert_eq!(status(&metrics, "GET", path), 200, "{path}");
        }
        // Every other route of the catalog is closed there.
        let catalog = crate::server::routes::discovered_route_catalog();
        let mut open: Vec<&str> = catalog
            .routes()
            .filter(|spec| {
                spec.surfaces
                    .contains(&route_catalog::ListenerSurface::Metrics)
            })
            .map(|spec| spec.pattern)
            .filter(|path| {
                *path != "/metrics" && !path.starts_with("/health") && !path.starts_with("/ready")
            })
            .collect();
        open.sort_unstable();
        assert!(open.is_empty(), "{open:?}");
    }

    /// With policies in use the second check took the administrator token for
    /// the token of a user, so nobody passed both (B-707).
    #[test]
    fn the_admin_token_opens_metrics_status_and_audit_beside_policies() {
        let _guard = crate::server::RED_ADMIN_TOKEN_ENV_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let _token = SecurityEnvGuard::unset("RED_ADMIN_TOKEN");
        let _token_file = SecurityEnvGuard::unset("RED_ADMIN_TOKEN_FILE");
        let (server, store, platform_admin, writer) = server_with_users();
        let allow_root = crate::auth::policies::Policy::from_json_str(
            r#"{"id":"b707-root","version":1,"statements":[{"effect":"allow","actions":["*"],"resources":["*"]}]}"#,
        )
        .expect("policy");
        store.put_policy(allow_root).expect("store policy");
        store
            .attach_policy(
                crate::auth::store::PrincipalRef::User(crate::auth::UserId::platform("root")),
                "b707-root",
            )
            .expect("attach policy");
        let status = |token: Option<&str>, path: &str| b108_http(&server, token, "GET", path, "").0;
        let admin_paths = [
            "/metrics",
            "/v1/ops/metrics",
            "/admin/status",
            "/admin/audit",
            "/admin/blob_cache/stats",
        ];

        // Without the token, an administrator that a policy allows, and nobody else.
        for path in admin_paths {
            assert_eq!(status(Some(&platform_admin), path), 200, "{path}");
            assert!(matches!(status(Some(&writer), path), 401 | 403), "{path}");
            assert_eq!(status(None, path), 401, "{path}");
        }

        std::env::set_var("RED_ADMIN_TOKEN", "b707-operator-secret");
        for path in admin_paths {
            assert_eq!(status(Some("b707-operator-secret"), path), 200, "{path}");
            for other in [
                None,
                Some("b707-operator-secre"),
                Some(platform_admin.as_str()),
                Some(writer.as_str()),
            ] {
                assert_eq!(status(other, path), 401, "{path} {other:?}");
            }
        }
        // It opens nothing where the token of a user is asked for.
        for path in ["/cluster/status", "/replication/status", "/collections"] {
            assert_eq!(status(Some("b707-operator-secret"), path), 401, "{path}");
            assert_eq!(status(Some(&platform_admin), path), 200, "{path}");
        }
        assert_eq!(
            b108_http(
                &server,
                Some("b707-operator-secret"),
                "POST",
                "/query",
                r#"{"query":"SELECT 1"}"#
            )
            .0,
            401
        );
    }

    #[test]
    fn b119_tenant_admin_cannot_migrate_global_policy_mode_over_http() {
        let _guard = crate::server::RED_ADMIN_TOKEN_ENV_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let _token = SecurityEnvGuard::unset("RED_ADMIN_TOKEN");
        let _token_file = SecurityEnvGuard::unset("RED_ADMIN_TOKEN_FILE");
        let (server, store, platform_admin, _) = server_with_users();
        store
            .create_user_in_tenant(Some("acme"), "tenant_admin", "pw", crate::auth::Role::Admin)
            .expect("tenant admin");
        let tenant_admin = store
            .create_api_key_in_tenant(
                Some("acme"),
                "tenant_admin",
                "b119-migrate",
                crate::auth::Role::Admin,
            )
            .expect("tenant admin key")
            .key;
        let allow_all = crate::auth::policies::Policy::from_json_str(
            r#"{"id":"b119-migrate-allow","version":1,"statements":[{"effect":"allow","actions":["*"],"resources":["*"]}]}"#,
        )
        .expect("allow policy");
        store.put_policy(allow_all).expect("store allow policy");
        for user in [
            crate::auth::UserId::platform("root"),
            crate::auth::UserId::platform("bob"),
            crate::auth::UserId::from_parts(Some("acme"), "tenant_admin"),
        ] {
            store
                .attach_policy(
                    crate::auth::store::PrincipalRef::User(user),
                    "b119-migrate-allow",
                )
                .expect("attach allow policy");
        }
        let before = store.enforcement_mode();
        let body = r#"{"target":"policy_only","dry_run":false}"#;

        assert_eq!(
            b108_http(
                &server,
                Some(&tenant_admin),
                "POST",
                "/admin/policies/migrate-mode",
                body,
            )
            .0,
            403
        );
        assert_eq!(store.enforcement_mode(), before);
        assert_eq!(
            b108_http(
                &server,
                Some(&platform_admin),
                "POST",
                "/admin/policies/migrate-mode",
                body,
            )
            .0,
            200
        );
        assert_eq!(
            store.enforcement_mode(),
            crate::auth::enforcement_mode::PolicyEnforcementMode::PolicyOnly
        );
    }

    #[test]
    fn b119_tenant_admin_cannot_write_global_policy_over_http() {
        let _guard = crate::server::RED_ADMIN_TOKEN_ENV_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let _token = SecurityEnvGuard::unset("RED_ADMIN_TOKEN");
        let _token_file = SecurityEnvGuard::unset("RED_ADMIN_TOKEN_FILE");
        let (server, store, platform_admin, _) = server_with_users();
        store
            .create_user_in_tenant(Some("acme"), "tenant_admin", "pw", crate::auth::Role::Admin)
            .expect("tenant admin");
        let tenant_admin = store
            .create_api_key_in_tenant(
                Some("acme"),
                "tenant_admin",
                "b119-policy",
                crate::auth::Role::Admin,
            )
            .expect("tenant admin key")
            .key;
        let policy = r#"{"id":"b119-global","version":1,"statements":[{"effect":"Allow","actions":["*"],"resources":["*"]}]}"#;

        assert_eq!(
            b108_http(
                &server,
                Some(&tenant_admin),
                "PUT",
                "/admin/policies/b119-global",
                policy,
            )
            .0,
            403
        );
        assert!(store.get_policy("b119-global").is_none());
        assert_eq!(
            b108_http(
                &server,
                Some(&platform_admin),
                "PUT",
                "/admin/policies/b119-global",
                policy,
            )
            .0,
            200
        );
        assert!(store.get_policy("b119-global").is_some());
    }

    #[test]
    fn write_role_user_cannot_mint_an_api_key_for_another_principal() {
        let (server, store, _admin_key, writer_key) = server_with_users();

        // The handler took no headers at all: any write-role bearer could
        // name `root` in the body and receive an admin key.
        assert_eq!(
            server
                .route(authed_request(
                    "POST",
                    "/auth/api-keys",
                    r#"{"username":"root","name":"pivot","role":"admin"}"#,
                    Some(&writer_key),
                ))
                .status,
            403,
            "a write-role principal must not mint keys for another user"
        );
        assert_eq!(
            server
                .route(authed_request(
                    "POST",
                    "/auth/api-keys",
                    r#"{"username":"bob","name":"self","role":"admin"}"#,
                    Some(&writer_key),
                ))
                .status,
            403,
            "an API key must not exceed the caller's own role"
        );
        // Self-service at or below the caller's own role keeps working.
        assert_eq!(
            server
                .route(authed_request(
                    "POST",
                    "/auth/api-keys",
                    r#"{"username":"bob","name":"ci","role":"read"}"#,
                    Some(&writer_key),
                ))
                .status,
            201,
            "self-service key issuance must still work"
        );

        let root_keys = store
            .list_users()
            .iter()
            .find(|u| u.username == "root")
            .map(|u| u.api_keys.len())
            .unwrap_or_default();
        assert_eq!(root_keys, 1, "root must still own exactly its own key");
    }

    /// The role `read` runs queries over HTTP, as it does over gRPC, and still
    /// changes nothing.
    #[test]
    fn b258_a_reader_can_query_over_http_and_changes_nothing() {
        use crate::auth::enforcement_mode::PolicyEnforcementMode;
        use crate::auth::{policies::Policy, store::PrincipalRef, Role, UserId};

        for policies in [false, true] {
            let (server, store, admin_key, _writer_key) = server_with_users();
            store.create_user("eve", "pw", Role::Read).expect("reader");
            let reader_key = store
                .create_api_key("eve", "reader-key", Role::Read)
                .expect("reader key")
                .key;
            let send = |key: &str, path: &str, body: crate::json::Value| {
                let body = crate::json::to_string(&body).expect("body");
                let response = server.route(authed_request("POST", path, &body, Some(key)));
                let text = String::from_utf8_lossy(&response.body).into_owned();
                (response.status, text)
            };
            let query = |key: &str, sql: &str| send(key, "/query", crate::json!({ "query": sql }));
            for sql in [
                "CREATE TABLE notes (id INTEGER, note TEXT)",
                "INSERT INTO notes (id, note) VALUES (700001, 'plain')",
                "CREATE TABLE hidden (id INTEGER, note TEXT)",
                "CREATE KV keys",
                "CREATE QUEUE jobs",
            ] {
                let (status, text) = query(&admin_key, sql);
                assert_eq!(status, 200, "{sql}: {text}");
            }
            if policies {
                store.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
                let policy = r#"{"id":"eve","version":1,"statements":[{"effect":"allow","actions":["select"],"resources":["table:notes"]}]}"#;
                store
                    .put_policy(Policy::from_json_str(policy).expect("policy"))
                    .expect("store the policy");
                let all = r#"{"id":"all","version":1,"statements":[{"effect":"allow","actions":["*"],"resources":["*"]}]}"#;
                store
                    .put_policy(Policy::from_json_str(all).expect("policy"))
                    .expect("store the policy");
                for (user, policy) in [("eve", "eve"), ("root", "all")] {
                    store
                        .attach_policy(PrincipalRef::User(UserId::platform(user)), policy)
                        .expect("attach the policy");
                }
            }

            let read = "SELECT id FROM notes";
            for path in ["/query", "/v1/query"] {
                let (status, text) = send(&reader_key, path, crate::json!({ "query": read }));
                assert_eq!(status, 200, "{path}: {text}");
                assert!(text.contains("700001"), "{path}: {text}");
            }
            let (status, text) = send(
                &reader_key,
                "/query/explain",
                crate::json!({ "query": read }),
            );
            assert_eq!(status, 200, "explain: {text}");
            if policies {
                let (status, text) = query(&reader_key, "SELECT id FROM hidden");
                assert_eq!(status, 403, "{text}");
            }

            for sql in [
                "INSERT INTO notes (id, note) VALUES (2, 'x')",
                "UPDATE notes SET note = 'x'",
                "DELETE FROM notes",
                "TRUNCATE TABLE notes",
                "DROP TABLE notes",
                "ALTER TABLE notes ADD COLUMN more TEXT",
                "CREATE TABLE mine (id INTEGER)",
                "CREATE INDEX i ON notes (id)",
                "KV PUT keys.a = 'x'",
                "QUEUE PUSH jobs 'x'",
                "SET CONFIG app.mode = 'x'",
                "CREATE USER mallory WITH PASSWORD 'pw' ROLE admin",
                "GRANT ALL ON TABLE notes TO eve",
            ] {
                let (status, text) = query(&reader_key, sql);
                assert!(status >= 400, "{sql}: {status} {text}");
            }
            // Requests that change data without a statement stay closed.
            let row = crate::json!({ "fields": crate::json!({ "id": 3, "note": "x" }) });
            let (status, _) = send(&reader_key, "/collections/notes/rows", row);
            assert_eq!(status, 401);
            let (_, text) = query(&admin_key, "SELECT id, note FROM notes");
            assert!(text.contains("700001") && text.contains("plain"), "{text}");
            let (_, count) = query(&admin_key, "SELECT COUNT(*) AS n FROM notes WHERE id < 9");
            assert!(count.contains("\"n\":0"), "{count}");
        }
    }

    #[test]
    fn b285_every_user_changes_their_own_password_over_http() {
        use crate::auth::Role;

        let (server, store, admin_key, writer_key) = server_with_users();
        store.create_user("eve", "old", Role::Read).expect("reader");
        store
            .create_user("ann", "platform", Role::Read)
            .expect("same name without a tenant");
        store
            .create_user_in_tenant(Some("acme"), "ann", "old", Role::Read)
            .expect("user of a tenant");
        let change = |bearer: &str, body: crate::json::Value| {
            let body = crate::json::to_string(&body).expect("body");
            let path = "/auth/change-password";
            server
                .route(authed_request("POST", path, &body, Some(bearer)))
                .status
        };
        let login = |tenant: Option<&str>, name: &str, password: &str| {
            store.authenticate_in_tenant(tenant, name, password)
        };
        let own = |name: &str, old: &str| crate::json!({ "username": name, "old_password": old, "new_password": "new" });

        let eve = login(None, "eve", "old").expect("login").token;
        assert_eq!(change(&eve, own("eve", "wrong")), 400);
        assert_eq!(change(&eve, own("bob", "pw")), 403);
        assert_eq!(change(&eve, own("eve", "old")), 200);
        assert!(login(None, "eve", "new").is_ok() && login(None, "eve", "old").is_err());

        // A name means a user of the caller's own tenant.
        let ann = login(Some("acme"), "ann", "old").expect("login").token;
        let mut elsewhere = own("ann", "platform");
        if let crate::json::Value::Object(fields) = &mut elsewhere {
            fields.insert("tenant_id".into(), crate::json::Value::Null);
        }
        assert_eq!(change(&ann, elsewhere), 400);
        assert_eq!(change(&ann, own("ann", "old")), 200);
        assert!(login(Some("acme"), "ann", "new").is_ok());
        assert!(login(None, "ann", "platform").is_ok());

        // As before, others need a policy or the role `admin`.
        assert_eq!(change(&writer_key, own("ann", "platform")), 403);
        assert_eq!(change(&admin_key, own("ann", "platform")), 200);
        assert!(login(None, "ann", "new").is_ok());
    }

    #[test]
    fn a_new_user_gets_no_result_cached_for_a_deleted_one_with_its_name() {
        use crate::auth::{policies::Policy, store::PrincipalRef, Role, UserId};
        let (server, store, admin_key, writer_key) = server_with_users();
        for sql in [
            "CREATE TABLE pay (id INT, secret TEXT)",
            "INSERT INTO pay (id, secret) VALUES (1, 'CANARY')",
        ] {
            server.runtime.execute_query(sql).expect(sql);
        }
        for (user, action) in [("bob", "select"), ("root", "user:delete")] {
            let policy = format!(
                r#"{{"id":"{user}","version":1,"statements":[{{"effect":"allow","actions":["{action}"],"resources":["*"]}}]}}"#
            );
            store
                .put_policy(Policy::from_json_str(&policy).expect("policy"))
                .expect("store policy");
            store
                .attach_policy(PrincipalRef::User(UserId::platform(user)), user)
                .expect("attach policy");
        }
        store
            .set_enforcement_mode(crate::auth::enforcement_mode::PolicyEnforcementMode::PolicyOnly);
        let read = |key: &str| {
            let body = r#"{"query":"SELECT secret FROM pay"}"#;
            let response = server.route(authed_request("POST", "/query", body, Some(key)));
            String::from_utf8_lossy(&response.body).into_owned()
        };
        for _ in 0..3 {
            let seen = read(&writer_key);
            assert!(seen.contains("CANARY"), "{seen}");
        }

        let request = authed_request("DELETE", "/auth/users/bob", "", Some(&admin_key));
        assert_eq!(server.route(request).status, 200);
        store.create_user("bob", "pw", Role::Write).expect("user");
        let new_key = store
            .create_api_key("bob", "new-key", Role::Write)
            .expect("key")
            .key;
        let seen = read(&new_key);
        assert!(!seen.contains("CANARY"), "{seen}");
    }

    #[test]
    fn unauthenticated_callers_cannot_create_or_delete_principals() {
        let (server, store, _admin_key, _writer_key) = server_with_users();

        let created = server.route(authed_request(
            "POST",
            "/auth/users",
            r#"{"username":"evil","password":"pw","role":"admin"}"#,
            None,
        ));
        assert!(
            matches!(created.status, 401 | 403),
            "anonymous principal creation must be refused, got {}",
            created.status
        );
        assert!(
            !store.list_users().iter().any(|u| u.username == "evil"),
            "no principal may be created by an unauthenticated caller"
        );

        let deleted = server.route(authed_request("DELETE", "/auth/users/root", "", None));
        assert!(
            matches!(deleted.status, 401 | 403),
            "anonymous principal deletion must be refused, got {}",
            deleted.status
        );
        assert!(
            store.list_users().iter().any(|u| u.username == "root"),
            "the admin must survive an unauthenticated delete"
        );
    }

    #[test]
    fn b118a_http_x_reddb_read_only_header_enforces_403_and_isolates_rw_sibling() {
        let runtime = RedDBRuntime::in_memory().expect("in-memory runtime");
        runtime
            .execute_query("CREATE TABLE http_b118a (id INTEGER PRIMARY KEY, val TEXT)")
            .expect("create table");
        runtime
            .execute_query("INSERT INTO http_b118a (id, val) VALUES (1, 'seed')")
            .expect("seed row");
        let server = RedDBServer::new(runtime);

        let make_req = |method: &str, path: &str, body: &str, read_only: bool| -> HttpRequest {
            let mut headers = BTreeMap::new();
            headers.insert("content-type".to_string(), "application/json".to_string());
            if read_only {
                headers.insert("x-reddb-read-only".to_string(), "true".to_string());
            }
            HttpRequest {
                method: method.to_string(),
                path: path.to_string(),
                query: BTreeMap::new(),
                headers,
                body: body.as_bytes().to_vec(),
            }
        };

        // 1. Read-only HTTP requests succeed on GET and read-only POST /query.
        let health = server.route(make_req("GET", "/health", "", true));
        assert_eq!(health.status, 200);

        let select_resp = server.route(make_req(
            "POST",
            "/query",
            r#"{"query":"SELECT id, val FROM http_b118a WHERE id = 1"}"#,
            true,
        ));
        assert_eq!(
            select_resp.status,
            200,
            "SELECT with X-RedDB-Read-Only: true must succeed: {}",
            String::from_utf8_lossy(&select_resp.body)
        );

        // 2. SQL writes, DDL, and BEGIN READ WRITE via POST /query fail closed with 403.
        for blocked_sql in [
            "INSERT INTO http_b118a (id, val) VALUES (2, 'blocked')",
            "UPDATE http_b118a SET val = 'mut' WHERE id = 1",
            "DELETE FROM http_b118a WHERE id = 1",
            "CREATE TABLE http_b118a_blocked (id INTEGER PRIMARY KEY)",
            "BEGIN READ WRITE",
        ] {
            let body = crate::json!({ "query": blocked_sql }).to_string();
            let resp = server.route(make_req("POST", "/query", &body, true));
            assert_eq!(
                resp.status,
                403,
                "POST /query `{blocked_sql}` with X-RedDB-Read-Only: true must return 403, got {}: {}",
                resp.status,
                String::from_utf8_lossy(&resp.body)
            );
        }

        // 3. Mutating REST endpoints (POST rows, PUT/DELETE) and NDJSON input
        //    streams fail closed with 403 before touching storage.
        for (method, path, body) in [
            (
                "POST",
                "/collections/http_b118a/rows",
                r#"{"id":2,"val":"blocked"}"#,
            ),
            ("DELETE", "/collections/http_b118a/entities/1", ""),
            (
                "PUT",
                "/collections/http_b118a/kvs/k1",
                r#"{"value":"blocked"}"#,
            ),
        ] {
            let resp = server.route(make_req(method, path, body, true));
            assert_eq!(
                resp.status, 403,
                "{method} {path} with X-RedDB-Read-Only: true must return 403, got {}",
                resp.status
            );
        }

        let mut stream_headers = BTreeMap::new();
        stream_headers.insert(
            "content-type".to_string(),
            "application/x-ndjson".to_string(),
        );
        stream_headers.insert("x-reddb-read-only".to_string(), "true".to_string());
        let stream_req = HttpRequest {
            method: "POST".to_string(),
            path: "/streams/input".to_string(),
            query: BTreeMap::new(),
            headers: stream_headers,
            body: b"{\"target\":\"http_b118a\"}\n".to_vec(),
        };
        let mut raw_stream_resp = Vec::new();
        assert!(server
            .try_route_streaming(&stream_req, &mut raw_stream_resp)
            .expect("stream route"));
        let raw_text = String::from_utf8_lossy(&raw_stream_resp);
        assert!(
            raw_text.starts_with("HTTP/1.1 403"),
            "POST /streams/input with X-RedDB-Read-Only: true must return 403, got: {raw_text}"
        );

        // 4. Sibling HTTP request WITHOUT X-RedDB-Read-Only writes cleanly.
        let rw_resp = server.route(make_req(
            "POST",
            "/query",
            r#"{"query":"INSERT INTO http_b118a (id, val) VALUES (2, 'rw-ok')"}"#,
            false,
        ));
        assert_eq!(
            rw_resp.status,
            200,
            "sibling RW POST /query must succeed: {}",
            String::from_utf8_lossy(&rw_resp.body)
        );
        let count = server
            .runtime
            .execute_query("SELECT COUNT(*) AS n FROM http_b118a")
            .expect("count");
        assert_eq!(
            count.result.records[0].get("n"),
            Some(&reddb_types::Value::Integer(2))
        );
    }
}

/// Match `/collections/:name/kvs/invalidate_tags`.
fn collection_kv_invalidate_tags_path(path: &str) -> Option<&str> {
    let prefix = "/collections/";
    let trimmed = path.strip_prefix(prefix)?;
    let collection = trimmed.strip_suffix("/kvs/invalidate_tags")?;
    let collection = collection.trim_matches('/');
    if collection.is_empty() {
        None
    } else {
        Some(collection)
    }
}

/// Match `/collections/:name/kvs/:key` to extract collection and key.
fn collection_kv_path(path: &str) -> Option<(String, String)> {
    let prefix = "/collections/";
    let trimmed = path.strip_prefix(prefix)?;
    let (collection, rest) = trimmed.split_once("/kvs/")?;
    let collection = collection.trim_matches('/');
    let key = rest.trim_matches('/');
    if collection.is_empty() || key.is_empty() {
        None
    } else {
        let collection = percent_decode_path_segment(collection).ok()?;
        let key = percent_decode_path_segment(key).ok()?;
        Some((collection, key))
    }
}

/// Match `/collections/:name/kv/:key/watch` or `/collections/:name/kvs/:key/watch`.
fn collection_kv_watch_path(path: &str) -> Option<(String, String)> {
    let prefix = "/collections/";
    let trimmed = path.strip_prefix(prefix)?;
    let (collection, rest) = trimmed
        .split_once("/kv/")
        .or_else(|| trimmed.split_once("/kvs/"))?;
    let key = rest.strip_suffix("/watch")?.trim_matches('/');
    let collection = collection.trim_matches('/');
    if collection.is_empty() || key.is_empty() {
        None
    } else {
        let collection = percent_decode_path_segment(collection).ok()?;
        let key = percent_decode_path_segment(key).ok()?;
        Some((collection, key))
    }
}

/// Issue #760 — does the request's `Accept` header opt in to NDJSON
/// output streaming? Matches the canonical `application/x-ndjson` and
/// the two common alternates (`application/ndjson`, `text/ndjson`),
/// case-insensitively, ignoring `q=` weight suffixes. A plain
/// `application/json` Accept is *not* a streaming opt-in — that
/// continues to ride the materialising one-shot path.
/// Issue #763 — does the request carry an NDJSON body? Used to gate
/// the input-stream entry point. Matches `application/x-ndjson` and
/// the same alternates accepted by [`wants_ndjson_response`].
pub(crate) fn content_type_is_ndjson(headers: &BTreeMap<String, String>) -> bool {
    let Some(raw) = headers.get("content-type") else {
        return false;
    };
    let token = raw
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    matches!(
        token.as_str(),
        "application/x-ndjson" | "application/ndjson" | "text/ndjson"
    )
}

pub(crate) fn wants_ndjson_response(headers: &BTreeMap<String, String>) -> bool {
    let Some(raw) = headers.get("accept") else {
        return false;
    };
    raw.split(',').any(|part| {
        let token = part
            .split(';')
            .next()
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        matches!(
            token.as_str(),
            "application/x-ndjson" | "application/ndjson" | "text/ndjson"
        )
    })
}

/// PLAN.md Phase 4.4 — derive a stable principal label from a
/// request's headers. Bearer tokens are hashed (sha256 prefix) so
/// the metrics label never leaks the raw token. Unauthenticated
/// requests share the `anon` bucket. No other header counts, because the caller
/// can choose it.
pub(crate) fn principal_for(headers: &BTreeMap<String, String>) -> String {
    if let Some(auth) = headers.get("authorization") {
        if let Some(token) = auth.strip_prefix("Bearer ") {
            let trimmed = token.trim();
            if !trimmed.is_empty() {
                return crate::runtime::quota_bucket::token_caller(trimmed);
            }
        }
    }
    crate::runtime::quota_bucket::ANONYMOUS_CALLER.to_string()
}

/// Issue #761 / S2 — build the structured 429 refusal handed back when
/// `try_route_streaming` cannot acquire a stream slot. Both cap-fired
/// codes share the same response shape so clients can branch on the
/// `code` field without re-parsing.
///
/// Wire shape:
///   `Retry-After: <seconds>`  header
///   `{"ok": false, "error": {"code": <code>, "limit": N, "current": M,
///                            "principal": "..."?}}`
pub(crate) fn stream_capacity_refusal_response(
    err: &crate::server::output_stream::AcquireError,
) -> HttpResponse {
    use crate::json::{Map, Value as JsonValue};
    use crate::server::output_stream::AcquireError;

    let mut error_obj = Map::new();
    error_obj.insert(
        "code".to_string(),
        JsonValue::String(err.code().to_string()),
    );
    error_obj.insert(
        "message".to_string(),
        crate::json_field::SerializedJsonField::tainted(&err.message()),
    );
    match err {
        AcquireError::GlobalExhausted { limit, current } => {
            error_obj.insert("limit".to_string(), JsonValue::Number(*limit as f64));
            error_obj.insert("current".to_string(), JsonValue::Number(*current as f64));
        }
        AcquireError::PrincipalExhausted {
            principal,
            limit,
            current,
        } => {
            error_obj.insert(
                "principal".to_string(),
                crate::json_field::SerializedJsonField::tainted(principal),
            );
            error_obj.insert("limit".to_string(), JsonValue::Number(*limit as f64));
            error_obj.insert("current".to_string(), JsonValue::Number(*current as f64));
        }
    }
    let mut root = Map::new();
    root.insert("ok".to_string(), JsonValue::Bool(false));
    root.insert("error".to_string(), JsonValue::Object(error_obj));

    let mut response = json_response(429, JsonValue::Object(root));
    // `Retry-After: 1` (seconds) — a stream slot frees the moment any
    // other stream ends, so a one-second hint matches the actual
    // recovery cadence; the structured `current`/`limit` fields are
    // the load-bearing signal for clients with smarter backoff.
    if let Ok(retry_after) =
        crate::server::header_escape_guard::HeaderEscapeGuard::header_value("1")
    {
        response = response.with_header("Retry-After", retry_after);
    }
    response
}

/// Issue #934 / PRD #930 — structured refusal for a request rejected by the
/// per-principal concurrent in-flight cap at the async edge. Shares the
/// `{"ok":false,"error":{code,limit,current,principal}}` shape with the
/// stream-capacity refusal so a client can branch on `error.code` without
/// re-parsing prose, and carries a `Retry-After` header for clients with
/// only header-level backoff. The principal label is emitted through the
/// tainted-field path so a hostile `x-reddb-replica-id` header can't break
/// out of the JSON string.
pub(crate) fn principal_inflight_refusal_response(
    err: &crate::server::http_principal_limiter::PrincipalCapExceeded,
    retry_after_secs: u64,
) -> HttpResponse {
    use crate::json::{Map, Value as JsonValue};

    let mut error_obj = Map::new();
    error_obj.insert(
        "code".to_string(),
        JsonValue::String(
            crate::server::http_principal_limiter::PRINCIPAL_INFLIGHT_CODE.to_string(),
        ),
    );
    error_obj.insert(
        "message".to_string(),
        JsonValue::String("per-principal in-flight request cap exceeded".to_string()),
    );
    error_obj.insert(
        "principal".to_string(),
        crate::json_field::SerializedJsonField::tainted(&err.principal),
    );
    error_obj.insert("limit".to_string(), JsonValue::Number(err.limit as f64));
    error_obj.insert("current".to_string(), JsonValue::Number(err.current as f64));

    let mut root = Map::new();
    root.insert("ok".to_string(), JsonValue::Bool(false));
    root.insert("error".to_string(), JsonValue::Object(error_obj));
    root.insert(
        "retry_after_secs".to_string(),
        JsonValue::Number(retry_after_secs as f64),
    );

    let mut response = json_response(429, JsonValue::Object(root));
    if let Ok(retry_after) = crate::server::header_escape_guard::HeaderEscapeGuard::header_value(
        &retry_after_secs.to_string(),
    ) {
        response = response.with_header("Retry-After", retry_after);
    }
    response
}

/// The collection a request addresses on the generic collection surfaces:
/// the route's `:collection` parameter, or the segment after
/// `collections/`, `kv/` or `rest/v1/` (wildcard routes).
fn generic_collection_names(method: &str, path: &str) -> Vec<String> {
    let mut names = Vec::new();
    if let Some(matched) = RedDBServer::discovered_route(method, path) {
        names.extend(matched.params.get("collection").cloned());
    }
    let segments: Vec<&str> = path.trim_matches('/').split('/').collect();
    for (index, window) in segments.windows(2).enumerate() {
        let follows = match window[0] {
            "collections" | "kv" => true,
            "v1" => index > 0 && segments[index - 1] == "rest",
            "rest" => index > 0 && segments[index - 1] == "v1",
            _ => false,
        };
        if follows {
            names.push(
                percent_decode_path_segment(window[1]).unwrap_or_else(|_| window[1].to_string()),
            );
        }
    }
    names
}

/// red.config is a system collection: the generic collection surfaces
/// (rows, entities, scan, KV, bulk, watch, REST publication, …) never
/// write it, and serve it only to a platform administrator (`reader`), because
/// it names the collections of every tenant. The retired `red_config` name is
/// refused outright. One check here covers every route, present and
/// future, that names a collection; the runtime applies the same policy
/// behind SQL, gRPC and MCP.
fn red_config_collection_guard(method: &str, path: &str, reader: bool) -> Option<HttpResponse> {
    let names = generic_collection_names(method, path);
    if names
        .iter()
        .any(|name| crate::runtime::impl_kv::is_retired_config_alias(name))
    {
        return Some(json_error(
            403,
            crate::runtime::impl_kv::retired_config_alias_error().to_string(),
        ));
    }
    if !names
        .iter()
        .any(|name| crate::runtime::impl_kv::is_red_config_name(name))
    {
        return None;
    }
    let read = matches!(method, "GET" | "HEAD");
    if read && reader {
        return None;
    }
    Some(json_error(
        403,
        "permission denied: red.config is a system collection; read it with SHOW CONFIG or GET /config, write it with SET CONFIG or PUT /config/{key}",
    ))
}

/// The operator's token: `RED_ADMIN_TOKEN`, or the contents of
/// `RED_ADMIN_TOKEN_FILE`. `None` only when neither is set.
pub(crate) fn read_admin_token() -> Option<String> {
    crate::utils::guarding_secret("RED_ADMIN_TOKEN")
}
