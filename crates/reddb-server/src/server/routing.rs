use super::*;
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
    #[cfg(test)]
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
            Err(()) => {
                json_error(401, "unauthorized").write_to(writer)?;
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
        let response = self.dispatch_route(request);
        self.http_request_metrics()
            .record(method_label, route_label, response.status);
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
            Err(()) => return json_error(401, "unauthorized"),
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

        if let Some(deny) = red_config_collection_guard(&method, &path) {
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
        (request.matched.spec.handler?)(self, request)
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
            "ops.cluster.status" => "cluster-status",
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
                path == "/metrics"
                    || path == "/api/v1/query"
                    || path == "/api/v1/query_range"
                    || path == "/api/v1/write"
                    || path.starts_with("/health/")
                    || path == "/health"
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
    ) -> Result<Option<crate::server::handlers_auth::AuthCaller>, ()> {
        let mut admin_role_required = false;
        let mut bearer_required = false;
        if let Some(matched) = Self::discovered_route(method, path) {
            if matches!(
                matched.spec.auth,
                route_catalog::RouteAuth::Public | route_catalog::RouteAuth::OptionalUser
            ) {
                return Ok(crate::server::handlers_auth::resolve_auth_caller(
                    self, headers,
                ));
            }
            if matches!(
                matched.spec.auth,
                route_catalog::RouteAuth::OpsCapability(_)
            ) {
                bearer_required = true;
            }
            if matches!(matched.spec.auth, route_catalog::RouteAuth::AdminToken) {
                if let Some(expected) = read_admin_token() {
                    let presented = headers
                        .get("authorization")
                        .and_then(|v| v.strip_prefix("Bearer "))
                        .unwrap_or("");
                    return if crate::crypto::constant_time_eq(
                        presented.as_bytes(),
                        expected.as_bytes(),
                    ) {
                        Ok(crate::server::handlers_auth::resolve_auth_caller(
                            self, headers,
                        ))
                    } else {
                        Err(())
                    };
                }
                if path.starts_with("/v1/_admin/") {
                    return Err(());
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
        let is_admin_surface =
            path.starts_with("/admin/") || requires_admin_token || path == "/metrics";
        if is_admin_surface {
            if let Some(expected) = read_admin_token() {
                let presented = headers
                    .get("authorization")
                    .and_then(|v| v.strip_prefix("Bearer "))
                    .unwrap_or("");
                if !crate::crypto::constant_time_eq(presented.as_bytes(), expected.as_bytes()) {
                    return Err(());
                }
                return Ok(crate::server::handlers_auth::resolve_auth_caller(
                    self, headers,
                ));
            }
            if requires_admin_token {
                return Err(());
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
                        return Err(());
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
                {
                    caller.role.can_read()
                } else if is_write {
                    caller.role.can_write()
                } else {
                    caller.role.can_read()
                };
                if allowed {
                    Ok(Some(caller))
                } else {
                    Err(())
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
                    Err(())
                }
            }
        }
    }
}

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
    json_response(
        200,
        crate::json!({
            "block_height": tip.height,
            "hash": hex,
            "timestamp": tip.timestamp_ms,
            "server_time": server_time,
        }),
    )
}

/// Issue #525 — admin-token gate for verify-chain + clear-integrity endpoints.
/// When `RED_ADMIN_TOKEN` is unset the endpoints stay open (dev installs).
/// When set, callers must present a matching `Authorization: Bearer <token>`.
pub(crate) fn admin_token_ok(headers: &BTreeMap<String, String>) -> bool {
    let Some(expected) = read_admin_token() else {
        return true;
    };
    let presented = headers
        .get("authorization")
        .and_then(|v| v.strip_prefix("Bearer "))
        .unwrap_or("");
    crate::crypto::constant_time_eq(presented.as_bytes(), expected.as_bytes())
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
    json_response(
        200,
        crate::json!({
            "checked": outcome.checked,
            "ok": outcome.ok,
            "first_bad_height": outcome.first_bad_height,
        }),
    )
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
    json_response(200, crate::json!({ "ok": true, "collection": collection }))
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
    use crate::auth::Role;

    fn request(path: &str) -> HttpRequest {
        request_with("GET", path, Vec::new())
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
        let mut req = request_with(method, path, body);
        if !token.is_empty() {
            req.headers
                .insert("authorization".to_string(), format!("Bearer {token}"));
        }
        req
    }

    fn json_req(method: &str, path: &str, body: &str, token: &str) -> HttpRequest {
        let mut req = request_with_bearer(method, path, body.as_bytes().to_vec(), token);
        req.headers
            .insert("content-type".into(), "application/json".into());
        req
    }

    fn call_route(
        server: &RedDBServer,
        method: &str,
        path: &str,
        body: &str,
        token: &str,
    ) -> HttpResponse {
        server.route(json_req(method, path, body, token))
    }

    fn call_text(
        server: &RedDBServer,
        method: &str,
        path: &str,
        body: &str,
        token: &str,
    ) -> (u16, String) {
        let resp = call_route(server, method, path, body, token);
        (
            resp.status,
            String::from_utf8_lossy(&resp.body).into_owned(),
        )
    }

    fn call_no_echo(
        server: &RedDBServer,
        method: &str,
        path: &str,
        body: &str,
        token: &str,
    ) -> (u16, String) {
        let resp = call_route(server, method, path, body, token);
        (resp.status, without_query_echo(&resp.body))
    }

    fn sql_body(q: &str) -> String {
        format!(
            r#"{{"query":"{}"}}"#,
            q.replace('\\', "\\\\").replace('"', "\\\"")
        )
    }

    fn fresh_server() -> RedDBServer {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        RedDBServer::new(runtime)
    }

    fn auth_server(require_auth: bool) -> (RedDBServer, Arc<AuthStore>) {
        let auth = Arc::new(AuthStore::new(crate::auth::AuthConfig {
            enabled: true,
            session_ttl_secs: 60,
            require_auth,
            ..crate::auth::AuthConfig::default()
        }));
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        let server = RedDBServer::new(runtime).with_auth(Arc::clone(&auth));
        (server, auth)
    }

    fn issue_token(auth: &AuthStore, tenant: Option<&str>, username: &str, role: Role) -> String {
        auth.create_user_in_tenant(tenant, username, "pw", role)
            .expect("create user");
        auth.authenticate_in_tenant(tenant, username, "pw")
            .expect("authenticate")
            .token
    }

    fn server_with_role_tokens() -> (RedDBServer, Arc<AuthStore>, String, String, String) {
        let (server, store) = auth_server(false);
        let writer = issue_token(&store, None, "writer", Role::Write);
        let reader = issue_token(&store, None, "reader", Role::Read);
        let boss = issue_token(&store, None, "boss", Role::Admin);
        (server, store, writer, reader, boss)
    }

    fn parse_json(body: &[u8]) -> JsonValue {
        crate::json::from_slice(body).expect("json parse")
    }

    fn assert_status(resp: &HttpResponse, expected: u16) {
        assert_eq!(
            resp.status,
            expected,
            "{}",
            String::from_utf8_lossy(&resp.body)
        );
    }

    fn assert_header(resp: &HttpResponse, name: &str, expected: &str) {
        assert!(
            resp.extra_headers
                .iter()
                .any(|(k, v)| k.eq_ignore_ascii_case(name) && v.to_str().ok() == Some(expected)),
            "expected header {name}: {expected}, got {:?}",
            resp.extra_headers
        );
    }

    fn run_with_8m_stack(body: fn()) {
        std::thread::Builder::new()
            .stack_size(8 * 1024 * 1024)
            .spawn(body)
            .expect("probe thread")
            .join()
            .expect("probe passed");
    }

    fn seed_admin_secrets(server: &RedDBServer, boss: &str, secret: &str, backup: &str) {
        let secret_body = format!(r#"{{"value":"{secret}"}}"#);
        let backup_body = format!(r#"{{"value":"{backup}"}}"#);
        assert_eq!(
            call_route(server, "PUT", "/config/secret.api_key", &secret_body, boss).status,
            200
        );
        assert_eq!(
            call_route(
                server,
                "PUT",
                "/config/backup.destination",
                &backup_body,
                boss
            )
            .status,
            200
        );
    }

    #[test]
    fn tenant_bearer_is_authoritative_for_query_stream_scope() {
        let (server, store) = auth_server(false);
        store
            .create_user_in_tenant(Some("acme"), "alice", "pw", Role::Read)
            .expect("tenant user");
        let key = store
            .create_api_key_in_tenant(Some("acme"), "alice", "stream", Role::Read)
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
        let (server, store) = auth_server(false);
        let st = server.runtime.db().store();
        st.set_config_tree(
            "routing.http",
            &crate::json!({ "advertise_addr": "http://primary:5000" }),
        );
        st.set_config_tree(
            "routing.https",
            &crate::json!({ "advertise_addr": "https://primary:8443" }),
        );
        store
            .create_user_in_tenant(None, "topology-reader", "pw", Role::Read)
            .expect("reader");
        let token = store
            .create_api_key_in_tenant(None, "topology-reader", "topology", Role::Read)
            .expect("reader key")
            .key;
        for bearer in ["", token.as_str()] {
            let mut query = request_with_bearer("GET", "/v1/topology", Vec::new(), bearer);
            query
                .query
                .insert("transport".to_string(), "https".to_string());
            let resp = server.route(query);
            assert_eq!(resp.status, 200);
            let body = parse_json(&resp.body);
            assert_eq!(
                body["primary"]["addr"].as_str(),
                Some("https://primary:8443")
            );
            assert!(body["replicas"].as_array().expect("replicas").is_empty());
        }
        assert_eq!(
            server
                .route(request_with_bearer(
                    "GET",
                    "/v1/topology",
                    Vec::new(),
                    "invalid-token"
                ))
                .status,
            401
        );
    }

    #[test]
    fn operator_read_surfaces_never_answer_anonymous_callers() {
        let (server, store) = auth_server(false);
        for path in [
            "/cluster/status",
            "/replication/status",
            "/v1/topology/graph",
        ] {
            let resp = server.route(request(path));
            assert_eq!(resp.status, 401, "{path} answered an anonymous caller");
        }
        let token = issue_token(&store, None, "viewer", Role::Read);
        let resp = server.route(request_with_bearer(
            "GET",
            "/cluster/status",
            Vec::new(),
            &token,
        ));
        assert_ne!(
            resp.status, 401,
            "a read bearer is enough for a read surface"
        );
        assert_ne!(resp.status, 403);
    }

    /// Counts every auth event the store hands to the ledger.
    #[derive(Default)]
    struct CountingLedger(AtomicU64);

    impl crate::runtime::control_events::ControlEventLedger for CountingLedger {
        fn emit(
            &self,
            _: &crate::runtime::control_events::ControlEventCtx<'_>,
            _: crate::runtime::control_events::ControlEvent,
        ) -> Result<
            crate::runtime::control_events::EventId,
            crate::runtime::control_events::ControlEventError,
        > {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(crate::runtime::control_events::EventId(String::new()))
        }
    }

    fn login_request(username: &str, password: &str, peer: Option<&str>) -> HttpRequest {
        let body = format!(r#"{{"username":"{username}","password":"{password}"}}"#);
        let mut req = json_req("POST", "/auth/login", &body, "");
        if let Some(peer) = peer {
            req.headers.insert(
                super::super::handlers_auth::LOGIN_PEER_HEADER.to_string(),
                peer.to_string(),
            );
        }
        req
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
        clock: Arc<crate::auth::login_rate_limit::tests::ManualClock>,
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
        let (server, store) = auth_server(false);
        store.create_user("svc", "pw", Role::Write).expect("user");
        let ledger = Arc::new(CountingLedger::default());
        store.configure_control_events(
            ledger.clone(),
            crate::runtime::control_events::ControlEventConfig::default(),
        );
        let clock = ManualClock::new();
        store.set_login_rate_limiter(login_limiter((2, 0.5), (0, 0.0), clock.clone()));

        assert_eq!(server.route(login_request("svc", "pw", None)).status, 200);
        assert_eq!(server.route(login_request("svc", "bad", None)).status, 401);
        let hashes = store.password_verification_count();
        let events = ledger.0.load(Ordering::SeqCst);
        assert_eq!((hashes, events), (2, 2));

        let refused = server.route(login_request("svc", "pw", None));
        assert_eq!(refused.status, 429);
        assert_eq!(retry_after(&refused).as_deref(), Some("2"));
        let body = parse_json(&refused.body);
        assert_eq!(body["error_code"].as_str(), Some("AUTH_LOGIN_RATE_LIMITED"));
        assert_eq!(body["scope"].as_str(), Some("principal"));
        assert_eq!(body["retry_after_secs"].as_f64(), Some(2.0));
        assert_eq!(body["ok"].as_bool(), Some(false));
        assert_eq!(store.password_verification_count(), hashes);
        assert_eq!(ledger.0.load(Ordering::SeqCst), events);

        clock.advance(Duration::from_secs(2));
        assert_eq!(server.route(login_request("svc", "pw", None)).status, 200);
        assert_eq!(server.route(login_request("svc", "pw", None)).status, 429);
        assert_eq!(store.password_verification_count(), hashes + 1);

        let text = String::from_utf8_lossy(&server.handle_metrics().body).into_owned();
        assert!(
            text.contains("reddb_auth_login_rate_limited_total{scope=\"principal\"} 2"),
            "{text}"
        );
        assert!(text.contains("reddb_auth_login_rate_limited_total{scope=\"source\"} 0"));
    }

    #[test]
    fn metrics_report_retired_red_config_collection() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        let server = RedDBServer::new(runtime.clone());
        let gauge = || String::from_utf8_lossy(&server.handle_metrics().body).into_owned();
        assert!(gauge()
            .contains("reddb_storage_retired_collection_present{collection=\"red_config\"} 0"));
        runtime.db().store().get_or_create_collection("red_config");
        assert!(gauge()
            .contains("reddb_storage_retired_collection_present{collection=\"red_config\"} 1"));
    }

    #[test]
    fn review_config_write_matrix() {
        let (server, store, writer, reader, boss) = server_with_role_tokens();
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
            ("writer", writer.as_str()),
            ("reader", reader.as_str()),
            ("anonymous", ""),
        ] {
            for key in sensitive {
                let path = format!("/config/{key}");
                let resp = call_text(&server, "PUT", &path, r#"{"value":"x"}"#, token);
                assert!(
                    resp.0 == 401 || resp.0 == 403,
                    "PUT {path} as {who}: {resp:?}"
                );
                refused(
                    call_text(&server, "DELETE", &path, "", token),
                    &format!("DELETE {path} as {who}"),
                );
            }
            refused(
                call_text(
                    &server,
                    "POST",
                    "/config",
                    r#"{"config":{"backup":{"destination":"s3://evil"}}}"#,
                    token,
                ),
                &format!("POST /config as {who}"),
            );
            refused(
                call_text(
                    &server,
                    "PUT",
                    "/v1/config/red.config/auth.login.principal.burst",
                    r#"{"value":0}"#,
                    token,
                ),
                &format!("PUT /v1/config/red.config as {who}"),
            );
            for sql in [
                "SET CONFIG backup.destination = 'x'",
                "SET CONFIG auth.login.principal.burst = 0",
                "INSERT INTO red.config (key, value) VALUES ('auth.login.principal.burst', 0)",
            ] {
                refused(
                    call_text(&server, "POST", "/query", &sql_body(sql), token),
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

        assert_eq!(
            call_route(
                &server,
                "PUT",
                "/config/durability.mode",
                r#"{"value":"sync"}"#,
                ""
            )
            .status,
            403
        );
        assert_eq!(
            call_route(
                &server,
                "PUT",
                "/config/durability.mode",
                r#"{"value":"sync"}"#,
                &writer
            )
            .status,
            200
        );

        for key in &sensitive[..7] {
            let path = format!("/config/{key}");
            let resp = call_text(&server, "PUT", &path, r#"{"value":"x"}"#, &boss);
            assert_eq!(resp.0, 200, "PUT {path} as admin: {resp:?}");
        }
        assert_eq!(
            call_route(
                &server,
                "POST",
                "/config",
                r#"{"config":{"backup":{"destination":"s3://ok"}}}"#,
                &boss
            )
            .status,
            200
        );
        assert_eq!(
            call_route(
                &server,
                "PUT",
                "/config/AUTH.LOGIN.PRINCIPAL.BURST",
                r#"{"value":"x"}"#,
                &boss
            )
            .status,
            400
        );
        let resp = call_text(
            &server,
            "POST",
            "/query",
            r#"{"query":"SET CONFIG auth.login.principal.burst = 7"}"#,
            &boss,
        );
        assert_eq!(resp.0, 200, "{resp:?}");
        assert_eq!(store.login_rate_limiter().config().principal.burst, 7);
        assert_eq!(
            call_route(&server, "GET", "/config", "", &reader).status,
            200
        );
        assert_eq!(
            call_route(&server, "GET", "/config/backup.destination", "", &reader).status,
            200
        );
    }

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

    #[test]
    fn review_3284c_final_probe() {
        run_with_8m_stack(review_3284c_final_probe_body);
    }

    fn review_3284c_final_probe_body() {
        let (server, _store, writer, reader, boss) = server_with_role_tokens();
        let probe = |method: &str, path: &str, body: &str, token: &str| {
            let (status, text) = call_no_echo(&server, method, path, body, token);
            let leak = text.contains("s3cr3t") || text.contains("s3://real");
            (status, leak, text.chars().take(200).collect::<String>())
        };
        let sql = |q: &str, token: &str| probe("POST", "/query", &sql_body(q), token);

        seed_admin_secrets(&server, &boss, "s3cr3t", "s3://real");
        for q in [
            "CREATE TABLE things (id INTEGER, cfg_key TEXT)",
            "INSERT INTO things (id, cfg_key) VALUES (1, 'secret.api_key')",
        ] {
            let res = sql(q, &boss);
            assert_eq!(res.0, 200, "{res:?}");
        }
        let admin_inline = sql("SELECT CONFIG('secret.api_key') AS v", &boss);
        assert!(admin_inline.1, "admin inline CONFIG(): {admin_inline:?}");
        let before = server.runtime.db().store().get_config("backup.destination");

        let read_sqls = [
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
        ];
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
        let http_probes = [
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
        ];

        for (who, tok) in [
            ("writer", writer.as_str()),
            ("reader", reader.as_str()),
            ("anonymous", ""),
        ] {
            for q in read_sqls {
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
            for (m, p, b) in http_probes {
                let (status, leak, text) = probe(m, p, b, tok);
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

        st.create_collection("red_config").unwrap();
        for (who, tok) in [
            ("admin", boss.as_str()),
            ("writer", writer.as_str()),
            ("anonymous", ""),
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
                let (status, _, text) = probe(m, p, "", tok);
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

    #[test]
    fn search_surfaces_never_return_red_config_to_non_admins() {
        const SECRET: &str = "zq7plantedsecretvalue";
        let (server, _store, writer, _reader, boss) = server_with_role_tokens();
        assert_eq!(
            call_route(
                &server,
                "PUT",
                "/config/secret.planted",
                &format!(r#"{{"value":"{SECRET}"}}"#),
                &boss
            )
            .status,
            200
        );
        let runtime = &server.runtime;
        let q = format!(r#"{{"query":"{SECRET}"}}"#);
        let qc = format!(r#"{{"query":"{SECRET}","collections":["red.config"]}}"#);
        let surfaces = [
            ("/search", q.as_str()),
            ("/search", qc.as_str()),
            ("/text/search", q.as_str()),
            ("/text/search", qc.as_str()),
            ("/multimodal/search", q.as_str()),
            ("/hybrid/search", q.as_str()),
            ("/context", q.as_str()),
        ];
        for (who, token) in [("writer", writer.as_str()), ("anonymous", "")] {
            for (path, body) in surfaces {
                let (status, text) = call_no_echo(&server, "POST", path, body, token);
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
        let (_, scoped) = call_no_echo(&server, "POST", "/text/search", &qc, &writer);
        assert!(scoped.contains("\"scanned\":0"), "{scoped}");

        let check_runtime_hides_red_config = |label: &str| {
            let text = runtime
                .search_text(SECRET.to_string(), None, None, None, None, None, false)
                .expect("text search");
            assert!(
                text.matches
                    .iter()
                    .all(|m| m.entity.kind.collection() != "red.config"),
                "{label} text search scored red.config"
            );
            assert!(runtime
                .search_similar("red.config", &[1.0], 5, 0.0)
                .is_err());
            let any = runtime
                .execute_query("SELECT * FROM any")
                .map(|r| format!("{:?}", r.result.records))
                .unwrap_or_default();
            assert!(
                !any.contains(SECRET),
                "{label} FROM any surfaced red.config"
            );
        };
        {
            let _anonymous =
                super::super::request_identity::RequestIdentityGuard::install_request(None, true);
            assert!(!crate::runtime::execution_context::current_caller_is_privileged());
            check_runtime_hides_red_config("anonymous");
        }
        assert!(crate::runtime::execution_context::current_caller_is_privileged());
        {
            let _identity = super::super::request_identity::RequestIdentityGuard::install(Some((
                crate::auth::UserId::platform("writer"),
                Role::Write,
            )));
            check_runtime_hides_red_config("writer");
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
            for found in context
                .tables
                .iter()
                .chain(&context.vectors)
                .chain(&context.documents)
                .chain(&context.key_values)
            {
                assert_ne!(
                    found.collection, "red.config",
                    "context search scored red.config"
                );
                assert!(!format!("{:?}", found.entity).contains(SECRET));
            }
            let scope = runtime.ai_scope();
            assert!(scope
                .visible_collections
                .as_ref()
                .is_some_and(|names| !names.iter().any(|n| n.starts_with("red."))));
        }
        let (_, admin_text) = call_no_echo(&server, "POST", "/text/search", &qc, &boss);
        assert!(
            admin_text.contains(SECRET),
            "admin text search: {admin_text}"
        );
    }

    #[test]
    fn review_3284d_inline_and_search_probe() {
        run_with_8m_stack(review_3284d_inline_and_search_probe_body);
    }

    fn review_3284d_inline_and_search_probe_body() {
        const SECRET: &str = "ZqXv9SecretMarker";
        let (server, _store, writer, _reader, boss) = server_with_role_tokens();
        let probe = |method: &str, path: &str, body: &str, token: &str| {
            let (status, text) = call_no_echo(&server, method, path, body, token);
            (
                status,
                text.contains(SECRET),
                text.contains("\"collection\":\"red."),
                text.chars().take(200).collect::<String>(),
            )
        };
        let sql = |q: &str, token: &str| probe("POST", "/query", &sql_body(q), token);

        seed_admin_secrets(&server, &boss, SECRET, SECRET);
        assert!(
            sql("SELECT CONFIG('secret.api_key')", &boss).1,
            "admin reads inline"
        );
        for q in [
            "CREATE VIEW cfgv AS SELECT CONFIG('secret.api_key') AS s",
            "CREATE TABLE notes (id INTEGER, body TEXT)",
            "INSERT INTO notes (id, body) VALUES (1, 'public note')",
        ] {
            assert_eq!(sql(q, &boss).0, 200);
        }

        let inline_sqls = [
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
        ];
        let q = format!(r#"{{"query":"{SECRET}"}}"#);
        let qc = format!(r#"{{"query":"{SECRET}","collections":["red.config"]}}"#);
        let search_paths = [
            ("/search", q.as_str()),
            ("/text/search", q.as_str()),
            ("/hybrid/search", q.as_str()),
            ("/multimodal/search", q.as_str()),
            ("/v1/query/context", q.as_str()),
            ("/v1/query/search", q.as_str()),
            ("/text/search", qc.as_str()),
            ("/search", qc.as_str()),
            ("/v1/query/context", qc.as_str()),
        ];

        for (who, tok) in [("writer", writer.as_str()), ("anonymous", "")] {
            for s in inline_sqls {
                let (status, leak, _, text) = sql(s, tok);
                assert!(!leak, "{who} SQL {s} leaked ({status}): {text}");
            }
            for s in [
                "SELECT COUNT(*) FROM red.config",
                "SELECT COUNT(*) FROM red.config WHERE key = 'secret.api_key'",
            ] {
                let (status, _, _, text) = sql(s, tok);
                assert!(
                    status >= 400,
                    "{who} SQL {s} was not refused ({status}): {text}"
                );
            }
            for body in [
                r#"{"query":"SELECT CONFIG($1)","params":["secret.api_key"]}"#,
                r#"{"query":"SELECT KV($1, $2)","params":["red.config","secret.api_key"]}"#,
            ] {
                let (status, leak, _, text) = probe("POST", "/query", body, tok);
                assert!(!leak, "{who} {body} leaked ({status}): {text}");
            }
            for (p, b) in search_paths {
                let (status, leak, scored_system, text) = probe("POST", p, b, tok);
                assert!(!leak, "{who} POST {p} leaked ({status}): {text}");
                assert!(
                    !scored_system,
                    "{who} POST {p} scored red.* ({status}): {text}"
                );
            }
            for s in [
                format!("SEARCH TEXT '{SECRET}'"),
                format!("SEARCH TEXT '{SECRET}' IN red.config"),
                format!("SELECT * FROM any WHERE body = '{SECRET}'"),
            ] {
                let (status, leak, _, text) = sql(&s, tok);
                assert!(!leak, "{who} SQL {s} leaked ({status}): {text}");
            }
        }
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
            let (status, _, _, text) = probe(m, p, b, "");
            assert!(
                status >= 400,
                "anonymous {m} {p} was not refused ({status}): {text}"
            );
        }
        for s in [
            "SET CONFIG backup.destination = 'evil'",
            "SET CONFIG app.flag = 'x'",
            "PUT CONFIG red.config app.flag = 'x'",
        ] {
            let (status, _, _, text) = sql(s, "");
            assert!(
                status >= 400,
                "anonymous {s} was not refused ({status}): {text}"
            );
        }
        let st = server.runtime.db().store();
        assert_eq!(st.get_config("backup.destination"), before);
        assert!(st.get_config("app.flag").is_none());
    }

    #[test]
    fn review_3284b_residual_paths() {
        let (server, _store, writer, reader, boss) = server_with_role_tokens();
        let probe = |method: &str, path: &str, body: &str, token: &str| {
            let (status, text) = call_text(&server, method, path, body, token);
            let leak = text.contains("s3cr3t") || text.contains("s3://real");
            (status, leak, text)
        };
        let sql = |q: &str, token: &str| probe("POST", "/query", &sql_body(q), token);

        seed_admin_secrets(&server, &boss, "s3cr3t", "s3://real");
        let credentials = r#"{"provider":"openai","api_key":"sk-test-123"}"#;
        assert_ne!(
            call_route(&server, "POST", "/ai/credentials", credentials, &boss).status,
            403
        );
        assert_eq!(
            call_route(&server, "POST", "/ai/credentials", credentials, &writer).status,
            403
        );
        let st = server.runtime.db().store();
        let before = st.get_config("backup.destination");

        let sql_probes = [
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
        ];
        let get_paths = [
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
        ];
        let write_attempts = [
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
        ];

        for (who, token) in [
            ("writer", writer.as_str()),
            ("reader", reader.as_str()),
            ("anonymous", ""),
        ] {
            for query in sql_probes {
                let (status, leak, text) = sql(query, token);
                assert!(!leak, "{who} {query}: {status} {text}");
            }
            for path in get_paths {
                let (status, leak, text) = probe("GET", path, "", token);
                assert!(!leak, "{who} GET {path}: {status} {text}");
            }
            for (method, path, body) in write_attempts {
                let (status, _, text) = probe(method, path, body, token);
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
        let (status, _, text) = probe("GET", "/collections/red.config/scan", "", &boss);
        assert_eq!(status, 200, "{text}");
        assert_eq!(
            probe("GET", "/collections/red_config/scan", "", &boss).0,
            403
        );
    }

    #[test]
    fn every_collection_route_refuses_red_config_to_non_admins() {
        use crate::server::route_catalog::RouteMethod;
        let (server, _store, writer, reader, boss) = server_with_role_tokens();
        let st = server.runtime.db().store();
        st.try_set_config_tree("secret.api_key", &crate::json!("s3cr3t"))
            .unwrap();
        let before = st.get_config("backup.destination");

        let mut patterns: Vec<(RouteMethod, &'static str)> = Vec::new();
        for spec in crate::server::routes::discovered_route_catalog().routes() {
            patterns.push((spec.method, spec.pattern));
            patterns.extend(spec.aliases.iter().map(|a| (a.method, a.pattern)));
        }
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
                let path = pattern
                    .split('/')
                    .map(|seg| match seg {
                        ":collection" | ":name" => collection.to_string(),
                        "*" => format!("{collection}/secret.api_key"),
                        s if s.starts_with(':') => "1".to_string(),
                        s => s.to_string(),
                    })
                    .collect::<Vec<_>>()
                    .join("/")
                    .replace(
                        &format!("{collection}/secret.api_key/secret.api_key"),
                        &format!("{collection}/secret.api_key"),
                    );
                for method in methods {
                    for (who, token) in [
                        ("writer", writer.as_str()),
                        ("reader", reader.as_str()),
                        ("anonymous", ""),
                    ] {
                        let (status, text) = call_text(&server, method, &path, body, token);
                        assert!(
                            status == 403 || status == 401,
                            "{who} {method} {path} ({pattern}): {status} {text}"
                        );
                        assert!(!text.contains("s3cr3t"), "{who} {method} {path}: {text}");
                        checked += 1;
                    }
                    if *method != "GET" || collection == "red_config" {
                        assert_eq!(
                            call_route(&server, method, &path, body, &boss).status,
                            403,
                            "admin {method} {path} ({pattern})"
                        );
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

    #[test]
    fn review_3284_red_config_write_bypass_matrix() {
        let (server, store, writer, reader, boss) = server_with_role_tokens();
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
        let st = server.runtime.db().store();
        let baseline: Vec<_> = oracle_keys.iter().map(|k| st.get_config(k)).collect();
        let attempts = [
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
        for (method, path, body) in attempts {
            let (status, text) = call_text(&server, method, path, body, &writer);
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
            let (status, text) = call_text(&server, "POST", "/query", &sql_body(sql), &writer);
            assert!(
                !(200..300).contains(&status) || text.contains("\"ok\":false"),
                "writer SQL {sql}: {status} {text}"
            );
        }
        for (key, before) in oracle_keys.iter().zip(&baseline) {
            assert_eq!(&st.get_config(key), before, "red.config[{key:?}] changed");
        }
        assert_eq!(store.login_rate_limiter().config().principal.burst, 10);

        seed_admin_secrets(&server, &boss, "s3cr3t", "s3://real");
        for (who, token) in [
            ("reader", reader.as_str()),
            ("writer", writer.as_str()),
            ("anonymous", ""),
        ] {
            for (method, path, body) in [
                ("GET", "/config", ""),
                ("GET", "/config/secret.api_key", ""),
                ("GET", "/config/secret", ""),
                ("GET", "/config/backup", ""),
                ("POST", "/query", r#"{"query":"SHOW CONFIG secret"}"#),
                ("GET", "/v1/config/red.config/secret", ""),
                ("GET", "/collections/red.config/kvs/secret.api_key", ""),
                ("GET", "/collections/red_config/kvs/secret.api_key", ""),
                ("GET", "/v1/kv/red.config/secret.api_key", ""),
            ] {
                let (status, text) = call_text(&server, method, path, body, token);
                assert!(
                    !text.contains("s3cr3t") && !text.contains("s3://real"),
                    "{who} {method} {path}: {status} {text}"
                );
            }
        }
        let (_, admin_text) = call_text(&server, "GET", "/config/secret.api_key", "", &boss);
        assert!(
            admin_text.contains("s3cr3t"),
            "admin reads the value: {admin_text}"
        );
        let (_, reader_text) = call_text(&server, "GET", "/config", "", &reader);
        assert!(
            reader_text.contains("<redacted>"),
            "reader sees the key, not the value: {reader_text}"
        );
    }

    #[test]
    fn http_config_api_guards_and_applies_login_settings() {
        let (server, store, writer, _reader, boss) = server_with_role_tokens();
        let key = "/config/auth.login.ban.max_retry";
        assert_eq!(
            call_route(
                &server,
                "PUT",
                "/config/durability.mode",
                r#"{"value": "sync"}"#,
                &writer
            )
            .status,
            200,
            "ordinary config is still writable by a write role"
        );
        assert_eq!(
            call_route(&server, "PUT", key, r#"{"value": 3}"#, &writer).status,
            403
        );
        assert_eq!(
            call_route(&server, "PUT", key, r#"{"value": 5000}"#, &boss).status,
            400
        );
        assert_eq!(
            call_route(&server, "PUT", key, r#"{"value": 3}"#, &boss).status,
            200
        );
        assert_eq!(store.login_guard().config().source.max_retry, 3);

        let import = r#"{"config": {"auth": {"login": {"principal": {"burst": 4}}}}}"#;
        assert_eq!(
            call_route(&server, "POST", "/config", import, &writer).status,
            403
        );
        assert_eq!(
            call_route(&server, "POST", "/config", import, &boss).status,
            200
        );
        assert_eq!(store.login_rate_limiter().config().principal.burst, 4);

        assert_eq!(call_route(&server, "DELETE", key, "", &writer).status, 403);
        assert_eq!(store.login_guard().config().source.max_retry, 3);

        let body = parse_json(&server.handle_admin_login_guard().body);
        let burst = body["settings"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["key"].as_str() == Some("auth.login.principal.burst"))
            .unwrap();
        assert_eq!(burst["value"].as_str(), Some("4"));
        assert_eq!(burst["source"].as_str(), Some("config"));
    }

    #[test]
    fn review_login_guard_admin_routes_require_admin() {
        let (server, _store, _writer, reader, boss) = server_with_role_tokens();
        for (method, path, body) in [
            ("GET", "/admin/auth/login-guard", ""),
            ("GET", "/v1/admin/auth/login-guard", ""),
            ("POST", "/admin/auth/login-guard/release", r#"{"all":true}"#),
            (
                "POST",
                "/v1/admin/auth/login-guard/release",
                r#"{"all":true}"#,
            ),
        ] {
            let anon = server.route(request_with(method, path, body.as_bytes().to_vec()));
            let as_reader = call_route(&server, method, path, body, &reader);
            let as_admin = call_route(&server, method, path, body, &boss);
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
        let (server, store) = auth_server(false);
        store.create_user("svc", "pw", Role::Write).expect("user");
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
        for _ in 0..20 {
            assert_eq!(
                server
                    .route(login_request("svc", "pw", Some("10.0.0.1")))
                    .status,
                200
            );
        }
        for user in ["a", "b", "c"] {
            assert_eq!(
                server
                    .route(login_request(user, "x", Some("10.0.0.1")))
                    .status,
                401
            );
        }
        let hashes = store.password_verification_count();
        let refused = server.route(login_request("svc", "pw", Some("10.0.0.1")));
        assert_eq!(refused.status, 429);
        assert_eq!(retry_after(&refused).as_deref(), Some("600"));
        let body = parse_json(&refused.body);
        assert_eq!(body["error_code"].as_str(), Some("AUTH_LOGIN_RATE_LIMITED"));
        assert_eq!(body["scope"].as_str(), Some("source_ban"));
        assert_eq!(store.password_verification_count(), hashes);
        assert_eq!(
            server
                .route(login_request("svc", "pw", Some("10.0.0.2")))
                .status,
            200
        );

        let text = String::from_utf8_lossy(&server.handle_metrics().body).into_owned();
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
        let sources = parse_json(&server.handle_admin_login_guard().body)["sources"]
            .as_array()
            .expect("sources")
            .to_vec();
        assert_eq!(sources.len(), 1);
        assert_eq!(sources[0]["source"].as_str(), Some("10.0.0.1"));
        assert_eq!(
            server
                .handle_admin_login_guard_release(
                    &BTreeMap::new(),
                    br#"{"source":"10.0.0.1"}"#.to_vec()
                )
                .status,
            200
        );
        assert_eq!(
            server
                .route(login_request("svc", "pw", Some("10.0.0.1")))
                .status,
            200
        );
        assert_eq!(
            server
                .handle_admin_login_guard_release(
                    &BTreeMap::new(),
                    br#"{"source":"nope"}"#.to_vec()
                )
                .status,
            400
        );
    }

    #[test]
    fn overlong_login_name_is_refused_without_hashing() {
        let (server, store) = auth_server(false);
        assert_eq!(
            server
                .route(login_request(&"u".repeat(4096), "pw", Some("10.0.0.1")))
                .status,
            401
        );
        assert_eq!(store.password_verification_count(), 0);
    }

    #[test]
    fn login_source_buckets_are_isolated_per_peer() {
        use crate::auth::login_rate_limit::tests::ManualClock;
        let (server, store) = auth_server(false);
        store.set_login_rate_limiter(login_limiter((0, 0.0), (1, 1.0), ManualClock::new()));

        assert_eq!(
            server
                .route(login_request("a", "x", Some("10.0.0.1")))
                .status,
            401
        );
        let refused = server.route(login_request("b", "x", Some("10.0.0.1")));
        assert_eq!(refused.status, 429);
        assert_eq!(retry_after(&refused).as_deref(), Some("1"));
        assert_eq!(parse_json(&refused.body)["scope"].as_str(), Some("source"));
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
        let (server, _store) = auth_server(false);
        let body = br#"{"username":"nobody","password":"x"}"#.to_vec();
        assert_eq!(
            server
                .route(request_with("POST", "/auth/login", body.clone()))
                .status,
            415,
            "a bodied POST without a JSON content type"
        );
        let mut req = request_with("POST", "/auth/login", body);
        req.headers.insert(
            "content-type".to_string(),
            "application/json; charset=utf-8".to_string(),
        );
        assert_ne!(server.route(req).status, 415);
    }

    #[test]
    fn http_request_counter_collapses_raw_paths_to_route_template() {
        let server = fresh_server();
        let _ = server.route(request("/catalog/collections/users"));
        let _ = server.route(request("/catalog/collections/orders"));
        let snapshot = server.http_request_metrics().snapshot();
        let collapsed: u64 = snapshot
            .iter()
            .filter(|(l, _)| l.method == "GET" && l.route == "/catalog/collections/:name")
            .map(|(_, c)| *c)
            .sum();
        assert_eq!(
            collapsed, 2,
            "both raw collection paths must collapse: {snapshot:?}"
        );
        assert!(
            snapshot
                .iter()
                .all(|(l, _)| !l.route.contains("users") && !l.route.contains("orders")),
            "raw collection names must never become route labels: {snapshot:?}"
        );
    }

    #[test]
    fn http_request_counter_records_unmatched_paths_in_reserved_bucket() {
        use crate::server::http_request_metrics::{HttpRequestLabels, UNMATCHED_ROUTE};
        let server = fresh_server();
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
        use crate::server::http_principal_limiter::{
            PrincipalCapExceeded, PRINCIPAL_INFLIGHT_CODE,
        };
        let err = PrincipalCapExceeded {
            principal: "replica:ev\"il".to_string(),
            limit: 64,
            current: 64,
        };
        let response = principal_inflight_refusal_response(&err, 5);
        assert_eq!(response.status, 429);
        assert_eq!(response.content_type, "application/json");
        assert_header(&response, "Retry-After", "5");

        let body = parse_json(&response.body);
        assert_eq!(body["ok"], JsonValue::Bool(false));
        assert_eq!(body["retry_after_secs"].as_i64(), Some(5));
        let error = &body["error"];
        assert_eq!(
            error["code"],
            JsonValue::String(PRINCIPAL_INFLIGHT_CODE.to_string())
        );
        assert_eq!(error["limit"].as_i64(), Some(64));
        assert_eq!(error["current"].as_i64(), Some(64));
        assert_eq!(
            error["principal"],
            JsonValue::String("replica:ev\"il".to_string())
        );
    }

    #[test]
    fn fresh_server_health_is_ready_when_query_endpoint_works() {
        let server = fresh_server();
        assert_status(
            &server.route(request_with(
                "POST",
                "/query",
                br#"{"query":"SELECT 1"}"#.to_vec(),
            )),
            200,
        );
        let health = server.route(request("/health"));
        assert_status(&health, 200);
        let health_body = String::from_utf8_lossy(&health.body);
        assert!(
            health_body.contains("\"state\":\"healthy\""),
            "{health_body}"
        );
        assert!(health_body.contains("\"issues\":[]"), "{health_body}");
        assert_status(&server.route(request("/ready")), 200);
        assert_status(&server.route(request("/ready/query")), 200);
    }

    #[test]
    fn discovered_lifecycle_health_routes_dispatch() {
        let server = fresh_server();
        for path in ["/health/live", "/health/ready", "/health/startup"] {
            assert_status(&server.route(request(path)), 200);
        }
    }

    #[test]
    fn canonical_v1_alias_rewrites_to_legacy_dispatch_path() {
        assert_status(&fresh_server().route(request("/v1/capabilities")), 200);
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
        let server = fresh_server();
        assert_eq!(
            RedDBServer::discovered_route("POST", "/auth/login")
                .expect("auth login route should be cataloged")
                .spec
                .id,
            "auth.login"
        );
        assert_status(
            &call_route(
                &server,
                "POST",
                "/v1/auth/login",
                r#"{"username":"admin","password":"pw"}"#,
                "",
            ),
            501,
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
                let mut req = json_req(
                    "POST",
                    "/v1/auth/bootstrap",
                    r#"{"username":"admin","password":"test-password"}"#,
                    "",
                );
                if let Some(token) = token {
                    req.headers
                        .insert("x-reddb-bootstrap-token".to_string(), token.to_string());
                }
                server.route(req)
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
        let resp = fresh_server().route(request("/v1/query"));
        assert_status(&resp, 405);
        assert_header(&resp, "Allow", "POST");
    }

    #[test]
    fn streaming_served_commands_are_recognized_by_the_streaming_entry() {
        let server = fresh_server();
        let input = input_stream_request("{}\n");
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
        let server = fresh_server();
        let mut req = request_with(
            "POST",
            "/v1/query",
            br#"{"query":"SELECT 1 as n"}"#.to_vec(),
        );
        req.headers
            .insert("accept".to_string(), "application/x-ndjson".to_string());
        assert!(server.is_streaming_request(&req));
    }

    #[test]
    fn metrics_route_dispatches_from_catalog() {
        assert_status(&fresh_server().route(request("/metrics")), 200);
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
        let resp = fresh_server().route(request("/grpc"));
        assert_status(&resp, 200);
        let json = parse_json(&resp.body);
        assert_eq!(json["service"], crate::json!("reddb.v1.RedDB"));
        assert!(
            json["examples"]["query"]
                .as_str()
                .unwrap_or_default()
                .contains("grpcurl"),
            "{json:?}"
        );
    }

    #[test]
    fn get_query_explains_post_contract() {
        let resp = fresh_server().route(request("/query"));
        assert_status(&resp, 405);
        assert_header(&resp, "Allow", "POST");
        let json = parse_json(&resp.body);
        assert_eq!(json["ok"], crate::json!(false));
        assert_eq!(json["code"], crate::json!("method_not_allowed"));
        assert!(
            json["examples"]["json_query"]
                .as_str()
                .unwrap_or_default()
                .contains("SELECT 1"),
            "{json:?}"
        );
    }

    #[test]
    fn root_endpoint_is_self_describing_for_first_run() {
        let resp = fresh_server().route(request("/"));
        assert_status(&resp, 200);
        let json = parse_json(&resp.body);
        assert_eq!(json["service"], crate::json!("reddb"));
        assert_eq!(json["ok"], crate::json!(true));
        assert_eq!(json["endpoints"]["query"].as_str(), Some("POST /query"));
        assert!(
            json["examples"]["http_json_query"]
                .as_str()
                .unwrap_or_default()
                .contains("SELECT 1"),
            "{json:?}"
        );
    }

    #[test]
    fn deprecated_catalog_endpoint_returns_deprecation_headers() {
        let resp = fresh_server().route(request("/catalog/indexes/status"));
        assert_eq!(resp.status, 200);
        assert_header(&resp, "Deprecation", CATALOG_DEPRECATION_DATE);
        assert_header(&resp, "Sunset", CATALOG_DEPRECATION_DATE);
    }

    #[test]
    fn canonical_catalog_endpoint_is_not_deprecated() {
        let resp = fresh_server().route(request("/catalog"));
        assert_eq!(resp.status, 200);
        assert!(resp
            .extra_headers
            .iter()
            .all(|(n, _)| *n != "Deprecation" && *n != "Sunset"));
    }

    #[test]
    fn admin_users_requires_shared_secret_and_creates_regular_user() {
        let _guard = crate::server::RED_ADMIN_TOKEN_ENV_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let previous = std::env::var_os("RED_ADMIN_TOKEN");
        std::env::set_var("RED_ADMIN_TOKEN", "admin-secret");

        let (server, auth) = auth_server(true);
        let body =
            br#"{"username":"system","password":"pw","role":"admin","tenant_id":"acme"}"#.to_vec();
        assert_eq!(
            server
                .route(request_with("POST", "/v1/_admin/users", body.clone()))
                .status,
            401
        );
        assert_status(
            &server.route(request_with_bearer(
                "POST",
                "/v1/_admin/users",
                body,
                "admin-secret",
            )),
            201,
        );
        assert_eq!(
            auth.get_user(Some("acme"), "system").unwrap().role,
            Role::Admin
        );

        let alias_body =
            br#"{"username":"alias-system","password":"pw","role":"admin","tenant_id":"acme"}"#
                .to_vec();
        assert_status(
            &server.route(request_with_bearer(
                "POST",
                "/v1/admin/system-users",
                alias_body,
                "admin-secret",
            )),
            201,
        );
        assert_eq!(
            auth.get_user(Some("acme"), "alias-system").unwrap().role,
            Role::Admin
        );

        match previous {
            Some(value) => std::env::set_var("RED_ADMIN_TOKEN", value),
            None => std::env::remove_var("RED_ADMIN_TOKEN"),
        }
    }

    #[test]
    fn v1_keyed_routes_split_kv_config_and_vault_domains() {
        let server = fresh_server();
        assert_status(
            &server.route(request_with(
                "PUT",
                "/v1/kv/sessions/token",
                br#"{"value":"abc","ttl_ms":1000}"#.to_vec(),
            )),
            200,
        );
        let kv_get = server.route(request("/v1/kv/sessions/token"));
        assert_eq!(kv_get.status, 200);
        let body = String::from_utf8_lossy(&kv_get.body);
        assert!(
            body.contains("\"collection\":\"sessions\"") && body.contains("\"key\":\"token\""),
            "{body}"
        );

        assert_status(
            &server.route(request_with(
                "PUT",
                "/v1/config/app/feature",
                br#"{"value":"on"}"#.to_vec(),
            )),
            200,
        );
        let config_ttl = server.route(request_with(
            "PUT",
            "/v1/config/app/temporary",
            br#"{"value":"on","ttl_ms":1000}"#.to_vec(),
        ));
        assert_eq!(config_ttl.status, 400);
        assert!(String::from_utf8_lossy(&config_ttl.body).contains("CONFIG does not support TTL"));
        assert_eq!(
            server
                .route(request_with(
                    "POST",
                    "/v1/vault/secrets/api_key/incr",
                    br#"{"by":1}"#.to_vec()
                ))
                .status,
            405
        );
    }

    // ---------- Issue #736 — Red UI collection metadata contract ----------

    fn ui_metadata(server: &RedDBServer, name: &str) -> JsonValue {
        let resp = server.route(request(&format!("/catalog/collections/{name}")));
        assert_status(&resp, 200);
        parse_json(&resp.body)
    }

    fn ddl(server: &RedDBServer, sql: &str) {
        let resp = server.route(request_with(
            "POST",
            "/query",
            format!("{{\"query\":{}}}", crate::json!(sql)).into_bytes(),
        ));
        assert!(
            (200..300).contains(&resp.status),
            "DDL `{sql}` failed: {}",
            String::from_utf8_lossy(&resp.body)
        );
    }

    fn assert_metadata_envelope(payload: &JsonValue, name: &str, model: &str) {
        assert_eq!(payload["ok"], crate::json!(true));
        let c = payload.get("collection").expect("collection object");
        assert_eq!(c["name"], crate::json!(name));
        assert_eq!(c["model"], crate::json!(model));
        assert_eq!(c["primary_capability"], crate::json!(model));
        let caps = c["capabilities"].as_array().expect("capabilities array");
        assert!(
            !caps.is_empty(),
            "capabilities must be non-empty for {model}"
        );
        assert!(caps.iter().any(|v| v.as_str() == Some("describe")));
        for key in [
            "schema",
            "indexes",
            "retention",
            "tenant_scope",
            "entity_count",
        ] {
            assert!(c.get(key).is_some(), "{key} missing");
        }
        let actions = c["actions"].as_object().expect("actions object");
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
        assert_eq!(
            actions["alter_collection"]["allowed"],
            crate::json!("unknown")
        );
        assert_eq!(c["tenant_scope"]["kind"], crate::json!("unknown"));
    }

    fn assert_ui_contract(
        ddl_sql: &str,
        name: &str,
        model: &str,
        required_caps: &[&str],
        required_actions: &[&str],
        required_model_specific: &[&str],
    ) -> JsonValue {
        let server = fresh_server();
        ddl(&server, ddl_sql);
        let payload = ui_metadata(&server, name);
        assert_metadata_envelope(&payload, name, model);
        let c = &payload["collection"];
        let caps: Vec<&str> = c["capabilities"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|v| v.as_str())
            .collect();
        for cap in required_caps {
            assert!(
                caps.contains(cap),
                "{model} capabilities missing {cap}: {caps:?}"
            );
        }
        let actions = c["actions"].as_object().unwrap();
        for action in required_actions {
            assert!(
                actions.contains_key(*action),
                "{model} action {action} missing"
            );
        }
        for &key in required_model_specific {
            assert!(
                c["model_specific"].get(key).is_some(),
                "{model} model_specific.{key} missing"
            );
        }
        payload
    }

    #[test]
    fn ui_metadata_table_contract() {
        let payload = assert_ui_contract(
            "CREATE TABLE accounts (id INTEGER PRIMARY KEY, name TEXT)",
            "accounts",
            "table",
            &["select", "insert", "update", "delete", "create_index"],
            &[],
            &[],
        );
        let c = &payload["collection"];
        assert_eq!(c["entity_count"].as_i64(), Some(0));
        let mode = c["schema"]["mode"].as_str().expect("schema.mode");
        assert!(
            matches!(mode, "strict" | "semi_structured"),
            "unexpected schema.mode: {mode}"
        );
        assert!(!c["schema"]["columns"]
            .as_array()
            .expect("schema.columns")
            .is_empty());
    }

    #[test]
    fn ui_metadata_document_contract() {
        assert_ui_contract(
            "CREATE DOCUMENT notes",
            "notes",
            "document",
            &["json_path"],
            &[],
            &[],
        );
    }

    #[test]
    fn ui_metadata_queue_contract() {
        assert_ui_contract(
            "CREATE QUEUE jobs",
            "jobs",
            "queue",
            &[],
            &["push", "peek", "ack", "nack", "purge", "dlq_move"],
            &["queue_mode"],
        );
    }

    #[test]
    fn ui_metadata_vector_contract() {
        let payload = assert_ui_contract(
            "CREATE COLLECTION embeddings KIND vector.turbo DIM 8 METRIC cosine",
            "embeddings",
            "vector",
            &[],
            &["search", "upsert"],
            &[],
        );
        let ms = &payload["collection"]["model_specific"];
        assert_eq!(ms["dimension"].as_i64(), Some(8));
        assert_eq!(ms["metric"], crate::json!("cosine"));
    }

    #[test]
    fn ui_metadata_graph_contract() {
        assert_ui_contract(
            "CREATE GRAPH social",
            "social",
            "graph",
            &[],
            &["traverse", "subgraph"],
            &[],
        );
    }

    #[test]
    fn ui_metadata_kv_contract() {
        assert_ui_contract(
            "CREATE KV sessions",
            "sessions",
            "kv",
            &[],
            &["increment", "compare_and_set", "list_by_prefix"],
            &[],
        );
    }

    #[test]
    fn ui_metadata_timeseries_contract() {
        assert_ui_contract(
            "CREATE TIMESERIES events",
            "events",
            "timeseries",
            &[],
            &[],
            &["session_key", "session_gap_ms"],
        );
    }

    #[test]
    fn ui_metadata_empty_collection_classifies_without_rows() {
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
            let c = &payload["collection"];
            assert_eq!(c["model"], crate::json!(model));
            assert_eq!(
                c["entity_count"].as_i64(),
                Some(0),
                "empty collection {name} should report 0 entities"
            );
        }
    }

    #[test]
    fn ui_metadata_not_found_is_authorization_safe() {
        let resp = fresh_server().route(request("/catalog/collections/does_not_exist"));
        assert_eq!(resp.status, 404);
        let body = parse_json(&resp.body);
        assert_eq!(body["ok"], crate::json!(false));
        assert_eq!(body["error"], crate::json!("not_found_or_not_visible"));
    }

    // -----------------------------------------------------------------
    // #740 — Red UI security read contracts: /auth/tenants, /auth/policies, /auth/can.
    // -----------------------------------------------------------------

    fn attach_policy_json(auth: &AuthStore, user: &str, policy_json: &str) {
        let policy = crate::auth::policies::Policy::from_json_str(policy_json).unwrap();
        let policy_id = policy.id.clone();
        auth.put_policy(policy).unwrap();
        auth.attach_policy(
            crate::auth::store::PrincipalRef::User(crate::auth::UserId::platform(user)),
            &policy_id,
        )
        .unwrap();
    }

    fn seed_three_tenant_policies(auth: &AuthStore) {
        for (id, tenant) in [
            ("p_platform", None),
            ("p_acme", Some("acme")),
            ("p_widgets", Some("widgets")),
        ] {
            let tenant_field = tenant
                .map(|t| format!(",\"tenant\":\"{t}\""))
                .unwrap_or_default();
            let json = format!(
                r#"{{"id":"{id}","version":1,"statements":[{{"effect":"Allow","actions":["*"],"resources":["*"]}}]{tenant_field}}}"#
            );
            auth.put_policy(crate::auth::policies::Policy::from_json_str(&json).unwrap())
                .unwrap();
        }
    }

    fn get_tenant_ids(server: &RedDBServer, token: &str) -> Vec<Option<String>> {
        let resp = server.route(request_with_bearer(
            "GET",
            "/auth/tenants",
            Vec::new(),
            token,
        ));
        assert_status(&resp, 200);
        parse_json(&resp.body)["tenants"]
            .as_array()
            .expect("tenants array")
            .iter()
            .map(|t| t["id"].as_str().map(str::to_string))
            .collect()
    }

    fn get_policy_ids(server: &RedDBServer, token: &str) -> Vec<String> {
        let resp = server.route(request_with_bearer(
            "GET",
            "/auth/policies",
            Vec::new(),
            token,
        ));
        assert_status(&resp, 200);
        parse_json(&resp.body)["policies"]
            .as_array()
            .expect("policies array")
            .iter()
            .filter_map(|p| p["id"].as_str().map(str::to_string))
            .collect()
    }

    #[test]
    fn auth_user_delete_honors_user_lifecycle_deny_policy() {
        let (server, auth) = auth_server(true);
        auth.create_user("cloud-admin", "pw", Role::Admin).unwrap();
        let token = issue_token(&auth, None, "customer-admin", Role::Admin);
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
        assert_status(
            &server.route(request_with_bearer(
                "DELETE",
                "/auth/users/cloud-admin",
                Vec::new(),
                &token,
            )),
            403,
        );
        assert!(auth.get_user(None, "cloud-admin").is_some());
    }

    #[test]
    fn iam_policy_delete_honors_policy_deny() {
        let (server, auth) = auth_server(true);
        let token = issue_token(&auth, None, "customer-admin", Role::Admin);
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
        assert_status(
            &server.route(request_with_bearer(
                "DELETE",
                "/admin/policies/protect-cloud-admin",
                Vec::new(),
                &token,
            )),
            403,
        );
        assert!(auth.get_policy("protect-cloud-admin").is_some());
    }

    #[test]
    fn auth_tenants_platform_admin_sees_every_tenant() {
        let (server, auth) = auth_server(true);
        let admin_token = issue_token(&auth, None, "admin", Role::Admin);
        auth.create_user_in_tenant(Some("acme"), "alice", "pw", Role::Read)
            .unwrap();
        auth.create_user_in_tenant(Some("widgets"), "bob", "pw", Role::Read)
            .unwrap();
        let ids = get_tenant_ids(&server, &admin_token);
        assert!(ids.contains(&None), "platform entry missing: {ids:?}");
        assert!(
            ids.contains(&Some("acme".to_string())),
            "acme missing: {ids:?}"
        );
        assert!(
            ids.contains(&Some("widgets".to_string())),
            "widgets missing: {ids:?}"
        );
    }

    #[test]
    fn auth_tenants_tenant_admin_sees_only_own_tenant() {
        let (server, auth) = auth_server(true);
        auth.create_user_in_tenant(None, "platform_user", "pw", Role::Read)
            .unwrap();
        auth.create_user_in_tenant(Some("widgets"), "bob", "pw", Role::Read)
            .unwrap();
        let token = issue_token(&auth, Some("acme"), "alice_admin", Role::Admin);
        assert_eq!(
            get_tenant_ids(&server, &token),
            vec![Some("acme".to_string())]
        );
    }

    #[test]
    fn auth_tenants_non_admin_sees_only_self_scope() {
        let (server, auth) = auth_server(true);
        auth.create_user_in_tenant(Some("widgets"), "bob", "pw", Role::Read)
            .unwrap();
        let token = issue_token(&auth, Some("acme"), "carol", Role::Read);
        assert_eq!(
            get_tenant_ids(&server, &token),
            vec![Some("acme".to_string())]
        );
    }

    #[test]
    fn auth_tenants_unauthenticated_requires_auth() {
        let (server, _auth) = auth_server(true);
        assert_eq!(server.route(request("/auth/tenants")).status, 401);
    }

    #[test]
    fn auth_tenants_auth_disabled_returns_full_set() {
        let (server, auth) = auth_server(false);
        auth.create_user_in_tenant(Some("acme"), "alice", "pw", Role::Read)
            .unwrap();
        assert!(get_tenant_ids(&server, "").contains(&Some("acme".to_string())));
    }

    #[test]
    fn auth_policies_platform_admin_sees_every_policy() {
        let (server, auth) = auth_server(true);
        let admin_token = issue_token(&auth, None, "admin", Role::Admin);
        seed_three_tenant_policies(&auth);
        let ids = get_policy_ids(&server, &admin_token);
        for required in ["p_platform", "p_acme", "p_widgets"] {
            assert!(
                ids.iter().any(|id| id == required),
                "platform admin missing {required}: {ids:?}"
            );
        }
    }

    #[test]
    fn auth_policies_tenant_admin_sees_own_plus_platform() {
        let (server, auth) = auth_server(true);
        seed_three_tenant_policies(&auth);
        let token = issue_token(&auth, Some("acme"), "alice_admin", Role::Admin);
        let ids = get_policy_ids(&server, &token);
        assert!(
            ids.iter().any(|id| id == "p_platform"),
            "platform policy hidden: {ids:?}"
        );
        assert!(
            ids.iter().any(|id| id == "p_acme"),
            "own tenant policy hidden: {ids:?}"
        );
        assert!(
            !ids.iter().any(|id| id == "p_widgets"),
            "leaked other-tenant policy: {ids:?}"
        );
    }

    #[test]
    fn auth_can_batch_returns_results_per_check() {
        let (server, auth) = auth_server(true);
        let admin_token = issue_token(&auth, None, "admin", Role::Admin);
        attach_policy_json(
            &auth,
            "admin",
            r#"{"id":"allow_all","version":1,"statements":[{"effect":"Allow","actions":["*"],"resources":["*"]}]}"#,
        );
        let body = br#"{"checks":[
            {"action":"read","resource":{"kind":"collection","name":"accounts"}},
            {"action":"delete","resource":{"kind":"collection","name":"audit"}}
        ]}"#
        .to_vec();
        let resp = server.route(request_with_bearer("POST", "/auth/can", body, &admin_token));
        assert_status(&resp, 200);
        let results = parse_json(&resp.body)["results"]
            .as_array()
            .expect("results")
            .to_vec();
        assert_eq!(results.len(), 2);
        for r in &results {
            assert_eq!(r["allowed"], crate::json!(true));
            assert!(
                r["reason"].as_str().is_some(),
                "reason must be a string: {r:?}"
            );
        }
    }

    #[test]
    fn auth_can_denies_when_no_matching_policy_in_policy_only_mode() {
        let (server, auth) = auth_server(true);
        auth.set_enforcement_mode(crate::auth::enforcement_mode::PolicyEnforcementMode::PolicyOnly);
        let token = issue_token(&auth, Some("acme"), "alice", Role::Read);
        let body =
            br#"{"checks":[{"action":"write","resource":{"kind":"collection","name":"secret"}}]}"#
                .to_vec();
        let resp = server.route(request_with_bearer("POST", "/auth/can", body, &token));
        assert_eq!(resp.status, 200);
        let body = parse_json(&resp.body);
        let result = &body["results"].as_array().unwrap()[0];
        assert_eq!(result["allowed"], crate::json!(false));
        let reason = result["reason"].as_str().unwrap();
        assert!(
            reason.contains("default deny") || reason.starts_with("deny"),
            "reason: {reason}"
        );
    }

    #[test]
    fn auth_can_accepts_single_check_form() {
        let (server, auth) = auth_server(true);
        let token = issue_token(&auth, None, "admin", Role::Admin);
        let body =
            br#"{"action":"read","resource":{"kind":"collection","name":"accounts"}}"#.to_vec();
        let resp = server.route(request_with_bearer("POST", "/auth/can", body, &token));
        assert_status(&resp, 200);
        assert_eq!(
            parse_json(&resp.body)["results"].as_array().unwrap().len(),
            1
        );
    }

    #[test]
    fn auth_can_unauthenticated_requires_auth() {
        let (server, _auth) = auth_server(true);
        let body = br#"{"checks":[{"action":"read","resource":{"kind":"collection","name":"x"}}]}"#
            .to_vec();
        assert_eq!(
            server.route(request_with("POST", "/auth/can", body)).status,
            401
        );
    }

    #[test]
    fn auth_can_auth_disabled_returns_results() {
        let (server, _auth) = auth_server(false);
        let body = br#"{"checks":[{"action":"read","resource":{"kind":"collection","name":"x"}}]}"#
            .to_vec();
        let resp = server.route(request_with("POST", "/auth/can", body));
        assert_status(&resp, 200);
        assert_eq!(
            parse_json(&resp.body)["results"].as_array().unwrap().len(),
            1
        );
    }

    #[test]
    fn ui_metadata_readiness_exact_arm_still_wins() {
        assert_status(
            &fresh_server().route(request("/catalog/collections/readiness")),
            200,
        );
    }

    // ───────────────── Issue #760–#767 — output/input streaming (NDJSON) ─────────────────

    fn ndjson_request_with_bearer(query: &str, token: Option<&str>) -> HttpRequest {
        let mut req = request_with_bearer(
            "POST",
            "/query",
            format!(r#"{{"query":"{query}"}}"#).into_bytes(),
            token.unwrap_or(""),
        );
        req.headers
            .insert("accept".to_string(), "application/x-ndjson".to_string());
        req
    }

    fn dispatch_streaming(server: &RedDBServer, req: &HttpRequest) -> Vec<u8> {
        let mut buf = Vec::new();
        assert!(server
            .try_route_streaming(req, &mut buf)
            .expect("streaming dispatch"));
        buf
    }

    fn ndjson_query(server: &RedDBServer, query: &str) -> Vec<u8> {
        dispatch_streaming(server, &ndjson_request_with_bearer(query, None))
    }

    fn ndjson_query_body(server: &RedDBServer, body: Vec<u8>) -> Vec<u8> {
        let mut req = request_with("POST", "/query", body);
        req.headers
            .insert("accept".to_string(), "application/x-ndjson".to_string());
        dispatch_streaming(server, &req)
    }

    fn input_stream_request(body: &str) -> HttpRequest {
        let mut req = request_with("POST", "/streams/input", body.as_bytes().to_vec());
        req.headers.insert(
            "content-type".to_string(),
            "application/x-ndjson".to_string(),
        );
        req
    }

    fn dispatch_input_stream(server: &RedDBServer, body: &str) -> Vec<u8> {
        dispatch_streaming(server, &input_stream_request(body))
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
        let (mut out, mut i) = (Vec::new(), 0);
        while i < body.len() {
            let crlf = body[i..]
                .windows(2)
                .position(|w| w == b"\r\n")
                .expect("chunk size terminator");
            let size =
                usize::from_str_radix(std::str::from_utf8(&body[i..i + crlf]).unwrap().trim(), 16)
                    .unwrap();
            i += crlf + 2;
            if size == 0 {
                break;
            }
            out.extend_from_slice(&body[i..i + size]);
            i += size + 2;
        }
        out
    }

    fn decode_ndjson(raw: &[u8]) -> Vec<String> {
        let (_head, body) = split_response(raw);
        String::from_utf8(decode_chunked_body(&body))
            .expect("ndjson utf8")
            .lines()
            .map(str::to_string)
            .collect()
    }

    fn extract_json_field(line: &str, key: &str) -> Option<String> {
        let needle = format!("\"{key}\":");
        let tail = &line[line.find(&needle)? + needle.len()..];
        let (mut depth_obj, mut depth_arr, mut in_str, mut escape, mut end) =
            (0, 0, false, false, tail.len());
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

    fn extract_lease_handle(raw: &[u8]) -> Option<String> {
        let (_head, body) = split_response(raw);
        let text = String::from_utf8(decode_chunked_body(&body)).ok()?;
        let needle = "\"lease_handle\":\"";
        let rest = &text[text.find(needle)? + needle.len()..];
        Some(rest[..rest.find('"')?].to_string())
    }

    fn read_audit_log(server: &RedDBServer) -> String {
        let logger = server.runtime.audit_log();
        assert!(
            logger.wait_idle(Duration::from_secs(2)),
            "audit writer did not drain in time"
        );
        std::fs::read_to_string(logger.path()).unwrap_or_default()
    }

    fn audit_lines_for<'a>(log: &'a str, action: &str, handle: &str) -> Vec<&'a str> {
        let act = format!("\"action\":\"{action}\"");
        let h = format!("\"lease_handle\":\"{handle}\"");
        log.lines()
            .filter(|l| l.contains(&act) && l.contains(&h))
            .collect()
    }

    fn set_stream_caps(server: &RedDBServer, global: usize, per_principal: usize) {
        server
            .runtime
            .execute_query(&format!("SET CONFIG stream.max_global = {global}"))
            .expect("global cap");
        server
            .runtime
            .execute_query(&format!(
                "SET CONFIG stream.max_per_principal = {per_principal}"
            ))
            .expect("per-principal cap");
    }

    fn seed_id_name_table(server: &RedDBServer, table: &str, values_sql: &str) {
        ddl(
            server,
            &format!("CREATE TABLE {table} (id INTEGER PRIMARY KEY, name TEXT)"),
        );
        if !values_sql.is_empty() {
            ddl(
                server,
                &format!("INSERT INTO {table} (id, name) VALUES {values_sql}"),
            );
        }
    }

    fn assert_refused_in_transaction(conn_id: u64, req: HttpRequest) {
        use crate::runtime::impl_core::{clear_current_connection_id, set_current_connection_id};
        let server = fresh_server();
        set_current_connection_id(conn_id);
        let _ = server.runtime.execute_query("BEGIN").expect("BEGIN");
        assert!(server.runtime.connection_in_transaction(conn_id));
        let raw = dispatch_streaming(&server, &req);
        let text = String::from_utf8_lossy(&raw);
        assert!(
            text.starts_with("HTTP/1.1 409"),
            "expected 409 refusal, got: {text}"
        );
        assert!(
            text.contains("stream_in_transaction_unsupported"),
            "structured code missing: {text}"
        );
        let _ = server.runtime.execute_query("ROLLBACK");
        clear_current_connection_id();
    }

    #[test]
    fn wants_ndjson_response_matches_canonical_and_alternates() {
        let mut headers = BTreeMap::new();
        assert!(!wants_ndjson_response(&headers));
        headers.insert("accept".to_string(), "application/json".to_string());
        assert!(!wants_ndjson_response(&headers));
        for accept in [
            "application/x-ndjson",
            "application/ndjson",
            "text/ndjson",
            "Application/X-NDJSON",
            "application/x-ndjson; q=1.0",
            "text/html, application/x-ndjson;q=0.9",
        ] {
            headers.insert("accept".to_string(), accept.to_string());
            assert!(wants_ndjson_response(&headers), "Accept={accept}");
        }
    }

    #[test]
    fn ndjson_round_trip_emits_row_lines_and_end_envelope() {
        let server = fresh_server();
        let raw = ndjson_query(&server, "SELECT 1 as n");
        let (head, _body) = split_response(&raw);
        assert!(
            head.contains("Content-Type: application/x-ndjson"),
            "{head}"
        );
        assert!(head.contains("Transfer-Encoding: chunked"), "{head}");
        let mut lines = decode_ndjson(&raw);
        let end_line = lines.pop().expect("end line");
        assert!(end_line.starts_with("{\"end\":"), "{end_line}");
        let open_ack = lines.remove(0);
        assert!(
            open_ack.starts_with("{\"open_ack\":") && open_ack.contains("\"resumable\":"),
            "{open_ack}"
        );
        assert!(!lines.is_empty());
        assert!(lines.iter().all(|l| l.starts_with("{\"row\":")));
    }

    #[test]
    fn ndjson_path_does_not_regress_non_streaming_query() {
        let server = fresh_server();
        let req = request_with("POST", "/query", br#"{"query":"SELECT 1 as n"}"#.to_vec());
        assert!(!server
            .try_route_streaming(&req, &mut Vec::new())
            .expect("dispatch"));
        let resp = server.route(req);
        assert_eq!(resp.status, 200);
        let body = String::from_utf8_lossy(&resp.body);
        assert!(
            body.contains("\"ok\":true") && body.contains("\"descriptor\":"),
            "{body}"
        );
    }

    #[test]
    fn ndjson_refuses_when_session_has_active_begin() {
        assert_refused_in_transaction(760_001, ndjson_request_with_bearer("SELECT 1", None));
    }

    #[test]
    fn ndjson_global_capacity_exhausted_returns_429_with_structured_body() {
        let server = fresh_server();
        set_stream_caps(&server, 1, 1);
        let cap_registry = Arc::clone(server.stream_capacity());
        let _hold = cap_registry.try_acquire("anon", 1, 1).expect("first slot");

        let raw = dispatch_streaming(&server, &ndjson_request_with_bearer("SELECT 1", None));
        let text = String::from_utf8_lossy(&raw);
        for needle in [
            "HTTP/1.1 429",
            "Retry-After: 1",
            "server_stream_capacity_exhausted",
            "\"limit\":1",
            "\"current\":1",
        ] {
            assert!(text.contains(needle), "missing {needle}: {text}");
        }
    }

    #[test]
    fn ndjson_per_principal_capacity_isolated_across_principals() {
        let server = fresh_server();
        set_stream_caps(&server, 100, 1);
        let cap_registry = Arc::clone(server.stream_capacity());
        let alice_principal = super::super::routing::principal_for(&BTreeMap::from([(
            "authorization".to_string(),
            "Bearer alice-token".to_string(),
        )]));
        let _hold = cap_registry
            .try_acquire(&alice_principal, 100, 1)
            .expect("Alice's first slot");

        let alice = String::from_utf8_lossy(&dispatch_streaming(
            &server,
            &ndjson_request_with_bearer("SELECT 1", Some("alice-token")),
        ))
        .into_owned();
        assert!(
            alice.starts_with("HTTP/1.1 429")
                && alice.contains("principal_stream_quota_exhausted")
                && alice.contains("\"principal\":"),
            "{alice}"
        );

        let bob = String::from_utf8_lossy(&dispatch_streaming(
            &server,
            &ndjson_request_with_bearer("SELECT 1 as n", Some("bob-token")),
        ))
        .into_owned();
        assert!(
            bob.starts_with("HTTP/1.1 200"),
            "Bob affected by Alice: {bob}"
        );
    }

    #[test]
    fn ndjson_capacity_slot_released_on_stream_end() {
        let server = fresh_server();
        set_stream_caps(&server, 1, 1);
        for _ in 0..3 {
            let raw = dispatch_streaming(
                &server,
                &ndjson_request_with_bearer("SELECT 1 as n", Some("solo-token")),
            );
            assert!(String::from_utf8_lossy(&raw).starts_with("HTTP/1.1 200"));
        }
        let (global, per_principal) = server.stream_capacity().snapshot();
        assert_eq!(global, 0);
        assert!(per_principal.is_empty(), "{per_principal:?}");
    }

    #[test]
    fn ndjson_input_round_trip_commits_rows_and_returns_end_envelope() {
        let server = fresh_server();
        seed_id_name_table(&server, "rows763", "");
        let body = concat!(
            "{\"open\":{\"target\":\"rows763\",\"columns\":[\"id\",\"name\"]}}\n",
            "{\"row\":{\"id\":1,\"name\":\"alice\"}}\n",
            "{\"row\":{\"id\":2,\"name\":\"bob\"}}\n",
            "{\"row\":{\"id\":3,\"name\":\"carol\"}}\n",
        );
        let raw = dispatch_input_stream(&server, body);
        let (head, _) = split_response(&raw);
        assert!(
            head.contains("Content-Type: application/x-ndjson"),
            "{head}"
        );
        let lines = decode_ndjson(&raw);
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(lines[0].starts_with("{\"end\":") && lines[0].contains("\"row_count\":3"));

        let resp = server.route(request_with(
            "POST",
            "/query",
            br#"{"query":"SELECT id, name FROM rows763"}"#.to_vec(),
        ));
        assert_eq!(resp.status, 200);
        let text = String::from_utf8_lossy(&resp.body);
        for name in ["alice", "bob", "carol"] {
            assert!(text.contains(name), "{name} missing: {text}");
        }
    }

    #[test]
    fn ndjson_input_malformed_row_terminates_with_error_envelope() {
        let server = fresh_server();
        seed_id_name_table(&server, "rows763_err", "");
        server
            .runtime
            .execute_query("SET CONFIG stream.chunk.max_rows = 1")
            .expect("chunk size");
        let body = concat!(
            "{\"open\":{\"target\":\"rows763_err\",\"columns\":[\"id\",\"name\"]}}\n",
            "{\"row\":{\"id\":1,\"name\":\"alice\"}}\n",
            "not valid json at all\n",
            "{\"row\":{\"id\":3,\"name\":\"carol\"}}\n",
        );
        let lines = decode_ndjson(&dispatch_input_stream(&server, body));
        let last = lines.last().map(String::as_str).unwrap_or("");
        for needle in [
            "{\"error\":",
            "\"code\":\"invalid_row\"",
            "\"chunk_seq\":",
            "\"recoverable_rid\":",
        ] {
            assert!(last.contains(needle), "missing {needle}: {last}");
        }
        let resp = server.route(request_with(
            "POST",
            "/query",
            br#"{"query":"SELECT id, name FROM rows763_err"}"#.to_vec(),
        ));
        let text = String::from_utf8_lossy(&resp.body);
        assert!(text.contains("alice") && !text.contains("carol"), "{text}");
    }

    #[test]
    fn ndjson_input_refuses_when_session_has_active_begin() {
        assert_refused_in_transaction(
            763_001,
            input_stream_request("{\"open\":{\"target\":\"any\",\"columns\":[\"id\"]}}\n"),
        );
    }

    #[test]
    fn ndjson_input_rejects_unsafe_identifier_before_streaming_headers() {
        let server = fresh_server();
        let raw = dispatch_input_stream(
            &server,
            "{\"open\":{\"target\":\"rows; DROP TABLE x\",\"columns\":[\"id\"]}}\n",
        );
        let text = String::from_utf8_lossy(&raw);
        assert!(
            text.starts_with("HTTP/1.1 400") && text.contains("safe identifier"),
            "{text}"
        );
    }

    #[test]
    fn ndjson_invalid_query_surfaces_structured_error_line() {
        let lines = decode_ndjson(&ndjson_query(
            &fresh_server(),
            "SELECT NOT_A_REAL_COLUMN FROM nowhere",
        ));
        assert!(
            lines.iter().any(|l| l.starts_with("{\"error\":")),
            "{lines:?}"
        );
        assert!(
            lines.last().is_some_and(|l| l.starts_with("{\"end\":")),
            "{lines:?}"
        );
    }

    #[test]
    fn ndjson_open_ack_marks_resumable_for_plain_select() {
        let server = fresh_server();
        seed_id_name_table(&server, "rows766", "(1, 'a'), (2, 'b')");
        let lines = decode_ndjson(&ndjson_query(&server, "SELECT id, name FROM rows766"));
        assert!(
            lines[0].starts_with("{\"open_ack\":") && lines[0].contains("\"resumable\":true"),
            "{}",
            lines[0]
        );
    }

    #[test]
    fn ndjson_open_ack_marks_non_resumable_for_aggregation() {
        let server = fresh_server();
        seed_id_name_table(&server, "rows766_agg", "(1, 'a')");
        let lines = decode_ndjson(&ndjson_query(&server, "SELECT COUNT(*) FROM rows766_agg"));
        assert!(lines[0].contains("\"resumable\":false"), "{}", lines[0]);
    }

    #[test]
    fn ndjson_resume_continues_from_resume_after_rid_when_hash_matches() {
        use crate::server::output_stream::PrefixHasher;
        let server = fresh_server();
        seed_id_name_table(
            &server,
            "rows766_res",
            "(1, 'a'), (2, 'b'), (3, 'c'), (4, 'd')",
        );
        let lines = decode_ndjson(&ndjson_query(&server, "SELECT id, name FROM rows766_res"));
        let snapshot_lsn: u64 = extract_json_field(&lines[0], "snapshot_lsn")
            .unwrap()
            .parse()
            .unwrap();
        let row_lines: Vec<&str> = lines
            .iter()
            .filter(|l| l.starts_with("{\"row\":"))
            .map(String::as_str)
            .collect();
        assert!(row_lines.len() >= 2, "{lines:?}");
        let first_row = row_lines[0];
        let resume_after_rid: u64 = extract_json_field(first_row, "rid")
            .unwrap()
            .parse()
            .unwrap();
        let mut hasher = PrefixHasher::new();
        hasher.update(first_row.as_bytes());
        let prefix_hash = hasher.finalize_hex();

        let body = format!(
            "{{\"query\":\"SELECT id, name FROM rows766_res\",\"resume\":{{\"snapshot_lsn\":{snapshot_lsn},\"resume_after_rid\":{resume_after_rid},\"prefix_hash\":\"{prefix_hash}\"}}}}"
        );
        let resumed = decode_ndjson(&ndjson_query_body(&server, body.into_bytes()));
        let suffix_expected = row_lines.len() - 1;
        assert_eq!(
            resumed
                .iter()
                .filter(|l| l.starts_with("{\"row\":"))
                .count(),
            suffix_expected
        );
        assert!(resumed
            .last()
            .unwrap()
            .contains(&format!("\"row_count\":{suffix_expected}")));
        assert!(!resumed.iter().any(|l| l.starts_with("{\"error\":")));
    }

    #[test]
    fn ndjson_end_envelope_carries_opaque_lease_handle_not_internal_id() {
        let raw = ndjson_query(&fresh_server(), "SELECT 1 as n");
        let lines = decode_ndjson(&raw);
        let end_line = lines.last().expect("end line");
        assert!(end_line.starts_with("{\"end\":"));
        assert!(end_line.contains("\"lease_handle\":") && !end_line.contains("\"lease_id\":"));
        let handle = extract_lease_handle(&raw).expect("lease_handle");
        assert_eq!(handle.len(), 32);
        assert!(handle.chars().all(|c| c.is_ascii_hexdigit()));
    }

    #[test]
    fn ndjson_stream_emits_open_and_close_audit_events() {
        let server = fresh_server();
        let raw = ndjson_query(&server, "SELECT 1 as n");
        let handle = extract_lease_handle(&raw).expect("handle");
        let log = read_audit_log(&server);
        let opened = audit_lines_for(&log, "stream.opened", &handle);
        let closed = audit_lines_for(&log, "stream.closed", &handle);
        assert_eq!((opened.len(), closed.len()), (1, 1));
        assert!(opened[0].contains("\"snapshot_lsn\":") && opened[0].contains("\"query_hash\":"));
        assert!(closed[0].contains("\"reason\":\"ok\""));
    }

    #[test]
    fn ndjson_resume_refuses_on_prefix_hash_mismatch() {
        let server = fresh_server();
        seed_id_name_table(&server, "rows766_mis", "(1, 'a'), (2, 'b'), (3, 'c')");
        let lines = decode_ndjson(&ndjson_query(&server, "SELECT id, name FROM rows766_mis"));
        let snapshot_lsn: u64 = extract_json_field(&lines[0], "snapshot_lsn")
            .unwrap()
            .parse()
            .unwrap();
        let first_row = lines
            .iter()
            .find(|l| l.starts_with("{\"row\":"))
            .expect("first row");
        let resume_after_rid: u64 = extract_json_field(first_row, "rid")
            .unwrap()
            .parse()
            .unwrap();

        let body = format!(
            "{{\"query\":\"SELECT id, name FROM rows766_mis\",\"resume\":{{\"snapshot_lsn\":{snapshot_lsn},\"resume_after_rid\":{resume_after_rid},\"prefix_hash\":\"{}\"}}}}",
            "deadbeef".repeat(8)
        );
        let resumed = decode_ndjson(&ndjson_query_body(&server, body.into_bytes()));
        assert!(resumed
            .iter()
            .any(|l| l.starts_with("{\"error\":") && l.contains("prefix_hash_mismatch")));
        assert_eq!(
            resumed
                .iter()
                .filter(|l| l.starts_with("{\"row\":"))
                .count(),
            0
        );
        assert!(resumed.last().unwrap().contains("\"row_count\":0"));
    }

    #[test]
    fn ndjson_capacity_refusal_emits_capacity_refused_audit_event() {
        let server = fresh_server();
        set_stream_caps(&server, 1, 1);
        let cap_registry = Arc::clone(server.stream_capacity());
        let _hold = cap_registry.try_acquire("anon", 1, 1).unwrap();
        let raw = dispatch_streaming(&server, &ndjson_request_with_bearer("SELECT 1", None));
        assert!(String::from_utf8_lossy(&raw).starts_with("HTTP/1.1 429"));
        let log = read_audit_log(&server);
        assert!(log
            .lines()
            .any(|l| l.contains("\"action\":\"stream.closed\"")
                && l.contains("\"reason\":\"capacity_refused\"")));
    }

    #[test]
    fn ndjson_resume_refuses_on_expired_snapshot() {
        let server = fresh_server();
        seed_id_name_table(&server, "rows766_exp", "(1, 'a'), (2, 'b')");
        server.lease_registry().record(1, 0, 1);
        let body = format!(
            "{{\"query\":\"SELECT id, name FROM rows766_exp\",\"resume\":{{\"snapshot_lsn\":1,\"resume_after_rid\":0,\"prefix_hash\":\"{}\"}}}}",
            "0".repeat(64)
        );
        let lines = decode_ndjson(&ndjson_query_body(&server, body.into_bytes()));
        assert!(lines
            .iter()
            .any(|l| l.starts_with("{\"error\":") && l.contains("snapshot_expired")));
        assert_eq!(
            lines.iter().filter(|l| l.starts_with("{\"row\":")).count(),
            0
        );
    }

    #[test]
    fn ndjson_token_expired_during_lease_audit_emitted_when_jwt_exp_is_short() {
        let server = fresh_server();
        let raw = dispatch_streaming(
            &server,
            &ndjson_request_with_bearer(
                "SELECT 1 as n",
                Some("eyJhbGciOiJIUzI1NiJ9.eyJleHAiOjF9.sig"),
            ),
        );
        assert!(String::from_utf8_lossy(&raw).starts_with("HTTP/1.1 200"));
        let handle = extract_lease_handle(&raw).expect("handle");
        let log = read_audit_log(&server);
        let token_events = audit_lines_for(&log, "stream.token_expired_during_lease", &handle);
        assert_eq!(token_events.len(), 1);
        assert!(token_events[0].contains("\"lease_continued\":true"));
        assert!(!audit_lines_for(&log, "stream.opened", &handle).is_empty());
        assert!(!audit_lines_for(&log, "stream.closed", &handle).is_empty());
    }

    #[test]
    fn ndjson_opaque_token_does_not_emit_token_expired_event() {
        let server = fresh_server();
        let raw = dispatch_streaming(
            &server,
            &ndjson_request_with_bearer("SELECT 1 as n", Some("opaque-api-key")),
        );
        assert!(String::from_utf8_lossy(&raw).starts_with("HTTP/1.1 200"));
        let handle = extract_lease_handle(&raw).expect("handle");
        assert!(audit_lines_for(
            &read_audit_log(&server),
            "stream.token_expired_during_lease",
            &handle
        )
        .is_empty());
    }

    #[test]
    fn ndjson_resume_refuses_on_non_resumable_query() {
        let server = fresh_server();
        seed_id_name_table(&server, "rows766_nores", "(1, 'a')");
        let body = format!(
            "{{\"query\":\"SELECT COUNT(*) FROM rows766_nores\",\"resume\":{{\"snapshot_lsn\":1,\"resume_after_rid\":0,\"prefix_hash\":\"{}\"}}}}",
            "0".repeat(64)
        );
        let lines = decode_ndjson(&ndjson_query_body(&server, body.into_bytes()));
        assert!(lines
            .iter()
            .any(|l| l.starts_with("{\"error\":") && l.contains("not_resumable")));
    }

    #[test]
    fn ndjson_lease_outlives_short_jwt_exp_acceptance_criterion_one() {
        let server = fresh_server();
        let raw = dispatch_streaming(
            &server,
            &ndjson_request_with_bearer(
                "SELECT 1 as n",
                Some("eyJhbGciOiJIUzI1NiJ9.eyJleHAiOjF9.sig"),
            ),
        );
        let handle = extract_lease_handle(&raw).expect("handle");
        let lines = decode_ndjson(&raw);
        assert!(lines.last().is_some_and(|l| l.starts_with("{\"end\":")));
        assert!(lines.iter().any(|l| l.starts_with("{\"row\":")));
        let log = read_audit_log(&server);
        let close = audit_lines_for(&log, "stream.closed", &handle);
        assert!(close
            .first()
            .is_some_and(|l| l.contains("\"reason\":\"ok\"")));
    }

    #[test]
    fn ndjson_input_stream_emits_open_and_close_audit_events() {
        let server = fresh_server();
        seed_id_name_table(&server, "rows767", "");
        let body = concat!(
            "{\"open\":{\"target\":\"rows767\",\"columns\":[\"id\",\"name\"]}}\n",
            "{\"row\":{\"id\":1,\"name\":\"alice\"}}\n",
        );
        let _ = dispatch_input_stream(&server, body);
        let log = read_audit_log(&server);
        assert!(log
            .lines()
            .any(|l| l.contains("\"action\":\"stream.opened\"")));
        assert!(
            log.lines()
                .any(|l| l.contains("\"action\":\"stream.closed\"")
                    && l.contains("\"reason\":\"ok\""))
        );
    }

    // ---------------------------------------------------------------
    // Security-review regressions (pre-launch hardening)
    // ---------------------------------------------------------------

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

    fn server_with_users() -> (RedDBServer, Arc<AuthStore>, String, String) {
        let (server, store) = auth_server(true);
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
        (server, store, admin_key, writer_key)
    }

    #[test]
    fn admin_routes_require_an_admin_bearer_when_no_admin_token_is_configured() {
        let _guard = crate::server::RED_ADMIN_TOKEN_ENV_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let _token = SecurityEnvGuard::unset("RED_ADMIN_TOKEN");
        let _token_file = SecurityEnvGuard::unset("RED_ADMIN_TOKEN_FILE");
        let (server, _store, admin_key, writer_key) = server_with_users();

        assert_eq!(
            server
                .route(request_with_bearer(
                    "POST",
                    "/admin/readonly",
                    b"{}".to_vec(),
                    ""
                ))
                .status,
            401
        );
        assert_eq!(
            server
                .route(request_with_bearer(
                    "POST",
                    "/admin/readonly",
                    b"{}".to_vec(),
                    &writer_key
                ))
                .status,
            401
        );
        assert_ne!(
            server
                .route(request_with_bearer(
                    "POST",
                    "/admin/readonly",
                    b"{}".to_vec(),
                    &admin_key
                ))
                .status,
            401
        );
    }

    #[test]
    fn write_role_user_cannot_mint_an_api_key_for_another_principal() {
        let (server, store, _admin_key, writer_key) = server_with_users();
        for (body, expected) in [
            (r#"{"username":"root","name":"pivot","role":"admin"}"#, 403),
            (r#"{"username":"bob","name":"self","role":"admin"}"#, 403),
            (r#"{"username":"bob","name":"ci","role":"read"}"#, 201),
        ] {
            assert_eq!(
                server
                    .route(request_with_bearer(
                        "POST",
                        "/auth/api-keys",
                        body.as_bytes().to_vec(),
                        &writer_key
                    ))
                    .status,
                expected
            );
        }
        let root_keys = store
            .list_users()
            .iter()
            .find(|u| u.username == "root")
            .map(|u| u.api_keys.len())
            .unwrap_or_default();
        assert_eq!(root_keys, 1, "root must still own exactly its own key");
    }

    #[test]
    fn unauthenticated_callers_cannot_create_or_delete_principals() {
        let (server, store, _admin_key, _writer_key) = server_with_users();
        let created = server.route(request_with(
            "POST",
            "/auth/users",
            br#"{"username":"evil","password":"pw","role":"admin"}"#.to_vec(),
        ));
        assert!(
            matches!(created.status, 401 | 403),
            "got {}",
            created.status
        );
        assert!(!store.list_users().iter().any(|u| u.username == "evil"));

        let deleted = server.route(request_with("DELETE", "/auth/users/root", Vec::new()));
        assert!(
            matches!(deleted.status, 401 | 403),
            "got {}",
            deleted.status
        );
        assert!(store.list_users().iter().any(|u| u.username == "root"));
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
/// requests share the `anon` bucket; replica RPCs that pass a
/// `x-reddb-replica-id` header get their own `replica:<id>` bucket.
pub(crate) fn principal_for(headers: &BTreeMap<String, String>) -> String {
    // `x-reddb-replica-id` is attacker-controlled and used to be consulted
    // first, so rotating it per request defeated both the QPS bucket and the
    // per-principal in-flight cap while growing the bucket map without
    // bound. It now only labels a bucket for a caller that already presented
    // a bearer, and the bearer still decides the identity — a replica gets
    // its own bucket, an anonymous client cannot mint one.
    let replica = headers
        .get("x-reddb-replica-id")
        .map(|value| value.trim())
        .filter(|value| !value.is_empty());
    if let Some(auth) = headers.get("authorization") {
        if let Some(token) = auth.strip_prefix("Bearer ") {
            let trimmed = token.trim();
            if !trimmed.is_empty() {
                let digest = crate::crypto::sha256(trimmed.as_bytes());
                let bearer = crate::utils::to_hex_prefix(&digest, 8);
                return match replica {
                    Some(replica) => format!("replica:{bearer}:{replica}"),
                    None => format!("bearer:{bearer}"),
                };
            }
        }
    }
    "anon".to_string()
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
    use crate::server::output_stream::AcquireError;

    let msg = crate::json_field::SerializedJsonField::tainted(&err.message());
    let error_obj = match err {
        AcquireError::GlobalExhausted { limit, current } => crate::json!({
            "code": err.code(),
            "message": msg,
            "limit": *limit,
            "current": *current,
        }),
        AcquireError::PrincipalExhausted {
            principal,
            limit,
            current,
        } => {
            let principal = crate::json_field::SerializedJsonField::tainted(principal);
            crate::json!({
                "code": err.code(),
                "message": msg,
                "principal": principal,
                "limit": *limit,
                "current": *current,
            })
        }
    };
    let mut response = json_response(429, crate::json!({ "ok": false, "error": error_obj }));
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
    let principal = crate::json_field::SerializedJsonField::tainted(&err.principal);
    let mut response = json_response(
        429,
        crate::json!({
            "ok": false,
            "error": crate::json!({
                "code": crate::server::http_principal_limiter::PRINCIPAL_INFLIGHT_CODE,
                "message": "per-principal in-flight request cap exceeded",
                "principal": principal,
                "limit": err.limit,
                "current": err.current,
            }),
            "retry_after_secs": retry_after_secs,
        }),
    );
    if let Ok(retry_after) = crate::server::header_escape_guard::HeaderEscapeGuard::header_value(
        &retry_after_secs.to_string(),
    ) {
        response = response.with_header("Retry-After", retry_after);
    }
    response
}

/// PLAN.md Phase 6.1 — read the operator admin token. Honors
/// `RED_ADMIN_TOKEN` and the `RED_ADMIN_TOKEN_FILE` companion via
/// the shared `crate::utils::env_with_file_fallback` helper.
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
/// write it, and serve it only to an admin. The retired `red_config` name
/// is refused outright. One check here covers every route, present and
/// future, that names a collection; the runtime applies the same policy
/// behind SQL, gRPC and MCP.
fn red_config_collection_guard(method: &str, path: &str) -> Option<HttpResponse> {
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
    let admin = crate::runtime::execution_context::current_caller_is_privileged();
    if read && admin {
        return None;
    }
    Some(json_error(
        403,
        "permission denied: red.config is a system collection; read it with SHOW CONFIG or GET /config, write it with SET CONFIG or PUT /config/{key}",
    ))
}

pub(crate) fn read_admin_token() -> Option<String> {
    crate::utils::env_with_file_fallback("RED_ADMIN_TOKEN")
}
