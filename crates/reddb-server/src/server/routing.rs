use super::*;
use crate::runtime::execution_context::SessionReadOnlyGuard;
use crate::runtime::quota_bucket::QuotaOutcome;
use crate::runtime::request_connection::RequestConnection;
use crate::server::handlers_auth::{resolve_auth_caller, AuthCaller};
use crate::server::header_escape_guard::HeaderEscapeGuard;
use crate::server::http_principal_limiter::{PrincipalCapExceeded, PRINCIPAL_INFLIGHT_CODE};
use crate::server::output_stream::{AcquireError, StreamConfig};
use crate::server::request_identity::RequestIdentityGuard;
use crate::server::route_catalog::{ListenerSurface, RouteAuth, RouteMethod, RouteMiddleware};
use crate::server::ServerSurface;
use std::sync::{Mutex, OnceLock};

pub(crate) struct StreamAuditCtx<'a> {
    pub principal: &'a str,
    pub token: Option<&'a str>,
}

fn extract_bearer(headers: &BTreeMap<String, String>) -> Option<&str> {
    headers
        .get("authorization")
        .and_then(|v| v.strip_prefix("Bearer "))
        .map(str::trim)
        .filter(|t| !t.is_empty())
}

fn write_http<W: Write>(writer: &mut W, response: HttpResponse) -> io::Result<bool> {
    response.write_to(writer)?;
    writer.flush()?;
    Ok(true)
}

fn runtime_err_response(error: &RedDBError) -> HttpResponse {
    let (status, message) = map_runtime_error(error);
    json_error(status, message)
}

fn with_retry_after(mut response: HttpResponse, secs: u64) -> HttpResponse {
    if let Ok(value) = HeaderEscapeGuard::header_value(&secs.to_string()) {
        response = response.with_header("Retry-After", value);
    }
    response
}

#[derive(Clone, Copy)]
enum StreamingKind {
    SelectStream,
    Sse,
    NdjsonInput,
    NdjsonOutput,
}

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

const READ_ONLY_POST_PATHS: &[&str] = &[
    "/query",
    "/query/stream",
    "/query/explain",
    "/sql",
    "/ask",
    "/search",
    "/search/hybrid",
    "/search/similar",
    "/search/text",
    "/vectors/search",
    "/vector/search",
    "/graph/query",
    "/graph/traverse",
    "/graph/path",
    "/graph/neighborhood",
    "/graph/shortest-path",
    "/graph/centrality",
    "/graph/community",
    "/graph/components",
    "/graph/cycles",
    "/graph/clustering",
    "/graph/topological-sort",
];

fn http_route_allowed_in_read_only(method: &str, path: &str) -> bool {
    matches!(method, "GET" | "HEAD" | "OPTIONS")
        || (method == "POST"
            && (READ_ONLY_POST_PATHS.contains(&path)
                || path.ends_with("/search")
                || path.ends_with("/query")))
}

const ANSWERS_WITHOUT_REPLICAS: &[&str] = &[
    "cache.",
    "geo.",
    "ai.ask",
    "ai.credentials",
    "ai.models.",
    "collections.verify_chain",
    "collections.clear_integrity_flag",
    "collections.trees.validate",
    "collections.similar",
    "kv.dynamic.kv",
    "collections.ivf.search",
    "vectors.cluster",
    "indexes.action",
    "serverless.",
    "physical.",
    "collections.rest",
    "prometheus.",
    "query.",
    "streams.",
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
        .and_then(|v| v.as_str())
        .map(str::to_owned)
}

const CATALOG_DEPRECATION_DATE: &str = "2026-08-08";
const CATALOG_DEPRECATION_LOG_INTERVAL: Duration = Duration::from_secs(60);

pub(crate) fn deprecated_catalog_response(
    endpoint: &'static str,
    mut response: HttpResponse,
) -> HttpResponse {
    warn_deprecated_catalog_endpoint(endpoint);
    let value = HeaderEscapeGuard::header_value(CATALOG_DEPRECATION_DATE)
        .expect("catalog deprecation date is a valid HTTP header value");
    response.extra_headers.push(("Deprecation", value.clone()));
    response.extra_headers.push(("Sunset", value));
    response
}

fn warn_deprecated_catalog_endpoint(endpoint: &'static str) {
    static LAST_WARNED: OnceLock<Mutex<BTreeMap<&'static str, SystemTime>>> = OnceLock::new();
    let now = SystemTime::now();
    let mut last_warned = LAST_WARNED
        .get_or_init(|| Mutex::new(BTreeMap::new()))
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let should_warn = last_warned
        .get(endpoint)
        .and_then(|last| now.duration_since(*last).ok())
        .is_none_or(|elapsed| elapsed >= CATALOG_DEPRECATION_LOG_INTERVAL);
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
    fn classify_streaming_request(request: &HttpRequest) -> Option<(String, StreamingKind)> {
        if request.method != "POST" {
            return None;
        }
        let path = Self::route_alias_target(&request.method, &request.path)
            .unwrap_or_else(|| request.path.clone());
        let kind = match path.as_str() {
            "/query/stream" => StreamingKind::SelectStream,
            "/streams/input" if content_type_is_ndjson(&request.headers) => {
                StreamingKind::NdjsonInput
            }
            "/query" if is_stream_ask_query_body(&request.body) => StreamingKind::Sse,
            "/query" if wants_ndjson_response(&request.headers) => StreamingKind::NdjsonOutput,
            _ => return None,
        };
        Some((path, kind))
    }
    fn rate_limited_response(&self) -> HttpResponse {
        let retry = self.runtime.quota_bucket().retry_after_secs();
        HttpResponse {
            status: 429,
            content_type: "application/json",
            body: format!("{{\"error\":\"rate limited\",\"retry_after_secs\":{retry}}}")
                .into_bytes()
                .into(),
            extra_headers: Vec::new(),
        }
    }
    fn run_capacitated_stream<W: Write>(
        &self,
        principal: &str,
        writer: &mut W,
        run: impl FnOnce(&mut W) -> io::Result<()>,
    ) -> io::Result<()> {
        let cfg = match StreamConfig::load(&self.runtime) {
            Ok(config) => config,
            Err(error) => {
                let (status, message) = map_runtime_error(&error);
                write_http(
                    writer,
                    json_error_code(status, "stream_config_unavailable", message),
                )?;
                return Ok(());
            }
        };
        match self.stream_capacity.try_acquire(
            principal,
            cfg.max_global_streams,
            cfg.max_per_principal_streams,
        ) {
            Ok(_capacity_guard) => run(writer),
            Err(err) => {
                emit_capacity_refused_audit(&self.runtime, principal, &err);
                write_http(writer, stream_capacity_refusal_response(&err))?;
                Ok(())
            }
        }
    }
    pub(crate) fn try_route_streaming<W: Write>(
        &self,
        request: &HttpRequest,
        writer: &mut W,
    ) -> io::Result<bool> {
        self.try_route_streaming_with_execution_permit(request, writer, None)
    }
    pub(crate) fn try_route_streaming_with_execution_permit<W: Write>(
        &self,
        request: &HttpRequest,
        writer: &mut W,
        mut execution_permit: Option<crate::transport::execution_admission::ExecutionPermit>,
    ) -> io::Result<bool> {
        let Some((request_path, kind)) = Self::classify_streaming_request(request) else {
            return Ok(false);
        };
        if !self.surface_allows(&request.method, &request_path) {
            return write_http(writer, json_error(404, "not found on this listener"));
        }
        let resolved_caller = match self.authorize_and_resolve_caller(
            &request.method,
            &request_path,
            &request.headers,
        ) {
            Ok(caller) => caller,
            Err(response) => return write_http(writer, response),
        };
        let _identity = RequestIdentityGuard::install_request(
            resolved_caller.map(|c| (c.id, c.role)),
            self.auth_store.as_ref().is_some_and(|s| s.is_enabled()),
        );
        let _connection = RequestConnection::enter(&self.runtime);
        let session_read_only = request_is_read_only(&request.headers);
        let _session_read_only = SessionReadOnlyGuard::install(session_read_only);
        if session_read_only {
            if matches!(kind, StreamingKind::NdjsonInput) {
                return write_http(
                    writer,
                    json_error_code(
                        403,
                        "read_only",
                        "read-only violation: session is in read-only mode; write request rejected",
                    ),
                );
            }
            if matches!(kind, StreamingKind::NdjsonOutput)
                || (matches!(kind, StreamingKind::Sse) && wants_ndjson_response(&request.headers))
            {
                let sql = streaming_query_body_sql(&request.body);
                let check = sql
                    .as_deref()
                    .ok_or_else(|| {
                        RedDBError::ReadOnly(
                            "session is in read-only mode; write statement rejected".to_string(),
                        )
                    })
                    .and_then(|sql| {
                        crate::runtime::query_request::check_session_read_only_sql(sql, None)
                    });
                if let Err(err) = check {
                    return write_http(writer, json_error_code(403, "read_only", err.to_string()));
                }
            }
        }
        let principal = principal_for(&request.headers);
        if matches!(
            self.runtime.quota_bucket().consume(&principal),
            QuotaOutcome::Throttled
        ) {
            return write_http(writer, self.rate_limited_response());
        }
        let audit_ctx = StreamAuditCtx {
            principal: &principal,
            token: extract_bearer(&request.headers),
        };
        match kind {
            StreamingKind::SelectStream => {
                let tenant = self.stream_tenant_for(&request.headers);
                self.handle_query_select_stream(
                    request.body.clone(),
                    &principal,
                    &tenant,
                    execution_permit.take(),
                    writer,
                )?;
            }
            StreamingKind::Sse => {
                self.handle_query_sse_stream(
                    request.body.clone(),
                    execution_permit.take(),
                    writer,
                )?;
            }
            StreamingKind::NdjsonInput => {
                self.run_capacitated_stream(&principal, writer, |w| {
                    self.handle_query_ndjson_input_stream(
                        request.body.clone(),
                        &audit_ctx,
                        execution_permit.take(),
                        w,
                    )
                })?;
            }
            StreamingKind::NdjsonOutput => {
                self.run_capacitated_stream(&principal, writer, |w| {
                    self.handle_query_ndjson_stream(
                        request.body.clone(),
                        &audit_ctx,
                        execution_permit.take(),
                        w,
                    )
                })?;
            }
        }
        Ok(true)
    }
    pub(crate) fn is_streaming_request(&self, request: &HttpRequest) -> bool {
        Self::classify_streaming_request(request).is_some()
    }
    pub(crate) fn streaming_request_uses_execution_admission(&self, request: &HttpRequest) -> bool {
        self.is_streaming_request(request) && !is_stream_ask_query_body(&request.body)
    }
    pub(crate) fn request_uses_latency_reserve(&self, request: &HttpRequest) -> bool {
        let path = Self::route_alias_target(&request.method, &request.path)
            .unwrap_or_else(|| request.path.clone());
        request.method == "POST"
            && path == "/query"
            && super::request_body::is_trivial_scalar_query(&request.body)
    }
    pub(crate) fn stream_tenant_for(&self, headers: &BTreeMap<String, String>) -> String {
        if let Some(tenant) = resolve_auth_caller(self, headers).and_then(|c| c.id.tenant) {
            return tenant;
        }
        headers
            .get("x-reddb-tenant")
            .filter(|v| !v.trim().is_empty())
            .map(|v| v.trim().to_string())
            .or_else(crate::runtime::impl_core::current_tenant)
            .unwrap_or_else(|| "default".to_string())
    }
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
    fn http_metric_route_label(&self, method: &str, path: &str) -> &'static str {
        let Some(method) = RouteMethod::from_http_method(method) else {
            return http_request_metrics::UNMATCHED_ROUTE;
        };
        let catalog = routes::discovered_route_catalog();
        let canonical = catalog.resolve_alias(method, path);
        let lookup = canonical.as_deref().unwrap_or(path);
        catalog
            .find(method, lookup)
            .map_or(http_request_metrics::UNMATCHED_ROUTE, |m| m.spec.pattern)
    }
    fn dispatch_route(&self, request: HttpRequest) -> HttpResponse {
        let HttpRequest {
            method,
            path,
            query,
            headers,
            body,
        } = Self::rewrite_route_alias(request);
        if method == "OPTIONS" {
            return HttpResponse {
                status: 204,
                content_type: "application/json",
                body: Vec::new().into(),
                extra_headers: Vec::new(),
            };
        }
        if !self.surface_allows(&method, &path) {
            return json_error(404, "not found on this listener");
        }
        let resolved_caller = match self.authorize_and_resolve_caller(&method, &path, &headers) {
            Ok(caller) => caller,
            Err(response) => return response,
        };
        let _identity = RequestIdentityGuard::install_request(
            resolved_caller.map(|c| (c.id, c.role)),
            self.auth_store.as_ref().is_some_and(|s| s.is_enabled()),
        );
        let session_read_only = request_is_read_only(&headers);
        let _session_read_only = SessionReadOnlyGuard::install(session_read_only);
        if session_read_only && !http_route_allowed_in_read_only(&method, &path) {
            return json_error_code(
                403,
                "read_only",
                "read-only violation: session is in read-only mode; write request rejected",
            );
        }
        if !self.discovered_route_uses_middleware(&method, &path, RouteMiddleware::QuotaBypass)
            && matches!(
                self.runtime
                    .quota_bucket()
                    .consume(&principal_for(&headers)),
                QuotaOutcome::Throttled
            )
        {
            return self.rate_limited_response();
        }
        if let Some(deny) = self.discovered_route_ops_policy(&method, &path, &headers) {
            return deny;
        }
        if let Some(deny) =
            red_config_collection_guard(&method, &path, self.runtime.may_read_engine_config())
        {
            return deny;
        }
        let matched = Self::discovered_route(&method, &path);
        if let Some(matched) = &matched {
            let req = route_catalog::RouteRequest {
                matched,
                method: &method,
                path: &path,
                query: &query,
                headers: &headers,
                body: &body,
            };
            if let Some(response) = self.route_discovered_buffered(&req) {
                return response;
            }
        }
        if Self::discovered_route_method_not_allowed(&method, &path) {
            return json_error(405, "method not allowed");
        }
        if matched.is_some() {
            return json_error(404, "not found");
        }
        if method == "GET" {
            if let Some(response) = self
                .ui_dir()
                .and_then(|dir| crate::server::ui_static::serve_bundle_asset(dir, &path))
            {
                return response;
            }
        }
        json_error(404, format!("route not found: {method} {path}"))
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
                |response| response.as_ref().is_some_and(|r| r.status < 400),
            )
            .unwrap_or_else(|error| {
                let (status, message) = map_runtime_error(&error);
                let code = crate::server::handlers_query::ndjson_error_code(&error);
                Some(json_error_code(status, code, message))
            })
    }
    pub(crate) fn handle_config_key_route(
        &self,
        method: &str,
        path: &str,
        body: &[u8],
    ) -> Option<HttpResponse> {
        let key = path.strip_prefix("/config/")?.trim_matches('/');
        if key.is_empty() {
            return None;
        }
        Some(match method {
            "GET" => self.handle_config_get_key(key),
            "PUT" => self.handle_config_set_key(key, body.to_vec()),
            "DELETE" => self.handle_config_delete_key(key),
            _ => json_error(405, "method not allowed"),
        })
    }
    pub(crate) fn handle_collection_kv_route(
        &self,
        method: &str,
        path: &str,
        query: &BTreeMap<String, String>,
        headers: &BTreeMap<String, String>,
        body: &[u8],
    ) -> Option<HttpResponse> {
        if let Some(collection) = collection_kv_invalidate_tags_path(path) {
            return Some(if method != "POST" {
                json_error(405, "method not allowed for KV tag invalidation endpoint")
            } else if let Some(deny) =
                self.check_collection_http_policy(headers, "delete", collection)
            {
                deny
            } else {
                self.handle_invalidate_kv_tags(collection, body.to_vec())
            });
        }
        if let Some((collection, key)) = collection_kv_watch_path(path) {
            return Some(if method != "GET" {
                json_error(405, "method not allowed for KV watch endpoint")
            } else if let Some(deny) =
                self.check_collection_http_policy(headers, "select", &collection)
            {
                deny
            } else {
                self.handle_watch_kv(&collection, &key, query)
            });
        }
        let (collection, key) = collection_kv_path(path)?;
        let policy_action = match method {
            "GET" => "select",
            "PUT" => "insert",
            "PATCH" => "update",
            "DELETE" => "delete",
            _ => return Some(json_error(405, "method not allowed for KV endpoint")),
        };
        if let Some(deny) = self.check_collection_http_policy(headers, policy_action, &collection) {
            return Some(deny);
        }
        Some(match method {
            "GET" => self.handle_get_kv(&collection, &key),
            "PUT" => self.handle_put_kv(&collection, &key, body.to_vec()),
            "PATCH" => self.handle_patch_kv(&collection, &key, body.to_vec()),
            "DELETE" => self.handle_delete_kv(&collection, &key),
            _ => json_error(405, "method not allowed for KV endpoint"),
        })
    }
    pub(crate) fn handle_index_action_route(
        &self,
        method: &str,
        name: &str,
        action: &str,
    ) -> Option<HttpResponse> {
        if method != "POST" {
            return None;
        }
        let admin = self.admin_use_cases();
        let result = match action {
            "enable" => admin.set_index_enabled(name, true),
            "disable" => admin.set_index_enabled(name, false),
            "warmup" => admin.warmup_index(name),
            "building" => admin.mark_index_building(name),
            "fail" => admin.fail_index(name),
            "stale" => admin.mark_index_stale(name),
            "ready" => admin.mark_index_ready(name),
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
        let method = RouteMethod::from_http_method(method)?;
        routes::discovered_route_catalog().resolve_alias(method, path)
    }
    fn discovered_route(method: &str, path: &str) -> Option<route_catalog::RouteMatch<'static>> {
        let method = RouteMethod::from_http_method(method)?;
        routes::discovered_route_catalog().find(method, path)
    }
    fn discovered_route_method_not_allowed(method: &str, path: &str) -> bool {
        let Some(method) = RouteMethod::from_http_method(method) else {
            return false;
        };
        let catalog = routes::discovered_route_catalog();
        catalog.find(method, path).is_none() && catalog.path_exists(path)
    }
    fn discovered_route_uses_middleware(
        &self,
        method: &str,
        path: &str,
        middleware: RouteMiddleware,
    ) -> bool {
        Self::discovered_route(method, path)
            .is_some_and(|matched| matched.spec.middlewares.contains(&middleware))
    }
    fn discovered_route_ops_policy(
        &self,
        method: &str,
        path: &str,
        headers: &BTreeMap<String, String>,
    ) -> Option<HttpResponse> {
        let matched = Self::discovered_route(method, path)?;
        for middleware in matched.spec.middlewares {
            if let RouteMiddleware::OpsPolicy(action) = *middleware {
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
            "ops.cluster.backup.inspect" => "cluster-backup-inspect",
            "ops.cluster.changefeeds.events" => "cluster-changefeeds",
            "ops.cluster.changefeeds.list" => "cluster-changefeeds",
            "ops.cluster.drain.status" => "cluster-drain-status",
            "ops.cluster.gossip" => "cluster-gossip",
            "ops.cluster.multi_raft.status" => "cluster-multi-raft",
            "ops.cluster.placement.advice" => "cluster-placement-advice",
            "ops.cluster.placement.reconciler" => "cluster-placement-reconciler",
            "ops.cluster.protocol" => "cluster-protocol",
            "ops.cluster.schema_changes.list" => "cluster-schema-changes",
            "ops.cluster.status" => "cluster-status",
            "ops.cluster.voters" => "cluster-voters",
            "ops.ec.status" => "eventual-consistency",
            "ops.replication.status" => "replication-status",
            "ops.topology.graph" => "topology-graph",
            _ => route_id,
        }
    }
    fn listener_surface(&self) -> ListenerSurface {
        match self.options.surface {
            ServerSurface::Public => ListenerSurface::Public,
            ServerSurface::AdminOnly => ListenerSurface::Admin,
            ServerSurface::MetricsOnly => ListenerSurface::Metrics,
        }
    }
    fn surface_allows(&self, method: &str, path: &str) -> bool {
        if let Some(matched) = Self::discovered_route(method, path) {
            return matched.spec.surfaces.contains(&self.listener_surface());
        }
        let is_health_or_metrics =
            path == "/metrics" || path.starts_with("/health/") || path == "/health";
        match self.options.surface {
            ServerSurface::Public => true,
            ServerSurface::AdminOnly => {
                path.starts_with("/admin/") || path == "/admin" || is_health_or_metrics
            }
            ServerSurface::MetricsOnly => is_health_or_metrics,
        }
    }
    fn is_authorized(&self, method: &str, path: &str, headers: &BTreeMap<String, String>) -> bool {
        self.authorize_and_resolve_caller(method, path, headers)
            .is_ok()
    }
    fn check_admin_token_gate(
        &self,
        path: &str,
        headers: &BTreeMap<String, String>,
    ) -> Option<Result<Option<AuthCaller>, HttpResponse>> {
        if let Some(expected) = read_admin_token() {
            return Some(if presents_token(headers, &expected) {
                Ok(resolve_auth_caller(self, headers))
            } else {
                Err(json_error(401, "unauthorized"))
            });
        }
        path.starts_with("/v1/_admin/")
            .then(|| Err(json_error(401, "unauthorized")))
    }
    fn authorize_and_resolve_caller(
        &self,
        method: &str,
        path: &str,
        headers: &BTreeMap<String, String>,
    ) -> Result<Option<AuthCaller>, HttpResponse> {
        const PUBLIC_GET: &[&str] = &[
            "/health",
            "/ready",
            "/ready/query",
            "/ready/write",
            "/ready/repair",
            "/ready/serverless",
            "/ready/serverless/query",
            "/ready/serverless/write",
            "/ready/serverless/repair",
            "/capabilities",
            "/auth/capabilities",
        ];
        const PUBLIC_POST: &[&str] = &[
            "/auth/login",
            "/auth/bootstrap",
            "/auth/browser/login",
            "/auth/browser/refresh",
            "/auth/browser/logout",
        ];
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
                RouteAuth::Public | RouteAuth::OptionalUser
            ) {
                return Ok(resolve_auth_caller(self, headers));
            }
            beyond_a_tenant =
                method != "GET" && route_catalog::reaches_beyond_a_tenant(matched.spec.id);
            if (beyond_a_tenant && route_catalog::needs_a_login(matched.spec.id))
                || matches!(matched.spec.auth, RouteAuth::OpsCapability(_))
            {
                bearer_required = true;
            }
            if matches!(
                matched.spec.auth,
                RouteAuth::AdminToken | RouteAuth::PlatformAdmin
            ) {
                platform_admin_required = matches!(matched.spec.auth, RouteAuth::PlatformAdmin);
                if let Some(res) = self.check_admin_token_gate(path, headers) {
                    return res;
                }
                admin_role_required = true;
            }
        }
        if method == "GET"
            && !path.starts_with("/admin/")
            && !path.starts_with("/v1/_admin/")
            && path != "/metrics"
            && self
                .ui_dir()
                .is_some_and(|dir| crate::server::ui_static::bundle_asset_exists(dir, path))
        {
            return Ok(resolve_auth_caller(self, headers));
        }
        if takes_admin_token(path) || path.starts_with("/v1/_admin/") {
            if let Some(res) = self.check_admin_token_gate(path, headers) {
                return res;
            }
            admin_role_required = true;
        }
        if (method == "GET" && PUBLIC_GET.contains(&path))
            || (method == "POST" && PUBLIC_POST.contains(&path))
        {
            return Ok(resolve_auth_caller(self, headers));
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
                let BearerCallerOutcome::Valid(caller) =
                    resolve_bearer_caller(tok, &self.runtime, auth_store)
                else {
                    return Err(json_error(401, "unauthorized"));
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
                    || !is_write
                {
                    caller.role.can_read()
                } else {
                    caller.role.can_write()
                };
                if !allowed {
                    Err(json_error(401, "unauthorized"))
                } else if platform_admin_required && caller.id.tenant.is_some() {
                    Err(json_error(403, "platform admin required"))
                } else if beyond_a_tenant && caller.id.tenant.is_some() {
                    Err(json_error(
                        403,
                        "this reaches beyond one tenant; only a user without a tenant can do it",
                    ))
                } else if let Some(cmd) =
                    checked_command.filter(|cmd| !self.may_run_command(&caller, cmd))
                {
                    Err(json_error(
                        403,
                        format!("command {} denied by policy", cmd.id),
                    ))
                } else {
                    Ok(Some(caller))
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
    fn may_run_command(&self, caller: &AuthCaller, command: &route_catalog::CommandSpec) -> bool {
        let Some(auth_store) = self.auth_store.as_deref() else {
            return true;
        };
        let tenant = caller.id.tenant.clone();
        let mut resource = crate::auth::policies::ResourceRef::new(
            "command",
            format!("{}:{}", command.audience.as_str(), command.id),
        );
        if let Some(t) = &tenant {
            resource = resource.with_tenant(t.clone());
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
    Valid(AuthCaller),
    Invalid,
    NoMatch,
}

fn resolve_bearer_caller(
    token: &str,
    runtime: &RedDBRuntime,
    auth_store: Option<&AuthStore>,
) -> BearerCallerOutcome {
    let token_fp = token_fingerprint(token);
    if looks_like_jwt(token) {
        if let Some(validator) = runtime.oauth_validator() {
            return match crate::wire::redwire::auth::validate_oauth_jwt_full(&validator, token) {
                Ok((tenant, username, role)) => {
                    tracing::info!(
                        target: "reddb::http_auth",
                        method = "oauth_jwt",
                        user = %reddb_wire::audit_safe_log_field(&username),
                        token_sha256 = %token_fp,
                        "JWT accepted"
                    );
                    BearerCallerOutcome::Valid(AuthCaller {
                        id: crate::auth::UserId::from_parts(tenant.as_deref(), &username),
                        role,
                    })
                }
                Err(reason) => {
                    tracing::warn!(
                        target: "reddb::http_auth",
                        method = "oauth_jwt",
                        token_sha256 = %token_fp,
                        reason = %reddb_wire::audit_safe_log_field(&reason),
                        "JWT rejected"
                    );
                    BearerCallerOutcome::Invalid
                }
            };
        }
    }
    let Some(auth_store) = auth_store else {
        return BearerCallerOutcome::NoMatch;
    };
    match auth_store.validate_token_full(token) {
        Some((id, role)) => BearerCallerOutcome::Valid(AuthCaller { id, role }),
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

pub(crate) enum BearerOutcome {
    Valid(crate::auth::Role),
    Invalid,
    NoMatch,
}

pub(crate) fn looks_like_jwt(token: &str) -> bool {
    let mut parts = token.split('.');
    let (Some(h), Some(p), Some(s), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return false;
    };
    let valid = |chunk: &str| {
        !chunk.is_empty()
            && chunk
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    };
    valid(h) && valid(p) && valid(s)
}

pub(crate) fn resolve_bearer_role(
    token: &str,
    runtime: &RedDBRuntime,
    auth_store: Option<&AuthStore>,
) -> BearerOutcome {
    match resolve_bearer_caller(token, runtime, auth_store) {
        BearerCallerOutcome::Valid(caller) => BearerOutcome::Valid(caller.role),
        BearerCallerOutcome::Invalid => BearerOutcome::Invalid,
        BearerCallerOutcome::NoMatch => BearerOutcome::NoMatch,
    }
}

fn token_fingerprint(token: &str) -> String {
    let digest = crate::crypto::sha256(token.as_bytes());
    crate::utils::to_hex_prefix(&digest, 8)
}

pub(crate) fn handle_chain_tip(runtime: &RedDBRuntime, collection: &str) -> HttpResponse {
    let value = match runtime.try_chain_tip_for_collection(collection) {
        Ok(value) => value,
        Err(error) => return runtime_err_response(&error),
    };
    let Some(tip) = value else {
        return json_error(
            404,
            format!("chain-tip: collection '{collection}' is not a blockchain or has no rows"),
        );
    };
    let server_time = crate::runtime::blockchain_kind::now_ms();
    let hex: String = tip.hash.iter().map(|b| format!("{b:02x}")).collect();
    json_response(
        200,
        crate::json!({
            "block_height": tip.height as f64,
            "hash": hex,
            "timestamp": tip.timestamp_ms as f64,
            "server_time": server_time as f64,
        }),
    )
}

pub(crate) fn admin_token_ok(headers: &BTreeMap<String, String>) -> bool {
    read_admin_token().is_none_or(|expected| presents_token(headers, &expected))
}

fn presents_token(headers: &BTreeMap<String, String>, expected: &str) -> bool {
    let presented = headers
        .get("authorization")
        .and_then(|v| v.strip_prefix("Bearer "))
        .unwrap_or("");
    crate::crypto::constant_time_eq(presented.as_bytes(), expected.as_bytes())
}

fn takes_admin_token(path: &str) -> bool {
    path.starts_with("/admin/") || path == "/metrics"
}

pub(crate) fn handle_verify_chain(runtime: &RedDBRuntime, collection: &str) -> HttpResponse {
    let value = match runtime.try_verify_chain_for_collection(collection) {
        Ok(value) => value,
        Err(error) => return runtime_err_response(&error),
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
            "checked": outcome.checked as f64,
            "ok": outcome.ok,
            "first_bad_height": outcome.first_bad_height.map_or(JsonValue::Null, |h| JsonValue::Number(h as f64)),
        }),
    )
}

pub(crate) fn handle_clear_integrity_flag(
    runtime: &RedDBRuntime,
    collection: &str,
) -> HttpResponse {
    match runtime.try_clear_chain_integrity_flag(collection) {
        Err(error) => runtime_err_response(&error),
        Ok(false) => json_error(
            404,
            format!(
                "clear-integrity-flag: collection '{collection}' is not a blockchain or does not exist"
            ),
        ),
        Ok(true) => json_response(200, crate::json!({ "ok": true, "collection": collection.to_string() })),
    }
}

fn emit_capacity_refused_audit(runtime: &RedDBRuntime, principal: &str, err: &AcquireError) {
    let (limit, current) = match err {
        AcquireError::GlobalExhausted { limit, current }
        | AcquireError::PrincipalExhausted { limit, current, .. } => (*limit, *current),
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
    use crate::application::SearchContextInput;
    use crate::auth::enforcement_mode::PolicyEnforcementMode;
    use crate::auth::policies::Policy;
    use crate::auth::store::PrincipalRef;
    use crate::auth::{AuthConfig, AuthStore, Role, UserId};
    use crate::runtime::control_events::{
        ControlEventConfig, ControlEventCtx, ControlEventError, ControlEventLedger, EventId,
    };
    use std::sync::atomic::Ordering;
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
                let r = self.route(request(&path));
                assert_eq!(r.status, if recovering { 503 } else { normal });
            }
            assert_eq!(
                self.route(request("/collections/missing/schema")).status,
                404
            );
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
    fn request_with_bearer(method: &str, path: &str, body: Vec<u8>, token: &str) -> HttpRequest {
        let mut req = request_with(method, path, body);
        if !token.is_empty() {
            req.headers
                .insert("authorization".into(), format!("Bearer {token}"));
        }
        req
    }
    fn json_req(method: &str, path: &str, body: &str, token: &str) -> HttpRequest {
        let mut req = request_with_bearer(method, path, body.as_bytes().to_vec(), token);
        req.headers
            .insert("content-type".into(), "application/json".into());
        req
    }
    fn rtext(r: &HttpResponse) -> String {
        String::from_utf8_lossy(&r.body).into_owned()
    }
    fn parse_json(body: &[u8]) -> JsonValue {
        crate::json::from_slice(body).unwrap()
    }
    #[derive(Clone, Copy)]
    struct RouteClient<'a>(&'a RedDBServer, &'a str);
    impl<'a> RouteClient<'a> {
        fn call(&self, m: &str, p: &str, b: &str) -> (u16, String) {
            let r = self.0.route(json_req(m, p, b, self.1));
            (r.status, rtext(&r))
        }
        fn st(&self, m: &str, p: &str, b: &str) -> u16 {
            self.0.route(json_req(m, p, b, self.1)).status
        }
        fn get(&self, p: &str) -> (u16, String) {
            self.call("GET", p, "")
        }
        fn get_st(&self, p: &str) -> u16 {
            self.st("GET", p, "")
        }
        fn put(&self, p: &str, b: &str) -> u16 {
            self.st("PUT", p, b)
        }
        fn post(&self, p: &str, b: &str) -> u16 {
            self.st("POST", p, b)
        }
        fn del(&self, p: &str) -> u16 {
            self.st("DELETE", p, "")
        }
        fn sql(&self, q: &str) -> (u16, String) {
            self.call(
                "POST",
                "/query",
                &crate::json!({"query": q}).to_string_compact(),
            )
        }
        fn probe(&self, m: &str, p: &str, b: &str) -> (u16, String) {
            let r = self.0.route(json_req(m, p, b, self.1));
            (r.status, without_query_echo(&r.body))
        }
        fn psql(&self, q: &str) -> (u16, String) {
            self.probe(
                "POST",
                "/query",
                &crate::json!({"query": q}).to_string_compact(),
            )
        }
        fn raw(&self, m: &str, p: &str, b: &str) -> HttpResponse {
            self.0
                .route(request_with_bearer(m, p, b.as_bytes().to_vec(), self.1))
        }
        fn raw_st(&self, m: &str, p: &str, b: &str) -> u16 {
            self.raw(m, p, b).status
        }
    }
    #[derive(Clone, Copy)]
    struct HttpClient<'a>(&'a RedDBServer, Option<&'a str>);
    impl<'a> HttpClient<'a> {
        fn new(s: &'a RedDBServer, tok: &'a str) -> Self {
            Self(s, Some(tok))
        }
        fn anon(s: &'a RedDBServer) -> Self {
            Self(s, None)
        }
        fn send(&self, m: &str, p: &str, b: &str) -> (u16, String) {
            b108_http(self.0, self.1, m, p, b)
        }
        fn get(&self, p: &str) -> (u16, String) {
            self.send("GET", p, "")
        }
        fn post(&self, p: &str, b: &str) -> (u16, String) {
            self.send("POST", p, b)
        }
        fn put(&self, p: &str, b: &str) -> (u16, String) {
            self.send("PUT", p, b)
        }
        fn get_st(&self, p: &str) -> u16 {
            self.get(p).0
        }
        fn post_st(&self, p: &str, b: &str) -> u16 {
            self.post(p, b).0
        }
    }
    fn fresh_server() -> RedDBServer {
        RedDBServer::new(RedDBRuntime::mem())
    }
    fn server_with_auth(config: AuthConfig) -> (RedDBServer, Arc<AuthStore>) {
        let auth = Arc::new(AuthStore::new(config));
        (
            RedDBServer::new(RedDBRuntime::mem()).with_auth(Arc::clone(&auth)),
            auth,
        )
    }
    fn auth_server(require_auth: bool) -> (RedDBServer, Arc<AuthStore>) {
        server_with_auth(AuthConfig {
            enabled: true,
            require_auth,
            ..AuthConfig::default()
        })
    }
    fn open_server(options: RedDBOptions) -> (RedDBServer, Arc<AuthStore>) {
        let store = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            session_ttl_secs: 60,
            require_auth: false,
            ..AuthConfig::default()
        }));
        let rt = RedDBRuntime::with_options(options).unwrap();
        rt.set_auth_store(Arc::clone(&store));
        (RedDBServer::new(rt).with_auth(Arc::clone(&store)), store)
    }
    fn server_with_open_store() -> (RedDBServer, Arc<AuthStore>) {
        open_server(RedDBOptions::in_memory())
    }
    fn issue_token(auth: &AuthStore, tenant: Option<&str>, user: &str, role: Role) -> String {
        auth.create_user_in_tenant(tenant, user, "pw", role)
            .unwrap();
        auth.authenticate_in_tenant(tenant, user, "pw")
            .unwrap()
            .token
    }
    fn api_key(auth: &AuthStore, tenant: Option<&str>, user: &str, role: Role) -> String {
        auth.create_user_in_tenant(tenant, user, "pw", role)
            .unwrap();
        auth.create_api_key_in_tenant(tenant, user, "k", role)
            .unwrap()
            .key
    }
    fn open_store_roles() -> (RedDBServer, Arc<AuthStore>, String, String, String) {
        let (s, st) = server_with_open_store();
        let r = issue_token(&st, None, "reader", Role::Read);
        let w = issue_token(&st, None, "writer", Role::Write);
        let b = issue_token(&st, None, "boss", Role::Admin);
        (s, st, r, w, b)
    }
    fn seed_secrets(boss: RouteClient<'_>, api_key: &str, backup: &str) {
        assert_eq!(
            boss.put(
                "/config/secret.api_key",
                &format!(r#"{{"value":"{api_key}"}}"#)
            ),
            200
        );
        assert_eq!(
            boss.put(
                "/config/backup.destination",
                &format!(r#"{{"value":"{backup}"}}"#)
            ),
            200
        );
    }
    fn put_policy_json(auth: &AuthStore, json: &str) -> String {
        let p = Policy::from_json_str(json).unwrap();
        let id = p.id.clone();
        auth.put_policy(p).unwrap();
        id
    }
    fn attach_to(auth: &AuthStore, tenant: Option<&str>, user: &str, policy_id: &str) {
        auth.attach_policy(
            PrincipalRef::User(UserId::from_parts(tenant, user)),
            policy_id,
        )
        .unwrap();
    }
    fn policy_json(id: &str, tenant: Option<&str>, effect: &str, act: &str, res: &str) -> String {
        let tf = tenant.map_or(String::new(), |t| format!(r#","tenant":"{t}""#));
        format!(
            r#"{{"id":"{id}","version":1,"statements":[{{"effect":"{effect}","actions":[{act}],"resources":[{res}]}}]{tf}}}"#
        )
    }
    fn grant(auth: &AuthStore, t: Option<&str>, u: &str, id: &str, eff: &str, a: &str, r: &str) {
        let pid = put_policy_json(auth, &policy_json(id, None, eff, a, r));
        attach_to(auth, t, u, &pid);
    }
    fn allow_p(auth: &AuthStore, u: &str, id: &str, a: &str, r: &str) {
        grant(auth, None, u, id, "allow", a, r);
    }
    fn deny_p(auth: &AuthStore, u: &str, id: &str, a: &str, r: &str) {
        grant(auth, None, u, id, "deny", a, r);
    }
    fn grant_all(auth: &AuthStore, tenant: Option<&str>, user: &str, id: &str) {
        grant(auth, tenant, user, id, "allow", r#""*""#, r#""*""#);
    }
    fn first_entity_id(rt: &RedDBRuntime, col: &str) -> u64 {
        let mut id = None;
        rt.db()
            .store()
            .get_collection(col)
            .unwrap()
            .for_each_entity(|e| {
                id = Some(e.id.raw());
                false
            });
        id.unwrap()
    }
    fn run_8mb_stack(f: fn()) {
        std::thread::Builder::new()
            .stack_size(8 * 1024 * 1024)
            .spawn(f)
            .unwrap()
            .join()
            .unwrap();
    }
    fn b108_http(s: &RedDBServer, tok: Option<&str>, m: &str, p: &str, b: &str) -> (u16, String) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = s.clone();
        let task = std::thread::spawn(move || server.serve_one_on(listener).unwrap());
        let mut stream = std::net::TcpStream::connect(addr).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(20)))
            .unwrap();
        let auth = tok
            .map(|t| format!("Authorization: Bearer {t}\r\n"))
            .unwrap_or_default();
        let req = format!(
            "{m} {p} HTTP/1.1\r\nHost: localhost\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{b}",
            b.len()
        );
        stream.write_all(req.as_bytes()).unwrap();
        let mut resp = String::new();
        stream.read_to_string(&mut resp).unwrap();
        task.join().unwrap();
        let (hdr, body) = resp.split_once("\r\n\r\n").unwrap();
        let code = hdr
            .lines()
            .next()
            .and_then(|l| l.split_whitespace().nth(1))
            .and_then(|c| c.parse().ok())
            .unwrap();
        (code, body.to_string())
    }
    fn require_auth_store() -> Arc<AuthStore> {
        Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }))
    }
    #[test]
    fn b108_tenant_ec_routes_fail_closed_over_http() {
        let rt = RedDBRuntime::mem();
        for sql in [
            "CREATE TABLE b108_vault (id BIGINT PRIMARY KEY, tenant_id TEXT, balance FLOAT) PARTITION BY HASH (id) TENANT BY (tenant_id)",
            "CREATE TABLE b108_masked (id INTEGER PRIMARY KEY, amount INTEGER MASKED WITH DEFAULT)",
            "CREATE TABLE b108_rls (id INTEGER PRIMARY KEY, amount FLOAT)",
            "CREATE POLICY b108_low_amount ON b108_rls FOR SELECT USING (amount < 10)",
            "ALTER TABLE b108_rls ENABLE ROW LEVEL SECURITY",
        ] {
            rt.exec(sql);
        }
        let auth = require_auth_store();
        let rk = api_key(&auth, Some("A"), "reader", Role::Read);
        let wk = api_key(&auth, Some("A"), "writer", Role::Write);
        let ok = api_key(&auth, Some("B"), "owner", Role::Write);
        let s = RedDBServer::new(rt.clone()).with_auth(auth);
        let (rdr, wtr, own) = (
            HttpClient::new(&s, &rk),
            HttpClient::new(&s, &wk),
            HttpClient::new(&s, &ok),
        );
        let row = r#"{"fields":{"id":1005,"tenant_id":"B","balance":54321}}"#;
        assert_eq!(own.post("/collections/b108_vault/rows", row).0, 200);
        let id = first_entity_id(&rt, "b108_vault");
        let ep = format!("/collections/b108_vault/entities/{id}");
        assert_eq!(rdr.get(&ep).0, 404);
        for p in [
            format!("/ec/b108_vault/balance/status?id={id}"),
            format!("/v1/ops/ec/b108_vault/balance/status?id={id}"),
        ] {
            assert_eq!(rdr.get(&p).0, 403);
        }
        let body = format!(r#"{{"id":{id},"value":999}}"#);
        for act in ["add", "sub", "set", "consolidate"] {
            assert_eq!(
                wtr.post(&format!("/ec/b108_vault/balance/{act}"), &body).0,
                403
            );
        }
        assert_eq!(wtr.post("/v1/ops/ec/b108_vault/balance/set", &body).0, 403);
        for col in ["b108_masked", "b108_rls"] {
            assert_eq!(rdr.get(&format!("/ec/{col}/amount/status?id=1")).0, 403);
            assert_eq!(
                wtr.post(&format!("/ec/{col}/amount/set"), r#"{"id":1,"value":999}"#)
                    .0,
                403
            );
        }
        let (st, txt) = own.get(&ep);
        assert!(st == 200 && txt.contains("54321"));
    }
    #[test]
    fn b108_ec_iam_and_compatibility_over_http() {
        let rt = RedDBRuntime::mem();
        let auth = require_auth_store();
        let ak = api_key(&auth, None, "admin", Role::Admin);
        let rk = api_key(&auth, Some("A"), "reader", Role::Read);
        let wk = api_key(&auth, Some("A"), "writer", Role::Write);
        let s = RedDBServer::new(rt.clone()).with_auth(Arc::clone(&auth));
        let (adm, rdr, wtr) = (
            HttpClient::new(&s, &ak),
            HttpClient::new(&s, &rk),
            HttpClient::new(&s, &wk),
        );
        let col = "b108_secret_rows";
        assert_eq!(
            adm.post_st(
                &format!("/collections/{col}/rows"),
                r#"{"fields":{"balance":87654}}"#
            ),
            200
        );
        let id = first_entity_id(&rt, col);
        let sp = format!("/ec/{col}/balance/status?id={id}");
        let (st, txt) = rdr.get(&sp);
        assert!(st == 200 && txt.contains("87654"));
        let counter_row = |rt: &RedDBRuntime, c: &str| {
            rt.db()
                .row(c, vec![("balance", Value::Integer(1))])
                .save()
                .unwrap()
                .raw()
        };
        let cid = counter_row(&rt, col);
        let add_p = format!("/ec/{col}/balance/add");
        for (eid, exp) in [(cid, 200), (id, 400)] {
            assert_eq!(
                wtr.post_st(&add_p, &format!(r#"{{"id":{eid},"value":1}}"#)),
                exp
            );
        }
        let pol = policy_json(
            "b108_deny_secret",
            None,
            "deny",
            r#""select","update""#,
            r#""collection:tenant/A/b108_secret_rows""#,
        );
        let pid = put_policy_json(&auth, &pol);
        for u in ["reader", "writer"] {
            attach_to(&auth, Some("A"), u, &pid);
        }
        assert_eq!(rdr.get_st(&format!("/collections/{col}/scan")), 403);
        assert_eq!(rdr.get_st(&sp), 403);
        for act in ["add", "sub", "set", "consolidate"] {
            let p = format!("/ec/{col}/balance/{act}");
            for eid in [cid, id] {
                assert_eq!(
                    wtr.post_st(&p, &format!(r#"{{"id":{eid},"value":999}}"#)),
                    403
                );
            }
        }
        let open_rt = RedDBRuntime::mem();
        let open_s = RedDBServer::new(open_rt.clone());
        let open = HttpClient::anon(&open_s);
        let ocol = "b108_open_rows";
        assert_eq!(
            open.post_st(
                &format!("/collections/{ocol}/rows"),
                r#"{"fields":{"balance":11}}"#
            ),
            200
        );
        let oid = first_entity_id(&open_rt, ocol);
        let (st, txt) = open.get(&format!("/ec/{ocol}/balance/status?id={oid}"));
        assert!(st == 200 && txt.contains("11"));
        let ocid = counter_row(&open_rt, ocol);
        let set_p = format!("/ec/{ocol}/balance/set");
        for (eid, exp) in [(ocid, 200), (oid, 400)] {
            assert_eq!(
                open.post_st(&set_p, &format!(r#"{{"id":{eid},"value":13}}"#)),
                exp
            );
        }
        assert_eq!(
            open.post_st(&format!("/ec/{ocol}/balance/consolidate"), ""),
            200
        );
    }
    fn b112_match_count(r: &(u16, String)) -> usize {
        assert_eq!(r.0, 200);
        parse_json(r.1.as_bytes())["matches"]
            .as_array()
            .unwrap()
            .len()
    }
    #[test]
    fn b112_tenant_search_modes_filter_before_returning_entities() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE b112_vault (id BIGINT PRIMARY KEY, tenant_id TEXT, secret TEXT) TENANT BY (tenant_id)");
        let auth = require_auth_store();
        let wk = api_key(&auth, Some("A"), "writer", Role::Write);
        let ok = api_key(&auth, Some("B"), "owner", Role::Write);
        let s = RedDBServer::new(rt.clone()).with_auth(auth);
        let (wtr, own) = (HttpClient::new(&s, &wk), HttpClient::new(&s, &ok));
        let row = r#"{"fields":{"id":1005,"tenant_id":"B","secret":"b112_canary"}}"#;
        assert_eq!(own.post("/collections/b112_vault/rows", row).0, 200);
        let id = first_entity_id(&rt, "b112_vault");
        assert_eq!(
            wtr.get(&format!("/collections/b112_vault/entities/{id}")).0,
            404
        );
        let mm = r#"{"query":"b112_canary","collections":["b112_vault"]}"#;
        let idx = r#"{"index":"secret","value":"b112_canary","collections":["b112_vault"]}"#;
        for (p, b) in [
            ("/multimodal/search", mm),
            ("/v1/query/multimodal/search", mm),
            ("/search", idx),
            ("/v1/query/search", idx),
        ] {
            assert_eq!(b112_match_count(&wtr.post(p, b)), 0);
            assert_eq!(b112_match_count(&own.post(p, b)), 1);
        }
        assert_eq!(b112_match_count(&wtr.post("/text/search", mm)), 0);
    }
    #[test]
    fn graph_work_needs_its_right_and_never_changes_the_health() {
        let dir = tempfile::tempdir().unwrap();
        let rt =
            RedDBRuntime::with_options(RedDBOptions::persistent(dir.path().join("graph-work.rdb")))
                .unwrap();
        rt.exec("CREATE GRAPH g");
        let auth = require_auth_store();
        auth.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
        let nk = api_key(&auth, None, "narrow", Role::Write);
        let jk = api_key(&auth, None, "jobs", Role::Write);
        allow_p(&auth, "narrow", "narrow", r#""select""#, r#""table:seen""#);
        allow_p(
            &auth,
            "jobs",
            "jobs",
            r#""write""#,
            r#""command:client:graph.*""#,
        );
        let s = RedDBServer::new(rt).with_auth(auth);
        let (narrow, jobs, anon) = (
            HttpClient::new(&s, &nk),
            HttpClient::new(&s, &jk),
            HttpClient::anon(&s),
        );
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
        for (p, b) in work {
            assert_eq!(narrow.post(p, b).0, 403);
        }
        for (p, b) in work {
            assert_eq!(jobs.post(p, b).0, 200);
            for probe in ["/health", "/ready", "/ready/query"] {
                assert_eq!(anon.get(probe).0, 200);
            }
        }
        let report = s.native_use_cases().health();
        assert!(report.is_healthy() && report.issues.is_empty());
        assert!(report
            .warnings
            .iter()
            .any(|w| w.component == "catalog_analytics_job_readiness"));
        assert!(report
            .warnings
            .iter()
            .any(|w| w.component == "catalog_graph_projection_readiness"));
    }
    #[test]
    fn a_marked_index_never_changes_the_health_or_the_rows() {
        let dir = tempfile::tempdir().unwrap();
        let rt =
            RedDBRuntime::with_options(RedDBOptions::persistent(dir.path().join("indexes.rdb")))
                .unwrap();
        let run = |sql: &str| rt.execute_query(sql).expect(sql);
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
        let s = RedDBServer::new(rt.clone());
        let http = HttpClient::anon(&s);
        let healthy = |warned: bool| {
            for probe in ["/health", "/ready", "/ready/query"] {
                assert_eq!(http.get(probe).0, 200);
            }
            let report = s.native_use_cases().health();
            let found = report
                .warnings
                .iter()
                .any(|w| w.component == "catalog_indexes");
            assert!(report.issues.is_empty() && found == warned);
        };
        assert_eq!(http.post("/checkpoint", "{}").0, 200);
        healthy(false);
        assert_eq!(http.post("/indexes/rebuild", "{}").0, 200);
        healthy(true);
        let names: Vec<String> = rt
            .catalog()
            .index_statuses
            .into_iter()
            .filter(|i| i.collection.as_deref() == Some("marked"))
            .map(|i| i.name)
            .collect();
        assert!(!names.is_empty());
        for (step, mark) in ["fail", "stale"].into_iter().enumerate() {
            for name in &names {
                assert_eq!(http.post(&format!("/indexes/{name}/{mark}"), "{}").0, 200);
            }
            healthy(true);
            for name in ["marked", "twin"] {
                run(&format!(
                    "INSERT INTO {name} (id, grp) VALUES ({}, 3)",
                    100 + step
                ));
                run(&format!(
                    "UPDATE {name} SET grp = 3 WHERE id = {}",
                    10 * (step + 1)
                ));
                run(&format!("DELETE FROM {name} WHERE id = {}", 3 + 5 * step));
            }
            let read = |n: &str| -> Vec<_> {
                run(&format!("SELECT id FROM {n} WHERE grp = 3 ORDER BY id"))
                    .result
                    .records
                    .iter()
                    .map(|r| r.get("id").cloned())
                    .collect()
            };
            assert_eq!(read("marked"), read("twin"));
            assert_eq!(read("marked").len(), 9 + step);
        }
    }
    #[test]
    fn b112_iam_rls_masking_and_auth_disabled_search_controls() {
        let rt = RedDBRuntime::mem();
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
            rt.exec(&format!("CREATE TABLE {name} ({schema})"));
            rt.exec(&format!(
                "INSERT INTO {name} (id, secret) VALUES (1, '{secret}')"
            ));
        }
        rt.exec("CREATE POLICY b112_hide ON b112_rls FOR SELECT USING (secret = 'visible')");
        rt.exec("ALTER TABLE b112_rls ENABLE ROW LEVEL SECURITY");
        let auth = require_auth_store();
        let wk = api_key(&auth, Some("A"), "writer", Role::Write);
        grant(
            &auth,
            Some("A"),
            "writer",
            "b112_deny_iam",
            "deny",
            r#""select""#,
            r#""collection:tenant/A/b112_iam""#,
        );
        let s = RedDBServer::new(rt).with_auth(auth);
        let wtr = HttpClient::new(&s, &wk);
        for (col, canary) in [
            ("b112_iam", "b112_iam_canary"),
            ("b112_masked", "b112_mask_canary"),
            ("b112_rls", "b112_rls_canary"),
        ] {
            let mm = format!(r#"{{"query":"{canary}","collections":["{col}"]}}"#);
            let idx = format!(r#"{{"index":"secret","value":"{canary}","collections":["{col}"]}}"#);
            assert_eq!(b112_match_count(&wtr.post("/multimodal/search", &mm)), 0);
            assert_eq!(b112_match_count(&wtr.post("/search", &idx)), 0);
        }
        let open_q = r#"{"query":"b112_open_canary","collections":["b112_open"]}"#;
        assert_eq!(b112_match_count(&wtr.post("/multimodal/search", open_q)), 1);
        let open_rt = RedDBRuntime::mem();
        open_rt.exec("CREATE TABLE b112_noauth (id INTEGER PRIMARY KEY, secret TEXT)");
        open_rt.exec("INSERT INTO b112_noauth (id, secret) VALUES (1, 'b112_noauth_canary')");
        let open_s = RedDBServer::new(open_rt);
        let open = HttpClient::anon(&open_s);
        let mm = r#"{"query":"b112_noauth_canary","collections":["b112_noauth"]}"#;
        let idx =
            r#"{"index":"secret","value":"b112_noauth_canary","collections":["b112_noauth"]}"#;
        assert_eq!(b112_match_count(&open.post("/multimodal/search", mm)), 1);
        assert_eq!(b112_match_count(&open.post("/search", idx)), 1);
    }
    #[test]
    fn tenant_bearer_is_authoritative_for_query_stream_scope() {
        let (s, st) = server_with_open_store();
        let key = api_key(&st, Some("acme"), "alice", Role::Read);
        let h = BTreeMap::from([
            ("authorization".to_string(), format!("Bearer {key}")),
            ("x-reddb-tenant".to_string(), "globex".to_string()),
        ]);
        assert_eq!(s.stream_tenant_for(&h), "acme");
    }
    #[test]
    fn client_topology_is_available_to_readers_and_preserves_protocol_projection() {
        let (s, st) = server_with_open_store();
        let store = s.runtime.db().store();
        store.set_config_tree(
            "routing.http",
            &crate::json!({ "advertise_addr": "http://primary:5000" }),
        );
        store.set_config_tree(
            "routing.https",
            &crate::json!({ "advertise_addr": "https://primary:8443" }),
        );
        let tok = api_key(&st, None, "topology-reader", Role::Read);
        for bearer in ["", tok.as_str()] {
            let mut req = request_with_bearer("GET", "/v1/topology", Vec::new(), bearer);
            req.query.insert("transport".into(), "https".into());
            let r = s.route(req);
            assert_eq!(r.status, 200);
            let b = parse_json(&r.body);
            assert_eq!(b["primary"]["addr"].as_str(), Some("https://primary:8443"));
            assert!(b["replicas"].as_array().unwrap().is_empty());
        }
        assert_eq!(
            RouteClient(&s, "invalid-token")
                .raw("GET", "/v1/topology", "")
                .status,
            401
        );
    }
    #[test]
    fn operator_read_surfaces_never_answer_anonymous_callers() {
        let (s, st) = server_with_open_store();
        for p in [
            "/cluster/status",
            "/replication/status",
            "/v1/topology/graph",
        ] {
            assert_eq!(s.route(request(p)).status, 401);
        }
        let tok = issue_token(&st, None, "viewer", Role::Read);
        let code = RouteClient(&s, &tok)
            .raw("GET", "/cluster/status", "")
            .status;
        assert!(code != 401 && code != 403);
    }
    #[derive(Default)]
    struct CountingLedger(std::sync::atomic::AtomicU64);
    impl ControlEventLedger for CountingLedger {
        fn emit(
            &self,
            _: &ControlEventCtx<'_>,
            _: crate::runtime::control_events::ControlEvent,
        ) -> Result<EventId, ControlEventError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(EventId(String::new()))
        }
    }
    fn login_request(username: &str, password: &str, peer: Option<&str>) -> HttpRequest {
        let body = format!(r#"{{"username":"{username}","password":"{password}"}}"#);
        let mut req = json_req("POST", "/auth/login", &body, "");
        if let Some(peer) = peer {
            req.headers.insert(
                super::super::handlers_auth::LOGIN_PEER_HEADER.into(),
                peer.into(),
            );
        }
        req
    }
    fn retry_after(r: &HttpResponse) -> Option<String> {
        r.extra_headers
            .iter()
            .find(|(n, _)| n.eq_ignore_ascii_case("retry-after"))
            .map(|(_, v)| v.to_str().unwrap().to_string())
    }
    fn login_limiter(
        p: (u32, f64),
        s: (u32, f64),
        clock: Arc<crate::auth::login_rate_limit::tests::ManualClock>,
    ) -> crate::auth::login_rate_limit::LoginRateLimiter {
        use crate::auth::login_rate_limit::{BucketLimit, LoginRateLimitConfig, LoginRateLimiter};
        LoginRateLimiter::with_clock(
            LoginRateLimitConfig {
                principal: BucketLimit {
                    burst: p.0,
                    refill_per_sec: p.1,
                },
                source: BucketLimit {
                    burst: s.0,
                    refill_per_sec: s.1,
                },
                ..LoginRateLimitConfig::default()
            },
            clock,
        )
    }
    #[test]
    fn throttled_login_is_refused_with_429_before_hash_and_ledger() {
        use crate::auth::login_rate_limit::tests::ManualClock;
        let (s, st) = server_with_open_store();
        st.create_user("svc", "pw", Role::Write).unwrap();
        let ledger = Arc::new(CountingLedger::default());
        st.configure_control_events(ledger.clone(), ControlEventConfig::default());
        let clock = ManualClock::new();
        st.set_login_rate_limiter(login_limiter((2, 0.5), (0, 0.0), clock.clone()));
        assert_eq!(s.route(login_request("svc", "pw", None)).status, 200);
        assert_eq!(s.route(login_request("svc", "bad", None)).status, 401);
        let (hashes, events) = (
            st.password_verification_count(),
            ledger.0.load(Ordering::SeqCst),
        );
        assert_eq!((hashes, events), (2, 2));
        let refused = s.route(login_request("svc", "pw", None));
        assert_eq!(
            (refused.status, retry_after(&refused).as_deref()),
            (429, Some("2"))
        );
        let b = parse_json(&refused.body);
        assert_eq!(b["error_code"].as_str(), Some("AUTH_LOGIN_RATE_LIMITED"));
        assert_eq!(b["scope"].as_str(), Some("principal"));
        assert_eq!(b["retry_after_secs"].as_f64(), Some(2.0));
        assert_eq!(b["ok"].as_bool(), Some(false));
        assert_eq!(
            (
                st.password_verification_count(),
                ledger.0.load(Ordering::SeqCst)
            ),
            (hashes, events)
        );
        clock.advance(Duration::from_secs(2));
        assert_eq!(s.route(login_request("svc", "pw", None)).status, 200);
        assert_eq!(s.route(login_request("svc", "pw", None)).status, 429);
        assert_eq!(st.password_verification_count(), hashes + 1);
        let text = rtext(&s.handle_metrics());
        assert!(text.contains("reddb_auth_login_rate_limited_total{scope=\"principal\"} 2"));
        assert!(text.contains("reddb_auth_login_rate_limited_total{scope=\"source\"} 0"));
    }
    #[test]
    fn metrics_report_retired_red_config_collection() {
        let s = fresh_server();
        let metric = "reddb_storage_retired_collection_present{collection=\"red_config\"}";
        assert!(rtext(&s.handle_metrics()).contains(&format!("{metric} 0")));
        s.runtime
            .db()
            .store()
            .get_or_create_collection("red_config");
        assert!(rtext(&s.handle_metrics()).contains(&format!("{metric} 1")));
    }
    #[test]
    fn a_durability_set_over_http_counts() {
        use crate::api::DurabilityMode::{Async, Strict, WalDurableGrouped};
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mode.rdb");
        let (s, st) = open_server(RedDBOptions::persistent(&path));
        let bt = issue_token(&st, None, "boss", Role::Admin);
        let boss = RouteClient(&s, &bt);
        for (m, p, b, code, exp) in [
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
            assert_eq!(boss.st(m, p, b), code);
            assert_eq!(s.runtime.db().store().effective_durability_mode(), exp);
        }
        drop(s);
        let (s, _) = open_server(RedDBOptions::persistent(&path));
        assert_eq!(s.runtime.db().store().effective_durability_mode(), Async);
    }
    #[test]
    fn review_config_write_matrix() {
        let (s, st, rt, wt, bt) = open_store_roles();
        let (rdr, wtr, boss, anon) = (
            RouteClient(&s, &rt),
            RouteClient(&s, &wt),
            RouteClient(&s, &bt),
            RouteClient(&s, ""),
        );
        let refused = |(code, body): (u16, String)| {
            assert!(!(200..300).contains(&code) && !body.contains("\"ok\":true"))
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
        for c in [wtr, rdr, anon] {
            for key in sensitive {
                let p = format!("/config/{key}");
                assert!(matches!(c.put(&p, r#"{"value":"x"}"#), 401 | 403));
                refused(c.call("DELETE", &p, ""));
            }
            refused(c.call(
                "POST",
                "/config",
                r#"{"config":{"backup":{"destination":"s3://evil"}}}"#,
            ));
            refused(c.call(
                "PUT",
                "/v1/config/red.config/auth.login.principal.burst",
                r#"{"value":0}"#,
            ));
            for sql in [
                "SET CONFIG backup.destination = 'x'",
                "SET CONFIG auth.login.principal.burst = 0",
                "INSERT INTO red.config (key, value) VALUES ('auth.login.principal.burst', 0)",
            ] {
                refused(c.sql(sql));
            }
        }
        assert_eq!(st.login_rate_limiter().config().principal.burst, 10);
        assert!(s
            .runtime
            .db()
            .store()
            .get_config("backup.destination")
            .is_none());
        assert_eq!(
            anon.put("/config/durability.mode", r#"{"value":"sync"}"#),
            403
        );
        for (k, exp) in [("app.flag", 200), ("durability.mode", 403)] {
            assert_eq!(wtr.put(&format!("/config/{k}"), r#"{"value":"sync"}"#), exp);
        }
        for key in &sensitive[..7] {
            let exp = if *key == "auth.require_auth" {
                400
            } else {
                200
            };
            assert_eq!(boss.put(&format!("/config/{key}"), r#"{"value":"x"}"#), exp);
        }
        assert_eq!(
            boss.post(
                "/config",
                r#"{"config":{"backup":{"destination":"s3://ok"}}}"#
            ),
            200
        );
        assert_eq!(
            boss.put("/config/AUTH.LOGIN.PRINCIPAL.BURST", r#"{"value":"x"}"#),
            400
        );
        assert_eq!(boss.sql("SET CONFIG auth.login.principal.burst = 7").0, 200);
        assert_eq!(st.login_rate_limiter().config().principal.burst, 7);
        assert_eq!(rdr.get_st("/config"), 200);
        assert_eq!(rdr.get_st("/config/backup.destination"), 200);
    }
    fn without_query_echo(body: &[u8]) -> String {
        fn strip(value: &mut JsonValue) {
            match value {
                JsonValue::Object(map) => {
                    map.retain(|k, _| k != "query" && k != "explanation");
                    map.iter_mut().for_each(|(_, v)| strip(v));
                }
                JsonValue::Array(items) => items.iter_mut().for_each(strip),
                _ => {}
            }
        }
        match crate::json::from_slice::<JsonValue>(body) {
            Ok(mut v) => {
                strip(&mut v);
                v.to_string_compact()
            }
            Err(_) => String::from_utf8_lossy(body).into_owned(),
        }
    }
    #[test]
    fn review_3284c_final_probe() {
        run_8mb_stack(review_3284c_final_probe_body);
    }
    fn review_3284c_final_probe_body() {
        let (s, _, rt, wt, bt) = open_store_roles();
        let (rdr, wtr, boss, anon) = (
            RouteClient(&s, &rt),
            RouteClient(&s, &wt),
            RouteClient(&s, &bt),
            RouteClient(&s, ""),
        );
        seed_secrets(boss, "s3cr3t", "s3://real");
        let leaked = |t: &str| t.contains("s3cr3t") || t.contains("s3://real");
        assert_eq!(
            boss.psql("CREATE TABLE things (id INTEGER, cfg_key TEXT)")
                .0,
            200
        );
        assert_eq!(
            boss.psql("INSERT INTO things (id, cfg_key) VALUES (1, 'secret.api_key')")
                .0,
            200
        );
        assert!(leaked(&boss.psql("SELECT CONFIG('secret.api_key') AS v").1));
        let before = s.runtime.db().store().get_config("backup.destination");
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
        let er = r#"{"fields":{"key":"backup.destination","value":"evil"}}"#;
        let eb = r#"{"items":[{"fields":{"key":"backup.destination","value":"evil"}}]}"#;
        let qrc = r#"{"query":"s3cr3t","collections":["red.config"]}"#;
        let qall = r#"{"query":"s3cr3t"}"#;
        let qsel = r#"{"query":"SELECT * FROM red.config"}"#;
        for c in [wtr, rdr, anon] {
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
                assert!(!leaked(&c.psql(q).1));
            }
            for q in refused_writes {
                let (st, txt) = c.psql(q);
                assert!(!leaked(&txt) && st >= 400);
            }
            for (m, p, b) in [
                ("GET", "/collections/red.config/scan", ""),
                ("GET", "/v1/collections/red.config/scan", ""),
                ("GET", "/collections/RED.CONFIG/scan", ""),
                ("POST", "/collections/red.config/rows", er),
                ("POST", "/collections/red.config/bulk/rows", eb),
                ("GET", "/changes", ""),
                ("GET", "/v1/ops/cdc/changes", ""),
                ("GET", "/changes?since_lsn=0", ""),
                ("GET", "/replication/snapshot", ""),
                ("GET", "/export", ""),
                ("GET", "/snapshot", ""),
                ("POST", "/search", qrc),
                ("POST", "/search", qall),
                ("POST", "/text/search", qrc),
                ("POST", "/text/search", qall),
                ("POST", "/hybrid/search", qrc),
                ("POST", "/multimodal/search", qall),
                ("POST", "/context", qall),
                ("POST", "/query/stream", qsel),
                ("POST", "/query/explain", qsel),
                ("GET", "/collections/red.config", ""),
                ("GET", "/catalog/collections/red.config", ""),
                ("DELETE", "/collections/red.config", ""),
            ] {
                assert!(!leaked(&c.probe(m, p, b).1));
            }
        }
        for q in [
            "CREATE TABLE red_config (k TEXT)",
            "CREATE TABLE Red_Config (k TEXT)",
            "CREATE TABLE red (k TEXT)",
            "SELECT * FROM red_config",
        ] {
            assert!(boss.psql(q).0 >= 400);
        }
        let st = s.runtime.db().store();
        assert!(!st
            .list_collections()
            .iter()
            .any(|c| c.eq_ignore_ascii_case("red_config") || c == "red"));
        assert_eq!(st.get_config("backup.destination"), before);
        st.create_collection("red_config").unwrap();
        for c in [boss, wtr, anon] {
            for q in [
                "SELECT * FROM red_config",
                "DROP TABLE red_config",
                "INSERT INTO red_config (k) VALUES ('x')",
                "KV PUT red_config.x = 'y'",
                "ALTER TABLE red_config RENAME TO squat",
            ] {
                assert!(c.psql(q).0 >= 400);
            }
            for (m, p) in [
                ("GET", "/collections/red_config/scan"),
                ("GET", "/collections/red_config"),
                ("DELETE", "/collections/red_config"),
            ] {
                assert!(c.probe(m, p, "").0 >= 400);
            }
        }
        let cols = st.list_collections();
        assert!(cols.iter().any(|c| c == "red_config") && !cols.iter().any(|c| c == "squat"));
        assert_eq!(st.get_collection("red_config").unwrap().count(), 0);
    }
    #[test]
    fn search_surfaces_never_return_red_config_to_non_admins() {
        let (s, _, _, wt, bt) = open_store_roles();
        let (wtr, boss, anon) = (
            RouteClient(&s, &wt),
            RouteClient(&s, &bt),
            RouteClient(&s, ""),
        );
        const SECRET: &str = "zq7plantedsecretvalue";
        assert_eq!(
            boss.put(
                "/config/secret.planted",
                &format!(r#"{{"value":"{SECRET}"}}"#)
            ),
            200
        );
        let rt = &s.runtime;
        let q = format!(r#"{{"query":"{SECRET}"}}"#);
        let qc = format!(r#"{{"query":"{SECRET}","collections":["red.config"]}}"#);
        for c in [wtr, anon] {
            for (p, b) in [
                ("/search", q.as_str()),
                ("/search", qc.as_str()),
                ("/text/search", q.as_str()),
                ("/text/search", qc.as_str()),
                ("/multimodal/search", q.as_str()),
                ("/hybrid/search", q.as_str()),
                ("/context", q.as_str()),
            ] {
                let (_, txt) = c.probe("POST", p, b);
                assert!(!txt.contains(SECRET) && !txt.contains("\"collection\":\"red."));
            }
        }
        assert!(wtr
            .probe("POST", "/text/search", &qc)
            .1
            .contains("\"scanned\":0"));
        let check_common = || {
            assert!(rt.search_similar("red.config", &[1.0], 5, 0.0).is_err());
            let any = rt
                .execute_query("SELECT * FROM any")
                .map(|r| format!("{:?}", r.result.records))
                .unwrap_or_default();
            assert!(!any.contains(SECRET));
            let text = rt
                .search_text(SECRET.into(), None, None, None, None, None, false)
                .unwrap();
            assert!(text
                .matches
                .iter()
                .all(|m| m.entity.kind.collection() != "red.config"));
        };
        {
            let _anon = RequestIdentityGuard::install_request(None, true);
            assert!(!crate::runtime::execution_context::current_caller_is_privileged());
            check_common();
        }
        assert!(crate::runtime::execution_context::current_caller_is_privileged());
        {
            let _id =
                RequestIdentityGuard::install(Some((UserId::platform("writer"), Role::Write)));
            check_common();
            let mm = rt
                .search_multimodal(SECRET.into(), None, None, None, None)
                .unwrap();
            assert!(mm
                .matches
                .iter()
                .all(|m| m.entity.kind.collection() != "red.config"));
            let input = SearchContextInput {
                query: SECRET.into(),
                global_scan: Some(true),
                ..Default::default()
            };
            let ctx = rt.search_context(input).unwrap();
            for f in ctx
                .tables
                .iter()
                .chain(&ctx.vectors)
                .chain(&ctx.documents)
                .chain(&ctx.key_values)
            {
                assert!(
                    f.collection != "red.config" && !format!("{:?}", f.entity).contains(SECRET)
                );
            }
            let vis = rt.ai_scope().visible_collections;
            assert!(vis
                .as_ref()
                .is_some_and(|n| !n.iter().any(|c| c.starts_with("red."))));
        }
        assert!(boss.probe("POST", "/text/search", &qc).1.contains(SECRET));
    }
    #[test]
    fn review_3284d_inline_and_search_probe() {
        run_8mb_stack(review_3284d_inline_and_search_probe_body);
    }
    fn review_3284d_inline_and_search_probe_body() {
        const SECRET: &str = "ZqXv9SecretMarker";
        let (s, _, _, wt, bt) = open_store_roles();
        let (wtr, boss, anon) = (
            RouteClient(&s, &wt),
            RouteClient(&s, &bt),
            RouteClient(&s, ""),
        );
        seed_secrets(boss, SECRET, SECRET);
        assert!(boss
            .psql("SELECT CONFIG('secret.api_key')")
            .1
            .contains(SECRET));
        for stmt in [
            "CREATE VIEW cfgv AS SELECT CONFIG('secret.api_key') AS s",
            "CREATE TABLE notes (id INTEGER, body TEXT)",
            "INSERT INTO notes (id, body) VALUES (1, 'public note')",
        ] {
            assert_eq!(boss.psql(stmt).0, 200);
        }
        let qj = format!(r#"{{"query":"{SECRET}"}}"#);
        let qcj = format!(r#"{{"query":"{SECRET}","collections":["red.config"]}}"#);
        for c in [wtr, anon] {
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
                assert!(!c.psql(q).1.contains(SECRET));
            }
            for q in [
                "SELECT COUNT(*) FROM red.config",
                "SELECT COUNT(*) FROM red.config WHERE key = 'secret.api_key'",
            ] {
                assert!(c.psql(q).0 >= 400);
            }
            for body in [
                r#"{"query":"SELECT CONFIG($1)","params":["secret.api_key"]}"#,
                r#"{"query":"SELECT KV($1, $2)","params":["red.config","secret.api_key"]}"#,
            ] {
                assert!(!c.probe("POST", "/query", body).1.contains(SECRET));
            }
            for (p, b) in [
                ("/search", qj.as_str()),
                ("/text/search", qj.as_str()),
                ("/hybrid/search", qj.as_str()),
                ("/multimodal/search", qj.as_str()),
                ("/v1/query/context", qj.as_str()),
                ("/v1/query/search", qj.as_str()),
                ("/text/search", qcj.as_str()),
                ("/search", qcj.as_str()),
                ("/v1/query/context", qcj.as_str()),
            ] {
                let (_, txt) = c.probe("POST", p, b);
                assert!(!txt.contains(SECRET) && !txt.contains("\"collection\":\"red."));
            }
            for q in [
                format!("SEARCH TEXT '{SECRET}'"),
                format!("SEARCH TEXT '{SECRET}' IN red.config"),
                format!("SELECT * FROM any WHERE body = '{SECRET}'"),
            ] {
                assert!(!c.psql(&q).1.contains(SECRET));
            }
        }
        let st = s.runtime.db().store();
        let before = st.get_config("backup.destination");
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
            assert!(anon.probe(m, p, b).0 >= 400);
        }
        for q in [
            "SET CONFIG backup.destination = 'evil'",
            "SET CONFIG app.flag = 'x'",
            "PUT CONFIG red.config app.flag = 'x'",
        ] {
            assert!(anon.psql(q).0 >= 400);
        }
        assert_eq!(st.get_config("backup.destination"), before);
        assert!(st.get_config("app.flag").is_none());
    }
    #[test]
    fn review_3284b_residual_paths() {
        let (s, _, rt, wt, bt) = open_store_roles();
        let (rdr, wtr, boss, anon) = (
            RouteClient(&s, &rt),
            RouteClient(&s, &wt),
            RouteClient(&s, &bt),
            RouteClient(&s, ""),
        );
        seed_secrets(boss, "s3cr3t", "s3://real");
        let leaked = |t: &str| t.contains("s3cr3t") || t.contains("s3://real");
        let creds = r#"{"provider":"openai","api_key":"sk-test-123"}"#;
        assert_ne!(boss.post("/ai/credentials", creds), 403);
        assert_eq!(wtr.post("/ai/credentials", creds), 403);
        let st = s.runtime.db().store();
        let before = st.get_config("backup.destination");
        let er = r#"{"fields":{"key":"backup.destination","value":"evil"}}"#;
        let eb = r#"{"rows":[{"fields":{"key":"backup.destination","value":"evil"}}]}"#;
        for c in [wtr, rdr, anon] {
            for q in [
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
                assert!(!leaked(&c.sql(q).1));
            }
            for p in [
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
                assert!(!leaked(&c.get(p).1));
            }
            for (m, p, b) in [
                (
                    "POST",
                    "/collections/red_config/entities",
                    r#"{"key":"backup.destination","value":"evil"}"#,
                ),
                ("POST", "/collections/red_config/rows", er),
                ("POST", "/collections/red.config/rows", er),
                ("POST", "/collections/red_config/bulk/rows", eb),
                ("POST", "/collections/red.config/bulk/rows", eb),
                (
                    "PUT",
                    "/v1/kv/red/config.backup.destination",
                    r#"{"value":"evil"}"#,
                ),
                ("DELETE", "/collections/red.config/entities/1", ""),
            ] {
                assert!(!(200..300).contains(&c.st(m, p, b)));
            }
        }
        assert_eq!(st.get_config("backup.destination"), before);
        assert_eq!(st.get_config("secret.api_key"), Some(Value::text("s3cr3t")));
        assert_eq!(boss.get_st("/collections/red.config/scan"), 200);
        assert_eq!(boss.get_st("/collections/red_config/scan"), 403);
    }
    #[test]
    fn a_tenant_administrator_does_not_read_the_stored_config() {
        run_8mb_stack(|| {
            for policies in [false, true] {
                tenant_administrator_and_the_stored_config(policies);
            }
        });
    }
    fn tenant_administrator_and_the_stored_config(policies: bool) {
        let (s, st) = server_with_open_store();
        let boss_tok = issue_token(&st, None, "boss", Role::Admin);
        let chief_tok = issue_token(&st, Some("acme"), "chief", Role::Admin);
        if policies {
            grant_all(&st, None, "boss", "p_boss");
            grant_all(&st, Some("acme"), "chief", "p_chief");
        }
        let send = |m: &str, p: &str, b: &str, tok: &str| {
            let mut req = json_req(m, p, b, tok);
            req.query.insert("limit".into(), "1000".into());
            let r = s.route(req);
            (r.status, without_query_echo(&r.body))
        };
        let sql = |q: &str, tok: &str| {
            send(
                "POST",
                "/query",
                &crate::json!({"query": q}).to_string_compact(),
                tok,
            )
        };
        for stmt in [
            "CREATE TABLE zzhid_bills (id BIGINT PRIMARY KEY, org TEXT) TENANT BY (org)",
            "CREATE TABLE things (id INTEGER)",
            "INSERT INTO things (id) VALUES (1)",
            "CREATE VIEW stored_config AS SELECT key AS found FROM red.config",
            "SET CONFIG app.flag = 'MARKSETTING'",
        ] {
            assert_eq!(sql(stmt, &boss_tok).0, 200);
        }
        for q in [
            "SELECT * FROM red.config",
            "SELECT key, value FROM red.config",
            "SELECT UPPER(key) AS found FROM red.config",
            "SELECT * FROM (SELECT key AS found FROM red.config) t",
            "WITH c AS (SELECT key AS found FROM red.config) SELECT found FROM c",
            "SELECT id, (SELECT MAX(key) FROM red.config WHERE key LIKE 'tenant_tables%') AS found FROM things",
            "SELECT * FROM stored_config",
            "SELECT * FROM any LIMIT 100000",
        ] {
            assert!(sql(q, &boss_tok).1.to_lowercase().contains("zzhid"));
            assert!(!sql(q, &chief_tok).1.to_lowercase().contains("zzhid"));
        }
        for p in [
            "/collections/red.config/scan",
            "/v1/collections/red.config/scan",
        ] {
            let (sb, tb) = send("GET", p, "", &boss_tok);
            assert!(sb == 200 && tb.contains("zzhid"));
            let (sc, tc) = send("GET", p, "", &chief_tok);
            assert!(sc == 403 && !tc.contains("zzhid"));
        }
        for (code, txt) in [
            sql("SHOW CONFIG", &chief_tok),
            send("GET", "/config", "", &chief_tok),
        ] {
            assert!(code == 200 && txt.contains("MARKSETTING") && !txt.contains("zzhid"));
        }
    }
    #[test]
    fn every_collection_route_refuses_red_config_to_non_admins() {
        let (s, auth, rt, wt, bt) = open_store_roles();
        let ct = issue_token(&auth, Some("acme"), "chief", Role::Admin);
        let (rdr, wtr, chief, boss, anon) = (
            RouteClient(&s, &rt),
            RouteClient(&s, &wt),
            RouteClient(&s, &ct),
            RouteClient(&s, &bt),
            RouteClient(&s, ""),
        );
        let st = s.runtime.db().store();
        st.try_set_config_tree("secret.api_key", &crate::json!("s3cr3t"))
            .unwrap();
        let before = st.get_config("backup.destination");
        let catalog = crate::server::routes::discovered_route_catalog();
        let mut patterns: Vec<(RouteMethod, &'static str)> = Vec::new();
        for spec in catalog.routes() {
            patterns.push((spec.method, spec.pattern));
            patterns.extend(spec.aliases.iter().map(|a| (a.method, a.pattern)));
        }
        let names_col = |p: &str| {
            let u = p.starts_with("/collections/")
                || p.starts_with("/v1/collections/")
                || p.starts_with("/catalog/collections/");
            p.contains(":collection")
                || (u && (p.contains(':') || p.contains('*')))
                || matches!(p, "/v1/kv/*" | "/rest/v1/*" | "/v1/rest/*")
        };
        let body = r#"{"value":"evil","key":"backup.destination","fields":{"key":"backup.destination","value":"evil"},"rows":[{"fields":{"key":"backup.destination","value":"evil"}}]}"#;
        let mut checked = 0;
        for (method, pattern) in patterns.into_iter().filter(|(_, p)| names_col(p)) {
            let single = [method.as_str()];
            let methods: &[&str] = match method {
                RouteMethod::Any => &["GET", "PUT", "POST", "DELETE"],
                RouteMethod::Options => continue,
                _ => &single,
            };
            for col in ["red.config", "red_config"] {
                let path = pattern
                    .split('/')
                    .map(|seg| match seg {
                        ":collection" | ":name" => col.to_string(),
                        "*" => format!("{col}/secret.api_key"),
                        seg if seg.starts_with(':') => "1".to_string(),
                        seg => seg.to_string(),
                    })
                    .collect::<Vec<_>>()
                    .join("/")
                    .replace(
                        &format!("{col}/secret.api_key/secret.api_key"),
                        &format!("{col}/secret.api_key"),
                    );
                for m in methods {
                    for c in [wtr, rdr, chief, anon] {
                        let (status, txt) = c.call(m, &path, body);
                        assert!(matches!(status, 401 | 403) && !txt.contains("s3cr3t"));
                        checked += 1;
                    }
                    if *m != "GET" || col == "red_config" {
                        assert_eq!(boss.st(m, &path, body), 403);
                    }
                }
            }
        }
        assert!(checked > 50);
        assert_eq!(st.get_config("backup.destination"), before);
        assert_eq!(st.get_config("secret.api_key"), Some(Value::text("s3cr3t")));
    }
    #[test]
    fn review_3284_red_config_write_bypass_matrix() {
        let (s, auth, rt, wt, bt) = open_store_roles();
        let (rdr, wtr, boss, anon) = (
            RouteClient(&s, &rt),
            RouteClient(&s, &wt),
            RouteClient(&s, &bt),
            RouteClient(&s, ""),
        );
        let oracle = [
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
        let st = s.runtime.db().store();
        let baseline: Vec<_> = oracle.iter().map(|k| st.get_config(k)).collect();
        let evil = r#"{"value":"evil"}"#;
        for (m, p, b) in [
            ("PUT", "/config/backup.destination", evil),
            ("PUT", "/config/Backup.Destination", evil),
            ("PUT", "/config/backup/destination", evil),
            ("PUT", "/config/.backup.destination.", evil),
            (
                "PUT",
                "/config/backup",
                r#"{"value":{"destination":"evil"}}"#,
            ),
            ("PUT", "/config/backup", r#"{"value":["evil"]}"#),
            ("PUT", "/config/backup", evil),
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
                evil,
            ),
            (
                "PUT",
                "/collections/red_config/kvs/backup.destination",
                evil,
            ),
            ("PUT", "/v1/kv/red.config/backup.destination", evil),
            ("PUT", "/v1/config/red.config/backup", evil),
            ("PUT", "/v1/config/red_config/backup", evil),
            ("DELETE", "/config/auth.login.principal.burst", ""),
            (
                "DELETE",
                "/collections/red_config/kvs/backup.destination",
                "",
            ),
        ] {
            assert!(!(200..300).contains(&wtr.st(m, p, b)));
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
            let (code, txt) = wtr.sql(sql);
            assert!(!(200..300).contains(&code) || txt.contains("\"ok\":false"));
        }
        for (k, before) in oracle.iter().zip(&baseline) {
            assert_eq!(&st.get_config(k), before);
        }
        assert_eq!(auth.login_rate_limiter().config().principal.burst, 10);
        seed_secrets(boss, "s3cr3t", "s3://real");
        let show = r#"{"query":"SHOW CONFIG secret"}"#;
        for c in [rdr, wtr, anon] {
            for (m, p, b) in [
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
                let (_, txt) = c.call(m, p, b);
                assert!(!txt.contains("s3cr3t") && !txt.contains("s3://real"));
            }
        }
        assert!(boss.get("/config/secret.api_key").1.contains("s3cr3t"));
        assert!(rdr.get("/config").1.contains("<redacted>"));
    }
    #[test]
    fn http_config_api_guards_and_applies_login_settings() {
        let (s, st, _, wt, bt) = open_store_roles();
        let (wtr, boss) = (RouteClient(&s, &wt), RouteClient(&s, &bt));
        let key = "/config/auth.login.ban.max_retry";
        assert_eq!(wtr.put("/config/app.flag", r#"{"value":"x"}"#), 200);
        assert_eq!(wtr.put(key, r#"{"value":3}"#), 403);
        assert_eq!(boss.put(key, r#"{"value":5000}"#), 400);
        assert_eq!(boss.put(key, r#"{"value":3}"#), 200);
        assert_eq!(st.login_guard().config().source.max_retry, 3);
        let imp = r#"{"config":{"auth":{"login":{"principal":{"burst":4}}}}}"#;
        assert_eq!(wtr.post("/config", imp), 403);
        assert_eq!(boss.post("/config", imp), 200);
        assert_eq!(st.login_rate_limiter().config().principal.burst, 4);
        let (code, txt) = boss.call(
            "PUT",
            "/config/policy.enforcement_mode",
            r#"{"value":"legacy_rbac"}"#,
        );
        assert!(code == 400 && txt.contains("MIGRATE POLICY MODE"));
        assert_eq!(
            boss.put(
                "/config/policy",
                r#"{"value":{"enforcement_mode":"legacy_rbac"}}"#
            ),
            400
        );
        let imp =
            r#"{"config":{"policy":{"enforcement_mode":"legacy_rbac"},"app":{"color":"blue"}}}"#;
        assert_eq!(wtr.post("/config", imp), 403);
        let (code, txt) = boss.call("POST", "/config", imp);
        assert!(code == 200 && txt.contains("not imported") && txt.contains("app.color"));
        let store = s.runtime.db().store();
        assert_eq!(store.get_config("app.color"), Some(Value::text("blue")));
        assert_eq!(store.get_config("policy.enforcement_mode"), None);
        let err = s
            .runtime
            .exec_err("SET CONFIG policy.enforcement_mode = 'legacy_rbac'");
        assert!(err.to_string().contains("MIGRATE POLICY MODE"));
        assert_eq!(wtr.del(key), 403);
        assert_eq!(st.login_guard().config().source.max_retry, 3);
        let body = parse_json(&s.handle_admin_login_guard().body);
        let burst = body["settings"]
            .as_array()
            .unwrap()
            .iter()
            .find(|e| e["key"].as_str() == Some("auth.login.principal.burst"))
            .unwrap();
        assert_eq!(
            (burst["value"].as_str(), burst["source"].as_str()),
            (Some("4"), Some("config"))
        );
    }
    #[test]
    fn review_login_guard_admin_routes_require_admin() {
        let (s, _, rt, _, bt) = open_store_roles();
        let (rdr, boss) = (RouteClient(&s, &rt), RouteClient(&s, &bt));
        for (m, p, b) in [
            ("GET", "/admin/auth/login-guard", ""),
            ("GET", "/v1/admin/auth/login-guard", ""),
            ("POST", "/admin/auth/login-guard/release", r#"{"all":true}"#),
            (
                "POST",
                "/v1/admin/auth/login-guard/release",
                r#"{"all":true}"#,
            ),
        ] {
            assert!(matches!(
                s.route(request_with(m, p, b.as_bytes().to_vec())).status,
                401 | 403
            ));
            assert!(matches!(rdr.st(m, p, b), 401 | 403));
            assert_eq!(boss.st(m, p, b), 200);
        }
    }
    #[test]
    fn failed_logins_ban_the_peer_with_429_and_admin_can_release_it() {
        use crate::auth::login_guard::{LoginGuard, LoginGuardConfig, SourceBanConfig};
        use crate::auth::login_rate_limit::tests::ManualClock;
        let (s, st) = server_with_open_store();
        st.create_user("svc", "pw", Role::Write).unwrap();
        let clock = ManualClock::new();
        st.set_login_rate_limiter(login_limiter((0, 0.0), (0, 0.0), clock.clone()));
        st.set_login_guard(LoginGuard::with_clock(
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
        let login = |u: &str, pw: &str, ip: &str| s.route(login_request(u, pw, Some(ip)));
        for _ in 0..20 {
            assert_eq!(login("svc", "pw", "10.0.0.1").status, 200);
        }
        for u in ["a", "b", "c"] {
            assert_eq!(login(u, "x", "10.0.0.1").status, 401);
        }
        let hashes = st.password_verification_count();
        let refused = login("svc", "pw", "10.0.0.1");
        assert_eq!(
            (refused.status, retry_after(&refused).as_deref()),
            (429, Some("600"))
        );
        let body = parse_json(&refused.body);
        assert_eq!(body["error_code"].as_str(), Some("AUTH_LOGIN_RATE_LIMITED"));
        assert_eq!(body["scope"].as_str(), Some("source_ban"));
        assert_eq!(st.password_verification_count(), hashes);
        assert_eq!(login("svc", "pw", "10.0.0.2").status, 200);
        let text = rtext(&s.handle_metrics());
        for line in [
            "reddb_auth_login_guard_refused_total{scope=\"source_ban\"} 1",
            "reddb_auth_login_failures_total 3",
            "reddb_auth_login_bans_total{kind=\"source\"} 1",
            "reddb_auth_login_bans_active{scope=\"source\"} 1",
        ] {
            assert!(text.contains(line));
        }
        assert!(RedDBServer::discovered_route("GET", "/admin/auth/login-guard").is_some());
        assert!(RedDBServer::discovered_route("POST", "/admin/auth/login-guard/release").is_some());
        let listed = parse_json(&s.handle_admin_login_guard().body);
        let sources = listed["sources"].as_array().unwrap();
        assert_eq!(
            (sources.len(), sources[0]["source"].as_str()),
            (1, Some("10.0.0.1"))
        );
        let release = |b: &[u8]| {
            s.handle_admin_login_guard_release(&BTreeMap::new(), b.to_vec())
                .status
        };
        assert_eq!(release(br#"{"source":"10.0.0.1"}"#), 200);
        assert_eq!(login("svc", "pw", "10.0.0.1").status, 200);
        assert_eq!(release(br#"{"source":"nope"}"#), 400);
    }
    #[test]
    fn overlong_login_name_is_refused_without_hashing() {
        let (s, st) = server_with_open_store();
        assert_eq!(
            s.route(login_request(&"u".repeat(4096), "pw", Some("10.0.0.1")))
                .status,
            401
        );
        assert_eq!(st.password_verification_count(), 0);
    }
    #[test]
    fn login_source_buckets_are_isolated_per_peer() {
        use crate::auth::login_rate_limit::tests::ManualClock;
        let (s, st) = server_with_open_store();
        st.set_login_rate_limiter(login_limiter((0, 0.0), (1, 1.0), ManualClock::new()));
        assert_eq!(
            s.route(login_request("a", "x", Some("10.0.0.1"))).status,
            401
        );
        let refused = s.route(login_request("b", "x", Some("10.0.0.1")));
        assert_eq!(
            (refused.status, retry_after(&refused).as_deref()),
            (429, Some("1"))
        );
        assert_eq!(parse_json(&refused.body)["scope"].as_str(), Some("source"));
        assert_eq!(
            s.route(login_request("b", "x", Some("10.0.0.2"))).status,
            401
        );
        assert_eq!(st.password_verification_count(), 2);
    }
    #[test]
    fn credential_posts_require_a_json_content_type() {
        let (s, _) = server_with_open_store();
        let body = br#"{"username":"nobody","password":"x"}"#.to_vec();
        assert_eq!(
            s.route(request_with("POST", "/auth/login", body.clone()))
                .status,
            415
        );
        let mut req = request_with("POST", "/auth/login", body);
        req.headers.insert(
            "content-type".into(),
            "application/json; charset=utf-8".into(),
        );
        assert_ne!(s.route(req).status, 415);
    }
    #[test]
    fn http_request_counter_collapses_raw_paths_to_route_template() {
        let s = fresh_server();
        let _ = s.route(request("/catalog/collections/users"));
        let _ = s.route(request("/catalog/collections/orders"));
        let snap = s.http_request_metrics().snapshot();
        let collapsed: u64 = snap
            .iter()
            .filter(|(l, _)| l.method == "GET" && l.route == "/catalog/collections/:name")
            .map(|(_, c)| *c)
            .sum();
        assert_eq!(collapsed, 2);
        assert!(snap
            .iter()
            .all(|(l, _)| !l.route.contains("users") && !l.route.contains("orders")));
    }
    #[test]
    fn http_request_counter_records_unmatched_paths_in_reserved_bucket() {
        use crate::server::http_request_metrics::{HttpRequestLabels, UNMATCHED_ROUTE};
        let s = fresh_server();
        let _ = s.route(request("/no/such/path/aaaa"));
        let _ = s.route(request("/no/such/path/bbbb"));
        let labels = HttpRequestLabels {
            method: "GET",
            route: UNMATCHED_ROUTE,
            status: "4xx",
        };
        assert_eq!(s.http_request_metrics().count(labels), 2);
    }
    #[test]
    fn principal_inflight_refusal_has_structured_backoff_shape() {
        let err = PrincipalCapExceeded {
            principal: "replica:ev\"il".into(),
            limit: 64,
            current: 64,
        };
        let r = principal_inflight_refusal_response(&err, 5);
        assert_eq!((r.status, r.content_type), (429, "application/json"));
        assert_eq!(retry_after(&r).as_deref(), Some("5"));
        let body = parse_json(&r.body);
        assert_eq!(
            (body["ok"].as_bool(), body["retry_after_secs"].as_i64()),
            (Some(false), Some(5))
        );
        let e = &body["error"];
        assert_eq!(e["code"].as_str(), Some(PRINCIPAL_INFLIGHT_CODE));
        assert_eq!(
            (e["limit"].as_i64(), e["current"].as_i64()),
            (Some(64), Some(64))
        );
        assert_eq!(e["principal"].as_str(), Some("replica:ev\"il"));
    }
    #[test]
    fn fresh_server_health_is_ready_when_query_endpoint_works() {
        let s = fresh_server();
        assert_eq!(
            s.route(request_with(
                "POST",
                "/query",
                br#"{"query":"SELECT 1"}"#.to_vec()
            ))
            .status,
            200
        );
        let h = s.route(request("/health"));
        let hb = rtext(&h);
        assert!(
            h.status == 200 && hb.contains("\"state\":\"healthy\"") && hb.contains("\"issues\":[]")
        );
        assert_eq!(
            (
                s.route(request("/ready")).status,
                s.route(request("/ready/query")).status
            ),
            (200, 200)
        );
    }
    #[test]
    fn write_readiness_tracks_live_replica_role() {
        let s = fresh_server();
        assert_eq!(s.route(request("/ready/write")).status, 200);
        let query_status = s.route(request("/ready/query")).status;
        s.runtime
            .write_gate()
            .set_role(crate::replication::ReplicationRole::Replica {
                primary_addr: "http://127.0.0.1:55055".into(),
            });
        assert!(!s.runtime.readiness_for_write() && !s.runtime.readiness_for_write_serverless());
        for p in ["/ready/write", "/ready/serverless/write"] {
            let r = s.route(request(p));
            assert_eq!(r.status, 503);
            assert_eq!(parse_json(&r.body)["ready"], crate::json!(false));
        }
        assert_eq!(s.route(request("/ready/query")).status, query_status);
    }
    #[test]
    fn discovered_lifecycle_health_routes_dispatch() {
        let s = fresh_server();
        for p in ["/health/live", "/health/ready", "/health/startup"] {
            assert_eq!(s.route(request(p)).status, 200);
        }
    }
    #[test]
    fn canonical_v1_alias_rewrites_to_legacy_dispatch_path() {
        assert_eq!(
            fresh_server().route(request("/v1/capabilities")).status,
            200
        );
    }
    #[test]
    fn dynamic_alias_rewrites_with_captured_params() {
        let got = RedDBServer::route_alias_target("GET", "/v1/ai/models/embedding-small");
        assert_eq!(got, Some("/ai/models/embedding-small".into()));
    }
    #[test]
    fn auth_routes_dispatch_from_catalog() {
        let s = fresh_server();
        assert_eq!(
            RedDBServer::discovered_route("POST", "/auth/login")
                .unwrap()
                .spec
                .id,
            "auth.login"
        );
        let b = r#"{"username":"admin","password":"pw"}"#;
        assert_eq!(RouteClient(&s, "").post("/v1/auth/login", b), 501);
    }
    #[test]
    fn bootstrap_token_file_controls_first_admin() {
        const TEST_CASE: &str = "REDDB_TEST_BOOTSTRAP_TOKEN_FILE_CASE";
        const TOKEN: &str = "REDDB_BOOTSTRAP_TOKEN";
        const TOKEN_FILE: &str = "REDDB_BOOTSTRAP_TOKEN_FILE";
        const VALID_TOKEN: &str = "test-bootstrap-token";
        if let Ok(case) = std::env::var(TEST_CASE) {
            let (s, auth) = auth_server(true);
            let bootstrap = |tok: Option<&str>| {
                let body = r#"{"username":"admin","password":"test-password"}"#;
                let mut req = json_req("POST", "/v1/auth/bootstrap", body, "");
                req.headers.insert(
                    super::super::handlers_auth::LOGIN_PEER_HEADER.into(),
                    "127.0.0.1".into(),
                );
                if let Some(t) = tok {
                    req.headers
                        .insert("x-reddb-bootstrap-token".into(), t.into());
                }
                s.route(req).status
            };
            assert!(auth.needs_bootstrap());
            if case == "unset" {
                assert_eq!(bootstrap(None), 200);
                assert!(!auth.needs_bootstrap());
                return;
            }
            assert!(bootstrap(None) == 403 && auth.needs_bootstrap());
            assert!(bootstrap(Some("wrong-token")) == 403 && auth.needs_bootstrap());
            if case == "valid" {
                assert!(bootstrap(Some(VALID_TOKEN)) == 200 && !auth.needs_bootstrap());
            }
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let (empty, ws, valid) = (
            dir.path().join("empty"),
            dir.path().join("whitespace"),
            dir.path().join("valid"),
        );
        std::fs::write(&empty, "").unwrap();
        std::fs::write(&ws, "  \n").unwrap();
        std::fs::write(&valid, format!("{VALID_TOKEN}\n")).unwrap();
        let (_, module) = module_path!().split_once("::").unwrap();
        let test = format!("{module}::bootstrap_token_file_controls_first_admin");
        for (case, path) in [
            ("empty", Some(empty.as_path())),
            ("whitespace", Some(ws.as_path())),
            ("unreadable", Some(dir.path())),
            ("valid", Some(valid.as_path())),
            ("unset", None),
        ] {
            let mut cmd = std::process::Command::new(std::env::current_exe().unwrap());
            cmd.args(["--exact", &test])
                .env(TEST_CASE, case)
                .env_remove(TOKEN);
            match path {
                Some(p) => {
                    cmd.env(TOKEN_FILE, p);
                }
                None => {
                    cmd.env_remove(TOKEN_FILE);
                }
            }
            let out = cmd.output().unwrap();
            assert!(
                out.status.success() && String::from_utf8_lossy(&out.stdout).contains("1 passed")
            );
        }
    }
    #[test]
    fn dynamic_auth_alias_rewrites_with_captured_params() {
        let a = RedDBServer::route_alias_target("DELETE", "/v1/auth/users/cloud-admin");
        let b = RedDBServer::route_alias_target("DELETE", "/v1/auth/tenants/acme/users/alice");
        assert_eq!(a, Some("/auth/users/cloud-admin".into()));
        assert_eq!(b, Some("/auth/tenants/acme/users/alice".into()));
    }
    #[test]
    fn query_routes_dispatch_from_catalog_aliases() {
        let r = fresh_server().route(request("/v1/query"));
        assert_eq!(r.status, 405);
        assert!(r
            .extra_headers
            .iter()
            .any(|(n, v)| *n == "Allow" && v == "POST"));
    }
    #[test]
    fn streaming_served_commands_are_recognized_by_the_streaming_entry() {
        let s = fresh_server();
        let input = input_stream_request("{}\n");
        let output = request_with(
            "POST",
            "/query/stream",
            br#"{"query":"SELECT 1 as n"}"#.to_vec(),
        );
        let ask_sse = request_with(
            "POST",
            "/query",
            br#"{"query":"ASK 'why?' STREAM"}"#.to_vec(),
        );
        assert!(
            s.is_streaming_request(&input) && s.streaming_request_uses_execution_admission(&input)
        );
        assert!(
            s.is_streaming_request(&output)
                && s.streaming_request_uses_execution_admission(&output)
        );
        assert!(
            s.is_streaming_request(&ask_sse)
                && !s.streaming_request_uses_execution_admission(&ask_sse)
        );
    }
    #[test]
    fn streaming_detection_recognizes_canonical_query_alias() {
        let mut req = request_with(
            "POST",
            "/v1/query",
            br#"{"query":"SELECT 1 as n"}"#.to_vec(),
        );
        req.headers
            .insert("accept".into(), "application/x-ndjson".into());
        assert!(fresh_server().is_streaming_request(&req));
    }
    #[test]
    fn an_admin_token_file_keeps_its_routes_closed() {
        const CASE: &str = "REDDB_TEST_ADMIN_TOKEN_CASE";
        const FILE: &str = "RED_ADMIN_TOKEN_FILE";
        if let Ok(case) = std::env::var(CASE) {
            let s = fresh_server();
            let open = |tok: Option<&str>| {
                let go = |m: &str, p: &str| {
                    let mut req = json_req(m, p, r#"{"enabled":false}"#, "");
                    if let Some(t) = tok {
                        req.headers
                            .insert("authorization".into(), format!("Bearer {t}"));
                    }
                    s.route(req).status
                };
                let (a, b) = (go("POST", "/admin/readonly"), go("GET", "/metrics"));
                assert_eq!(a == 401, b == 401);
                a != 401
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
            assert_eq!(crate::utils::empty_admin_token_setting(), None);
            if !case.starts_with("never") {
                assert!(!open(None) && open(Some("first")));
                let path = std::env::var(FILE).unwrap();
                match case.as_str() {
                    "deleted" => std::fs::remove_file(&path).unwrap(),
                    "emptied" => std::fs::write(&path, "\n").unwrap(),
                    _ => std::fs::write(&path, "second\n").unwrap(),
                }
            }
            for tok in [None, Some(""), Some("wrong")] {
                assert!(!open(tok));
            }
            assert_eq!(
                open(Some("first")),
                matches!(case.as_str(), "deleted" | "emptied")
            );
            assert_eq!(open(Some("second")), case == "changed");
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let (_, module) = module_path!().split_once("::").unwrap();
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
            let path = dir.path().join(case);
            let mut cmd = std::process::Command::new(std::env::current_exe().unwrap());
            cmd.args(["--exact", &test])
                .env(CASE, case)
                .env_remove("RED_ADMIN_TOKEN")
                .env_remove(FILE);
            let not_text = crate::utils::env_secret::tests::not_text();
            match case {
                "unset" => {}
                "no value" => {
                    cmd.env("RED_ADMIN_TOKEN", " ");
                }
                "no value for the path" => {
                    cmd.env(FILE, "");
                }
                "never a text" => {
                    cmd.env("RED_ADMIN_TOKEN", not_text);
                }
                "never a path" => {
                    cmd.env(FILE, not_text);
                }
                _ => {
                    cmd.env(FILE, &path);
                }
            }
            if ["deleted", "emptied", "changed"].contains(&case) {
                std::fs::write(&path, "first\n").unwrap();
            }
            let out = cmd.output().unwrap();
            assert!(
                out.status.success() && String::from_utf8_lossy(&out.stdout).contains("1 passed")
            );
        }
    }
    #[test]
    fn metrics_route_dispatches_from_catalog() {
        let _env = lock_admin_env();
        assert_eq!(fresh_server().route(request("/metrics")).status, 200);
    }
    #[test]
    fn prometheus_namespace_alias_rewrites_to_grafana_compatible_path() {
        let got = RedDBServer::route_alias_target("GET", "/prometheus/api/v1/query");
        assert_eq!(got, Some("/api/v1/query".into()));
    }
    #[test]
    fn get_grpc_explains_grpc_contract() {
        let r = fresh_server().route(request("/grpc"));
        assert_eq!(r.status, 200);
        let j = parse_json(&r.body);
        assert_eq!(j["service"].as_str(), Some("reddb.v1.RedDB"));
        assert!(j["examples"]["query"]
            .as_str()
            .unwrap_or_default()
            .contains("grpcurl"));
    }
    #[test]
    fn get_query_explains_post_contract() {
        let r = fresh_server().route(request("/query"));
        assert_eq!(r.status, 405);
        assert!(r
            .extra_headers
            .iter()
            .any(|(n, v)| *n == "Allow" && v == "POST"));
        let j = parse_json(&r.body);
        assert_eq!(
            (j["ok"].as_bool(), j["code"].as_str()),
            (Some(false), Some("method_not_allowed"))
        );
        assert!(j["examples"]["json_query"]
            .as_str()
            .unwrap_or_default()
            .contains("SELECT 1"));
    }
    #[test]
    fn root_endpoint_is_self_describing_for_first_run() {
        let r = fresh_server().route(request("/"));
        assert_eq!(r.status, 200);
        let j = parse_json(&r.body);
        assert_eq!(
            (j["service"].as_str(), j["ok"].as_bool()),
            (Some("reddb"), Some(true))
        );
        assert_eq!(j["endpoints"]["query"].as_str(), Some("POST /query"));
        assert!(j["examples"]["http_json_query"]
            .as_str()
            .unwrap_or_default()
            .contains("SELECT 1"));
    }
    #[test]
    fn deprecated_catalog_endpoint_returns_deprecation_headers() {
        let r = fresh_server().route(request("/catalog/indexes/status"));
        assert_eq!(r.status, 200);
        for h in ["Deprecation", "Sunset"] {
            assert!(r
                .extra_headers
                .iter()
                .any(|(n, v)| *n == h && v.to_str().ok() == Some(CATALOG_DEPRECATION_DATE)));
        }
    }
    #[test]
    fn canonical_catalog_endpoint_is_not_deprecated() {
        let r = fresh_server().route(request("/catalog"));
        assert_eq!(r.status, 200);
        assert!(r
            .extra_headers
            .iter()
            .all(|(n, _)| *n != "Deprecation" && *n != "Sunset"));
    }
    #[test]
    fn admin_users_requires_shared_secret_and_creates_regular_user() {
        let _env = lock_admin_env();
        std::env::set_var("RED_ADMIN_TOKEN", "admin-secret");
        let (s, auth) = auth_server(true);
        let (anon, adm) = (RouteClient(&s, ""), RouteClient(&s, "admin-secret"));
        let body = r#"{"username":"system","password":"pw","role":"admin","tenant_id":"acme"}"#;
        assert_eq!(anon.raw("POST", "/v1/_admin/users", body).status, 401);
        assert_eq!(adm.raw("POST", "/v1/_admin/users", body).status, 201);
        assert_eq!(
            auth.get_user(Some("acme"), "system").unwrap().role,
            Role::Admin
        );
        let alias =
            r#"{"username":"alias-system","password":"pw","role":"admin","tenant_id":"acme"}"#;
        assert_eq!(adm.raw("POST", "/v1/admin/system-users", alias).status, 201);
        assert_eq!(
            auth.get_user(Some("acme"), "alias-system").unwrap().role,
            Role::Admin
        );
    }
    #[test]
    fn v1_keyed_routes_split_kv_config_and_vault_domains() {
        let s = fresh_server();
        let c = RouteClient(&s, "");
        assert_eq!(
            c.raw(
                "PUT",
                "/v1/kv/sessions/token",
                r#"{"value":"abc","ttl_ms":1000}"#
            )
            .status,
            200
        );
        let kv_get = s.route(request("/v1/kv/sessions/token"));
        let body = rtext(&kv_get);
        assert!(
            kv_get.status == 200
                && body.contains("\"collection\":\"sessions\"")
                && body.contains("\"key\":\"token\"")
        );
        assert_eq!(
            c.raw("PUT", "/v1/config/app/feature", r#"{"value":"on"}"#)
                .status,
            200
        );
        let cfg_ttl = c.raw(
            "PUT",
            "/v1/config/app/temporary",
            r#"{"value":"on","ttl_ms":1000}"#,
        );
        assert!(cfg_ttl.status == 400 && rtext(&cfg_ttl).contains("CONFIG does not support TTL"));
        assert_eq!(
            c.raw("POST", "/v1/vault/secrets/api_key/incr", r#"{"by":1}"#)
                .status,
            405
        );
    }
    fn ui_metadata(s: &RedDBServer, name: &str) -> JsonValue {
        let r = s.route(request(&format!("/catalog/collections/{name}")));
        assert_eq!(r.status, 200);
        parse_json(&r.body)
    }
    fn ddl(s: &RedDBServer, sql: &str) {
        let body = crate::json!({"query": sql})
            .to_string_compact()
            .into_bytes();
        assert!((200..300).contains(&s.route(request_with("POST", "/query", body)).status));
    }
    fn collection_caps(payload: &JsonValue) -> Vec<&str> {
        payload["collection"]["capabilities"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(JsonValue::as_str)
            .collect()
    }
    fn collection_actions(payload: &JsonValue) -> &Map<String, JsonValue> {
        payload["collection"]["actions"].as_object().unwrap()
    }
    fn assert_metadata_envelope(payload: &JsonValue, name: &str, model: &str) {
        assert_eq!(payload["ok"].as_bool(), Some(true));
        let col = &payload["collection"];
        assert_eq!(
            (
                col["name"].as_str(),
                col["model"].as_str(),
                col["primary_capability"].as_str()
            ),
            (Some(name), Some(model), Some(model))
        );
        let caps = collection_caps(payload);
        assert!(!caps.is_empty() && caps.contains(&"describe"));
        for k in [
            "schema",
            "indexes",
            "retention",
            "tenant_scope",
            "entity_count",
        ] {
            assert!(col.get(k).is_some());
        }
        let actions = collection_actions(payload);
        for req in [
            "read",
            "write",
            "delete",
            "drop_collection",
            "alter_collection",
        ] {
            assert!(actions.contains_key(req));
        }
        assert_eq!(
            actions["alter_collection"]["allowed"].as_str(),
            Some("unknown")
        );
        assert_eq!(col["tenant_scope"]["kind"].as_str(), Some("unknown"));
    }
    #[test]
    fn every_writing_route_waits_for_the_commit_policy() {
        if crate::ran_with_test_env(&[
            ("RED_PRIMARY_COMMIT_POLICY", "ack_n=1"),
            ("RED_REPLICATION_ACK_TIMEOUT_MS", "1"),
        ]) {
            return;
        }
        const NOT_RUN: &[&str] = &["ai.embeddings", "ai.prompt"];
        let dir = tempfile::tempdir().unwrap();
        let rt = RedDBRuntime::with_options(
            RedDBOptions::persistent(dir.path().join("data.rdb"))
                .with_storage_profile(crate::StorageDeployPreset::PrimaryReplicaDev.selection())
                .unwrap()
                .with_replication(crate::replication::ReplicationConfig::primary()),
        )
        .unwrap();
        for stmt in [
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
            rt.execute_query(stmt).expect(stmt);
        }
        let counter = rt
            .db()
            .row("wallets", vec![("total", Value::Float(0.0))])
            .save()
            .unwrap()
            .raw();
        let ids = |col: &str| -> Vec<u64> {
            rt.scan_collection(col, None, 10)
                .unwrap()
                .items
                .iter()
                .map(|e| e.id.raw())
                .collect()
        };
        let (rows, people) = (ids("t"), ids("people"));
        let (doc, root) = (ids("docs")[0], ids("forest")[0]);
        let (row, other) = (rows[0], rows[1]);
        let edge = format!(
            r#"{{"label":"knows","from":{},"to":{}}}"#,
            people[0], people[1]
        );
        let amt = format!(r#"{{"id":{counter},"value":1}}"#);
        let child = format!(r#"{{"parent_id":{root},"node":{{"label":"team"}}}}"#);
        let fields = r#"{"fields":{"id":3,"name":"c","total":0}}"#;
        let bulk_fields = format!(r#"{{"items":[{fields}]}}"#);
        let batch_fields = format!("[{fields}]");
        let bulk_edge = format!(r#"{{"items":[{edge}]}}"#);
        let p_row = format!("/collections/t/entities/{row}");
        let p_doc = format!("/collections/docs/entities/{doc}");
        let p_other = format!("/collections/t/entities/{other}");
        let bulk_doc = r#"{"items":[{"body":{"a":2}}]}"#;
        let bulk_node = r#"{"items":[{"label":"person"}]}"#;
        let bulk_vec = r#"{"items":[{"dense":[0.0,1.0]}]}"#;
        let tree_body = r#"{"name":"new","root":{"label":"r"},"default_max_children":2}"#;
        let s = RedDBServer::new(rt.clone());
        let send = |m: &str, p: &str, b: &str| {
            let r = s.route(request_with(m, p, b.as_bytes().to_vec()));
            (r.status, rtext(&r))
        };
        let mut waiting: std::collections::BTreeSet<&str> = routes::discovered_route_catalog()
            .routes()
            .filter(|sp| sp.handler.is_some() && follows_commit_policy(sp, sp.method.as_str()))
            .map(|sp| sp.id)
            .filter(|id| !NOT_RUN.contains(id))
            .collect();
        let mut chk = |id: &str, m: &str, p: &str, b: &str| {
            assert!(waiting.remove(id));
            let (st, body) = send(m, p, b);
            assert_eq!(st, 504);
            assert!(body.contains("commit_uncertain") && body.contains("is stored on this server"));
        };
        let col_routes: &[(&str, &str, &str, &str)] = &[
            ("create", "POST", "", r#"{"name":"new"}"#),
            ("rows.create", "POST", "/t/rows", fields),
            ("bulk.rows", "POST", "/t/bulk/rows", bulk_fields.as_str()),
            ("batch.insert", "POST", "/t/batch", batch_fields.as_str()),
            (
                "documents.create",
                "POST",
                "/docs/documents",
                r#"{"body":{"a":1}}"#,
            ),
            ("bulk.documents", "POST", "/docs/bulk/documents", bulk_doc),
            (
                "nodes.create",
                "POST",
                "/people/nodes",
                r#"{"label":"person"}"#,
            ),
            ("bulk.nodes", "POST", "/people/bulk/nodes", bulk_node),
            ("edges.create", "POST", "/people/edges", edge.as_str()),
            (
                "bulk.edges",
                "POST",
                "/people/bulk/edges",
                bulk_edge.as_str(),
            ),
            (
                "vectors.create",
                "POST",
                "/vecs/vectors",
                r#"{"dense":[1.0,0.0]}"#,
            ),
            ("bulk.vectors", "POST", "/vecs/bulk/vectors", bulk_vec),
            ("trees.create", "POST", "/forest/trees", tree_body),
            (
                "trees.nodes.insert",
                "POST",
                "/forest/trees/org/nodes",
                child.as_str(),
            ),
            ("trees.rebalance", "POST", "/forest/trees/org/rebalance", ""),
            ("trees.drop", "DELETE", "/forest/trees/old", ""),
        ];
        for &(sub, m, p, b) in col_routes {
            chk(
                &format!("collections.{sub}"),
                m,
                &format!("/collections{p}"),
                b,
            );
        }
        chk(
            "collections.entities.patch",
            "PATCH",
            &p_row,
            r#"{"fields":{"name":"x"}}"#,
        );
        chk(
            "collections.entities.put",
            "PUT",
            &p_doc,
            r#"{"body":{"a":3}}"#,
        );
        chk("collections.entities.delete", "DELETE", &p_other, "");
        for (sub, b) in [
            ("add", &*amt),
            ("sub", &*amt),
            ("set", &*amt),
            ("consolidate", ""),
        ] {
            chk(
                &format!("ops.ec.{sub}"),
                "POST",
                &format!("/ec/wallets/total/{sub}"),
                b,
            );
        }
        let v1 = r#"{"value":1}"#;
        chk("keyed.v1.kv", "PUT", "/v1/kv/pairs/a", v1);
        chk("keyed.v1.config", "PUT", "/v1/config/settings/a", v1);
        chk("kv.dynamic.kvs", "PUT", "/collections/pairs/kvs/b", v1);
        chk(
            "logs.dynamic",
            "POST",
            "/logs/events/append",
            r#"{"note":"n"}"#,
        );
        for id in [
            "collections.trees.move",
            "collections.trees.nodes.delete",
            "keyed.v1.vault",
        ] {
            assert!(waiting.remove(id));
        }
        assert!(waiting.is_empty());
        assert_eq!(rt.scan_collection("t", None, 100).unwrap().items.len(), 4);
        assert!((400..500).contains(&send("POST", "/collections/t/rows", "[]").0));
        assert_eq!(send("GET", "/collections/t/scan", "").0, 200);
        let cat = routes::discovered_route_catalog();
        for name in ANSWERS_WITHOUT_REPLICAS {
            assert!(cat
                .routes()
                .any(|sp| sp.id == *name || sp.id.starts_with(name)));
        }
        let input = "{\"open\":{\"target\":\"t\",\"columns\":[\"id\",\"name\"]}}\n{\"row\":{\"id\":9,\"name\":\"i\"}}\n";
        assert!(
            String::from_utf8_lossy(&dispatch_input_stream(&s, input)).contains("commit_uncertain")
        );
    }
    #[test]
    fn ui_metadata_table_contract() {
        let s = fresh_server();
        ddl(
            &s,
            "CREATE TABLE accounts (id INTEGER PRIMARY KEY, name TEXT)",
        );
        let p = ui_metadata(&s, "accounts");
        assert_metadata_envelope(&p, "accounts", "table");
        assert_eq!(p["collection"]["entity_count"].as_i64(), Some(0));
        let schema = &p["collection"]["schema"];
        assert!(matches!(
            schema["mode"].as_str().unwrap(),
            "strict" | "semi_structured"
        ));
        assert!(!schema["columns"].as_array().unwrap().is_empty());
        let caps = collection_caps(&p);
        for req in ["select", "insert", "update", "delete", "create_index"] {
            assert!(caps.contains(&req));
        }
    }
    #[test]
    fn ui_metadata_document_contract() {
        let s = fresh_server();
        ddl(&s, "CREATE DOCUMENT notes");
        let p = ui_metadata(&s, "notes");
        assert_metadata_envelope(&p, "notes", "document");
        assert!(collection_caps(&p).contains(&"json_path"));
    }
    #[test]
    fn ui_metadata_queue_contract() {
        let s = fresh_server();
        ddl(&s, "CREATE QUEUE jobs");
        let p = ui_metadata(&s, "jobs");
        assert_metadata_envelope(&p, "jobs", "queue");
        let actions = collection_actions(&p);
        for act in ["push", "peek", "ack", "nack", "purge", "dlq_move"] {
            assert!(actions.contains_key(act));
        }
        assert!(p["collection"]["model_specific"]
            .get("queue_mode")
            .is_some());
    }
    #[test]
    fn ui_metadata_vector_contract() {
        let s = fresh_server();
        ddl(
            &s,
            "CREATE COLLECTION embeddings KIND vector.turbo DIM 8 METRIC cosine",
        );
        let p = ui_metadata(&s, "embeddings");
        assert_metadata_envelope(&p, "embeddings", "vector");
        let ms = &p["collection"]["model_specific"];
        assert_eq!(
            (ms["dimension"].as_i64(), ms["metric"].as_str()),
            (Some(8), Some("cosine"))
        );
        let actions = collection_actions(&p);
        assert!(actions.contains_key("search") && actions.contains_key("upsert"));
    }
    #[test]
    fn ui_metadata_graph_contract() {
        let s = fresh_server();
        ddl(&s, "CREATE GRAPH social");
        let p = ui_metadata(&s, "social");
        assert_metadata_envelope(&p, "social", "graph");
        let actions = collection_actions(&p);
        assert!(actions.contains_key("traverse") && actions.contains_key("subgraph"));
    }
    #[test]
    fn ui_metadata_kv_contract() {
        let s = fresh_server();
        ddl(&s, "CREATE KV sessions");
        let p = ui_metadata(&s, "sessions");
        assert_metadata_envelope(&p, "sessions", "kv");
        let actions = collection_actions(&p);
        for act in ["increment", "compare_and_set", "list_by_prefix"] {
            assert!(actions.contains_key(act));
        }
    }
    #[test]
    fn ui_metadata_timeseries_contract() {
        let s = fresh_server();
        ddl(&s, "CREATE TIMESERIES events");
        let p = ui_metadata(&s, "events");
        assert_metadata_envelope(&p, "events", "timeseries");
        let ms = &p["collection"]["model_specific"];
        assert!(ms.get("session_key").is_some() && ms.get("session_gap_ms").is_some());
    }
    #[test]
    fn ui_metadata_empty_collection_classifies_without_rows() {
        let s = fresh_server();
        ddl(&s, "CREATE TABLE empty_t (id INTEGER PRIMARY KEY)");
        ddl(&s, "CREATE QUEUE empty_q");
        ddl(&s, "CREATE KV empty_kv");
        for (name, model) in [
            ("empty_t", "table"),
            ("empty_q", "queue"),
            ("empty_kv", "kv"),
        ] {
            let p = ui_metadata(&s, name);
            assert_eq!(
                (
                    p["collection"]["model"].as_str(),
                    p["collection"]["entity_count"].as_i64()
                ),
                (Some(model), Some(0))
            );
        }
    }
    #[test]
    fn ui_metadata_not_found_is_authorization_safe() {
        let r = fresh_server().route(request("/catalog/collections/does_not_exist"));
        assert_eq!(r.status, 404);
        let b = parse_json(&r.body);
        assert_eq!(
            (b["ok"].as_bool(), b["error"].as_str()),
            (Some(false), Some("not_found_or_not_visible"))
        );
    }
    #[test]
    fn auth_user_delete_honors_user_lifecycle_deny_policy() {
        let (s, auth) = auth_server(true);
        auth.create_user("cloud-admin", "pw", Role::Admin).unwrap();
        let tok = issue_token(&auth, None, "customer-admin", Role::Admin);
        grant_all(&auth, None, "customer-admin", "customer-allow-all");
        deny_p(
            &auth,
            "customer-admin",
            "protect-cloud-admin",
            r#""user:delete""#,
            r#""user:cloud-admin""#,
        );
        assert_eq!(
            RouteClient(&s, &tok).raw_st("DELETE", "/auth/users/cloud-admin", ""),
            403
        );
        assert!(auth.get_user(None, "cloud-admin").is_some());
    }
    #[test]
    fn iam_policy_delete_honors_policy_deny() {
        let _env = lock_admin_env();
        let (s, auth) = auth_server(true);
        let tok = issue_token(&auth, None, "customer-admin", Role::Admin);
        grant_all(&auth, None, "customer-admin", "customer-allow-all");
        deny_p(
            &auth,
            "customer-admin",
            "protect-cloud-admin",
            r#""policy:drop""#,
            r#""policy:protect-cloud-admin""#,
        );
        assert_eq!(
            RouteClient(&s, &tok).raw_st("DELETE", "/admin/policies/protect-cloud-admin", ""),
            403
        );
        assert!(auth.get_policy("protect-cloud-admin").is_some());
    }
    fn server_with_a_limited_admin() -> (RedDBServer, Arc<AuthStore>, String) {
        let (s, auth) = auth_server(true);
        auth.create_user("rich", "pw", Role::Write).unwrap();
        let limited = issue_token(&auth, None, "limited", Role::Admin);
        grant_all(&auth, None, "rich", "p-boss");
        allow_p(
            &auth,
            "limited",
            "p-narrow",
            r#""select""#,
            r#""table:plain""#,
        );
        auth.attach_policy(PrincipalRef::Group("bosses".into()), "p-boss")
            .unwrap();
        auth.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
        (s, auth, limited)
    }
    #[test]
    fn a_limited_admin_gives_no_rights_it_does_not_have() {
        let _env = lock_admin_env();
        let (s, auth, limited) = server_with_a_limited_admin();
        let lim = RouteClient(&s, &limited);
        for (m, p, b) in [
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
            assert_eq!(lim.raw(m, p, b).status, 403);
        }
        for sql in [
            "ALTER USER rich PASSWORD 'other'",
            "ALTER USER rich ENABLE",
            "ALTER USER limited ADD GROUP bosses",
            "CREATE USER second WITH PASSWORD 'pw' ROLE admin",
            "GRANT SELECT ON secret TO limited",
        ] {
            let r = lim.raw("POST", "/query", &format!(r#"{{"query":"{sql}"}}"#));
            assert!(r.status == 403 || rtext(&r).to_lowercase().contains("denied"));
        }
        assert!(auth.get_user(None, "second").is_none());
        assert!(auth
            .user_attributes(&UserId::platform("limited"))
            .groups
            .is_empty());
        for (p, b) in [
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
            assert_eq!(lim.raw("POST", p, b).status, 201);
        }
        for sql in [
            "ALTER USER clerk PASSWORD 'other'",
            "ALTER USER rich DISABLE",
            "GRANT SELECT ON plain TO clerk",
        ] {
            assert_eq!(
                lim.raw("POST", "/query", &format!(r#"{{"query":"{sql}"}}"#))
                    .status,
                200
            );
        }
    }
    #[test]
    fn a_ban_on_accounts_holds_for_the_keys_of_others() {
        let (s, auth, limited) = server_with_a_limited_admin();
        deny_p(
            &auth,
            "limited",
            "p-no-users",
            r#""user:*""#,
            r#""user:rich""#,
        );
        let of_rich = auth.create_api_key("rich", "k", Role::Read).unwrap().key;
        let own = auth.create_api_key("limited", "k", Role::Read).unwrap().key;
        let lim = RouteClient(&s, &limited);
        let revoke = |k: &str| lim.raw_st("DELETE", &format!("/auth/api-keys/{k}"), "");
        assert_eq!(
            (revoke(&of_rich), revoke(&own), revoke(&own)),
            (403, 200, 404)
        );
        assert!(auth.validate_token_full(&of_rich).is_some());
    }
    #[test]
    fn the_admin_token_changes_policies_and_is_named_in_the_audit_log() {
        let _env = lock_admin_env();
        let (s, auth, limited) = server_with_a_limited_admin();
        let new = policy_json("p-new", None, "allow", r#""select""#, r#""table:plain""#);
        let put = |tok: &str| {
            let mut req = request_with("PUT", "/admin/policies/p-new", new.as_bytes().to_vec());
            req.headers
                .insert("authorization".into(), format!("Bearer {tok}"));
            s.route(req).status
        };
        for val in [None, Some(""), Some("   ")] {
            match val {
                Some(v) => std::env::set_var("RED_ADMIN_TOKEN", v),
                None => std::env::remove_var("RED_ADMIN_TOKEN"),
            }
            for tok in ["", " ", "admin-secret", limited.as_str()] {
                assert!(put(tok) >= 400);
            }
        }
        std::env::set_var("RED_ADMIN_TOKEN", "admin-secret");
        assert!(put("wrong") == 401 && auth.get_policy("p-new").is_none());
        assert_eq!(put("admin-secret"), 200);
        let adm = RouteClient(&s, "admin-secret");
        for (m, p) in [
            ("PUT", "/admin/users/rich/policies/p-new"),
            ("PUT", "/admin/users/rich/groups/staff"),
            ("DELETE", "/admin/users/rich/groups/staff"),
            ("DELETE", "/admin/users/rich/policies/p-new"),
            ("DELETE", "/admin/policies/p-new"),
        ] {
            assert!(adm.raw(m, p, "").status < 300);
        }
        let log = read_audit_log(&s);
        for act in [
            "iam/policy.put",
            "iam/policy.attach",
            "iam/group.add",
            "iam/group.remove",
            "iam/policy.detach",
            "iam/policy.drop",
        ] {
            assert!(log
                .lines()
                .any(|l| l.contains(act) && l.contains("system:admin_token")));
        }
    }
    fn tenant_ids(s: &RedDBServer, token: Option<&str>) -> Vec<Option<String>> {
        let r = RouteClient(s, token.unwrap_or("")).raw("GET", "/auth/tenants", "");
        assert_eq!(r.status, 200);
        parse_json(&r.body)["tenants"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["id"].as_str().map(str::to_string))
            .collect()
    }
    #[test]
    fn auth_tenants_platform_admin_sees_every_tenant() {
        let (s, auth) = auth_server(true);
        let tok = issue_token(&auth, None, "admin", Role::Admin);
        auth.create_user_in_tenant(Some("acme"), "alice", "pw", Role::Read)
            .unwrap();
        auth.create_user_in_tenant(Some("widgets"), "bob", "pw", Role::Read)
            .unwrap();
        let ids = tenant_ids(&s, Some(&tok));
        assert!(
            ids.contains(&None)
                && ids.contains(&Some("acme".into()))
                && ids.contains(&Some("widgets".into()))
        );
    }
    #[test]
    fn auth_tenants_tenant_admin_sees_only_own_tenant() {
        let (s, auth) = auth_server(true);
        auth.create_user_in_tenant(None, "platform_user", "pw", Role::Read)
            .unwrap();
        auth.create_user_in_tenant(Some("widgets"), "bob", "pw", Role::Read)
            .unwrap();
        let tok = issue_token(&auth, Some("acme"), "alice_admin", Role::Admin);
        assert_eq!(tenant_ids(&s, Some(&tok)), vec![Some("acme".into())]);
    }
    #[test]
    fn auth_tenants_non_admin_sees_only_self_scope() {
        let (s, auth) = auth_server(true);
        auth.create_user_in_tenant(Some("widgets"), "bob", "pw", Role::Read)
            .unwrap();
        let tok = issue_token(&auth, Some("acme"), "carol", Role::Read);
        assert_eq!(tenant_ids(&s, Some(&tok)), vec![Some("acme".into())]);
    }
    #[test]
    fn auth_tenants_unauthenticated_requires_auth() {
        let (s, _) = auth_server(true);
        assert_eq!(s.route(request("/auth/tenants")).status, 401);
    }
    #[test]
    fn users_tenants_and_policies_need_a_login_where_it_is_optional() {
        let (s, auth) = auth_server(false);
        auth.create_user_in_tenant(Some("acme"), "alice", "pw", Role::Read)
            .unwrap();
        for p in [
            "/auth/users",
            "/v1/auth/users",
            "/auth/tenants",
            "/auth/tenants/acme/users",
            "/auth/policies",
        ] {
            let r = s.route(request(p));
            assert!(r.status == 401 && !rtext(&r).contains("alice"));
        }
        let tok = issue_token(&auth, None, "root", Role::Admin);
        let r = RouteClient(&s, &tok).raw("GET", "/auth/users", "");
        assert!(r.status == 200 && rtext(&r).contains("alice"));
    }
    #[test]
    fn auth_tenants_auth_disabled_returns_full_set() {
        let (s, auth) = server_with_auth(AuthConfig {
            enabled: false,
            require_auth: false,
            ..AuthConfig::default()
        });
        auth.create_user_in_tenant(Some("acme"), "alice", "pw", Role::Read)
            .unwrap();
        assert!(tenant_ids(&s, None).contains(&Some("acme".into())));
    }
    fn seed_scoped_policies(auth: &AuthStore) {
        for (id, tenant) in [
            ("p_platform", None),
            ("p_acme", Some("acme")),
            ("p_widgets", Some("widgets")),
        ] {
            put_policy_json(auth, &policy_json(id, tenant, "Allow", r#""*""#, r#""*""#));
        }
    }
    fn policy_ids(s: &RedDBServer, tok: &str) -> Vec<String> {
        let r = RouteClient(s, tok).raw("GET", "/auth/policies", "");
        assert_eq!(r.status, 200);
        parse_json(&r.body)["policies"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|p| p["id"].as_str().map(str::to_string))
            .collect()
    }
    #[test]
    fn auth_policies_platform_admin_sees_every_policy() {
        let (s, auth) = auth_server(true);
        let tok = issue_token(&auth, None, "admin", Role::Admin);
        seed_scoped_policies(&auth);
        let ids = policy_ids(&s, &tok);
        for req in ["p_platform", "p_acme", "p_widgets"] {
            assert!(ids.iter().any(|id| id == req));
        }
    }
    #[test]
    fn auth_policies_tenant_admin_sees_own_plus_platform() {
        let (s, auth) = auth_server(true);
        seed_scoped_policies(&auth);
        let tok = issue_token(&auth, Some("acme"), "alice_admin", Role::Admin);
        let ids = policy_ids(&s, &tok);
        assert!(ids.iter().any(|id| id == "p_platform"));
        assert!(ids.iter().any(|id| id == "p_acme"));
        assert!(!ids.iter().any(|id| id == "p_widgets"));
    }
    fn auth_can_results(s: &RedDBServer, body: &str, tok: &str) -> Vec<JsonValue> {
        let r = RouteClient(s, tok).raw("POST", "/auth/can", body);
        assert_eq!(r.status, 200);
        parse_json(&r.body)["results"].as_array().unwrap().to_vec()
    }
    #[test]
    fn auth_can_batch_returns_results_per_check() {
        let (s, auth) = auth_server(true);
        let tok = issue_token(&auth, None, "admin", Role::Admin);
        grant_all(&auth, None, "admin", "allow_all");
        let body = r#"{"checks":[{"action":"read","resource":{"kind":"collection","name":"accounts"}},{"action":"delete","resource":{"kind":"collection","name":"audit"}}]}"#;
        let results = auth_can_results(&s, body, &tok);
        assert_eq!(results.len(), 2);
        for r in results {
            assert_eq!(r["allowed"].as_bool(), Some(true));
            assert!(r["reason"].as_str().is_some());
        }
    }
    #[test]
    fn auth_can_denies_when_no_matching_policy_in_policy_only_mode() {
        let (s, auth) = auth_server(true);
        auth.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
        let tok = issue_token(&auth, Some("acme"), "alice", Role::Read);
        let body =
            r#"{"checks":[{"action":"write","resource":{"kind":"collection","name":"secret"}}]}"#;
        let res = &auth_can_results(&s, body, &tok)[0];
        let reason = res["reason"].as_str().unwrap();
        assert!(
            res["allowed"].as_bool() == Some(false)
                && (reason.contains("default deny") || reason.starts_with("deny"))
        );
    }
    #[test]
    fn auth_can_accepts_single_check_form() {
        let (s, auth) = auth_server(true);
        let tok = issue_token(&auth, None, "admin", Role::Admin);
        let body = r#"{"action":"read","resource":{"kind":"collection","name":"accounts"}}"#;
        assert_eq!(auth_can_results(&s, body, &tok).len(), 1);
    }
    #[test]
    fn auth_can_unauthenticated_requires_auth() {
        let (s, _) = auth_server(true);
        let body = r#"{"checks":[{"action":"read","resource":{"kind":"collection","name":"x"}}]}"#;
        assert_eq!(
            RouteClient(&s, "").raw("POST", "/auth/can", body).status,
            401
        );
    }
    #[test]
    fn auth_can_auth_disabled_returns_results() {
        let (s, _) = auth_server(false);
        let body = r#"{"checks":[{"action":"read","resource":{"kind":"collection","name":"x"}}]}"#;
        assert_eq!(auth_can_results(&s, body, "").len(), 1);
    }
    #[test]
    fn ui_metadata_readiness_exact_arm_still_wins() {
        assert_eq!(
            fresh_server()
                .route(request("/catalog/collections/readiness"))
                .status,
            200
        );
    }
    fn ndjson_request_with_bearer(query: &str, token: Option<&str>) -> HttpRequest {
        let body = format!(r#"{{"query":"{query}"}}"#).into_bytes();
        let mut req = request_with_bearer("POST", "/query", body, token.unwrap_or(""));
        req.headers
            .insert("accept".into(), "application/x-ndjson".into());
        req
    }
    fn dispatch_streaming(s: &RedDBServer, req: &HttpRequest) -> Vec<u8> {
        let mut buf = Vec::new();
        assert!(s.try_route_streaming(req, &mut buf).unwrap());
        buf
    }
    fn ndjson_query(s: &RedDBServer, query: &str) -> Vec<u8> {
        dispatch_streaming(s, &ndjson_request_with_bearer(query, None))
    }
    fn ndjson_query_body(s: &RedDBServer, body: Vec<u8>) -> Vec<u8> {
        let mut req = request_with("POST", "/query", body);
        req.headers
            .insert("accept".into(), "application/x-ndjson".into());
        dispatch_streaming(s, &req)
    }
    fn split_response(raw: &[u8]) -> (String, Vec<u8>) {
        let pos = raw.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
        (
            String::from_utf8_lossy(&raw[..pos]).into_owned(),
            raw[pos + 4..].to_vec(),
        )
    }
    fn decode_chunked_body(body: &[u8]) -> Vec<u8> {
        let (mut out, mut i) = (Vec::new(), 0);
        while i < body.len() {
            let crlf = body[i..].windows(2).position(|w| w == b"\r\n").unwrap();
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
        let (_, body) = split_response(raw);
        String::from_utf8(decode_chunked_body(&body))
            .unwrap()
            .lines()
            .map(str::to_string)
            .collect()
    }
    fn find_json_key<'a>(v: &'a JsonValue, key: &str) -> Option<&'a JsonValue> {
        match v {
            JsonValue::Object(map) => map
                .get(key)
                .or_else(|| map.iter().find_map(|(_, c)| find_json_key(c, key))),
            JsonValue::Array(items) => items.iter().find_map(|c| find_json_key(c, key)),
            _ => None,
        }
    }
    fn json_u64(line: &str, key: &str) -> u64 {
        let v = parse_json(line.as_bytes());
        let f = find_json_key(&v, key).unwrap();
        f.as_u64()
            .or_else(|| f.as_str().and_then(|s| s.parse().ok()))
            .unwrap()
    }
    fn extract_lease_handle(raw: &[u8]) -> Option<String> {
        decode_ndjson(raw).iter().rev().find_map(|l| {
            find_json_key(&parse_json(l.as_bytes()), "lease_handle")?
                .as_str()
                .map(str::to_string)
        })
    }
    fn read_audit_log(s: &RedDBServer) -> String {
        let logger = s.runtime.audit_log();
        assert!(logger.wait_idle(Duration::from_secs(2)));
        std::fs::read_to_string(logger.path()).unwrap_or_default()
    }
    fn audit_matches<'a>(log: &'a str, action: &str, handle: &str) -> Vec<&'a str> {
        let (act, lh) = (
            format!("\"action\":\"{action}\""),
            format!("\"lease_handle\":\"{handle}\""),
        );
        log.lines()
            .filter(|l| l.contains(&act) && l.contains(&lh))
            .collect()
    }
    fn input_stream_request(body: &str) -> HttpRequest {
        let mut req = request_with("POST", "/streams/input", body.as_bytes().to_vec());
        req.headers
            .insert("content-type".into(), "application/x-ndjson".into());
        req
    }
    fn dispatch_input_stream(s: &RedDBServer, body: &str) -> Vec<u8> {
        dispatch_streaming(s, &input_stream_request(body))
    }
    fn resume_query_body(query: &str, lsn: u64, rid: u64, hash: &str) -> Vec<u8> {
        format!(r#"{{"query":"{query}","resume":{{"snapshot_lsn":{lsn},"resume_after_rid":{rid},"prefix_hash":"{hash}"}}}}"#)
            .into_bytes()
    }
    #[test]
    fn wants_ndjson_response_matches_canonical_and_alternates() {
        let mut h = BTreeMap::new();
        assert!(!wants_ndjson_response(&h));
        h.insert("accept".into(), "application/json".into());
        assert!(!wants_ndjson_response(&h));
        for accept in [
            "application/x-ndjson",
            "application/ndjson",
            "text/ndjson",
            "Application/X-NDJSON",
            "application/x-ndjson; q=1.0",
            "text/html, application/x-ndjson;q=0.9",
        ] {
            h.insert("accept".into(), accept.into());
            assert!(wants_ndjson_response(&h));
        }
    }
    #[test]
    fn ndjson_round_trip_emits_row_lines_and_end_envelope() {
        let raw = ndjson_query(&fresh_server(), "SELECT 1 as n");
        let (head, _) = split_response(&raw);
        assert!(
            head.contains("Content-Type: application/x-ndjson")
                && head.contains("Transfer-Encoding: chunked")
        );
        let mut lines = decode_ndjson(&raw);
        assert!(lines.pop().unwrap().starts_with("{\"end\":"));
        let ack = lines.remove(0);
        assert!(ack.starts_with("{\"open_ack\":") && ack.contains("\"resumable\":"));
        assert!(!lines.is_empty() && lines.iter().all(|l| l.starts_with("{\"row\":")));
    }
    #[test]
    fn ndjson_path_does_not_regress_non_streaming_query() {
        let s = fresh_server();
        let req = request_with("POST", "/query", br#"{"query":"SELECT 1 as n"}"#.to_vec());
        assert!(!s.try_route_streaming(&req, &mut Vec::new()).unwrap());
        let r = s.route(req);
        let b = rtext(&r);
        assert!(r.status == 200 && b.contains("\"ok\":true") && b.contains("\"descriptor\":"));
    }
    #[test]
    fn streams_run_outside_the_transaction_of_another_connection() {
        let s = fresh_server();
        let run = |sql: &str| s.runtime.execute_query(sql).expect(sql);
        run("CREATE TABLE streamed (id INTEGER)");
        run("BEGIN");
        run("INSERT INTO streamed (id) VALUES (760001760)");
        let out = String::from_utf8(ndjson_query(&s, "SELECT id FROM streamed")).unwrap();
        assert!(out.starts_with("HTTP/1.1 200") && !out.contains("760001760"));
        let inp = dispatch_input_stream(
            &s,
            "{\"open\":{\"target\":\"streamed\",\"columns\":[\"id\"]}}\n{\"row\":{\"id\":42}}\n",
        );
        assert!(String::from_utf8_lossy(&inp).starts_with("HTTP/1.1 200"));
        run("ROLLBACK");
        assert_eq!(run("SELECT id FROM streamed").result.records.len(), 1);
    }
    #[test]
    fn ndjson_begin_is_an_error() {
        assert!(String::from_utf8(ndjson_query(&fresh_server(), "BEGIN"))
            .unwrap()
            .contains("open transaction"));
    }
    #[test]
    fn http_begin_is_refused_and_keeps_the_rows_of_others() {
        let s = fresh_server();
        let q = |sql: &str| {
            RouteClient(&s, "").raw("POST", "/query", &format!(r#"{{"query":"{sql}"}}"#))
        };
        assert_eq!(q("CREATE TABLE orders (id INTEGER)").status, 200);
        let begin = q("BEGIN");
        assert!(begin.status == 400 && rtext(&begin).contains("transaction_left_open"));
        assert_eq!(q("INSERT INTO orders (id) VALUES (1)").status, 200);
        q("ROLLBACK");
        assert_eq!(s.runtime.rows("SELECT id FROM orders").len(), 1);
    }
    #[test]
    fn ndjson_global_capacity_exhausted_returns_429_with_structured_body() {
        let s = fresh_server();
        s.runtime.exec("SET CONFIG stream.max_global = 1");
        s.runtime.exec("SET CONFIG stream.max_per_principal = 1");
        let cap = Arc::clone(s.stream_capacity());
        let _hold = cap.try_acquire("anon", 1, 1).unwrap();
        let text = String::from_utf8_lossy(&ndjson_query(&s, "SELECT 1")).into_owned();
        for needle in [
            "HTTP/1.1 429",
            "Retry-After: 1",
            "server_stream_capacity_exhausted",
            "\"limit\":1",
            "\"current\":1",
        ] {
            assert!(text.contains(needle));
        }
    }
    #[test]
    fn only_the_token_names_the_caller() {
        let named = |pairs: &[(&str, &str)]| {
            let headers: BTreeMap<String, String> = pairs
                .iter()
                .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                .collect();
            principal_for(&headers)
        };
        let tok = ("authorization", "Bearer a-token");
        assert_eq!(named(&[tok, ("x-reddb-replica-id", "1")]), named(&[tok]));
        assert_ne!(named(&[("authorization", "Bearer other")]), named(&[tok]));
        assert_eq!(named(&[("x-reddb-replica-id", "1")]), "anon");
    }
    #[test]
    fn ndjson_per_principal_capacity_isolated_across_principals() {
        let s = fresh_server();
        s.runtime.exec("SET CONFIG stream.max_global = 100");
        s.runtime.exec("SET CONFIG stream.max_per_principal = 1");
        let cap = Arc::clone(s.stream_capacity());
        let alice = principal_for(&BTreeMap::from([(
            "authorization".to_string(),
            "Bearer alice-token".to_string(),
        )]));
        let _hold = cap.try_acquire(&alice, 100, 1).unwrap();
        let a_raw = dispatch_streaming(
            &s,
            &ndjson_request_with_bearer("SELECT 1", Some("alice-token")),
        );
        let a = String::from_utf8_lossy(&a_raw);
        assert!(
            a.starts_with("HTTP/1.1 429")
                && a.contains("principal_stream_quota_exhausted")
                && a.contains("\"principal\":")
        );
        let b_raw = dispatch_streaming(
            &s,
            &ndjson_request_with_bearer("SELECT 1 as n", Some("bob-token")),
        );
        assert!(String::from_utf8_lossy(&b_raw).starts_with("HTTP/1.1 200"));
    }
    #[test]
    fn ndjson_capacity_slot_released_on_stream_end() {
        let s = fresh_server();
        s.runtime.exec("SET CONFIG stream.max_global = 1");
        s.runtime.exec("SET CONFIG stream.max_per_principal = 1");
        for _ in 0..3 {
            let raw = dispatch_streaming(
                &s,
                &ndjson_request_with_bearer("SELECT 1 as n", Some("solo-token")),
            );
            assert!(String::from_utf8_lossy(&raw).starts_with("HTTP/1.1 200"));
        }
        let (global, per) = s.stream_capacity().snapshot();
        assert!(global == 0 && per.is_empty());
    }
    fn seed_id_name(s: &RedDBServer, table: &str, values: Option<&str>) {
        ddl(
            s,
            &format!("CREATE TABLE {table} (id INTEGER PRIMARY KEY, name TEXT)"),
        );
        if let Some(vals) = values {
            ddl(s, &format!("INSERT INTO {table} (id, name) VALUES {vals}"));
        }
    }
    fn row_lines(lines: &[String]) -> Vec<&str> {
        lines
            .iter()
            .filter(|l| l.starts_with("{\"row\":"))
            .map(String::as_str)
            .collect()
    }
    fn has_ndjson_err(lines: &[String], needle: &str) -> bool {
        lines
            .iter()
            .any(|l| l.starts_with("{\"error\":") && l.contains(needle))
    }
    #[test]
    fn ndjson_input_round_trip_commits_rows_and_returns_end_envelope() {
        let s = fresh_server();
        seed_id_name(&s, "rows763", None);
        let body = concat!(
            "{\"open\":{\"target\":\"rows763\",\"columns\":[\"id\",\"name\"]}}\n",
            "{\"row\":{\"id\":1,\"name\":\"alice\"}}\n",
            "{\"row\":{\"id\":2,\"name\":\"bob\"}}\n",
            "{\"row\":{\"id\":3,\"name\":\"carol\"}}\n",
        );
        let raw = dispatch_input_stream(&s, body);
        assert!(split_response(&raw)
            .0
            .contains("Content-Type: application/x-ndjson"));
        let lines = decode_ndjson(&raw);
        assert!(
            lines.len() == 1
                && lines[0].starts_with("{\"end\":")
                && lines[0].contains("\"row_count\":3")
        );
        let r = RouteClient(&s, "").raw(
            "POST",
            "/query",
            r#"{"query":"SELECT id, name FROM rows763"}"#,
        );
        let t = rtext(&r);
        assert!(r.status == 200 && t.contains("alice") && t.contains("bob") && t.contains("carol"));
    }
    #[test]
    fn ndjson_input_malformed_row_terminates_with_error_envelope() {
        let s = fresh_server();
        seed_id_name(&s, "rows763_err", None);
        s.runtime.exec("SET CONFIG stream.chunk.max_rows = 1");
        let body = concat!(
            "{\"open\":{\"target\":\"rows763_err\",\"columns\":[\"id\",\"name\"]}}\n",
            "{\"row\":{\"id\":1,\"name\":\"alice\"}}\n",
            "not valid json at all\n",
            "{\"row\":{\"id\":3,\"name\":\"carol\"}}\n",
        );
        let lines = decode_ndjson(&dispatch_input_stream(&s, body));
        let last = lines.last().map(String::as_str).unwrap_or("");
        assert!(last.starts_with("{\"error\":") && last.contains("\"code\":\"invalid_row\""));
        assert!(last.contains("\"chunk_seq\":") && last.contains("\"recoverable_rid\":"));
        let q = r#"{"query":"SELECT id, name FROM rows763_err"}"#;
        let t = rtext(&RouteClient(&s, "").raw("POST", "/query", q));
        assert!(t.contains("alice") && !t.contains("carol"));
    }
    #[test]
    fn ndjson_input_rejects_unsafe_identifier_before_streaming_headers() {
        let body = "{\"open\":{\"target\":\"rows; DROP TABLE x\",\"columns\":[\"id\"]}}\n";
        let raw = dispatch_input_stream(&fresh_server(), body);
        let text = String::from_utf8_lossy(&raw);
        assert!(text.starts_with("HTTP/1.1 400") && text.contains("safe identifier"));
    }
    #[test]
    fn ndjson_invalid_query_surfaces_structured_error_line() {
        let raw = ndjson_query(&fresh_server(), "SELECT NOT_A_REAL_COLUMN FROM nowhere");
        let lines = decode_ndjson(&raw);
        assert!(has_ndjson_err(&lines, "") && lines.last().unwrap().starts_with("{\"end\":"));
    }
    #[test]
    fn ndjson_open_ack_marks_resumable_for_plain_select() {
        let s = fresh_server();
        seed_id_name(&s, "rows766", Some("(1, 'a'), (2, 'b')"));
        let lines = decode_ndjson(&ndjson_query(&s, "SELECT id, name FROM rows766"));
        assert!(lines[0].starts_with("{\"open_ack\":") && lines[0].contains("\"resumable\":true"));
    }
    #[test]
    fn ndjson_rows_keep_their_order_with_any_space_in_order_by() {
        let s = fresh_server();
        ddl(&s, "CREATE TABLE sorted (id INTEGER, name TEXT)");
        ddl(
            &s,
            "INSERT INTO sorted (id, name) VALUES (1, 'c'), (2, 'a'), (3, 'b')",
        );
        for by in ["ORDER BY", "ORDER  BY", r"ORDER\nBY", "ORDER /* x */ BY"] {
            let lines = decode_ndjson(&ndjson_query(
                &s,
                &format!("SELECT name FROM sorted {by} name"),
            ));
            let names = row_lines(&lines);
            assert_eq!(names.len(), 3);
            for (line, name) in names.iter().zip(["a", "b", "c"]) {
                assert!(line.contains(&format!("\"{name}\"")));
            }
        }
    }
    #[test]
    fn ndjson_open_ack_marks_non_resumable_for_aggregation() {
        let s = fresh_server();
        seed_id_name(&s, "rows766_agg", Some("(1, 'a')"));
        let lines = decode_ndjson(&ndjson_query(&s, "SELECT COUNT(*) FROM rows766_agg"));
        assert!(lines[0].contains("\"resumable\":false"));
    }
    #[test]
    fn ndjson_resume_continues_from_resume_after_rid_when_hash_matches() {
        let s = fresh_server();
        seed_id_name(
            &s,
            "rows766_res",
            Some("(1, 'a'), (2, 'b'), (3, 'c'), (4, 'd')"),
        );
        let lines = decode_ndjson(&ndjson_query(&s, "SELECT id, name FROM rows766_res"));
        let lsn = json_u64(&lines[0], "snapshot_lsn");
        let rows = row_lines(&lines);
        assert!(rows.len() >= 2);
        let rid = json_u64(rows[0], "rid");
        let mut hasher = crate::server::output_stream::PrefixHasher::new();
        hasher.update(rows[0].as_bytes());
        let body = resume_query_body(
            "SELECT id, name FROM rows766_res",
            lsn,
            rid,
            &hasher.finalize_hex(),
        );
        let resumed = decode_ndjson(&ndjson_query_body(&s, body));
        let suffix = rows.len() - 1;
        assert_eq!(row_lines(&resumed).len(), suffix);
        assert!(resumed
            .last()
            .unwrap()
            .contains(&format!("\"row_count\":{suffix}")));
        assert!(!has_ndjson_err(&resumed, ""));
    }
    #[test]
    fn ndjson_end_envelope_carries_opaque_lease_handle_not_internal_id() {
        let raw = ndjson_query(&fresh_server(), "SELECT 1 as n");
        let lines = decode_ndjson(&raw);
        let end = lines.last().unwrap();
        assert!(
            end.starts_with("{\"end\":")
                && end.contains("\"lease_handle\":")
                && !end.contains("\"lease_id\":")
        );
        let handle = extract_lease_handle(&raw).unwrap();
        assert!(handle.len() == 32 && handle.chars().all(|c| c.is_ascii_hexdigit()));
    }
    #[test]
    fn ndjson_stream_emits_open_and_close_audit_events() {
        let s = fresh_server();
        let handle = extract_lease_handle(&ndjson_query(&s, "SELECT 1 as n")).unwrap();
        let log = read_audit_log(&s);
        let opened = audit_matches(&log, "stream.opened", &handle);
        let closed = audit_matches(&log, "stream.closed", &handle);
        assert_eq!((opened.len(), closed.len()), (1, 1));
        assert!(opened[0].contains("\"snapshot_lsn\":") && opened[0].contains("\"query_hash\":"));
        assert!(closed[0].contains("\"reason\":\"ok\""));
    }
    #[test]
    fn ndjson_resume_refuses_on_prefix_hash_mismatch() {
        let s = fresh_server();
        seed_id_name(&s, "rows766_mis", Some("(1, 'a'), (2, 'b'), (3, 'c')"));
        let lines = decode_ndjson(&ndjson_query(&s, "SELECT id, name FROM rows766_mis"));
        let lsn = json_u64(&lines[0], "snapshot_lsn");
        let rid = json_u64(row_lines(&lines)[0], "rid");
        let body = resume_query_body(
            "SELECT id, name FROM rows766_mis",
            lsn,
            rid,
            &"deadbeef".repeat(8),
        );
        let resumed = decode_ndjson(&ndjson_query_body(&s, body));
        assert!(has_ndjson_err(&resumed, "prefix_hash_mismatch"));
        assert_eq!(row_lines(&resumed).len(), 0);
        assert!(resumed.last().unwrap().contains("\"row_count\":0"));
    }
    #[test]
    fn ndjson_capacity_refusal_emits_capacity_refused_audit_event() {
        let s = fresh_server();
        s.runtime.exec("SET CONFIG stream.max_global = 1");
        s.runtime.exec("SET CONFIG stream.max_per_principal = 1");
        let cap = Arc::clone(s.stream_capacity());
        let _hold = cap.try_acquire("anon", 1, 1).unwrap();
        assert!(String::from_utf8_lossy(&ndjson_query(&s, "SELECT 1")).starts_with("HTTP/1.1 429"));
        let log = read_audit_log(&s);
        assert!(log
            .lines()
            .any(|l| l.contains("\"action\":\"stream.closed\"")
                && l.contains("\"reason\":\"capacity_refused\"")));
    }
    #[test]
    fn ndjson_resume_refuses_on_expired_snapshot() {
        let s = fresh_server();
        seed_id_name(&s, "rows766_exp", Some("(1, 'a'), (2, 'b')"));
        s.lease_registry().record(1, 0, 1);
        let body = resume_query_body("SELECT id, name FROM rows766_exp", 1, 0, &"0".repeat(64));
        let lines = decode_ndjson(&ndjson_query_body(&s, body));
        assert!(has_ndjson_err(&lines, "snapshot_expired") && row_lines(&lines).is_empty());
    }
    #[test]
    fn ndjson_token_expired_during_lease_audit_emitted_when_jwt_exp_is_short() {
        let s = fresh_server();
        let tok = "eyJhbGciOiJIUzI1NiJ9.eyJleHAiOjF9.sig";
        let raw = dispatch_streaming(&s, &ndjson_request_with_bearer("SELECT 1 as n", Some(tok)));
        assert!(String::from_utf8_lossy(&raw).starts_with("HTTP/1.1 200"));
        let handle = extract_lease_handle(&raw).unwrap();
        let log = read_audit_log(&s);
        let events = audit_matches(&log, "stream.token_expired_during_lease", &handle);
        assert!(events.len() == 1 && events[0].contains("\"lease_continued\":true"));
        assert!(!audit_matches(&log, "stream.opened", &handle).is_empty());
        assert!(!audit_matches(&log, "stream.closed", &handle).is_empty());
    }
    #[test]
    fn ndjson_opaque_token_does_not_emit_token_expired_event() {
        let s = fresh_server();
        let req = ndjson_request_with_bearer("SELECT 1 as n", Some("opaque-api-key"));
        let raw = dispatch_streaming(&s, &req);
        assert!(String::from_utf8_lossy(&raw).starts_with("HTTP/1.1 200"));
        let handle = extract_lease_handle(&raw).unwrap();
        let log = read_audit_log(&s);
        assert!(audit_matches(&log, "stream.token_expired_during_lease", &handle).is_empty());
    }
    #[test]
    fn ndjson_resume_refuses_on_non_resumable_query() {
        let s = fresh_server();
        seed_id_name(&s, "rows766_nores", Some("(1, 'a')"));
        let body = resume_query_body("SELECT COUNT(*) FROM rows766_nores", 1, 0, &"0".repeat(64));
        let lines = decode_ndjson(&ndjson_query_body(&s, body));
        assert!(has_ndjson_err(&lines, "not_resumable"));
    }
    #[test]
    fn ndjson_lease_outlives_short_jwt_exp_acceptance_criterion_one() {
        let s = fresh_server();
        let tok = "eyJhbGciOiJIUzI1NiJ9.eyJleHAiOjF9.sig";
        let raw = dispatch_streaming(&s, &ndjson_request_with_bearer("SELECT 1 as n", Some(tok)));
        let handle = extract_lease_handle(&raw).unwrap();
        let lines = decode_ndjson(&raw);
        assert!(lines.last().unwrap().starts_with("{\"end\":") && !row_lines(&lines).is_empty());
        let log = read_audit_log(&s);
        assert!(audit_matches(&log, "stream.closed", &handle)[0].contains("\"reason\":\"ok\""));
    }
    #[test]
    fn ndjson_input_stream_emits_open_and_close_audit_events() {
        let s = fresh_server();
        seed_id_name(&s, "rows767", None);
        let body = "{\"open\":{\"target\":\"rows767\",\"columns\":[\"id\",\"name\"]}}\n{\"row\":{\"id\":1,\"name\":\"alice\"}}\n";
        let _ = dispatch_input_stream(&s, body);
        let log = read_audit_log(&s);
        assert!(log
            .lines()
            .any(|l| l.contains("\"action\":\"stream.opened\"")));
        assert!(
            log.lines()
                .any(|l| l.contains("\"action\":\"stream.closed\"")
                    && l.contains("\"reason\":\"ok\""))
        );
    }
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
                Some(v) => std::env::set_var(self.name, v),
                None => std::env::remove_var(self.name),
            }
        }
    }
    struct AdminEnvLock {
        _guard: std::sync::MutexGuard<'static, ()>,
        _token: SecurityEnvGuard,
        _token_file: SecurityEnvGuard,
    }
    fn lock_admin_env() -> AdminEnvLock {
        AdminEnvLock {
            _guard: crate::server::RED_ADMIN_TOKEN_ENV_LOCK
                .lock()
                .unwrap_or_else(|e| e.into_inner()),
            _token: SecurityEnvGuard::unset("RED_ADMIN_TOKEN"),
            _token_file: SecurityEnvGuard::unset("RED_ADMIN_TOKEN_FILE"),
        }
    }
    fn server_with_users() -> (RedDBServer, Arc<AuthStore>, String, String) {
        let store = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            session_ttl_secs: 60,
            require_auth: true,
            ..AuthConfig::default()
        }));
        let ak = api_key(&store, None, "root", Role::Admin);
        let wk = api_key(&store, None, "bob", Role::Write);
        (
            RedDBServer::new(RedDBRuntime::mem()).with_auth(Arc::clone(&store)),
            store,
            ak,
            wk,
        )
    }
    #[test]
    fn admin_routes_require_an_admin_bearer_when_no_admin_token_is_configured() {
        let _env = lock_admin_env();
        let (s, _, ak, wk) = server_with_users();
        assert_eq!(
            RouteClient(&s, "").raw_st("POST", "/admin/readonly", "{}"),
            401
        );
        assert_eq!(
            RouteClient(&s, &wk).raw_st("POST", "/admin/readonly", "{}"),
            401
        );
        assert_ne!(
            RouteClient(&s, &ak).raw_st("POST", "/admin/readonly", "{}"),
            401
        );
    }
    #[test]
    fn b119_tenant_admin_cannot_run_instance_admin_routes_over_http() {
        let _env = lock_admin_env();
        let (s, store, pa_k, tw_k) = server_with_users();
        let ta_k = api_key(&store, Some("acme"), "tenant_admin", Role::Admin);
        let pol = policy_json(
            "b119-other-tenant",
            Some("widgets"),
            "allow",
            r#""select""#,
            r#""*""#,
        );
        put_policy_json(&store, &pol);
        let (pa, tw, ta, anon) = (
            HttpClient::new(&s, &pa_k),
            HttpClient::new(&s, &tw_k),
            HttpClient::new(&s, &ta_k),
            HttpClient::anon(&s),
        );
        let ro = r#"{"enabled":true}"#;
        assert_eq!(anon.post_st("/admin/readonly", ro), 401);
        assert_eq!(tw.post_st("/admin/readonly", ro), 401);
        assert_eq!(ta.post_st("/admin/readonly", ro), 403);
        assert!(!s.runtime().write_gate().is_read_only());
        assert_eq!(ta.post_st("/v1/admin/readonly", ro), 403);
        assert_eq!(ta.get_st("/admin/audit"), 403);
        assert_eq!(ta.post_st("/admin/shutdown", ""), 403);
        assert_eq!(pa.get_st("/admin/audit"), 200);
        assert_eq!(pa.post_st("/admin/readonly", ro), 200);
        assert!(s.runtime().write_gate().is_read_only());
        assert_eq!(ta.get_st("/auth/tenants"), 200);
        assert_eq!(ta.get_st("/admin/policies"), 403);
        assert_eq!(ta.get_st("/v1/admin/policies"), 403);
        let tp = ta.get("/auth/policies");
        assert!(tp.0 == 200 && !tp.1.contains("b119-other-tenant"));
        let pp = pa.get("/admin/policies");
        assert!(pp.0 == 200 && pp.1.contains("b119-other-tenant"));
    }
    #[test]
    fn b119_operator_secret_and_auth_disabled_controls_over_http() {
        let _env = lock_admin_env();
        let (s, store, _, _) = server_with_users();
        let ta_k = api_key(&store, Some("acme"), "tenant_admin", Role::Admin);
        let (ta, op) = (
            HttpClient::new(&s, &ta_k),
            HttpClient::new(&s, "b119-operator-secret"),
        );
        let open = fresh_server();
        assert_eq!(
            HttpClient::anon(&open).post_st("/admin/readonly", "{}"),
            200
        );
        std::env::set_var("RED_ADMIN_TOKEN", "b119-operator-secret");
        assert_eq!(ta.post_st("/admin/readonly", "{}"), 401);
        assert_eq!(op.post_st("/admin/readonly", "{}"), 200);
        assert_eq!(op.get_st("/admin/policies"), 200);
    }
    #[test]
    fn the_metrics_address_serves_only_metrics_and_health() {
        let _env = lock_admin_env();
        let rt = RedDBRuntime::mem();
        let main_s = RedDBServer::new(rt.clone());
        let main = RouteClient(&main_s, "");
        let metrics = RedDBServer::with_options(
            rt,
            crate::server::ServerOptions {
                surface: ServerSurface::MetricsOnly,
                ..Default::default()
            },
        );
        let mc = RouteClient(&metrics, "");
        for name in ["query", "query_range", "write"] {
            for p in [
                format!("/api/v1/{name}"),
                format!("/prometheus/api/v1/{name}"),
            ] {
                for m in ["GET", "POST", "PUT", "DELETE"] {
                    assert_eq!(mc.raw(m, &p, "").status, 404);
                }
                assert!(!rtext(&main.raw("POST", &p, "")).contains("on this listener"));
            }
        }
        for p in ["/metrics", "/v1/ops/metrics", "/health/live"] {
            assert_eq!(mc.raw("GET", p, "").status, 200);
        }
        let open = crate::server::routes::discovered_route_catalog()
            .routes()
            .filter(|sp| sp.surfaces.contains(&ListenerSurface::Metrics))
            .map(|sp| sp.pattern)
            .any(|p| p != "/metrics" && !p.starts_with("/health") && !p.starts_with("/ready"));
        assert!(!open);
    }
    #[test]
    fn the_admin_token_opens_metrics_status_and_audit_beside_policies() {
        let _env = lock_admin_env();
        let (s, store, pa_k, wk) = server_with_users();
        grant_all(&store, None, "root", "b707-root");
        let (pa, wtr, anon, op) = (
            HttpClient::new(&s, &pa_k),
            HttpClient::new(&s, &wk),
            HttpClient::anon(&s),
            HttpClient::new(&s, "b707-operator-secret"),
        );
        let admin_paths = [
            "/metrics",
            "/v1/ops/metrics",
            "/admin/status",
            "/admin/audit",
            "/admin/blob_cache/stats",
        ];
        for p in admin_paths {
            assert!(
                pa.get(p).0 == 200 && matches!(wtr.get(p).0, 401 | 403) && anon.get(p).0 == 401
            );
        }
        std::env::set_var("RED_ADMIN_TOKEN", "b707-operator-secret");
        let bad_op = HttpClient::new(&s, "b707-operator-secre");
        for p in admin_paths {
            assert_eq!(op.get(p).0, 200);
            for other in [anon, bad_op, pa, wtr] {
                assert_eq!(other.get(p).0, 401);
            }
        }
        for p in ["/cluster/status", "/replication/status", "/collections"] {
            assert_eq!((op.get(p).0, pa.get(p).0), (401, 200));
        }
        assert_eq!(op.post("/query", r#"{"query":"SELECT 1"}"#).0, 401);
    }
    #[test]
    fn b119_tenant_admin_cannot_migrate_global_policy_mode_over_http() {
        let _env = lock_admin_env();
        let (s, store, pa_k, _) = server_with_users();
        let ta_k = api_key(&store, Some("acme"), "tenant_admin", Role::Admin);
        let pid = put_policy_json(
            &store,
            &policy_json("b119-migrate-allow", None, "allow", r#""*""#, r#""*""#),
        );
        for (t, u) in [
            (None, "root"),
            (None, "bob"),
            (Some("acme"), "tenant_admin"),
        ] {
            attach_to(&store, t, u, &pid);
        }
        let (pa, ta) = (HttpClient::new(&s, &pa_k), HttpClient::new(&s, &ta_k));
        let before = store.enforcement_mode();
        let body = r#"{"target":"policy_only","dry_run":false}"#;
        assert_eq!(ta.post("/admin/policies/migrate-mode", body).0, 403);
        assert_eq!(store.enforcement_mode(), before);
        assert_eq!(pa.post("/admin/policies/migrate-mode", body).0, 200);
        assert_eq!(store.enforcement_mode(), PolicyEnforcementMode::PolicyOnly);
    }
    #[test]
    fn b119_tenant_admin_cannot_write_global_policy_over_http() {
        let _env = lock_admin_env();
        let (s, store, pa_k, _) = server_with_users();
        let ta_k = api_key(&store, Some("acme"), "tenant_admin", Role::Admin);
        let (pa, ta) = (HttpClient::new(&s, &pa_k), HttpClient::new(&s, &ta_k));
        let pol = policy_json("b119-global", None, "Allow", r#""*""#, r#""*""#);
        assert!(
            ta.put("/admin/policies/b119-global", &pol).0 == 403
                && store.get_policy("b119-global").is_none()
        );
        assert!(
            pa.put("/admin/policies/b119-global", &pol).0 == 200
                && store.get_policy("b119-global").is_some()
        );
    }
    #[test]
    fn write_role_user_cannot_mint_an_api_key_for_another_principal() {
        let (s, store, _, wk) = server_with_users();
        let wtr = RouteClient(&s, &wk);
        for (body, expected) in [
            (r#"{"username":"root","name":"pivot","role":"admin"}"#, 403),
            (r#"{"username":"bob","name":"self","role":"admin"}"#, 403),
            (r#"{"username":"bob","name":"ci","role":"read"}"#, 201),
        ] {
            assert_eq!(wtr.raw("POST", "/auth/api-keys", body).status, expected);
        }
        let root_keys = store
            .list_users()
            .iter()
            .find(|u| u.username == "root")
            .map(|u| u.api_keys.len())
            .unwrap_or_default();
        assert_eq!(root_keys, 1);
    }
    #[test]
    fn b258_a_reader_can_query_over_http_and_changes_nothing() {
        for policies in [false, true] {
            let (s, store, ak, _) = server_with_users();
            let rk = api_key(&store, None, "eve", Role::Read);
            let (adm, rdr) = (RouteClient(&s, &ak), RouteClient(&s, &rk));
            let query = |c: RouteClient<'_>, sql: &str| {
                let r = c.raw(
                    "POST",
                    "/query",
                    &crate::json!({ "query": sql }).to_string_compact(),
                );
                (r.status, rtext(&r))
            };
            for sql in [
                "CREATE TABLE notes (id INTEGER, note TEXT)",
                "INSERT INTO notes (id, note) VALUES (700001, 'plain')",
                "CREATE TABLE hidden (id INTEGER, note TEXT)",
                "CREATE KV keys",
                "CREATE QUEUE jobs",
            ] {
                assert_eq!(query(adm, sql).0, 200);
            }
            if policies {
                store.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
                allow_p(&store, "eve", "eve", r#""select""#, r#""table:notes""#);
                grant_all(&store, None, "root", "all");
            }
            let read_body = r#"{"query":"SELECT id FROM notes"}"#;
            for p in ["/query", "/v1/query"] {
                let r = rdr.raw("POST", p, read_body);
                assert!(r.status == 200 && rtext(&r).contains("700001"));
            }
            assert_eq!(rdr.raw("POST", "/query/explain", read_body).status, 200);
            if policies {
                assert_eq!(query(rdr, "SELECT id FROM hidden").0, 403);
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
                assert!(query(rdr, sql).0 >= 400);
            }
            assert_eq!(
                rdr.raw(
                    "POST",
                    "/collections/notes/rows",
                    r#"{"fields":{"id":3,"note":"x"}}"#
                )
                .status,
                401
            );
            let (_, txt) = query(adm, "SELECT id, note FROM notes");
            assert!(txt.contains("700001") && txt.contains("plain"));
            assert!(query(adm, "SELECT COUNT(*) AS n FROM notes WHERE id < 9")
                .1
                .contains("\"n\":0"));
        }
    }
    #[test]
    fn b285_every_user_changes_their_own_password_over_http() {
        let (s, store, ak, wk) = server_with_users();
        store.create_user("eve", "old", Role::Read).unwrap();
        store.create_user("ann", "platform", Role::Read).unwrap();
        store
            .create_user_in_tenant(Some("acme"), "ann", "old", Role::Read)
            .unwrap();
        let change = |tok: &str, body: JsonValue| {
            RouteClient(&s, tok)
                .raw("POST", "/auth/change-password", &body.to_string_compact())
                .status
        };
        let login = |t: Option<&str>, u: &str, pw: &str| store.authenticate_in_tenant(t, u, pw);
        let own = |u: &str, old: &str| crate::json!({ "username": u, "old_password": old, "new_password": "new" });
        let eve = login(None, "eve", "old").unwrap().token;
        assert_eq!(
            (
                change(&eve, own("eve", "wrong")),
                change(&eve, own("bob", "pw")),
                change(&eve, own("eve", "old"))
            ),
            (400, 403, 200)
        );
        assert!(login(None, "eve", "new").is_ok() && login(None, "eve", "old").is_err());
        let ann = login(Some("acme"), "ann", "old").unwrap().token;
        let mut elsewhere = own("ann", "platform");
        if let JsonValue::Object(fields) = &mut elsewhere {
            fields.insert("tenant_id".into(), JsonValue::Null);
        }
        assert_eq!(
            (change(&ann, elsewhere), change(&ann, own("ann", "old"))),
            (400, 200)
        );
        assert!(
            login(Some("acme"), "ann", "new").is_ok() && login(None, "ann", "platform").is_ok()
        );
        assert_eq!(
            (
                change(&wk, own("ann", "platform")),
                change(&ak, own("ann", "platform"))
            ),
            (403, 200)
        );
        assert!(login(None, "ann", "new").is_ok());
    }
    #[test]
    fn a_new_user_gets_no_result_cached_for_a_deleted_one_with_its_name() {
        let (s, store, ak, wk) = server_with_users();
        for sql in [
            "CREATE TABLE pay (id INT, secret TEXT)",
            "INSERT INTO pay (id, secret) VALUES (1, 'CANARY')",
        ] {
            s.runtime.execute_query(sql).expect(sql);
        }
        allow_p(&store, "bob", "bob", r#""select""#, r#""*""#);
        allow_p(&store, "root", "root", r#""user:delete""#, r#""*""#);
        store.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
        let read = |k: &str| {
            rtext(&RouteClient(&s, k).raw(
                "POST",
                "/query",
                r#"{"query":"SELECT secret FROM pay"}"#,
            ))
        };
        for _ in 0..3 {
            assert!(read(&wk).contains("CANARY"));
        }
        assert_eq!(
            RouteClient(&s, &ak).raw_st("DELETE", "/auth/users/bob", ""),
            200
        );
        let new_key = api_key(&store, None, "bob", Role::Write);
        assert!(!read(&new_key).contains("CANARY"));
    }
    #[test]
    fn unauthenticated_callers_cannot_create_or_delete_principals() {
        let (s, store, _, _) = server_with_users();
        let anon = RouteClient(&s, "");
        let created = anon.raw(
            "POST",
            "/auth/users",
            r#"{"username":"evil","password":"pw","role":"admin"}"#,
        );
        assert!(
            matches!(created.status, 401 | 403)
                && !store.list_users().iter().any(|u| u.username == "evil")
        );
        let deleted = anon.raw("DELETE", "/auth/users/root", "");
        assert!(
            matches!(deleted.status, 401 | 403)
                && store.list_users().iter().any(|u| u.username == "root")
        );
    }
    #[test]
    fn b118a_http_x_reddb_read_only_header_enforces_403_and_isolates_rw_sibling() {
        let rt = RedDBRuntime::mem();
        rt.exec("CREATE TABLE http_b118a (id INTEGER PRIMARY KEY, val TEXT)");
        rt.exec("INSERT INTO http_b118a (id, val) VALUES (1, 'seed')");
        let s = RedDBServer::new(rt);
        let req_st = |m: &str, p: &str, b: &str, ro: bool| {
            let mut req = json_req(m, p, b, "");
            if ro {
                req.headers
                    .insert("x-reddb-read-only".into(), "true".into());
            }
            s.route(req).status
        };
        assert_eq!(req_st("GET", "/health", "", true), 200);
        assert_eq!(
            req_st(
                "POST",
                "/query",
                r#"{"query":"SELECT id, val FROM http_b118a WHERE id = 1"}"#,
                true
            ),
            200
        );
        for blocked in [
            "INSERT INTO http_b118a (id, val) VALUES (2, 'blocked')",
            "UPDATE http_b118a SET val = 'mut' WHERE id = 1",
            "DELETE FROM http_b118a WHERE id = 1",
            "CREATE TABLE http_b118a_blocked (id INTEGER PRIMARY KEY)",
            "BEGIN READ WRITE",
        ] {
            let body = crate::json!({ "query": blocked }).to_string();
            assert_eq!(req_st("POST", "/query", &body, true), 403);
        }
        for (m, p, b) in [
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
            assert_eq!(req_st(m, p, b, true), 403);
        }
        let mut sreq = input_stream_request("{\"target\":\"http_b118a\"}\n");
        sreq.headers
            .insert("x-reddb-read-only".into(), "true".into());
        assert!(String::from_utf8_lossy(&dispatch_streaming(&s, &sreq)).starts_with("HTTP/1.1 403"));
        assert_eq!(
            req_st(
                "POST",
                "/query",
                r#"{"query":"INSERT INTO http_b118a (id, val) VALUES (2, 'rw-ok')"}"#,
                false
            ),
            200
        );
        let count = s.runtime.exec("SELECT COUNT(*) AS n FROM http_b118a");
        assert_eq!(count.result.records[0].get("n"), Some(&Value::Integer(2)));
    }
}

fn decode_kv_pair(collection: &str, key: &str) -> Option<(String, String)> {
    let (collection, key) = (collection.trim_matches('/'), key.trim_matches('/'));
    if collection.is_empty() || key.is_empty() {
        return None;
    }
    Some((
        percent_decode_path_segment(collection).ok()?,
        percent_decode_path_segment(key).ok()?,
    ))
}

fn collection_kv_invalidate_tags_path(path: &str) -> Option<&str> {
    let collection = path
        .strip_prefix("/collections/")?
        .strip_suffix("/kvs/invalidate_tags")?
        .trim_matches('/');
    (!collection.is_empty()).then_some(collection)
}

fn collection_kv_path(path: &str) -> Option<(String, String)> {
    let (collection, rest) = path.strip_prefix("/collections/")?.split_once("/kvs/")?;
    decode_kv_pair(collection, rest)
}

fn collection_kv_watch_path(path: &str) -> Option<(String, String)> {
    let trimmed = path.strip_prefix("/collections/")?;
    let (collection, rest) = trimmed
        .split_once("/kv/")
        .or_else(|| trimmed.split_once("/kvs/"))?;
    decode_kv_pair(collection, rest.strip_suffix("/watch")?)
}

fn is_ndjson_media_type(part: &str) -> bool {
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
}

pub(crate) fn content_type_is_ndjson(headers: &BTreeMap<String, String>) -> bool {
    headers
        .get("content-type")
        .is_some_and(|raw| is_ndjson_media_type(raw))
}

pub(crate) fn wants_ndjson_response(headers: &BTreeMap<String, String>) -> bool {
    headers
        .get("accept")
        .is_some_and(|raw| raw.split(',').any(is_ndjson_media_type))
}

pub(crate) fn principal_for(headers: &BTreeMap<String, String>) -> String {
    match extract_bearer(headers) {
        Some(token) => crate::runtime::quota_bucket::token_caller(token),
        None => crate::runtime::quota_bucket::ANONYMOUS_CALLER.to_string(),
    }
}

pub(crate) fn stream_capacity_refusal_response(err: &AcquireError) -> HttpResponse {
    let mut error_obj = crate::json_map!({
        "code": err.code().to_string(),
        "message": crate::json_field::SerializedJsonField::tainted(&err.message()),
    });
    let (limit, current) = match err {
        AcquireError::GlobalExhausted { limit, current } => (*limit, *current),
        AcquireError::PrincipalExhausted {
            principal,
            limit,
            current,
        } => {
            error_obj.insert(
                "principal".to_string(),
                crate::json_field::SerializedJsonField::tainted(principal),
            );
            (*limit, *current)
        }
    };
    error_obj.insert("limit".to_string(), JsonValue::Number(limit as f64));
    error_obj.insert("current".to_string(), JsonValue::Number(current as f64));
    with_retry_after(
        json_response(
            429,
            crate::json!({ "ok": false, "error": JsonValue::Object(error_obj) }),
        ),
        1,
    )
}

pub(crate) fn principal_inflight_refusal_response(
    err: &PrincipalCapExceeded,
    retry_after_secs: u64,
) -> HttpResponse {
    let error_obj = crate::json_map!({
        "code": PRINCIPAL_INFLIGHT_CODE.to_string(),
        "message": "per-principal in-flight request cap exceeded",
        "principal": crate::json_field::SerializedJsonField::tainted(&err.principal),
        "limit": err.limit as f64,
        "current": err.current as f64,
    });
    with_retry_after(
        json_response(
            429,
            crate::json!({
                "ok": false,
                "error": JsonValue::Object(error_obj),
                "retry_after_secs": retry_after_secs as f64,
            }),
        ),
        retry_after_secs,
    )
}

fn generic_collection_names(method: &str, path: &str) -> Vec<String> {
    let mut names: Vec<String> = RedDBServer::discovered_route(method, path)
        .and_then(|m| m.params.get("collection").cloned())
        .into_iter()
        .collect();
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

fn red_config_collection_guard(method: &str, path: &str, reader: bool) -> Option<HttpResponse> {
    let names = generic_collection_names(method, path);
    if names
        .iter()
        .any(|n| crate::runtime::impl_kv::is_retired_config_alias(n))
    {
        return Some(json_error(
            403,
            crate::runtime::impl_kv::retired_config_alias_error().to_string(),
        ));
    }
    if !names
        .iter()
        .any(|n| crate::runtime::impl_kv::is_red_config_name(n))
        || (matches!(method, "GET" | "HEAD") && reader)
    {
        return None;
    }
    Some(json_error(
        403,
        "permission denied: red.config is a system collection; read it with SHOW CONFIG or GET /config, write it with SET CONFIG or PUT /config/{key}",
    ))
}

pub(crate) fn read_admin_token() -> Option<String> {
    crate::utils::guarding_secret("RED_ADMIN_TOKEN")
}
