use super::*;
use crate::runtime::query_request::{
    PreparedId, PreparedRegistry, QueryRequest, QueryRequestExecutor,
};
use std::collections::VecDeque;

const HTTP_PREPARED_CACHE_CAPACITY: usize = 512;
const HTTP_PREPARED_MAX_SQL_BYTES: usize = 4_096;

#[derive(Debug, Clone, Copy)]
struct CachedHttpPrepared {
    id: PreparedId,
    ddl_epoch: u64,
    parameter_count: usize,
}

#[derive(Default)]
struct HttpPreparedIndex {
    by_sql: HashMap<String, CachedHttpPrepared>,
    fifo: VecDeque<(PreparedId, String)>,
}

/// Bounded server-wide prepared-statement AST cache for HTTP `/query` requests.
///
/// Caches only the unbound parser syntax tree (via [`PreparedRegistry::prepare`])
/// keyed by exact SQL text and stamped with `runtime.ddl_epoch()`. Tenant,
/// authorization, RLS, view resolution, and MVCC snapshot isolation remain
/// per-request inside `StatementExecutionFrame`. Any DDL bumps `ddl_epoch`,
/// immediately invalidating stale entries.
pub(crate) struct HttpPreparedPlanCache {
    registry: PreparedRegistry,
    index: parking_lot::RwLock<HttpPreparedIndex>,
    capacity: usize,
    #[cfg(test)]
    hits: AtomicU64,
    #[cfg(test)]
    misses: AtomicU64,
}

impl HttpPreparedPlanCache {
    pub(crate) fn new() -> Arc<Self> {
        Self::with_capacity(HTTP_PREPARED_CACHE_CAPACITY)
    }

    pub(crate) fn with_capacity(capacity: usize) -> Arc<Self> {
        let capacity = capacity.max(1);
        let registry_capacity = capacity.saturating_mul(2).max(2);
        let registry = PreparedRegistry::with_capacity(registry_capacity)
            .expect("invariant: HTTP prepared cache capacity is non-zero");
        Arc::new(Self {
            registry,
            index: parking_lot::RwLock::new(HttpPreparedIndex::default()),
            capacity,
            #[cfg(test)]
            hits: AtomicU64::new(0),
            #[cfg(test)]
            misses: AtomicU64::new(0),
        })
    }

    pub(crate) fn registry(&self) -> &PreparedRegistry {
        &self.registry
    }

    fn lookup_or_prepare(&self, runtime: &RedDBRuntime, sql: &str) -> Option<CachedHttpPrepared> {
        if !self.registry.is_enabled() {
            return None;
        }
        let current_epoch = runtime.ddl_epoch();
        {
            let index = self.index.read();
            if let Some(&entry) = index.by_sql.get(sql) {
                if entry.ddl_epoch == current_epoch {
                    #[cfg(test)]
                    self.hits.fetch_add(1, Ordering::Relaxed);
                    return Some(entry);
                }
            }
        }

        let prepared = self.registry.prepare(runtime, sql).ok()?;
        let prepared_epoch = self
            .registry
            .ddl_epoch(prepared.id)
            .unwrap_or(current_epoch);
        let new_entry = CachedHttpPrepared {
            id: prepared.id,
            ddl_epoch: prepared_epoch,
            parameter_count: prepared.parameter_count,
        };

        let mut index = self.index.write();
        if let Some(&existing) = index.by_sql.get(sql) {
            if existing.ddl_epoch >= new_entry.ddl_epoch
                && existing.ddl_epoch == runtime.ddl_epoch()
            {
                self.registry.release(new_entry.id);
                #[cfg(test)]
                self.hits.fetch_add(1, Ordering::Relaxed);
                return Some(existing);
            }
            self.registry.release(existing.id);
        }

        while index.by_sql.len() >= self.capacity {
            let Some((old_id, old_sql)) = index.fifo.pop_front() else {
                break;
            };
            let should_remove = index
                .by_sql
                .get(&old_sql)
                .is_some_and(|entry| entry.id == old_id);
            if should_remove {
                index.by_sql.remove(&old_sql);
            }
        }
        if index.fifo.len() > self.capacity.saturating_mul(4) {
            let HttpPreparedIndex { by_sql, fifo } = &mut *index;
            fifo.retain(|(id, cached_sql)| {
                by_sql.get(cached_sql).is_some_and(|entry| entry.id == *id)
            });
        }

        let owned_sql = sql.to_string();
        index.by_sql.insert(owned_sql.clone(), new_entry);
        index.fifo.push_back((new_entry.id, owned_sql));
        #[cfg(test)]
        self.misses.fetch_add(1, Ordering::Relaxed);
        Some(new_entry)
    }

    fn invalidate(&self, sql: &str) {
        let mut index = self.index.write();
        if let Some(old) = index.by_sql.remove(sql) {
            self.registry.release(old.id);
        }
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.index.read().by_sql.len()
    }

    #[cfg(test)]
    fn stats(&self) -> (u64, u64) {
        (
            self.hits.load(Ordering::Relaxed),
            self.misses.load(Ordering::Relaxed),
        )
    }
}

fn is_http_prepared_cache_eligible(
    sql: &str,
    params_len: usize,
    stream_ask: bool,
    clustered: bool,
) -> bool {
    if stream_ask || params_len == 0 || sql.len() > HTTP_PREPARED_MAX_SQL_BYTES {
        return false;
    }
    let trimmed = sql.trim_start();
    let first_word = trimmed
        .split(|c: char| !c.is_ascii_alphabetic())
        .next()
        .unwrap_or("");
    let is_select = first_word.eq_ignore_ascii_case("SELECT");
    if !is_select
        && !first_word.eq_ignore_ascii_case("INSERT")
        && !first_word.eq_ignore_ascii_case("UPDATE")
        && !first_word.eq_ignore_ascii_case("DELETE")
    {
        return false;
    }
    // Preserve the single-node compiled hash-index point lookup fast path
    // (`try_fast_param_indexed_lookup`), which handles 1-param local SELECTs.
    if !clustered && is_select && params_len == 1 {
        return false;
    }
    let bytes = trimmed.as_bytes();
    if bytes.contains(&b'$') {
        let contains_ci = |needle: &[u8]| {
            bytes
                .windows(needle.len())
                .any(|window| window.eq_ignore_ascii_case(needle))
        };
        if contains_ci(b"$config")
            || contains_ci(b"$secret")
            || contains_ci(b"$red.secret")
            || contains_ci(b"$kv")
        {
            return false;
        }
    }
    true
}

impl RedDBServer {
    pub(crate) fn handle_query(&self, body: Vec<u8>) -> HttpResponse {
        self.handle_query_with_format(
            body,
            crate::presentation::query_result_toon::QueryResponseFormat::Json,
        )
    }

    pub(crate) fn handle_query_with_format(
        &self,
        body: Vec<u8>,
        format: crate::presentation::query_result_toon::QueryResponseFormat,
    ) -> HttpResponse {
        let empty_headers = BTreeMap::new();
        let empty_query = BTreeMap::new();
        self.handle_query_with_http_context(body, format, &empty_headers, &empty_query)
    }

    pub(crate) fn handle_query_with_http_context(
        &self,
        body: Vec<u8>,
        format: crate::presentation::query_result_toon::QueryResponseFormat,
        headers: &BTreeMap<String, String>,
        query_params: &BTreeMap<String, String>,
    ) -> HttpResponse {
        let request = match extract_query_request_with_http_context(&body, headers, query_params) {
            Ok(request) => request,
            Err(response) => return response,
        };
        let ParsedQueryRequest {
            query,
            entity_types,
            capabilities,
            commit_policy,
            params,
            operation_id,
            operation_created_at_ms,
            allow_partial_regions,
            range_trace,
            min_bookmark,
            bookmark_wait_timeout_ms,
            causal_fallback,
        } = request;
        let request_options = crate::runtime::QueryRequestOptions {
            operation_id,
            operation_created_at_ms,
            allow_partial_regions,
            range_trace,
            min_bookmark,
            bookmark_wait_timeout_ms,
            causal_fallback,
        };
        let stream_ask = is_stream_ask_query(&query);
        let params = params.unwrap_or_default();

        let started = tracing::enabled!(target: "reddb::http::query", tracing::Level::TRACE)
            .then(std::time::Instant::now);
        let metadata_scope =
            crate::runtime::QueryExecutionMetadataScope::enter(request_options.clone());
        let executor =
            QueryRequestExecutor::new(&self.runtime, self.http_prepared_cache.registry());

        #[cfg(not(target_family = "wasm"))]
        let clustered = self.runtime.cluster_coordinator().is_some();
        #[cfg(target_family = "wasm")]
        let clustered = false;

        let exec_result =
            if is_http_prepared_cache_eligible(&query, params.len(), stream_ask, clustered) {
                if let Some(cached) = self
                    .http_prepared_cache
                    .lookup_or_prepare(&self.runtime, &query)
                {
                    if cached.parameter_count == params.len() {
                        let mut prepared_req = QueryRequest::prepared(cached.id, params);
                        if let Some(commit_policy) = commit_policy {
                            prepared_req = prepared_req.with_commit_policy(commit_policy);
                        }
                        match executor.bind(prepared_req) {
                            Ok(bound) => executor.execute_bound(bound),
                            Err(bind_err) => {
                                if matches!(
                                    &bind_err,
                                    RedDBError::Query(msg)
                                        if msg == "prepared_needs_replan"
                                            || msg == "prepared statement not found or expired"
                                ) {
                                    self.http_prepared_cache.invalidate(&query);
                                }
                                let retry_params = extract_query_request(&body)
                                    .ok()
                                    .and_then(|req| req.params)
                                    .unwrap_or_default();
                                let mut sql_req = QueryRequest::sql(query, retry_params);
                                if let Some(commit_policy) = commit_policy {
                                    sql_req = sql_req.with_commit_policy(commit_policy);
                                }
                                executor.execute(sql_req)
                            }
                        }
                    } else {
                        let mut sql_req = QueryRequest::sql(query, params);
                        if let Some(commit_policy) = commit_policy {
                            sql_req = sql_req.with_commit_policy(commit_policy);
                        }
                        executor.execute(sql_req)
                    }
                } else {
                    let mut sql_req = QueryRequest::sql(query, params);
                    if let Some(commit_policy) = commit_policy {
                        sql_req = sql_req.with_commit_policy(commit_policy);
                    }
                    executor.execute(sql_req)
                }
            } else {
                let mut sql_req = QueryRequest::sql(query, params);
                if let Some(commit_policy) = commit_policy {
                    sql_req = sql_req.with_commit_policy(commit_policy);
                }
                executor.execute(sql_req)
            };
        if let Some(started) = started {
            let active_operation_id = crate::runtime::current_query_request_options()
                .and_then(|options| options.operation_id);
            tracing::trace!(
                target: "reddb::http::query",
                engine_us = started.elapsed().as_micros() as u64,
                operation_id = active_operation_id.as_deref().unwrap_or(""),
                "query execution finished"
            );
        }
        let mut envelope_metadata = metadata_scope.finish();
        if !request_options.range_trace {
            envelope_metadata.range_trace = None;
        }
        let envelope_metadata_ref = (!envelope_metadata.is_empty()).then_some(&envelope_metadata);

        match exec_result {
            Ok(result) => {
                if stream_ask {
                    let response = ask_sse_response(&result);
                    if self
                        .runtime
                        .resource_limits()
                        .max_result_bytes
                        .is_some_and(|limit| limit > 0 && response.body.len() as u64 > limit)
                    {
                        return json_error(413, "query result exceeds max_result_bytes");
                    }
                    return response;
                }
                if result.statement_type == "select" {
                    use crate::presentation::query_result_json::write_http_query_json_with_metadata;
                    use crate::presentation::query_result_toon::{
                        write_runtime_query_toon, write_runtime_query_toonl, QueryResponseFormat,
                    };
                    use crate::runtime::memory_buffers::QueryBufferError;
                    let extra_headers = if format != QueryResponseFormat::Json {
                        crate::server::header_escape_guard::HeaderEscapeGuard::header_value(
                            "Accept",
                        )
                        .map(|v| vec![("Vary", v)])
                        .unwrap_or_default()
                    } else {
                        Vec::new()
                    };
                    return match self.runtime.serialize_query_json_with(|out| match format {
                        QueryResponseFormat::Json => write_http_query_json_with_metadata(
                            &result,
                            &entity_types,
                            &capabilities,
                            envelope_metadata_ref,
                            out,
                        ),
                        QueryResponseFormat::Toon => {
                            write_runtime_query_toon(&result, &entity_types, &capabilities, out)
                        }
                        QueryResponseFormat::Toonl => {
                            write_runtime_query_toonl(&result, &entity_types, &capabilities, out)
                        }
                    }) {
                        Ok(body) => HttpResponse {
                            status: 200,
                            body,
                            content_type: format.content_type(),
                            extra_headers,
                        },
                        Err(QueryBufferError::ResultLimit) => {
                            json_error(413, "query result exceeds max_result_bytes")
                        }
                        Err(QueryBufferError::MemoryBudget) => HttpResponse {
                            status: 507,
                            body: bytes::Bytes::from_static(
                                br#"{"ok":false,"error":{"code":"memory_limit_exceeded","message":"query response exceeds the shared memory budget"}}"#,
                            ),
                            content_type: "application/json",
                            extra_headers: Vec::new(),
                        },
                    };
                }
                // Acknowledgements follow committed DML/DDL. Do not turn a
                // successful write into a late memory-admission failure.
                use crate::presentation::query_result_json::write_runtime_query_json_with_metadata;
                use crate::presentation::query_result_toon::{
                    write_runtime_query_toon, write_runtime_query_toonl, QueryResponseFormat,
                };
                let mut body = String::with_capacity(match format {
                    QueryResponseFormat::Json => 384,
                    QueryResponseFormat::Toon | QueryResponseFormat::Toonl => 128,
                });
                match format {
                    QueryResponseFormat::Json => write_runtime_query_json_with_metadata(
                        &result,
                        &entity_types,
                        &capabilities,
                        envelope_metadata_ref,
                        &mut body,
                    ),
                    QueryResponseFormat::Toon => {
                        write_runtime_query_toon(&result, &entity_types, &capabilities, &mut body)
                    }
                    QueryResponseFormat::Toonl => {
                        write_runtime_query_toonl(&result, &entity_types, &capabilities, &mut body)
                    }
                }
                .expect("writing query response to String cannot fail");
                let extra_headers = if format != QueryResponseFormat::Json {
                    crate::server::header_escape_guard::HeaderEscapeGuard::header_value("Accept")
                        .map(|v| vec![("Vary", v)])
                        .unwrap_or_default()
                } else {
                    Vec::new()
                };
                HttpResponse {
                    status: 200,
                    body: body.into_bytes().into(),
                    content_type: format.content_type(),
                    extra_headers,
                }
            }
            Err(err) => {
                if stream_ask {
                    return ask_sse_error_response(&err);
                }
                if let crate::api::RedDBError::Validation {
                    message,
                    validation,
                } = &err
                {
                    if validation
                        .get("code")
                        .and_then(crate::json::Value::as_str)
                        .is_some_and(|code| code == "INVALID_PARAMS")
                    {
                        return json_error_code(400, "INVALID_PARAMS", message.clone());
                    }
                }
                if let crate::api::RedDBError::Validation {
                    message,
                    validation,
                } = &err
                {
                    let mut object = crate::json::Map::new();
                    object.insert("ok".to_string(), crate::json::Value::Bool(false));
                    object.insert(
                        "error".to_string(),
                        crate::json_field::SerializedJsonField::tainted(message),
                    );
                    object.insert("validation".to_string(), validation.clone());
                    return json_response(422, crate::json::Value::Object(object));
                }
                use crate::cluster::live_coordinator::{
                    CLUSTER_NOT_READY, FORWARD_UNCERTAIN, MIRROR_QUORUM_UNAVAILABLE,
                    OWNER_UNAVAILABLE, SCATTER_UNAVAILABLE,
                };
                match &err {
                    RedDBError::ReadOnly(msg) if msg == CLUSTER_NOT_READY => {
                        return json_error_code(503, "cluster_unavailable", msg);
                    }
                    RedDBError::Query(msg)
                        if msg == OWNER_UNAVAILABLE
                            || msg == MIRROR_QUORUM_UNAVAILABLE
                            || msg == SCATTER_UNAVAILABLE =>
                    {
                        return json_error_code(503, "cluster_unavailable", msg);
                    }
                    RedDBError::Query(msg) if msg == FORWARD_UNCERTAIN => {
                        return json_error_code(504, "forward_uncertain", msg);
                    }
                    RedDBError::CommitUncertain { .. } => {
                        return json_error_code(504, "commit_uncertain", err.to_string());
                    }
                    _ => {}
                }
                if let RedDBError::MovedRedirect(moved) = &err {
                    let encoded_bytes = reddb_wire::encode_moved_redirect(moved);
                    let encoded_str = String::from_utf8(encoded_bytes).unwrap_or_default();
                    let moved_val =
                        crate::json::from_str(&encoded_str).unwrap_or(crate::json::Value::Null);
                    let mut object = crate::json::Map::new();
                    object.insert("ok".to_string(), crate::json::Value::Bool(false));
                    object.insert(
                        "code".to_string(),
                        crate::json::Value::String(reddb_wire::MOVED_CODE.to_string()),
                    );
                    object.insert(
                        "error".to_string(),
                        crate::json_field::SerializedJsonField::tainted(&err.to_string()),
                    );
                    object.insert("moved".to_string(), moved_val);
                    let mut response = json_response(421, crate::json::Value::Object(object));
                    if let Ok(header_val) =
                        crate::server::header_escape_guard::HeaderEscapeGuard::header_value(
                            &encoded_str,
                        )
                    {
                        response.extra_headers.push(("X-RedDB-Moved", header_val));
                    }
                    return response;
                }
                // Issue #769 — an aggregating executor blew its
                // materialization ceiling. Emit a structured envelope so
                // the client can branch on the code and read which limit
                // fired without parsing the (operator-controlled)
                // message: `{ ok, error: { code, executor, limit,
                // current, message } }`.
                if let crate::api::RedDBError::MaterializationLimitExceeded {
                    executor,
                    limit,
                    current,
                } = &err
                {
                    let mut error_obj = crate::json::Map::new();
                    error_obj.insert(
                        "code".to_string(),
                        crate::json::Value::String(
                            if *executor
                                == crate::runtime::owned_query_result::SHARED_RESULT_EXECUTOR
                            {
                                "memory_limit_exceeded"
                            } else {
                                "materialization_limit_exceeded"
                            }
                            .to_string(),
                        ),
                    );
                    error_obj.insert(
                        "executor".to_string(),
                        crate::json::Value::String((*executor).to_string()),
                    );
                    error_obj.insert(
                        "limit".to_string(),
                        crate::json::Value::Number(*limit as f64),
                    );
                    error_obj.insert(
                        "current".to_string(),
                        crate::json::Value::Number(*current as f64),
                    );
                    error_obj.insert(
                        "message".to_string(),
                        crate::json_field::SerializedJsonField::tainted(&err.to_string()),
                    );
                    let mut object = crate::json::Map::new();
                    object.insert("ok".to_string(), crate::json::Value::Bool(false));
                    object.insert("error".to_string(), crate::json::Value::Object(error_obj));
                    return json_response(507, crate::json::Value::Object(object));
                }
                let (status, msg) = map_runtime_error(&err);
                json_error(status, msg)
            }
        }
    }

    pub(crate) fn handle_query_explain(&self, body: Vec<u8>) -> HttpResponse {
        let query = match extract_query(&body) {
            Ok(query) => query,
            Err(response) => return response,
        };

        match self.runtime.explain(ExplainQueryInput { query }) {
            Ok(result) => {
                let universal_mode =
                    crate::presentation::query_plan_json::logical_plan_uses_universal_mode(
                        &result.logical_plan.root,
                    );
                let query_capability = if universal_mode {
                    "multi"
                } else {
                    crate::presentation::query_result_json::query_mode_capability(result.mode)
                };
                json_response(
                    200,
                    crate::presentation::query_plan_json::query_explain_json(
                        &result,
                        crate::presentation::query_result_json::query_mode_name(result.mode),
                        Some(query_capability),
                        true,
                        universal_mode,
                    ),
                )
            }
            Err(err) => json_error(400, err.to_string()),
        }
    }

    pub(crate) fn handle_similar(&self, collection: &str, body: Vec<u8>) -> HttpResponse {
        let payload = match parse_json_body(&body) {
            Ok(payload) => payload,
            Err(response) => return response,
        };
        let input = match crate::application::query_payload::parse_similar_search_input(
            collection.to_string(),
            &payload,
        ) {
            Ok(input) => input,
            Err(err) => return json_error(400, err.to_string()),
        };
        let response_collection = input.collection.clone();
        let k = input.k;
        let min_score = input.min_score;

        match self.runtime.search_similar_input(input) {
            Ok(results) => json_response(
                200,
                crate::presentation::query_json::similar_results_json(
                    &response_collection,
                    k,
                    min_score,
                    &results,
                    crate::presentation::entity_json::entity_json,
                ),
            ),
            Err(err) => json_error(400, err.to_string()),
        }
    }

    pub(crate) fn handle_ivf_search(&self, collection: &str, body: Vec<u8>) -> HttpResponse {
        let payload = match parse_json_body(&body) {
            Ok(payload) => payload,
            Err(response) => return response,
        };
        let input = match crate::application::query_payload::parse_ivf_search_input(
            collection.to_string(),
            &payload,
        ) {
            Ok(input) => input,
            Err(err) => return json_error(400, err.to_string()),
        };

        match self.runtime.search_ivf_input(input) {
            Ok(result) => json_response(
                200,
                crate::presentation::query_json::runtime_ivf_json(
                    &result,
                    crate::presentation::entity_json::entity_json,
                ),
            ),
            Err(err) => json_error(400, err.to_string()),
        }
    }

    pub(crate) fn handle_hybrid_search(&self, body: Vec<u8>) -> HttpResponse {
        let payload = match parse_json_body(&body) {
            Ok(payload) => payload,
            Err(response) => return response,
        };
        let input = match crate::application::query_payload::parse_hybrid_search_input(
            &payload,
            "hybrid search",
        ) {
            Ok(input) => input,
            Err(err) => return json_error(400, err.to_string()),
        };
        let selection = crate::presentation::query_view::search_selection_json(
            &input.entity_types,
            &input.capabilities,
        );

        match self.runtime.search_hybrid_input(input) {
            Ok(result) => json_response(
                200,
                crate::presentation::query_json::dsl_query_result_json(
                    &result,
                    selection,
                    |item| {
                        crate::presentation::query_json::scored_match_json(
                            item,
                            crate::presentation::entity_json::entity_json,
                        )
                    },
                ),
            ),
            Err(err) => json_error(400, err.to_string()),
        }
    }

    pub(crate) fn handle_universal_search(&self, body: Vec<u8>) -> HttpResponse {
        let payload = match parse_json_body(&body) {
            Ok(payload) => payload,
            Err(response) => return response,
        };
        let input = match crate::application::query_payload::parse_unified_search_input(&payload) {
            Ok(input) => input,
            Err(err) => return json_error(400, err.to_string()),
        };

        match input {
            crate::application::query_payload::UnifiedSearchInput::Hybrid(input) => {
                let selection = crate::presentation::query_view::search_selection_json(
                    &input.entity_types,
                    &input.capabilities,
                );
                match self.runtime.search_hybrid_input(input) {
                    Ok(result) => json_response(
                        200,
                        crate::presentation::query_json::dsl_query_result_json(
                            &result,
                            selection,
                            |item| {
                                crate::presentation::query_json::scored_match_json(
                                    item,
                                    crate::presentation::entity_json::entity_json,
                                )
                            },
                        ),
                    ),
                    Err(err) => json_error(400, err.to_string()),
                }
            }
            crate::application::query_payload::UnifiedSearchInput::Multimodal(input) => {
                let selection = crate::presentation::query_view::search_selection_json(
                    &input.entity_types,
                    &input.capabilities,
                );
                match self.runtime.search_multimodal_input(input) {
                    Ok(result) => json_response(
                        200,
                        crate::presentation::query_json::dsl_query_result_json(
                            &result,
                            selection,
                            |item| {
                                crate::presentation::query_json::scored_match_json(
                                    item,
                                    crate::presentation::entity_json::entity_json,
                                )
                            },
                        ),
                    ),
                    Err(err) => json_error(400, err.to_string()),
                }
            }
            crate::application::query_payload::UnifiedSearchInput::Index(input) => {
                let selection = crate::presentation::query_view::search_selection_json(
                    &input.entity_types,
                    &input.capabilities,
                );
                match self.runtime.search_index_input(input) {
                    Ok(result) => json_response(
                        200,
                        crate::presentation::query_json::dsl_query_result_json(
                            &result,
                            selection,
                            |item| {
                                crate::presentation::query_json::scored_match_json(
                                    item,
                                    crate::presentation::entity_json::entity_json,
                                )
                            },
                        ),
                    ),
                    Err(err) => json_error(400, err.to_string()),
                }
            }
        }
    }

    pub(crate) fn handle_text_search(&self, body: Vec<u8>) -> HttpResponse {
        let payload = match parse_json_body(&body) {
            Ok(payload) => payload,
            Err(response) => return response,
        };
        let input = match crate::application::query_payload::parse_text_search_input(&payload) {
            Ok(input) => input,
            Err(err) => return json_error(400, err.to_string()),
        };
        let selection = crate::presentation::query_view::search_selection_json(
            &input.entity_types,
            &input.capabilities,
        );

        match self.runtime.search_text_input(input) {
            Ok(result) => json_response(
                200,
                crate::presentation::query_json::dsl_query_result_json(
                    &result,
                    selection,
                    |item| {
                        crate::presentation::query_json::scored_match_json(
                            item,
                            crate::presentation::entity_json::entity_json,
                        )
                    },
                ),
            ),
            Err(err) => json_error(400, err.to_string()),
        }
    }

    pub(crate) fn handle_context_search(&self, body: Vec<u8>) -> HttpResponse {
        let payload = match parse_json_body(&body) {
            Ok(payload) => payload,
            Err(response) => return response,
        };
        let input = match crate::application::query_payload::parse_context_search_input(&payload) {
            Ok(input) => input,
            Err(err) => return json_error(400, err.to_string()),
        };

        match self.runtime.search_context_input(input) {
            Ok(result) => json_response(
                200,
                crate::presentation::query_json::context_search_result_json(&result),
            ),
            Err(err) => json_error(400, err.to_string()),
        }
    }

    pub(crate) fn handle_multimodal_search(&self, body: Vec<u8>) -> HttpResponse {
        let payload = match parse_json_body(&body) {
            Ok(payload) => payload,
            Err(response) => return response,
        };
        let input = match crate::application::query_payload::parse_multimodal_search_input(&payload)
        {
            Ok(input) => input,
            Err(err) => return json_error(400, err.to_string()),
        };
        let selection = crate::presentation::query_view::search_selection_json(
            &input.entity_types,
            &input.capabilities,
        );

        match self.runtime.search_multimodal_input(input) {
            Ok(result) => json_response(
                200,
                crate::presentation::query_json::dsl_query_result_json(
                    &result,
                    selection,
                    |item| {
                        crate::presentation::query_json::scored_match_json(
                            item,
                            crate::presentation::entity_json::entity_json,
                        )
                    },
                ),
            ),
            Err(err) => json_error(400, err.to_string()),
        }
    }

    /// Issue #760 — output-stream MVP. NDJSON over HTTP/1.1
    /// chunked encoding. Wraps the existing materialising
    /// [`UnifiedResult`] (the shim slice per ADR 0029): server memory
    /// is unchanged, but the client sees rows arrive incrementally as
    /// the chunk producer flushes its N × 16 KiB production buffer.
    ///
    /// Wire shape (per row):  `{"row": {…projected values…}}\n`
    /// Terminal envelope:     `{"end":  {row_count, lease_handle, snapshot_lsn}}\n`
    /// Mid-stream errors:     `{"error":{code, message}}\n` followed by `{"end": …}`.
    ///
    /// Issue #767 / S8 — the terminal envelope carries `lease_handle`
    /// (opaque 128-bit hex) rather than the internal monotonic id.
    /// Audit events `stream.opened` and `stream.closed` are emitted
    /// around the body so operators can answer "did this stream
    /// outlive its bearer token" without parsing the body.
    ///
    /// Failure modes are differentiated:
    ///   * `OpenStream` time refusals (`stream_in_transaction_unsupported`)
    ///     return a non-streaming JSON response so the client can
    ///     distinguish "the server never accepted my stream" from
    ///     "the server accepted it then failed midway".
    ///   * Errors raised by the executor after headers have been sent
    ///     surface inside the NDJSON body — the HTTP status is already
    ///     200 OK on the wire, and the structured `{"error": …}` line
    ///     carries the failure detail.
    pub(crate) fn handle_query_ndjson_stream<W: std::io::Write>(
        &self,
        body: Vec<u8>,
        ctx: &crate::server::routing::StreamAuditCtx,
        mut execution_permit: Option<crate::transport::execution_admission::ExecutionPermit>,
        writer: &mut W,
    ) -> io::Result<()> {
        use crate::server::output_stream::{
            self, ChunkProducer, Clock, LeaseLookup, OpenStreamError, PrefixHasher, StreamConfig,
            SystemClock,
        };

        let request = match extract_query_request(&body) {
            Ok(req) => req,
            Err(response) => {
                response.write_to(writer)?;
                return writer.flush();
            }
        };
        let ParsedQueryRequest {
            query,
            entity_types,
            capabilities,
            ..
        } = request;

        // This transport also accepts DML. Do not turn a committed mutation's
        // acknowledgement into a read-budget failure. The executor retains its
        // own canonical result check for reads that require special lowering.
        let limits = self.runtime.resource_limits();
        let enabled = limits.read_execution_limits_enabled()
            || limits.max_result_bytes.is_some_and(|value| value > 0);
        let _query_budget = if enabled && is_budgeted_stream_read(&query) {
            match self.runtime.query_budget_scope() {
                Ok(scope) => Some(scope),
                Err(cause) => {
                    let (status, message) = map_runtime_error(&cause);
                    json_error(status, message).write_to(writer)?;
                    return writer.flush();
                }
            }
        } else {
            None
        };

        // Issue #766 / S7 — resume coordinator. Parse the optional
        // `resume` block from the body. When present, the request is
        // a resumption of a prior stream: the server must validate
        // resumability, lease freshness, and prefix-hash agreement
        // before delivering any rows.
        let resume_params = parse_resume_params(&body);

        // Acceptance criterion #4 — refuse OpenStream when a `BEGIN`
        // is active on the session. An HTTP request has its own
        // connection and starts outside any transaction, so this only
        // guards a caller that runs on a session's connection.
        let conn_id = crate::runtime::impl_core::current_connection_id();
        if self.runtime.connection_in_transaction(conn_id) {
            let err = OpenStreamError::TransactionActive;
            let response = json_error_code(409, err.code(), err.message());
            response.write_to(writer)?;
            return writer.flush();
        }

        let clock = SystemClock;
        let config = match StreamConfig::load(&self.runtime) {
            Ok(config) => config,
            Err(error) => {
                let (status, message) = map_runtime_error(&error);
                json_error_code(status, "stream_config_unavailable", message).write_to(writer)?;
                return writer.flush();
            }
        };
        let resumable = output_stream::assess_resumability(&query);

        // For a resume request, the snapshot_lsn comes from the client
        // (the original OpenAck); for a fresh open we capture
        // `cdc_current_lsn()` exactly as before.
        let snapshot_lsn = resume_params
            .as_ref()
            .map(|r| r.snapshot_lsn)
            .unwrap_or_else(|| self.runtime.cdc_current_lsn());
        let lease = output_stream::open_stream(config, snapshot_lsn, false, &clock)
            .expect("OpenStream succeeds once the in-transaction gate has passed");

        // Issue #767 / S8 — emit `stream.opened` audit event with the
        // opaque handle, principal, snapshot lsn, and query hash. The
        // emit is non-blocking; audit failures never terminate a
        // stream that would otherwise succeed.
        let query_hash = query_hash_prefix(&query);
        crate::server::output_stream::audit_stream_opened(
            &self.runtime,
            &lease.lease_handle,
            ctx.principal,
            snapshot_lsn,
            &query_hash,
        );
        // Issue #767 / S8 — if the bearer token is a JWT whose `exp`
        // falls before the lease's snapshot-TTL deadline, the stream
        // *will* outlive the credential. Emit the dedicated audit
        // event so compliance reviewers can answer "did we serve
        // reads after the token expired" without log archaeology.
        let token_expiry_emitted =
            maybe_audit_token_expired_during_lease(&self.runtime, ctx, &lease, clock.now_ms());

        output_stream::write_chunked_response_header(writer, 200, "application/x-ndjson")?;

        let mut producer = ChunkProducer::new(&config, &clock);
        let mut row_count: u64 = 0;
        let mut stream_error: Option<(String, String)> = None;
        let mut close_reason = crate::server::output_stream::CloseReason::Ok;
        let _ = token_expiry_emitted;
        // Resume requests defer registry record until after validation;
        // fresh opens record immediately so a subsequent resume can find
        // them.
        if resume_params.is_none() {
            self.lease_registry
                .record(snapshot_lsn, lease.opened_at_ms, config.snapshot_ttl_ms);
        }

        {
            let mut flush = |bytes: &[u8]| -> io::Result<()> {
                crate::server::output_stream::write_chunk(writer, bytes)
            };

            // Issue #766 — every stream opens with an `open_ack`
            // envelope so the client learns `lease_id`, `snapshot_lsn`,
            // and `resumable` before any rows arrive.
            {
                let mut envelope = crate::json::Map::new();
                let mut payload = crate::json::Map::new();
                payload.insert(
                    "lease_id".to_string(),
                    crate::json::Value::Number(lease.id as f64),
                );
                payload.insert(
                    "snapshot_lsn".to_string(),
                    crate::json::Value::Number(lease.snapshot_lsn as f64),
                );
                payload.insert("resumable".to_string(), crate::json::Value::Bool(resumable));
                envelope.insert("open_ack".to_string(), crate::json::Value::Object(payload));
                let mut line = crate::json::Value::Object(envelope).to_string_compact();
                line.push('\n');
                producer.push_line(line.as_bytes(), &mut flush)?;
            }

            // Validate resume preconditions before re-executing.
            if let Some(rp) = resume_params.as_ref() {
                if !resumable {
                    stream_error = Some((
                        "not_resumable".to_string(),
                        "query plan is not resumable".to_string(),
                    ));
                    close_reason = crate::server::output_stream::CloseReason::Error;
                } else {
                    match self.lease_registry.lookup(rp.snapshot_lsn, clock.now_ms()) {
                        LeaseLookup::Expired | LeaseLookup::Unknown => {
                            stream_error = Some((
                                "snapshot_expired".to_string(),
                                "stream snapshot pin TTL elapsed".to_string(),
                            ));
                            close_reason =
                                crate::server::output_stream::CloseReason::SnapshotExpired;
                        }
                        LeaseLookup::Live => {}
                    }
                }
            }

            let mut prefix_hash_emit = PrefixHasher::new();

            if stream_error.is_none() {
                let exec = self
                    .runtime
                    .execute_query_under_commit_policy(&query)
                    .and_then(|result| self.runtime.refuse_open_transaction().map(|()| result));
                drop(execution_permit.take());
                match exec {
                    Ok(result) => {
                        let mut records = crate::presentation::query_view::filter_query_records(
                            &result.result.records,
                            &entity_types,
                            &capabilities,
                        );
                        let columns = &result.result.columns;

                        // For resumable plans, force RID ASC order so
                        // both the original stream and any resume re-
                        // execution produce rows in the same sequence.
                        if resumable {
                            records
                                .to_mut()
                                .sort_by_key(|r| record_rid(r).unwrap_or(u64::MAX));
                        }

                        if let Some(rp) = resume_params.as_ref() {
                            // Resume path — hash the prefix up to and
                            // including `resume_after_rid`, compare with
                            // the client's hash, then emit rows whose
                            // rid > resume_after_rid.
                            let mut prefix_hash_check = PrefixHasher::new();
                            let mut crossed = false;
                            let mut hash_mismatch = false;
                            for record in records.iter() {
                                let rid = record_rid(record).unwrap_or(0);
                                let values =
                                    crate::presentation::query_result_json::unified_record_json(
                                        record, columns,
                                    );
                                let mut wrapper = crate::json::Map::new();
                                wrapper.insert("row".to_string(), values);
                                let line = crate::json::Value::Object(wrapper).to_string_compact();
                                if !crossed && rid <= rp.resume_after_rid {
                                    prefix_hash_check.update(line.as_bytes());
                                    continue;
                                }
                                if !crossed {
                                    // First row past the boundary —
                                    // finalize and compare hashes.
                                    let computed = std::mem::replace(
                                        &mut prefix_hash_check,
                                        PrefixHasher::new(),
                                    )
                                    .finalize_hex();
                                    if !constant_time_str_eq(&computed, &rp.prefix_hash) {
                                        hash_mismatch = true;
                                        break;
                                    }
                                    crossed = true;
                                }
                                let mut line_nl = line;
                                line_nl.push('\n');
                                producer.push_line(line_nl.as_bytes(), &mut flush)?;
                                prefix_hash_emit.update(line_nl.trim_end().as_bytes());
                                row_count += 1;
                            }
                            if hash_mismatch {
                                row_count = 0;
                                stream_error = Some((
                                    "prefix_hash_mismatch".to_string(),
                                    "client prefix_hash does not match server re-execution"
                                        .to_string(),
                                ));
                                close_reason =
                                    crate::server::output_stream::CloseReason::IntegrityFailed;
                            } else if !crossed {
                                // Whole result was inside the prefix —
                                // validate hash anyway so a bogus
                                // resume_after_rid past the end still
                                // catches divergence.
                                let computed = prefix_hash_check.finalize_hex();
                                if !constant_time_str_eq(&computed, &rp.prefix_hash) {
                                    row_count = 0;
                                    stream_error = Some((
                                        "prefix_hash_mismatch".to_string(),
                                        "client prefix_hash does not match server re-execution"
                                            .to_string(),
                                    ));
                                    close_reason =
                                        crate::server::output_stream::CloseReason::IntegrityFailed;
                                }
                            }
                        } else {
                            // Fresh open — emit every row, hashing as
                            // we go so the `end` envelope can carry
                            // `prefix_hash` for future resume.
                            for record in records.iter() {
                                if lease.snapshot_expired(clock.now_ms()) {
                                    stream_error = Some((
                                        "snapshot_expired".to_string(),
                                        "stream snapshot pin TTL elapsed".to_string(),
                                    ));
                                    close_reason =
                                        crate::server::output_stream::CloseReason::SnapshotExpired;
                                    break;
                                }
                                let values =
                                    crate::presentation::query_result_json::unified_record_json(
                                        record, columns,
                                    );
                                let mut wrapper = crate::json::Map::new();
                                wrapper.insert("row".to_string(), values);
                                let line = crate::json::Value::Object(wrapper).to_string_compact();
                                prefix_hash_emit.update(line.as_bytes());
                                let mut line_nl = line;
                                line_nl.push('\n');
                                producer.push_line(line_nl.as_bytes(), &mut flush)?;
                                row_count += 1;
                            }
                        }
                    }
                    Err(err) => {
                        let (_status, message) = map_runtime_error(&err);
                        stream_error = Some((ndjson_error_code(&err).to_string(), message));
                        close_reason = crate::server::output_stream::CloseReason::Error;
                    }
                }
            }
            drop(execution_permit.take());

            if let Some((code, message)) = stream_error.as_ref() {
                let mut envelope = crate::json::Map::new();
                let mut payload = crate::json::Map::new();
                payload.insert("code".to_string(), crate::json::Value::String(code.clone()));
                payload.insert(
                    "message".to_string(),
                    crate::json_field::SerializedJsonField::tainted(message),
                );
                envelope.insert("error".to_string(), crate::json::Value::Object(payload));
                let mut line = crate::json::Value::Object(envelope).to_string_compact();
                line.push('\n');
                producer.push_line(line.as_bytes(), &mut flush)?;
            }

            // Terminal envelope. `prefix_hash` covers the rows actually
            // emitted in this stream (so a fresh open ships the hash of
            // its full result; a resume ships the hash of its suffix).
            let mut envelope = crate::json::Map::new();
            let mut payload = crate::json::Map::new();
            payload.insert(
                "row_count".to_string(),
                crate::json::Value::Number(row_count as f64),
            );
            payload.insert(
                "lease_handle".to_string(),
                crate::json::Value::String(lease.lease_handle.clone()),
            );
            payload.insert(
                "snapshot_lsn".to_string(),
                crate::json::Value::Number(lease.snapshot_lsn as f64),
            );
            payload.insert(
                "prefix_hash".to_string(),
                crate::json::Value::String(prefix_hash_emit.finalize_hex()),
            );
            envelope.insert("end".to_string(), crate::json::Value::Object(payload));
            let mut line = crate::json::Value::Object(envelope).to_string_compact();
            line.push('\n');
            producer.push_line(line.as_bytes(), &mut flush)?;
            producer.finish(&mut flush)?;
        }

        let bytes_written = producer.total_bytes();
        crate::server::output_stream::audit_stream_closed(
            &self.runtime,
            &lease.lease_handle,
            ctx.principal,
            close_reason,
            row_count,
            bytes_written,
        );

        crate::server::output_stream::write_chunked_terminator(writer)
    }

    /// Issue #763 / S4 — input-stream MVP over HTTP NDJSON.
    ///
    /// Wire shape (request body):
    ///   line 0 — open frame: `{"open":{"target":"<table>","columns":["c1","c2"]}}`
    ///   line N — row frame:  `{"row":{"c1": v1, "c2": v2}}`
    ///
    /// Wire shape (response, `application/x-ndjson` chunked):
    ///   success → silent during ingest, single terminal
    ///     `{"end":{"row_count":N,"committed_rid":L,"lease_handle":H,"snapshot_lsn":S}}`
    ///   error   → single `{"error":{"code":...,"message":...,
    ///                                 "chunk_seq":K,"recoverable_rid":L}}` then close.
    ///
    /// Issue #767 / S8 — the terminal envelope carries `lease_handle`
    /// (opaque 128-bit hex) rather than the internal monotonic id.
    /// `stream.opened` / `stream.closed` audit events bracket the
    /// body for compliance reporting.
    ///
    /// Auto-commit per chunk: rows from a successful chunk are durable
    /// and visible before the next chunk arrives. A mid-stream failure
    /// leaves the recoverable prefix identified by `recoverable_rid`
    /// (the current CDC LSN at last successful commit).
    pub(crate) fn handle_query_ndjson_input_stream<W: std::io::Write>(
        &self,
        body: Vec<u8>,
        ctx: &crate::server::routing::StreamAuditCtx,
        mut execution_permit: Option<crate::transport::execution_admission::ExecutionPermit>,
        writer: &mut W,
    ) -> io::Result<()> {
        use crate::server::output_stream::{
            self, ChunkProducer, Clock, OpenStreamError, StreamConfig, SystemClock,
        };

        // Acceptance criterion #4 — refuse OpenStream when a `BEGIN`
        // is active on the session. Mirrors the output-stream gate so
        // the structured code is identical across input/output.
        let conn_id = crate::runtime::impl_core::current_connection_id();
        if self.runtime.connection_in_transaction(conn_id) {
            let err = OpenStreamError::TransactionActive;
            let response = json_error_code(409, err.code(), err.message());
            response.write_to(writer)?;
            return writer.flush();
        }

        // Parse line 0 as the open frame so the target table is bound
        // before we send any wire framing — a missing/invalid open
        // returns a non-streaming 400 so callers can distinguish
        // "never accepted" from "accepted then failed mid-stream".
        let mut lines = ndjson_split(&body);
        let open_line = match lines.next() {
            Some(b) if !b.is_empty() => b,
            _ => {
                let response = json_error(400, "input stream requires open frame as line 0");
                response.write_to(writer)?;
                return writer.flush();
            }
        };
        let (target, columns) = match parse_open_frame(open_line) {
            Ok(parsed) => parsed,
            Err(message) => {
                let response = json_error(400, message);
                response.write_to(writer)?;
                return writer.flush();
            }
        };

        let clock = SystemClock;
        let config = match StreamConfig::load(&self.runtime) {
            Ok(config) => config,
            Err(error) => {
                let (status, message) = map_runtime_error(&error);
                json_error_code(status, "stream_config_unavailable", message).write_to(writer)?;
                return writer.flush();
            }
        };
        // Issue #765 / S6 — opt-in end-to-end SHA-256. The open frame may
        // request `verify` ("sha256" / "none"); absent that, the
        // `stream.integrity.default_verify` config applies. When disabled
        // (the default) no rolling hash is computed and the row path is
        // byte-identical to the S4 baseline.
        let verify_mode = parse_open_verify(open_line, config.default_verify);
        // Resolve quarantine state before accepting any verified write. An
        // unavailable authority cannot be treated as an empty table/list.
        if verify_mode.is_enabled() {
            if let Err(error) = self.runtime.ensure_integrity_tombstones_loaded() {
                let (status, message) = map_runtime_error(&error);
                json_error_code(status, "integrity_state_unavailable", message).write_to(writer)?;
                return writer.flush();
            }
        }
        let snapshot_lsn = self.runtime.cdc_current_lsn();
        let lease = output_stream::open_stream(config, snapshot_lsn, false, &clock)
            .expect("OpenStream succeeds once the in-transaction gate has passed");

        // Issue #767 / S8 — open audit + token-expiry hint.
        let open_query_repr = format!("INSERT INTO {target}");
        let query_hash = query_hash_prefix(&open_query_repr);
        crate::server::output_stream::audit_stream_opened(
            &self.runtime,
            &lease.lease_handle,
            ctx.principal,
            snapshot_lsn,
            &query_hash,
        );
        let _ = maybe_audit_token_expired_during_lease(&self.runtime, ctx, &lease, clock.now_ms());

        output_stream::write_chunked_response_header(writer, 200, "application/x-ndjson")?;

        let mut row_count: u64 = 0;
        let mut chunk_seq: u64 = 0;
        let mut committed_rid: u64 = snapshot_lsn;
        let mut pending: Vec<Vec<crate::json::Value>> = Vec::new();
        let chunk_size = config.chunk_max_rows.max(1);
        let mut stream_error: Option<(String, String)> = None;
        let mut close_reason = crate::server::output_stream::CloseReason::Ok;
        // Issue #765 / S6 — rolling SHA-256 over the row payloads (raw row
        // frame bytes, in arrival order) and the client's expected digest
        // parsed off the terminal `{"end":{"sha256":...}}` frame.
        let mut hasher = verify_mode
            .is_enabled()
            .then(crate::server::output_stream::PrefixHasher::new);
        let mut expected_digest: Option<String> = None;
        let mut committed_ranges =
            Vec::<crate::runtime::integrity_tombstone::TombstoneRange>::new();

        let mut producer = ChunkProducer::new(&config, &clock);
        {
            let mut flush = |bytes: &[u8]| -> io::Result<()> {
                crate::server::output_stream::write_chunk(writer, bytes)
            };

            let commit_chunk = |runtime: &crate::runtime::RedDBRuntime,
                                rows: &mut Vec<Vec<crate::json::Value>>,
                                committed_rid: &mut u64,
                                row_count: &mut u64,
                                chunk_seq: &mut u64,
                                committed_ranges: &mut Vec<
                crate::runtime::integrity_tombstone::TombstoneRange,
            >|
             -> Result<(), (String, String)> {
                if rows.is_empty() {
                    return Ok(());
                }
                let mut sql = match build_insert_sql(&target, &columns, rows) {
                    Ok(sql) => sql,
                    Err(message) => return Err(("invalid_row".to_string(), message)),
                };
                if verify_mode.is_enabled() {
                    sql.push_str(" RETURNING rid");
                }
                match runtime.execute_client_query_under_commit_policy(&sql) {
                    Ok(result) => {
                        *row_count += rows.len() as u64;
                        *committed_rid = runtime.cdc_current_lsn();
                        *chunk_seq += 1;
                        if verify_mode.is_enabled() {
                            if result.result.records.len() != rows.len()
                                || result
                                    .result
                                    .records
                                    .iter()
                                    .any(|record| record_rid(record).is_none())
                            {
                                return Err((
                                    "integrity_identity_unavailable".to_string(),
                                    "verified INSERT did not return every committed row identity"
                                        .to_string(),
                                ));
                            }
                            for record in &result.result.records {
                                let rid = record_rid(record)
                                    .expect("invariant: returned identities validated above");
                                retain_integrity_rid(committed_ranges, &target, rid);
                            }
                        }
                        rows.clear();
                        Ok(())
                    }
                    Err(err) => {
                        let (_status, message) = map_runtime_error(&err);
                        Err((ndjson_error_code(&err).to_string(), message))
                    }
                }
            };

            for (idx, raw) in lines.enumerate() {
                if raw.is_empty() {
                    continue;
                }
                if lease.snapshot_expired(clock.now_ms()) {
                    stream_error = Some((
                        "snapshot_expired".to_string(),
                        "stream snapshot pin TTL elapsed".to_string(),
                    ));
                    close_reason = crate::server::output_stream::CloseReason::SnapshotExpired;
                    break;
                }
                // Issue #765 / S6 — when verifying, the client closes the
                // row sequence with a terminal `{"end":{"sha256":...}}`
                // frame carrying the expected digest. Detect it before the
                // row parser so it is not mistaken for a malformed row.
                if verify_mode.is_enabled() {
                    if let Some(digest) = parse_client_end_digest(raw) {
                        expected_digest = Some(digest);
                        break;
                    }
                }
                match parse_row_frame(raw, &columns) {
                    Ok(row_values) => {
                        if let Some(h) = hasher.as_mut() {
                            h.update(raw);
                        }
                        pending.push(row_values);
                    }
                    Err(message) => {
                        stream_error = Some((
                            "invalid_row".to_string(),
                            format!("line {}: {}", idx + 1, message),
                        ));
                        close_reason = crate::server::output_stream::CloseReason::Error;
                        break;
                    }
                }
                if pending.len() >= chunk_size {
                    if let Err(err) = commit_chunk(
                        &self.runtime,
                        &mut pending,
                        &mut committed_rid,
                        &mut row_count,
                        &mut chunk_seq,
                        &mut committed_ranges,
                    ) {
                        stream_error = Some(err);
                        close_reason = crate::server::output_stream::CloseReason::Error;
                        break;
                    }
                }
            }
            // Drain the tail.
            if stream_error.is_none() {
                if let Err(err) = commit_chunk(
                    &self.runtime,
                    &mut pending,
                    &mut committed_rid,
                    &mut row_count,
                    &mut chunk_seq,
                    &mut committed_ranges,
                ) {
                    stream_error = Some(err);
                    close_reason = crate::server::output_stream::CloseReason::Error;
                }
            }

            // Issue #765 / S6 — integrity verification outcome. Only when
            // verification was requested and the ingest itself did not fail.
            // `integrity_ok` flips the terminal `end` envelope's `integrity`
            // field to "ok"; `integrity_failure` carries the expected and
            // actual digests for the dedicated quarantine error envelope.
            let mut integrity_ok = false;
            let mut integrity_failure: Option<(String, String)> = None;
            if stream_error.is_none() && verify_mode.is_enabled() {
                match (expected_digest.take(), hasher.take()) {
                    (Some(expected), Some(h)) => {
                        let actual = h.finalize_hex();
                        if constant_time_str_eq(&expected, &actual) {
                            integrity_ok = true;
                        } else {
                            // Quarantine only identities returned by this stream's
                            // INSERTs. Global RID intervals can include other writers.
                            match self.runtime.record_integrity_tombstones(&committed_ranges) {
                                Ok(()) => {
                                    close_reason =
                                        crate::server::output_stream::CloseReason::IntegrityFailed;
                                    integrity_failure = Some((expected, actual));
                                }
                                Err(error) => {
                                    stream_error = Some((
                                        "integrity_tombstone_persistence_failed".to_string(),
                                        error.to_string(),
                                    ));
                                    close_reason = crate::server::output_stream::CloseReason::Error;
                                }
                            }
                        }
                    }
                    _ => {
                        // verify=sha256 requested but no terminal digest
                        // frame arrived — we cannot assert corruption, so the
                        // committed rows are NOT tombstoned. Fail closed with
                        // a distinct code so the client knows verification did
                        // not actually run.
                        stream_error = Some((
                            "integrity_missing_digest".to_string(),
                            "verify=sha256 requested but no terminal digest frame was sent"
                                .to_string(),
                        ));
                        close_reason = crate::server::output_stream::CloseReason::Error;
                    }
                }
            }

            drop(execution_permit.take());

            if let Some((code, message)) = stream_error.as_ref() {
                let mut envelope = crate::json::Map::new();
                let mut payload = crate::json::Map::new();
                payload.insert("code".to_string(), crate::json::Value::String(code.clone()));
                payload.insert(
                    "message".to_string(),
                    crate::json_field::SerializedJsonField::tainted(message),
                );
                payload.insert(
                    "chunk_seq".to_string(),
                    crate::json::Value::Number(chunk_seq as f64),
                );
                payload.insert(
                    "recoverable_rid".to_string(),
                    crate::json::Value::Number(committed_rid as f64),
                );
                envelope.insert("error".to_string(), crate::json::Value::Object(payload));
                let mut line = crate::json::Value::Object(envelope).to_string_compact();
                line.push('\n');
                producer.push_line(line.as_bytes(), &mut flush)?;
            } else if let Some((expected, actual)) = integrity_failure.as_ref() {
                // Issue #765 / S6 — integrity mismatch envelope. Rows are
                // already durable (auto-commit); the RID range was tombstoned
                // above and is reported so the client can correlate.
                let mut envelope = crate::json::Map::new();
                let mut payload = crate::json::Map::new();
                payload.insert(
                    "code".to_string(),
                    crate::json::Value::String("integrity_failed".to_string()),
                );
                payload.insert(
                    "expected".to_string(),
                    crate::json::Value::String(expected.clone()),
                );
                payload.insert(
                    "actual".to_string(),
                    crate::json::Value::String(actual.clone()),
                );
                let ranges: Vec<_> = committed_ranges
                    .iter()
                    .map(|range| {
                        crate::json::Value::Array(vec![
                            crate::json::Value::Decimal(range.lo.to_string()),
                            crate::json::Value::Decimal(range.hi.to_string()),
                        ])
                    })
                    .collect();
                // Keep the existing optional single-range field for contiguous
                // streams; report every exact range in an additive field.
                let range_value = if ranges.len() == 1 {
                    ranges[0].clone()
                } else {
                    crate::json::Value::Null
                };
                payload.insert("tombstoned_rid_range".to_string(), range_value);
                payload.insert(
                    "tombstoned_rid_ranges".to_string(),
                    crate::json::Value::Array(ranges),
                );
                envelope.insert("error".to_string(), crate::json::Value::Object(payload));
                let mut line = crate::json::Value::Object(envelope).to_string_compact();
                line.push('\n');
                producer.push_line(line.as_bytes(), &mut flush)?;
            } else {
                let mut envelope = crate::json::Map::new();
                let mut payload = crate::json::Map::new();
                payload.insert(
                    "row_count".to_string(),
                    crate::json::Value::Number(row_count as f64),
                );
                payload.insert(
                    "committed_rid".to_string(),
                    crate::json::Value::Number(committed_rid as f64),
                );
                payload.insert(
                    "chunk_count".to_string(),
                    crate::json::Value::Number(chunk_seq as f64),
                );
                payload.insert(
                    "lease_handle".to_string(),
                    crate::json::Value::String(lease.lease_handle.clone()),
                );
                payload.insert(
                    "snapshot_lsn".to_string(),
                    crate::json::Value::Number(lease.snapshot_lsn as f64),
                );
                // Issue #765 / S6 — surface the verification result only when
                // it ran. Without `verify`, no integrity field appears.
                if integrity_ok {
                    payload.insert(
                        "integrity".to_string(),
                        crate::json::Value::String("ok".to_string()),
                    );
                }
                envelope.insert("end".to_string(), crate::json::Value::Object(payload));
                let mut line = crate::json::Value::Object(envelope).to_string_compact();
                line.push('\n');
                producer.push_line(line.as_bytes(), &mut flush)?;
            }
            producer.finish(&mut flush)?;
        }

        crate::server::output_stream::audit_stream_closed(
            &self.runtime,
            &lease.lease_handle,
            ctx.principal,
            close_reason,
            row_count,
            0,
        );

        crate::server::output_stream::write_chunked_terminator(writer)
    }

    pub(crate) fn handle_query_sse_stream<W: std::io::Write>(
        &self,
        body: Vec<u8>,
        execution_permit: Option<crate::transport::execution_admission::ExecutionPermit>,
        writer: &mut W,
    ) -> io::Result<()> {
        let _query_budget = match self.runtime.query_budget_scope() {
            Ok(scope) => scope,
            Err(cause) => {
                let (status, message) = map_runtime_error(&cause);
                json_error(status, message).write_to(writer)?;
                return writer.flush();
            }
        };

        let request = match extract_query_request(&body) {
            Ok(request) => request,
            Err(response) => return write_sse_http_response(&response, writer),
        };
        let ParsedQueryRequest { query, params, .. } = request;
        if params.is_some() {
            let response = self.handle_query(body);
            return write_sse_http_response(&response, writer);
        }

        let ask = match reddb_rql::modes::parse_multi(&query) {
            Ok(reddb_rql::ast::QueryExpr::Ask(ask)) if ask.stream => ask,
            Ok(_) => {
                let response = json_error(400, "query is not ASK ... STREAM");
                return write_sse_http_response(&response, writer);
            }
            Err(err) => {
                let response = json_error(400, err.to_string());
                return write_sse_http_response(&response, writer);
            }
        };

        write_sse_response_header(200, writer)?;
        let emitted_answer_tokens = std::cell::Cell::new(0_usize);
        let mut emit =
            |frame: crate::runtime::ai::sse_frame_encoder::Frame| -> crate::RedDBResult<()> {
                if matches!(
                    frame,
                    crate::runtime::ai::sse_frame_encoder::Frame::AnswerToken { .. }
                ) {
                    emitted_answer_tokens.set(emitted_answer_tokens.get().saturating_add(1));
                }
                let encoded = crate::runtime::ai::sse_frame_encoder::encode(&frame);
                crate::runtime::query_budget::charge_output(encoded.len())?;
                writer
                    .write_all(encoded.as_bytes())
                    .and_then(|_| writer.flush())
                    .map_err(|err| crate::api::RedDBError::Query(err.to_string()))
            };

        match self
            .runtime
            .execute_ask_streaming_frames(&query, &ask, &mut emit)
        {
            Ok(result) => {
                if emitted_answer_tokens.get() == 0 {
                    if let Some(row) = result.result.records.first() {
                        for token in ask_answer_tokens(row).unwrap_or_else(|| {
                            vec![schema_text_field(row, "answer").unwrap_or_default()]
                        }) {
                            emit(crate::runtime::ai::sse_frame_encoder::Frame::AnswerToken {
                                text: token,
                            })
                            .map_err(reddb_error_to_io)?;
                        }
                    }
                }
                if let Some(frame) = ask_sse_validation_frame(&result) {
                    emit(frame).map_err(reddb_error_to_io)?;
                } else {
                    emit(crate::runtime::ai::sse_frame_encoder::Frame::Error {
                        code: 500,
                        message: "ASK STREAM result missing ASK row".to_string(),
                    })
                    .map_err(reddb_error_to_io)?;
                }
            }
            Err(err) => {
                let (code, message) = match &err {
                    crate::api::RedDBError::Validation { message, .. } => (422, message.clone()),
                    _ => map_runtime_error(&err),
                };
                emit(crate::runtime::ai::sse_frame_encoder::Frame::Error { code, message })
                    .map_err(reddb_error_to_io)?;
            }
        }
        drop(execution_permit);
        Ok(())
    }

    /// Issue #805 / #750 — read-only SELECT streaming transport.
    ///
    /// **Wire format (FROZEN for the #750 family): newline-delimited
    /// JSON (NDJSON, `application/x-ndjson`) over HTTP/1.1 chunked
    /// transfer encoding.** NDJSON — not SSE — is the chosen format:
    /// it matches the existing output-stream surface (#760), needs no
    /// `data:`/`event:` envelope around each row, and a UI parses one
    /// frame per line. Frames are emitted strictly in this order:
    ///
    ///   1. **descriptor** — `{"descriptor":{result_kind, columns:
    ///      [{name,type,nullable}], schema_fingerprint, models_present,
    ///      counts_by_kind, has_*}}`. Emitted FIRST, before any row, so
    ///      a client can initialise its columns/renderer before rows
    ///      arrive (acceptance #2). Reuses the #737 descriptor and adds
    ///      `schema_fingerprint`.
    ///   2. **cursor** (#807 / 750c) — `{"cursor":{token, snapshot_lsn,
    ///      ttl_ms, expires_at_ms, resumable}}`. An early control frame
    ///      carrying the opaque resume token. Emitted right after the
    ///      descriptor so the client learns the cursor before any row.
    ///   3. **rows** — `{"row":{…projected values…}}`, one per record.
    ///   4. **terminal** — `{"end":{"row_count":N}}`.
    ///
    /// **Cursor resume (#807 / 750c):** the prelude returns an opaque
    /// `token` scoped to the requesting `(tenant, principal)` and pinned
    /// to the read snapshot, valid for `ttl_ms`. To resume, POST
    /// `{"cursor":"<token>"}` (no `query` needed — the pinned query and
    /// snapshot are server-side). A resume re-streams the same view. A
    /// token that is unknown, or presented by a different tenant or
    /// principal, is refused with `404 cursor_not_found` — a uniform shape
    /// that never confirms the token's existence to an unauthorized caller.
    /// A token whose TTL has elapsed is refused to its rightful owner with
    /// `410 cursor_expired`.
    ///
    /// **Read-only gate (acceptance #3):** the query is parsed and
    /// classified BEFORE any wire framing. Only `SELECT … FROM …` (table
    /// scan) is accepted. Mutations, DDL, graph algorithms, vector/
    /// hybrid search, ASK, queue, KV, config, and CDC/backfill
    /// statements are refused with a non-streaming structured error
    /// (`{"ok":false,"code":"stream_unsupported_statement","error":…,
    /// "statement_kind":…}`) that names the rejected kind and points at
    /// the contract to use instead. Returning a non-streaming error
    /// (no chunked body) lets the client distinguish "never accepted"
    /// from "accepted then failed midway".
    ///
    /// **Backpressure (acceptance #4):** rows flush through a bounded
    /// [`ChunkProducer`] buffer and chunked socket writes block on a
    /// slow client, so a slow consumer throttles production rather than
    /// forcing the whole serialised body to be buffered. This slice
    /// reuses the materialising executor (the shim per ADR 0029): the
    /// bounded-memory executor refactor, cursor registry, and
    /// cancellation are deferred to subsequent #750 siblings, so
    /// server-side memory here is bounded by the result size plus one
    /// producer buffer — never the full serialised output.
    pub(crate) fn handle_query_select_stream<W: std::io::Write>(
        &self,
        body: Vec<u8>,
        principal: &str,
        tenant: &str,
        mut execution_permit: Option<crate::transport::execution_admission::ExecutionPermit>,
        writer: &mut W,
    ) -> io::Result<()> {
        let _query_budget = match self.runtime.query_budget_scope() {
            Ok(scope) => scope,
            Err(cause) => {
                let (status, message) = map_runtime_error(&cause);
                json_error(status, message).write_to(writer)?;
                return writer.flush();
            }
        };

        use crate::server::output_stream::{self, ChunkProducer, Clock, StreamConfig, SystemClock};

        let clock = SystemClock;
        let config = match StreamConfig::load(&self.runtime) {
            Ok(config) => config,
            Err(error) => {
                let (status, message) = map_runtime_error(&error);
                json_error_code(status, "stream_config_unavailable", message).write_to(writer)?;
                return writer.flush();
            }
        };

        // Issue #807 / 750c — resume vs fresh open. A body carrying
        // `{"cursor":"<token>"}` resumes a prior stream: the pinned query
        // and snapshot come from the registry (scoped to this caller), not
        // the body. A query-only body opens a fresh stream and mints a new
        // cursor in the prelude.
        let resume_token = parse_cursor_token(&body);
        let (query, entity_types, capabilities, snapshot_lsn, cursor_token, expires_at_ms) =
            if let Some(token) = resume_token {
                match self
                    .cursor_registry
                    .resolve(&token, tenant, principal, clock.now_ms())
                {
                    Ok(resume) => (
                        resume.query,
                        resume.entity_types,
                        resume.capabilities,
                        resume.snapshot_lsn,
                        token,
                        resume.expires_at_ms,
                    ),
                    Err(reject) => {
                        // Structured, non-streaming refusal — the client
                        // can tell "stream never accepted" from a mid-stream
                        // failure, and an unauthorized caller cannot learn
                        // the cursor exists.
                        let response = cursor_reject_response(&reject);
                        response.write_to(writer)?;
                        return writer.flush();
                    }
                }
            } else {
                let request = match extract_query_request(&body) {
                    Ok(req) => req,
                    Err(response) => {
                        response.write_to(writer)?;
                        return writer.flush();
                    }
                };
                let ParsedQueryRequest {
                    query,
                    entity_types,
                    capabilities,
                    ..
                } = request;
                // Pin the read snapshot at open. Per the sibling lease
                // ledger's shim semantics (#766), the pin is the recorded
                // `cdc_current_lsn()`; a resume replays the pinned query.
                let snapshot_lsn = self.runtime.cdc_current_lsn();
                let opened_at_ms = clock.now_ms();
                let ttl_ms = config.snapshot_ttl_ms;
                let token = self.cursor_registry.register(
                    snapshot_lsn,
                    tenant,
                    principal,
                    &query,
                    entity_types.clone(),
                    capabilities.clone(),
                    opened_at_ms,
                    ttl_ms,
                );
                (
                    query,
                    entity_types,
                    capabilities,
                    snapshot_lsn,
                    token,
                    opened_at_ms.saturating_add(ttl_ms),
                )
            };

        // Read-only gate — parse and classify before any wire framing.
        match reddb_rql::modes::parse_multi(&query) {
            Ok(expr) => {
                if let Err((kind, hint)) = classify_stream_read_only(&expr) {
                    let response = with_statement_kind(
                        json_error_code(
                            400,
                            "stream_unsupported_statement",
                            format!(
                                "/query/stream accepts only read-only SELECT queries; \
                                 '{kind}' statements are not supported on this transport — \
                                 use {hint}"
                            ),
                        ),
                        kind,
                    );
                    response.write_to(writer)?;
                    return writer.flush();
                }
            }
            Err(err) => {
                let response = json_error_code(400, "query_error", err.to_string());
                response.write_to(writer)?;
                return writer.flush();
            }
        }

        // Execute before sending headers so an execution failure surfaces
        // as a non-streaming error (client can tell "never accepted").
        let result = match self.runtime.execute(ExecuteQueryInput { query }) {
            Ok(result) => result,
            Err(err) => {
                if let crate::api::RedDBError::Validation {
                    message,
                    validation,
                } = &err
                {
                    let mut object = crate::json::Map::new();
                    object.insert("ok".to_string(), crate::json::Value::Bool(false));
                    object.insert(
                        "error".to_string(),
                        crate::json_field::SerializedJsonField::tainted(message),
                    );
                    object.insert("validation".to_string(), validation.clone());
                    let response = json_response(422, crate::json::Value::Object(object));
                    response.write_to(writer)?;
                    return writer.flush();
                }
                let (status, msg) = map_runtime_error(&err);
                let response = json_error(status, msg);
                response.write_to(writer)?;
                return writer.flush();
            }
        };
        drop(execution_permit.take());

        let records = crate::presentation::query_view::filter_query_records(
            &result.result.records,
            &entity_types,
            &capabilities,
        );
        let columns = &result.result.columns;

        // Issue #808 / 750d — clone out the stream's shared cancel token so
        // the row loop can observe a cancel raised by the cancel endpoint
        // (or by client-disconnect detection below) and terminate with a
        // structured frame instead of running to `end`.
        let cancel = self.cursor_registry.cancel_token_for(&cursor_token);

        output_stream::write_chunked_response_header(writer, 200, "application/x-ndjson")?;

        let mut producer = ChunkProducer::new(&config, &clock);
        let mut row_count: u64 = 0;
        let mut cancelled_midstream = false;

        // Emission is wrapped so a write failure (client TCP disconnect) or
        // an observed cancel can be handled after the borrow of `writer`
        // ends, rather than bubbling straight out of the function — we must
        // tombstone the cursor + raise the executor's cancel token first.
        let emit: io::Result<()> = (|| -> io::Result<()> {
            let mut flush = |bytes: &[u8]| -> io::Result<()> {
                crate::server::output_stream::write_chunk(writer, bytes)
            };

            // 1. descriptor frame — first, before any row.
            {
                let descriptor =
                    crate::presentation::query_result_json::stream_query_descriptor_json(
                        &result.result,
                        &records,
                    );
                let mut envelope = crate::json::Map::new();
                envelope.insert("descriptor".to_string(), descriptor);
                let mut line = crate::json::Value::Object(envelope).to_string_compact();
                line.push('\n');
                producer.push_line(line.as_bytes(), &mut flush)?;
            }

            // 2. cursor control frame (#807 / 750c) — the opaque resume
            //    token, emitted as an early control frame right after the
            //    descriptor so a client learns its cursor before any row.
            //    Kept as its own frame (not folded into the descriptor)
            //    so the descriptor wire shape stays frozen for #750.
            {
                let mut cursor = crate::json::Map::new();
                cursor.insert(
                    "token".to_string(),
                    crate::json::Value::String(cursor_token.clone()),
                );
                cursor.insert(
                    "snapshot_lsn".to_string(),
                    crate::json::Value::Number(snapshot_lsn as f64),
                );
                cursor.insert(
                    "ttl_ms".to_string(),
                    crate::json::Value::Number(config.snapshot_ttl_ms as f64),
                );
                cursor.insert(
                    "expires_at_ms".to_string(),
                    crate::json::Value::Number(expires_at_ms as f64),
                );
                cursor.insert("resumable".to_string(), crate::json::Value::Bool(true));
                let mut envelope = crate::json::Map::new();
                envelope.insert("cursor".to_string(), crate::json::Value::Object(cursor));
                let mut line = crate::json::Value::Object(envelope).to_string_compact();
                line.push('\n');
                producer.push_line(line.as_bytes(), &mut flush)?;
            }

            // 3. row frames. The cancel token is polled before each row so a
            //    cancel raised mid-stream stops production promptly rather
            //    than draining the remaining rows to a client that asked to
            //    stop (or has gone away).
            for record in records.iter() {
                if cancel.as_ref().is_some_and(|c| c.is_cancelled()) {
                    cancelled_midstream = true;
                    break;
                }
                let values =
                    crate::presentation::query_result_json::unified_record_json(record, columns);
                let mut wrapper = crate::json::Map::new();
                wrapper.insert("row".to_string(), values);
                let mut line = crate::json::Value::Object(wrapper).to_string_compact();
                line.push('\n');
                producer.push_line(line.as_bytes(), &mut flush)?;
                row_count += 1;
            }

            // 4. terminal envelope — a documented `cancelled` frame when the
            //    stream was cut short, otherwise the normal `end` frame.
            {
                let mut envelope = crate::json::Map::new();
                let mut payload = crate::json::Map::new();
                payload.insert(
                    "row_count".to_string(),
                    crate::json::Value::Number(row_count as f64),
                );
                if cancelled_midstream {
                    payload.insert(
                        "reason".to_string(),
                        crate::json::Value::String(
                            crate::server::output_stream::CloseReason::Cancelled
                                .as_str()
                                .to_string(),
                        ),
                    );
                    envelope.insert("cancelled".to_string(), crate::json::Value::Object(payload));
                } else {
                    envelope.insert("end".to_string(), crate::json::Value::Object(payload));
                }
                let mut line = crate::json::Value::Object(envelope).to_string_compact();
                line.push('\n');
                producer.push_line(line.as_bytes(), &mut flush)?;
            }

            producer.finish(&mut flush)?;
            Ok(())
        })();

        match emit {
            Ok(()) => {
                // A cancel observed mid-stream tombstones the cursor so the
                // abandoned snapshot cannot be resumed; the structured
                // `cancelled` frame was already written above.
                if cancelled_midstream {
                    let _ = self
                        .cursor_registry
                        .cancel(&cursor_token, tenant, principal);
                }
                output_stream::write_chunked_terminator(writer)
            }
            Err(err) if is_client_disconnect(&err) => {
                // Issue #808 / 750d — the client closed the connection
                // mid-stream. Raise the executor's cancel token and
                // tombstone the cursor so the server stops producing rows
                // for a dead client and the abandoned snapshot is not
                // resumable. The socket is gone, so there is nothing to
                // flush — swallow the write error and return cleanly.
                let _ = self
                    .cursor_registry
                    .cancel(&cursor_token, tenant, principal);
                Ok(())
            }
            Err(err) => Err(err),
        }
    }

    /// Issue #808 / 750d — out-of-band cancel for a live `/query/stream`.
    /// The body carries `{"cursor":"<token>"}`; the cursor is resolved and
    /// cancelled under the caller's `(tenant, principal)` scope. A matched
    /// cursor is tombstoned and its executor cancel token raised (so an
    /// in-flight stream stops producing rows) and the call returns a
    /// structured `200 {"ok":true,"status":"cancelled"}`. An unknown or
    /// foreign token is masked as `404 cursor_not_found` — identical to the
    /// resume path — so cancellation cannot be used to probe for cursors.
    pub(crate) fn handle_query_stream_cancel(
        &self,
        body: &[u8],
        principal: &str,
        tenant: &str,
    ) -> HttpResponse {
        let Some(token) = parse_cursor_token(body) else {
            return json_error_code(
                400,
                "cursor_required",
                "POST /query/stream/cancel requires a {\"cursor\":\"<token>\"} body",
            );
        };
        match self.cursor_registry.cancel(&token, tenant, principal) {
            Ok(_token) => {
                let mut object = crate::json::Map::new();
                object.insert("ok".to_string(), crate::json::Value::Bool(true));
                object.insert(
                    "status".to_string(),
                    crate::json::Value::String("cancelled".to_string()),
                );
                json_response(200, crate::json::Value::Object(object))
            }
            Err(reject) => cursor_reject_response(&reject),
        }
    }
}

fn is_budgeted_stream_read(query: &str) -> bool {
    let inner = crate::runtime::within_clause::try_strip_within_prefix(query)
        .ok()
        .flatten()
        .map_or(query, |(_, inner)| inner);
    reddb_rql::modes::parse_multi(inner)
        .is_ok_and(|expr| crate::runtime::query_budget::is_materialized_read(&expr))
}

/// Issue #808 / 750d — does this write error mean the client went away
/// mid-stream? A disconnected peer surfaces as a broken pipe or a reset /
/// aborted connection; those are the signals that the rows we are
/// producing have nowhere to go, so the stream should be cancelled rather
/// than retried.
fn is_client_disconnect(err: &io::Error) -> bool {
    matches!(
        err.kind(),
        io::ErrorKind::BrokenPipe
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionAborted
    )
}

/// Issue #805 — read-only gate for `/query/stream`. Returns `Ok(())`
/// for an accepted read-only SELECT/scan, or `Err((kind, hint))`
/// naming the rejected statement kind and the contract a client should
/// use instead. Only a pure table `SELECT … FROM …` is accepted in this
/// tracer-bullet slice; widening the allowlist (queue projections,
/// graph reads) is left to subsequent #750 siblings, so the default is
/// a clear refusal rather than silent acceptance of a shape whose
/// streaming descriptor is not yet specified.
fn classify_stream_read_only(
    expr: &reddb_rql::ast::QueryExpr,
) -> Result<(), (&'static str, &'static str)> {
    use reddb_rql::ast::QueryExpr::*;
    match expr {
        Table(_) => Ok(()),
        Insert(_) | Update(_) | Delete(_) | Truncate(_) | CopyFrom(_) => {
            Err(("mutation", "POST /query"))
        }
        Ask(_) => Err(("ask", "POST /query with an `ASK … STREAM` body (SSE)")),
        Graph(_) | Path(_) | GraphCommand(_) | Join(_) => Err(("graph", "the /graph/* endpoints")),
        Vector(_) | Hybrid(_) | SearchCommand(_) => Err(("vector_search", "POST /search")),
        QueueSelect(_) | QueueCommand(_) => Err(("queue", "the queue endpoints")),
        KvCommand(_) => Err(("kv", "the KV endpoints")),
        EventsBackfill(_) | EventsBackfillStatus { .. } => Err(("cdc", "GET /changes")),
        _ => Err(("unsupported_statement", "POST /query")),
    }
}

/// Insert a `statement_kind` field into the structured rejection so a
/// client can branch on the rejected kind without parsing the message.
/// The body is server-produced JSON so the round-trip never fails; if
/// it somehow does, the original response is returned unchanged.
fn with_statement_kind(response: HttpResponse, kind: &str) -> HttpResponse {
    let Ok(text) = std::str::from_utf8(&response.body) else {
        return response;
    };
    let Ok(parsed) = crate::json::parse_json(text) else {
        return response;
    };
    let mut value = crate::json::Value::from(parsed);
    if let crate::json::Value::Object(map) = &mut value {
        map.insert(
            "statement_kind".to_string(),
            crate::json::Value::String(kind.to_string()),
        );
    }
    let mut updated = response;
    updated.body = value.to_string_compact().into_bytes().into();
    updated
}

/// Issue #766 / S7 — resume parameters parsed off the optional
/// `resume` block on the request body.
#[derive(Debug, Clone)]
pub(crate) struct ResumeParams {
    pub snapshot_lsn: u64,
    pub resume_after_rid: u64,
    pub prefix_hash: String,
}

/// Re-parse the request body to surface the optional `resume` block.
/// Returns `None` for any shape that is not a JSON object with a
/// well-formed `resume` field — the resume contract is opt-in and a
/// missing/invalid block must not break the legacy non-resuming open.
pub(crate) fn parse_resume_params(body: &[u8]) -> Option<ResumeParams> {
    let text = std::str::from_utf8(body).ok()?;
    let parsed = crate::json::parse_json(text.trim()).ok()?;
    let json = crate::json::Value::from(parsed);
    let resume = json.get("resume")?;
    let snapshot_lsn = resume.get("snapshot_lsn").and_then(|v| v.as_u64())?;
    let resume_after_rid = resume.get("resume_after_rid").and_then(|v| v.as_u64())?;
    let prefix_hash = resume
        .get("prefix_hash")
        .and_then(|v| v.as_str())
        .map(str::to_string)?;
    Some(ResumeParams {
        snapshot_lsn,
        resume_after_rid,
        prefix_hash,
    })
}

/// Issue #807 / 750c — extract the optional opaque resume token from a
/// `/query/stream` request body (`{"cursor":"<token>"}`). Returns `None`
/// for any body that is not a JSON object with a non-empty string `cursor`
/// field, so a fresh open (query-only body) is unaffected.
pub(crate) fn parse_cursor_token(body: &[u8]) -> Option<String> {
    let text = std::str::from_utf8(body).ok()?;
    let parsed = crate::json::parse_json(text.trim()).ok()?;
    let json = crate::json::Value::from(parsed);
    let token = json.get("cursor").and_then(|v| v.as_str())?.trim();
    if token.is_empty() {
        return None;
    }
    Some(token.to_string())
}

/// Issue #807 / 750c — structured, non-streaming refusal for a resume
/// token that did not resolve. `NotFound` (unknown OR cross-tenant/
/// cross-principal, masked by the registry) returns `404 cursor_not_found`
/// with a message that never confirms the token existed, so an
/// unauthorized caller learns nothing. Only the rightful owner of an
/// aged-out cursor sees `410 cursor_expired`.
fn cursor_reject_response(reject: &crate::server::output_stream::CursorReject) -> HttpResponse {
    use crate::server::output_stream::CursorReject;
    match reject {
        CursorReject::NotFound => {
            json_error_code(404, "cursor_not_found", "no live cursor for this token")
        }
        CursorReject::Expired => json_error_code(
            410,
            "cursor_expired",
            "cursor TTL has elapsed; open a new stream to obtain a fresh cursor",
        ),
        // Issue #808 / 750d — a cancelled (tombstoned) cursor is gone for
        // good; 409 Conflict distinguishes "you cancelled this" from a
        // never-issued token (404) or an aged-out one (410).
        CursorReject::Cancelled => json_error_code(
            409,
            "cursor_cancelled",
            "cursor was cancelled and cannot be resumed; open a new stream",
        ),
    }
}

/// Extract a record's internal `rid` value as `u64`, if present.
/// Returns `None` for records without a `rid` field (the resume path
/// treats these as ineligible — the resumable assessor refuses queries
/// where this would happen).
pub(crate) fn record_rid(record: &crate::storage::query::unified::UnifiedRecord) -> Option<u64> {
    use reddb_types::types::Value;
    match record.get("rid")? {
        Value::Integer(v) if *v >= 0 => Some(*v as u64),
        Value::UnsignedInteger(v) => Some(*v),
        _ => None,
    }
}

/// Constant-time string equality for the prefix-hash compare. Both
/// inputs are user-controlled hex digests so a timing side-channel is
/// of limited cryptographic interest, but consistency with the rest
/// of the auth-adjacent code path is the cheaper default.
pub(crate) fn constant_time_str_eq(a: &str, b: &str) -> bool {
    crate::crypto::constant_time_eq(a.as_bytes(), b.as_bytes())
}

/// Issue #760 — map a runtime error to a stable NDJSON error code so
/// clients can branch on the failure class without parsing the
/// (translated, operator-controlled) message string. Mirrors the HTTP
/// status table in [`map_runtime_error`] but emits the shorter
/// machine-readable token.
pub(crate) fn ndjson_error_code(err: &crate::api::RedDBError) -> &'static str {
    use crate::api::RedDBError::*;
    match err {
        CommitUncertain { .. } => "commit_uncertain",
        MovedRedirect(_) => "moved",
        NotFound(_) => "not_found",
        ReadOnly(_) => "read_only",
        InvalidConfig(_) => "invalid_config",
        InvalidOperation(_) => "invalid_operation",
        Query(_) => "query_error",
        Validation { .. } => "validation_failed",
        FeatureNotEnabled(_) => "feature_not_enabled",
        SchemaVersionMismatch { .. } => "schema_version_mismatch",
        StorageIntegrity(_) => "storage_integrity_failed",
        QuotaExceeded(_) => "quota_exceeded",
        MaterializationLimitExceeded { .. } => "materialization_limit_exceeded",
        Engine(_) | Catalog(_) | Io(_) | VersionUnavailable | Internal(_) => "internal_error",
    }
}

/// Issue #763 — iterate over the NDJSON request body line by line,
/// trimming optional trailing `\r`. Empty lines are kept as empty
/// slices so callers can position-track for error reporting.
pub(crate) fn ndjson_split(body: &[u8]) -> impl Iterator<Item = &[u8]> {
    body.split(|b| *b == b'\n').map(|line| {
        if line.last() == Some(&b'\r') {
            &line[..line.len() - 1]
        } else {
            line
        }
    })
}

/// Issue #763 — parse the open frame.
/// Shape: `{"open":{"target":"<table>","columns":["c1","c2",...]}}`
pub(crate) fn parse_open_frame(line: &[u8]) -> Result<(String, Vec<String>), String> {
    let value: crate::json::Value =
        crate::json::from_slice(line).map_err(|err| format!("open frame is not JSON: {err}"))?;
    let open = value
        .get("open")
        .ok_or_else(|| "open frame missing 'open' field".to_string())?;
    let target = open
        .get("target")
        .and_then(crate::json::Value::as_str)
        .ok_or_else(|| "open.target missing or not a string".to_string())?
        .to_string();
    if !is_safe_sql_identifier(&target) {
        return Err(format!("open.target is not a safe identifier: {target}"));
    }
    let columns_v = open
        .get("columns")
        .and_then(crate::json::Value::as_array)
        .ok_or_else(|| "open.columns missing or not an array".to_string())?;
    if columns_v.is_empty() {
        return Err("open.columns must be a non-empty array".to_string());
    }
    let mut columns = Vec::with_capacity(columns_v.len());
    for c in columns_v {
        let name = c
            .as_str()
            .ok_or_else(|| "open.columns entry is not a string".to_string())?;
        if !is_safe_sql_identifier(name) {
            return Err(format!("column name is not a safe identifier: {name}"));
        }
        columns.push(name.to_string());
    }
    Ok((target, columns))
}

/// Issue #765 / S6 — read the optional `verify` field off the open frame
/// (`{"open":{...,"verify":"sha256"}}`). Falls back to `default` (the
/// `stream.integrity.default_verify` config) when absent or unparseable —
/// a malformed opt-in must never terminate a stream that would otherwise run.
pub(crate) fn parse_open_verify(
    line: &[u8],
    default: crate::runtime::integrity_tombstone::VerifyMode,
) -> crate::runtime::integrity_tombstone::VerifyMode {
    let Ok(value) = crate::json::from_slice::<crate::json::Value>(line) else {
        return default;
    };
    match value
        .get("open")
        .and_then(|open| open.get("verify"))
        .and_then(crate::json::Value::as_str)
    {
        Some(token) => crate::runtime::integrity_tombstone::VerifyMode::parse(token),
        None => default,
    }
}

/// Issue #765 / S6 — parse the client's terminal digest frame
/// (`{"end":{"sha256":"<hex>"}}`). Returns the expected digest string, or
/// `None` for any line that is not a well-formed end frame (those fall
/// through to the row parser).
pub(crate) fn parse_client_end_digest(line: &[u8]) -> Option<String> {
    let value: crate::json::Value = crate::json::from_slice(line).ok()?;
    value
        .get("end")?
        .get("sha256")
        .and_then(crate::json::Value::as_str)
        .map(str::to_string)
}

/// Coalesce only adjacent identities actually returned by this stream. Gaps
/// can belong to concurrent writers or other collections and stay visible.
fn retain_integrity_rid(
    ranges: &mut Vec<crate::runtime::integrity_tombstone::TombstoneRange>,
    table: &str,
    rid: u64,
) {
    if let Some(last) = ranges.last_mut() {
        if last.table == table && last.hi.checked_add(1) == Some(rid) {
            last.hi = rid;
            return;
        }
    }
    ranges.push(crate::runtime::integrity_tombstone::TombstoneRange::new(
        table, rid, rid,
    ));
}

/// Issue #763 — parse a row frame `{"row":{"c1":v1,...}}` into the
/// values aligned with `columns`. Missing keys map to JSON `null`.
pub(crate) fn parse_row_frame(
    line: &[u8],
    columns: &[String],
) -> Result<Vec<crate::json::Value>, String> {
    let value: crate::json::Value =
        crate::json::from_slice(line).map_err(|err| format!("row is not JSON: {err}"))?;
    let row = value
        .get("row")
        .ok_or_else(|| "row frame missing 'row' field".to_string())?;
    let obj = row
        .as_object()
        .ok_or_else(|| "row.row must be an object".to_string())?;
    let mut out = Vec::with_capacity(columns.len());
    for col in columns {
        out.push(obj.get(col).cloned().unwrap_or(crate::json::Value::Null));
    }
    Ok(out)
}

pub(crate) use reddb_wire::redwire::stream::is_safe_sql_identifier;

/// Issue #763 — render one JSON value as a SQL literal. Strings are
/// single-quote escaped; arrays/objects collapse to a JSON-encoded
/// string literal so the row still parses (the engine accepts text
/// for these in shim form).
pub(crate) fn render_sql_literal(value: &crate::json::Value) -> String {
    use crate::json::Value;
    match value {
        Value::Null => "NULL".to_string(),
        Value::Bool(true) => "TRUE".to_string(),
        Value::Bool(false) => "FALSE".to_string(),
        Value::Integer(n) => n.to_string(),
        Value::Number(n) => {
            if n.is_finite() {
                if n.fract() == 0.0 && n.abs() < 1e18 {
                    format!("{}", *n as i64)
                } else {
                    format!("{n}")
                }
            } else {
                "NULL".to_string()
            }
        }
        Value::String(s) => sql_quote(s),
        other => sql_quote(&other.to_string_compact()),
    }
}

fn sql_quote(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('\'');
    for ch in s.chars() {
        if ch == '\'' {
            out.push_str("''");
        } else {
            out.push(ch);
        }
    }
    out.push('\'');
    out
}

/// Issue #763 — build a single `INSERT INTO ... VALUES (...),(...),...`
/// SQL statement for one chunk. Identifiers were validated at open;
/// values are escaped per [`render_sql_literal`].
pub(crate) fn build_insert_sql(
    table: &str,
    columns: &[String],
    rows: &[Vec<crate::json::Value>],
) -> Result<String, String> {
    if rows.is_empty() {
        return Err("cannot build INSERT for an empty chunk".to_string());
    }
    let mut sql = String::with_capacity(64 + rows.len() * 32);
    sql.push_str("INSERT INTO ");
    sql.push_str(table);
    sql.push_str(" (");
    for (i, c) in columns.iter().enumerate() {
        if i > 0 {
            sql.push_str(", ");
        }
        sql.push_str(c);
    }
    sql.push_str(") VALUES ");
    for (ri, row) in rows.iter().enumerate() {
        if row.len() != columns.len() {
            return Err(format!(
                "row {ri} has {} values, expected {}",
                row.len(),
                columns.len()
            ));
        }
        if ri > 0 {
            sql.push_str(", ");
        }
        sql.push('(');
        for (i, v) in row.iter().enumerate() {
            if i > 0 {
                sql.push_str(", ");
            }
            sql.push_str(&render_sql_literal(v));
        }
        sql.push(')');
    }
    Ok(sql)
}

/// Issue #767 / S8 — sha-256 prefix of the query text. Used as the
/// `query_hash` field on `stream.opened` audit events so operators can
/// correlate events to query templates without leaking parameter
/// values into the audit log.
pub(crate) fn query_hash_prefix(query: &str) -> String {
    let digest = crate::crypto::sha256(query.as_bytes());
    crate::utils::to_hex_prefix(&digest, 8)
}

/// Issue #767 / S8 — when the lease will outlive the bearer credential
/// (JWT `exp` lands inside the snapshot-TTL window), emit the
/// dedicated `stream.token_expired_during_lease` audit event exactly
/// once per open. Returns `true` if the event was emitted.
pub(crate) fn maybe_audit_token_expired_during_lease(
    runtime: &crate::runtime::RedDBRuntime,
    ctx: &crate::server::routing::StreamAuditCtx,
    lease: &crate::server::output_stream::StreamLease,
    now_ms: u64,
) -> bool {
    let Some(token) = ctx.token else {
        return false;
    };
    let Some(exp_ms) = crate::server::output_stream::parse_jwt_exp_ms(token) else {
        return false;
    };
    let deadline = lease
        .opened_at_ms
        .saturating_add(lease.config.snapshot_ttl_ms);
    // Token already expired by the time we cleared the auth gate, or
    // will expire before the lease's snapshot TTL would. Either way,
    // the lease — not the bearer — is what governs subsequent chunks,
    // so flag the event for compliance review.
    if exp_ms <= now_ms || exp_ms < deadline {
        crate::server::output_stream::audit_token_expired_during_lease(
            runtime,
            &lease.lease_handle,
            ctx.principal,
            exp_ms,
        );
        true
    } else {
        false
    }
}

pub(crate) fn is_stream_ask_query_body(body: &[u8]) -> bool {
    // Fast rejection: an `ASK ... STREAM` query must contain both `ask` and
    // `stream` (case-insensitive) somewhere in the request bytes.
    if body.len() < 10
        || !body.windows(3).any(|w| w.eq_ignore_ascii_case(b"ask"))
        || !body.windows(6).any(|w| w.eq_ignore_ascii_case(b"stream"))
    {
        return false;
    }
    extract_query_request(body)
        .map(|request| is_stream_ask_query(&request.query))
        .unwrap_or(false)
}

fn is_stream_ask_query(query: &str) -> bool {
    let bytes = query.as_bytes();
    if bytes.len() < 10
        || !bytes.windows(3).any(|w| w.eq_ignore_ascii_case(b"ask"))
        || !bytes.windows(6).any(|w| w.eq_ignore_ascii_case(b"stream"))
    {
        return false;
    }
    matches!(
        reddb_rql::modes::parse_multi(query),
        Ok(reddb_rql::ast::QueryExpr::Ask(ask)) if ask.stream
    )
}

fn write_sse_http_response<W: std::io::Write>(
    response: &HttpResponse,
    writer: &mut W,
) -> io::Result<()> {
    if response.content_type != "text/event-stream" {
        response.write_to(writer)?;
        writer.flush()?;
        return Ok(());
    }

    let header = format!(
        "HTTP/1.1 {} {}\r\nContent-Type: {}\r\nCache-Control: no-cache\r\nConnection: close\r\n",
        response.status,
        status_text(response.status),
        response.content_type
    );
    writer.write_all(header.as_bytes())?;
    for (name, value) in &response.extra_headers {
        writer.write_all(name.as_bytes())?;
        writer.write_all(b": ")?;
        writer.write_all(value.as_bytes())?;
        writer.write_all(b"\r\n")?;
    }
    writer.write_all(b"\r\n")?;
    flush_sse_frames(&response.body, writer)
}

fn write_sse_response_header<W: std::io::Write>(status: u16, writer: &mut W) -> io::Result<()> {
    let header = format!(
        "HTTP/1.1 {} {}\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\nConnection: close\r\n\r\n",
        status,
        status_text(status),
    );
    writer.write_all(header.as_bytes())?;
    writer.flush()
}

fn flush_sse_frames<W: std::io::Write>(body: &[u8], writer: &mut W) -> io::Result<()> {
    let mut start = 0;
    while let Some(offset) = body[start..]
        .windows(2)
        .position(|window| window == b"\n\n")
    {
        let end = start + offset + 2;
        writer.write_all(&body[start..end])?;
        writer.flush()?;
        start = end;
    }
    if start < body.len() {
        writer.write_all(&body[start..])?;
        writer.flush()?;
    }
    Ok(())
}

fn ask_sse_response(result: &crate::runtime::RuntimeQueryResult) -> HttpResponse {
    match ask_sse_body(result) {
        Some(body) => HttpResponse {
            status: 200,
            body: body.into_bytes().into(),
            content_type: "text/event-stream",
            extra_headers: Vec::new(),
        },
        None => HttpResponse {
            status: 500,
            body: crate::runtime::ai::sse_frame_encoder::encode(
                &crate::runtime::ai::sse_frame_encoder::Frame::Error {
                    code: 500,
                    message: "ASK STREAM result missing ASK row".to_string(),
                },
            )
            .into_bytes()
            .into(),
            content_type: "text/event-stream",
            extra_headers: Vec::new(),
        },
    }
}

fn ask_sse_error_response(err: &crate::api::RedDBError) -> HttpResponse {
    let (code, message) = match err {
        crate::api::RedDBError::Validation { message, .. } => (422, message.clone()),
        _ => map_runtime_error(err),
    };
    HttpResponse {
        status: 200,
        body: crate::runtime::ai::sse_frame_encoder::encode(
            &crate::runtime::ai::sse_frame_encoder::Frame::Error { code, message },
        )
        .into_bytes()
        .into(),
        content_type: "text/event-stream",
        extra_headers: Vec::new(),
    }
}

fn ask_sse_body(result: &crate::runtime::RuntimeQueryResult) -> Option<String> {
    use crate::runtime::ai::sse_frame_encoder::{
        encode, AuditSummary, Frame, SourceRow, ValidationWarning,
    };

    if result.statement != "ask" {
        return None;
    }
    let row = result.result.records.first()?;
    let sources_json = schema_json_field(row, "sources_flat").unwrap_or(JsonValue::Array(vec![]));
    let validation_json =
        schema_json_field(row, "validation").unwrap_or(JsonValue::Object(Map::new()));

    let sources_flat = sources_json
        .as_array()
        .unwrap_or(&[])
        .iter()
        .filter_map(|source| {
            let urn = source.get("urn").and_then(JsonValue::as_str)?.to_string();
            let payload = source
                .get("payload")
                .and_then(JsonValue::as_str)
                .map(ToString::to_string)
                .unwrap_or_else(|| source.to_string_compact());
            Some(SourceRow { urn, payload })
        })
        .collect();

    let warnings = validation_json
        .get("warnings")
        .and_then(JsonValue::as_array)
        .unwrap_or(&[])
        .iter()
        .filter_map(|warning| {
            Some(ValidationWarning {
                kind: warning.get("kind").and_then(JsonValue::as_str)?.to_string(),
                detail: warning
                    .get("detail")
                    .and_then(JsonValue::as_str)
                    .unwrap_or("")
                    .to_string(),
            })
        })
        .collect();

    let audit = AuditSummary {
        provider: schema_text_field(row, "provider").unwrap_or_default(),
        model: schema_text_field(row, "model").unwrap_or_default(),
        prompt_tokens: schema_u32_field(row, "prompt_tokens").unwrap_or(0),
        completion_tokens: schema_u32_field(row, "completion_tokens").unwrap_or(0),
        cache_hit: schema_bool_field(row, "cache_hit").unwrap_or(false),
    };

    let mut body = String::new();
    body.push_str(&encode(&Frame::Sources { sources_flat }));
    for token in ask_answer_tokens(row)
        .unwrap_or_else(|| vec![schema_text_field(row, "answer").unwrap_or_default()])
    {
        body.push_str(&encode(&Frame::AnswerToken { text: token }));
    }
    body.push_str(&encode(&Frame::Validation {
        ok: validation_json
            .get("ok")
            .and_then(JsonValue::as_bool)
            .unwrap_or(true),
        warnings,
        audit,
    }));
    Some(body)
}

fn ask_sse_validation_frame(
    result: &crate::runtime::RuntimeQueryResult,
) -> Option<crate::runtime::ai::sse_frame_encoder::Frame> {
    use crate::runtime::ai::sse_frame_encoder::{AuditSummary, Frame, ValidationWarning};

    if result.statement != "ask" {
        return None;
    }
    let row = result.result.records.first()?;
    let validation_json =
        schema_json_field(row, "validation").unwrap_or(JsonValue::Object(Map::new()));
    let warnings = validation_json
        .get("warnings")
        .and_then(JsonValue::as_array)
        .unwrap_or(&[])
        .iter()
        .filter_map(|warning| {
            Some(ValidationWarning {
                kind: warning.get("kind").and_then(JsonValue::as_str)?.to_string(),
                detail: warning
                    .get("detail")
                    .and_then(JsonValue::as_str)
                    .unwrap_or("")
                    .to_string(),
            })
        })
        .collect();
    let audit = AuditSummary {
        provider: schema_text_field(row, "provider").unwrap_or_default(),
        model: schema_text_field(row, "model").unwrap_or_default(),
        prompt_tokens: schema_u32_field(row, "prompt_tokens").unwrap_or(0),
        completion_tokens: schema_u32_field(row, "completion_tokens").unwrap_or(0),
        cache_hit: schema_bool_field(row, "cache_hit").unwrap_or(false),
    };
    Some(Frame::Validation {
        ok: validation_json
            .get("ok")
            .and_then(JsonValue::as_bool)
            .unwrap_or(true),
        warnings,
        audit,
    })
}

fn reddb_error_to_io(err: crate::api::RedDBError) -> io::Error {
    io::Error::other(err.to_string())
}

fn ask_answer_tokens(
    record: &crate::storage::query::unified::UnifiedRecord,
) -> Option<Vec<String>> {
    let value = schema_json_field(record, "answer_tokens")?;
    let tokens = value
        .as_array()?
        .iter()
        .filter_map(|token| token.as_str().map(ToString::to_string))
        .collect::<Vec<_>>();
    (!tokens.is_empty()).then_some(tokens)
}

fn schema_field<'a>(
    record: &'a crate::storage::query::unified::UnifiedRecord,
    name: &str,
) -> Option<&'a Value> {
    record
        .iter_fields()
        .find_map(|(key, value)| (key.as_ref() == name).then_some(value))
}

fn schema_text_field(
    record: &crate::storage::query::unified::UnifiedRecord,
    name: &str,
) -> Option<String> {
    match schema_field(record, name)? {
        Value::Text(s) => Some(s.to_string()),
        Value::Email(s) | Value::Url(s) | Value::NodeRef(s) | Value::EdgeRef(s) => Some(s.clone()),
        other => Some(format!("{other}")),
    }
}

fn schema_u32_field(
    record: &crate::storage::query::unified::UnifiedRecord,
    name: &str,
) -> Option<u32> {
    match schema_field(record, name)? {
        Value::Integer(n) => (*n >= 0).then_some((*n).min(u32::MAX as i64) as u32),
        Value::UnsignedInteger(n) => Some((*n).min(u32::MAX as u64) as u32),
        Value::BigInt(n)
        | Value::TimestampMs(n)
        | Value::Timestamp(n)
        | Value::Duration(n)
        | Value::Decimal(n) => (*n >= 0).then_some((*n).min(u32::MAX as i64) as u32),
        Value::Float(n) => (*n >= 0.0).then_some((*n).min(u32::MAX as f64) as u32),
        _ => None,
    }
}

fn schema_bool_field(
    record: &crate::storage::query::unified::UnifiedRecord,
    name: &str,
) -> Option<bool> {
    match schema_field(record, name)? {
        Value::Boolean(value) => Some(*value),
        _ => None,
    }
}

fn schema_json_field(
    record: &crate::storage::query::unified::UnifiedRecord,
    name: &str,
) -> Option<JsonValue> {
    match schema_field(record, name)? {
        Value::Json(bytes) => crate::document_body::decode_container_to_json(bytes)
            .or_else(|| crate::json::from_slice(bytes).ok()),
        Value::Text(text) => crate::json::from_str(text).ok(),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn stream_read_budget_classifies_scoped_reads_and_excludes_mutation_acks() {
        assert!(super::is_budgeted_stream_read("SELECT id FROM t"));
        assert!(super::is_budgeted_stream_read(
            "WITHIN TENANT 'acme' SELECT id FROM t"
        ));
        assert!(!super::is_budgeted_stream_read(
            "INSERT INTO t (id) VALUES (1)"
        ));
        assert!(!super::is_budgeted_stream_read(
            "CREATE TABLE t (id INTEGER)"
        ));
        assert!(!super::is_budgeted_stream_read("not a query"));
    }
    use super::*;
    use crate::api::RedDBOptions;
    use crate::runtime::RedDBRuntime;
    use std::collections::BTreeMap;
    use std::io::{Read, Write};
    use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use std::thread::{self, JoinHandle};
    use std::time::Duration;

    static ASK_ENV_LOCK: Mutex<()> = Mutex::new(());

    const VERIFIED_INGEST: &[u8] = b"{\"open\":{\"target\":\"cold_ingest\",\"columns\":[\"value\"],\"verify\":\"sha256\"}}\n{\"row\":{\"value\":1}}\n{\"end\":{\"sha256\":\"incorrect\"}}\n";

    fn cold_integrity_ingest_runtime(read_bytes_max: usize) -> (tempfile::TempDir, RedDBRuntime) {
        let directory = tempfile::tempdir().expect("cold integrity fixture");
        let runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(directory.path().join("ingest.rdb"))
                .with_memory_budget(128 * 1024 * 1024)
                .with_storage_profile(
                    crate::storage::StorageDeployPreset::PrimaryReplicaDev.selection(),
                )
                .expect("profile"),
        )
        .expect("runtime");
        runtime
            .execute_query("CREATE TABLE cold_ingest (value INT)")
            .expect("table");
        let store = runtime.db().store();
        store
            .try_set_config_tree(
                crate::runtime::integrity_tombstone::TOMBSTONE_KEY,
                &crate::serde_json::Value::String("[]".to_string()),
            )
            .expect("tombstones");
        store
            .try_set_config_tree(
                "stream.integrity.default_verify",
                &crate::serde_json::Value::String("sha256".into()),
            )
            .expect("persisted verification default");
        store.persist().expect("publish tombstones");
        let manager = store.get_collection("red.config").expect("config");
        let pager = Arc::clone(store.pager().expect("pager"));
        let data = Arc::new(crate::storage::engine::BTree::new(pager));
        manager
            .try_for_each_entity(usize::MAX, |entity| {
                let bytes = reddb_engine::storage::metadata_codec::serialize_entity_record(
                    entity,
                    None,
                    store.format_version(),
                );
                data.insert(&entity.id.raw().to_be_bytes(), &bytes)
                    .expect("private native config");
                true
            })
            .expect("copy native config");
        let root = data.root_page_id();
        manager.install_backing(
            Arc::new(reddb_engine::storage::collection_read::PagedCollection::new(data)),
            root,
            store.format_version(),
            read_bytes_max,
            manager.count() as u64,
        );
        (directory, runtime)
    }

    #[test]
    fn cold_integrity_unavailable_refuses_verified_ingest_before_commit() {
        let (_directory, runtime) = cold_integrity_ingest_runtime(1);
        let store = runtime.db().store();
        let server = crate::RedDBServer::new(runtime.clone());
        let mut response = Vec::new();
        server
            .handle_query_ndjson_input_stream(
                VERIFIED_INGEST.to_vec(),
                &crate::server::routing::StreamAuditCtx {
                    principal: "fixture",
                    token: None,
                },
                None,
                &mut response,
            )
            .expect("HTTP response");
        let response = String::from_utf8(response).expect("HTTP text");
        assert!(response.contains("stream_config_unavailable"), "{response}");
        assert!(
            !response.starts_with("HTTP/1.1 200"),
            "unavailable integrity state must reject ingress"
        );
        assert_eq!(
            store.get_collection("cold_ingest").expect("table").count(),
            0,
            "no rows can commit after failed pre-ingest integrity read"
        );
    }

    #[test]
    fn cold_integrity_failed_digest_quarantines_committed_rows_and_persists_ranges() {
        let (_directory, runtime) = cold_integrity_ingest_runtime(128 * 1024);
        let store = runtime.db().store();
        let server = RedDBServer::new(runtime.clone());
        let mut response = Vec::new();
        server
            .handle_query_ndjson_input_stream(
                VERIFIED_INGEST.to_vec(),
                &crate::server::routing::StreamAuditCtx {
                    principal: "fixture",
                    token: None,
                },
                None,
                &mut response,
            )
            .expect("HTTP response");
        let response = String::from_utf8(response).expect("HTTP text");
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        assert!(response.contains("integrity_failed"), "{response}");
        assert!(
            !response.contains("integrity_tombstone_persistence_failed"),
            "{response}"
        );
        assert_eq!(
            store.get_collection("cold_ingest").expect("table").count(),
            1,
            "quarantine must preserve the physical row"
        );
        assert!(runtime
            .execute_query("SELECT * FROM cold_ingest")
            .expect("quarantined read")
            .result
            .records
            .is_empty());
        let persisted =
            crate::runtime::integrity_tombstone::load_ranges(&store).expect("durable ranges");
        assert_eq!(persisted.len(), 1);
        assert_eq!(persisted[0].table, "cold_ingest");
        assert_eq!(persisted[0].lo, persisted[0].hi);
    }

    #[test]
    fn cold_integrity_quarantine_does_not_hide_interleaved_rows() {
        struct InterleavedWriter {
            runtime: RedDBRuntime,
            response: Vec<u8>,
            inserted: bool,
        }
        impl Write for InterleavedWriter {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                if !self.inserted {
                    self.inserted = true;
                    self.runtime
                        .execute_query("INSERT INTO cold_ingest (value) VALUES (99)")
                        .expect("other writer commits after integrity admission");
                }
                self.response.extend_from_slice(bytes);
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let (_directory, runtime) = cold_integrity_ingest_runtime(128 * 1024);
        let server = RedDBServer::new(runtime.clone());
        let mut writer = InterleavedWriter {
            runtime: runtime.clone(),
            response: Vec::new(),
            inserted: false,
        };
        server
            .handle_query_ndjson_input_stream(
                VERIFIED_INGEST.to_vec(),
                &crate::server::routing::StreamAuditCtx {
                    principal: "fixture",
                    token: None,
                },
                None,
                &mut writer,
            )
            .expect("HTTP response");
        let response = String::from_utf8(writer.response).expect("HTTP text");
        assert!(response.contains("integrity_failed"), "{response}");
        runtime.invalidate_result_cache();
        let visible = runtime
            .execute_query("SELECT * FROM cold_ingest")
            .expect("unrelated row remains readable");
        assert_eq!(
            visible.result.records.len(),
            1,
            "quarantine must exclude the other writer's committed row"
        );
        assert_eq!(
            visible.result.records[0].get("value"),
            Some(&reddb_types::Value::Integer(99))
        );
    }

    #[test]
    fn cold_integrity_exact_large_ids_survive_the_terminal_envelope() {
        let (_directory, runtime) = cold_integrity_ingest_runtime(128 * 1024);
        let store = runtime.db().store();
        let high_water = 1_u64 << 60;
        store.register_entity_id(crate::storage::EntityId::new(high_water));
        let server = RedDBServer::new(runtime);
        let mut response = Vec::new();
        server
            .handle_query_ndjson_input_stream(
                VERIFIED_INGEST.to_vec(),
                &crate::server::routing::StreamAuditCtx {
                    principal: "fixture",
                    token: None,
                },
                None,
                &mut response,
            )
            .expect("HTTP response");
        let ranges =
            crate::runtime::integrity_tombstone::load_ranges(&store).expect("durable exact range");
        assert_eq!(ranges.len(), 1);
        let range = &ranges[0];
        assert!(
            range.lo > high_water && range.lo < high_water + 128,
            "insert identity near seeded high water: {}",
            range.lo
        );
        let response = String::from_utf8(response).expect("HTTP text");
        let expected = format!("\"tombstoned_rid_range\":[{},{}]", range.lo, range.hi);
        assert!(
            response.contains(&expected),
            "large quarantine IDs must not round through f64: {response}"
        );
    }

    #[test]
    fn cold_stream_config_http_ingest_honors_persisted_verification_default() {
        let (_directory, runtime) = cold_integrity_ingest_runtime(128 * 1024);
        let server = RedDBServer::new(runtime.clone());
        let body = String::from_utf8(VERIFIED_INGEST.to_vec())
            .expect("fixture text")
            .replace(",\"verify\":\"sha256\"", "");
        let mut response = Vec::new();
        server
            .handle_query_ndjson_input_stream(
                body.into_bytes(),
                &crate::server::routing::StreamAuditCtx {
                    principal: "fixture",
                    token: None,
                },
                None,
                &mut response,
            )
            .expect("HTTP response");
        let response = String::from_utf8(response).expect("HTTP text");
        assert!(
            response.contains("integrity_failed"),
            "cold persisted default must enable digest verification: {response}"
        );
        assert_eq!(
            runtime
                .db()
                .store()
                .get_collection("cold_ingest")
                .expect("table")
                .count(),
            1,
            "quarantine preserves the committed physical row"
        );
        assert!(runtime
            .execute_query("SELECT * FROM cold_ingest")
            .expect("filtered read")
            .result
            .records
            .is_empty());
    }

    fn make_server() -> RedDBServer {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        RedDBServer::new(rt)
    }

    fn body_str(resp: &HttpResponse) -> String {
        String::from_utf8_lossy(&resp.body).to_string()
    }

    #[test]
    fn http_query_unique_rejections_preserve_client_error_and_batch_atomicity() {
        for method in ["HASH", "BTREE"] {
            let server = make_server();
            for query in [
                "CREATE TABLE unique_http (id INTEGER, payload TEXT)".to_string(),
                format!("CREATE UNIQUE INDEX unique_http_id ON unique_http (id) USING {method}"),
                "INSERT INTO unique_http (id, payload) VALUES (1, 'original')".to_string(),
            ] {
                let body = format!(r#"{{"query":"{query}"}}"#);
                let response = server.handle_query(body.into_bytes());
                assert_eq!(response.status, 200, "{}", body_str(&response));
            }

            for body in [
                r#"{"query":"INSERT INTO unique_http (id,payload) VALUES (1,'duplicate')"}"#,
                r#"{"query":"INSERT INTO unique_http (id,payload) VALUES ($1,$2)","params":[1,"duplicate"]}"#,
                r#"{"query":"INSERT INTO unique_http (id,payload) VALUES (2,'new'),(1,'duplicate')"}"#,
                r#"{"query":"INSERT INTO unique_http (id,payload) VALUES ($1,$2),($3,$4)","params":[2,"new",2,"duplicate"]}"#,
            ] {
                let response = server.handle_query(body.as_bytes().to_vec());
                assert_eq!(response.status, 400, "{method}: {}", body_str(&response));
                assert!(body_str(&response).contains("duplicate key violates unique index"));
                let rows = server
                    .runtime
                    .execute_query("SELECT id, payload FROM unique_http")
                    .expect("read after rejected insert")
                    .result
                    .records;
                assert_eq!(
                    rows.len(),
                    1,
                    "a rejected batch must not install its prefix"
                );
                assert_eq!(rows[0].get("id"), Some(&Value::Integer(1)));
                assert_eq!(rows[0].get("payload"), Some(&Value::text("original")));
            }

            let response = server.handle_query(
                br#"{"query":"INSERT INTO unique_http (id,payload) VALUES (2,'retry')"}"#.to_vec(),
            );
            assert_eq!(response.status, 200, "{}", body_str(&response));
        }
    }

    #[test]
    fn http_query_prevalidated_unique_rejection_preserves_native_error() {
        use crate::application::ports::RuntimeEntityPort;
        use crate::application::{CreateRowInput, CreateRowsBatchInput};

        let server = make_server();
        for query in [
            "CREATE TABLE unique_prevalidated (id INTEGER)",
            "CREATE UNIQUE INDEX unique_prevalidated_id ON unique_prevalidated (id) USING BTREE",
            "INSERT INTO unique_prevalidated (id) VALUES (1)",
        ] {
            server.runtime.execute_query(query).expect("fixture");
        }
        let error = server
            .runtime
            .create_rows_batch_prevalidated_with_outputs(CreateRowsBatchInput {
                collection: "unique_prevalidated".to_string(),
                rows: vec![CreateRowInput {
                    collection: "unique_prevalidated".to_string(),
                    fields: vec![("id".to_string(), Value::Integer(1))],
                    metadata: Vec::new(),
                    node_links: Vec::new(),
                    vector_links: Vec::new(),
                }],
                suppress_events: false,
            })
            .err()
            .expect("prevalidated input must still enforce standalone UNIQUE indexes");
        assert!(matches!(error, crate::RedDBError::Query(_)), "{error}");
        assert_eq!(map_runtime_error(&error).0, 400);
    }

    #[test]
    fn http_query_buffers_share_the_budget_until_the_last_transport_owner_drops() {
        assert_http_query_buffer_ownership(1024 * 1024, false);
    }

    #[test]
    fn http_query_buffers_compete_with_storage_growth_and_release_it_for_retry() {
        // The 256KiB insert also reserves its complete storage/WAL workspace.
        // This larger control budget admits that write when responses are gone.
        assert_http_query_buffer_ownership(2 * 1024 * 1024, true);
    }

    fn assert_http_query_buffer_ownership(budget: u64, check_writes: bool) {
        let runtime =
            RedDBRuntime::with_options(RedDBOptions::in_memory().with_memory_budget(budget))
                .expect("runtime");
        runtime
            .execute_query("CREATE TABLE response_buffers (payload TEXT)")
            .expect("table");
        let payload = "x".repeat(64 * 1024);
        runtime
            .execute_query_with_params(
                "INSERT INTO response_buffers (payload) VALUES ($1)",
                &[Value::text(payload.clone())],
            )
            .expect("seed fits budget");
        let servers = [
            RedDBServer::new(runtime.clone()),
            RedDBServer::new(runtime.clone()),
        ];
        let request = br#"{"query":"SELECT payload FROM response_buffers"}"#;
        assert_eq!(servers[0].handle_query(request.to_vec()).status, 200);
        let mut responses = Vec::new();
        let mut refused = false;
        for request_id in 0..32 {
            let response = servers[request_id % 2].handle_query(request.to_vec());
            if response.status != 200 {
                assert_eq!(response.status, 507, "{}", body_str(&response));
                assert!(body_str(&response).contains("memory_limit_exceeded"));
                refused = true;
                break;
            }
            responses.push(response);
        }
        assert!(
            refused,
            "retained responses must compete for the shared runtime budget"
        );
        assert!(
            !responses.is_empty(),
            "a fitting response must succeed first"
        );
        runtime.refresh_memory_accounting();
        assert!(runtime.memory_accounting().total_used_bytes() <= budget);

        let copies: Vec<_> = responses
            .iter()
            .map(|response| response.body.clone())
            .collect();
        for (response, copy) in responses.iter().zip(&copies) {
            assert_eq!(
                response.body.as_ptr(),
                copy.as_ptr(),
                "transport clones share their allocation"
            );
        }
        let outgoing: Vec<_> = responses
            .into_iter()
            .map(super::super::axum_edge::buffered_response_to_axum)
            .collect();
        assert_eq!(servers[0].handle_query(request.to_vec()).status, 507);
        let competing_payload = Value::text("y".repeat(256 * 1024));
        let insert = "INSERT INTO response_buffers (payload) VALUES ($1)";
        if check_writes {
            let refused_write = runtime
                .execute_query_with_params(insert, std::slice::from_ref(&competing_payload))
                .expect_err("retained responses and writes compete for the same budget");
            assert!(
                refused_write.to_string().contains("over budget"),
                "{refused_write}"
            );
        }
        drop(copies);
        assert_eq!(
            servers[0].handle_query(request.to_vec()).status,
            507,
            "queued transport still owns responses"
        );
        assert_eq!(
            servers[1]
                .handle_query(br#"{"query":"SELECT 1 AS healthy"}"#.to_vec())
                .status,
            200
        );
        drop(outgoing);

        let retried = servers[0].handle_query(request.to_vec());
        assert_eq!(retried.status, 200, "last owner returns headroom");
        assert!(
            body_str(&retried).contains(&payload),
            "response retains the complete value"
        );
        assert_eq!(
            runtime
                .execute_query("SELECT COUNT(*) AS n FROM response_buffers")
                .expect("read after refusal")
                .result
                .records[0]
                .get("n"),
            Some(&Value::Integer(1))
        );
        drop(retried);
        if check_writes {
            runtime
                .execute_query_with_params(insert, &[competing_payload])
                .expect("the identical write fits after transport releases its buffers");
            assert_eq!(
                runtime
                    .execute_query("SELECT COUNT(*) AS n FROM response_buffers")
                    .expect("count after retry")
                    .result
                    .records[0]
                    .get("n"),
                Some(&Value::Integer(2))
            );
        }
    }

    #[test]
    fn http_query_params_select_round_trip() {
        // Mirrors `rpc_stdio::query_with_int_text_params_round_trips` over
        // the HTTP transport. Inserts via unparameterized SQL, then issues
        // a SELECT carrying both an int and a text `$N`.
        let server = make_server();
        let ddl = br#"{"query": "CREATE TABLE p (id INTEGER, name TEXT)"}"#;
        let r = server.handle_query(ddl.to_vec());
        assert_eq!(r.status, 200, "ddl: {}", body_str(&r));

        for ins in [
            br#"{"query": "INSERT INTO p (id, name) VALUES (1, 'Alice')"}"# as &[u8],
            br#"{"query": "INSERT INTO p (id, name) VALUES (2, 'Bob')"}"#,
        ] {
            let r = server.handle_query(ins.to_vec());
            assert_eq!(r.status, 200, "insert: {}", body_str(&r));
        }

        let sel = br#"{"query": "SELECT id, name FROM p WHERE id = $1 AND name = $2", "params": [1, "Alice"]}"#;
        let r = server.handle_query(sel.to_vec());
        assert_eq!(r.status, 200, "select: {}", body_str(&r));
        let text = body_str(&r);
        assert!(
            text.contains("\"Alice\""),
            "expected Alice in response: {text}"
        );
        assert!(
            !text.contains("\"Bob\""),
            "Bob should be filtered out: {text}"
        );
    }

    #[test]
    fn http_query_params_typed_json_values_round_trip() {
        let server = make_server();
        let ddl = br#"{"query": "CREATE TABLE value_params (ok BOOLEAN, score FLOAT, payload BLOB, body JSON, seen_at TIMESTAMP, ident UUID)"}"#;
        let r = server.handle_query(ddl.to_vec());
        assert_eq!(r.status, 200, "ddl: {}", body_str(&r));

        let insert = br#"{"query": "INSERT INTO value_params (ok, score, payload, body, seen_at, ident) VALUES ($1, $2, $3, $4, $5, $6)", "params": [true, 1.5, {"$bytes":"3q2+7w=="}, {"z":[1,{"a":true}],"a":null}, {"$ts":"1700000000"}, {"$uuid":"00112233-4455-6677-8899-aabbccddeeff"}]}"#;
        let r = server.handle_query(insert.to_vec());
        assert_eq!(r.status, 200, "insert: {}", body_str(&r));

        let r = server.handle_query(br#"{"query": "SELECT * FROM value_params"}"#.to_vec());
        assert_eq!(r.status, 200, "select: {}", body_str(&r));
        let text = body_str(&r);
        assert!(text.contains("true"), "bool missing: {text}");
        assert!(text.contains("1.5"), "float missing: {text}");
        assert!(text.contains("deadbeef"), "blob missing: {text}");
        assert!(text.contains("\"a\":null"), "json missing: {text}");
        assert!(text.contains("1700000000"), "timestamp missing: {text}");
        assert!(
            text.contains("00112233445566778899aabbccddeeff"),
            "uuid missing: {text}"
        );
    }

    #[test]
    fn http_query_params_arity_mismatch_returns_400() {
        let server = make_server();
        let ddl = br#"{"query": "CREATE TABLE pa (id INTEGER)"}"#;
        assert_eq!(server.handle_query(ddl.to_vec()).status, 200);

        let body = br#"{"query": "SELECT * FROM pa WHERE id = $1", "params": [1, 2]}"#;
        let r = server.handle_query(body.to_vec());
        assert_eq!(r.status, 400, "body: {}", body_str(&r));
        let text = body_str(&r).to_lowercase();
        assert!(text.contains(r#""code":"invalid_params""#), "got: {text}");
        assert!(
            text.contains("param") || text.contains("arity"),
            "got: {text}"
        );
    }

    #[test]
    fn http_query_params_must_be_array() {
        let server = make_server();
        let body = br#"{"query": "SELECT 1", "params": "not-an-array"}"#;
        let r = server.handle_query(body.to_vec());
        assert_eq!(r.status, 400);
        let text = body_str(&r);
        assert!(text.contains(r#""code":"INVALID_PARAMS""#), "got: {text}");
        assert!(text.contains("params"), "got: {text}");
    }

    #[test]
    fn http_query_malformed_json_returns_json_error_instead_of_sql_parse_error() {
        let server = make_server();
        let r = server.handle_query(br#"{"query": "#.to_vec());

        assert_eq!(r.status, 400, "{}", body_str(&r));
        let text = body_str(&r);
        assert!(text.contains("invalid JSON body"), "got: {text}");
        assert!(
            !text.to_lowercase().contains("unexpected token"),
            "malformed JSON should not fall through to SQL parsing: {text}"
        );
    }

    #[test]
    fn http_query_projected_values_do_not_include_internal_metadata() {
        let server = make_server();
        assert_eq!(
            server
                .handle_query(
                    br#"{"query": "CREATE TABLE products (id INTEGER, name TEXT, price INTEGER)"}"#
                        .to_vec()
                )
                .status,
            200
        );
        assert_eq!(
            server
                .handle_query(br#"{"query": "INSERT INTO products (id, name, price) VALUES (1, 'Red Cloud', 99)"}"#.to_vec())
                .status,
            200
        );

        let r = server.handle_query(
            br#"{"query": "SELECT name, price FROM products WHERE id = 1"}"#.to_vec(),
        );

        assert_eq!(r.status, 200, "{}", body_str(&r));
        let json: crate::json::Value = crate::json::from_str(&body_str(&r)).expect("query json");
        let columns = json
            .get("result")
            .and_then(|value| value.get("columns"))
            .and_then(crate::json::Value::as_array)
            .expect("columns");
        assert_eq!(columns, &vec![crate::json!("name"), crate::json!("price")]);
        let values = json
            .get("result")
            .and_then(|value| value.get("records"))
            .and_then(crate::json::Value::as_array)
            .and_then(|records| records.first())
            .and_then(|record| record.get("values"))
            .and_then(crate::json::Value::as_object)
            .expect("record values");
        let keys: Vec<&str> = values.keys().map(String::as_str).collect();
        assert_eq!(keys, vec!["name", "price"], "values: {values:?}");
        assert!(
            !values.contains_key("rid")
                && !values.contains_key("collection")
                && !values.contains_key("kind"),
            "internal metadata leaked into values: {values:?}"
        );
    }

    #[test]
    fn http_query_no_params_keeps_legacy_path() {
        // Sanity: absence of `params` keeps the existing single-arg
        // `execute_query(sql)` path so legacy clients are unaffected.
        let server = make_server();
        let ddl = br#"{"query": "CREATE TABLE legacy (id INTEGER)"}"#;
        assert_eq!(server.handle_query(ddl.to_vec()).status, 200);
        let r = server.handle_query(br#"{"query": "SELECT * FROM legacy"}"#.to_vec());
        assert_eq!(r.status, 200, "{}", body_str(&r));
    }

    #[test]
    fn http_query_ask_prompt_token_guard_returns_413_with_limit_name() {
        let server = make_server();
        server
            .runtime
            .execute_query("SET CONFIG ask.max_prompt_tokens = 1")
            .expect("set prompt guard");

        let r = server.handle_query(br#"{"query": "ASK 'why did login fail?'"}"#.to_vec());

        assert_eq!(r.status, 413, "{}", body_str(&r));
        let text = body_str(&r);
        assert!(
            text.contains("max_prompt_tokens"),
            "missing limit name: {text}"
        );
    }

    #[test]
    fn http_query_ask_provider_timeout_guard_returns_504_with_limit_name() {
        let _guard = ASK_ENV_LOCK.lock().expect("env lock");
        let stub = SlowOpenAiStub::start(Duration::from_millis(25));
        let _api_base =
            EnvVarGuard::set("REDDB_OPENAI_API_BASE", &format!("http://{}", stub.addr()));
        let _api_key = EnvVarGuard::unset("REDDB_OPENAI_API_KEY");

        let server = make_server();
        server
            .runtime
            .execute_query("SET CONFIG ask.timeout_ms = 1")
            .expect("set timeout guard");
        server
            .runtime
            .execute_query("SET CONFIG runtime.ai.transport_retry_max_attempts = 1")
            .expect("disable retries");
        // Legacy plaintext config path removed (#1745); provision via env.
        std::env::set_var("REDDB_OPENAI_API_KEY", "sk-test");

        let r = server.handle_query(br#"{"query": "ASK 'why did login fail?'"}"#.to_vec());

        assert_eq!(r.status, 504, "{}", body_str(&r));
        let text = body_str(&r);
        assert!(text.contains("timeout_ms"), "missing limit name: {text}");
    }

    #[test]
    fn http_query_ask_completion_token_guard_returns_413_with_limit_name() {
        let _guard = ASK_ENV_LOCK.lock().expect("env lock");
        let stub = SlowOpenAiStub::start_with_completion(Duration::ZERO, 3);
        let _api_base =
            EnvVarGuard::set("REDDB_OPENAI_API_BASE", &format!("http://{}", stub.addr()));
        let _api_key = EnvVarGuard::unset("REDDB_OPENAI_API_KEY");

        let server = make_server();
        server
            .runtime
            .execute_query("SET CONFIG ask.max_completion_tokens = 1")
            .expect("set completion guard");
        server
            .runtime
            .execute_query("SET CONFIG runtime.ai.transport_retry_max_attempts = 1")
            .expect("disable retries");
        // Legacy plaintext config path removed (#1745); provision via env.
        std::env::set_var("REDDB_OPENAI_API_KEY", "sk-test");

        let r = server.handle_query(br#"{"query": "ASK 'why did login fail?'"}"#.to_vec());

        assert_eq!(r.status, 413, "{}", body_str(&r));
        let text = body_str(&r);
        assert!(
            text.contains("max_completion_tokens"),
            "missing limit name: {text}"
        );
    }

    #[test]
    fn http_query_ask_daily_cost_guard_returns_413_with_limit_name() {
        let server = make_server();
        server
            .runtime
            .execute_query("SET CONFIG ask.daily_cost_cap_usd = 0")
            .expect("set daily cost guard");

        let r = server.handle_query(br#"{"query": "ASK 'why did login fail?'"}"#.to_vec());

        assert_eq!(r.status, 413, "{}", body_str(&r));
        let text = body_str(&r);
        assert!(
            text.contains("daily_cost_cap_usd"),
            "missing limit name: {text}"
        );
    }

    #[test]
    fn http_ai_ask_queries_only_users_in_the_callers_tenant() {
        use crate::auth::{AuthConfig, AuthStore, Role, UserId};
        use crate::runtime::mvcc::{
            clear_current_auth_identity, clear_current_tenant, set_current_auth_principal,
            set_current_tenant,
        };

        let _guard = ASK_ENV_LOCK.lock().expect("env lock");
        let stub = SequenceOpenAiStub::start(vec![
            r#"{"intent":"factual","query":"SELECT username, tenant_id FROM red.users"}"#,
            "Alice pertence ao tenant acme [^1]",
        ]);
        let _provider = EnvVarGuard::set("REDDB_AI_PROVIDER", "openai");
        let _url = EnvVarGuard::set("REDDB_OPENAI_API_BASE", &format!("http://{}", stub.addr()));
        let _key = EnvVarGuard::set("REDDB_OPENAI_API_KEY", "sk-test-mock");
        let server = make_server();
        let auth = std::sync::Arc::new(AuthStore::new(AuthConfig::default()));
        for (tenant, user) in [("acme", "alice"), ("other", "hidden_user")] {
            auth.create_user_in_tenant(Some(tenant), user, "test-password", Role::Read)
                .expect("tenant user");
        }
        server.runtime.set_auth_store(auth);
        set_current_tenant("acme".to_string());
        set_current_auth_principal(UserId::scoped("acme", "alice"), Role::Read);
        let response = server.handle_ai_ask(
            br#"{"question":"Quem sao os usuarios do meu tenant?","thread":"new"}"#.to_vec(),
        );
        clear_current_auth_identity();
        clear_current_tenant();

        let body = body_str(&response);
        assert_eq!(response.status, 200, "{body}");
        let row: crate::json::Value = crate::json::from_str(&body).expect("ASK response");
        assert_eq!(
            row["final_query"].as_str(),
            Some("SELECT username, tenant_id FROM red.users")
        );
        assert!(row["sources"].as_object().is_some());
        let rows = row["sources_flat"].as_array().expect("grounding rows");
        assert_eq!(rows.len(), 1);
        let content = rows[0]["content"].as_str().expect("text for RedUI");
        let evidence: crate::json::Value = crate::json::from_str(content).expect("cited row");
        assert_eq!(evidence["username"].as_str(), Some("alice"));
        let citations = row["citations"].as_array().expect("citations");
        assert_eq!(rows[0]["urn"], citations[0]["urn"]);
        assert!(rows[0].get("payload").is_none());
        assert!(!body.contains("hidden_user"));
        let token = row["continuation"]
            .as_str()
            .expect("server-issued continuation");
        for (tenant, user) in [("acme", "bob"), ("other", "alice")] {
            set_current_tenant(tenant.into());
            set_current_auth_principal(UserId::scoped(tenant, user), Role::Read);
            let sql = format!("ASK 'e a segunda?' THREAD '{token}'");
            let denied = server
                .runtime
                .execute_query(&sql)
                .expect_err("foreign conversation");
            clear_current_auth_identity();
            clear_current_tenant();
            assert!(denied.to_string().contains("conversation unavailable"));
        }
        assert_eq!(stub.request_count(), 2);
    }

    #[test]
    fn http_query_ask_writes_five_audit_rows_with_fields() {
        let _guard = ASK_ENV_LOCK.lock().expect("env lock");
        let stub = SequenceOpenAiStub::start(vec![
            "answer one",
            "answer two",
            "answer three",
            "answer four",
            "answer five",
        ]);
        let _api_base =
            EnvVarGuard::set("REDDB_OPENAI_API_BASE", &format!("http://{}", stub.addr()));
        let _api_key = EnvVarGuard::unset("REDDB_OPENAI_API_KEY");

        let server = make_server();
        configure_ask_stub_runtime(&server);
        assert!(server
            .runtime
            .db()
            .store()
            .get_collection("red.ask.audit")
            .is_none());

        for _ in 0..5 {
            let response =
                server.handle_query(br#"{"query": "ASK 'why did login fail?'"}"#.to_vec());
            assert_eq!(response.status, 200, "{}", body_str(&response));
        }

        assert_eq!(stub.request_count(), 5);
        let rows = ask_audit_rows(&server);
        assert_eq!(rows.len(), 5);
        let row = &rows[0];
        for key in [
            "ts",
            "tenant",
            "user",
            "role",
            "question",
            "sources_urns",
            "provider",
            "model",
            "prompt_tokens",
            "completion_tokens",
            "cost_usd",
            "answer_hash",
            "citations",
            "cache_hit",
            "mode",
            "temperature",
            "seed",
            "validation_ok",
            "retry_count",
            "errors",
        ] {
            assert!(row.contains_key(key), "audit row missing `{key}`: {row:?}");
        }
        assert!(
            !row.contains_key("answer"),
            "answer should be redacted by default"
        );
        assert_eq!(row["question"], crate::json!("why did login fail?"));
        assert_eq!(row["provider"], crate::json!("openai"));
        assert_eq!(row["model"], crate::json!("gpt-4.1-mini"));
        assert_eq!(row["prompt_tokens"], crate::json::Value::Integer(12));
        assert_eq!(row["completion_tokens"], crate::json::Value::Integer(3));
        assert_eq!(row["cache_hit"], crate::json!(false));
        assert_eq!(row["mode"], crate::json!("strict"));
        assert_eq!(row["validation_ok"], crate::json!(true));
        assert_eq!(row["retry_count"], crate::json::Value::Integer(0));
    }

    #[test]
    fn http_query_ask_audit_include_answer_toggle_changes_shape() {
        let _guard = ASK_ENV_LOCK.lock().expect("env lock");
        let stub = SequenceOpenAiStub::start(vec!["redacted answer", "visible answer"]);
        let _api_base =
            EnvVarGuard::set("REDDB_OPENAI_API_BASE", &format!("http://{}", stub.addr()));
        let _api_key = EnvVarGuard::unset("REDDB_OPENAI_API_KEY");

        let server = make_server();
        configure_ask_stub_runtime(&server);

        let response = server.handle_query(br#"{"query": "ASK 'why did login fail?'"}"#.to_vec());
        assert_eq!(response.status, 200, "{}", body_str(&response));
        let rows = ask_audit_rows(&server);
        assert_eq!(rows.len(), 1);
        assert!(!rows[0].contains_key("answer"), "{:?}", rows[0]);
        assert!(rows[0].contains_key("answer_hash"), "{:?}", rows[0]);

        server
            .runtime
            .execute_query("SET CONFIG ask.audit.include_answer = true")
            .expect("enable answer audit");
        let response = server.handle_query(br#"{"query": "ASK 'why did login fail?'"}"#.to_vec());
        assert_eq!(response.status, 200, "{}", body_str(&response));
        let rows = ask_audit_rows(&server);
        assert_eq!(rows.len(), 2);
        let row = rows
            .iter()
            .find(|row| row.get("answer") == Some(&crate::json!("visible answer")))
            .expect("visible answer audit row");
        assert_eq!(
            row["answer_hash"],
            crate::json!(crate::runtime::ai::audit_record_builder::answer_hash(
                "visible answer"
            ))
        );
    }

    #[test]
    fn http_query_ask_cache_ttl_hits_and_writes_cache_hit_audit() {
        let _guard = ASK_ENV_LOCK.lock().expect("env lock");
        let stub = SequenceOpenAiStub::start(vec!["cached answer"]);
        let _api_base =
            EnvVarGuard::set("REDDB_OPENAI_API_BASE", &format!("http://{}", stub.addr()));
        let _api_key = EnvVarGuard::unset("REDDB_OPENAI_API_KEY");

        let server = make_server();
        configure_ask_stub_runtime(&server);

        let first = server
            .handle_query(br#"{"query": "ASK 'why did login fail?' CACHE TTL '5m'"}"#.to_vec());
        assert_eq!(first.status, 200, "{}", body_str(&first));
        let second = server
            .handle_query(br#"{"query": "ASK 'why did login fail?' CACHE TTL '5m'"}"#.to_vec());
        assert_eq!(second.status, 200, "{}", body_str(&second));

        assert_eq!(stub.request_count(), 1);
        let text = body_str(&second);
        assert!(text.contains(r#""cache_hit":true"#), "{text}");
        assert!(text.contains(r#""prompt_tokens":0"#), "{text}");
        assert!(text.contains(r#""completion_tokens":0"#), "{text}");
        assert!(text.contains(r#""cost_usd":0"#), "{text}");

        let rows = ask_audit_rows(&server);
        assert_eq!(rows.len(), 2);
        let hits = rows
            .iter()
            .filter(|row| row.get("cache_hit") == Some(&crate::json!(true)))
            .count();
        assert_eq!(hits, 1);
    }

    #[test]
    fn http_query_ask_cache_default_enabled_and_nocache_bypasses() {
        let _guard = ASK_ENV_LOCK.lock().expect("env lock");
        let stub = SequenceOpenAiStub::start(vec!["default cached", "nocache fresh"]);
        let _api_base =
            EnvVarGuard::set("REDDB_OPENAI_API_BASE", &format!("http://{}", stub.addr()));
        let _api_key = EnvVarGuard::unset("REDDB_OPENAI_API_KEY");

        let server = make_server();
        configure_ask_stub_runtime(&server);
        server
            .runtime
            .execute_query("SET CONFIG ask.cache.enabled = true")
            .expect("enable ask cache");
        server
            .runtime
            .execute_query("SET CONFIG ask.cache.default_ttl = '5m'")
            .expect("set default ttl");

        let first = server.handle_query(br#"{"query": "ASK 'cache by default?'"}"#.to_vec());
        assert_eq!(first.status, 200, "{}", body_str(&first));
        let second = server.handle_query(br#"{"query": "ASK 'cache by default?'"}"#.to_vec());
        assert_eq!(second.status, 200, "{}", body_str(&second));
        assert_eq!(stub.request_count(), 1);
        assert!(body_str(&second).contains(r#""cache_hit":true"#));

        let bypass =
            server.handle_query(br#"{"query": "ASK 'cache by default?' NOCACHE"}"#.to_vec());
        assert_eq!(bypass.status, 200, "{}", body_str(&bypass));
        assert_eq!(stub.request_count(), 2);
        let text = body_str(&bypass);
        assert!(text.contains("nocache fresh"), "{text}");
        assert!(text.contains(r#""cache_hit":false"#), "{text}");
    }

    #[test]
    fn http_query_ask_cache_invalidates_on_source_mutation() {
        let _guard = ASK_ENV_LOCK.lock().expect("env lock");
        let stub = SequenceOpenAiStub::start(vec!["before mutation", "after mutation"]);
        let _api_base =
            EnvVarGuard::set("REDDB_OPENAI_API_BASE", &format!("http://{}", stub.addr()));
        let _api_key = EnvVarGuard::unset("REDDB_OPENAI_API_KEY");

        let server = make_server();
        configure_ask_stub_runtime(&server);
        server
            .runtime
            .execute_query("CREATE TABLE incidents (id INTEGER, notes TEXT)")
            .expect("create incidents");
        server
            .runtime
            .execute_query("INSERT INTO incidents (id, notes) VALUES (1, 'login failed FDD-1')")
            .expect("insert incident");

        let query =
            br#"{"query": "ASK 'login failed FDD-1' STRICT OFF CACHE TTL '5m' LIMIT 1 MIN_SCORE 0"}"#;
        let first = server.handle_query(query.to_vec());
        assert_eq!(first.status, 200, "{}", body_str(&first));
        let second = server.handle_query(query.to_vec());
        assert_eq!(second.status, 200, "{}", body_str(&second));
        assert_eq!(stub.request_count(), 1);
        assert!(body_str(&second).contains(r#""cache_hit":true"#));

        server
            .runtime
            .execute_query("INSERT INTO incidents (id, notes) VALUES (2, 'login failed FDD-2')")
            .expect("mutate incidents");
        let third = server.handle_query(query.to_vec());
        assert_eq!(third.status, 200, "{}", body_str(&third));
        assert_eq!(stub.request_count(), 2);
        let text = body_str(&third);
        assert!(text.contains("after mutation"), "{text}");
        assert!(text.contains(r#""cache_hit":false"#), "{text}");
    }

    #[test]
    fn http_query_ask_retries_once_when_strict_citation_is_invalid() {
        let _guard = ASK_ENV_LOCK.lock().expect("env lock");
        let stub = SequenceOpenAiStub::start(vec!["first invalid [^1]", "retry ok"]);
        let _api_base =
            EnvVarGuard::set("REDDB_OPENAI_API_BASE", &format!("http://{}", stub.addr()));
        let _api_key = EnvVarGuard::unset("REDDB_OPENAI_API_KEY");

        let server = make_server();
        configure_ask_stub_runtime(&server);

        let r = server.handle_query(br#"{"query": "ASK 'why did login fail?'"}"#.to_vec());

        assert_eq!(r.status, 200, "{}", body_str(&r));
        assert_eq!(stub.request_count(), 2);
        let text = body_str(&r);
        assert!(text.contains("retry ok"), "{text}");
    }

    #[test]
    fn http_query_ask_retry_exhaustion_returns_422_validation_errors() {
        let _guard = ASK_ENV_LOCK.lock().expect("env lock");
        let stub = SequenceOpenAiStub::start(vec!["first invalid [^1]", "still invalid [^1]"]);
        let _api_base =
            EnvVarGuard::set("REDDB_OPENAI_API_BASE", &format!("http://{}", stub.addr()));
        let _api_key = EnvVarGuard::unset("REDDB_OPENAI_API_KEY");

        let server = make_server();
        configure_ask_stub_runtime(&server);

        let r = server.handle_query(br#"{"query": "ASK 'why did login fail?'"}"#.to_vec());

        assert_eq!(r.status, 422, "{}", body_str(&r));
        assert_eq!(stub.request_count(), 2);
        let text = body_str(&r);
        assert!(text.contains(r#""validation""#), "{text}");
        assert!(text.contains(r#""ok":false"#), "{text}");
        assert!(text.contains(r#""errors""#), "{text}");
        assert!(text.contains("out_of_range"), "{text}");
    }

    #[test]
    fn http_query_ask_strict_off_surfaces_warning_without_retry() {
        let _guard = ASK_ENV_LOCK.lock().expect("env lock");
        let stub = SequenceOpenAiStub::start(vec!["lenient invalid [^1]"]);
        let _api_base =
            EnvVarGuard::set("REDDB_OPENAI_API_BASE", &format!("http://{}", stub.addr()));
        let _api_key = EnvVarGuard::unset("REDDB_OPENAI_API_KEY");

        let server = make_server();
        configure_ask_stub_runtime(&server);

        let r =
            server.handle_query(br#"{"query": "ASK 'why did login fail?' STRICT OFF"}"#.to_vec());

        assert_eq!(r.status, 200, "{}", body_str(&r));
        assert_eq!(stub.request_count(), 1);
        let text = body_str(&r);
        assert!(text.contains("lenient invalid"), "{text}");
        assert!(text.contains(r#""warnings""#), "{text}");
        assert!(text.contains("out_of_range"), "{text}");
    }

    #[test]
    fn http_query_ask_strict_falls_back_for_non_citing_provider() {
        let _guard = ASK_ENV_LOCK.lock().expect("env lock");
        let stub = SequenceOpenAiStub::start(vec!["ollama invalid [^1]"]);
        let _api_base =
            EnvVarGuard::set("REDDB_OLLAMA_API_BASE", &format!("http://{}", stub.addr()));

        let server = make_server();
        server
            .runtime
            .execute_query("SET CONFIG ai.ask.planner = false")
            .expect("retrieval-only ASK");
        server
            .runtime
            .execute_query("SET CONFIG runtime.ai.transport_retry_max_attempts = 1")
            .expect("disable transport retries");

        let r =
            server.handle_query(br#"{"query": "ASK 'why did login fail?' USING ollama"}"#.to_vec());

        assert_eq!(r.status, 200, "{}", body_str(&r));
        assert_eq!(stub.request_count(), 1);
        let text = body_str(&r);
        assert!(text.contains("ollama invalid"), "{text}");
        assert!(text.contains(r#""mode":"lenient""#), "{text}");
        assert!(text.contains("mode_fallback"), "{text}");
        assert!(text.contains("out_of_range"), "{text}");
    }

    #[test]
    fn http_query_ask_capability_setting_can_downgrade_provider() {
        let _guard = ASK_ENV_LOCK.lock().expect("env lock");
        let stub = SequenceOpenAiStub::start(vec!["override invalid [^1]"]);
        let _api_base =
            EnvVarGuard::set("REDDB_OPENAI_API_BASE", &format!("http://{}", stub.addr()));
        let _api_key = EnvVarGuard::unset("REDDB_OPENAI_API_KEY");

        let server = make_server();
        configure_ask_stub_runtime(&server);
        server
            .runtime
            .execute_query(
                "SET CONFIG ask.providers.capabilities.openai.supports_citations = false",
            )
            .expect("set provider capability override");

        let r = server.handle_query(br#"{"query": "ASK 'why did login fail?'"}"#.to_vec());

        assert_eq!(r.status, 200, "{}", body_str(&r));
        assert_eq!(stub.request_count(), 1);
        let text = body_str(&r);
        assert!(text.contains("override invalid"), "{text}");
        assert!(text.contains(r#""mode":"lenient""#), "{text}");
        assert!(text.contains("mode_fallback"), "{text}");
    }

    #[test]
    fn http_query_ask_using_provider_list_fails_over_to_second_provider() {
        let _guard = ASK_ENV_LOCK.lock().expect("env lock");
        let groq = StatusOpenAiStub::start(502, "groq unavailable", None);
        let openai = StatusOpenAiStub::start(200, "", Some("openai answered"));
        let _groq_api_base =
            EnvVarGuard::set("REDDB_GROQ_API_BASE", &format!("http://{}", groq.addr()));
        let _openai_api_base = EnvVarGuard::set(
            "REDDB_OPENAI_API_BASE",
            &format!("http://{}", openai.addr()),
        );
        let _groq_api_key = EnvVarGuard::unset("REDDB_GROQ_API_KEY");
        let _openai_api_key = EnvVarGuard::unset("REDDB_OPENAI_API_KEY");

        let server = make_server();
        configure_ask_stub_runtime(&server);
        // Legacy plaintext config path removed (#1745); provision via env.
        std::env::set_var("REDDB_GROQ_API_KEY", "sk-groq");

        let r = server.handle_query(
            br#"{"query": "ASK 'why did login fail?' USING 'groq,openai' TEMPERATURE 0.7 SEED 42"}"#.to_vec(),
        );

        assert_eq!(r.status, 200, "{}", body_str(&r));
        assert_eq!(groq.request_count(), 1);
        assert_eq!(openai.request_count(), 1);
        for body in [groq.request_body(0), openai.request_body(0)] {
            let payload = body.split("\r\n\r\n").nth(1).expect("request payload");
            let parsed: crate::json::Value =
                crate::json::from_str(payload).expect("request payload json");
            let temperature = parsed
                .get("temperature")
                .and_then(crate::json::Value::as_f64)
                .expect("temperature");
            assert!((temperature - 0.7).abs() < 0.000_001, "{body}");
            assert_eq!(
                parsed.get("seed").and_then(crate::json::Value::as_u64),
                Some(42)
            );
        }
        let text = body_str(&r);
        assert!(text.contains("openai answered"), "{text}");
        assert!(text.contains(r#""provider":"openai""#), "{text}");
        let rows = ask_audit_rows(&server);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["provider"], crate::json!("openai"));
        let audit_temperature = rows[0]["temperature"].as_f64().expect("audit temperature");
        assert!((audit_temperature - 0.7).abs() < 0.000_001);
        assert_eq!(rows[0]["seed"], crate::json::Value::Integer(42));
    }

    #[test]
    fn http_query_ask_global_provider_fallback_is_used_when_query_has_no_using() {
        let _guard = ASK_ENV_LOCK.lock().expect("env lock");
        let groq = StatusOpenAiStub::start(502, "groq unavailable", None);
        let openai = StatusOpenAiStub::start(200, "", Some("global fallback answered"));
        let _groq_api_base =
            EnvVarGuard::set("REDDB_GROQ_API_BASE", &format!("http://{}", groq.addr()));
        let _openai_api_base = EnvVarGuard::set(
            "REDDB_OPENAI_API_BASE",
            &format!("http://{}", openai.addr()),
        );
        let _groq_api_key = EnvVarGuard::unset("REDDB_GROQ_API_KEY");
        let _openai_api_key = EnvVarGuard::unset("REDDB_OPENAI_API_KEY");

        let server = make_server();
        configure_ask_stub_runtime(&server);
        // Legacy plaintext config path removed (#1745); provision via env.
        std::env::set_var("REDDB_GROQ_API_KEY", "sk-groq");
        server
            .runtime
            .execute_query("SET CONFIG ask.providers.fallback = 'groq,openai'")
            .expect("set fallback list");

        let r = server.handle_query(br#"{"query": "ASK 'why did login fail?'"}"#.to_vec());

        assert_eq!(r.status, 200, "{}", body_str(&r));
        assert_eq!(groq.request_count(), 1);
        assert_eq!(openai.request_count(), 1);
        let text = body_str(&r);
        assert!(text.contains("global fallback answered"), "{text}");
        assert!(text.contains(r#""provider":"openai""#), "{text}");
    }

    #[test]
    fn http_query_ask_all_retryable_providers_failed_returns_503_with_attempts() {
        let _guard = ASK_ENV_LOCK.lock().expect("env lock");
        let groq = StatusOpenAiStub::start(502, "groq unavailable", None);
        let openai = StatusOpenAiStub::start(503, "openai unavailable", None);
        let _groq_api_base =
            EnvVarGuard::set("REDDB_GROQ_API_BASE", &format!("http://{}", groq.addr()));
        let _openai_api_base = EnvVarGuard::set(
            "REDDB_OPENAI_API_BASE",
            &format!("http://{}", openai.addr()),
        );
        let _groq_api_key = EnvVarGuard::unset("REDDB_GROQ_API_KEY");
        let _openai_api_key = EnvVarGuard::unset("REDDB_OPENAI_API_KEY");

        let server = make_server();
        configure_ask_stub_runtime(&server);
        // Legacy plaintext config path removed (#1745); provision via env.
        std::env::set_var("REDDB_GROQ_API_KEY", "sk-groq");

        let r = server.handle_query(
            br#"{"query": "ASK 'why did login fail?' USING 'groq,openai'"}"#.to_vec(),
        );

        assert_eq!(r.status, 503, "{}", body_str(&r));
        assert_eq!(groq.request_count(), 1);
        assert_eq!(openai.request_count(), 1);
        let text = body_str(&r);
        assert!(text.contains("ask_provider_failover_exhausted"), "{text}");
        assert!(text.contains("groq"), "{text}");
        assert!(text.contains("openai"), "{text}");
        assert!(text.contains("502"), "{text}");
        assert!(text.contains("503"), "{text}");
    }

    #[test]
    fn http_ask_progress_precedes_result_and_budget_blocks_provider() {
        use std::io::{BufRead, BufReader, Read};
        let _guard = ASK_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let (release, gate) = std::sync::mpsc::channel();
        let stub = SequenceOpenAiStub::with_second_call_gate(
            vec![
                r#"{"intent":"factual","query":null,"tool":{"name":"reddb_catalog","arguments":{}},"rationale":"inspect"}"#,
                r#"{"intent":"how_to","answer":"Read the catalog.","suggestion":[{"rql":"SHOW COLLECTIONS","rationale":"size"}],"rationale":"guide"}"#,
            ],
            Some(gate),
        );
        let _api_base =
            EnvVarGuard::set("REDDB_OPENAI_API_BASE", &format!("http://{}", stub.addr()));
        let _key = EnvVarGuard::unset("REDDB_OPENAI_API_KEY");
        let server = make_server().with_handler_timeout(Duration::from_millis(150));
        configure_ask_stub_runtime(&server);
        server
            .runtime
            .execute_query("SET CONFIG ai.ask.planner = true")
            .unwrap();
        let post = |path: &str, body: &str, pause: bool| {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            thread::scope(|scope| {
                let edge = scope.spawn(|| server.serve_one_on(listener));
                let mut response = ureq::post(format!("http://{addr}{path}"))
                    .config()
                    .timeout_global(Some(Duration::from_secs(15)))
                    .build()
                    .header("connection", "close")
                    .header("content-type", "application/json")
                    .header("accept", "text/event-stream")
                    .send(body)
                    .unwrap();
                assert_eq!(response.headers()["content-type"], "text/event-stream");
                let mut reader = BufReader::new(response.body_mut().as_reader());
                let mut events = String::new();
                if pause {
                    while !events.contains("data: reddb_catalog") {
                        assert_ne!(reader.read_line(&mut events).unwrap(), 0, "{events}");
                    }
                    assert!(!events.contains("event: result"));
                    thread::sleep(Duration::from_millis(250));
                    release.send(()).unwrap();
                }
                reader.read_to_string(&mut events).unwrap();
                edge.join().unwrap().unwrap();
                events
            })
        };
        let events = post(
            "/ai/ask/stream",
            r#"{"question":"Which collections hold the most rows?","thread":"new","provider":"openai","effort":"xxhigh","budget_usd":"1.000001"}"#,
            true,
        );
        assert!(events.contains("event: stage\ndata: planning"), "{events}");
        assert!(
            events.contains("event: tool\ndata: reddb_catalog"),
            "{events}"
        );
        let answer = events
            .split_once("event: result\ndata: ")
            .expect("final answer")
            .1;
        let result = crate::json::from_str::<crate::json::Value>(answer.trim()).unwrap();
        assert!(result
            .get("continuation")
            .and_then(|v| v.as_str())
            .is_some());
        assert_eq!(
            result.get("budget_usd").and_then(|v| v.as_f64()),
            Some(1.000001)
        );
        assert!(
            result
                .get("budget_used_usd")
                .and_then(|v| v.as_f64())
                .unwrap()
                > 0.0
        );
        let before = stub.request_count();
        let events = post(
            "/v1/ai/ask",
            r#"{"question":"another","thread":"new","provider":"openai","budget_usd":"0"}"#,
            false,
        );
        assert!(events.contains("event: error"), "{events}");
        assert!(!events.contains("event: result"));
        assert_eq!(stub.request_count(), before);
        let mut metrics = String::new();
        server
            .http_metrics()
            .render(&mut metrics, server.http_limiter());
        assert!(metrics.contains(r#"reddb_http_ask_stream_errors_total{transport="http"} 1"#));
        let requests = server.http_request_metrics().snapshot();
        assert_eq!(requests.len(), 1, "{requests:?}");
        assert_eq!(requests[0].1, 2, "{requests:?}");
    }

    #[test]
    fn http_query_ask_how_to_returns_statements_and_runs_none() {
        let _guard = ASK_ENV_LOCK.lock().expect("env lock");
        let stub = SequenceOpenAiStub::start(vec![
            r#"{"intent":"how_to","answer":"Create a queue.","suggestion":[{"rql":"CREATE QUEUE jobs;","rationale":"the queue"},{"rql":"not a statement","rationale":"dropped"}],"rationale":"guide"}"#,
            r#"{"intent":"how_to","answer":"","suggestion":[],"rationale":"guide"}"#,
        ]);
        let _api_base =
            EnvVarGuard::set("REDDB_OPENAI_API_BASE", &format!("http://{}", stub.addr()));
        let _api_key = EnvVarGuard::unset("REDDB_OPENAI_API_KEY");
        let server = make_server();
        configure_ask_stub_runtime(&server);
        server
            .runtime
            .execute_query("SET CONFIG ai.ask.planner = true")
            .expect("exercise the planner");

        let r = server.handle_query(br#"{"query": "ASK 'how do I make a queue?'"}"#.to_vec());
        let text = body_str(&r);
        assert_eq!(r.status, 200, "{text}");
        assert!(
            text.contains(r#""answer":"Create a queue.\n\nCREATE QUEUE jobs;""#),
            "{text}"
        );
        assert!(text.contains(r#""rql":"CREATE QUEUE jobs""#), "{text}");
        assert!(!text.contains("not a statement"), "{text}");
        assert!(server.runtime.db().store().get_collection("jobs").is_none());

        let r = server.handle_query(br#"{"query": "ASK 'how do I make a table?'"}"#.to_vec());
        let text = body_str(&r);
        assert_eq!(r.status, 200, "{text}");
        assert!(text.contains("could not confirm a statement"), "{text}");
    }

    #[test]
    fn http_query_ask_stream_returns_ordered_sse_frames() {
        let _guard = ASK_ENV_LOCK.lock().expect("env lock");
        let stub = StreamingOpenAiStub::start(vec!["streamed ", "answer"]);
        let _api_base =
            EnvVarGuard::set("REDDB_OPENAI_API_BASE", &format!("http://{}", stub.addr()));
        let _api_key = EnvVarGuard::unset("REDDB_OPENAI_API_KEY");

        let server = make_server();
        configure_ask_stub_runtime(&server);

        let r = server.handle_query(br#"{"query": "ASK 'why did login fail?' STREAM"}"#.to_vec());

        assert_eq!(r.status, 200, "{}", body_str(&r));
        assert_eq!(r.content_type, "text/event-stream");
        assert_eq!(stub.request_count(), 1);
        let text = body_str(&r);
        let sources_pos = text.find("event: sources\n").expect("sources frame");
        let token_pos = text
            .find("event: answer_token\n")
            .expect("answer_token frame");
        let validation_pos = text.find("event: validation\n").expect("validation frame");
        assert!(sources_pos < token_pos, "{text}");
        assert!(token_pos < validation_pos, "{text}");
        assert!(text.contains(r#"data: {"sources_flat":[]}"#), "{text}");
        assert!(text.contains(r#"data: {"text":"streamed "}"#), "{text}");
        assert!(text.contains(r#"data: {"text":"answer"}"#), "{text}");
        assert_eq!(text.matches("event: answer_token\n").count(), 2, "{text}");
        assert_eq!(text.matches("event: validation\n").count(), 1, "{text}");
        assert!(text.contains(r#""audit":{"cache_hit":false"#), "{text}");
        assert!(text.contains(r#""ok":true"#), "{text}");
        assert!(!text.contains("event: error\n"), "{text}");
        assert_eq!(ask_audit_rows(&server).len(), 1);
    }

    #[test]
    fn http_query_ask_stream_socket_uses_sse_without_content_length() {
        let _guard = ASK_ENV_LOCK.lock().expect("env lock");
        let stub = StreamingOpenAiStub::start(vec!["streamed ", "answer"]);
        let _api_base =
            EnvVarGuard::set("REDDB_OPENAI_API_BASE", &format!("http://{}", stub.addr()));
        let _api_key = EnvVarGuard::unset("REDDB_OPENAI_API_KEY");

        let server = make_server();
        configure_ask_stub_runtime(&server);
        let listener = TcpListener::bind("127.0.0.1:0").expect("server bind");
        let addr = listener.local_addr().expect("server addr");
        let handle = thread::spawn(move || {
            let (stream, _) = listener.accept().expect("accept request");
            server.handle_connection(stream).expect("handle request");
        });

        let body = br#"{"query": "ASK 'why did login fail?' STREAM"}"#;
        let request = format!(
            "POST /query HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            std::str::from_utf8(body).expect("utf8 body")
        );
        let mut client = TcpStream::connect(addr).expect("connect server");
        client.write_all(request.as_bytes()).expect("write request");
        client.shutdown(Shutdown::Write).expect("shutdown request");

        let mut response = String::new();
        client.read_to_string(&mut response).expect("read response");
        handle.join().expect("server thread");

        assert_eq!(stub.request_count(), 1);
        let (headers, body) = response.split_once("\r\n\r\n").expect("http response");
        let lower_headers = headers.to_ascii_lowercase();
        assert!(headers.starts_with("HTTP/1.1 200 OK"), "{headers}");
        assert!(
            lower_headers.contains("content-type: text/event-stream"),
            "{headers}"
        );
        assert!(
            lower_headers.contains("cache-control: no-cache"),
            "{headers}"
        );
        assert!(!lower_headers.contains("content-length:"), "{headers}");
        assert!(body.contains(r#"data: {"text":"streamed "}"#), "{body}");
        assert!(body.contains(r#"data: {"text":"answer"}"#), "{body}");
        assert_eq!(body.matches("event: answer_token\n").count(), 2, "{body}");
        assert_eq!(body.matches("event: validation\n").count(), 1, "{body}");
    }

    #[test]
    fn http_query_ask_stream_socket_flushes_provider_tokens_before_completion() {
        let _guard = ASK_ENV_LOCK.lock().expect("env lock");
        // The provider cannot finish until the client has observed the first token.
        let (resume, paused) = std::sync::mpsc::channel();
        let stub = StreamingOpenAiStub::start_with_gate(vec!["streamed ", "answer"], Some(paused));
        let _api_base =
            EnvVarGuard::set("REDDB_OPENAI_API_BASE", &format!("http://{}", stub.addr()));
        let _api_key = EnvVarGuard::unset("REDDB_OPENAI_API_KEY");

        let server = make_server();
        configure_ask_stub_runtime(&server);
        let audit_server = server.clone();
        let listener = TcpListener::bind("127.0.0.1:0").expect("server bind");
        let addr = listener.local_addr().expect("server addr");
        let handle = thread::spawn(move || {
            let (stream, _) = listener.accept().expect("accept request");
            server.handle_connection(stream).expect("handle request");
        });

        let body = br#"{"query": "ASK 'why did login fail?' STREAM STRICT OFF"}"#;
        let request = format!(
            "POST /query HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            std::str::from_utf8(body).expect("utf8 body")
        );
        let mut client = TcpStream::connect(addr).expect("connect server");
        client.write_all(request.as_bytes()).expect("write request");
        client.shutdown(Shutdown::Write).expect("shutdown request");
        client
            .set_read_timeout(Some(Duration::from_secs(15)))
            .expect("set read timeout");

        let mut response = String::new();
        read_until_contains(&mut client, &mut response, r#"data: {"text":"streamed "}"#);
        assert!(response.contains("event: sources\n"), "{response}");
        assert!(
            response.contains(r#"data: {"text":"streamed "}"#),
            "{response}"
        );
        assert!(
            !response.contains(r#"data: {"text":"answer"}"#),
            "{response}"
        );
        assert!(!response.contains("event: validation\n"), "{response}");

        resume.send(()).expect("release second provider token");
        client.read_to_string(&mut response).expect("read response");
        handle.join().expect("server thread");

        assert_eq!(stub.request_count(), 1);
        assert!(
            response.contains(r#"data: {"text":"answer"}"#),
            "{response}"
        );
        assert_eq!(
            response.matches("event: answer_token\n").count(),
            2,
            "{response}"
        );
        assert_eq!(
            response.matches("event: validation\n").count(),
            1,
            "{response}"
        );
        assert_eq!(ask_audit_rows(&audit_server).len(), 1);
    }

    #[test]
    fn http_query_ask_stream_midstream_cost_guard_emits_error_after_partial_token() {
        let _guard = ASK_ENV_LOCK.lock().expect("env lock");
        let stub = StreamingOpenAiStub::start(vec!["abcd", "efgh"]);
        let _api_base =
            EnvVarGuard::set("REDDB_OPENAI_API_BASE", &format!("http://{}", stub.addr()));
        let _api_key = EnvVarGuard::unset("REDDB_OPENAI_API_KEY");

        let server = make_server();
        configure_ask_stub_runtime(&server);
        server
            .runtime
            .execute_query("SET CONFIG ask.max_completion_tokens = 1")
            .expect("set completion guard");
        let listener = TcpListener::bind("127.0.0.1:0").expect("server bind");
        let addr = listener.local_addr().expect("server addr");
        let handle = thread::spawn(move || {
            let (stream, _) = listener.accept().expect("accept request");
            server.handle_connection(stream).expect("handle request");
        });

        let body = br#"{"query": "ASK 'why did login fail?' STREAM STRICT OFF"}"#;
        let request = format!(
            "POST /query HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            std::str::from_utf8(body).expect("utf8 body")
        );
        let mut client = TcpStream::connect(addr).expect("connect server");
        client.write_all(request.as_bytes()).expect("write request");
        client.shutdown(Shutdown::Write).expect("shutdown request");

        let mut response = String::new();
        client.read_to_string(&mut response).expect("read response");
        handle.join().expect("server thread");

        assert_eq!(stub.request_count(), 1);
        assert!(response.contains("event: sources\n"), "{response}");
        assert!(response.contains(r#"data: {"text":"abcd"}"#), "{response}");
        assert!(!response.contains(r#"data: {"text":"efgh"}"#), "{response}");
        assert!(response.contains("event: error\n"), "{response}");
        assert!(response.contains(r#""code":413"#), "{response}");
        assert!(response.contains("max_completion_tokens"), "{response}");
        assert!(!response.contains("event: validation\n"), "{response}");
    }

    #[test]
    fn http_query_ask_stream_cost_guard_returns_sse_error_frame() {
        let server = make_server();
        server
            .runtime
            .execute_query("SET CONFIG ask.max_prompt_tokens = 1")
            .expect("set prompt guard");

        let r = server.handle_query(br#"{"query": "ASK 'why did login fail?' STREAM"}"#.to_vec());

        assert_eq!(r.status, 200, "{}", body_str(&r));
        assert_eq!(r.content_type, "text/event-stream");
        let text = body_str(&r);
        assert!(text.starts_with("event: error\n"), "{text}");
        assert!(text.contains(r#""code":413"#), "{text}");
        assert!(text.contains("max_prompt_tokens"), "{text}");
        assert!(!text.contains("event: validation\n"), "{text}");
    }

    #[test]
    fn http_query_explain_ask_returns_plan_without_llm_call() {
        let _guard = ASK_ENV_LOCK.lock().expect("env lock");
        let stub = SequenceOpenAiStub::start(vec!["should not be called"]);
        let _api_base =
            EnvVarGuard::set("REDDB_OPENAI_API_BASE", &format!("http://{}", stub.addr()));
        let _api_key = EnvVarGuard::unset("REDDB_OPENAI_API_KEY");

        let server = make_server();
        server
            .runtime
            .execute_query("SET CONFIG ai.ask.planner = false")
            .expect("retrieval-only ASK");
        assert_eq!(
            server
                .handle_query(br#"{"query": "CREATE TABLE incidents (body TEXT)"}"#.to_vec())
                .status,
            200
        );
        assert_eq!(
            server
                .handle_query(
                    br#"{"query": "INSERT INTO incidents (body) VALUES ('login failed FDD-12313')"}"#.to_vec(),
                )
                .status,
            200
        );

        let r = server.handle_query(
            br#"{"query": "EXPLAIN ASK 'incidents FDD-12313' USING openai LIMIT 3 MIN_SCORE 0.7 DEPTH 2"}"#.to_vec(),
        );

        assert_eq!(r.status, 200, "{}", body_str(&r));
        assert_eq!(stub.request_count(), 0);
        let text = body_str(&r);
        assert!(text.contains(r#""statement":"explain_ask""#), "{text}");
        assert!(text.contains(r#""retrieval""#), "{text}");
        assert!(text.contains(r#""bucket":"bm25""#), "{text}");
        assert!(text.contains(r#""bucket":"vector""#), "{text}");
        assert!(text.contains(r#""bucket":"graph""#), "{text}");
        assert!(text.contains(r#""limit":3"#), "{text}");
        assert!(text.contains(r#""depth":2"#), "{text}");
        assert!(text.contains(r#""provider":{"model":"#), "{text}");
        assert!(text.contains(r#""name":"openai""#), "{text}");
        assert!(text.contains(r#""prompt_tokens""#), "{text}");
        assert!(text.contains("reddb:incidents/"), "{text}");
        assert!(!text.contains("should not be called"), "{text}");
    }

    fn configure_ask_stub_runtime(server: &RedDBServer) {
        server
            .runtime
            .execute_query("SET CONFIG ai.ask.planner = false")
            .expect("exercise retrieval-only ASK");
        server
            .runtime
            .execute_query("SET CONFIG runtime.ai.transport_retry_max_attempts = 1")
            .expect("disable transport retries");
        // Provision the credential via the env fallback. The legacy plaintext
        // config path was removed (#1745); callers hold ASK_ENV_LOCK and an
        // EnvVarGuard for this var, so the value is scoped to the test.
        std::env::set_var("REDDB_OPENAI_API_KEY", "sk-test");
    }

    fn ask_audit_rows(server: &RedDBServer) -> Vec<BTreeMap<String, crate::json::Value>> {
        let manager = server
            .runtime
            .db()
            .store()
            .get_collection("red.ask.audit")
            .expect("red.ask.audit collection");
        manager
            .query_all(|entity| entity.data.as_row().is_some())
            .into_iter()
            .map(|entity| {
                let row = entity.data.as_row().expect("audit row");
                row.iter_fields()
                    .map(|(key, value)| {
                        (
                            key.to_string(),
                            crate::presentation::entity_json::storage_value_to_json(value),
                        )
                    })
                    .collect()
            })
            .collect()
    }

    struct EnvVarGuard {
        name: &'static str,
        previous: Option<String>,
    }

    impl EnvVarGuard {
        fn set(name: &'static str, value: &str) -> Self {
            let previous = std::env::var(name).ok();
            std::env::set_var(name, value);
            Self { name, previous }
        }

        fn unset(name: &'static str) -> Self {
            let previous = std::env::var(name).ok();
            std::env::remove_var(name);
            Self { name, previous }
        }
    }

    impl Drop for EnvVarGuard {
        fn drop(&mut self) {
            if let Some(value) = &self.previous {
                std::env::set_var(self.name, value);
            } else {
                std::env::remove_var(self.name);
            }
        }
    }

    struct SlowOpenAiStub {
        addr: SocketAddr,
        shutdown: Arc<AtomicBool>,
        handle: Option<JoinHandle<()>>,
    }

    impl SlowOpenAiStub {
        fn start(delay: Duration) -> Self {
            Self::start_with_completion(delay, 3)
        }

        fn start_with_completion(delay: Duration, completion_tokens: u64) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").expect("stub bind");
            listener
                .set_nonblocking(true)
                .expect("nonblocking listener");
            let addr = listener.local_addr().expect("local addr");
            let shutdown = Arc::new(AtomicBool::new(false));
            let server_shutdown = Arc::clone(&shutdown);
            let handle = thread::spawn(move || {
                while !server_shutdown.load(Ordering::Relaxed) {
                    match listener.accept() {
                        Ok((mut stream, _)) => {
                            read_stub_request(&mut stream);
                            thread::sleep(delay);
                            write_openai_response(&mut stream, completion_tokens);
                        }
                        Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                            thread::sleep(Duration::from_millis(1));
                        }
                        Err(_) => break,
                    }
                }
            });

            Self {
                addr,
                shutdown,
                handle: Some(handle),
            }
        }

        fn addr(&self) -> SocketAddr {
            self.addr
        }
    }

    impl Drop for SlowOpenAiStub {
        fn drop(&mut self) {
            self.shutdown.store(true, Ordering::Relaxed);
            let _ = TcpStream::connect(self.addr);
            if let Some(handle) = self.handle.take() {
                let _ = handle.join();
            }
        }
    }

    fn read_stub_request(stream: &mut TcpStream) {
        let _ = read_stub_request_text(stream);
    }

    fn read_stub_request_text(stream: &mut TcpStream) -> String {
        stream
            .set_nonblocking(false)
            .expect("blocking mock request");
        let _ = stream.set_read_timeout(Some(Duration::from_millis(100)));
        let mut out = Vec::new();
        let mut buffer = [0_u8; 4096];
        loop {
            match stream.read(&mut buffer) {
                Ok(0) => break,
                Ok(n) => {
                    out.extend_from_slice(&buffer[..n]);
                    if out.len() > 256 * 1024 {
                        break;
                    }
                }
                Err(err)
                    if err.kind() == std::io::ErrorKind::WouldBlock
                        || err.kind() == std::io::ErrorKind::TimedOut =>
                {
                    break
                }
                Err(_) => break,
            }
        }
        String::from_utf8_lossy(&out).to_string()
    }

    fn write_openai_response(stream: &mut TcpStream, completion_tokens: u64) {
        let total_tokens = 12 + completion_tokens;
        let body = format!(
            r#"{{"model":"test-model","choices":[{{"message":{{"content":"login failed [^1]"}},"finish_reason":"stop"}}],"usage":{{"prompt_tokens":12,"completion_tokens":{completion_tokens},"total_tokens":{total_tokens}}}}}"#
        );
        let response = format!(
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        );
        stream
            .write_all(response.as_bytes())
            .expect("write stub response");
    }

    fn read_until_contains(stream: &mut TcpStream, out: &mut String, needle: &str) {
        let mut buffer = [0_u8; 256];
        while !out.contains(needle) {
            let read = stream.read(&mut buffer).expect("read response chunk");
            assert!(read > 0, "connection closed before {needle}: {out}");
            out.push_str(std::str::from_utf8(&buffer[..read]).expect("utf8 response"));
        }
    }

    struct SequenceOpenAiStub {
        addr: SocketAddr,
        shutdown: Arc<AtomicBool>,
        requests: Arc<std::sync::atomic::AtomicUsize>,
        handle: Option<JoinHandle<()>>,
    }

    impl SequenceOpenAiStub {
        fn start(outputs: Vec<&'static str>) -> Self {
            Self::with_second_call_gate(outputs, None)
        }

        fn with_second_call_gate(
            outputs: Vec<&'static str>,
            gate: Option<std::sync::mpsc::Receiver<()>>,
        ) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").expect("stub bind");
            listener
                .set_nonblocking(true)
                .expect("nonblocking listener");
            let addr = listener.local_addr().expect("local addr");
            let shutdown = Arc::new(AtomicBool::new(false));
            let requests = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let server_shutdown = Arc::clone(&shutdown);
            let server_requests = Arc::clone(&requests);
            let handle = thread::spawn(move || {
                while !server_shutdown.load(Ordering::Relaxed) {
                    match listener.accept() {
                        Ok((mut stream, _)) => {
                            read_stub_request(&mut stream);
                            let index = server_requests.fetch_add(1, Ordering::Relaxed);
                            if index == 1 {
                                if let Some(gate) = &gate {
                                    gate.recv_timeout(Duration::from_secs(10))
                                        .expect("client saw tool event");
                                }
                            }
                            let output = outputs
                                .get(index)
                                .or_else(|| outputs.last())
                                .copied()
                                .unwrap_or("");
                            write_openai_text_response(&mut stream, output);
                        }
                        Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                            thread::sleep(Duration::from_millis(1));
                        }
                        Err(_) => break,
                    }
                }
            });

            Self {
                addr,
                shutdown,
                requests,
                handle: Some(handle),
            }
        }

        fn addr(&self) -> SocketAddr {
            self.addr
        }

        fn request_count(&self) -> usize {
            self.requests.load(Ordering::Relaxed)
        }
    }

    impl Drop for SequenceOpenAiStub {
        fn drop(&mut self) {
            self.shutdown.store(true, Ordering::Relaxed);
            let _ = TcpStream::connect(self.addr);
            if let Some(handle) = self.handle.take() {
                let _ = handle.join();
            }
        }
    }

    struct StreamingOpenAiStub {
        addr: SocketAddr,
        shutdown: Arc<AtomicBool>,
        requests: Arc<std::sync::atomic::AtomicUsize>,
        handle: Option<JoinHandle<()>>,
    }

    impl StreamingOpenAiStub {
        fn start(chunks: Vec<&'static str>) -> Self {
            Self::start_with_gate(chunks, None)
        }

        fn start_with_gate(
            chunks: Vec<&'static str>,
            gate: Option<std::sync::mpsc::Receiver<()>>,
        ) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").expect("stub bind");
            listener
                .set_nonblocking(true)
                .expect("nonblocking listener");
            let addr = listener.local_addr().expect("local addr");
            let shutdown = Arc::new(AtomicBool::new(false));
            let requests = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let server_shutdown = Arc::clone(&shutdown);
            let server_requests = Arc::clone(&requests);
            let handle = thread::spawn(move || {
                while !server_shutdown.load(Ordering::Relaxed) {
                    match listener.accept() {
                        Ok((mut stream, _)) => {
                            read_stub_request(&mut stream);
                            server_requests.fetch_add(1, Ordering::Relaxed);
                            write_openai_streaming_response(&mut stream, &chunks, gate.as_ref());
                        }
                        Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                            thread::sleep(Duration::from_millis(1));
                        }
                        Err(_) => break,
                    }
                }
            });

            Self {
                addr,
                shutdown,
                requests,
                handle: Some(handle),
            }
        }

        fn addr(&self) -> SocketAddr {
            self.addr
        }

        fn request_count(&self) -> usize {
            self.requests.load(Ordering::Relaxed)
        }
    }

    impl Drop for StreamingOpenAiStub {
        fn drop(&mut self) {
            self.shutdown.store(true, Ordering::Relaxed);
            let _ = TcpStream::connect(self.addr);
            if let Some(handle) = self.handle.take() {
                let _ = handle.join();
            }
        }
    }

    fn write_openai_text_response(stream: &mut TcpStream, output: &str) {
        let escaped = output.replace('\\', "\\\\").replace('"', "\\\"");
        let body = format!(
            r#"{{"model":"test-model","choices":[{{"message":{{"content":"{escaped}"}},"finish_reason":"stop"}}],"usage":{{"prompt_tokens":12,"completion_tokens":3,"total_tokens":15}}}}"#
        );
        let response = format!(
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        );
        stream
            .write_all(response.as_bytes())
            .expect("write stub response");
        let _ = stream.shutdown(std::net::Shutdown::Write);
        let _ = stream.read(&mut [0u8; 1]);
    }

    fn write_openai_streaming_response(
        stream: &mut TcpStream,
        chunks: &[&str],
        gate: Option<&std::sync::mpsc::Receiver<()>>,
    ) {
        if let Some(gate) = gate {
            stream
                .write_all(
                    b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\nconnection: close\r\n\r\n",
                )
                .expect("write stub streaming headers");
            for (index, chunk) in chunks.iter().enumerate() {
                let escaped = chunk.replace('\\', "\\\\").replace('"', "\\\"");
                let frame = format!(
                    r#"data: {{"model":"test-model","choices":[{{"delta":{{"content":"{escaped}"}},"finish_reason":null}}]}}"#
                );
                stream
                    .write_all(frame.as_bytes())
                    .and_then(|_| stream.write_all(b"\n\n"))
                    .and_then(|_| stream.flush())
                    .expect("write delayed provider chunk");
                if index == 0 {
                    gate.recv_timeout(Duration::from_secs(15))
                        .expect("client received first token");
                }
            }
            let usage = format!(
                r#"data: {{"model":"test-model","choices":[{{"delta":{{}},"finish_reason":"stop"}}],"usage":{{"prompt_tokens":12,"completion_tokens":{},"total_tokens":{}}}}}"#,
                chunks.len(),
                12 + chunks.len()
            );
            stream
                .write_all(usage.as_bytes())
                .and_then(|_| stream.write_all(b"\n\ndata: [DONE]\n\n"))
                .and_then(|_| stream.flush())
                .expect("write delayed provider terminal chunk");
            return;
        }

        let mut body = String::new();
        for chunk in chunks {
            let escaped = chunk.replace('\\', "\\\\").replace('"', "\\\"");
            body.push_str(&format!(
                r#"data: {{"model":"test-model","choices":[{{"delta":{{"content":"{escaped}"}},"finish_reason":null}}]}}"#
            ));
            body.push_str("\n\n");
        }
        body.push_str(&format!(
            r#"data: {{"model":"test-model","choices":[{{"delta":{{}},"finish_reason":"stop"}}],"usage":{{"prompt_tokens":12,"completion_tokens":{},"total_tokens":{}}}}}"#,
            chunks.len(),
            12 + chunks.len()
        ));
        body.push_str("\n\ndata: [DONE]\n\n");
        let response = format!(
            "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        );
        stream
            .write_all(response.as_bytes())
            .expect("write stub streaming response");
    }

    struct StatusOpenAiStub {
        addr: SocketAddr,
        shutdown: Arc<AtomicBool>,
        requests: Arc<std::sync::atomic::AtomicUsize>,
        request_bodies: Arc<Mutex<Vec<String>>>,
        handle: Option<JoinHandle<()>>,
    }

    impl StatusOpenAiStub {
        fn start(status: u16, body: &'static str, output: Option<&'static str>) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").expect("stub bind");
            listener
                .set_nonblocking(true)
                .expect("nonblocking listener");
            let addr = listener.local_addr().expect("local addr");
            let shutdown = Arc::new(AtomicBool::new(false));
            let requests = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let request_bodies = Arc::new(Mutex::new(Vec::new()));
            let server_shutdown = Arc::clone(&shutdown);
            let server_requests = Arc::clone(&requests);
            let server_request_bodies = Arc::clone(&request_bodies);
            let handle = thread::spawn(move || {
                while !server_shutdown.load(Ordering::Relaxed) {
                    match listener.accept() {
                        Ok((mut stream, _)) => {
                            let request_body = read_stub_request_text(&mut stream);
                            server_requests.fetch_add(1, Ordering::Relaxed);
                            server_request_bodies
                                .lock()
                                .expect("request bodies lock")
                                .push(request_body);
                            if let Some(output) = output {
                                write_openai_text_response(&mut stream, output);
                            } else {
                                write_status_response(&mut stream, status, body);
                            }
                        }
                        Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                            thread::sleep(Duration::from_millis(1));
                        }
                        Err(_) => break,
                    }
                }
            });

            Self {
                addr,
                shutdown,
                requests,
                request_bodies,
                handle: Some(handle),
            }
        }

        fn addr(&self) -> SocketAddr {
            self.addr
        }

        fn request_count(&self) -> usize {
            self.requests.load(Ordering::Relaxed)
        }

        fn request_body(&self, index: usize) -> String {
            self.request_bodies
                .lock()
                .expect("request bodies lock")
                .get(index)
                .cloned()
                .unwrap_or_default()
        }
    }

    impl Drop for StatusOpenAiStub {
        fn drop(&mut self) {
            self.shutdown.store(true, Ordering::Relaxed);
            let _ = TcpStream::connect(self.addr);
            if let Some(handle) = self.handle.take() {
                let _ = handle.join();
            }
        }
    }

    fn write_status_response(stream: &mut TcpStream, status: u16, body: &str) {
        let response = format!(
            "HTTP/1.1 {status} Test\r\ncontent-type: text/plain\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        );
        stream
            .write_all(response.as_bytes())
            .expect("write stub response");
    }

    #[test]
    fn http_prepared_plan_cache_reuses_parameterized_statements_and_invalidates_on_ddl() {
        let server = make_server();
        assert_eq!(
            server
                .handle_query(
                    br#"{"query": "CREATE TABLE items (id INTEGER, category TEXT, qty INTEGER)"}"#
                        .to_vec()
                )
                .status,
            200
        );

        let insert_sql = "INSERT INTO items (id, category, qty) VALUES ($1, $2, $3)";
        let req1 = format!(r#"{{"query": "{insert_sql}", "params": [1, "books", 10]}}"#);
        let req2 = format!(r#"{{"query": "{insert_sql}", "params": [2, "books", 25]}}"#);
        assert_eq!(server.handle_query(req1.into_bytes()).status, 200);
        assert_eq!(server.http_prepared_cache.stats(), (0, 1));
        assert_eq!(server.handle_query(req2.into_bytes()).status, 200);
        assert_eq!(server.http_prepared_cache.stats(), (1, 1));

        let select_sql = "SELECT id, qty FROM items WHERE category = $1 AND qty >= $2";
        let q1 = format!(r#"{{"query": "{select_sql}", "params": ["books", 20]}}"#);
        let q2 = format!(r#"{{"query": "{select_sql}", "params": ["books", 5]}}"#);
        let r1 = server.handle_query(q1.into_bytes());
        assert_eq!(r1.status, 200, "{}", body_str(&r1));
        assert_eq!(server.http_prepared_cache.stats(), (1, 2));
        let r2 = server.handle_query(q2.into_bytes());
        assert_eq!(r2.status, 200, "{}", body_str(&r2));
        assert_eq!(server.http_prepared_cache.stats(), (2, 2));

        // DDL bumps runtime.ddl_epoch(), immediately invalidating cached entries.
        assert_eq!(
            server
                .handle_query(
                    br#"{"query": "CREATE TABLE other_ddl_trigger (id INTEGER)"}"#.to_vec()
                )
                .status,
            200
        );
        let req3 = format!(r#"{{"query": "{insert_sql}", "params": [3, "books", 30]}}"#);
        assert_eq!(server.handle_query(req3.into_bytes()).status, 200);
        assert_eq!(server.http_prepared_cache.stats(), (2, 3));
        let req4 = format!(r#"{{"query": "{insert_sql}", "params": [4, "books", 40]}}"#);
        assert_eq!(server.handle_query(req4.into_bytes()).status, 200);
        assert_eq!(server.http_prepared_cache.stats(), (3, 3));
    }

    #[test]
    fn http_prepared_plan_cache_is_strictly_bounded() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        let cache = HttpPreparedPlanCache::with_capacity(4);
        for i in 0..10 {
            let sql = format!("SELECT * FROM t_{i} WHERE a = $1 AND b = $2");
            assert!(cache.lookup_or_prepare(&runtime, &sql).is_some());
            assert!(cache.len() <= 4, "cache exceeded capacity: {}", cache.len());
        }
        assert_eq!(cache.len(), 4);
    }

    #[test]
    fn http_query_content_negotiation_serves_direct_toon_and_toonl() {
        let server = make_server();
        assert_eq!(
            server
                .handle_query(
                    br#"{"query": "CREATE TABLE users (id BIGINT PRIMARY KEY, name TEXT, note TEXT)"}"#
                        .to_vec()
                )
                .status,
            200
        );
        assert_eq!(
            server
                .handle_query(
                    br#"{"query": "INSERT INTO users (id, name, note) VALUES (1, 'Ada', 'hello, world'), (2, 'Linus', 'fast')"}"#
                        .to_vec()
                )
                .status,
            200
        );

        let select_body = br#"{"query": "SELECT id, name, note FROM users ORDER BY id"}"#.to_vec();

        // 1. `Accept: text/toon` returns direct tabular TOON with `Vary: Accept`.
        let mut toon_headers = std::collections::BTreeMap::new();
        toon_headers.insert("content-type".to_string(), "application/json".to_string());
        toon_headers.insert(
            "accept".to_string(),
            "text/toon, application/json;q=0.8".to_string(),
        );
        let toon_resp = server.route(HttpRequest {
            method: "POST".to_string(),
            path: "/v1/query".to_string(),
            query: std::collections::BTreeMap::new(),
            headers: toon_headers,
            body: select_body.clone(),
        });
        assert_eq!(toon_resp.status, 200);
        assert_eq!(toon_resp.content_type, "text/toon; charset=utf-8");
        assert!(toon_resp
            .extra_headers
            .iter()
            .any(|(k, v)| *k == "Vary" && v.to_str().ok() == Some("Accept")));
        assert_eq!(
            body_str(&toon_resp),
            "[2]{id,name,note}:\n  1,Ada,\"hello, world\"\n  2,Linus,fast\n"
        );

        // 2. `Accept: application/toonl` returns line-oriented streaming TOONL.
        let mut toonl_headers = std::collections::BTreeMap::new();
        toonl_headers.insert("content-type".to_string(), "application/json".to_string());
        toonl_headers.insert("accept".to_string(), "application/toonl".to_string());
        let toonl_resp = server.route(HttpRequest {
            method: "POST".to_string(),
            path: "/query".to_string(),
            query: std::collections::BTreeMap::new(),
            headers: toonl_headers,
            body: select_body.clone(),
        });
        assert_eq!(toonl_resp.status, 200);
        assert_eq!(toonl_resp.content_type, "application/toonl; charset=utf-8");
        assert_eq!(
            body_str(&toonl_resp),
            "[]{id,name,note}:\n  1,Ada,\"hello, world\"\n  2,Linus,fast\n"
        );

        // 3. Default / `Accept: application/json` stays 100% JSON envelope.
        let json_resp = server.handle_query(select_body);
        assert_eq!(json_resp.status, 200);
        assert_eq!(json_resp.content_type, "application/json");
        assert!(body_str(&json_resp).starts_with('{'));
    }

    #[test]
    fn http_query_route_accepts_additive_headers_query_and_fails_closed_on_invalid_inputs() {
        let server = make_server();
        let json_headers = || {
            let mut h = BTreeMap::new();
            h.insert("content-type".to_string(), "application/json".to_string());
            h
        };

        // 1. Default request emits neither range_trace nor freshness.
        let default_resp = server.route(HttpRequest {
            method: "POST".to_string(),
            path: "/v1/query".to_string(),
            query: BTreeMap::new(),
            headers: json_headers(),
            body: br#"{"query":"SELECT 1 AS n"}"#.to_vec(),
        });
        assert_eq!(default_resp.status, 200, "{}", body_str(&default_resp));
        let default_body = body_str(&default_resp);
        assert!(!default_body.contains("\"range_trace\""));
        assert!(!default_body.contains("\"freshness\""));
        assert!(crate::runtime::current_query_request_options().is_none());

        // 2. Additive JSON fields + headers + ?range_trace=true route cleanly on both paths.
        let mut headers = json_headers();
        headers.insert("x-reddb-operation-id".to_string(), "op-http-1".to_string());
        headers.insert(
            "x-reddb-allow-partial-regions".to_string(),
            "true".to_string(),
        );
        headers.insert("x-reddb-range-trace".to_string(), "true".to_string());
        headers.insert("x-reddb-min-bookmark".to_string(), "rbm2:hdr".to_string());
        let mut query = BTreeMap::new();
        query.insert("range_trace".to_string(), "true".to_string());

        for path in ["/query", "/v1/query"] {
            let ok_resp = server.route(HttpRequest {
                method: "POST".to_string(),
                path: path.to_string(),
                query: query.clone(),
                headers: headers.clone(),
                body: br#"{
                    "query": "SELECT 1 AS n",
                    "operation_created_at_ms": 1700000000000,
                    "bookmark_wait_timeout_ms": 90000,
                    "causal_fallback": "fail_closed"
                }"#
                .to_vec(),
            });
            assert_eq!(ok_resp.status, 200, "{path}: {}", body_str(&ok_resp));
            assert!(crate::runtime::current_query_request_options().is_none());
        }

        // 3. Invalid headers, query params, and JSON additive fields return 400 fail-closed.
        let mut bad_headers = json_headers();
        bad_headers.insert("x-reddb-range-trace".to_string(), "not-a-bool".to_string());
        let bad_header_resp = server.route(HttpRequest {
            method: "POST".to_string(),
            path: "/v1/query".to_string(),
            query: BTreeMap::new(),
            headers: bad_headers,
            body: br#"{"query":"SELECT 1"}"#.to_vec(),
        });
        assert_eq!(
            bad_header_resp.status,
            400,
            "{}",
            body_str(&bad_header_resp)
        );

        let mut bad_query = BTreeMap::new();
        bad_query.insert("range_trace".to_string(), "maybe".to_string());
        let bad_query_resp = server.route(HttpRequest {
            method: "POST".to_string(),
            path: "/query".to_string(),
            query: bad_query,
            headers: json_headers(),
            body: br#"{"query":"SELECT 1"}"#.to_vec(),
        });
        assert_eq!(bad_query_resp.status, 400, "{}", body_str(&bad_query_resp));

        let bad_fallback_resp = server.route(HttpRequest {
            method: "POST".to_string(),
            path: "/v1/query".to_string(),
            query: BTreeMap::new(),
            headers: json_headers(),
            body: br#"{"query":"SELECT 1","causal_fallback":"silently_ignore"}"#.to_vec(),
        });
        assert_eq!(
            bad_fallback_resp.status,
            400,
            "{}",
            body_str(&bad_fallback_resp)
        );
    }
}
