use super::*;
use crate::application::query_payload::{self, UnifiedSearchInput};
use crate::json_field::SerializedJsonField;
use crate::presentation::entity_json::entity_json;
use crate::presentation::query_json::{self, dsl_query_result_json, scored_match_json};
use crate::presentation::query_result_json::{
    stream_query_descriptor_json, unified_record_json, write_http_query_json_with_metadata,
    write_runtime_query_json_with_metadata,
};
use crate::presentation::query_result_toon::{
    write_runtime_query_toon, write_runtime_query_toonl, QueryResponseFormat,
};
use crate::presentation::query_view::{filter_query_records, search_selection_json};
use crate::runtime::ai::sse_frame_encoder::{
    self, AuditSummary, Frame, SourceRow, ValidationWarning,
};
use crate::runtime::integrity_tombstone::{TombstoneRange, VerifyMode};
use crate::runtime::query_request::{
    PreparedId, PreparedRegistry, QueryRequest, QueryRequestExecutor,
};
use crate::runtime::{
    QueryEnvelopeMetadata, QueryExecutionMetadataScope, QueryRequestOptions, RuntimeQueryResult,
};
use crate::server::header_escape_guard::HeaderEscapeGuard;
use crate::server::output_stream::{
    self, ChunkProducer, Clock, CloseReason, CursorReject, LeaseLookup, OpenStreamError,
    PrefixHasher, StreamConfig, StreamLease, SystemClock,
};
use crate::storage::query::unified::UnifiedRecord;
use crate::storage::unified::dsl::QueryResult as DslQueryResult;
use crate::transport::execution_admission::ExecutionPermit;
use std::collections::VecDeque;

const HTTP_PREPARED_CACHE_CAPACITY: usize = 512;
const HTTP_PREPARED_MAX_SQL_BYTES: usize = 4_096;
const SNAPSHOT_EXPIRED_MSG: &str = "stream snapshot pin TTL elapsed";
const PREFIX_MISMATCH_MSG: &str = "client prefix_hash does not match server re-execution";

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
        let registry = PreparedRegistry::with_capacity(capacity.saturating_mul(2).max(2))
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
        if let Some(&entry) = self.index.read().by_sql.get(sql) {
            if entry.ddl_epoch == current_epoch {
                #[cfg(test)]
                self.hits.fetch_add(1, Ordering::Relaxed);
                return Some(entry);
            }
        }
        let prepared = self.registry.prepare(runtime, sql).ok()?;
        let new_entry = CachedHttpPrepared {
            id: prepared.id,
            ddl_epoch: self
                .registry
                .ddl_epoch(prepared.id)
                .unwrap_or(current_epoch),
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
            if index.by_sql.get(&old_sql).is_some_and(|e| e.id == old_id) {
                index.by_sql.remove(&old_sql);
            }
        }
        if index.fifo.len() > self.capacity.saturating_mul(4) {
            let HttpPreparedIndex { by_sql, fifo } = &mut *index;
            fifo.retain(|(id, s)| by_sql.get(s).is_some_and(|e| e.id == *id));
        }
        let owned_sql = sql.to_string();
        index.by_sql.insert(owned_sql.clone(), new_entry);
        index.fifo.push_back((new_entry.id, owned_sql));
        #[cfg(test)]
        self.misses.fetch_add(1, Ordering::Relaxed);
        Some(new_entry)
    }
    fn invalidate(&self, sql: &str) {
        if let Some(old) = self.index.write().by_sql.remove(sql) {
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
    let first = trimmed
        .split(|c: char| !c.is_ascii_alphabetic())
        .next()
        .unwrap_or("");
    let is_select = first.eq_ignore_ascii_case("SELECT");
    let dml = ["SELECT", "INSERT", "UPDATE", "DELETE"]
        .iter()
        .any(|kw| first.eq_ignore_ascii_case(kw));
    if !dml || (!clustered && is_select && params_len == 1) {
        return false;
    }
    let bytes = trimmed.as_bytes();
    let blocked: &[&[u8]] = &[b"$config", b"$secret", b"$red.secret", b"$kv"];
    !bytes.contains(&b'$')
        || !blocked
            .iter()
            .any(|n| bytes.windows(n.len()).any(|w| w.eq_ignore_ascii_case(n)))
}

fn ok_query_response(body: bytes::Bytes, format: QueryResponseFormat) -> HttpResponse {
    let extra_headers = if format != QueryResponseFormat::Json {
        HeaderEscapeGuard::header_value("Accept")
            .map(|v| vec![("Vary", v)])
            .unwrap_or_default()
    } else {
        Vec::new()
    };
    HttpResponse {
        status: 200,
        body,
        content_type: format.content_type(),
        extra_headers,
    }
}

fn write_query_format(
    format: QueryResponseFormat,
    result: &RuntimeQueryResult,
    entity_types: &Option<Vec<String>>,
    capabilities: &Option<Vec<String>>,
    metadata: Option<&QueryEnvelopeMetadata>,
    http_select: bool,
    out: &mut dyn std::fmt::Write,
) -> std::fmt::Result {
    match format {
        QueryResponseFormat::Json if http_select => {
            write_http_query_json_with_metadata(result, entity_types, capabilities, metadata, out)
        }
        QueryResponseFormat::Json => write_runtime_query_json_with_metadata(
            result,
            entity_types,
            capabilities,
            metadata,
            out,
        ),
        QueryResponseFormat::Toon => {
            write_runtime_query_toon(result, entity_types, capabilities, out)
        }
        QueryResponseFormat::Toonl => {
            write_runtime_query_toonl(result, entity_types, capabilities, out)
        }
    }
}

fn validation_error_response(message: &str, validation: &JsonValue) -> HttpResponse {
    json_response(
        422,
        crate::json!({
            "ok": false,
            "error": SerializedJsonField::tainted(message),
            "validation": validation.clone(),
        }),
    )
}

fn map_query_exec_error(err: &RedDBError) -> HttpResponse {
    if let RedDBError::Validation {
        message,
        validation,
    } = err
    {
        return if validation.get("code").and_then(JsonValue::as_str) == Some("INVALID_PARAMS") {
            json_error_code(400, "INVALID_PARAMS", message.clone())
        } else {
            validation_error_response(message, validation)
        };
    }
    if let Some(resp) = map_cluster_query_error(err) {
        return resp;
    }
    match err {
        RedDBError::MovedRedirect(moved) => {
            let encoded =
                String::from_utf8(reddb_wire::encode_moved_redirect(moved)).unwrap_or_default();
            let moved_val = crate::json::from_str(&encoded).unwrap_or(JsonValue::Null);
            let mut resp = json_response(
                421,
                crate::json!({
                    "ok": false,
                    "code": reddb_wire::MOVED_CODE.to_string(),
                    "error": SerializedJsonField::tainted(&err.to_string()),
                    "moved": moved_val,
                }),
            );
            if let Ok(hdr) = HeaderEscapeGuard::header_value(&encoded) {
                resp.extra_headers.push(("X-RedDB-Moved", hdr));
            }
            resp
        }
        RedDBError::MaterializationLimitExceeded {
            executor,
            limit,
            current,
        } => {
            let code = if *executor == crate::runtime::owned_query_result::SHARED_RESULT_EXECUTOR {
                "memory_limit_exceeded"
            } else {
                "materialization_limit_exceeded"
            };
            let error_obj = crate::json_map!({
                "code": code.to_string(),
                "executor": (*executor).to_string(),
                "limit": *limit as f64,
                "current": *current as f64,
                "message": SerializedJsonField::tainted(&err.to_string()),
            });
            json_response(
                507,
                crate::json!({ "ok": false, "error": JsonValue::Object(error_obj) }),
            )
        }
        _ => {
            let (status, msg) = map_runtime_error(err);
            json_error(status, msg)
        }
    }
}

fn json_query_handler<T>(
    body: &[u8],
    parse: impl FnOnce(&JsonValue) -> RedDBResult<T>,
    run: impl FnOnce(T) -> RedDBResult<JsonValue>,
) -> HttpResponse {
    let payload = match parse_json_body(body) {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    match parse(&payload).and_then(run) {
        Ok(value) => json_response(200, value),
        Err(err) => json_error(400, err.to_string()),
    }
}

fn dsl_search_json(
    selection: JsonValue,
    res: RedDBResult<DslQueryResult>,
) -> RedDBResult<JsonValue> {
    res.map(|r| dsl_query_result_json(&r, selection, |item| scored_match_json(item, entity_json)))
}

macro_rules! dsl_run {
    ($rt:expr, $method:ident, $input:expr) => {{
        let sel = search_selection_json(&$input.entity_types, &$input.capabilities);
        dsl_search_json(sel, $rt.$method($input))
    }};
}

macro_rules! or_write {
    ($expr:expr, $w:expr) => {
        match $expr {
            Ok(v) => v,
            Err(r) => return write_response(r, $w),
        }
    };
}

fn write_response<W: Write>(response: HttpResponse, writer: &mut W) -> io::Result<()> {
    response.write_to(writer)?;
    writer.flush()
}

struct StreamStatus {
    err: Option<(String, String)>,
    close: CloseReason,
}

impl StreamStatus {
    fn ok() -> Self {
        Self {
            err: None,
            close: CloseReason::Ok,
        }
    }
    fn is_ok(&self) -> bool {
        self.err.is_none()
    }
    fn fail(&mut self, code: &str, msg: impl Into<String>) {
        self.fail_with(code, msg, CloseReason::Error);
    }
    fn expire(&mut self) {
        self.fail_with(
            "snapshot_expired",
            SNAPSHOT_EXPIRED_MSG,
            CloseReason::SnapshotExpired,
        );
    }
    fn fail_with(&mut self, code: &str, msg: impl Into<String>, close: CloseReason) {
        self.err = Some((code.to_string(), msg.into()));
        self.close = close;
    }
}

struct NdjsonSink<'a, W: Write> {
    producer: ChunkProducer<'a>,
    writer: &'a mut W,
}

impl<'a, W: Write> NdjsonSink<'a, W> {
    fn new(config: &StreamConfig, clock: &'a dyn Clock, writer: &'a mut W) -> Self {
        Self {
            producer: ChunkProducer::new(config, clock),
            writer,
        }
    }
    fn line(&mut self, mut line: String) -> io::Result<()> {
        line.push('\n');
        self.producer
            .push_line(line.as_bytes(), &mut |b| {
                output_stream::write_chunk(self.writer, b)
            })
            .map(|_| ())
    }
    fn frame(&mut self, key: &str, payload: JsonValue) -> io::Result<()> {
        let mut map = Map::new();
        map.insert(key.to_string(), payload);
        self.line(JsonValue::Object(map).to_string_compact())
    }
    fn finish(&mut self) -> io::Result<()> {
        self.producer
            .finish(&mut |b| output_stream::write_chunk(self.writer, b))
    }
    fn finish_and_audit(
        mut self,
        rt: &RedDBRuntime,
        lease: &StreamLease,
        principal: &str,
        close: CloseReason,
        rows: u64,
        count_bytes: bool,
    ) -> io::Result<()> {
        self.finish()?;
        let bytes = if count_bytes {
            self.producer.total_bytes()
        } else {
            0
        };
        output_stream::audit_stream_closed(rt, &lease.lease_handle, principal, close, rows, bytes);
        output_stream::write_chunked_terminator(self.writer)
    }
}

struct IngestAcc {
    pending: Vec<Vec<JsonValue>>,
    committed_rid: u64,
    row_count: u64,
    chunk_seq: u64,
    ranges: Vec<TombstoneRange>,
}

impl IngestAcc {
    fn new(snapshot_lsn: u64) -> Self {
        Self {
            pending: Vec::new(),
            committed_rid: snapshot_lsn,
            row_count: 0,
            chunk_seq: 0,
            ranges: Vec::new(),
        }
    }
    fn commit(
        &mut self,
        rt: &RedDBRuntime,
        target: &str,
        cols: &[String],
        verify: VerifyMode,
        st: &mut StreamStatus,
    ) -> bool {
        if self.pending.is_empty() {
            return true;
        }
        let mut sql = match build_insert_sql(target, cols, &self.pending) {
            Ok(s) => s,
            Err(m) => {
                st.fail("invalid_row", m);
                return false;
            }
        };
        if verify.is_enabled() {
            sql.push_str(" RETURNING rid");
        }
        match rt.execute_client_query_under_commit_policy(&sql) {
            Ok(result) => {
                self.row_count += self.pending.len() as u64;
                self.committed_rid = rt.cdc_current_lsn();
                self.chunk_seq += 1;
                if verify.is_enabled() {
                    let recs = &result.result.records;
                    if recs.len() != self.pending.len()
                        || recs.iter().any(|r| record_rid(r).is_none())
                    {
                        let msg = "verified INSERT did not return every committed row identity";
                        st.fail("integrity_identity_unavailable", msg);
                        return false;
                    }
                    for rec in recs {
                        let rid = record_rid(rec)
                            .expect("invariant: returned identities validated above");
                        retain_integrity_rid(&mut self.ranges, target, rid);
                    }
                }
                self.pending.clear();
                true
            }
            Err(err) => {
                st.fail(ndjson_error_code(&err), map_runtime_error(&err).1);
                false
            }
        }
    }
}

fn is_causal_bookmark_timeout_message(msg: &str) -> bool {
    use crate::cluster::live_coordinator::CAUSAL_BOOKMARK_TIMEOUT;
    msg.starts_with(CAUSAL_BOOKMARK_TIMEOUT)
        || msg.starts_with("causal read wait timed out")
        || msg.starts_with("timed out waiting for causal bookmark")
}

fn is_cluster_scatter_unavailable_message(msg: &str) -> bool {
    use crate::cluster::live_coordinator::SCATTER_UNAVAILABLE;
    msg.starts_with(SCATTER_UNAVAILABLE)
        || msg.starts_with("cluster scatter")
        || msg.starts_with("incomplete scatter read")
}

fn is_missing_forwarded_range(msg: &str) -> bool {
    let Some((id, collection)) = msg
        .strip_prefix("expected range ")
        .and_then(|rest| rest.strip_suffix('\''))
        .and_then(|rest| rest.split_once(" not found in collection '"))
    else {
        return false;
    };
    matches!(id.as_bytes().first(), Some(b'1'..=b'9'))
        && id.parse::<u64>().is_ok()
        && !collection.trim().is_empty()
}

fn map_cluster_query_error(err: &RedDBError) -> Option<HttpResponse> {
    use crate::cluster::live_coordinator::{
        CLUSTER_NOT_READY, FORWARD_UNCERTAIN, MIRROR_QUORUM_UNAVAILABLE, OWNER_UNAVAILABLE,
    };
    match err {
        RedDBError::ReadOnly(msg) if msg == CLUSTER_NOT_READY => {
            Some(json_error_code(503, "cluster_unavailable", msg))
        }
        RedDBError::Query(msg) if is_causal_bookmark_timeout_message(msg) => {
            Some(json_error_code(503, "causal_bookmark_timeout", msg))
        }
        RedDBError::Query(msg)
            if msg == OWNER_UNAVAILABLE
                || msg == MIRROR_QUORUM_UNAVAILABLE
                || is_cluster_scatter_unavailable_message(msg) =>
        {
            Some(json_error_code(503, "cluster_unavailable", msg))
        }
        RedDBError::Query(msg) if is_missing_forwarded_range(msg) => {
            Some(json_error_code(503, "range_unavailable", msg))
        }
        RedDBError::Query(msg) if msg == FORWARD_UNCERTAIN => {
            Some(json_error_code(504, "forward_uncertain", msg))
        }
        RedDBError::CommitUncertain { .. } => {
            Some(json_error_code(504, "commit_uncertain", err.to_string()))
        }
        _ => None,
    }
}

fn lookup_query_header<'a>(
    headers: &'a BTreeMap<String, String>,
    lower_name: &str,
) -> Option<&'a str> {
    headers
        .get(lower_name)
        .or_else(|| {
            headers
                .iter()
                .find(|(key, _)| key.eq_ignore_ascii_case(lower_name))
                .map(|(_, value)| value)
        })
        .map(String::as_str)
}

fn parse_header_bookmark_wait_timeout_ms(
    headers: &BTreeMap<String, String>,
) -> Result<Option<u64>, HttpResponse> {
    let Some(raw) = lookup_query_header(headers, "x-reddb-bookmark-wait-timeout-ms") else {
        return Ok(None);
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.bytes().any(|b| !b.is_ascii_digit()) {
        return Err(json_error_code(
            400,
            "INVALID_BOOKMARK_WAIT_TIMEOUT_MS",
            "'X-RedDB-Bookmark-Wait-Timeout-Ms' must be a non-negative integer",
        ));
    }
    let parsed = trimmed.parse::<u64>().map_err(|_| {
        json_error_code(
            400,
            "INVALID_BOOKMARK_WAIT_TIMEOUT_MS",
            "'X-RedDB-Bookmark-Wait-Timeout-Ms' must be an unsigned 64-bit integer",
        )
    })?;
    Ok(Some(
        parsed.min(crate::runtime::MAX_BOOKMARK_WAIT_TIMEOUT_MS),
    ))
}

fn parse_header_causal_fallback(
    headers: &BTreeMap<String, String>,
) -> Result<Option<String>, HttpResponse> {
    let Some(raw) = lookup_query_header(headers, "x-reddb-causal-fallback") else {
        return Ok(None);
    };
    let trimmed = raw.trim();
    match trimmed {
        "wait_then_forward" | "fail_closed" => Ok(Some(trimmed.to_string())),
        _ => Err(json_error_code(
            400,
            "INVALID_CAUSAL_FALLBACK",
            format!(
                "invalid X-RedDB-Causal-Fallback value '{trimmed}'; \
                 expected 'wait_then_forward' or 'fail_closed'"
            ),
        )),
    }
}

fn resolve_query_request_with_options(
    body: &[u8],
    headers: &BTreeMap<String, String>,
    query_params: &BTreeMap<String, String>,
) -> Result<(ParsedQueryRequest, crate::runtime::QueryRequestOptions), HttpResponse> {
    let mut request = extract_query_request_with_http_context(body, headers, query_params)?;
    let header_bookmark_wait_timeout_ms = parse_header_bookmark_wait_timeout_ms(headers)?;
    let header_causal_fallback = parse_header_causal_fallback(headers)?;
    if request.bookmark_wait_timeout_ms.is_none() {
        request.bookmark_wait_timeout_ms = header_bookmark_wait_timeout_ms;
    }
    if request.causal_fallback.is_none() {
        request.causal_fallback = header_causal_fallback;
    }
    let options = crate::runtime::QueryRequestOptions {
        operation_id: request.operation_id.clone(),
        operation_created_at_ms: request.operation_created_at_ms,
        allow_partial_regions: request.allow_partial_regions,
        range_trace: request.range_trace,
        min_bookmark: request.min_bookmark.clone(),
        bookmark_wait_timeout_ms: request.bookmark_wait_timeout_ms,
        causal_fallback: request.causal_fallback.clone(),
    };
    Ok((request, options))
}

impl RedDBServer {
    pub(crate) fn handle_query(&self, body: Vec<u8>) -> HttpResponse {
        self.handle_query_with_format(body, QueryResponseFormat::Json)
    }
    pub(crate) fn handle_query_with_format(
        &self,
        body: Vec<u8>,
        format: QueryResponseFormat,
    ) -> HttpResponse {
        let empty = BTreeMap::new();
        self.handle_query_with_http_context(body, format, &empty, &empty)
    }
    pub(crate) fn handle_query_with_http_context(
        &self,
        body: Vec<u8>,
        format: QueryResponseFormat,
        headers: &BTreeMap<String, String>,
        query_params: &BTreeMap<String, String>,
    ) -> HttpResponse {
        let (req, options) = match resolve_query_request_with_options(&body, headers, query_params)
        {
            Ok(parsed) => parsed,
            Err(resp) => return resp,
        };
        let (query, et, caps, policy) = (
            req.query,
            req.entity_types,
            req.capabilities,
            req.commit_policy,
        );
        let (stream_ask, params) = (is_stream_ask_query(&query), req.params.unwrap_or_default());
        let started = tracing::enabled!(target: "reddb::http::query", tracing::Level::TRACE)
            .then(Instant::now);
        let metadata_scope = QueryExecutionMetadataScope::enter(options.clone());
        let executor =
            QueryRequestExecutor::new(&self.runtime, self.http_prepared_cache.registry());
        #[cfg(not(target_family = "wasm"))]
        let clustered = self.runtime.cluster_coordinator().is_some();
        #[cfg(target_family = "wasm")]
        let clustered = false;
        let run_sql = |sql: String, sql_params| {
            let mut r = QueryRequest::sql(sql, sql_params);
            if let Some(p) = policy {
                r = r.with_commit_policy(p);
            }
            executor.execute(r)
        };
        let eligible = is_http_prepared_cache_eligible(&query, params.len(), stream_ask, clustered);
        let cache = &self.http_prepared_cache;
        let cached = eligible
            .then(|| cache.lookup_or_prepare(&self.runtime, &query))
            .flatten()
            .filter(|e| e.parameter_count == params.len());
        let exec_result = if let Some(cached) = cached {
            let mut r = QueryRequest::prepared(cached.id, params);
            if let Some(p) = policy {
                r = r.with_commit_policy(p);
            }
            match executor.bind(r) {
                Ok(bound) => executor.execute_bound(bound),
                Err(bind_err) => {
                    if matches!(
                        &bind_err,
                        RedDBError::Query(m)
                            if m == "prepared_needs_replan"
                                || m == "prepared statement not found or expired"
                    ) {
                        cache.invalidate(&query);
                    }
                    let retry = extract_query_request(&body)
                        .ok()
                        .and_then(|r| r.params)
                        .unwrap_or_default();
                    run_sql(query, retry)
                }
            }
        } else {
            run_sql(query, params)
        };
        if let Some(started) = started {
            let op_id =
                crate::runtime::current_query_request_options().and_then(|o| o.operation_id);
            tracing::trace!(
                target: "reddb::http::query",
                engine_us = started.elapsed().as_micros() as u64,
                operation_id = op_id.as_deref().unwrap_or(""),
                "query execution finished"
            );
        }
        let mut meta = metadata_scope.finish();
        if !options.range_trace {
            meta.range_trace = None;
        }
        let meta_ref = (!meta.is_empty()).then_some(&meta);
        let result = match exec_result {
            Ok(result) => result,
            Err(err) => {
                return if stream_ask {
                    ask_sse_error_response(&err)
                } else {
                    map_query_exec_error(&err)
                };
            }
        };
        if stream_ask {
            let resp = ask_sse_response(&result);
            let lim = self.runtime.resource_limits().max_result_bytes;
            return if lim.is_some_and(|l| l > 0 && resp.body.len() as u64 > l) {
                json_error(413, "query result exceeds max_result_bytes")
            } else {
                resp
            };
        }
        self.encode_query_ok_response(&result, &et, &caps, format, meta_ref)
    }
    fn encode_query_ok_response(
        &self,
        result: &crate::runtime::RuntimeQueryResult,
        entity_types: &Option<Vec<String>>,
        capabilities: &Option<Vec<String>>,
        format: QueryResponseFormat,
        envelope_metadata: Option<&crate::runtime::QueryEnvelopeMetadata>,
    ) -> HttpResponse {
        if result.statement_type == "select" {
            use crate::runtime::memory_buffers::QueryBufferError as Qbe;
            return match self.runtime.serialize_query_json_with(|out| {
                write_query_format(
                    format,
                    result,
                    entity_types,
                    capabilities,
                    envelope_metadata,
                    true,
                    out,
                )
            }) {
                Ok(body) => ok_query_response(body, format),
                Err(Qbe::ResultLimit) => json_error(413, "query result exceeds max_result_bytes"),
                Err(Qbe::MemoryBudget) => HttpResponse {
                    status: 507,
                    body: bytes::Bytes::from_static(
                        br#"{"ok":false,"error":{"code":"memory_limit_exceeded","message":"query response exceeds the shared memory budget"}}"#,
                    ),
                    content_type: "application/json",
                    extra_headers: Vec::new(),
                },
            };
        }
        let cap = if format == QueryResponseFormat::Json {
            384
        } else {
            128
        };
        let mut body = String::with_capacity(cap);
        write_query_format(
            format,
            result,
            entity_types,
            capabilities,
            envelope_metadata,
            false,
            &mut body,
        )
        .expect("writing query response to String cannot fail");
        ok_query_response(body.into_bytes().into(), format)
    }
    pub(crate) fn handle_query_explain(&self, body: Vec<u8>) -> HttpResponse {
        let query = match extract_query(&body) {
            Ok(query) => query,
            Err(resp) => return resp,
        };
        match self.runtime.explain(ExplainQueryInput { query }) {
            Ok(res) => {
                use crate::presentation::{query_plan_json as qpj, query_result_json as qrj};
                let uni = qpj::logical_plan_uses_universal_mode(&res.logical_plan.root);
                let cap = if uni {
                    "multi"
                } else {
                    qrj::query_mode_capability(res.mode)
                };
                json_response(
                    200,
                    qpj::query_explain_json(
                        &res,
                        qrj::query_mode_name(res.mode),
                        Some(cap),
                        true,
                        uni,
                    ),
                )
            }
            Err(err) => json_error(400, err.to_string()),
        }
    }
    pub(crate) fn handle_similar(&self, collection: &str, body: Vec<u8>) -> HttpResponse {
        json_query_handler(
            &body,
            |p| query_payload::parse_similar_search_input(collection.into(), p),
            |i| {
                let (c, k, m) = (i.collection.clone(), i.k, i.min_score);
                self.runtime
                    .search_similar_input(i)
                    .map(|r| query_json::similar_results_json(&c, k, m, &r, entity_json))
            },
        )
    }
    pub(crate) fn handle_ivf_search(&self, collection: &str, body: Vec<u8>) -> HttpResponse {
        json_query_handler(
            &body,
            |p| query_payload::parse_ivf_search_input(collection.into(), p),
            |i| {
                self.runtime
                    .search_ivf_input(i)
                    .map(|r| query_json::runtime_ivf_json(&r, entity_json))
            },
        )
    }
    pub(crate) fn handle_hybrid_search(&self, body: Vec<u8>) -> HttpResponse {
        json_query_handler(
            &body,
            |p| query_payload::parse_hybrid_search_input(p, "hybrid search"),
            |i| dsl_run!(self.runtime, search_hybrid_input, i),
        )
    }
    pub(crate) fn handle_universal_search(&self, body: Vec<u8>) -> HttpResponse {
        json_query_handler(
            &body,
            query_payload::parse_unified_search_input,
            |input| match input {
                UnifiedSearchInput::Hybrid(i) => dsl_run!(self.runtime, search_hybrid_input, i),
                UnifiedSearchInput::Multimodal(i) => {
                    dsl_run!(self.runtime, search_multimodal_input, i)
                }
                UnifiedSearchInput::Index(i) => dsl_run!(self.runtime, search_index_input, i),
            },
        )
    }
    pub(crate) fn handle_text_search(&self, body: Vec<u8>) -> HttpResponse {
        json_query_handler(&body, query_payload::parse_text_search_input, |i| {
            dsl_run!(self.runtime, search_text_input, i)
        })
    }
    pub(crate) fn handle_context_search(&self, body: Vec<u8>) -> HttpResponse {
        json_query_handler(&body, query_payload::parse_context_search_input, |i| {
            self.runtime
                .search_context_input(i)
                .map(|r| query_json::context_search_result_json(&r))
        })
    }
    pub(crate) fn handle_multimodal_search(&self, body: Vec<u8>) -> HttpResponse {
        json_query_handler(&body, query_payload::parse_multimodal_search_input, |i| {
            dsl_run!(self.runtime, search_multimodal_input, i)
        })
    }
    fn stream_reject_in_tx(&self) -> Option<HttpResponse> {
        let conn_id = crate::runtime::impl_core::current_connection_id();
        self.runtime.connection_in_transaction(conn_id).then(|| {
            let err = OpenStreamError::TransactionActive;
            json_error_code(409, err.code(), err.message())
        })
    }
    fn load_stream_config(&self) -> Result<StreamConfig, HttpResponse> {
        StreamConfig::load(&self.runtime).map_err(|err| {
            let (status, msg) = map_runtime_error(&err);
            json_error_code(status, "stream_config_unavailable", msg)
        })
    }
    fn acquire_query_budget(
        &self,
    ) -> Result<crate::runtime::query_budget::Scope<'_>, HttpResponse> {
        self.runtime.query_budget_scope().map_err(|cause| {
            let (status, msg) = map_runtime_error(&cause);
            json_error(status, msg)
        })
    }
    fn open_ndjson_stream_lease<W: Write>(
        &self,
        config: StreamConfig,
        snapshot_lsn: u64,
        clock: &SystemClock,
        ctx: &crate::server::routing::StreamAuditCtx,
        query_repr: &str,
        writer: &mut W,
    ) -> io::Result<StreamLease> {
        let lease = output_stream::open_stream(config, snapshot_lsn, false, clock)
            .expect("OpenStream succeeds once the in-transaction gate has passed");
        let hash = query_hash_prefix(query_repr);
        output_stream::audit_stream_opened(
            &self.runtime,
            &lease.lease_handle,
            ctx.principal,
            snapshot_lsn,
            &hash,
        );
        let _ = maybe_audit_token_expired_during_lease(&self.runtime, ctx, &lease, clock.now_ms());
        output_stream::write_chunked_response_header(writer, 200, "application/x-ndjson")?;
        Ok(lease)
    }
    pub(crate) fn handle_query_ndjson_stream<W: std::io::Write>(
        &self,
        body: Vec<u8>,
        ctx: &crate::server::routing::StreamAuditCtx,
        mut execution_permit: Option<ExecutionPermit>,
        writer: &mut W,
    ) -> io::Result<()> {
        let ParsedQueryRequest {
            query,
            entity_types,
            capabilities,
            ..
        } = or_write!(extract_query_request(&body), writer);
        let lim = self.runtime.resource_limits();
        let budgeted =
            lim.read_execution_limits_enabled() || lim.max_result_bytes.is_some_and(|v| v > 0);
        let _budget = if budgeted && is_budgeted_stream_read(&query) {
            Some(or_write!(self.acquire_query_budget(), writer))
        } else {
            None
        };
        let resume = parse_resume_params(&body);
        if let Some(resp) = self.stream_reject_in_tx() {
            return write_response(resp, writer);
        }
        let clock = SystemClock;
        let config = or_write!(self.load_stream_config(), writer);
        let resumable = output_stream::assess_resumability(&query);
        let lsn = resume
            .as_ref()
            .map_or_else(|| self.runtime.cdc_current_lsn(), |r| r.snapshot_lsn);
        let lease = self.open_ndjson_stream_lease(config, lsn, &clock, ctx, &query, writer)?;
        if resume.is_none() {
            self.lease_registry
                .record(lsn, lease.opened_at_ms, config.snapshot_ttl_ms);
        }
        let mut sink = NdjsonSink::new(&config, &clock, writer);
        let (mut row_count, mut st) = (0_u64, StreamStatus::ok());
        sink.frame("open_ack", crate::json!({ "lease_id": lease.id as f64, "snapshot_lsn": lease.snapshot_lsn as f64, "resumable": resumable }))?;
        if let Some(rp) = resume.as_ref() {
            if !resumable {
                st.fail("not_resumable", "query plan is not resumable");
            } else if matches!(
                self.lease_registry.lookup(rp.snapshot_lsn, clock.now_ms()),
                LeaseLookup::Expired | LeaseLookup::Unknown
            ) {
                st.expire();
            }
        }
        let mut prefix_hash_emit = PrefixHasher::new();
        if st.is_ok() {
            let exec = ExecutionPermit::with_scan_caller(execution_permit.as_mut(), || {
                self.runtime.execute_query_under_commit_policy(&query)
            })
            .and_then(|res| self.runtime.refuse_open_transaction().map(|()| res));
            drop(execution_permit.take());
            match exec {
                Ok(result) => {
                    let mut recs =
                        filter_query_records(&result.result.records, &entity_types, &capabilities);
                    let cols = &result.result.columns;
                    if resumable {
                        recs.to_mut()
                            .sort_by_key(|r| record_rid(r).unwrap_or(u64::MAX));
                    }
                    let (mut check, mut crossed, mut mismatch) =
                        (PrefixHasher::new(), false, false);
                    for rec in recs.iter() {
                        if resume.is_none() && lease.snapshot_expired(clock.now_ms()) {
                            st.expire();
                            break;
                        }
                        let line = crate::json!({ "row": unified_record_json(rec, cols) })
                            .to_string_compact();
                        if let Some(rp) = resume.as_ref() {
                            if !crossed && record_rid(rec).unwrap_or(0) <= rp.resume_after_rid {
                                check.update(line.as_bytes());
                                continue;
                            }
                            if !crossed {
                                let got = std::mem::replace(&mut check, PrefixHasher::new())
                                    .finalize_hex();
                                if !constant_time_str_eq(&got, &rp.prefix_hash) {
                                    mismatch = true;
                                    break;
                                }
                                crossed = true;
                            }
                        }
                        prefix_hash_emit.update(line.trim_end().as_bytes());
                        sink.line(line)?;
                        row_count += 1;
                    }
                    if let Some(rp) = resume.as_ref() {
                        if mismatch
                            || (!crossed
                                && !constant_time_str_eq(&check.finalize_hex(), &rp.prefix_hash))
                        {
                            row_count = 0;
                            st.fail_with(
                                "prefix_hash_mismatch",
                                PREFIX_MISMATCH_MSG,
                                CloseReason::IntegrityFailed,
                            );
                        }
                    }
                }
                Err(err) => st.fail(ndjson_error_code(&err), map_runtime_error(&err).1),
            }
        }
        drop(execution_permit.take());
        if let Some((code, msg)) = st.err.as_ref() {
            sink.frame("error", crate::json!({ "code": code.clone(), "message": SerializedJsonField::tainted(msg) }))?;
        }
        sink.frame(
            "end",
            crate::json!({
                "row_count": row_count as f64,
                "lease_handle": lease.lease_handle.clone(),
                "snapshot_lsn": lease.snapshot_lsn as f64,
                "prefix_hash": prefix_hash_emit.finalize_hex(),
            }),
        )?;
        sink.finish_and_audit(
            &self.runtime,
            &lease,
            ctx.principal,
            st.close,
            row_count,
            true,
        )
    }
    pub(crate) fn handle_query_ndjson_input_stream<W: std::io::Write>(
        &self,
        body: Vec<u8>,
        ctx: &crate::server::routing::StreamAuditCtx,
        mut execution_permit: Option<ExecutionPermit>,
        writer: &mut W,
    ) -> io::Result<()> {
        if let Some(resp) = self.stream_reject_in_tx() {
            return write_response(resp, writer);
        }
        let mut lines = ndjson_split(&body);
        let open_line = match lines.next() {
            Some(b) if !b.is_empty() => b,
            _ => {
                return write_response(
                    json_error(400, "input stream requires open frame as line 0"),
                    writer,
                )
            }
        };
        let (target, columns) = or_write!(
            parse_open_frame(open_line).map_err(|m| json_error(400, m)),
            writer
        );
        let clock = SystemClock;
        let config = or_write!(self.load_stream_config(), writer);
        let verify_mode = parse_open_verify(open_line, config.default_verify);
        if verify_mode.is_enabled() {
            or_write!(
                self.runtime
                    .ensure_integrity_tombstones_loaded()
                    .map_err(|e| {
                        let (s, m) = map_runtime_error(&e);
                        json_error_code(s, "integrity_state_unavailable", m)
                    }),
                writer
            );
        }
        let lsn = self.runtime.cdc_current_lsn();
        let open_q = format!("INSERT INTO {target}");
        let lease = self.open_ndjson_stream_lease(config, lsn, &clock, ctx, &open_q, writer)?;
        let chunk_size = config.chunk_max_rows.max(1);
        let (mut acc, mut st) = (IngestAcc::new(lsn), StreamStatus::ok());
        let mut hasher = verify_mode.is_enabled().then(PrefixHasher::new);
        let mut expected_digest = None;
        for (idx, raw) in lines.enumerate() {
            if raw.is_empty() {
                continue;
            }
            if lease.snapshot_expired(clock.now_ms()) {
                st.expire();
                break;
            }
            if verify_mode.is_enabled() {
                if let Some(d) = parse_client_end_digest(raw) {
                    expected_digest = Some(d);
                    break;
                }
            }
            match parse_row_frame(raw, &columns) {
                Ok(vals) => {
                    if let Some(h) = hasher.as_mut() {
                        h.update(raw);
                    }
                    acc.pending.push(vals);
                }
                Err(msg) => {
                    st.fail("invalid_row", format!("line {}: {msg}", idx + 1));
                    break;
                }
            }
            if acc.pending.len() >= chunk_size
                && !acc.commit(&self.runtime, &target, &columns, verify_mode, &mut st)
            {
                break;
            }
        }
        if st.is_ok() {
            acc.commit(&self.runtime, &target, &columns, verify_mode, &mut st);
        }
        let (mut integrity_ok, mut integrity_failure) = (false, None);
        if st.is_ok() && verify_mode.is_enabled() {
            match (expected_digest.take(), hasher.take()) {
                (Some(expected), Some(h)) => {
                    let actual = h.finalize_hex();
                    if constant_time_str_eq(&expected, &actual) {
                        integrity_ok = true;
                    } else if let Err(err) = self.runtime.record_integrity_tombstones(&acc.ranges) {
                        st.fail("integrity_tombstone_persistence_failed", err.to_string());
                    } else {
                        st.close = CloseReason::IntegrityFailed;
                        integrity_failure = Some((expected, actual));
                    }
                }
                _ => st.fail(
                    "integrity_missing_digest",
                    "verify=sha256 requested but no terminal digest frame was sent",
                ),
            }
        }
        drop(execution_permit.take());
        let mut sink = NdjsonSink::new(&config, &clock, writer);
        if let Some((code, msg)) = st.err.as_ref() {
            sink.frame(
                "error",
                crate::json!({
                    "code": code.clone(),
                    "message": SerializedJsonField::tainted(msg),
                    "chunk_seq": acc.chunk_seq as f64,
                    "recoverable_rid": acc.committed_rid as f64,
                }),
            )?;
        } else if let Some((expected, actual)) = integrity_failure.as_ref() {
            let dec = |n: u64| JsonValue::Decimal(n.to_string());
            let ranges: Vec<_> = acc
                .ranges
                .iter()
                .map(|r| JsonValue::Array(vec![dec(r.lo), dec(r.hi)]))
                .collect();
            let single = if ranges.len() == 1 {
                ranges[0].clone()
            } else {
                JsonValue::Null
            };
            sink.frame(
                "error",
                crate::json!({
                    "code": "integrity_failed",
                    "expected": expected.clone(),
                    "actual": actual.clone(),
                    "tombstoned_rid_range": single,
                    "tombstoned_rid_ranges": JsonValue::Array(ranges),
                }),
            )?;
        } else {
            let mut payload = crate::json_map!({
                "row_count": acc.row_count as f64,
                "committed_rid": acc.committed_rid as f64,
                "chunk_count": acc.chunk_seq as f64,
                "lease_handle": lease.lease_handle.clone(),
                "snapshot_lsn": lease.snapshot_lsn as f64,
            });
            if integrity_ok {
                payload.insert("integrity".into(), JsonValue::String("ok".into()));
            }
            sink.frame("end", JsonValue::Object(payload))?;
        }
        sink.finish_and_audit(
            &self.runtime,
            &lease,
            ctx.principal,
            st.close,
            acc.row_count,
            false,
        )
    }
    pub(crate) fn handle_query_sse_stream<W: std::io::Write>(
        &self,
        body: Vec<u8>,
        execution_permit: Option<ExecutionPermit>,
        writer: &mut W,
    ) -> io::Result<()> {
        let _budget = or_write!(self.acquire_query_budget(), writer);
        let ParsedQueryRequest { query, params, .. } = match extract_query_request(&body) {
            Ok(req) => req,
            Err(resp) => return write_sse_http_response(&resp, writer),
        };
        if params.is_some() {
            return write_sse_http_response(&self.handle_query(body), writer);
        }
        let ask = match reddb_rql::modes::parse_multi(&query) {
            Ok(reddb_rql::ast::QueryExpr::Ask(ask)) if ask.stream => ask,
            Ok(_) => {
                return write_sse_http_response(
                    &json_error(400, "query is not ASK ... STREAM"),
                    writer,
                )
            }
            Err(err) => return write_sse_http_response(&json_error(400, err.to_string()), writer),
        };
        write_sse_response_header(200, writer)?;
        let emitted = std::cell::Cell::new(0_usize);
        let mut emit = |frame: Frame| -> RedDBResult<()> {
            if matches!(frame, Frame::AnswerToken { .. }) {
                emitted.set(emitted.get().saturating_add(1));
            }
            let encoded = sse_frame_encoder::encode(&frame);
            crate::runtime::query_budget::charge_output(encoded.len())?;
            writer
                .write_all(encoded.as_bytes())
                .and_then(|_| writer.flush())
                .map_err(RedDBError::query)
        };
        match self
            .runtime
            .execute_ask_streaming_frames(&query, &ask, &mut emit)
        {
            Ok(result) => {
                if emitted.get() == 0 {
                    if let Some(row) = result.result.records.first() {
                        for text in ask_tokens(row) {
                            emit(Frame::AnswerToken { text }).map_err(reddb_error_to_io)?;
                        }
                    }
                }
                let frame = ask_sse_validation_frame(&result).unwrap_or_else(|| Frame::Error {
                    code: 500,
                    message: "ASK STREAM result missing ASK row".into(),
                });
                emit(frame).map_err(reddb_error_to_io)?;
            }
            Err(err) => {
                let (code, message) = ask_error_code_and_message(&err);
                emit(Frame::Error { code, message }).map_err(reddb_error_to_io)?;
            }
        }
        drop(execution_permit);
        Ok(())
    }
    pub(crate) fn handle_query_select_stream<W: std::io::Write>(
        &self,
        body: Vec<u8>,
        principal: &str,
        tenant: &str,
        mut execution_permit: Option<ExecutionPermit>,
        writer: &mut W,
    ) -> io::Result<()> {
        let _budget = or_write!(self.acquire_query_budget(), writer);
        let clock = SystemClock;
        let config = or_write!(self.load_stream_config(), writer);
        let (query, et, caps, lsn, token, exp) = if let Some(tok) = parse_cursor_token(&body) {
            let r = or_write!(
                self.cursor_registry
                    .resolve(&tok, tenant, principal, clock.now_ms())
                    .map_err(|rej| cursor_reject_response(&rej)),
                writer
            );
            (
                r.query,
                r.entity_types,
                r.capabilities,
                r.snapshot_lsn,
                tok,
                r.expires_at_ms,
            )
        } else {
            let ParsedQueryRequest {
                query,
                entity_types,
                capabilities,
                ..
            } = or_write!(extract_query_request(&body), writer);
            let (lsn, opened, ttl) = (
                self.runtime.cdc_current_lsn(),
                clock.now_ms(),
                config.snapshot_ttl_ms,
            );
            let tok = self.cursor_registry.register(
                lsn,
                tenant,
                principal,
                &query,
                entity_types.clone(),
                capabilities.clone(),
                opened,
                ttl,
            );
            (
                query,
                entity_types,
                capabilities,
                lsn,
                tok,
                opened.saturating_add(ttl),
            )
        };
        let expr = or_write!(
            reddb_rql::modes::parse_multi(&query).map_err(|e| json_error_code(
                400,
                "query_error",
                e.to_string()
            )),
            writer
        );
        if let Err((kind, hint)) = classify_stream_read_only(&expr) {
            let msg = format!("/query/stream accepts only read-only SELECT queries; '{kind}' statements are not supported on this transport — use {hint}");
            let resp = with_statement_kind(
                json_error_code(400, "stream_unsupported_statement", msg),
                kind,
            );
            return write_response(resp, writer);
        }
        let result = or_write!(
            ExecutionPermit::with_scan_caller(execution_permit.as_mut(), || {
                self.runtime.execute(ExecuteQueryInput { query })
            })
            .map_err(|err| match &err {
                RedDBError::Validation {
                    message,
                    validation,
                } => validation_error_response(message, validation),
                _ => {
                    let (status, msg) = map_runtime_error(&err);
                    json_error(status, msg)
                }
            }),
            writer
        );
        drop(execution_permit.take());
        let records = filter_query_records(&result.result.records, &et, &caps);
        let columns = &result.result.columns;
        let cancel = self.cursor_registry.cancel_token_for(&token);
        output_stream::write_chunked_response_header(writer, 200, "application/x-ndjson")?;
        let (mut row_count, mut cancelled_midstream) = (0_u64, false);
        let emit: io::Result<()> = (|| {
            let mut sink = NdjsonSink::new(&config, &clock, writer);
            sink.frame(
                "descriptor",
                stream_query_descriptor_json(&result.result, &records),
            )?;
            sink.frame(
                "cursor",
                crate::json!({
                    "token": token.clone(),
                    "snapshot_lsn": lsn as f64,
                    "ttl_ms": config.snapshot_ttl_ms as f64,
                    "expires_at_ms": exp as f64,
                    "resumable": true,
                }),
            )?;
            for rec in records.iter() {
                if cancel.as_ref().is_some_and(|c| c.is_cancelled()) {
                    cancelled_midstream = true;
                    break;
                }
                sink.frame("row", unified_record_json(rec, columns))?;
                row_count += 1;
            }
            if cancelled_midstream {
                sink.frame("cancelled", crate::json!({ "row_count": row_count as f64, "reason": CloseReason::Cancelled.as_str().to_string() }))?;
            } else {
                sink.frame("end", crate::json!({ "row_count": row_count as f64 }))?;
            }
            sink.finish()
        })();
        let disconnected = matches!(&emit, Err(e) if is_client_disconnect(e));
        if cancelled_midstream || disconnected {
            let _ = self.cursor_registry.cancel(&token, tenant, principal);
        }
        match emit {
            Ok(()) => output_stream::write_chunked_terminator(writer),
            Err(_) if disconnected => Ok(()),
            Err(err) => Err(err),
        }
    }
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
            Ok(_token) => json_response(200, crate::json!({ "ok": true, "status": "cancelled" })),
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

fn is_client_disconnect(err: &io::Error) -> bool {
    matches!(
        err.kind(),
        io::ErrorKind::BrokenPipe
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionAborted
    )
}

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

fn with_statement_kind(mut response: HttpResponse, kind: &str) -> HttpResponse {
    let Some(mut value) = std::str::from_utf8(&response.body)
        .ok()
        .and_then(|text| parse_json(text).ok())
        .map(JsonValue::from)
    else {
        return response;
    };
    if let JsonValue::Object(map) = &mut value {
        map.insert(
            "statement_kind".to_string(),
            JsonValue::String(kind.to_string()),
        );
    }
    response.body = value.to_string_compact().into_bytes().into();
    response
}

fn parse_trimmed_json(body: &[u8]) -> Option<JsonValue> {
    parse_json(std::str::from_utf8(body).ok()?.trim())
        .ok()
        .map(JsonValue::from)
}

#[derive(Debug, Clone)]
pub(crate) struct ResumeParams {
    pub snapshot_lsn: u64,
    pub resume_after_rid: u64,
    pub prefix_hash: String,
}

pub(crate) fn parse_resume_params(body: &[u8]) -> Option<ResumeParams> {
    let json = parse_trimmed_json(body)?;
    let r = json.get("resume")?;
    Some(ResumeParams {
        snapshot_lsn: r.get("snapshot_lsn")?.as_u64()?,
        resume_after_rid: r.get("resume_after_rid")?.as_u64()?,
        prefix_hash: r.get("prefix_hash")?.as_str()?.to_string(),
    })
}

pub(crate) fn parse_cursor_token(body: &[u8]) -> Option<String> {
    let token = parse_trimmed_json(body)?
        .get("cursor")?
        .as_str()?
        .trim()
        .to_string();
    (!token.is_empty()).then_some(token)
}

fn cursor_reject_response(reject: &CursorReject) -> HttpResponse {
    match reject {
        CursorReject::NotFound => {
            json_error_code(404, "cursor_not_found", "no live cursor for this token")
        }
        CursorReject::Expired => json_error_code(
            410,
            "cursor_expired",
            "cursor TTL has elapsed; open a new stream to obtain a fresh cursor",
        ),
        CursorReject::Cancelled => json_error_code(
            409,
            "cursor_cancelled",
            "cursor was cancelled and cannot be resumed; open a new stream",
        ),
    }
}

pub(crate) fn record_rid(record: &UnifiedRecord) -> Option<u64> {
    match record.get("rid")? {
        Value::Integer(v) if *v >= 0 => Some(*v as u64),
        Value::UnsignedInteger(v) => Some(*v),
        _ => None,
    }
}

pub(crate) fn constant_time_str_eq(a: &str, b: &str) -> bool {
    crate::crypto::constant_time_eq(a.as_bytes(), b.as_bytes())
}

pub(crate) fn ndjson_error_code(err: &RedDBError) -> &'static str {
    use RedDBError::*;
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

pub(crate) fn ndjson_split(body: &[u8]) -> impl Iterator<Item = &[u8]> {
    body.split(|b| *b == b'\n')
        .map(|line| line.strip_suffix(b"\r").unwrap_or(line))
}

pub(crate) fn parse_open_frame(line: &[u8]) -> Result<(String, Vec<String>), String> {
    let val: JsonValue =
        crate::json::from_slice(line).map_err(|e| format!("open frame is not JSON: {e}"))?;
    let open = val.get("open").ok_or("open frame missing 'open' field")?;
    let target = open
        .get("target")
        .and_then(JsonValue::as_str)
        .ok_or("open.target missing or not a string")?
        .to_string();
    crate::bail_if!(
        !is_safe_sql_identifier(&target),
        format!("open.target is not a safe identifier: {target}")
    );
    let cols = open
        .get("columns")
        .and_then(JsonValue::as_array)
        .ok_or("open.columns missing or not an array")?;
    crate::bail_if!(
        cols.is_empty(),
        "open.columns must be a non-empty array".to_string()
    );
    let mut columns = Vec::with_capacity(cols.len());
    for c in cols {
        let name = c.as_str().ok_or("open.columns entry is not a string")?;
        crate::bail_if!(
            !is_safe_sql_identifier(name),
            format!("column name is not a safe identifier: {name}")
        );
        columns.push(name.to_string());
    }
    Ok((target, columns))
}

pub(crate) fn parse_open_verify(line: &[u8], default: VerifyMode) -> VerifyMode {
    crate::json::from_slice::<JsonValue>(line)
        .ok()
        .and_then(|v| {
            v.get("open")?
                .get("verify")?
                .as_str()
                .map(VerifyMode::parse)
        })
        .unwrap_or(default)
}

pub(crate) fn parse_client_end_digest(line: &[u8]) -> Option<String> {
    let v: JsonValue = crate::json::from_slice(line).ok()?;
    v.get("end")?.get("sha256")?.as_str().map(str::to_string)
}

fn retain_integrity_rid(ranges: &mut Vec<TombstoneRange>, table: &str, rid: u64) {
    if let Some(last) = ranges.last_mut() {
        if last.table == table && last.hi.checked_add(1) == Some(rid) {
            last.hi = rid;
            return;
        }
    }
    ranges.push(TombstoneRange::new(table, rid, rid));
}

pub(crate) fn parse_row_frame(line: &[u8], columns: &[String]) -> Result<Vec<JsonValue>, String> {
    let value: JsonValue =
        crate::json::from_slice(line).map_err(|err| format!("row is not JSON: {err}"))?;
    let obj = value
        .get("row")
        .ok_or("row frame missing 'row' field")?
        .as_object()
        .ok_or("row.row must be an object")?;
    Ok(columns
        .iter()
        .map(|col| obj.get(col).cloned().unwrap_or(JsonValue::Null))
        .collect())
}

pub(crate) use reddb_wire::redwire::stream::is_safe_sql_identifier;

pub(crate) fn render_sql_literal(value: &JsonValue) -> String {
    match value {
        JsonValue::Null => "NULL".to_string(),
        JsonValue::Bool(true) => "TRUE".to_string(),
        JsonValue::Bool(false) => "FALSE".to_string(),
        JsonValue::Integer(n) => n.to_string(),
        JsonValue::Number(n) if n.is_finite() => {
            if n.fract() == 0.0 && n.abs() < 1e18 {
                format!("{}", *n as i64)
            } else {
                format!("{n}")
            }
        }
        JsonValue::Number(_) => "NULL".to_string(),
        JsonValue::String(s) => sql_quote(s),
        other => sql_quote(&other.to_string_compact()),
    }
}

fn sql_quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

pub(crate) fn build_insert_sql(
    table: &str,
    columns: &[String],
    rows: &[Vec<JsonValue>],
) -> Result<String, String> {
    crate::bail_if!(
        rows.is_empty(),
        "cannot build INSERT for an empty chunk".to_string()
    );
    let mut sql = format!("INSERT INTO {table} ({}) VALUES ", columns.join(", "));
    for (ri, row) in rows.iter().enumerate() {
        crate::bail_if!(
            row.len() != columns.len(),
            format!(
                "row {ri} has {} values, expected {}",
                row.len(),
                columns.len()
            )
        );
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

pub(crate) fn query_hash_prefix(query: &str) -> String {
    crate::utils::to_hex_prefix(&crate::crypto::sha256(query.as_bytes()), 8)
}

pub(crate) fn maybe_audit_token_expired_during_lease(
    runtime: &RedDBRuntime,
    ctx: &crate::server::routing::StreamAuditCtx,
    lease: &StreamLease,
    now_ms: u64,
) -> bool {
    let Some(exp_ms) = ctx.token.and_then(output_stream::parse_jwt_exp_ms) else {
        return false;
    };
    let deadline = lease
        .opened_at_ms
        .saturating_add(lease.config.snapshot_ttl_ms);
    if exp_ms <= now_ms || exp_ms < deadline {
        output_stream::audit_token_expired_during_lease(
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

fn has_ask_and_stream_tokens(bytes: &[u8]) -> bool {
    bytes.len() >= 10
        && bytes.windows(3).any(|w| w.eq_ignore_ascii_case(b"ask"))
        && bytes.windows(6).any(|w| w.eq_ignore_ascii_case(b"stream"))
}

pub(crate) fn is_stream_ask_query_body(body: &[u8]) -> bool {
    has_ask_and_stream_tokens(body)
        && extract_query_request(body).is_ok_and(|req| is_stream_ask_query(&req.query))
}

fn is_stream_ask_query(query: &str) -> bool {
    has_ask_and_stream_tokens(query.as_bytes())
        && matches!(
            reddb_rql::modes::parse_multi(query),
            Ok(reddb_rql::ast::QueryExpr::Ask(ask)) if ask.stream
        )
}

fn write_sse_http_response<W: Write>(response: &HttpResponse, writer: &mut W) -> io::Result<()> {
    if response.content_type != "text/event-stream" {
        response.write_to(writer)?;
        return writer.flush();
    }
    write!(
        writer,
        "HTTP/1.1 {} {}\r\nContent-Type: {}\r\nCache-Control: no-cache\r\nConnection: close\r\n",
        response.status,
        status_text(response.status),
        response.content_type
    )?;
    for (name, value) in &response.extra_headers {
        writer.write_all(name.as_bytes())?;
        writer.write_all(b": ")?;
        writer.write_all(value.as_bytes())?;
        writer.write_all(b"\r\n")?;
    }
    writer.write_all(b"\r\n")?;
    flush_sse_frames(&response.body, writer)
}

fn write_sse_response_header<W: Write>(status: u16, writer: &mut W) -> io::Result<()> {
    write!(
        writer,
        "HTTP/1.1 {} {}\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\nConnection: close\r\n\r\n",
        status,
        status_text(status),
    )?;
    writer.flush()
}

fn flush_sse_frames<W: Write>(body: &[u8], writer: &mut W) -> io::Result<()> {
    let mut start = 0;
    while let Some(offset) = body[start..].windows(2).position(|w| w == b"\n\n") {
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

fn sse_response(status: u16, body: String) -> HttpResponse {
    HttpResponse {
        status,
        body: body.into_bytes().into(),
        content_type: "text/event-stream",
        extra_headers: Vec::new(),
    }
}

fn ask_error_code_and_message(err: &RedDBError) -> (u16, String) {
    match err {
        RedDBError::Validation { message, .. } => (422, message.clone()),
        _ => map_runtime_error(err),
    }
}

fn ask_sse_response(result: &RuntimeQueryResult) -> HttpResponse {
    match ask_sse_body(result) {
        Some(body) => sse_response(200, body),
        None => sse_response(
            500,
            sse_frame_encoder::encode(&Frame::Error {
                code: 500,
                message: "ASK STREAM result missing ASK row".into(),
            }),
        ),
    }
}

fn ask_sse_error_response(err: &RedDBError) -> HttpResponse {
    let (code, message) = ask_error_code_and_message(err);
    sse_response(
        200,
        sse_frame_encoder::encode(&Frame::Error { code, message }),
    )
}

fn ask_validation_frame_from_row(row: &UnifiedRecord) -> Frame {
    let val = schema_json_field(row, "validation").unwrap_or(JsonValue::Object(Map::new()));
    let warnings = val
        .get("warnings")
        .and_then(JsonValue::as_array)
        .unwrap_or(&[])
        .iter()
        .filter_map(|w| {
            Some(ValidationWarning {
                kind: w.get("kind")?.as_str()?.to_string(),
                detail: w
                    .get("detail")
                    .and_then(JsonValue::as_str)
                    .unwrap_or("")
                    .to_string(),
            })
        })
        .collect();
    Frame::Validation {
        ok: val.get("ok").and_then(JsonValue::as_bool).unwrap_or(true),
        warnings,
        audit: AuditSummary {
            provider: schema_text_field(row, "provider").unwrap_or_default(),
            model: schema_text_field(row, "model").unwrap_or_default(),
            prompt_tokens: schema_u32_field(row, "prompt_tokens").unwrap_or(0),
            completion_tokens: schema_u32_field(row, "completion_tokens").unwrap_or(0),
            cache_hit: schema_bool_field(row, "cache_hit").unwrap_or(false),
        },
    }
}

fn ask_sse_body(result: &RuntimeQueryResult) -> Option<String> {
    if result.statement != "ask" {
        return None;
    }
    let row = result.result.records.first()?;
    let sources_json = schema_json_field(row, "sources_flat").unwrap_or(JsonValue::Array(vec![]));
    let sources_flat = sources_json
        .as_array()
        .unwrap_or(&[])
        .iter()
        .filter_map(|s| {
            let urn = s.get("urn")?.as_str()?.to_string();
            let payload = s
                .get("payload")
                .and_then(JsonValue::as_str)
                .map(ToString::to_string)
                .unwrap_or_else(|| s.to_string_compact());
            Some(SourceRow { urn, payload })
        })
        .collect();
    let mut body = sse_frame_encoder::encode(&Frame::Sources { sources_flat });
    for text in ask_tokens(row) {
        body.push_str(&sse_frame_encoder::encode(&Frame::AnswerToken { text }));
    }
    body.push_str(&sse_frame_encoder::encode(&ask_validation_frame_from_row(
        row,
    )));
    Some(body)
}

fn ask_sse_validation_frame(result: &RuntimeQueryResult) -> Option<Frame> {
    (result.statement == "ask")
        .then(|| result.result.records.first())
        .flatten()
        .map(ask_validation_frame_from_row)
}

fn reddb_error_to_io(err: RedDBError) -> io::Error {
    io::Error::other(err.to_string())
}

fn ask_tokens(row: &UnifiedRecord) -> Vec<String> {
    let tokens: Vec<String> = schema_json_field(row, "answer_tokens")
        .and_then(|v| {
            Some(
                v.as_array()?
                    .iter()
                    .filter_map(|t| t.as_str().map(ToString::to_string))
                    .collect(),
            )
        })
        .unwrap_or_default();
    if tokens.is_empty() {
        vec![schema_text_field(row, "answer").unwrap_or_default()]
    } else {
        tokens
    }
}

fn schema_field<'a>(record: &'a UnifiedRecord, name: &str) -> Option<&'a Value> {
    record
        .iter_fields()
        .find_map(|(k, v)| (k.as_ref() == name).then_some(v))
}

fn schema_text_field(record: &UnifiedRecord, name: &str) -> Option<String> {
    match schema_field(record, name)? {
        Value::Text(s) => Some(s.to_string()),
        Value::Email(s) | Value::Url(s) | Value::NodeRef(s) | Value::EdgeRef(s) => Some(s.clone()),
        other => Some(format!("{other}")),
    }
}

fn schema_u32_field(record: &UnifiedRecord, name: &str) -> Option<u32> {
    match schema_field(record, name)? {
        Value::Integer(n)
        | Value::BigInt(n)
        | Value::TimestampMs(n)
        | Value::Timestamp(n)
        | Value::Duration(n)
        | Value::Decimal(n) => (*n >= 0).then_some((*n).min(u32::MAX as i64) as u32),
        Value::UnsignedInteger(n) => Some((*n).min(u32::MAX as u64) as u32),
        Value::Float(n) => (*n >= 0.0).then_some((*n).min(u32::MAX as f64) as u32),
        _ => None,
    }
}

fn schema_bool_field(record: &UnifiedRecord, name: &str) -> Option<bool> {
    match schema_field(record, name)? {
        Value::Boolean(value) => Some(*value),
        _ => None,
    }
}

fn schema_json_field(record: &UnifiedRecord, name: &str) -> Option<JsonValue> {
    match schema_field(record, name)? {
        Value::Json(bytes) => crate::document_body::decode_container_to_json(bytes)
            .or_else(|| crate::json::from_slice(bytes).ok()),
        Value::Text(text) => crate::json::from_str(text).ok(),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{Shutdown, SocketAddr};
    use std::sync::atomic::AtomicBool;
    use std::sync::Mutex;
    use std::thread::JoinHandle;
    static ASK_ENV_LOCK: Mutex<()> = Mutex::new(());
    const VERIFIED_INGEST: &[u8] = b"{\"open\":{\"target\":\"cold_ingest\",\"columns\":[\"value\"],\"verify\":\"sha256\"}}\n{\"row\":{\"value\":1}}\n{\"end\":{\"sha256\":\"incorrect\"}}\n";
    fn make_server() -> RedDBServer {
        RedDBServer::new(RedDBRuntime::mem())
    }
    fn run_sqls(s: &RedDBServer, qs: &[&str]) {
        for q in qs {
            assert_ok(post_sql(s, q));
        }
    }
    fn assert_ask_guard(s: &RedDBServer, cfg: &str, status: u16, limit: &str) {
        s.runtime.exec(&format!("SET CONFIG ask.{cfg}"));
        let r = post_sql(s, "ASK 'why did login fail?'");
        assert_eq!(r.status, status, "{}", body_str(&r));
        assert!(body_str(&r).contains(limit));
    }
    fn write_http(s: &mut TcpStream, status: &str, ct: &str, body: &str) {
        let resp = format!("HTTP/1.1 {status}\r\ncontent-type: {ct}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len());
        s.write_all(resp.as_bytes()).expect("");
    }
    fn body_str(resp: &HttpResponse) -> String {
        String::from_utf8_lossy(&resp.body).to_string()
    }
    fn post_raw(server: &RedDBServer, body: &str) -> HttpResponse {
        server.handle_query(body.as_bytes().to_vec())
    }
    fn post_sql(server: &RedDBServer, sql: &str) -> HttpResponse {
        server.handle_query(
            crate::json!({ "query": sql })
                .to_string_compact()
                .into_bytes(),
        )
    }
    fn assert_ok(resp: HttpResponse) -> String {
        let text = body_str(&resp);
        assert_eq!(resp.status, 200, "{text}");
        text
    }
    fn assert_has(text: &str, pipes: &str) {
        for n in pipes.split('|') {
            assert!(text.contains(n), "missing {n}");
        }
    }
    fn has_col(rt: &RedDBRuntime, name: &str) -> bool {
        rt.db().store().get_collection(name).is_some()
    }
    fn col_count(rt: &RedDBRuntime, name: &str) -> usize {
        rt.db().store().get_collection(name).expect("").count()
    }
    fn raw_post(server: RedDBServer, body: &[u8]) -> String {
        let (mut client, handle) = start_raw_post(server, body);
        let mut resp = String::new();
        client.read_to_string(&mut resp).expect("");
        handle.join().expect("");
        resp
    }
    fn post_route(
        server: &RedDBServer,
        path: &str,
        extra: &[(&str, &str)],
        q: &[(&str, &str)],
        body: &[u8],
    ) -> HttpResponse {
        let mut headers = BTreeMap::from([("content-type".into(), "application/json".into())]);
        headers.extend(extra.iter().map(|(k, v)| ((*k).into(), (*v).into())));
        let query = q.iter().map(|(k, v)| ((*k).into(), (*v).into())).collect();
        server.route(HttpRequest {
            method: "POST".into(),
            path: path.into(),
            query,
            headers,
            body: body.to_vec(),
        })
    }
    fn fixture_audit() -> crate::server::routing::StreamAuditCtx<'static> {
        crate::server::routing::StreamAuditCtx {
            principal: "fixture",
            token: None,
        }
    }
    fn run_ndjson_ingest(server: &RedDBServer, body: &[u8]) -> String {
        let mut out = Vec::new();
        server
            .handle_query_ndjson_input_stream(body.to_vec(), &fixture_audit(), None, &mut out)
            .expect("");
        String::from_utf8(out).expect("")
    }
    fn start_raw_post(server: RedDBServer, body: &[u8]) -> (TcpStream, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("");
        let addr = listener.local_addr().expect("");
        let handle = thread::spawn(move || {
            let (stream, _) = listener.accept().expect("");
            server.handle_connection(stream).expect("");
        });
        let req = format!(
            "POST /query HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            std::str::from_utf8(body).expect("")
        );
        let mut client = TcpStream::connect(addr).expect("");
        client.write_all(req.as_bytes()).expect("");
        client.shutdown(Shutdown::Write).expect("");
        (client, handle)
    }
    fn ask_audit_rows(server: &RedDBServer) -> Vec<BTreeMap<String, JsonValue>> {
        let store = server.runtime.db().store();
        let mgr = store.get_collection("red.ask.audit").expect("");
        mgr.query_all(|e| e.data.as_row().is_some())
            .into_iter()
            .map(|e| {
                let row = e.data.as_row().expect("");
                row.iter_fields()
                    .map(|(k, v)| {
                        (
                            k.into(),
                            crate::presentation::entity_json::storage_value_to_json(v),
                        )
                    })
                    .collect()
            })
            .collect()
    }
    struct EnvGuardBag {
        saved: Vec<(&'static str, Option<String>)>,
        _lock: std::sync::MutexGuard<'static, ()>,
    }
    impl Drop for EnvGuardBag {
        fn drop(&mut self) {
            for (k, prev) in self.saved.drain(..).rev() {
                match prev {
                    Some(v) => std::env::set_var(k, v),
                    None => std::env::remove_var(k),
                }
            }
        }
    }
    fn env_server(
        vars: &[(&'static str, Option<String>)],
        planner: Option<bool>,
        no_retry: bool,
    ) -> (RedDBServer, EnvGuardBag) {
        let lock = ASK_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let saved = vars
            .iter()
            .map(|(k, v)| {
                let prev = std::env::var(k).ok();
                match v {
                    Some(val) => std::env::set_var(k, val),
                    None => std::env::remove_var(k),
                }
                (*k, prev)
            })
            .collect();
        let s = make_server();
        if let Some(p) = planner {
            s.runtime.exec(&format!("SET CONFIG ai.ask.planner = {p}"));
        }
        if no_retry {
            s.runtime
                .exec("SET CONFIG runtime.ai.transport_retry_max_attempts = 1");
        }
        (s, EnvGuardBag { saved, _lock: lock })
    }
    struct MockHttpStub {
        addr: SocketAddr,
        shutdown: Arc<AtomicBool>,
        requests: Arc<std::sync::atomic::AtomicUsize>,
        bodies: Arc<Mutex<Vec<String>>>,
        handle: Option<JoinHandle<()>>,
    }
    impl MockHttpStub {
        fn start(mut handler: impl FnMut(&mut TcpStream, usize) + Send + 'static) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").expect("");
            listener.set_nonblocking(true).expect("");
            let addr = listener.local_addr().expect("");
            let shutdown = Arc::new(AtomicBool::new(false));
            let requests = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let bodies = Arc::new(Mutex::new(Vec::new()));
            let (sd, rq, bs) = (
                Arc::clone(&shutdown),
                Arc::clone(&requests),
                Arc::clone(&bodies),
            );
            let handle = thread::spawn(move || {
                while !sd.load(Ordering::Relaxed) {
                    match listener.accept() {
                        Ok((mut stream, _)) => {
                            bs.lock()
                                .expect("")
                                .push(read_stub_request_text(&mut stream));
                            let idx = rq.fetch_add(1, Ordering::Relaxed);
                            handler(&mut stream, idx);
                        }
                        Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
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
                bodies,
                handle: Some(handle),
            }
        }
        fn slow(delay: Duration, completion_tokens: u64) -> Self {
            Self::start(move |s, _| {
                thread::sleep(delay);
                write_openai_json(s, "login failed [^1]", completion_tokens, false);
            })
        }
        fn sequence(outputs: &[&'static str], gate: Option<std::sync::mpsc::Receiver<()>>) -> Self {
            let outputs = outputs.to_vec();
            Self::start(move |s, idx| {
                if idx == 1 {
                    if let Some(g) = &gate {
                        g.recv_timeout(Duration::from_secs(10)).expect("");
                    }
                }
                let out = outputs
                    .get(idx)
                    .or_else(|| outputs.last())
                    .copied()
                    .unwrap_or("");
                write_openai_json(s, out, 3, true);
            })
        }
        fn streaming(chunks: &[&'static str], gate: Option<std::sync::mpsc::Receiver<()>>) -> Self {
            let chunks = chunks.to_vec();
            Self::start(move |s, _| write_openai_streaming_response(s, &chunks, gate.as_ref()))
        }
        fn status(status: u16, body: &'static str, output: Option<&'static str>) -> Self {
            Self::start(move |s, _| match output {
                Some(out) => write_openai_json(s, out, 3, true),
                None => write_http(s, &format!("{status} Test"), "text/plain", body),
            })
        }
        fn addr(&self) -> SocketAddr {
            self.addr
        }
        fn count(&self) -> usize {
            self.requests.load(Ordering::Relaxed)
        }
        fn request_body(&self, index: usize) -> String {
            self.bodies
                .lock()
                .expect("")
                .get(index)
                .cloned()
                .unwrap_or_default()
        }
    }
    impl Drop for MockHttpStub {
        fn drop(&mut self) {
            self.shutdown.store(true, Ordering::Relaxed);
            let _ = TcpStream::connect(self.addr);
            if let Some(handle) = self.handle.take() {
                let _ = handle.join();
            }
        }
    }
    struct AskTestEnv {
        server: RedDBServer,
        stub: MockHttpStub,
        _bag: EnvGuardBag,
    }
    impl AskTestEnv {
        fn init(stub: MockHttpStub, planner: Option<bool>) -> Self {
            let url = format!("http://{}", stub.addr());
            let (server, bag) = env_server(
                &[
                    ("REDDB_OPENAI_API_BASE", Some(url)),
                    ("REDDB_OPENAI_API_KEY", Some("sk-test".into())),
                ],
                planner,
                true,
            );
            Self {
                server,
                stub,
                _bag: bag,
            }
        }
        fn openai_raw(stub: MockHttpStub) -> Self {
            Self::init(stub, None)
        }
        fn openai(stub: MockHttpStub) -> Self {
            Self::init(stub, Some(false))
        }
        fn seq(outputs: &[&'static str]) -> Self {
            Self::openai(MockHttpStub::sequence(outputs, None))
        }
        fn stream(chunks: &[&'static str]) -> Self {
            Self::openai(MockHttpStub::streaming(chunks, None))
        }
        fn exec(&self, sql: &str) {
            self.server.runtime.exec(sql);
        }
        fn ask(&self, sql: &str) -> HttpResponse {
            post_sql(&self.server, sql)
        }
        fn ask_ok(&self, sql: &str) -> String {
            assert_ok(self.ask(sql))
        }
        fn count(&self) -> usize {
            self.stub.count()
        }
        fn audit_rows(&self) -> Vec<BTreeMap<String, JsonValue>> {
            ask_audit_rows(&self.server)
        }
    }
    struct FailoverEnv {
        server: RedDBServer,
        groq: MockHttpStub,
        openai: MockHttpStub,
        _bag: EnvGuardBag,
    }
    impl FailoverEnv {
        fn new(groq: MockHttpStub, openai: MockHttpStub) -> Self {
            let (g, o) = (
                format!("http://{}", groq.addr()),
                format!("http://{}", openai.addr()),
            );
            let (server, bag) = env_server(
                &[
                    ("REDDB_GROQ_API_BASE", Some(g)),
                    ("REDDB_OPENAI_API_BASE", Some(o)),
                    ("REDDB_GROQ_API_KEY", Some("sk-groq".into())),
                    ("REDDB_OPENAI_API_KEY", Some("sk-test".into())),
                ],
                Some(false),
                true,
            );
            Self {
                server,
                groq,
                openai,
                _bag: bag,
            }
        }
    }
    fn read_stub_request_text(stream: &mut TcpStream) -> String {
        stream.set_nonblocking(false).expect("");
        let _ = stream.set_read_timeout(Some(Duration::from_millis(100)));
        let (mut out, mut buf) = (Vec::new(), [0_u8; 4096]);
        while let Ok(n) = stream.read(&mut buf) {
            if n == 0 {
                break;
            }
            out.extend_from_slice(&buf[..n]);
            if out.len() > 256 * 1024 {
                break;
            }
        }
        String::from_utf8_lossy(&out).to_string()
    }
    fn write_openai_json(s: &mut TcpStream, output: &str, completion_tokens: u64, drain: bool) {
        let esc = output.replace('\\', "\\\\").replace('"', "\\\"");
        let body = format!(
            r#"{{"model":"test-model","choices":[{{"message":{{"content":"{esc}"}},"finish_reason":"stop"}}],"usage":{{"prompt_tokens":12,"completion_tokens":{completion_tokens},"total_tokens":{}}}}}"#,
            12 + completion_tokens
        );
        write_http(s, "200 OK", "application/json", &body);
        if drain {
            let _ = s.shutdown(Shutdown::Write);
            let _ = s.read(&mut [0u8; 1]);
        }
    }
    fn write_openai_streaming_response(
        s: &mut TcpStream,
        chunks: &[&str],
        gate: Option<&std::sync::mpsc::Receiver<()>>,
    ) {
        let frame = |c: &str| {
            let esc = c.replace('\\', "\\\\").replace('"', "\\\"");
            format!("data: {{\"model\":\"test-model\",\"choices\":[{{\"delta\":{{\"content\":\"{esc}\"}},\"finish_reason\":null}}]}}\n\n")
        };
        let tail = format!(
            "data: {{\"model\":\"test-model\",\"choices\":[{{\"delta\":{{}},\"finish_reason\":\"stop\"}}],\"usage\":{{\"prompt_tokens\":12,\"completion_tokens\":{},\"total_tokens\":{}}}}}\n\ndata: [DONE]\n\n",
            chunks.len(),
            12 + chunks.len()
        );
        if let Some(gate) = gate {
            s.write_all(
                b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\nconnection: close\r\n\r\n",
            )
            .expect("");
            for (i, c) in chunks.iter().enumerate() {
                s.write_all(frame(c).as_bytes())
                    .and_then(|_| s.flush())
                    .expect("");
                if i == 0 {
                    gate.recv_timeout(Duration::from_secs(15)).expect("");
                }
            }
            s.write_all(tail.as_bytes())
                .and_then(|_| s.flush())
                .expect("");
        } else {
            let mut body: String = chunks.iter().copied().map(frame).collect();
            body.push_str(&tail);
            write_http(s, "200 OK", "text/event-stream", &body);
        }
    }
    fn read_until_contains(stream: &mut TcpStream, out: &mut String, needle: &str) {
        let mut buf = [0_u8; 256];
        while !out.contains(needle) {
            let n = stream.read(&mut buf).expect("");
            assert!(n > 0);
            out.push_str(std::str::from_utf8(&buf[..n]).expect(""));
        }
    }
    fn cold_integrity_ingest_runtime(read_bytes_max: usize) -> (tempfile::TempDir, RedDBRuntime) {
        use crate::runtime::integrity_tombstone::TOMBSTONE_KEY;
        use reddb_engine::storage::collection_read::PagedCollection;
        use reddb_engine::storage::metadata_codec::serialize_entity_record;
        let dir = tempfile::tempdir().expect("");
        let profile = crate::storage::StorageDeployPreset::PrimaryReplicaDev.selection();
        let opts = RedDBOptions::persistent(dir.path().join("ingest.rdb"))
            .with_memory_budget(128 * 1024 * 1024)
            .with_storage_profile(profile)
            .expect("");
        let rt = RedDBRuntime::with_options(opts).expect("");
        rt.exec("CREATE TABLE cold_ingest (value INT)");
        let store = rt.db().store();
        for (k, v) in [
            (TOMBSTONE_KEY, "[]"),
            ("stream.integrity.default_verify", "sha256"),
        ] {
            store
                .try_set_config_tree(k, &JsonValue::String(v.into()))
                .expect("");
        }
        store.persist().expect("");
        let mgr = store.get_collection("red.config").expect("");
        let data = Arc::new(crate::storage::engine::BTree::new(Arc::clone(
            store.pager().expect(""),
        )));
        let ver = store.format_version();
        mgr.try_for_each_entity(usize::MAX, |e| {
            let bytes = serialize_entity_record(e, None, ver);
            data.insert(&e.id.raw().to_be_bytes(), &bytes).expect("");
            true
        })
        .expect("");
        let root = data.root_page_id();
        mgr.install_backing(
            Arc::new(PagedCollection::new(data)),
            root,
            ver,
            read_bytes_max,
            mgr.count() as u64,
        );
        (dir, rt)
    }
    #[test]
    fn stream_read_budget_classifies_scoped_reads_and_excludes_mutation_acks() {
        assert!(super::is_budgeted_stream_read("SELECT id FROM t"));
        assert!(super::is_budgeted_stream_read(
            "WITHIN TENANT 'acme' SELECT id FROM t"
        ));
        for sql in [
            "INSERT INTO t (id) VALUES (1)",
            "CREATE TABLE t (id INTEGER)",
            "not a query",
        ] {
            assert!(!super::is_budgeted_stream_read(sql));
        }
    }
    #[test]
    fn cold_integrity_unavailable_refuses_verified_ingest_before_commit() {
        let (_dir, rt) = cold_integrity_ingest_runtime(1);
        let resp = run_ndjson_ingest(&RedDBServer::new(rt.clone()), VERIFIED_INGEST);
        assert!(resp.contains("stream_config_unavailable") && !resp.starts_with("HTTP/1.1 200"));
        assert_eq!(col_count(&rt, "cold_ingest"), 0);
    }
    #[test]
    fn cold_integrity_failed_digest_quarantines_committed_rows_and_persists_ranges() {
        let (_dir, rt) = cold_integrity_ingest_runtime(128 * 1024);
        let resp = run_ndjson_ingest(&RedDBServer::new(rt.clone()), VERIFIED_INGEST);
        assert!(resp.starts_with("HTTP/1.1 200") && resp.contains("integrity_failed"));
        assert!(!resp.contains("integrity_tombstone_persistence_failed"));
        assert_eq!(col_count(&rt, "cold_ingest"), 1);
        assert!(rt.rows("SELECT * FROM cold_ingest").is_empty());
        let persisted =
            crate::runtime::integrity_tombstone::load_ranges(&rt.db().store()).expect("");
        assert_eq!(persisted.len(), 1);
        assert_eq!(persisted[0].table, "cold_ingest");
        assert_eq!(persisted[0].lo, persisted[0].hi);
    }
    #[test]
    fn cold_integrity_quarantine_does_not_hide_interleaved_rows() {
        struct InterleavedWriter {
            rt: RedDBRuntime,
            resp: Vec<u8>,
            inserted: bool,
        }
        impl Write for InterleavedWriter {
            fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
                if !self.inserted {
                    self.inserted = true;
                    self.rt.exec("INSERT INTO cold_ingest (value) VALUES (99)");
                }
                self.resp.extend_from_slice(bytes);
                Ok(bytes.len())
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        let (_dir, rt) = cold_integrity_ingest_runtime(128 * 1024);
        let server = RedDBServer::new(rt.clone());
        let mut w = InterleavedWriter {
            rt: rt.clone(),
            resp: Vec::new(),
            inserted: false,
        };
        server
            .handle_query_ndjson_input_stream(
                VERIFIED_INGEST.to_vec(),
                &fixture_audit(),
                None,
                &mut w,
            )
            .expect("");
        assert!(String::from_utf8(w.resp)
            .expect("")
            .contains("integrity_failed"));
        rt.invalidate_result_cache();
        let vis = rt.exec("SELECT * FROM cold_ingest");
        assert_eq!(vis.result.records.len(), 1);
        assert_eq!(
            vis.result.records[0].get("value"),
            Some(&Value::Integer(99))
        );
    }
    #[test]
    fn cold_integrity_exact_large_ids_survive_the_terminal_envelope() {
        let (_dir, rt) = cold_integrity_ingest_runtime(128 * 1024);
        let store = rt.db().store();
        let high = 1_u64 << 60;
        store.register_entity_id(EntityId::new(high));
        let resp = run_ndjson_ingest(&RedDBServer::new(rt), VERIFIED_INGEST);
        let ranges = crate::runtime::integrity_tombstone::load_ranges(&store).expect("");
        assert_eq!(ranges.len(), 1);
        let r = &ranges[0];
        assert!(r.lo > high && r.lo < high + 128);
        assert!(resp.contains(&format!("\"tombstoned_rid_range\":[{},{}]", r.lo, r.hi)));
    }
    #[test]
    fn cold_stream_config_http_ingest_honors_persisted_verification_default() {
        let (_dir, rt) = cold_integrity_ingest_runtime(128 * 1024);
        let body = String::from_utf8(VERIFIED_INGEST.to_vec())
            .expect("")
            .replace(",\"verify\":\"sha256\"", "");
        let resp = run_ndjson_ingest(&RedDBServer::new(rt.clone()), body.as_bytes());
        assert!(resp.contains("integrity_failed"));
        assert_eq!(col_count(&rt, "cold_ingest"), 1);
        assert!(rt.rows("SELECT * FROM cold_ingest").is_empty());
    }
    #[test]
    fn http_query_unique_rejections_preserve_client_error_and_batch_atomicity() {
        for method in ["HASH", "BTREE"] {
            let server = make_server();
            for q in [
                "CREATE TABLE unique_http (id INTEGER, payload TEXT)".to_string(),
                format!("CREATE UNIQUE INDEX unique_http_id ON unique_http (id) USING {method}"),
                "INSERT INTO unique_http (id, payload) VALUES (1, 'original')".to_string(),
            ] {
                assert_ok(post_sql(&server, &q));
            }
            for body in [
                r#"{"query":"INSERT INTO unique_http (id,payload) VALUES (1,'duplicate')"}"#,
                r#"{"query":"INSERT INTO unique_http (id,payload) VALUES ($1,$2)","params":[1,"duplicate"]}"#,
                r#"{"query":"INSERT INTO unique_http (id,payload) VALUES (2,'new'),(1,'duplicate')"}"#,
                r#"{"query":"INSERT INTO unique_http (id,payload) VALUES ($1,$2),($3,$4)","params":[2,"new",2,"duplicate"]}"#,
            ] {
                let r = post_raw(&server, body);
                assert_eq!(r.status, 400, "{method}: {}", body_str(&r));
                assert!(body_str(&r).contains("duplicate key violates unique index"));
                let rows = server.runtime.rows("SELECT id, payload FROM unique_http");
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0].get("id"), Some(&Value::Integer(1)));
                assert_eq!(rows[0].get("payload"), Some(&Value::text("original")));
            }
            assert_ok(post_raw(
                &server,
                r#"{"query":"INSERT INTO unique_http (id,payload) VALUES (2,'retry')"}"#,
            ));
        }
    }
    #[test]
    fn http_query_prevalidated_unique_rejection_preserves_native_error() {
        use crate::application::ports::RuntimeEntityPort;
        use crate::application::CreateRowsBatchInput;
        let server = make_server();
        for q in [
            "CREATE TABLE unique_prevalidated (id INTEGER)",
            "CREATE UNIQUE INDEX unique_prevalidated_id ON unique_prevalidated (id) USING BTREE",
            "INSERT INTO unique_prevalidated (id) VALUES (1)",
        ] {
            server.runtime.exec(q);
        }
        let err = server
            .runtime
            .create_rows_batch_prevalidated_with_outputs(CreateRowsBatchInput {
                collection: "unique_prevalidated".into(),
                rows: vec![CreateRowInput {
                    collection: "unique_prevalidated".into(),
                    fields: vec![("id".into(), Value::Integer(1))],
                    ..Default::default()
                }],
                suppress_events: false,
            })
            .err()
            .expect("");
        assert!(matches!(err, RedDBError::Query(_)));
        assert_eq!(map_runtime_error(&err).0, 400);
    }
    #[test]
    fn http_query_buffers_share_the_budget_until_the_last_transport_owner_drops() {
        assert_http_query_buffer_ownership(1024 * 1024, false);
    }
    #[test]
    fn http_query_buffers_compete_with_storage_growth_and_release_it_for_retry() {
        assert_http_query_buffer_ownership(2 * 1024 * 1024, true);
    }
    fn assert_http_query_buffer_ownership(budget: u64, check_writes: bool) {
        let rt = RedDBRuntime::with_options(RedDBOptions::in_memory().with_memory_budget(budget))
            .expect("");
        rt.exec("CREATE TABLE response_buffers (payload TEXT)");
        let payload = "x".repeat(64 * 1024);
        let insert = "INSERT INTO response_buffers (payload) VALUES ($1)";
        rt.exec_params(insert, &[Value::text(payload.clone())]);
        let servers = [RedDBServer::new(rt.clone()), RedDBServer::new(rt.clone())];
        let req = r#"{"query":"SELECT payload FROM response_buffers"}"#;
        assert_eq!(post_raw(&servers[0], req).status, 200);
        let (mut resps, mut refused) = (Vec::new(), false);
        for i in 0..32 {
            let r = post_raw(&servers[i % 2], req);
            if r.status != 200 {
                assert_eq!(r.status, 507, "{}", body_str(&r));
                assert!(body_str(&r).contains("memory_limit_exceeded"));
                refused = true;
                break;
            }
            resps.push(r);
        }
        assert!(refused && !resps.is_empty());
        rt.refresh_memory_accounting();
        assert!(rt.memory_accounting().total_used_bytes() <= budget);
        let copies: Vec<_> = resps.iter().map(|r| r.body.clone()).collect();
        for (r, copy) in resps.iter().zip(&copies) {
            assert_eq!(r.body.as_ptr(), copy.as_ptr());
        }
        let outgoing: Vec<_> = resps
            .into_iter()
            .map(super::super::axum_edge::buffered_response_to_axum)
            .collect();
        assert_eq!(post_raw(&servers[0], req).status, 507);
        let competing = Value::text("y".repeat(256 * 1024));
        if check_writes {
            let err = rt
                .execute_query_with_params(insert, std::slice::from_ref(&competing))
                .expect_err("retained responses and writes compete for the same budget");
            assert!(err.to_string().contains("over budget"));
        }
        drop(copies);
        assert_eq!(post_raw(&servers[0], req).status, 507);
        assert_eq!(post_sql(&servers[1], "SELECT 1 AS healthy").status, 200);
        drop(outgoing);
        let retried = post_raw(&servers[0], req);
        assert_eq!(retried.status, 200);
        assert!(body_str(&retried).contains(&payload));
        let count_q = "SELECT COUNT(*) AS n FROM response_buffers";
        assert_eq!(rt.rows(count_q)[0].get("n"), Some(&Value::Integer(1)));
        drop(retried);
        if check_writes {
            rt.exec_params(insert, &[competing]);
            assert_eq!(rt.rows(count_q)[0].get("n"), Some(&Value::Integer(2)));
        }
    }
    #[test]
    fn http_query_params_select_round_trip() {
        let s = make_server();
        run_sqls(
            &s,
            &[
                "CREATE TABLE p (id INTEGER, name TEXT)",
                "INSERT INTO p (id, name) VALUES (1, 'Alice')",
                "INSERT INTO p (id, name) VALUES (2, 'Bob')",
            ],
        );
        let q = r#"{"query": "SELECT id, name FROM p WHERE id = $1 AND name = $2", "params": [1, "Alice"]}"#;
        let text = assert_ok(post_raw(&s, q));
        assert!(text.contains("\"Alice\"") && !text.contains("\"Bob\""));
    }
    #[test]
    fn http_query_params_typed_json_values_round_trip() {
        let s = make_server();
        assert_ok(post_sql(&s, "CREATE TABLE value_params (ok BOOLEAN, score FLOAT, payload BLOB, body JSON, seen_at TIMESTAMP, ident UUID)"));
        let ins = r#"{"query": "INSERT INTO value_params (ok, score, payload, body, seen_at, ident) VALUES ($1, $2, $3, $4, $5, $6)", "params": [true, 1.5, {"$bytes":"3q2+7w=="}, {"z":[1,{"a":true}],"a":null}, {"$ts":"1700000000"}, {"$uuid":"00112233-4455-6677-8899-aabbccddeeff"}]}"#;
        assert_ok(post_raw(&s, ins));
        let text = assert_ok(post_sql(&s, "SELECT * FROM value_params"));
        assert_has(
            &text,
            "true|1.5|deadbeef|\"a\":null|1700000000|00112233445566778899aabbccddeeff",
        );
    }
    #[test]
    fn http_query_params_arity_mismatch_returns_400() {
        let s = make_server();
        assert_ok(post_sql(&s, "CREATE TABLE pa (id INTEGER)"));
        let r = post_raw(
            &s,
            r#"{"query": "SELECT * FROM pa WHERE id = $1", "params": [1, 2]}"#,
        );
        assert_eq!(r.status, 400, "body: {}", body_str(&r));
        let text = body_str(&r).to_lowercase();
        assert!(
            text.contains(r#""code":"invalid_params""#)
                && (text.contains("param") || text.contains("arity"))
        );
    }
    #[test]
    fn http_query_params_must_be_array() {
        let r = post_raw(
            &make_server(),
            r#"{"query": "SELECT 1", "params": "not-an-array"}"#,
        );
        assert_eq!(r.status, 400);
        assert_has(&body_str(&r), r#""code":"INVALID_PARAMS"|params"#);
    }
    #[test]
    fn http_query_malformed_json_returns_json_error_instead_of_sql_parse_error() {
        let r = post_raw(&make_server(), r#"{"query": "#);
        assert_eq!(r.status, 400, "{}", body_str(&r));
        let text = body_str(&r);
        assert!(
            text.contains("invalid JSON body") && !text.to_lowercase().contains("unexpected token")
        );
    }
    #[test]
    fn http_query_projected_values_do_not_include_internal_metadata() {
        let s = make_server();
        run_sqls(
            &s,
            &[
                "CREATE TABLE products (id INTEGER, name TEXT, price INTEGER)",
                "INSERT INTO products (id, name, price) VALUES (1, 'Red Cloud', 99)",
            ],
        );
        let text = assert_ok(post_sql(
            &s,
            "SELECT name, price FROM products WHERE id = 1",
        ));
        let json: JsonValue = crate::json::from_str(&text).expect("");
        let cols = json["result"]["columns"].as_array().expect("");
        assert_eq!(cols, &vec![crate::json!("name"), crate::json!("price")]);
        let vals = json["result"]["records"].as_array().expect("")[0]["values"]
            .as_object()
            .expect("");
        assert_eq!(
            vals.keys().map(String::as_str).collect::<Vec<_>>(),
            vec!["name", "price"]
        );
        assert!(
            !vals.contains_key("rid")
                && !vals.contains_key("collection")
                && !vals.contains_key("kind")
        );
    }
    #[test]
    fn http_query_no_params_keeps_legacy_path() {
        run_sqls(
            &make_server(),
            &["CREATE TABLE legacy (id INTEGER)", "SELECT * FROM legacy"],
        );
    }
    #[test]
    fn http_query_ask_prompt_token_guard_returns_413_with_limit_name() {
        assert_ask_guard(
            &make_server(),
            "max_prompt_tokens = 1",
            413,
            "max_prompt_tokens",
        );
    }
    #[test]
    fn http_query_ask_provider_timeout_guard_returns_504_with_limit_name() {
        let env = AskTestEnv::openai_raw(MockHttpStub::slow(Duration::from_millis(25), 3));
        assert_ask_guard(&env.server, "timeout_ms = 1", 504, "timeout_ms");
    }
    #[test]
    fn http_query_ask_completion_token_guard_returns_413_with_limit_name() {
        let env = AskTestEnv::openai_raw(MockHttpStub::slow(Duration::ZERO, 3));
        assert_ask_guard(
            &env.server,
            "max_completion_tokens = 1",
            413,
            "max_completion_tokens",
        );
    }
    #[test]
    fn http_query_ask_daily_cost_guard_returns_413_with_limit_name() {
        assert_ask_guard(
            &make_server(),
            "daily_cost_cap_usd = 0",
            413,
            "daily_cost_cap_usd",
        );
    }
    #[test]
    fn http_ai_ask_queries_only_users_in_the_callers_tenant() {
        use crate::auth::{AuthConfig, AuthStore, Role};
        let stub = MockHttpStub::sequence(
            &[
                r#"{"intent":"factual","query":"SELECT username, tenant_id FROM red.users"}"#,
                "Alice pertence ao tenant acme [^1]",
            ],
            None,
        );
        let (server, _bag) = env_server(
            &[
                ("REDDB_AI_PROVIDER", Some("openai".into())),
                (
                    "REDDB_OPENAI_API_BASE",
                    Some(format!("http://{}", stub.addr())),
                ),
                ("REDDB_OPENAI_API_KEY", Some("sk-test-mock".into())),
            ],
            None,
            false,
        );
        let auth = Arc::new(AuthStore::new(AuthConfig::default()));
        for (t, u) in [("acme", "alice"), ("other", "hidden_user")] {
            auth.create_user_in_tenant(Some(t), u, "test-password", Role::Read)
                .expect("");
        }
        server.runtime.set_auth_store(auth);
        fn as_user<R>(t: &str, u: &str, f: impl FnOnce() -> R) -> R {
            use crate::auth::{Role, UserId};
            use crate::runtime::mvcc::{
                clear_current_auth_identity, clear_current_tenant, set_current_auth_principal,
                set_current_tenant,
            };
            set_current_tenant(t.into());
            set_current_auth_principal(UserId::scoped(t, u), Role::Read);
            let out = f();
            clear_current_auth_identity();
            clear_current_tenant();
            out
        }
        let resp = as_user("acme", "alice", || {
            server.handle_ai_ask(
                br#"{"question":"Quem sao os usuarios do meu tenant?","thread":"new"}"#.to_vec(),
            )
        });
        let body = assert_ok(resp);
        let row: JsonValue = crate::json::from_str(&body).expect("");
        assert_eq!(
            row["final_query"].as_str(),
            Some("SELECT username, tenant_id FROM red.users")
        );
        assert!(row["sources"].as_object().is_some());
        let rows = row["sources_flat"].as_array().expect("");
        assert_eq!(rows.len(), 1);
        let ev: JsonValue =
            crate::json::from_str(rows[0]["content"].as_str().expect("")).expect("");
        assert_eq!(ev["username"].as_str(), Some("alice"));
        assert_eq!(
            rows[0]["urn"],
            row["citations"].as_array().expect("")[0]["urn"]
        );
        assert!(rows[0].get("payload").is_none() && !body.contains("hidden_user"));
        let tok = row["continuation"].as_str().expect("");
        for (t, u) in [("acme", "bob"), ("other", "alice")] {
            as_user(t, u, || {
                let err = server
                    .runtime
                    .exec_err(&format!("ASK 'e a segunda?' THREAD '{tok}'"));
                assert!(err.to_string().contains("conversation unavailable"));
            });
        }
        assert_eq!(stub.count(), 2);
    }
    #[test]
    fn http_query_ask_writes_five_audit_rows_with_fields() {
        let env = AskTestEnv::seq(&[
            "answer one",
            "answer two",
            "answer three",
            "answer four",
            "answer five",
        ]);
        assert!(!has_col(&env.server.runtime, "red.ask.audit"));
        for _ in 0..5 {
            env.ask_ok("ASK 'why did login fail?'");
        }
        assert_eq!(env.count(), 5);
        let rows = env.audit_rows();
        assert_eq!(rows.len(), 5);
        let row = &rows[0];
        let keys = "ts tenant user role question sources_urns provider model prompt_tokens \
                    completion_tokens cost_usd answer_hash citations cache_hit mode temperature \
                    seed validation_ok retry_count errors";
        for k in keys.split_whitespace() {
            assert!(row.contains_key(k));
        }
        assert!(!row.contains_key("answer"));
        for (k, v) in [
            ("question", crate::json!("why did login fail?")),
            ("provider", crate::json!("openai")),
            ("model", crate::json!("gpt-4.1-mini")),
            ("prompt_tokens", JsonValue::Integer(12)),
            ("completion_tokens", JsonValue::Integer(3)),
            ("cache_hit", crate::json!(false)),
            ("mode", crate::json!("strict")),
            ("validation_ok", crate::json!(true)),
            ("retry_count", JsonValue::Integer(0)),
        ] {
            assert_eq!(row[k], v);
        }
    }
    #[test]
    fn http_query_ask_audit_include_answer_toggle_changes_shape() {
        let env = AskTestEnv::seq(&["redacted answer", "visible answer"]);
        env.ask_ok("ASK 'why did login fail?'");
        let rows = env.audit_rows();
        assert_eq!(rows.len(), 1);
        assert!(!rows[0].contains_key("answer") && rows[0].contains_key("answer_hash"));
        env.exec("SET CONFIG ask.audit.include_answer = true");
        env.ask_ok("ASK 'why did login fail?'");
        let rows = env.audit_rows();
        assert_eq!(rows.len(), 2);
        let row = rows
            .iter()
            .find(|r| r.get("answer") == Some(&crate::json!("visible answer")))
            .expect("");
        let hash = crate::runtime::ai::audit_record_builder::answer_hash("visible answer");
        assert_eq!(row["answer_hash"], crate::json!(hash));
    }
    #[test]
    fn http_query_ask_cache_ttl_hits_and_writes_cache_hit_audit() {
        let env = AskTestEnv::seq(&["cached answer"]);
        let sql = "ASK 'why did login fail?' CACHE TTL '5m'";
        env.ask_ok(sql);
        let text = env.ask_ok(sql);
        assert_eq!(env.count(), 1);
        assert_has(
            &text,
            r#""cache_hit":true|"prompt_tokens":0|"completion_tokens":0|"cost_usd":0"#,
        );
        let rows = env.audit_rows();
        assert_eq!(rows.len(), 2);
        let hits = rows
            .iter()
            .filter(|r| r.get("cache_hit") == Some(&crate::json!(true)))
            .count();
        assert_eq!(hits, 1);
    }
    #[test]
    fn http_query_ask_cache_default_enabled_and_nocache_bypasses() {
        let env = AskTestEnv::seq(&["default cached", "nocache fresh"]);
        env.exec("SET CONFIG ask.cache.enabled = true");
        env.exec("SET CONFIG ask.cache.default_ttl = '5m'");
        env.ask_ok("ASK 'cache by default?'");
        let second = env.ask_ok("ASK 'cache by default?'");
        assert_eq!(env.count(), 1);
        assert!(second.contains(r#""cache_hit":true"#));
        let text = env.ask_ok("ASK 'cache by default?' NOCACHE");
        assert_eq!(env.count(), 2);
        assert_has(&text, r#"nocache fresh|"cache_hit":false"#);
    }
    #[test]
    fn http_query_ask_cache_invalidates_on_source_mutation() {
        let env = AskTestEnv::seq(&["before mutation", "after mutation"]);
        env.exec("CREATE TABLE incidents (id INTEGER, notes TEXT)");
        env.exec("INSERT INTO incidents (id, notes) VALUES (1, 'login failed FDD-1')");
        let sql = "ASK 'login failed FDD-1' STRICT OFF CACHE TTL '5m' LIMIT 1 MIN_SCORE 0";
        env.ask_ok(sql);
        let second = env.ask_ok(sql);
        assert_eq!(env.count(), 1);
        assert!(second.contains(r#""cache_hit":true"#));
        env.exec("INSERT INTO incidents (id, notes) VALUES (2, 'login failed FDD-2')");
        let third = env.ask_ok(sql);
        assert_eq!(env.count(), 2);
        assert_has(&third, r#"after mutation|"cache_hit":false"#);
    }
    #[test]
    fn http_query_ask_retries_once_when_strict_citation_is_invalid() {
        let env = AskTestEnv::seq(&["first invalid [^1]", "retry ok"]);
        let text = env.ask_ok("ASK 'why did login fail?'");
        assert_eq!(env.count(), 2);
        assert!(text.contains("retry ok"));
    }
    #[test]
    fn http_query_ask_retry_exhaustion_returns_422_validation_errors() {
        let env = AskTestEnv::seq(&["first invalid [^1]", "still invalid [^1]"]);
        let r = env.ask("ASK 'why did login fail?'");
        assert_eq!(r.status, 422, "{}", body_str(&r));
        assert_eq!(env.count(), 2);
        assert_has(
            &body_str(&r),
            r#""validation"|"ok":false|"errors"|out_of_range"#,
        );
    }
    #[test]
    fn http_query_ask_strict_off_surfaces_warning_without_retry() {
        let env = AskTestEnv::seq(&["lenient invalid [^1]"]);
        let text = env.ask_ok("ASK 'why did login fail?' STRICT OFF");
        assert_eq!(env.count(), 1);
        assert_has(&text, r#"lenient invalid|"warnings"|out_of_range"#);
    }
    #[test]
    fn http_query_ask_strict_falls_back_for_non_citing_provider() {
        let stub = MockHttpStub::sequence(&["ollama invalid [^1]"], None);
        let url = format!("http://{}", stub.addr());
        let (server, _bag) = env_server(&[("REDDB_OLLAMA_API_BASE", Some(url))], Some(false), true);
        let text = assert_ok(post_sql(&server, "ASK 'why did login fail?' USING ollama"));
        assert_eq!(stub.count(), 1);
        assert_has(
            &text,
            r#"ollama invalid|"mode":"lenient"|mode_fallback|out_of_range"#,
        );
    }
    #[test]
    fn http_query_ask_capability_setting_can_downgrade_provider() {
        let env = AskTestEnv::seq(&["override invalid [^1]"]);
        env.exec("SET CONFIG ask.providers.capabilities.openai.supports_citations = false");
        let text = env.ask_ok("ASK 'why did login fail?'");
        assert_eq!(env.count(), 1);
        assert_has(&text, r#"override invalid|"mode":"lenient"|mode_fallback"#);
    }
    #[test]
    fn http_query_ask_using_provider_list_fails_over_to_second_provider() {
        let env = FailoverEnv::new(
            MockHttpStub::status(502, "groq unavailable", None),
            MockHttpStub::status(200, "", Some("openai answered")),
        );
        let text = assert_ok(post_sql(
            &env.server,
            "ASK 'why did login fail?' USING 'groq,openai' TEMPERATURE 0.7 SEED 42",
        ));
        assert_eq!((env.groq.count(), env.openai.count()), (1, 1));
        for body in [env.groq.request_body(0), env.openai.request_body(0)] {
            let p: JsonValue =
                crate::json::from_str(body.split("\r\n\r\n").nth(1).expect("")).expect("");
            assert!((p["temperature"].as_f64().expect("") - 0.7).abs() < 0.000_001);
            assert_eq!(p["seed"].as_u64(), Some(42));
        }
        assert_has(&text, r#"openai answered|"provider":"openai""#);
        let rows = ask_audit_rows(&env.server);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["provider"], crate::json!("openai"));
        assert!((rows[0]["temperature"].as_f64().expect("") - 0.7).abs() < 0.000_001);
        assert_eq!(rows[0]["seed"], JsonValue::Integer(42));
    }
    #[test]
    fn http_query_ask_global_provider_fallback_is_used_when_query_has_no_using() {
        let env = FailoverEnv::new(
            MockHttpStub::status(502, "groq unavailable", None),
            MockHttpStub::status(200, "", Some("global fallback answered")),
        );
        env.server
            .runtime
            .exec("SET CONFIG ask.providers.fallback = 'groq,openai'");
        let text = assert_ok(post_sql(&env.server, "ASK 'why did login fail?'"));
        assert_eq!((env.groq.count(), env.openai.count()), (1, 1));
        assert_has(&text, r#"global fallback answered|"provider":"openai""#);
    }
    #[test]
    fn http_query_ask_all_retryable_providers_failed_returns_503_with_attempts() {
        let env = FailoverEnv::new(
            MockHttpStub::status(502, "groq unavailable", None),
            MockHttpStub::status(503, "openai unavailable", None),
        );
        let r = post_sql(&env.server, "ASK 'why did login fail?' USING 'groq,openai'");
        assert_eq!(r.status, 503, "{}", body_str(&r));
        assert_eq!((env.groq.count(), env.openai.count()), (1, 1));
        assert_has(
            &body_str(&r),
            "ask_provider_failover_exhausted|groq|openai|502|503",
        );
    }
    #[test]
    fn http_ask_progress_precedes_result_and_budget_blocks_provider() {
        use std::io::{BufRead, BufReader};
        let (release, gate) = std::sync::mpsc::channel();
        let env = AskTestEnv::openai(MockHttpStub::sequence(
            &[
                r#"{"intent":"factual","query":null,"tool":{"name":"reddb_catalog","arguments":{}},"rationale":"inspect"}"#,
                r#"{"intent":"how_to","answer":"Read the catalog.","suggestion":[{"rql":"SHOW COLLECTIONS","rationale":"size"}],"rationale":"guide"}"#,
            ],
            Some(gate),
        ));
        let server = env
            .server
            .clone()
            .with_handler_timeout(Duration::from_millis(150));
        server.runtime.exec("SET CONFIG ai.ask.planner = true");
        let post = |path: &str, body: &str, pause: bool| {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            thread::scope(|scope| {
                let edge = scope.spawn(|| server.serve_one_on(listener));
                let mut resp = ureq::post(format!("http://{addr}{path}"))
                    .config()
                    .timeout_global(Some(Duration::from_secs(15)))
                    .build()
                    .header("connection", "close")
                    .header("content-type", "application/json")
                    .header("accept", "text/event-stream")
                    .send(body)
                    .unwrap();
                assert_eq!(resp.headers()["content-type"], "text/event-stream");
                let mut reader = BufReader::new(resp.body_mut().as_reader());
                let mut events = String::new();
                if pause {
                    while !events.contains("data: reddb_catalog") {
                        assert_ne!(reader.read_line(&mut events).unwrap(), 0);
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
        assert_has(
            &events,
            "event: stage\ndata: planning|event: tool\ndata: reddb_catalog",
        );
        let ans = events.split_once("event: result\ndata: ").expect("").1;
        let res = crate::json::from_str::<JsonValue>(ans.trim()).unwrap();
        assert!(res["continuation"].as_str().is_some());
        assert_eq!(res["budget_usd"].as_f64(), Some(1.000001));
        assert!(res["budget_used_usd"].as_f64().unwrap() > 0.0);
        let before = env.count();
        let events = post(
            "/v1/ai/ask",
            r#"{"question":"another","thread":"new","provider":"openai","budget_usd":"0"}"#,
            false,
        );
        assert!(events.contains("event: error") && !events.contains("event: result"));
        assert_eq!(env.count(), before);
        let mut metrics = String::new();
        server
            .http_metrics()
            .render(&mut metrics, server.http_limiter());
        assert!(metrics.contains(r#"reddb_http_ask_stream_errors_total{transport="http"} 1"#));
        let reqs = server.http_request_metrics().snapshot();
        assert_eq!((reqs.len(), reqs[0].1), (1, 2));
    }
    #[test]
    fn http_query_ask_how_to_returns_statements_and_runs_none() {
        let env = AskTestEnv::seq(&[
            r#"{"intent":"how_to","answer":"Create a queue.","suggestion":[{"rql":"CREATE QUEUE jobs;","rationale":"the queue"},{"rql":"not a statement","rationale":"dropped"}],"rationale":"guide"}"#,
            r#"{"intent":"how_to","answer":"","suggestion":[],"rationale":"guide"}"#,
        ]);
        env.exec("SET CONFIG ai.ask.planner = true");
        let text = env.ask_ok("ASK 'how do I make a queue?'");
        assert_has(
            &text,
            r#""answer":"Create a queue.\n\nCREATE QUEUE jobs;"|"rql":"CREATE QUEUE jobs""#,
        );
        assert!(!text.contains("not a statement") && !has_col(&env.server.runtime, "jobs"));
        assert!(env
            .ask_ok("ASK 'how do I make a table?'")
            .contains("could not confirm a statement"));
    }
    #[test]
    fn http_query_ask_stream_returns_ordered_sse_frames() {
        let env = AskTestEnv::stream(&["streamed ", "answer"]);
        let r = env.ask("ASK 'why did login fail?' STREAM");
        assert_eq!(r.status, 200, "{}", body_str(&r));
        assert_eq!(r.content_type, "text/event-stream");
        assert_eq!(env.count(), 1);
        let text = body_str(&r);
        let s = text.find("event: sources\n").expect("");
        let t = text.find("event: answer_token\n").expect("");
        let v = text.find("event: validation\n").expect("");
        assert!(s < t && t < v);
        assert_has(
            &text,
            r#"data: {"sources_flat":[]}|data: {"text":"streamed "}|data: {"text":"answer"}|"audit":{"cache_hit":false|"ok":true"#,
        );
        assert_eq!(text.matches("event: answer_token\n").count(), 2);
        assert_eq!(text.matches("event: validation\n").count(), 1);
        assert!(!text.contains("event: error\n"));
        assert_eq!(env.audit_rows().len(), 1);
    }
    #[test]
    fn http_query_ask_stream_socket_uses_sse_without_content_length() {
        let env = AskTestEnv::stream(&["streamed ", "answer"]);
        let resp = raw_post(
            env.server.clone(),
            br#"{"query": "ASK 'why did login fail?' STREAM"}"#,
        );
        assert_eq!(env.count(), 1);
        let (headers, body) = resp.split_once("\r\n\r\n").expect("");
        let lower = headers.to_ascii_lowercase();
        assert!(headers.starts_with("HTTP/1.1 200 OK") && !lower.contains("content-length:"));
        assert_has(
            &lower,
            "content-type: text/event-stream|cache-control: no-cache",
        );
        assert_has(
            body,
            r#"data: {"text":"streamed "}|data: {"text":"answer"}"#,
        );
        assert_eq!(body.matches("event: answer_token\n").count(), 2);
        assert_eq!(body.matches("event: validation\n").count(), 1);
    }
    #[test]
    fn http_query_ask_stream_socket_flushes_provider_tokens_before_completion() {
        let (resume, paused) = std::sync::mpsc::channel();
        let env = AskTestEnv::openai(MockHttpStub::streaming(
            &["streamed ", "answer"],
            Some(paused),
        ));
        let q = br#"{"query": "ASK 'why did login fail?' STREAM STRICT OFF"}"#;
        let (mut client, handle) = start_raw_post(env.server.clone(), q);
        client
            .set_read_timeout(Some(Duration::from_secs(15)))
            .expect("");
        let mut resp = String::new();
        read_until_contains(&mut client, &mut resp, r#"data: {"text":"streamed "}"#);
        assert_has(&resp, "event: sources\n|data: {\"text\":\"streamed \"}");
        assert!(
            !resp.contains(r#"data: {"text":"answer"}"#) && !resp.contains("event: validation\n")
        );
        resume.send(()).expect("");
        client.read_to_string(&mut resp).expect("");
        handle.join().expect("");
        assert_eq!(env.count(), 1);
        assert!(resp.contains(r#"data: {"text":"answer"}"#));
        assert_eq!(resp.matches("event: answer_token\n").count(), 2);
        assert_eq!(resp.matches("event: validation\n").count(), 1);
        assert_eq!(env.audit_rows().len(), 1);
    }
    #[test]
    fn http_query_ask_stream_midstream_cost_guard_emits_error_after_partial_token() {
        let env = AskTestEnv::stream(&["abcd", "efgh"]);
        env.exec("SET CONFIG ask.max_completion_tokens = 1");
        let q = br#"{"query": "ASK 'why did login fail?' STREAM STRICT OFF"}"#;
        let resp = raw_post(env.server.clone(), q);
        assert_eq!(env.count(), 1);
        assert_has(&resp, "event: sources\n|data: {\"text\":\"abcd\"}|event: error\n|\"code\":413|max_completion_tokens");
        assert!(
            !resp.contains(r#"data: {"text":"efgh"}"#) && !resp.contains("event: validation\n")
        );
    }
    #[test]
    fn http_query_ask_stream_cost_guard_returns_sse_error_frame() {
        let server = make_server();
        server.runtime.exec("SET CONFIG ask.max_prompt_tokens = 1");
        let r = post_sql(&server, "ASK 'why did login fail?' STREAM");
        assert_eq!(r.status, 200, "{}", body_str(&r));
        assert_eq!(r.content_type, "text/event-stream");
        let text = body_str(&r);
        assert!(text.starts_with("event: error\n") && !text.contains("event: validation\n"));
        assert_has(&text, r#""code":413|max_prompt_tokens"#);
    }
    #[test]
    fn http_query_explain_ask_returns_plan_without_llm_call() {
        let stub = MockHttpStub::sequence(&["should not be called"], None);
        let url = format!("http://{}", stub.addr());
        let (server, _bag) = env_server(
            &[
                ("REDDB_OPENAI_API_BASE", Some(url)),
                ("REDDB_OPENAI_API_KEY", None),
            ],
            Some(false),
            false,
        );
        run_sqls(
            &server,
            &[
                "CREATE TABLE incidents (body TEXT)",
                "INSERT INTO incidents (body) VALUES ('login failed FDD-12313')",
            ],
        );
        let sql = "EXPLAIN ASK 'incidents FDD-12313' USING openai LIMIT 3 MIN_SCORE 0.7 DEPTH 2";
        let text = assert_ok(post_sql(&server, sql));
        assert_eq!(stub.count(), 0);
        assert_has(
            &text,
            r#""statement":"explain_ask"|"retrieval"|"bucket":"bm25"|"bucket":"vector"|"bucket":"graph"|"limit":3|"depth":2|"provider":{"model":|"name":"openai"|"prompt_tokens"|reddb:incidents/"#,
        );
        assert!(!text.contains("should not be called"));
    }
    #[test]
    fn http_prepared_plan_cache_reuses_parameterized_statements_and_invalidates_on_ddl() {
        let s = make_server();
        assert_ok(post_sql(
            &s,
            "CREATE TABLE items (id INTEGER, category TEXT, qty INTEGER)",
        ));
        let ins = "INSERT INTO items (id, category, qty) VALUES ($1, $2, $3)";
        let sel = "SELECT id, qty FROM items WHERE category = $1 AND qty >= $2";
        let run = |sql: &str, p: &str, stats: (u64, u64)| {
            assert_ok(post_raw(
                &s,
                &format!(r#"{{"query": "{sql}", "params": {p}}}"#),
            ));
            assert_eq!(s.http_prepared_cache.stats(), stats);
        };
        run(ins, r#"[1, "books", 10]"#, (0, 1));
        run(ins, r#"[2, "books", 25]"#, (1, 1));
        run(sel, r#"["books", 20]"#, (1, 2));
        run(sel, r#"["books", 5]"#, (2, 2));
        assert_ok(post_sql(&s, "CREATE TABLE other_ddl_trigger (id INTEGER)"));
        run(ins, r#"[3, "books", 30]"#, (2, 3));
        run(ins, r#"[4, "books", 40]"#, (3, 3));
    }
    #[test]
    fn http_prepared_plan_cache_is_strictly_bounded() {
        let rt = RedDBRuntime::mem();
        let cache = HttpPreparedPlanCache::with_capacity(4);
        for i in 0..10 {
            let sql = format!("SELECT * FROM t_{i} WHERE a = $1 AND b = $2");
            assert!(cache.lookup_or_prepare(&rt, &sql).is_some() && cache.len() <= 4);
        }
        assert_eq!(cache.len(), 4);
    }
    #[test]
    fn http_query_content_negotiation_serves_direct_toon_and_toonl() {
        let s = make_server();
        run_sqls(&s, &[
            "CREATE TABLE users (id BIGINT PRIMARY KEY, name TEXT, note TEXT)",
            "INSERT INTO users (id, name, note) VALUES (1, 'Ada', 'hello, world'), (2, 'Linus', 'fast')",
        ]);
        let sel = br#"{"query": "SELECT id, name, note FROM users ORDER BY id"}"#;
        let check = |r: &HttpResponse, ct: &str| {
            assert_eq!((r.status, r.content_type), (200, ct));
        };
        let toon = post_route(
            &s,
            "/v1/query",
            &[("accept", "text/toon, application/json;q=0.8")],
            &[],
            sel,
        );
        check(&toon, "text/toon; charset=utf-8");
        assert!(toon
            .extra_headers
            .iter()
            .any(|(k, v)| *k == "Vary" && v.to_str().ok() == Some("Accept")));
        assert_eq!(
            body_str(&toon),
            "[2]{id,name,note}:\n  1,Ada,\"hello, world\"\n  2,Linus,fast\n"
        );
        let toonl = post_route(&s, "/query", &[("accept", "application/toonl")], &[], sel);
        check(&toonl, "application/toonl; charset=utf-8");
        assert_eq!(
            body_str(&toonl),
            "[]{id,name,note}:\n  1,Ada,\"hello, world\"\n  2,Linus,fast\n"
        );
        let json = s.handle_query(sel.to_vec());
        check(&json, "application/json");
        assert!(body_str(&json).starts_with('{'));
    }
    #[test]
    fn http_query_route_accepts_additive_headers_query_and_fails_closed_on_invalid_inputs() {
        let s = make_server();
        let post = |p, h, q, b| post_route(&s, p, h, q, b);
        let def = assert_ok(post("/v1/query", &[], &[], br#"{"query":"SELECT 1 AS n"}"#));
        assert!(!def.contains("\"range_trace\"") && !def.contains("\"freshness\""));
        assert!(crate::runtime::current_query_request_options().is_none());
        let hdrs = [
            ("x-reddb-operation-id", "op-http-1"),
            ("x-reddb-allow-partial-regions", "true"),
            ("x-reddb-range-trace", "true"),
            ("x-reddb-min-bookmark", "rbm2:hdr"),
        ];
        let body = br#"{"query":"SELECT 1 AS n","operation_created_at_ms":1700000000000,"bookmark_wait_timeout_ms":90000,"causal_fallback":"fail_closed"}"#;
        for path in ["/query", "/v1/query"] {
            assert_ok(post(path, &hdrs, &[("range_trace", "true")], body));
            assert!(crate::runtime::current_query_request_options().is_none());
        }
        let s1 = br#"{"query":"SELECT 1"}"#;
        let bad = br#"{"query":"SELECT 1","causal_fallback":"silently_ignore"}"#;
        assert_eq!(
            post(
                "/v1/query",
                &[("x-reddb-range-trace", "not-a-bool")],
                &[],
                s1
            )
            .status,
            400
        );
        assert_eq!(
            post("/query", &[], &[("range_trace", "maybe")], s1).status,
            400
        );
        assert_eq!(post("/v1/query", &[], &[], bad).status, 400);
    }
    #[test]
    fn http_query_classifies_missing_forwarded_ranges_before_execution() {
        use crate::cluster::{ClusterConfig, LiveClusterCoordinator};
        use crate::replication::supervisor::{SupervisorConfig, SupervisorMode, SupervisorNode};
        use crate::replication::FailoverProfile;
        use reddb_grpc_proto::supervisor::ClusterForwardRequest;

        let node = "http-missing-forwarded-range";
        let addr = "http://127.0.0.1:5001";
        let config = SupervisorConfig::from_failover_profile(
            node,
            addr,
            vec![],
            FailoverProfile::AGGRESSIVE,
        )
        .with_mode(SupervisorMode::ShardedCluster);
        let coord = LiveClusterCoordinator::new(
            ClusterConfig::new("rejoin", node, addr, "", "", vec![]),
            SupervisorNode::new_data(RedDBRuntime::mem(), config),
        );
        for (local_only, sql) in [
            (false, "INSERT INTO bulk_3b (id) VALUES (30003)"),
            (true, "SELECT id FROM bulk_3b"),
        ] {
            let reply = coord.handle_forward_query(ClusterForwardRequest {
                sql: sql.into(),
                collection: "bulk_3b".into(),
                expected_range_id: 9,
                expected_epoch: 1,
                local_only,
                hop: 1,
                ..Default::default()
            });
            assert!(!reply.ok && reply.served_ranges.is_empty());
            let resp = map_query_exec_error(&RedDBError::Query(reply.error));
            assert_eq!(resp.status, 503, "{}", body_str(&resp));
            let json: JsonValue = crate::json::from_str(&body_str(&resp)).unwrap();
            assert_eq!(json["code"].as_str(), Some("range_unavailable"));
            assert_eq!(
                json["error"].as_str(),
                Some("expected range 9 not found in collection 'bulk_3b'")
            );
        }
        for msg in [
            "expected range 9 not found in collection 'bulk_3b' at line 1",
            "expected range 0 not found in collection 'bulk_3b'",
            "expected range +9 not found in collection 'bulk_3b'",
            "expected range 18446744073709551616 not found in collection 'bulk_3b'",
            "expected range x not found in collection 'bulk_3b'",
            "expected range 9 not found in collection ''",
            "incomplete expected range_id/epoch on forwarded query",
        ] {
            let resp = map_query_exec_error(&RedDBError::Query(msg.into()));
            assert_eq!(resp.status, 400, "{msg}");
        }
    }
    #[test]
    fn http_query_maps_causal_bookmark_timeout_and_scatter_unavailability_to_503() {
        use crate::cluster::live_coordinator::{
            CAUSAL_BOOKMARK_TIMEOUT, CLUSTER_NOT_READY, FORWARD_UNCERTAIN,
            MIRROR_QUORUM_UNAVAILABLE, OWNER_UNAVAILABLE, SCATTER_UNAVAILABLE,
        };
        for msg in [
            CAUSAL_BOOKMARK_TIMEOUT.to_string(),
            format!("{CAUSAL_BOOKMARK_TIMEOUT}: range 7 behind lsn 42"),
            "causal read wait timed out after 250ms for memories[range 7]".to_string(),
            "timed out waiting for causal bookmark lsn 42; applied=40".to_string(),
        ] {
            let resp = super::map_cluster_query_error(&RedDBError::Query(msg.clone()))
                .expect("causal bookmark timeout maps to HTTP response");
            assert_eq!(resp.status, 503, "{msg}: {}", body_str(&resp));
            let parsed: crate::json::Value =
                crate::json::from_str(&body_str(&resp)).expect("error json");
            assert_eq!(
                parsed.get("ok").and_then(crate::json::Value::as_bool),
                Some(false)
            );
            assert_eq!(
                parsed.get("code").and_then(crate::json::Value::as_str),
                Some("causal_bookmark_timeout"),
                "{msg}"
            );
            assert_eq!(
                parsed.get("error").and_then(crate::json::Value::as_str),
                Some(msg.as_str())
            );
        }
        for err in [
            RedDBError::ReadOnly(CLUSTER_NOT_READY.to_string()),
            RedDBError::Query(OWNER_UNAVAILABLE.to_string()),
            RedDBError::Query(MIRROR_QUORUM_UNAVAILABLE.to_string()),
            RedDBError::Query(SCATTER_UNAVAILABLE.to_string()),
            RedDBError::Query(format!("{SCATTER_UNAVAILABLE}: missing eu-west")),
            RedDBError::Query(
                "cluster scatter read unavailable: region eu-west unreachable".to_string(),
            ),
            RedDBError::Query(
                "incomplete scatter read at catalog_version 7: 1 omitted partition(s), \
                 missing regions [eu-west]"
                    .to_string(),
            ),
        ] {
            let resp = super::map_cluster_query_error(&err)
                .expect("cluster unavailability maps to HTTP response");
            assert_eq!(resp.status, 503, "{err}: {}", body_str(&resp));
            let parsed: crate::json::Value =
                crate::json::from_str(&body_str(&resp)).expect("error json");
            assert_eq!(
                parsed.get("code").and_then(crate::json::Value::as_str),
                Some("cluster_unavailable"),
                "{err}"
            );
        }
        let uncertain =
            super::map_cluster_query_error(&RedDBError::Query(FORWARD_UNCERTAIN.to_string()))
                .expect("forward uncertain maps to 504");
        assert_eq!(uncertain.status, 504, "{}", body_str(&uncertain));
        for client_msg in [
            "invalid causal bookmark: invalid prefix",
            "table not found: cluster causal bookmark timeout",
            "table not found: cluster scatter",
        ] {
            assert!(
                super::map_cluster_query_error(&RedDBError::Query(client_msg.to_string()))
                    .is_none(),
                "client error must not map to 503: {client_msg}"
            );
        }
    }
    #[test]
    fn http_query_resolves_partial_regions_and_causal_options_from_body_and_headers() {
        let mut headers = BTreeMap::new();
        headers.insert(
            "X-RedDB-Allow-Partial-Regions".to_string(),
            "true".to_string(),
        );
        headers.insert(
            "X-RedDB-Min-Bookmark".to_string(),
            "rbm2.0000000000000001.hdr".to_string(),
        );
        headers.insert(
            "X-RedDB-Bookmark-Wait-Timeout-Ms".to_string(),
            "99999".to_string(),
        );
        headers.insert(
            "X-RedDB-Causal-Fallback".to_string(),
            "fail_closed".to_string(),
        );
        let empty_query = BTreeMap::new();
        for body in [
            br#"{"query":"SELECT 1"}"#.as_slice(),
            b"SELECT 1".as_slice(),
        ] {
            let (_req, opts) =
                match super::resolve_query_request_with_options(body, &headers, &empty_query) {
                    Ok(parsed) => parsed,
                    Err(resp) => panic!("unexpected HTTP {}: {}", resp.status, body_str(&resp)),
                };
            assert!(opts.allow_partial_regions);
            assert_eq!(
                opts.min_bookmark.as_deref(),
                Some("rbm2.0000000000000001.hdr")
            );
            assert_eq!(
                opts.bookmark_wait_timeout_ms,
                Some(crate::runtime::MAX_BOOKMARK_WAIT_TIMEOUT_MS)
            );
            assert_eq!(opts.causal_fallback.as_deref(), Some("fail_closed"));
        }
        let body_override = br#"{
            "query": "SELECT 1",
            "allow_partial_regions": false,
            "min_bookmark": "rbm2.0000000000000002.body",
            "bookmark_wait_timeout_ms": 1200,
            "causal_fallback": "wait_then_forward"
        }"#;
        let (_req, body_opts) = match super::resolve_query_request_with_options(
            body_override,
            &headers,
            &empty_query,
        ) {
            Ok(parsed) => parsed,
            Err(resp) => panic!("unexpected HTTP {}: {}", resp.status, body_str(&resp)),
        };
        assert!(!body_opts.allow_partial_regions);
        assert_eq!(
            body_opts.min_bookmark.as_deref(),
            Some("rbm2.0000000000000002.body")
        );
        assert_eq!(body_opts.bookmark_wait_timeout_ms, Some(1200));
        assert_eq!(
            body_opts.causal_fallback.as_deref(),
            Some("wait_then_forward")
        );
        let valid_body = br#"{"query":"SELECT 1"}"#;
        for (name, val, expected_code) in [
            (
                "x-reddb-bookmark-wait-timeout-ms",
                "",
                "INVALID_BOOKMARK_WAIT_TIMEOUT_MS",
            ),
            (
                "x-reddb-bookmark-wait-timeout-ms",
                "-5",
                "INVALID_BOOKMARK_WAIT_TIMEOUT_MS",
            ),
            (
                "x-reddb-bookmark-wait-timeout-ms",
                "+5",
                "INVALID_BOOKMARK_WAIT_TIMEOUT_MS",
            ),
            (
                "x-reddb-bookmark-wait-timeout-ms",
                "12.5",
                "INVALID_BOOKMARK_WAIT_TIMEOUT_MS",
            ),
            (
                "x-reddb-bookmark-wait-timeout-ms",
                "99999999999999999999999999",
                "INVALID_BOOKMARK_WAIT_TIMEOUT_MS",
            ),
            ("x-reddb-causal-fallback", "", "INVALID_CAUSAL_FALLBACK"),
            (
                "x-reddb-causal-fallback",
                "ignore",
                "INVALID_CAUSAL_FALLBACK",
            ),
            (
                "x-reddb-causal-fallback",
                "FAIL_CLOSED",
                "INVALID_CAUSAL_FALLBACK",
            ),
        ] {
            let mut bad_headers = BTreeMap::new();
            bad_headers.insert(name.to_string(), val.to_string());
            let resp = match super::resolve_query_request_with_options(
                valid_body,
                &bad_headers,
                &empty_query,
            ) {
                Ok(_) => panic!("expected 400 for header {name}={val}"),
                Err(resp) => resp,
            };
            assert_eq!(resp.status, 400, "{name}={val}: {}", body_str(&resp));
            let parsed: crate::json::Value =
                crate::json::from_str(&body_str(&resp)).expect("error json");
            assert_eq!(
                parsed.get("code").and_then(crate::json::Value::as_str),
                Some(expected_code),
                "{name}={val}"
            );
        }
    }
    #[test]
    fn http_query_routes_sql_vector_and_hybrid_with_causal_and_partial_options() {
        let server = make_server();
        assert_eq!(
            server
                .handle_query(br#"{"query":"CREATE TABLE docs_http (id INTEGER)"}"#.to_vec())
                .status,
            200
        );
        assert_eq!(
            server
                .handle_query(
                    br#"{"query":"CREATE VECTOR vecs_http DIM 2 METRIC cosine"}"#.to_vec()
                )
                .status,
            200
        );
        let mut headers = BTreeMap::new();
        headers.insert("content-type".to_string(), "application/json".to_string());
        headers.insert(
            "x-reddb-allow-partial-regions".to_string(),
            "true".to_string(),
        );
        headers.insert(
            "x-reddb-min-bookmark".to_string(),
            "rbm2.0000000000000001.hdr".to_string(),
        );
        headers.insert(
            "x-reddb-bookmark-wait-timeout-ms".to_string(),
            "2500".to_string(),
        );
        headers.insert(
            "x-reddb-causal-fallback".to_string(),
            "wait_then_forward".to_string(),
        );
        let queries = [
            ("SELECT id FROM docs_http", "table"),
            (
                "VECTOR SEARCH vecs_http SIMILAR TO [1.0, 0.0] LIMIT 2",
                "vector",
            ),
            (
                "HYBRID SELECT * FROM docs_http VECTOR SEARCH vecs_http SIMILAR TO [1.0, 0.0] FUSION RRF LIMIT 2",
                "hybrid",
            ),
        ];
        for path in ["/query", "/v1/query"] {
            for (query, expected_statement) in queries {
                let body = format!(
                    r#"{{"query":"{query}","allow_partial_regions":true,"causal_fallback":"fail_closed"}}"#
                );
                let resp = server.route(HttpRequest {
                    method: "POST".to_string(),
                    path: path.to_string(),
                    query: BTreeMap::new(),
                    headers: headers.clone(),
                    body: body.into_bytes(),
                });
                assert_eq!(
                    resp.status,
                    200,
                    "{path} {expected_statement}: {}",
                    body_str(&resp)
                );
                let parsed: crate::json::Value =
                    crate::json::from_str(&body_str(&resp)).expect("response json");
                assert_eq!(
                    parsed.get("statement").and_then(crate::json::Value::as_str),
                    Some(expected_statement),
                    "{path}: {}",
                    body_str(&resp)
                );
                assert!(
                    parsed.get("bookmark").is_none(),
                    "single-node read without bookmark must omit bookmark"
                );
                assert!(
                    parsed.get("freshness").is_none(),
                    "single-node read without scatter freshness must omit freshness"
                );
                assert!(crate::runtime::current_query_request_options().is_none());
            }
        }
    }
    #[test]
    fn http_query_envelope_serializes_rbm2_bookmark_and_freshness_only_when_populated() {
        use crate::cluster::scatter_partial::{
            build_scatter_report, OmittedPartition, RegionFreshnessStatus,
        };
        use crate::presentation::query_result_toon::QueryResponseFormat;
        use reddb_wire::replication::{RangeBookmarkEntry, RangeCausalBookmark};
        let server = make_server();
        let rbm2_token = RangeCausalBookmark::single(
            7,
            RangeBookmarkEntry::for_collection("memories", 3, 2, 42),
        )
        .expect("valid rbm2 bookmark")
        .encode_token();
        assert!(rbm2_token.starts_with("rbm2."), "{rbm2_token}");
        let mut regions = BTreeMap::new();
        regions.insert(
            "us-east".to_string(),
            RegionFreshnessStatus::Present {
                applied_lsn: 42,
                lag_ms: 5,
                max_event_ts_ns: Some(1_700_000_000_000_000_000),
            },
        );
        let omitted = vec![OmittedPartition {
            collection: "telemetry".to_string(),
            range_id: 9,
            region: "eu-west".to_string(),
            reason: "region_unreachable".to_string(),
        }];
        let report =
            build_scatter_report(true, 7, regions, omitted).expect("opt-in partial scatter report");
        let scope = crate::runtime::QueryExecutionMetadataScope::enter(
            crate::runtime::QueryRequestOptions {
                allow_partial_regions: true,
                range_trace: false,
                min_bookmark: Some(rbm2_token.clone()),
                bookmark_wait_timeout_ms: Some(1_000),
                causal_fallback: Some("fail_closed".to_string()),
                ..crate::runtime::QueryRequestOptions::default()
            },
        );
        crate::runtime::record_query_freshness(report);
        let envelope_metadata = scope.finish();
        assert!(crate::runtime::current_query_request_options().is_none());
        assert!(!envelope_metadata.is_empty());
        let mut select_result = crate::runtime::RuntimeQueryResult::ok_records(
            "SELECT id FROM memories".to_string(),
            vec!["id".to_string()],
            vec![vec![("id".to_string(), Value::Integer(7))]],
            "select",
        );
        select_result.bookmark = Some(rbm2_token.clone());
        let mut insert_result = crate::runtime::RuntimeQueryResult::dml_result(
            "INSERT INTO memories (id) VALUES (7)".to_string(),
            1,
            "insert",
            "cluster-coordinator",
        );
        insert_result.bookmark = Some(rbm2_token.clone());
        for result in [&select_result, &insert_result] {
            let resp = server.encode_query_ok_response(
                result,
                &None,
                &None,
                QueryResponseFormat::Json,
                Some(&envelope_metadata),
            );
            assert_eq!(resp.status, 200, "{}", body_str(&resp));
            let parsed: crate::json::Value =
                crate::json::from_str(&body_str(&resp)).expect("envelope json");
            assert_eq!(
                parsed.get("bookmark").and_then(crate::json::Value::as_str),
                Some(rbm2_token.as_str())
            );
            let freshness = parsed
                .get("freshness")
                .and_then(crate::json::Value::as_object)
                .expect("freshness object present");
            assert_eq!(
                freshness
                    .get("completeness")
                    .and_then(crate::json::Value::as_str),
                Some("partial")
            );
            assert_eq!(
                freshness
                    .get("catalog_version")
                    .and_then(crate::json::Value::as_u64),
                Some(7)
            );
            assert_eq!(
                freshness
                    .get("regions")
                    .and_then(|r| r.get("eu-west"))
                    .and_then(|r| r.get("status"))
                    .and_then(crate::json::Value::as_str),
                Some("missing")
            );
            assert_eq!(
                freshness
                    .get("regions")
                    .and_then(|r| r.get("us-east"))
                    .and_then(|r| r.get("status"))
                    .and_then(crate::json::Value::as_str),
                Some("present")
            );
            assert!(parsed.get("range_trace").is_none());
        }
        let plain_select = crate::runtime::RuntimeQueryResult::ok_records(
            "SELECT id FROM memories".to_string(),
            vec!["id".to_string()],
            vec![vec![("id".to_string(), Value::Integer(7))]],
            "select",
        );
        let plain_resp = server.encode_query_ok_response(
            &plain_select,
            &None,
            &None,
            QueryResponseFormat::Json,
            None,
        );
        assert_eq!(plain_resp.status, 200, "{}", body_str(&plain_resp));
        let plain_body = body_str(&plain_resp);
        assert!(!plain_body.contains("\"bookmark\""), "{plain_body}");
        assert!(!plain_body.contains("\"freshness\""), "{plain_body}");
        assert!(!plain_body.contains("\"range_trace\""), "{plain_body}");
    }
}
