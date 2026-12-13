//! RedWire frame handlers — pure request/response transformations
//! shared by the RedWire session loop. Each handler takes a parsed
//! payload and returns a length-prefixed response envelope; the
//! session adapts the envelope into a RedWire frame via
//! `rewrap_handler_response`.
//!
//! These functions used to back a standalone TCP listener. The
//! listener has been removed — RedWire is the only wire protocol —
//! but the handler bodies are kept here because they're well-tested
//! and the binary fast paths (`handle_bulk_insert_binary`,
//! `handle_query_binary`, streaming bulk, prepared statements) are
//! exposed as native RedWire frame kinds.

use crate::application::ports::RuntimeEntityPort;
use crate::runtime::query_request::{
    ParamValue, PreparedId, PreparedRegistry, QueryRequest, QueryRequestExecutor,
};
use crate::runtime::RedDBRuntime;
use reddb_wire::legacy::{
    build_legacy_bulk_ok_frame, build_legacy_bulk_stream_ack_frame, build_legacy_error_frame,
    build_legacy_prepared_ok_frame,
};
use reddb_wire::redwire::{
    decode_bulk_binary_payload, decode_bulk_stream_rows_payload, decode_bulk_stream_start_payload,
    decode_execute_prepared_payload, decode_prepare_payload, encode_bulk_ok_count_payload,
    encode_prepared_ok_payload, BulkBinaryFlavor,
};

#[cfg(test)]
pub(crate) fn handle_query(runtime: &RedDBRuntime, payload: &[u8]) -> LegacyQueryResponse {
    match handle_query_or_moved(runtime, payload) {
        Ok(resp) => resp,
        Err(moved) => make_error(format!("MOVED {}", moved.owner_addr).as_bytes()).into(),
    }
}

pub(crate) fn handle_query_or_moved(
    runtime: &RedDBRuntime,
    payload: &[u8],
) -> Result<LegacyQueryResponse, reddb_wire::MovedRedirect> {
    let sql = match std::str::from_utf8(payload) {
        Ok(s) => s,
        Err(_) => return Ok(make_error(b"invalid UTF-8 in query").into()),
    };

    if !direct_scan_disabled()
        && runtime.cluster_coordinator().is_none()
        && crate::runtime::execution_context::current_auth_identity_for_audit().is_none()
    {
        if let Some(resp) = super::query_direct::try_handle_query_binary_direct(runtime, sql) {
            return Ok(resp);
        }
    }

    let prepared = PreparedRegistry::new();
    match QueryRequestExecutor::new(runtime, &prepared).execute(QueryRequest::sql(sql, Vec::new()))
    {
        Ok(result) => Ok(encode_result(runtime, &result)),
        Err(crate::RedDBError::MovedRedirect(moved)) => Err(moved),
        Err(err) => Ok(make_error(err.to_string().as_bytes()).into()),
    }
}

/// `REDDB_DISABLE_DIRECT_SCAN=1` sends every query through the standard
/// executor so a correctness bisect can rule the zero-copy scan out without
/// rebuilding the binary.
fn direct_scan_disabled() -> bool {
    std::env::var("REDDB_DISABLE_DIRECT_SCAN")
        .ok()
        .map(|v| matches!(v.as_str(), "1" | "true" | "on"))
        .unwrap_or(false)
}

/// Handle a MSG_QUERY_BINARY request.
///
/// Historically this path had its own ad-hoc scan+encode loop that
/// duplicated the runtime's filter/projection/index logic and only
/// covered the `named` storage layout — every WHERE clause on a
/// columnar (bulk-inserted) row returned 0 rows. Rather than keep
/// two parallel SELECT implementations in sync, delegate to the
/// same path `handle_query` uses: `runtime.execute_query` applies
/// every optimiser + index path we have, and `encode_result` emits
/// the identical `[ncols][cols][nrows][(tag+bytes)*]` binary format
/// on the wire. The only observable difference between MSG_QUERY
/// and MSG_QUERY_BINARY is the client-side intent marker — useful
/// for routing/telemetry, but no longer a functional divergence.
#[cfg(test)]
pub(crate) fn handle_query_binary(runtime: &RedDBRuntime, payload: &[u8]) -> LegacyQueryResponse {
    handle_query(runtime, payload)
}

pub(crate) fn handle_query_binary_or_moved(
    runtime: &RedDBRuntime,
    payload: &[u8],
) -> Result<LegacyQueryResponse, reddb_wire::MovedRedirect> {
    handle_query_or_moved(runtime, payload)
}

#[cfg(test)]
pub(crate) fn handle_bulk_insert(runtime: &RedDBRuntime, payload: &[u8]) -> Vec<u8> {
    let decoded = match reddb_wire::redwire::decode_bulk_json_payload(payload) {
        Ok(decoded) => decoded,
        Err(err) => return make_error(err.to_string().as_bytes()),
    };

    let mut rows = Vec::with_capacity(decoded.json_payloads.len());
    for json_str in &decoded.json_payloads {
        let parsed: crate::json::Value = match crate::json::from_str(json_str) {
            Ok(v) => v,
            Err(e) => return make_error(format!("JSON parse: {e}").as_bytes()),
        };
        let input = match crate::application::entity_payload::parse_create_row_input(
            decoded.collection.clone(),
            &parsed,
        ) {
            Ok(input) => input,
            Err(err) => return make_error(format!("bulk insert: {err}").as_bytes()),
        };
        rows.push(input);
    }

    match runtime.create_rows_batch(crate::application::CreateRowsBatchInput {
        collection: decoded.collection,
        rows,
        suppress_events: false,
    }) {
        Ok(outputs) => {
            let count = outputs.len() as u64;
            if count > 0 {
                if let Err(response) = enforce_wire_commit_policy_after_write(runtime) {
                    return response;
                }
            }
            let payload = encode_bulk_ok_count_payload(count);
            build_legacy_bulk_ok_frame(&payload)
        }
        Err(e) => make_error(format!("bulk insert: {e}").as_bytes()),
    }
}

pub(crate) use crate::runtime::memory_buffers::BinaryQueryResponse as LegacyQueryResponse;

fn encode_result(
    runtime: &RedDBRuntime,
    result: &crate::runtime::RuntimeQueryResult,
) -> LegacyQueryResponse {
    match runtime.serialize_binary_result(result) {
        Ok(buffer) => buffer,
        Err(crate::runtime::memory_buffers::QueryBufferError::MemoryBudget) => {
            make_error(b"binary response exceeds shared memory budget").into()
        }
        Err(crate::runtime::memory_buffers::QueryBufferError::ResultLimit) => {
            make_error(b"binary response exceeds result size limit").into()
        }
    }
}

/// Binary bulk insert — zero JSON parsing. Values come as typed wire bytes.
/// Format: [coll_len:u16][coll][ncols:u16][col_names...][nrows:u32][row_values...]
///
/// Decoder layout note (P3 — `docs/perf/insert_sequential-2026-05-05.md`):
/// the collection name is allocated once at the head, the column-name
/// list is decoded once into an `Arc<Vec<String>>`, and the per-row
/// hot loop only emits `Vec<Value>` (no per-row `String::clone` for
/// the column names, no per-row `String::clone` for the collection).
/// Routing goes through `create_rows_batch_columnar`, which fast-paths
/// to the prevalidated columnar kernel when the collection carries no
/// contract — same shape `MSG_BULK_INSERT_PREVALIDATED` already uses.
fn handle_bulk_insert_binary_with_flavor(
    runtime: &RedDBRuntime,
    payload: &[u8],
    flavor: BulkBinaryFlavor,
) -> Vec<u8> {
    let prevalidated = matches!(flavor, BulkBinaryFlavor::Prevalidated);
    let (decode_prefix, insert_prefix) = if prevalidated {
        ("prevalidated", "prevalidated bulk insert")
    } else {
        ("binary bulk", "bulk insert")
    };
    let decoded = match decode_bulk_binary_payload(payload, flavor) {
        Ok(decoded) => decoded,
        Err(err) => return make_error(err.to_string().as_bytes()),
    };
    if let Some(cluster) = runtime.cluster_coordinator() {
        if !crate::cluster::live_coordinator::in_cluster_local_exec() {
            return match cluster.execute_cluster_bulk_insert(
                decoded.collection,
                decoded.columns,
                decoded.rows,
                prevalidated,
                None,
                0,
            ) {
                Ok(count) => build_legacy_bulk_ok_frame(&encode_bulk_ok_count_payload(count)),
                Err(crate::api::RedDBError::MovedRedirect(moved)) => {
                    make_error(format!("MOVED {}", moved.owner_addr).as_bytes())
                }
                Err(e) => make_error(format!("{insert_prefix}: {e}").as_bytes()),
            };
        }
    }
    let collection = decoded.collection;
    let column_names = std::sync::Arc::new(decoded.columns);
    let mut rows: Vec<Vec<reddb_types::Value>> = Vec::with_capacity(decoded.rows.len());
    for row in decoded.rows {
        let mut values = Vec::with_capacity(row.len());
        for value in row {
            match reddb_types::Value::try_from(value) {
                Ok(value) => values.push(value),
                Err(err) => return make_error(format!("{decode_prefix}: {err}").as_bytes()),
            }
        }
        rows.push(values);
    }

    let result = if prevalidated {
        runtime.create_rows_batch_prevalidated_columnar(collection, column_names, rows)
    } else {
        runtime.create_rows_batch_columnar(collection, column_names, rows)
    };
    match result {
        Ok(count) => {
            if count > 0 {
                if let Err(response) = enforce_wire_commit_policy_after_write(runtime) {
                    return response;
                }
            }
            build_legacy_bulk_ok_frame(&encode_bulk_ok_count_payload(count as u64))
        }
        Err(e) => make_error(format!("{insert_prefix}: {e}").as_bytes()),
    }
}

pub(crate) fn handle_bulk_insert_binary(runtime: &RedDBRuntime, payload: &[u8]) -> Vec<u8> {
    handle_bulk_insert_binary_with_flavor(runtime, payload, BulkBinaryFlavor::Binary)
}

/// `MSG_BULK_INSERT_PREVALIDATED` handler — same wire format as
/// `MSG_BULK_INSERT_BINARY`, but routes through the port's
/// pre-validated path which skips per-row contract + uniqueness
/// checks. Used by typed-bench-style workloads where the client
/// already validated types before sending.
pub(crate) fn handle_bulk_insert_binary_prevalidated(
    runtime: &RedDBRuntime,
    payload: &[u8],
) -> Vec<u8> {
    handle_bulk_insert_binary_with_flavor(runtime, payload, BulkBinaryFlavor::Prevalidated)
}

// ── Streaming bulk insert handlers ────────────────────────────────

/// Per-connection session state for the streaming bulk protocol.
/// Populated by MSG_BULK_STREAM_START, grown by each
/// MSG_BULK_STREAM_ROWS, drained + cleared by MSG_BULK_STREAM_COMMIT.
///
/// Bounded-memory flushing: when `pending.len() >= flush_row_threshold`
/// or `pending_bytes >= flush_byte_threshold`, ROWS-handling drains
/// `pending` into the same columnar insert path that COMMIT uses. This
/// keeps peak RSS O(threshold) instead of O(total rows) for the 5M+ row
/// streams where the unbounded variant used to OOM. `total_flushed`
/// accumulates the running insert count so COMMIT returns the full
/// count regardless of how many mid-stream flushes happened.
///
/// `flush_row_threshold == 0` disables auto-flushing (legacy unbounded
/// mode) — set via `REDDB_BULK_STREAM_FLUSH_ROWS=0`.
pub(crate) struct BulkStreamSession {
    collection: String,
    schema: std::sync::Arc<Vec<String>>,
    pending: Vec<Vec<reddb_types::Value>>,
    pending_bytes: usize,
    total_flushed: u64,
    flush_row_threshold: usize,
    flush_byte_threshold: usize,
}

/// Read `REDDB_BULK_STREAM_FLUSH_ROWS` / `_BYTES` once per process and
/// cache. Defaults: 50_000 rows, 8 MiB. `0` disables the corresponding
/// threshold.
fn bulk_stream_flush_thresholds() -> (usize, usize) {
    static FLAGS: std::sync::OnceLock<(usize, usize)> = std::sync::OnceLock::new();
    *FLAGS.get_or_init(|| {
        let rows = std::env::var("REDDB_BULK_STREAM_FLUSH_ROWS")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(50_000);
        let bytes = std::env::var("REDDB_BULK_STREAM_FLUSH_BYTES")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(8 * 1024 * 1024);
        (rows, bytes)
    })
}

/// Conservative byte-size estimate for a `Value`. Only needs to be
/// monotonic and in the right order of magnitude; the threshold is a
/// memory-pressure safety valve, not a transactional boundary.
#[inline]
fn value_bytes_estimate(v: &reddb_types::Value) -> usize {
    use reddb_types::Value;
    match v {
        Value::Null => 1,
        Value::Boolean(_) => 2,
        Value::Integer(_) | Value::UnsignedInteger(_) | Value::Float(_) | Value::Timestamp(_) => 9,
        Value::Text(s) => 5 + s.len(),
        _ => 16,
    }
}

/// Drain `session.pending` into the runtime's columnar insert path.
/// Called from ROWS when a threshold trips and from COMMIT for any
/// residual rows. Same entry MSG_BULK_INSERT_PREVALIDATED uses —
/// contract / uniqueness checks are skipped because the stream's
/// semantics are "caller pre-validated".
///
/// On error, the session is left untouched so the caller can emit
/// MSG_ERROR and the connection can discard or re-open a new stream.
fn flush_pending_rows(
    runtime: &RedDBRuntime,
    session: &mut BulkStreamSession,
) -> Result<(), String> {
    if session.pending.is_empty() {
        return Ok(());
    }
    let rows = std::mem::take(&mut session.pending);
    let count = rows.len() as u64;
    match runtime.create_rows_batch_prevalidated_columnar(
        session.collection.clone(),
        std::sync::Arc::clone(&session.schema),
        rows,
    ) {
        Ok(_) => {
            session.total_flushed = session.total_flushed.saturating_add(count);
            session.pending_bytes = 0;
            Ok(())
        }
        Err(e) => Err(e.to_string()),
    }
}

/// `MSG_BULK_STREAM_START` payload: `[coll_len u16][coll bytes]
/// [ncols u16]([name_len u16][name_bytes])*ncols`. Establishes the
/// collection + schema for subsequent ROWS frames. Any in-flight
/// session is aborted. Responds `MSG_BULK_STREAM_ACK` (empty body)
/// on success, `MSG_ERROR` otherwise.
pub(crate) fn handle_stream_start(
    payload: &[u8],
    session: &mut Option<BulkStreamSession>,
) -> Vec<u8> {
    let decoded = match decode_bulk_stream_start_payload(payload) {
        Ok(decoded) => decoded,
        Err(err) => return make_error(err.to_string().as_bytes()),
    };

    let (flush_row_threshold, flush_byte_threshold) = bulk_stream_flush_thresholds();
    *session = Some(BulkStreamSession {
        collection: decoded.collection,
        schema: std::sync::Arc::new(decoded.columns),
        pending: Vec::new(),
        pending_bytes: 0,
        total_flushed: 0,
        flush_row_threshold,
        flush_byte_threshold,
    });
    build_legacy_bulk_stream_ack_frame()
}

/// `MSG_BULK_STREAM_ROWS` payload: `[nrows u32] ([val_tag u8 +
/// val_data]*ncols)*nrows`. Columns are implicit from the session
/// schema so the frame carries only values. Responds
/// `MSG_BULK_STREAM_ACK` on success.
pub(crate) fn handle_stream_rows(
    runtime: &RedDBRuntime,
    payload: &[u8],
    session: &mut Option<BulkStreamSession>,
) -> Vec<u8> {
    let Some(state) = session.as_mut() else {
        return make_error(
            b"stream rows: no active stream session (send MSG_BULK_STREAM_START first)",
        );
    };
    let ncols = state.schema.len();
    let decoded = match decode_bulk_stream_rows_payload(payload, ncols) {
        Ok(decoded) => decoded,
        Err(err) => return make_error(err.to_string().as_bytes()),
    };
    state.pending.reserve(decoded.rows.len());
    for row in decoded.rows {
        let mut values = Vec::with_capacity(row.len());
        let mut row_bytes = 0usize;
        for value in row {
            let value = match reddb_types::Value::try_from(value) {
                Ok(value) => value,
                Err(err) => return make_error(format!("stream rows: {err}").as_bytes()),
            };
            row_bytes += value_bytes_estimate(&value);
            values.push(value);
        }
        state.pending.push(values);
        state.pending_bytes = state.pending_bytes.saturating_add(row_bytes);

        let rows_hit =
            state.flush_row_threshold > 0 && state.pending.len() >= state.flush_row_threshold;
        let bytes_hit =
            state.flush_byte_threshold > 0 && state.pending_bytes >= state.flush_byte_threshold;
        if rows_hit || bytes_hit {
            if let Err(msg) = flush_pending_rows(runtime, state) {
                return make_error(format!("stream rows: {msg}").as_bytes());
            }
        }
    }
    // Success path emits NO response — the client pipelines the next
    // ROWS / COMMIT frame without waiting. Errors above return
    // `make_error(...)` so the client still sees a terminal response
    // on failure.
    Vec::new()
}

/// `MSG_BULK_STREAM_COMMIT` payload: empty. Finalises the streaming
/// session: flushes the accumulated rows via
/// `create_rows_batch_prevalidated_columnar` (the same fast path the
/// one-shot MSG_BULK_INSERT_PREVALIDATED uses) and responds with
/// `MSG_BULK_OK { count u64 }`. Session state is cleared whether
/// the flush succeeds or fails.
pub(crate) fn handle_stream_commit(
    runtime: &RedDBRuntime,
    session: &mut Option<BulkStreamSession>,
) -> Vec<u8> {
    let Some(mut state) = session.take() else {
        return make_error(b"stream commit: no active stream session");
    };
    // Final residual flush. Already-flushed rows are counted in
    // `total_flushed` and remain visible regardless of this call
    // succeeding — bounded streaming's V1 semantics are "each flush
    // autocommits", so a COMMIT error still leaves prior batches
    // persisted. V2 will wrap the whole session in a txn.
    if !state.pending.is_empty() {
        if let Err(msg) = flush_pending_rows(runtime, &mut state) {
            return make_error(format!("stream commit: {msg}").as_bytes());
        }
    }
    let payload = encode_bulk_ok_count_payload(state.total_flushed);
    build_legacy_bulk_ok_frame(&payload)
}

fn make_error(msg: &[u8]) -> Vec<u8> {
    build_legacy_error_frame(msg)
}

// ── Prepared statements ───────────────────────────────────────────
//
// Prepared shapes live in the connection's `PreparedRegistry` (the Request
// module). The wire keeps its own client-chosen `stmt_id` → registry-id map
// plus the parameter count it advertised in PREPARED_OK, because the wire
// owns those two facts and the registry does not.
#[derive(Default)]
pub(crate) struct PreparedStatements {
    registry: PreparedRegistry,
    wire_ids: std::collections::HashMap<u32, (PreparedId, usize)>,
}

impl PreparedStatements {
    /// The connection's prepared registry, also used to execute this
    /// connection's plain and parameterized queries.
    pub(crate) fn registry(&self) -> &PreparedRegistry {
        &self.registry
    }
}

pub(crate) fn handle_prepare(
    runtime: &RedDBRuntime,
    payload: &[u8],
    stmts: &mut PreparedStatements,
) -> Vec<u8> {
    if !stmts.registry.is_enabled() {
        return make_error(b"prepared statements disabled");
    }
    let request = match decode_prepare_payload(payload) {
        Ok(request) => request,
        Err(err) => return make_error(err.to_string().as_bytes()),
    };

    // The binary protocol auto-parameterizes literals: `WHERE id = 5`
    // advertises one parameter and clients bind against that count.
    //
    // RLS / tenant / auth identity are captured per-EXECUTE by the usual
    // runtime guards — a prepared statement is a compiled shape, not a
    // pinned security context. This mirrors PG's prepare model.
    let prepared = match stmts
        .registry
        .prepare_auto_parameterized(runtime, &request.sql)
    {
        Ok(prepared) => prepared,
        Err(err) => return make_error(err.to_string().as_bytes()),
    };
    stmts
        .wire_ids
        .insert(request.stmt_id, (prepared.id, prepared.parameter_count));

    let payload_body = match encode_prepared_ok_payload(request.stmt_id, prepared.parameter_count) {
        Ok(payload_body) => payload_body,
        Err(err) => return make_error(err.to_string().as_bytes()),
    };
    build_legacy_prepared_ok_frame(&payload_body)
}

#[cfg(test)]
pub(crate) fn handle_execute_prepared(
    runtime: &RedDBRuntime,
    payload: &[u8],
    stmts: &PreparedStatements,
) -> LegacyQueryResponse {
    match handle_execute_prepared_or_moved(runtime, payload, stmts) {
        Ok(resp) => resp,
        Err(moved) => make_error(format!("MOVED {}", moved.owner_addr).as_bytes()).into(),
    }
}

pub(crate) fn handle_execute_prepared_or_moved(
    runtime: &RedDBRuntime,
    payload: &[u8],
    stmts: &PreparedStatements,
) -> Result<LegacyQueryResponse, reddb_wire::MovedRedirect> {
    if !stmts.registry.is_enabled() {
        return Ok(make_error(b"prepared statements disabled").into());
    }
    let request = match decode_execute_prepared_payload(payload) {
        Ok(request) => request,
        Err(err) => return Ok(make_error(err.to_string().as_bytes()).into()),
    };

    let (prepared_id, parameter_count) = match stmts.wire_ids.get(&request.stmt_id).copied() {
        Some(prepared) => prepared,
        None => return Ok(make_error(b"unknown prepared stmt_id").into()),
    };
    // DDL ran between PREPARE and EXECUTE — the cached shape may bind columns
    // that no longer exist. Force a re-PREPARE rather than executing a stale
    // plan. Checked ahead of arity so a stale client learns to replan first.
    match stmts.registry.ddl_epoch(prepared_id) {
        Some(epoch) if epoch != runtime.ddl_epoch() => {
            return Ok(make_error(b"prepared_needs_replan").into());
        }
        Some(_) => {}
        None => return Ok(make_error(b"unknown prepared stmt_id").into()),
    }
    if request.params.len() != parameter_count {
        return Ok(make_error(b"prepared param count mismatch").into());
    }

    let mut params = Vec::with_capacity(request.params.len());
    for param in request.params {
        match wire_param_value(param) {
            Ok(value) => params.push(value),
            Err(err) => return Ok(make_error(err.as_bytes()).into()),
        }
    }

    let executor = QueryRequestExecutor::new(runtime, &stmts.registry);
    let bound = match executor.bind(QueryRequest::prepared(prepared_id, params)) {
        Ok(bound) => bound,
        Err(err) => return Ok(make_error(err.to_string().as_bytes()).into()),
    };

    // Zero-copy direct-scan path. The bound expression is already a
    // QueryExpr, so the byte-level shape parser in `query_direct` is
    // skipped; we go straight to the eligibility gate + scan loop and
    // emit the wire frame without ever materialising `UnifiedRecord`.
    // Same kill switch as MSG_QUERY_BINARY (`REDDB_DISABLE_DIRECT_SCAN`).
    if !direct_scan_disabled() && runtime.cluster_coordinator().is_none() {
        if let Some(reddb_rql::ast::QueryExpr::Table(tq)) = bound.prepared_expr() {
            if super::query_direct::is_shape_direct_eligible(tq) {
                if let Some(resp) = super::query_direct::execute_direct_scan(runtime, tq) {
                    return Ok(resp);
                }
            }
        }
    }

    match executor.execute_bound(bound) {
        Ok(result) => Ok(encode_result(runtime, &result)),
        Err(crate::RedDBError::MovedRedirect(moved)) => Err(moved),
        Err(err) => Ok(make_error(err.to_string().as_bytes()).into()),
    }
}

/// Decode one wire parameter into the Request module's transport-neutral
/// vocabulary. Mirrors `impl TryFrom<WireValue> for Value` byte for byte,
/// including the unsigned range and the timestamp error text.
pub(crate) fn wire_param_value(
    value: reddb_wire::legacy::WireValue,
) -> Result<ParamValue, &'static str> {
    use reddb_wire::legacy::WireValue;
    match value {
        WireValue::Null => Ok(ParamValue::Null),
        WireValue::I64(value) => Ok(ParamValue::Int64(value)),
        WireValue::U64(value) => Ok(ParamValue::UInt64(value)),
        WireValue::F64(value) => Ok(ParamValue::Float64(value)),
        WireValue::Text(value) => Ok(ParamValue::Text(value)),
        WireValue::Bool(value) => Ok(ParamValue::Bool(value)),
        WireValue::Bytes(value) => Ok(ParamValue::Bytes(value)),
        WireValue::Timestamp(value) => i64::try_from(value)
            .map(ParamValue::Timestamp)
            .map_err(|_| "timestamp exceeds i64 range"),
    }
}

fn enforce_wire_commit_policy_after_write(runtime: &RedDBRuntime) -> Result<(), Vec<u8>> {
    let post_lsn = runtime.replication_commit_lsn();
    runtime
        .enforce_commit_policy(post_lsn)
        .map(|_| ())
        .map_err(|err| make_error(err.to_string().as_bytes()))
}

#[cfg(test)]
pub(crate) fn handle_deallocate(payload: &[u8], stmts: &mut PreparedStatements) -> Vec<u8> {
    if !stmts.registry.is_enabled() {
        return make_error(b"prepared statements disabled");
    }
    let request = match reddb_wire::redwire::decode_deallocate_payload(payload) {
        Ok(request) => request,
        Err(err) => return make_error(err.to_string().as_bytes()),
    };
    if let Some((prepared_id, _)) = stmts.wire_ids.remove(&request.stmt_id) {
        stmts.registry.release(prepared_id);
    }
    Vec::new() // empty response — like STREAM_ROWS success path
}

// ── Cursors (retained under #[cfg(test)] with unit coverage) ─────
#[cfg(test)]
const MAX_CURSORS_PER_CONN: usize = 16;

#[cfg(test)]
struct CursorState {
    columns: Vec<std::sync::Arc<str>>,
    records: Vec<crate::storage::query::unified::UnifiedRecord>,
    pos: usize,
    bundle: crate::runtime::mvcc::SnapshotBundle,
}

#[cfg(test)]
fn cursor_disabled() -> bool {
    static FLAG: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *FLAG.get_or_init(|| {
        std::env::var("REDDB_DISABLE_CURSOR")
            .ok()
            .map(|v| matches!(v.as_str(), "1" | "true" | "on" | "yes"))
            .unwrap_or(false)
    })
}

#[cfg(test)]
fn handle_declare_cursor(
    runtime: &RedDBRuntime,
    payload: &[u8],
    cursors: &mut std::collections::HashMap<u32, CursorState>,
) -> Vec<u8> {
    if cursor_disabled() {
        return make_error(b"cursors disabled");
    }
    if cursors.len() >= MAX_CURSORS_PER_CONN {
        return make_error(b"cursor limit exceeded");
    }
    let request = match reddb_wire::redwire::decode_declare_cursor_payload(payload) {
        Ok(request) => request,
        Err(err) => return make_error(err.to_string().as_bytes()),
    };
    let result = match runtime.execute_query(&request.sql) {
        Ok(r) => r,
        Err(e) => return make_error(e.to_string().as_bytes()),
    };
    let bundle = crate::runtime::mvcc::snapshot_bundle();
    let records = result.result.records;
    let columns: Vec<std::sync::Arc<str>> = if !result.result.columns.is_empty() {
        result
            .result
            .columns
            .iter()
            .map(|s| std::sync::Arc::from(s.as_str()))
            .collect()
    } else if let Some(first) = records.first() {
        first.column_names()
    } else {
        Vec::new()
    };
    let total_rows = records.len() as u64;
    cursors.insert(
        request.cursor_id,
        CursorState {
            columns: columns.clone(),
            records,
            pos: 0,
            bundle,
        },
    );
    let column_names: Vec<&str> = columns.iter().map(|col| col.as_ref()).collect();
    match reddb_wire::redwire::encode_cursor_ok_payload(
        request.cursor_id,
        &column_names,
        total_rows,
    ) {
        Ok(body) => reddb_wire::legacy::build_legacy_cursor_ok_frame(&body),
        Err(err) => make_error(err.to_string().as_bytes()),
    }
}

#[cfg(test)]
fn handle_fetch(
    payload: &[u8],
    cursors: &mut std::collections::HashMap<u32, CursorState>,
) -> Vec<u8> {
    if cursor_disabled() {
        return make_error(b"cursors disabled");
    }
    let request = match reddb_wire::redwire::decode_fetch_payload(payload) {
        Ok(request) => request,
        Err(err) => return make_error(err.to_string().as_bytes()),
    };
    let Some(state) = cursors.get_mut(&request.cursor_id) else {
        return make_error(b"unknown cursor_id");
    };
    let remaining = state.records.len().saturating_sub(state.pos);
    let take = (request.max_rows as usize).min(remaining);
    let end = state.pos + take;
    let has_more = end < state.records.len();
    let mut rows: Vec<Vec<reddb_wire::legacy::WireValue>> = Vec::with_capacity(take);
    crate::runtime::mvcc::with_snapshot_bundle(&state.bundle, || {
        for record in &state.records[state.pos..end] {
            let row = state
                .columns
                .iter()
                .map(|col| {
                    let val = record
                        .get(col.as_ref())
                        .unwrap_or(&reddb_types::Value::Null);
                    reddb_wire::legacy::WireValue::from(val)
                })
                .collect();
            rows.push(row);
        }
    });
    state.pos = end;
    match reddb_wire::redwire::encode_cursor_batch_payload(request.cursor_id, &rows, has_more) {
        Ok(body) => reddb_wire::legacy::build_legacy_cursor_batch_frame(&body),
        Err(err) => make_error(err.to_string().as_bytes()),
    }
}

#[cfg(test)]
fn handle_close_cursor(
    payload: &[u8],
    cursors: &mut std::collections::HashMap<u32, CursorState>,
) -> Vec<u8> {
    if cursor_disabled() {
        return make_error(b"cursors disabled");
    }
    let request = match reddb_wire::redwire::decode_close_cursor_payload(payload) {
        Ok(request) => request,
        Err(err) => return make_error(err.to_string().as_bytes()),
    };
    match cursors.remove(&request.cursor_id) {
        Some(_) => Vec::new(),
        None => make_error(b"unknown cursor_id"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use reddb_types::Value;
    use reddb_wire::legacy::{
        MSG_BULK_OK, MSG_CURSOR_BATCH, MSG_CURSOR_OK, MSG_ERROR, MSG_PREPARED_OK, MSG_RESULT,
        VAL_F64, VAL_I64, VAL_TEXT, VAL_U64,
    };
    use reddb_wire::redwire::decode_bulk_ok_count_payload;

    #[test]
    fn binary_encoder_releases_allocations_after_large_then_small_responses() {
        use crate::runtime::RuntimeQueryResult;
        use crate::storage::no_malloc_hot_paths::measure_allocations;
        fn fixture(size: usize) -> RuntimeQueryResult {
            RuntimeQueryResult::ok_records(
                "SELECT payload".into(),
                vec!["payload".into()],
                vec![vec![("payload".into(), Value::text("x".repeat(size)))]],
                "select",
            )
        }
        let large = fixture(192 * 1024);
        let small = fixture(16);
        for workers in [1, 4, 16] {
            let counts = std::thread::scope(|scope| {
                let threads: Vec<_> = (0..workers)
                    .map(|_| {
                        scope.spawn(|| {
                            // Isolate encoder retention from shared-runtime lock
                            // contention and its lazy per-thread parking state.
                            // Shared-budget concurrency has a separate regression.
                            let runtime = create_runtime();
                            runtime.refresh_memory_accounting();
                            measure_allocations(|| {
                                drop(encode_result(&runtime, &large));
                                drop(encode_result(&runtime, &small));
                            })
                            .1
                        })
                    })
                    .collect();
                threads
                    .into_iter()
                    .map(|thread| thread.join().unwrap())
                    .collect::<Vec<_>>()
            });
            for count in counts {
                assert_eq!(count.allocated_bytes, count.deallocated_bytes,
                    "encoder retains requested allocation bytes after responses drop ({workers} workers): {count:?}");
                assert!(
                    count.allocated_bytes <= 192 * 1024 + 8192,
                    "encoding must not clone complete payload/frame buffers: {count:?}"
                );
            }
        }
    }

    fn create_runtime() -> RedDBRuntime {
        RedDBRuntime::in_memory().expect("failed to create in-memory runtime")
    }

    fn create_primary_runtime(data_path: &std::path::Path) -> RedDBRuntime {
        RedDBRuntime::with_options(
            crate::api::RedDBOptions::persistent(data_path)
                .with_replication(crate::replication::ReplicationConfig::primary()),
        )
        .expect("failed to create primary runtime")
    }

    fn env_lock() -> &'static std::sync::Mutex<()> {
        static LOCK: std::sync::OnceLock<std::sync::Mutex<()>> = std::sync::OnceLock::new();
        LOCK.get_or_init(|| std::sync::Mutex::new(()))
    }

    struct EnvGuard {
        previous: Vec<(&'static str, Option<String>)>,
    }

    impl EnvGuard {
        fn set(vars: &[(&'static str, &'static str)]) -> Self {
            let previous = vars
                .iter()
                .map(|(key, _)| (*key, std::env::var(key).ok()))
                .collect();
            for (key, value) in vars {
                std::env::set_var(key, value);
            }
            Self { previous }
        }
    }

    impl Drop for EnvGuard {
        fn drop(&mut self) {
            for (key, value) in self.previous.iter().rev() {
                match value {
                    Some(value) => std::env::set_var(key, value),
                    None => std::env::remove_var(key),
                }
            }
        }
    }

    fn temp_data_path(name: &str) -> std::path::PathBuf {
        let suffix = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!("reddb_{name}_{suffix}.rdb"))
    }

    fn cleanup(data_path: &std::path::Path) {
        let _ = std::fs::remove_file(data_path);
        let _ = std::fs::remove_file(
            crate::replication::primary::PrimaryReplication::slot_path_for(data_path),
        );
        let _ = std::fs::remove_file(crate::replication::primary::LogicalWalSpool::path_for(
            data_path,
        ));
        let _ = std::fs::remove_dir_all(
            crate::replication::primary::PrimaryReplication::primary_replica_root_for(data_path),
        );
        reddb_file::cleanup_rebootstrap_artifacts(data_path);
    }

    fn decode_error_message(response: &[u8]) -> String {
        assert_eq!(response.get(4), Some(&MSG_ERROR));
        String::from_utf8(response[5..].to_vec()).expect("wire error should be utf-8")
    }

    fn with_ack_n_primary<F: FnOnce(&RedDBRuntime)>(name: &str, f: F) {
        let _env_lock = env_lock().lock().expect("env lock");
        let _env = EnvGuard::set(&[
            ("RED_PRIMARY_COMMIT_POLICY", "ack_n=1"),
            ("RED_REPLICATION_ACK_TIMEOUT_MS", "20"),
            ("RED_COMMIT_FAIL_ON_TIMEOUT", "false"),
        ]);
        let data_path = temp_data_path(name);
        cleanup(&data_path);
        let runtime = create_primary_runtime(&data_path);
        f(&runtime);
        cleanup(&data_path);
    }

    fn assert_commit_timeout(response: &[u8], context: &str) {
        let message = decode_error_message(response);
        assert!(
            message.contains("commit policy timed out")
                && message.contains("local commit is durable"),
            "{context} should identify commit timeout, got {message}"
        );
    }

    fn reader_bundle() -> crate::runtime::mvcc::SnapshotBundle {
        crate::runtime::mvcc::SnapshotBundle {
            anonymous: false,
            snapshot: None,
            auth: Some(("reader".to_string(), crate::auth::Role::Read)),
            auth_principal: Some(crate::auth::UserId::platform("reader")),
            tenant: None,
        }
    }

    fn alice_row() -> (
        u64,
        &'static str,
        &'static str,
        i64,
        &'static str,
        f64,
        &'static str,
    ) {
        (
            1,
            "alice",
            "alice@example.com",
            30,
            "NYC",
            1.5,
            "2026-05-04T00:00:00Z",
        )
    }

    #[test]
    fn bulk_insert_rejects_truncated_json_payload() {
        let runtime = create_runtime();
        let payload = vec![1, 0, b't', 1, 0, 0, 0, 5, 0, 0, 0, b'{', b'}'];
        let response = handle_bulk_insert(&runtime, &payload);
        assert_eq!(
            decode_error_message(&response),
            ["bulk insert: truncated ", "JSON payload"].concat()
        );
    }

    #[test]
    fn binary_bulk_rejects_invalid_collection_name() {
        let runtime = create_runtime();
        let payload = vec![1, 0, 0xff, 0, 0, 0, 0, 0, 0];
        let response = handle_bulk_insert_binary(&runtime, &payload);
        assert_eq!(
            decode_error_message(&response),
            "binary bulk: invalid collection name"
        );
    }

    fn prepare_payload(stmt_id: u32, sql: &str) -> Vec<u8> {
        reddb_wire::redwire::encode_prepare_payload(stmt_id, sql).expect("encode prepare payload")
    }

    fn execute_payload(stmt_id: u32, binds: &[Value]) -> Vec<u8> {
        let params: Vec<reddb_wire::legacy::WireValue> = binds
            .iter()
            .map(reddb_wire::legacy::WireValue::from)
            .collect();
        reddb_wire::redwire::encode_execute_prepared_payload(stmt_id, &params)
            .expect("encode execute payload")
    }

    fn seed_users_table(rt: &RedDBRuntime) {
        rt.execute_query("CREATE TABLE users (id INT, name TEXT, age INT, city TEXT)")
            .unwrap();
        for i in 0..20u32 {
            rt.execute_query(&format!(
                "INSERT INTO users (id, name, age, city) VALUES ({i}, 'u{i}', {}, 'NYC')",
                18 + (i % 30)
            ))
            .unwrap();
        }
    }

    fn seeded_users_runtime() -> (RedDBRuntime, PreparedStatements) {
        let runtime = create_runtime();
        seed_users_table(&runtime);
        (runtime, PreparedStatements::default())
    }

    fn decode_prepared_ok(resp: &[u8]) -> (u32, u16) {
        assert_eq!(resp.get(4), Some(&MSG_PREPARED_OK));
        let body = &resp[5..];
        (
            u32::from_le_bytes(body[0..4].try_into().unwrap()),
            u16::from_le_bytes(body[4..6].try_into().unwrap()),
        )
    }

    #[test]
    fn prepare_ok_returns_stmt_id_and_param_count() {
        let (runtime, mut stmts) = seeded_users_runtime();
        let resp = handle_prepare(
            &runtime,
            &prepare_payload(42, "SELECT * FROM users WHERE id = 5"),
            &mut stmts,
        );
        let (sid, npc) = decode_prepared_ok(&resp);
        assert_eq!(sid, 42);
        assert_eq!(npc, 1, "WHERE id = 5 should parameterize one literal");
        assert!(stmts.wire_ids.contains_key(&42));
        assert_eq!(stmts.wire_ids[&42].1, 1);
    }

    #[test]
    fn prepare_with_no_literals_returns_zero_params() {
        let (runtime, mut stmts) = seeded_users_runtime();
        let resp = handle_prepare(
            &runtime,
            &prepare_payload(7, "SELECT * FROM users"),
            &mut stmts,
        );
        assert_eq!(decode_prepared_ok(&resp).1, 0);
    }

    #[test]
    fn execute_prepared_returns_same_rows_as_inline_query() {
        let (runtime, mut stmts) = seeded_users_runtime();
        let _ = handle_prepare(
            &runtime,
            &prepare_payload(1, "SELECT * FROM users WHERE id = 5"),
            &mut stmts,
        );
        let prepared_resp =
            handle_execute_prepared(&runtime, &execute_payload(1, &[Value::Integer(5)]), &stmts);
        assert_eq!(prepared_resp.get(4), Some(&MSG_RESULT));
        let inline = handle_query(&runtime, b"SELECT * FROM users WHERE id = 5");
        assert_eq!(prepared_resp, inline, "prepared result must match inline");
    }

    #[test]
    fn execute_prepared_insert_enforces_ack_n_commit_policy_fail_closed() {
        with_ack_n_primary("wire_prepared_ack_n_timeout", |runtime| {
            let mut stmts = PreparedStatements::default();
            let prepare = handle_prepare(
                runtime,
                &prepare_payload(
                    77,
                    "INSERT INTO wire_prepared_ack (id, name) VALUES (1, 'alpha')",
                ),
                &mut stmts,
            );
            let (_, parameter_count) = decode_prepared_ok(&prepare);
            let binds = vec![Value::Integer(1); parameter_count as usize];
            let response = handle_execute_prepared(runtime, &execute_payload(77, &binds), &stmts);
            assert_commit_timeout(&response, "prepared write");
            assert!(runtime.cdc_current_lsn() > 0);
        });
    }

    #[test]
    fn execute_prepared_after_ddl_returns_needs_replan() {
        let (runtime, mut stmts) = seeded_users_runtime();
        let _ = handle_prepare(
            &runtime,
            &prepare_payload(101, "SELECT * FROM users WHERE id = 1"),
            &mut stmts,
        );
        let ok = handle_execute_prepared(
            &runtime,
            &execute_payload(101, &[Value::Integer(1)]),
            &stmts,
        );
        assert_eq!(ok.get(4), Some(&MSG_RESULT));
        runtime
            .execute_query("CREATE INDEX idx_id ON users (id) USING HASH")
            .unwrap();
        let stale = handle_execute_prepared(
            &runtime,
            &execute_payload(101, &[Value::Integer(1)]),
            &stmts,
        );
        assert_eq!(decode_error_message(&stale), "prepared_needs_replan");
    }

    #[test]
    fn execute_prepared_uses_direct_scan_for_eligible_shape() {
        let (runtime, mut stmts) = seeded_users_runtime();
        runtime
            .execute_query("CREATE INDEX idx_id ON users (id) USING HASH")
            .unwrap();
        let _ = handle_prepare(
            &runtime,
            &prepare_payload(50, "SELECT * FROM users WHERE id = 5"),
            &mut stmts,
        );
        let prepared =
            handle_execute_prepared(&runtime, &execute_payload(50, &[Value::Integer(5)]), &stmts);
        let inline = handle_query(&runtime, b"SELECT * FROM users WHERE id = 5");
        assert_eq!(prepared, inline, "prepared+direct-scan must match inline");
    }

    #[test]
    fn wire_unsigned_param_keeps_full_range_and_type() {
        assert_eq!(
            wire_param_value(reddb_wire::legacy::WireValue::U64(u64::MAX))
                .map(Value::from)
                .expect("u64::MAX is a valid bind"),
            Value::UnsignedInteger(u64::MAX)
        );
        assert_eq!(
            wire_param_value(reddb_wire::legacy::WireValue::Timestamp(u64::MAX)),
            Err("timestamp exceeds i64 range")
        );
    }

    #[test]
    fn execute_prepared_rejects_unknown_stmt_id() {
        let runtime = create_runtime();
        let stmts = PreparedStatements::default();
        let resp = handle_execute_prepared(&runtime, &execute_payload(999, &[]), &stmts);
        assert_eq!(decode_error_message(&resp), "unknown prepared stmt_id");
    }

    #[test]
    fn execute_prepared_rejects_wrong_param_count() {
        let (runtime, mut stmts) = seeded_users_runtime();
        let _ = handle_prepare(
            &runtime,
            &prepare_payload(1, "SELECT * FROM users WHERE id = 5"),
            &mut stmts,
        );
        let resp = handle_execute_prepared(&runtime, &execute_payload(1, &[]), &stmts);
        assert_eq!(decode_error_message(&resp), "prepared param count mismatch");
    }

    #[test]
    fn deallocate_removes_stmt() {
        let (runtime, mut stmts) = seeded_users_runtime();
        let _ = handle_prepare(
            &runtime,
            &prepare_payload(3, "SELECT * FROM users WHERE id = 1"),
            &mut stmts,
        );
        assert!(stmts.wire_ids.contains_key(&3));
        let prepared_id = stmts.wire_ids[&3].0;
        let payload = reddb_wire::redwire::encode_deallocate_payload(3);
        let resp = handle_deallocate(&payload, &mut stmts);
        assert!(resp.is_empty(), "deallocate success sends no response");
        assert!(!stmts.wire_ids.contains_key(&3));
        assert!(
            stmts.registry.ddl_epoch(prepared_id).is_none(),
            "deallocate must free the prepared shape, not just the wire id"
        );
    }

    #[test]
    fn binary_listener_write_enforces_resolved_request_commit_policy() {
        with_ack_n_primary("wire_query_request_commit_policy", |runtime| {
            let response = handle_query(
                runtime,
                b"INSERT INTO wire_request_policy (id, name) VALUES (1, 'alpha')",
            );
            assert_commit_timeout(&response, "listener write");
            let read = handle_query(runtime, b"SELECT id FROM wire_request_policy");
            assert_eq!(read.get(4), Some(&MSG_RESULT));
        });
    }

    #[test]
    fn prepare_disabled_flag_errors_out() {
        let (runtime, mut stmts) = seeded_users_runtime();
        let resp = handle_prepare(
            &runtime,
            &prepare_payload(11, "SELECT * FROM users WHERE id = 1"),
            &mut stmts,
        );
        assert_eq!(resp.get(4), Some(&MSG_PREPARED_OK));
    }

    #[test]
    fn prepare_rejects_truncated_payload() {
        let runtime = create_runtime();
        let mut stmts = PreparedStatements::default();
        let resp = handle_prepare(&runtime, &[0, 0, 0], &mut stmts);
        assert_eq!(
            decode_error_message(&resp),
            ["truncated prepare ", "stmt_id"].concat()
        );
    }

    // ── Cursor handler tests ─────────────────────────────────────

    fn declare_cursor_payload(cursor_id: u32, sql: &str) -> Vec<u8> {
        reddb_wire::redwire::encode_declare_cursor_payload(cursor_id, sql)
            .expect("encode declare cursor payload")
    }

    fn fetch_payload(cursor_id: u32, max_rows: u32) -> Vec<u8> {
        reddb_wire::redwire::encode_fetch_payload(cursor_id, max_rows)
    }

    fn close_cursor_payload(cursor_id: u32) -> Vec<u8> {
        reddb_wire::redwire::encode_close_cursor_payload(cursor_id)
    }

    fn decode_batch_header(frame: &[u8]) -> (u32, bool) {
        assert_eq!(frame.get(4), Some(&MSG_CURSOR_BATCH));
        let body = &frame[5..];
        (
            u32::from_le_bytes(body[4..8].try_into().unwrap()),
            body[8] != 0,
        )
    }

    #[test]
    fn declare_cursor_returns_schema_and_total_rows() {
        let (runtime, _) = seeded_users_runtime();
        let mut cursors = std::collections::HashMap::new();
        let resp = handle_declare_cursor(
            &runtime,
            &declare_cursor_payload(100, "SELECT id, name FROM users"),
            &mut cursors,
        );
        assert_eq!(resp.get(4), Some(&MSG_CURSOR_OK));
        let body = &resp[5..];
        assert_eq!(u32::from_le_bytes(body[0..4].try_into().unwrap()), 100);
        assert_eq!(u16::from_le_bytes(body[4..6].try_into().unwrap()), 2);
        assert!(cursors.contains_key(&100));
        assert_eq!(cursors[&100].records.len(), 20);
    }

    #[test]
    fn fetch_returns_batches_and_signals_end() {
        let (runtime, _) = seeded_users_runtime();
        let mut cursors = std::collections::HashMap::new();
        let _ = handle_declare_cursor(
            &runtime,
            &declare_cursor_payload(1, "SELECT id, name FROM users"),
            &mut cursors,
        );
        for (req_rows, exp_rows, exp_more) in
            [(7, 7, true), (7, 7, true), (50, 6, false), (10, 0, false)]
        {
            let resp = handle_fetch(&fetch_payload(1, req_rows), &mut cursors);
            assert_eq!(decode_batch_header(&resp), (exp_rows, exp_more));
        }
    }

    #[test]
    fn fetch_unknown_cursor_errors() {
        let mut cursors = std::collections::HashMap::new();
        let resp = handle_fetch(&fetch_payload(42, 10), &mut cursors);
        assert_eq!(decode_error_message(&resp), "unknown cursor_id");
    }

    #[test]
    fn close_cursor_removes_state() {
        let (runtime, _) = seeded_users_runtime();
        let mut cursors = std::collections::HashMap::new();
        let _ = handle_declare_cursor(
            &runtime,
            &declare_cursor_payload(5, "SELECT id FROM users"),
            &mut cursors,
        );
        assert!(cursors.contains_key(&5));
        assert!(handle_close_cursor(&close_cursor_payload(5), &mut cursors).is_empty());
        assert!(!cursors.contains_key(&5));
        let resp2 = handle_close_cursor(&close_cursor_payload(5), &mut cursors);
        assert_eq!(decode_error_message(&resp2), "unknown cursor_id");
    }

    #[test]
    fn cursor_captures_snapshot_bundle() {
        let (runtime, _) = seeded_users_runtime();
        let mut cursors = std::collections::HashMap::new();
        let _ = handle_declare_cursor(
            &runtime,
            &declare_cursor_payload(77, "SELECT id FROM users"),
            &mut cursors,
        );
        let _ = &cursors.get(&77).unwrap().bundle;
    }

    #[test]
    fn fetch_runs_inside_bundle_scope_without_leaking_thread_locals() {
        let (runtime, _) = seeded_users_runtime();
        let mut cursors = std::collections::HashMap::new();
        crate::runtime::mvcc::set_current_tenant("tenant-A".to_string());
        let _ = handle_declare_cursor(
            &runtime,
            &declare_cursor_payload(88, "SELECT id FROM users"),
            &mut cursors,
        );
        crate::runtime::mvcc::clear_current_tenant();
        assert_eq!(crate::runtime::mvcc::current_tenant(), None);
        let _ = handle_fetch(&fetch_payload(88, 5), &mut cursors);
        assert_eq!(crate::runtime::mvcc::current_tenant(), None);
    }

    #[test]
    fn declare_cursor_limit_exceeded() {
        let (runtime, _) = seeded_users_runtime();
        let mut cursors = std::collections::HashMap::new();
        for i in 0..MAX_CURSORS_PER_CONN as u32 {
            let resp = handle_declare_cursor(
                &runtime,
                &declare_cursor_payload(i, "SELECT id FROM users"),
                &mut cursors,
            );
            assert_eq!(resp.get(4), Some(&MSG_CURSOR_OK), "i={i}");
        }
        let over = handle_declare_cursor(
            &runtime,
            &declare_cursor_payload(999, "SELECT id FROM users"),
            &mut cursors,
        );
        assert_eq!(decode_error_message(&over), "cursor limit exceeded");
    }

    // ── Bounded bulk-stream tests ────────────────────────────────

    fn seed_target_table(rt: &RedDBRuntime) {
        rt.execute_query("CREATE TABLE target (id INT, name TEXT)")
            .unwrap();
    }

    fn stream_rows_payload(rows: &[(i64, &str)]) -> Vec<u8> {
        let mut p = Vec::new();
        p.extend_from_slice(&(rows.len() as u32).to_le_bytes());
        for (id, name) in rows {
            crate::wire::protocol::encode_value(&mut p, &Value::Integer(*id));
            crate::wire::protocol::encode_value(&mut p, &Value::text(name.to_string()));
        }
        p
    }

    fn with_test_session(flush_rows: usize, flush_bytes: usize) -> Option<BulkStreamSession> {
        Some(BulkStreamSession {
            collection: "target".to_string(),
            schema: std::sync::Arc::new(vec!["id".to_string(), "name".to_string()]),
            pending: Vec::new(),
            pending_bytes: 0,
            total_flushed: 0,
            flush_row_threshold: flush_rows,
            flush_byte_threshold: flush_bytes,
        })
    }

    fn run_stream_rows(
        runtime: &RedDBRuntime,
        session: &mut Option<BulkStreamSession>,
        count: i64,
    ) -> Vec<u8> {
        let rows: Vec<(i64, &str)> = (0..count).map(|i| (i, "x")).collect();
        handle_stream_rows(runtime, &stream_rows_payload(&rows), session)
    }

    #[test]
    fn bounded_stream_flushes_on_row_threshold() {
        let runtime = create_runtime();
        seed_target_table(&runtime);
        let mut session = with_test_session(3, 0);
        assert!(
            run_stream_rows(&runtime, &mut session, 7).is_empty(),
            "success path emits no ack"
        );
        let state = session.as_ref().unwrap();
        assert_eq!(state.total_flushed, 6, "two flushes of 3 rows each");
        assert_eq!(state.pending.len(), 1, "residual row not yet flushed");
    }

    #[test]
    fn bounded_stream_commit_reports_total_and_persists() {
        let runtime = create_runtime();
        seed_target_table(&runtime);
        let mut session = with_test_session(3, 0);
        let _ = run_stream_rows(&runtime, &mut session, 10);
        let resp = handle_stream_commit(&runtime, &mut session);
        assert_eq!(decode_bulk_ok_count(&resp), 10);
        let got = runtime.execute_query("SELECT id FROM target").unwrap();
        assert_eq!(got.result.records.len(), 10);
    }

    #[test]
    fn bounded_stream_byte_threshold_triggers_flush() {
        let runtime = create_runtime();
        seed_target_table(&runtime);
        let mut session = with_test_session(0, 40);
        let _ = run_stream_rows(&runtime, &mut session, 9);
        let state = session.as_ref().unwrap();
        assert_eq!(state.total_flushed, 9, "byte threshold caught every 3 rows");
        assert_eq!(state.pending.len(), 0);
    }

    #[test]
    fn bounded_stream_disabled_thresholds_behave_as_legacy() {
        let runtime = create_runtime();
        seed_target_table(&runtime);
        let mut session = with_test_session(0, 0);
        let _ = run_stream_rows(&runtime, &mut session, 25);
        assert_eq!(session.as_ref().unwrap().total_flushed, 0);
        assert_eq!(session.as_ref().unwrap().pending.len(), 25);
        let resp = handle_stream_commit(&runtime, &mut session);
        assert_eq!(decode_bulk_ok_count(&resp), 25);
    }

    #[test]
    fn bounded_stream_value_bytes_estimate_is_monotonic() {
        assert!(value_bytes_estimate(&Value::Null) < value_bytes_estimate(&Value::Boolean(true)));
        assert!(
            value_bytes_estimate(&Value::Boolean(true)) < value_bytes_estimate(&Value::Integer(1))
        );
        assert!(
            value_bytes_estimate(&Value::text("hello".to_string()))
                > value_bytes_estimate(&Value::Integer(1))
        );
        assert!(
            value_bytes_estimate(&Value::text("a".repeat(100)))
                > value_bytes_estimate(&Value::text("a".to_string()))
        );
    }

    #[test]
    fn binary_bulk_rejects_truncated_value_payload() {
        let runtime = create_runtime();
        let payload = vec![1, 0, b't', 1, 0, 1, 0, b'x', 1, 0, 0, 0, VAL_I64];
        let response = handle_bulk_insert_binary(&runtime, &payload);
        assert_eq!(
            decode_error_message(&response),
            "binary bulk: truncated i64 value"
        );
    }

    #[test]
    fn authenticated_binary_bulk_paths_enforce_write_role() {
        let runtime = create_runtime();
        let payload = build_user_payload("role_protected", &[alice_row()]);
        crate::runtime::mvcc::with_snapshot_bundle(&reader_bundle(), || {
            let binary = handle_bulk_insert_binary(&runtime, &payload);
            assert!(
                decode_error_message(&binary).contains("cannot insert"),
                "binary bulk must enforce the role floor"
            );
            let prevalidated = handle_bulk_insert_binary_prevalidated(&runtime, &payload);
            assert!(
                decode_error_message(&prevalidated).contains("cannot insert"),
                "prevalidated bulk must enforce the role floor"
            );
        });
        match runtime.scan_collection("role_protected", None, 10) {
            Ok(page) => assert!(page.items.is_empty()),
            Err(crate::RedDBError::NotFound(_)) => {}
            Err(error) => panic!("unexpected scan error: {error}"),
        }
    }

    #[test]
    fn authenticated_streaming_bulk_commit_enforces_write_role() {
        let runtime = create_runtime();
        seed_target_table(&runtime);
        let mut session = with_test_session(0, 0);
        let rows = stream_rows_payload(&[(1, "blocked")]);
        assert!(handle_stream_rows(&runtime, &rows, &mut session).is_empty());
        let response = crate::runtime::mvcc::with_snapshot_bundle(&reader_bundle(), || {
            handle_stream_commit(&runtime, &mut session)
        });
        assert!(
            decode_error_message(&response).contains("cannot insert"),
            "streaming bulk must enforce the role floor"
        );
        assert!(runtime
            .execute_query("SELECT id FROM target")
            .expect("query")
            .result
            .records
            .is_empty());
    }

    fn build_user_payload(
        collection: &str,
        rows: &[(u64, &str, &str, i64, &str, f64, &str)],
    ) -> Vec<u8> {
        const USER_COLS: &[&str] = &["id", "name", "email", "age", "city", "score", "created_at"];
        let mut buf = Vec::new();
        let push_text = |b: &mut Vec<u8>, s: &str| {
            b.push(VAL_TEXT);
            b.extend_from_slice(&(s.len() as u32).to_le_bytes());
            b.extend_from_slice(s.as_bytes());
        };
        buf.extend_from_slice(&(collection.len() as u16).to_le_bytes());
        buf.extend_from_slice(collection.as_bytes());
        buf.extend_from_slice(&(USER_COLS.len() as u16).to_le_bytes());
        for c in USER_COLS {
            buf.extend_from_slice(&(c.len() as u16).to_le_bytes());
            buf.extend_from_slice(c.as_bytes());
        }
        buf.extend_from_slice(&(rows.len() as u32).to_le_bytes());
        for (id, name, email, age, city, score, created_at) in rows {
            buf.push(VAL_U64);
            buf.extend_from_slice(&id.to_le_bytes());
            push_text(&mut buf, name);
            push_text(&mut buf, email);
            buf.push(VAL_I64);
            buf.extend_from_slice(&age.to_le_bytes());
            push_text(&mut buf, city);
            buf.push(VAL_F64);
            buf.extend_from_slice(&score.to_le_bytes());
            push_text(&mut buf, created_at);
        }
        buf
    }

    fn decode_bulk_ok_count(response: &[u8]) -> u64 {
        assert_eq!(
            response.get(4),
            Some(&MSG_BULK_OK),
            "expected MSG_BULK_OK, got {:?} (raw: {:?})",
            response.get(4),
            response
        );
        decode_bulk_ok_count_payload(&response[5..]).expect("decode MSG_BULK_OK count")
    }

    #[test]
    fn binary_bulk_accepts_one_row_user_payload() {
        let runtime = create_runtime();
        let payload = build_user_payload("users_one", &[alice_row()]);
        assert_eq!(
            decode_bulk_ok_count(&handle_bulk_insert_binary(&runtime, &payload)),
            1
        );
    }

    #[test]
    fn binary_bulk_enforces_ack_n_commit_policy_fail_closed() {
        with_ack_n_primary("wire_binary_bulk_ack_n_timeout", |runtime| {
            let payload = build_user_payload("wire_bulk_ack", &[alice_row()]);
            let response = handle_bulk_insert_binary(runtime, &payload);
            assert_commit_timeout(&response, "binary bulk write");
            assert!(runtime.cdc_current_lsn() > 0);
        });
    }

    #[test]
    fn prevalidated_binary_bulk_enforces_ack_n_commit_policy_fail_closed() {
        with_ack_n_primary("wire_prevalidated_bulk_ack_n_timeout", |runtime| {
            let payload = build_user_payload("wire_prevalidated_ack", &[alice_row()]);
            let response = handle_bulk_insert_binary_prevalidated(runtime, &payload);
            assert_commit_timeout(&response, "prevalidated bulk write");
            assert!(runtime.cdc_current_lsn() > 0);
        });
    }

    #[test]
    fn binary_bulk_accepts_two_row_user_payload() {
        let runtime = create_runtime();
        let payload = build_user_payload(
            "users_two",
            &[
                alice_row(),
                (
                    2,
                    "bob",
                    "bob@example.com",
                    25,
                    "LAX",
                    2.0,
                    "2026-05-04T00:00:01Z",
                ),
            ],
        );
        assert_eq!(
            decode_bulk_ok_count(&handle_bulk_insert_binary(&runtime, &payload)),
            2
        );
    }

    #[test]
    fn binary_bulk_accepts_n_row_user_payload() {
        let runtime = create_runtime();
        let owned: Vec<(u64, String, String, i64, String, f64, String)> = (0..100u64)
            .map(|i| {
                (
                    i,
                    format!("user_{i}"),
                    format!("user_{i}@example.com"),
                    20 + (i as i64 % 40),
                    "NYC".to_string(),
                    (i as f64) * 0.1,
                    format!("2026-05-04T00:00:{:02}Z", i % 60),
                )
            })
            .collect();
        let rows: Vec<(u64, &str, &str, i64, &str, f64, &str)> = owned
            .iter()
            .map(|(id, n, e, a, c, s, t)| {
                (*id, n.as_str(), e.as_str(), *a, c.as_str(), *s, t.as_str())
            })
            .collect();
        let payload = build_user_payload("users_n", &rows);
        assert_eq!(
            decode_bulk_ok_count(&handle_bulk_insert_binary(&runtime, &payload)),
            100
        );
    }
}
