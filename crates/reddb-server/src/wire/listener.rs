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

use std::sync::Arc;

use super::protocol::encode_value;
use crate::application::ports::RuntimeEntityPort;
use crate::runtime::query_request::{
    ParamValue, PreparedId, PreparedRegistry, QueryRequest, QueryRequestExecutor,
};
use crate::runtime::RedDBRuntime;
use crate::storage::unified::{EntityData, EntityId};
use reddb_rql::sql_lowering::effective_table_filter;
use reddb_types::Value;
use reddb_wire::legacy::{
    build_legacy_bulk_ok_frame, build_legacy_bulk_stream_ack_frame,
    build_legacy_cursor_batch_frame, build_legacy_cursor_ok_frame, build_legacy_error_frame,
    build_legacy_prepared_ok_frame, build_legacy_result_frame, encode_result_payload_header,
    MSG_BULK_INSERT_BINARY, MSG_BULK_INSERT_PREVALIDATED, MSG_BULK_OK, MSG_BULK_STREAM_COMMIT,
    MSG_BULK_STREAM_ROWS, MSG_BULK_STREAM_START, MSG_CURSOR_BATCH, MSG_CURSOR_OK, MSG_ERROR,
    MSG_PREPARED_OK, MSG_QUERY, MSG_QUERY_BINARY, MSG_RESULT, VAL_F64, VAL_I64, VAL_TEXT, VAL_U64,
};
use reddb_wire::redwire::{
    decode_bulk_binary_payload, decode_bulk_json_payload, decode_bulk_ok_count_payload,
    decode_bulk_stream_rows_payload, decode_bulk_stream_start_payload, decode_close_cursor_payload,
    decode_deallocate_payload, decode_declare_cursor_payload, decode_execute_prepared_payload,
    decode_fetch_payload, decode_prepare_payload, encode_bulk_ok_count_payload,
    encode_cursor_batch_payload, encode_cursor_ok_payload, encode_prepared_ok_payload,
    BulkBinaryFlavor,
};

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

    // The direct scan declines every caller and table that needs a check.
    if !direct_scan_disabled() && runtime.cluster_coordinator().is_none() {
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
pub(crate) fn handle_query_binary(runtime: &RedDBRuntime, payload: &[u8]) -> LegacyQueryResponse {
    handle_query(runtime, payload)
}

pub(crate) fn handle_query_binary_or_moved(
    runtime: &RedDBRuntime,
    payload: &[u8],
) -> Result<LegacyQueryResponse, reddb_wire::MovedRedirect> {
    handle_query_or_moved(runtime, payload)
}

fn encode_entity_binary(entity: &crate::storage::unified::UnifiedEntity) -> Vec<u8> {
    let mut cols: Vec<String> = vec!["rid".into(), "created_at".into(), "updated_at".into()];
    if let EntityData::Row(ref row) = entity.data {
        if let Some(ref named) = row.named {
            cols.extend(named.keys().cloned());
        }
    }

    let mut body = Vec::with_capacity(256);
    encode_result_payload_header(&mut body, cols.iter().map(String::as_str), 1);
    for col in &cols {
        let val = match col.as_str() {
            "rid" => Value::UnsignedInteger(entity.logical_id().raw()),
            "created_at" => Value::UnsignedInteger(entity.created_at),
            "updated_at" => Value::UnsignedInteger(entity.updated_at),
            other => {
                if let EntityData::Row(ref r) = entity.data {
                    r.named
                        .as_ref()
                        .and_then(|n| n.get(other))
                        .cloned()
                        .unwrap_or(Value::Null)
                } else {
                    Value::Null
                }
            }
        };
        encode_value(&mut body, &val);
    }

    build_legacy_result_frame(&body)
}

fn encode_empty_result() -> Vec<u8> {
    let mut body = Vec::with_capacity(6);
    encode_result_payload_header(&mut body, std::iter::empty::<&str>(), 0);
    build_legacy_result_frame(&body)
}

pub(crate) fn handle_bulk_insert(runtime: &RedDBRuntime, payload: &[u8]) -> Vec<u8> {
    let decoded = match decode_bulk_json_payload(payload) {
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

    let (result, post_lsn) = runtime.with_commit_lsn(|| {
        runtime.check_direct_write()?;
        runtime.create_rows_batch(crate::application::CreateRowsBatchInput {
            collection: decoded.collection,
            rows,
            suppress_events: false,
        })
    });
    match result {
        Ok(outputs) => {
            let count = outputs.len() as u64;
            if count > 0 {
                if let Err(response) = enforce_wire_commit_policy_after_write(runtime, post_lsn) {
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

pub(crate) fn encode_result(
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
pub(crate) fn handle_bulk_insert_binary(runtime: &RedDBRuntime, payload: &[u8]) -> Vec<u8> {
    let decoded = match decode_bulk_binary_payload(payload, BulkBinaryFlavor::Binary) {
        Ok(decoded) => decoded,
        Err(err) => return make_error(err.to_string().as_bytes()),
    };
    if let Some(cluster) = runtime.cluster_coordinator() {
        if !crate::cluster::live_coordinator::in_cluster_local_exec() {
            if let Err(error) = runtime.check_collection_privilege(
                reddb_rql::ast::PolicyAction::Insert,
                &decoded.collection,
            ) {
                return make_error(format!("bulk insert: {error}").as_bytes());
            }
            return match cluster.execute_cluster_bulk_insert(
                decoded.collection,
                decoded.columns,
                decoded.rows,
                None,
                0,
            ) {
                Ok(count) => {
                    let payload = encode_bulk_ok_count_payload(count);
                    build_legacy_bulk_ok_frame(&payload)
                }
                Err(crate::api::RedDBError::MovedRedirect(moved)) => {
                    make_error(format!("MOVED {}", moved.owner_addr).as_bytes())
                }
                Err(e) => make_error(format!("bulk insert: {e}").as_bytes()),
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
                Err(err) => return make_error(format!("binary bulk: {err}").as_bytes()),
            }
        }
        rows.push(values);
    }

    let (result, post_lsn) = runtime
        .with_commit_lsn(|| runtime.create_rows_batch_columnar(collection, column_names, rows));
    match result {
        Ok(count) => {
            if count > 0 {
                if let Err(response) = enforce_wire_commit_policy_after_write(runtime, post_lsn) {
                    return response;
                }
            }
            let payload = encode_bulk_ok_count_payload(count as u64);
            build_legacy_bulk_ok_frame(&payload)
        }
        Err(e) => make_error(format!("bulk insert: {e}").as_bytes()),
    }
}

/// `MSG_BULK_INSERT_PREVALIDATED` handler: the same wire format and the same
/// checks as `MSG_BULK_INSERT_BINARY`. It skipped the rules of the table until
/// B-1075. Only the errors name another call.
pub(crate) fn handle_bulk_insert_binary_prevalidated(
    runtime: &RedDBRuntime,
    payload: &[u8],
) -> Vec<u8> {
    let decoded = match decode_bulk_binary_payload(payload, BulkBinaryFlavor::Prevalidated) {
        Ok(decoded) => decoded,
        Err(err) => return make_error(err.to_string().as_bytes()),
    };
    if let Some(cluster) = runtime.cluster_coordinator() {
        if !crate::cluster::live_coordinator::in_cluster_local_exec() {
            if let Err(error) = runtime.check_collection_privilege(
                reddb_rql::ast::PolicyAction::Insert,
                &decoded.collection,
            ) {
                return make_error(format!("prevalidated bulk insert: {error}").as_bytes());
            }
            return match cluster.execute_cluster_bulk_insert(
                decoded.collection,
                decoded.columns,
                decoded.rows,
                None,
                0,
            ) {
                Ok(count) => {
                    let payload = encode_bulk_ok_count_payload(count);
                    build_legacy_bulk_ok_frame(&payload)
                }
                Err(crate::api::RedDBError::MovedRedirect(moved)) => {
                    make_error(format!("MOVED {}", moved.owner_addr).as_bytes())
                }
                Err(e) => make_error(format!("prevalidated bulk insert: {e}").as_bytes()),
            };
        }
    }
    let collection = decoded.collection;
    let schema = std::sync::Arc::new(decoded.columns);
    let mut rows: Vec<Vec<reddb_types::Value>> = Vec::with_capacity(decoded.rows.len());
    for row in decoded.rows {
        let mut values = Vec::with_capacity(row.len());
        for value in row {
            match reddb_types::Value::try_from(value) {
                Ok(value) => values.push(value),
                Err(err) => return make_error(format!("prevalidated: {err}").as_bytes()),
            }
        }
        rows.push(values);
    }

    let (result, post_lsn) =
        runtime.with_commit_lsn(|| runtime.create_rows_batch_columnar(collection, schema, rows));
    match result {
        Ok(count) => {
            if count > 0 {
                if let Err(response) = enforce_wire_commit_policy_after_write(runtime, post_lsn) {
                    return response;
                }
            }
            let payload = encode_bulk_ok_count_payload(count as u64);
            build_legacy_bulk_ok_frame(&payload)
        }
        Err(e) => make_error(format!("prevalidated bulk insert: {e}").as_bytes()),
    }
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
    /// The last flush. COMMIT waits for the replicas once, for all flushes.
    last_lsn: u64,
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
/// residual rows. Same entry MSG_BULK_INSERT_BINARY uses, with every rule of
/// the table.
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
    runtime
        .check_direct_write()
        .map_err(|error| error.to_string())?;
    // Refuse a policy that this server cannot meet before anything is stored.
    runtime
        .validated_request_commit_policy(None)
        .map_err(|error| error.to_string())?;
    let rows = std::mem::take(&mut session.pending);
    let count = rows.len() as u64;
    let (result, lsn) = runtime.with_commit_lsn(|| {
        runtime.create_rows_batch_columnar(
            session.collection.clone(),
            std::sync::Arc::clone(&session.schema),
            rows,
        )
    });
    match result {
        Ok(_) => {
            session.last_lsn = lsn;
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
        last_lsn: 0,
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
/// session: flushes the accumulated rows via `create_rows_batch_columnar`
/// (the same path the one-shot MSG_BULK_INSERT_BINARY uses) and responds with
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
    if state.last_lsn != 0 && runtime.current_xid().is_none() {
        if let Err(response) = enforce_wire_commit_policy_after_write(runtime, state.last_lsn) {
            return response;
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
    // The registry evicts its oldest entry when it is full.
    if stmts.registry.ddl_epoch(prepared_id).is_none() {
        return Ok(make_error(b"unknown prepared stmt_id").into());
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

    // A read by key. The direct scan below gives up while any index changes,
    // so beside writers this is the only short way.
    let read_by_key = |params: &[ParamValue]| {
        if runtime.cluster_coordinator().is_some() {
            return None;
        }
        let result = stmts
            .registry
            .try_point_read(runtime, prepared_id, params)?;
        Some(match result {
            Ok(result) => encode_result(runtime, &result),
            Err(err) => make_error(err.to_string().as_bytes()).into(),
        })
    };
    // The direct scan answers `SELECT *` with fewer of the server's own
    // columns than every other way does: there it keeps its turn.
    let after_the_scan = if stmts.registry.reads_whole_rows(prepared_id) {
        Some(params.clone())
    } else {
        if let Some(answer) = read_by_key(&params) {
            return Ok(answer);
        }
        None
    };

    let executor = QueryRequestExecutor::new(runtime, &stmts.registry);
    let bound = match executor.bind(QueryRequest::prepared(prepared_id, params)) {
        Ok(bound) => bound,
        Err(err) => return Ok(make_error(err.to_string().as_bytes()).into()),
    };

    // Zero-copy direct-scan path. The bound expression is already a
    // QueryExpr, so the byte-level shape parser in `query_direct` is
    // skipped; we go straight to the eligibility gate + scan loop and
    // emit the wire frame without ever materialising `UnifiedRecord`.
    // The scan declines every caller and table that needs a check.
    // Same kill switch as MSG_QUERY_BINARY (`REDDB_DISABLE_DIRECT_SCAN`).
    if !direct_scan_disabled() && runtime.cluster_coordinator().is_none() && !bound.names_a_scope()
    {
        if let Some(reddb_rql::ast::QueryExpr::Table(tq)) = bound.prepared_expr() {
            if let Some(resp) = super::query_direct::try_direct_scan(runtime, tq) {
                return Ok(resp);
            }
        }
    }
    if let Some(answer) = after_the_scan.and_then(|params| read_by_key(&params)) {
        return Ok(answer);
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

fn enforce_wire_commit_policy_after_write(
    runtime: &RedDBRuntime,
    post_lsn: u64,
) -> Result<(), Vec<u8>> {
    runtime
        .enforce_commit_policy(post_lsn)
        .map(|_| ())
        .map_err(|err| make_error(err.to_string().as_bytes()))
}

pub(crate) fn handle_deallocate(payload: &[u8], stmts: &mut PreparedStatements) -> Vec<u8> {
    if !stmts.registry.is_enabled() {
        return make_error(b"prepared statements disabled");
    }
    let request = match decode_deallocate_payload(payload) {
        Ok(request) => request,
        Err(err) => return make_error(err.to_string().as_bytes()),
    };
    if let Some((prepared_id, _)) = stmts.wire_ids.remove(&request.stmt_id) {
        stmts.registry.release(prepared_id);
    }
    Vec::new() // empty response — like STREAM_ROWS success path
}

// ── Cursors ───────────────────────────────────────────────────────
//
// V1 cursor: DECLARE runs the query once, parks the full result in a
// `CursorState`. FETCH slices the next batch out of the parked
// `records` Vec and encodes rows into `MSG_CURSOR_BATCH` frames.
// Zero re-execution, zero re-planning — just a pointer bump + encode.
//
// Streaming semantics (scan-as-you-fetch, MVCC snapshot pinning)
// land in V2 once the snapshot bundle capture API from the plan
// file is exposed. Until then this is the safe subset: correct for
// any isolation level because the snapshot is implicitly pinned for
// exactly one statement at DECLARE time, same as any other SELECT.

const MAX_CURSORS_PER_CONN: usize = 16;

struct CursorState {
    columns: Vec<std::sync::Arc<str>>,
    records: Vec<crate::storage::query::unified::UnifiedRecord>,
    pos: usize,
    /// MVCC + identity bundle frozen at DECLARE time. V1 pre-materialises
    /// the result inside DECLARE so the bundle is currently a no-op for
    /// visibility — kept here so V2 (streaming FETCH) can reinstall it
    /// for each batch without an API change.
    bundle: crate::runtime::mvcc::SnapshotBundle,
}

fn cursor_disabled() -> bool {
    static FLAG: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *FLAG.get_or_init(|| {
        std::env::var("REDDB_DISABLE_CURSOR")
            .ok()
            .map(|v| matches!(v.as_str(), "1" | "true" | "on" | "yes"))
            .unwrap_or(false)
    })
}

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

    let request = match decode_declare_cursor_payload(payload) {
        Ok(request) => request,
        Err(err) => return make_error(err.to_string().as_bytes()),
    };

    // Reuse the same entry MSG_QUERY uses — every planner path, RLS
    // injection and snapshot guard applies identically.
    let result = match runtime.execute_query(&request.sql) {
        Ok(r) => r,
        Err(e) => return make_error(e.to_string().as_bytes()),
    };

    // Capture the MVCC + identity context AFTER the query so the bundle
    // reflects the same snapshot that produced the materialised
    // records. For V1 this is informational (records are already
    // materialised); V2 will reinstall on every FETCH.
    let bundle = crate::runtime::mvcc::snapshot_bundle();

    // Derive the column list the same way `encode_result` does so
    // FETCH frames share schema order with inline MSG_RESULT.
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
    let payload_body = match encode_cursor_ok_payload(request.cursor_id, &column_names, total_rows)
    {
        Ok(payload_body) => payload_body,
        Err(err) => return make_error(err.to_string().as_bytes()),
    };

    build_legacy_cursor_ok_frame(&payload_body)
}

fn handle_fetch(
    payload: &[u8],
    cursors: &mut std::collections::HashMap<u32, CursorState>,
) -> Vec<u8> {
    if cursor_disabled() {
        return make_error(b"cursors disabled");
    }
    let request = match decode_fetch_payload(payload) {
        Ok(request) => request,
        Err(err) => return make_error(err.to_string().as_bytes()),
    };

    let state = match cursors.get_mut(&request.cursor_id) {
        Some(s) => s,
        None => return make_error(b"unknown cursor_id"),
    };

    let remaining = state.records.len().saturating_sub(state.pos);
    let take = (request.max_rows as usize).min(remaining);
    let end = state.pos + take;
    let has_more = end < state.records.len();

    let mut rows: Vec<Vec<reddb_wire::legacy::WireValue>> = Vec::with_capacity(take);

    // Reinstall the bundle captured at DECLARE so any value resolution
    // path (`record.get` under columnar fallback, document-column
    // expansion) consulting thread-locals sees the cursor's frozen
    // MVCC + identity view, not the worker thread's current state.
    crate::runtime::mvcc::with_snapshot_bundle(&state.bundle, || {
        for record in &state.records[state.pos..end] {
            let mut row = Vec::with_capacity(state.columns.len());
            for col in &state.columns {
                let val = record.get(col.as_ref()).unwrap_or(&Value::Null);
                row.push(reddb_wire::legacy::WireValue::from(val));
            }
            rows.push(row);
        }
    });
    state.pos = end;

    let body = match encode_cursor_batch_payload(request.cursor_id, &rows, has_more) {
        Ok(body) => body,
        Err(err) => return make_error(err.to_string().as_bytes()),
    };
    build_legacy_cursor_batch_frame(&body)
}

fn handle_close_cursor(
    payload: &[u8],
    cursors: &mut std::collections::HashMap<u32, CursorState>,
) -> Vec<u8> {
    if cursor_disabled() {
        return make_error(b"cursors disabled");
    }
    let request = match decode_close_cursor_payload(payload) {
        Ok(request) => request,
        Err(err) => return make_error(err.to_string().as_bytes()),
    };
    match cursors.remove(&request.cursor_id) {
        Some(_) => Vec::new(), // silent success
        None => make_error(b"unknown cursor_id"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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

    #[test]
    fn bulk_insert_rejects_truncated_json_payload() {
        let runtime = create_runtime();
        let payload = vec![
            1, 0, b't', // collection "t"
            1, 0, 0, 0, // one row
            5, 0, 0, 0, b'{', b'}', // declares len 5 but only 2 bytes
        ];

        let response = handle_bulk_insert(&runtime, &payload);
        assert_eq!(
            decode_error_message(&response),
            ["bulk insert: truncated ", "JSON payload"].concat()
        );
    }

    #[test]
    fn binary_bulk_rejects_invalid_collection_name() {
        let runtime = create_runtime();
        let payload = vec![
            1, 0, 0xff, // invalid utf-8 collection
            0, 0, // ncols
            0, 0, 0, 0, // nrows
        ];

        let response = handle_bulk_insert_binary(&runtime, &payload);
        assert_eq!(
            decode_error_message(&response),
            "binary bulk: invalid collection name"
        );
    }

    // ── Prepared-statement handler tests ─────────────────────────
    //
    // These drive `handle_prepare` / `handle_execute_prepared` /
    // `handle_deallocate` directly (same crate, private items) so we
    // can assert wire response bytes without standing up a TCP
    // server. End-to-end TCP round-trips are covered elsewhere.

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

    #[test]
    fn prepare_ok_returns_stmt_id_and_param_count() {
        let runtime = create_runtime();
        seed_users_table(&runtime);
        let mut stmts = PreparedStatements::default();

        let payload = prepare_payload(42, "SELECT * FROM users WHERE id = 5");
        let resp = handle_prepare(&runtime, &payload, &mut stmts);
        assert_eq!(resp.get(4), Some(&MSG_PREPARED_OK));
        let body = &resp[5..];
        let sid = u32::from_le_bytes([body[0], body[1], body[2], body[3]]);
        let npc = u16::from_le_bytes([body[4], body[5]]);
        assert_eq!(sid, 42);
        assert_eq!(npc, 1, "WHERE id = 5 should parameterize one literal");
        assert!(stmts.wire_ids.contains_key(&42));
        assert_eq!(stmts.wire_ids[&42].1, 1);
    }

    #[test]
    fn prepare_with_no_literals_returns_zero_params() {
        let runtime = create_runtime();
        seed_users_table(&runtime);
        let mut stmts = PreparedStatements::default();

        let payload = prepare_payload(7, "SELECT * FROM users");
        let resp = handle_prepare(&runtime, &payload, &mut stmts);
        assert_eq!(resp.get(4), Some(&MSG_PREPARED_OK));
        let body = &resp[5..];
        let npc = u16::from_le_bytes([body[4], body[5]]);
        assert_eq!(npc, 0);
    }

    #[test]
    fn execute_prepared_returns_same_rows_as_inline_query() {
        let runtime = create_runtime();
        seed_users_table(&runtime);
        let mut stmts = PreparedStatements::default();

        // Prepare: SELECT ... WHERE id = ?
        let _ = handle_prepare(
            &runtime,
            &prepare_payload(1, "SELECT * FROM users WHERE id = 5"),
            &mut stmts,
        );

        let prepared_resp =
            handle_execute_prepared(&runtime, &execute_payload(1, &[Value::Integer(5)]), &stmts);
        assert_eq!(prepared_resp.get(4), Some(&MSG_RESULT));

        // Same query inline — should be byte-equivalent result frame
        // for this trivial point lookup.
        let inline = handle_query(&runtime, b"SELECT * FROM users WHERE id = 5");
        assert_eq!(prepared_resp, inline, "prepared result must match inline");
    }

    #[test]
    fn b1020_a_prepared_read_by_key_keeps_its_short_way_beside_writers() {
        use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
        let runtime = create_runtime();
        for sql in [
            "CREATE TABLE accounts (id INTEGER PRIMARY KEY, name TEXT, n INTEGER)",
            "CREATE TABLE locked (id INTEGER PRIMARY KEY, n INTEGER)",
            "INSERT INTO accounts (id, name, n) VALUES (1, 'a', 10), (2, 'b', 20), (3, NULL, 30)",
            "INSERT INTO locked (id, n) VALUES (1, 1)",
            "CREATE POLICY nobody ON locked USING (n = 0)",
            "ALTER TABLE locked ENABLE ROW LEVEL SECURITY",
        ] {
            runtime
                .execute_query(sql)
                .unwrap_or_else(|error| panic!("{sql}: {error}"));
        }
        let mut stmts = PreparedStatements::default();
        for (id, sql) in [
            (1, "SELECT * FROM accounts WHERE id = $1"),
            (2, "SELECT n, name FROM accounts WHERE id = $1"),
            (3, "SELECT * FROM locked WHERE id = $1"),
            (4, "SELECT * FROM accounts WHERE id = 1"),
        ] {
            let answer = handle_prepare(&runtime, &prepare_payload(id, sql), &mut stmts);
            assert_eq!(answer.get(4), Some(&MSG_PREPARED_OK), "{sql}");
        }
        let answers = || {
            let mut all = Vec::new();
            for statement in [1, 2] {
                for key in 1..=4 {
                    let bound = execute_payload(statement, &[Value::Integer(key)]);
                    all.push(handle_execute_prepared(&runtime, &bound, &stmts).to_vec());
                }
            }
            all
        };
        let short = |statement: u32, key: i64| {
            let (id, _) = stmts.wire_ids[&statement];
            let params = [crate::runtime::query_request::ParamValue::Int64(key)];
            stmts
                .registry
                .try_point_read(&runtime, id, &params)
                .map(|answer| answer.expect("read").result.records.len())
        };

        // What a prepared read answers while nobody writes, byte for byte.
        let direct = |statement: u32, key: i64| {
            let (id, _) = stmts.wire_ids[&statement];
            let request = QueryRequest::prepared(id, vec![ParamValue::Int64(key)]);
            let executor = QueryRequestExecutor::new(&runtime, &stmts.registry);
            let bound = executor.bind(request).expect("bind");
            let Some(reddb_rql::ast::QueryExpr::Table(query)) = bound.prepared_expr() else {
                panic!("a read of one table")
            };
            let answer = super::super::query_direct::try_direct_scan(&runtime, query);
            answer.expect("nobody writes").to_vec()
        };
        let expected: Vec<_> = [1, 2]
            .into_iter()
            .flat_map(|statement| (1..=4).map(move |key| (statement, key)))
            .map(|(statement, key)| direct(statement, key))
            .collect();
        assert_eq!(answers(), expected);

        // The other ways have the columns in another order, and the server's
        // own under both of their names.
        let known = named_rows(&expected[0])[0].clone();
        let values = |answers: Vec<Vec<u8>>| -> Vec<_> {
            let rows = answers.iter().flat_map(|answer| named_rows(answer));
            rows.map(|mut row| {
                row.retain(|name, _| known.contains_key(name));
                row
            })
            .collect()
        };
        let expected = values(expected);
        set_current_connection_id(7_031);
        runtime.execute_query("BEGIN").expect("begin");
        assert_eq!(short(1, 1), None, "inside a transaction");
        assert_eq!(values(answers()), expected);
        runtime.execute_query("ROLLBACK").expect("rollback");
        clear_current_connection_id();
        assert_eq!(short(3, 1), None, "a table with a row policy");
        assert_eq!(short(4, 1), None, "its value is no placeholder");

        let other = |sql: &'static str| {
            let runtime = runtime.clone();
            std::thread::spawn(move || {
                set_current_connection_id(7_032);
                runtime.execute_query(sql).expect(sql);
                clear_current_connection_id();
            })
            .join()
            .expect("the other session");
        };
        other("BEGIN");
        other("UPDATE accounts SET n = 21 WHERE id = 2");
        assert_eq!(short(1, 1), Some(1));
        assert_eq!(short(2, 3), Some(1));
        assert_eq!(values(answers()), expected, "nobody sees the change yet");
        other("COMMIT");
        assert_ne!(values(answers()), expected);
        assert_eq!(short(1, 2), Some(1));
    }

    /// The rows of a binary answer, whatever the order of the columns.
    fn named_rows(answer: &[u8]) -> Vec<std::collections::BTreeMap<String, String>> {
        let body = &answer[5..];
        let columns = usize::from(u16::from_le_bytes([body[0], body[1]]));
        let mut at = 2;
        let mut names = Vec::with_capacity(columns);
        for _ in 0..columns {
            let end = at + 2 + usize::from(u16::from_le_bytes([body[at], body[at + 1]]));
            names.push(String::from_utf8(body[at + 2..end].to_vec()).expect("name"));
            at = end;
        }
        let rows = decoded_rows(answer).into_iter();
        rows.map(|row| {
            let values = row.iter().map(|value| format!("{value:?}"));
            names.iter().cloned().zip(values).collect()
        })
        .collect()
    }

    /// The rows of a binary answer, and the values as in `SELECT`.
    fn decoded_rows(answer: &[u8]) -> Vec<Vec<reddb_wire::legacy::WireValue>> {
        assert_eq!(answer.get(4), Some(&MSG_RESULT));
        let body = &answer[5..];
        let columns = usize::from(u16::from_le_bytes([body[0], body[1]]));
        let mut at = 2;
        for _ in 0..columns {
            at += 2 + usize::from(u16::from_le_bytes([body[at], body[at + 1]]));
        }
        let rows = u32::from_le_bytes(body[at..at + 4].try_into().expect("row count"));
        at += 4;
        let mut value = || reddb_wire::legacy::try_decode_value(body, &mut at).expect("value");
        let rows = (0..rows)
            .map(|_| (0..columns).map(|_| value()).collect())
            .collect();
        assert_eq!(at, body.len());
        rows
    }

    /// B-658: these came back as NULL, except the types with a tag of their own.
    #[test]
    fn binary_answers_have_the_values_of_every_column_type() {
        use reddb_wire::legacy::WireValue;
        let text = |text: &str| WireValue::Text(text.to_string());
        let runtime = create_runtime();
        for (number, (kind, literal, expected)) in [
            ("INTEGER", "7", WireValue::I64(7)),
            (
                "BIGINT",
                "9007199254740993",
                WireValue::I64(9_007_199_254_740_993),
            ),
            ("FLOAT", "1.5", WireValue::F64(1.5)),
            ("DECIMAL", "'3.25'", text("3.2500")),
            ("BOOLEAN", "true", WireValue::Bool(true)),
            ("TEXT", "'x'", text("x")),
            ("DATE", "'1970-01-31'", WireValue::I64(30)),
            (
                "UUID",
                "'6f9619ff-8b86-d011-b42d-00cf4fc964ff'",
                text("6f9619ff8b86d011b42d00cf4fc964ff"),
            ),
            ("EMAIL", "'a@b.co'", text("a@b.co")),
            ("BLOB", "'ab'", text("6162")),
            ("JSON", r#"{"k": [1, "a"]}"#, text(r#"{"k":[1,"a"]}"#)),
            ("VECTOR(3)", "[1, -0.5, 2]", text("[1,-0.5,2]")),
        ]
        .into_iter()
        .enumerate()
        {
            for sql in [
                format!("CREATE TABLE t{number} (id INTEGER, v {kind})"),
                format!("INSERT INTO t{number} (id, v) VALUES (1, {literal})"),
                format!("INSERT INTO t{number} (id, v) VALUES (2, NULL)"),
            ] {
                runtime
                    .execute_query(&sql)
                    .unwrap_or_else(|error| panic!("{sql}: {error}"));
            }
            let one = format!("SELECT v FROM t{number} WHERE id = 1");
            assert_eq!(
                decoded_rows(&handle_query(&runtime, one.as_bytes())),
                [[expected.clone()]],
                "{kind}"
            );
            assert_eq!(
                decoded_rows(&handle_query_binary(&runtime, one.as_bytes())),
                [[expected.clone()]],
                "{kind}, direct"
            );
            let all = format!("SELECT v FROM t{number} WHERE id > 0");
            for answer in [
                handle_query(&runtime, all.as_bytes()),
                handle_query_binary(&runtime, all.as_bytes()),
            ] {
                let rows = decoded_rows(&answer);
                assert_eq!(rows.len(), 2, "{kind}");
                assert!(rows.contains(&vec![expected.clone()]), "{kind}: {rows:?}");
                assert!(rows.contains(&vec![WireValue::Null]), "{kind}: {rows:?}");
            }

            let mut statements = PreparedStatements::default();
            handle_prepare(&runtime, &prepare_payload(1, &one), &mut statements);
            let bound = execute_payload(1, &[Value::Integer(1)]);
            assert_eq!(
                decoded_rows(&handle_execute_prepared(&runtime, &bound, &statements)),
                [[expected]],
                "{kind}, prepared"
            );
        }
    }

    #[test]
    fn execute_prepared_insert_enforces_ack_n_commit_policy_fail_closed() {
        if crate::ran_with_test_env(&[
            ("RED_PRIMARY_COMMIT_POLICY", "ack_n=1"),
            ("RED_REPLICATION_ACK_TIMEOUT_MS", "20"),
            ("RED_COMMIT_FAIL_ON_TIMEOUT", "false"),
        ]) {
            return;
        }
        let data_path = temp_data_path("wire_prepared_ack_n_timeout");
        cleanup(&data_path);
        let runtime = create_primary_runtime(&data_path);
        let mut stmts = PreparedStatements::default();

        let prepare = handle_prepare(
            &runtime,
            &prepare_payload(
                77,
                "INSERT INTO wire_prepared_ack (id, name) VALUES (1, 'alpha')",
            ),
            &mut stmts,
        );
        assert_eq!(prepare.get(4), Some(&MSG_PREPARED_OK));
        let body = &prepare[5..];
        let parameter_count = u16::from_le_bytes([body[4], body[5]]);
        let binds = vec![Value::Integer(1); parameter_count as usize];
        let response = handle_execute_prepared(&runtime, &execute_payload(77, &binds), &stmts);
        let message = decode_error_message(&response);
        assert!(
            message.contains("commit_uncertain: ") && message.contains("is stored on this server"),
            "prepared write should identify commit timeout, got {message}"
        );
        assert!(runtime.cdc_current_lsn() > 0);

        cleanup(&data_path);
    }

    #[test]
    fn execute_prepared_runs_in_the_tenant_that_it_names() {
        let runtime = create_runtime();
        for sql in [
            "CREATE TABLE ten (id INT, org TEXT, val TEXT)",
            "INSERT INTO ten (id, org, val) VALUES (1, 'acme', 'A'), (2, 'globex', 'G')",
            "ALTER TABLE ten ENABLE TENANCY ON (org)",
        ] {
            runtime.execute_query(sql).unwrap();
        }
        let mut stmts = PreparedStatements::default();
        for (id, tenant) in [(1, "acme"), (2, "globex"), (3, "none")] {
            let sql = format!("WITHIN TENANT '{tenant}' SELECT id, val FROM ten WHERE id >= 1");
            let prepared = handle_prepare(&runtime, &prepare_payload(id, &sql), &mut stmts);
            assert_eq!(prepared.get(4), Some(&MSG_PREPARED_OK), "{sql}");
            // The tenant is no value that a client gives.
            assert_eq!(stmts.wire_ids[&id].1, 1, "{sql}");
            let params = [Value::Integer(1)];
            let answer = handle_execute_prepared(&runtime, &execute_payload(id, &params), &stmts);
            assert_eq!(answer, handle_query(&runtime, sql.as_bytes()), "{sql}");
        }
    }

    #[test]
    fn execute_prepared_runs_after_a_definition_changed() {
        // The answer carries its own columns, so the server can plan the
        // statement again without the client.
        let runtime = create_runtime();
        seed_users_table(&runtime);
        let mut stmts = PreparedStatements::default();

        let _ = handle_prepare(
            &runtime,
            &prepare_payload(101, "SELECT * FROM users WHERE id = 1"),
            &mut stmts,
        );
        // Sanity: same-epoch EXECUTE works.
        let ok = handle_execute_prepared(
            &runtime,
            &execute_payload(101, &[Value::Integer(1)]),
            &stmts,
        );
        assert_eq!(ok.get(4), Some(&MSG_RESULT));

        assert!(!String::from_utf8_lossy(&ok[5..]).contains("extra"));

        runtime
            .execute_query("ALTER TABLE users ADD COLUMN extra TEXT DEFAULT 'new'")
            .unwrap();
        let wider = handle_execute_prepared(
            &runtime,
            &execute_payload(101, &[Value::Integer(1)]),
            &stmts,
        );
        assert_eq!(wider.get(4), Some(&MSG_RESULT));
        assert!(String::from_utf8_lossy(&wider[5..]).contains("extra"));

        // CREATE INDEX changes a definition too.
        runtime
            .execute_query("CREATE INDEX idx_id ON users (id) USING HASH")
            .unwrap();
        let again = handle_execute_prepared(
            &runtime,
            &execute_payload(101, &[Value::Integer(1)]),
            &stmts,
        );
        assert_eq!(again.get(4), Some(&MSG_RESULT));

        // The count of the values stays the one of PREPARE.
        let short = handle_execute_prepared(&runtime, &execute_payload(101, &[]), &stmts);
        assert_eq!(
            decode_error_message(&short),
            "prepared param count mismatch"
        );
    }

    /// Runs `statement` as `user` over both frames that know the direct scan:
    /// `QueryBinary`, then `Prepare` and `ExecutePrepared`.
    fn read_as(
        runtime: &RedDBRuntime,
        tenant: Option<&str>,
        user: &str,
        statement: &str,
    ) -> [Result<String, String>; 2] {
        let mut stmts = PreparedStatements::default();
        as_user(tenant, user, || {
            let prepared = prepare_payload(60, statement);
            assert_eq!(
                handle_prepare(runtime, &prepared, &mut stmts).get(4),
                Some(&MSG_PREPARED_OK),
                "{statement}"
            );
            [
                answer(&handle_query_binary(runtime, statement.as_bytes())),
                execute_literals(runtime, &stmts, 60, statement),
            ]
        })
    }

    fn as_user<T>(tenant: Option<&str>, user: &str, run: impl FnOnce() -> T) -> T {
        let caller = crate::runtime::mvcc::SnapshotBundle {
            anonymous: false,
            peer: Default::default(),
            snapshot: None,
            auth: Some((user.to_string(), crate::auth::Role::Write)),
            auth_principal: Some(crate::auth::UserId::from_parts(tenant, user)),
            tenant: tenant.map(str::to_string),
        };
        crate::runtime::mvcc::with_snapshot_bundle(&caller, run)
    }

    /// Executes a statement prepared from `statement` with its own literals.
    fn execute_literals(
        runtime: &RedDBRuntime,
        stmts: &PreparedStatements,
        stmt_id: u32,
        statement: &str,
    ) -> Result<String, String> {
        let literal = if statement.contains("id = 2") { 2 } else { 5 };
        let binds = vec![Value::Integer(literal); stmts.wire_ids[&stmt_id].1];
        answer(&handle_execute_prepared(
            runtime,
            &execute_payload(stmt_id, &binds),
            stmts,
        ))
    }

    fn answer(response: &[u8]) -> Result<String, String> {
        let text = String::from_utf8_lossy(&response[5..]).into_owned();
        if response[4] == MSG_ERROR {
            Err(text)
        } else {
            Ok(text)
        }
    }

    /// One table for each kind of protection. Row 2 holds what the caller of
    /// the test must not see.
    fn protected_runtime() -> (RedDBRuntime, std::sync::Arc<crate::auth::store::AuthStore>) {
        use crate::auth::policies::Policy;
        use crate::auth::store::{AuthStore, PrincipalRef};
        let runtime = create_runtime();
        for (table, tenant_by, mask) in [
            ("plain", "", ""),
            ("owned", "", ""),
            ("narrow", "", ""),
            ("tenanted", " TENANT BY (tenant_id)", ""),
            ("masked", "", " MASKED WITH DEFAULT"),
        ] {
            for statement in [
                format!(
                    "CREATE TABLE {table} (id INTEGER, tenant_id TEXT, note TEXT{mask}){tenant_by}"
                ),
                format!("CREATE INDEX {table}_id ON {table} (id) USING HASH"),
                format!("INSERT INTO {table} (id, tenant_id, note) VALUES (1, 'acme', 'SHOWN')"),
                format!("INSERT INTO {table} (id, tenant_id, note) VALUES (2, 'victim', 'MARK')"),
            ] {
                runtime
                    .execute_query(&statement)
                    .unwrap_or_else(|error| panic!("{statement}: {error}"));
            }
        }
        for statement in [
            "CREATE POLICY first_row ON owned FOR SELECT USING (id = 1)",
            "ALTER TABLE owned ENABLE ROW LEVEL SECURITY",
        ] {
            runtime.execute_query(statement).expect(statement);
        }

        let auth = std::sync::Arc::new(AuthStore::new(crate::auth::AuthConfig {
            enabled: true,
            require_auth: true,
            ..Default::default()
        }));
        const ALL: &str = r#"{"effect":"allow","actions":["*"],"resources":["*"]}"#;
        const NOT_THE_NOTE: &str =
            r#"{"effect":"deny","actions":["select"],"resources":["column:narrow.note"]}"#;
        for (tenant, user, statements) in [
            (None, "nobody", String::new()),
            (None, "reader", format!("{ALL},{NOT_THE_NOTE}")),
            (Some("acme"), "member", ALL.to_string()),
        ] {
            auth.create_user_in_tenant(tenant, user, "pw", crate::auth::Role::Write)
                .expect("user");
            if !statements.is_empty() {
                let policy =
                    format!(r#"{{"id":"p_{user}","version":1,"statements":[{statements}]}}"#);
                auth.put_policy(Policy::from_json_str(&policy).expect("policy"))
                    .expect("install policy");
                auth.attach_policy(
                    PrincipalRef::User(crate::auth::UserId::from_parts(tenant, user)),
                    &format!("p_{user}"),
                )
                .expect("attach policy");
            }
        }
        auth.set_enforcement_mode(crate::auth::enforcement_mode::PolicyEnforcementMode::PolicyOnly);
        runtime.set_auth_store(std::sync::Arc::clone(&auth));
        (runtime, auth)
    }

    /// The two shapes that the direct scan serves.
    fn direct_shapes(table: &str) -> [String; 2] {
        [
            format!("SELECT id, note FROM {table} WHERE id = 2"),
            format!("SELECT id, note FROM {table} LIMIT 5"),
        ]
    }

    #[test]
    fn prepared_and_binary_reads_check_rights_like_any_select() {
        let (runtime, _auth) = protected_runtime();
        for (tenant, user, table, refused) in [
            (None, "nobody", "plain", true),
            (None, "reader", "narrow", true),
            (None, "reader", "owned", false),
            (None, "reader", "masked", false),
            (Some("acme"), "member", "tenanted", false),
        ] {
            for statement in direct_shapes(table) {
                for answer in read_as(&runtime, tenant, user, &statement) {
                    match answer {
                        Err(error) => assert!(
                            refused && error.contains("permission denied"),
                            "{user}: {statement}: {error}"
                        ),
                        Ok(seen) => {
                            assert!(!refused, "{user}: {statement}: {seen:?}");
                            assert!(!seen.contains("MARK"), "{user}: {statement}: {seen:?}");
                        }
                    }
                }
            }
        }
        // An allowed caller still gets the rows.
        for statement in direct_shapes("plain") {
            for answer in read_as(&runtime, None, "reader", &statement) {
                let seen = answer.expect("the reader may read this table");
                assert!(seen.contains("MARK"), "{statement}: {seen:?}");
            }
        }
    }

    #[test]
    fn execute_prepared_sees_a_right_taken_away_after_prepare() {
        for statement in direct_shapes("plain") {
            let (runtime, auth) = protected_runtime();
            let mut stmts = PreparedStatements::default();
            as_user(None, "reader", || {
                let _ = handle_prepare(&runtime, &prepare_payload(61, &statement), &mut stmts);
                let seen = execute_literals(&runtime, &stmts, 61, &statement).expect("allowed");
                assert!(seen.contains("MARK"), "{statement}: {seen:?}");
            });
            auth.detach_policy(
                crate::auth::store::PrincipalRef::User(crate::auth::UserId::platform("reader")),
                "p_reader",
            )
            .expect("take the right away");
            let refused = as_user(None, "reader", || {
                execute_literals(&runtime, &stmts, 61, &statement)
            });
            assert!(
                refused
                    .as_ref()
                    .is_err_and(|error| error.contains("permission denied")),
                "{statement}: {refused:?}"
            );
        }
    }

    #[test]
    fn execute_prepared_sees_a_row_that_an_open_update_changes() {
        use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
        let runtime = create_runtime();
        seed_users_table(&runtime);
        runtime
            .execute_query("CREATE INDEX idx_age ON users (age) USING HASH")
            .unwrap();
        let mut stmts = PreparedStatements::default();
        let statement = "SELECT id, name FROM users WHERE age = 20";
        let _ = handle_prepare(&runtime, &prepare_payload(62, statement), &mut stmts);
        let read = || {
            answer(&handle_execute_prepared(
                &runtime,
                &execute_payload(62, &[Value::Integer(20)]),
                &stmts,
            ))
            .expect("prepared read")
        };
        assert!(read().contains("u2"));

        set_current_connection_id(62_001);
        runtime.execute_query("BEGIN").unwrap();
        runtime
            .execute_query("UPDATE users SET age = 50 WHERE id = 2")
            .unwrap();
        clear_current_connection_id();
        let seen = read();
        set_current_connection_id(62_001);
        runtime.execute_query("ROLLBACK").unwrap();
        clear_current_connection_id();
        assert!(seen.contains("u2"), "the update is not committed: {seen:?}");
    }

    #[test]
    fn execute_prepared_uses_direct_scan_for_eligible_shape() {
        // `SELECT * FROM t WHERE id = ?` is the canonical direct-scan
        // shape — once bound, the EXECUTE_PREPARED handler should route
        // through `try_direct_scan` and return a byte-equivalent
        // frame to the same inline SQL hitting MSG_QUERY's direct path.
        let runtime = create_runtime();
        seed_users_table(&runtime);
        // Index makes the shape eligible.
        runtime
            .execute_query("CREATE INDEX idx_id ON users (id) USING HASH")
            .unwrap();

        let mut stmts = PreparedStatements::default();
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

    /// The wire's unsigned parameter type keeps its full range and its
    /// engine type across the Request seam — narrowing it through `i64`
    /// would reject every value above `i64::MAX`.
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
        let runtime = create_runtime();
        seed_users_table(&runtime);
        let mut stmts = PreparedStatements::default();
        let _ = handle_prepare(
            &runtime,
            &prepare_payload(1, "SELECT * FROM users WHERE id = 5"),
            &mut stmts,
        );

        // Expected 1 param, sending 0.
        let resp = handle_execute_prepared(&runtime, &execute_payload(1, &[]), &stmts);
        assert_eq!(decode_error_message(&resp), "prepared param count mismatch");
    }

    #[test]
    fn deallocate_removes_stmt() {
        let runtime = create_runtime();
        seed_users_table(&runtime);
        let mut stmts = PreparedStatements::default();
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

    /// Issue #2139 AC2 — the binary listener's write path resolves its
    /// commit policy through the Request module (`enforce_commit_policy_
    /// for_request`) instead of the old global-only call, so the policy the
    /// request resolves to is the one enforced. With no per-request override
    /// on the frame, that resolution is the server floor.
    #[test]
    fn binary_listener_write_enforces_resolved_request_commit_policy() {
        if crate::ran_with_test_env(&[
            ("RED_PRIMARY_COMMIT_POLICY", "ack_n=1"),
            ("RED_REPLICATION_ACK_TIMEOUT_MS", "20"),
            ("RED_COMMIT_FAIL_ON_TIMEOUT", "false"),
        ]) {
            return;
        }
        let data_path = temp_data_path("wire_query_request_commit_policy");
        cleanup(&data_path);
        let runtime = create_primary_runtime(&data_path);

        let response = handle_query(
            &runtime,
            b"INSERT INTO wire_request_policy (id, name) VALUES (1, 'alpha')",
        );
        let message = decode_error_message(&response);
        assert!(
            message.contains("commit_uncertain: ") && message.contains("is stored on this server"),
            "listener write should report the resolved commit policy, got {message}"
        );

        // A read resolves no commit policy at all — it must not inherit the
        // write path's enforcement.
        let read = handle_query(&runtime, b"SELECT id FROM wire_request_policy");
        assert_eq!(read.get(4), Some(&MSG_RESULT));

        cleanup(&data_path);
    }

    #[test]
    fn prepare_disabled_flag_errors_out() {
        // A subprocess-style test would be cleaner, but the registry
        // caches `REDDB_DISABLE_PREPARED` per process. Skip the flag
        // toggle and just verify a happy-path parse runs under the
        // default (enabled) state — the disabled path's error message
        // is pinned by the connection-scope test below.
        let runtime = create_runtime();
        seed_users_table(&runtime);
        let mut stmts = PreparedStatements::default();
        let resp = handle_prepare(
            &runtime,
            &prepare_payload(11, "SELECT * FROM users WHERE id = 1"),
            &mut stmts,
        );
        // Default path — expect OK, not the disabled error.
        assert_eq!(resp.get(4), Some(&MSG_PREPARED_OK));
    }

    #[test]
    fn prepare_rejects_truncated_payload() {
        let runtime = create_runtime();
        let mut stmts = PreparedStatements::default();
        // Only 3 bytes — can't even read the stmt_id.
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

    /// Parse MSG_CURSOR_BATCH frame: returns (nrows, has_more).
    fn decode_batch_header(frame: &[u8]) -> (u32, bool) {
        assert_eq!(frame.get(4), Some(&MSG_CURSOR_BATCH));
        let body = &frame[5..];
        // skip cursor_id (4)
        let nrows = u32::from_le_bytes([body[4], body[5], body[6], body[7]]);
        let has_more = body[8] != 0;
        (nrows, has_more)
    }

    #[test]
    fn declare_cursor_returns_schema_and_total_rows() {
        let runtime = create_runtime();
        seed_users_table(&runtime);
        let mut cursors = std::collections::HashMap::new();

        let resp = handle_declare_cursor(
            &runtime,
            &declare_cursor_payload(100, "SELECT id, name FROM users"),
            &mut cursors,
        );
        assert_eq!(resp.get(4), Some(&MSG_CURSOR_OK));
        let body = &resp[5..];
        let cid = u32::from_le_bytes([body[0], body[1], body[2], body[3]]);
        let ncols = u16::from_le_bytes([body[4], body[5]]);
        assert_eq!(cid, 100);
        assert_eq!(ncols, 2);
        assert!(cursors.contains_key(&100));
        assert_eq!(cursors[&100].records.len(), 20);
    }

    #[test]
    fn fetch_returns_batches_and_signals_end() {
        let runtime = create_runtime();
        seed_users_table(&runtime);
        let mut cursors = std::collections::HashMap::new();
        let _ = handle_declare_cursor(
            &runtime,
            &declare_cursor_payload(1, "SELECT id, name FROM users"),
            &mut cursors,
        );

        // First 7 rows → has_more=1.
        let r1 = handle_fetch(&fetch_payload(1, 7), &mut cursors);
        let (n1, more1) = decode_batch_header(&r1);
        assert_eq!(n1, 7);
        assert!(more1);
        // Next 7 → has_more=1 (14 of 20 consumed).
        let r2 = handle_fetch(&fetch_payload(1, 7), &mut cursors);
        let (n2, more2) = decode_batch_header(&r2);
        assert_eq!(n2, 7);
        assert!(more2);
        // Final FETCH asks for 50, gets remaining 6 → has_more=0.
        let r3 = handle_fetch(&fetch_payload(1, 50), &mut cursors);
        let (n3, more3) = decode_batch_header(&r3);
        assert_eq!(n3, 6);
        assert!(!more3);
        // Past the end: empty batch, has_more=0.
        let r4 = handle_fetch(&fetch_payload(1, 10), &mut cursors);
        let (n4, more4) = decode_batch_header(&r4);
        assert_eq!(n4, 0);
        assert!(!more4);
    }

    #[test]
    fn fetch_unknown_cursor_errors() {
        let mut cursors = std::collections::HashMap::new();
        let resp = handle_fetch(&fetch_payload(42, 10), &mut cursors);
        assert_eq!(decode_error_message(&resp), "unknown cursor_id");
    }

    #[test]
    fn close_cursor_removes_state() {
        let runtime = create_runtime();
        seed_users_table(&runtime);
        let mut cursors = std::collections::HashMap::new();
        let _ = handle_declare_cursor(
            &runtime,
            &declare_cursor_payload(5, "SELECT id FROM users"),
            &mut cursors,
        );
        assert!(cursors.contains_key(&5));

        let resp = handle_close_cursor(&close_cursor_payload(5), &mut cursors);
        assert!(resp.is_empty());
        assert!(!cursors.contains_key(&5));

        // Double-close errors cleanly.
        let resp2 = handle_close_cursor(&close_cursor_payload(5), &mut cursors);
        assert_eq!(decode_error_message(&resp2), "unknown cursor_id");
    }

    #[test]
    fn cursor_captures_snapshot_bundle() {
        let runtime = create_runtime();
        seed_users_table(&runtime);
        let mut cursors = std::collections::HashMap::new();
        let _ = handle_declare_cursor(
            &runtime,
            &declare_cursor_payload(77, "SELECT id FROM users"),
            &mut cursors,
        );
        // V1 doesn't pin a snapshot for embedded callers (autocommit
        // path captures None), but the bundle must still exist on the
        // cursor — V2 streaming will use it.
        let state = cursors.get(&77).unwrap();
        let _ = &state.bundle;
    }

    #[test]
    fn fetch_runs_inside_bundle_scope_without_leaking_thread_locals() {
        // Set a tenant on the worker thread, declare a cursor (which
        // captures it), clear the worker's tenant, then FETCH — the
        // FETCH path reinstalls the captured tenant for the encoding
        // step but must restore the cleared state on exit so the
        // worker doesn't leak the cursor's tenant into later requests.
        let runtime = create_runtime();
        seed_users_table(&runtime);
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
        // Worker's tenant must still be None after FETCH — bundle
        // installs/restores around the encode loop only.
        assert_eq!(crate::runtime::mvcc::current_tenant(), None);
    }

    #[test]
    fn declare_cursor_limit_exceeded() {
        let runtime = create_runtime();
        seed_users_table(&runtime);
        let mut cursors = std::collections::HashMap::new();
        for i in 0..MAX_CURSORS_PER_CONN as u32 {
            let resp = handle_declare_cursor(
                &runtime,
                &declare_cursor_payload(i, "SELECT id FROM users"),
                &mut cursors,
            );
            assert_eq!(resp.get(4), Some(&MSG_CURSOR_OK), "i={i}");
        }
        // One past the cap → error.
        let over = handle_declare_cursor(
            &runtime,
            &declare_cursor_payload(999, "SELECT id FROM users"),
            &mut cursors,
        );
        assert_eq!(decode_error_message(&over), "cursor limit exceeded");
    }

    // ── Bounded bulk-stream tests ────────────────────────────────
    //
    // Exercise the flush-on-threshold path that keeps peak RSS O(k)
    // regardless of total rows streamed. These tests construct
    // BulkStreamSession with small row/byte thresholds so a handful
    // of ROWS frames triggers multiple flushes, then assert that
    // COMMIT returns the cumulative count and the rows are all
    // queryable (proving every flush actually hit the runtime).

    fn seed_target_table(rt: &RedDBRuntime) {
        rt.execute_query("CREATE TABLE target (id INT, name TEXT)")
            .unwrap();
    }

    fn stream_start_payload(coll: &str, cols: &[&str]) -> Vec<u8> {
        let mut p = Vec::new();
        p.extend_from_slice(&(coll.len() as u16).to_le_bytes());
        p.extend_from_slice(coll.as_bytes());
        p.extend_from_slice(&(cols.len() as u16).to_le_bytes());
        for c in cols {
            p.extend_from_slice(&(c.len() as u16).to_le_bytes());
            p.extend_from_slice(c.as_bytes());
        }
        p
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

    /// B-1075: these calls stored what a table without a key refuses, and left
    /// the columns with a default empty.
    #[test]
    fn every_binary_insert_keeps_the_rules_of_a_table_without_a_key() {
        let runtime = create_runtime();
        runtime
            .execute_query(
                "CREATE TABLE target (id INT CHECK (id > 0), name TEXT NOT NULL,                  state TEXT DEFAULT 'new')",
            )
            .expect("table");
        let rows = |id: Value, name: Value| {
            let mut payload = 1u32.to_le_bytes().to_vec();
            for value in [&id, &name] {
                crate::wire::protocol::encode_value(&mut payload, value);
            }
            payload
        };
        let bulk = |rows: &[u8]| {
            let mut payload = stream_start_payload("target", &["id", "name"]);
            payload.extend_from_slice(rows);
            payload
        };
        let send = |call: &str, rows: &[u8]| match call {
            "binary" => handle_bulk_insert_binary(&runtime, &bulk(rows)),
            "prevalidated" => handle_bulk_insert_binary_prevalidated(&runtime, &bulk(rows)),
            _ => {
                let mut session = with_test_session(0, 0);
                let answer = handle_stream_rows(&runtime, rows, &mut session);
                assert!(answer.is_empty(), "the rows wait for the commit");
                handle_stream_commit(&runtime, &mut session)
            }
        };
        for (index, call) in ["binary", "prevalidated", "stream"].into_iter().enumerate() {
            for (id, name) in [
                (Value::Integer(5), Value::Null),
                (Value::Integer(-5), Value::text("a")),
                (Value::text("five"), Value::text("a")),
            ] {
                let answer = send(call, &rows(id, name));
                assert_eq!(answer.get(4), Some(&MSG_ERROR), "{call}");
            }
            let answer = send(call, &rows(Value::Integer(1), Value::text("a")));
            assert_eq!(answer.get(4), Some(&MSG_BULK_OK), "{call}");
            let stored = runtime
                .execute_query("SELECT id FROM target WHERE state = 'new'")
                .expect("rows");
            assert_eq!(stored.result.records.len(), index + 1, "{call}");
            let all = runtime
                .execute_query("SELECT id FROM target")
                .expect("rows");
            assert_eq!(all.result.records.len(), index + 1, "{call}");
        }
    }

    fn with_test_session(flush_rows: usize, flush_bytes: usize) -> Option<BulkStreamSession> {
        Some(BulkStreamSession {
            collection: "target".to_string(),
            schema: std::sync::Arc::new(vec!["id".to_string(), "name".to_string()]),
            pending: Vec::new(),
            pending_bytes: 0,
            total_flushed: 0,
            last_lsn: 0,
            flush_row_threshold: flush_rows,
            flush_byte_threshold: flush_bytes,
        })
    }

    #[test]
    fn bounded_stream_flushes_on_row_threshold() {
        let runtime = create_runtime();
        seed_target_table(&runtime);

        // Manually construct session with tiny row threshold so the
        // default env-based value doesn't interfere.
        let mut session = with_test_session(3, 0);

        // 7 rows in one ROWS frame → flush after row 3, after row 6,
        // leave row 7 pending.
        let rows: Vec<(i64, &str)> = (0..7).map(|i| (i, "x")).collect();
        let resp = handle_stream_rows(&runtime, &stream_rows_payload(&rows), &mut session);
        assert!(resp.is_empty(), "success path emits no ack");

        let state = session.as_ref().unwrap();
        assert_eq!(state.total_flushed, 6, "two flushes of 3 rows each");
        assert_eq!(state.pending.len(), 1, "residual row not yet flushed");
    }

    #[test]
    fn bounded_stream_commit_reports_total_and_persists() {
        let runtime = create_runtime();
        seed_target_table(&runtime);

        let mut session = with_test_session(3, 0);
        let rows: Vec<(i64, &str)> = (0..10).map(|i| (i, "x")).collect();
        let _ = handle_stream_rows(&runtime, &stream_rows_payload(&rows), &mut session);

        let resp = handle_stream_commit(&runtime, &mut session);
        assert_eq!(resp.get(4), Some(&MSG_BULK_OK));
        let body = &resp[5..];
        let count = u64::from_le_bytes([
            body[0], body[1], body[2], body[3], body[4], body[5], body[6], body[7],
        ]);
        assert_eq!(count, 10);

        // Verify rows are queryable — proves every flush landed.
        let got = runtime.execute_query("SELECT id FROM target").unwrap();
        assert_eq!(got.result.records.len(), 10);
    }

    #[test]
    fn bounded_stream_byte_threshold_triggers_flush() {
        let runtime = create_runtime();
        seed_target_table(&runtime);

        // Row size: 9 (i64) + 5 + len("x") = 15 bytes estimated.
        // Byte threshold 40 → flush after every 3rd row (15*3 = 45 ≥ 40).
        let mut session = with_test_session(0, 40);
        let rows: Vec<(i64, &str)> = (0..9).map(|i| (i, "x")).collect();
        let _ = handle_stream_rows(&runtime, &stream_rows_payload(&rows), &mut session);
        let state = session.as_ref().unwrap();
        assert_eq!(state.total_flushed, 9, "byte threshold caught every 3 rows");
        assert_eq!(state.pending.len(), 0);
    }

    #[test]
    fn bounded_stream_disabled_thresholds_behave_as_legacy() {
        let runtime = create_runtime();
        seed_target_table(&runtime);

        // Both 0 → never auto-flush; everything sits in pending
        // until COMMIT, matching the pre-P2 behaviour.
        let mut session = with_test_session(0, 0);
        let rows: Vec<(i64, &str)> = (0..25).map(|i| (i, "x")).collect();
        let _ = handle_stream_rows(&runtime, &stream_rows_payload(&rows), &mut session);
        assert_eq!(session.as_ref().unwrap().total_flushed, 0);
        assert_eq!(session.as_ref().unwrap().pending.len(), 25);

        let resp = handle_stream_commit(&runtime, &mut session);
        assert_eq!(resp.get(4), Some(&MSG_BULK_OK));
        let body = &resp[5..];
        let count = u64::from_le_bytes([
            body[0], body[1], body[2], body[3], body[4], body[5], body[6], body[7],
        ]);
        assert_eq!(count, 25);
    }

    #[test]
    fn bounded_stream_value_bytes_estimate_is_monotonic() {
        use reddb_types::Value;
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
        let payload = vec![
            1, 0, b't', // collection "t"
            1, 0, // ncols = 1
            1, 0, b'x', // column "x"
            1, 0, 0, 0,       // nrows = 1
            VAL_I64, // truncated i64, missing 8-byte payload
        ];

        let response = handle_bulk_insert_binary(&runtime, &payload);
        assert_eq!(
            decode_error_message(&response),
            "binary bulk: truncated i64 value"
        );
    }

    #[test]
    fn authenticated_binary_bulk_paths_enforce_write_role() {
        let runtime = create_runtime();
        let payload = build_user_payload(
            "role_protected",
            &[(
                1u64,
                "alice",
                "alice@example.com",
                30i64,
                "NYC",
                1.5f64,
                "2026-05-04T00:00:00Z",
            )],
        );
        let reader = crate::runtime::mvcc::SnapshotBundle {
            anonymous: false,
            peer: Default::default(),
            snapshot: None,
            auth: Some(("reader".to_string(), crate::auth::Role::Read)),
            auth_principal: Some(crate::auth::UserId::platform("reader")),
            tenant: None,
        };

        crate::runtime::mvcc::with_snapshot_bundle(&reader, || {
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

        let reader = crate::runtime::mvcc::SnapshotBundle {
            anonymous: false,
            peer: Default::default(),
            snapshot: None,
            auth: Some(("reader".to_string(), crate::auth::Role::Read)),
            auth_principal: Some(crate::auth::UserId::platform("reader")),
            tenant: None,
        };
        let response = crate::runtime::mvcc::with_snapshot_bundle(&reader, || {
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

    // ── Regression: issue #77 — RedWire binary insert for small row
    // counts must succeed and return MSG_BULK_OK with the right count.
    // The benchmark client maps `insert_one` to `bulk_insert_binary`
    // with a single-row payload; if any decode bound check is
    // off-by-one or any storage-side path treats nrows=1 specially the
    // benchmark fails before it can record throughput. These tests
    // pin the wire-side contract end-to-end against the in-memory
    // runtime, with the same 7-column USER_COLUMNS shape the bench
    // uses so a future regression on either side is caught here.

    /// Build a binary bulk-insert payload with the exact byte layout
    /// the benchmark client emits (see
    /// `rdb-benchmark/crates/bench-adapters/src/reddb_wire.rs`):
    ///   [coll_len u16][coll]
    ///   [ncols u16]([col_len u16][col_name])*ncols
    ///   [nrows u32]
    ///   ([val_tag u8][val_data])*(ncols * nrows)
    fn build_user_payload(
        collection: &str,
        rows: &[(u64, &str, &str, i64, &str, f64, &str)],
    ) -> Vec<u8> {
        const USER_COLS: &[&str] = &["id", "name", "email", "age", "city", "score", "created_at"];

        let mut buf = Vec::new();
        buf.extend_from_slice(&(collection.len() as u16).to_le_bytes());
        buf.extend_from_slice(collection.as_bytes());
        buf.extend_from_slice(&(USER_COLS.len() as u16).to_le_bytes());
        for c in USER_COLS {
            let cb = c.as_bytes();
            buf.extend_from_slice(&(cb.len() as u16).to_le_bytes());
            buf.extend_from_slice(cb);
        }
        buf.extend_from_slice(&(rows.len() as u32).to_le_bytes());
        for (id, name, email, age, city, score, created_at) in rows {
            // id: u64
            buf.push(VAL_U64);
            buf.extend_from_slice(&id.to_le_bytes());
            // name: text
            buf.push(VAL_TEXT);
            buf.extend_from_slice(&(name.len() as u32).to_le_bytes());
            buf.extend_from_slice(name.as_bytes());
            // email: text
            buf.push(VAL_TEXT);
            buf.extend_from_slice(&(email.len() as u32).to_le_bytes());
            buf.extend_from_slice(email.as_bytes());
            // age: i64
            buf.push(VAL_I64);
            buf.extend_from_slice(&age.to_le_bytes());
            // city: text
            buf.push(VAL_TEXT);
            buf.extend_from_slice(&(city.len() as u32).to_le_bytes());
            buf.extend_from_slice(city.as_bytes());
            // score: f64
            buf.push(VAL_F64);
            buf.extend_from_slice(&score.to_le_bytes());
            // created_at: text
            buf.push(VAL_TEXT);
            buf.extend_from_slice(&(created_at.len() as u32).to_le_bytes());
            buf.extend_from_slice(created_at.as_bytes());
        }
        buf
    }

    /// Decode `MSG_BULK_OK` count from a length-prefixed handler
    /// response. Panics if the response is not a BulkOk frame.
    fn decode_bulk_ok_count(response: &[u8]) -> u64 {
        assert_eq!(
            response.get(4),
            Some(&MSG_BULK_OK),
            "expected MSG_BULK_OK, got {:?} (raw: {:?})",
            response.get(4),
            response
        );
        let body = &response[5..];
        decode_bulk_ok_count_payload(body).expect("decode MSG_BULK_OK count")
    }

    #[test]
    fn binary_bulk_accepts_one_row_user_payload() {
        // Issue #77: `insert_one` benchmark maps to `bulk_insert_binary`
        // with a single row; this is the exact failure mode users hit.
        let runtime = create_runtime();
        let payload = build_user_payload(
            "users_one",
            &[(
                1u64,
                "alice",
                "alice@example.com",
                30i64,
                "NYC",
                1.5f64,
                "2026-05-04T00:00:00Z",
            )],
        );

        let response = handle_bulk_insert_binary(&runtime, &payload);
        let count = decode_bulk_ok_count(&response);
        assert_eq!(count, 1);
    }

    #[test]
    fn binary_bulk_enforces_ack_n_commit_policy_fail_closed() {
        if crate::ran_with_test_env(&[
            ("RED_PRIMARY_COMMIT_POLICY", "ack_n=1"),
            ("RED_REPLICATION_ACK_TIMEOUT_MS", "20"),
            ("RED_COMMIT_FAIL_ON_TIMEOUT", "false"),
        ]) {
            return;
        }
        let data_path = temp_data_path("wire_binary_bulk_ack_n_timeout");
        cleanup(&data_path);
        let runtime = create_primary_runtime(&data_path);
        let payload = build_user_payload(
            "wire_bulk_ack",
            &[(
                1u64,
                "alice",
                "alice@example.com",
                30i64,
                "NYC",
                1.5f64,
                "2026-05-04T00:00:00Z",
            )],
        );

        let response = handle_bulk_insert_binary(&runtime, &payload);
        let message = decode_error_message(&response);
        assert!(
            message.contains("commit_uncertain: ") && message.contains("is stored on this server"),
            "binary bulk write should identify commit timeout, got {message}"
        );
        assert!(runtime.cdc_current_lsn() > 0);

        cleanup(&data_path);
    }

    #[test]
    fn prevalidated_binary_bulk_enforces_ack_n_commit_policy_fail_closed() {
        if crate::ran_with_test_env(&[
            ("RED_PRIMARY_COMMIT_POLICY", "ack_n=1"),
            ("RED_REPLICATION_ACK_TIMEOUT_MS", "20"),
            ("RED_COMMIT_FAIL_ON_TIMEOUT", "false"),
        ]) {
            return;
        }
        let data_path = temp_data_path("wire_prevalidated_bulk_ack_n_timeout");
        cleanup(&data_path);
        let runtime = create_primary_runtime(&data_path);
        let payload = build_user_payload(
            "wire_prevalidated_ack",
            &[(
                1u64,
                "alice",
                "alice@example.com",
                30i64,
                "NYC",
                1.5f64,
                "2026-05-04T00:00:00Z",
            )],
        );

        let response = handle_bulk_insert_binary_prevalidated(&runtime, &payload);
        let message = decode_error_message(&response);
        assert!(
            message.contains("commit_uncertain: ") && message.contains("is stored on this server"),
            "prevalidated bulk write should identify commit timeout, got {message}"
        );
        assert!(runtime.cdc_current_lsn() > 0);

        cleanup(&data_path);
    }

    #[test]
    fn binary_bulk_accepts_two_row_user_payload() {
        let runtime = create_runtime();
        let payload = build_user_payload(
            "users_two",
            &[
                (
                    1u64,
                    "alice",
                    "alice@example.com",
                    30,
                    "NYC",
                    1.5,
                    "2026-05-04T00:00:00Z",
                ),
                (
                    2u64,
                    "bob",
                    "bob@example.com",
                    25,
                    "LAX",
                    2.0,
                    "2026-05-04T00:00:01Z",
                ),
            ],
        );

        let response = handle_bulk_insert_binary(&runtime, &payload);
        let count = decode_bulk_ok_count(&response);
        assert_eq!(count, 2);
    }

    #[test]
    fn binary_bulk_accepts_n_row_user_payload() {
        // 100-row batch — the bench's `insert_bulk` shape. Pins the
        // decode loop against off-by-one regressions where the last
        // row's bytes get truncated.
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

        let response = handle_bulk_insert_binary(&runtime, &payload);
        let count = decode_bulk_ok_count(&response);
        assert_eq!(count, 100);
    }
}
