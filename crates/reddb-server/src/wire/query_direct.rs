//! Zero-copy scan path for MSG_QUERY_BINARY.
//!
//! Serves a narrow class of SELECT queries directly from segment
//! entities to the wire response buffer, bypassing the allocation of
//! intermediate `UnifiedRecord`s that `runtime.execute_query` →
//! `encode_result` would otherwise build (~4200 records × 1k queries
//! on the `select_range` bench, where each record clones a `Vec<Value>`
//! and bumps an `Arc<Vec<String>>` schema).
//!
//! The fast path is a pure optimisation: callers fall back to the
//! standard path whenever `try_handle_query_binary_direct` returns
//! None. Shape constraints are deliberately tight — only eligible
//! cases go direct; everything else returns None unchanged.
//!
//! This path knows nothing about logins, rights, row policies, tenants or
//! masks. Every scan therefore gets its table from [`open_unchecked_table`],
//! which gives it out only to a caller to whom none of those apply.

use super::protocol::encode_value;
use std::sync::Arc;

use crate::runtime::mvcc::entity_visible_under_current_snapshot;
use crate::runtime::query_exec::{
    evaluate_entity_filter_result_with_db, extract_entity_id_from_filter, hash_miss_answers_filter,
    lookup_stopped_too_early, try_hash_eq_lookup, try_sorted_index_lookup, CompiledEntityFilter,
};
use crate::runtime::RedDBRuntime;
use crate::storage::unified::{EntityData, EntityId, RowData, SegmentManager, UnifiedEntity};
use reddb_rql::ast::{Expr, FieldRef, Filter, QueryExpr, SelectItem, TableQuery, TableSource};
use reddb_types::{value_to_canonical_key, CanonicalKey, DataType, Value};

use crate::runtime::memory_buffers::{BinaryQueryResponse, GrowingQueryBuffer};
mod buffer;
use buffer::{buffer_error, named_columns_bytes, query_columns_bytes, DirectResultBuffer};
use reddb_wire::legacy::{
    build_legacy_error_frame, build_legacy_result_frame_in_place, encode_result_payload_header,
    set_result_payload_row_count,
};

/// The table for a direct scan, or `None` when the standard path must run the
/// statement: it has the checks (login, table and column rights, row policies,
/// tenancy, masks, audit rules, read limits) and this path has none of them.
/// Take it before any index is asked: an empty answer needs the checks too.
fn open_unchecked_table(runtime: &RedDBRuntime, table: &str) -> Option<Arc<SegmentManager>> {
    if !runtime.fast_point_lookup_context_eligible()
        || crate::runtime::rls_injection::rls_is_enabled(runtime, table)
    {
        return None;
    }
    let db = runtime.db();
    if db.collection_has_timed_visibility(table) {
        return None;
    }
    db.store().get_collection(table)
}

/// Try to serve a binary SELECT via the zero-copy scan path.
///
/// Returns `Some(wire_response)` when the query matches the fast-path
/// shape and was executed; returns `None` to signal the caller should
/// fall back to the standard `execute_query` + `encode_result` path.
pub(crate) fn try_handle_query_binary_direct(
    runtime: &RedDBRuntime,
    sql: &str,
) -> Option<BinaryQueryResponse> {
    // Every scan below checks this again. Asked here, a caller who needs the
    // standard path doesn't pay for a second parse.
    if !runtime.fast_point_lookup_context_eligible() {
        return None;
    }
    with_stable_indexes(runtime, || {
        try_handle_query_binary_direct_inner(runtime, sql)
    })
}

/// Serve an already parsed SELECT, such as a bound prepared statement, via the
/// zero-copy scan path. `None` means the same as for
/// [`try_handle_query_binary_direct`].
pub(super) fn try_direct_scan(
    runtime: &RedDBRuntime,
    tq: &TableQuery,
) -> Option<BinaryQueryResponse> {
    if !is_shape_direct_eligible(tq) {
        return None;
    }
    with_stable_indexes(runtime, || execute_direct_scan(runtime, tq))
}

/// Runs `scan`, but only while no transaction is open and no index changes.
/// An index knows the newest version of a row alone, so a scan could miss a row
/// that another client is changing.
fn with_stable_indexes(
    runtime: &RedDBRuntime,
    scan: impl FnOnce() -> Option<BinaryQueryResponse>,
) -> Option<BinaryQueryResponse> {
    let index_store = runtime.index_store_ref();
    let generation = index_store.indexed_mutation_generation();
    let snapshot = crate::runtime::impl_core::capture_current_snapshot();
    let snapshot_unsafe = || {
        let manager = runtime.snapshot_manager();
        if manager.oldest_active_xid().is_some() {
            return true;
        }
        snapshot.as_ref().is_some_and(|snapshot| {
            let current = manager.fresh_read_snapshot();
            snapshot.requires_index_fallback
                || snapshot.snapshot.xid != current.xid
                || snapshot.snapshot.in_progress != current.in_progress
        })
    };
    if index_store.indexed_mutation_active() || snapshot_unsafe() {
        return None;
    }
    #[cfg(test)]
    index_store.mutation_test_hook(
        "__direct_wire_query__",
        crate::runtime::MutationTestPhase::DirectWireQueryStarted,
    );
    let response = scan();
    if index_store.indexed_mutation_active()
        || generation != index_store.indexed_mutation_generation()
        || snapshot_unsafe()
    {
        return None;
    }
    response
}

fn try_handle_query_binary_direct_inner(
    runtime: &RedDBRuntime,
    sql: &str,
) -> Option<BinaryQueryResponse> {
    // Cheap prefix gate. Avoid parse for anything not a plain SELECT
    // (WITHIN, EXPLAIN, SET, BEGIN, …).
    let trimmed = sql.trim_start();
    if trimmed.len() < 6 {
        return None;
    }
    if !trimmed.as_bytes()[..6].eq_ignore_ascii_case(b"SELECT") {
        return None;
    }

    // Micro-fast-path for the benchmark's point lookup shape:
    // `SELECT id, ... FROM t WHERE id = N`. This avoids the full SQL
    // parser on high-QPS indexed point reads. The recognizer is deliberately
    // tiny; any alias/function/operator/extra clause falls back below.
    if let Some(parsed) = parse_simple_hash_eq_select(trimmed) {
        if let Some(resp) = execute_simple_hash_eq_select(runtime, &parsed) {
            return Some(resp);
        }
    }
    if let Some(parsed) = parse_simple_between_select(trimmed) {
        if let Some(resp) = execute_simple_between_select(runtime, &parsed) {
            return Some(resp);
        }
    }
    if let Some(parsed) = parse_simple_ordered_complex_select(trimmed) {
        if let Some(resp) = execute_simple_ordered_complex_select(runtime, &parsed) {
            return Some(resp);
        }
    }
    if let Some(parsed) = parse_simple_text_eq_int_gt_select(trimmed) {
        if let Some(resp) = execute_simple_text_eq_int_gt_select(runtime, &parsed) {
            return Some(resp);
        }
    }

    // Full parse. Cost ~50µs; amortised by the record allocations
    // skipped on hit. On miss the caller re-parses via `handle_query`.
    let expr = reddb_rql::modes::parse_multi(sql).ok()?;
    let tq = match &expr {
        QueryExpr::Table(tq) => tq,
        _ => return None,
    };

    if !is_shape_direct_eligible(tq) {
        return None;
    }

    execute_direct_scan(runtime, tq)
}

/// True when `filter` is a single leaf that `try_sorted_index_lookup`
/// can resolve without needing post-filter evaluation. For leaves the
/// index scan's LIMIT pushdown returns exactly the rows we want;
/// for composite `And`/`Or`/`Not` we need every row the index returns
/// to clear the full predicate before we can count it towards LIMIT.
fn filter_is_single_indexable_leaf(filter: &Filter) -> bool {
    matches!(
        filter,
        Filter::Between { .. } | Filter::Compare { .. } | Filter::In { .. }
    )
}

/// Detects the `And(leaf_a, leaf_b)` shape where **both** leaves resolve to
/// an exact index result (sorted range or hash-eq). When this holds,
/// `try_sorted_index_lookup` intersects the two id sets, and the intersection
/// is a complete answer to the full filter — so the outer LIMIT can be pushed
/// through to the intersector without losing rows.
fn is_shape_direct_eligible(tq: &TableQuery) -> bool {
    if let Some(source) = &tq.source {
        if !matches!(source, TableSource::Name(_)) {
            return false;
        }
    }
    if !tq.group_by.is_empty() || !tq.group_by_exprs.is_empty() {
        return false;
    }
    if tq.having.is_some() || tq.having_expr.is_some() {
        return false;
    }
    if !tq.order_by.is_empty() || tq.expand.is_some() {
        return false;
    }
    if tq.offset.is_some() {
        return false;
    }
    // This path runs without a statement, so it can't tell who asks for a
    // secret, a stored value or an embedding.
    if tq
        .where_expr
        .as_ref()
        .is_some_and(crate::runtime::where_subquery::expr_needs_statement)
    {
        return false;
    }
    if tq.select_items.is_empty() {
        return false;
    }

    for item in &tq.select_items {
        match item {
            SelectItem::Wildcard => {}
            SelectItem::Expr { expr, alias: _ } => {
                if !matches!(expr, Expr::Column { .. }) {
                    return false;
                }
            }
        }
    }

    true
}

fn execute_direct_scan(runtime: &RedDBRuntime, tq: &TableQuery) -> Option<BinaryQueryResponse> {
    let manager = open_unchecked_table(runtime, &tq.table)?;
    let effective_filter = crate::runtime::query_exec::bound_table_filter(&runtime.db(), tq);

    // Defer to execute_query's point-lookup path when WHERE reduces
    // to `rid = N` — that path handles MVCC + error shapes
    // we don't want to re-implement here.
    if extract_entity_id_from_filter(&effective_filter).is_some() {
        return None;
    }

    let db = runtime.db();
    let limit = tq.limit.map(|l| l as usize);
    let hard_limit = limit.unwrap_or(usize::MAX);
    let schema_columns = manager.column_schema();
    let schema_slice = schema_columns.as_ref().map(|schema| schema.as_slice());
    let mut body = DirectResultBuffer::new(runtime);
    let mut _columns_charge = None;
    let mut cols: Option<Vec<WireColumn>> = None;
    let mut row_count: u32 = 0;
    let whole_rows = tq
        .select_items
        .iter()
        .any(|item| matches!(item, SelectItem::Wildcard));
    // `*` met a row with a field that the answer has no column for. Only the
    // standard path can list the fields of every row.
    let mut unlisted_field = false;

    // Inline row-emit macro — avoids a shared `FnMut` closure whose
    // state captures force every call through an indirect dispatch,
    // measurably slower on the select_filtered hot loop (AND filter
    // with single-indexed leaf can iterate tens of thousands of ids).
    macro_rules! emit_one {
        ($entity:expr) => {{
            let entity: &UnifiedEntity = $entity;
            if !entity.data.is_row() || !entity_visible_under_current_snapshot(entity) {
                // skip
            } else if let EntityData::Row(ref row) = entity.data {
                if cols.is_none() {
                    _columns_charge =
                        match body.workspace(query_columns_bytes(tq, schema_slice, Some(row))) {
                            Ok(charge) => Some(charge),
                            Err(error) => {
                                body.fail(error);
                                None
                            }
                        };
                    if !body.failed() {
                        let resolved = match schema_slice {
                            Some(schema) => resolve_wire_columns_from_query_schema(tq, schema),
                            None => resolve_wire_columns(tq, row),
                        };
                        body.header(resolved.iter().map(|col| col.name.as_ref()));
                        cols = Some(resolved);
                    }
                }
                if let Some(cols_ref) = cols.as_ref() {
                    if whole_rows && !lists_every_field(cols_ref, row, schema_columns.as_ref()) {
                        unlisted_field = true;
                    } else if body.row(entity, row, cols_ref) {
                        row_count += 1;
                    }
                }
            }
        }};
    }

    if let Some(filter) = effective_filter.as_ref() {
        // ── Filtered / indexed path ───────────────────────────────
        let idx_store = runtime.index_store_ref();
        // LIMIT pushdown is only safe when the filter is a single
        // indexable leaf. For composite `And(_, _)` we can't push the
        // outer LIMIT to `try_sorted_index_lookup`, because that
        // propagates it to each leaf's index scan — truncating the
        // candidate sets before the intersection and dropping matches.
        // (See `fast_path_and_with_limit_returns_same_row_count_as_standard`
        //  for the regression-guard.)
        let index_limit = if filter_is_single_indexable_leaf(filter) {
            limit
        } else {
            None
        };
        let ids = match try_sorted_index_lookup(filter, tq.table.as_str(), idx_store, index_limit) {
            Ok(Some(ids)) => ids,
            Ok(None) => match try_hash_eq_lookup(filter, tq.table.as_str(), idx_store) {
                Ok(ids) => {
                    let ids = ids?;
                    // The key of `7` is not the key of a stored `7.0`.
                    if ids.is_empty() && !hash_miss_answers_filter(&db, &tq.table, filter) {
                        return None;
                    }
                    ids
                }
                Err(error) => {
                    return Some(build_legacy_error_frame(error.to_string().as_bytes()).into())
                }
            },
            Err(error) => {
                return Some(build_legacy_error_frame(error.to_string().as_bytes()).into())
            }
        };
        if ids.is_empty() {
            return encode_empty_direct_select(runtime, tq, schema_slice);
        }
        let table_name = tq.table.as_str();
        let table_alias = tq.alias.as_deref().unwrap_or(table_name);
        let compiled_filter = match schema_slice {
            Some(schema) => {
                CompiledEntityFilter::compile_with_schema(filter, table_name, table_alias, schema)
            }
            None => CompiledEntityFilter::compile(filter, table_name, table_alias),
        };
        let mut predicate_error = None;
        let scan = manager.try_for_each_id(&ids, usize::MAX, |_, entity| {
            if body.failed() || (row_count as usize) >= hard_limit {
                return false;
            }
            let matches = compiled_filter.try_evaluate(entity).and_then(|decision| {
                decision.try_resolve_with_fallback(|| {
                    evaluate_entity_filter_result_with_db(
                        Some(db.as_ref()),
                        entity,
                        filter,
                        table_name,
                        table_alias,
                    )
                })
            });
            match matches {
                Ok(true) => emit_one!(entity),
                Ok(false) => return true,
                Err(error) => {
                    predicate_error = Some(error);
                    return false;
                }
            }
            !unlisted_field && !body.failed() && (row_count as usize) < hard_limit
        });
        // A frame already contains any accepted prefix. Publish only an error
        // on a rejected predicate/read, never that partial result or a retry.
        if let Some(error) = predicate_error.or_else(|| scan.err().map(crate::RedDBError::from)) {
            return Some(build_legacy_error_frame(error.to_string().as_bytes()).into());
        }
        // Deleted rows can fill the LIMIT of the lookup. The standard path
        // then looks up every candidate.
        if !body.failed()
            && index_limit
                .is_some_and(|limit| lookup_stopped_too_early(ids.len(), limit, row_count as usize))
        {
            return None;
        }
    } else {
        // ── Unfiltered LIMIT path ─────────────────────────────────
        // Require explicit LIMIT — we don't want to materialise an
        // unbounded scan here (the runtime's canonical path has the
        // parallel-scan branch for that).
        limit?;
        let scan = manager.rows(crate::storage::Versions::All).each(|entity| {
            if body.failed() || (row_count as usize) >= hard_limit {
                return false;
            }
            emit_one!(entity);
            !unlisted_field && !body.failed() && (row_count as usize) < hard_limit
        });
        if let Err(error) = scan {
            return Some(build_legacy_error_frame(error.to_string().as_bytes()).into());
        }
    }

    if unlisted_field {
        return None;
    }
    if body.failed() {
        return Some(body.finish(row_count));
    }
    if cols.is_none() {
        return encode_empty_direct_select(runtime, tq, schema_slice);
    }
    Some(body.finish(row_count))
}

struct SimpleHashEqSelect {
    table: String,
    columns: Vec<String>,
    filter_column: String,
    value: u64,
}

struct SimpleBetweenSelect {
    table: String,
    columns: Vec<String>,
    filter_column: String,
    low: i64,
    high: i64,
}

struct SimpleTextEqIntGtSelect {
    table: String,
    columns: Vec<String>,
    eq_column: String,
    eq_value: String,
    range_column: String,
    threshold: i64,
}

struct SimpleOrderedComplexSelect {
    table: String,
    columns: Vec<String>,
    eq_column: String,
    eq_value: String,
    range_column: String,
    low: i64,
    high: i64,
    float_column: String,
    threshold: f64,
    limit: Option<usize>,
}

struct SimpleSelectParts<'a> {
    table: &'a str,
    columns: Vec<String>,
    predicate: &'a str,
}

struct SimpleOrderedSelectParts<'a> {
    table: &'a str,
    columns: Vec<String>,
    predicate: &'a str,
    order_clause: &'a str,
}

const SIMPLE_INDEX_BREAK_EVEN_CAP: usize = 200_000;

fn parse_simple_projection_columns(projection: &str) -> Option<Vec<String>> {
    let mut columns = Vec::new();
    for raw in projection.split(',') {
        let col = raw.trim();
        if col.is_empty() || !is_simple_identifier(col) {
            return None;
        }
        columns.push(col.to_string());
    }
    if columns.is_empty() {
        return None;
    }
    Some(columns)
}

fn parse_simple_select_parts(sql: &str) -> Option<SimpleSelectParts<'_>> {
    let mut rest = strip_keyword(sql.trim(), "SELECT")?.trim_start();
    let from_pos = find_ascii_ci(rest, " FROM ")?;
    let projection = rest[..from_pos].trim();
    rest = rest[from_pos + " FROM ".len()..].trim_start();

    let where_pos = find_ascii_ci(rest, " WHERE ")?;
    let table = rest[..where_pos].trim();
    let predicate = rest[where_pos + " WHERE ".len()..].trim();

    if table.is_empty() || !is_simple_identifier(table) {
        return None;
    }

    Some(SimpleSelectParts {
        table,
        columns: parse_simple_projection_columns(projection)?,
        predicate,
    })
}

fn parse_simple_ordered_select_parts(sql: &str) -> Option<SimpleOrderedSelectParts<'_>> {
    let mut rest = strip_keyword(sql.trim(), "SELECT")?.trim_start();
    let from_pos = find_ascii_ci(rest, " FROM ")?;
    let projection = rest[..from_pos].trim();
    rest = rest[from_pos + " FROM ".len()..].trim_start();

    let where_pos = find_ascii_ci(rest, " WHERE ")?;
    let table = rest[..where_pos].trim();
    rest = rest[where_pos + " WHERE ".len()..].trim();

    let order_pos = find_ascii_ci(rest, " ORDER BY ")?;
    let predicate = rest[..order_pos].trim();
    let order_clause = rest[order_pos + " ORDER BY ".len()..].trim();

    if table.is_empty() || !is_simple_identifier(table) {
        return None;
    }

    Some(SimpleOrderedSelectParts {
        table,
        columns: parse_simple_projection_columns(projection)?,
        predicate,
        order_clause,
    })
}

fn parse_simple_hash_eq_select(sql: &str) -> Option<SimpleHashEqSelect> {
    let parts = parse_simple_select_parts(sql)?;
    let eq_pos = parts.predicate.find('=')?;
    let field = parts.predicate[..eq_pos].trim();
    let value_text = parts.predicate[eq_pos + 1..].trim();
    if field.is_empty() || !is_simple_identifier(field) {
        return None;
    }

    let value_text = value_text.strip_suffix(';').unwrap_or(value_text).trim();
    if value_text.is_empty() || !value_text.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }

    Some(SimpleHashEqSelect {
        table: parts.table.to_string(),
        columns: parts.columns,
        filter_column: field.to_string(),
        value: value_text.parse().ok()?,
    })
}

fn parse_simple_between_select(sql: &str) -> Option<SimpleBetweenSelect> {
    let parts = parse_simple_select_parts(sql)?;
    let between_pos = find_ascii_ci(parts.predicate, " BETWEEN ")?;
    let field = parts.predicate[..between_pos].trim();
    let bounds = parts.predicate[between_pos + " BETWEEN ".len()..].trim();
    if field.is_empty() || !is_simple_identifier(field) {
        return None;
    }

    let and_pos = find_ascii_ci(bounds, " AND ")?;
    let low_text = bounds[..and_pos].trim();
    let high_text = bounds[and_pos + " AND ".len()..].trim();
    let high_text = high_text.strip_suffix(';').unwrap_or(high_text).trim();
    let low = parse_i64_literal(low_text)?;
    let high = parse_i64_literal(high_text)?;
    if high < low {
        return None;
    }

    Some(SimpleBetweenSelect {
        table: parts.table.to_string(),
        columns: parts.columns,
        filter_column: field.to_string(),
        low,
        high,
    })
}

fn parse_simple_text_eq_int_gt_select(sql: &str) -> Option<SimpleTextEqIntGtSelect> {
    let parts = parse_simple_select_parts(sql)?;
    let and_pos = find_ascii_ci(parts.predicate, " AND ")?;
    let left = parts.predicate[..and_pos].trim();
    let right = parts.predicate[and_pos + " AND ".len()..].trim();

    let ((eq_column, eq_value), (range_column, threshold)) =
        match (parse_text_eq_clause(left), parse_int_gt_clause(right)) {
            (Some(eq), Some(gt)) => (eq, gt),
            _ => match (parse_text_eq_clause(right), parse_int_gt_clause(left)) {
                (Some(eq), Some(gt)) => (eq, gt),
                _ => return None,
            },
        };

    Some(SimpleTextEqIntGtSelect {
        table: parts.table.to_string(),
        columns: parts.columns,
        eq_column,
        eq_value,
        range_column,
        threshold,
    })
}

fn parse_simple_ordered_complex_select(sql: &str) -> Option<SimpleOrderedComplexSelect> {
    let parts = parse_simple_ordered_select_parts(sql)?;
    let (order_column, limit) = parse_order_by_desc_clause(parts.order_clause)?;

    let first_and = find_ascii_ci(parts.predicate, " AND ")?;
    let eq_clause = parts.predicate[..first_and].trim();
    let rest = parts.predicate[first_and + " AND ".len()..].trim();
    let (eq_column, eq_value) = parse_text_eq_clause(eq_clause)?;

    let between_pos = find_ascii_ci(rest, " BETWEEN ")?;
    let range_column = rest[..between_pos].trim();
    if range_column.is_empty() || !is_simple_identifier(range_column) {
        return None;
    }
    let bounds_and_float = rest[between_pos + " BETWEEN ".len()..].trim();
    let low_end = find_ascii_ci(bounds_and_float, " AND ")?;
    let low_text = bounds_and_float[..low_end].trim();
    let high_and_float = bounds_and_float[low_end + " AND ".len()..].trim();
    let high_end = find_ascii_ci(high_and_float, " AND ")?;
    let high_text = high_and_float[..high_end].trim();
    let float_clause = high_and_float[high_end + " AND ".len()..].trim();

    let low = parse_i64_literal(low_text)?;
    let high = parse_i64_literal(high_text)?;
    if high < low {
        return None;
    }

    let (float_column, threshold) = parse_float_gt_clause(float_clause)?;
    if order_column != float_column {
        return None;
    }

    Some(SimpleOrderedComplexSelect {
        table: parts.table.to_string(),
        columns: parts.columns,
        eq_column,
        eq_value,
        range_column: range_column.to_string(),
        low,
        high,
        float_column,
        threshold,
        limit,
    })
}

fn parse_text_eq_clause(clause: &str) -> Option<(String, String)> {
    let eq_pos = clause.find('=')?;
    let field = clause[..eq_pos].trim();
    let value_text = clause[eq_pos + 1..].trim();
    if field.is_empty() || !is_simple_identifier(field) {
        return None;
    }
    Some((field.to_string(), parse_sql_single_quoted_text(value_text)?))
}

fn parse_int_gt_clause(clause: &str) -> Option<(String, i64)> {
    let gt_pos = clause.find('>')?;
    let field = clause[..gt_pos].trim();
    let value_text = clause[gt_pos + 1..].trim();
    if field.is_empty() || !is_simple_identifier(field) {
        return None;
    }
    if value_text.starts_with('=') {
        return None;
    }
    let value_text = value_text.strip_suffix(';').unwrap_or(value_text).trim();
    Some((field.to_string(), parse_i64_literal(value_text)?))
}

fn parse_float_gt_clause(clause: &str) -> Option<(String, f64)> {
    let gt_pos = clause.find('>')?;
    let field = clause[..gt_pos].trim();
    let value_text = clause[gt_pos + 1..].trim();
    if field.is_empty() || !is_simple_identifier(field) {
        return None;
    }
    if value_text.starts_with('=') {
        return None;
    }
    let value = parse_f64_literal(value_text)?;
    Some((field.to_string(), value))
}

fn parse_order_by_desc_clause(clause: &str) -> Option<(String, Option<usize>)> {
    let mut order_text = clause.strip_suffix(';').unwrap_or(clause).trim();
    let mut limit = None;
    if let Some(limit_pos) = find_ascii_ci(order_text, " LIMIT ") {
        let limit_text = order_text[limit_pos + " LIMIT ".len()..].trim();
        limit = Some(parse_usize_literal(
            limit_text.strip_suffix(';').unwrap_or(limit_text),
        )?);
        order_text = order_text[..limit_pos].trim();
    }

    let mut parts = order_text.split_whitespace();
    let column = parts.next()?;
    let direction = parts.next()?;
    if parts.next().is_some() || !is_simple_identifier(column) {
        return None;
    }
    if !direction.eq_ignore_ascii_case("DESC") {
        return None;
    }
    Some((column.to_string(), limit))
}

fn parse_sql_single_quoted_text(text: &str) -> Option<String> {
    let text = text.strip_suffix(';').unwrap_or(text).trim();
    if !text.starts_with('\'') || !text.ends_with('\'') || text.len() < 2 {
        return None;
    }
    let inner = &text[1..text.len() - 1];
    let mut out = String::with_capacity(inner.len());
    let mut chars = inner.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\'' {
            if chars.next_if_eq(&'\'').is_some() {
                out.push('\'');
            } else {
                return None;
            }
        } else {
            out.push(ch);
        }
    }
    Some(out)
}

fn execute_simple_hash_eq_select(
    runtime: &RedDBRuntime,
    parsed: &SimpleHashEqSelect,
) -> Option<BinaryQueryResponse> {
    let manager = open_unchecked_table(runtime, &parsed.table)?;
    let idx_store = runtime.index_store_ref();
    let idx = idx_store.find_hash_index_for_column(&parsed.table, &parsed.filter_column)?;
    // Key and row check below are those of an INTEGER. A BIGINT or a FLOAT also
    // holds the value, so the standard path answers for other types.
    if !stores_integers(runtime, &parsed.table, &parsed.filter_column) {
        return None;
    }
    let key = parsed.value.to_le_bytes();
    let ids = match idx_store.hash_lookup(&parsed.table, idx.hash_lookup_name().as_ref(), &key) {
        Ok(ids) => ids,
        Err(error) => return Some(build_legacy_error_frame(error.as_bytes()).into()),
    };
    if ids.is_empty() {
        return Some(encode_empty_simple_select(runtime, &parsed.columns));
    }

    execute_simple_indexed_select(runtime, &manager, &parsed.columns, &ids, |schema| {
        SimpleRowPredicate::EqU64 {
            field: RowFieldAccessor::for_column(&parsed.filter_column, schema),
            expected: parsed.value,
        }
    })
}

fn stores_integers(runtime: &RedDBRuntime, table: &str, column: &str) -> bool {
    let Some(contract) = runtime.db().collection_contract_arc(table) else {
        return false;
    };
    contract
        .declared_columns
        .iter()
        .find(|declared| declared.name == column)
        .and_then(|declared| reddb_types::knowledge::resolve_type_name(&declared.data_type))
        .is_some_and(|ty| matches!(ty, DataType::Integer | DataType::UnsignedInteger))
}

fn execute_simple_between_select(
    runtime: &RedDBRuntime,
    parsed: &SimpleBetweenSelect,
) -> Option<BinaryQueryResponse> {
    let manager = open_unchecked_table(runtime, &parsed.table)?;
    let idx_store = runtime.index_store_ref();
    if !idx_store
        .sorted
        .has_index(&parsed.table, &parsed.filter_column)
    {
        return None;
    }
    let low_value = Value::Integer(parsed.low);
    let high_value = Value::Integer(parsed.high);
    let low = value_to_canonical_key(&low_value)?;
    let high = value_to_canonical_key(&high_value)?;
    let ids = match idx_store.sorted_range_candidates(
        &parsed.table,
        &parsed.filter_column,
        (
            std::ops::Bound::Included(low),
            std::ops::Bound::Included(high),
        ),
        SIMPLE_INDEX_BREAK_EVEN_CAP + 1,
        false,
        None,
    ) {
        Ok(ids) => ids?,
        Err(error) => return Some(build_legacy_error_frame(error.to_string().as_bytes()).into()),
    };
    if ids.is_empty() {
        return Some(encode_empty_simple_select(runtime, &parsed.columns));
    }
    if ids.len() > SIMPLE_INDEX_BREAK_EVEN_CAP {
        return None;
    }

    execute_simple_indexed_select(runtime, &manager, &parsed.columns, &ids, |schema| {
        SimpleRowPredicate::BetweenI64 {
            field: RowFieldAccessor::for_column(&parsed.filter_column, schema),
            low: parsed.low,
            high: parsed.high,
        }
    })
}

fn execute_simple_text_eq_int_gt_select(
    runtime: &RedDBRuntime,
    parsed: &SimpleTextEqIntGtSelect,
) -> Option<BinaryQueryResponse> {
    let manager = open_unchecked_table(runtime, &parsed.table)?;
    let idx_store = runtime.index_store_ref();
    let index_columns = vec![parsed.eq_column.clone(), parsed.range_column.clone()];
    if !idx_store
        .sorted
        .has_composite_index(&parsed.table, &index_columns)
    {
        return None;
    }

    let eq_key = value_to_canonical_key(&Value::text(parsed.eq_value.as_str()))?;
    let low_threshold = parsed.threshold.checked_add(1)?;
    let low_value = Value::Integer(low_threshold);
    let low = value_to_canonical_key(&low_value)?;
    let high = match &low {
        CanonicalKey::Signed(family, _) => CanonicalKey::Signed(*family, i64::MAX),
        _ => return None,
    };
    let ids = match idx_store.composite_range_candidates(
        &parsed.table,
        &index_columns,
        &[eq_key],
        low,
        high,
        SIMPLE_INDEX_BREAK_EVEN_CAP + 1,
    ) {
        Ok(ids) => ids?,
        Err(error) => return Some(build_legacy_error_frame(error.to_string().as_bytes()).into()),
    };
    if ids.is_empty() {
        return Some(encode_empty_simple_select(runtime, &parsed.columns));
    }
    if ids.len() > SIMPLE_INDEX_BREAK_EVEN_CAP {
        return None;
    }

    execute_simple_indexed_select(runtime, &manager, &parsed.columns, &ids, |schema| {
        SimpleRowPredicate::TextEqIntGt {
            text_field: RowFieldAccessor::for_column(&parsed.eq_column, schema),
            expected_text: parsed.eq_value.clone(),
            int_field: RowFieldAccessor::for_column(&parsed.range_column, schema),
            threshold: parsed.threshold,
        }
    })
}

struct OrderedCandidate {
    score: f64,
    tie_id: u64,
    entity_id: EntityId,
}

fn compare_ordered_candidate(
    left: &OrderedCandidate,
    right: &OrderedCandidate,
) -> std::cmp::Ordering {
    right
        .score
        .partial_cmp(&left.score)
        .unwrap_or(std::cmp::Ordering::Equal)
        .then(left.tie_id.cmp(&right.tie_id))
}

fn execute_simple_ordered_complex_select(
    runtime: &RedDBRuntime,
    parsed: &SimpleOrderedComplexSelect,
) -> Option<BinaryQueryResponse> {
    let manager = open_unchecked_table(runtime, &parsed.table)?;
    let idx_store = runtime.index_store_ref();
    let index_columns = vec![parsed.eq_column.clone(), parsed.range_column.clone()];
    if !idx_store
        .sorted
        .has_composite_index(&parsed.table, &index_columns)
    {
        return None;
    }

    let eq_key = value_to_canonical_key(&Value::text(parsed.eq_value.as_str()))?;
    let low_value = Value::Integer(parsed.low);
    let high_value = Value::Integer(parsed.high);
    let low = value_to_canonical_key(&low_value)?;
    let high = value_to_canonical_key(&high_value)?;
    let ids = match idx_store.composite_range_candidates(
        &parsed.table,
        &index_columns,
        &[eq_key],
        low,
        high,
        SIMPLE_INDEX_BREAK_EVEN_CAP + 1,
    ) {
        Ok(ids) => ids?,
        Err(error) => return Some(build_legacy_error_frame(error.to_string().as_bytes()).into()),
    };
    if ids.is_empty() {
        return Some(encode_empty_simple_select(runtime, &parsed.columns));
    }
    if ids.len() > SIMPLE_INDEX_BREAK_EVEN_CAP {
        return None;
    }

    let schema_columns = manager.column_schema();
    let schema_slice = schema_columns.as_ref().map(|schema| schema.as_slice());
    let city_field = RowFieldAccessor::for_column(&parsed.eq_column, schema_slice);
    let age_field = RowFieldAccessor::for_column(&parsed.range_column, schema_slice);
    let score_field = RowFieldAccessor::for_column(&parsed.float_column, schema_slice);
    let id_field = RowFieldAccessor::for_column("id", schema_slice);
    let mut body = DirectResultBuffer::new(runtime);
    if body.failed() {
        return Some(body.finish(0));
    }
    let _candidates_charge = match body.workspace(
        ids.len()
            .saturating_mul(std::mem::size_of::<OrderedCandidate>()),
    ) {
        Ok(charge) => charge,
        Err(error) => return Some(buffer_error(error)),
    };
    let mut candidates: Vec<OrderedCandidate> = Vec::with_capacity(ids.len());

    let scan = manager.try_for_each_id(&ids, usize::MAX, |_, entity| {
        if !entity.data.is_row() || !entity_visible_under_current_snapshot(entity) {
            return true;
        }
        let EntityData::Row(ref row) = entity.data else {
            return true;
        };
        if !value_text_eq(city_field.value(row), parsed.eq_value.as_str()) {
            return true;
        }
        if !value_between_i64(age_field.value(row), parsed.low, parsed.high) {
            return true;
        }
        let Some(score) = value_as_f64(score_field.value(row)) else {
            return true;
        };
        if score <= parsed.threshold {
            return true;
        }

        candidates.push(OrderedCandidate {
            score,
            tie_id: value_as_u64(id_field.value(row)).unwrap_or_else(|| entity.id.raw()),
            entity_id: entity.id,
        });
        true
    });
    if let Err(error) = scan {
        return Some(build_legacy_error_frame(error.to_string().as_bytes()).into());
    }

    if candidates.is_empty() {
        return Some(encode_empty_simple_select(runtime, &parsed.columns));
    }
    if let Some(limit) = parsed.limit {
        if candidates.len() > limit {
            candidates.select_nth_unstable_by(limit, compare_ordered_candidate);
            candidates.truncate(limit);
        }
    }
    if candidates.is_empty() {
        return Some(encode_empty_simple_select(runtime, &parsed.columns));
    }
    candidates.sort_unstable_by(compare_ordered_candidate);

    let _columns_charge = match body.workspace(named_columns_bytes(&parsed.columns)) {
        Ok(charge) => charge,
        Err(error) => return Some(buffer_error(error)),
    };
    let cols = match schema_columns.as_ref() {
        Some(schema) => resolve_wire_columns_from_schema(&parsed.columns, schema.as_slice()),
        None => {
            let mut first_row_cols: Option<Vec<WireColumn>> = None;
            let scan =
                manager.try_for_each_id(&[candidates[0].entity_id], usize::MAX, |_, entity| {
                    if first_row_cols.is_some() {
                        return false;
                    }
                    if let EntityData::Row(ref row) = entity.data {
                        first_row_cols =
                            Some(resolve_wire_columns_from_names(&parsed.columns, row));
                    }
                    false
                });
            if let Err(error) = scan {
                return Some(build_legacy_error_frame(error.to_string().as_bytes()).into());
            }
            first_row_cols.unwrap_or_else(|| {
                parsed
                    .columns
                    .iter()
                    .map(|name| resolve_named_wire_column_for_empty_row(name, name))
                    .collect()
            })
        }
    };

    body.header(cols.iter().map(|col| col.name.as_ref()));
    let mut row_count: u32 = 0;
    let slots_bytes = candidates.len().saturating_mul(
        std::mem::size_of::<EntityId>() + std::mem::size_of::<Option<GrowingQueryBuffer<'_>>>(),
    );
    let _slots_charge = match body.workspace(slots_bytes) {
        Ok(charge) => charge,
        Err(error) => return Some(buffer_error(error)),
    };
    let candidate_ids: Vec<EntityId> = candidates
        .iter()
        .map(|candidate| candidate.entity_id)
        .collect();
    let mut encoded_rows: Vec<Option<GrowingQueryBuffer<'_>>> =
        Vec::with_capacity(candidate_ids.len());
    encoded_rows.resize_with(candidate_ids.len(), || None);
    // Segment traversal need not match candidate order. Retain each admitted row
    // in its input slot, then append in the sorted order, charging both owners.
    // Keep the row owner inline: a shared Bytes owner would add one unaccounted
    // heap allocation per row even though these rows never need to be cloned.
    let scan = manager.try_for_each_id(&candidate_ids, usize::MAX, |candidate_idx, entity| {
        if body.failed() {
            return false;
        }
        let EntityData::Row(ref row) = entity.data else {
            return true;
        };
        if !entity_visible_under_current_snapshot(entity) {
            return true;
        }
        match body.encoded_row(entity, row, &cols) {
            Ok(bytes) => encoded_rows[candidate_idx] = Some(bytes),
            Err(error) => body.fail(error),
        }
        !body.failed()
    });
    if let Err(error) = scan {
        return Some(build_legacy_error_frame(error.to_string().as_bytes()).into());
    }
    for row_bytes in encoded_rows.into_iter().flatten() {
        if !body.append_encoded(row_bytes.as_slice()) {
            break;
        }
        row_count += 1;
    }
    Some(body.finish(row_count))
}

fn execute_simple_indexed_select<FBuild>(
    runtime: &RedDBRuntime,
    manager: &SegmentManager,
    columns: &[String],
    ids: &[EntityId],
    build_predicate: FBuild,
) -> Option<BinaryQueryResponse>
where
    FBuild: FnOnce(Option<&[String]>) -> SimpleRowPredicate,
{
    let schema_columns = manager.column_schema();
    let schema_slice = schema_columns.as_ref().map(|schema| schema.as_slice());
    let row_predicate = build_predicate(schema_slice);
    let mut body = DirectResultBuffer::new(runtime);
    let _columns_charge = match body.workspace(named_columns_bytes(columns)) {
        Ok(charge) => charge,
        Err(error) => return Some(buffer_error(error)),
    };
    let mut cols: Option<Vec<WireColumn>> = None;
    let mut row_count: u32 = 0;
    let scan = manager.try_for_each_id(ids, usize::MAX, |_, entity| {
        if body.failed() {
            return false;
        }
        if !entity_visible_under_current_snapshot(entity) {
            return true;
        }
        let EntityData::Row(ref row) = entity.data else {
            return true;
        };
        if !row_predicate.matches(row) {
            return true;
        }
        if cols.is_none() {
            let resolved = match schema_slice {
                Some(schema) => resolve_wire_columns_from_schema(columns, schema),
                None => resolve_wire_columns_from_names(columns, row),
            };
            body.header(resolved.iter().map(|col| col.name.as_ref()));
            cols = Some(resolved);
        }
        if body.row(
            entity,
            row,
            cols.as_ref().expect("columns resolved before encoding"),
        ) {
            row_count += 1;
        }
        !body.failed()
    });
    if let Err(error) = scan {
        return Some(build_legacy_error_frame(error.to_string().as_bytes()).into());
    }
    if cols.is_none() && !body.failed() {
        body.header(columns.iter().map(String::as_str));
    }
    Some(body.finish(row_count))
}

fn encode_empty_simple_select(runtime: &RedDBRuntime, columns: &[String]) -> BinaryQueryResponse {
    let mut body = DirectResultBuffer::new(runtime);
    body.header(columns.iter().map(String::as_str));
    body.finish(0)
}

fn encode_empty_direct_select(
    runtime: &RedDBRuntime,
    tq: &TableQuery,
    schema: Option<&[String]>,
) -> Option<BinaryQueryResponse> {
    let mut body = DirectResultBuffer::new(runtime);
    let _columns_charge = match body.workspace(query_columns_bytes(tq, schema, None)) {
        Ok(charge) => charge,
        Err(error) => return Some(buffer_error(error)),
    };
    let cols = match schema {
        Some(schema) => resolve_wire_columns_from_query_schema(tq, schema),
        None => resolve_wire_columns_for_empty_projection(tq)?,
    };
    body.header(cols.iter().map(|column| column.name.as_ref()));
    Some(body.finish(0))
}

enum RowFieldAccessor {
    Index { index: usize, name: String },
    Name(String),
}

impl RowFieldAccessor {
    fn for_column(column: &str, schema: Option<&[String]>) -> Self {
        if let Some(index) =
            schema.and_then(|columns| columns.iter().position(|name| name == column))
        {
            Self::Index {
                index,
                name: column.to_string(),
            }
        } else {
            Self::Name(column.to_string())
        }
    }

    fn value<'a>(&self, row: &'a RowData) -> Option<&'a Value> {
        match self {
            // A row can have its own order: after `ALTER TABLE`, or when an `INSERT`
            // left a column out.
            Self::Index { index, name }
                if row
                    .schema
                    .as_ref()
                    .is_none_or(|schema| schema.get(*index) == Some(name)) =>
            {
                row.columns
                    .get(*index)
                    .or_else(|| row.get_field(name.as_str()))
            }
            Self::Index { name, .. } => row.get_field(name.as_str()),
            Self::Name(name) => row.get_field(name.as_str()),
        }
    }
}

enum SimpleRowPredicate {
    EqU64 {
        field: RowFieldAccessor,
        expected: u64,
    },
    BetweenI64 {
        field: RowFieldAccessor,
        low: i64,
        high: i64,
    },
    TextEqIntGt {
        text_field: RowFieldAccessor,
        expected_text: String,
        int_field: RowFieldAccessor,
        threshold: i64,
    },
}

impl SimpleRowPredicate {
    fn matches(&self, row: &RowData) -> bool {
        match self {
            Self::EqU64 { field, expected } => value_eq_u64(field.value(row), *expected),
            Self::BetweenI64 { field, low, high } => {
                value_between_i64(field.value(row), *low, *high)
            }
            Self::TextEqIntGt {
                text_field,
                expected_text,
                int_field,
                threshold,
            } => {
                value_text_eq(text_field.value(row), expected_text.as_str())
                    && value_gt_i64(int_field.value(row), *threshold)
            }
        }
    }
}

fn parse_i64_literal(text: &str) -> Option<i64> {
    let rest = text.strip_prefix('-').unwrap_or(text);
    if rest.is_empty() || !rest.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    text.parse().ok()
}

fn parse_f64_literal(text: &str) -> Option<f64> {
    let text = text.strip_suffix(';').unwrap_or(text).trim();
    if text.is_empty() {
        return None;
    }
    let value: f64 = text.parse().ok()?;
    value.is_finite().then_some(value)
}

fn parse_usize_literal(text: &str) -> Option<usize> {
    let text = text.strip_suffix(';').unwrap_or(text).trim();
    if text.is_empty() || !text.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    text.parse().ok()
}

fn value_eq_u64(value: Option<&Value>, expected: u64) -> bool {
    match value {
        Some(Value::UnsignedInteger(v)) => *v == expected,
        Some(Value::Integer(v)) => *v >= 0 && *v as u64 == expected,
        _ => false,
    }
}

fn value_as_u64(value: Option<&Value>) -> Option<u64> {
    match value {
        Some(Value::UnsignedInteger(v)) => Some(*v),
        Some(Value::Integer(v)) if *v >= 0 => Some(*v as u64),
        _ => None,
    }
}

fn value_as_f64(value: Option<&Value>) -> Option<f64> {
    match value {
        Some(Value::Float(v)) if v.is_finite() => Some(*v),
        Some(Value::Integer(v)) => Some(*v as f64),
        Some(Value::UnsignedInteger(v)) => Some(*v as f64),
        _ => None,
    }
}

fn value_between_i64(value: Option<&Value>, low: i64, high: i64) -> bool {
    match value {
        Some(Value::Integer(v)) => *v >= low && *v <= high,
        Some(Value::UnsignedInteger(v)) if low >= 0 => {
            let low = low as u64;
            let high = high as u64;
            *v >= low && *v <= high
        }
        _ => false,
    }
}

fn value_gt_i64(value: Option<&Value>, threshold: i64) -> bool {
    match value {
        Some(Value::Integer(v)) => *v > threshold,
        Some(Value::UnsignedInteger(v)) if threshold >= 0 => *v > threshold as u64,
        Some(Value::UnsignedInteger(_)) => true,
        _ => false,
    }
}

fn value_text_eq(value: Option<&Value>, expected: &str) -> bool {
    match value {
        Some(Value::Text(v)) => v.as_ref() == expected,
        _ => false,
    }
}

fn strip_keyword<'a>(input: &'a str, keyword: &str) -> Option<&'a str> {
    if input.len() < keyword.len() {
        return None;
    }
    let (head, tail) = input.split_at(keyword.len());
    if head.eq_ignore_ascii_case(keyword) {
        Some(tail)
    } else {
        None
    }
}

fn find_ascii_ci(haystack: &str, needle: &str) -> Option<usize> {
    haystack
        .as_bytes()
        .windows(needle.len())
        .position(|window| window.eq_ignore_ascii_case(needle.as_bytes()))
}

fn is_simple_identifier(value: &str) -> bool {
    let mut chars = value.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    if !(first == '_' || first.is_ascii_alphabetic()) {
        return false;
    }
    chars.all(|ch| ch == '_' || ch.is_ascii_alphanumeric())
}

#[derive(Clone)]
struct WireColumn {
    name: Arc<str>,
    source: WireColumnSource,
}

#[derive(Clone)]
enum WireColumnSource {
    Rid,
    CreatedAt,
    UpdatedAt,
    RowIndexTrusted { index: usize, name: Arc<str> },
    RowIndex { index: usize, name: Arc<str> },
    RowName(Arc<str>),
}

/// Whether `columns` has every field of `row`. The column list of a table keeps
/// its first form until a restart, so a row can have a field that came later.
fn lists_every_field(
    columns: &[WireColumn],
    row: &RowData,
    table: Option<&Arc<Vec<String>>>,
) -> bool {
    if let (None, Some(own), Some(table)) = (&row.named, &row.schema, table) {
        if Arc::ptr_eq(own, table) {
            return true;
        }
    }
    row.iter_fields()
        .all(|(name, _)| columns.iter().any(|column| &*column.name == name))
}

fn resolve_wire_columns(tq: &TableQuery, row: &RowData) -> Vec<WireColumn> {
    let wildcard = tq
        .select_items
        .iter()
        .any(|it| matches!(it, SelectItem::Wildcard));

    if wildcard {
        let fields = row.schema.as_ref().map_or_else(
            || row.named.as_ref().map_or(0, |named| named.len()),
            |schema| schema.len(),
        );
        let mut out = Vec::with_capacity(3 + fields);
        out.push(WireColumn::system("rid", WireColumnSource::Rid));
        out.push(WireColumn::system(
            "created_at",
            WireColumnSource::CreatedAt,
        ));
        out.push(WireColumn::system(
            "updated_at",
            WireColumnSource::UpdatedAt,
        ));
        if let Some(schema) = row.schema.as_ref() {
            out.extend(schema.iter().enumerate().map(|(idx, name)| WireColumn {
                name: Arc::<str>::from(name.as_str()),
                source: WireColumnSource::RowIndex {
                    index: idx,
                    name: Arc::<str>::from(name.as_str()),
                },
            }));
        } else if let Some(named) = row.named.as_ref() {
            out.extend(named.keys().map(|name| WireColumn {
                name: Arc::<str>::from(name.as_str()),
                source: WireColumnSource::RowName(Arc::<str>::from(name.as_str())),
            }));
        }
        return out;
    }

    let mut out = Vec::with_capacity(tq.select_items.len());
    for item in &tq.select_items {
        if let SelectItem::Expr {
            expr:
                Expr::Column {
                    field: FieldRef::TableColumn { column, .. },
                    ..
                },
            alias,
        } = item
        {
            let name = alias.as_deref().unwrap_or(column.as_str());
            out.push(resolve_named_wire_column(name, column, row));
        }
    }
    out
}

fn resolve_wire_columns_from_query_schema(tq: &TableQuery, schema: &[String]) -> Vec<WireColumn> {
    let wildcard = tq
        .select_items
        .iter()
        .any(|it| matches!(it, SelectItem::Wildcard));

    if wildcard {
        let mut out = Vec::with_capacity(3 + schema.len());
        out.push(WireColumn::system("rid", WireColumnSource::Rid));
        out.push(WireColumn::system(
            "created_at",
            WireColumnSource::CreatedAt,
        ));
        out.push(WireColumn::system(
            "updated_at",
            WireColumnSource::UpdatedAt,
        ));
        out.extend(schema.iter().enumerate().map(|(idx, name)| WireColumn {
            name: Arc::<str>::from(name.as_str()),
            source: WireColumnSource::RowIndexTrusted {
                index: idx,
                name: Arc::<str>::from(name.as_str()),
            },
        }));
        return out;
    }

    let mut out = Vec::with_capacity(tq.select_items.len());
    for item in &tq.select_items {
        if let SelectItem::Expr {
            expr:
                Expr::Column {
                    field: FieldRef::TableColumn { column, .. },
                    ..
                },
            alias,
        } = item
        {
            let name = alias.as_deref().unwrap_or(column.as_str());
            out.push(resolve_named_wire_column_from_schema(name, column, schema));
        }
    }
    out
}

fn resolve_wire_columns_for_empty_projection(tq: &TableQuery) -> Option<Vec<WireColumn>> {
    if tq
        .select_items
        .iter()
        .any(|it| matches!(it, SelectItem::Wildcard))
    {
        return None;
    }

    let mut out = Vec::with_capacity(tq.select_items.len());
    for item in &tq.select_items {
        let SelectItem::Expr { expr, alias } = item else {
            return None;
        };
        let Expr::Column {
            field: FieldRef::TableColumn { column, .. },
            ..
        } = expr
        else {
            return None;
        };
        let name = alias.as_deref().unwrap_or(column.as_str());
        out.push(resolve_named_wire_column_for_empty_row(name, column));
    }
    Some(out)
}

fn resolve_wire_columns_from_names(names: &[String], row: &RowData) -> Vec<WireColumn> {
    names
        .iter()
        .map(|name| resolve_named_wire_column(name, name, row))
        .collect()
}

fn resolve_wire_columns_from_schema(names: &[String], schema: &[String]) -> Vec<WireColumn> {
    names
        .iter()
        .map(|name| resolve_named_wire_column_from_schema(name, name, schema))
        .collect()
}

impl WireColumn {
    fn system(name: &str, source: WireColumnSource) -> Self {
        Self {
            name: Arc::<str>::from(name),
            source,
        }
    }
}

fn resolve_named_wire_column_for_empty_row(name: &str, source_column: &str) -> WireColumn {
    let source = match source_column {
        "rid" => WireColumnSource::Rid,
        "created_at" => WireColumnSource::CreatedAt,
        "updated_at" => WireColumnSource::UpdatedAt,
        _ => WireColumnSource::RowName(Arc::<str>::from(source_column)),
    };
    WireColumn {
        name: Arc::<str>::from(name),
        source,
    }
}

fn resolve_named_wire_column_from_schema(
    name: &str,
    source_column: &str,
    schema: &[String],
) -> WireColumn {
    let source = match source_column {
        "rid" => WireColumnSource::Rid,
        "created_at" => WireColumnSource::CreatedAt,
        "updated_at" => WireColumnSource::UpdatedAt,
        _ => match schema.iter().position(|col| col == source_column) {
            Some(idx) => WireColumnSource::RowIndexTrusted {
                index: idx,
                name: Arc::<str>::from(source_column),
            },
            None => WireColumnSource::RowName(Arc::<str>::from(source_column)),
        },
    };
    WireColumn {
        name: Arc::<str>::from(name),
        source,
    }
}

fn resolve_named_wire_column(name: &str, source_column: &str, row: &RowData) -> WireColumn {
    let source = match source_column {
        "rid" => WireColumnSource::Rid,
        "created_at" => WireColumnSource::CreatedAt,
        "updated_at" => WireColumnSource::UpdatedAt,
        _ => {
            if let Some(schema) = row.schema.as_ref() {
                match schema.iter().position(|col| col == source_column) {
                    Some(idx) => WireColumnSource::RowIndex {
                        index: idx,
                        name: Arc::<str>::from(source_column),
                    },
                    None => WireColumnSource::RowName(Arc::<str>::from(source_column)),
                }
            } else {
                WireColumnSource::RowName(Arc::<str>::from(source_column))
            }
        }
    };
    WireColumn {
        name: Arc::<str>::from(name),
        source,
    }
}

#[inline]
fn entity_wire_value<'a>(
    entity: &'a UnifiedEntity,
    row: &'a RowData,
    col: &WireColumn,
) -> std::borrow::Cow<'a, Value> {
    use std::borrow::Cow;
    let value = match &col.source {
        WireColumnSource::Rid => {
            return Cow::Owned(Value::UnsignedInteger(entity.logical_id().raw()))
        }
        WireColumnSource::CreatedAt => {
            if let Some(value) = row.get_field("created_at") {
                return Cow::Borrowed(value);
            }
            return Cow::Owned(Value::UnsignedInteger(entity.created_at));
        }
        WireColumnSource::UpdatedAt => {
            if let Some(value) = row.get_field("updated_at") {
                return Cow::Borrowed(value);
            }
            return Cow::Owned(Value::UnsignedInteger(entity.updated_at));
        }
        WireColumnSource::RowIndexTrusted { index, name } => {
            if row.named.is_none()
                && row.schema.as_ref().is_none_or(|schema| {
                    schema
                        .get(*index)
                        .is_some_and(|column| column.as_str() == name.as_ref())
                })
            {
                row.columns.get(*index)
            } else {
                row.get_field(name.as_ref())
            }
        }
        WireColumnSource::RowIndex { index, name } => row
            .schema
            .as_ref()
            .and_then(|schema| {
                schema
                    .get(*index)
                    .filter(|column| column.as_str() == name.as_ref())
            })
            .and_then(|_| row.columns.get(*index))
            .or_else(|| row.get_field(name.as_ref())),
        WireColumnSource::RowName(name) => row.get_field(name.as_ref()),
    };
    Cow::Borrowed(value.unwrap_or(&Value::Null))
}

#[inline]
fn encode_entity_wire_value(
    body: &mut Vec<u8>,
    entity: &UnifiedEntity,
    row: &RowData,
    col: &WireColumn,
) {
    encode_value(body, &entity_wire_value(entity, row, col));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{RedDBOptions, RedDBRuntime};

    #[test]
    fn trusted_wire_column_checks_recovered_row_shape_and_keeps_alias() {
        let mut entity =
            UnifiedEntity::table_row(crate::storage::EntityId::new(1), "dynamic", 1, vec![]);
        entity.data = EntityData::Row(RowData {
            columns: vec![Value::Integer(999), Value::Integer(7)],
            named: None,
            schema: Some(Arc::new(vec!["a_dimension".into(), "id".into()])),
        });
        let column = resolve_named_wire_column_from_schema("chosen", "id", &["id".into()]);
        let mut bytes = Vec::new();
        encode_entity_wire_value(
            &mut bytes,
            &entity,
            entity.data.as_row().expect("row"),
            &column,
        );
        assert_eq!(column.name.as_ref(), "chosen");
        assert_eq!(
            crate::wire::protocol::decode_value(&bytes, &mut 0),
            Value::Integer(7)
        );
    }

    fn mk_runtime() -> RedDBRuntime {
        RedDBRuntime::with_options(RedDBOptions::in_memory())
            .expect("runtime should open in-memory")
    }

    fn decode_wire_header(bytes: &[u8]) -> (Vec<String>, u32, usize) {
        let body = &bytes[5..];
        let ncols = u16::from_le_bytes([body[0], body[1]]) as usize;
        let mut pos = 2usize;
        let mut cols = Vec::with_capacity(ncols);
        for _ in 0..ncols {
            let name_len = u16::from_le_bytes([body[pos], body[pos + 1]]) as usize;
            pos += 2;
            cols.push(String::from_utf8_lossy(&body[pos..pos + name_len]).to_string());
            pos += name_len;
        }
        let nrows = u32::from_le_bytes([body[pos], body[pos + 1], body[pos + 2], body[pos + 3]]);
        pos += 4;
        (cols, nrows, pos)
    }

    fn seed_users(rt: &RedDBRuntime) {
        rt.execute_query("CREATE TABLE users (id INT, name TEXT, city TEXT, age INT)")
            .unwrap();
        rt.execute_query("CREATE INDEX idx_age ON users (age) USING BTREE")
            .unwrap();
        rt.execute_query(
            "INSERT INTO users (id, name, city, age) VALUES \
             (1, 'a', 'NYC', 25), (2, 'b', 'LA', 30), (3, 'c', 'NYC', 35), \
             (4, 'd', 'NYC', 40), (5, 'e', 'LA', 45)",
        )
        .unwrap();
    }

    /// Whether each scan serves the caller, asked directly: a new caller of a
    /// scan can't forget the check.
    fn scans_serve(rt: &RedDBRuntime) -> [bool; 6] {
        const RANGE: &str = "SELECT id, note FROM scans WHERE age BETWEEN 20 AND 40";
        const TEXT: &str = "SELECT id, note FROM scans WHERE city = 'NYC' AND age > 20";
        const ORDERED: &str = "SELECT id, note FROM scans WHERE city = 'NYC' AND \
            age BETWEEN 20 AND 40 AND score > 0 ORDER BY score DESC LIMIT 3";
        let scan = |sql: &str| {
            let expr = reddb_rql::modes::parse_multi(sql).expect(sql);
            let QueryExpr::Table(tq) = &expr else {
                panic!("{sql}: not a table query");
            };
            assert!(is_shape_direct_eligible(tq), "{sql}");
            execute_direct_scan(rt, tq).is_some()
        };
        [
            execute_simple_hash_eq_select(
                rt,
                &parse_simple_hash_eq_select("SELECT id, note FROM scans WHERE id = 2").unwrap(),
            )
            .is_some(),
            execute_simple_between_select(rt, &parse_simple_between_select(RANGE).unwrap())
                .is_some(),
            execute_simple_text_eq_int_gt_select(
                rt,
                &parse_simple_text_eq_int_gt_select(TEXT).unwrap(),
            )
            .is_some(),
            execute_simple_ordered_complex_select(
                rt,
                &parse_simple_ordered_complex_select(ORDERED).unwrap(),
            )
            .is_some(),
            scan(RANGE),
            scan("SELECT id, note FROM scans LIMIT 3"),
        ]
    }

    #[test]
    fn no_direct_scan_serves_a_caller_or_table_that_needs_a_check() {
        use crate::runtime::mvcc::{with_snapshot_bundle, SnapshotBundle};
        let rt = mk_runtime();
        for sql in [
            "CREATE TABLE scans (id INT, age INT, city TEXT, score FLOAT, note TEXT)",
            "CREATE INDEX scans_id ON scans (id) USING HASH",
            "CREATE INDEX scans_age ON scans (age) USING BTREE",
            "CREATE INDEX scans_city_age ON scans (city, age) USING BTREE",
            "INSERT INTO scans (id, age, city, score, note) VALUES (2, 30, 'NYC', 1.5, 'n')",
        ] {
            rt.execute_query(sql).expect(sql);
        }
        assert_eq!(scans_serve(&rt), [true; 6], "no login: nothing to check");

        let caller = |user: Option<&str>, tenant: Option<&str>, anonymous| SnapshotBundle {
            anonymous,
            peer: Default::default(),
            snapshot: None,
            auth: user.map(|user| (user.to_string(), crate::auth::Role::Admin)),
            auth_principal: user.map(crate::auth::UserId::platform),
            tenant: tenant.map(str::to_string),
        };
        for (who, bundle) in [
            ("a login", caller(Some("root"), None, false)),
            ("a tenant", caller(None, Some("acme"), false)),
            (
                "no login on a server that has logins",
                caller(None, None, true),
            ),
        ] {
            assert_eq!(
                with_snapshot_bundle(&bundle, || scans_serve(&rt)),
                [false; 6],
                "{who}"
            );
        }

        rt.execute_query("ALTER TABLE scans ENABLE ROW LEVEL SECURITY")
            .unwrap();
        assert_eq!(scans_serve(&rt), [false; 6], "a table with row policies");
    }

    #[test]
    fn direct_wire_falls_back_if_index_publication_races_the_query() {
        use std::sync::{mpsc, Arc, Mutex};
        use std::time::Duration;
        let rt = mk_runtime();
        seed_users(&rt);
        let sql = "SELECT * FROM users WHERE age BETWEEN 30 AND 40";
        assert!(
            try_handle_query_binary_direct(&rt, sql).is_some(),
            "fixture uses direct path"
        );
        let (started_tx, started_rx) = mpsc::channel();
        let (published_tx, published_rx) = mpsc::channel();
        let published_rx = Mutex::new(published_rx);
        rt.index_store_ref()
            .set_mutation_test_hook(Some(Arc::new(move |collection, phase| {
                if collection == "__direct_wire_query__"
                    && phase == crate::runtime::MutationTestPhase::DirectWireQueryStarted
                {
                    started_tx.send(()).expect("notify writer");
                    published_rx
                        .lock()
                        .unwrap()
                        .recv_timeout(Duration::from_secs(10))
                        .expect("writer published");
                }
            })));
        std::thread::scope(|scope| {
            let writer_rt = &rt;
            let writer = scope.spawn(move || {
                started_rx
                    .recv_timeout(Duration::from_secs(10))
                    .expect("query started");
                writer_rt
                    .execute_query("UPDATE users SET age = 26 WHERE id = 1")
                    .expect("publish indexed update");
                published_tx.send(()).expect("release query");
            });
            let response = try_handle_query_binary_direct(&rt, sql);
            writer.join().expect("writer thread");
            assert!(
                response.is_none(),
                "racing index publication must use the standard query path"
            );
        });
        rt.index_store_ref().set_mutation_test_hook(None);
    }

    #[test]
    fn shape_eligible_select_star_between() {
        let rt = mk_runtime();
        seed_users(&rt);
        let sql = "SELECT * FROM users WHERE age BETWEEN 30 AND 40";
        let resp = try_handle_query_binary_direct(&rt, sql);
        assert!(resp.is_some(), "expected fast-path hit for indexed BETWEEN");
        let bytes = resp.unwrap();
        assert!(bytes.len() > 5, "non-empty response");
    }

    #[test]
    fn shape_miss_on_join() {
        let rt = mk_runtime();
        seed_users(&rt);
        let sql = "SELECT * FROM users u1 JOIN users u2 ON u1.id = u2.id";
        let resp = try_handle_query_binary_direct(&rt, sql);
        assert!(resp.is_none(), "JOIN should miss fast path");
    }

    #[test]
    fn shape_miss_on_order_by() {
        let rt = mk_runtime();
        seed_users(&rt);
        let sql = "SELECT * FROM users WHERE age BETWEEN 30 AND 40 ORDER BY age";
        let resp = try_handle_query_binary_direct(&rt, sql);
        assert!(resp.is_none(), "ORDER BY should miss fast path");
    }

    #[test]
    fn shape_miss_on_aggregate() {
        let rt = mk_runtime();
        seed_users(&rt);
        let sql = "SELECT COUNT(*) FROM users";
        let resp = try_handle_query_binary_direct(&rt, sql);
        assert!(resp.is_none(), "COUNT should miss fast path");
    }

    #[test]
    fn shape_miss_on_group_by() {
        let rt = mk_runtime();
        seed_users(&rt);
        let sql = "SELECT age FROM users GROUP BY age";
        let resp = try_handle_query_binary_direct(&rt, sql);
        assert!(resp.is_none(), "GROUP BY should miss fast path");
    }

    #[test]
    fn shape_miss_unbounded_unfiltered() {
        // SELECT * FROM t with NO WHERE and NO LIMIT must fall back —
        // we don't want the fast path to materialise an unbounded scan
        // here, the runtime's canonical path has the parallel-scan
        // branch for that.
        let rt = mk_runtime();
        seed_users(&rt);
        let sql = "SELECT * FROM users";
        let resp = try_handle_query_binary_direct(&rt, sql);
        assert!(
            resp.is_none(),
            "full unbounded scan should defer to runtime path"
        );
    }

    #[test]
    fn fast_path_hits_on_unfiltered_with_limit() {
        // SELECT * FROM t LIMIT N — no WHERE but bounded: fast path
        // scans entities with early-stop at LIMIT.
        let rt = mk_runtime();
        seed_users(&rt);
        let sql = "SELECT * FROM users LIMIT 3";
        let fast =
            try_handle_query_binary_direct(&rt, sql).expect("fast path should hit LIMIT no-filter");
        let body = &fast[5..];
        let ncols = u16::from_le_bytes([body[0], body[1]]);
        let mut pos = 2usize;
        for _ in 0..ncols {
            let name_len = u16::from_le_bytes([body[pos], body[pos + 1]]) as usize;
            pos += 2 + name_len;
        }
        let nrows = u32::from_le_bytes([body[pos], body[pos + 1], body[pos + 2], body[pos + 3]]);
        assert_eq!(nrows, 3, "fast path should emit exactly LIMIT rows");
    }

    /// A secret, a stored value or an embedding depends on who asks for it, and
    /// the fast path does not know that.
    #[test]
    fn a_value_that_depends_on_the_caller_misses_the_fast_path() {
        let rt = mk_runtime();
        seed_users(&rt);
        for value in [
            "$secret.my.attack",
            "KV(cache, open)",
            "UPPER($secret.my.attack)",
        ] {
            let sql = format!("SELECT id FROM users WHERE age > 20 AND name = {value}");
            assert!(try_handle_query_binary_direct(&rt, &sql).is_none(), "{sql}");
        }
    }

    #[test]
    fn shape_miss_without_index() {
        let rt = mk_runtime();
        seed_users(&rt);
        // name is not indexed — try_sorted_index_lookup returns None.
        let sql = "SELECT * FROM users WHERE name = 'a'";
        let resp = try_handle_query_binary_direct(&rt, sql);
        assert!(resp.is_none(), "unindexed filter should miss fast path");
    }

    #[test]
    fn parses_simple_hash_eq_select_shape_only() {
        let parsed =
            parse_simple_hash_eq_select("SELECT id, name, email, age FROM users WHERE id = 42;")
                .expect("simple point select should parse");

        assert_eq!(parsed.table, "users");
        assert_eq!(parsed.columns, vec!["id", "name", "email", "age"]);
        assert_eq!(parsed.filter_column, "id");
        assert_eq!(parsed.value, 42);
        assert!(
            parse_simple_hash_eq_select("SELECT id AS ident FROM users WHERE id = 42").is_none()
        );
        assert!(
            parse_simple_hash_eq_select("SELECT id FROM users WHERE id = 42 LIMIT 1").is_none()
        );
    }

    #[test]
    fn parses_simple_between_select_shape_only() {
        let parsed = parse_simple_between_select(
            "SELECT id, name, email, age FROM users WHERE age BETWEEN -10 AND 42;",
        )
        .expect("simple range select should parse");

        assert_eq!(parsed.table, "users");
        assert_eq!(parsed.columns, vec!["id", "name", "email", "age"]);
        assert_eq!(parsed.filter_column, "age");
        assert_eq!(parsed.low, -10);
        assert_eq!(parsed.high, 42);
        assert!(parse_simple_between_select(
            "SELECT id AS ident FROM users WHERE age BETWEEN 1 AND 2"
        )
        .is_none());
        assert!(parse_simple_between_select(
            "SELECT id FROM users WHERE age BETWEEN 1 AND 2 LIMIT 1"
        )
        .is_none());
    }

    #[test]
    fn parses_simple_text_eq_int_gt_select_shape_only() {
        let parsed = parse_simple_text_eq_int_gt_select(
            "SELECT id, name, city, age FROM users WHERE city = 'O''Hare' AND age > 30;",
        )
        .expect("simple text-eq/int-gt select should parse");

        assert_eq!(parsed.table, "users");
        assert_eq!(parsed.columns, vec!["id", "name", "city", "age"]);
        assert_eq!(parsed.eq_column, "city");
        assert_eq!(parsed.eq_value, "O'Hare");
        assert_eq!(parsed.range_column, "age");
        assert_eq!(parsed.threshold, 30);
        assert!(parse_simple_text_eq_int_gt_select(
            "SELECT id FROM users WHERE city = 'NYC' AND age >= 30"
        )
        .is_none());
        assert!(parse_simple_text_eq_int_gt_select(
            "SELECT id FROM users WHERE city = 'NYC' AND age > 30 LIMIT 1"
        )
        .is_none());
    }

    #[test]
    fn parses_simple_ordered_complex_select_shape_only() {
        let parsed = parse_simple_ordered_complex_select(
            "SELECT id, name, email, age, city, score, created_at FROM users \
             WHERE city = 'NYC' AND age BETWEEN 20 AND 45 AND score > 50.5 \
             ORDER BY score DESC LIMIT 25;",
        )
        .expect("simple ordered complex select should parse");

        assert_eq!(parsed.table, "users");
        assert_eq!(
            parsed.columns,
            vec!["id", "name", "email", "age", "city", "score", "created_at"]
        );
        assert_eq!(parsed.eq_column, "city");
        assert_eq!(parsed.eq_value, "NYC");
        assert_eq!(parsed.range_column, "age");
        assert_eq!(parsed.low, 20);
        assert_eq!(parsed.high, 45);
        assert_eq!(parsed.float_column, "score");
        assert_eq!(parsed.threshold, 50.5);
        assert_eq!(parsed.limit, Some(25));
        assert!(parse_simple_ordered_complex_select(
            "SELECT id FROM users WHERE city = 'NYC' AND age BETWEEN 20 AND 45 \
             AND score > 50.5 ORDER BY score ASC"
        )
        .is_none());
        assert!(parse_simple_ordered_complex_select(
            "SELECT id FROM users WHERE city = 'NYC' AND age BETWEEN 20 AND 45 \
             AND score > 50.5 ORDER BY age DESC"
        )
        .is_none());
    }

    #[test]
    fn fast_path_hits_hash_equality_index() {
        use crate::wire::protocol::decode_value;

        let rt = mk_runtime();
        seed_users(&rt);
        rt.execute_query("CREATE INDEX idx_id ON users (id) USING HASH")
            .unwrap();

        let sql = "SELECT id, name FROM users WHERE id = 3";
        let resp = try_handle_query_binary_direct(&rt, sql)
            .expect("hash equality index should hit fast path");
        let (cols, nrows, mut pos) = decode_wire_header(&resp);
        let body = &resp[5..];

        assert_eq!(cols, vec!["id", "name"]);
        assert_eq!(nrows, 1);
        assert_eq!(decode_value(body, &mut pos), Value::Integer(3));
        assert_eq!(decode_value(body, &mut pos), Value::text("c"));
    }

    #[test]
    fn fast_path_returns_empty_hash_result_without_fallback() {
        let rt = mk_runtime();
        seed_users(&rt);
        rt.execute_query("CREATE INDEX idx_id ON users (id) USING HASH")
            .unwrap();

        let sql = "SELECT id, name FROM users WHERE id = 999";
        let resp = try_handle_query_binary_direct(&rt, sql)
            .expect("hash equality miss should return an empty fast-path response");
        let (cols, nrows, _pos) = decode_wire_header(&resp);

        assert_eq!(cols, vec!["id", "name"]);
        assert_eq!(nrows, 0);
    }

    /// The rows of the direct path, or of the standard path it leaves the query to.
    fn answered_rows(rt: &RedDBRuntime, sql: &str) -> u32 {
        match try_handle_query_binary_direct(rt, sql) {
            Some(response) => decode_wire_header(&response).1,
            None => rt.execute_query(sql).unwrap().result.records.len() as u32,
        }
    }

    #[test]
    fn b410_a_number_finds_columns_of_another_type_through_an_index() {
        let rt = mk_runtime();
        for (ty, seven) in [
            ("INT", "7"),
            ("BIGINT", "7"),
            ("FLOAT", "7.0"),
            ("TIMESTAMP", "7"),
            ("DATE", "'1970-01-08'"),
        ] {
            for index in ["HASH", "BTREE"] {
                let table = format!("t_{ty}_{index}").to_lowercase();
                for sql in [
                    format!("CREATE TABLE {table} (id INT, c {ty})"),
                    format!("INSERT INTO {table} (id, c) VALUES (1, {seven}), (2, NULL)"),
                    format!("CREATE INDEX ix_{table} ON {table} (c) USING {index}"),
                ] {
                    rt.execute_query(&sql).unwrap();
                }
                for tail in ["", " LIMIT 5"] {
                    let sql = format!("SELECT id FROM {table} WHERE c = 7{tail}");
                    assert_eq!(answered_rows(&rt, &sql), 1, "{sql}");
                }
            }
        }
    }

    #[test]
    fn b410_deleted_rows_do_not_count_towards_the_limit() {
        let rt = mk_runtime();
        rt.execute_query("CREATE TABLE jobs (id INT, n INT)")
            .unwrap();
        let rows: Vec<String> = (0..100).map(|i| format!("({i}, {i})")).collect();
        rt.execute_query(&format!(
            "INSERT INTO jobs (id, n) VALUES {}",
            rows.join(", ")
        ))
        .unwrap();
        rt.execute_query("CREATE INDEX ix_jobs_n ON jobs (n) USING BTREE")
            .unwrap();
        rt.execute_query("DELETE FROM jobs WHERE id < 50").unwrap();
        for (condition, right) in [("n >= 0", 10), ("n BETWEEN 45 AND 52", 3)] {
            let sql = format!("SELECT id FROM jobs WHERE {condition} LIMIT 10");
            assert_eq!(answered_rows(&rt, &sql), right, "{sql}");
        }
    }

    #[test]
    fn fast_path_hits_simple_between_index() {
        use crate::wire::protocol::decode_value;

        let rt = mk_runtime();
        seed_users(&rt);

        let sql = "SELECT id, age FROM users WHERE age BETWEEN 30 AND 40";
        let resp =
            try_handle_query_binary_direct(&rt, sql).expect("simple BETWEEN should hit fast path");
        let (cols, nrows, mut pos) = decode_wire_header(&resp);
        let body = &resp[5..];

        assert_eq!(cols, vec!["id", "age"]);
        assert_eq!(nrows, 3);
        assert_eq!(decode_value(body, &mut pos), Value::Integer(2));
        assert_eq!(decode_value(body, &mut pos), Value::Integer(30));
        assert_eq!(decode_value(body, &mut pos), Value::Integer(3));
        assert_eq!(decode_value(body, &mut pos), Value::Integer(35));
        assert_eq!(decode_value(body, &mut pos), Value::Integer(4));
        assert_eq!(decode_value(body, &mut pos), Value::Integer(40));
    }

    #[test]
    fn fast_path_returns_empty_between_result_without_fallback() {
        let rt = mk_runtime();
        seed_users(&rt);

        let sql = "SELECT id, age FROM users WHERE age BETWEEN 1000 AND 1010";
        let resp = try_handle_query_binary_direct(&rt, sql)
            .expect("range miss should return an empty fast-path response");
        let (cols, nrows, _pos) = decode_wire_header(&resp);

        assert_eq!(cols, vec!["id", "age"]);
        assert_eq!(nrows, 0);
    }

    #[test]
    fn fast_path_hits_simple_text_eq_int_gt_composite_index() {
        use crate::wire::protocol::decode_value;

        let rt = mk_runtime();
        seed_users(&rt);
        rt.execute_query("CREATE INDEX idx_city_age ON users (city, age) USING BTREE")
            .unwrap();

        let sql = "SELECT id, city, age FROM users WHERE city = 'NYC' AND age > 30";
        let resp = try_handle_query_binary_direct(&rt, sql)
            .expect("city/age composite should hit fast path");
        let (cols, nrows, mut pos) = decode_wire_header(&resp);
        let body = &resp[5..];

        assert_eq!(cols, vec!["id", "city", "age"]);
        assert_eq!(nrows, 2);
        assert_eq!(decode_value(body, &mut pos), Value::Integer(3));
        assert_eq!(decode_value(body, &mut pos), Value::text("NYC"));
        assert_eq!(decode_value(body, &mut pos), Value::Integer(35));
        assert_eq!(decode_value(body, &mut pos), Value::Integer(4));
        assert_eq!(decode_value(body, &mut pos), Value::text("NYC"));
        assert_eq!(decode_value(body, &mut pos), Value::Integer(40));
    }

    #[test]
    fn fast_path_hits_simple_ordered_complex_composite_index() {
        use crate::wire::protocol::decode_value;

        let rt = mk_runtime();
        rt.execute_query(
            "CREATE TABLE users (id INT, name TEXT, email TEXT, age INT, city TEXT, score FLOAT, created_txt TEXT)",
        )
        .unwrap();
        rt.execute_query("CREATE INDEX idx_city_age ON users (city, age) USING BTREE")
            .unwrap();
        rt.execute_query(
            "INSERT INTO users (id, name, email, age, city, score, created_txt) VALUES \
             (1, 'a', 'a@example.com', 30, 'NYC', 80.0, 't1'), \
             (2, 'b', 'b@example.com', 35, 'NYC', 95.0, 't2'), \
             (3, 'c', 'c@example.com', 40, 'NYC', 60.0, 't3'), \
             (4, 'd', 'd@example.com', 30, 'LA', 99.0, 't4')",
        )
        .unwrap();

        let sql = "SELECT id, score FROM users WHERE city = 'NYC' AND age BETWEEN 20 AND 45 \
                   AND score > 70 ORDER BY score DESC LIMIT 2";
        let resp = try_handle_query_binary_direct(&rt, sql)
            .expect("ordered complex composite select should hit fast path");
        let (cols, nrows, mut pos) = decode_wire_header(&resp);
        let body = &resp[5..];

        assert_eq!(cols, vec!["id", "score"]);
        assert_eq!(nrows, 2);
        assert_eq!(decode_value(body, &mut pos), Value::Integer(2));
        assert_eq!(decode_value(body, &mut pos), Value::Float(95.0));
        assert_eq!(decode_value(body, &mut pos), Value::Integer(1));
        assert_eq!(decode_value(body, &mut pos), Value::Float(80.0));
    }

    #[test]
    fn shape_miss_on_entity_id_lookup() {
        let rt = mk_runtime();
        seed_users(&rt);
        // `_entity_id = N` is routed via the runtime point lookup.
        let sql = "SELECT * FROM users WHERE _entity_id = 1";
        let resp = try_handle_query_binary_direct(&rt, sql);
        assert!(
            resp.is_none(),
            "entity-id lookup should defer to runtime path"
        );
    }

    #[test]
    fn shape_miss_on_limit_offset() {
        let rt = mk_runtime();
        seed_users(&rt);
        let sql = "SELECT * FROM users WHERE age BETWEEN 30 AND 40 LIMIT 2 OFFSET 1";
        let resp = try_handle_query_binary_direct(&rt, sql);
        assert!(resp.is_none(), "OFFSET should miss fast path");
    }

    #[test]
    fn fast_path_pure_between_with_limit_row_count_parity() {
        // Correctness guard for the zero-copy LIMIT 100 win in
        // select_range. A pure BETWEEN leaf pushes LIMIT down to the
        // sorted index and emits exactly `limit` matching rows; we
        // must return the same row count as the standard path.
        let rt = mk_runtime();
        rt.execute_query("CREATE TABLE t (id INT, age INT)")
            .unwrap();
        rt.execute_query("CREATE INDEX idx_age ON t (age) USING BTREE")
            .unwrap();
        // 500 rows, age cycles 18..67 — a BETWEEN 25 AND 45 matches
        // ~21 ages × ~10 rows each = ~210 matches; LIMIT 100 caps.
        for i in 0..500 {
            let age = 18 + (i % 50);
            rt.execute_query(&format!("INSERT INTO t (id, age) VALUES ({i}, {age})"))
                .unwrap();
        }
        let sql = "SELECT * FROM t WHERE age BETWEEN 25 AND 45 LIMIT 100";

        let fast = try_handle_query_binary_direct(&rt, sql).expect("fast path should hit");
        let standard = rt.execute_query(sql).unwrap();
        let standard_rows = standard.result.records.len() as u32;

        let body = &fast[5..];
        let ncols = u16::from_le_bytes([body[0], body[1]]);
        let mut pos = 2usize;
        for _ in 0..ncols {
            let name_len = u16::from_le_bytes([body[pos], body[pos + 1]]) as usize;
            pos += 2 + name_len;
        }
        let nrows = u32::from_le_bytes([body[pos], body[pos + 1], body[pos + 2], body[pos + 3]]);

        assert_eq!(nrows, 100, "fast path should emit exactly LIMIT rows");
        assert_eq!(nrows, standard_rows, "fast/standard row-count parity");
    }

    #[test]
    fn fast_path_and_with_limit_returns_same_row_count_as_standard() {
        // Regression: the fast path used to push LIMIT down to the
        // sorted-index lookup even when only one branch of an AND was
        // indexed, which truncated the candidate pool before the
        // post-filter re-evaluation. Result: fast path returned ~10
        // rows while the standard path returned 100 for the same query.
        let rt = mk_runtime();
        rt.execute_query("CREATE TABLE u (id INT, city TEXT, age INT)")
            .unwrap();
        rt.execute_query("CREATE INDEX idx_age ON u (age) USING BTREE")
            .unwrap();
        rt.execute_query("CREATE INDEX idx_city ON u (city) USING HASH")
            .unwrap();

        // Seed 500 rows; 10% match city='NYC'. age evenly spread 18..68.
        let cities = ["NYC", "LA", "CHI", "HOU", "PHX"];
        for i in 0..500 {
            let city = cities[i % cities.len()];
            let age = 18 + (i % 50);
            rt.execute_query(&format!(
                "INSERT INTO u (id, city, age) VALUES ({i}, '{city}', {age})"
            ))
            .unwrap();
        }

        let sql = "SELECT * FROM u WHERE city = 'NYC' AND age > 20 LIMIT 100";
        let fast = try_handle_query_binary_direct(&rt, sql).expect("fast path should hit");
        let standard = rt.execute_query(sql).expect("standard path ok");
        let standard_rows = standard.result.records.len() as u32;

        // Decode fast-path nrows from wire body.
        let body = &fast[5..];
        let ncols = u16::from_le_bytes([body[0], body[1]]);
        let mut pos = 2usize;
        for _ in 0..ncols {
            let name_len = u16::from_le_bytes([body[pos], body[pos + 1]]) as usize;
            pos += 2 + name_len;
        }
        let nrows = u32::from_le_bytes([body[pos], body[pos + 1], body[pos + 2], body[pos + 3]]);

        assert_eq!(
            nrows, standard_rows,
            "fast path truncated rows early: got {nrows}, standard got {standard_rows}"
        );
    }

    #[test]
    fn fallback_predicate_is_applied_across_scan_strategies() {
        let rt = mk_runtime();
        rt.execute_query("CREATE TABLE fallback_rows (id INT, role TEXT, age INT)")
            .unwrap();
        rt.execute_query("CREATE INDEX idx_fallback_age ON fallback_rows (age) USING BTREE")
            .unwrap();
        rt.execute_query("CREATE INDEX idx_fallback_id ON fallback_rows (id) USING HASH")
            .unwrap();
        rt.execute_query(
            "INSERT INTO fallback_rows (id, role, age) VALUES \
             (1, 'admin', 20), (2, 'guest', 30), (3, 'admin', 40)",
        )
        .unwrap();

        let predicate = "age BETWEEN 0 AND 100 AND role = CONFIG(app.missing.role, guest)";
        let select_sql = format!("SELECT id FROM fallback_rows WHERE {predicate}");
        let standard = rt
            .execute_query(&select_sql)
            .expect("standard scan succeeds");
        assert_eq!(standard.result.records.len(), 1);
        assert_eq!(
            standard.result.records[0].get("id"),
            Some(&Value::Integer(2))
        );

        let full_scan = rt
            .execute_query(
                "SELECT id FROM fallback_rows \
                 WHERE role = CONFIG(app.missing.role, guest) ORDER BY id",
            )
            .expect("full scan succeeds");
        assert_eq!(full_scan.result.records.len(), 1);
        assert_eq!(
            full_scan.result.records[0].get("id"),
            Some(&Value::Integer(2))
        );

        let hash_scan = rt
            .execute_query(
                "SELECT id FROM fallback_rows \
                 WHERE id = 1 AND role = CONFIG(app.missing.role, guest)",
            )
            .expect("hash-index scan succeeds");
        assert!(
            hash_scan.result.records.is_empty(),
            "hash-index scan must reject a candidate that fails the fallback predicate"
        );

        let direct = try_handle_query_binary_direct(&rt, &select_sql)
            .expect("direct indexed scan remains eligible");
        let (_, direct_rows, _) = decode_wire_header(&direct);
        assert_eq!(
            direct_rows, 1,
            "direct indexed scan must apply the runtime fallback predicate"
        );

        let aggregate = rt
            .execute_query(&format!(
                "SELECT role, COUNT(*) FROM fallback_rows WHERE {predicate} GROUP BY role"
            ))
            .expect("aggregate scan succeeds");
        assert_eq!(
            aggregate.result.records.len(),
            1,
            "aggregate pushdown must apply the same fallback predicate"
        );
        assert_eq!(
            aggregate.result.records[0].get("role"),
            Some(&Value::text("guest"))
        );
    }

    #[test]
    fn shape_eligible_select_filtered_and() {
        // Mirrors bench_definitive_dual.py select_filtered: compound
        // AND where one leaf has a sorted index (age) and the other
        // doesn't (city). `try_sorted_index_lookup` handles the AND
        // case by returning ids from the indexed leaf; the compiled
        // filter re-evaluates the full predicate per row.
        let rt = mk_runtime();
        seed_users(&rt);
        let sql = "SELECT * FROM users WHERE city = 'NYC' AND age > 30";
        let resp = try_handle_query_binary_direct(&rt, sql);
        assert!(
            resp.is_some(),
            "fast path should hit for compound AND when one side is indexed"
        );
    }

    #[test]
    fn fast_path_response_matches_encode_result() {
        use crate::wire::protocol::decode_value;

        let rt = mk_runtime();
        seed_users(&rt);

        let sql = "SELECT * FROM users WHERE age BETWEEN 30 AND 40";
        let fast = try_handle_query_binary_direct(&rt, sql).expect("fast path should hit");

        // Compare row count + column count with the standard path.
        let standard_result = rt.execute_query(sql).expect("standard path ok");
        let expected_rows = standard_result.result.records.len() as u32;

        // Fast response layout: [frame_header 5][body].
        // Body: [u16 ncols][cols..][u32 nrows][(tag+bytes)*]
        assert!(fast.len() > 5);
        let body = &fast[5..];
        let ncols = u16::from_le_bytes([body[0], body[1]]);
        assert!(ncols > 0, "expected non-zero column count");

        // Skip column names — just locate nrows position.
        let mut pos = 2usize;
        for _ in 0..ncols {
            let name_len = u16::from_le_bytes([body[pos], body[pos + 1]]) as usize;
            pos += 2 + name_len;
        }
        let nrows = u32::from_le_bytes([body[pos], body[pos + 1], body[pos + 2], body[pos + 3]]);
        pos += 4;
        assert_eq!(nrows, expected_rows, "fast path row count mismatch");

        // Decode each cell — not comparing against encode_result bytes
        // because column ordering in standard path is schema-driven
        // and may differ for the wildcard case, but value count and
        // type sequence must be consistent per row.
        for _ in 0..nrows {
            for _ in 0..ncols {
                let _ = decode_value(body, &mut pos);
            }
        }
        assert_eq!(pos, body.len(), "decoder should consume entire body");
    }

    #[test]
    fn fast_path_resolves_projection_alias_from_source_column() {
        use crate::wire::protocol::decode_value;
        use reddb_types::Value;

        let rt = mk_runtime();
        rt.execute_query("CREATE TABLE t (id INT, age INT)")
            .unwrap();
        rt.execute_query("CREATE INDEX idx_age ON t (age) USING BTREE")
            .unwrap();
        rt.execute_query("INSERT INTO t (id, age) VALUES (1, 25), (2, 30), (3, 35)")
            .unwrap();

        let sql = "SELECT age AS years, id AS ident FROM t WHERE age BETWEEN 30 AND 30";
        let fast = try_handle_query_binary_direct(&rt, sql).expect("fast path should hit");
        let (cols, nrows, mut pos) = decode_wire_header(&fast);
        let body = &fast[5..];

        assert_eq!(cols, vec!["years".to_string(), "ident".to_string()]);
        assert_eq!(nrows, 1);
        assert_eq!(decode_value(body, &mut pos), Value::Integer(30));
        assert_eq!(decode_value(body, &mut pos), Value::Integer(2));
    }

    #[test]
    fn fast_path_full_range_after_create_index_matches_standard_count() {
        let rt = mk_runtime();
        rt.execute_query("CREATE TABLE users (id INT, age INT)")
            .unwrap();
        for i in 0..500 {
            let age = 18 + (i % 60);
            rt.execute_query(&format!("INSERT INTO users (id, age) VALUES ({i}, {age})"))
                .unwrap();
        }
        rt.execute_query("CREATE INDEX idx_age ON users (age) USING BTREE")
            .unwrap();

        let sql = "SELECT * FROM users WHERE age BETWEEN 0 AND 200";
        let fast = try_handle_query_binary_direct(&rt, sql).expect("fast path should hit");
        let standard = rt.execute_query(sql).unwrap();
        let (_cols, nrows, _pos) = decode_wire_header(&fast);

        assert_eq!(nrows, 500);
        assert_eq!(nrows as usize, standard.result.records.len());
    }

    /// The values of the direct answer, sorted unless the statement orders them.
    fn direct_values(rt: &RedDBRuntime, sql: &str) -> Vec<Vec<Value>> {
        let response = try_handle_query_binary_direct(rt, sql).expect(sql);
        let (columns, count, mut position) = decode_wire_header(&response);
        let mut rows: Vec<Vec<Value>> = (0..count)
            .map(|_| {
                columns
                    .iter()
                    .map(|_| crate::wire::protocol::decode_value(&response[5..], &mut position))
                    .collect()
            })
            .collect();
        if !sql.contains("ORDER BY") {
            rows.sort_by_key(|row| format!("{row:?}"));
        }
        rows
    }

    #[test]
    fn direct_reads_compare_the_named_column_of_each_row() {
        let rt = mk_runtime();
        for sql in [
            "CREATE TABLE t (id INT, city TEXT, gone INT, age INT, spare FLOAT, score FLOAT)",
            "INSERT INTO t (id, city, gone, age, spare, score) VALUES (1, 'x', 9, 10, 0.5, 1.5)",
            "ALTER TABLE t DROP COLUMN gone",
            "ALTER TABLE t DROP COLUMN spare",
            "ALTER TABLE t ADD COLUMN later INT",
            "ALTER TABLE t ADD COLUMN extra FLOAT",
            // Position 5, once `score`, is `extra` in these rows.
            "INSERT INTO t (id, city, age, score, later, extra) VALUES (2, 'x', 20, 2.5, 7, 90.0), (3, 'x', 30, 3.5, 7, 80.0), (4, 'x', 40, 6.5, 7, 1.0)",
            "CREATE INDEX t_id ON t (id) USING HASH",
            "CREATE INDEX t_age ON t (age) USING HASH",
            "CREATE INDEX t_age_range ON t (age) USING BTREE",
            "CREATE INDEX t_city_age ON t (city, age) USING BTREE",
        ] {
            rt.execute_query(sql).expect(sql);
        }
        for (sql, ids) in [
            ("SELECT id, later FROM t WHERE id = 3", &[3][..]),
            ("SELECT id, later FROM t WHERE age = 20", &[2]),
            ("SELECT id, later FROM t WHERE age = 7", &[]),
            ("SELECT id, later FROM t WHERE age BETWEEN 15 AND 35", &[2, 3]),
            ("SELECT id, later FROM t WHERE city = 'x' AND age > 15", &[2, 3, 4]),
            (
                "SELECT id, later FROM t WHERE city = 'x' AND age BETWEEN 15 AND 45 AND score > 5.0 ORDER BY score DESC",
                &[4],
            ),
            (
                "SELECT id, later FROM t WHERE city = 'x' AND age BETWEEN 15 AND 45 AND score > 1.0 ORDER BY score DESC LIMIT 2",
                &[4, 3],
            ),
        ] {
            let expected: Vec<Vec<Value>> = ids
                .iter()
                .map(|id| vec![Value::Integer(*id), Value::Integer(7)])
                .collect();
            assert_eq!(direct_values(&rt, sql), expected, "{sql}");
        }
    }

    #[test]
    fn whole_rows_have_the_columns_that_came_later() {
        let rt = mk_runtime();
        for sql in [
            "CREATE TABLE t (id INT, a INT)",
            "INSERT INTO t (id, a) VALUES (1, 10), (2, 20)",
            "CREATE INDEX t_id ON t (id) USING HASH",
        ] {
            rt.execute_query(sql).expect(sql);
        }
        let columns = |sql: &str| {
            let response = try_handle_query_binary_direct(&rt, sql)?;
            Some(decode_wire_header(&response).0)
        };
        let has = |names: &[String], name: &str| names.iter().any(|column| column == name);
        let whole = ["SELECT * FROM t WHERE id = 2", "SELECT * FROM t LIMIT 5"];
        for sql in whole {
            assert!(has(&columns(sql).expect(sql), "a"), "{sql}");
        }
        for sql in [
            "ALTER TABLE t ADD COLUMN later INT",
            "UPDATE t SET later = 7 WHERE id = 2",
        ] {
            rt.execute_query(sql).expect(sql);
        }
        for sql in whole {
            // Without a direct answer the standard path gives it.
            assert!(
                columns(sql).is_none_or(|names| has(&names, "later")),
                "{sql}"
            );
        }
        // The first row still has only the first columns.
        let first = "SELECT * FROM t WHERE id = 1";
        assert!(has(&columns(first).expect(first), "a"));
    }

    #[test]
    fn direct_reads_find_a_row_with_a_column_left_out_after_a_restart() {
        let directory = tempfile::tempdir().expect("database directory");
        let path = directory.path().join("partial.rdb");
        let open = || RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("open");
        let rt = open();
        for sql in [
            "CREATE TABLE t (id INT PRIMARY KEY, active INT, email TEXT)",
            "INSERT INTO t (id, active, email) VALUES (1, 1, 'a')",
            "INSERT INTO t (id, email) VALUES (2, 'b')",
        ] {
            rt.execute_query(sql).expect(sql);
        }
        rt.checkpoint().expect("checkpoint");
        drop(rt);
        let rt = open();
        for (id, email) in [(1, "a"), (2, "b")] {
            assert_eq!(
                direct_values(&rt, &format!("SELECT id, email FROM t WHERE id = {id}")),
                [vec![Value::Integer(id), Value::text(email)]]
            );
        }
    }
}
