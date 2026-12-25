use super::where_subquery::table_may_read;
use super::*;
use crate::storage::query::evaluator;
use reddb_engine::query::parameters::visit_expr;
use reddb_rql::ast::{BinOp, Expr, SelectItem, EXISTS_EXPR};
use reddb_rql::sql_lowering::{
    effective_table_filter, effective_table_group_by_exprs, effective_table_having_filter,
    effective_table_projections,
};

mod aggregate;
pub(super) use aggregate::{is_scalar_count_query, table_scan};
mod aggregate_planner;
mod aggregate_pushdown_dispatch;
mod cron_occurrences;
pub(crate) mod dashboard_dedupe;
mod document_scan;
mod enhanced_select;
mod expression_residual;
mod filter_compiled;
mod helpers;
mod hybrid;
pub(super) mod indexed_scan;
mod join;
mod json_writers;
pub(super) mod lateral;
#[cfg(test)]
mod named_columns_tests;
pub(super) mod ordered_end;
mod row_stream;
pub(crate) mod table;
mod vector;

// Re-export public helpers so call sites outside this module
// (e.g. `super::*` in runtime/*.rs, and `crate::runtime::query_exec::X`
// in wire/listener.rs) keep working.
//
// `pub(crate)` is needed for the two helpers because wire/listener.rs
// reaches them via `crate::runtime::query_exec::X` (cross-module path,
// not just super-path).
pub(crate) use filter_compiled::{CompiledEntityFilter, CompiledEntityFilterDecision};
#[cfg(test)]
pub(crate) use helpers::evaluate_entity_filter;
pub(crate) use helpers::{
    bind_typed_filter, bound_table_filter, evaluate_entity_filter_result_with_db,
    evaluate_entity_filter_with_db, evaluate_vector_filter, extract_entity_id_from_filter,
    extract_select_column_names, extract_zone_predicates, hash_in_lookup_by_key,
    hash_in_miss_answers_filter, hash_miss_answers_filter, hide_nested_fields,
    resolve_entity_document_path, resolve_entity_field, try_hash_eq_lookup,
};
pub(super) use hybrid::execute_runtime_hybrid_query;
pub(crate) use indexed_scan::{lookup_stopped_too_early, try_sorted_index_lookup};
pub(super) use join::execute_runtime_join_query;
pub(crate) use json_writers::{decode_stored_tag_value, TIMESERIES_TAG_JSON_PREFIX};
pub(super) use vector::{execute_runtime_vector_query, runtime_vector_matches};

// Private imports used by functions still in query_exec.rs.
use aggregate::has_aggregate_projections;
use table::{
    execute_runtime_canonical_table_node, execute_runtime_canonical_table_query_indexed,
    take_last_segment_scan_stats, RuntimeTableExecutionContext,
};

use reddb_engine::query::runtime::aggregation::aggregate_value_to_f64;

pub(crate) use row_stream::{RowBufferArena, RowStream, DEFAULT_HIGH_WATER_MARK};

pub(crate) fn runtime_indexes_queryable(
    table: &str,
    index_store: &super::index_store::IndexStore,
) -> bool {
    index_store.collection_indexes_queryable(table)
}

/// Public table-query entry. Produces its result through the #806
/// bounded-memory streaming channel ([`RowStream`]) and collects the
/// chunks internally, so the existing `/query` route consumes the new
/// streaming path with no observable change. Ordering / snapshot /
/// error semantics are unchanged: the underlying execution still runs
/// under the statement snapshot, and a failure surfaces as the same
/// `Err` it always did (the stream's terminal error frame maps back to
/// it in `collect_unified`).
pub(super) fn execute_runtime_table_query(
    db: &RedDB,
    query: &TableQuery,
    index_store: Option<&super::index_store::IndexStore>,
) -> RedDBResult<UnifiedResult> {
    execute_runtime_table_query_in(db, query, index_store, None)
}

/// Arena-aware variant of [`execute_runtime_table_query`] (#885). When a
/// `StatementFrame`-owned [`RowBufferArena`] is supplied, the streaming
/// channel's chunk buffers are leased from / recycled to it instead of
/// allocated fresh per chunk, reusing one buffer across the chunk-fetches
/// of the statement. Passing `None` reproduces the original
/// allocate-per-chunk behaviour exactly, so observable results are
/// byte-identical either way. Dispatch paths without a frame-owned arena
/// (prepared statements and view/CTE subqueries) call the `None` form above.
pub(super) fn execute_runtime_table_query_in(
    db: &RedDB,
    query: &TableQuery,
    index_store: Option<&super::index_store::IndexStore>,
    arena: Option<std::rc::Rc<std::cell::RefCell<RowBufferArena>>>,
) -> RedDBResult<UnifiedResult> {
    execute_runtime_table_query_with_exists(db, query, index_store, arena, None)
}

pub(super) fn execute_runtime_table_query_with_exists(
    db: &RedDB,
    query: &TableQuery,
    index_store: Option<&super::index_store::IndexStore>,
    arena: Option<std::rc::Rc<std::cell::RefCell<RowBufferArena>>>,
    exists: Option<&super::join_filter::ExistsEvaluator<'_>>,
) -> RedDBResult<UnifiedResult> {
    let materialized =
        execute_runtime_table_query_materialized_with_exists(db, query, index_store, exists)?;
    let stream = RowStream::from_unified(materialized, DEFAULT_HIGH_WATER_MARK);
    let stream = match arena {
        Some(arena) => stream.with_arena(arena),
        None => stream,
    };
    stream.collect_unified()
}

fn execute_runtime_table_query_materialized(
    db: &RedDB,
    query: &TableQuery,
    index_store: Option<&super::index_store::IndexStore>,
) -> RedDBResult<UnifiedResult> {
    execute_runtime_table_query_materialized_with_exists(db, query, index_store, None)
}

fn execute_runtime_table_query_materialized_with_exists(
    db: &RedDB,
    query: &TableQuery,
    index_store: Option<&super::index_store::IndexStore>,
    exists: Option<&super::join_filter::ExistsEvaluator<'_>>,
) -> RedDBResult<UnifiedResult> {
    validate_projection_functions(&query.select_items)?;
    let effective_projections = effective_table_projections(query);
    if let Some(index) = cron_occurrences::projection_index(query) {
        return cron_occurrences::execute(db, query, index_store, index, &effective_projections);
    }
    let effective_filter = effective_table_filter(query);
    let effective_group_by = effective_table_group_by_exprs(query);
    let effective_having = effective_table_having_filter(query);
    let grouped = has_aggregate_projections(&effective_projections)
        || !effective_group_by.is_empty()
        || effective_having.is_some()
        || !query.grouping_sets.is_empty();
    validate_sort_keys(&query.order_by, &query.select_items, |name| {
        grouped || table_may_read(db, query, name)
    })?;

    if !query.grouping_sets.is_empty() {
        return enhanced_select::execute_grouping_sets(db, query, index_store, exists);
    }
    if !query.distinct_on.is_empty() && !table_query_is_implicit_scalar_select(query) {
        return enhanced_select::execute_distinct_on(db, query, index_store);
    }

    // Scalar SELECT without FROM: evaluate once against an empty row
    // instead of scanning implicit universal records.
    if table_query_is_implicit_scalar_select(query)
        && !has_aggregate_projections(&effective_projections)
        && effective_group_by.is_empty()
        && effective_having.is_none()
    {
        let source = UnifiedRecord::new();
        let filter_matches = match effective_filter.as_ref() {
            Some(filter) => super::join_filter::evaluate_runtime_filter_result_with_db(
                Some(db),
                &source,
                filter,
                None,
                None,
            )?,
            None => true,
        };
        let mut records = if filter_matches {
            vec![project_scalar_via_evaluator(
                Some(db),
                &query.select_items,
                &effective_projections,
                &source,
            )?]
        } else {
            Vec::new()
        };

        if let Some(offset) = query.offset {
            let offset = offset as usize;
            if offset >= records.len() {
                records.clear();
            } else {
                records.drain(..offset);
            }
        }
        if let Some(limit) = query.limit {
            records.truncate(limit as usize);
        }

        let columns = projected_columns(&records, &effective_projections);
        return Ok(UnifiedResult {
            columns,
            records,
            stats: Default::default(),
            pre_serialized_json: None,
        });
    }

    // ── AGGREGATE PATH: COUNT, AVG, SUM, MIN, MAX, GROUP BY, HAVING ──
    // GROUP BY without aggregates in SELECT still requires grouping collapse.
    if has_aggregate_projections(&effective_projections)
        || !effective_group_by.is_empty()
        || effective_having.is_some()
    {
        return dashboard_dedupe::execute_aggregate_with_dedupe(
            db,
            query,
            index_store,
            exists.is_some(),
            || aggregate::execute_aggregate_query(db, query, index_store, exists),
        );
    }

    // ── FAST ENTITY-ID PATH: point lookup for WHERE rid = N ──
    //
    // The row leaves the server as a record, like the row of a scan, so
    // every interface writes its values in the same way.
    if effective_filter.is_some()
        && !query.distinct
        && query.order_by.is_empty()
        && effective_group_by.is_empty()
        && effective_having.is_none()
        && query.expand.is_none()
        && query.offset.is_none()
        && query.limit != Some(0)
        && !effective_projections.iter().any(|p| {
            matches!(
                p,
                Projection::Function(_, _) | Projection::Expression(_, _) | Projection::Window { .. }
            ) || matches!(p, Projection::Column(column) | Projection::Alias(column, _) if column.starts_with("LIT:"))
        })
        && !is_universal_query_source(&query.table)
        // Only a collection can be read by `rid`. The rows of a subquery have
        // the name of no collection.
        && matches!(query.source, None | Some(reddb_rql::ast::TableSource::Name(_)))
    {
        // `deep.rid = N` is a condition on a field of the document.
        if let Some(entity_id) = extract_point_entity_id(&effective_filter)
            .and_then(|_| extract_point_entity_id(&bound_table_filter(db, query)))
        {
            if let Some(entity) =
                resolve_table_row_by_logical_id(db, &query.table, EntityId::new(entity_id))?
                    .filter(|entity| db.entity_visible_at_read(&query.table, entity))
            {
                // The scan, which masks its own rows, does not build this one.
                let schema = db
                    .store()
                    .get_collection(&query.table)
                    .and_then(|manager| manager.column_schema());
                let entity = super::masking::mask_entity_owned(
                    &query.table,
                    entity,
                    schema.as_deref().map(Vec::as_slice),
                );
                // Honor explicit column projections on the fast
                // entity-id path; the bare-`from_entity` materialiser
                // only emits the lean envelope, so an explicitly named
                // column would otherwise come back missing.
                let explicit_cols = extract_select_column_names(&effective_projections);
                let whole_row = selects_whole_row(&effective_projections);
                let mut records: Vec<UnifiedRecord> = if explicit_cols.is_empty() {
                    runtime_table_record_from_entity(entity)
                        .into_iter()
                        .collect()
                } else {
                    super::record_search::runtime_table_record_from_entity_projected(
                        entity,
                        &explicit_cols,
                    )
                    .into_iter()
                    .collect()
                };
                // A new name or a path inside a value is not in the row itself.
                let document_path =
                    table::runtime_projections_use_document_path(&effective_projections, query);
                if document_path
                    || (explicit_cols.is_empty() && !whole_row)
                    || effective_projections.iter().any(|projection| {
                        matches!(
                            projection,
                            Projection::Alias(..) | Projection::Field(_, Some(_))
                        )
                    })
                {
                    for record in &mut records {
                        *record = super::join_filter::project_runtime_record_with_db(
                            Some(db),
                            record,
                            &effective_projections,
                            Some(query.table.as_str()),
                            Some(query.alias.as_deref().unwrap_or(&query.table)),
                            document_path,
                            false,
                        )?;
                    }
                }
                let columns = projected_columns(&records, &effective_projections);
                if !whole_row {
                    keep_named_columns(query, &mut records, &columns);
                }
                return Ok(UnifiedResult {
                    columns,
                    records,
                    stats: crate::storage::query::unified::QueryStats {
                        rows_scanned: 1,
                        ..Default::default()
                    },
                    pre_serialized_json: None,
                });
            }
            return Ok(UnifiedResult::default());
        }
    }

    // The table scan applies its own pagination. Feed DISTINCT the entire
    // ordered projection so duplicates do not consume LIMIT or OFFSET slots.
    // A window function sees every row too.
    let needs_all_rows = query.distinct
        || effective_projections
            .iter()
            .any(|projection| matches!(projection, Projection::Window { .. }));
    let unpaginated = if needs_all_rows
        && query.limit != Some(0)
        && (query.limit.is_some() || query.offset.is_some())
    {
        let mut unpaginated = query.clone();
        unpaginated.limit = None;
        unpaginated.offset = None;
        Some(unpaginated)
    } else {
        None
    };
    let _ = take_last_segment_scan_stats();
    let mut records = table::execute_runtime_canonical_table_query_current(
        db,
        unpaginated.as_ref().unwrap_or(query),
        index_store,
    )?;
    let segment_scan_stats = take_last_segment_scan_stats();
    // Issue #580 — DeclarativeRetention slice 1. Lazy-on-scan: drop
    // rows older than `now - retention_duration_ms` after the scan
    // assembles them, before the result reaches the caller. No-op for
    // collections without a retention policy on the contract.
    let contract = db.collection_contract_arc(query.table.as_str());
    crate::runtime::retention_filter::apply(&mut records, contract.as_deref());
    // Issue #585 slice 8 — SESSIONIZE post-scan operator. Annotates
    // each row with `session_id` (opaque base32) based on the
    // (actor_col, gap_ms, order_col) supplied either explicitly on
    // the clause or by the source contract's SESSION_KEY/SESSION_GAP
    // descriptor defaults. Errors as `RedDBError::Query(
    // "MissingSessionKey: …")` when neither side supplies the
    // required fields.
    if let Some(clause) = query.sessionize.as_ref() {
        crate::runtime::sessionize::apply(&mut records, contract.as_deref(), clause)?;
    }
    let columns = projected_columns(&records, &effective_projections);
    if !selects_whole_row(&effective_projections) {
        if query.sessionize.is_some() {
            // Added to every row, named or not.
            let mut kept = columns.clone();
            kept.push(crate::runtime::sessionize::SESSION_ID_COLUMN.to_string());
            keep_named_columns(query, &mut records, &kept);
        } else {
            keep_named_columns(query, &mut records, &columns);
        }
    }

    if query.distinct {
        dedup_distinct_records(&mut records, &columns);
    }
    if needs_all_rows {
        if let Some(offset) = query.offset {
            let offset = usize::try_from(offset)
                .unwrap_or(usize::MAX)
                .min(records.len());
            records.drain(..offset);
        }
        if let Some(limit) = query.limit {
            records.truncate(usize::try_from(limit).unwrap_or(usize::MAX));
        }
    }

    Ok(UnifiedResult {
        columns,
        records,
        stats: crate::storage::query::unified::QueryStats {
            segments_total: segment_scan_stats.segments_total,
            segments_scanned: segment_scan_stats.segments_scanned,
            segments_pruned: segment_scan_stats.segments_pruned,
            ..Default::default()
        },
        pre_serialized_json: None,
    })
}

fn selects_whole_row(projections: &[Projection]) -> bool {
    projections.is_empty()
        || projections
            .iter()
            .any(|projection| matches!(projection, Projection::All))
}

/// Leaves in each record only what the statement names, and what the server
/// itself says about the row.
///
/// Some reads build the whole row, also for a statement that names columns.
/// The rights were checked for those columns alone, and what is left in a
/// record can reach the caller: gRPC sends every field, HTTP the ones that
/// look like the server's, and `SELECT *` from a CTE makes columns of them.
fn keep_named_columns(query: &TableQuery, records: &mut [UnifiedRecord], columns: &[String]) {
    // The server's own value can also be found under these names, unless the
    // row has a field of that name.
    const ALIASES: [(&str, &str); 5] = [
        ("collection", "rcollection"),
        ("kind", "rkind"),
        ("tenant", "rtenant"),
        ("created_at", "rcreated_at"),
        ("updated_at", "rupdated_at"),
    ];
    let named = |name: &str| columns.iter().any(|column| column == name);
    // `rtenant` repeats a field of the row, which can be a denied one.
    let hides_tenant = super::authz::denied_columns::hides_tenant;
    let universal = is_universal_query_source(&query.table);
    let mut hide_tenant = !universal && hides_tenant(&query.table);
    let mut hidden_tenants: HashMap<String, bool> = HashMap::new();
    // The rows of a scan mostly share one list of names: look at it once.
    struct Checked {
        names: Arc<Vec<Arc<str>>>,
        aliases: Vec<(usize, usize)>,
        lost: Option<Lost>,
    }
    /// The places that a row of this `kind` loses, and the layout after that.
    struct Lost {
        kind: (usize, Value),
        places: Vec<usize>,
        rest: Arc<Vec<Arc<str>>>,
    }
    let mut checked: Option<Checked> = None;
    for record in records {
        if universal {
            hide_tenant = match record.get("rcollection") {
                Some(Value::Text(collection)) => *hidden_tenants
                    .entry(collection.to_string())
                    .or_insert_with_key(|collection| hides_tenant(collection)),
                _ => true,
            };
        }
        let shared = record
            .overflow()
            .is_none_or(HashMap::is_empty)
            .then(|| record.columnar_schema().cloned())
            .flatten();
        if let (Some(names), Some(known), false) = (&shared, &checked, hide_tenant) {
            let values = record.schema_values();
            if Arc::ptr_eq(names, &known.names)
                && values.len() == names.len()
                && known
                    .aliases
                    .iter()
                    .all(|(alias, own)| values.get(*alias) == values.get(*own))
            {
                match &known.lost {
                    None => continue,
                    Some(lost) if values.get(lost.kind.0) == Some(&lost.kind.1) => {
                        record.drop_places(&lost.places, &lost.rest);
                        continue;
                    }
                    Some(_) => {}
                }
            }
        }

        let kind = match record.get("rkind") {
            Some(Value::Text(kind)) => Some(kind.to_string()),
            _ => None,
        };
        let graph = matches!(kind.as_deref(), Some("node" | "edge"));
        // Removed after the loop: an alias needs the server's own value, and
        // the names come in any order.
        let mut unnamed = Vec::new();
        for name in record.column_names() {
            if named(&name) {
                continue;
            }
            let own = ALIASES.iter().find(|(alias, _)| *alias == &*name);
            let keep = match &*name {
                "rid" => true,
                "rtenant" | "tenant" if hide_tenant => false,
                "rcollection" | "rkind" | "rtenant" | "rcreated_at" | "rupdated_at" => {
                    kind.is_some()
                }
                "red_entity_type" | "red_capabilities" => graph || kind.is_none(),
                "red_collection" | "red_kind" | "red_sequence_id" => kind.is_none(),
                _ => match own.and_then(|(_, own)| record.get(own)).cloned() {
                    Some(value) => {
                        if record.get(&name) != Some(&value) {
                            record.set(&name, value);
                        }
                        true
                    }
                    None => false,
                },
            };
            if !keep {
                unnamed.push(name);
            }
        }
        for name in &unnamed {
            record.remove_column(name);
        }
        if let Some(names) = shared.filter(|_| !hide_tenant) {
            let place = |name: &str| names.iter().rposition(|known| &**known == name);
            let lost = if unnamed.is_empty() {
                None
            } else {
                let mut places: Vec<_> = unnamed.iter().filter_map(|name| place(name)).collect();
                places.sort_unstable_by(|a, b| b.cmp(a));
                places.dedup();
                let kind = place("rkind").zip(kind.map(Value::text));
                let rest = record.columnar_schema().cloned();
                match (kind, rest) {
                    (Some(kind), Some(rest))
                        if places.len() == unnamed.len()
                            && rest.len() + places.len() == names.len()
                            && record.schema_values().len() == rest.len() =>
                    {
                        Some(Lost { kind, places, rest })
                    }
                    _ => continue,
                }
            };
            let aliases = ALIASES
                .iter()
                .filter(|(alias, _)| !named(alias))
                .filter_map(|(alias, own)| Some((place(alias)?, place(own)?)))
                .collect();
            checked = Some(Checked {
                names,
                aliases,
                lost,
            });
        }
    }
}

/// The sort drops a key that it can't compute, without an error. Refuse the
/// keys that it never can: a window function (B-464), EXISTS (B-458), and an
/// expression with a name that only the select list has (B-471). Grouping sorts
/// its own output, so it can read those names.
fn validate_sort_keys(
    order_by: &[OrderByClause],
    items: &[SelectItem],
    can_read: impl Fn(&str) -> bool,
) -> RedDBResult<()> {
    let is_output = |name: &str| {
        items.iter().any(
            |item| matches!(item, SelectItem::Expr { alias: Some(alias), .. } if alias == name),
        )
    };
    let mut refused = None;
    for key in order_by.iter().filter_map(|clause| clause.expr.as_ref()) {
        visit_expr(key, &mut |part| match part {
            Expr::WindowFunctionCall { .. } => {
                refused = Some(
                    "a window function in ORDER BY; name it in FROM (SELECT ..., \
                     ROW_NUMBER() OVER (...) AS r ...) and write ORDER BY r"
                        .to_string(),
                );
            }
            Expr::FunctionCall { name, .. } if name == EXISTS_EXPR => {
                refused = Some("EXISTS in ORDER BY; sort by a column or a value".to_string());
            }
            Expr::Column {
                field: FieldRef::TableColumn { table, column },
                ..
            } if table.is_empty() && is_output(column) && !can_read(column) => {
                refused = Some(format!(
                    "'{column}' from the select list inside an ORDER BY expression; write its \
                     expression again, or name it in FROM (SELECT ...) and sort the outer SELECT"
                ));
            }
            _ => {}
        });
    }
    match refused {
        Some(reason) => Err(RedDBError::Query(format!("NOT_YET_SUPPORTED: {reason}"))),
        None => Ok(()),
    }
}

fn validate_projection_functions(items: &[SelectItem]) -> RedDBResult<()> {
    for item in items {
        let SelectItem::Expr { expr, .. } = item else {
            continue;
        };
        let mut unknown = None;
        let mut quantified_operands = Vec::new();
        reddb_engine::query::parameters::visit_expr(expr, &mut |expr| {
            if unknown.is_some() {
                return;
            }
            if let Expr::BinaryOp {
                op: BinOp::Eq, rhs, ..
            } = expr
            {
                if rhs.any_array_operand().is_some() {
                    // ANY is part of the comparison syntax, rather than a scalar function.
                    quantified_operands.push(rhs.as_ref());
                }
            }
            if quantified_operands
                .iter()
                .any(|operand| std::ptr::eq(*operand, expr))
            {
                return;
            }
            if let Expr::FunctionCall { name, .. } = expr {
                if !is_projection_function(name) {
                    unknown = Some(name.to_ascii_lowercase());
                }
            }
        });
        if let Some(name) = unknown {
            return Err(RedDBError::Query(format!("function {name} does not exist")));
        }
    }
    Ok(())
}

fn is_projection_function(name: &str) -> bool {
    if matches!(
        name,
        reddb_rql::sql_lowering::AGGREGATE_FILTER | reddb_rql::sql_lowering::ARRAY_AGG_DISTINCT
    ) || reddb_rql::sql_lowering::array_agg_order(name).is_some()
        || reddb_types::sql_array::is_array_function(name)
        || reddb_rql::sql_lowering::is_sql_json_function(name)
        || reddb_rql::sql_lowering::is_sql_temporal_function(name)
        || reddb_types::function_catalog::FUNCTION_CATALOG
            .iter()
            .any(|entry| entry.name.eq_ignore_ascii_case(name))
    {
        return true;
    }

    let name = name.to_ascii_uppercase();
    reddb_engine::query::runtime::aggregation::is_aggregate_function(&name)
        // Legacy scalar dispatch and native contextual calls outside the signature catalog.
        || matches!(
            name.as_str(),
            "ADD" | "SUB" | "MUL" | "DIV" | "MOD" | "CASE" | "CAST"
                | "CURRENT_TIME" | "USER" | "GEO_DISTANCE_VINCENTY" | "GEO_MIDPOINT"
                | "__COLLATE_C" | "LIKE" | "ILIKE" | "ENDS_WITH"
                | "CRON_OCCURRENCES" | "CONFIG" | "KV" | "__SECRET_REF" | "__KV_REF"
                | "PG_ADVISORY_LOCK" | "PG_TRY_ADVISORY_LOCK"
                | "PG_ADVISORY_UNLOCK" | "PG_ADVISORY_UNLOCK_ALL"
                | "EMBED" | "ML_CLASSIFY" | "ML_PREDICT_PROBA"
                | "SEMANTIC_CACHE_GET" | "SEMANTIC_CACHE_PUT"
                | "CA_REGISTER" | "CA_DROP" | "CA_STATE" | "CA_LIST" | "CA_REFRESH" | "CA_QUERY"
                | "TS_ADAPTIVE_STATS" | "TS_ADAPTIVE_RESET" | "TS_ADAPTIVE_WINDOW"
                | "TS_HLL_MERGE_EVAL"
                | "LIST_HYPERTABLES" | "SHOW_HYPERTABLES" | "LIST_MODELS" | "SHOW_MODELS"
                | "HYPERTABLE_PRUNE_CHUNKS" | "HYPERTABLE_DROP_CHUNKS_BEFORE"
                | "HYPERTABLE_SWEEP_EXPIRED" | "HYPERTABLE_SHOW_CHUNKS"
                | "HYPERTABLE_SWEEP_ALL_EXPIRED" | "HYPERTABLE_SET_TTL"
                | "HYPERTABLE_GET_TTL" | "HYPERTABLE_CHUNKS_EXPIRING_WITHIN"
                | "HLL_COUNT" | "TDIGEST_QUANTILE"
                | "MODEL_REGISTER" | "MODEL_DROP" | "RED.LCA"
        )
}

/// Collapse duplicate rows for a `SELECT DISTINCT` projection (issue
/// #1126). Two rows are duplicates when every projected column holds an
/// equal value; the first occurrence is kept. Like the UNION DISTINCT
/// set operator (`storage::query::executors::set_ops`), dedup is keyed on
/// a row hash — `Value` is not `Hash`/`Eq`, so each cell is folded in via
/// its deterministic `Debug` rendering, which distinguishes both kind and
/// payload (`Integer(1)` vs `Float(1.0)` vs `String("1")`).
fn dedup_distinct_records(records: &mut Vec<UnifiedRecord>, columns: &[String]) {
    use std::collections::hash_map::DefaultHasher;
    use std::collections::HashSet;
    use std::hash::{Hash, Hasher};

    let mut seen: HashSet<u64> = HashSet::with_capacity(records.len());
    records.retain(|record| {
        let mut hasher = DefaultHasher::new();
        for col in columns {
            col.hash(&mut hasher);
            match record.get(col) {
                Some(value) => format!("{value:?}").hash(&mut hasher),
                None => 0u8.hash(&mut hasher),
            }
        }
        seen.insert(hasher.finish())
    });
}

fn extract_point_entity_id(filter: &Option<Filter>) -> Option<u64> {
    // A point shortcut returns the record without evaluating residual predicates.
    if matches!(filter, Some(Filter::Compare { .. })) {
        extract_entity_id_from_filter(filter)
    } else {
        None
    }
}

fn resolve_table_row_by_logical_id(
    db: &RedDB,
    table: &str,
    logical_id: EntityId,
) -> RedDBResult<Option<UnifiedEntity>> {
    let store = db.store();
    // The resident version map does not cover rows evicted by a checkpoint.
    if let Some(entity) =
        crate::runtime::table_row_mvcc_resolver::TableRowMvccReadResolver::current_statement()
            .try_resolve_logical_id(&store, table, logical_id)?
    {
        return Ok(db
            .entity_visible_at_read(table, &entity)
            .then(|| super::record_search::StoredRows::of(db, table).read_owned(entity)));
    }
    // Non-TableRow entities (e.g. TimeSeries points, vectors, graph nodes)
    // carry their physical EntityId as `rid` and are skipped by the
    // TableRow-only MVCC resolver above (`B-88b`, mirroring `dml_target_scan`).
    if let Some(entity) = store.try_get(table, logical_id, usize::MAX)? {
        if !matches!(entity.kind, EntityKind::TableRow { .. })
            && db.entity_visible_at_read(table, &entity)
        {
            return Ok(Some(
                super::record_search::StoredRows::of(db, table).read_owned(entity),
            ));
        }
    }
    Ok(None)
}

pub(super) use reddb_engine::query::runtime::field_resolution::runtime_record_has_document_capability;

/// A source-free scalar SELECT (no `FROM`) parses to the synthetic `any`
/// table with only source-free scalar projections (literals, session
/// functions like `CURRENT_USER()`, `CONFIG(...)`, ...). It reads no user
/// table, so table-read authorization must not gate it — the authz layer
/// consults this to skip projection checks for such queries.
pub(crate) fn table_query_is_implicit_scalar_select(query: &TableQuery) -> bool {
    query.table == "any"
        && query.alias.is_none()
        && query.source.is_none()
        && !query.select_items.is_empty()
        && query
            .select_items
            .iter()
            .all(select_item_is_source_free_scalar)
}

/// Exact storage-free branch used by scalar evaluation and authorization.
pub(crate) fn table_query_is_storage_free(query: &TableQuery) -> bool {
    table_query_is_implicit_scalar_select(query)
        && !has_aggregate_projections(&effective_table_projections(query))
        && effective_table_group_by_exprs(query).is_empty()
        && effective_table_having_filter(query).is_none()
}

fn select_item_is_source_free_scalar(item: &SelectItem) -> bool {
    match item {
        SelectItem::Wildcard => false,
        SelectItem::Expr { expr, .. } => expr_is_source_free(expr),
    }
}

pub(super) fn expr_is_source_free(expr: &Expr) -> bool {
    match expr {
        Expr::Literal { .. } | Expr::Parameter { .. } => true,
        Expr::Column { .. } => false,
        Expr::UnaryOp { operand, .. } => expr_is_source_free(operand),
        Expr::BinaryOp { lhs, rhs, .. } => expr_is_source_free(lhs) && expr_is_source_free(rhs),
        Expr::Cast { inner, .. } => expr_is_source_free(inner),
        Expr::FunctionCall { name, args, .. } => {
            if name.eq_ignore_ascii_case("CONFIG") {
                return (1..=2).contains(&args.len())
                    && expr_is_path_like(&args[0])
                    && args.get(1).is_none_or(|expr| {
                        matches!(expr, Expr::Column { .. }) || expr_is_source_free(expr)
                    });
            }
            if name.eq_ignore_ascii_case("KV") {
                return (2..=3).contains(&args.len())
                    && expr_is_path_like(&args[0])
                    && expr_is_path_like(&args[1])
                    && args.get(2).is_none_or(|expr| {
                        matches!(expr, Expr::Column { .. }) || expr_is_source_free(expr)
                    });
            }
            args.iter().all(expr_is_source_free)
        }
        Expr::Case {
            branches, else_, ..
        } => {
            branches
                .iter()
                .all(|(cond, value)| expr_is_source_free(cond) && expr_is_source_free(value))
                && else_.as_deref().is_none_or(expr_is_source_free)
        }
        Expr::IsNull { operand, .. } => expr_is_source_free(operand),
        Expr::InList { target, values, .. } => {
            expr_is_source_free(target) && values.iter().all(expr_is_source_free)
        }
        Expr::Between {
            target, low, high, ..
        } => expr_is_source_free(target) && expr_is_source_free(low) && expr_is_source_free(high),
        Expr::Subquery { .. } => false,
        Expr::WindowFunctionCall { .. } => false,
    }
}

fn expr_is_path_like(expr: &Expr) -> bool {
    matches!(expr, Expr::Literal { .. } | Expr::Column { .. })
}

/// Evaluate a source-free scalar SELECT list via [`evaluator::evaluate`].
///
/// Used for `SELECT expr [AS alias] FROM any` when every expression is
/// column-free (no table scan needed). Falls back to
/// `join_filter::project_runtime_record_with_db` per-projection for special
/// functions (CONFIG, KV, ML_*) that the new evaluator doesn't handle yet.
fn project_scalar_via_evaluator(
    db: Option<&RedDB>,
    items: &[SelectItem],
    projections: &[Projection],
    source: &UnifiedRecord,
) -> RedDBResult<UnifiedRecord> {
    let empty_row: &dyn evaluator::Row = &|_: &FieldRef| -> Option<Value> { None };
    let mut columns = Vec::with_capacity(projections.len());
    let mut values = Vec::with_capacity(projections.len());
    for (item, proj) in items.iter().zip(projections.iter()) {
        let SelectItem::Expr { expr, .. } = item else {
            continue;
        };
        let col_name = super::join_filter::projection_name(proj);
        let sensitive = super::join_filter::expression_uses_secret(expr, source, None, None);
        let value = if let Some(value) = session_context_scalar_value(expr) {
            value
        } else {
            match super::expr_eval::evaluate_typed_expr_with_secret_literals(expr, empty_row) {
                Ok(v) => v,
                // Fall back for CONFIG, KV, ML_* and any other special-cased
                // functions the evaluator does not cover yet.
                Err(evaluator::EvalError::UnknownFunction { .. }) => {
                    super::join_filter::project_runtime_record_with_db(
                        db,
                        source,
                        std::slice::from_ref(proj),
                        None,
                        None,
                        false,
                        false,
                    )?
                    .get(col_name.as_str())
                    .cloned()
                    .unwrap_or(Value::Null)
                }
                Err(err) => {
                    return Err(RedDBError::Query(
                        if sensitive
                            && !matches!(
                                &err,
                                crate::storage::query::evaluator::EvalError::ReadLimitExceeded { .. }
                            )
                        {
                            "secret expression evaluation failed".into()
                        } else {
                            err.to_string()
                        },
                    ))
                }
            }
        };
        let value = if sensitive {
            super::execution_context::secret_query_output(value)?
        } else {
            value
        };
        columns.push(std::sync::Arc::from(col_name));
        values.push(value);
    }
    // SQL projections can repeat a label. Keep each evaluated value in its
    // own slot so positional consumers can return both without renaming them.
    Ok(UnifiedRecord::with_schema(
        std::sync::Arc::new(columns),
        values,
    ))
}

/// Resolve the PG session-context functions (`CURRENT_USER`, `CURRENT_ROLE`,
/// `CURRENT_TENANT`, and their SQL aliases) against the thread-local auth
/// identity installed by the transport layer (e.g. the PG-Wire password-auth
/// flow). Returns `None` for any other expression so the caller falls through
/// to the ordinary evaluator.
fn session_context_scalar_value(expr: &Expr) -> Option<Value> {
    let name = match expr {
        Expr::FunctionCall { name, args, .. } if args.is_empty() => name.as_str(),
        Expr::Column {
            field: FieldRef::TableColumn { table, column },
            ..
        } if table.is_empty() => column.as_str(),
        _ => return None,
    };
    match name.to_ascii_uppercase().as_str() {
        "CURRENT_TENANT" => Some(
            super::impl_core::current_tenant()
                .map(Value::text)
                .unwrap_or(Value::Null),
        ),
        "CURRENT_USER" | "SESSION_USER" | "USER" => Some(
            super::impl_core::current_user_projected()
                .map(Value::text)
                .unwrap_or(Value::Null),
        ),
        "CURRENT_ROLE" => Some(
            super::impl_core::current_role_projected()
                .map(Value::text)
                .unwrap_or(Value::Null),
        ),
        _ => None,
    }
}

pub(super) fn evaluate_runtime_document_filter(
    record: &UnifiedRecord,
    filter: &reddb_rql::ast::Filter,
    table_name: Option<&str>,
    table_alias: Option<&str>,
) -> bool {
    evaluate_runtime_filter(record, filter, table_name, table_alias)
}

pub(super) fn runtime_record_rank_score(record: &UnifiedRecord) -> f64 {
    [
        "_score",
        "hybrid_score",
        "final_score",
        "score",
        "graph_score",
        "table_score",
        "graph_match",
        "vector_score",
        "vector_similarity",
        "structured_score",
        "structured_match",
        "text_relevance",
    ]
    .into_iter()
    .find_map(|field| record.get(field).and_then(runtime_value_number))
    .unwrap_or(0.0)
}

pub(super) fn compare_runtime_ranked_records(
    left: &UnifiedRecord,
    right: &UnifiedRecord,
) -> Ordering {
    runtime_record_rank_score(right)
        .partial_cmp(&runtime_record_rank_score(left))
        .unwrap_or(Ordering::Equal)
        .then_with(|| runtime_record_identity_key(left).cmp(&runtime_record_identity_key(right)))
}

pub(super) fn execute_runtime_canonical_expr_node(
    runtime: &RedDBRuntime,
    node: &crate::storage::query::planner::CanonicalLogicalNode,
    expr: &QueryExpr,
) -> RedDBResult<Vec<UnifiedRecord>> {
    let db_guard = runtime.inner.db.snapshot();
    let db = db_guard.as_ref();
    match expr {
        QueryExpr::Table(table) => {
            if runtime.is_rls_enabled(&table.table)
                || matches!(
                    table.source,
                    Some(
                        reddb_rql::ast::TableSource::Subquery(_)
                            | reddb_rql::ast::TableSource::SetOperation { .. }
                            | reddb_rql::ast::TableSource::Values { .. }
                            | reddb_rql::ast::TableSource::Unnest { .. }
                    )
                )
            {
                // HYBRID's structured lane and vector-source subqueries must
                // not bypass the relational authorization entry point.
                let mut side = table.clone();
                super::view_select::name_columns(&mut side, true);
                let side = QueryExpr::Table(side);
                return Ok(runtime.execute_query_expr(side)?.result.records);
            }
            let table_name = table.table.as_str();
            let table_alias = table.alias.as_deref().unwrap_or(table_name);
            let context = RuntimeTableExecutionContext {
                query: table,
                candidate_ids: None,
                table_name,
                table_alias,
            };
            execute_runtime_canonical_table_node(db, node, &context)
        }
        QueryExpr::Graph(_) | QueryExpr::Path(_) => {
            let (graph, node_properties, edge_properties) = runtime.materialize_graph_with_rls()?;
            let result =
                crate::storage::query::unified::UnifiedExecutor::execute_on_with_graph_properties_checked(
                    &graph,
                    expr,
                    node_properties,
                    edge_properties,
                    crate::runtime::function_budget::graph_work_check(),
                )
                .map_err(|err| RedDBError::Query(err.to_string()))?;
            Ok(result.records)
        }
        QueryExpr::Vector(vector) => Ok(execute_runtime_vector_query(runtime, vector)?.records),
        QueryExpr::Hybrid(hybrid) => Ok(execute_runtime_hybrid_query(runtime, hybrid)?.records),
        QueryExpr::Join(join) => join::execute_runtime_canonical_join_node(runtime, node, join),
        other => Err(RedDBError::Query(format!(
            "canonical join execution does not yet support {} child expressions",
            query_expr_name(other)
        ))),
    }
}
