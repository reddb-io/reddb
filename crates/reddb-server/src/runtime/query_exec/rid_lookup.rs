//! Direct primary-B-tree point lookup for `WHERE rid IN (...)` and
//! `WHERE rid IN (...) AND <residual>` queries.
//!
//! Back-of-the-envelope data-plane sketch:
//! 300 sorted rids × ~5–10 µs leaf-sharing primary-B-tree probe ≈ 1.5–3 ms
//! (vs 52,615-row full collection scan ≈ 1,158 ms — ~400× faster).
//!
//! Unlike secondary-index candidate scans (`indexed_table_records_from_rows`),
//! a missing `rid` in a user-supplied `IN (...)` list is NOT a dangling index
//! posting and must never trigger a full-table fallback scan.

use std::collections::{BTreeSet, HashSet};
use std::sync::Arc;

use reddb_engine::query::labels::projection_name;
use reddb_engine::query::runtime::field_resolution::runtime_table_context_matches;
use reddb_rql::ast::{
    CompareOp, Expr, FieldRef, Filter, Projection, TableQuery, TableSource, UnaryOp,
};
use reddb_rql::limits::JSON_LITERAL_MAX_DEPTH;
use reddb_rql::sql_lowering::{effective_table_group_by_exprs, effective_table_having_filter};
use reddb_types::Value;

use crate::api::{RedDBError, RedDBResult};
use crate::runtime::authz::policy_columns::{
    collect_expr_columns, collect_field_ref_column, collect_filter_columns,
};
use crate::runtime::join_filter::{
    evaluate_runtime_filter_result_with_db, project_runtime_record_with_db,
    try_sort_or_top_k_records_with_db,
};
use crate::runtime::record_search::{
    runtime_table_record_from_entity_projected, runtime_table_record_from_entity_ref_projected,
    runtime_table_record_lean_in_collection, runtime_table_record_lean_ref,
    runtime_table_record_with_col_indices, set_source_collection, StoredRows,
};
use crate::runtime::table_row_mvcc_resolver::{OtherRowVersions, TableRowMvccReadResolver};
use crate::storage::query::unified::{
    sys_key_collection, sys_key_created_at, sys_key_kind, sys_key_rcollection, sys_key_rcreated_at,
    sys_key_rid, sys_key_rkind, sys_key_rtenant, sys_key_rupdated_at, sys_key_tenant,
    sys_key_updated_at, UnifiedRecord,
};
use crate::storage::unified::entity::{EntityData, EntityId, EntityKind, UnifiedEntity};
use crate::RedDB;

/// Maximum deduplicated `EntityId`s handled by the direct `rid IN (...)` path.
/// Larger `IN` lists fall back to the canonical executor to bound point-lookup
/// work and scratch memory.
const RID_IN_LOOKUP_IDS_MAX: usize = 10_000;

#[cfg(test)]
thread_local! {
    static RID_IN_LOOKUP_HITS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static RID_IN_LOOKUP_PROBES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(crate) fn reset_rid_in_lookup_counters() {
    RID_IN_LOOKUP_HITS.with(|hits| hits.set(0));
    RID_IN_LOOKUP_PROBES.with(|probes| probes.set(0));
}

#[cfg(test)]
pub(crate) fn rid_in_lookup_counters() -> (u64, u64) {
    (
        RID_IN_LOOKUP_HITS.with(std::cell::Cell::get),
        RID_IN_LOOKUP_PROBES.with(std::cell::Cell::get),
    )
}

/// Extracted `rid IN (...)` lookup plan plus any residual predicate from `AND`.
#[derive(Debug, Clone)]
pub(super) struct RidInPlan {
    /// Sorted, deduplicated candidate logical `EntityId`s (`len <= RID_IN_LOOKUP_IDS_MAX`).
    pub(super) candidate_ids: Vec<EntityId>,
    /// Remaining conjuncts that still must be evaluated on each fetched row.
    pub(super) residual_filter: Option<Filter>,
}

/// Execute `WHERE rid IN (...)` (or `WHERE rid IN (...) AND <residual>`) via
/// direct leaf-sharing primary-B-tree point lookups instead of scanning the
/// whole collection.
///
/// Returns `Ok(None)` whenever the query shape is ineligible (not a single
/// named collection, contains grouping/HAVING/AS OF/EXPAND/VCS branch, exceeds
/// [`RID_IN_LOOKUP_IDS_MAX`], or cannot reserve scratch memory), so the caller
/// transparently falls through to the regular execution path.
pub(super) fn try_execute_rid_in_lookup(
    db: &RedDB,
    query: &TableQuery,
    effective_filter: Option<&Filter>,
    effective_projections: &[Projection],
    uses_document_projection: bool,
) -> RedDBResult<Option<Vec<UnifiedRecord>>> {
    let Some(filter) = effective_filter else {
        return Ok(None);
    };
    if !query_eligible_for_rid_lookup(
        query,
        filter,
        effective_projections,
        uses_document_projection,
    ) {
        return Ok(None);
    }

    let table_name = query.table.as_str();
    let table_alias = query.alias.as_deref().unwrap_or(table_name);
    let Some(plan) = extract_rid_in_plan(filter, table_name, table_alias) else {
        return Ok(None);
    };
    assert!(
        plan.candidate_ids.len() <= RID_IN_LOOKUP_IDS_MAX,
        "invariant: extracted rid candidates must not exceed RID_IN_LOOKUP_IDS_MAX"
    );
    assert!(
        plan.candidate_ids.is_sorted(),
        "invariant: extracted rid candidates must be sorted for leaf-sharing probe"
    );

    if plan.candidate_ids.is_empty() || query.limit == Some(0) {
        super::cluster_scatter_read_mark_enforced(table_name);
        return Ok(Some(Vec::new()));
    }

    let store = db.store();
    let Some(manager) = store.get_collection(table_name) else {
        return Ok(None);
    };

    // Admit scratch memory for the candidate/tracking arrays before probing.
    let scratch_bytes = plan
        .candidate_ids
        .len()
        .saturating_mul(std::mem::size_of::<EntityId>().saturating_mul(3))
        .max(64);
    let _buffer_reservation = match db.runtime.get().and_then(|weak| weak.upgrade()) {
        Some(runtime) => match runtime.try_reserve_query_buffer(scratch_bytes) {
            Some(reservation) => Some(reservation),
            None => return Ok(None),
        },
        None => None,
    };

    #[cfg(test)]
    {
        RID_IN_LOOKUP_HITS.with(|hits| hits.set(hits.get().saturating_add(1)));
        RID_IN_LOOKUP_PROBES.with(|probes| {
            probes.set(probes.get().saturating_add(plan.candidate_ids.len() as u64));
        });
    }

    let required_columns = collect_required_columns(
        query,
        plan.residual_filter.as_ref(),
        effective_projections,
        table_name,
        table_alias,
        uses_document_projection,
    );
    let mut records = fetch_rid_candidates(
        db,
        &store,
        &manager,
        table_name,
        table_alias,
        &plan.candidate_ids,
        plan.residual_filter.as_ref(),
        &required_columns,
    )?;

    let mut window_applied = false;
    if !query.order_by.is_empty() {
        crate::runtime::materialization_limit::guard(db, "sort", records.len())?;
        let resolved_order_by = super::resolve_order_by_projection_aliases(
            &query.order_by,
            effective_projections,
            table_name,
            table_alias,
        );
        super::materialize_order_by_computed_keys(
            db,
            &mut records,
            &resolved_order_by,
            effective_projections,
            table_name,
            table_alias,
            uses_document_projection,
            false,
        );
        let order_references_window = effective_projections.iter().any(|projection| {
            matches!(projection, Projection::Window { .. })
                && resolved_order_by.iter().any(|clause| {
                    clause.expr.is_none()
                        && matches!(
                            &clause.field,
                            FieldRef::TableColumn { table, column }
                                if table.is_empty() && column == &projection_name(projection)
                        )
                })
        });
        if order_references_window {
            crate::runtime::window_phase::apply(
                Some(db),
                &mut records,
                effective_projections,
                Some(table_name),
                Some(table_alias),
            )?;
            window_applied = true;
        }
        try_sort_or_top_k_records_with_db(
            Some(db),
            &mut records,
            &resolved_order_by,
            query.offset,
            query.limit,
            Some(table_name),
            Some(table_alias),
        )?;
    }

    if !window_applied {
        crate::runtime::window_phase::apply(
            Some(db),
            &mut records,
            effective_projections,
            Some(table_name),
            Some(table_alias),
        )?;
    }

    if let Some(offset) = query.offset {
        let offset = usize::try_from(offset).unwrap_or(usize::MAX);
        if offset < records.len() {
            records.drain(..offset);
        } else {
            records.clear();
        }
    }
    if let Some(limit) = query.limit {
        records.truncate(usize::try_from(limit).unwrap_or(usize::MAX));
    }

    let records = project_rid_records(
        db,
        records,
        effective_projections,
        table_name,
        table_alias,
        uses_document_projection,
    )?;
    super::cluster_scatter_read_mark_enforced(table_name);
    Ok(Some(records))
}

fn query_eligible_for_rid_lookup(
    query: &TableQuery,
    filter: &Filter,
    effective_projections: &[Projection],
    uses_document_projection: bool,
) -> bool {
    if super::is_universal_query_source(&query.table)
        || !matches!(query.source, None | Some(TableSource::Name(_)))
        || query.as_of.is_some()
        || query.expand.is_some()
        || query.sessionize.is_some()
        || !effective_table_group_by_exprs(query).is_empty()
        || effective_table_having_filter(query).is_some()
        || reddb_engine::query::runtime::aggregation::has_aggregate_projections(
            effective_projections,
        )
        || !query.grouping_sets.is_empty()
        || !query.distinct_on.is_empty()
    {
        return false;
    }
    // Vector metadata filters need the canonical path to hydrate metadata fields.
    if super::super::helpers::filters_metadata(filter, &query.table) {
        return false;
    }
    // Branch-scoped VCS reads may hold multiple live physical versions per
    // logical row across branch epochs; delegate those to the canonical scan.
    if crate::runtime::impl_core::capture_current_snapshot()
        .as_ref()
        .is_some_and(|ctx| ctx.branch.is_some())
    {
        return false;
    }
    // Document-path predicates inside document collections rely on the
    // canonical document-capability gate when projecting nested fields.
    if uses_document_projection && super::runtime_filter_uses_document_path(filter, query) {
        return false;
    }
    true
}

/// Extract sorted deduplicated `EntityId` candidates from `rid IN (...)`
/// (or `entity_id IN (...)` / `rid = N` inside `AND`), together with any
/// residual `AND` conjuncts.
pub(super) fn extract_rid_in_plan(
    filter: &Filter,
    table_name: &str,
    table_alias: &str,
) -> Option<RidInPlan> {
    extract_rid_in_plan_at_depth(filter, table_name, table_alias, 0)
}

fn extract_rid_in_plan_at_depth(
    filter: &Filter,
    table_name: &str,
    table_alias: &str,
    depth: u32,
) -> Option<RidInPlan> {
    if depth > JSON_LITERAL_MAX_DEPTH {
        return None;
    }
    match filter {
        Filter::In { field, values } if is_own_rid_field(field, table_name, table_alias) => {
            let candidate_ids = values_to_sorted_entity_ids(values)?;
            Some(RidInPlan {
                candidate_ids,
                residual_filter: None,
            })
        }
        Filter::Compare {
            field,
            op: CompareOp::Eq,
            value,
        } if is_own_rid_field(field, table_name, table_alias) => {
            let candidate_ids = values_to_sorted_entity_ids(std::slice::from_ref(value))?;
            Some(RidInPlan {
                candidate_ids,
                residual_filter: None,
            })
        }
        Filter::CompareExpr {
            lhs:
                Expr::InList {
                    target,
                    values,
                    negated: false,
                    ..
                },
            op: CompareOp::Eq,
            rhs:
                Expr::Literal {
                    value: Value::Boolean(true),
                    ..
                },
        } => {
            let Expr::Column { field, .. } = target.as_ref() else {
                return None;
            };
            if !is_own_rid_field(field, table_name, table_alias) {
                return None;
            }
            let candidate_ids = expr_list_to_sorted_entity_ids(values)?;
            Some(RidInPlan {
                candidate_ids,
                residual_filter: None,
            })
        }
        Filter::And(left, right) => {
            let left_plan = extract_rid_in_plan_at_depth(left, table_name, table_alias, depth + 1);
            let right_plan =
                extract_rid_in_plan_at_depth(right, table_name, table_alias, depth + 1);
            match (left_plan, right_plan) {
                (Some(left_plan), Some(right_plan)) => {
                    let candidate_ids = intersect_sorted_entity_ids(
                        &left_plan.candidate_ids,
                        &right_plan.candidate_ids,
                    );
                    let residual_filter =
                        combine_and(left_plan.residual_filter, right_plan.residual_filter);
                    Some(RidInPlan {
                        candidate_ids,
                        residual_filter,
                    })
                }
                (Some(left_plan), None) => Some(RidInPlan {
                    candidate_ids: left_plan.candidate_ids,
                    residual_filter: combine_and(
                        left_plan.residual_filter,
                        Some((**right).clone()),
                    ),
                }),
                (None, Some(right_plan)) => Some(RidInPlan {
                    candidate_ids: right_plan.candidate_ids,
                    residual_filter: combine_and(
                        Some((**left).clone()),
                        right_plan.residual_filter,
                    ),
                }),
                (None, None) => None,
            }
        }
        _ => None,
    }
}

fn is_own_rid_field(field: &FieldRef, table_name: &str, table_alias: &str) -> bool {
    let FieldRef::TableColumn { table, column } = field else {
        return false;
    };
    if column != "rid" && column != "entity_id" {
        return false;
    }
    table.is_empty() || runtime_table_context_matches(table, Some(table_name), Some(table_alias))
}

fn value_to_entity_id(value: &Value) -> Result<Option<EntityId>, ()> {
    match value {
        Value::Integer(n) | Value::BigInt(n) => Ok((*n >= 0).then(|| EntityId::new(*n as u64))),
        Value::UnsignedInteger(n) => Ok(Some(EntityId::new(*n))),
        Value::Float(f)
            if f.is_finite()
                && f.fract() == 0.0
                && *f >= 0.0
                && *f < 18_446_744_073_709_551_616.0 =>
        {
            Ok(Some(EntityId::new(*f as u64)))
        }
        Value::Text(text) => Ok(text.parse::<u64>().ok().map(EntityId::new)),
        // Secret operands require the full secret-aware evaluator.
        Value::Secret(_) => Err(()),
        // NULL or non-numeric literals can never match a u64 entity_id.
        _ => Ok(None),
    }
}

fn values_to_sorted_entity_ids(values: &[Value]) -> Option<Vec<EntityId>> {
    let mut ids = Vec::with_capacity(values.len().min(RID_IN_LOOKUP_IDS_MAX));
    for value in values {
        let maybe_id = value_to_entity_id(value).ok()?;
        if let Some(id) = maybe_id {
            ids.push(id);
        }
    }
    ids.sort_unstable();
    ids.dedup();
    (ids.len() <= RID_IN_LOOKUP_IDS_MAX).then_some(ids)
}

fn expr_list_to_sorted_entity_ids(exprs: &[Expr]) -> Option<Vec<EntityId>> {
    let mut ids = Vec::with_capacity(exprs.len().min(RID_IN_LOOKUP_IDS_MAX));
    for expr in exprs {
        match expr {
            Expr::Literal { value, .. } => {
                if let Some(id) = value_to_entity_id(value).ok()? {
                    ids.push(id);
                }
            }
            Expr::UnaryOp {
                op: UnaryOp::Neg,
                operand,
                ..
            } if matches!(
                operand.as_ref(),
                Expr::Literal {
                    value: Value::Integer(_) | Value::BigInt(_) | Value::UnsignedInteger(_),
                    ..
                }
            ) =>
            {
                // Negative integer literal cannot match a positive u64 rid.
            }
            // Non-literal element (column, subquery, expression): fall back.
            _ => return None,
        }
    }
    ids.sort_unstable();
    ids.dedup();
    (ids.len() <= RID_IN_LOOKUP_IDS_MAX).then_some(ids)
}

fn intersect_sorted_entity_ids(left: &[EntityId], right: &[EntityId]) -> Vec<EntityId> {
    let mut out = Vec::with_capacity(left.len().min(right.len()));
    let (mut i, mut j) = (0usize, 0usize);
    while i < left.len() && j < right.len() {
        match left[i].cmp(&right[j]) {
            std::cmp::Ordering::Less => i += 1,
            std::cmp::Ordering::Greater => j += 1,
            std::cmp::Ordering::Equal => {
                out.push(left[i]);
                i += 1;
                j += 1;
            }
        }
    }
    out
}

fn combine_and(left: Option<Filter>, right: Option<Filter>) -> Option<Filter> {
    match (left, right) {
        (Some(l), Some(r)) => Some(Filter::And(Box::new(l), Box::new(r))),
        (Some(only), None) | (None, Some(only)) => Some(only),
        (None, None) => None,
    }
}

fn collect_required_columns(
    query: &TableQuery,
    residual_filter: Option<&Filter>,
    effective_projections: &[Projection],
    table_name: &str,
    table_alias: &str,
    uses_document_projection: bool,
) -> Vec<String> {
    if uses_document_projection
        || super::projections_require_runtime_projection(effective_projections)
        || residual_filter.is_some_and(|f| super::runtime_filter_uses_document_path(f, query))
    {
        return Vec::new();
    }
    let select_cols = super::super::helpers::extract_select_column_names(effective_projections);
    if select_cols.is_empty() {
        return Vec::new();
    }
    let mut fields = BTreeSet::from_iter(select_cols);
    let alias = Some(table_alias);
    if let Some(filter) = residual_filter {
        collect_filter_columns(filter, table_name, alias, &mut fields);
    }
    for order in &query.order_by {
        if let Some(expr) = &order.expr {
            collect_expr_columns(expr, table_name, alias, &mut fields);
        } else {
            collect_field_ref_column(&order.field, table_name, alias, &mut fields);
        }
    }
    if fields.iter().any(|column| column.contains('.')) {
        return Vec::new();
    }
    fields.into_iter().collect()
}

#[allow(clippy::too_many_arguments)]
fn fetch_rid_candidates(
    db: &RedDB,
    store: &crate::storage::unified::UnifiedStore,
    manager: &crate::storage::unified::SegmentManager,
    table_name: &str,
    table_alias: &str,
    candidate_ids: &[EntityId],
    residual_filter: Option<&Filter>,
    columns: &[String],
) -> RedDBResult<Vec<UnifiedRecord>> {
    let schema = manager.column_schema();
    let stored = StoredRows::of(db, table_name);
    let schema_col_indices: Option<Vec<(usize, usize)>> = if !columns.is_empty() {
        schema.as_ref().and_then(|schema| {
            let mapped: Vec<(usize, usize)> = columns
                .iter()
                .enumerate()
                .filter_map(|(ci, col)| schema.iter().position(|s| s == col).map(|si| (ci, si)))
                .collect();
            (mapped.len() == columns.len()).then_some(mapped)
        })
    } else {
        None
    };
    let sorted_doc_cols: Option<Vec<String>> = if !columns.is_empty()
        && !columns
            .iter()
            .any(|col| col.eq_ignore_ascii_case("body") || col.contains('.'))
    {
        let mut sorted = columns.to_vec();
        sorted.sort();
        sorted.dedup();
        Some(sorted)
    } else {
        None
    };

    let resolver = TableRowMvccReadResolver::current_statement();
    let mut other_versions = OtherRowVersions::new(&resolver, store, table_name);
    let (next_entity_id, _) = manager.identity_counters();

    let mut records: Vec<(usize, UnifiedRecord)> = Vec::with_capacity(candidate_ids.len());
    let mut seen_logical_ids: HashSet<EntityId> = HashSet::with_capacity(candidate_ids.len());
    let mut found = vec![false; candidate_ids.len()];
    let mut unresolved: Vec<(usize, EntityId)> = Vec::new();
    let mut failure: Option<RedDBError> = None;

    let mut accept_visible_entity = |position: usize, entity: &UnifiedEntity| -> RedDBResult<()> {
        crate::runtime::function_budget::charge(1)?;
        if !db.entity_visible_at_read(table_name, entity) {
            return Ok(());
        }
        let hydrated = stored.read(entity);
        if !super::cluster_scatter_read_accepts(
            table_name,
            hydrated.as_ref(),
            schema.as_deref().map(Vec::as_slice),
        ) {
            return Ok(());
        }
        let masked_entity = crate::runtime::masking::mask_entity_cow(
            table_name,
            hydrated,
            schema.as_deref().map(Vec::as_slice),
        );
        let record = materialize_rid_entity(
            masked_entity.as_ref(),
            table_name,
            schema.as_ref(),
            columns,
            schema_col_indices.as_deref(),
            sorted_doc_cols.as_deref(),
        );
        let Some(record) = record else {
            return Ok(());
        };
        if let Some(residual) = residual_filter {
            if !evaluate_runtime_filter_result_with_db(
                Some(db),
                &record,
                residual,
                Some(table_name),
                Some(table_alias),
            )? {
                return Ok(());
            }
        }
        records.push((position, record));
        Ok(())
    };

    // Pass 1: single sorted leaf-sharing probe across the primary B-tree.
    super::visit_index_candidates(manager, candidate_ids, None, |position, entity| {
        found[position] = true;
        let expected_id = candidate_ids[position];
        let is_table_row = matches!(entity.kind, EntityKind::TableRow { .. });
        if is_table_row && entity.logical_id() != expected_id {
            unresolved.push((position, expected_id));
            return true;
        }
        if resolver.resolve_read_candidate(entity).is_some() {
            if is_table_row && !seen_logical_ids.insert(expected_id) {
                return true;
            }
            if let Err(error) = accept_visible_entity(position, entity) {
                failure = Some(error);
                return false;
            }
            true
        } else if is_table_row && entity.xmax != 0 {
            // Row at its original physical slot was closed by an UPDATE or DELETE.
            // A newer version may live under a different physical EntityId.
            unresolved.push((position, expected_id));
            true
        } else {
            true
        }
    })?;
    if let Some(error) = failure.take() {
        return Err(error);
    }

    // Pass 2: check O(1) live-row hints for any missing physical IDs that could
    // have been allocated before `next_entity_id` (e.g. updated + vacuumed).
    // Out-of-range IDs (`id >= next_entity_id`) provably never existed and
    // require zero further I/O.
    for (position, was_found) in found.into_iter().enumerate() {
        if was_found {
            continue;
        }
        let logical_id = candidate_ids[position];
        if logical_id.raw() == 0 || logical_id.raw() >= next_entity_id {
            continue;
        }
        if let Some(mut head) = store.try_live_table_row_head(table_name, logical_id)? {
            manager.restore_owned_row_schemas(std::iter::once(&mut head));
            if resolver.resolve_candidate(&head).is_some() {
                if seen_logical_ids.insert(logical_id) {
                    accept_visible_entity(position, &head)?;
                }
                continue;
            }
        }
        unresolved.push((position, logical_id));
    }

    // Pass 3: resolve any remaining updated/relocated rows via at most one
    // batched `OtherRowVersions` lookup. Crucially, unlike secondary-index
    // scans, a missing row simply means that `rid` does not exist — we NEVER
    // fall back to a full collection scan.
    if !unresolved.is_empty() {
        unresolved.sort_unstable_by_key(|(position, _)| *position);
        for &(position, logical_id) in &unresolved {
            if seen_logical_ids.contains(&logical_id) {
                continue;
            }
            let entity = other_versions.resolve(logical_id, |_| {
                Ok(unresolved
                    .iter()
                    .filter(|(_, row)| !seen_logical_ids.contains(row))
                    .map(|(_, row)| row.raw())
                    .collect())
            })?;
            if let Some(entity) = entity {
                if seen_logical_ids.insert(entity.logical_id()) {
                    accept_visible_entity(position, &entity)?;
                }
            }
        }
    }

    records.sort_unstable_by_key(|(position, _)| *position);
    Ok(records.into_iter().map(|(_, record)| record).collect())
}

fn materialize_rid_entity(
    entity: &UnifiedEntity,
    table_name: &str,
    schema: Option<&Arc<Vec<String>>>,
    columns: &[String],
    schema_col_indices: Option<&[(usize, usize)]>,
    sorted_doc_cols: Option<&[String]>,
) -> Option<UnifiedRecord> {
    let mut record = match (&entity.data, columns.is_empty()) {
        (EntityData::Row(row), true) if row.named.is_none() && row.schema.is_none() => {
            let mut owned = entity.clone();
            if let EntityData::Row(row) = &mut owned.data {
                row.schema = schema.cloned();
            }
            runtime_table_record_lean_in_collection(owned, table_name)
        }
        (_, true) => runtime_table_record_lean_ref(entity),
        (EntityData::Row(row), false) if row.named.is_some() || row.schema.is_some() => {
            sorted_doc_cols
                .and_then(|cols| {
                    reddb_engine::query::records::runtime_document_record_from_entity_ref_projected(
                        entity, cols,
                    )
                })
                .or_else(|| {
                    schema_col_indices.and_then(|idx_map| {
                        runtime_table_record_with_col_indices(entity, columns, idx_map)
                    })
                })
                .or_else(|| runtime_table_record_from_entity_ref_projected(entity, columns))
        }
        (EntityData::Row(_), false) => schema_col_indices
            .and_then(|idx_map| runtime_table_record_with_col_indices(entity, columns, idx_map))
            .or_else(|| {
                let mut owned = entity.clone();
                if let EntityData::Row(row) = &mut owned.data {
                    if row.schema.is_none() {
                        row.schema = schema.cloned();
                    }
                }
                runtime_table_record_from_entity_projected(owned, columns)
            }),
        (_, false) => runtime_table_record_from_entity_projected(entity.clone(), columns),
    }?;
    if record.get("rcollection").is_none() {
        set_source_collection(&mut record, table_name);
    }
    Some(record)
}

fn project_rid_records(
    db: &RedDB,
    records: Vec<UnifiedRecord>,
    effective_projections: &[Projection],
    table_name: &str,
    table_alias: &str,
    uses_document_projection: bool,
) -> RedDBResult<Vec<UnifiedRecord>> {
    if effective_projections.is_empty() || matches!(effective_projections, [Projection::All]) {
        return Ok(records);
    }
    let env_keys: [Arc<str>; 11] = [
        sys_key_rid(),
        sys_key_rcollection(),
        sys_key_rkind(),
        sys_key_rtenant(),
        sys_key_rcreated_at(),
        sys_key_rupdated_at(),
        sys_key_collection(),
        sys_key_kind(),
        sys_key_tenant(),
        sys_key_created_at(),
        sys_key_updated_at(),
    ];
    records
        .iter()
        .map(|record| {
            let mut projected = project_runtime_record_with_db(
                Some(db),
                record,
                effective_projections,
                Some(table_name),
                Some(table_alias),
                uses_document_projection,
                false,
            )?;
            for key in &env_keys {
                if projected.get(key.as_ref()).is_none() {
                    if let Some(value) = record.get(key.as_ref()) {
                        projected.set_arc(Arc::clone(key), value.clone());
                    }
                }
            }
            Ok(projected)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
    use crate::{RedDBOptions, RedDBRuntime};
    use std::time::Instant;

    struct ResetConnectionId;
    impl Drop for ResetConnectionId {
        fn drop(&mut self) {
            clear_current_connection_id();
        }
    }

    #[test]
    fn extract_rid_in_plan_handles_types_intersection_and_bounds() {
        let filter = Filter::And(
            Box::new(Filter::In {
                field: FieldRef::column("messages", "rid"),
                values: vec![
                    Value::Integer(30),
                    Value::BigInt(10),
                    Value::UnsignedInteger(20),
                    Value::Text(Arc::from("10")),
                    Value::Integer(-5),
                    Value::Null,
                ],
            }),
            Box::new(Filter::Compare {
                field: FieldRef::column("messages", "status"),
                op: CompareOp::Eq,
                value: Value::text("active"),
            }),
        );
        let plan = extract_rid_in_plan(&filter, "messages", "m")
            .expect("rid IN with residual AND must extract");
        assert_eq!(
            plan.candidate_ids,
            vec![EntityId::new(10), EntityId::new(20), EntityId::new(30)]
        );
        assert!(plan.residual_filter.is_some());

        // Intersection of two rid IN conjuncts.
        let intersected = Filter::And(
            Box::new(Filter::In {
                field: FieldRef::column("", "rid"),
                values: vec![Value::Integer(1), Value::Integer(2), Value::Integer(3)],
            }),
            Box::new(Filter::In {
                field: FieldRef::column("m", "rid"),
                values: vec![Value::BigInt(2), Value::BigInt(3), Value::BigInt(4)],
            }),
        );
        let plan = extract_rid_in_plan(&intersected, "messages", "m")
            .expect("intersected rid IN must extract");
        assert_eq!(plan.candidate_ids, vec![EntityId::new(2), EntityId::new(3)]);
        assert!(plan.residual_filter.is_none());

        // Nested document qualifier must NOT be treated as row rid.
        let nested = Filter::In {
            field: FieldRef::column("deep", "rid"),
            values: vec![Value::Integer(1)],
        };
        assert!(extract_rid_in_plan(&nested, "messages", "m").is_none());

        // Over-cap IN list falls back safely.
        let huge = Filter::In {
            field: FieldRef::column("", "rid"),
            values: (1..=(RID_IN_LOOKUP_IDS_MAX as i64 + 1))
                .map(Value::Integer)
                .collect(),
        };
        assert!(extract_rid_in_plan(&huge, "messages", "m").is_none());
    }

    #[test]
    fn rid_in_300_paged_10k_rows_exact_aliases_residual_order_limit_and_mvcc() {
        let _reset_conn = ResetConnectionId;
        let dir = tempfile::tempdir().expect("tempdir for paged rid lookup test");
        let db_path = dir.path().join("rid_lookup_10k.rdb");

        // Populate 10,000 rows, checkpoint to paged B-tree, and drop runtime.
        {
            let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&db_path))
                .expect("open persistent runtime for seed");
            set_current_connection_id(1);
            runtime
                .execute_query(
                    "CREATE TABLE messages ( \
                     id BIGINT PRIMARY KEY, \
                     thread_id TEXT, \
                     status TEXT, \
                     rank INT, \
                     note TEXT)",
                )
                .expect("create messages table");

            for batch_start in (0..10_000_i64).step_by(500) {
                let mut rows = Vec::with_capacity(500);
                for i in batch_start..(batch_start + 500) {
                    let status = if i % 3 == 0 { "active" } else { "archived" };
                    let note = if i % 5 == 0 {
                        "NULL".to_string()
                    } else {
                        format!("'n{:05}'", i)
                    };
                    rows.push(format!(
                        "({i}, 'thread-{}', '{status}', {}, {note})",
                        i % 50,
                        (i * 37) % 1000
                    ));
                }
                let sql = format!(
                    "INSERT INTO messages (id, thread_id, status, rank, note) VALUES {}",
                    rows.join(", ")
                );
                runtime.execute_query(&sql).expect("seed batch insert");
            }
            runtime
                .checkpoint()
                .expect("checkpoint 10k rows to paged B-tree");
        }

        // Reopen from disk so all 10,000 rows live in the paged primary B-tree.
        let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&db_path))
            .expect("reopen persistent runtime");
        set_current_connection_id(1);

        // Collect the real rids of 300 spread-out rows (every 33rd row).
        let sample = runtime
            .execute_query("SELECT rid, id, status, rank, note FROM messages WHERE id % 33 = 0")
            .expect("fetch sample rids");
        assert!(
            sample.result.records.len() >= 300,
            "expected at least 300 sampled rows"
        );
        let picked = &sample.result.records[..300];
        let mut target_rids: Vec<i64> = Vec::with_capacity(300);
        let mut expected_ids: Vec<i64> = Vec::with_capacity(300);
        for rec in picked {
            let rid = rec
                .get("rid")
                .expect("rid column present")
                .plain_text()
                .parse::<i64>()
                .expect("rid parses as i64");
            let id = rec
                .get("id")
                .expect("id column present")
                .plain_text()
                .parse::<i64>()
                .expect("id parses as i64");
            target_rids.push(rid);
            expected_ids.push(id);
        }
        expected_ids.sort_unstable();

        // Build parameterized `WHERE rid IN ($1, ..., $302)` including a duplicate
        // and a nonexistent rid (`999_999`), mixing BigInt and Integer binds.
        let mut params: Vec<Value> = target_rids
            .iter()
            .enumerate()
            .map(|(i, &rid)| {
                if i % 2 == 0 {
                    Value::BigInt(rid)
                } else {
                    Value::Integer(rid)
                }
            })
            .collect();
        params.push(Value::BigInt(target_rids[0])); // duplicate
        params.push(Value::BigInt(999_999)); // nonexistent rid
        let placeholders = (1..=params.len())
            .map(|i| format!("${i}"))
            .collect::<Vec<_>>()
            .join(", ");

        // 1. Plain aliased hydration query — verify exact 300 rows, aliases,
        //    zero full-table segment scans, O(k) probes, and fast latency.
        let hydrate_sql = format!(
            "SELECT id AS msg_id, thread_id, rank FROM messages WHERE rid IN ({placeholders})"
        );
        runtime.invalidate_result_cache();
        let _warmup = runtime
            .execute_query_with_params(&hydrate_sql, &params)
            .expect("warmup rid IN query");

        runtime.invalidate_result_cache();
        reset_rid_in_lookup_counters();
        let started = Instant::now();
        let res = runtime
            .execute_query_with_params(&hydrate_sql, &params)
            .expect("timed rid IN query");
        let elapsed_ms = started.elapsed().as_millis();
        let (hits, probes) = rid_in_lookup_counters();

        assert_eq!(hits, 1, "rid_lookup fast path must fire");
        assert_eq!(
            probes, 301,
            "deduplicated probes must equal 300 existing + 1 nonexistent rid"
        );
        assert_eq!(
            res.result.stats.segments_scanned, 0,
            "rid_lookup must not perform a full collection scan"
        );
        #[cfg(not(debug_assertions))]
        assert!(
            elapsed_ms < 10,
            "300-rid paged lookup must finish in <10 ms in release (took {elapsed_ms} ms)"
        );
        #[cfg(debug_assertions)]
        assert!(
            elapsed_ms < 500,
            "300-rid paged lookup must stay fast even in debug (took {elapsed_ms} ms)"
        );

        let mut got_ids: Vec<i64> = res
            .result
            .records
            .iter()
            .map(|rec| {
                rec.get("msg_id")
                    .expect("aliased msg_id column present")
                    .plain_text()
                    .parse::<i64>()
                    .expect("msg_id parses as i64")
            })
            .collect();
        got_ids.sort_unstable();
        assert_eq!(got_ids, expected_ids);

        // 2. Residual AND filter + ORDER BY (note IS NULL) DESC, rank ASC + LIMIT/OFFSET.
        let filtered_sql = format!(
            "SELECT id AS msg_id, note, rank FROM messages \
             WHERE rid IN ({placeholders}) AND status = 'active' \
             ORDER BY (note IS NULL) DESC, rank ASC, id ASC \
             LIMIT 15 OFFSET 3"
        );
        runtime.invalidate_result_cache();
        reset_rid_in_lookup_counters();
        let filtered = runtime
            .execute_query_with_params(&filtered_sql, &params)
            .expect("filtered ordered rid IN query");
        let (hits, _) = rid_in_lookup_counters();
        assert_eq!(hits, 1, "residual AND rid IN must still use rid_lookup");

        let mut expected_active: Vec<(bool, i64, i64)> = expected_ids
            .iter()
            .copied()
            .filter(|id| id % 3 == 0)
            .map(|id| (id % 5 == 0, (id * 37) % 1000, id))
            .collect();
        expected_active.sort_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)).then(a.2.cmp(&b.2)));
        let expected_slice: Vec<i64> = expected_active
            .into_iter()
            .skip(3)
            .take(15)
            .map(|(_, _, id)| id)
            .collect();
        let got_slice: Vec<i64> = filtered
            .result
            .records
            .iter()
            .map(|rec| {
                rec.get("msg_id")
                    .expect("msg_id present")
                    .plain_text()
                    .parse::<i64>()
                    .expect("msg_id integer")
            })
            .collect();
        assert_eq!(got_slice, expected_slice);

        // 3. MVCC snapshot visibility across concurrent UPDATE and DELETE.
        let first_rid = target_rids[0];
        let second_rid = target_rids[1];
        let mvcc_sql = format!(
            "SELECT id, status FROM messages WHERE rid IN ({first_rid}, {second_rid}) ORDER BY id ASC"
        );

        set_current_connection_id(2);
        runtime.execute_query("BEGIN").expect("begin snapshot txn");
        runtime.invalidate_result_cache();
        let before_in_txn = runtime
            .execute_query(&mvcc_sql)
            .expect("snapshot read before concurrent write");
        assert_eq!(before_in_txn.result.records.len(), 2);

        set_current_connection_id(1);
        runtime
            .execute_query(&format!(
                "UPDATE messages SET status = 'updated_v2' WHERE rid = {first_rid}"
            ))
            .expect("concurrent update on first_rid");
        runtime
            .execute_query(&format!("DELETE FROM messages WHERE rid = {second_rid}"))
            .expect("concurrent delete on second_rid");

        // Snapshot reader on connection 2 must still see both original rows.
        set_current_connection_id(2);
        runtime.invalidate_result_cache();
        let after_in_txn = runtime
            .execute_query(&mvcc_sql)
            .expect("snapshot read after concurrent write");
        assert_eq!(after_in_txn.result.records.len(), 2);
        assert_ne!(
            after_in_txn.result.records[0]
                .get("status")
                .expect("status present")
                .plain_text(),
            "updated_v2"
        );
        runtime
            .execute_query("COMMIT")
            .expect("commit snapshot txn");

        // Fresh reader sees the updated row and does not see the deleted row.
        set_current_connection_id(3);
        runtime.invalidate_result_cache();
        let after_commit = runtime
            .execute_query(&mvcc_sql)
            .expect("post-commit rid IN read");
        assert_eq!(after_commit.result.records.len(), 1);
        assert_eq!(
            after_commit.result.records[0]
                .get("status")
                .expect("status present")
                .plain_text(),
            "updated_v2"
        );
    }

    #[test]
    fn order_by_is_null_cte_materialized_and_sqlite_json_helpers_end_to_end() {
        let runtime =
            RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("in-memory runtime");
        runtime
            .execute_query("CREATE TABLE items (id INT, col TEXT, raw TEXT)")
            .expect("create items table");
        runtime
            .execute_query(
                "INSERT INTO items (id, col, raw) VALUES \
                 (1, 'beta', '{\"items\":[1,2,3],\"ok\":true}'), \
                 (2, NULL, '[10,20]'), \
                 (3, 'alpha', 'not json'), \
                 (4, NULL, '42')",
            )
            .expect("insert items");

        // ORDER BY (col IS NULL) DESC, col ASC puts NULLs first, then alpha, beta.
        let ordered = runtime
            .execute_query("SELECT id, col FROM items ORDER BY (col IS NULL) DESC, col ASC, id ASC")
            .expect("ORDER BY (col IS NULL) DESC");
        let ids: Vec<String> = ordered
            .result
            .records
            .iter()
            .map(|r| r.get("id").expect("id").plain_text())
            .collect();
        assert_eq!(ids, vec!["2", "4", "3", "1"]);

        // WITH ... AS [NOT] MATERIALIZED end-to-end execution.
        let cte_mat = runtime
            .execute_query(
                "WITH filtered AS MATERIALIZED (SELECT id FROM items WHERE col IS NOT NULL) \
                 SELECT id FROM filtered ORDER BY id ASC",
            )
            .expect("WITH AS MATERIALIZED query");
        let mat_ids: Vec<String> = cte_mat
            .result
            .records
            .iter()
            .map(|r| r.get("id").expect("id").plain_text())
            .collect();
        assert_eq!(mat_ids, vec!["1", "3"]);

        let cte_not_mat = runtime
            .execute_query(
                "WITH filtered AS NOT MATERIALIZED (SELECT id FROM items WHERE col IS NULL) \
                 SELECT id FROM filtered ORDER BY id ASC",
            )
            .expect("WITH AS NOT MATERIALIZED query");
        let not_mat_ids: Vec<String> = cte_not_mat
            .result
            .records
            .iter()
            .map(|r| r.get("id").expect("id").plain_text())
            .collect();
        assert_eq!(not_mat_ids, vec!["2", "4"]);

        let recursive_mat = runtime
            .execute_query(
                "WITH RECURSIVE seq(x) AS MATERIALIZED ( \
                   SELECT 1 \
                   UNION ALL \
                   SELECT x + 1 FROM seq WHERE x < 4 \
                 ) SELECT x FROM seq ORDER BY x ASC",
            )
            .expect("WITH RECURSIVE AS MATERIALIZED query");
        let rec_ids: Vec<String> = recursive_mat
            .result
            .records
            .iter()
            .map(|r| r.get("x").expect("x").plain_text())
            .collect();
        assert_eq!(rec_ids, vec!["1", "2", "3", "4"]);

        // ORDER BY (flag IS TRUE) DESC on boolean column with NULL (3VL).
        runtime
            .execute_query("CREATE TABLE flags (id INT, active BOOLEAN)")
            .expect("create flags table");
        runtime
            .execute_query("INSERT INTO flags (id, active) VALUES (1, FALSE), (2, NULL), (3, TRUE)")
            .expect("insert flags");
        let flag_ordered = runtime
            .execute_query(
                "SELECT id FROM flags ORDER BY (active IS TRUE) DESC, (active IS NOT FALSE) DESC, id ASC",
            )
            .expect("ORDER BY IS TRUE / IS NOT FALSE");
        let flag_ids: Vec<String> = flag_ordered
            .result
            .records
            .iter()
            .map(|r| r.get("id").expect("id").plain_text())
            .collect();
        assert_eq!(flag_ids, vec!["3", "2", "1"]);

        // SQLite JSON scalar helpers alongside PostgreSQL JSON_TYPEOF.
        let json_res = runtime
            .execute_query(
                "SELECT id, \
                        JSON_VALID(raw) AS valid, \
                        JSON_TYPE(raw) AS jtype, \
                        JSON_TYPE(raw, '$.ok') AS ok_type, \
                        JSON_ARRAY_LENGTH(raw, '$.items') AS items_len, \
                        JSON_ARRAY_LENGTH(raw, '$.missing') AS missing_len, \
                        JSON_TYPEOF(raw) AS pg_type \
                 FROM items WHERE id IN (1, 2, 4) ORDER BY id ASC",
            )
            .expect("SQLite JSON helpers query");
        assert_eq!(json_res.result.records.len(), 3);
        let r1 = &json_res.result.records[0];
        assert_eq!(r1.get("valid"), Some(&Value::Boolean(true)));
        assert_eq!(r1.get("jtype"), Some(&Value::text("object")));
        assert_eq!(r1.get("ok_type"), Some(&Value::text("true")));
        assert_eq!(r1.get("items_len"), Some(&Value::Integer(3)));
        assert_eq!(r1.get("missing_len"), Some(&Value::Null));
        assert_eq!(r1.get("pg_type"), Some(&Value::text("object")));

        let r4 = &json_res.result.records[2];
        assert_eq!(r4.get("jtype"), Some(&Value::text("integer")));
        assert_eq!(r4.get("pg_type"), Some(&Value::text("number")));

        let invalid_res = runtime
            .execute_query("SELECT JSON_VALID(raw) AS valid FROM items WHERE id = 3")
            .expect("JSON_VALID on invalid JSON");
        assert_eq!(
            invalid_res.result.records[0].get("valid"),
            Some(&Value::Boolean(false))
        );
    }
}
