//! `ORDER BY column LIMIT n` from one end of a BTREE index on `column`.
//!
//! The index names the rows at that end and the usual plan answers from them,
//! with the whole WHERE, the order and the window. Too few rows left by the
//! WHERE: a few more are read, and then the statement reads as it did before.

use super::super::index_store::IndexStore;
use super::super::paged_btree_index::OrderedEnd;
use super::*;
use crate::catalog::CollectionModel;
use crate::runtime::memory_admission::QueryBufferReservation;
use crate::storage::query::planner::{CanonicalLogicalNode, CanonicalPlanner};
use std::cell::{Cell, RefCell};
use std::collections::HashSet;

#[path = "covering_scan.rs"]
pub(super) mod covering_scan;

/// A smaller table is read as fast as it is looked up.
const ROWS_MIN: usize = 256;
/// Postings read beyond `OFFSET` and `LIMIT`, for rows that don't fit.
const SPARE_MIN: usize = 8;
const SPARE_MAX: usize = 1_024;
const SPARE_GROWTH: usize = 8;

/// The index end this statement starts at, and its `OFFSET` and `LIMIT`
/// together. The caller vouches for the indexes under the current snapshot.
pub(in crate::runtime) fn plan(
    db: &RedDB,
    query: &TableQuery,
    indexes: &IndexStore,
) -> Option<(OrderedEnd, usize)> {
    let [order] = query.order_by.as_slice() else {
        return None;
    };
    let limit = query.limit.filter(|limit| *limit > 0)?;
    let top = usize::try_from(query.offset.unwrap_or(0).checked_add(limit)?).ok()?;
    let table = query.table.as_str();
    let alias = query.alias.as_deref().unwrap_or(table);
    let column = match &order.field {
        FieldRef::TableColumn {
            table: named,
            column,
        } if named.is_empty() || named == table || named == alias => column.as_str(),
        _ => return None,
    };
    if order.expr.is_some()
        || column.contains('.')
        || query.distinct
        || !query.distinct_on.is_empty()
        || !query.grouping_sets.is_empty()
        || is_universal_query_source(table)
        || table::cluster_scatter_read_scoped(table)
        || crate::runtime::masking::active_table_has_masking(table)
        || db.hypertables().get(table).is_some()
    {
        return None;
    }
    let contract = db.collection_contract_arc(table);
    if contract.is_some_and(|contract| {
        contract.retention_duration_ms.is_some()
            || !matches!(contract.declared_model, CollectionModel::Table(_))
    }) {
        return None;
    }
    // `SELECT a AS b … ORDER BY b` sorts by the new `b`.
    let renamed = effective_table_projections(query)
        .iter()
        .any(|projection| match projection {
            Projection::Alias(_, name) | Projection::Field(_, Some(name)) => name == column,
            _ => false,
        });
    if renamed {
        return None;
    }
    let filter = bound_table_filter(db, query);
    if extract_point_entity_id(&filter).is_some()
        || helpers::extract_entity_ids_in_from_filter(&filter).is_some()
    {
        return None;
    }
    let mut filter_columns = std::collections::BTreeSet::new();
    if let Some(filter) = &filter {
        crate::runtime::authz::policy_columns::collect_filter_columns(
            filter,
            table,
            query.alias.as_deref(),
            &mut filter_columns,
        );
    }
    let store = db.store();
    let manager = store.get_collection(table)?;
    if manager.count() < ROWS_MIN {
        return None;
    }
    let end = indexes.ordered_end(
        &manager,
        &store,
        table,
        (column, order.ascending, order.nulls_first),
        filter.as_ref(),
        &filter_columns,
    )?;
    // Too small a table to look up even a few rows that may not match.
    (unmatched_max(&end) >= SPARE_MIN).then_some((end, top))
}

fn unmatched_max(end: &OrderedEnd) -> usize {
    #[cfg(test)]
    if !tests::STOP_WITHOUT_MATCHES.with(Cell::get) {
        return usize::MAX;
    }
    end.unmatched_max
}

fn remembers() -> bool {
    #[cfg(test)]
    if !tests::REMEMBERS.get() {
        return false;
    }
    true
}

fn seen_bytes(capacity: usize) -> usize {
    capacity.saturating_mul(2 * std::mem::size_of::<EntityId>())
}

/// The first scan uses its usual temporary set. Only a continuation retains
/// that set. Admit a replacement allocation while the old one is still live,
/// then keep only the actual capacity charged.
fn grow_seen(
    seen: &mut HashSet<EntityId>,
    additional: usize,
    charge: &mut QueryBufferReservation,
) -> bool {
    let needed = seen.len().saturating_add(additional);
    if needed <= seen.capacity() {
        return true;
    }
    let Some(upper) = needed
        .checked_next_power_of_two()
        .and_then(|n| n.checked_mul(2))
    else {
        return false;
    };
    let bytes = seen_bytes(upper);
    #[cfg(test)]
    let bytes = tests::seen_growth_request(seen.len(), bytes);
    if !charge.try_grow(bytes) || seen.try_reserve(additional).is_err() || seen.capacity() > upper {
        return false;
    }
    charge.shrink_to(seen_bytes(seen.capacity()));
    true
}

/// The answer, or `None` if the statement has to read as it did before.
pub(super) fn try_read(
    db: &RedDB,
    query: &TableQuery,
    indexes: &IndexStore,
) -> RedDBResult<Option<Vec<UnifiedRecord>>> {
    #[cfg(test)]
    if tests::OFF.with(std::cell::Cell::get) {
        tests::FULL_READS.with(|reads| reads.set(reads.get() + 1));
        return Ok(None);
    }
    if let Some(records) = covering_scan::try_read(db, query, indexes)? {
        return Ok(Some(records));
    }
    let Some((mut end, top)) = plan(db, query, indexes) else {
        return Ok(None);
    };
    if remembers() && end.passes() {
        return Ok(None);
    }
    let table_name = query.table.as_str();
    let generation = indexes.indexed_mutation_generation_for(table_name);
    let stable = || {
        !indexes.indexed_mutation_active_for(table_name)
            && generation == indexes.indexed_mutation_generation_for(table_name)
    };
    let plan = CanonicalPlanner::new(db).build_over_candidates(query, top);
    let Some(input) = sort_input(&plan.root) else {
        return Ok(None);
    };
    let rows_max = crate::runtime::materialization_limit::max_materialized_rows(db)?;
    // Drop the set before releasing its charge, including on errors.
    let mut seen_charge = None;
    let seen = RefCell::new(HashSet::new());
    let incomplete = Cell::new(false);
    let mut accepted = Vec::new();
    let mut reservations = Vec::new();
    let mut admitted = 0;
    let mut spare = if end.start_at_limit { 0 } else { SPARE_MIN };
    loop {
        crate::runtime::query_budget::charge(0)?;
        let mut target = top.saturating_add(spare);
        let most = if end.promises(accepted.len(), top, top.saturating_add(SPARE_MAX)) {
            // What was read counted on all of it.
            end.limit()
        } else {
            unmatched_max(&end)
        };
        target = target.min(most);
        if target <= end.spent() {
            end.looked_in_vain();
            return Ok(None);
        }
        let next = end.read(target);
        crate::runtime::query_budget::charge(0)?;
        let Some(found) = next else {
            return Ok(None);
        };
        if !stable() || end.spent() > rows_max {
            return Ok(None);
        }
        if let Some(charge) = &mut seen_charge {
            if !grow_seen(&mut seen.borrow_mut(), found.ids.len(), charge) {
                return Ok(None);
            }
        }
        #[cfg(test)]
        let found = {
            let mut found = found;
            tests::before_interval(found.ids.as_mut_slice(), end.spent());
            found
        };
        let context = table::RuntimeTableExecutionContext {
            query,
            table_name,
            table_alias: query.alias.as_deref().unwrap_or(table_name),
            candidate_ids: Some(&found.ids),
        };
        let mut fresh = table::execute_table_node_with_input(
            db,
            input,
            &context,
            Some(table::OrderedInput::Interval {
                seen: &seen,
                incomplete: &incomplete,
            }),
        )?;
        #[cfg(test)]
        tests::after_interval(&end, fresh.len());
        crate::runtime::query_budget::charge(0)?;
        if incomplete.get() || !end.current() || !stable() {
            return Ok(None);
        }
        // One key group belongs to exactly one interval. Within a group the
        // canonical scan still supplies physical ID order. Sort and apply the
        // original window and projection once, only after obtaining enough rows.
        let ready = accepted.len().saturating_add(fresh.len()) >= top || found.complete;
        if !ready {
            if found.exhausted {
                return Ok(None);
            }
            // A boundary tie can cover one or more later targets.
            while top.saturating_add(spare) <= end.spent() {
                if spare == SPARE_MAX {
                    end.looked_in_vain();
                    return Ok(None);
                }
                spare = (spare * SPARE_GROWTH).clamp(SPARE_MIN, SPARE_MAX);
            }
            if seen_charge.is_none() && !seen.borrow().is_empty() {
                let Some(charge) = end.reserve(seen_bytes(seen.borrow().capacity())) else {
                    return Ok(None);
                };
                seen_charge = Some(charge);
            }
        }
        if !ready || !accepted.is_empty() {
            // Hold the extra workspace admission across calls to the index.
            // Each ID batch has its own shorter-lived lookup reservation.
            let slots = accepted.len().saturating_add(fresh.len());
            let bytes = accepted
                .iter()
                .chain(&fresh)
                .map(UnifiedRecord::retained_heap_bytes)
                .fold(0usize, usize::saturating_add)
                .saturating_add(slots.saturating_mul(std::mem::size_of::<UnifiedRecord>()));
            if bytes > admitted {
                let Some(charge) = end.reserve(bytes - admitted) else {
                    return Ok(None);
                };
                reservations.push(charge);
                admitted = bytes;
            }
            if accepted.try_reserve_exact(fresh.len()).is_err() {
                return Ok(None);
            }
            accepted.append(&mut fresh);
        } else {
            accepted = fresh;
        }
        if ready {
            let candidates = seen.borrow().len();
            drop(seen);
            drop(seen_charge);
            let records = table::execute_table_node_with_input(
                db,
                &plan.root,
                &context,
                Some(table::OrderedInput::Filtered(Cell::new(accepted))),
            )?;
            #[cfg(test)]
            tests::before_publish(&end);
            crate::runtime::query_budget::charge(0)?;
            if !end.current() || !stable() {
                return Ok(None);
            }
            if super::expression_residual::index_trace_enabled() {
                eprintln!(
                    "ordered_end_lookup table={table_name} index={} candidates={}",
                    end.index_name(),
                    candidates
                );
            }
            #[cfg(test)]
            tests::READS.with(|reads| reads.set(reads.get() + 1));
            return Ok(Some(records));
        }
    }
}

/// Only the scan and optional WHERE are safe to run separately per interval.
/// A future planner shape must opt in before this optimization can use it.
fn sort_input(mut node: &CanonicalLogicalNode) -> Option<&CanonicalLogicalNode> {
    while matches!(
        node.operator.as_str(),
        "projection" | "document_projection" | "limit" | "offset"
    ) {
        let [child] = node.children.as_slice() else {
            return None;
        };
        node = child;
    }
    if !matches!(node.operator.as_str(), "sort" | "document_sort") {
        return None;
    }
    let [input] = node.children.as_slice() else {
        return None;
    };
    let scan = match input.operator.as_str() {
        "filter" | "document_path_filter" => {
            let [scan] = input.children.as_slice() else {
                return None;
            };
            scan
        }
        _ => input,
    };
    (scan.operator == "index_seek" && scan.children.is_empty()).then_some(input)
}

#[cfg(test)]
#[path = "ordered_end_tests.rs"]
mod tests;
