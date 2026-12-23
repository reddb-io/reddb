//! `ORDER BY column LIMIT n` from one end of a BTREE index on `column`.
//!
//! The index names the rows at that end and the usual plan answers from them,
//! with the whole WHERE, the order and the window. Too few rows left by the
//! WHERE: a few more are read, and then the statement reads as it did before.

use super::super::index_store::IndexStore;
use super::super::paged_btree_index::OrderedEnd;
use super::*;
use crate::catalog::CollectionModel;
use crate::storage::query::planner::CanonicalPlanner;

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
    Some((end, top))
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
    let Some((end, top)) = plan(db, query, indexes) else {
        return Ok(None);
    };
    let table_name = query.table.as_str();
    let mut spare = SPARE_MIN;
    loop {
        let Some(found) = end.read(top.saturating_add(spare)) else {
            return Ok(None);
        };
        if crate::runtime::materialization_limit::guard(db, "sort", found.ids.len()).is_err() {
            return Ok(None);
        }
        let plan = CanonicalPlanner::new(db).build_over_candidates(query, found.ids.len());
        let context = table::RuntimeTableExecutionContext {
            query,
            table_name,
            table_alias: query.alias.as_deref().unwrap_or(table_name),
            candidate_ids: Some(&*found.ids),
        };
        let records = table::execute_runtime_canonical_table_node(db, &plan.root, &context)?;
        let full = query
            .limit
            .is_some_and(|limit| records.len() as u64 == limit);
        if full || found.complete {
            if super::expression_residual::index_trace_enabled() {
                eprintln!(
                    "ordered_end_lookup table={table_name} index={} candidates={}",
                    end.index_name(),
                    found.ids.len()
                );
            }
            #[cfg(test)]
            tests::READS.with(|reads| reads.set(reads.get() + 1));
            return Ok(Some(records));
        }
        if spare >= SPARE_MAX {
            return Ok(None);
        }
        spare = (spare * SPARE_GROWTH).min(SPARE_MAX);
    }
}

#[cfg(test)]
#[path = "ordered_end_tests.rs"]
mod tests;
