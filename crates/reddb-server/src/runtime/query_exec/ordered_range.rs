use super::*;
use crate::runtime::index_store::{value_to_sorted_key, IndexStore};
use crate::storage::query::planner::index_only::is_reserved_envelope_column;
use crate::storage::unified::hash_index::{bounded_integer_range_size, HashCandidates};
use reddb_engine::catalog::ContractOrigin;
use reddb_types::DataType;
use std::ops::Bound::{Included, Unbounded};

#[cfg(test)]
thread_local! {
    pub(super) static LAST_PAGE: std::cell::Cell<Option<(bool, usize)>> = const { std::cell::Cell::new(None) };
}

pub(in crate::runtime) fn integer(value: &Value) -> Option<i64> {
    match value {
        Value::Integer(n) | Value::BigInt(n) => Some(*n),
        Value::UnsignedInteger(n) => i64::try_from(*n).ok(),
        _ => None,
    }
}

pub(in crate::runtime) fn dense_candidates(
    indexes: &IndexStore,
    table: &str,
    column: &str,
    first: i64,
    count: usize,
) -> RedDBResult<Option<HashCandidates>> {
    let Some(last) = first.checked_add(count as i64 - 1) else {
        return Ok(None);
    };
    let keys = first..=last;
    if bounded_integer_range_size(&keys).is_none() {
        return Ok(None);
    }
    let Some(index) = indexes
        .unique_indexes(table)
        .into_iter()
        .find(|idx| idx.columns.as_slice() == [column] && !idx.is_partial())
    else {
        return Ok(None);
    };
    if indexes.has_paged_btree_for_columns(table, &index.columns) {
        return Ok(None);
    }
    let name = index.hash_lookup_name();
    query_budget::charge(count as u64)?;
    let result = if indexes.hash.is_paged(table, &name) {
        indexes.hash.lookup_paged_integer_range(table, &name, keys)
    } else {
        indexes
            .hash
            .lookup_union_owned(table, &name, keys.map(i64::to_le_bytes))
    };
    result.map_err(|error| RedDBError::Internal(error.to_string()))
}

pub(super) fn try_read(
    db: &RedDB,
    query: &TableQuery,
    indexes: &IndexStore,
    filter: &Filter,
    projections: &[Projection],
) -> RedDBResult<Option<Vec<UnifiedRecord>>> {
    let Filter::Compare {
        field: FieldRef::TableColumn {
            table: owner,
            column,
        },
        op: op @ (CompareOp::Ge | CompareOp::Gt),
        value,
    } = filter
    else {
        return Ok(None);
    };
    let [order] = query.order_by.as_slice() else {
        return Ok(None);
    };
    let table = query.table.as_str();
    let alias = query.alias.as_deref().unwrap_or(table);
    let local = |name: &str| name.is_empty() || name == table || name == alias;
    if !order.ascending
        || order.expr.is_some()
        || !local(owner)
        || is_reserved_envelope_column(column)
        || !matches!(&order.field, FieldRef::TableColumn { table, column: key } if local(table) && key == column)
        || query.distinct
        || !query.distinct_on.is_empty()
        || !query.grouping_sets.is_empty()
        || projections.iter().any(projection_has_alias)
        || is_universal_query_source(table)
        || function_budget::stored_function_active()
        || masking::active_table_has_masking(table)
        || !indexed_query_can_retry(db, query, indexes)
        || db.hypertables().get(table).is_some()
    {
        return Ok(None);
    }
    let Some(top) = query
        .limit
        .filter(|&limit| limit > 0)
        .and_then(|limit| limit.checked_add(query.offset.unwrap_or(0)))
        .and_then(|n| usize::try_from(n).ok())
    else {
        return Ok(None);
    };
    let Some(first) = integer(value).and_then(|n| n.checked_add(i64::from(*op == CompareOp::Gt)))
    else {
        return Ok(None);
    };
    let Some(contract) = db.collection_contract_arc(table) else {
        return Ok(None);
    };
    let Some(def) = &contract.table_def else {
        return Ok(None);
    };
    if contract.declared_model != crate::catalog::CollectionModel::TABLE
        || contract.retention_duration_ms.is_some()
        || top > DEFAULT_HIGH_WATER_MARK
        || !def.columns.iter().any(|field| {
            field.name == *column && matches!(field.data_type, DataType::Integer | DataType::BigInt)
        })
    {
        return Ok(None);
    }
    query_budget::charge(0)?;
    if top > materialization_limit::max_materialized_rows(db)? {
        return Ok(None);
    }
    let generation = indexes.indexed_mutation_generation_for(table);
    let Some(lower) = value_to_sorted_key(&Value::Integer(first)) else {
        return Ok(None);
    };
    let sorted = if indexes.sorted.has_index(table, column) {
        indexes.sorted_range_candidates(
            table,
            column,
            (Included(lower), Unbounded),
            top,
            false,
            None,
        )?
    } else {
        None
    };
    let dense = sorted.is_none();
    let candidates = match sorted {
        Some(ids) => ids,
        None if contract.origin == ContractOrigin::Explicit
            && contract.version == 1
            && def.primary_key.as_slice() == [column.as_str()] =>
        {
            let Some(ids) = dense_candidates(indexes, table, column, first, top)? else {
                return Ok(None);
            };
            if ids.len() != top {
                return Ok(None);
            }
            ids
        }
        None => return Ok(None),
    };
    query_budget::charge(0)?;
    let plan = prepare_indexed_query(db, query, filter, projections);
    let Some(mut records) = indexed_table_records_from_rows(
        db,
        table,
        &candidates,
        None,
        &plan.explicit_cols,
        top,
        |entity| {
            compiled_entity_filter_matches(db, &plan.compiled_filter, entity, filter, table, alias)
        },
        Some(&mut std::collections::HashSet::new()),
    )?
    else {
        return Ok(None);
    };
    if records.len() != candidates.len() || !index_mutation_stable(indexes, table, generation) {
        return Ok(None);
    }
    if dense {
        let key = |record: &UnifiedRecord| record.get(column).and_then(integer);
        records.sort_unstable_by_key(key);
        if !records
            .iter()
            .enumerate()
            .all(|(i, row)| key(row) == first.checked_add(i as i64))
        {
            return Ok(None);
        }
    }
    if super::super::expression_residual::index_trace_enabled() {
        let source = if dense { "hash" } else { "btree" };
        eprintln!(
            "ordered_range table={table} source={source} candidates={}",
            candidates.len()
        );
    }
    #[cfg(test)]
    LAST_PAGE.set(Some((dense, candidates.len())));
    finalize_indexed_records(db, query, projections, true, Some(records), &plan).map(Some)
}
