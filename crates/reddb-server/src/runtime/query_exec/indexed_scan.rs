//! Sorted-index lookup helper for the table executor.
//!
//! `try_sorted_index_lookup` turns range filters (`BETWEEN`, `<`, `<=`,
//! `>`, `>=`) into O(log N) probes against the sorted numeric index
//! instead of full table scans. It refuses to help when the filter is
//! not range-shaped or when the result set would be larger than the
//! break-even point (≈5000 rows) where full scan wins.
//!
//! Split out of `query_exec.rs` with its unit tests co-located so the
//! regression coverage for numeric boundaries (`i64::MIN`, `i64::MAX`,
//! `u64 > i64::MAX`) lives next to the logic it guards.

use super::super::index_store::IndexStore;
use super::*;

use crate::storage::unified::hash_index::HashCandidates;
use std::ops::Bound::{Excluded, Included, Unbounded};
type CandidateResult = crate::RedDBResult<Option<HashCandidates>>;

/// None permits a source scan for an unsupported shape. Admission failures are
/// authoritative: callers must not turn them into a second, unbudgeted attempt.
///
/// With a `limit` the lookup can stop before it has seen every candidate. The
/// caller has to check `lookup_stopped_too_early` after filtering them.
pub(crate) fn try_sorted_index_lookup(
    filter: &Filter,
    table: &str,
    idx_store: &IndexStore,
    limit: Option<usize>,
) -> CandidateResult {
    match filter {
        Filter::Compare {
            op: CompareOp::Eq, ..
        }
        | Filter::IsNull(_) => {
            try_composite_skip_scan_lookup(filter, table, idx_store, limit, false)
        }
        Filter::Between { .. }
        | Filter::Compare {
            op: CompareOp::Lt | CompareOp::Le | CompareOp::Gt | CompareOp::Ge,
            ..
        } => {
            const BREAK_EVEN_CAP: usize = 200_000;
            let result = range_filter_candidates(
                filter,
                table,
                idx_store,
                limit.unwrap_or(BREAK_EVEN_CAP + 1),
                None,
            )?;
            if let Some(ids) = result.filter(|ids| limit.is_some() || ids.len() <= BREAK_EVEN_CAP) {
                return Ok(Some(ids));
            }
            try_composite_skip_scan_lookup(filter, table, idx_store, limit, false)
        }
        Filter::In {
            field: FieldRef::TableColumn { column, .. },
            values,
        } => {
            if let Some(keys) = in_list_keys(values) {
                if let Some(ids) = idx_store.sorted_in_candidates(
                    table,
                    column,
                    keys,
                    limit.unwrap_or(usize::MAX),
                    None,
                )? {
                    return Ok(Some(ids));
                }
            }
            try_composite_skip_scan_lookup(filter, table, idx_store, limit, false)
        }
        Filter::And(_, _) => {
            let Some(leaves) = flatten_and_conjuncts(filter) else {
                return Ok(None);
            };
            let composite_limit = if leaves.len() == 2 { limit } else { None };
            if let Some(ids) =
                try_composite_and_lookup_leaves(&leaves, table, idx_store, composite_limit)?
            {
                return Ok(Some(ids));
            }
            // Constrained multi-column skip scan (e.g. `a BETWEEN 1 AND 5 AND b = 42`,
            // `a IN ('us', 'eu') AND b = 42`, or 3-col `a = 'us' AND c = 42` skipping `b`)
            // leverages multiple columns of a composite B-tree before splitting into
            // independent single-leaf lookups.
            if let Some(ids) =
                try_composite_skip_scan_lookup(filter, table, idx_store, limit, true)?
            {
                return Ok(Some(ids));
            }
            if let Some(ids) = try_sorted_and_leaves(&leaves, table, idx_store, limit)? {
                return Ok(Some(ids));
            }
            try_composite_skip_scan_lookup(filter, table, idx_store, limit, false)
        }
        _ => Ok(None),
    }
}

/// The index keys of an `IN` list. A value without a key can still be equal to
/// a row, so then the index does not answer. NULL is equal to nothing.
fn in_list_keys(values: &[Value]) -> Option<Vec<reddb_types::CanonicalKey>> {
    let keys: Vec<_> = values
        .iter()
        .filter(|value| !value.is_null())
        .map(super::super::index_store::value_to_sorted_key)
        .collect::<Option<_>>()?;
    (!keys.is_empty()).then_some(keys)
}

/// Whether a lookup stopped at `limit` candidates and too few of them `passed`.
///
/// `LIMIT` counts the rows of the answer, but a candidate can still drop out:
/// the index checks only a part of the condition, or this statement can't see
/// the row. More rows can then match behind the cut, so the caller has to look
/// up every candidate.
pub(crate) fn lookup_stopped_too_early(candidates: usize, limit: usize, passed: usize) -> bool {
    candidates == limit && passed < limit
}

fn range_filter_candidates(
    filter: &Filter,
    table: &str,
    idx_store: &IndexStore,
    limit: usize,
    filter_set: Option<&std::collections::HashSet<u64>>,
) -> CandidateResult {
    use super::super::index_store::value_to_sorted_key;
    match filter {
        Filter::Between {
            field: FieldRef::TableColumn { column, .. },
            low,
            high,
        } => {
            if let (Some(low_key), Some(high_key)) =
                (value_to_sorted_key(low), value_to_sorted_key(high))
            {
                if let Some(ids) = idx_store.sorted_range_candidates(
                    table,
                    column,
                    (Included(low_key), Included(high_key)),
                    limit,
                    false,
                    filter_set,
                )? {
                    return Ok(Some(ids));
                }
            }
            if filter_set.is_some() {
                return Ok(None);
            }
            try_mixed_integral_between_lookup(table, column, low, high, idx_store, limit)
        }
        Filter::Compare {
            field: FieldRef::TableColumn { column, .. },
            op,
            value,
        } => {
            if let Some(key) = value_to_sorted_key(value) {
                let bounds = match op {
                    CompareOp::Lt => (Unbounded, Excluded(key)),
                    CompareOp::Le => (Unbounded, Included(key)),
                    CompareOp::Gt => (Excluded(key), Unbounded),
                    CompareOp::Ge => (Included(key), Unbounded),
                    _ => return Ok(None),
                };
                if let Some(ids) = idx_store
                    .sorted_range_candidates(table, column, bounds, limit, false, filter_set)?
                {
                    return Ok(Some(ids));
                }
            }
            if filter_set.is_some() {
                return Ok(None);
            }
            try_mixed_integral_compare_lookup(table, column, *op, value, idx_store, limit)
        }
        _ => Ok(None),
    }
}

fn try_composite_and_lookup_leaves(
    leaves: &[&Filter],
    table: &str,
    idx_store: &IndexStore,
    limit: Option<usize>,
) -> CandidateResult {
    let Some((columns, prefix, low, high)) =
        composite_lookup_parts_leaves(leaves, table, idx_store)
    else {
        return Ok(None);
    };
    idx_store.composite_range_candidates(
        table,
        &columns,
        &[prefix],
        low,
        high,
        limit.unwrap_or(usize::MAX),
    )
}

/// Detect any `(Eq(col_a), Range(col_b))` pair among flattened `AND` leaves
/// and resolve via a composite sorted index on `(col_a, col_b)` when one
/// is registered. Returns `None` if no composite covers any pair in order.
fn composite_lookup_parts_leaves(
    leaves: &[&Filter],
    table: &str,
    idx_store: &IndexStore,
) -> Option<(
    Vec<String>,
    reddb_types::CanonicalKey,
    reddb_types::CanonicalKey,
    reddb_types::CanonicalKey,
)> {
    use reddb_rql::ast::FieldRef;
    use reddb_types::CanonicalKey;

    // Extract equality side (col, value) and range side (col, low, high).
    let extract_eq = |f: &Filter| -> Option<(String, CanonicalKey)> {
        let (field, value) = match f {
            Filter::Compare {
                field,
                op: CompareOp::Eq,
                value,
            } => (field, value),
            Filter::In { field, values } if values.len() == 1 && !values[0].is_null() => {
                (field, &values[0])
            }
            _ => return None,
        };
        let col = match field {
            FieldRef::TableColumn { column, .. } => column.clone(),
            _ => return None,
        };
        let key = super::super::index_store::value_to_sorted_key(value)?;
        Some((col, key))
    };
    let extract_range = |f: &Filter| -> Option<(String, CanonicalKey, CanonicalKey)> {
        match f {
            Filter::Between { field, low, high } => {
                let col = match field {
                    FieldRef::TableColumn { column, .. } => column.clone(),
                    _ => return None,
                };
                let lo = super::super::index_store::value_to_sorted_key(low)?;
                let hi = super::super::index_store::value_to_sorted_key(high)?;
                Some((col, lo, hi))
            }
            Filter::Compare { field, op, value } => {
                let col = match field {
                    FieldRef::TableColumn { column, .. } => column.clone(),
                    _ => return None,
                };
                let pivot = super::super::index_store::value_to_sorted_key(value)?;
                // Saturating bounds for the pivot's numeric family so we
                // can express `age > N` as `range(N-exclusive ..= MAX)`
                // against the composite BTreeMap.
                let (family, is_signed) = match &pivot {
                    CanonicalKey::Signed(f, _) => (*f, true),
                    CanonicalKey::Unsigned(f, _) => (*f, false),
                    _ => return None,
                };
                let min = if is_signed {
                    CanonicalKey::Signed(family, i64::MIN)
                } else {
                    CanonicalKey::Unsigned(family, 0)
                };
                let max = if is_signed {
                    CanonicalKey::Signed(family, i64::MAX)
                } else {
                    CanonicalKey::Unsigned(family, u64::MAX)
                };
                let (lo, hi) = match (op, &pivot) {
                    (CompareOp::Gt, CanonicalKey::Signed(_, v)) => {
                        (CanonicalKey::Signed(family, v.checked_add(1)?), max)
                    }
                    (CompareOp::Gt, CanonicalKey::Unsigned(_, v)) => {
                        (CanonicalKey::Unsigned(family, v.checked_add(1)?), max)
                    }
                    (CompareOp::Ge, _) => (pivot.clone(), max),
                    (CompareOp::Lt, CanonicalKey::Signed(_, v)) => {
                        (min, CanonicalKey::Signed(family, v.checked_sub(1)?))
                    }
                    (CompareOp::Lt, CanonicalKey::Unsigned(_, v)) => {
                        (min, CanonicalKey::Unsigned(family, v.checked_sub(1)?))
                    }
                    (CompareOp::Le, _) => (min, pivot.clone()),
                    _ => return None,
                };
                Some((col, lo, hi))
            }
            _ => None,
        }
    };

    let eqs: Vec<(String, CanonicalKey)> =
        leaves.iter().filter_map(|leaf| extract_eq(leaf)).collect();
    if eqs.is_empty() {
        return None;
    }
    let ranges: Vec<(String, CanonicalKey, CanonicalKey)> = leaves
        .iter()
        .filter_map(|leaf| extract_range(leaf))
        .collect();
    if ranges.is_empty() {
        return None;
    }

    for (eq_col, eq_key) in &eqs {
        for (rng_col, rng_low, rng_high) in &ranges {
            let cols = vec![eq_col.clone(), rng_col.clone()];
            if idx_store.sorted.has_composite_index(table, &cols) {
                return Some((cols, eq_key.clone(), rng_low.clone(), rng_high.clone()));
            }
        }
    }
    None
}

#[cfg(test)]
std::thread_local! {
    static LAST_RESIDENT_SKIP_SCAN_STATS: std::cell::Cell<Option<super::super::index_store::SkipScanStats>> =
        const { std::cell::Cell::new(None) };
}

#[cfg(test)]
pub(crate) fn take_last_resident_skip_scan_stats(
) -> Option<super::super::index_store::SkipScanStats> {
    LAST_RESIDENT_SKIP_SCAN_STATS.with(|slot| slot.replace(None))
}

/// Extracted PG 18/19 B-Tree Skip Scan plan against a composite index `(c_0, ..., c_{k-1})`.
/// Shared by resident execution (`indexed_scan.rs`) and `EXPLAIN` (`impl_search.rs`).
#[derive(Debug, Clone)]
pub(crate) struct CompositeSkipScanPlan {
    pub(crate) columns: Vec<String>,
    pub(crate) fixed_prefix: Vec<reddb_types::CanonicalKey>,
    pub(crate) skipped_columns: Vec<String>,
    pub(crate) skip_range: Option<(
        std::ops::Bound<reddb_types::CanonicalKey>,
        std::ops::Bound<reddb_types::CanonicalKey>,
    )>,
    pub(crate) skip_in_keys: Option<Vec<reddb_types::CanonicalKey>>,
    pub(crate) seek_col: usize,
    pub(crate) seek_column: String,
    pub(crate) seek_family: reddb_types::CanonicalKeyFamily,
    pub(crate) seek_bounds: Vec<(
        std::ops::Bound<reddb_types::CanonicalKey>,
        std::ops::Bound<reddb_types::CanonicalKey>,
    )>,
    pub(crate) seek_is_eq: bool,
}

fn is_skip_scan_value_family(family: reddb_types::CanonicalKeyFamily) -> bool {
    use reddb_types::CanonicalKeyFamily as F;
    matches!(
        family,
        F::Integer
            | F::BigInt
            | F::UnsignedInteger
            | F::Text
            | F::Boolean
            | F::Timestamp
            | F::Date
            | F::Uuid
    )
}

fn flatten_and_conjuncts(filter: &Filter) -> Option<Vec<&Filter>> {
    let mut pending = vec![filter];
    let mut leaves = Vec::new();
    while let Some(node) = pending.pop() {
        match node {
            Filter::And(left, right) => {
                if pending.len() + leaves.len() + 2 > 64 {
                    return None;
                }
                pending.push(right);
                pending.push(left);
            }
            other => leaves.push(other),
        }
    }
    Some(leaves)
}

fn extract_column_eq_key(column: &str, leaf: &Filter) -> Option<reddb_types::CanonicalKey> {
    match leaf {
        Filter::Compare {
            field: FieldRef::TableColumn {
                column: candidate, ..
            },
            op: CompareOp::Eq,
            value,
        } if candidate == column => {
            let key = super::super::index_store::value_to_sorted_key(value)?;
            is_skip_scan_value_family(key.family()).then_some(key)
        }
        Filter::IsNull(FieldRef::TableColumn {
            column: candidate, ..
        }) if candidate == column => Some(reddb_types::CanonicalKey::Null),
        _ => None,
    }
}

fn extract_column_range_bounds(
    column: &str,
    leaf: &Filter,
) -> Option<(
    reddb_types::CanonicalKeyFamily,
    std::ops::Bound<reddb_types::CanonicalKey>,
    std::ops::Bound<reddb_types::CanonicalKey>,
)> {
    match leaf {
        Filter::Between {
            field: FieldRef::TableColumn {
                column: candidate, ..
            },
            low,
            high,
        } if candidate == column => {
            let lo = super::super::index_store::value_to_sorted_key(low)?;
            let hi = super::super::index_store::value_to_sorted_key(high)?;
            let fam = lo.family();
            if fam != hi.family() || !is_skip_scan_value_family(fam) {
                return None;
            }
            Some((fam, Included(lo), Included(hi)))
        }
        Filter::Compare {
            field: FieldRef::TableColumn {
                column: candidate, ..
            },
            op,
            value,
        } if candidate == column => {
            let key = super::super::index_store::value_to_sorted_key(value)?;
            let fam = key.family();
            if !is_skip_scan_value_family(fam) {
                return None;
            }
            match op {
                CompareOp::Lt => Some((fam, Unbounded, Excluded(key))),
                CompareOp::Le => Some((fam, Unbounded, Included(key))),
                CompareOp::Gt => Some((fam, Excluded(key), Unbounded)),
                CompareOp::Ge => Some((fam, Included(key), Unbounded)),
                _ => None,
            }
        }
        _ => None,
    }
}

fn narrow_canonical_bounds(
    a: (
        reddb_types::CanonicalKeyFamily,
        std::ops::Bound<reddb_types::CanonicalKey>,
        std::ops::Bound<reddb_types::CanonicalKey>,
    ),
    b: (
        reddb_types::CanonicalKeyFamily,
        std::ops::Bound<reddb_types::CanonicalKey>,
        std::ops::Bound<reddb_types::CanonicalKey>,
    ),
) -> (
    reddb_types::CanonicalKeyFamily,
    std::ops::Bound<reddb_types::CanonicalKey>,
    std::ops::Bound<reddb_types::CanonicalKey>,
) {
    if a.0 != b.0 {
        return a;
    }
    let lower = match (&a.1, &b.1) {
        (Unbounded, _) => b.1,
        (_, Unbounded) => a.1,
        (Included(ka), Included(kb)) => {
            if kb > ka {
                b.1
            } else {
                a.1
            }
        }
        (Excluded(ka), Excluded(kb)) => {
            if kb > ka {
                b.1
            } else {
                a.1
            }
        }
        (Included(ka), Excluded(kb)) => {
            if kb >= ka {
                b.1
            } else {
                a.1
            }
        }
        (Excluded(ka), Included(kb)) => {
            if kb > ka {
                b.1
            } else {
                a.1
            }
        }
    };
    let upper = match (&a.2, &b.2) {
        (Unbounded, _) => b.2,
        (_, Unbounded) => a.2,
        (Included(ka), Included(kb)) => {
            if kb < ka {
                b.2
            } else {
                a.2
            }
        }
        (Excluded(ka), Excluded(kb)) => {
            if kb < ka {
                b.2
            } else {
                a.2
            }
        }
        (Included(ka), Excluded(kb)) => {
            if kb <= ka {
                b.2
            } else {
                a.2
            }
        }
        (Excluded(ka), Included(kb)) => {
            if kb < ka {
                b.2
            } else {
                a.2
            }
        }
    };
    (a.0, lower, upper)
}

fn extract_column_in_keys(
    column: &str,
    leaves: &[&Filter],
) -> Option<(
    reddb_types::CanonicalKeyFamily,
    Vec<reddb_types::CanonicalKey>,
)> {
    const MAX_IN_VALUES: usize = 64;
    for leaf in leaves {
        let mut pending = vec![*leaf];
        let mut values = Vec::new();
        let mut valid_disjunction = matches!(leaf, Filter::In { .. } | Filter::Or(..));
        while valid_disjunction {
            let Some(node) = pending.pop() else {
                break;
            };
            match node {
                Filter::Or(l, r) => {
                    pending.push(r);
                    pending.push(l);
                }
                Filter::In {
                    field:
                        FieldRef::TableColumn {
                            column: candidate, ..
                        },
                    values: vals,
                } if candidate == column => {
                    values.extend(vals.iter());
                }
                Filter::Compare {
                    field:
                        FieldRef::TableColumn {
                            column: candidate, ..
                        },
                    op: CompareOp::Eq,
                    value,
                } if candidate == column => {
                    values.push(value);
                }
                _ => valid_disjunction = false,
            }
            if values.len() > MAX_IN_VALUES {
                valid_disjunction = false;
            }
        }
        if !valid_disjunction || values.is_empty() {
            continue;
        }
        let mut fam = None;
        let mut keys = Vec::with_capacity(values.len());
        let mut ok = true;
        for value in values {
            let Some(k) = super::super::index_store::value_to_sorted_key(value) else {
                ok = false;
                break;
            };
            if !is_skip_scan_value_family(k.family()) {
                ok = false;
                break;
            }
            match fam {
                None => fam = Some(k.family()),
                Some(expected) if expected != k.family() => {
                    ok = false;
                    break;
                }
                _ => {}
            }
            keys.push(k);
        }
        if ok {
            if let Some(family) = fam {
                keys.sort();
                keys.dedup();
                return Some((family, keys));
            }
        }
    }
    None
}

/// Extract a composite B-tree skip-scan plan for `filter` over `columns`, or
/// `None` if `filter` does not benefit from skipping leading/intermediate columns.
pub(crate) fn plan_composite_skip_scan(
    filter: &Filter,
    columns: &[String],
) -> Option<CompositeSkipScanPlan> {
    if columns.len() < 2 {
        return None;
    }
    let leaves = flatten_and_conjuncts(filter)?;

    let mut fixed_prefix = Vec::new();
    for column in columns {
        let Some(key) = leaves
            .iter()
            .find_map(|leaf| extract_column_eq_key(column, leaf))
        else {
            break;
        };
        fixed_prefix.push(key);
    }

    let fixed_cols = fixed_prefix.len();
    if fixed_cols + 1 >= columns.len() {
        return None;
    }

    let skip_col_name = &columns[fixed_cols];
    let skip_range = leaves
        .iter()
        .filter_map(|leaf| extract_column_range_bounds(skip_col_name, leaf))
        .reduce(narrow_canonical_bounds)
        .map(|(_, lo, hi)| (lo, hi));
    let skip_in_keys = if skip_range.is_none() {
        extract_column_in_keys(skip_col_name, &leaves).map(|(_, keys)| keys)
    } else {
        None
    };

    let mut chosen = None;
    for (col_idx, seek_col_name) in columns.iter().enumerate().skip(fixed_cols + 1) {
        if let Some(eq_key) = leaves
            .iter()
            .find_map(|leaf| extract_column_eq_key(seek_col_name, leaf))
        {
            let fam = eq_key.family();
            chosen = Some((
                col_idx,
                seek_col_name.clone(),
                fam,
                vec![(Included(eq_key.clone()), Included(eq_key))],
                true,
            ));
            break;
        }
        if let Some((fam, lo, hi)) = leaves
            .iter()
            .filter_map(|leaf| extract_column_range_bounds(seek_col_name, leaf))
            .reduce(narrow_canonical_bounds)
        {
            chosen = Some((col_idx, seek_col_name.clone(), fam, vec![(lo, hi)], false));
            break;
        }
        if let Some((fam, keys)) = extract_column_in_keys(seek_col_name, &leaves) {
            let bounds = keys
                .into_iter()
                .map(|k| (Included(k.clone()), Included(k)))
                .collect();
            chosen = Some((col_idx, seek_col_name.clone(), fam, bounds, true));
            break;
        }
    }
    let (seek_col, seek_column, seek_family, seek_bounds, seek_is_eq) = chosen?;

    Some(CompositeSkipScanPlan {
        columns: columns.to_vec(),
        fixed_prefix,
        skipped_columns: columns[fixed_cols..seek_col].to_vec(),
        skip_range,
        skip_in_keys,
        seek_col,
        seek_column,
        seek_family,
        seek_bounds,
        seek_is_eq,
    })
}

fn try_composite_skip_scan_lookup(
    filter: &Filter,
    table: &str,
    idx_store: &IndexStore,
    limit: Option<usize>,
    require_prefix_constraint: bool,
) -> CandidateResult {
    let composites = idx_store.sorted.list_composite_columns(table);
    if composites.is_empty() {
        return Ok(None);
    }

    let mut plans: Vec<CompositeSkipScanPlan> = composites
        .iter()
        .filter_map(|cols| {
            // Disk-paged collections are answered authoritatively by
            // `paged_btree_lookup_for_query` before resident sorted lookup.
            if idx_store.has_paged_btree_for_columns(table, cols) {
                return None;
            }
            let plan = plan_composite_skip_scan(filter, cols)?;
            let has_prefix_constraint = !plan.fixed_prefix.is_empty()
                || plan.skip_range.is_some()
                || plan.skip_in_keys.is_some();
            if require_prefix_constraint && !has_prefix_constraint {
                return None;
            }
            // Never preempt a direct O(1) hash index on the seek column for equality/IN.
            if plan.seek_is_eq
                && idx_store
                    .find_hash_index_for_column(table, &plan.seek_column)
                    .is_some()
            {
                return None;
            }
            // Never preempt a direct single-column B-tree on the seek column when
            // no leading column constraint narrows the composite index.
            if !has_prefix_constraint && idx_store.sorted.has_index(table, &plan.seek_column) {
                return None;
            }
            Some(plan)
        })
        .collect();

    if plans.is_empty() {
        return Ok(None);
    }

    plans.sort_by(|a, b| {
        let a_const =
            a.fixed_prefix.len() + usize::from(a.skip_range.is_some() || a.skip_in_keys.is_some());
        let b_const =
            b.fixed_prefix.len() + usize::from(b.skip_range.is_some() || b.skip_in_keys.is_some());
        a.skipped_columns
            .len()
            .cmp(&b.skipped_columns.len())
            .then_with(|| b_const.cmp(&a_const))
            .then_with(|| (!a.seek_is_eq).cmp(&(!b.seek_is_eq)))
            .then_with(|| a.columns.cmp(&b.columns))
    });

    let eff_limit = limit.unwrap_or(usize::MAX);
    for plan in &plans {
        // Fast single-probe path (99% of skip scans: single seek bound, no IN on skipped col).
        if plan.skip_in_keys.is_none() && plan.seek_bounds.len() == 1 {
            let skip_bounds_ref = plan
                .skip_range
                .as_ref()
                .map(|(lo, hi)| (lo.as_ref(), hi.as_ref()));
            let seek_bounds_ref = (
                plan.seek_bounds[0].0.as_ref(),
                plan.seek_bounds[0].1.as_ref(),
            );
            if let Some((candidates, stats)) = idx_store.composite_skip_scan_candidates(
                table,
                &plan.columns,
                &plan.fixed_prefix,
                skip_bounds_ref,
                plan.seek_col,
                seek_bounds_ref,
                eff_limit,
            )? {
                #[cfg(test)]
                LAST_RESIDENT_SKIP_SCAN_STATS.with(|slot| slot.set(Some(stats)));
                let _ = stats;
                return Ok(Some(candidates));
            }
            continue;
        }

        // Multi-probe path for `IN (...)` on the skipped column and/or seek column.
        let mut merged = Vec::new();
        let mut total_stats = super::super::index_store::SkipScanStats::default();
        let mut complete = true;
        let skip_variants: Vec<
            Option<(
                std::ops::Bound<&reddb_types::CanonicalKey>,
                std::ops::Bound<&reddb_types::CanonicalKey>,
            )>,
        > = match (&plan.skip_in_keys, &plan.skip_range) {
            (Some(keys), _) => keys
                .iter()
                .map(|k| Some((Included(k), Included(k))))
                .collect(),
            (None, Some((lo, hi))) => vec![Some((lo.as_ref(), hi.as_ref()))],
            (None, None) => vec![None],
        };

        'outer: for skip_b in skip_variants {
            for (seek_lo, seek_hi) in &plan.seek_bounds {
                let remaining = eff_limit.saturating_sub(merged.len());
                if remaining == 0 {
                    break 'outer;
                }
                match idx_store.composite_skip_scan_candidates(
                    table,
                    &plan.columns,
                    &plan.fixed_prefix,
                    skip_b,
                    plan.seek_col,
                    (seek_lo.as_ref(), seek_hi.as_ref()),
                    remaining,
                )? {
                    Some((part, stats)) => {
                        total_stats.prefix_jumps += stats.prefix_jumps;
                        total_stats.keys_visited += stats.keys_visited;
                        if total_stats.prefix_jumps
                            > super::super::index_store::DEFAULT_SKIP_SCAN_MAX_PREFIX_JUMPS
                        {
                            complete = false;
                            break 'outer;
                        }
                        merged.extend_from_slice(&part);
                    }
                    None => {
                        complete = false;
                        break 'outer;
                    }
                }
            }
        }

        if complete {
            merged.sort_unstable();
            merged.dedup();
            if merged.len() > eff_limit {
                merged.truncate(eff_limit);
            }
            #[cfg(test)]
            {
                total_stats.matched_ids = merged.len();
                LAST_RESIDENT_SKIP_SCAN_STATS.with(|slot| slot.set(Some(total_stats)));
            }
            let candidates = idx_store.collect_candidates(merged.into_iter())?;
            return Ok(Some(candidates));
        }
    }

    Ok(None)
}

/// Cheap O(1) resident hash posting length estimate for an `Eq` or `In` leaf,
/// paired with whether the backing index is `UNIQUE` on an exact equality.
/// Uses `list_indices` so single-predicate search telemetry stays untouched.
fn resident_hash_leaf_hint(
    leaf: &Filter,
    table: &str,
    idx_store: &IndexStore,
    indices: &[super::super::index_store::RegisteredIndex],
) -> Option<(bool, usize)> {
    use super::super::index_store::IndexMethodKind;
    let find_index = |column: &str| {
        indices
            .iter()
            .filter(|idx| {
                idx.columns.len() == 1
                    && idx.columns.first().is_some_and(|c| c == column)
                    && matches!(idx.method, IndexMethodKind::Hash | IndexMethodKind::BTree)
            })
            .min_by(|left, right| {
                (!left.unique, !left.is_hash(), left.name.as_str()).cmp(&(
                    !right.unique,
                    !right.is_hash(),
                    right.name.as_str(),
                ))
            })
    };
    match leaf {
        Filter::Compare {
            field: FieldRef::TableColumn { column, .. },
            op: CompareOp::Eq,
            value,
        } => {
            let idx = find_index(column)?;
            let key = super::helpers::hash_lookup_key(value)?;
            let count = idx_store
                .hash
                .lookup_resident_with(
                    table,
                    idx.hash_lookup_name().as_ref(),
                    key.as_ref(),
                    |ids| ids.len(),
                )
                .ok()??;
            Some((idx.unique, count))
        }
        Filter::In {
            field: FieldRef::TableColumn { column, .. },
            values,
        } => {
            let idx = find_index(column)?;
            if values
                .iter()
                .any(|v| super::helpers::hash_lookup_key(v).is_none())
            {
                return None;
            }
            let lookup_name = idx.hash_lookup_name();
            let mut total = 0usize;
            for value in values {
                let key = super::helpers::hash_lookup_key(value)?;
                let count = idx_store
                    .hash
                    .lookup_resident_with(table, lookup_name.as_ref(), key.as_ref(), |ids| {
                        ids.len()
                    })
                    .ok()??;
                total = total.saturating_add(count);
            }
            Some((idx.unique && values.len() == 1, total))
        }
        _ => None,
    }
}

/// Evaluate ALL flattened `AND` leaves without dropping nested left conjuncts
/// on 3-way (or deeper) `Filter::And` trees.
///
/// When multiple resident `Eq`/`In` leaves are present, probes their O(1)
/// posting lengths first so the tightest / UNIQUE conjunct runs first and
/// vastly larger posting lists (`> acc * 64`) are skipped instead of copied.
fn try_sorted_and_leaves(
    leaves: &[&Filter],
    table: &str,
    idx_store: &IndexStore,
    limit: Option<usize>,
) -> CandidateResult {
    let eq_in_count = leaves
        .iter()
        .filter(|leaf| {
            matches!(
                leaf,
                Filter::Compare {
                    op: CompareOp::Eq,
                    ..
                } | Filter::In { .. }
            )
        })
        .count();

    if eq_in_count <= 1 {
        // Fast path for pure range intersections (e.g. `a BETWEEN ... AND b BETWEEN ...`)
        // and single-Eq + range shapes: preserves exact candidate admission order
        // and single-equality index-search telemetry.
        let mut collected: Vec<HashCandidates> = Vec::new();
        let mut unindexed = 0usize;
        for leaf in leaves {
            match try_sorted_index_lookup_leaf(leaf, table, idx_store, None)? {
                Some(ids) => {
                    if ids.is_empty() {
                        return Ok(Some(ids));
                    }
                    collected.push(ids);
                }
                None => unindexed += 1,
            }
        }
        if collected.is_empty() {
            return Ok(None);
        }
        if collected.len() == 1 {
            return Ok(Some(collected.pop().expect("invariant: len == 1")));
        }
        let final_limit = if unindexed == 0 {
            limit.unwrap_or(usize::MAX)
        } else {
            usize::MAX
        };
        if collected.len() == 2 {
            let right = collected.pop().expect("invariant: len == 2");
            let left = collected.pop().expect("invariant: len == 2");
            return intersect_sorted_id_sets(idx_store, left, right, final_limit).map(Some);
        }
        collected.sort_unstable_by_key(|ids| ids.len());
        let mut iter = collected.into_iter();
        let mut acc = iter.next().expect("invariant: len >= 3");
        let remaining = iter.len();
        for (idx, next) in iter.enumerate() {
            let step_limit = if idx + 1 == remaining {
                final_limit
            } else {
                usize::MAX
            };
            acc = intersect_sorted_id_sets(idx_store, acc, next, step_limit)?;
            if acc.is_empty() {
                return Ok(Some(acc));
            }
        }
        return Ok(Some(acc));
    }

    // Multiple Eq/In leaves across an N-way AND tree: rank by O(1) resident
    // posting count (UNIQUE first, smallest posting list first) before copying
    // any large posting vectors.
    let indices = idx_store.list_indices(table);
    let mut ranked_leaves: Vec<(usize, &Filter, Option<(bool, usize)>)> = leaves
        .iter()
        .enumerate()
        .map(|(pos, leaf)| {
            let hint = resident_hash_leaf_hint(leaf, table, idx_store, &indices);
            (pos, *leaf, hint)
        })
        .collect();

    ranked_leaves.sort_by(
        |(pos_l, _, hint_l), (pos_r, _, hint_r)| match (hint_l, hint_r) {
            (Some((uniq_l, count_l)), Some((uniq_r, count_r))) => uniq_r
                .cmp(uniq_l)
                .then_with(|| count_l.cmp(count_r))
                .then_with(|| pos_l.cmp(pos_r)),
            (Some(_), None) => std::cmp::Ordering::Less,
            (None, Some(_)) => std::cmp::Ordering::Greater,
            (None, None) => pos_l.cmp(pos_r),
        },
    );

    let mut acc: Option<HashCandidates> = None;
    let mut skipped_huge_leaf = false;
    let mut unindexed = 0usize;

    for (_, leaf, hint) in ranked_leaves {
        if let Some(ref current) = acc {
            if current.is_empty() {
                return Ok(acc);
            }
            // If we already have a tiny candidate set (e.g. UNIQUE PK <= 1 row,
            // `node_id` = 1 row, or `type = 'run_interrupt_request'` = 5 rows),
            // avoid allocating and copying a massive low-selectivity posting list
            // (`> current * 64`); the residual filter checks those few rows directly.
            if let Some((_, count)) = hint {
                if current.len() <= 1 || count > current.len().saturating_mul(64).max(4096) {
                    skipped_huge_leaf = true;
                    continue;
                }
            } else if current.len() <= 1 {
                skipped_huge_leaf = true;
                continue;
            }
        }
        match try_sorted_index_lookup_leaf(leaf, table, idx_store, None)? {
            Some(ids) => {
                if ids.is_empty() {
                    return Ok(Some(ids));
                }
                acc = match acc {
                    None => Some(ids),
                    Some(prev) => Some(intersect_sorted_id_sets(idx_store, prev, ids, usize::MAX)?),
                };
            }
            None => unindexed += 1,
        }
    }

    if let Some(mut ids) = acc {
        if unindexed == 0 && !skipped_huge_leaf {
            if let Some(max_len) = limit {
                if ids.len() > max_len {
                    ids.truncate(max_len);
                }
            }
        }
        return Ok(Some(ids));
    }
    Ok(None)
}

/// Like `try_sorted_index_lookup` but only matches leaf predicates (not AND/OR wrappers).
/// Used by Phase 6 AND-of-sorted to prevent double-counting nested ANDs.
///
/// Falls through to hash-eq for `Eq`/`In` leaves when the sorted path doesn't
/// apply — gives the `And` intersector a small candidate set from the equality
/// side (e.g. `city='NYC'`) that it can cheaply cross against the sorted
/// range side (e.g. `age > 30`). Without this path, an `Eq` on a hash-only
/// indexed column contributes nothing and the AND returns the full range
/// side's result, which can be 50k+ rows for low-selectivity ranges.
fn try_sorted_index_lookup_leaf(
    filter: &Filter,
    table: &str,
    idx_store: &IndexStore,
    limit: Option<usize>,
) -> CandidateResult {
    match filter {
        Filter::And(_, _) | Filter::Or(_, _) | Filter::Not(_) => Ok(None),
        Filter::Compare {
            op: CompareOp::Eq, ..
        }
        | Filter::In { .. } => match try_sorted_index_lookup(filter, table, idx_store, limit)? {
            Some(ids) => Ok(Some(ids)),
            None => super::helpers::try_resident_hash_eq_lookup(filter, table, idx_store),
        },
        other => try_sorted_index_lookup(other, table, idx_store, limit),
    }
}

/// Preserve the larger side's order and the existing hash-set fast path.
/// Both candidate owners stay charged while the set and final output coexist.
pub(crate) fn intersect_sorted_id_sets(
    idx_store: &IndexStore,
    a: HashCandidates,
    b: HashCandidates,
    limit: usize,
) -> crate::RedDBResult<HashCandidates> {
    if a.is_empty() || b.is_empty() || limit == 0 {
        return Ok(Vec::new().into());
    }
    let (larger, smaller) = if a.len() >= b.len() { (a, b) } else { (b, a) };
    let set = idx_store.candidate_set(smaller.iter().map(|id| id.raw()))?;
    idx_store.collect_candidates(
        larger
            .iter()
            .copied()
            .filter(|id| set.contains(&id.raw()))
            .take(limit),
    )
}

type IntegralBoundsResult<T> = Result<Option<(T, T)>, ()>;

fn try_mixed_integral_between_lookup(
    table: &str,
    column: &str,
    low: &Value,
    high: &Value,
    idx_store: &IndexStore,
    limit: usize,
) -> CandidateResult {
    if !idx_store
        .sorted
        .supports_mixed_integral_ranges(table, column)
    {
        return Ok(None);
    }

    let (Ok(signed_bounds), Ok(unsigned_bounds)) = (
        signed_between_bounds(low, high),
        unsigned_between_bounds(low, high),
    ) else {
        return Ok(None);
    };
    collect_integral_family_ranges(
        table,
        column,
        signed_bounds,
        unsigned_bounds,
        idx_store,
        limit,
    )
}

fn try_mixed_integral_compare_lookup(
    table: &str,
    column: &str,
    op: CompareOp,
    value: &Value,
    idx_store: &IndexStore,
    limit: usize,
) -> CandidateResult {
    if !idx_store
        .sorted
        .supports_mixed_integral_ranges(table, column)
    {
        return Ok(None);
    }

    let (Ok(signed_bounds), Ok(unsigned_bounds)) = (
        signed_compare_bounds(op, value),
        unsigned_compare_bounds(op, value),
    ) else {
        return Ok(None);
    };
    collect_integral_family_ranges(
        table,
        column,
        signed_bounds,
        unsigned_bounds,
        idx_store,
        limit,
    )
}

fn collect_integral_family_ranges(
    table: &str,
    column: &str,
    signed_bounds: Option<(i64, i64)>,
    unsigned_bounds: Option<(u64, u64)>,
    idx_store: &IndexStore,
    limit: usize,
) -> CandidateResult {
    let signed = if let Some((low, high)) = signed_bounds {
        idx_store.sorted_range_candidates(
            table,
            column,
            (
                Included(reddb_types::CanonicalKey::Signed(
                    reddb_types::CanonicalKeyFamily::Integer,
                    low,
                )),
                Included(reddb_types::CanonicalKey::Signed(
                    reddb_types::CanonicalKeyFamily::Integer,
                    high,
                )),
            ),
            limit,
            true,
            None,
        )?
    } else {
        Some(Vec::new().into())
    };
    let Some(signed) = signed else {
        return Ok(None);
    };
    let remaining = limit.saturating_sub(signed.len());
    let unsigned = if let Some((low, high)) = unsigned_bounds.filter(|_| remaining > 0) {
        idx_store.sorted_range_candidates(
            table,
            column,
            (
                Included(reddb_types::CanonicalKey::Unsigned(
                    reddb_types::CanonicalKeyFamily::UnsignedInteger,
                    low,
                )),
                Included(reddb_types::CanonicalKey::Unsigned(
                    reddb_types::CanonicalKeyFamily::UnsignedInteger,
                    high,
                )),
            ),
            remaining,
            true,
            None,
        )?
    } else {
        Some(Vec::new().into())
    };
    let Some(unsigned) = unsigned else {
        return Ok(None);
    };
    if unsigned.is_empty() {
        return Ok(Some(signed));
    }
    if signed.is_empty() {
        return Ok(Some(unsigned));
    }
    idx_store
        .collect_candidates(signed.iter().chain(unsigned.iter()).copied())
        .map(Some)
}

fn signed_between_bounds(low: &Value, high: &Value) -> IntegralBoundsResult<i64> {
    let lower = match low {
        Value::Integer(value) => *value,
        Value::UnsignedInteger(value) => match i64::try_from(*value) {
            Ok(value) => value,
            Err(_) => return Ok(None),
        },
        _ => return Err(()),
    };
    let upper = match high {
        Value::Integer(value) => *value,
        Value::UnsignedInteger(value) => (*value).min(i64::MAX as u64) as i64,
        _ => return Err(()),
    };
    Ok((lower <= upper).then_some((lower, upper)))
}

fn unsigned_between_bounds(low: &Value, high: &Value) -> IntegralBoundsResult<u64> {
    let lower = match low {
        Value::Integer(value) if *value < 0 => 0,
        Value::Integer(value) => *value as u64,
        Value::UnsignedInteger(value) => *value,
        _ => return Err(()),
    };
    let upper = match high {
        Value::Integer(value) if *value < 0 => return Ok(None),
        Value::Integer(value) => *value as u64,
        Value::UnsignedInteger(value) => *value,
        _ => return Err(()),
    };
    Ok((lower <= upper).then_some((lower, upper)))
}

fn signed_compare_bounds(op: CompareOp, value: &Value) -> IntegralBoundsResult<i64> {
    match op {
        CompareOp::Lt => match value {
            Value::Integer(value) => match value.checked_sub(1) {
                Some(upper) => Ok(Some((i64::MIN, upper))),
                None => Ok(None),
            },
            Value::UnsignedInteger(0) => Ok(Some((i64::MIN, -1))),
            Value::UnsignedInteger(value) => {
                let upper = value.saturating_sub(1).min(i64::MAX as u64) as i64;
                Ok(Some((i64::MIN, upper)))
            }
            _ => Err(()),
        },
        CompareOp::Le => match value {
            Value::Integer(value) => Ok(Some((i64::MIN, *value))),
            Value::UnsignedInteger(value) => {
                Ok(Some((i64::MIN, (*value).min(i64::MAX as u64) as i64)))
            }
            _ => Err(()),
        },
        CompareOp::Gt => match value {
            Value::Integer(value) => match value.checked_add(1) {
                Some(lower) => Ok(Some((lower, i64::MAX))),
                None => Ok(None),
            },
            Value::UnsignedInteger(value) if *value >= i64::MAX as u64 => Ok(None),
            Value::UnsignedInteger(value) => Ok(Some(((*value as i64) + 1, i64::MAX))),
            _ => Err(()),
        },
        CompareOp::Ge => match value {
            Value::Integer(value) => Ok(Some((*value, i64::MAX))),
            Value::UnsignedInteger(value) if *value > i64::MAX as u64 => Ok(None),
            Value::UnsignedInteger(value) => Ok(Some((*value as i64, i64::MAX))),
            _ => Err(()),
        },
        _ => Err(()),
    }
}

fn unsigned_compare_bounds(op: CompareOp, value: &Value) -> IntegralBoundsResult<u64> {
    match op {
        CompareOp::Lt => match value {
            Value::Integer(value) if *value <= 0 => Ok(None),
            Value::Integer(value) => Ok(Some((0, (*value as u64) - 1))),
            Value::UnsignedInteger(0) => Ok(None),
            Value::UnsignedInteger(value) => Ok(Some((0, value - 1))),
            _ => Err(()),
        },
        CompareOp::Le => match value {
            Value::Integer(value) if *value < 0 => Ok(None),
            Value::Integer(value) => Ok(Some((0, *value as u64))),
            Value::UnsignedInteger(value) => Ok(Some((0, *value))),
            _ => Err(()),
        },
        CompareOp::Gt => match value {
            Value::Integer(value) if *value < 0 => Ok(Some((0, u64::MAX))),
            Value::Integer(value) if *value == i64::MAX => {
                Ok(Some((i64::MAX as u64 + 1, u64::MAX)))
            }
            Value::Integer(value) => Ok(Some(((*value as u64) + 1, u64::MAX))),
            Value::UnsignedInteger(value) if *value == u64::MAX => Ok(None),
            Value::UnsignedInteger(value) => Ok(Some((value + 1, u64::MAX))),
            _ => Err(()),
        },
        CompareOp::Ge => match value {
            Value::Integer(value) if *value < 0 => Ok(Some((0, u64::MAX))),
            Value::Integer(value) => Ok(Some((*value as u64, u64::MAX))),
            Value::UnsignedInteger(value) => Ok(Some((*value, u64::MAX))),
            _ => Err(()),
        },
        _ => Err(()),
    }
}

/// Covered-query optimization: when the filter is a simple range/IN predicate on a sorted
/// index column, and the projection only requests that column, return the BTree keys directly
/// as Values — no entity fetch needed.
///
/// Returns `Some(Vec<Value>)` when the query is covered; `None` to fall through to entity fetch.
pub(crate) fn try_covered_sorted_index_query(
    filter: &Filter,
    table: &str,
    idx_store: &IndexStore,
    explicit_cols: &[String],
    limit: usize,
) -> Option<Vec<reddb_types::Value>> {
    // Only covers single-column projections on the exact indexed column.
    if explicit_cols.len() != 1 {
        return None;
    }
    let proj_col = &explicit_cols[0];

    match filter {
        Filter::Between { field, low, high } => {
            let col = match field {
                FieldRef::TableColumn { column, .. } => column.as_str(),
                _ => return None,
            };
            if col != proj_col.as_str() {
                return None;
            }
            let lo = super::super::index_store::value_to_sorted_key(low)?;
            let hi = super::super::index_store::value_to_sorted_key(high)?;
            let keys = idx_store
                .sorted
                .range_lookup_values(table, col, lo, hi, limit)?;
            Some(
                keys.into_iter()
                    .map(super::super::index_store::sorted_key_to_value)
                    .collect(),
            )
        }
        Filter::Compare { field, op, value }
            if matches!(
                *op,
                CompareOp::Gt | CompareOp::Ge | CompareOp::Lt | CompareOp::Le
            ) =>
        {
            let col = match field {
                FieldRef::TableColumn { column, .. } => column.as_str(),
                _ => return None,
            };
            if col != proj_col.as_str() {
                return None;
            }
            let threshold = super::super::index_store::value_to_sorted_key(value)?;
            let keys = idx_store
                .sorted
                .compare_lookup_values(table, col, threshold, op, limit)?;
            Some(
                keys.into_iter()
                    .map(super::super::index_store::sorted_key_to_value)
                    .collect(),
            )
        }
        Filter::In { field, values } => {
            let col = match field {
                FieldRef::TableColumn { column, .. } => column.as_str(),
                _ => return None,
            };
            if col != proj_col.as_str() {
                return None;
            }
            let keys: Vec<reddb_types::CanonicalKey> = values
                .iter()
                .filter_map(super::super::index_store::value_to_sorted_key)
                .collect();
            if keys.is_empty() {
                return None;
            }
            let keys = idx_store
                .sorted
                .in_lookup_values(table, col, &keys, limit)?;
            Some(
                keys.into_iter()
                    .map(super::super::index_store::sorted_key_to_value)
                    .collect(),
            )
        }
        _ => None,
    }
}

// ─── Cross-index AND intersection helpers ────────────────────────────────────

/// Check if `filter` is a range predicate (BETWEEN / Gt / Ge / Lt / Le) that
/// has a sorted index on the referenced column for the given table.
fn is_range_filter_with_sorted_index(filter: &Filter, table: &str, idx_store: &IndexStore) -> bool {
    match filter {
        Filter::Between { field, .. } => {
            let col = match field {
                FieldRef::TableColumn { column, .. } => column.as_str(),
                _ => return false,
            };
            idx_store.sorted.has_index(table, col)
        }
        Filter::Compare { field, op, .. }
            if matches!(
                *op,
                CompareOp::Gt | CompareOp::Ge | CompareOp::Lt | CompareOp::Le
            ) =>
        {
            let col = match field {
                FieldRef::TableColumn { column, .. } => column.as_str(),
                _ => return false,
            };
            idx_store.sorted.has_index(table, col)
        }
        _ => false,
    }
}

/// Extract cross-index predicates from a compound AND filter.
///
/// Returns `(eq_column, eq_value_bytes, range_filter)` when the flattened AND
/// tree contains an equality predicate on a column with a hash index AND a
/// range predicate on a column with a sorted index. Picks the most selective
/// indexed equality across the entire `AND` tree rather than stopping at the
/// first AST leaf.
///
/// Used by the bitmap-AND path to perform:
///   hash_lookup(eq_col = val) → HashSet  ∩  sorted_range(range_col op val2)
/// instead of fetching all hash candidates and filtering in-memory.
pub(crate) fn extract_cross_index_predicates<'a>(
    filter: &'a Filter,
    table: &str,
    idx_store: &IndexStore,
) -> Option<(String, Vec<u8>, &'a Filter)> {
    if !matches!(filter, Filter::And(..)) {
        return None;
    }
    let leaves = flatten_and_conjuncts(filter)?;
    let range_leaf = leaves
        .iter()
        .copied()
        .find(|leaf| is_range_filter_with_sorted_index(leaf, table, idx_store))?;
    let (bytes, idx) = super::helpers::find_equality_index(filter, table, idx_store)?;
    let col = idx.columns.first()?.clone();
    Some((col, bytes, range_leaf))
}

/// Find any range predicate in an AND-tree that has a sorted index on its column.
///
/// Unlike `extract_cross_index_predicates`, this does NOT require a paired equality
/// predicate — it is used by the TID bitmap path after the equality intersection is
/// already built, to further narrow via a sorted range scan.
pub(crate) fn find_range_predicate_with_sorted_index<'a>(
    filter: &'a Filter,
    table: &str,
    idx_store: &IndexStore,
) -> Option<&'a Filter> {
    if is_range_filter_with_sorted_index(filter, table, idx_store) {
        return Some(filter);
    }
    if let Filter::And(left, right) = filter {
        find_range_predicate_with_sorted_index(left, table, idx_store)
            .or_else(|| find_range_predicate_with_sorted_index(right, table, idx_store))
    } else {
        None
    }
}

/// Sorted-range scan filtered by a pre-built candidate `HashSet` (from hash index).
/// Implements PG-style bitmap AND: iterate the BTree range, only collect IDs in the
/// hash set. Stops after `limit` results.
/// Returns None when the range filter is unsupported or no sorted index exists.
pub(crate) fn try_sorted_index_filtered_by_set(
    range_filter: &Filter,
    table: &str,
    idx_store: &IndexStore,
    filter_set: &std::collections::HashSet<u64>,
    limit: usize,
) -> CandidateResult {
    if let Filter::In {
        field: FieldRef::TableColumn { column, .. },
        values,
    } = range_filter
    {
        let Some(keys) = in_list_keys(values) else {
            return Ok(None);
        };
        return idx_store.sorted_in_candidates(table, column, keys, limit, Some(filter_set));
    }
    range_filter_candidates(range_filter, table, idx_store, limit, Some(filter_set))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sort_ids(ids: impl IntoIterator<Item = EntityId>) -> Vec<u64> {
        let mut ids: Vec<u64> = ids.into_iter().map(|id| id.raw()).collect();
        ids.sort_unstable();
        ids
    }

    fn value_for_column<'a>(fields: &'a [(String, Value)], column: &str) -> Option<&'a Value> {
        fields
            .iter()
            .find(|(field, _)| field == column)
            .map(|(_, value)| value)
    }

    fn expected_ids(
        entities: &[(EntityId, Vec<(String, Value)>)],
        filter: &Filter,
        column: &str,
    ) -> Vec<EntityId> {
        entities
            .iter()
            .filter_map(|(entity_id, fields)| {
                let candidate = value_for_column(fields, column)?;
                let matches = match filter {
                    Filter::Compare { op, value, .. } => {
                        compare_runtime_values(candidate, value, *op)
                    }
                    Filter::Between { low, high, .. } => {
                        compare_runtime_values(candidate, low, CompareOp::Ge)
                            && compare_runtime_values(candidate, high, CompareOp::Le)
                    }
                    _ => false,
                };
                matches.then_some(*entity_id)
            })
            .collect()
    }

    #[test]
    fn test_try_sorted_index_lookup_matches_full_scan_for_integral_boundaries() {
        let idx_store = IndexStore::new();
        let entities = vec![
            (
                EntityId::new(1),
                vec![("n".to_string(), Value::Integer(i64::MIN))],
            ),
            (
                EntityId::new(2),
                vec![("n".to_string(), Value::Integer(-1))],
            ),
            (
                EntityId::new(3),
                vec![("n".to_string(), Value::Integer(i64::MAX))],
            ),
            (
                EntityId::new(4),
                vec![("n".to_string(), Value::UnsignedInteger(i64::MAX as u64 + 1))],
            ),
            (
                EntityId::new(5),
                vec![("n".to_string(), Value::UnsignedInteger(u64::MAX))],
            ),
        ];
        idx_store.sorted.build_index("numbers", "n", &entities);

        let filters = vec![
            Filter::Compare {
                field: FieldRef::column("numbers", "n"),
                op: CompareOp::Le,
                value: Value::Integer(i64::MIN),
            },
            Filter::Compare {
                field: FieldRef::column("numbers", "n"),
                op: CompareOp::Lt,
                value: Value::UnsignedInteger(0),
            },
            Filter::Compare {
                field: FieldRef::column("numbers", "n"),
                op: CompareOp::Gt,
                value: Value::Integer(i64::MAX),
            },
            Filter::Compare {
                field: FieldRef::column("numbers", "n"),
                op: CompareOp::Ge,
                value: Value::UnsignedInteger(i64::MAX as u64 + 1),
            },
            Filter::Between {
                field: FieldRef::column("numbers", "n"),
                low: Value::Integer(i64::MAX),
                high: Value::UnsignedInteger(i64::MAX as u64 + 1),
            },
        ];

        for filter in filters {
            let indexed = try_sorted_index_lookup(&filter, "numbers", &idx_store, None)
                .expect("candidate admission")
                .expect("lookup should use sorted index");
            let expected = expected_ids(&entities, &filter, "n");
            assert_eq!(sort_ids(indexed), sort_ids(expected), "filter={filter:?}");
        }
    }

    #[test]
    fn test_try_sorted_index_lookup_falls_back_when_float_values_are_present() {
        let idx_store = IndexStore::new();
        let entities = vec![
            (
                EntityId::new(1),
                vec![("score".to_string(), Value::Integer(10))],
            ),
            (
                EntityId::new(2),
                vec![("score".to_string(), Value::Float(10.5))],
            ),
        ];
        idx_store.sorted.build_index("metrics", "score", &entities);

        let filter = Filter::Compare {
            field: FieldRef::column("metrics", "score"),
            op: CompareOp::Ge,
            value: Value::Integer(10),
        };

        assert!(
            try_sorted_index_lookup(&filter, "metrics", &idx_store, None)
                .expect("candidate admission")
                .is_none()
        );
    }

    #[test]
    fn test_composite_city_age_lookup_matches_filtered_shape() {
        let idx_store = IndexStore::new();
        let columns = vec!["city".to_string(), "age".to_string()];
        let entities = vec![
            (
                EntityId::new(1),
                vec![
                    ("city".to_string(), Value::text("NYC".to_string())),
                    ("age".to_string(), Value::Integer(25)),
                ],
            ),
            (
                EntityId::new(2),
                vec![
                    ("city".to_string(), Value::text("LA".to_string())),
                    ("age".to_string(), Value::Integer(40)),
                ],
            ),
            (
                EntityId::new(3),
                vec![
                    ("city".to_string(), Value::text("NYC".to_string())),
                    ("age".to_string(), Value::Integer(35)),
                ],
            ),
            (
                EntityId::new(4),
                vec![
                    ("city".to_string(), Value::text("NYC".to_string())),
                    ("age".to_string(), Value::Integer(45)),
                ],
            ),
            (
                EntityId::new(5),
                vec![
                    ("city".to_string(), Value::text("NYC".to_string())),
                    ("age".to_string(), Value::Integer(30)),
                ],
            ),
        ];
        idx_store
            .sorted
            .build_composite("users", &columns, &entities);

        let city_eq = Filter::Compare {
            field: FieldRef::column("users", "city"),
            op: CompareOp::Eq,
            value: Value::text("NYC".to_string()),
        };
        let age_gt = Filter::Compare {
            field: FieldRef::column("users", "age"),
            op: CompareOp::Gt,
            value: Value::Integer(30),
        };

        let filter = Filter::And(Box::new(city_eq.clone()), Box::new(age_gt.clone()));
        let ids = try_sorted_index_lookup(&filter, "users", &idx_store, None)
            .expect("candidate admission")
            .expect("composite index should resolve city equality + age range");
        assert_eq!(sort_ids(ids), vec![3, 4]);

        let reversed = Filter::And(Box::new(age_gt), Box::new(city_eq));
        let ids = try_sorted_index_lookup(&reversed, "users", &idx_store, None)
            .expect("candidate admission")
            .expect("composite lookup should accept either AND order");
        assert_eq!(sort_ids(ids), vec![3, 4]);
    }

    #[test]
    fn test_limit_aware_between_stops_early() {
        let idx_store = IndexStore::new();
        // 1000 entities with age 1..=1000
        let entities: Vec<(EntityId, Vec<(String, Value)>)> = (1u64..=1000)
            .map(|i| {
                (
                    EntityId::new(i),
                    vec![("age".to_string(), Value::Integer(i as i64))],
                )
            })
            .collect();
        idx_store.sorted.build_index("t", "age", &entities);

        let filter = Filter::Between {
            field: FieldRef::column("t", "age"),
            low: Value::Integer(1),
            high: Value::Integer(1000),
        };

        // Without limit: all 1000 results fit under the 5000 cap
        let all = try_sorted_index_lookup(&filter, "t", &idx_store, None)
            .expect("candidate admission")
            .expect("should use sorted index");
        assert_eq!(all.len(), 1000);

        // With limit=10: should return exactly 10 IDs (the lowest-valued ones)
        let limited = try_sorted_index_lookup(&filter, "t", &idx_store, Some(10))
            .expect("candidate admission")
            .expect("should use sorted index with limit");
        assert_eq!(limited.len(), 10);

        // Returned IDs must be a subset of valid IDs
        let all_set: std::collections::HashSet<u64> = all.iter().map(|id| id.raw()).collect();
        for id in limited.iter() {
            assert!(
                all_set.contains(&id.raw()),
                "limited ID {id:?} not in full result"
            );
        }
    }

    #[test]
    fn test_limit_bypasses_200k_cap_for_large_ranges() {
        let idx_store = IndexStore::new();
        // 210_000 entities — exceeds the 200K break-even cap
        let entities: Vec<(EntityId, Vec<(String, Value)>)> = (1u64..=210_000)
            .map(|i| {
                (
                    EntityId::new(i),
                    vec![("score".to_string(), Value::Integer(i as i64))],
                )
            })
            .collect();
        idx_store.sorted.build_index("t", "score", &entities);

        let filter = Filter::Between {
            field: FieldRef::column("t", "score"),
            low: Value::Integer(1),
            high: Value::Integer(210_000),
        };

        // Without limit: > 200K results → None (falls back to full scan)
        assert!(
            try_sorted_index_lookup(&filter, "t", &idx_store, None)
                .expect("candidate admission")
                .is_none(),
            "should fall back to full scan when > 200K results and no limit"
        );

        // With limit=100: should succeed and return exactly 100 IDs
        let limited = try_sorted_index_lookup(&filter, "t", &idx_store, Some(100))
            .expect("candidate admission")
            .expect("should use sorted index with limit even when total > 200K");
        assert_eq!(limited.len(), 100);
    }

    /// UPDATE and DELETE use the same lookup, so a cut would leave rows behind.
    #[test]
    fn b410_a_two_column_index_returns_every_candidate() {
        const ROWS: u64 = 200_500;
        let idx_store = IndexStore::new();
        let entities: Vec<(EntityId, Vec<(String, Value)>)> = (1..=ROWS)
            .map(|i| {
                let fields = vec![
                    ("d".to_string(), Value::Integer(1)),
                    ("a".to_string(), Value::Integer(i as i64)),
                ];
                (EntityId::new(i), fields)
            })
            .collect();
        idx_store
            .sorted
            .build_composite("t", &["d".to_string(), "a".to_string()], &entities);
        let compare = |column: &str, op, value| {
            Box::new(Filter::Compare {
                field: FieldRef::column("t", column),
                op,
                value: Value::Integer(value),
            })
        };
        let filter = Filter::And(
            compare("d", CompareOp::Eq, 1),
            compare("a", CompareOp::Ge, 0),
        );
        let ids = try_sorted_index_lookup(&filter, "t", &idx_store, None)
            .expect("candidate admission")
            .expect("two-column index");
        assert_eq!(ids.len() as u64, ROWS);
    }

    #[test]
    fn test_limit_aware_gt_stops_early() {
        let idx_store = IndexStore::new();
        let entities: Vec<(EntityId, Vec<(String, Value)>)> = (1u64..=500)
            .map(|i| {
                (
                    EntityId::new(i),
                    vec![("n".to_string(), Value::Integer(i as i64))],
                )
            })
            .collect();
        idx_store.sorted.build_index("t", "n", &entities);

        let filter = Filter::Compare {
            field: FieldRef::column("t", "n"),
            op: CompareOp::Gt,
            value: Value::Integer(0),
        };

        let limited = try_sorted_index_lookup(&filter, "t", &idx_store, Some(50))
            .expect("candidate admission")
            .expect("should use sorted index with limit");
        assert_eq!(limited.len(), 50);
    }

    fn find_plan_node<'a>(
        node: &'a crate::storage::query::planner::CanonicalLogicalNode,
        op: &str,
    ) -> Option<&'a crate::storage::query::planner::CanonicalLogicalNode> {
        if node.operator == op {
            return Some(node);
        }
        for child in &node.children {
            if let Some(found) = find_plan_node(child, op) {
                return Some(found);
            }
        }
        None
    }

    fn query_i64_col(runtime: &crate::RedDBRuntime, sql: &str, col: &str) -> Vec<i64> {
        runtime
            .execute_query(sql)
            .expect(sql)
            .result
            .records
            .iter()
            .map(|r| match r.get(col) {
                Some(Value::Integer(v)) => *v,
                other => panic!("unexpected {col}={other:?} in {sql}"),
            })
            .collect()
    }

    #[test]
    fn sql_resident_skip_scan_2col_eq_range_in_and_nulls() {
        let runtime = crate::RedDBRuntime::in_memory().expect("in-memory runtime");
        runtime
            .execute_query("CREATE TABLE orders (region TEXT, created_at INTEGER, amount INTEGER)")
            .expect("table");
        runtime
            .execute_query(
                "CREATE INDEX idx_region_created ON orders (region, created_at) USING BTREE",
            )
            .expect("composite index");

        // 8 text regions + NULL region x 200 rows = 1,800 rows, plus NULL created_at rows.
        let mut expected_250 = Vec::new();
        let mut expected_between = Vec::new();
        let mut expected_lt_2 = Vec::new();
        let mut expected_r2_r4 = Vec::new();
        let mut expected_in = Vec::new();
        for r_idx in 0..=8i64 {
            let region = if r_idx == 0 {
                Value::Null
            } else {
                Value::text(format!("r{r_idx}"))
            };
            runtime
                .execute_query_with_params(
                    "INSERT INTO orders (region, created_at, amount) VALUES ($1, NULL, $2)",
                    &[region.clone(), Value::Integer(999_000 + r_idx)],
                )
                .expect("null created_at row");
            for ts in 0..200i64 {
                let amt = r_idx * 1000 + ts;
                runtime
                    .execute_query_with_params(
                        "INSERT INTO orders (region, created_at, amount) VALUES ($1, $2, $3)",
                        &[region.clone(), Value::Integer(ts), Value::Integer(amt)],
                    )
                    .expect("insert");
                if ts == 150 {
                    expected_250.push(amt);
                    if (2..=4).contains(&r_idx) {
                        expected_r2_r4.push(amt);
                    }
                    if r_idx == 1 || r_idx == 6 {
                        expected_in.push(amt);
                    }
                }
                if (10..=12).contains(&ts) {
                    expected_between.push(amt);
                }
                if ts < 2 {
                    expected_lt_2.push(amt);
                }
            }
        }
        expected_250.sort_unstable();
        expected_between.sort_unstable();
        expected_lt_2.sort_unstable();
        expected_r2_r4.sort_unstable();
        expected_in.sort_unstable();

        // 1. Trailing equality including NULL leading region.
        let _ = take_last_resident_skip_scan_stats();
        let got = query_i64_col(
            &runtime,
            "SELECT amount FROM orders WHERE created_at = 150 ORDER BY amount",
            "amount",
        );
        assert_eq!(got, expected_250);
        let stats = take_last_resident_skip_scan_stats().expect("resident skip scan stats");
        assert_eq!(stats.prefix_jumps, 9);
        assert!(stats.keys_visited < 40, "got {}", stats.keys_visited);

        // 2. Trailing BETWEEN.
        let got = query_i64_col(
            &runtime,
            "SELECT amount FROM orders WHERE created_at BETWEEN 10 AND 12 ORDER BY amount",
            "amount",
        );
        assert_eq!(got, expected_between);
        let stats = take_last_resident_skip_scan_stats().expect("between skip scan stats");
        assert_eq!(stats.prefix_jumps, 9);

        // 3. Trailing `< 2` must skip NULL `created_at` rows.
        let got = query_i64_col(
            &runtime,
            "SELECT amount FROM orders WHERE created_at < 2 ORDER BY amount",
            "amount",
        );
        assert_eq!(got, expected_lt_2);
        let stats = take_last_resident_skip_scan_stats().expect("lt skip scan stats");
        assert_eq!(stats.prefix_jumps, 9);

        // 4. Leading range + trailing equality: only visits r2..r4 (3 jumps).
        let got = query_i64_col(
            &runtime,
            "SELECT amount FROM orders WHERE region BETWEEN 'r2' AND 'r4' AND created_at = 150 ORDER BY amount",
            "amount",
        );
        assert_eq!(got, expected_r2_r4);
        let stats = take_last_resident_skip_scan_stats().expect("leading range skip scan stats");
        assert_eq!(stats.prefix_jumps, 3);

        // 5. Leading IN list + trailing equality: only visits r1, r6 (2 jumps).
        let got = query_i64_col(
            &runtime,
            "SELECT amount FROM orders WHERE region IN ('r1', 'r6') AND created_at = 150 ORDER BY amount",
            "amount",
        );
        assert_eq!(got, expected_in);
        let stats = take_last_resident_skip_scan_stats().expect("leading IN skip scan stats");
        assert_eq!(stats.prefix_jumps, 2);

        // 6. EXPLAIN visibility.
        let explain = runtime
            .explain_query("SELECT * FROM orders WHERE created_at = 150")
            .expect("explain");
        let skip_node =
            find_plan_node(&explain.logical_plan.root, "index_skip_scan").expect("index_skip_scan");
        assert_eq!(
            skip_node.details.get("index").map(String::as_str),
            Some("idx_region_created")
        );
        assert_eq!(
            skip_node.details.get("skipped_columns").map(String::as_str),
            Some("region")
        );
        assert_eq!(
            skip_node.details.get("seek_column").map(String::as_str),
            Some("created_at")
        );
    }

    #[test]
    fn sql_resident_skip_scan_3col_intermediate_skip_and_explain() {
        let runtime = crate::RedDBRuntime::in_memory().expect("in-memory runtime");
        runtime
            .execute_query("CREATE TABLE events (tenant TEXT, kind TEXT, ts INTEGER, val INTEGER)")
            .expect("table");
        runtime
            .execute_query("CREATE INDEX idx_tkt ON events (tenant, kind, ts) USING BTREE")
            .expect("3-col index");

        let mut expected_t1_42 = Vec::new();
        for t in 0..3i64 {
            for k in 0..4i64 {
                for ts in 0..100i64 {
                    let val = t * 1000 + k * 100 + ts;
                    runtime
                        .execute_query_with_params(
                            "INSERT INTO events (tenant, kind, ts, val) VALUES ($1, $2, $3, $4)",
                            &[
                                Value::text(format!("t{t}")),
                                Value::text(format!("k{k}")),
                                Value::Integer(ts),
                                Value::Integer(val),
                            ],
                        )
                        .expect("insert");
                    if t == 1 && ts == 42 {
                        expected_t1_42.push(val);
                    }
                }
            }
        }
        expected_t1_42.sort_unstable();

        let _ = take_last_resident_skip_scan_stats();
        let got = query_i64_col(
            &runtime,
            "SELECT val FROM events WHERE tenant = 't1' AND ts = 42 ORDER BY val",
            "val",
        );
        assert_eq!(got, expected_t1_42);
        let stats = take_last_resident_skip_scan_stats().expect("3-col intermediate skip stats");
        assert_eq!(stats.prefix_jumps, 4);

        let explain_mid = runtime
            .explain_query("SELECT * FROM events WHERE tenant = 't1' AND ts = 42")
            .expect("explain mid");
        let mid_node = find_plan_node(&explain_mid.logical_plan.root, "index_skip_scan")
            .expect("3-col intermediate index_skip_scan");
        assert_eq!(
            mid_node.details.get("skipped_columns").map(String::as_str),
            Some("kind")
        );
        assert_eq!(
            mid_node.details.get("seek_column").map(String::as_str),
            Some("ts")
        );

        let explain_all = runtime
            .explain_query("SELECT * FROM events WHERE ts = 42")
            .expect("explain all");
        let all_node = find_plan_node(&explain_all.logical_plan.root, "index_skip_scan")
            .expect("3-col skip-2 index_skip_scan");
        assert_eq!(
            all_node.details.get("skipped_columns").map(String::as_str),
            Some("tenant, kind")
        );
        assert_eq!(
            all_node.details.get("seek_column").map(String::as_str),
            Some("ts")
        );
    }

    #[test]
    fn sql_resident_skip_scan_high_cardinality_guardrail_and_mvcc_precedence() {
        let runtime = crate::RedDBRuntime::in_memory().expect("in-memory runtime");

        // 1. High-cardinality UUID leading column -> EXPLAIN shows table_scan, query still exact.
        runtime
            .execute_query("CREATE TABLE high_card (uid TEXT, bucket INTEGER)")
            .expect("table");
        runtime
            .execute_query("CREATE INDEX idx_uid_bucket ON high_card (uid, bucket) USING BTREE")
            .expect("idx");
        for i in 0..600i64 {
            runtime
                .execute_query_with_params(
                    "INSERT INTO high_card (uid, bucket) VALUES ($1, $2)",
                    &[Value::text(format!("uid-{i:06}")), Value::Integer(i % 10)],
                )
                .expect("insert");
        }
        let explain = runtime
            .explain_query("SELECT * FROM high_card WHERE bucket = 5")
            .expect("explain high card");
        assert!(
            find_plan_node(&explain.logical_plan.root, "index_skip_scan").is_none(),
            "high-cardinality leading column must NOT plan index_skip_scan"
        );
        assert!(
            find_plan_node(&explain.logical_plan.root, "table_scan").is_some(),
            "high-cardinality leading column must fall back to table_scan"
        );
        let _ = take_last_resident_skip_scan_stats();
        let rows = runtime
            .execute_query("SELECT bucket FROM high_card WHERE bucket = 5")
            .expect("fallback query")
            .result
            .records;
        assert_eq!(rows.len(), 60);
        assert!(
            take_last_resident_skip_scan_stats().is_none(),
            "high-cardinality query must not report completed skip scan"
        );

        // 2. Direct single-column index precedence + MVCC rollback/commit integrity.
        runtime
            .execute_query("CREATE TABLE mvcc_skip (grp TEXT, code INTEGER, id INTEGER)")
            .expect("table");
        runtime
            .execute_query("CREATE INDEX idx_mvcc_gc ON mvcc_skip (grp, code) USING BTREE")
            .expect("composite");
        for g in 0..4i64 {
            for c in 0..20i64 {
                runtime
                    .execute_query_with_params(
                        "INSERT INTO mvcc_skip (grp, code, id) VALUES ($1, $2, $3)",
                        &[
                            Value::text(format!("g{g}")),
                            Value::Integer(c),
                            Value::Integer(g * 100 + c),
                        ],
                    )
                    .expect("insert");
            }
        }
        // Uncommitted / rolled-back writes must never leak through skip scan.
        runtime.execute_query("BEGIN").expect("begin");
        runtime
            .execute_query("INSERT INTO mvcc_skip (grp, code, id) VALUES ('g0', 7, 9999)")
            .expect("tx insert");
        runtime
            .execute_query("DELETE FROM mvcc_skip WHERE grp = 'g1' AND code = 7")
            .expect("tx delete");
        runtime
            .execute_query("UPDATE mvcc_skip SET code = 88 WHERE grp = 'g2' AND code = 7")
            .expect("tx update");
        runtime.execute_query("ROLLBACK").expect("rollback");
        assert_eq!(
            query_i64_col(
                &runtime,
                "SELECT id FROM mvcc_skip WHERE code = 7 ORDER BY id",
                "id"
            ),
            vec![7, 107, 207, 307]
        );

        // Committed mutations are immediately reflected.
        runtime
            .execute_query("DELETE FROM mvcc_skip WHERE grp = 'g1' AND code = 7")
            .expect("commit delete");
        runtime
            .execute_query("INSERT INTO mvcc_skip (grp, code, id) VALUES ('g9', 7, 907)")
            .expect("commit insert");
        assert_eq!(
            query_i64_col(
                &runtime,
                "SELECT id FROM mvcc_skip WHERE code = 7 ORDER BY id",
                "id"
            ),
            vec![7, 207, 307, 907]
        );

        // Adding a direct index on `code` must take precedence over composite skip scan.
        runtime
            .execute_query("CREATE INDEX idx_mvcc_code ON mvcc_skip (code) USING BTREE")
            .expect("direct idx");
        let explain_direct = runtime
            .explain_query("SELECT * FROM mvcc_skip WHERE code = 7")
            .expect("explain direct");
        let seek_node = find_plan_node(&explain_direct.logical_plan.root, "index_seek")
            .expect("direct single-column index must beat skip scan");
        assert_eq!(
            seek_node.details.get("index").map(String::as_str),
            Some("idx_mvcc_code")
        );
    }

    #[test]
    fn three_way_and_does_not_drop_left_conjuncts_on_resident_btrees() {
        let idx_store = IndexStore::new();
        let entities: Vec<(EntityId, Vec<(String, Value)>)> = (1u64..=1_000)
            .map(|id| {
                (
                    EntityId::new(id),
                    vec![
                        ("a".to_string(), Value::Integer(id as i64)),
                        ("b".to_string(), Value::Integer((id % 20) as i64)),
                        ("c".to_string(), Value::Integer((id % 2) as i64)),
                    ],
                )
            })
            .collect();
        idx_store.sorted.build_index("tri", "a", &entities);
        idx_store.sorted.build_index("tri", "b", &entities);
        idx_store.sorted.build_index("tri", "c", &entities);

        // Left-nested 3-way AND (`And(And(a > 990, b <= 5), c >= 0)`):
        // Previously `try_sorted_index_lookup_leaf(And(a > 990, b <= 5))` returned None
        // and the `(None, Some(c_ids))` arm dropped both `a` and `b`, returning all 1000 rows!
        let left_nested = Filter::And(
            Box::new(Filter::And(
                Box::new(Filter::Compare {
                    field: FieldRef::column("tri", "a"),
                    op: CompareOp::Gt,
                    value: Value::Integer(990),
                }),
                Box::new(Filter::Compare {
                    field: FieldRef::column("tri", "b"),
                    op: CompareOp::Le,
                    value: Value::Integer(5),
                }),
            )),
            Box::new(Filter::Compare {
                field: FieldRef::column("tri", "c"),
                op: CompareOp::Ge,
                value: Value::Integer(0),
            }),
        );
        let ids = try_sorted_index_lookup(&left_nested, "tri", &idx_store, None)
            .expect("candidate admission")
            .expect("3-way AND must intersect all sorted leaves");
        // For id in 991..=1000: id % 20 is 11..=19, 0. Only id == 1000 has id % 20 <= 5.
        assert_eq!(sort_ids(ids), vec![1000]);
    }

    #[test]
    fn three_way_and_composite_lookup_matches_pair_inside_nested_and() {
        let idx_store = IndexStore::new();
        let columns = vec!["city".to_string(), "age".to_string()];
        let entities = vec![
            (
                EntityId::new(1),
                vec![
                    ("city".to_string(), Value::text("NYC")),
                    ("age".to_string(), Value::Integer(25)),
                    ("status".to_string(), Value::text("active")),
                ],
            ),
            (
                EntityId::new(2),
                vec![
                    ("city".to_string(), Value::text("NYC")),
                    ("age".to_string(), Value::Integer(35)),
                    ("status".to_string(), Value::text("active")),
                ],
            ),
            (
                EntityId::new(3),
                vec![
                    ("city".to_string(), Value::text("NYC")),
                    ("age".to_string(), Value::Integer(45)),
                    ("status".to_string(), Value::text("cancelled")),
                ],
            ),
        ];
        idx_store
            .sorted
            .build_composite("people", &columns, &entities);

        let filter = Filter::And(
            Box::new(Filter::And(
                Box::new(Filter::Compare {
                    field: FieldRef::column("people", "city"),
                    op: CompareOp::Eq,
                    value: Value::text("NYC"),
                }),
                Box::new(Filter::Compare {
                    field: FieldRef::column("people", "age"),
                    op: CompareOp::Gt,
                    value: Value::Integer(30),
                }),
            )),
            Box::new(Filter::Compare {
                field: FieldRef::column("people", "status"),
                op: CompareOp::Ne,
                value: Value::text("cancelled"),
            }),
        );
        let ids = try_sorted_index_lookup(&filter, "people", &idx_store, Some(1))
            .expect("candidate admission")
            .expect("composite lookup must fire inside 3-way AND");
        // Composite index returns both age > 30 candidates (not prematurely cut to 1
        // before residual `status <> 'cancelled'` runs).
        assert_eq!(sort_ids(ids), vec![2, 3]);
    }

    #[test]
    fn cross_index_predicates_selects_most_selective_equality_across_nested_and() {
        use crate::runtime::index_store::{IndexMethodKind, RegisteredIndex};

        let idx_store = IndexStore::new();
        let entities: Vec<(EntityId, Vec<(String, Value)>)> = (1u64..=200)
            .map(|id| {
                (
                    EntityId::new(id),
                    vec![
                        (
                            "aggregate_kind".to_string(),
                            Value::text(if id % 2 == 0 { "thread" } else { "run" }),
                        ),
                        ("stream_id".to_string(), Value::Integer((id / 4) as i64)),
                        ("stream_version".to_string(), Value::Integer(id as i64)),
                    ],
                )
            })
            .collect();
        idx_store
            .create_index(
                "idx_a_kind",
                "ev",
                &["aggregate_kind".to_string()],
                IndexMethodKind::Hash,
                false,
                &entities,
            )
            .expect("kind hash");
        idx_store.register(RegisteredIndex {
            name: "idx_a_kind".to_string(),
            collection: "ev".to_string(),
            columns: vec!["aggregate_kind".to_string()],
            method: IndexMethodKind::Hash,
            unique: false,
        });
        idx_store
            .create_index(
                "idx_z_stream",
                "ev",
                &["stream_id".to_string()],
                IndexMethodKind::Hash,
                false,
                &entities,
            )
            .expect("stream hash");
        idx_store.register(RegisteredIndex {
            name: "idx_z_stream".to_string(),
            collection: "ev".to_string(),
            columns: vec!["stream_id".to_string()],
            method: IndexMethodKind::Hash,
            unique: false,
        });
        idx_store
            .sorted
            .build_index("ev", "stream_version", &entities);

        let filter = Filter::And(
            Box::new(Filter::And(
                Box::new(Filter::Compare {
                    field: FieldRef::column("ev", "aggregate_kind"),
                    op: CompareOp::Eq,
                    value: Value::text("thread"),
                }),
                Box::new(Filter::Compare {
                    field: FieldRef::column("ev", "stream_id"),
                    op: CompareOp::Eq,
                    value: Value::Integer(7),
                }),
            )),
            Box::new(Filter::Compare {
                field: FieldRef::column("ev", "stream_version"),
                op: CompareOp::Gt,
                value: Value::Integer(0),
            }),
        );
        let (col, _, _) = extract_cross_index_predicates(&filter, "ev", &idx_store)
            .expect("cross-index predicates");
        assert_eq!(
            col, "stream_id",
            "must select high-selectivity stream_id over low-selectivity aggregate_kind"
        );
    }
}
