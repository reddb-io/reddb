//! Runtime join strategies (cross/nested-loop/hash/graph/indexed/full-scan).
//!
//! Extracted from `join_filter.rs` as part of the join_filter
//! directory refactor (parent re-exports the whole module).
use super::*;

/// Takes the rows of a join, one at a time and in the order of the join.
pub(crate) trait JoinOutput {
    /// About so many rows are coming.
    fn reserve(&mut self, _rows: usize) {}
    /// A bounded sort may already have enough strictly better matches.
    fn can_skip_pair(&self, _left: &UnifiedRecord, _right: &UnifiedRecord) -> bool {
        false
    }
    fn push(&mut self, record: UnifiedRecord) -> RedDBResult<()>;
}

fn push_pair(
    rows: &mut dyn JoinOutput,
    merger: &mut JoinRecordMerger<'_>,
    left: &UnifiedRecord,
    right: &UnifiedRecord,
) -> RedDBResult<()> {
    if rows.can_skip_pair(left, right) {
        return Ok(());
    }
    rows.push(merger.merge(Some(left), Some(right)))
}

impl JoinOutput for Vec<UnifiedRecord> {
    fn reserve(&mut self, rows: usize) {
        Vec::reserve(self, rows);
    }

    fn push(&mut self, record: UnifiedRecord) -> RedDBResult<()> {
        Vec::push(self, record);
        Ok(())
    }
}

/// Emit the Cartesian product of two record sets as a flat Vec of
/// merged records. Shared by every runtime join loop — CROSS JOIN
/// has no predicate, so the loop contents are identical regardless
/// of which dispatcher was chosen (nested / hash / graph / indexed).
fn cross_join_records(
    left_records: &[UnifiedRecord],
    right_records: &[UnifiedRecord],
    left_query: &TableQuery,
    right_alias_or_name: Option<&str>,
    records: &mut dyn JoinOutput,
) -> RedDBResult<()> {
    if !crate::runtime::function_budget::active() {
        records.reserve(left_records.len() * right_records.len());
    }
    for left_record in left_records {
        crate::runtime::function_budget::charge(1)?;
        for right_record in right_records {
            crate::runtime::function_budget::charge(1)?;
            records.push(merge_join_records(
                Some(left_record),
                Some(right_record),
                left_query,
                right_alias_or_name,
            ))?;
        }
    }
    Ok(())
}

pub(crate) fn execute_runtime_nested_loop_join(
    left_query: &TableQuery,
    left_records: &[UnifiedRecord],
    left_table_name: Option<&str>,
    left_table_alias: Option<&str>,
    left_join_field: &FieldRef,
    right_records: &[UnifiedRecord],
    right_table_name: Option<&str>,
    right_table_alias: Option<&str>,
    right_join_field: &FieldRef,
    join_type: JoinType,
    records: &mut dyn JoinOutput,
) -> RedDBResult<()> {
    if matches!(join_type, JoinType::Cross) {
        return cross_join_records(
            left_records,
            right_records,
            left_query,
            right_table_alias.or(right_table_name),
            records,
        );
    }

    // Columns of different types: only the rows that share a key can be equal.
    let target = typed_join_target(
        (
            left_records,
            left_join_field,
            left_table_name,
            left_table_alias,
        ),
        (
            right_records,
            right_join_field,
            right_table_name,
            right_table_alias,
        ),
    )?;
    let key =
        |record: &UnifiedRecord, field: &FieldRef, table: Option<&str>, alias: Option<&str>| {
            resolve_runtime_field(record, field, table, alias)
                .and_then(|value| typed_join_key(&value, target?))
        };
    let mut typed_index: HashMap<RuntimeJoinKey, Vec<usize>> = HashMap::new();
    if target.is_some() {
        for (index, record) in right_records.iter().enumerate() {
            crate::runtime::function_budget::charge(1)?;
            if let Some(key) = key(
                record,
                right_join_field,
                right_table_name,
                right_table_alias,
            ) {
                typed_index.entry(key).or_default().push(index);
            }
        }
    }
    let every_index: Vec<usize> = (0..right_records.len()).collect();

    let mut matched_right = vec![false; right_records.len()];

    for left_record in left_records {
        crate::runtime::function_budget::charge(1)?;
        let mut matched = false;
        let candidates: &[usize] = if target.is_some() {
            key(
                left_record,
                left_join_field,
                left_table_name,
                left_table_alias,
            )
            .and_then(|key| typed_index.get(&key))
            .map(Vec::as_slice)
            .unwrap_or_default()
        } else {
            &every_index
        };
        for &index in candidates {
            crate::runtime::function_budget::charge(1)?;
            let right_record = &right_records[index];
            if join_condition_matches(
                left_record,
                left_table_name,
                left_table_alias,
                left_join_field,
                right_record,
                right_table_name,
                right_table_alias,
                right_join_field,
            ) {
                matched = true;
                matched_right[index] = true;
                records.push(merge_join_records(
                    Some(left_record),
                    Some(right_record),
                    left_query,
                    right_table_alias.or(right_table_name),
                ))?;
            }
        }

        if !matched && matches!(join_type, JoinType::LeftOuter | JoinType::FullOuter) {
            records.push(merge_join_records(
                Some(left_record),
                None,
                left_query,
                right_table_alias.or(right_table_name),
            ))?;
        }
    }

    if matches!(join_type, JoinType::RightOuter | JoinType::FullOuter) {
        for (matched, right_record) in matched_right.into_iter().zip(right_records.iter()) {
            crate::runtime::function_budget::charge(1)?;
            if !matched {
                records.push(merge_join_records(
                    None,
                    Some(right_record),
                    left_query,
                    right_table_alias.or(right_table_name),
                ))?;
            }
        }
    }

    Ok(())
}

/// Sentinel for empty chain in flat linked-list hash join buckets.
const FLAT_CHAIN_END: u32 = u32::MAX;
const RADIX_JOIN_BITS: u32 = 7;
const RADIX_JOIN_PARTITIONS: usize = 1 << RADIX_JOIN_BITS;
const RADIX_JOIN_MIN_SIDE: usize = 8_192;

#[inline]
fn try_value_as_join_i64(value: &Value) -> Option<i64> {
    match value {
        Value::Integer(n) | Value::BigInt(n) => Some(*n),
        Value::UnsignedInteger(u) => i64::try_from(*u).ok(),
        _ => None,
    }
}

#[inline]
fn resolve_direct_or_fallback<'r>(
    direct: &DirectColumn<'_>,
    record: &'r UnifiedRecord,
    field: &FieldRef,
    table_name: Option<&str>,
    table_alias: Option<&str>,
) -> Option<std::borrow::Cow<'r, Value>> {
    if let Some(v) = direct.value(record) {
        if !matches!(v, Value::Secret(_)) {
            return Some(std::borrow::Cow::Borrowed(v));
        }
    }
    resolve_runtime_field(record, field, table_name, table_alias).map(std::borrow::Cow::Owned)
}

/// Hash join — O(n+m) with L1/L2 cache-resident flat linked-list buckets and
/// radix partitioning for large integer joins (Maor Kern cache-locality pattern).
/// Preserves exact `#1339` null/empty/cross-type string-equivalence semantics.
pub(crate) fn execute_runtime_hash_join(
    left_query: &TableQuery,
    left_records: &[UnifiedRecord],
    left_table_name: Option<&str>,
    left_table_alias: Option<&str>,
    left_join_field: &FieldRef,
    right_records: &[UnifiedRecord],
    right_table_name: Option<&str>,
    right_table_alias: Option<&str>,
    right_join_field: &FieldRef,
    join_type: JoinType,
    records: &mut dyn JoinOutput,
) -> RedDBResult<()> {
    if matches!(join_type, JoinType::Cross) {
        return cross_join_records(
            left_records,
            right_records,
            left_query,
            right_table_alias.or(right_table_name),
            records,
        );
    }

    let right_prefix = right_table_alias.or(right_table_name);
    let mut merger = JoinRecordMerger::new(left_query, right_prefix);
    let right_col = DirectColumn::new(right_join_field, right_table_name, right_table_alias);
    let left_col = DirectColumn::new(left_join_field, left_table_name, left_table_alias);
    let hasher = crate::runtime::fast_hash::SeededFastBuildHasher::new();

    // Fast probe: check if right side is pure integer (+ optional NULL/missing)
    // and fits in u32 row indices. This avoids `Value::to_string()` formatting
    // completely on the dominant SQL BIGINT/INT foreign-key join workload.
    let mut right_is_pure_int =
        !right_records.is_empty() && right_records.len() < u32::MAX as usize;
    let mut right_int_entries: Vec<(i64, u32)> = Vec::new();
    let mut right_nulls: Vec<u32> = Vec::new();
    let mut right_missing: Vec<u32> = Vec::new();
    if right_is_pure_int {
        right_int_entries.reserve(right_records.len());
        for (idx, right_record) in right_records.iter().enumerate() {
            crate::runtime::function_budget::charge(1)?;
            match resolve_direct_or_fallback(
                &right_col,
                right_record,
                right_join_field,
                right_table_name,
                right_table_alias,
            ) {
                None => right_missing.push(idx as u32),
                Some(v) => match v.as_ref() {
                    Value::Null => right_nulls.push(idx as u32),
                    other => {
                        if let Some(n) = try_value_as_join_i64(other) {
                            right_int_entries.push((n, idx as u32));
                        } else {
                            right_is_pure_int = false;
                            break;
                        }
                    }
                },
            }
        }
    }

    if right_is_pure_int {
        return execute_int_hash_join(
            left_records,
            right_records,
            &left_col,
            left_join_field,
            left_table_name,
            left_table_alias,
            &right_int_entries,
            &right_nulls,
            &right_missing,
            join_type,
            hasher,
            &mut merger,
            records,
        );
    }

    // General path (text, float, UUID, mixed types): flat linked-list buckets
    // (`heads` + contiguous `next: Vec<u32>`) eliminate per-bucket `Vec<usize>`
    // heap allocations and pointer chasing, while preserving exact `#1339`
    // string-key parity.
    let mut heads: crate::runtime::fast_hash::FastHashMap<String, u32> =
        crate::runtime::fast_hash::FastHashMap::with_capacity_and_hasher(
            right_records.len(),
            hasher,
        );
    let mut next: Vec<u32> = vec![FLAT_CHAIN_END; right_records.len()];
    // Iterate in reverse so head-prepending naturally preserves ascending
    // right-side row order in O(1) without a tail array or per-bucket Vecs.
    for (idx, right_record) in right_records.iter().enumerate().rev() {
        crate::runtime::function_budget::charge(1)?;
        let key = resolve_direct_or_fallback(
            &right_col,
            right_record,
            right_join_field,
            right_table_name,
            right_table_alias,
        )
        .map(|v| v.to_string())
        .unwrap_or_default();
        let idx_u32 = idx as u32;
        if let Some(head) = heads.get_mut(&key) {
            next[idx] = *head;
            *head = idx_u32;
        } else {
            heads.insert(key, idx_u32);
        }
    }

    let need_matched_right = matches!(join_type, JoinType::RightOuter | JoinType::FullOuter);
    let mut matched_right = if need_matched_right {
        vec![false; right_records.len()]
    } else {
        Vec::new()
    };
    records.reserve(left_records.len());

    use std::fmt::Write;
    let mut key = String::new();
    for left_record in left_records {
        crate::runtime::function_budget::charge(1)?;
        key.clear();
        if let Some(value) = resolve_direct_or_fallback(
            &left_col,
            left_record,
            left_join_field,
            left_table_name,
            left_table_alias,
        ) {
            write!(key, "{}", value.as_ref()).expect("String writes are infallible");
        }

        let mut matched = false;
        if let Some(&head) = heads.get(&key) {
            let mut cur = head;
            while cur != FLAT_CHAIN_END {
                crate::runtime::function_budget::charge(1)?;
                let idx = cur as usize;
                matched = true;
                if need_matched_right {
                    matched_right[idx] = true;
                }
                records.push(merger.merge(Some(left_record), Some(&right_records[idx])))?;
                cur = next[idx];
            }
        }

        if !matched && matches!(join_type, JoinType::LeftOuter | JoinType::FullOuter) {
            records.push(merger.merge(Some(left_record), None))?;
        }
    }

    if need_matched_right {
        for (matched, right_record) in matched_right.into_iter().zip(right_records.iter()) {
            crate::runtime::function_budget::charge(1)?;
            if !matched {
                records.push(merger.merge(None, Some(right_record)))?;
            }
        }
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn execute_int_hash_join(
    left_records: &[UnifiedRecord],
    right_records: &[UnifiedRecord],
    left_col: &DirectColumn<'_>,
    left_join_field: &FieldRef,
    left_table_name: Option<&str>,
    left_table_alias: Option<&str>,
    right_int_entries: &[(i64, u32)],
    right_nulls: &[u32],
    right_missing: &[u32],
    join_type: JoinType,
    hasher: crate::runtime::fast_hash::SeededFastBuildHasher,
    merger: &mut JoinRecordMerger<'_>,
    records: &mut dyn JoinOutput,
) -> RedDBResult<()> {
    let need_matched_right = matches!(join_type, JoinType::RightOuter | JoinType::FullOuter);
    let mut matched_right = if need_matched_right {
        vec![false; right_records.len()]
    } else {
        Vec::new()
    };

    let use_radix = right_int_entries.len() >= RADIX_JOIN_MIN_SIDE
        && left_records.len() >= RADIX_JOIN_MIN_SIDE
        && left_records.len() < u32::MAX as usize;

    if use_radix {
        // Maor Kern L1/L2 cache-resident radix-partitioned integer hash join:
        // 1. Scatter right `(key, right_idx)` into 128 contiguous L1-sized buffers.
        // 2. Scatter left `(key, left_idx)` into matching 128 buffers.
        // 3. Build + probe partition-by-partition in ONE reused L1-hot map (~4-16 KiB).
        let avg_cap = (right_int_entries.len() / RADIX_JOIN_PARTITIONS).max(16);
        let mut right_parts: Vec<Vec<(i64, u32)>> = (0..RADIX_JOIN_PARTITIONS)
            .map(|_| Vec::with_capacity(avg_cap))
            .collect();
        for &(k, r_idx) in right_int_entries {
            let p = (hasher.hash_i64(k) >> (64 - RADIX_JOIN_BITS)) as usize;
            right_parts[p].push((k, r_idx));
        }

        let left_cap = (left_records.len() / RADIX_JOIN_PARTITIONS).max(16);
        let mut left_parts: Vec<Vec<(i64, u32)>> = (0..RADIX_JOIN_PARTITIONS)
            .map(|_| Vec::with_capacity(left_cap))
            .collect();
        let mut special_pairs: Vec<(u32, u32)> = Vec::new();
        let mut left_matched = if matches!(join_type, JoinType::LeftOuter | JoinType::FullOuter) {
            vec![false; left_records.len()]
        } else {
            Vec::new()
        };

        for (l_idx, left_record) in left_records.iter().enumerate() {
            crate::runtime::function_budget::charge(1)?;
            let l_u32 = l_idx as u32;
            match resolve_direct_or_fallback(
                left_col,
                left_record,
                left_join_field,
                left_table_name,
                left_table_alias,
            ) {
                None => {
                    for &r_idx in right_missing {
                        special_pairs.push((l_u32, r_idx));
                    }
                }
                Some(v) => match v.as_ref() {
                    Value::Null => {
                        for &r_idx in right_nulls {
                            special_pairs.push((l_u32, r_idx));
                        }
                    }
                    Value::Text(s) => {
                        if s.is_empty() {
                            for &r_idx in right_missing {
                                special_pairs.push((l_u32, r_idx));
                            }
                        } else if s.as_ref() == "NULL" {
                            for &r_idx in right_nulls {
                                special_pairs.push((l_u32, r_idx));
                            }
                        } else if let Ok(n) = s.parse::<i64>() {
                            let p = (hasher.hash_i64(n) >> (64 - RADIX_JOIN_BITS)) as usize;
                            left_parts[p].push((n, l_u32));
                        }
                    }
                    other => {
                        if let Some(n) = try_value_as_join_i64(other) {
                            let p = (hasher.hash_i64(n) >> (64 - RADIX_JOIN_BITS)) as usize;
                            left_parts[p].push((n, l_u32));
                        } else if let Ok(n) = other.to_string().parse::<i64>() {
                            let p = (hasher.hash_i64(n) >> (64 - RADIX_JOIN_BITS)) as usize;
                            left_parts[p].push((n, l_u32));
                        }
                    }
                },
            }
        }

        let mut pairs: Vec<(u32, u32)> = Vec::with_capacity(left_records.len());
        pairs.extend_from_slice(&special_pairs);

        // Single reused L1-resident hash table + flat chain across all 128 partitions!
        let mut heads: crate::runtime::fast_hash::FastHashMap<i64, u32> =
            crate::runtime::fast_hash::FastHashMap::with_capacity_and_hasher(avg_cap * 2, hasher);
        let mut next: Vec<u32> = Vec::with_capacity(avg_cap * 2);

        for p in 0..RADIX_JOIN_PARTITIONS {
            let r_part = &right_parts[p];
            let l_part = &left_parts[p];
            if r_part.is_empty() || l_part.is_empty() {
                continue;
            }
            heads.clear();
            next.clear();
            next.resize(r_part.len(), FLAT_CHAIN_END);
            // Reverse iterate so prepending preserves ascending original right_idx order.
            for (local_pos, &(k, _)) in r_part.iter().enumerate().rev() {
                let pos_u32 = local_pos as u32;
                if let Some(head) = heads.get_mut(&k) {
                    next[local_pos] = *head;
                    *head = pos_u32;
                } else {
                    heads.insert(k, pos_u32);
                }
            }
            for &(k, l_idx) in l_part {
                if let Some(&head) = heads.get(&k) {
                    let mut cur = head;
                    while cur != FLAT_CHAIN_END {
                        crate::runtime::function_budget::charge(1)?;
                        let local_pos = cur as usize;
                        pairs.push((l_idx, r_part[local_pos].1));
                        cur = next[local_pos];
                    }
                }
            }
        }

        // Preserve exact left-row, then right-row emission order (0.3ms on 25k pairs).
        pairs.sort_unstable();

        let track_left = !left_matched.is_empty();
        records.reserve(pairs.len());
        if track_left {
            for &(l_idx, r_idx) in &pairs {
                left_matched[l_idx as usize] = true;
                if need_matched_right {
                    matched_right[r_idx as usize] = true;
                }
            }
            let mut pair_cursor = 0usize;
            for (l_idx, left_record) in left_records.iter().enumerate() {
                let l_u32 = l_idx as u32;
                let mut emitted = false;
                while pair_cursor < pairs.len() && pairs[pair_cursor].0 == l_u32 {
                    let r_idx = pairs[pair_cursor].1 as usize;
                    records.push(merger.merge(Some(left_record), Some(&right_records[r_idx])))?;
                    emitted = true;
                    pair_cursor += 1;
                }
                if !emitted {
                    records.push(merger.merge(Some(left_record), None))?;
                }
            }
        } else {
            for &(l_idx, r_idx) in &pairs {
                if need_matched_right {
                    matched_right[r_idx as usize] = true;
                }
                push_pair(
                    records,
                    merger,
                    &left_records[l_idx as usize],
                    &right_records[r_idx as usize],
                )?;
            }
        }

        if need_matched_right {
            for (matched, right_record) in matched_right.into_iter().zip(right_records.iter()) {
                crate::runtime::function_budget::charge(1)?;
                if !matched {
                    records.push(merger.merge(None, Some(right_record)))?;
                }
            }
        }
        return Ok(());
    }

    // Small/medium pure-integer path: flat FastHashMap<i64, u32> + contiguous next array.
    let mut heads: crate::runtime::fast_hash::FastHashMap<i64, u32> =
        crate::runtime::fast_hash::FastHashMap::with_capacity_and_hasher(
            right_int_entries.len(),
            hasher,
        );
    let mut next: Vec<u32> = vec![FLAT_CHAIN_END; right_int_entries.len()];
    for (pos, &(k, _)) in right_int_entries.iter().enumerate().rev() {
        let pos_u32 = pos as u32;
        if let Some(head) = heads.get_mut(&k) {
            next[pos] = *head;
            *head = pos_u32;
        } else {
            heads.insert(k, pos_u32);
        }
    }

    records.reserve(left_records.len());
    for left_record in left_records {
        crate::runtime::function_budget::charge(1)?;
        let mut matched = false;
        let emit_slice = |slice: &[u32],
                          matched: &mut bool,
                          matched_right: &mut [bool],
                          records: &mut dyn JoinOutput,
                          merger: &mut JoinRecordMerger<'_>|
         -> RedDBResult<()> {
            for &r_idx in slice {
                crate::runtime::function_budget::charge(1)?;
                let idx = r_idx as usize;
                *matched = true;
                if need_matched_right {
                    matched_right[idx] = true;
                }
                push_pair(records, merger, left_record, &right_records[idx])?;
            }
            Ok(())
        };

        let mut int_probe: Option<i64> = None;
        match resolve_direct_or_fallback(
            left_col,
            left_record,
            left_join_field,
            left_table_name,
            left_table_alias,
        ) {
            None => emit_slice(
                right_missing,
                &mut matched,
                &mut matched_right,
                records,
                merger,
            )?,
            Some(v) => match v.as_ref() {
                Value::Null => emit_slice(
                    right_nulls,
                    &mut matched,
                    &mut matched_right,
                    records,
                    merger,
                )?,
                Value::Text(s) => {
                    if s.is_empty() {
                        emit_slice(
                            right_missing,
                            &mut matched,
                            &mut matched_right,
                            records,
                            merger,
                        )?;
                    } else if s.as_ref() == "NULL" {
                        emit_slice(
                            right_nulls,
                            &mut matched,
                            &mut matched_right,
                            records,
                            merger,
                        )?;
                    } else if let Ok(n) = s.parse::<i64>() {
                        int_probe = Some(n);
                    }
                }
                other => {
                    if let Some(n) = try_value_as_join_i64(other) {
                        int_probe = Some(n);
                    } else if let Ok(n) = other.to_string().parse::<i64>() {
                        int_probe = Some(n);
                    }
                }
            },
        }

        if let Some(n) = int_probe {
            if let Some(&head) = heads.get(&n) {
                let mut cur = head;
                while cur != FLAT_CHAIN_END {
                    crate::runtime::function_budget::charge(1)?;
                    let pos = cur as usize;
                    let idx = right_int_entries[pos].1 as usize;
                    matched = true;
                    if need_matched_right {
                        matched_right[idx] = true;
                    }
                    records.push(merger.merge(Some(left_record), Some(&right_records[idx])))?;
                    cur = next[pos];
                }
            }
        }

        if !matched && matches!(join_type, JoinType::LeftOuter | JoinType::FullOuter) {
            records.push(merger.merge(Some(left_record), None))?;
        }
    }

    if need_matched_right {
        for (matched, right_record) in matched_right.into_iter().zip(right_records.iter()) {
            crate::runtime::function_budget::charge(1)?;
            if !matched {
                records.push(merger.merge(None, Some(right_record)))?;
            }
        }
    }

    Ok(())
}

pub(crate) fn execute_runtime_graph_lookup_join(
    left_query: &TableQuery,
    left_records: &[UnifiedRecord],
    left_table_name: Option<&str>,
    left_table_alias: Option<&str>,
    left_join_field: &FieldRef,
    right_records: &[UnifiedRecord],
    right_table_name: Option<&str>,
    right_table_alias: Option<&str>,
    right_join_field: &FieldRef,
    join_type: JoinType,
    records: &mut dyn JoinOutput,
) -> RedDBResult<()> {
    if matches!(join_type, JoinType::Cross) {
        return cross_join_records(
            left_records,
            right_records,
            left_query,
            right_table_alias.or(right_table_name),
            records,
        );
    }
    let mut right_index: HashMap<RuntimeJoinKey, Vec<usize>> =
        HashMap::with_capacity(right_records.len());
    for (index, right_record) in right_records.iter().enumerate() {
        crate::runtime::function_budget::charge(1)?;
        let keys = runtime_graph_join_record_keys(
            right_record,
            right_join_field,
            right_table_name,
            right_table_alias,
        );
        for key in keys {
            crate::runtime::function_budget::charge(1)?;
            right_index.entry(key).or_default().push(index);
        }
    }

    let mut matched_right = vec![false; right_records.len()];

    for left_record in left_records {
        crate::runtime::function_budget::charge(1)?;
        let candidate_indexes = runtime_graph_join_probe_indexes(
            left_record,
            left_join_field,
            left_table_name,
            left_table_alias,
            &right_index,
        );
        let mut matched = false;

        for index in candidate_indexes {
            crate::runtime::function_budget::charge(1)?;
            let right_record = &right_records[index];
            if join_condition_matches(
                left_record,
                left_table_name,
                left_table_alias,
                left_join_field,
                right_record,
                right_table_name,
                right_table_alias,
                right_join_field,
            ) {
                matched = true;
                matched_right[index] = true;
                records.push(merge_join_records(
                    Some(left_record),
                    Some(right_record),
                    left_query,
                    right_table_alias.or(right_table_name),
                ))?;
            }
        }

        if !matched && matches!(join_type, JoinType::LeftOuter | JoinType::FullOuter) {
            records.push(merge_join_records(
                Some(left_record),
                None,
                left_query,
                right_table_alias.or(right_table_name),
            ))?;
        }
    }

    if matches!(join_type, JoinType::RightOuter | JoinType::FullOuter) {
        for (matched, right_record) in matched_right.into_iter().zip(right_records.iter()) {
            crate::runtime::function_budget::charge(1)?;
            if !matched {
                records.push(merge_join_records(
                    None,
                    Some(right_record),
                    left_query,
                    right_table_alias.or(right_table_name),
                ))?;
            }
        }
    }

    Ok(())
}

pub(crate) fn execute_runtime_indexed_join(
    left_query: &TableQuery,
    left_records: &[UnifiedRecord],
    left_table_name: Option<&str>,
    left_table_alias: Option<&str>,
    left_join_field: &FieldRef,
    right_records: &[UnifiedRecord],
    right_table_name: Option<&str>,
    right_table_alias: Option<&str>,
    right_join_field: &FieldRef,
    join_type: JoinType,
    records: &mut dyn JoinOutput,
) -> RedDBResult<()> {
    if matches!(join_type, JoinType::Cross) {
        return cross_join_records(
            left_records,
            right_records,
            left_query,
            right_table_alias.or(right_table_name),
            records,
        );
    }
    let right_column = DirectColumn::new(right_join_field, right_table_name, right_table_alias);
    let left_column = DirectColumn::new(left_join_field, left_table_name, left_table_alias);

    // Fast path for pure integer/bigint equijoins (the dominant SQL FK/PK join):
    // uses flat linked-list buckets (`FastHashMap<i64, u32>` + `next: Vec<u32>`)
    // and direct column reads without per-row `format!()` allocations, per-key
    // `Vec<usize>` allocations, or redundant `join_condition_matches` re-checks.
    // Preserves exact SQL NULL non-matching and mixed-type fallback semantics.
    let mut right_pure_int = !right_records.is_empty() && right_records.len() < u32::MAX as usize;
    let mut right_int_keys: Vec<(i64, u32)> = Vec::new();
    if right_pure_int {
        right_int_keys.reserve(right_records.len());
        for (position, record) in right_records.iter().enumerate() {
            crate::runtime::function_budget::charge(1)?;
            match right_column.value(record) {
                Some(Value::Null) => {}
                Some(v) if !matches!(v, Value::Secret(_)) => {
                    if let Some(n) = try_value_as_join_i64(v) {
                        right_int_keys.push((n, position as u32));
                    } else {
                        right_pure_int = false;
                        break;
                    }
                }
                _ => {
                    right_pure_int = false;
                    break;
                }
            }
        }
    }

    if right_pure_int {
        let hasher = crate::runtime::fast_hash::SeededFastBuildHasher::new();
        let mut heads: crate::runtime::fast_hash::FastHashMap<i64, u32> =
            crate::runtime::fast_hash::FastHashMap::with_capacity_and_hasher(
                right_int_keys.len(),
                hasher,
            );
        let mut next: Vec<u32> = vec![FLAT_CHAIN_END; right_int_keys.len()];
        for (pos, &(k, _)) in right_int_keys.iter().enumerate().rev() {
            let pos_u32 = pos as u32;
            if let Some(head) = heads.get_mut(&k) {
                next[pos] = *head;
                *head = pos_u32;
            } else {
                heads.insert(k, pos_u32);
            }
        }

        let need_matched_right = matches!(join_type, JoinType::RightOuter | JoinType::FullOuter);
        let mut matched_right = if need_matched_right {
            vec![false; right_records.len()]
        } else {
            Vec::new()
        };
        let mut merger = JoinRecordMerger::new(left_query, right_table_alias.or(right_table_name));
        records.reserve(left_records.len());

        for left_record in left_records {
            crate::runtime::function_budget::charge(1)?;
            let mut matched = false;
            match left_column.value(left_record) {
                Some(Value::Null) => {}
                Some(v) if !matches!(v, Value::Secret(_)) => {
                    if let Some(n) = try_value_as_join_i64(v) {
                        if let Some(&head) = heads.get(&n) {
                            let mut cur = head;
                            while cur != FLAT_CHAIN_END {
                                crate::runtime::function_budget::charge(1)?;
                                let pos = cur as usize;
                                let idx = right_int_keys[pos].1 as usize;
                                matched = true;
                                if need_matched_right {
                                    matched_right[idx] = true;
                                }
                                push_pair(records, &mut merger, left_record, &right_records[idx])?;
                                cur = next[pos];
                            }
                        }
                    } else if let Some(RuntimeJoinKey::Number(bits)) = runtime_join_lookup_key(v) {
                        let f = f64::from_bits(bits);
                        if f.is_finite()
                            && f.fract() == 0.0
                            && f >= i64::MIN as f64
                            && f < 9_223_372_036_854_775_808.0
                        {
                            let n = f as i64;
                            if let Some(&head) = heads.get(&n) {
                                let mut cur = head;
                                while cur != FLAT_CHAIN_END {
                                    crate::runtime::function_budget::charge(1)?;
                                    let pos = cur as usize;
                                    let idx = right_int_keys[pos].1 as usize;
                                    let right_record = &right_records[idx];
                                    if join_condition_matches(
                                        left_record,
                                        left_table_name,
                                        left_table_alias,
                                        left_join_field,
                                        right_record,
                                        right_table_name,
                                        right_table_alias,
                                        right_join_field,
                                    ) {
                                        matched = true;
                                        if need_matched_right {
                                            matched_right[idx] = true;
                                        }
                                        records.push(
                                            merger.merge(Some(left_record), Some(right_record)),
                                        )?;
                                    }
                                    cur = next[pos];
                                }
                            }
                        }
                    }
                }
                _ => {
                    if let Some(left_val) = resolve_runtime_field(
                        left_record,
                        left_join_field,
                        left_table_name,
                        left_table_alias,
                    ) {
                        if let Some(n) = try_value_as_join_i64(&left_val) {
                            if let Some(&head) = heads.get(&n) {
                                let mut cur = head;
                                while cur != FLAT_CHAIN_END {
                                    crate::runtime::function_budget::charge(1)?;
                                    let pos = cur as usize;
                                    let idx = right_int_keys[pos].1 as usize;
                                    let right_record = &right_records[idx];
                                    if join_condition_matches(
                                        left_record,
                                        left_table_name,
                                        left_table_alias,
                                        left_join_field,
                                        right_record,
                                        right_table_name,
                                        right_table_alias,
                                        right_join_field,
                                    ) {
                                        matched = true;
                                        if need_matched_right {
                                            matched_right[idx] = true;
                                        }
                                        records.push(
                                            merger.merge(Some(left_record), Some(right_record)),
                                        )?;
                                    }
                                    cur = next[pos];
                                }
                            }
                        } else if !left_val.is_null() {
                            for (idx, right_record) in right_records.iter().enumerate() {
                                crate::runtime::function_budget::charge(1)?;
                                if join_condition_matches(
                                    left_record,
                                    left_table_name,
                                    left_table_alias,
                                    left_join_field,
                                    right_record,
                                    right_table_name,
                                    right_table_alias,
                                    right_join_field,
                                ) {
                                    matched = true;
                                    if need_matched_right {
                                        matched_right[idx] = true;
                                    }
                                    records.push(
                                        merger.merge(Some(left_record), Some(right_record)),
                                    )?;
                                }
                            }
                        }
                    }
                }
            }

            if !matched && matches!(join_type, JoinType::LeftOuter | JoinType::FullOuter) {
                records.push(merger.merge(Some(left_record), None))?;
            }
        }

        if need_matched_right {
            for (matched, right_record) in matched_right.into_iter().zip(right_records.iter()) {
                crate::runtime::function_budget::charge(1)?;
                if !matched {
                    records.push(merger.merge(None, Some(right_record)))?;
                }
            }
        }

        return Ok(());
    }

    let mut index = match right_records.first().and_then(|r| right_column.value(r)) {
        Some(Value::RowRef(..)) => {
            IndexedBuckets::RowRefs(HashMap::with_capacity(right_records.len()))
        }
        Some(Value::VectorRef(..) | Value::DocRef(..)) => {
            IndexedBuckets::References(HashMap::with_capacity(right_records.len()))
        }
        _ => IndexedBuckets::General(HashMap::with_capacity(right_records.len())),
    };
    for (position, record) in right_records.iter().enumerate() {
        crate::runtime::function_budget::charge(1)?;
        match &mut index {
            IndexedBuckets::RowRefs(refs)
                if let Some(Value::RowRef(name, id)) = right_column.value(record) =>
            {
                refs.entry((name.as_ref(), *id)).or_default().push(position);
                continue;
            }
            IndexedBuckets::References(refs)
                if let Some(key) = right_column.reference_key(record) =>
            {
                refs.entry(key).or_default().push(position);
                continue;
            }
            _ => {}
        }
        let buckets = index.general();
        if let Some(key) = resolve_runtime_field(
            record,
            right_join_field,
            right_table_name,
            right_table_alias,
        )
        .as_ref()
        .and_then(runtime_join_lookup_key)
        {
            buckets.entry(key).or_default().push(position);
        }
    }

    let need_matched_right = matches!(join_type, JoinType::RightOuter | JoinType::FullOuter);
    let mut matched_right = if need_matched_right {
        vec![false; right_records.len()]
    } else {
        Vec::new()
    };
    let mut merger = JoinRecordMerger::new(left_query, right_table_alias.or(right_table_name));
    records.reserve(left_records.len());

    for left_record in left_records {
        crate::runtime::function_budget::charge(1)?;
        let candidates = match &index {
            IndexedBuckets::RowRefs(refs)
                if let Some(Value::RowRef(name, id)) = left_column.value(left_record) =>
            {
                refs.get(&(name.as_ref(), *id))
            }
            IndexedBuckets::References(refs)
                if let Some(key) = left_column.reference_key(left_record) =>
            {
                refs.get(&key)
            }
            _ => {
                let buckets = index.general();
                resolve_runtime_field(
                    left_record,
                    left_join_field,
                    left_table_name,
                    left_table_alias,
                )
                .as_ref()
                .and_then(runtime_join_lookup_key)
                .and_then(|key| buckets.get(&key))
            }
        };
        let candidate_indexes = candidates.map(Vec::as_slice).unwrap_or_default();
        let mut matched = false;

        for &index in candidate_indexes {
            crate::runtime::function_budget::charge(1)?;
            let right_record = &right_records[index];
            if join_condition_matches(
                left_record,
                left_table_name,
                left_table_alias,
                left_join_field,
                right_record,
                right_table_name,
                right_table_alias,
                right_join_field,
            ) {
                matched = true;
                if need_matched_right {
                    matched_right[index] = true;
                }
                records.push(merger.merge(Some(left_record), Some(right_record)))?;
            }
        }

        if !matched && matches!(join_type, JoinType::LeftOuter | JoinType::FullOuter) {
            records.push(merger.merge(Some(left_record), None))?;
        }
    }

    if need_matched_right {
        for (matched, right_record) in matched_right.into_iter().zip(right_records.iter()) {
            crate::runtime::function_budget::charge(1)?;
            if !matched {
                records.push(merger.merge(None, Some(right_record)))?;
            }
        }
    }

    Ok(())
}

/// Direct column hits follow the same qualified-before-bare precedence as field resolution.
struct DirectColumn<'a> {
    qualified: Option<String>,
    bare: Option<&'a str>,
}

impl<'a> DirectColumn<'a> {
    fn new(field: &'a FieldRef, name: Option<&str>, alias: Option<&str>) -> Self {
        let FieldRef::TableColumn { table, column } = field else {
            return Self {
                qualified: None,
                bare: None,
            };
        };
        let use_bare = table.is_empty()
            || (name.is_none() && alias.is_none())
            || reddb_engine::query::runtime::field_resolution::runtime_table_context_matches(
                table, name, alias,
            );
        Self {
            qualified: (!table.is_empty()).then(|| format!("{table}.{column}")),
            bare: use_bare.then_some(column),
        }
    }

    fn value<'r>(&self, record: &'r UnifiedRecord) -> Option<&'r Value> {
        self.qualified
            .as_deref()
            .and_then(|key| record.get(key))
            .or_else(|| self.bare.and_then(|key| record.get(key)))
    }

    fn reference_key<'r>(&self, record: &'r UnifiedRecord) -> Option<ReferenceKey<'r>> {
        match self.value(record)? {
            Value::RowRef(name, id) | Value::VectorRef(name, id) => {
                Some(ReferenceKey::RowOrVector(name, *id))
            }
            Value::DocRef(name, id) => Some(ReferenceKey::Document(name, *id)),
            _ => None,
        }
    }
}

// ROWREF and VECTORREF share the general index's `name:id` spelling; DOCREF uses `name#id`.
#[derive(Eq, Hash, PartialEq)]
enum ReferenceKey<'r> {
    RowOrVector(&'r str, u64),
    Document(&'r str, u64),
}

enum IndexedBuckets<'r> {
    // A ROWREF-only join can hash the original tuple without a namespace tag.
    RowRefs(HashMap<(&'r str, u64), Vec<usize>>),
    References(HashMap<ReferenceKey<'r>, Vec<usize>>),
    General(HashMap<RuntimeJoinKey, Vec<usize>>),
}

impl IndexedBuckets<'_> {
    /// Switch once on a mixed or unresolved operand. Keep duplicate positions in
    /// insertion order and preserve the original textual candidate namespace.
    fn general(&mut self) -> &mut HashMap<RuntimeJoinKey, Vec<usize>> {
        if let Self::RowRefs(refs) = self {
            *self = Self::General(
                refs.drain()
                    .map(|((name, id), positions)| {
                        (RuntimeJoinKey::Text(format!("{name}:{id}")), positions)
                    })
                    .collect(),
            );
        } else if let Self::References(refs) = self {
            *self = Self::General(
                refs.drain()
                    .map(|(key, positions)| {
                        let text = match key {
                            ReferenceKey::RowOrVector(name, id) => format!("{name}:{id}"),
                            ReferenceKey::Document(name, id) => format!("{name}#{id}"),
                        };
                        (RuntimeJoinKey::Text(text), positions)
                    })
                    .collect(),
            );
        }
        let Self::General(buckets) = self else {
            unreachable!()
        };
        buckets
    }
}

/// Typed internal join key. Replaces the formatted, prefix-namespaced
/// string keys (`"n:…"` / `"b:…"` / `"t:…"` / `"id:…"`) that the indexed
/// and graph-lookup join paths used to build and probe their hash indexes.
///
/// Each variant is its own namespace, so the old prefix-collision behaviour
/// is preserved without per-row string formatting: a numeric key never
/// collides with a textual one, and a value key never collides with an
/// identity key. Numeric keys hash on the `f64` bit pattern — distinct
/// finite/infinite floats have distinct bit patterns, so this reproduces
/// the old `format!("n:{number}")` equality for every value that can
/// actually appear as a join key.
///
/// `Text` and `Identity` carry user-controlled strings, so this type is
/// only ever indexed with the default `std` `HashMap` hasher (SipHash);
/// no weak hasher is applied to user-controlled keys.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub(crate) enum RuntimeJoinKey {
    /// Numeric key class — was `"n:{number}"`.
    Number(u64),
    /// Boolean key class — was `"b:{boolean}"`.
    Boolean(bool),
    /// Textual key class — was `"t:{text}"`.
    Text(String),
    /// Identity / reference key class — was `"id:{identity}"`.
    Identity(String),
}

pub(crate) fn runtime_join_lookup_key(value: &Value) -> Option<RuntimeJoinKey> {
    if let Some(number) = runtime_value_number(value) {
        return Some(RuntimeJoinKey::Number(number.to_bits()));
    }
    if let Value::Boolean(boolean) = value {
        return Some(RuntimeJoinKey::Boolean(*boolean));
    }
    runtime_value_text(value).map(RuntimeJoinKey::Text)
}

pub(crate) fn runtime_join_lookup_keys(value: &Value) -> Vec<RuntimeJoinKey> {
    let mut keys = Vec::new();
    if let Some(key) = runtime_join_lookup_key(value) {
        keys.push(key);
    }
    if let Some(identity) = runtime_join_identity_key(value) {
        keys.push(RuntimeJoinKey::Identity(identity));
    }
    keys.sort();
    keys.dedup();
    keys
}

pub(crate) fn runtime_join_identity_key(value: &Value) -> Option<String> {
    if let Some(number) = runtime_value_number(value) {
        return Some(number.to_string());
    }
    let text = runtime_value_text(value)?;
    if let Some((_, suffix)) = text.rsplit_once(':') {
        return Some(suffix.to_string());
    }
    Some(text)
}

pub(crate) fn runtime_graph_join_record_keys(
    record: &UnifiedRecord,
    right_join_field: &FieldRef,
    right_table_name: Option<&str>,
    right_table_alias: Option<&str>,
) -> Vec<RuntimeJoinKey> {
    let mut keys = Vec::new();

    if let Some(value) = resolve_runtime_field(
        record,
        right_join_field,
        right_table_name,
        right_table_alias,
    ) {
        keys.extend(runtime_join_lookup_keys(&value));
    }

    for hint in ["_source_node", "_source_edge", "_linked_identity"] {
        if let Some(value) = record.get(hint) {
            keys.extend(runtime_join_lookup_keys(value));
        }
    }

    for node in record.nodes.values() {
        keys.extend(runtime_join_lookup_keys(&Value::NodeRef(node.id.clone())));
    }

    for edge in record.edges.values() {
        keys.extend(runtime_join_lookup_keys(&Value::NodeRef(edge.from.clone())));
        keys.extend(runtime_join_lookup_keys(&Value::NodeRef(edge.to.clone())));
    }

    keys.sort();
    keys.dedup();
    keys
}

pub(crate) fn runtime_graph_join_probe_indexes(
    left_record: &UnifiedRecord,
    left_join_field: &FieldRef,
    left_table_name: Option<&str>,
    left_table_alias: Option<&str>,
    right_index: &HashMap<RuntimeJoinKey, Vec<usize>>,
) -> Vec<usize> {
    let mut candidates = BTreeSet::new();
    if let Some(value) = resolve_runtime_field(
        left_record,
        left_join_field,
        left_table_name,
        left_table_alias,
    ) {
        for key in runtime_join_lookup_keys(&value) {
            if let Some(indexes) = right_index.get(&key) {
                candidates.extend(indexes.iter().copied());
            }
        }
    }
    for hint in ["_source_node", "_source_edge", "_linked_identity"] {
        if let Some(value) = left_record.get(hint) {
            for key in runtime_join_lookup_keys(value) {
                if let Some(indexes) = right_index.get(&key) {
                    candidates.extend(indexes.iter().copied());
                }
            }
        }
    }
    candidates.into_iter().collect()
}

/// Hash-join key for expression equi-joins (`lhs_expr = rhs_expr`).
///
/// Back-of-the-envelope data-plane sketch:
/// Evaluating `lhs_expr` once per left row (N) and `rhs_expr` once per right
/// row (M) with flat linked-list hash buckets gives O(N + M) key evaluations
/// plus O(matches) merges (~5-15 ms on 2,000 x 2,000 rows) instead of O(N x M)
/// nested-loop re-evaluation (4,000,000 expression evaluations, stalling for
/// minutes when `rhs_expr` parses JSON).
///
/// Each variant normalizes a cross-type equality family (`Integer`/`BigInt`/
/// `UnsignedInteger`/whole `Float`/`Timestamp`/`Duration`) so equal values
/// always land in the same bucket. Every bucket hit is still verified with
/// `compare_runtime_values(..., CompareOp::Eq)` so collisions never emit false
/// positives.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
enum ExprJoinHashKey {
    Int(i128),
    Float(u64),
    Bool(bool),
    Text(std::sync::Arc<str>),
    TimestampMs(i64),
    Date(i32),
    Time(u32),
    RowOrVectorRef(std::sync::Arc<str>, u64),
    DocRef(std::sync::Arc<str>, u64),
}

enum ExprJoinKeyOutcome {
    /// SQL NULL (or NaN) — never matches any row in an equi-join.
    Null,
    /// Hashable key with exact equality-class bucket parity.
    Key(ExprJoinHashKey),
    /// Value relies on cross-type coercion (e.g. UUID/Decimal/Enum/Secret);
    /// decline before emitting any rows so the caller falls back cleanly.
    Unsupported,
}

fn classify_expr_join_key(value: &Value) -> ExprJoinKeyOutcome {
    match value {
        Value::Null => ExprJoinKeyOutcome::Null,
        Value::Integer(n) | Value::BigInt(n) => {
            ExprJoinKeyOutcome::Key(ExprJoinHashKey::Int(i128::from(*n)))
        }
        Value::UnsignedInteger(n) => ExprJoinKeyOutcome::Key(ExprJoinHashKey::Int(i128::from(*n))),
        Value::Timestamp(n) | Value::Duration(n) => {
            ExprJoinKeyOutcome::Key(ExprJoinHashKey::Int(i128::from(*n)))
        }
        Value::Float(f) => {
            if f.is_nan() {
                ExprJoinKeyOutcome::Null
            } else if f.is_finite()
                && f.fract() == 0.0
                && *f >= i64::MIN as f64
                && *f < 9_223_372_036_854_775_808.0
            {
                ExprJoinKeyOutcome::Key(ExprJoinHashKey::Int(i128::from(*f as i64)))
            } else if f.is_finite()
                && f.fract() == 0.0
                && *f >= 0.0
                && *f < 18_446_744_073_709_551_616.0
            {
                ExprJoinKeyOutcome::Key(ExprJoinHashKey::Int(i128::from(*f as u64)))
            } else {
                let normalized = if *f == 0.0 { 0.0_f64 } else { *f };
                ExprJoinKeyOutcome::Key(ExprJoinHashKey::Float(normalized.to_bits()))
            }
        }
        Value::Boolean(b) => ExprJoinKeyOutcome::Key(ExprJoinHashKey::Bool(*b)),
        Value::Text(text) => {
            ExprJoinKeyOutcome::Key(ExprJoinHashKey::Text(std::sync::Arc::clone(text)))
        }
        Value::TimestampMs(ms) => ExprJoinKeyOutcome::Key(ExprJoinHashKey::TimestampMs(*ms)),
        Value::Date(days) => ExprJoinKeyOutcome::Key(ExprJoinHashKey::Date(*days)),
        Value::Time(ms) => ExprJoinKeyOutcome::Key(ExprJoinHashKey::Time(*ms)),
        Value::RowRef(table, id) | Value::VectorRef(table, id) => ExprJoinKeyOutcome::Key(
            ExprJoinHashKey::RowOrVectorRef(std::sync::Arc::clone(table), *id),
        ),
        Value::DocRef(table, id) => {
            ExprJoinKeyOutcome::Key(ExprJoinHashKey::DocRef(std::sync::Arc::clone(table), *id))
        }
        _ => ExprJoinKeyOutcome::Unsupported,
    }
}

/// Expression equi-join executed as an O(N + M) hash join.
///
/// Evaluates `eval_right_key` once per right row and `eval_left_key` once per
/// left row, respecting memory-admission budgets and SQL `NULL != NULL`
/// non-matching semantics. Returns `Ok(true)` when executed, or `Ok(false)`
/// (with zero rows emitted to `records`) if memory admission declines or an
/// exotic cross-type coercion value requires the general nested-loop path.
#[allow(clippy::too_many_arguments)]
pub(crate) fn execute_runtime_expr_hash_join<EL, ER, AM>(
    runtime: &RedDBRuntime,
    left_query: &TableQuery,
    left_records: &[UnifiedRecord],
    right_records: &[UnifiedRecord],
    right_alias_or_name: Option<&str>,
    join_type: JoinType,
    mut eval_left_key: EL,
    mut eval_right_key: ER,
    mut accept_merged: AM,
    records: &mut dyn JoinOutput,
) -> RedDBResult<bool>
where
    EL: FnMut(&UnifiedRecord) -> RedDBResult<Option<Value>>,
    ER: FnMut(&UnifiedRecord) -> RedDBResult<Option<Value>>,
    AM: FnMut(&UnifiedRecord) -> RedDBResult<bool>,
{
    assert!(
        matches!(
            join_type,
            JoinType::Inner | JoinType::LeftOuter | JoinType::RightOuter | JoinType::FullOuter
        ),
        "invariant: expression hash join requires an equi-join type"
    );

    if left_records.is_empty() || right_records.is_empty() {
        let mut merger = JoinRecordMerger::new(left_query, right_alias_or_name);
        if matches!(join_type, JoinType::LeftOuter | JoinType::FullOuter) {
            for left_record in left_records {
                crate::runtime::function_budget::charge(1)?;
                records.push(merger.merge(Some(left_record), None))?;
            }
        }
        if matches!(join_type, JoinType::RightOuter | JoinType::FullOuter) {
            for right_record in right_records {
                crate::runtime::function_budget::charge(1)?;
                records.push(merger.merge(None, Some(right_record)))?;
            }
        }
        return Ok(true);
    }

    if right_records.len() >= u32::MAX as usize {
        return Ok(false);
    }

    // Reserve hash-table + evaluated-key workspace against the query buffer
    // admission ledger before allocating.
    let key_slot_bytes = std::mem::size_of::<Option<(ExprJoinHashKey, Value)>>();
    let estimated_bytes = right_records
        .len()
        .saturating_mul(key_slot_bytes.saturating_add(std::mem::size_of::<u32>() + 32))
        .saturating_add(left_records.len().saturating_mul(key_slot_bytes))
        .max(64);
    let Some(_reservation) = runtime.try_reserve_query_buffer(estimated_bytes) else {
        return Ok(false);
    };

    // Pre-evaluate both sides before emitting a single row so an unsupported
    // value type on either side can fall back cleanly without duplicate output.
    let mut right_keys: Vec<Option<(ExprJoinHashKey, Value)>> =
        Vec::with_capacity(right_records.len());
    for right_record in right_records {
        crate::runtime::function_budget::charge(1)?;
        match eval_right_key(right_record)? {
            None => right_keys.push(None),
            Some(value) => match classify_expr_join_key(&value) {
                ExprJoinKeyOutcome::Null => right_keys.push(None),
                ExprJoinKeyOutcome::Key(key) => right_keys.push(Some((key, value))),
                ExprJoinKeyOutcome::Unsupported => return Ok(false),
            },
        }
    }

    let mut left_keys: Vec<Option<(ExprJoinHashKey, Value)>> =
        Vec::with_capacity(left_records.len());
    for left_record in left_records {
        crate::runtime::function_budget::charge(1)?;
        match eval_left_key(left_record)? {
            None => left_keys.push(None),
            Some(value) => match classify_expr_join_key(&value) {
                ExprJoinKeyOutcome::Null => left_keys.push(None),
                ExprJoinKeyOutcome::Key(key) => left_keys.push(Some((key, value))),
                ExprJoinKeyOutcome::Unsupported => return Ok(false),
            },
        }
    }

    // Build flat linked-list hash buckets with SipHash (safe for user-controlled
    // strings). Iterating in reverse preserves ascending right-row emission order.
    let mut heads: HashMap<ExprJoinHashKey, u32> = HashMap::with_capacity(right_records.len());
    let mut next: Vec<u32> = vec![FLAT_CHAIN_END; right_records.len()];
    for (idx, slot) in right_keys.iter().enumerate().rev() {
        let Some((key, _)) = slot else {
            continue;
        };
        let idx_u32 = u32::try_from(idx).expect("invariant: right index fits in u32");
        if let Some(head) = heads.get_mut(key) {
            next[idx] = *head;
            *head = idx_u32;
        } else {
            heads.insert(key.clone(), idx_u32);
        }
    }

    let need_matched_right = matches!(join_type, JoinType::RightOuter | JoinType::FullOuter);
    let mut matched_right = if need_matched_right {
        vec![false; right_records.len()]
    } else {
        Vec::new()
    };
    let mut merger = JoinRecordMerger::new(left_query, right_alias_or_name);
    records.reserve(left_records.len().min(right_records.len()));

    for (left_idx, left_record) in left_records.iter().enumerate() {
        crate::runtime::function_budget::charge(1)?;
        let mut matched = false;
        if let Some((left_hash_key, left_val)) = &left_keys[left_idx] {
            if let Some(&head) = heads.get(left_hash_key) {
                let mut cur = head;
                while cur != FLAT_CHAIN_END {
                    crate::runtime::function_budget::charge(1)?;
                    let right_idx = cur as usize;
                    let (_, right_val) = right_keys[right_idx]
                        .as_ref()
                        .expect("invariant: indexed right slot carries evaluated key");
                    refuse_unnamed_variant(left_val, right_val)?;
                    if compare_runtime_values(left_val, right_val, CompareOp::Eq) {
                        let merged =
                            merger.merge(Some(left_record), Some(&right_records[right_idx]));
                        if accept_merged(&merged)? {
                            matched = true;
                            if need_matched_right {
                                matched_right[right_idx] = true;
                            }
                            records.push(merged)?;
                        }
                    }
                    cur = next[right_idx];
                }
            }
        }
        if !matched && matches!(join_type, JoinType::LeftOuter | JoinType::FullOuter) {
            records.push(merger.merge(Some(left_record), None))?;
        }
    }

    if need_matched_right {
        for (matched, right_record) in matched_right.into_iter().zip(right_records.iter()) {
            crate::runtime::function_budget::charge(1)?;
            if !matched {
                records.push(merger.merge(None, Some(right_record)))?;
            }
        }
    }

    Ok(true)
}

pub(crate) fn execute_runtime_full_scan_join(
    left_query: &TableQuery,
    left_records: &[UnifiedRecord],
    left_table_name: Option<&str>,
    left_table_alias: Option<&str>,
    left_join_field: &FieldRef,
    right_records: &[UnifiedRecord],
    right_table_name: Option<&str>,
    right_table_alias: Option<&str>,
    right_join_field: &FieldRef,
    join_type: JoinType,
    records: &mut dyn JoinOutput,
) -> RedDBResult<()> {
    execute_runtime_nested_loop_join(
        left_query,
        left_records,
        left_table_name,
        left_table_alias,
        left_join_field,
        right_records,
        right_table_name,
        right_table_alias,
        right_join_field,
        join_type,
        records,
    )
}

fn resolve_runtime_field(
    record: &UnifiedRecord,
    field: &FieldRef,
    table_name: Option<&str>,
    table_alias: Option<&str>,
) -> Option<Value> {
    super::resolve_runtime_field(record, field, table_name, table_alias)
        .and_then(crate::runtime::execution_context::secret_query_input)
}
