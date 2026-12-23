//! `BatchAggregate` — group by keys + reduce each numeric column.
//!
//! The reducer supports COUNT / SUM / AVG / MIN / MAX over Int64 and
//! Float64 columns. Group keys may be Int64, Float64 bit-patterns,
//! Bool, or Text. Output is a `Vec<AggregateRow>` — operator-level
//! primitive; the SQL dispatch layer converts it to a result batch
//! as part of the B5 (projections) sprint.

use std::collections::HashMap;
use std::ops::Range;

use indexmap::IndexMap;

use super::super::column_batch::{ColumnBatch, ColumnVector, ValueRef};

/// Maximum distinct key domain (or integer span) eligible for flat direct-address
/// array group accumulation (`M-17` Pillar 2). Domains larger than this threshold
/// automatically fall back to the hash-map accumulator so sparse `i64` keys
/// (e.g. `i64::MIN..=i64::MAX`) never over-allocate.
pub const DENSE_DIRECT_GROUP_MAX_DOMAIN: usize = 65_536;

/// Execution telemetry proving which group-accumulation path fired on each morsel.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DenseGroupStats {
    pub direct_int_morsels: usize,
    pub direct_bool_morsels: usize,
    pub direct_dict_morsels: usize,
    pub hash_fallback_morsels: usize,
}

impl DenseGroupStats {
    #[inline]
    pub fn merge(&mut self, other: Self) {
        self.direct_int_morsels += other.direct_int_morsels;
        self.direct_bool_morsels += other.direct_bool_morsels;
        self.direct_dict_morsels += other.direct_dict_morsels;
        self.hash_fallback_morsels += other.hash_fallback_morsels;
    }
}

/// Dictionary-encoded text column (`codes[row]` indexes `dict`) enabling
/// zero-hash, zero-`String`-clone direct-address `GROUP BY` accumulation
/// (`M-17` Pillar 2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DictEncodedColumn {
    pub dict: Vec<String>,
    pub codes: Vec<u32>,
    pub validity: Option<Vec<bool>>,
}

impl DictEncodedColumn {
    /// Dictionary-encode a slice of strings (and optional validity bitmap).
    pub fn from_text_slice(values: &[String], validity: Option<&[bool]>) -> Self {
        let mut lookup: HashMap<&str, u32> = HashMap::new();
        let mut dict: Vec<String> = Vec::new();
        let mut codes: Vec<u32> = Vec::with_capacity(values.len());
        for (i, s) in values.iter().enumerate() {
            let valid = validity.and_then(|v| v.get(i).copied()).unwrap_or(true);
            if !valid {
                codes.push(0);
                continue;
            }
            let code = if let Some(&existing) = lookup.get(s.as_str()) {
                existing
            } else {
                let next = dict.len() as u32;
                dict.push(s.clone());
                lookup.insert(s.as_str(), next);
                next
            };
            codes.push(code);
        }
        Self {
            dict,
            codes,
            validity: validity.map(|v| v.to_vec()),
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.codes.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.codes.is_empty()
    }

    #[inline]
    pub fn cardinality(&self) -> usize {
        self.dict.len()
    }

    #[inline]
    pub fn is_valid(&self, row: usize) -> bool {
        self.validity
            .as_ref()
            .and_then(|v| v.get(row).copied())
            .unwrap_or(true)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggregateOp {
    Count,
    Sum,
    Avg,
    Min,
    Max,
}

#[derive(Debug, Clone)]
pub struct AggregateSpec {
    /// Column index to aggregate. For `Count`, ignored (counts rows).
    pub column: usize,
    pub op: AggregateOp,
}

#[derive(Debug, Clone, PartialEq)]
pub enum GroupKeyPart {
    Int64(i64),
    Float64Bits(u64),
    Bool(bool),
    Text(String),
    Null,
}

impl Eq for GroupKeyPart {}

impl std::hash::Hash for GroupKeyPart {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        match self {
            GroupKeyPart::Int64(v) => {
                0u8.hash(state);
                v.hash(state);
            }
            GroupKeyPart::Float64Bits(v) => {
                1u8.hash(state);
                v.hash(state);
            }
            GroupKeyPart::Bool(v) => {
                2u8.hash(state);
                v.hash(state);
            }
            GroupKeyPart::Text(v) => {
                3u8.hash(state);
                v.hash(state);
            }
            GroupKeyPart::Null => {
                4u8.hash(state);
            }
        }
    }
}

type GroupKey = Vec<GroupKeyPart>;

#[derive(Debug, Clone)]
pub struct AggregateResult {
    pub op: AggregateOp,
    pub column: usize,
    pub value: f64,
    /// For averages we also expose the intermediate count so callers
    /// can merge partial aggregations across batches.
    pub count: u64,
}

#[derive(Debug, Clone)]
pub struct AggregateRow {
    pub key: GroupKey,
    pub results: Vec<AggregateResult>,
}

/// Group `batch` by `group_columns` and produce one row per key with
/// each `AggregateSpec` applied. `group_columns` may be empty, in
/// which case the whole batch reduces to a single row.
pub fn batch_aggregate(
    batch: &ColumnBatch,
    group_columns: &[usize],
    specs: &[AggregateSpec],
) -> Vec<AggregateRow> {
    if batch.is_empty() {
        return Vec::new();
    }
    let mut groups: IndexMap<GroupKey, Vec<PartialAggregateState>> = IndexMap::new();
    aggregate_morsel_into(
        batch,
        0..batch.len(),
        None,
        group_columns,
        specs,
        &mut groups,
    );
    finalize_group_map(groups, specs)
}

/// Zero-copy morsel aggregation into a thread-local `groups` map over the
/// half-open row slice `range` of `batch`.
///
/// Automatically selects flat direct-address group accumulators (`M-17` Pillar 2)
/// for single-column bounded `Int64`, `Bool`, and bounded-cardinality `Text`
/// keys (up to [`DENSE_DIRECT_GROUP_MAX_DOMAIN`]), cleanly falling back to the
/// general hash map when cardinality/domain exceeds the threshold or for
/// multi-column / float keys.
///
/// When `selection` is provided, it must align either to `range.len()` (a
/// morsel-local mask from [`super::filter::evaluate_predicate_range`]) or to
/// `batch.len()` (a full-batch MVCC visibility bitmap); rows with `false` are
/// skipped without materializing a filtered [`ColumnBatch`].
pub fn aggregate_morsel_into(
    batch: &ColumnBatch,
    range: Range<usize>,
    selection: Option<&[bool]>,
    group_columns: &[usize],
    specs: &[AggregateSpec],
    groups: &mut IndexMap<GroupKey, Vec<PartialAggregateState>>,
) {
    aggregate_morsel_into_with_stats(batch, range, selection, group_columns, specs, groups, None);
}

/// Same as [`aggregate_morsel_into`], optionally recording [`DenseGroupStats`]
/// telemetry showing whether each morsel used a direct-address flat array or
/// fell back to the hash map.
pub fn aggregate_morsel_into_with_stats(
    batch: &ColumnBatch,
    range: Range<usize>,
    selection: Option<&[bool]>,
    group_columns: &[usize],
    specs: &[AggregateSpec],
    groups: &mut IndexMap<GroupKey, Vec<PartialAggregateState>>,
    mut stats: Option<&mut DenseGroupStats>,
) {
    let start = range.start.min(batch.len());
    let end = range.end.min(batch.len());
    if start >= end {
        return;
    }
    let morsel_len = end - start;
    let selection_is_local = selection.is_some_and(|mask| mask.len() == morsel_len);

    // Un-grouped fast path: avoid constructing an empty Vec<GroupKeyPart> per row.
    if group_columns.is_empty() {
        let mut any_selected = false;
        let mut local_accs: Option<&mut Vec<PartialAggregateState>> = None;
        for row in start..end {
            if !row_selected(selection, selection_is_local, start, row) {
                continue;
            }
            if !any_selected {
                any_selected = true;
                local_accs = Some(
                    groups
                        .entry(Vec::new())
                        .or_insert_with(|| specs.iter().map(PartialAggregateState::new).collect()),
                );
            }
            if let Some(accs) = local_accs.as_deref_mut() {
                for (idx, spec) in specs.iter().enumerate() {
                    accs[idx].observe_batch_row(batch, row, spec);
                }
            }
        }
        return;
    }

    // M-17 Pillar 2: Direct-address flat group accumulators for single-column
    // Int64 (bounded span), Bool (3-slot), and Text (zero-clone dense dictionary).
    if group_columns.len() == 1 {
        if let Some(col) = batch.columns.get(group_columns[0]) {
            match col {
                ColumnVector::Int64 { data, validity } => {
                    if try_aggregate_dense_int64(
                        batch,
                        data,
                        validity.as_deref(),
                        start,
                        end,
                        selection,
                        selection_is_local,
                        specs,
                        groups,
                    ) {
                        if let Some(s) = stats.as_deref_mut() {
                            s.direct_int_morsels += 1;
                        }
                        return;
                    }
                }
                ColumnVector::Bool { data, validity } => {
                    aggregate_dense_bool(
                        batch,
                        data,
                        validity.as_deref(),
                        start,
                        end,
                        selection,
                        selection_is_local,
                        specs,
                        groups,
                    );
                    if let Some(s) = stats.as_deref_mut() {
                        s.direct_bool_morsels += 1;
                    }
                    return;
                }
                ColumnVector::Text { data, validity } => {
                    let stayed_dense = aggregate_dense_text_dict(
                        batch,
                        data,
                        validity.as_deref(),
                        start,
                        end,
                        selection,
                        selection_is_local,
                        specs,
                        groups,
                    );
                    if let Some(s) = stats.as_deref_mut() {
                        if stayed_dense {
                            s.direct_dict_morsels += 1;
                        } else {
                            s.hash_fallback_morsels += 1;
                        }
                    }
                    return;
                }
                ColumnVector::Float64 { .. } => {}
            }
        }
    }

    if let Some(s) = stats {
        s.hash_fallback_morsels += 1;
    }
    aggregate_hash_fallback(
        batch,
        start,
        end,
        selection,
        selection_is_local,
        group_columns,
        specs,
        groups,
    );
}

/// Aggregate a pre-encoded [`DictEncodedColumn`] directly via a flat
/// `code -> PartialAggregateState` array when `dict.cardinality() <= DENSE_DIRECT_GROUP_MAX_DOMAIN`,
/// cleanly falling back to hash-map grouping when dictionary cardinality exceeds
/// the direct-address ceiling.
pub fn aggregate_dict_column_into(
    dict_col: &DictEncodedColumn,
    batch: &ColumnBatch,
    range: Range<usize>,
    selection: Option<&[bool]>,
    specs: &[AggregateSpec],
    groups: &mut IndexMap<GroupKey, Vec<PartialAggregateState>>,
    mut stats: Option<&mut DenseGroupStats>,
) {
    let start = range.start.min(batch.len()).min(dict_col.len());
    let end = range.end.min(batch.len()).min(dict_col.len());
    if start >= end {
        return;
    }
    let morsel_len = end - start;
    let selection_is_local = selection.is_some_and(|mask| mask.len() == morsel_len);
    let num_specs = specs.len();
    let card = dict_col.cardinality();

    if card <= DENSE_DIRECT_GROUP_MAX_DOMAIN {
        let mut occupied = vec![false; card];
        let mut flat: Vec<PartialAggregateState> = Vec::with_capacity(card * num_specs);
        for _ in 0..card {
            for spec in specs {
                flat.push(PartialAggregateState::new(spec));
            }
        }
        let mut null_accs: Option<Vec<PartialAggregateState>> = None;

        for row in start..end {
            if !row_selected(selection, selection_is_local, start, row) {
                continue;
            }
            if !dict_col.is_valid(row) {
                let accs = null_accs
                    .get_or_insert_with(|| specs.iter().map(PartialAggregateState::new).collect());
                for (s_idx, spec) in specs.iter().enumerate() {
                    accs[s_idx].observe_batch_row(batch, row, spec);
                }
                continue;
            }
            let code = dict_col.codes[row] as usize;
            if code < card {
                occupied[code] = true;
                let base = code * num_specs;
                for (s_idx, spec) in specs.iter().enumerate() {
                    flat[base + s_idx].observe_batch_row(batch, row, spec);
                }
            }
        }

        for (code, &present) in occupied.iter().enumerate() {
            if !present {
                continue;
            }
            let base = code * num_specs;
            let key = vec![GroupKeyPart::Text(dict_col.dict[code].clone())];
            merge_flat_slice_into_groups(groups, key, &flat[base..base + num_specs], specs);
        }
        if let Some(accs) = null_accs {
            merge_flat_slice_into_groups(groups, vec![GroupKeyPart::Null], &accs, specs);
        }
        if let Some(s) = stats.as_deref_mut() {
            s.direct_dict_morsels += 1;
        }
        return;
    }

    if let Some(s) = stats {
        s.hash_fallback_morsels += 1;
    }
    for row in start..end {
        if !row_selected(selection, selection_is_local, start, row) {
            continue;
        }
        let key = if !dict_col.is_valid(row) {
            vec![GroupKeyPart::Null]
        } else {
            let code = dict_col.codes[row] as usize;
            vec![dict_col
                .dict
                .get(code)
                .map(|s| GroupKeyPart::Text(s.clone()))
                .unwrap_or(GroupKeyPart::Null)]
        };
        let accs = groups
            .entry(key)
            .or_insert_with(|| specs.iter().map(PartialAggregateState::new).collect());
        for (idx, spec) in specs.iter().enumerate() {
            accs[idx].observe_batch_row(batch, row, spec);
        }
    }
}

/// Sparse selection-vector aggregation: visits ONLY surviving row indices from
/// a [`super::filter::SelectionVector`] without scanning rejected rows.
pub fn aggregate_selection_into(
    batch: &ColumnBatch,
    selected_rows: &[u32],
    group_columns: &[usize],
    specs: &[AggregateSpec],
    groups: &mut IndexMap<GroupKey, Vec<PartialAggregateState>>,
) {
    if selected_rows.is_empty() {
        return;
    }
    if group_columns.is_empty() {
        let accs = groups
            .entry(Vec::new())
            .or_insert_with(|| specs.iter().map(PartialAggregateState::new).collect());
        for &row_u32 in selected_rows {
            let row = row_u32 as usize;
            if row < batch.len() {
                for (idx, spec) in specs.iter().enumerate() {
                    accs[idx].observe_batch_row(batch, row, spec);
                }
            }
        }
        return;
    }
    for &row_u32 in selected_rows {
        let row = row_u32 as usize;
        if row >= batch.len() {
            continue;
        }
        let key: GroupKey = group_columns
            .iter()
            .map(|c| group_key_part(batch, row, *c))
            .collect();
        let accs = groups
            .entry(key)
            .or_insert_with(|| specs.iter().map(PartialAggregateState::new).collect());
        for (idx, spec) in specs.iter().enumerate() {
            accs[idx].observe_batch_row(batch, row, spec);
        }
    }
}

#[inline]
fn row_selected(
    selection: Option<&[bool]>,
    selection_is_local: bool,
    start: usize,
    row: usize,
) -> bool {
    let Some(mask) = selection else {
        return true;
    };
    let mask_idx = if selection_is_local { row - start } else { row };
    mask.get(mask_idx).copied().unwrap_or(false)
}

#[inline]
fn merge_flat_slice_into_groups(
    groups: &mut IndexMap<GroupKey, Vec<PartialAggregateState>>,
    key: GroupKey,
    src: &[PartialAggregateState],
    specs: &[AggregateSpec],
) {
    match groups.get_mut(&key) {
        Some(dst) => {
            for (d, s) in dst.iter_mut().zip(src.iter()) {
                d.merge(s);
            }
        }
        None => {
            let mut accs = Vec::with_capacity(specs.len());
            accs.extend_from_slice(src);
            groups.insert(key, accs);
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn try_aggregate_dense_int64(
    batch: &ColumnBatch,
    data: &[i64],
    validity: Option<&[bool]>,
    start: usize,
    end: usize,
    selection: Option<&[bool]>,
    selection_is_local: bool,
    specs: &[AggregateSpec],
    groups: &mut IndexMap<GroupKey, Vec<PartialAggregateState>>,
) -> bool {
    let mut min_k = i64::MAX;
    let mut max_k = i64::MIN;
    let mut any_non_null = false;
    let mut any_selected = false;

    for (row, &v) in data[..end].iter().enumerate().skip(start) {
        if !row_selected(selection, selection_is_local, start, row) {
            continue;
        }
        any_selected = true;
        let valid = validity.and_then(|v| v.get(row).copied()).unwrap_or(true);
        if valid {
            if !any_non_null {
                min_k = v;
                max_k = v;
                any_non_null = true;
            } else {
                if v < min_k {
                    min_k = v;
                }
                if v > max_k {
                    max_k = v;
                }
            }
        }
    }

    if !any_selected {
        return true;
    }

    if !any_non_null {
        let accs = groups
            .entry(vec![GroupKeyPart::Null])
            .or_insert_with(|| specs.iter().map(PartialAggregateState::new).collect());
        for row in start..end {
            if !row_selected(selection, selection_is_local, start, row) {
                continue;
            }
            for (s_idx, spec) in specs.iter().enumerate() {
                accs[s_idx].observe_batch_row(batch, row, spec);
            }
        }
        return true;
    }

    let span_i128 = i128::from(max_k) - i128::from(min_k) + 1;
    if span_i128 <= 0 || span_i128 > DENSE_DIRECT_GROUP_MAX_DOMAIN as i128 {
        return false;
    }

    let domain = span_i128 as usize;
    let num_specs = specs.len();
    let mut occupied = vec![false; domain];
    let mut flat: Vec<PartialAggregateState> = Vec::with_capacity(domain * num_specs);
    for _ in 0..domain {
        for spec in specs {
            flat.push(PartialAggregateState::new(spec));
        }
    }
    let mut null_accs: Option<Vec<PartialAggregateState>> = None;

    for (row, &value) in data[..end].iter().enumerate().skip(start) {
        if !row_selected(selection, selection_is_local, start, row) {
            continue;
        }
        let valid = validity.and_then(|v| v.get(row).copied()).unwrap_or(true);
        if !valid {
            let accs = null_accs
                .get_or_insert_with(|| specs.iter().map(PartialAggregateState::new).collect());
            for (s_idx, spec) in specs.iter().enumerate() {
                accs[s_idx].observe_batch_row(batch, row, spec);
            }
            continue;
        }
        let idx = (i128::from(value) - i128::from(min_k)) as usize;
        occupied[idx] = true;
        let base = idx * num_specs;
        for (s_idx, spec) in specs.iter().enumerate() {
            flat[base + s_idx].observe_batch_row(batch, row, spec);
        }
    }

    for (idx, &present) in occupied.iter().enumerate() {
        if !present {
            continue;
        }
        let key_val = (i128::from(min_k) + idx as i128) as i64;
        let base = idx * num_specs;
        merge_flat_slice_into_groups(
            groups,
            vec![GroupKeyPart::Int64(key_val)],
            &flat[base..base + num_specs],
            specs,
        );
    }
    if let Some(accs) = null_accs {
        merge_flat_slice_into_groups(groups, vec![GroupKeyPart::Null], &accs, specs);
    }
    true
}

#[allow(clippy::too_many_arguments)]
fn aggregate_dense_bool(
    batch: &ColumnBatch,
    data: &[bool],
    validity: Option<&[bool]>,
    start: usize,
    end: usize,
    selection: Option<&[bool]>,
    selection_is_local: bool,
    specs: &[AggregateSpec],
    groups: &mut IndexMap<GroupKey, Vec<PartialAggregateState>>,
) {
    let mut slots: [Option<Vec<PartialAggregateState>>; 3] = [None, None, None];
    for (row, &value) in data[..end].iter().enumerate().skip(start) {
        if !row_selected(selection, selection_is_local, start, row) {
            continue;
        }
        let valid = validity.and_then(|v| v.get(row).copied()).unwrap_or(true);
        let bucket = if !valid {
            2
        } else if value {
            1
        } else {
            0
        };
        let accs = slots[bucket]
            .get_or_insert_with(|| specs.iter().map(PartialAggregateState::new).collect());
        for (s_idx, spec) in specs.iter().enumerate() {
            accs[s_idx].observe_batch_row(batch, row, spec);
        }
    }
    let keys = [
        GroupKeyPart::Bool(false),
        GroupKeyPart::Bool(true),
        GroupKeyPart::Null,
    ];
    for (bucket, key_part) in keys.into_iter().enumerate() {
        if let Some(accs) = slots[bucket].take() {
            merge_flat_slice_into_groups(groups, vec![key_part], &accs, specs);
        }
    }
}

/// Zero-clone dense dictionary accumulator over `ColumnVector::Text`: maps
/// borrowed `&str` keys into dense codes (`0..DENSE_DIRECT_GROUP_MAX_DOMAIN`)
/// backed by one contiguous flat accumulator buffer. If distinct keys in the
/// morsel exceed `DENSE_DIRECT_GROUP_MAX_DOMAIN`, flushes accumulated flat
/// states and finishes the tail in the hash fallback (returning `false`).
#[allow(clippy::too_many_arguments)]
fn aggregate_dense_text_dict<'a>(
    batch: &'a ColumnBatch,
    data: &'a [String],
    validity: Option<&[bool]>,
    start: usize,
    end: usize,
    selection: Option<&[bool]>,
    selection_is_local: bool,
    specs: &[AggregateSpec],
    groups: &mut IndexMap<GroupKey, Vec<PartialAggregateState>>,
) -> bool {
    let num_specs = specs.len();
    let mut dict_lookup: HashMap<&'a str, usize> = HashMap::new();
    let mut dict_keys: Vec<&'a str> = Vec::new();
    let mut flat: Vec<PartialAggregateState> = Vec::new();
    let mut null_accs: Option<Vec<PartialAggregateState>> = None;
    let mut spilled_at: Option<usize> = None;

    for (row, value) in data[..end].iter().enumerate().skip(start) {
        if !row_selected(selection, selection_is_local, start, row) {
            continue;
        }
        let valid = validity.and_then(|v| v.get(row).copied()).unwrap_or(true);
        if !valid {
            let accs = null_accs
                .get_or_insert_with(|| specs.iter().map(PartialAggregateState::new).collect());
            for (s_idx, spec) in specs.iter().enumerate() {
                accs[s_idx].observe_batch_row(batch, row, spec);
            }
            continue;
        }
        let s = value.as_str();
        let code = if let Some(&existing) = dict_lookup.get(s) {
            existing
        } else {
            if dict_keys.len() >= DENSE_DIRECT_GROUP_MAX_DOMAIN {
                spilled_at = Some(row);
                break;
            }
            let next = dict_keys.len();
            dict_keys.push(s);
            dict_lookup.insert(s, next);
            for spec in specs {
                flat.push(PartialAggregateState::new(spec));
            }
            next
        };
        let base = code * num_specs;
        for (s_idx, spec) in specs.iter().enumerate() {
            flat[base + s_idx].observe_batch_row(batch, row, spec);
        }
    }

    for (code, key_str) in dict_keys.into_iter().enumerate() {
        let base = code * num_specs;
        merge_flat_slice_into_groups(
            groups,
            vec![GroupKeyPart::Text(key_str.to_string())],
            &flat[base..base + num_specs],
            specs,
        );
    }
    if let Some(accs) = null_accs {
        merge_flat_slice_into_groups(groups, vec![GroupKeyPart::Null], &accs, specs);
    }

    if let Some(resume_row) = spilled_at {
        for (row, value) in data[..end].iter().enumerate().skip(resume_row) {
            if !row_selected(selection, selection_is_local, start, row) {
                continue;
            }
            let valid = validity.and_then(|v| v.get(row).copied()).unwrap_or(true);
            let key = if valid {
                vec![GroupKeyPart::Text(value.clone())]
            } else {
                vec![GroupKeyPart::Null]
            };
            let accs = groups
                .entry(key)
                .or_insert_with(|| specs.iter().map(PartialAggregateState::new).collect());
            for (s_idx, spec) in specs.iter().enumerate() {
                accs[s_idx].observe_batch_row(batch, row, spec);
            }
        }
        false
    } else {
        true
    }
}

#[allow(clippy::too_many_arguments)]
fn aggregate_hash_fallback(
    batch: &ColumnBatch,
    start: usize,
    end: usize,
    selection: Option<&[bool]>,
    selection_is_local: bool,
    group_columns: &[usize],
    specs: &[AggregateSpec],
    groups: &mut IndexMap<GroupKey, Vec<PartialAggregateState>>,
) {
    for row in start..end {
        if !row_selected(selection, selection_is_local, start, row) {
            continue;
        }
        let key: GroupKey = group_columns
            .iter()
            .map(|c| group_key_part(batch, row, *c))
            .collect();
        let accs = groups
            .entry(key)
            .or_insert_with(|| specs.iter().map(PartialAggregateState::new).collect());
        for (idx, spec) in specs.iter().enumerate() {
            accs[idx].observe_batch_row(batch, row, spec);
        }
    }
}

/// Convert accumulated per-group partial states into deterministically sorted
/// [`AggregateRow`]s.
pub fn finalize_group_map(
    groups: IndexMap<GroupKey, Vec<PartialAggregateState>>,
    specs: &[AggregateSpec],
) -> Vec<AggregateRow> {
    let mut out: Vec<AggregateRow> = groups
        .into_iter()
        .map(|(key, accs)| {
            let results = accs
                .into_iter()
                .zip(specs.iter())
                .map(|(acc, spec)| acc.finalize(spec))
                .collect();
            AggregateRow { key, results }
        })
        .collect();
    out.sort_by(|a, b| compare_group_keys(&a.key, &b.key));
    out
}

fn group_key_part(batch: &ColumnBatch, row: usize, column: usize) -> GroupKeyPart {
    match batch.value(row, column) {
        ValueRef::Int64(v) => GroupKeyPart::Int64(v),
        ValueRef::Float64(v) => GroupKeyPart::Float64Bits(v.to_bits()),
        ValueRef::Bool(v) => GroupKeyPart::Bool(v),
        ValueRef::Text(v) => GroupKeyPart::Text(v.to_string()),
        ValueRef::Null => GroupKeyPart::Null,
    }
}

/// Thread-local partial aggregate accumulator merged once across parallel
/// morsels without intermediate `AVG` rounding drift.
///
/// Tracks an exact `i128` sum whenever all observed numeric inputs are `Int64`
/// (strictly associative and commutative across arbitrary morsel scheduling)
/// and Neumaier compensated `(sum, sum_comp)` summation for `Float64` inputs.
#[derive(Debug, Clone)]
pub struct PartialAggregateState {
    count: u64,
    sum: f64,
    sum_comp: f64,
    sum_i128: i128,
    all_exact_int: bool,
    min: f64,
    max: f64,
    any_observed: bool,
}

impl PartialAggregateState {
    pub fn new(_spec: &AggregateSpec) -> Self {
        Self {
            count: 0,
            sum: 0.0,
            sum_comp: 0.0,
            sum_i128: 0,
            all_exact_int: true,
            min: f64::INFINITY,
            max: f64::NEG_INFINITY,
            any_observed: false,
        }
    }

    #[inline]
    fn add_f64_neumaier(&mut self, value: f64) {
        let t = self.sum + value;
        if self.sum.abs() >= value.abs() {
            self.sum_comp += (self.sum - t) + value;
        } else {
            self.sum_comp += (value - t) + self.sum;
        }
        self.sum = t;
    }

    #[inline]
    fn effective_sum(&self) -> f64 {
        if self.all_exact_int {
            self.sum_i128 as f64
        } else {
            self.sum + self.sum_comp
        }
    }

    #[inline]
    pub fn observe_batch_row(&mut self, batch: &ColumnBatch, row: usize, spec: &AggregateSpec) {
        match spec.op {
            AggregateOp::Count => {
                self.count += 1;
            }
            AggregateOp::Sum | AggregateOp::Avg | AggregateOp::Min | AggregateOp::Max => {
                let Some(col) = batch.columns.get(spec.column) else {
                    return;
                };
                if !col.is_valid(row) {
                    return;
                }
                match col {
                    ColumnVector::Int64 { data, .. } => {
                        let raw = data[row];
                        let v = raw as f64;
                        self.count += 1;
                        if self.all_exact_int {
                            self.sum_i128 += i128::from(raw);
                        } else {
                            self.add_f64_neumaier(v);
                        }
                        if !self.any_observed || v < self.min {
                            self.min = v;
                        }
                        if !self.any_observed || v > self.max {
                            self.max = v;
                        }
                        self.any_observed = true;
                    }
                    ColumnVector::Float64 { data, .. } => {
                        let v = data[row];
                        if self.all_exact_int {
                            self.sum = self.sum_i128 as f64;
                            self.sum_comp = 0.0;
                            self.all_exact_int = false;
                        }
                        self.count += 1;
                        self.add_f64_neumaier(v);
                        if !self.any_observed || v < self.min {
                            self.min = v;
                        }
                        if !self.any_observed || v > self.max {
                            self.max = v;
                        }
                        self.any_observed = true;
                    }
                    _ => {}
                }
            }
        }
    }

    /// Merge another worker's partial state into `self` with exact `(sum, count)`
    /// preservation for `AVG`, exact `i128` addition for integer columns, and
    /// empty-observation handling for `MIN`/`MAX`.
    pub fn merge(&mut self, other: &Self) {
        self.count += other.count;
        if !other.any_observed {
            return;
        }
        if self.all_exact_int && other.all_exact_int {
            self.sum_i128 += other.sum_i128;
        } else {
            if self.all_exact_int {
                self.sum = self.sum_i128 as f64;
                self.sum_comp = 0.0;
                self.all_exact_int = false;
            }
            if other.all_exact_int {
                self.add_f64_neumaier(other.sum_i128 as f64);
            } else {
                self.add_f64_neumaier(other.sum);
                self.add_f64_neumaier(other.sum_comp);
            }
        }
        if !self.any_observed || other.min < self.min {
            self.min = other.min;
        }
        if !self.any_observed || other.max > self.max {
            self.max = other.max;
        }
        self.any_observed = true;
    }

    pub fn finalize(self, spec: &AggregateSpec) -> AggregateResult {
        let sum = self.effective_sum();
        let value = match spec.op {
            AggregateOp::Count => self.count as f64,
            AggregateOp::Sum => sum,
            AggregateOp::Avg => {
                if self.count == 0 {
                    0.0
                } else {
                    sum / self.count as f64
                }
            }
            AggregateOp::Min => {
                if self.any_observed {
                    self.min
                } else {
                    0.0
                }
            }
            AggregateOp::Max => {
                if self.any_observed {
                    self.max
                } else {
                    0.0
                }
            }
        };
        AggregateResult {
            op: spec.op,
            column: spec.column,
            value,
            count: self.count,
        }
    }
}

pub(crate) fn compare_group_keys(a: &[GroupKeyPart], b: &[GroupKeyPart]) -> std::cmp::Ordering {
    for (x, y) in a.iter().zip(b.iter()) {
        let ord = compare_key_part(x, y);
        if ord != std::cmp::Ordering::Equal {
            return ord;
        }
    }
    a.len().cmp(&b.len())
}

fn compare_key_part(x: &GroupKeyPart, y: &GroupKeyPart) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    use GroupKeyPart::*;
    match (x, y) {
        (Int64(a), Int64(b)) => a.cmp(b),
        (Float64Bits(a), Float64Bits(b)) => f64::from_bits(*a)
            .partial_cmp(&f64::from_bits(*b))
            .unwrap_or(Ordering::Equal),
        (Bool(a), Bool(b)) => a.cmp(b),
        (Text(a), Text(b)) => a.cmp(b),
        (Null, Null) => Ordering::Equal,
        (Null, _) => Ordering::Less,
        (_, Null) => Ordering::Greater,
        _ => Ordering::Equal,
    }
}

#[cfg(test)]
mod tests {
    use super::super::super::column_batch::{ColumnKind, Field, Schema};
    use super::*;
    use std::sync::Arc;

    fn batch() -> ColumnBatch {
        let schema = Arc::new(Schema::new(vec![
            Field {
                name: "region".into(),
                kind: ColumnKind::Text,
                nullable: false,
            },
            Field {
                name: "amount".into(),
                kind: ColumnKind::Float64,
                nullable: false,
            },
        ]));
        ColumnBatch::new(
            schema,
            vec![
                ColumnVector::Text {
                    data: vec![
                        "us".into(),
                        "eu".into(),
                        "us".into(),
                        "us".into(),
                        "eu".into(),
                    ],
                    validity: None,
                },
                ColumnVector::Float64 {
                    data: vec![10.0, 20.0, 30.0, 40.0, 50.0],
                    validity: None,
                },
            ],
        )
    }

    #[test]
    fn count_star_over_whole_batch() {
        let b = batch();
        let out = batch_aggregate(
            &b,
            &[],
            &[AggregateSpec {
                column: 0,
                op: AggregateOp::Count,
            }],
        );
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].results[0].value, 5.0);
    }

    #[test]
    fn sum_grouped_by_region() {
        let b = batch();
        let out = batch_aggregate(
            &b,
            &[0],
            &[AggregateSpec {
                column: 1,
                op: AggregateOp::Sum,
            }],
        );
        assert_eq!(out.len(), 2);
        // Ordering is deterministic (Text Ord) — eu first, us second.
        assert_eq!(out[0].key[0], GroupKeyPart::Text("eu".into()));
        assert_eq!(out[0].results[0].value, 70.0);
        assert_eq!(out[1].key[0], GroupKeyPart::Text("us".into()));
        assert_eq!(out[1].results[0].value, 80.0);
    }

    #[test]
    fn avg_handles_empty_group_cleanly() {
        let b = batch();
        let out = batch_aggregate(
            &b,
            &[0],
            &[AggregateSpec {
                column: 1,
                op: AggregateOp::Avg,
            }],
        );
        let eu_row = out
            .iter()
            .find(|r| r.key[0] == GroupKeyPart::Text("eu".into()))
            .unwrap();
        assert_eq!(eu_row.results[0].value, 35.0);
        let us_row = out
            .iter()
            .find(|r| r.key[0] == GroupKeyPart::Text("us".into()))
            .unwrap();
        assert!((us_row.results[0].value - (80.0 / 3.0)).abs() < 1e-6);
    }

    #[test]
    fn min_and_max_agree_on_shape() {
        let b = batch();
        let out = batch_aggregate(
            &b,
            &[0],
            &[
                AggregateSpec {
                    column: 1,
                    op: AggregateOp::Min,
                },
                AggregateSpec {
                    column: 1,
                    op: AggregateOp::Max,
                },
            ],
        );
        let us = out
            .iter()
            .find(|r| r.key[0] == GroupKeyPart::Text("us".into()))
            .unwrap();
        assert_eq!(us.results[0].value, 10.0);
        assert_eq!(us.results[1].value, 40.0);
    }

    #[test]
    fn empty_batch_returns_empty() {
        let b = batch();
        let empty = b.take(&[]);
        let out = batch_aggregate(
            &empty,
            &[],
            &[AggregateSpec {
                column: 0,
                op: AggregateOp::Count,
            }],
        );
        assert!(out.is_empty());
    }

    #[test]
    fn multi_key_grouping_preserves_combinations() {
        let schema = Arc::new(Schema::new(vec![
            Field {
                name: "region".into(),
                kind: ColumnKind::Text,
                nullable: false,
            },
            Field {
                name: "tier".into(),
                kind: ColumnKind::Int64,
                nullable: false,
            },
            Field {
                name: "v".into(),
                kind: ColumnKind::Int64,
                nullable: false,
            },
        ]));
        let b = ColumnBatch::new(
            schema,
            vec![
                ColumnVector::Text {
                    data: vec!["a".into(), "a".into(), "b".into(), "a".into()],
                    validity: None,
                },
                ColumnVector::Int64 {
                    data: vec![1, 2, 1, 1],
                    validity: None,
                },
                ColumnVector::Int64 {
                    data: vec![10, 20, 30, 40],
                    validity: None,
                },
            ],
        );
        let out = batch_aggregate(
            &b,
            &[0, 1],
            &[AggregateSpec {
                column: 2,
                op: AggregateOp::Sum,
            }],
        );
        assert_eq!(out.len(), 3);
        // (a, 1) → 10 + 40 = 50; (a, 2) → 20; (b, 1) → 30.
        let find = |r: &str, t: i64| {
            out.iter()
                .find(|row| {
                    row.key[0] == GroupKeyPart::Text(r.into())
                        && row.key[1] == GroupKeyPart::Int64(t)
                })
                .unwrap()
                .results[0]
                .value
        };
        assert_eq!(find("a", 1), 50.0);
        assert_eq!(find("a", 2), 20.0);
        assert_eq!(find("b", 1), 30.0);
    }

    fn assert_agg_rows_identical(expected: &[AggregateRow], actual: &[AggregateRow]) {
        assert_eq!(expected.len(), actual.len(), "group count mismatch");
        for (e, a) in expected.iter().zip(actual.iter()) {
            assert_eq!(e.key, a.key);
            assert_eq!(e.results.len(), a.results.len());
            for (er, ar) in e.results.iter().zip(a.results.iter()) {
                assert_eq!(er.op, ar.op);
                assert_eq!(er.count, ar.count);
                assert_eq!(er.value.to_bits(), ar.value.to_bits());
            }
        }
    }

    #[test]
    fn dense_direct_address_int64_and_unbounded_fallback_match_hash() {
        let specs = [
            AggregateSpec {
                column: 1,
                op: AggregateOp::Count,
            },
            AggregateSpec {
                column: 1,
                op: AggregateOp::Sum,
            },
            AggregateSpec {
                column: 1,
                op: AggregateOp::Avg,
            },
            AggregateSpec {
                column: 1,
                op: AggregateOp::Min,
            },
            AggregateSpec {
                column: 1,
                op: AggregateOp::Max,
            },
        ];

        // 1. Bounded Int64 domain (including negative keys + NULLs) -> fires direct_int_morsels!
        let n = 4_096;
        let keys: Vec<i64> = (0..n).map(|i| (i as i64 % 32) - 16).collect();
        let key_valid: Vec<bool> = (0..n).map(|i| i % 29 != 0).collect();
        let vals: Vec<i64> = (0..n).map(|i| (i as i64 % 100) - 25).collect();
        let val_valid: Vec<bool> = (0..n).map(|i| i % 13 != 0).collect();
        let schema = Arc::new(Schema::new(vec![
            Field {
                name: "k".into(),
                kind: ColumnKind::Int64,
                nullable: true,
            },
            Field {
                name: "v".into(),
                kind: ColumnKind::Int64,
                nullable: true,
            },
        ]));
        let b = ColumnBatch::new(
            schema.clone(),
            vec![
                ColumnVector::Int64 {
                    data: keys,
                    validity: Some(key_valid),
                },
                ColumnVector::Int64 {
                    data: vals,
                    validity: Some(val_valid),
                },
            ],
        );

        let mut dense_map = IndexMap::new();
        let mut dense_stats = DenseGroupStats::default();
        aggregate_morsel_into_with_stats(
            &b,
            0..b.len(),
            None,
            &[0],
            &specs,
            &mut dense_map,
            Some(&mut dense_stats),
        );
        assert_eq!(dense_stats.direct_int_morsels, 1);
        assert_eq!(dense_stats.hash_fallback_morsels, 0);

        let mut hash_map = IndexMap::new();
        aggregate_hash_fallback(&b, 0, b.len(), None, false, &[0], &specs, &mut hash_map);
        assert_agg_rows_identical(
            &finalize_group_map(hash_map, &specs),
            &finalize_group_map(dense_map, &specs),
        );

        // 2. Unbounded Int64 domain (i64::MIN..=i64::MAX > 65,536) -> cleanly falls back!
        let sparse_b = ColumnBatch::new(
            schema,
            vec![
                ColumnVector::Int64 {
                    data: vec![i64::MIN, 0, i64::MAX, i64::MIN],
                    validity: None,
                },
                ColumnVector::Int64 {
                    data: vec![10, 20, 30, 40],
                    validity: None,
                },
            ],
        );
        let mut fb_map = IndexMap::new();
        let mut fb_stats = DenseGroupStats::default();
        aggregate_morsel_into_with_stats(
            &sparse_b,
            0..sparse_b.len(),
            None,
            &[0],
            &specs,
            &mut fb_map,
            Some(&mut fb_stats),
        );
        assert_eq!(fb_stats.direct_int_morsels, 0);
        assert_eq!(fb_stats.hash_fallback_morsels, 1);
        let rows = finalize_group_map(fb_map, &specs);
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0].key[0], GroupKeyPart::Int64(i64::MIN));
        assert_eq!(rows[0].results[1].value, 50.0);
    }

    #[test]
    fn dense_bool_text_and_dict_encoded_accumulators_match_hash() {
        let specs = [
            AggregateSpec {
                column: 2,
                op: AggregateOp::Count,
            },
            AggregateSpec {
                column: 2,
                op: AggregateOp::Sum,
            },
            AggregateSpec {
                column: 2,
                op: AggregateOp::Avg,
            },
        ];
        let regions = ["us", "eu", "ap", "sa", "af", "oc"];
        let n = 2_048;
        let schema = Arc::new(Schema::new(vec![
            Field {
                name: "active".into(),
                kind: ColumnKind::Bool,
                nullable: true,
            },
            Field {
                name: "region".into(),
                kind: ColumnKind::Text,
                nullable: true,
            },
            Field {
                name: "amount".into(),
                kind: ColumnKind::Float64,
                nullable: false,
            },
        ]));
        let text_data: Vec<String> = (0..n).map(|i| regions[i % regions.len()].into()).collect();
        let text_valid: Vec<bool> = (0..n).map(|i| i % 17 != 0).collect();
        let dict_col = DictEncodedColumn::from_text_slice(&text_data, Some(&text_valid));
        assert_eq!(dict_col.cardinality(), regions.len());

        let b = ColumnBatch::new(
            schema,
            vec![
                ColumnVector::Bool {
                    data: (0..n).map(|i| i % 2 == 0).collect(),
                    validity: Some((0..n).map(|i| i % 19 != 0).collect()),
                },
                ColumnVector::Text {
                    data: text_data,
                    validity: Some(text_valid),
                },
                ColumnVector::Float64 {
                    data: (0..n).map(|i| (i % 40) as f64 * 0.25).collect(),
                    validity: None,
                },
            ],
        );

        // Bool direct-address path.
        let mut bool_map = IndexMap::new();
        let mut bool_stats = DenseGroupStats::default();
        aggregate_morsel_into_with_stats(
            &b,
            0..n,
            None,
            &[0],
            &specs,
            &mut bool_map,
            Some(&mut bool_stats),
        );
        assert_eq!(bool_stats.direct_bool_morsels, 1);
        let mut bool_hash = IndexMap::new();
        aggregate_hash_fallback(&b, 0, n, None, false, &[0], &specs, &mut bool_hash);
        assert_agg_rows_identical(
            &finalize_group_map(bool_hash, &specs),
            &finalize_group_map(bool_map, &specs),
        );

        // Text zero-clone dense dictionary path + pre-encoded DictEncodedColumn path.
        let mut text_map = IndexMap::new();
        let mut text_stats = DenseGroupStats::default();
        aggregate_morsel_into_with_stats(
            &b,
            0..n,
            None,
            &[1],
            &specs,
            &mut text_map,
            Some(&mut text_stats),
        );
        assert_eq!(text_stats.direct_dict_morsels, 1);

        let mut dict_map = IndexMap::new();
        let mut dict_stats = DenseGroupStats::default();
        aggregate_dict_column_into(
            &dict_col,
            &b,
            0..n,
            None,
            &specs,
            &mut dict_map,
            Some(&mut dict_stats),
        );
        assert_eq!(dict_stats.direct_dict_morsels, 1);

        let mut text_hash = IndexMap::new();
        aggregate_hash_fallback(&b, 0, n, None, false, &[1], &specs, &mut text_hash);
        let expected = finalize_group_map(text_hash, &specs);
        assert_agg_rows_identical(&expected, &finalize_group_map(text_map, &specs));
        assert_agg_rows_identical(&expected, &finalize_group_map(dict_map, &specs));
    }
}
