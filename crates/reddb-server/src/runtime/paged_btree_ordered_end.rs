use super::*;
use crate::storage::query::planner::index_only::{
    decode_lossless_ordered_tuple, evaluate_covering_eligibility, is_lossless_ordered_family,
    value_sorts_alone_for_covering, CoveringEligibilityInput, CoveringIndex, CoveringKeyRow,
    CoveringOrderClause, CoveringScanOutput, CoveringScanRequest, IndexOnlyDecision,
};

const FEW_ROWS: usize = 64;
const ROWS_PER_LOOKUP_WITHOUT_MATCH: usize = 512;
const PAGES_WITHOUT_LOOKUP: u8 = 7;
const CONDITIONS_KEPT_MAX: usize = 64;

const COVERING_IN_MAX_PROBES: usize = 64;
const ORDERED_END_IN_MAX_PROBES: usize = COVERING_IN_MAX_PROBES;
const MULTI_PROBE_MAX_RAW_VALUES: usize = 256;

const SORTED_FAMILIES: [u8; 11] = [1, 2, 3, 4, 5, 6, 8, 13, 24, 25, 28];
const FIRST_VALUE: &[u8] = &[1];

const WHOLE_NUMBERS: [[u8; 2]; 2] = [[2, 3], [3, 4]];

fn sorts_alone(key: &[u8]) -> bool {
    let Some(payload) = key.get(1..9).and_then(|bytes| bytes.try_into().ok()) else {
        return true;
    };
    let payload = u64::from_be_bytes(payload);
    match key[0] {
        5 => payload != 1 << 63 && payload != !(1 << 63),
        8 => payload.abs_diff(1 << 63) < 1 << 53,
        _ => true,
    }
}

enum ColumnProbeMatch {
    None,
    Empty,
    Overflow,
    Matched {
        keys: Vec<Vec<u8>>,
        require_homogeneous_family: bool,
        may_lack: bool,
    },
}

fn encode_multi_probe_values(values: &[Value], probes_max: usize) -> ColumnProbeMatch {
    if values.is_empty() {
        return ColumnProbeMatch::Empty;
    }
    if values.len() > MULTI_PROBE_MAX_RAW_VALUES {
        return ColumnProbeMatch::Overflow;
    }
    let mut family: Option<u8> = None;
    let mut keys = Vec::with_capacity(values.len().min(probes_max.saturating_add(1)));
    for value in values {
        if !value_sorts_alone_for_covering(value) {
            return ColumnProbeMatch::None;
        }
        let Some(encoded) = encode_bound(value) else {
            return ColumnProbeMatch::None;
        };
        let Some(&tag) = encoded.first() else {
            return ColumnProbeMatch::None;
        };
        if !is_lossless_ordered_family(tag) {
            return ColumnProbeMatch::None;
        }
        match family {
            None => family = Some(tag),
            Some(expected) if expected != tag => return ColumnProbeMatch::None,
            Some(_) => {}
        }
        keys.push(encoded);
    }
    keys.sort_unstable();
    keys.dedup();
    if keys.len() > probes_max {
        return ColumnProbeMatch::Overflow;
    }
    assert!(!keys.is_empty(), "invariant: non-empty encoded IN keys");
    ColumnProbeMatch::Matched {
        keys,
        require_homogeneous_family: true,
        may_lack: false,
    }
}

fn extract_leaf_column_probes(column: &str, leaf: &Filter, probes_max: usize) -> ColumnProbeMatch {
    match leaf {
        Filter::Compare {
            field: FieldRef::TableColumn {
                column: candidate, ..
            },
            op: CompareOp::Eq,
            value,
        } if candidate == column => {
            if !value_sorts_alone_for_covering(value) {
                return ColumnProbeMatch::None;
            }
            let Some(key) = encode_bound(value) else {
                return ColumnProbeMatch::None;
            };
            if !key.first().copied().is_some_and(is_lossless_ordered_family) {
                return ColumnProbeMatch::None;
            }
            ColumnProbeMatch::Matched {
                keys: vec![key],
                require_homogeneous_family: true,
                may_lack: false,
            }
        }
        Filter::IsNull(FieldRef::TableColumn {
            column: candidate, ..
        }) if candidate == column => {
            let Some(key) = encode_bound(&Value::Null) else {
                return ColumnProbeMatch::None;
            };
            ColumnProbeMatch::Matched {
                keys: vec![key],
                require_homogeneous_family: false,
                may_lack: true,
            }
        }
        Filter::In {
            field: FieldRef::TableColumn {
                column: candidate, ..
            },
            values,
        } if candidate == column => encode_multi_probe_values(values, probes_max),
        Filter::Or(..) => {
            let Some((
                FieldRef::TableColumn {
                    column: candidate, ..
                },
                values,
            )) = equality_disjunction(leaf, MULTI_PROBE_MAX_RAW_VALUES)
            else {
                return ColumnProbeMatch::None;
            };
            if candidate != column {
                return ColumnProbeMatch::None;
            }
            encode_multi_probe_values(&values, probes_max)
        }
        _ => ColumnProbeMatch::None,
    }
}

fn extract_column_probes(column: &str, leaves: &[&Filter], probes_max: usize) -> ColumnProbeMatch {
    let mut best: Option<(Vec<Vec<u8>>, bool, bool)> = None;
    let mut saw_overflow = false;
    for leaf in leaves {
        match extract_leaf_column_probes(column, leaf, probes_max) {
            ColumnProbeMatch::None => {}
            ColumnProbeMatch::Empty => return ColumnProbeMatch::Empty,
            ColumnProbeMatch::Overflow => saw_overflow = true,
            ColumnProbeMatch::Matched {
                keys,
                require_homogeneous_family,
                may_lack,
            } => match best.as_mut() {
                None => best = Some((keys, require_homogeneous_family, may_lack)),
                Some((cur_keys, cur_hom, cur_lack)) => {
                    if *cur_hom != require_homogeneous_family || cur_keys[0][0] != keys[0][0] {
                        return ColumnProbeMatch::Empty;
                    }
                    cur_keys.retain(|key| keys.binary_search(key).is_ok());
                    if cur_keys.is_empty() {
                        return ColumnProbeMatch::Empty;
                    }
                    *cur_lack |= may_lack;
                }
            },
        }
    }
    match best {
        Some((keys, require_homogeneous_family, may_lack)) => ColumnProbeMatch::Matched {
            keys,
            require_homogeneous_family,
            may_lack,
        },
        None if saw_overflow => ColumnProbeMatch::Overflow,
        None => ColumnProbeMatch::None,
    }
}

fn tighter_lower(left: &Bound<Vec<u8>>, right: &Bound<Vec<u8>>) -> Bound<Vec<u8>> {
    match (left, right) {
        (Unbounded, other) | (other, Unbounded) => other.clone(),
        (Included(a), Included(b)) => {
            if b > a {
                Included(b.clone())
            } else {
                Included(a.clone())
            }
        }
        (Included(a), Excluded(b)) => {
            if b >= a {
                Excluded(b.clone())
            } else {
                Included(a.clone())
            }
        }
        (Excluded(a), Included(b)) => {
            if b > a {
                Included(b.clone())
            } else {
                Excluded(a.clone())
            }
        }
        (Excluded(a), Excluded(b)) => {
            if b > a {
                Excluded(b.clone())
            } else {
                Excluded(a.clone())
            }
        }
    }
}

fn tighter_upper(left: &Bound<Vec<u8>>, right: &Bound<Vec<u8>>) -> Bound<Vec<u8>> {
    match (left, right) {
        (Unbounded, other) | (other, Unbounded) => other.clone(),
        (Included(a), Included(b)) => {
            if b < a {
                Included(b.clone())
            } else {
                Included(a.clone())
            }
        }
        (Included(a), Excluded(b)) => {
            if b <= a {
                Excluded(b.clone())
            } else {
                Included(a.clone())
            }
        }
        (Excluded(a), Included(b)) => {
            if b < a {
                Included(b.clone())
            } else {
                Excluded(a.clone())
            }
        }
        (Excluded(a), Excluded(b)) => {
            if b < a {
                Excluded(b.clone())
            } else {
                Excluded(a.clone())
            }
        }
    }
}

pub(super) type EndsInVain = std::collections::HashMap<u64, u8>;

struct OrderedEndProbe {
    prefix: Vec<u8>,
    range: Range,
    prefix_families: Vec<ScopedFamily>,
    exhausted: bool,
}

pub(in crate::runtime) struct OrderedEnd {
    index: Arc<RuntimeBtreeIndex>,
    generation: u64,
    revision: u64,
    budget: PostingBudget,
    probes: Vec<OrderedEndProbe>,
    prefix_columns: usize,
    has_suffix: bool,
    ascending: bool,
    pub(in crate::runtime) start_at_limit: bool,
    pub(in crate::runtime) unmatched_max: usize,
    conditions: Option<u64>,
    filtered: bool,
    nulls_last: bool,
}

pub(in crate::runtime) struct EndRows {
    pub(in crate::runtime) ids: HashCandidates,
    pub(in crate::runtime) complete: bool,
    pub(in crate::runtime) exhausted: bool,
}

struct OrderedEndStep {
    probe_index: usize,
    range: Range,
    next_lower: Bound<Vec<u8>>,
    next_upper: Bound<Vec<u8>>,
}

enum Walk {
    Steps {
        steps: Vec<OrderedEndStep>,
        whole: bool,
    },
    Refused,
}

impl OrderedEnd {
    pub(in crate::runtime) fn index_name(&self) -> &str {
        &self.index.name
    }
    pub(in crate::runtime) fn current(&self) -> bool {
        let overlay = self.index.overlay.read();
        overlay.revision == self.revision
            && self.index.generation.load(Ordering::Acquire) == self.generation
    }
    pub(in crate::runtime) fn limit(&self) -> usize {
        self.budget.limit
    }
    pub(in crate::runtime) fn spent(&self) -> usize {
        self.budget.spent
    }
    pub(in crate::runtime) fn passes(&self) -> bool {
        let Some(conditions) = self.conditions else {
            return false;
        };
        let mut in_vain = self.index.ends_in_vain.lock();
        let Some(pages) = in_vain.get_mut(&conditions) else {
            return false;
        };
        *pages -= 1;
        if *pages == 0 {
            in_vain.remove(&conditions);
        }
        true
    }
    pub(in crate::runtime) fn looked_in_vain(&self) {
        if let Some(conditions) = self.conditions {
            let mut in_vain = self.index.ends_in_vain.lock();
            if in_vain.len() >= CONDITIONS_KEPT_MAX {
                in_vain.clear();
            }
            in_vain.insert(conditions, PAGES_WITHOUT_LOOKUP);
        }
    }
    pub(in crate::runtime) fn promises(
        &self,
        matches: usize,
        wanted: usize,
        target: usize,
    ) -> bool {
        matches >= 2
            && matches.saturating_mul(target.min(self.budget.limit))
                >= wanted.saturating_mul(self.budget.spent)
    }
    pub(in crate::runtime) fn reserve(
        &self,
        bytes: usize,
    ) -> Option<crate::runtime::memory_admission::QueryBufferReservation> {
        RedDBRuntime {
            inner: self.index.runtime.upgrade()?,
            background_tasks: None,
        }
        .try_reserve_query_buffer_for_result(bytes)
    }
    fn order_key_of<'a>(&self, key: &'a [u8], prefix_len: usize) -> Option<&'a [u8]> {
        let suffix = key.get(prefix_len..)?;
        if !self.has_suffix {
            return Some(suffix);
        }
        let len = encoded_prefix_len(suffix, 1)?;
        suffix.get(..len)
    }
    pub(in crate::runtime) fn read(&mut self, target: usize) -> Option<EndRows> {
        let runtime = RedDBRuntime {
            inner: self.index.runtime.upgrade()?,
            background_tasks: None,
        };
        let store = runtime.db().store();
        let manager = store.get_collection(&self.index.collection)?;
        let wanted = target.checked_sub(self.budget.spent)?;
        if wanted == 0 || target > self.budget.limit || !self.current() {
            return None;
        }
        let walk = self.walk(&store, &manager, wanted).ok()?;
        let Walk::Steps { steps, whole } = walk else {
            return None;
        };
        let before = self.budget.spent;
        let ids = if steps.len() == 1 {
            self.index
                .lookup_with_rows(
                    &steps[0].range,
                    false,
                    false,
                    &std::cell::Cell::new(false),
                    None,
                    None,
                    Some(&mut self.budget),
                )
                .ok()??
        } else {
            let mut merged_ids: Vec<EntityId> = Vec::new();
            let mut guards: Vec<HashCandidates> = Vec::with_capacity(steps.len());
            for step in &steps {
                if !step.range.admits_a_key() {
                    continue;
                }
                let found = self
                    .index
                    .lookup_with_rows(
                        &step.range,
                        false,
                        false,
                        &std::cell::Cell::new(false),
                        None,
                        None,
                        Some(&mut self.budget),
                    )
                    .ok()??;
                if !found.is_empty() {
                    if merged_ids.try_reserve(found.len()).is_err() {
                        return None;
                    }
                    merged_ids.extend_from_slice(&found);
                    guards.push(found);
                }
            }
            merged_ids.sort_unstable();
            HashCandidates::owned(merged_ids, Box::new(guards))
        };
        if !self.current() {
            return None;
        }
        if !whole {
            if self.budget.spent == before {
                return None;
            }
            for step in steps {
                let probe = &mut self.probes[step.probe_index];
                probe.range.lower = step.next_lower;
                probe.range.upper = step.next_upper;
                probe.exhausted =
                    !admits_a_key(as_slices(&probe.range.lower), as_slices(&probe.range.upper));
            }
        } else {
            for probe in &mut self.probes {
                probe.exhausted = true;
            }
        }
        Some(EndRows {
            ids,
            complete: whole && (self.filtered || !self.nulls_last),
            exhausted: whole,
        })
    }
    #[cfg(test)]
    pub(in crate::runtime) fn invalidate_for_test(&self) {
        self.index.generation.fetch_add(1, Ordering::AcqRel);
    }
    // Sketch: K <= 64 probes x (1 B-tree seek + <= wanted postings) merges K sorted prefixes
    // to a single shared order-column tie boundary, bounding heap fetches to O(top + ties).
    fn walk(
        &self,
        store: &crate::storage::unified::UnifiedStore,
        manager: &crate::storage::unified::SegmentManager,
        wanted: usize,
    ) -> Result<Walk, StoreError> {
        let Some(published) = self.index.postings(store, manager, false) else {
            return Ok(Walk::Refused);
        };
        let mut posting = [0; SECONDARY_KEY_BYTES_MAX];
        if self.prefix_columns > 0 && RuntimeBtreeIndex::has_unfiled_row(&published, &mut posting)?
        {
            return Ok(Walk::Refused);
        }
        let mut shared_family: Option<u8> = None;
        let mut probe_published: Vec<(usize, Vec<(Vec<u8>, EntityId)>, bool)> =
            Vec::with_capacity(self.probes.len());
        for (probe_index, probe) in self.probes.iter().enumerate() {
            if probe.exhausted {
                continue;
            }
            let (lower, upper) = (as_slices(&probe.range.lower), as_slices(&probe.range.upper));
            if !admits_a_key(lower, upper) {
                if self.probes.len() == 1 {
                    return Ok(Walk::Refused);
                }
                continue;
            }
            let prefix_len = probe.prefix.len();
            if prefix_len + 1 > SECONDARY_KEY_BYTES_MAX {
                return Ok(Walk::Refused);
            }
            let mut prefix_first = Vec::with_capacity(prefix_len + 1);
            prefix_first.extend_from_slice(&probe.prefix);
            prefix_first.push(FIRST_VALUE[0]);
            let prefix_upper_owned = (prefix_len > 0)
                .then(|| successor(probe.prefix.clone()))
                .flatten();
            let prefix_upper: Bound<&[u8]> = prefix_upper_owned
                .as_deref()
                .map(Excluded)
                .unwrap_or(Unbounded);
            let null_lower: Bound<&[u8]> = if prefix_len == 0 {
                Unbounded
            } else {
                Included(probe.prefix.as_slice())
            };
            let family = published
                .ordered_range(Included(prefix_first.as_slice()), prefix_upper)?
                .next_posting(&mut posting)?
                .and_then(|(length, _)| posting.get(..length)?.get(prefix_len).copied());
            if let Some(tag) = family {
                if !SORTED_FAMILIES.contains(&tag) {
                    return Ok(Walk::Refused);
                }
                if *shared_family.get_or_insert(tag) != tag {
                    return Ok(Walk::Refused);
                }
                let mut next_family = Vec::with_capacity(prefix_len + 1);
                next_family.extend_from_slice(&probe.prefix);
                next_family.push(tag + 1);
                let mut others =
                    published.ordered_range(Included(next_family.as_slice()), prefix_upper)?;
                if others.next_posting(&mut posting)?.is_some() {
                    return Ok(Walk::Refused);
                }
            }
            if !self.nulls_last {
                let mut nulls =
                    published.ordered_range(null_lower, Excluded(prefix_first.as_slice()))?;
                if nulls.next_posting(&mut posting)?.is_some() {
                    return Ok(Walk::Refused);
                }
            }
            let (postings, all) = if self.ascending {
                let mut postings = Vec::new();
                let mut cursor = published.ordered_range(lower, upper)?;
                let mut next = cursor.next_posting(&mut posting)?;
                while let Some((length, entity_id)) = next {
                    if postings.len() == wanted {
                        break;
                    }
                    postings.push((posting[..length].to_vec(), entity_id));
                    next = cursor.next_posting(&mut posting)?;
                }
                (postings, next.is_none())
            } else {
                published.highest_postings(lower, upper, wanted)?
            };
            probe_published.push((probe_index, postings, all));
        }
        drop(published);
        if probe_published.is_empty() {
            return Ok(Walk::Refused);
        }
        let overlay = self.index.overlay.read();
        if !overlay.scan_required.is_empty() {
            return Ok(Walk::Refused);
        }
        if !self.nulls_last && !self.filtered && self.index.misses_rows(&[self.prefix_columns]) {
            return Ok(Walk::Refused);
        }
        let mut pub_bound: Option<Vec<u8>> = None;
        let mut order_keys: Vec<Vec<u8>> = Vec::new();
        for &(probe_index, ref postings, all) in &probe_published {
            let probe = &self.probes[probe_index];
            let prefix_len = probe.prefix.len();
            let (lower, upper) = (as_slices(&probe.range.lower), as_slices(&probe.range.upper));
            let mut prefix_first = Vec::with_capacity(prefix_len + 1);
            prefix_first.extend_from_slice(&probe.prefix);
            prefix_first.push(FIRST_VALUE[0]);
            let prefix_upper_owned = (prefix_len > 0)
                .then(|| successor(probe.prefix.clone()))
                .flatten();
            let prefix_upper: Bound<&[u8]> = prefix_upper_owned
                .as_deref()
                .map(Excluded)
                .unwrap_or(Unbounded);
            let null_lower: Bound<&[u8]> = if prefix_len == 0 {
                Unbounded
            } else {
                Included(probe.prefix.as_slice())
            };
            if !self.nulls_last {
                let mut nulls = overlay
                    .postings
                    .range::<[u8], _>((null_lower, Excluded(prefix_first.as_slice())));
                if nulls.next().is_some() {
                    return Ok(Walk::Refused);
                }
            }
            let mut values = overlay
                .postings
                .range::<[u8], _>((Included(prefix_first.as_slice()), prefix_upper));
            for (key, _) in [values.next(), values.next_back()].into_iter().flatten() {
                let Some(&tag) = key.get(prefix_len) else {
                    return Ok(Walk::Refused);
                };
                if *shared_family.get_or_insert(tag) != tag || !SORTED_FAMILIES.contains(&tag) {
                    return Ok(Walk::Refused);
                }
            }
            let compared = probe
                .range
                .families
                .iter()
                .find(|scope| scope.prefix.len() == prefix_len)
                .map(|scope| scope.family);
            if compared
                .is_some_and(|compared| shared_family.is_some_and(|family| family != compared))
            {
                return Ok(Walk::Refused);
            }
            if !all {
                let Some((last_key, _)) = postings.last() else {
                    return Ok(Walk::Refused);
                };
                let Some(last_order) = self.order_key_of(last_key, prefix_len) else {
                    return Ok(Walk::Refused);
                };
                let replace = match pub_bound.as_deref() {
                    None => true,
                    Some(current) => {
                        if self.ascending {
                            last_order < current
                        } else {
                            last_order > current
                        }
                    }
                };
                if replace {
                    pub_bound = Some(last_order.to_vec());
                }
            }
            for (key, entity_id) in postings {
                if !overlay.touched.contains_key(entity_id) {
                    let Some(order_key) = self.order_key_of(key, prefix_len) else {
                        return Ok(Walk::Refused);
                    };
                    order_keys.push(order_key.to_vec());
                }
            }
            let live = overlay.postings.range::<[u8], _>((lower, upper));
            let mut taken = 0usize;
            if self.ascending {
                for (key, ids) in live {
                    if taken >= wanted {
                        break;
                    }
                    let Some(order_key) = self.order_key_of(key, prefix_len) else {
                        return Ok(Walk::Refused);
                    };
                    let count = ids.len().min(wanted - taken);
                    order_keys.extend(std::iter::repeat_n(order_key.to_vec(), count));
                    taken += count;
                }
            } else {
                for (key, ids) in live.rev() {
                    if taken >= wanted {
                        break;
                    }
                    let Some(order_key) = self.order_key_of(key, prefix_len) else {
                        return Ok(Walk::Refused);
                    };
                    let count = ids.len().min(wanted - taken);
                    order_keys.extend(std::iter::repeat_n(order_key.to_vec(), count));
                    taken += count;
                }
            }
        }
        drop(overlay);
        if !self.current() {
            return Ok(Walk::Refused);
        }
        if self.ascending {
            order_keys.sort_unstable();
        } else {
            order_keys.sort_unstable_by(|left, right| right.cmp(left));
        }
        let mut last = pub_bound;
        if order_keys.len() >= wanted {
            let key = order_keys.swap_remove(wanted - 1);
            let first = last.as_ref().is_none_or(|current| {
                if self.ascending {
                    key < *current
                } else {
                    key > *current
                }
            });
            if first {
                last = Some(key);
            }
        }
        let Some(cut_order_key) = last else {
            let mut steps = Vec::with_capacity(probe_published.len());
            for (probe_index, _, _) in probe_published {
                let probe = &self.probes[probe_index];
                steps.push(OrderedEndStep {
                    probe_index,
                    range: Range {
                        lower: probe.range.lower.clone(),
                        upper: probe.range.upper.clone(),
                        families: probe.prefix_families.clone(),
                        matched_columns: self.prefix_columns + 1,
                        order_start: self.prefix_columns,
                        range_column: true,
                        may_lack: probe.range.may_lack.clone(),
                    },
                    next_lower: Unbounded,
                    next_upper: Unbounded,
                });
            }
            return Ok(Walk::Steps { steps, whole: true });
        };
        if !sorts_alone(&cut_order_key) {
            return Ok(Walk::Refused);
        }
        let mut steps = Vec::with_capacity(probe_published.len());
        for (probe_index, _, _) in probe_published {
            let probe = &self.probes[probe_index];
            if probe.prefix.len().saturating_add(cut_order_key.len()) > SECONDARY_KEY_BYTES_MAX {
                return Ok(Walk::Refused);
            }
            let mut full_cut = Vec::with_capacity(probe.prefix.len() + cut_order_key.len());
            full_cut.extend_from_slice(&probe.prefix);
            full_cut.extend_from_slice(&cut_order_key);
            let (step_lower, step_upper, next_lower, next_upper) = if self.ascending {
                if self.has_suffix {
                    let Some(after) = successor(full_cut) else {
                        return Ok(Walk::Refused);
                    };
                    (
                        probe.range.lower.clone(),
                        tighter_upper(&probe.range.upper, &Excluded(after.clone())),
                        tighter_lower(&probe.range.lower, &Included(after)),
                        probe.range.upper.clone(),
                    )
                } else {
                    (
                        probe.range.lower.clone(),
                        tighter_upper(&probe.range.upper, &Included(full_cut.clone())),
                        tighter_lower(&probe.range.lower, &Excluded(full_cut)),
                        probe.range.upper.clone(),
                    )
                }
            } else {
                (
                    tighter_lower(&probe.range.lower, &Included(full_cut.clone())),
                    probe.range.upper.clone(),
                    probe.range.lower.clone(),
                    tighter_upper(&probe.range.upper, &Excluded(full_cut)),
                )
            };
            steps.push(OrderedEndStep {
                probe_index,
                range: Range {
                    lower: step_lower,
                    upper: step_upper,
                    families: probe.prefix_families.clone(),
                    matched_columns: self.prefix_columns + 1,
                    order_start: self.prefix_columns,
                    range_column: true,
                    may_lack: probe.range.may_lack.clone(),
                },
                next_lower,
                next_upper,
            });
        }
        Ok(Walk::Steps {
            steps,
            whole: false,
        })
    }
}

impl RuntimeBtreeIndex {
    fn highest_whole_number(
        &self,
        store: &crate::storage::unified::UnifiedStore,
        manager: &crate::storage::unified::SegmentManager,
    ) -> Result<Option<i64>, StoreError> {
        for _ in 0..UNFENCED_ATTEMPTS {
            let generation = self.generation.load(Ordering::Acquire);
            let Some(published) = self.postings(store, manager, false) else {
                return Ok(None);
            };
            if Self::has_unfiled_row(&published, &mut [0; SECONDARY_KEY_BYTES_MAX])? {
                return Ok(None);
            }
            let mut keys = Vec::new();
            for family in WHOLE_NUMBERS {
                let (lower, upper) = (Included(&family[..1]), Excluded(&family[1..]));
                let (last, _) = published.highest_postings(lower, upper, 1)?;
                keys.extend(last.into_iter().map(|(key, _)| key));
            }
            drop(published);
            let overlay = self.overlay.read();
            if !overlay.scan_required.is_empty() {
                return Ok(None);
            }
            for family in WHOLE_NUMBERS {
                let bounds = (Included(&family[..1]), Excluded(&family[1..]));
                let last = overlay.postings.range::<[u8], _>(bounds).next_back();
                keys.extend(last.map(|(key, _)| key.clone()));
            }
            drop(overlay);
            if self.generation.load(Ordering::Acquire) != generation {
                continue;
            }
            let number = |key: Vec<u8>| {
                let bytes = key.get(1..9)?.try_into().ok()?;
                Some((u64::from_be_bytes(bytes) ^ (1 << 63)) as i64)
            };
            let highest = keys.into_iter().filter_map(number).max();
            return Ok(Some(highest.unwrap_or(0).max(0)));
        }
        Ok(None)
    }
    fn names_at_most(
        &self,
        store: &crate::storage::unified::UnifiedStore,
        manager: &crate::storage::unified::SegmentManager,
        range: &Range,
        postings_max: usize,
    ) -> Result<bool, StoreError> {
        let (lower, upper) = (as_slices(&range.lower), as_slices(&range.upper));
        let Some(published) = self.postings(store, manager, false) else {
            return Ok(true);
        };
        if !admits_a_key(lower, upper) {
            return Ok(true);
        }
        let mut counted = 0;
        let mut posting = [0; SECONDARY_KEY_BYTES_MAX];
        let mut cursor = published.ordered_range(lower, upper)?;
        while counted <= postings_max && cursor.next_posting(&mut posting)?.is_some() {
            counted += 1;
        }
        let overlay = self.overlay.read();
        for (_, ids) in overlay.postings.range::<[u8], _>((lower, upper)) {
            if counted > postings_max {
                break;
            }
            counted += ids.len();
        }
        Ok(counted <= postings_max)
    }
}

struct OrderedEndCandidate {
    index: Arc<RuntimeBtreeIndex>,
    probes: Vec<OrderedEndProbe>,
    prefix_columns: usize,
    has_suffix: bool,
    order_filtered: bool,
    order_range_family: Option<u8>,
    residual_filter: Option<Filter>,
    residual_filter_columns: BTreeSet<String>,
}

fn build_ordered_end_probes(
    columns: &[String],
    prefix_columns: usize,
    filter: Option<&Filter>,
    filter_columns: &BTreeSet<String>,
) -> Option<(Vec<OrderedEndProbe>, bool, Option<u8>, Vec<usize>)> {
    let order_col = columns.get(prefix_columns)?;
    let has_suffix = prefix_columns + 1 < columns.len();
    let leaves = match filter {
        Some(filter) => conjuncts(filter)?,
        None => Vec::new(),
    };
    let mut prefix_rows: Vec<(Vec<u8>, Vec<ScopedFamily>)> = vec![(Vec::new(), Vec::new())];
    let mut may_lack = Vec::new();
    for (pos, column) in columns.iter().take(prefix_columns).enumerate() {
        let ColumnProbeMatch::Matched {
            keys,
            require_homogeneous_family,
            may_lack: col_may_lack,
        } = extract_column_probes(column, &leaves, ORDERED_END_IN_MAX_PROBES)
        else {
            return None;
        };
        let next_count = prefix_rows.len().checked_mul(keys.len())?;
        if next_count > ORDERED_END_IN_MAX_PROBES {
            return None;
        }
        if col_may_lack {
            may_lack.push(pos);
        }
        let mut next_rows = Vec::with_capacity(next_count);
        for (prefix, families) in &prefix_rows {
            for key in &keys {
                if prefix.len().saturating_add(key.len()).saturating_add(1)
                    > SECONDARY_KEY_BYTES_MAX
                {
                    return None;
                }
                let mut joined = Vec::with_capacity(prefix.len() + key.len());
                joined.extend_from_slice(prefix);
                joined.extend_from_slice(key);
                let mut next_families = families.clone();
                if require_homogeneous_family {
                    next_families.push(ScopedFamily {
                        prefix: prefix.clone(),
                        family: key[0],
                    });
                }
                next_rows.push((joined, next_families));
            }
        }
        assert!(
            next_rows
                .windows(2)
                .all(|pair| pair[0].0 < pair[1].0 && !pair[1].0.starts_with(&pair[0].0)),
            "invariant: OrderedEnd probes must be strictly sorted and disjoint"
        );
        prefix_rows = next_rows;
    }
    if has_suffix {
        may_lack.extend(prefix_columns + 1..columns.len());
    }
    let order_range = narrowed_range_for_column(&leaves, order_col, false);
    let order_filtered = order_range.is_some();
    if !order_filtered && filter_columns.contains(order_col) {
        return None;
    }
    let order_range_family = order_range.as_ref().map(|r| r.families[0].family);
    let mut probes = Vec::with_capacity(prefix_rows.len());
    for (prefix, prefix_families) in prefix_rows {
        let mut families = prefix_families.clone();
        let (lower, upper) = if let Some(ref range) = order_range {
            let fam = range.families[0].family;
            if fam != ANY_NON_NULL_FAMILY {
                families.push(ScopedFamily {
                    prefix: prefix.clone(),
                    family: fam,
                });
            }
            let (mut lo, hi) = bounds_below(&prefix, range, has_suffix)?;
            if prefix_columns == 0 && matches!(lo, Unbounded) {
                lo = Included(FIRST_VALUE.to_vec());
            }
            (lo, hi)
        } else if prefix_columns == 0 {
            (Included(FIRST_VALUE.to_vec()), Unbounded)
        } else {
            let mut first_value = Vec::with_capacity(prefix.len() + 1);
            first_value.extend_from_slice(&prefix);
            first_value.push(FIRST_VALUE[0]);
            let upper = successor(prefix.clone()).map(Excluded).unwrap_or(Unbounded);
            (Included(first_value), upper)
        };
        probes.push(OrderedEndProbe {
            prefix,
            range: Range {
                lower,
                upper,
                families,
                matched_columns: if order_filtered {
                    prefix_columns + 1
                } else {
                    prefix_columns.max(1)
                },
                order_start: prefix_columns,
                range_column: true,
                may_lack: may_lack.clone(),
            },
            prefix_families,
            exhausted: false,
        });
    }
    Some((probes, order_filtered, order_range_family, may_lack))
}

fn filter_leaves_all_covered(
    filter: &Filter,
    prefix_cols: &[String],
    order_col: &str,
    order_filtered: bool,
) -> bool {
    let Some(leaves) = conjuncts(filter) else {
        return false;
    };
    leaves.iter().all(|leaf| {
        if prefix_cols.iter().any(|col| {
            matches!(
                extract_leaf_column_probes(col, leaf, ORDERED_END_IN_MAX_PROBES),
                ColumnProbeMatch::Matched { .. }
            )
        }) {
            return true;
        }
        order_filtered && Range::from_filter(leaf).is_some_and(|(col, _)| col == order_col)
    })
}

impl IndexStore {
    pub(in crate::runtime) fn highest_whole_number(
        &self,
        store: &crate::storage::unified::UnifiedStore,
        collection: &str,
        column: &str,
    ) -> Option<i64> {
        let paged = self
            .paged_btrees
            .read()
            .values()
            .find(|index| {
                index.collection == collection
                    && index.projection.predicate.is_none()
                    && index.projection.columns == [column]
                    && !index.projection.is_document
            })
            .cloned();
        let highest = match paged {
            Some(index) => {
                let manager = store.get_collection(collection)?;
                index.highest_whole_number(store, &manager).ok()??
            }
            None => self.sorted.highest_whole_number(collection, column)?,
        };
        self.collection_indexes_queryable(collection)
            .then_some(highest)
    }
    pub(in crate::runtime) fn ordered_end(
        &self,
        manager: &crate::storage::unified::SegmentManager,
        store: &crate::storage::unified::UnifiedStore,
        collection: &str,
        order: (&str, bool, bool),
        filter: Option<&Filter>,
        filter_columns: &BTreeSet<String>,
    ) -> Option<OrderedEnd> {
        let (column, ascending, nulls_first) = order;
        if !self.has_paged_btrees.load(Ordering::Acquire) {
            return None;
        }
        let chosen = self
            .paged_btrees
            .read()
            .values()
            .filter_map(|index| {
                if index.collection != collection
                    || index.projection.is_document
                    || index
                        .projection
                        .columns
                        .iter()
                        .any(|col| index.projection.uuid_columns.iter().any(|uuid| uuid == col))
                {
                    return None;
                }
                let (residual_filter, residual_filter_columns) =
                    if let Some(pred) = &index.projection.predicate {
                        if !crate::runtime::partial_index::query_implies_index_predicate(
                            filter,
                            pred.filter.as_ref(),
                        ) {
                            return None;
                        }
                        let stripped = crate::runtime::partial_index::strip_implied_conjuncts(
                            filter,
                            pred.filter.as_ref(),
                        );
                        let mut cols = BTreeSet::new();
                        if let Some(ref f) = stripped {
                            crate::runtime::authz::policy_columns::collect_filter_columns(
                                f, collection, None, &mut cols,
                            );
                        }
                        (stripped, cols)
                    } else {
                        (filter.cloned(), filter_columns.clone())
                    };
                let eff_filter = residual_filter.as_ref();
                let prefix_columns = index
                    .projection
                    .columns
                    .iter()
                    .position(|col| col == column)?;
                if prefix_columns > 0 && eff_filter.is_none() {
                    return None;
                }
                let (probes, order_filtered, order_range_family, may_lack) =
                    build_ordered_end_probes(
                        &index.projection.columns,
                        prefix_columns,
                        eff_filter,
                        &residual_filter_columns,
                    )?;
                if !may_lack.is_empty() && index.misses_rows(&may_lack) {
                    return None;
                }
                let has_suffix = prefix_columns + 1 < index.projection.columns.len();
                Some(OrderedEndCandidate {
                    index: Arc::clone(index),
                    probes,
                    prefix_columns,
                    has_suffix,
                    order_filtered,
                    order_range_family,
                    residual_filter,
                    residual_filter_columns,
                })
            })
            .min_by(|left, right| {
                right
                    .prefix_columns
                    .cmp(&left.prefix_columns)
                    .then_with(|| left.probes.len().cmp(&right.probes.len()))
                    .then_with(|| right.order_filtered.cmp(&left.order_filtered))
                    .then_with(|| {
                        right
                            .index
                            .projection
                            .predicate
                            .is_some()
                            .cmp(&left.index.projection.predicate.is_some())
                    })
                    .then_with(|| {
                        left.index
                            .projection
                            .columns
                            .len()
                            .cmp(&right.index.projection.columns.len())
                    })
                    .then_with(|| left.index.name.cmp(&right.index.name))
            })?;
        let OrderedEndCandidate {
            index,
            probes,
            prefix_columns,
            has_suffix,
            order_filtered,
            order_range_family,
            residual_filter,
            residual_filter_columns,
        } = chosen;
        let constrained_columns = &index.projection.columns[..=prefix_columns];
        if let Some(filter) = filter {
            let others: Vec<_> = self
                .registry
                .read()
                .values()
                .filter(|other| {
                    other.collection == collection
                        && other.name != index.name
                        && other.predicate_implied_by(Some(filter))
                        && other.columns.iter().any(|name| {
                            residual_filter_columns.contains(name)
                                && !constrained_columns.iter().any(|covered| covered == name)
                        })
                })
                .map(|other| other.name.clone())
                .collect();
            let choices = if others.is_empty() {
                Vec::new()
            } else {
                self.paged_btree_choices(collection, filter)
            };
            for other in others {
                let (other, range) = choices.iter().find(|(choice, _)| choice.name == other)?;
                let few = manager.count() / FEW_ROWS;
                if other.names_at_most(store, manager, range, few).ok()? {
                    return None;
                }
            }
        }
        let filtered = order_filtered;
        let nulls_excluded = order_filtered && order_range_family == Some(ANY_NON_NULL_FAMILY);
        let revision = index.overlay.read().revision;
        let (residual, start_at_limit) = if prefix_columns == 0 {
            let start_at_limit = !ascending
                && match residual_filter.as_ref() {
                    None => true,
                    Some(Filter::Compare {
                        op: CompareOp::Lt, ..
                    }) => filtered,
                    _ => false,
                };
            let residual = residual_filter.is_some()
                && !(filtered && residual_filter_columns.iter().all(|name| name == column));
            (residual, start_at_limit)
        } else {
            let all_covered = residual_filter.as_ref().is_none_or(|f| {
                filter_leaves_all_covered(
                    f,
                    &index.projection.columns[..prefix_columns],
                    column,
                    order_filtered,
                )
            });
            (!all_covered, !ascending && all_covered)
        };
        let unmatched_max = if residual {
            manager.count() / ROWS_PER_LOOKUP_WITHOUT_MATCH
        } else {
            usize::MAX
        };
        let conditions = residual.then(|| {
            let mut hasher = DefaultHasher::new();
            (&residual_filter_columns, ascending).hash(&mut hasher);
            hasher.finish()
        });
        Some(OrderedEnd {
            conditions,
            generation: index.generation.load(Ordering::Acquire),
            revision,
            budget: PostingBudget {
                limit: candidates_max(manager.count(), false),
                spent: 0,
            },
            index,
            probes,
            prefix_columns,
            has_suffix,
            ascending,
            start_at_limit,
            unmatched_max,
            filtered,
            nulls_last: if filtered {
                nulls_excluded
            } else {
                !nulls_first
            },
        })
    }
}

const COVERING_MAX_OVERLAY_TOUCHED: usize = 1_024;
const COVERING_MAX_POSTINGS_VISITED: usize = 250_000;
const COVERING_MAX_TIE_GROUP_ROWS: usize = 4_096;
const COVERING_DESC_BATCH_MIN: usize = 16;
const COVERING_DESC_BATCH_INIT_MAX: usize = 512;
const COVERING_DESC_BATCH_MAX: usize = 4_096;
const COVERING_MERGE_DESC_BATCH_INIT_MAX: usize = 64;

#[derive(Clone)]
struct CoveringProbeSegment {
    exact_prefix: Vec<u8>,
    lower: Bound<Vec<u8>>,
    upper: Bound<Vec<u8>>,
}

struct CoveringProbePlan {
    probes: Vec<CoveringProbeSegment>,
    families: Vec<ScopedFamily>,
    matched_cols: usize,
    exact_cols: usize,
    order_start: usize,
    has_range_col: bool,
    range_family: Option<u8>,
    multi_col_positions: Vec<usize>,
}

#[derive(Clone, Copy)]
enum CoveringMode {
    Ordered {
        ascending: bool,
        nulls_first: bool,
        order_col_start: usize,
    },
    OrderedPrefixProbes {
        ascending: bool,
        order_col_start: usize,
    },
    OrderedMultiProbeMerge {
        ascending: bool,
        nulls_first: bool,
        order_col_start: usize,
    },
    UnorderedRange,
    UnalignedRange,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum VisitControl {
    Continue,
    Stop,
    Refused,
}

fn covering_range_from_filter(filter: &Filter) -> Option<(&str, Range)> {
    let (field, lower, upper, family) = match filter {
        Filter::IsNotNull(field) => (field, Included(vec![1]), Unbounded, ANY_NON_NULL_FAMILY),
        Filter::Between { field, low, high } => {
            if !value_sorts_alone_for_covering(low) || !value_sorts_alone_for_covering(high) {
                return None;
            }
            let low = encode_bound(low)?;
            let high = encode_bound(high)?;
            if low[0] != high[0] || !is_lossless_ordered_family(low[0]) {
                return None;
            }
            let family = low[0];
            (field, Included(low), Included(high), family)
        }
        Filter::Compare { field, op, value } => {
            if !value_sorts_alone_for_covering(value) {
                return None;
            }
            let key = encode_bound(value)?;
            let family = key[0];
            if !is_lossless_ordered_family(family) {
                return None;
            }
            let (lower, upper) = match op {
                CompareOp::Lt => (Included(vec![1]), Excluded(key)),
                CompareOp::Le => (Included(vec![1]), Included(key)),
                CompareOp::Gt => (Included(successor(key)?), Unbounded),
                CompareOp::Ge => (Included(key), Unbounded),
                _ => return None,
            };
            (field, lower, upper, family)
        }
        _ => return None,
    };
    let FieldRef::TableColumn { column, .. } = field else {
        return None;
    };
    Some((
        column,
        Range {
            lower,
            upper,
            families: vec![ScopedFamily {
                prefix: Vec::new(),
                family,
            }],
            matched_columns: 1,
            order_start: 0,
            range_column: true,
            may_lack: Vec::new(),
        },
    ))
}

fn covering_narrow_range(mut left: Range, right: Range) -> Range {
    if left.families[0].family == ANY_NON_NULL_FAMILY {
        return right;
    }
    if right.families[0].family == ANY_NON_NULL_FAMILY {
        return left;
    }
    if left.families[0].family != right.families[0].family {
        return left;
    }
    fn lower_rank(bound: &Bound<Vec<u8>>) -> Option<(&[u8], bool)> {
        match bound {
            Bound::Unbounded => None,
            Bound::Included(key) => Some((key.as_slice(), false)),
            Bound::Excluded(key) => Some((key.as_slice(), true)),
        }
    }
    fn upper_rank(bound: &Bound<Vec<u8>>) -> Option<(&[u8], bool)> {
        match bound {
            Bound::Unbounded => None,
            Bound::Included(key) => Some((key.as_slice(), true)),
            Bound::Excluded(key) => Some((key.as_slice(), false)),
        }
    }
    let take_right_lower = match (lower_rank(&left.lower), lower_rank(&right.lower)) {
        (Some(mine), Some(theirs)) => theirs > mine,
        (None, Some(_)) => true,
        _ => false,
    };
    let take_right_upper = match (upper_rank(&left.upper), upper_rank(&right.upper)) {
        (Some(mine), Some(theirs)) => theirs < mine,
        (None, Some(_)) => true,
        _ => false,
    };
    if take_right_lower {
        left.lower = right.lower;
    }
    if take_right_upper {
        left.upper = right.upper;
    }
    left
}

impl CoveringProbePlan {
    fn for_index(columns: &[String], filter: Option<&Filter>) -> Option<Self> {
        if columns.is_empty() {
            return None;
        }
        let leaves = match filter {
            Some(filter) => conjuncts(filter)?,
            None => Vec::new(),
        };
        let mut prefixes: Vec<Vec<u8>> = vec![Vec::new()];
        let mut families = Vec::new();
        let mut exact_cols = 0usize;
        let mut multi_col_positions = Vec::new();
        for (col_pos, column) in columns.iter().enumerate() {
            match extract_column_probes(column, &leaves, COVERING_IN_MAX_PROBES) {
                ColumnProbeMatch::Empty | ColumnProbeMatch::Overflow => return None,
                ColumnProbeMatch::None => break,
                ColumnProbeMatch::Matched {
                    keys,
                    require_homogeneous_family,
                    ..
                } => {
                    let next_count = prefixes.len().checked_mul(keys.len())?;
                    if next_count > COVERING_IN_MAX_PROBES {
                        return None;
                    }
                    if require_homogeneous_family {
                        let family = keys[0][0];
                        for prefix in &prefixes {
                            families.push(ScopedFamily {
                                prefix: prefix.clone(),
                                family,
                            });
                        }
                    }
                    let mut next_prefixes = Vec::with_capacity(next_count);
                    for prefix in &prefixes {
                        for key in &keys {
                            if prefix.len().saturating_add(key.len()) > SECONDARY_KEY_BYTES_MAX {
                                return None;
                            }
                            let mut joined = Vec::with_capacity(prefix.len() + key.len());
                            joined.extend_from_slice(prefix);
                            joined.extend_from_slice(key);
                            next_prefixes.push(joined);
                        }
                    }
                    assert!(
                        next_prefixes
                            .windows(2)
                            .all(|pair| pair[0] < pair[1] && !pair[1].starts_with(&pair[0])),
                        "invariant: covering probe prefixes must be strictly sorted and disjoint"
                    );
                    if keys.len() > 1 {
                        multi_col_positions.push(col_pos);
                    }
                    prefixes = next_prefixes;
                    exact_cols += 1;
                }
            }
        }
        let trailing_range = columns.get(exact_cols).and_then(|range_column| {
            leaves
                .iter()
                .filter_map(|leaf| {
                    let (col, range) = covering_range_from_filter(leaf)?;
                    (col == range_column).then_some(range)
                })
                .reduce(covering_narrow_range)
        });
        if let Some(range) = trailing_range {
            let family = range.families[0].family;
            if family != ANY_NON_NULL_FAMILY {
                for prefix in &prefixes {
                    families.push(ScopedFamily {
                        prefix: prefix.clone(),
                        family,
                    });
                }
            }
            let has_suffix = exact_cols + 1 < columns.len();
            let mut probes = Vec::with_capacity(prefixes.len());
            for prefix in prefixes {
                let (lower, mut upper) = bounds_below_typed(&prefix, &range, has_suffix)?;
                if prefix.is_empty() && matches!(upper, Unbounded) {
                    upper = Excluded(vec![SCAN_REQUIRED]);
                }
                probes.push(CoveringProbeSegment {
                    exact_prefix: prefix,
                    lower,
                    upper,
                });
            }
            return Some(Self {
                probes,
                families,
                matched_cols: exact_cols + 1,
                exact_cols,
                order_start: exact_cols,
                has_range_col: true,
                range_family: Some(family),
                multi_col_positions,
            });
        }
        if exact_cols > 0 {
            let mut probes = Vec::with_capacity(prefixes.len());
            for prefix in prefixes {
                let upper = successor(prefix.clone()).map(Excluded).unwrap_or(Unbounded);
                probes.push(CoveringProbeSegment {
                    exact_prefix: prefix.clone(),
                    lower: Included(prefix),
                    upper,
                });
            }
            return Some(Self {
                probes,
                families,
                matched_cols: exact_cols,
                exact_cols,
                order_start: exact_cols,
                has_range_col: false,
                range_family: None,
                multi_col_positions,
            });
        }
        Some(Self {
            probes: vec![CoveringProbeSegment {
                exact_prefix: Vec::new(),
                lower: Unbounded,
                upper: Excluded(vec![SCAN_REQUIRED]),
            }],
            families,
            matched_cols: 0,
            exact_cols: 0,
            order_start: 0,
            has_range_col: false,
            range_family: None,
            multi_col_positions,
        })
    }
}

fn select_covering_mode(
    columns: &[String],
    plan: &CoveringProbePlan,
    req: &CoveringScanRequest<'_>,
    is_partial: bool,
) -> Option<CoveringMode> {
    if req.order_by.is_empty() {
        return (plan.matched_cols > 0 || is_partial).then_some(CoveringMode::UnorderedRange);
    }
    let first_order = &req.order_by[0];
    let aligns_leading_order = columns
        .get(plan.order_start)
        .is_some_and(|col| col == first_order.column);
    if aligns_leading_order && (req.limit.is_some() || plan.matched_cols > 0 || is_partial) {
        if plan.probes.len() == 1 {
            return Some(CoveringMode::Ordered {
                ascending: first_order.ascending,
                nulls_first: first_order.nulls_first,
                order_col_start: plan.order_start,
            });
        }
        return Some(CoveringMode::OrderedMultiProbeMerge {
            ascending: first_order.ascending,
            nulls_first: first_order.nulls_first,
            order_col_start: plan.order_start,
        });
    }
    if plan.probes.len() > 1 {
        if let Some(prefix_order_col) = columns
            .iter()
            .take(plan.exact_cols)
            .position(|col| col == first_order.column)
        {
            if plan.multi_col_positions.as_slice() == [prefix_order_col] {
                return Some(CoveringMode::OrderedPrefixProbes {
                    ascending: first_order.ascending,
                    order_col_start: prefix_order_col,
                });
            }
        }
    }
    (plan.matched_cols > 0 || is_partial).then_some(CoveringMode::UnalignedRange)
}

fn covering_candidate_rank(
    provider: &RuntimeBtreeIndex,
    plan: &CoveringProbePlan,
    mode: CoveringMode,
) -> (u8, std::cmp::Reverse<usize>, u8, usize, usize) {
    let mode_priority = match mode {
        CoveringMode::Ordered { .. }
        | CoveringMode::OrderedPrefixProbes { .. }
        | CoveringMode::OrderedMultiProbeMerge { .. } => 0,
        CoveringMode::UnorderedRange => 1,
        CoveringMode::UnalignedRange => 2,
    };
    let partial_priority = if provider.projection.predicate.is_some() {
        0
    } else {
        1
    };
    (
        mode_priority,
        std::cmp::Reverse(plan.matched_cols),
        partial_priority,
        plan.probes.len(),
        provider.projection.columns.len(),
    )
}

fn select_covering_candidate(
    db: &crate::storage::RedDB,
    indexes: &IndexStore,
    req: &CoveringScanRequest<'_>,
    total_rows: usize,
) -> Option<(
    Arc<RuntimeBtreeIndex>,
    CoveringProbePlan,
    CoveringMode,
    Option<Filter>,
)> {
    let contract = db.collection_contract_arc(req.table)?;
    let guard = indexes.paged_btrees.read();
    let mut best: Option<(
        Arc<RuntimeBtreeIndex>,
        CoveringProbePlan,
        CoveringMode,
        Option<Filter>,
    )> = None;
    for provider in guard.values() {
        if provider.collection != req.table
            || provider.projection.is_document
            || provider.old_entries.read().is_some()
        {
            continue;
        }
        let is_partial = provider.projection.predicate.is_some();
        let (residual_filter, effective_filter_columns_owned): (
            Option<Filter>,
            Option<Vec<String>>,
        ) = if let Some(pred) = &provider.projection.predicate {
            if !crate::runtime::partial_index::query_implies_index_predicate(
                req.filter,
                pred.filter.as_ref(),
            ) {
                continue;
            }
            let stripped = crate::runtime::partial_index::strip_implied_conjuncts(
                req.filter,
                pred.filter.as_ref(),
            );
            let mut col_set = BTreeSet::new();
            if let Some(ref f) = stripped {
                crate::runtime::authz::policy_columns::collect_filter_columns(
                    f,
                    req.table,
                    None,
                    &mut col_set,
                );
            }
            (stripped, Some(col_set.into_iter().collect()))
        } else {
            (req.filter.cloned(), None)
        };
        let effective_filter_columns: &[String] = effective_filter_columns_owned
            .as_deref()
            .unwrap_or(req.filter_columns);
        if !effective_filter_columns.iter().all(|col| {
            if crate::storage::query::planner::index_only::is_reserved_envelope_column(col) {
                return false;
            }
            if contract.timestamps_enabled && matches!(col.as_str(), "created_at" | "updated_at") {
                return false;
            }
            contract
                .declared_columns
                .iter()
                .find(|declared| declared.name == *col)
                .and_then(|declared| reddb_types::knowledge::resolve_type_name(&declared.data_type))
                .is_some_and(
                    crate::storage::query::planner::index_only::is_lossless_covering_data_type,
                )
        }) {
            continue;
        }
        let cols = &provider.projection.columns;
        let uuid_cols = &provider.projection.uuid_columns;
        let touches_uuid = req
            .projected_columns
            .iter()
            .chain(effective_filter_columns.iter())
            .chain(req.order_columns.iter())
            .any(|col| uuid_cols.iter().any(|u| u == col));
        if touches_uuid {
            continue;
        }
        let dirty_overlay_rows = provider.overlay.read().touched.len();
        let covering_index = CoveringIndex {
            name: provider.name.clone(),
            covered_columns: cols.clone(),
        };
        let decision = evaluate_covering_eligibility(&CoveringEligibilityInput {
            projected_columns: req.projected_columns,
            filter_columns: effective_filter_columns,
            order_columns: req.order_columns,
            index: &covering_index,
            dirty_overlay_rows,
            total_rows,
            has_active_transactions: false,
            has_masking: false,
            is_historical_snapshot: false,
        });
        if decision == IndexOnlyDecision::NotCovering {
            continue;
        }
        let Some(plan) = CoveringProbePlan::for_index(cols, residual_filter.as_ref()) else {
            continue;
        };
        let Some(mode) = select_covering_mode(cols, &plan, req, is_partial) else {
            continue;
        };
        let replace = match &best {
            None => true,
            Some((best_provider, best_plan, best_mode, _)) => {
                let candidate_rank = covering_candidate_rank(provider, &plan, mode);
                let current_rank = covering_candidate_rank(best_provider, best_plan, *best_mode);
                candidate_rank < current_rank
                    || (candidate_rank == current_rank && provider.name < best_provider.name)
            }
        };
        if replace {
            best = Some((Arc::clone(provider), plan, mode, residual_filter));
        }
    }
    best
}

fn reconcile_covering_overlay(
    db: &crate::storage::RedDB,
    table: &str,
    provider: &RuntimeBtreeIndex,
    manager: &crate::storage::unified::SegmentManager,
    delta: &mut OverlayBtree,
    read_limit: usize,
) -> crate::RedDBResult<Option<u64>> {
    if delta.touched.is_empty() {
        return Ok(Some(0));
    }
    let mut drop_from_postings: Vec<(EntityId, Vec<u8>)> = Vec::new();
    let mut scratch = [0u8; SECONDARY_KEY_BYTES_MAX];
    let mut reconciled = 0u64;
    for (&entity_id, &(_rev, ref key_opt)) in &delta.touched {
        if (reconciled & 63) == 0 {
            crate::runtime::query_budget::charge(0)?;
        }
        reconciled += 1;
        let entity = manager
            .try_get(entity_id, read_limit)
            .map_err(crate::RedDBError::from)?;
        let visible = entity.as_ref().is_some_and(|e| {
            crate::runtime::execution_context::entity_visible_under_current_snapshot(e)
                && db.entity_visible_at_read(table, e)
        });
        match key_opt {
            Some(key) => {
                let Some(entity) = entity.filter(|_| visible) else {
                    drop_from_postings.push((entity_id, key.clone()));
                    continue;
                };
                if entity.xmax != 0 {
                    return Ok(None);
                }
                let projected = provider
                    .projection
                    .project(&entity, &mut scratch)
                    .map_err(crate::RedDBError::from)?;
                if projected.map(|len| &scratch[..len]) != Some(key.as_slice()) {
                    return Ok(None);
                }
            }
            None => {
                if visible {
                    if provider.projection.predicate.is_some() {
                        if let Some(ref e) = entity {
                            let projected = provider
                                .projection
                                .project(e, &mut scratch)
                                .map_err(crate::RedDBError::from)?;
                            if projected.is_none() {
                                continue;
                            }
                        }
                    }
                    return Ok(None);
                }
            }
        }
    }
    for (entity_id, key) in drop_from_postings {
        if let Some(ids) = delta.postings.get_mut(&key) {
            ids.remove(&entity_id);
            if ids.is_empty() {
                delta.postings.remove(&key);
            }
        }
        if let Some(entry) = delta.touched.get_mut(&entity_id) {
            entry.1 = None;
        }
    }
    Ok(Some(reconciled))
}

fn verify_covering_families(
    published: &crate::storage::unified::store::secondary_index::SecondaryIndexRead,
    delta_overlay: &OverlayBtree,
    plan: &CoveringProbePlan,
    mode: CoveringMode,
) -> Result<bool, StoreError> {
    for scope in &plan.families {
        if has_mixed_non_null_family_under(published, delta_overlay, &scope.prefix, scope.family)? {
            return Ok(false);
        }
    }
    if matches!(
        mode,
        CoveringMode::Ordered { .. } | CoveringMode::OrderedMultiProbeMerge { .. }
    ) {
        let needs_order_family_probe =
            !plan.has_range_col || plan.range_family == Some(ANY_NON_NULL_FAMILY);
        if needs_order_family_probe {
            let mut shared_order_family: Option<u8> = None;
            for probe in &plan.probes {
                if probe.exact_prefix.len() + 1 > SECONDARY_KEY_BYTES_MAX {
                    return Ok(false);
                }
                let mut non_null_start = probe.exact_prefix.clone();
                non_null_start.push(1);
                let prefix_upper = if probe.exact_prefix.is_empty() {
                    Excluded(vec![SCAN_REQUIRED])
                } else {
                    successor(probe.exact_prefix.clone())
                        .map(Excluded)
                        .unwrap_or(Unbounded)
                };
                let mut first_family: Option<u8> = None;
                for_each_merged_posting(
                    published,
                    delta_overlay,
                    Included(non_null_start.as_slice()),
                    as_slices(&prefix_upper),
                    |key, _| {
                        first_family = key.get(probe.exact_prefix.len()).copied();
                        Ok(false)
                    },
                )?;
                if let Some(fam) = first_family {
                    if !is_lossless_ordered_family(fam) {
                        return Ok(false);
                    }
                    if *shared_order_family.get_or_insert(fam) != fam {
                        return Ok(false);
                    }
                    if has_mixed_non_null_family_under(
                        published,
                        delta_overlay,
                        &probe.exact_prefix,
                        fam,
                    )? {
                        return Ok(false);
                    }
                }
            }
        }
    }
    Ok(true)
}

fn build_probe_ordered_segments(
    probe: &CoveringProbeSegment,
    has_range_col: bool,
    ascending: bool,
    nulls_first: bool,
) -> Option<Vec<(Bound<Vec<u8>>, Bound<Vec<u8>>, bool)>> {
    if has_range_col {
        return Some(vec![(probe.lower.clone(), probe.upper.clone(), ascending)]);
    }
    if probe.exact_prefix.len() + 1 > SECONDARY_KEY_BYTES_MAX {
        return None;
    }
    let mut null_start = probe.exact_prefix.clone();
    null_start.push(0);
    let mut non_null_start = probe.exact_prefix.clone();
    non_null_start.push(1);
    let prefix_upper = if probe.exact_prefix.is_empty() {
        Excluded(vec![SCAN_REQUIRED])
    } else {
        successor(probe.exact_prefix.clone())
            .map(Excluded)
            .unwrap_or(Unbounded)
    };
    let null_segment = (
        Included(null_start),
        Excluded(non_null_start.clone()),
        ascending,
    );
    let non_null_segment = (Included(non_null_start), prefix_upper, ascending);
    if nulls_first {
        Some(vec![null_segment, non_null_segment])
    } else {
        Some(vec![non_null_segment, null_segment])
    }
}

fn build_covering_segments(
    plan: &CoveringProbePlan,
    mode: CoveringMode,
) -> Option<Vec<(Bound<Vec<u8>>, Bound<Vec<u8>>, bool)>> {
    match mode {
        CoveringMode::UnorderedRange | CoveringMode::UnalignedRange => Some(
            plan.probes
                .iter()
                .map(|probe| (probe.lower.clone(), probe.upper.clone(), true))
                .collect(),
        ),
        CoveringMode::Ordered {
            ascending,
            nulls_first,
            ..
        } => {
            assert_eq!(
                plan.probes.len(),
                1,
                "invariant: single-probe Ordered mode requires exactly one probe"
            );
            build_probe_ordered_segments(
                &plan.probes[0],
                plan.has_range_col,
                ascending,
                nulls_first,
            )
        }
        CoveringMode::OrderedPrefixProbes { ascending, .. } => {
            let mut segments = Vec::with_capacity(plan.probes.len());
            if ascending {
                for probe in &plan.probes {
                    segments.push((probe.lower.clone(), probe.upper.clone(), true));
                }
            } else {
                for probe in plan.probes.iter().rev() {
                    segments.push((probe.lower.clone(), probe.upper.clone(), true));
                }
            }
            Some(segments)
        }
        CoveringMode::OrderedMultiProbeMerge { .. } => None,
    }
}

fn stream_covering_segment_asc(
    published: &crate::storage::unified::store::secondary_index::SecondaryIndexRead,
    delta_overlay: &OverlayBtree,
    lower: Bound<&[u8]>,
    upper: Bound<&[u8]>,
    mut visit: impl FnMut(&[u8], EntityId) -> crate::RedDBResult<VisitControl>,
) -> crate::RedDBResult<VisitControl> {
    let mut final_control = VisitControl::Continue;
    let mut abort_err: Option<crate::RedDBError> = None;
    let scan = for_each_merged_posting(
        published,
        delta_overlay,
        lower,
        upper,
        |key, id| match visit(key, id) {
            Ok(VisitControl::Continue) => Ok(true),
            Ok(control) => {
                final_control = control;
                Ok(false)
            }
            Err(err) => {
                abort_err = Some(err);
                Ok(false)
            }
        },
    );
    if let Some(err) = abort_err {
        return Err(err);
    }
    scan.map_err(crate::RedDBError::from)?;
    Ok(final_control)
}

fn stream_covering_segment_desc(
    published: &crate::storage::unified::store::secondary_index::SecondaryIndexRead,
    delta_overlay: &OverlayBtree,
    lower: &Bound<Vec<u8>>,
    upper: &Bound<Vec<u8>>,
    initial_batch: usize,
    mut visit: impl FnMut(&[u8], EntityId) -> crate::RedDBResult<VisitControl>,
) -> crate::RedDBResult<VisitControl> {
    let mut cur_upper = upper.clone();
    let mut batch_size = initial_batch.clamp(COVERING_DESC_BATCH_MIN, COVERING_DESC_BATCH_INIT_MAX);
    let has_touched = !delta_overlay.touched.is_empty();
    let has_live = !delta_overlay.postings.is_empty();
    loop {
        if !admits_a_key(as_slices(lower), as_slices(&cur_upper)) {
            return Ok(VisitControl::Continue);
        }
        let (mut base_chunk, base_all) = published
            .highest_postings(as_slices(lower), as_slices(&cur_upper), batch_size)
            .map_err(crate::RedDBError::from)?;
        let (slice_lower, next_upper) = if base_all {
            (lower.clone(), None)
        } else {
            let Some(last_key) = base_chunk.last().map(|(k, _)| k.clone()) else {
                return Ok(VisitControl::Continue);
            };
            if base_chunk[0].0 == last_key {
                if batch_size >= COVERING_MAX_POSTINGS_VISITED {
                    return Ok(VisitControl::Refused);
                }
                batch_size = batch_size
                    .saturating_mul(2)
                    .min(COVERING_MAX_POSTINGS_VISITED);
                continue;
            }
            while base_chunk
                .last()
                .is_some_and(|(k, _)| k.as_slice() == last_key.as_slice())
            {
                base_chunk.pop();
            }
            (Excluded(last_key.clone()), Some(Included(last_key)))
        };
        if !has_live {
            for (key, entity_id) in &base_chunk {
                if has_touched && delta_overlay.touched.contains_key(entity_id) {
                    continue;
                }
                match visit(key.as_slice(), *entity_id)? {
                    VisitControl::Continue => {}
                    control => return Ok(control),
                }
            }
        } else {
            let mut base_iter = base_chunk
                .iter()
                .filter(|(_, id)| !has_touched || !delta_overlay.touched.contains_key(id))
                .map(|(key, id)| (key.as_slice(), *id))
                .peekable();
            let mut live_iter = delta_overlay
                .postings
                .range::<[u8], _>((as_slices(&slice_lower), as_slices(&cur_upper)))
                .rev()
                .flat_map(|(key, ids)| {
                    ids.iter()
                        .rev()
                        .copied()
                        .map(move |entity_id| (key.as_slice(), entity_id))
                })
                .peekable();
            loop {
                let take_base = match (base_iter.peek(), live_iter.peek()) {
                    (Some(&(bk, bid)), Some(&(lk, lid))) => (bk, bid) >= (lk, lid),
                    (Some(_), None) => true,
                    (None, Some(_)) => false,
                    (None, None) => break,
                };
                let (key, entity_id) = if take_base {
                    base_iter
                        .next()
                        .expect("invariant: base_iter peek returned Some")
                } else {
                    live_iter
                        .next()
                        .expect("invariant: live_iter peek returned Some")
                };
                match visit(key, entity_id)? {
                    VisitControl::Continue => {}
                    control => return Ok(control),
                }
            }
        }
        let Some(next) = next_upper else {
            return Ok(VisitControl::Continue);
        };
        cur_upper = next;
        batch_size = batch_size.saturating_mul(2).min(COVERING_DESC_BATCH_MAX);
    }
}

fn normalize_covering_tie_groups(
    rows: &mut [CoveringKeyRow],
    index_columns: &[String],
    order_col_start: usize,
    order_by: &[CoveringOrderClause<'_>],
) {
    if rows.len() <= 1 {
        return;
    }
    let secondary_slots: Vec<(usize, bool, bool)> = order_by
        .iter()
        .skip(1)
        .filter_map(|clause| {
            let slot = index_columns.iter().position(|col| col == clause.column)?;
            Some((slot, clause.ascending, clause.nulls_first))
        })
        .collect();
    let mut run_start = 0usize;
    while run_start < rows.len() {
        let mut run_end = run_start + 1;
        while run_end < rows.len()
            && rows[run_end].values[order_col_start] == rows[run_start].values[order_col_start]
        {
            run_end += 1;
        }
        if run_end - run_start > 1 {
            rows[run_start..run_end].sort_unstable_by(|left, right| {
                for &(slot, ascending, nulls_first) in &secondary_slots {
                    let ord = reddb_engine::query::runtime::ordering::compare_runtime_optional_values_directed(
                        &|_| None,
                        left.values.get(slot),
                        right.values.get(slot),
                        ascending,
                        nulls_first,
                    );
                    if ord != std::cmp::Ordering::Equal {
                        return ord;
                    }
                }
                left.entity_id.cmp(&right.entity_id)
            });
        }
        run_start = run_end;
    }
}

enum MergeProbeStep {
    Item(Vec<u8>, EntityId),
    Done,
    Refused,
}

enum ProbeBaseCursor {
    Asc {
        cursor: Option<crate::storage::unified::store::secondary_index::SecondaryRangeCursor>,
        head: Option<(Vec<u8>, EntityId)>,
        exhausted: bool,
    },
    Desc {
        seg_lower: Bound<Vec<u8>>,
        cur_upper: Bound<Vec<u8>>,
        batch_size: usize,
        buf: std::collections::VecDeque<(Vec<u8>, EntityId)>,
        exhausted: bool,
    },
}

struct CoveringProbeStream {
    segments: Vec<(Bound<Vec<u8>>, Bound<Vec<u8>>)>,
    seg_index: usize,
    ascending: bool,
    prefix_len: usize,
    desc_initial_batch: usize,
    base: Option<ProbeBaseCursor>,
    live: std::collections::VecDeque<(Vec<u8>, EntityId)>,
}

impl CoveringProbeStream {
    fn new(
        segments: Vec<(Bound<Vec<u8>>, Bound<Vec<u8>>)>,
        ascending: bool,
        prefix_len: usize,
        desc_initial_batch: usize,
    ) -> Self {
        Self {
            segments,
            seg_index: 0,
            ascending,
            prefix_len,
            desc_initial_batch,
            base: None,
            live: std::collections::VecDeque::new(),
        }
    }

    fn enter_next_segment(
        &mut self,
        published: &crate::storage::unified::store::secondary_index::SecondaryIndexRead,
        delta_overlay: &OverlayBtree,
    ) -> Result<bool, StoreError> {
        while self.seg_index < self.segments.len() {
            let (lower, upper) = &self.segments[self.seg_index];
            self.seg_index += 1;
            if !admits_a_key(as_slices(lower), as_slices(upper)) {
                continue;
            }
            self.live.clear();
            if !delta_overlay.postings.is_empty() {
                let range = delta_overlay
                    .postings
                    .range::<[u8], _>((as_slices(lower), as_slices(upper)));
                if self.ascending {
                    for (key, ids) in range {
                        for &entity_id in ids {
                            self.live.push_back((key.clone(), entity_id));
                        }
                    }
                } else {
                    for (key, ids) in range.rev() {
                        for &entity_id in ids.iter().rev() {
                            self.live.push_back((key.clone(), entity_id));
                        }
                    }
                }
            }
            if self.ascending {
                let cursor = published.ordered_range(as_slices(lower), as_slices(upper))?;
                self.base = Some(ProbeBaseCursor::Asc {
                    cursor: Some(cursor),
                    head: None,
                    exhausted: false,
                });
            } else {
                self.base = Some(ProbeBaseCursor::Desc {
                    seg_lower: lower.clone(),
                    cur_upper: upper.clone(),
                    batch_size: self.desc_initial_batch,
                    buf: std::collections::VecDeque::new(),
                    exhausted: false,
                });
            }
            return Ok(true);
        }
        self.base = None;
        self.live.clear();
        Ok(false)
    }

    fn ensure_base_head(
        &mut self,
        published: &crate::storage::unified::store::secondary_index::SecondaryIndexRead,
        delta_overlay: &OverlayBtree,
        scratch: &mut [u8; SECONDARY_KEY_BYTES_MAX],
    ) -> Result<bool, StoreError> {
        let has_touched = !delta_overlay.touched.is_empty();
        match self.base.as_mut() {
            None => Ok(true),
            Some(ProbeBaseCursor::Asc {
                cursor,
                head,
                exhausted,
            }) => {
                if head.is_some() || *exhausted {
                    return Ok(true);
                }
                let Some(cur) = cursor.as_mut() else {
                    *exhausted = true;
                    return Ok(true);
                };
                loop {
                    match cur.next_posting(scratch)? {
                        None => {
                            *cursor = None;
                            *exhausted = true;
                            return Ok(true);
                        }
                        Some((length, entity_id)) => {
                            if has_touched && delta_overlay.touched.contains_key(&entity_id) {
                                continue;
                            }
                            *head = Some((scratch[..length].to_vec(), entity_id));
                            return Ok(true);
                        }
                    }
                }
            }
            Some(ProbeBaseCursor::Desc {
                seg_lower,
                cur_upper,
                batch_size,
                buf,
                exhausted,
            }) => {
                while buf.is_empty() && !*exhausted {
                    if !admits_a_key(as_slices(seg_lower), as_slices(cur_upper)) {
                        *exhausted = true;
                        break;
                    }
                    let (mut chunk, all) = published.highest_postings(
                        as_slices(seg_lower),
                        as_slices(cur_upper),
                        *batch_size,
                    )?;
                    if all {
                        *exhausted = true;
                        for (key, entity_id) in chunk {
                            if !has_touched || !delta_overlay.touched.contains_key(&entity_id) {
                                buf.push_back((key, entity_id));
                            }
                        }
                    } else {
                        let Some(last_key) = chunk.last().map(|(k, _)| k.clone()) else {
                            *exhausted = true;
                            break;
                        };
                        if chunk[0].0 == last_key {
                            if *batch_size >= COVERING_MAX_POSTINGS_VISITED {
                                return Ok(false);
                            }
                            *batch_size = batch_size
                                .saturating_mul(2)
                                .min(COVERING_MAX_POSTINGS_VISITED);
                            continue;
                        }
                        while chunk
                            .last()
                            .is_some_and(|(k, _)| k.as_slice() == last_key.as_slice())
                        {
                            chunk.pop();
                        }
                        *cur_upper = Included(last_key);
                        *batch_size = batch_size.saturating_mul(2).min(COVERING_DESC_BATCH_MAX);
                        for (key, entity_id) in chunk {
                            if !has_touched || !delta_overlay.touched.contains_key(&entity_id) {
                                buf.push_back((key, entity_id));
                            }
                        }
                    }
                }
                Ok(true)
            }
        }
    }

    fn pop_base_head(&mut self) -> (Vec<u8>, EntityId) {
        match self.base.as_mut() {
            Some(ProbeBaseCursor::Asc { head, .. }) => {
                head.take().expect("invariant: Asc base head present")
            }
            Some(ProbeBaseCursor::Desc { buf, .. }) => {
                buf.pop_front().expect("invariant: Desc base buf non-empty")
            }
            None => unreachable!("invariant: base cursor present when popping"),
        }
    }

    fn next_posting(
        &mut self,
        published: &crate::storage::unified::store::secondary_index::SecondaryIndexRead,
        delta_overlay: &OverlayBtree,
        scratch: &mut [u8; SECONDARY_KEY_BYTES_MAX],
    ) -> Result<MergeProbeStep, StoreError> {
        loop {
            if self.base.is_none() && !self.enter_next_segment(published, delta_overlay)? {
                return Ok(MergeProbeStep::Done);
            }
            if !self.ensure_base_head(published, delta_overlay, scratch)? {
                return Ok(MergeProbeStep::Refused);
            }
            let base_peek = match self.base.as_ref() {
                Some(ProbeBaseCursor::Asc { head, .. }) => {
                    head.as_ref().map(|(k, id)| (k.as_slice(), *id))
                }
                Some(ProbeBaseCursor::Desc { buf, .. }) => {
                    buf.front().map(|(k, id)| (k.as_slice(), *id))
                }
                None => None,
            };
            let live_peek = self.live.front().map(|(k, id)| (k.as_slice(), *id));
            match (base_peek, live_peek) {
                (None, None) => {
                    self.base = None;
                }
                (Some(_), None) => {
                    let (key, entity_id) = self.pop_base_head();
                    return Ok(MergeProbeStep::Item(key, entity_id));
                }
                (None, Some(_)) => {
                    let (key, entity_id) = self
                        .live
                        .pop_front()
                        .expect("invariant: live_peek returned Some");
                    return Ok(MergeProbeStep::Item(key, entity_id));
                }
                (Some((bk, bid)), Some((lk, lid))) => {
                    let take_base = if self.ascending {
                        (bk, bid) <= (lk, lid)
                    } else {
                        (bk, bid) >= (lk, lid)
                    };
                    let (key, entity_id) = if take_base {
                        self.pop_base_head()
                    } else {
                        self.live
                            .pop_front()
                            .expect("invariant: live_peek returned Some")
                    };
                    return Ok(MergeProbeStep::Item(key, entity_id));
                }
            }
        }
    }
}

struct CoveringMergeEntry {
    raw_key: Vec<u8>,
    entity_id: EntityId,
    prefix_len: usize,
    probe_index: usize,
    ascending: bool,
    nulls_first: bool,
}

impl CoveringMergeEntry {
    #[inline]
    fn suffix(&self) -> &[u8] {
        &self.raw_key[self.prefix_len..]
    }

    fn emit_cmp(&self, other: &Self) -> std::cmp::Ordering {
        debug_assert_eq!(self.ascending, other.ascending);
        debug_assert_eq!(self.nulls_first, other.nulls_first);
        let self_null = self.suffix().first() == Some(&0);
        let other_null = other.suffix().first() == Some(&0);
        let primary = match (self_null, other_null) {
            (true, true) => std::cmp::Ordering::Equal,
            (true, false) => {
                if self.nulls_first {
                    std::cmp::Ordering::Less
                } else {
                    std::cmp::Ordering::Greater
                }
            }
            (false, true) => {
                if self.nulls_first {
                    std::cmp::Ordering::Greater
                } else {
                    std::cmp::Ordering::Less
                }
            }
            (false, false) => {
                if self.ascending {
                    self.suffix().cmp(other.suffix())
                } else {
                    other.suffix().cmp(self.suffix())
                }
            }
        };
        primary
            .then_with(|| self.entity_id.cmp(&other.entity_id))
            .then_with(|| self.probe_index.cmp(&other.probe_index))
    }
}

impl PartialEq for CoveringMergeEntry {
    fn eq(&self, other: &Self) -> bool {
        self.emit_cmp(other) == std::cmp::Ordering::Equal
    }
}

impl Eq for CoveringMergeEntry {}

impl PartialOrd for CoveringMergeEntry {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for CoveringMergeEntry {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        // BinaryHeap is a max-heap; reverse emit_cmp so the earliest-to-emit row pops first.
        other.emit_cmp(self)
    }
}

struct CoveringScanAccumulator<'a, F> {
    runtime: &'a RedDBRuntime,
    index_schema: &'a Arc<Vec<Arc<str>>>,
    col_count: usize,
    rows_max: usize,
    top: Option<usize>,
    mode: CoveringMode,
    ordered_col_start: Option<usize>,
    residual_filter: Option<&'a Filter>,
    residual_match: F,
    accepted: Vec<CoveringKeyRow>,
    decoded_buf: Vec<Value>,
    boundary_tie_value: Option<Value>,
    boundary_tie_count: usize,
    postings_visited: usize,
    used_bytes: usize,
    admitted_bytes: usize,
    reservations: Vec<crate::runtime::memory_admission::QueryBufferReservation>,
    cancel: crate::runtime::query_budget::QueryCancellationHandle,
}

impl<'a, F> CoveringScanAccumulator<'a, F>
where
    F: FnMut(&Arc<Vec<Arc<str>>>, &[Value], Option<&Filter>) -> crate::RedDBResult<bool>,
{
    #[allow(clippy::too_many_arguments)]
    fn new(
        runtime: &'a RedDBRuntime,
        index_schema: &'a Arc<Vec<Arc<str>>>,
        col_count: usize,
        rows_max: usize,
        top: Option<usize>,
        mode: CoveringMode,
        residual_filter: Option<&'a Filter>,
        residual_match: F,
    ) -> Self {
        let ordered_col_start = match mode {
            CoveringMode::Ordered {
                order_col_start, ..
            }
            | CoveringMode::OrderedPrefixProbes {
                order_col_start, ..
            }
            | CoveringMode::OrderedMultiProbeMerge {
                order_col_start, ..
            } => Some(order_col_start),
            CoveringMode::UnorderedRange | CoveringMode::UnalignedRange => None,
        };
        let initial_cap = top.unwrap_or(64).min(1_024).min(rows_max);
        Self {
            runtime,
            index_schema,
            col_count,
            rows_max,
            top,
            mode,
            ordered_col_start,
            residual_filter,
            residual_match,
            accepted: Vec::with_capacity(initial_cap),
            decoded_buf: Vec::with_capacity(col_count),
            boundary_tie_value: None,
            boundary_tie_count: 0,
            postings_visited: 0,
            used_bytes: 0,
            admitted_bytes: 0,
            reservations: Vec::new(),
            cancel: crate::runtime::query_budget::QueryCancellationHandle::capture(),
        }
    }

    fn charge_posting(&mut self) -> crate::RedDBResult<VisitControl> {
        if (self.postings_visited & 255) == 0 {
            crate::runtime::query_budget::charge(0)?;
            if self.cancel.is_active() {
                self.cancel.check()?;
            }
        }
        self.postings_visited += 1;
        if self.postings_visited > COVERING_MAX_POSTINGS_VISITED {
            return Ok(VisitControl::Refused);
        }
        Ok(VisitControl::Continue)
    }

    fn process_posting(
        &mut self,
        raw_key: &[u8],
        entity_id: EntityId,
    ) -> crate::RedDBResult<VisitControl> {
        if decode_lossless_ordered_tuple(raw_key, self.col_count, &mut self.decoded_buf).is_none() {
            return Ok(VisitControl::Refused);
        }
        if let Some(order_col) = self.ordered_col_start {
            if !value_sorts_alone_for_covering(&self.decoded_buf[order_col]) {
                return Ok(VisitControl::Refused);
            }
            if let Some(ref boundary) = self.boundary_tie_value {
                if &self.decoded_buf[order_col] != boundary {
                    return Ok(VisitControl::Stop);
                }
                if self.boundary_tie_count >= COVERING_MAX_TIE_GROUP_ROWS {
                    return Ok(VisitControl::Refused);
                }
            }
        }
        if !(self.residual_match)(self.index_schema, &self.decoded_buf, self.residual_filter)? {
            return Ok(VisitControl::Continue);
        }
        if self.accepted.len() >= self.rows_max {
            return Ok(VisitControl::Refused);
        }
        let row_bytes = std::mem::size_of::<CoveringKeyRow>()
            .saturating_add(self.col_count.saturating_mul(std::mem::size_of::<Value>()))
            .saturating_add(
                self.decoded_buf
                    .iter()
                    .map(|value| match value {
                        Value::Text(text) => text.len(),
                        _ => 0,
                    })
                    .fold(0usize, usize::saturating_add),
            );
        self.used_bytes = self.used_bytes.saturating_add(row_bytes);
        if self.used_bytes > self.admitted_bytes {
            let delta_bytes = self
                .used_bytes
                .saturating_sub(self.admitted_bytes)
                .max(4 * 1024);
            let Some(charge) = self
                .runtime
                .try_reserve_query_buffer_for_result(delta_bytes)
            else {
                return Ok(VisitControl::Refused);
            };
            self.reservations.push(charge);
            self.admitted_bytes = self.admitted_bytes.saturating_add(delta_bytes);
        }
        if self.accepted.try_reserve(1).is_err() {
            return Ok(VisitControl::Refused);
        }
        let values = std::mem::replace(&mut self.decoded_buf, Vec::with_capacity(self.col_count));
        self.accepted.push(CoveringKeyRow { entity_id, values });
        match self.mode {
            CoveringMode::Ordered {
                order_col_start, ..
            }
            | CoveringMode::OrderedPrefixProbes {
                order_col_start, ..
            }
            | CoveringMode::OrderedMultiProbeMerge {
                order_col_start, ..
            } => {
                if self.boundary_tie_value.is_some() {
                    self.boundary_tie_count += 1;
                } else if self.top.is_some_and(|target| self.accepted.len() >= target) {
                    let tie_val = self
                        .accepted
                        .last()
                        .expect("invariant: accepted non-empty after push")
                        .values[order_col_start]
                        .clone();
                    self.boundary_tie_value = Some(tie_val);
                    self.boundary_tie_count = 1;
                }
            }
            CoveringMode::UnorderedRange => {
                if self.top.is_some_and(|target| self.accepted.len() >= target) {
                    return Ok(VisitControl::Stop);
                }
            }
            CoveringMode::UnalignedRange => {}
        }
        Ok(VisitControl::Continue)
    }

    fn visit_posting(
        &mut self,
        raw_key: &[u8],
        entity_id: EntityId,
    ) -> crate::RedDBResult<VisitControl> {
        match self.charge_posting()? {
            VisitControl::Continue => self.process_posting(raw_key, entity_id),
            control => Ok(control),
        }
    }
}

struct CoveringProbeExecutionResult {
    accepted: Vec<CoveringKeyRow>,
    postings_visited: u64,
    _reservations: Vec<crate::runtime::memory_admission::QueryBufferReservation>,
}

// Sketch: K <= 64 disjoint probes execute in O(K * log N + (offset + limit) * log K)
// with zero primary-heap fetches and bounded per-probe lazy B-tree chunks.
#[allow(clippy::too_many_arguments)]
fn execute_covering_probe_plan(
    runtime: &RedDBRuntime,
    published: &crate::storage::unified::store::secondary_index::SecondaryIndexRead,
    delta_overlay: &OverlayBtree,
    plan: &CoveringProbePlan,
    mode: CoveringMode,
    index_columns: &[String],
    rows_max: usize,
    top: Option<usize>,
    residual_filter: Option<&Filter>,
    residual_match: impl FnMut(
        &Arc<Vec<Arc<str>>>,
        &[Value],
        Option<&Filter>,
    ) -> crate::RedDBResult<bool>,
) -> crate::RedDBResult<Option<CoveringProbeExecutionResult>> {
    let col_count = index_columns.len();
    let index_schema: Arc<Vec<Arc<str>>> = Arc::new(
        index_columns
            .iter()
            .map(|c| Arc::from(c.as_str()))
            .collect(),
    );
    let mut acc = CoveringScanAccumulator::new(
        runtime,
        &index_schema,
        col_count,
        rows_max,
        top,
        mode,
        residual_filter,
        residual_match,
    );
    match mode {
        CoveringMode::OrderedMultiProbeMerge {
            ascending,
            nulls_first,
            ..
        } => {
            assert!(
                plan.probes.len() <= COVERING_IN_MAX_PROBES,
                "invariant: multi-probe merge bounded by COVERING_IN_MAX_PROBES"
            );
            let desc_initial_batch = top
                .map(|target| target.saturating_add(2))
                .unwrap_or(COVERING_DESC_BATCH_INIT_MAX)
                .clamp(COVERING_DESC_BATCH_MIN, COVERING_MERGE_DESC_BATCH_INIT_MAX);
            let mut streams = Vec::with_capacity(plan.probes.len());
            for probe in &plan.probes {
                let Some(segs) =
                    build_probe_ordered_segments(probe, plan.has_range_col, ascending, nulls_first)
                else {
                    return Ok(None);
                };
                let bounds_only: Vec<(Bound<Vec<u8>>, Bound<Vec<u8>>)> =
                    segs.into_iter().map(|(lo, hi, _)| (lo, hi)).collect();
                streams.push(CoveringProbeStream::new(
                    bounds_only,
                    ascending,
                    probe.exact_prefix.len(),
                    desc_initial_batch,
                ));
            }
            let mut heap: std::collections::BinaryHeap<CoveringMergeEntry> =
                std::collections::BinaryHeap::with_capacity(streams.len());
            let mut scratch = [0u8; SECONDARY_KEY_BYTES_MAX];
            for (probe_index, stream) in streams.iter_mut().enumerate() {
                match stream
                    .next_posting(published, delta_overlay, &mut scratch)
                    .map_err(crate::RedDBError::from)?
                {
                    MergeProbeStep::Done => {}
                    MergeProbeStep::Refused => return Ok(None),
                    MergeProbeStep::Item(raw_key, entity_id) => {
                        if acc.charge_posting()? != VisitControl::Continue {
                            return Ok(None);
                        }
                        if raw_key.len() <= stream.prefix_len
                            || !sorts_alone(&raw_key[stream.prefix_len..])
                        {
                            return Ok(None);
                        }
                        heap.push(CoveringMergeEntry {
                            raw_key,
                            entity_id,
                            prefix_len: stream.prefix_len,
                            probe_index,
                            ascending,
                            nulls_first,
                        });
                    }
                }
            }
            while let Some(entry) = heap.pop() {
                match acc.process_posting(&entry.raw_key, entry.entity_id)? {
                    VisitControl::Continue => {}
                    VisitControl::Stop => break,
                    VisitControl::Refused => return Ok(None),
                }
                let probe_index = entry.probe_index;
                let stream = &mut streams[probe_index];
                match stream
                    .next_posting(published, delta_overlay, &mut scratch)
                    .map_err(crate::RedDBError::from)?
                {
                    MergeProbeStep::Done => {}
                    MergeProbeStep::Refused => return Ok(None),
                    MergeProbeStep::Item(raw_key, entity_id) => {
                        if acc.charge_posting()? != VisitControl::Continue {
                            return Ok(None);
                        }
                        if raw_key.len() <= stream.prefix_len
                            || !sorts_alone(&raw_key[stream.prefix_len..])
                        {
                            return Ok(None);
                        }
                        heap.push(CoveringMergeEntry {
                            raw_key,
                            entity_id,
                            prefix_len: stream.prefix_len,
                            probe_index,
                            ascending,
                            nulls_first,
                        });
                    }
                }
            }
        }
        _ => {
            let Some(segments) = build_covering_segments(plan, mode) else {
                return Ok(None);
            };
            for (seg_lower, seg_upper, seg_ascending) in &segments {
                if !admits_a_key(as_slices(seg_lower), as_slices(seg_upper)) {
                    continue;
                }
                if matches!(mode, CoveringMode::Ordered { .. })
                    && top.is_some_and(|target| acc.accepted.len() >= target)
                {
                    break;
                }
                if matches!(mode, CoveringMode::OrderedPrefixProbes { .. })
                    && acc.boundary_tie_value.is_some()
                {
                    // Every probe in OrderedPrefixProbes has a strictly distinct order value,
                    // so once the boundary tie probe finishes no later probe can tie.
                    break;
                }
                let desc_initial_batch = top
                    .map(|target| target.saturating_sub(acc.accepted.len()).saturating_add(2))
                    .unwrap_or(COVERING_DESC_BATCH_INIT_MAX);
                let control = if *seg_ascending {
                    stream_covering_segment_asc(
                        published,
                        delta_overlay,
                        as_slices(seg_lower),
                        as_slices(seg_upper),
                        |raw_key, entity_id| acc.visit_posting(raw_key, entity_id),
                    )?
                } else {
                    stream_covering_segment_desc(
                        published,
                        delta_overlay,
                        seg_lower,
                        seg_upper,
                        desc_initial_batch,
                        |raw_key, entity_id| acc.visit_posting(raw_key, entity_id),
                    )?
                };
                match control {
                    VisitControl::Continue => {}
                    VisitControl::Stop => break,
                    VisitControl::Refused => return Ok(None),
                }
            }
        }
    }
    let postings_visited = u64::try_from(acc.postings_visited).unwrap_or(u64::MAX);
    Ok(Some(CoveringProbeExecutionResult {
        accepted: acc.accepted,
        postings_visited,
        _reservations: acc.reservations,
    }))
}

impl IndexStore {
    pub(in crate::runtime) fn try_covering_btree_scan(
        &self,
        db: &crate::storage::RedDB,
        req: &CoveringScanRequest<'_>,
        residual_match: impl FnMut(
            &Arc<Vec<Arc<str>>>,
            &[Value],
            Option<&Filter>,
        ) -> crate::RedDBResult<bool>,
    ) -> crate::RedDBResult<Option<CoveringScanOutput>> {
        if !self.has_paged_btrees.load(Ordering::Acquire) {
            return Ok(None);
        }
        let Some(snapshot) = crate::runtime::execution_context::capture_current_snapshot() else {
            return Ok(None);
        };
        let store = db.store();
        let Some(manager) = store.get_collection(req.table) else {
            return Ok(None);
        };
        if !table_index_matches_snapshot(&snapshot, req.table, &manager)
            || self.indexed_mutation_active_for(req.table)
            || !self.await_insert_publications(req.table, Some(&snapshot.snapshot))
        {
            return Ok(None);
        }
        let Some(backing_source) = manager.backing_source() else {
            return Ok(None);
        };
        if db.collection_has_timed_visibility(req.table)
            || manager
                .has_observed_row_field(reddb_engine::storage::visibility::MODERATION_STATUS_FIELD)
        {
            return Ok(None);
        }
        let Some((provider, bounds, mode, residual_filter)) =
            select_covering_candidate(db, self, req, manager.count())
        else {
            return Ok(None);
        };
        let Some(inner) = provider.runtime.upgrade() else {
            return Ok(None);
        };
        let runtime = RedDBRuntime {
            inner,
            background_tasks: None,
        };
        let mut_gen0 = self.indexed_mutation_generation_for(req.table);
        let gen0 = provider.generation.load(Ordering::Acquire);
        let Some(published) = provider.postings(&store, &manager, false) else {
            return Ok(None);
        };
        if !published.covers_source(backing_source.as_ref()) {
            return Ok(None);
        }
        let (rev0, mut delta_overlay) = {
            let overlay = provider.overlay.read();
            if !overlay.scan_required.is_empty()
                || overlay.touched.len() > COVERING_MAX_OVERLAY_TOUCHED
            {
                return Ok(None);
            }
            let rev = overlay.revision;
            let cloned = if overlay.touched.is_empty() && overlay.postings.is_empty() {
                OverlayBtree {
                    revision: rev,
                    ..Default::default()
                }
            } else {
                OverlayBtree {
                    revision: rev,
                    postings: overlay.postings.clone(),
                    touched: overlay.touched.clone(),
                    ..Default::default()
                }
            };
            (rev, cloned)
        };
        let mut unfiled_scratch = [0u8; SECONDARY_KEY_BYTES_MAX];
        if RuntimeBtreeIndex::has_unfiled_row(&published, &mut unfiled_scratch)
            .map_err(crate::RedDBError::from)?
        {
            return Ok(None);
        }
        let read_limit = usize::try_from(runtime.memory_budget().resolved_bytes / 16)
            .unwrap_or(usize::MAX)
            .clamp(1, 16 * 1024 * 1024);
        let Some(dirty_reconciled) = reconcile_covering_overlay(
            db,
            req.table,
            &provider,
            &manager,
            &mut delta_overlay,
            read_limit,
        )?
        else {
            return Ok(None);
        };
        if provider.generation.load(Ordering::Acquire) != gen0 {
            return Ok(None);
        }
        if !verify_covering_families(&published, &delta_overlay, &bounds, mode)
            .map_err(crate::RedDBError::from)?
        {
            return Ok(None);
        }
        let rows_max = crate::runtime::materialization_limit::max_materialized_rows(db)?;
        let top = req.limit.and_then(|limit| req.offset.checked_add(limit));
        let Some(CoveringProbeExecutionResult {
            mut accepted,
            postings_visited,
            _reservations,
        }) = execute_covering_probe_plan(
            &runtime,
            &published,
            &delta_overlay,
            &bounds,
            mode,
            &provider.projection.columns,
            rows_max,
            top,
            residual_filter.as_ref(),
            residual_match,
        )?
        else {
            return Ok(None);
        };
        let linearizable = provider.generation.load(Ordering::Acquire) == gen0
            && provider.overlay.read().revision == rev0
            && !self.indexed_mutation_active_for(req.table)
            && !self.has_pending_insert_publications(req.table)
            && self.indexed_mutation_generation_for(req.table) == mut_gen0
            && table_index_matches_snapshot(&snapshot, req.table, &manager);
        if !linearizable {
            return Ok(None);
        }
        let order_satisfied = match mode {
            CoveringMode::Ordered {
                order_col_start, ..
            }
            | CoveringMode::OrderedPrefixProbes {
                order_col_start, ..
            }
            | CoveringMode::OrderedMultiProbeMerge {
                order_col_start, ..
            } => {
                normalize_covering_tie_groups(
                    &mut accepted,
                    &provider.projection.columns,
                    order_col_start,
                    req.order_by,
                );
                if req.offset >= accepted.len() {
                    accepted.clear();
                } else {
                    if req.offset > 0 {
                        accepted.drain(..req.offset);
                    }
                    if let Some(limit) = req.limit {
                        accepted.truncate(limit);
                    }
                }
                true
            }
            CoveringMode::UnorderedRange => {
                if req.offset >= accepted.len() {
                    accepted.clear();
                } else {
                    if req.offset > 0 {
                        accepted.drain(..req.offset);
                    }
                    if let Some(limit) = req.limit {
                        accepted.truncate(limit);
                    }
                }
                true
            }
            CoveringMode::UnalignedRange => false,
        };
        Ok(Some(CoveringScanOutput {
            index_name: provider.name.clone(),
            index_columns: provider.projection.columns.clone(),
            rows: accepted,
            order_satisfied,
            dirty_reconciled,
            postings_visited,
        }))
    }
}

#[cfg(test)]
mod multiprobe_unit_tests {
    use super::*;

    fn col(name: &str) -> FieldRef {
        FieldRef::TableColumn {
            table: String::new(),
            column: name.to_string(),
        }
    }

    fn eq_filter(name: &str, value: Value) -> Filter {
        Filter::Compare {
            field: col(name),
            op: CompareOp::Eq,
            value,
        }
    }

    fn in_filter(name: &str, values: Vec<Value>) -> Filter {
        Filter::In {
            field: col(name),
            values,
        }
    }

    #[test]
    fn covering_probe_plan_handles_single_dedup_or_empty_null_mixed_and_cartesian_bounds() {
        let cols = vec![
            "a".to_string(),
            "b".to_string(),
            "c".to_string(),
            "id".to_string(),
        ];

        // 1-element IN collapses to single probe (zero-overhead single-range path).
        let single_in = in_filter("a", vec![Value::Integer(42)]);
        let plan = CoveringProbePlan::for_index(&cols, Some(&single_in))
            .expect("single-element IN should produce a plan");
        assert_eq!(plan.probes.len(), 1);
        assert_eq!(plan.exact_cols, 1);
        assert_eq!(plan.matched_cols, 1);
        assert!(plan.multi_col_positions.is_empty());

        // Duplicates collapse to sorted unique probes.
        let dup_in = in_filter(
            "a",
            vec![
                Value::Integer(30),
                Value::Integer(10),
                Value::Integer(20),
                Value::Integer(10),
                Value::Integer(30),
            ],
        );
        let plan = CoveringProbePlan::for_index(&cols, Some(&dup_in))
            .expect("deduplicated IN should produce a plan");
        assert_eq!(plan.probes.len(), 3);
        assert_eq!(plan.multi_col_positions, vec![0]);
        assert!(plan
            .probes
            .windows(2)
            .all(|pair| pair[0].exact_prefix < pair[1].exact_prefix));

        // Unoptimized same-column OR equality disjunction produces identical probes.
        let raw_or = Filter::Or(
            Box::new(Filter::Or(
                Box::new(eq_filter("a", Value::Integer(30))),
                Box::new(eq_filter("a", Value::Integer(10))),
            )),
            Box::new(eq_filter("a", Value::Integer(20))),
        );
        let or_plan = CoveringProbePlan::for_index(&cols, Some(&raw_or))
            .expect("raw equality OR chain should produce a plan");
        assert_eq!(or_plan.probes.len(), 3);
        for (a, b) in plan.probes.iter().zip(or_plan.probes.iter()) {
            assert_eq!(a.exact_prefix, b.exact_prefix);
        }

        // Empty IN fails closed (returns None, never false rows).
        let empty_in = in_filter("a", Vec::new());
        assert!(CoveringProbePlan::for_index(&cols, Some(&empty_in)).is_none());

        // NULL in IN fails closed on that prefix column (matched_cols == 0).
        let null_in = in_filter("a", vec![Value::Integer(1), Value::Null]);
        let null_plan = CoveringProbePlan::for_index(&cols, Some(&null_in))
            .expect("full-index fallback plan when col 0 rejected");
        assert_eq!(null_plan.matched_cols, 0);

        // Mixed numeric/text family in IN fails closed on that prefix column.
        let mixed_in = in_filter("a", vec![Value::Integer(1), Value::text("two")]);
        let mixed_plan = CoveringProbePlan::for_index(&cols, Some(&mixed_in))
            .expect("full-index fallback plan when mixed family rejected");
        assert_eq!(mixed_plan.matched_cols, 0);

        // Exact 64 probes (single col) succeeds; 65 probes fails closed.
        let sixty_four = in_filter("a", (1..=64).map(Value::Integer).collect());
        let plan_64 = CoveringProbePlan::for_index(&cols, Some(&sixty_four))
            .expect("64 probes should succeed");
        assert_eq!(plan_64.probes.len(), 64);

        let sixty_five = in_filter("a", (1..=65).map(Value::Integer).collect());
        assert!(CoveringProbePlan::for_index(&cols, Some(&sixty_five)).is_none());

        // 2-column Cartesian expansion: 8 x 8 = 64 succeeds; 9 x 8 = 72 fails closed.
        let cart_64 = Filter::And(
            Box::new(in_filter("a", (1..=8).map(Value::Integer).collect())),
            Box::new(in_filter(
                "b",
                (1..=8).map(|i| Value::text(format!("k{i}"))).collect(),
            )),
        );
        let plan_cart_64 = CoveringProbePlan::for_index(&cols, Some(&cart_64))
            .expect("8x8 = 64 Cartesian probes should succeed");
        assert_eq!(plan_cart_64.probes.len(), 64);
        assert_eq!(plan_cart_64.exact_cols, 2);
        assert_eq!(plan_cart_64.families.len(), 1 + 8);

        let cart_72 = Filter::And(
            Box::new(in_filter("a", (1..=9).map(Value::Integer).collect())),
            Box::new(in_filter(
                "b",
                (1..=8).map(|i| Value::text(format!("k{i}"))).collect(),
            )),
        );
        assert!(CoveringProbePlan::for_index(&cols, Some(&cart_72)).is_none());

        // OrderedEnd multi-prefix probe builder shares the same bounds and empty/mixed safety.
        let filter_cols = BTreeSet::from(["a".to_string(), "b".to_string()]);
        let (oe_probes, order_filtered, _, _) =
            build_ordered_end_probes(&cols, 2, Some(&cart_64), &filter_cols)
                .expect("8x8 Cartesian OrderedEnd probes should succeed");
        assert_eq!(oe_probes.len(), 64);
        assert!(!order_filtered);
        assert!(build_ordered_end_probes(&cols, 2, Some(&cart_72), &filter_cols).is_none());
        assert!(build_ordered_end_probes(&cols, 1, Some(&empty_in), &filter_cols).is_none());
        assert!(build_ordered_end_probes(&cols, 1, Some(&mixed_in), &filter_cols).is_none());
    }

    #[test]
    fn select_covering_mode_distinguishes_single_prefix_and_merge_modes() {
        let cols = vec![
            "a".to_string(),
            "b".to_string(),
            "c".to_string(),
            "id".to_string(),
        ];
        let single_in = in_filter("a", vec![Value::Integer(1)]);
        let single_plan =
            CoveringProbePlan::for_index(&cols, Some(&single_in)).expect("single plan");
        let order_b = [CoveringOrderClause {
            column: "b",
            ascending: false,
            nulls_first: true,
        }];
        let req_b = CoveringScanRequest {
            table: "t",
            projected_columns: &[],
            filter_columns: &[],
            order_columns: &[],
            filter: Some(&single_in),
            order_by: &order_b,
            offset: 0,
            limit: Some(10),
        };
        assert!(matches!(
            select_covering_mode(&cols, &single_plan, &req_b, false),
            Some(CoveringMode::Ordered {
                order_col_start: 1,
                ..
            })
        ));

        let multi_in = in_filter("a", vec![Value::Integer(1), Value::Integer(2)]);
        let multi_plan = CoveringProbePlan::for_index(&cols, Some(&multi_in)).expect("multi plan");
        assert!(matches!(
            select_covering_mode(&cols, &multi_plan, &req_b, false),
            Some(CoveringMode::OrderedMultiProbeMerge {
                order_col_start: 1,
                ..
            })
        ));
        assert!(matches!(
            select_covering_mode(&cols, &multi_plan, &req_b, true),
            Some(CoveringMode::OrderedMultiProbeMerge {
                order_col_start: 1,
                ..
            })
        ));

        let order_a = [CoveringOrderClause {
            column: "a",
            ascending: false,
            nulls_first: true,
        }];
        let req_a = CoveringScanRequest {
            table: "t",
            projected_columns: &[],
            filter_columns: &[],
            order_columns: &[],
            filter: Some(&multi_in),
            order_by: &order_a,
            offset: 0,
            limit: Some(10),
        };
        assert!(matches!(
            select_covering_mode(&cols, &multi_plan, &req_a, false),
            Some(CoveringMode::OrderedPrefixProbes {
                ascending: false,
                order_col_start: 0,
            })
        ));
    }
}
