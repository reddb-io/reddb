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

pub(super) type EndsInVain = std::collections::HashMap<u64, u8>;

pub(in crate::runtime) struct OrderedEnd {
    index: Arc<RuntimeBtreeIndex>,
    generation: u64,
    revision: u64,
    budget: PostingBudget,
    range: Range,
    prefix: Vec<u8>,
    prefix_columns: usize,
    prefix_families: Vec<ScopedFamily>,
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

enum Walk {
    Range(Range, bool),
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
        let Walk::Range(range, whole) = walk else {
            return None;
        };
        let before = self.budget.spent;
        let ids = self
            .index
            .lookup_with_rows(
                &range,
                false,
                false,
                &std::cell::Cell::new(false),
                None,
                None,
                Some(&mut self.budget),
            )
            .ok()??;
        if !self.current() {
            return None;
        }
        if !whole {
            if self.budget.spent == before {
                return None;
            }
            if self.ascending {
                let Included(last) = range.upper else {
                    return None;
                };
                self.range.lower = Excluded(last);
            } else {
                let Included(last) = range.lower else {
                    return None;
                };
                self.range.upper = Excluded(last);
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
    fn walk(
        &self,
        store: &crate::storage::unified::UnifiedStore,
        manager: &crate::storage::unified::SegmentManager,
        wanted: usize,
    ) -> Result<Walk, StoreError> {
        let Some(published) = self.index.postings(store, manager, false) else {
            return Ok(Walk::Refused);
        };
        let (lower, upper) = (as_slices(&self.range.lower), as_slices(&self.range.upper));
        if !admits_a_key(lower, upper) {
            return Ok(Walk::Refused);
        }
        let mut posting = [0; SECONDARY_KEY_BYTES_MAX];
        let prefix_len = self.prefix.len();
        if prefix_len > 0 && RuntimeBtreeIndex::has_unfiled_row(&published, &mut posting)? {
            return Ok(Walk::Refused);
        }
        let mut prefix_first = Vec::with_capacity(prefix_len + 1);
        prefix_first.extend_from_slice(&self.prefix);
        prefix_first.push(FIRST_VALUE[0]);
        let prefix_upper_owned = (prefix_len > 0)
            .then(|| successor(self.prefix.clone()))
            .flatten();
        let prefix_upper: Bound<&[u8]> = prefix_upper_owned
            .as_deref()
            .map(Excluded)
            .unwrap_or(Unbounded);
        let null_lower: Bound<&[u8]> = if prefix_len == 0 {
            Unbounded
        } else {
            Included(self.prefix.as_slice())
        };
        let mut family = published
            .ordered_range(Included(prefix_first.as_slice()), prefix_upper)?
            .next_posting(&mut posting)?
            .and_then(|(length, _)| posting.get(..length)?.get(prefix_len).copied());
        if family.is_some_and(|family| !SORTED_FAMILIES.contains(&family)) {
            return Ok(Walk::Refused);
        }
        if let Some(family) = family {
            let mut next_family = Vec::with_capacity(prefix_len + 1);
            next_family.extend_from_slice(&self.prefix);
            next_family.push(family + 1);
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
        drop(published);
        let overlay = self.index.overlay.read();
        if !overlay.scan_required.is_empty() {
            return Ok(Walk::Refused);
        }
        if !self.nulls_last {
            if !self.filtered && self.index.misses_rows(&[self.prefix_columns]) {
                return Ok(Walk::Refused);
            }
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
            if *family.get_or_insert(tag) != tag || !SORTED_FAMILIES.contains(&tag) {
                return Ok(Walk::Refused);
            }
        }
        let compared = self
            .range
            .families
            .iter()
            .find(|scope| scope.prefix.len() == prefix_len)
            .map(|scope| scope.family);
        if compared.is_some_and(|compared| family.is_some_and(|family| family != compared)) {
            return Ok(Walk::Refused);
        }
        let mut last = postings.last().filter(|_| !all).map(|(key, _)| key.clone());
        let mut keys: Vec<_> = postings
            .into_iter()
            .filter(|(_, entity_id)| !overlay.touched.contains_key(entity_id))
            .map(|(key, _)| key)
            .collect();
        let live = overlay.postings.range::<[u8], _>((lower, upper));
        let repeat = |(key, ids): (&Vec<u8>, &BTreeSet<EntityId>)| {
            std::iter::repeat_n(key.clone(), ids.len().min(wanted))
        };
        if self.ascending {
            keys.extend(live.flat_map(repeat).take(wanted));
            keys.sort_unstable();
        } else {
            keys.extend(live.rev().flat_map(repeat).take(wanted));
            keys.sort_unstable_by(|left, right| right.cmp(left));
        }
        drop(overlay);
        if !self.current() {
            return Ok(Walk::Refused);
        }
        if keys.len() >= wanted {
            let key = keys.swap_remove(wanted - 1);
            let first = last.as_ref().is_none_or(|last| {
                if self.ascending {
                    key < *last
                } else {
                    key > *last
                }
            });
            if first {
                last = Some(key);
            }
        }
        let mut range = Range {
            lower: self.range.lower.clone(),
            upper: self.range.upper.clone(),
            families: self.prefix_families.clone(),
            matched_columns: self.prefix_columns + 1,
            order_start: self.prefix_columns,
            range_column: true,
            may_lack: self.range.may_lack.clone(),
        };
        let Some(last) = last else {
            return Ok(Walk::Range(range, true));
        };
        let Some(order_key) = last.get(prefix_len..) else {
            return Ok(Walk::Refused);
        };
        if !sorts_alone(order_key) {
            return Ok(Walk::Refused);
        }
        if self.ascending {
            range.upper = Included(last);
        } else {
            range.lower = Included(last);
        }
        Ok(Walk::Range(range, false))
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

fn exact_prefix_bytes(prefix_cols: &[String], filter: &Filter) -> Option<Vec<u8>> {
    let leaves = conjuncts(filter)?;
    let mut prefix = Vec::new();
    for column in prefix_cols {
        let (key, _) = leaves
            .iter()
            .find_map(|leaf| exact_prefix_bound(column, leaf))?;
        if prefix.len() + key.len() + 1 > SECONDARY_KEY_BYTES_MAX {
            return None;
        }
        prefix.extend_from_slice(&key);
    }
    Some(prefix)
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
    let mut used_prefix = vec![false; prefix_cols.len()];
    leaves.iter().all(|leaf| {
        if let Some(pos) = prefix_cols.iter().enumerate().find_map(|(pos, col)| {
            (!used_prefix[pos] && exact_prefix_bound(col, leaf).is_some()).then_some(pos)
        }) {
            used_prefix[pos] = true;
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
        struct Candidate {
            index: Arc<RuntimeBtreeIndex>,
            prefix: Vec<u8>,
            prefix_columns: usize,
            range: Option<Range>,
            order_filtered: bool,
            residual_filter: Option<Filter>,
            residual_filter_columns: BTreeSet<String>,
        }
        let chosen = self
            .paged_btrees
            .read()
            .values()
            .filter_map(|index| {
                if index.collection != collection
                    || index.projection.is_document
                    || index.projection.columns.last().map(String::as_str) != Some(column)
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
                let prefix_columns = index.projection.columns.len() - 1;
                if prefix_columns == 0 {
                    let range = eff_filter
                        .and_then(|f| Range::for_index(&index.projection.columns, f))
                        .filter(|range| range.range_column);
                    let order_filtered = range.is_some();
                    if !order_filtered && residual_filter_columns.contains(column) {
                        return None;
                    }
                    return Some(Candidate {
                        index: Arc::clone(index),
                        prefix: Vec::new(),
                        prefix_columns: 0,
                        range,
                        order_filtered,
                        residual_filter,
                        residual_filter_columns,
                    });
                }
                let eff_filter = eff_filter?;
                let range = Range::for_index(&index.projection.columns, eff_filter)?;
                if range.order_start != prefix_columns {
                    return None;
                }
                let order_filtered = range.range_column;
                if !order_filtered && residual_filter_columns.contains(column) {
                    return None;
                }
                let prefix =
                    exact_prefix_bytes(&index.projection.columns[..prefix_columns], eff_filter)?;
                let prefix_may_lack: Vec<usize> = range
                    .may_lack
                    .iter()
                    .copied()
                    .filter(|&pos| pos < prefix_columns)
                    .collect();
                if !prefix_may_lack.is_empty() && index.misses_rows(&prefix_may_lack) {
                    return None;
                }
                Some(Candidate {
                    index: Arc::clone(index),
                    prefix,
                    prefix_columns,
                    range: Some(range),
                    order_filtered,
                    residual_filter,
                    residual_filter_columns,
                })
            })
            .min_by(|left, right| {
                right
                    .prefix_columns
                    .cmp(&left.prefix_columns)
                    .then_with(|| right.order_filtered.cmp(&left.order_filtered))
                    .then_with(|| {
                        right
                            .index
                            .projection
                            .predicate
                            .is_some()
                            .cmp(&left.index.projection.predicate.is_some())
                    })
                    .then_with(|| left.index.name.cmp(&right.index.name))
            })?;
        let Candidate {
            index,
            prefix,
            prefix_columns,
            range,
            order_filtered,
            residual_filter,
            residual_filter_columns,
        } = chosen;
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
                                && !index
                                    .projection
                                    .columns
                                    .iter()
                                    .any(|covered| covered == name)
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
        let prefix_len = prefix.len();
        let prefix_families: Vec<ScopedFamily> = range
            .as_ref()
            .map(|r| {
                r.families
                    .iter()
                    .filter(|scope| scope.prefix.len() < prefix_len)
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();
        let nulls_excluded = order_filtered
            && range.as_ref().is_some_and(|r| {
                r.families
                    .iter()
                    .all(|scope| scope.prefix.len() < prefix_len)
            });
        let mut range = range.unwrap_or(Range {
            lower: Unbounded,
            upper: Unbounded,
            families: Vec::new(),
            matched_columns: 1,
            order_start: 0,
            range_column: true,
            may_lack: Vec::new(),
        });
        range.may_lack.retain(|&pos| pos < prefix_columns);
        if prefix_columns == 0 {
            if let Unbounded = range.lower {
                range.lower = Included(FIRST_VALUE.to_vec());
            }
        } else if !order_filtered {
            let mut first_value = Vec::with_capacity(prefix_len + 1);
            first_value.extend_from_slice(&prefix);
            first_value.push(FIRST_VALUE[0]);
            range.lower = Included(first_value);
        }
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
            range,
            prefix,
            prefix_columns,
            prefix_families,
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

struct CoveringBounds {
    exact_prefix: Vec<u8>,
    lower: Bound<Vec<u8>>,
    upper: Bound<Vec<u8>>,
    families: Vec<ScopedFamily>,
    matched_cols: usize,
    order_start: usize,
    has_range_col: bool,
    range_family: Option<u8>,
}

#[derive(Clone, Copy)]
enum CoveringMode {
    Ordered {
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

fn covering_exact_prefix_bound(column: &str, filter: &Filter) -> Option<(Vec<u8>, bool)> {
    match filter {
        Filter::Compare {
            field: FieldRef::TableColumn {
                column: candidate, ..
            },
            op: CompareOp::Eq,
            value,
        } if candidate == column => {
            if !value_sorts_alone_for_covering(value) {
                return None;
            }
            let key = encode_bound(value)?;
            is_lossless_ordered_family(key[0]).then_some((key, true))
        }
        Filter::IsNull(FieldRef::TableColumn {
            column: candidate, ..
        }) if candidate == column => Some((encode_bound(&Value::Null)?, false)),
        _ => None,
    }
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

impl CoveringBounds {
    fn for_index(columns: &[String], filter: Option<&Filter>) -> Option<Self> {
        if columns.is_empty() {
            return None;
        }
        let leaves = match filter {
            Some(filter) => conjuncts(filter)?,
            None => Vec::new(),
        };
        let mut prefix = Vec::new();
        let mut families = Vec::new();
        let mut exact_cols = 0usize;
        for column in columns {
            let Some((key, require_homogeneous_family)) = leaves
                .iter()
                .find_map(|leaf| covering_exact_prefix_bound(column, leaf))
            else {
                break;
            };
            if prefix.len().saturating_add(key.len()) > SECONDARY_KEY_BYTES_MAX {
                return None;
            }
            if require_homogeneous_family {
                families.push(ScopedFamily {
                    prefix: prefix.clone(),
                    family: key[0],
                });
            }
            prefix.extend_from_slice(&key);
            exact_cols += 1;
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
                families.push(ScopedFamily {
                    prefix: prefix.clone(),
                    family,
                });
            }
            let has_suffix = exact_cols + 1 < columns.len();
            let (lower, mut upper) = bounds_below_typed(&prefix, &range, has_suffix)?;
            if prefix.is_empty() && matches!(upper, Unbounded) {
                upper = Excluded(vec![SCAN_REQUIRED]);
            }
            return Some(Self {
                exact_prefix: prefix,
                lower,
                upper,
                families,
                matched_cols: exact_cols + 1,
                order_start: exact_cols,
                has_range_col: true,
                range_family: Some(family),
            });
        }
        if exact_cols > 0 {
            let upper = successor(prefix.clone()).map(Excluded).unwrap_or(Unbounded);
            return Some(Self {
                exact_prefix: prefix.clone(),
                lower: Included(prefix),
                upper,
                families,
                matched_cols: exact_cols,
                order_start: exact_cols,
                has_range_col: false,
                range_family: None,
            });
        }
        Some(Self {
            exact_prefix: Vec::new(),
            lower: Unbounded,
            upper: Excluded(vec![SCAN_REQUIRED]),
            families,
            matched_cols: 0,
            order_start: 0,
            has_range_col: false,
            range_family: None,
        })
    }
}

fn select_covering_mode(
    columns: &[String],
    bounds: &CoveringBounds,
    req: &CoveringScanRequest<'_>,
    is_partial: bool,
) -> Option<CoveringMode> {
    if req.order_by.is_empty() {
        return (bounds.matched_cols > 0 || is_partial).then_some(CoveringMode::UnorderedRange);
    }
    let first_order = &req.order_by[0];
    let aligns_leading_order = columns
        .get(bounds.order_start)
        .is_some_and(|col| col == first_order.column);
    if aligns_leading_order && (req.limit.is_some() || bounds.matched_cols > 0 || is_partial) {
        return Some(CoveringMode::Ordered {
            ascending: first_order.ascending,
            nulls_first: first_order.nulls_first,
            order_col_start: bounds.order_start,
        });
    }
    (bounds.matched_cols > 0 || is_partial).then_some(CoveringMode::UnalignedRange)
}

fn covering_candidate_rank(
    provider: &RuntimeBtreeIndex,
    bounds: &CoveringBounds,
    mode: CoveringMode,
) -> (u8, std::cmp::Reverse<usize>, u8, usize) {
    let mode_priority = match mode {
        CoveringMode::Ordered { .. } => 0,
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
        std::cmp::Reverse(bounds.matched_cols),
        partial_priority,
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
    CoveringBounds,
    CoveringMode,
    Option<Filter>,
)> {
    let contract = db.collection_contract_arc(req.table)?;
    let guard = indexes.paged_btrees.read();
    let mut best: Option<(
        Arc<RuntimeBtreeIndex>,
        CoveringBounds,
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
        let Some(bounds) = CoveringBounds::for_index(cols, residual_filter.as_ref()) else {
            continue;
        };
        let Some(mode) = select_covering_mode(cols, &bounds, req, is_partial) else {
            continue;
        };
        let replace = match &best {
            None => true,
            Some((best_provider, best_bounds, best_mode, _)) => {
                let candidate_rank = covering_candidate_rank(provider, &bounds, mode);
                let current_rank = covering_candidate_rank(best_provider, best_bounds, *best_mode);
                candidate_rank < current_rank
                    || (candidate_rank == current_rank && provider.name < best_provider.name)
            }
        };
        if replace {
            best = Some((Arc::clone(provider), bounds, mode, residual_filter));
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
    bounds: &CoveringBounds,
    mode: CoveringMode,
) -> Result<bool, StoreError> {
    for scope in &bounds.families {
        if has_mixed_non_null_family_under(published, delta_overlay, &scope.prefix, scope.family)? {
            return Ok(false);
        }
    }
    if let CoveringMode::Ordered { .. } = mode {
        let needs_order_family_probe =
            !bounds.has_range_col || bounds.range_family == Some(ANY_NON_NULL_FAMILY);
        if needs_order_family_probe {
            if bounds.exact_prefix.len() + 1 > SECONDARY_KEY_BYTES_MAX {
                return Ok(false);
            }
            let mut non_null_start = bounds.exact_prefix.clone();
            non_null_start.push(1);
            let prefix_upper = if bounds.exact_prefix.is_empty() {
                Excluded(vec![SCAN_REQUIRED])
            } else {
                successor(bounds.exact_prefix.clone())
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
                    first_family = key.get(bounds.exact_prefix.len()).copied();
                    Ok(false)
                },
            )?;
            if let Some(fam) = first_family {
                if !is_lossless_ordered_family(fam) {
                    return Ok(false);
                }
                if has_mixed_non_null_family_under(
                    published,
                    delta_overlay,
                    &bounds.exact_prefix,
                    fam,
                )? {
                    return Ok(false);
                }
            }
        }
    }
    Ok(true)
}

fn build_covering_segments(
    bounds: &CoveringBounds,
    mode: CoveringMode,
) -> Option<Vec<(Bound<Vec<u8>>, Bound<Vec<u8>>, bool)>> {
    match mode {
        CoveringMode::UnorderedRange | CoveringMode::UnalignedRange => {
            Some(vec![(bounds.lower.clone(), bounds.upper.clone(), true)])
        }
        CoveringMode::Ordered {
            ascending,
            nulls_first,
            ..
        } => {
            if bounds.has_range_col {
                return Some(vec![(
                    bounds.lower.clone(),
                    bounds.upper.clone(),
                    ascending,
                )]);
            }
            if bounds.exact_prefix.len() + 1 > SECONDARY_KEY_BYTES_MAX {
                return None;
            }
            let mut null_start = bounds.exact_prefix.clone();
            null_start.push(0);
            let mut non_null_start = bounds.exact_prefix.clone();
            non_null_start.push(1);
            let prefix_upper = if bounds.exact_prefix.is_empty() {
                Excluded(vec![SCAN_REQUIRED])
            } else {
                successor(bounds.exact_prefix.clone())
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

impl IndexStore {
    pub(in crate::runtime) fn try_covering_btree_scan(
        &self,
        db: &crate::storage::RedDB,
        req: &CoveringScanRequest<'_>,
        mut residual_match: impl FnMut(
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
        if snapshot.branch.is_some()
            || snapshot.serializable_reader.is_some()
            || snapshot.requires_index_fallback
            || !snapshot.own_xids.is_empty()
            || snapshot
                .manager
                .snapshot_hides_real_writers(&snapshot.snapshot)
            || !snapshot.manager.is_idle_for_point_read()
        {
            return Ok(None);
        }
        let fresh = snapshot.manager.fresh_read_snapshot();
        if snapshot.manager.snapshot_hides_real_writers(&fresh)
            || snapshot.snapshot.xid != fresh.xid
            || snapshot.snapshot.in_progress != fresh.in_progress
        {
            return Ok(None);
        }
        if self.indexed_mutation_active_for(req.table) {
            return Ok(None);
        }
        let store = db.store();
        let Some(manager) = store.get_collection(req.table) else {
            return Ok(None);
        };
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
        if runtime.inner.transaction_state.has_active_transactions() {
            return Ok(None);
        }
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
        let Some(segments) = build_covering_segments(&bounds, mode) else {
            return Ok(None);
        };
        let rows_max = crate::runtime::materialization_limit::max_materialized_rows(db)?;
        let col_count = provider.projection.columns.len();
        let index_schema: Arc<Vec<Arc<str>>> = Arc::new(
            provider
                .projection
                .columns
                .iter()
                .map(|c| Arc::from(c.as_str()))
                .collect(),
        );
        let top = req.limit.and_then(|limit| req.offset.checked_add(limit));
        let ordered_col_start = match mode {
            CoveringMode::Ordered {
                order_col_start, ..
            } => Some(order_col_start),
            CoveringMode::UnorderedRange | CoveringMode::UnalignedRange => None,
        };
        let initial_cap = top.unwrap_or(64).min(1_024).min(rows_max);
        let mut accepted: Vec<CoveringKeyRow> = Vec::with_capacity(initial_cap);
        let mut decoded_buf: Vec<Value> = Vec::with_capacity(col_count);
        let mut boundary_tie_value: Option<Value> = None;
        let mut boundary_tie_count = 0usize;
        let mut postings_visited = 0usize;
        let mut used_bytes = 0usize;
        let mut admitted_bytes = 0usize;
        let mut reservations = Vec::new();
        let cancel = crate::runtime::query_budget::QueryCancellationHandle::capture();
        for (seg_lower, seg_upper, seg_ascending) in &segments {
            if !admits_a_key(as_slices(seg_lower), as_slices(seg_upper)) {
                continue;
            }
            if matches!(mode, CoveringMode::Ordered { .. })
                && top.is_some_and(|target| accepted.len() >= target)
            {
                break;
            }
            let desc_initial_batch = top
                .map(|target| target.saturating_sub(accepted.len()).saturating_add(2))
                .unwrap_or(COVERING_DESC_BATCH_INIT_MAX);
            let visit = |raw_key: &[u8], entity_id: EntityId| -> crate::RedDBResult<VisitControl> {
                if (postings_visited & 255) == 0 {
                    crate::runtime::query_budget::charge(0)?;
                    if cancel.is_active() {
                        cancel.check()?;
                    }
                }
                postings_visited += 1;
                if postings_visited > COVERING_MAX_POSTINGS_VISITED {
                    return Ok(VisitControl::Refused);
                }
                if decode_lossless_ordered_tuple(raw_key, col_count, &mut decoded_buf).is_none() {
                    return Ok(VisitControl::Refused);
                }
                if let Some(order_col) = ordered_col_start {
                    if !value_sorts_alone_for_covering(&decoded_buf[order_col]) {
                        return Ok(VisitControl::Refused);
                    }
                    if let Some(ref boundary) = boundary_tie_value {
                        if &decoded_buf[order_col] != boundary {
                            return Ok(VisitControl::Stop);
                        }
                        if boundary_tie_count >= COVERING_MAX_TIE_GROUP_ROWS {
                            return Ok(VisitControl::Refused);
                        }
                    }
                }
                if !residual_match(&index_schema, &decoded_buf, residual_filter.as_ref())? {
                    return Ok(VisitControl::Continue);
                }
                if accepted.len() >= rows_max {
                    return Ok(VisitControl::Refused);
                }
                let row_bytes = std::mem::size_of::<CoveringKeyRow>()
                    .saturating_add(col_count.saturating_mul(std::mem::size_of::<Value>()))
                    .saturating_add(
                        decoded_buf
                            .iter()
                            .map(|value| match value {
                                Value::Text(text) => text.len(),
                                _ => 0,
                            })
                            .fold(0usize, usize::saturating_add),
                    );
                used_bytes = used_bytes.saturating_add(row_bytes);
                if used_bytes > admitted_bytes {
                    let delta_bytes = used_bytes.saturating_sub(admitted_bytes).max(4 * 1024);
                    let Some(charge) = runtime.try_reserve_query_buffer_for_result(delta_bytes)
                    else {
                        return Ok(VisitControl::Refused);
                    };
                    reservations.push(charge);
                    admitted_bytes = admitted_bytes.saturating_add(delta_bytes);
                }
                if accepted.try_reserve(1).is_err() {
                    return Ok(VisitControl::Refused);
                }
                let values = std::mem::replace(&mut decoded_buf, Vec::with_capacity(col_count));
                accepted.push(CoveringKeyRow { entity_id, values });
                match mode {
                    CoveringMode::Ordered {
                        order_col_start, ..
                    } => {
                        if boundary_tie_value.is_some() {
                            boundary_tie_count += 1;
                        } else if top.is_some_and(|target| accepted.len() >= target) {
                            let tie_val = accepted
                                .last()
                                .expect("invariant: accepted non-empty after push")
                                .values[order_col_start]
                                .clone();
                            boundary_tie_value = Some(tie_val);
                            boundary_tie_count = 1;
                        }
                    }
                    CoveringMode::UnorderedRange => {
                        if top.is_some_and(|target| accepted.len() >= target) {
                            return Ok(VisitControl::Stop);
                        }
                    }
                    CoveringMode::UnalignedRange => {}
                }
                Ok(VisitControl::Continue)
            };
            let control = if *seg_ascending {
                stream_covering_segment_asc(
                    &published,
                    &delta_overlay,
                    as_slices(seg_lower),
                    as_slices(seg_upper),
                    visit,
                )?
            } else {
                stream_covering_segment_desc(
                    &published,
                    &delta_overlay,
                    seg_lower,
                    seg_upper,
                    desc_initial_batch,
                    visit,
                )?
            };
            match control {
                VisitControl::Continue => {}
                VisitControl::Stop => break,
                VisitControl::Refused => return Ok(None),
            }
        }
        let linearizable = provider.generation.load(Ordering::Acquire) == gen0
            && provider.overlay.read().revision == rev0
            && !self.indexed_mutation_active_for(req.table)
            && self.indexed_mutation_generation_for(req.table) == mut_gen0
            && !runtime.inner.transaction_state.has_active_transactions()
            && snapshot.manager.is_idle_for_point_read();
        if !linearizable {
            return Ok(None);
        }
        let order_satisfied = match mode {
            CoveringMode::Ordered {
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
        }))
    }
}
