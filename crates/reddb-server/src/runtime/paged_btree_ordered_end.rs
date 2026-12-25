//! The rows at one end of a BTREE index, for `ORDER BY column LIMIT n`.
//!
//! The index only names candidates: every row whose key lies between one end
//! and a key some postings away from it, all rows with that last key included.
//! The usual plan then applies the whole WHERE, the order and the window to
//! them. It finds `LIMIT` rows only if no row further away belongs before them.
//!
//! The walk to that last key copies a few keys and reads no row. The range it
//! bounds is read as any other range, with the same checks of its rows.

use super::*;

/// Rows further away than this many postings are left to the walk of the
/// collection if another index names the rows of a condition: it does that
/// better if it names less than one row in this many.
const FEW_ROWS: usize = 64;
/// A row found through the index costs several times one of a full read. Under
/// a condition on other columns, no more than one row in this many is looked up
/// before two of them match, so a page without a match stays almost as fast.
const ROWS_PER_LOOKUP_WITHOUT_MATCH: usize = 512;
/// After a page that was looked up in vain, as many pages with conditions on
/// the same columns are read without a lookup.
const PAGES_WITHOUT_LOOKUP: u8 = 7;
const CONDITIONS_KEPT_MAX: usize = 64;
/// Attempts to prove that an index has every row, for as long as it is open.
const PROOF_ATTEMPTS_MAX: u64 = 3;

/// Families whose keys lie in the order in which SQL sorts the values:
/// Boolean, Integer, BigInt, UnsignedInteger, Float, Text, Timestamp, Uuid,
/// Date, Time and TimestampMs.
const SORTED_FAMILIES: [u8; 11] = [1, 2, 3, 4, 5, 6, 8, 13, 24, 25, 28];
/// The keys of every value but NULL are not below this one.
const FIRST_VALUE: &[u8] = &[1];

/// Whether no other key sorts as equal to `key`. SQL compares the two zeros of
/// a float as equal, and a timestamp as a float.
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

/// The conditions under which one end of an index had hardly a match, and how
/// many pages with them are still read without a lookup.
pub(super) type EndsInVain = std::collections::HashMap<u64, u8>;

/// One end of one index, chosen for a statement.
pub(in crate::runtime) struct OrderedEnd {
    index: Arc<RuntimeBtreeIndex>,
    generation: u64,
    revision: u64,
    budget: PostingBudget,
    range: Range,
    ascending: bool,
    /// Try just OFFSET + LIMIT before asking for spare candidates.
    pub(in crate::runtime) start_at_limit: bool,
    /// Postings to read at most while hardly any row matches the WHERE.
    pub(in crate::runtime) unmatched_max: usize,
    /// Names the other columns of the WHERE, if it has any, and the end.
    conditions: Option<u64>,
    /// The WHERE excludes every row outside `range`.
    filtered: bool,
    /// NULLs come after every value, or the WHERE excludes them.
    nulls_last: bool,
    /// The definition of the table leaves no row without a value.
    not_null: bool,
}

/// The candidates of one read.
pub(in crate::runtime) struct EndRows {
    pub(in crate::runtime) ids: HashCandidates,
    /// No other row satisfies the statement.
    pub(in crate::runtime) complete: bool,
    /// No more indexed values. Missing values may still require a scan.
    pub(in crate::runtime) exhausted: bool,
}

enum Walk {
    /// The rows of this range, and whether it is the whole range.
    Range(Range, bool),
    /// Nobody knows yet whether the index has every row.
    Unproven,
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

    /// Postings to read at most, whatever they promise.
    pub(in crate::runtime) fn limit(&self) -> usize {
        self.budget.limit
    }

    pub(in crate::runtime) fn spent(&self) -> usize {
        self.budget.spent
    }

    /// Whether this page is read without a lookup, because one like it was
    /// looked up in vain. Asked once for each statement.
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

    /// Hardly any row at this end met the WHERE.
    pub(in crate::runtime) fn looked_in_vain(&self) {
        if let Some(conditions) = self.conditions {
            let mut in_vain = self.index.ends_in_vain.lock();
            if in_vain.len() >= CONDITIONS_KEPT_MAX {
                in_vain.clear();
            }
            in_vain.insert(conditions, PAGES_WITHOUT_LOOKUP);
        }
    }

    /// Whether the postings that may still be read, up to `target`, promise
    /// `wanted` rows if as many of them match as before.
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

    /// Read only the part beyond the last complete group. The target counts
    /// from the original end, including touched postings and boundary ties.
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
        let mut walk = self.walk(&store, &manager, wanted).ok()?;
        if matches!(walk, Walk::Unproven) {
            if self.budget.spent != 0
                || !self.index.prove_every_row_posted(&runtime, &manager)
                || !self.current()
            {
                return None;
            }
            walk = self.walk(&store, &manager, wanted).ok()?;
        }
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
            // All IDs sharing this key were included, even if none matched.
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

    /// The part of the range that holds `wanted` postings, from its end on.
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
        let mut family = published
            .ordered_range(Included(FIRST_VALUE), Unbounded)?
            .next_posting(&mut posting)?
            .map(|_| posting[0]);
        if family.is_some_and(|family| !SORTED_FAMILIES.contains(&family)) {
            return Ok(Walk::Refused);
        }
        if let Some(family) = family {
            let mut others = published.ordered_range(Included(&[family + 1]), Unbounded)?;
            if others.next_posting(&mut posting)?.is_some() {
                return Ok(Walk::Refused);
            }
        }
        if !self.nulls_last {
            let mut nulls = published.ordered_range(Unbounded, Excluded(FIRST_VALUE))?;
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
            // A row without the column has no posting at all.
            match overlay.every_row_posted {
                _ if self.filtered || self.not_null => {}
                Some(true) => {}
                Some(false) => return Ok(Walk::Refused),
                None => return Ok(Walk::Unproven),
            }
            let mut nulls = overlay
                .postings
                .range::<[u8], _>((Unbounded, Excluded(FIRST_VALUE)));
            if nulls.next().is_some() {
                return Ok(Walk::Refused);
            }
        }
        let mut values = overlay
            .postings
            .range::<[u8], _>((Included(FIRST_VALUE), Unbounded));
        for (key, _) in [values.next(), values.next_back()].into_iter().flatten() {
            if *family.get_or_insert(key[0]) != key[0] || !SORTED_FAMILIES.contains(&key[0]) {
                return Ok(Walk::Refused);
            }
        }

        // SQL can convert a value of another type for a comparison.
        let compared = self.range.families.first().map(|scope| scope.family);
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
        // Beyond the last posting read, others can lie before those of the
        // overlay: the end that comes first counts.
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
            families: Vec::new(),
            matched_columns: 1,
            order_start: 0,
            range_column: true,
        };
        let Some(last) = last else {
            return Ok(Walk::Range(range, true));
        };
        if !sorts_alone(&last) {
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
    /// Whether the definition of the table leaves no row without a value.
    fn excludes_null(&self) -> bool {
        self.runtime
            .upgrade()
            .and_then(|inner| {
                inner
                    .db
                    .snapshot()
                    .collection_contract_arc(&self.collection)
            })
            .is_some_and(|contract| {
                contract.declared_columns.iter().any(|declared| {
                    declared.name == self.projection.columns[0]
                        && (declared.not_null || declared.primary_key)
                })
            })
    }

    /// Compare the postings on disk with the rows on disk, once for as long as
    /// this index is open. Every later row without the column passes
    /// [`OverlayBtree::mark_omitted`], which withdraws the proof.
    fn prove_every_row_posted(
        &self,
        runtime: &RedDBRuntime,
        manager: &crate::storage::unified::SegmentManager,
    ) -> bool {
        // Another statement is at it: this one reads the collection.
        let Some(mut attempts) = self.proof_attempts.try_lock() else {
            return false;
        };
        if let Some(proven) = self.overlay.read().every_row_posted {
            return proven;
        }
        if *attempts == PROOF_ATTEMPTS_MAX {
            return false;
        }
        *attempts += 1;
        let generation = self.generation.load(Ordering::Acquire);
        let store = runtime.db().store();
        let Some(index) =
            store.secondary_index_unfenced(&self.collection, &self.name, &self.identity)
        else {
            return false;
        };
        let (Some(root), Some(source)) = (manager.backing_root_page(), manager.backing_source())
        else {
            return false;
        };
        let Some(rows) = manager.backing_count_at_root(root) else {
            return false;
        };
        if !index.covers_source(source.as_ref())
            || self.generation.load(Ordering::Acquire) != generation
        {
            return false;
        }
        let read_bytes_max = usize::try_from(runtime.memory_budget().resolved_bytes / 16)
            .unwrap_or(usize::MAX)
            .clamp(1, 16 * 1024 * 1024);
        let proven = self
            .ensure_base_certified_complete(
                &index,
                source.as_ref(),
                store.format_version(),
                read_bytes_max,
                &runtime.inner.transaction_state.snapshot_manager(),
                root,
                rows,
                u64::MAX,
                &crate::runtime::query_budget::QueryCancellationHandle::capture(),
            )
            .unwrap_or(false);
        proven && *self.overlay.write().every_row_posted.get_or_insert(true)
    }

    /// Whether at most `postings_max` postings lie in `range`.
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

impl IndexStore {
    /// The end of an index on `column` that `ORDER BY column LIMIT n` can be
    /// read from. `None` also if another index names the few rows that
    /// `filter` admits.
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
        let index = self
            .paged_btrees
            .read()
            .values()
            .filter(|index| {
                index.collection == collection
                    && index.projection.columns == [column]
                    && !index.projection.is_document
                    && !index
                        .projection
                        .uuid_columns
                        .iter()
                        .any(|name| name == column)
            })
            .min_by(|left, right| left.name.cmp(&right.name))
            .cloned()?;
        if let Some(filter) = filter {
            let others: Vec<_> = self
                .registry
                .read()
                .values()
                .filter(|other| {
                    other.collection == collection
                        && other
                            .columns
                            .iter()
                            .any(|name| name != column && filter_columns.contains(name))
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
        let range = filter
            .and_then(|filter| Range::for_index(&index.projection.columns, filter))
            .filter(|range| range.range_column);
        let filtered = range.is_some();
        // Any other condition on the column is a lookup of its own.
        if !filtered && filter_columns.contains(column) {
            return None;
        }
        // Without NULLs in the way of a comparison, as for every range read.
        let nulls_excluded = range
            .as_ref()
            .is_some_and(|range| range.families.is_empty());
        let mut range = range.unwrap_or(Range {
            lower: Unbounded,
            upper: Unbounded,
            families: Vec::new(),
            matched_columns: 1,
            order_start: 0,
            range_column: true,
        });
        if let Unbounded = range.lower {
            range.lower = Included(FIRST_VALUE.to_vec());
        }
        let revision = index.overlay.read().revision;
        // The newest page and a strict upper cursor have no residual
        // predicate. Visibility can still require another interval.
        let start_at_limit = !ascending
            && match filter {
                None => true,
                Some(Filter::Compare {
                    op: CompareOp::Lt, ..
                }) => filtered,
                _ => false,
            };
        // A condition on this column alone is met by every row of the range.
        let residual =
            filter.is_some() && !(filtered && filter_columns.iter().all(|name| name == column));
        let unmatched_max = if residual {
            manager.count() / ROWS_PER_LOOKUP_WITHOUT_MATCH
        } else {
            usize::MAX
        };
        let conditions = residual.then(|| {
            let mut hasher = DefaultHasher::new();
            (filter_columns, ascending).hash(&mut hasher);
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
            not_null: index.excludes_null(),
            index,
            range,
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
