//! Ordered secondary pages for scalar and fixed-arity composite BTREE indexes.

use super::index_store::{index_field_value, IndexMethodKind, IndexStore, RegisteredIndex};
use super::{RedDBRuntime, RuntimeInner};
use crate::storage::unified::hash_index::HashCandidates;
use crate::storage::unified::store::secondary_index::{
    SecondaryIndexIdentity, SecondaryIndexProjector, SECONDARY_KEY_BYTES_MAX,
};
use crate::storage::{EntityData, EntityId, EntityKind, StoreError, UnifiedEntity};
use reddb_engine::storage::ordered_secondary_key::encode_ordered_key;
use reddb_rql::ast::{CompareOp, FieldRef, Filter, OrderByClause};
use reddb_types::{value_to_canonical_key, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::ops::Bound::{self, Excluded, Included, Unbounded};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};

// Every valid family tag is below 255. An unrepresentable key retains a
// physical marker; the query then takes the existing authoritative scan.
// Never silently omit oversized or unsupported values from a complete index.
const SCAN_REQUIRED: u8 = 255;

struct BtreeProjection {
    uuid_columns: Arc<[String]>,
    columns: Vec<String>,
    schema: Option<Arc<Vec<String>>>,
}

impl BtreeProjection {
    #[inline]
    fn encode_fields(
        &self,
        fields: &[(String, Value)],
        output: &mut [u8; SECONDARY_KEY_BYTES_MAX],
    ) -> Result<Option<usize>, StoreError> {
        let mut length = 0;
        for column in &self.columns {
            let Some(value) = index_field_value(fields, column) else {
                return Ok(None);
            };
            let uuid =
                super::index_store::legacy_index_uuid(&self.uuid_columns, column, value.as_ref());
            let Some(key) = value_to_canonical_key(uuid.as_ref().unwrap_or(value.as_ref())) else {
                output[0] = SCAN_REQUIRED;
                return Ok(Some(1));
            };
            match encode_ordered_key(&key, &mut output[length..]) {
                Ok(written) => length += written,
                Err(StoreError::ReadLimitExceeded { .. }) => {
                    output[0] = SCAN_REQUIRED;
                    return Ok(Some(1));
                }
                Err(error) => return Err(error),
            }
        }
        Ok(Some(length))
    }

    fn project_fields(&self, fields: &[(String, Value)]) -> Result<Option<Vec<u8>>, StoreError> {
        let mut output = [0; SECONDARY_KEY_BYTES_MAX];
        Ok(self
            .encode_fields(fields, &mut output)?
            .map(|len| output[..len].to_vec()))
    }
}

impl SecondaryIndexProjector for BtreeProjection {
    fn project(
        &self,
        entity: &UnifiedEntity,
        output: &mut [u8; SECONDARY_KEY_BYTES_MAX],
    ) -> Result<Option<usize>, StoreError> {
        if entity.xmax != 0 || !matches!(entity.kind, EntityKind::TableRow { .. }) {
            return Ok(None);
        }
        let EntityData::Row(row) = &entity.data else {
            return Ok(None);
        };
        let selected = |name: &str| {
            name == "body"
                || self
                    .columns
                    .iter()
                    .any(|column| name == column || column.split('.').next() == Some(name))
        };
        let fields: Vec<_> = if let Some(named) = &row.named {
            named
                .iter()
                .filter(|(name, _)| selected(name))
                .map(|(name, value)| (name.clone(), value.clone()))
                .collect()
        } else if let Some(schema) = row.schema.as_ref().or(self.schema.as_ref()) {
            schema
                .iter()
                .zip(&row.columns)
                .filter(|(name, _)| selected(name))
                .map(|(name, value)| (name.clone(), value.clone()))
                .collect()
        } else {
            Vec::new()
        };
        self.encode_fields(&fields, output)
    }
}

/// The definition a BTREE tree is published under: encoding, uniqueness, the
/// indexed columns and the collection schema the projection read them with.
fn ordered_identity(
    index: &RegisteredIndex,
    schema: Option<&[String]>,
    uuid_columns: &[String],
) -> SecondaryIndexIdentity {
    let codec_version =
        crate::storage::unified::store::secondary_index::runtime_secondary_index_codec_version();
    let mut digest = Sha256::new();
    digest.update(match codec_version {
        2 => b"runtime-btree-current-ordered-v2".as_slice(),
        _ => b"runtime-btree-current-ordered-v3".as_slice(),
    });
    // Legacy ordered roots distinguished TEXT from UUID. Bind the indexed UUID positions.
    for (position, name) in index.columns.iter().enumerate() {
        if uuid_columns.contains(name) {
            digest.update(b"uuid-16");
            digest.update((position as u64).to_le_bytes());
        }
    }
    digest.update([u8::from(index.unique), u8::from(schema.is_some())]);
    for names in [index.columns.as_slice(), schema.unwrap_or(&[])] {
        digest.update((names.len() as u64).to_le_bytes());
        for name in names {
            digest.update((name.len() as u64).to_le_bytes());
            digest.update(name.as_bytes());
        }
    }
    SecondaryIndexIdentity {
        codec_version,
        definition: digest.finalize().into(),
    }
}

pub(super) struct RuntimeBtreeIndex {
    runtime: Weak<RuntimeInner>,
    collection: String,
    name: String,
    identity: SecondaryIndexIdentity,
    projection: Arc<BtreeProjection>,
    overlay: parking_lot::RwLock<OverlayBtree>,
    /// Bumped before a checkpoint retires the overlay for the index it
    /// published. A range read without the publication lock checks it around
    /// its reads of the tree and the overlay: unchanged, they belong together.
    generation: AtomicU64,
}

/// Attempts of a range read without the publication lock before it takes it.
const UNFENCED_ATTEMPTS: usize = 3;

/// What a range read without the publication lock found.
enum Unfenced {
    /// The answer the fenced read gives too: the rows, or `None` when the
    /// index cannot answer this range.
    Done(Option<Vec<EntityId>>),
    /// A checkpoint retired the overlay during the reads: try again.
    Retry,
    /// Only the fenced read can answer.
    Fenced,
}

#[derive(Default)]
struct OverlayBtree {
    // A plan hint only. Even a fingerprint collision can only select the SQL scan.
    last_broad_range: AtomicU64,
    postings: BTreeMap<Vec<u8>, BTreeSet<EntityId>>,
    scan_required: BTreeSet<EntityId>,
    revision: u64,
    touched: std::collections::HashMap<EntityId, (u64, Option<Vec<u8>>)>,
    /// Bytes held, kept current by every change: memory accounting asks on
    /// every statement and must not walk the overlay to answer.
    bytes: usize,
}

/// Accounting weights of the overlay's entries.
/// A range read through the index admits at most one row in this many of the
/// collection, and never fewer than [`RANGE_CANDIDATES_MIN`]. Measured on
/// disk-resident rows, a candidate costs about thirty times what the same row
/// costs a walk of the collection.
const RANGE_SELECTIVITY: usize = 32;
const RANGE_CANDIDATES_MIN: usize = 64;
const OVERLAY_POSTING_BYTES: usize = 96;
const OVERLAY_ROW_BYTES: usize = 48;
const OVERLAY_REVISION_BYTES: usize = std::mem::size_of::<u64>();
const OVERLAY_ID_BYTES: usize = std::mem::size_of::<EntityId>();

impl OverlayBtree {
    fn insert(&mut self, key: Vec<u8>, entity_id: EntityId) {
        self.remove_current(entity_id);
        if key.as_slice() == [SCAN_REQUIRED] {
            if self.scan_required.insert(entity_id) {
                self.bytes += OVERLAY_ID_BYTES + OVERLAY_ROW_BYTES;
            }
        } else {
            if !self.postings.contains_key(&key) {
                self.bytes += key.len() + OVERLAY_POSTING_BYTES;
            }
            if self
                .postings
                .entry(key.clone())
                .or_default()
                .insert(entity_id)
            {
                self.bytes += OVERLAY_ID_BYTES;
            }
        }
        self.bytes += key.len();
        self.touch(entity_id, Some(key));
    }

    fn remove_current(&mut self, entity_id: EntityId) {
        *self.last_broad_range.get_mut() = 0;
        let Some((_, previous)) = self.touched.remove(&entity_id) else {
            return;
        };
        self.release_touch(entity_id, previous.as_deref());
    }

    fn release_touch(&mut self, entity_id: EntityId, previous: Option<&[u8]>) {
        self.release(OVERLAY_ROW_BYTES + OVERLAY_REVISION_BYTES);
        let Some(key) = previous else {
            return;
        };
        self.release(key.len());
        if key == [SCAN_REQUIRED] {
            if self.scan_required.remove(&entity_id) {
                self.release(OVERLAY_ID_BYTES + OVERLAY_ROW_BYTES);
            }
            return;
        }
        let Some(ids) = self.postings.get_mut(key) else {
            return;
        };
        let removed = ids.remove(&entity_id);
        let emptied = ids.is_empty();
        if removed {
            self.release(OVERLAY_ID_BYTES);
        }
        if emptied {
            self.postings.remove(key);
            self.release(key.len() + OVERLAY_POSTING_BYTES);
        }
    }

    fn release(&mut self, bytes: usize) {
        self.bytes = self.bytes.saturating_sub(bytes);
    }

    fn remove(&mut self, entity_id: EntityId) {
        self.remove_current(entity_id);
        self.touch(entity_id, None);
    }

    fn touch(&mut self, id: EntityId, key: Option<Vec<u8>>) {
        self.revision = self
            .revision
            .checked_add(1)
            .expect("B-tree overlay revision exhausted");
        self.bytes += OVERLAY_ROW_BYTES + OVERLAY_REVISION_BYTES;
        self.touched.insert(id, (self.revision, key));
    }

    /// Drop what the checkpoint at `cut` published, but not the entries of
    /// the rows it deferred: their postings were not published.
    fn retire_through(
        &mut self,
        cut: u64,
        deferred: crate::storage::unified::hash_index::DeferredRows<'_>,
    ) -> Option<Self> {
        use crate::storage::unified::hash_index::DeferredRows;
        let kept = match deferred {
            DeferredRows::Unknown => return None,
            DeferredRows::Rows(rows) => Some(rows),
            DeferredRows::None => None,
        };
        if self.revision == cut && kept.is_none() {
            // Return the old allocations for destruction outside the publication lock.
            return Some(std::mem::replace(
                self,
                Self {
                    revision: cut,
                    ..Default::default()
                },
            ));
        }
        *self.last_broad_range.get_mut() = 0;
        let mut touched = std::mem::take(&mut self.touched);
        touched.retain(|id, (revision, key)| {
            if *revision > cut || kept.is_some_and(|rows| rows.contains(id)) {
                return true;
            }
            self.release_touch(*id, key.as_deref());
            false
        });
        self.touched = touched;
        None
    }

    fn memory_bytes(&self) -> u64 {
        self.bytes as u64
    }

    /// The same total, recounted from the entries.
    #[cfg(test)]
    fn recounted_bytes(&self) -> u64 {
        let postings = self
            .postings
            .iter()
            .map(|(key, ids)| key.len() + OVERLAY_POSTING_BYTES + ids.len() * OVERLAY_ID_BYTES)
            .sum::<usize>();
        let touched = self
            .touched
            .values()
            .map(|(_, key)| {
                key.as_ref().map_or(0, Vec::len) + OVERLAY_ROW_BYTES + OVERLAY_REVISION_BYTES
            })
            .sum::<usize>();
        (postings + touched + self.scan_required.len() * (OVERLAY_ID_BYTES + OVERLAY_ROW_BYTES))
            as u64
    }
}

struct Range {
    lower: Bound<Vec<u8>>,
    upper: Bound<Vec<u8>>,
    families: Vec<ScopedFamily>,
    matched_columns: usize,
    order_start: usize,
    range_column: bool,
}

impl Range {
    /// False for bounds no key lies between, such as `BETWEEN 5 AND 3`.
    fn admits_a_key(&self) -> bool {
        admits_a_key(as_slices(&self.lower), as_slices(&self.upper))
    }

    fn bounds_fingerprint(&self) -> u64 {
        let mut hash = DefaultHasher::new();
        self.lower.hash(&mut hash);
        self.upper.hash(&mut hash);
        hash.finish().max(1)
    }
}

struct ScopedFamily {
    prefix: Vec<u8>,
    family: u8,
}

// The shortest byte prefix strictly following a complete ordered key (or an
// entire tuple-prefix block). None means the byte range has no finite upper end.
fn successor(mut key: Vec<u8>) -> Option<Vec<u8>> {
    let position = key.iter().rposition(|byte| *byte != u8::MAX)?;
    key[position] += 1;
    key.truncate(position + 1);
    Some(key)
}

/// The bytes of the first `values` values of an ordered key, for the families
/// an equality prefix or a range of [`Range::for_index`] admits. `None` for
/// any other family, or a key shorter than those values.
fn encoded_prefix_len(key: &[u8], values: usize) -> Option<usize> {
    let mut at = 0;
    for _ in 0..values {
        let family = *key.get(at)?;
        at += 1;
        match family {
            0 => {}
            2..=4 => at += 8,
            6 => loop {
                let byte = *key.get(at)?;
                at += 1;
                if byte == 0 {
                    // NUL is escaped as 0, 255; 0, 0 ends the text.
                    match *key.get(at)? {
                        0 => {
                            at += 1;
                            break;
                        }
                        255 => at += 1,
                        _ => return None,
                    }
                }
            },
            _ => return None,
        }
    }
    (at <= key.len()).then_some(at)
}

/// `range`, a range over one column, below `prefix`: the keys that begin
/// with `prefix` and whose next value `range` admits. `has_suffix` when
/// other columns follow that one in the key.
fn bounds_below(
    prefix: &[u8],
    range: &Range,
    has_suffix: bool,
) -> Option<(Bound<Vec<u8>>, Bound<Vec<u8>>)> {
    let with_prefix = |key: &Vec<u8>| -> Option<Vec<u8>> {
        if prefix.len() + key.len() > SECONDARY_KEY_BYTES_MAX {
            return None;
        }
        let mut joined = prefix.to_vec();
        joined.extend_from_slice(key);
        Some(joined)
    };
    let lower = match &range.lower {
        Included(key) => Included(with_prefix(key)?),
        Excluded(key) => Excluded(with_prefix(key)?),
        Unbounded if !prefix.is_empty() => Included(prefix.to_vec()),
        Unbounded => Unbounded,
    };
    let upper = match &range.upper {
        Included(key) if has_suffix => successor(with_prefix(key)?)
            .map(Excluded)
            .unwrap_or(Unbounded),
        Included(key) => Included(with_prefix(key)?),
        Excluded(key) => Excluded(with_prefix(key)?),
        Unbounded => successor(prefix.to_vec())
            .map(Excluded)
            .unwrap_or(Unbounded),
    };
    Some((lower, upper))
}

fn as_slices(bound: &Bound<Vec<u8>>) -> Bound<&[u8]> {
    bound.as_ref().map(Vec::as_slice)
}

/// Visit the postings of `[lower, upper)` in key order: the published ones
/// the overlay does not supersede, merged with the overlay's own, until
/// `visit` returns false.
fn admits_a_key(lower: Bound<&[u8]>, upper: Bound<&[u8]>) -> bool {
    match (lower, upper) {
        (Included(low), Included(high)) => low <= high,
        (Included(low) | Excluded(low), Included(high) | Excluded(high)) => low < high,
        _ => true,
    }
}

fn for_each_merged_posting(
    index: &crate::storage::unified::store::secondary_index::SecondaryIndexRead,
    overlay: &OverlayBtree,
    lower: Bound<&[u8]>,
    upper: Bound<&[u8]>,
    mut visit: impl FnMut(&[u8], EntityId) -> Result<bool, StoreError>,
) -> Result<(), StoreError> {
    if !admits_a_key(lower, upper) {
        return Ok(());
    }
    let mut posting = [0; SECONDARY_KEY_BYTES_MAX];
    let mut cursor = index.ordered_range(lower, upper)?;
    let mut physical = cursor.next_posting(&mut posting)?;
    let mut live = overlay
        .postings
        .range::<[u8], _>((lower, upper))
        .flat_map(|(key, entity_ids)| {
            entity_ids
                .iter()
                .copied()
                .map(move |entity_id| (key.as_slice(), entity_id))
        })
        .peekable();
    loop {
        let take_physical = match (physical, live.peek()) {
            (Some((length, _)), Some((live_key, _))) => posting[..length] <= **live_key,
            (Some(_), None) => true,
            (None, Some(_)) => false,
            (None, None) => return Ok(()),
        };
        let go_on = if take_physical {
            let (length, entity_id) = physical.expect("physical posting is present");
            let key = posting[..length].to_vec();
            physical = cursor.next_posting(&mut posting)?;
            if overlay.touched.contains_key(&entity_id) {
                continue;
            }
            visit(&key, entity_id)?
        } else {
            let (key, entity_id) = live.next().expect("live posting is present");
            visit(key, entity_id)?
        };
        if !go_on {
            return Ok(());
        }
    }
}

// A bounded, iterative AND walk. Unsupported predicates remain residual SQL
// checks; never extract a candidate restriction from inside an OR.
/// The column and values of `column IN (v, …)`, or of a disjunction of
/// equalities and `IN` lists over one column, which means the same list.
/// `None` past [`IN_LOOKUP_VALUES_MAX`] values or for any other disjunct.
fn equality_disjunction(filter: &Filter) -> Option<(&FieldRef, Vec<reddb_types::Value>)> {
    let mut pending = vec![filter];
    let mut column: Option<&FieldRef> = None;
    let mut values = Vec::new();
    while let Some(filter) = pending.pop() {
        let (field, more) = match filter {
            Filter::Or(left, right) => {
                pending.push(right);
                pending.push(left);
                continue;
            }
            Filter::Compare {
                field,
                op: CompareOp::Eq,
                value,
            } => (field, std::slice::from_ref(value)),
            Filter::In { field, values } => (field, values.as_slice()),
            _ => return None,
        };
        if !matches!(field, FieldRef::TableColumn { .. }) || *column.get_or_insert(field) != field {
            return None;
        }
        values.extend_from_slice(more);
        if values.len() > IN_LOOKUP_VALUES_MAX {
            return None;
        }
    }
    Some((column?, values))
}

fn conjuncts(filter: &Filter) -> Option<Vec<&Filter>> {
    let mut pending = vec![filter];
    let mut leaves = Vec::new();
    while let Some(filter) = pending.pop() {
        match filter {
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

fn encode_bound(value: &reddb_types::Value) -> Option<Vec<u8>> {
    let key = value_to_canonical_key(value)?;
    let mut output = [0; SECONDARY_KEY_BYTES_MAX];
    let length = encode_ordered_key(&key, &mut output).ok()?;
    Some(output[..length].to_vec())
}

fn exact_prefix_bound(column: &str, filter: &Filter) -> Option<(Vec<u8>, bool)> {
    match filter {
        Filter::Compare {
            field: FieldRef::TableColumn {
                column: candidate, ..
            },
            op: CompareOp::Eq,
            value,
        } if candidate == column => {
            let key = encode_bound(value)?;
            // Equality can follow SQL coercion rules. Keep the existing
            // conservative families until the remaining coercions (notably
            // floating signed zero) have their own qualified ordered lookup.
            matches!(key[0], 2 | 3 | 4 | 6).then_some((key, true))
        }
        Filter::IsNull(FieldRef::TableColumn {
            column: candidate, ..
        }) if candidate == column => {
            // IS NULL is an exact family match: values from another family
            // cannot compare equal through SQL coercion, so a mixed column
            // does not force the authoritative scan fallback.
            Some((encode_bound(&Value::Null)?, false))
        }
        _ => None,
    }
}

/// The family of a range that admits every value but NULL (`IS NOT NULL`):
/// no SQL comparison is involved, so the values of any family qualify.
const ANY_NON_NULL_FAMILY: u8 = u8::MAX;

impl Range {
    fn from_filter(filter: &Filter) -> Option<(&str, Self)> {
        let (field, lower, upper, family) = match filter {
            // NULL encodes with the lowest family tag (0): every other value
            // sorts after it.
            Filter::IsNotNull(field) => (field, Included(vec![1]), Unbounded, ANY_NON_NULL_FAMILY),
            Filter::Between { field, low, high } => {
                let low = encode_bound(low)?;
                let high = encode_bound(high)?;
                if low[0] != high[0] {
                    return None;
                }
                let family = low[0];
                (field, Included(low), Included(high), family)
            }
            Filter::Compare { field, op, value } => {
                let key = encode_bound(value)?;
                let family = key[0];
                let (lower, upper) = match op {
                    CompareOp::Lt => (Unbounded, Excluded(key)),
                    CompareOp::Le => (Unbounded, Included(key)),
                    CompareOp::Gt => (Included(successor(key)?), Unbounded),
                    CompareOp::Ge => (Included(key), Unbounded),
                    _ => return None,
                };
                (field, lower, upper, family)
            }
            _ => return None,
        };
        // Start with integral and text ranges. Other families keep the SQL scan
        // until their coercions (including floating signed zero) are qualified.
        if !matches!(family, 2 | 3 | 4 | 6 | ANY_NON_NULL_FAMILY) {
            return None;
        }
        let FieldRef::TableColumn { column, .. } = field else {
            return None;
        };
        Some((
            column,
            Self {
                lower,
                upper,
                families: vec![ScopedFamily {
                    prefix: Vec::new(),
                    family,
                }],
                matched_columns: 1,
                order_start: 0,
                range_column: true,
            },
        ))
    }

    /// The part of this one-column range that `other`, a range over the same
    /// column, also admits. Bounds of another family, and bounds that admit
    /// nothing together, leave this range as it is: the complete filter is
    /// applied to every candidate either way.
    fn narrowed_by(mut self, other: Self) -> Self {
        // A comparison already excludes NULL: it is the narrower range.
        if self.families[0].family == ANY_NON_NULL_FAMILY {
            return other;
        }
        if other.families[0].family == ANY_NON_NULL_FAMILY {
            return self;
        }
        if self.families[0].family != other.families[0].family {
            return self;
        }
        // Of two lower bounds the later one admits less, and at the same key
        // the one that excludes it; upper bounds mirror that.
        let lower_rank = |bound: &std::ops::Bound<Vec<u8>>| match bound {
            Unbounded => None,
            Included(key) => Some((key.clone(), false)),
            Excluded(key) => Some((key.clone(), true)),
        };
        let upper_rank = |bound: &std::ops::Bound<Vec<u8>>| match bound {
            Unbounded => None,
            Included(key) => Some((key.clone(), true)),
            Excluded(key) => Some((key.clone(), false)),
        };
        let lower = match (lower_rank(&self.lower), lower_rank(&other.lower)) {
            (Some(mine), Some(theirs)) if theirs > mine => other.lower,
            (None, Some(_)) => other.lower,
            _ => self.lower.clone(),
        };
        let upper = match (upper_rank(&self.upper), upper_rank(&other.upper)) {
            (Some(mine), Some(theirs)) if theirs < mine => other.upper,
            (None, Some(_)) => other.upper,
            _ => self.upper.clone(),
        };
        let admits_a_key = match (&lower, &upper) {
            (Included(low), Included(high)) => low <= high,
            (Included(low) | Excluded(low), Included(high) | Excluded(high)) => low < high,
            _ => true,
        };
        if admits_a_key {
            self.lower = lower;
            self.upper = upper;
        }
        self
    }

    fn for_index(columns: &[String], filter: &Filter) -> Option<Self> {
        if columns.is_empty() {
            return None;
        }
        let leaves = conjuncts(filter)?;
        let mut prefix = Vec::new();
        let mut families = Vec::new();
        let mut append_exact = |column: &str| -> Option<()> {
            let (key, require_homogeneous_family) = leaves
                .iter()
                .find_map(|filter| exact_prefix_bound(column, filter))?;
            if prefix.len() + key.len() > SECONDARY_KEY_BYTES_MAX {
                return None;
            }
            if require_homogeneous_family {
                families.push(ScopedFamily {
                    prefix: prefix.clone(),
                    family: key[0],
                });
            }
            prefix.extend_from_slice(&key);
            Some(())
        };

        let mut exact_columns = 0;
        for column in columns {
            if append_exact(column).is_none() {
                break;
            }
            exact_columns += 1;
        }

        // `c >= x AND c < y` are two conditions on the range column: the
        // rows of interest lie in both.
        let trailing_range = columns.get(exact_columns).and_then(|range_column| {
            leaves
                .iter()
                .filter_map(|filter| {
                    let (column, range) = Self::from_filter(filter)?;
                    (column == range_column).then_some(range)
                })
                .reduce(Self::narrowed_by)
        });
        if let Some(mut range) = trailing_range {
            let family = range.families[0].family;
            // Values of any family qualify for IS NOT NULL: nothing to scope.
            if family != ANY_NON_NULL_FAMILY {
                families.push(ScopedFamily {
                    prefix: prefix.clone(),
                    family,
                });
            }
            let has_suffix = exact_columns + 1 < columns.len();
            (range.lower, range.upper) = bounds_below(&prefix, &range, has_suffix)?;
            range.families = families;
            range.matched_columns = exact_columns + 1;
            range.order_start = exact_columns;
            range.range_column = true;
            return Some(range);
        }

        // A leading exact prefix is enough to seek a composite tree even when
        // the remaining columns are used only for ordering. SQL execution
        // still reapplies the complete filter to every returned candidate.
        (exact_columns > 0).then(|| Self {
            lower: Included(prefix.clone()),
            upper: successor(prefix).map(Excluded).unwrap_or(Unbounded),
            families,
            matched_columns: exact_columns,
            order_start: exact_columns,
            range_column: false,
        })
    }

    fn supports_order(
        &self,
        columns: &[String],
        order_by: &[OrderByClause],
        not_null: impl Fn(&str) -> bool,
    ) -> bool {
        if order_by.is_empty() || self.order_start + order_by.len() > columns.len() {
            return false;
        }
        order_by.iter().enumerate().all(|(offset, clause)| {
            let expected = &columns[self.order_start + offset];
            let field_matches = matches!(
                &clause.field,
                FieldRef::TableColumn { column, .. } if column == expected
            );
            let null_order_matches =
                clause.nulls_first || not_null(expected) || (offset == 0 && self.range_column);
            clause.expr.is_none() && clause.ascending && field_matches && null_order_matches
        })
    }

    fn contains(&self, key: &[u8]) -> bool {
        let above = match &self.lower {
            Included(low) => key >= low.as_slice(),
            Excluded(low) => key > low.as_slice(),
            Unbounded => true,
        };
        let below = match &self.upper {
            Included(high) => key <= high.as_slice(),
            Excluded(high) => key < high.as_slice(),
            Unbounded => true,
        };
        above && below
    }
}

impl RuntimeBtreeIndex {
    fn supports_order(&self, range: &Range, order_by: &[OrderByClause]) -> bool {
        let contract = self
            .runtime
            .upgrade()
            .and_then(|inner| inner.db.snapshot().collection_contract(&self.collection));
        range.supports_order(&self.projection.columns, order_by, |column| {
            contract.as_ref().is_some_and(|contract| {
                contract.declared_columns.iter().any(|declared| {
                    declared.name == column && (declared.not_null || declared.primary_key)
                })
            })
        })
    }

    pub(super) fn memory_bytes(&self) -> u64 {
        (std::mem::size_of::<Self>()
            + std::mem::size_of::<BtreeProjection>()
            + 64
            + self.collection.len()
            + self.name.len()
            + self
                .projection
                .columns
                .iter()
                .map(|column| column.len() + 24)
                .sum::<usize>()
            + self
                .projection
                .schema
                .as_ref()
                .map_or(0, |schema| schema.iter().map(|name| name.len() + 24).sum())) as u64
            + self.overlay.read().memory_bytes()
    }

    fn overlay_insert(
        &self,
        entity_id: EntityId,
        fields: &[(String, Value)],
    ) -> Result<(), String> {
        let Some(key) = self
            .projection
            .project_fields(fields)
            .map_err(|error| error.to_string())?
        else {
            return Ok(());
        };
        self.overlay.write().insert(key, entity_id);
        Ok(())
    }

    fn overlay_delete(
        &self,
        entity_id: EntityId,
        fields: &[(String, Value)],
    ) -> Result<(), String> {
        let Some(_key) = self
            .projection
            .project_fields(fields)
            .map_err(|error| error.to_string())?
        else {
            // Update hooks also publish one changed column at a time. A
            // partial composite key must not erase the full-row projection
            // installed by `overlay_update` above those hooks.
            return Ok(());
        };
        self.overlay.write().remove(entity_id);
        Ok(())
    }

    fn overlay_update(
        &self,
        entity_id: EntityId,
        old_fields: &[(String, Value)],
        new_fields: &[(String, Value)],
    ) -> Result<(), String> {
        let old_key = self
            .projection
            .project_fields(old_fields)
            .map_err(|error| error.to_string())?;
        let new_key = self
            .projection
            .project_fields(new_fields)
            .map_err(|error| error.to_string())?;
        if old_key == new_key {
            return Ok(());
        }
        let mut overlay = self.overlay.write();
        let _ = old_key;
        if let Some(key) = new_key {
            overlay.insert(key, entity_id);
        } else {
            overlay.remove(entity_id);
        }
        Ok(())
    }

    /// `None` when this index cannot answer. `not_selective` is then set if
    /// the only reason is that the range covers too much of the collection:
    /// another index may bound the same statement by a different column. Any
    /// other refusal means the statement needs the collection itself.
    /// Rows of the collection, for the bound of a read through the index.
    fn collection_rows(&self) -> Option<usize> {
        let inner = self.runtime.upgrade()?;
        let runtime = RedDBRuntime {
            inner,
            background_tasks: None,
        };
        let manager = runtime.db().store().get_collection(&self.collection)?;
        Some(manager.count())
    }

    fn lookup(
        &self,
        range: &Range,
        preserve_index_order: bool,
        not_selective: &std::cell::Cell<bool>,
        distinct: Option<&DistinctWalk<'_>>,
    ) -> crate::RedDBResult<Option<HashCandidates>> {
        // No key lies between the bounds: no row matches, and an ordered map
        // refuses such a range.
        if !range.admits_a_key() {
            return Ok(Some(HashCandidates::owned(Vec::new(), Box::new(()))));
        }
        let inner = self
            .runtime
            .upgrade()
            .ok_or_else(|| crate::RedDBError::Internal("BTREE runtime closed".into()))?;
        let runtime = RedDBRuntime {
            inner,
            background_tasks: None,
        };
        let ceiling = usize::try_from(runtime.memory_accounting().budget().resolved_bytes / 16)
            .unwrap_or(usize::MAX)
            .max(1);
        let mut limit = ceiling.min(64 * 1024);
        loop {
            match self.lookup_with_limit(
                &runtime,
                range,
                limit,
                preserve_index_order,
                not_selective,
                distinct,
            ) {
                Err(StoreError::ReadLimitExceeded { required_bytes, .. })
                    if limit < ceiling && required_bytes <= ceiling =>
                {
                    limit = limit.saturating_mul(2).max(required_bytes).min(ceiling);
                }
                result => return result.map_err(crate::RedDBError::from),
            }
        }
    }

    /// The walk of [`DistinctWalk`] under the publication fence: for each
    /// group of `range` the first rows that its inner window admits.
    /// `None` when the index cannot vouch for a group it skipped or for a
    /// posting it read, or when the walk outgrows a range read's bound.
    #[allow(clippy::too_many_arguments)]
    fn distinct_walk(
        &self,
        manager: &crate::storage::unified::SegmentManager,
        index: &crate::storage::unified::store::secondary_index::SecondaryIndexRead,
        overlay: &OverlayBtree,
        range: &Range,
        walk: &DistinctWalk<'_>,
        read_bytes_max: usize,
        ids_max: usize,
        ids: &mut Vec<EntityId>,
    ) -> Result<Option<()>, StoreError> {
        // Each group sought and each row read count: a walk that visits more
        // than a range read would admit is answered by the walk of the
        // collection. The family probes of a group are seeks that find nothing.
        let budget = (manager.count() / RANGE_SELECTIVITY).max(RANGE_CANDIDATES_MIN);
        let mut spent = 0usize;
        let mut key = [0; SECONDARY_KEY_BYTES_MAX];
        let mut groups = 0usize;
        let mut seek = range.lower.clone();
        let exhausted = loop {
            if groups == walk.groups_max {
                break false;
            }
            spent += 1;
            let mut next = None;
            for_each_merged_posting(
                index,
                overlay,
                as_slices(&seek),
                as_slices(&range.upper),
                |posting, _| {
                    next = Some(posting.to_vec());
                    Ok(false)
                },
            )?;
            if spent > budget {
                return Ok(None);
            }
            let Some(next) = next else {
                break true;
            };
            let Some(length) = encoded_prefix_len(&next, range.matched_columns) else {
                return Ok(None);
            };
            let group = next[..length].to_vec();
            let group_end = successor(group.clone());
            let (lower, upper) = match walk.inner {
                Some(inner) => {
                    let family = inner.families[0].family;
                    if family != ANY_NON_NULL_FAMILY {
                        // SQL may coerce a value of another family into the
                        // window: such a value under this group needs the walk.
                        let mut family_start = group.clone();
                        family_start.push(family);
                        let mut family_end = group.clone();
                        family_end.push(family + 1);
                        let group_upper = group_end.clone().map(Excluded).unwrap_or(Unbounded);
                        for (lower, upper) in [
                            (Included(group.clone()), Excluded(family_start)),
                            (Included(family_end), group_upper),
                        ] {
                            let mut other = false;
                            for_each_merged_posting(
                                index,
                                overlay,
                                as_slices(&lower),
                                as_slices(&upper),
                                |_, _| {
                                    other = true;
                                    Ok(false)
                                },
                            )?;
                            if other {
                                return Ok(None);
                            }
                        }
                    }
                    let Some(bounds) = bounds_below(&group, inner, walk.inner_has_suffix) else {
                        return Ok(None);
                    };
                    bounds
                }
                None => (
                    Included(group.clone()),
                    group_end.clone().map(Excluded).unwrap_or(Unbounded),
                ),
            };
            let before = ids.len();
            let mut refused = false;
            for_each_merged_posting(
                index,
                overlay,
                as_slices(&lower),
                as_slices(&upper),
                |posting, entity_id| {
                    spent += 1;
                    if spent > budget {
                        refused = true;
                        return Ok(false);
                    }
                    let Some(entity) = manager.try_get(entity_id, read_bytes_max)? else {
                        // A posting without its row cannot vouch for its group.
                        refused = true;
                        return Ok(false);
                    };
                    let required_bytes =
                        crate::storage::unified::memory_size::entity_bytes(&entity);
                    if required_bytes > read_bytes_max {
                        return Err(StoreError::ReadLimitExceeded {
                            required_bytes,
                            limit_bytes: read_bytes_max,
                        });
                    }
                    // The row must still carry the key it is filed under: a retired
                    // version or a stale posting leaves its group to the walk, as a
                    // range read leaves its range.
                    let current = self.projection.project(&entity, &mut key)?;
                    if (matches!(entity.kind, EntityKind::TableRow { .. }) && entity.xmax != 0)
                        || current.map(|length| &key[..length]) != Some(posting)
                    {
                        refused = true;
                        return Ok(false);
                    }
                    if ids.len() == ids_max {
                        return Err(StoreError::ReadLimitExceeded {
                            required_bytes: read_bytes_max
                                .saturating_add(std::mem::size_of::<EntityId>()),
                            limit_bytes: read_bytes_max,
                        });
                    }
                    ids.push(entity_id);
                    Ok(ids.len() - before < DISTINCT_ROWS_PER_GROUP)
                },
            )?;
            if refused {
                return Ok(None);
            }
            if ids.len() > before {
                groups += 1;
            }
            match group_end {
                Some(end) => seek = Included(end),
                None => break true,
            }
        };
        walk.found.set(Some((groups, exhausted)));
        Ok(Some(()))
    }

    /// The range read of the fenced lookup, without the publication lock.
    ///
    /// A checkpoint publishes the new index, then bumps `generation` and
    /// retires the overlay. The published postings are read first and the tree
    /// released before the overlay is read, with no page read under its guard;
    /// an unchanged generation proves the two belong together (the overlay
    /// still holds every change the tree may lack). Rows are read last, with
    /// no lock held, and one this read cannot vouch for sends the lookup to
    /// the fenced path, where no statement commits meanwhile.
    fn unfenced_range(
        &self,
        store: &crate::storage::unified::UnifiedStore,
        manager: &crate::storage::unified::SegmentManager,
        range: &Range,
        read_bytes_max: usize,
        ids_max: usize,
        not_selective: &std::cell::Cell<bool>,
    ) -> Result<Unfenced, StoreError> {
        let generation = self.generation.load(Ordering::Acquire);
        let Some(index) =
            store.secondary_index_unfenced(&self.collection, &self.name, &self.identity)
        else {
            return Ok(Unfenced::Fenced);
        };
        let mut posting = [0; SECONDARY_KEY_BYTES_MAX];
        for scope in &range.families {
            let mut family_start = scope.prefix.clone();
            family_start.push(scope.family);
            let mut family_end = scope.prefix.clone();
            family_end.push(scope.family + 1);
            let prefix_end = successor(scope.prefix.clone());
            let upper = prefix_end.as_deref().map(Excluded).unwrap_or(Unbounded);
            for (lower, upper) in [
                (
                    Included(scope.prefix.as_slice()),
                    Excluded(family_start.as_slice()),
                ),
                (Included(family_end.as_slice()), upper),
            ] {
                if index
                    .ordered_range(lower, upper)?
                    .next_posting(&mut posting)?
                    .is_some()
                {
                    return Ok(Unfenced::Done(None));
                }
            }
        }
        let candidates_max = (manager.count() / RANGE_SELECTIVITY).max(RANGE_CANDIDATES_MIN);
        let mut candidates = Vec::new();
        {
            let mut cursor = index.ordered_range(
                range.lower.as_ref().map(Vec::as_slice),
                range.upper.as_ref().map(Vec::as_slice),
            )?;
            while let Some((_, entity_id)) = cursor.next_posting(&mut posting)? {
                if candidates.len() >= candidates_max {
                    // Too broad: the fenced read's verdict, without its wait.
                    self.overlay
                        .read()
                        .last_broad_range
                        .store(range.bounds_fingerprint(), Ordering::Relaxed);
                    not_selective.set(true);
                    return Ok(Unfenced::Done(None));
                }
                candidates
                    .try_reserve(1)
                    .map_err(|error| StoreError::Serialization(error.to_string()))?;
                candidates.push(entity_id);
            }
        }
        drop(index);
        {
            let overlay = self.overlay.read();
            if !overlay.scan_required.is_empty() {
                return Ok(Unfenced::Done(None));
            }
            for scope in &range.families {
                let mut family_start = scope.prefix.clone();
                family_start.push(scope.family);
                let mut family_end = scope.prefix.clone();
                family_end.push(scope.family + 1);
                let before = overlay
                    .postings
                    .range((Included(scope.prefix.clone()), Excluded(family_start)))
                    .next()
                    .is_some();
                let after = match successor(scope.prefix.clone()) {
                    Some(prefix_end) => overlay
                        .postings
                        .range((Included(family_end), Excluded(prefix_end)))
                        .next()
                        .is_some(),
                    None => overlay
                        .postings
                        .range((Included(family_end), Unbounded))
                        .next()
                        .is_some(),
                };
                if before || after {
                    return Ok(Unfenced::Done(None));
                }
            }
            let mut counted = candidates.len();
            candidates.retain(|entity_id| !overlay.touched.contains_key(entity_id));
            for (_, entity_ids) in overlay
                .postings
                .range((range.lower.clone(), range.upper.clone()))
            {
                counted += entity_ids.len();
                if counted > candidates_max {
                    overlay
                        .last_broad_range
                        .store(range.bounds_fingerprint(), Ordering::Relaxed);
                    not_selective.set(true);
                    return Ok(Unfenced::Done(None));
                }
                candidates
                    .try_reserve(entity_ids.len())
                    .map_err(|error| StoreError::Serialization(error.to_string()))?;
                candidates.extend(entity_ids.iter().copied());
            }
        }
        if self.generation.load(Ordering::Acquire) != generation {
            return Ok(Unfenced::Retry);
        }
        let mut ids = Vec::new();
        let mut key = [0; SECONDARY_KEY_BYTES_MAX];
        for entity_id in candidates {
            let Some(entity) = manager.try_get(entity_id, read_bytes_max)? else {
                return Ok(Unfenced::Fenced);
            };
            let required_bytes = crate::storage::unified::memory_size::entity_bytes(&entity);
            if required_bytes > read_bytes_max {
                return Err(StoreError::ReadLimitExceeded {
                    required_bytes,
                    limit_bytes: read_bytes_max,
                });
            }
            if matches!(entity.kind, EntityKind::TableRow { .. }) && entity.xmax != 0 {
                return Ok(Unfenced::Fenced);
            }
            let Some(length) = self.projection.project(&entity, &mut key)? else {
                continue;
            };
            let mut outside = false;
            for scope in &range.families {
                if !key[..length].starts_with(&scope.prefix) {
                    outside = true;
                    break;
                }
                if key.get(scope.prefix.len()) != Some(&scope.family) {
                    return Ok(Unfenced::Fenced);
                }
            }
            if outside || !range.contains(&key[..length]) {
                continue;
            }
            if ids.len() == ids_max {
                return Err(StoreError::ReadLimitExceeded {
                    required_bytes: read_bytes_max.saturating_add(std::mem::size_of::<EntityId>()),
                    limit_bytes: read_bytes_max,
                });
            }
            ids.push(entity.id);
        }
        Ok(Unfenced::Done(Some(ids)))
    }

    fn lookup_with_limit(
        &self,
        runtime: &RedDBRuntime,
        range: &Range,
        limit: usize,
        preserve_index_order: bool,
        not_selective: &std::cell::Cell<bool>,
        distinct: Option<&DistinctWalk<'_>>,
    ) -> Result<Option<HashCandidates>, StoreError> {
        let store = runtime.db().store();
        let manager = store
            .get_collection(&self.collection)
            .ok_or_else(|| StoreError::CollectionNotFound(self.collection.clone()))?;
        let (_scratch, read_bytes_max) = runtime
            .reserve_index_scan_with_limit(&manager, limit)
            .map_err(|error| StoreError::Serialization(error.to_string()))?;
        let output = runtime
            .try_reserve_query_buffer(read_bytes_max)
            .ok_or_else(|| {
                StoreError::Serialization("BTREE candidates exceed shared memory budget".into())
            })?;
        let ids_max = read_bytes_max / std::mem::size_of::<EntityId>();
        // A range read does not wait for a checkpoint: it reads the published
        // postings and the overlay without the publication lock, and takes it
        // only when that read cannot answer on its own. Ordered reads and
        // walks of groups keep the fenced path.
        if distinct.is_none() && !preserve_index_order {
            for _ in 0..UNFENCED_ATTEMPTS {
                match self.unfenced_range(
                    &store,
                    &manager,
                    range,
                    read_bytes_max,
                    ids_max,
                    not_selective,
                )? {
                    Unfenced::Done(found) => {
                        return Ok(found.map(|mut found| {
                            found.sort_unstable();
                            found.dedup();
                            HashCandidates::owned(found, Box::new(output))
                        }));
                    }
                    Unfenced::Retry => continue,
                    Unfenced::Fenced => break,
                }
            }
        }
        let mut ids = Vec::new();
        ids.try_reserve_exact(ids_max)
            .map_err(|error| StoreError::Serialization(error.to_string()))?;
        // Admission precedes publication/source locks; the returned owner keeps
        // candidate memory charged through result assembly and error paths.
        let _publication = match store.vault_publication_lock.try_lock() {
            Some(guard) => guard,
            // A walk of groups reads a few rows per group, never the range.
            None if distinct.is_some() => store.vault_publication_lock.lock(),
            None => {
                // The normal plan already walks this range. Under contention skip
                // the repeated selectivity probe, without opening any unfenced pages.
                let broad = self.overlay.try_read().is_some_and(|overlay| {
                    let last = overlay.last_broad_range.load(Ordering::Relaxed);
                    last != 0 && last == range.bounds_fingerprint()
                });
                if broad {
                    not_selective.set(true);
                    return Ok(None);
                }
                store.vault_publication_lock.lock()
            }
        };
        let Some(index) = store.secondary_index(&self.collection, &self.name, &self.identity)
        else {
            return Ok(None);
        };
        let overlay = self.overlay.read();
        let mut key = [0; SECONDARY_KEY_BYTES_MAX];
        // Existing SQL range semantics require a homogeneous canonical family.
        // Two seeks per bound component detect mixed families and overflow
        // markers within the matching prefix, without hydrating posting maps.
        for scope in &range.families {
            let mut family_start = scope.prefix.clone();
            family_start.push(scope.family);
            let mut family_end = scope.prefix.clone();
            family_end.push(scope.family + 1);
            let prefix_end = successor(scope.prefix.clone());
            let upper = prefix_end.as_deref().map(Excluded).unwrap_or(Unbounded);
            for (lower, upper) in [
                (
                    Included(scope.prefix.as_slice()),
                    Excluded(family_start.as_slice()),
                ),
                (Included(family_end.as_slice()), upper),
            ] {
                if index
                    .ordered_range(lower, upper)?
                    .next_posting(&mut key)?
                    .is_some()
                {
                    return Ok(None);
                }
            }
        }
        if !overlay.scan_required.is_empty() {
            return Ok(None);
        }
        for scope in &range.families {
            let mut family_start = scope.prefix.clone();
            family_start.push(scope.family);
            let mut family_end = scope.prefix.clone();
            family_end.push(scope.family + 1);
            if overlay
                .postings
                .range((Included(scope.prefix.clone()), Excluded(family_start)))
                .next()
                .is_some()
            {
                return Ok(None);
            }
            let outside_family = match successor(scope.prefix.clone()) {
                Some(prefix_end) => overlay
                    .postings
                    .range((Included(family_end), Excluded(prefix_end)))
                    .next()
                    .is_some(),
                None => overlay
                    .postings
                    .range((Included(family_end), Unbounded))
                    .next()
                    .is_some(),
            };
            if outside_family {
                return Ok(None);
            }
        }

        if let Some(walk) = distinct {
            let found = self.distinct_walk(
                &manager,
                &index,
                &overlay,
                range,
                walk,
                read_bytes_max,
                ids_max,
                &mut ids,
            )?;
            return Ok(found.map(|()| HashCandidates::owned(ids, Box::new(output))));
        }
        let needs_scan = std::cell::Cell::new(false);
        let mut accept = |entity: &UnifiedEntity| -> Result<(), StoreError> {
            let required_bytes = crate::storage::unified::memory_size::entity_bytes(entity);
            if required_bytes > read_bytes_max {
                return Err(StoreError::ReadLimitExceeded {
                    required_bytes,
                    limit_bytes: read_bytes_max,
                });
            }
            // WAL recovery may retire a row referenced by the last published
            // tree before its replacement is present in the runtime overlay.
            // Ignoring that posting would make an incomplete range authoritative.
            if matches!(entity.kind, EntityKind::TableRow { .. }) && entity.xmax != 0 {
                needs_scan.set(true);
                return Ok(());
            }
            let Some(length) = self.projection.project(entity, &mut key)? else {
                return Ok(());
            };
            for scope in &range.families {
                if !key[..length].starts_with(&scope.prefix) {
                    return Ok(());
                }
                if key.get(scope.prefix.len()) != Some(&scope.family) {
                    needs_scan.set(true);
                    return Ok(());
                }
            }
            if range.contains(&key[..length]) {
                if ids.len() == ids_max {
                    return Err(StoreError::ReadLimitExceeded {
                        required_bytes: read_bytes_max
                            .saturating_add(std::mem::size_of::<EntityId>()),
                        limit_bytes: read_bytes_max,
                    });
                }
                ids.push(entity.id);
            }
            Ok(())
        };

        let mut posting = [0; SECONDARY_KEY_BYTES_MAX];
        // Every candidate costs a separate verified read of its row, far more
        // than that row costs a walk of the collection, and this read holds
        // the publication fence throughout. A range that covers a sizeable
        // part of the collection is answered by the walk instead. Counting
        // stops at the bound, so it never costs more than the range it admits.
        let candidates_max = (manager.count() / RANGE_SELECTIVITY).max(RANGE_CANDIDATES_MIN);
        let mut counted = 0usize;
        let mut count = index.ordered_range(
            range.lower.as_ref().map(Vec::as_slice),
            range.upper.as_ref().map(Vec::as_slice),
        )?;
        while count.next_posting(&mut posting)?.is_some() {
            counted += 1;
            if counted > candidates_max {
                overlay
                    .last_broad_range
                    .store(range.bounds_fingerprint(), Ordering::Relaxed);
                not_selective.set(true);
                return Ok(None);
            }
        }
        drop(count);
        for (_, entity_ids) in overlay
            .postings
            .range((range.lower.clone(), range.upper.clone()))
        {
            counted += entity_ids.len();
            if counted > candidates_max {
                overlay
                    .last_broad_range
                    .store(range.bounds_fingerprint(), Ordering::Relaxed);
                not_selective.set(true);
                return Ok(None);
            }
        }
        let mut cursor = index.ordered_range(
            range.lower.as_ref().map(Vec::as_slice),
            range.upper.as_ref().map(Vec::as_slice),
        )?;
        let mut physical = cursor.next_posting(&mut posting)?;
        let mut live = overlay
            .postings
            .range((range.lower.clone(), range.upper.clone()))
            .flat_map(|(key, entity_ids)| {
                entity_ids
                    .iter()
                    .copied()
                    .map(move |entity_id| (key.as_slice(), entity_id))
            })
            .peekable();
        loop {
            let take_physical = match (physical, live.peek()) {
                (Some((length, _)), Some((live_key, _))) => posting[..length] <= **live_key,
                (Some(_), None) => true,
                (None, Some(_)) => false,
                (None, None) => break,
            };
            let entity_id = if take_physical {
                let (_, entity_id) = physical.expect("physical candidate is present");
                physical = cursor.next_posting(&mut posting)?;
                if overlay.touched.contains_key(&entity_id) {
                    continue;
                }
                entity_id
            } else {
                live.next().expect("live candidate is present").1
            };
            if let Some(entity) = manager.try_get(entity_id, read_bytes_max)? {
                accept(&entity)?;
            } else {
                // A persisted posting without its physical row cannot prove
                // that the indexed range is empty or complete.
                needs_scan.set(true);
            }
        }
        if needs_scan.get() {
            return Ok(None);
        }
        if !preserve_index_order {
            ids.sort_unstable();
            ids.dedup();
        }
        Ok(Some(HashCandidates::owned(ids, Box::new(output))))
    }
}

/// Values of an IN list read through an index one by one.
const IN_LOOKUP_VALUES_MAX: usize = 64;

/// Rows read from each group by a walk of groups: one vouches for the group,
/// the second spares the walk of the collection when the first is a version
/// this statement does not see.
const DISTINCT_ROWS_PER_GROUP: usize = 2;

/// A walk of the distinct values of a range's last column, its group: from
/// each group the first rows that `inner`, a range over the next column,
/// admits, until `groups_max` groups have rows.
struct DistinctWalk<'a> {
    inner: Option<&'a Range>,
    inner_has_suffix: bool,
    groups_max: usize,
    /// The groups with rows, and whether the range holds no group after them.
    found: std::cell::Cell<Option<(usize, bool)>>,
}

/// Rows of the first groups of a [`IndexStore::paged_btree_distinct_groups`]
/// walk, in index order.
pub(crate) struct DistinctGroups {
    pub(crate) ids: HashCandidates,
    /// Groups with rows among `ids`.
    pub(crate) groups: usize,
    /// No other group of the range follows them.
    pub(crate) exhausted: bool,
}

pub(super) struct BtreeCheckpoint(Vec<(Arc<RuntimeBtreeIndex>, u64)>);

impl BtreeCheckpoint {
    /// `deferred`: the rows the checkpoint did not publish, by collection.
    pub(super) fn publish(
        self,
        deferred: &crate::storage::unified::hash_index::DeferredRowsByCollection,
    ) -> impl Drop {
        self.0
            .into_iter()
            .filter_map(|(provider, cut)| {
                let rows = crate::storage::unified::hash_index::deferred_rows_of(
                    deferred,
                    &provider.collection,
                );
                provider.generation.fetch_add(1, Ordering::AcqRel);
                provider.overlay.write().retire_through(cut, rows)
            })
            .collect::<Vec<_>>()
    }
}

impl IndexStore {
    /// The indexes of `collection` that can bound `filter`, most columns
    /// matched first. When the range of one covers too much of the collection
    /// the next may bound the statement by another column.
    fn paged_btree_choices(
        &self,
        collection: &str,
        filter: &Filter,
    ) -> Vec<(Arc<RuntimeBtreeIndex>, Range)> {
        let mut choices: Vec<_> = self
            .paged_btrees
            .read()
            .values()
            .filter(|provider| provider.collection == collection)
            .filter_map(|provider| {
                Range::for_index(&provider.projection.columns, filter)
                    .map(|range| (Arc::clone(provider), range))
            })
            .collect();
        choices.sort_by(|(left, left_range), (right, right_range)| {
            (right_range.matched_columns, right.projection.columns.len())
                .cmp(&(left_range.matched_columns, left.projection.columns.len()))
                .then_with(|| left.name.cmp(&right.name))
        });
        choices
    }

    pub(super) fn paged_btree_checkpoint(&self) -> BtreeCheckpoint {
        let cuts = self
            .paged_btrees
            .read()
            .values()
            .map(|provider| {
                let revision = provider.overlay.read().revision;
                (Arc::clone(provider), revision)
            })
            .collect();
        BtreeCheckpoint(cuts)
    }

    fn for_each_paged_btree(
        &self,
        collection: &str,
        f: impl Fn(&RuntimeBtreeIndex) -> Result<(), String>,
    ) -> Result<(), String> {
        if !self.has_paged_btrees.load(Ordering::Acquire) {
            return Ok(());
        }
        let providers: Vec<_> = self
            .paged_btrees
            .read()
            .values()
            .filter(|provider| provider.collection == collection)
            .cloned()
            .collect();
        for provider in providers {
            f(&provider)?;
        }
        Ok(())
    }

    pub(crate) fn paged_btree_overlay_insert(
        &self,
        collection: &str,
        entity_id: EntityId,
        fields: &[(String, Value)],
    ) -> Result<(), String> {
        self.for_each_paged_btree(collection, |p| p.overlay_insert(entity_id, fields))
    }

    pub(crate) fn paged_btree_overlay_delete(
        &self,
        collection: &str,
        entity_id: EntityId,
        fields: &[(String, Value)],
    ) -> Result<(), String> {
        self.for_each_paged_btree(collection, |p| p.overlay_delete(entity_id, fields))
    }

    pub(crate) fn paged_btree_overlay_update(
        &self,
        collection: &str,
        entity_id: EntityId,
        old_fields: &[(String, Value)],
        new_fields: &[(String, Value)],
    ) -> Result<(), String> {
        self.for_each_paged_btree(collection, |p| {
            p.overlay_update(entity_id, old_fields, new_fields)
        })
    }

    pub(crate) fn paged_btree_lookup(
        &self,
        collection: &str,
        filter: &Filter,
    ) -> crate::RedDBResult<Option<HashCandidates>> {
        if self.paged_btrees.read().is_empty() {
            return Ok(None);
        }
        // Release descriptor guards before admission samples memory pools.
        for (provider, range) in self.paged_btree_choices(collection, filter) {
            let not_selective = std::cell::Cell::new(false);
            match provider.lookup(&range, false, &not_selective, None)? {
                Some(candidates) => return Ok(Some(candidates)),
                None if not_selective.get() => {}
                None => break,
            }
        }
        self.paged_btree_in_lookup(collection, filter)
    }

    /// `column IN (v, …)` or `column = v OR column = w …`, a conjunct of
    /// `filter`, as the union of the rows
    /// an index names for each value: at most [`IN_LOOKUP_VALUES_MAX`]
    /// values, and no more rows in all than one range read admits. `None`
    /// when any value is not answered by an index. The complete filter is
    /// still applied to every row.
    fn paged_btree_in_lookup(
        &self,
        collection: &str,
        filter: &Filter,
    ) -> crate::RedDBResult<Option<HashCandidates>> {
        let Some(leaves) = conjuncts(filter) else {
            return Ok(None);
        };
        // Acquire the index map lock ONCE and collect matching collection
        // providers instead of re-locking and re-ranking on every IN element.
        let (rows, collection_providers) = {
            let guard = self.paged_btrees.read();
            let mut rows = None;
            let mut providers = Vec::new();
            for provider in guard.values() {
                if provider.collection == collection {
                    if rows.is_none() {
                        rows = provider.collection_rows();
                    }
                    providers.push(Arc::clone(provider));
                }
            }
            (rows, providers)
        };
        let Some(rows) = rows else {
            return Ok(None);
        };
        let rows_max = (rows / RANGE_SELECTIVITY).max(RANGE_CANDIDATES_MIN);
        // Inspect every IN/OR conjunct so an unindexed first conjunct does not
        // prevent a later indexed IN conjunct in the same AND from using the index.
        for leaf in leaves {
            if !matches!(leaf, Filter::In { .. } | Filter::Or(..)) {
                continue;
            }
            let Some((field, values)) =
                equality_disjunction(leaf).filter(|(_, values)| !values.is_empty())
            else {
                continue;
            };
            let FieldRef::TableColumn {
                column: field_col, ..
            } = field
            else {
                continue;
            };
            let mut matching_providers: Vec<&Arc<RuntimeBtreeIndex>> = collection_providers
                .iter()
                .filter(|p| {
                    p.projection.columns.first().map(String::as_str) == Some(field_col.as_str())
                })
                .collect();
            if matching_providers.is_empty() {
                continue;
            }
            matching_providers.sort_by(|left, right| {
                right
                    .projection
                    .columns
                    .len()
                    .cmp(&left.projection.columns.len())
                    .then_with(|| left.name.cmp(&right.name))
            });
            for provider in matching_providers {
                let mut ranges = Vec::with_capacity(values.len());
                let mut all_bound = true;
                for value in &values {
                    let equal = Filter::Compare {
                        field: field.clone(),
                        op: CompareOp::Eq,
                        value: value.clone(),
                    };
                    match Range::for_index(&provider.projection.columns, &equal) {
                        Some(range) => ranges.push(range),
                        None => {
                            all_bound = false;
                            break;
                        }
                    }
                }
                if !all_bound {
                    continue;
                }
                // Sort and dedup probes in B-tree key order so adjacent leaves
                // stay hot in L1/L2 cache and the page cache.
                fn lower_key(r: &Range) -> &[u8] {
                    match &r.lower {
                        Bound::Included(bytes) | Bound::Excluded(bytes) => bytes.as_slice(),
                        Bound::Unbounded => &[],
                    }
                }
                ranges.sort_by(|a, b| lower_key(a).cmp(lower_key(b)));
                ranges.dedup_by(|a, b| a.lower == b.lower && a.upper == b.upper);

                let mut ids = Vec::new();
                let mut parts = Vec::with_capacity(ranges.len());
                let mut complete = true;
                let mut any_not_selective = false;
                for range in &ranges {
                    let not_selective = std::cell::Cell::new(false);
                    match provider.lookup(range, false, &not_selective, None)? {
                        Some(candidates) => {
                            ids.extend_from_slice(&candidates);
                            if ids.len() > rows_max {
                                complete = false;
                                break;
                            }
                            parts.push(candidates);
                        }
                        None => {
                            any_not_selective = not_selective.get();
                            complete = false;
                            break;
                        }
                    }
                }
                if complete {
                    ids.sort_unstable();
                    ids.dedup();
                    return Ok(Some(HashCandidates::owned(ids, Box::new(parts))));
                }
                if !any_not_selective {
                    break;
                }
            }
        }
        Ok(None)
    }

    /// The first `groups_max` distinct values of `column` among the rows
    /// `filter` admits, in index order, with up to [`DISTINCT_ROWS_PER_GROUP`]
    /// rows filed under each. `column` must be the column a composite index
    /// bounds by range after an equality prefix: those values are then the
    /// groups of `GROUP BY column` in ascending order, no NULL among them.
    /// Each row is still to be checked against the complete filter and
    /// resolved for visibility; a group none of whose rows passes leaves the
    /// statement to the walk.
    pub(crate) fn paged_btree_distinct_groups(
        &self,
        collection: &str,
        filter: &Filter,
        column: &str,
        groups_max: usize,
    ) -> crate::RedDBResult<Option<DistinctGroups>> {
        if self.paged_btrees.read().is_empty() || groups_max == 0 {
            return Ok(None);
        }
        let Some(leaves) = conjuncts(filter) else {
            return Ok(None);
        };
        let column_range = |column: &str| {
            leaves
                .iter()
                .filter_map(|filter| {
                    let (candidate, range) = Range::from_filter(filter)?;
                    (candidate == column).then_some(range)
                })
                .reduce(Range::narrowed_by)
        };
        // A comparison keeps NULL and the values of other families out of
        // the groups; IS NOT NULL alone admits every family.
        if column_range(column).is_none_or(|range| range.families[0].family == ANY_NON_NULL_FAMILY)
        {
            return Ok(None);
        }
        let mut walks = Vec::new();
        for (provider, range) in self.paged_btree_choices(collection, filter) {
            let columns = &provider.projection.columns;
            if !range.range_column || columns[range.matched_columns - 1] != column {
                continue;
            }
            let inner = columns
                .get(range.matched_columns)
                .and_then(|next| column_range(next));
            let inner_has_suffix = range.matched_columns + 1 < columns.len();
            walks.push((provider, range, inner, inner_has_suffix));
        }
        // An index whose next column the filter bounds finds each group's
        // rows where the filter wants them.
        walks.sort_by_key(|(_, _, inner, _)| inner.is_none());
        let Some((provider, range, inner, inner_has_suffix)) = walks.into_iter().next() else {
            return Ok(None);
        };
        let walk = DistinctWalk {
            inner: inner.as_ref(),
            inner_has_suffix,
            groups_max,
            found: std::cell::Cell::new(None),
        };
        let not_selective = std::cell::Cell::new(false);
        let Some(ids) = provider.lookup(&range, true, &not_selective, Some(&walk))? else {
            return Ok(None);
        };
        Ok(walk.found.get().map(|(groups, exhausted)| DistinctGroups {
            ids,
            groups,
            exhausted,
        }))
    }

    pub(crate) fn paged_btree_lookup_for_query(
        &self,
        collection: &str,
        filter: &Filter,
        order_by: &[OrderByClause],
    ) -> crate::RedDBResult<(Option<HashCandidates>, bool)> {
        if self.paged_btrees.read().is_empty() {
            return Ok((None, false));
        }
        for (provider, range) in self.paged_btree_choices(collection, filter) {
            let ordered = provider.supports_order(&range, order_by);
            let not_selective = std::cell::Cell::new(false);
            match provider.lookup(&range, ordered, &not_selective, None)? {
                Some(candidates) => return Ok((Some(candidates), ordered)),
                None if not_selective.get() => {}
                None => break,
            }
        }
        Ok((self.paged_btree_in_lookup(collection, filter)?, false))
    }
}

impl RedDBRuntime {
    pub(super) fn prepare_paged_btree(
        &self,
        index: &RegisteredIndex,
        prepared: &IndexStore,
    ) -> crate::RedDBResult<()> {
        assert_eq!(index.method, IndexMethodKind::BTree);
        assert!(!index.columns.is_empty());
        let schema = self
            .db()
            .store()
            .get_collection(&index.collection)
            .and_then(|manager| manager.column_schema());
        let projection = Arc::new(BtreeProjection {
            uuid_columns: super::index_store::declared_uuid_columns(&self.db(), &index.collection),
            columns: index.columns.clone(),
            schema,
        });
        let schema = projection.schema.as_deref().map(Vec::as_slice);
        let identity = ordered_identity(index, schema, &projection.uuid_columns);
        // Declaring a column changes the schema and with it the identity; the
        // tree published before still holds every row's key.
        let predecessors = super::paged_hash_index::earlier_schemas(schema)
            .into_iter()
            .map(|earlier| ordered_identity(index, earlier, &projection.uuid_columns))
            .collect();
        self.db().store().register_optional_secondary_index_after(
            &index.collection,
            &index.name,
            identity.clone(),
            predecessors,
            projection.clone(),
        )?;
        if index.columns.len() == 1 || index.unique {
            let mut equality = index.clone();
            equality.name = index.hash_lookup_name().into_owned();
            self.prepare_paged_hash_named(
                &equality,
                prepared,
                &equality_storage_name(&index.name),
            )?;
        }
        // The overlay speaks for every row the published tree is wrong
        // about, so it starts from what recovery replayed from the WAL: the
        // rows resident now, and the ones removed since the tree was
        // published. Later changes reach it through the hooks.
        let mut overlay = OverlayBtree::default();
        if let Some(manager) = self.db().store().get_collection(&index.collection) {
            for removed in manager.backing_removed_rows() {
                overlay.remove(removed);
            }
            let mut key = [0; SECONDARY_KEY_BYTES_MAX];
            manager.for_each_entity(|entity| {
                match projection.project(entity, &mut key) {
                    Ok(Some(length)) => overlay.insert(key[..length].to_vec(), entity.id),
                    Ok(None) => overlay.remove(entity.id),
                    Err(_) => overlay.insert(vec![SCAN_REQUIRED], entity.id),
                }
                true
            });
        }
        prepared.paged_btrees.write().insert(
            (index.collection.clone(), index.name.clone()),
            Arc::new(RuntimeBtreeIndex {
                runtime: Arc::downgrade(&self.inner),
                collection: index.collection.clone(),
                name: index.name.clone(),
                identity,
                projection,
                overlay: parking_lot::RwLock::new(overlay),
                generation: AtomicU64::new(0),
            }),
        );
        prepared.has_paged_btrees.store(true, Ordering::Release);
        Ok(())
    }
}

pub(super) fn equality_storage_name(name: &str) -> String {
    format!(
        "\0reddb/btree-equality-v1/{}",
        hex::encode(Sha256::digest(name.as_bytes()))
    )
}

#[cfg(test)]
mod tests {
    use super::{encode_bound, Range};
    use crate::storage::{EntityId, StoreError};
    use crate::{RedDBOptions, RedDBRuntime};
    use reddb_engine::storage::collection_read::{
        CollectionCursor, CollectionRead, EncodedRecord, PagedCollection,
    };
    use reddb_rql::ast::{CompareOp, FieldRef, Filter};
    use reddb_types::Value;
    use std::path::Path;
    use std::sync::{mpsc, Arc};
    use std::time::Duration;

    struct NoScan(Arc<dyn CollectionRead + Send + Sync>);
    impl CollectionRead for NoScan {
        fn get_record(
            &self,
            id: EntityId,
            limit: usize,
        ) -> Result<Option<EncodedRecord>, StoreError> {
            self.0.get_record(id, limit)
        }
        fn cursor(&self) -> Result<Box<dyn CollectionCursor + '_>, StoreError> {
            Err(StoreError::Serialization(
                "unexpected BTREE source scan".into(),
            ))
        }
        fn owned_cursor(&self) -> Result<Box<dyn CollectionCursor>, StoreError> {
            Err(StoreError::Serialization(
                "unexpected BTREE source scan".into(),
            ))
        }
    }

    fn exec(rt: &RedDBRuntime, sql: &str) -> crate::RuntimeQueryResult {
        rt.execute_query(sql).expect(sql)
    }

    fn exec_all(rt: &RedDBRuntime, stmts: &[&str]) {
        for sql in stmts {
            exec(rt, sql);
        }
    }

    fn exec_p(rt: &RedDBRuntime, sql: &str, params: &[Value]) -> crate::RuntimeQueryResult {
        rt.execute_query_with_params(sql, params).expect(sql)
    }

    fn paged_options(path: impl AsRef<Path>) -> RedDBOptions {
        RedDBOptions::persistent(path.as_ref())
            .with_memory_budget(64 * 1024 * 1024)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("profile")
    }

    fn open(options: &RedDBOptions) -> RedDBRuntime {
        crate::storage::RedDB::with_disk_residency_for_qualification(|| {
            RedDBRuntime::with_options(options.clone())
        })
        .expect("cold runtime")
    }

    fn flush_reopen(rt: RedDBRuntime, options: &RedDBOptions) -> RedDBRuntime {
        rt.flush().expect("checkpoint");
        drop(rt);
        open(options)
    }

    fn extract_1460_fixture(path: &Path) {
        let fixture = include_bytes!("../../tests/fixtures/uuid-index-1.46.0.rdb.gz");
        let mut source = flate2::read::GzDecoder::new(&fixture[..]);
        std::io::copy(&mut source, &mut std::fs::File::create(path).unwrap()).unwrap();
    }

    fn fixture() -> (tempfile::TempDir, RedDBRuntime, RedDBOptions) {
        let dir = tempfile::tempdir().expect("BTREE fixture");
        let options = paged_options(dir.path().join("btree.rdb"));
        let seed = RedDBRuntime::with_options(options.clone()).expect("seed");
        exec_all(
            &seed,
            &[
                "CREATE TABLE ordered_rows (id INTEGER, label TEXT, payload TEXT)",
                "CREATE UNIQUE INDEX ordered_id ON ordered_rows (id) USING BTREE",
                "CREATE INDEX ordered_label ON ordered_rows (label) USING BTREE",
            ],
        );
        for id in 0..32 {
            exec_p(
                &seed,
                "INSERT INTO ordered_rows (id, label, payload) VALUES ($1, $2, $3)",
                &[
                    Value::Integer(id),
                    Value::text(format!("key-{id:02}")),
                    Value::text("payload".repeat(2048)),
                ],
            );
        }
        (dir, flush_reopen(seed, &options), options)
    }

    fn deny_scan(runtime: &RedDBRuntime) {
        deny_scan_table(runtime, "ordered_rows");
    }

    fn deny_scan_table(runtime: &RedDBRuntime, table: &str) {
        let store = runtime.db().store();
        let manager = store.get_collection(table).expect("collection");
        let root = manager.backing_root_page().expect("root");
        let count = manager.backing_count_at_root(root).expect("count");
        manager.install_backing(
            Arc::new(NoScan(Arc::new(PagedCollection::new(Arc::new(
                crate::storage::engine::BTree::with_root(
                    Arc::clone(store.pager().expect("pager")),
                    root,
                ),
            ))))),
            root,
            store.format_version(),
            1024 * 1024,
            count,
        );
    }

    fn ids(runtime: &RedDBRuntime, sql: &str) -> Vec<i64> {
        exec(runtime, sql)
            .result
            .records
            .iter()
            .map(|r| match r.get("id").expect("id") {
                Value::Integer(id) => *id,
                other => panic!("unexpected id {other:?}"),
            })
            .collect()
    }

    fn sorted_ids(runtime: &RedDBRuntime, sql: &str) -> Vec<i64> {
        let mut out = ids(runtime, sql);
        out.sort_unstable();
        out
    }

    fn cmp(table: &str, col: &str, op: CompareOp, value: Value) -> Filter {
        Filter::Compare {
            field: FieldRef::column(table, col),
            op,
            value,
        }
    }

    fn eq(table: &str, col: &str, value: Value) -> Filter {
        cmp(table, col, CompareOp::Eq, value)
    }

    fn between(table: &str, col: &str, low: Value, high: Value) -> Filter {
        Filter::Between {
            field: FieldRef::column(table, col),
            low,
            high,
        }
    }

    fn and_all(filters: impl IntoIterator<Item = Filter>) -> Filter {
        filters
            .into_iter()
            .reduce(|a, b| Filter::And(Box::new(a), Box::new(b)))
            .expect("non-empty filters")
    }

    fn lookup_len(rt: &RedDBRuntime, table: &str, filter: &Filter) -> Option<usize> {
        rt.index_store_ref()
            .paged_btree_lookup(table, filter)
            .expect("lookup")
            .map(|c| c.len())
    }

    fn enc_tuple(values: &[Value]) -> Vec<u8> {
        values
            .iter()
            .flat_map(|v| encode_bound(v).expect("ordered value"))
            .collect()
    }

    #[test]
    fn uuid_equality_and_conjunction_survive_reopen() {
        let dir = tempfile::tempdir().expect("UUID fixture");
        let options = RedDBOptions::persistent(dir.path().join("uuid.rdb"));
        let rt = RedDBRuntime::with_options(options.clone()).expect("create");
        exec_all(
            &rt,
            &[
                "CREATE TABLE events (id INTEGER, uid UUID)",
                "CREATE INDEX events_uid ON events (uid) USING BTREE",
                "INSERT INTO events (id,uid) VALUES (7,'00112233-4455-6677-8899-aabbccddeeff')",
            ],
        );
        let verify = |rt: &RedDBRuntime| {
            let lit = "'00112233-4455-6677-8899-aabbccddeeff'";
            for pred in [
                format!("uid={lit}"),
                format!("id=7 AND uid={lit}"),
                format!("uid={lit} AND id=7"),
                format!("uid=CAST({lit} AS UUID)"),
                format!("uid={}", lit.to_uppercase()),
            ] {
                assert_eq!(ids(rt, &format!("SELECT id FROM events WHERE {pred}")), [7]);
            }
            assert!(ids(
                rt,
                &format!("SELECT id FROM events WHERE id=8 AND uid={lit}")
            )
            .is_empty());
        };
        verify(&rt);
        rt.flush().expect("UUID checkpoint");
        drop(rt);
        let rt = RedDBRuntime::with_options(options.clone()).expect("reopen");
        verify(&rt);
        exec(&rt, "CREATE INDEX events_id ON events (id) USING BTREE");
        verify(&rt);
        rt.flush().expect("checkpoint both indexes");
        drop(rt);
        verify(&RedDBRuntime::with_options(options).expect("reopen"));
    }

    #[test]
    fn uuid_equality_projects_mixed_legacy_and_native_rows() {
        let uid = "uid='00112233-4455-6677-8899-aabbccddeeff'";
        for paged in [false, true] {
            let dir = tempfile::tempdir().expect("mixed UUID fixture");
            let database = dir.path().join("mixed.rdb");
            let options = if paged {
                paged_options(&database)
            } else {
                RedDBOptions::persistent(&database)
            };
            if paged {
                // Historical paged layout: textual rows and postings beneath a UUID declaration.
                let seed = open(&options);
                exec_all(
                    &seed,
                    &[
                        "CREATE TABLE events (id INTEGER, uid TEXT)",
                        "CREATE INDEX events_uid ON events (uid) USING BTREE",
                        "INSERT INTO events (id,uid) VALUES (7,'00112233445566778899AABBCCDDEEFF')",
                    ],
                );
                seed.flush().unwrap();
                let mut contract = seed.db().collection_contract("events").unwrap();
                let col = contract
                    .declared_columns
                    .iter_mut()
                    .find(|c| c.name == "uid")
                    .unwrap();
                col.data_type = "UUID".into();
                col.sql_type = Some(reddb_types::SqlTypeName::new("UUID"));
                seed.db().save_collection_contract(contract).unwrap();
                seed.flush().unwrap();
            } else {
                extract_1460_fixture(&database);
            }
            let open_fixture = || {
                if paged {
                    open(&options)
                } else {
                    RedDBRuntime::with_options(options.clone()).expect("open eager")
                }
            };
            let rt = open_fixture();
            assert_eq!(
                ids(&rt, &format!("SELECT id FROM events WHERE id=7 AND {uid}")),
                [7],
                "old index on first open, paged={paged}"
            );
            exec(
                &rt,
                "INSERT INTO events (id,uid) VALUES (8,'00112233-4455-6677-8899-aabbccddeeff')",
            );
            let verify = |rt: &RedDBRuntime| {
                assert_eq!(
                    sorted_ids(rt, &format!("SELECT id FROM events WHERE {uid}")),
                    [7, 8]
                );
                assert_eq!(
                    ids(rt, &format!("SELECT id FROM events WHERE id=7 AND {uid}")),
                    [7]
                );
                assert_eq!(
                    ids(rt, &format!("SELECT id FROM events WHERE {uid} AND id=8")),
                    [8]
                );
            };
            verify(&rt);
            rt.flush().expect("checkpoint");
            drop(rt);
            let rt = open_fixture();
            verify(&rt);
            exec(&rt, &format!("UPDATE events SET uid='00000000-0000-0000-0000-000000000009' WHERE id=7 AND {uid}"));
            assert_eq!(ids(&rt, &format!("SELECT id FROM events WHERE {uid}")), [8]);
            assert_eq!(
                ids(
                    &rt,
                    "SELECT id FROM events WHERE uid='00000000-0000-0000-0000-000000000009'"
                ),
                [7]
            );
        }
    }

    #[test]
    fn embedded_1460_uuid_conversion_preserves_declared_type_and_conjunction() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("converted.rdb");
        extract_1460_fixture(&path);
        let options = paged_options(&path);
        let uid = "uid='00112233-4455-6677-8899-aabbccddeeff'";
        for phase in ["conversion", "reopen"] {
            let rt = open(&options);
            assert!(rt.db().store().pager().is_some());
            assert!(
                rt.index_store_ref()
                    .find_hash_index_for_column("events", "uid")
                    .is_some(),
                "missing UUID index at {phase}"
            );
            let contract = rt.db().collection_contract("events").expect(phase);
            let col = contract
                .declared_columns
                .iter()
                .find(|c| c.name == "uid")
                .expect(phase);
            assert_eq!(
                reddb_types::knowledge::resolve_type_name(&col.data_type),
                Some(reddb_types::DataType::Uuid),
                "{phase}"
            );
            for pred in [format!("id=7 AND {uid}"), format!("{uid} AND id=7")] {
                assert_eq!(
                    ids(&rt, &format!("SELECT id FROM events WHERE {pred}")),
                    [7],
                    "{phase}: {pred}"
                );
            }
            assert!(ids(&rt, &format!("SELECT id FROM events WHERE {uid} AND id=8")).is_empty());
            rt.flush().unwrap();
        }
    }

    #[test]
    fn embedded_conversion_replays_committed_wal_before_publishing() {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("embedded.rdb");
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&source)).unwrap();
        exec_all(
            &rt,
            &[
                "CREATE TABLE events (id INTEGER, uid UUID)",
                "CREATE INDEX events_uid ON events (uid) USING BTREE",
            ],
        );
        rt.flush().unwrap();
        exec(
            &rt,
            "INSERT INTO events (id,uid) VALUES (42,'00112233-4455-6677-8899-aabbccddeeff')",
        );
        let path = dir.path().join("copy.rdb");
        std::fs::copy(&source, &path).unwrap();
        drop(rt);
        let artifact = crate::storage::EmbeddedRdbArtifact::open(&path).unwrap();
        assert!(
            !crate::storage::EmbeddedRdbArtifact::read_wal_payloads(&artifact)
                .unwrap()
                .is_empty()
        );
        let options = RedDBOptions::persistent(&path)
            .with_storage_profile(crate::StorageDeployPreset::PrimaryReplicaDev.selection())
            .unwrap();
        for _ in 0..2 {
            let rt = open(&options);
            assert_eq!(ids(&rt, "SELECT id FROM events WHERE uid='00112233-4455-6677-8899-aabbccddeeff' AND id=42"), [42]);
            rt.flush().unwrap();
        }
    }

    #[test]
    fn embedded_conversion_keeps_source_on_invalid_contracts() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("invalid.rdb");
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
        rt.db().store().persist_aux_metadata(vec![0xff]).unwrap();
        drop(rt);
        let before = std::fs::read(&path).unwrap();
        let options = RedDBOptions::persistent(&path)
            .with_storage_profile(crate::StorageDeployPreset::PrimaryReplicaDev.selection())
            .unwrap();
        assert!(RedDBRuntime::with_options(options).is_err());
        assert_eq!(std::fs::read(path).unwrap(), before);
    }

    /// `column IN (…)` and UPDATE/DELETE targets use paged BTREE indexes without scanning.
    #[test]
    fn in_lists_and_dml_targets_are_answered_by_paged_indexes() {
        let (_dir, rt, _opts) = fixture();
        deny_scan(&rt);
        let affected = |sql: &str| exec(&rt, sql).affected_rows;
        assert_eq!(
            sorted_ids(
                &rt,
                "SELECT id FROM ordered_rows WHERE label IN ('key-03', 'key-07', 'missing')"
            ),
            [3, 7]
        );
        assert_eq!(affected("UPDATE ordered_rows SET payload = 'in' WHERE label IN ('key-03', 'key-07') AND payload <> 'in'"), 2);
        assert_eq!(
            affected("UPDATE ordered_rows SET payload = 'equal' WHERE label = 'key-05'"),
            1
        );
        assert_eq!(sorted_ids(&rt, "SELECT id FROM ordered_rows WHERE payload <> 'none' AND (label = 'key-04' OR label = 'key-06')"), [4, 6]);
        assert_eq!(ids(&rt, "SELECT id FROM ordered_rows WHERE (id = 8)"), [8]);
        assert_eq!(affected("UPDATE ordered_rows SET payload = 'grouped' WHERE payload <> 'grouped' AND (label = 'key-04' OR label = 'key-06')"), 2);
        assert_eq!(
            exec_p(
                &rt,
                "UPDATE ordered_rows SET payload = $1 WHERE payload <> $1 AND (id = $2)",
                &[Value::text("bound"), Value::Integer(8)]
            )
            .affected_rows,
            1
        );
        assert_eq!(
            exec_p(
                &rt,
                "UPDATE ordered_rows SET payload = $1 WHERE payload <> $1 AND (id = $2 OR id = $3)",
                &[Value::text("bound"), Value::Integer(8), Value::Integer(9)]
            )
            .affected_rows,
            1,
            "row 8 already holds the value"
        );
        exec(
            &rt,
            "INSERT INTO ordered_rows (id, label, payload) VALUES (90, 'key-90', 'new')",
        );
        assert_eq!(
            affected(
                "UPDATE ordered_rows SET payload = 'later' WHERE label IN ('key-90', 'key-03')"
            ),
            2
        );
        assert_eq!(sorted_ids(&rt, "SELECT id FROM ordered_rows WHERE label IN ('key-90', 'key-03') AND payload = 'later'"), [3, 90]);
        assert_eq!(
            affected("DELETE FROM ordered_rows WHERE id IN (1, 2, 90)"),
            3
        );
        assert!(ids(&rt, "SELECT id FROM ordered_rows WHERE id IN (1, 2, 90)").is_empty());
        assert_eq!(
            ids(&rt, "SELECT id FROM ordered_rows WHERE id IN (5, 6)").len(),
            2,
            "the untouched rows remain"
        );
    }

    #[test]
    fn range_reads_do_not_wait_for_the_publication_lock() {
        let (_dir, rt, _opts) = fixture();
        exec(
            &rt,
            "INSERT INTO ordered_rows (id, label, payload) VALUES (40, 'key-40', 'new')",
        );
        ids(&rt, "SELECT id FROM ordered_rows WHERE id = 1");
        assert!(rt.db().store().result_cache_format_fenced());
        let (held, wait_held) = mpsc::channel();
        let (release, wait_release) = mpsc::channel::<()>();
        let holder = {
            let rt = rt.clone();
            std::thread::spawn(move || {
                let store = rt.db().store();
                let _pub = store.vault_publication_lock.lock();
                held.send(()).expect("held");
                let _ = wait_release.recv();
            })
        };
        wait_held.recv().expect("lock taken");
        let (done, finished) = mpsc::channel();
        let reader = {
            let rt = rt.clone();
            std::thread::spawn(move || {
                let direct = lookup_len(
                    &rt,
                    "ordered_rows",
                    &between("ordered_rows", "id", Value::Integer(3), Value::Integer(5)),
                );
                let range = sorted_ids(&rt, "SELECT id FROM ordered_rows WHERE id BETWEEN 3 AND 5");
                let listed = sorted_ids(
                    &rt,
                    "SELECT id FROM ordered_rows WHERE label IN ('key-07', 'key-40', 'missing')",
                );
                let _ = done.send((direct, range, listed));
            })
        };
        let found = finished
            .recv_timeout(Duration::from_secs(10))
            .expect("a range read waited for the publication lock");
        release.send(()).expect("release");
        holder.join().expect("holder");
        reader.join().expect("reader");
        assert_eq!(found, (Some(3), vec![3, 4, 5], vec![7, 40]));
    }

    #[test]
    fn unfenced_range_reads_find_every_committed_row_across_checkpoints() {
        use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
        let (_dir, rt, _opts) = fixture();
        let inserted = Arc::new(AtomicI64::new(100));
        let stop = Arc::new(AtomicBool::new(false));
        let readers: Vec<_> = (0..2)
            .map(|_| {
                let (rt, inserted, stop) = (rt.clone(), Arc::clone(&inserted), Arc::clone(&stop));
                std::thread::spawn(move || {
                    let mut reads = 0usize;
                    while !stop.load(Ordering::SeqCst) {
                        let upto = inserted.load(Ordering::SeqCst);
                        if upto == 100 {
                            std::thread::yield_now();
                            continue;
                        }
                        let low = (upto - 6).max(100);
                        let filter = between(
                            "ordered_rows",
                            "id",
                            Value::Integer(low),
                            Value::Integer(upto - 1),
                        );
                        let expected = usize::try_from(upto - low).expect("count");
                        if let Some(len) = lookup_len(&rt, "ordered_rows", &filter) {
                            assert!(len >= expected, "rows {low}..{upto} committed, {len} found");
                        }
                        reads += 1;
                    }
                    reads
                })
            })
            .collect();
        for id in 100..140 {
            exec(
                &rt,
                &format!(
                    "INSERT INTO ordered_rows (id, label, payload) VALUES ({id}, 'key-{id}', 'p')"
                ),
            );
            inserted.store(id + 1, Ordering::SeqCst);
            if id % 4 == 3 {
                rt.checkpoint().expect("checkpoint");
            }
        }
        stop.store(true, Ordering::SeqCst);
        for reader in readers {
            assert!(reader.join().expect("reader") > 0);
        }
        assert_eq!(
            sorted_ids(
                &rt,
                "SELECT id FROM ordered_rows WHERE id BETWEEN 100 AND 139"
            ),
            (100..140).collect::<Vec<_>>()
        );
    }

    #[test]
    fn a_range_with_no_key_between_its_bounds_finds_no_rows() {
        let (_dir, rt, _opts) = fixture();
        exec(
            &rt,
            "INSERT INTO ordered_rows (id, label, payload) VALUES (40, 'key-40', 'new')",
        );
        assert!(ids(&rt, "SELECT id FROM ordered_rows WHERE id BETWEEN 5 AND 3").is_empty());
        assert!(ids(&rt, "SELECT id FROM ordered_rows WHERE id >= 9 AND id <= 2").is_empty());
    }

    #[test]
    fn later_sql_writes_remain_searchable_after_an_older_index_cut_is_retired() {
        let (_dir, rt, _opts) = fixture();
        let cut = rt.index_store_ref().paged_btree_checkpoint();
        exec_all(
            &rt,
            &[
                "UPDATE ordered_rows SET id = 40 WHERE id = 1",
                "DELETE FROM ordered_rows WHERE id = 2",
                "INSERT INTO ordered_rows (id, label, payload) VALUES (50, 'new', 'new')",
            ],
        );
        drop(cut.publish(&Default::default()));
        for key in [40, 50] {
            let filter = between(
                "ordered_rows",
                "id",
                Value::Integer(key),
                Value::Integer(key),
            );
            assert_eq!(
                lookup_len(&rt, "ordered_rows", &filter),
                Some(1),
                "missing key {key}"
            );
        }
        assert_eq!(
            ids(
                &rt,
                "SELECT id FROM ordered_rows WHERE id >= 40 ORDER BY id"
            ),
            [40, 50]
        );
        assert!(ids(&rt, "SELECT id FROM ordered_rows WHERE id BETWEEN 1 AND 2").is_empty());
    }

    #[test]
    fn checkpoint_keeps_index_changes_after_its_cut() {
        use crate::storage::unified::hash_index::DeferredRows;
        let mut overlay = super::OverlayBtree::default();
        let ids = [1, 2, 3, 4, 5].map(EntityId::new);
        for &id in &ids[..3] {
            overlay.insert(vec![1], id);
        }
        let cut = overlay.revision;
        overlay.remove(ids[1]);
        overlay.insert(vec![2], ids[2]);
        overlay.insert(vec![2], ids[3]);
        overlay.insert(vec![super::SCAN_REQUIRED], ids[4]);

        assert!(overlay.retire_through(cut, DeferredRows::None).is_none());
        assert!(!overlay.touched.contains_key(&ids[0]));
        assert!(overlay.touched[&ids[1]].1.is_none());
        assert!(!overlay.postings.contains_key(&vec![1]));
        assert_eq!(
            overlay.postings[&vec![2]]
                .iter()
                .copied()
                .collect::<Vec<_>>(),
            ids[2..4]
        );
        assert!(overlay.scan_required.contains(&ids[4]));
        assert_eq!(overlay.memory_bytes(), overlay.recounted_bytes());
        let next = overlay.revision;
        drop(overlay.retire_through(next, DeferredRows::None));
        assert_eq!(overlay.memory_bytes(), 0);
        overlay.insert(vec![3], ids[0]);
        assert!(overlay.retire_through(next, DeferredRows::None).is_none());
        assert!(overlay.postings[&vec![3]].contains(&ids[0]));
    }

    #[test]
    fn overlay_memory_is_kept_current_without_recounting() {
        let mut overlay = super::OverlayBtree::default();
        let mut state = 0x9e3779b97f4a7c15_u64;
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        for step in 0..20_000 {
            let id = EntityId::new(next() % 512);
            let key = if next() % 5 == 0 {
                vec![super::SCAN_REQUIRED]
            } else {
                vec![b'k'; 2 + (next() % 24) as usize]
            };
            if next() % 3 < 2 {
                overlay.insert(key, id);
            } else {
                overlay.remove(id);
            }
            if step % 997 == 0 {
                assert_eq!(
                    overlay.memory_bytes(),
                    overlay.recounted_bytes(),
                    "step {step}"
                );
            }
        }
        assert_eq!(overlay.memory_bytes(), overlay.recounted_bytes());
        assert!(overlay.memory_bytes() > 0);
    }

    #[test]
    fn a_range_covering_much_of_the_collection_is_read_by_walking_it() {
        let (_dir, rt, options) = fixture();
        for id in 100..400 {
            exec_p(
                &rt,
                "INSERT INTO ordered_rows (id, label, payload) VALUES ($1, $2, $3)",
                &[
                    Value::Integer(id),
                    Value::text("bulk"),
                    Value::text("payload"),
                ],
            );
        }
        let rt = flush_reopen(rt, &options);
        assert_eq!(
            ids(
                &rt,
                "SELECT id FROM ordered_rows WHERE label = 'bulk' ORDER BY id"
            ),
            (100..400).collect::<Vec<_>>()
        );
        assert_eq!(
            ids(
                &rt,
                "SELECT id FROM ordered_rows WHERE label = 'key-05' ORDER BY id"
            ),
            vec![5]
        );
        let lookup = |value: &str| {
            lookup_len(
                &rt,
                "ordered_rows",
                &eq("ordered_rows", "label", Value::text(value)),
            )
        };
        assert_eq!(lookup("key-05"), Some(1));
        assert_eq!(lookup("bulk"), None);

        let store = rt.db().store();
        let publication = store.vault_publication_lock.lock();
        let (done, result) = mpsc::channel();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                done.send(lookup("bulk")).expect("broad range");
                assert_eq!(lookup("key-05"), Some(1));
            });
            let broad = result.recv_timeout(Duration::from_secs(5));
            drop(publication);
            assert_eq!(broad.expect("broad probe waited for publication"), None);
        });
    }

    #[test]
    fn a_declined_index_gives_way_to_one_that_bounds_another_column() {
        let (_dir, rt, options) = fixture();
        exec_all(
            &rt,
            &[
                "CREATE TABLE windows (id INTEGER, owner TEXT, opened INTEGER, closed INTEGER)",
                "CREATE INDEX windows_opened ON windows (owner, opened) USING BTREE",
                "CREATE INDEX windows_closed ON windows (owner, closed) USING BTREE",
            ],
        );
        for id in 0..300 {
            exec_p(
                &rt,
                "INSERT INTO windows (id, owner, opened, closed) VALUES ($1, 'primary', $2, $3)",
                &[
                    Value::Integer(id),
                    Value::Integer(id * 10),
                    Value::Integer(id * 10 + 10),
                ],
            );
        }
        let rt = flush_reopen(rt, &options);
        let overlap = and_all([
            eq("windows", "owner", Value::text("primary")),
            cmp("windows", "opened", CompareOp::Lt, Value::Integer(3010)),
            cmp("windows", "closed", CompareOp::Gt, Value::Integer(2990)),
        ]);
        assert_eq!(lookup_len(&rt, "windows", &overlap), Some(1));
        assert_eq!(ids(&rt, "SELECT id FROM windows WHERE owner = 'primary' AND opened < 3010 AND closed > 2990"), vec![299]);
    }

    #[test]
    fn statements_do_not_queue_behind_the_publication_fence() {
        let (_dir, rt, _opts) = fixture();
        exec(&rt, "SELECT 2");
        let store = rt.db().store();
        let (held, holding) = mpsc::channel();
        let (release, released) = mpsc::channel::<()>();
        let (done, finished) = mpsc::channel();
        std::thread::scope(|scope| {
            let store = &store;
            scope.spawn(move || {
                let _pub = store.vault_publication_lock.lock();
                held.send(()).expect("fence taken");
                released.recv().expect("fence released");
            });
            holding.recv().expect("fence held");
            let rt = &rt;
            scope.spawn(move || {
                exec_all(
                    rt,
                    &[
                        "SELECT 1",
                        "SELECT id FROM ordered_rows WHERE payload = 'absent'",
                    ],
                );
                done.send(()).expect("statements finished");
            });
            let outcome = finished.recv_timeout(Duration::from_secs(20));
            release.send(()).expect("release the fence");
            outcome.expect("a statement waited for the publication fence");
        });
    }

    #[test]
    fn one_walk_after_a_restart_finds_the_live_version_of_every_row() {
        let (_dir, rt, options) = fixture();
        for id in 1..=4 {
            exec(
                &rt,
                &format!("UPDATE ordered_rows SET payload = 'second' WHERE id = {id}"),
            );
        }
        let rt = flush_reopen(rt, &options);
        exec(
            &rt,
            "UPDATE ordered_rows SET payload = 'third' WHERE id = 1",
        );
        deny_scan(&rt);
        for id in 2..=4 {
            exec(
                &rt,
                &format!("UPDATE ordered_rows SET payload = 'third' WHERE id = {id}"),
            );
        }
    }

    #[test]
    fn maintenance_removal_does_not_queue_behind_a_walk_of_the_collection() {
        use std::time::Instant;
        let (_dir, rt, _opts) = fixture();
        let store = rt.db().store();
        let manager = store.get_collection("ordered_rows").expect("collection");
        let mut row_ids = Vec::new();
        manager
            .try_for_each_entity(usize::MAX, |e| {
                row_ids.push(e.id);
                true
            })
            .expect("row ids");
        let victim = row_ids[0];
        let (walking, started) = mpsc::channel();
        let (finish, finished) = mpsc::channel::<()>();
        std::thread::scope(|scope| {
            let walk = &manager;
            scope.spawn(move || {
                let mut reported = false;
                walk.try_for_each_entity(usize::MAX, |_| {
                    if !reported {
                        reported = true;
                        walking.send(()).expect("walk started");
                        finished.recv().expect("walk released");
                    }
                    true
                })
                .expect("walk");
            });
            started.recv().expect("walk in flight");
            let began = Instant::now();
            let removed = store
                .delete_batch_between_walks("ordered_rows", &[victim])
                .expect("maintenance removal");
            assert!(removed.is_empty(), "the walk still excludes the removal");
            assert!(
                began.elapsed() < Duration::from_secs(2),
                "maintenance waited for the walk"
            );
            assert!(manager.try_get(victim, usize::MAX).expect("read").is_some());
            finish.send(()).expect("release the walk");
        });
        assert_eq!(
            store
                .delete_batch_between_walks("ordered_rows", &[victim])
                .expect("maintenance removal"),
            vec![victim]
        );
    }

    #[test]
    fn opening_the_store_does_not_checkpoint_for_an_index_a_user_declared() {
        let (_dir, rt, options) = fixture();
        exec(
            &rt,
            "CREATE INDEX ordered_label_id ON ordered_rows (label, id) USING BTREE",
        );
        drop(rt);
        let rt = open(&options);
        let pair = and_all([
            eq("ordered_rows", "label", Value::text("key-05")),
            eq("ordered_rows", "id", Value::Integer(5)),
        ]);
        assert_eq!(lookup_len(&rt, "ordered_rows", &pair), None);
        assert_eq!(
            ids(
                &rt,
                "SELECT id FROM ordered_rows WHERE label = 'key-05' AND id = 5"
            ),
            vec![5]
        );
        rt.flush().expect("checkpoint");
        assert_eq!(lookup_len(&rt, "ordered_rows", &pair), Some(1));
    }

    #[test]
    fn paged_btree_prepared_restore_and_ranges_never_scan_source() {
        let (_dir, rt, options) = fixture();
        drop(rt);
        let rt = open(&options);
        deny_scan(&rt);
        rt.rebuild_runtime_indexes_for_table("ordered_rows")
            .expect("prepared metadata-only BTREE restore");
        assert_eq!(
            rt.index_store_ref().sorted.memory_bytes(),
            0,
            "no resident sorted postings"
        );
        for (pred, expected) in [
            ("id BETWEEN 9 AND 12", vec![9, 10, 11, 12]),
            ("id > 28", vec![29, 30, 31]),
            ("id >= 30", vec![30, 31]),
            ("id < 2", vec![0, 1]),
            ("id <= 1", vec![0, 1]),
            ("label BETWEEN 'key-09' AND 'key-12'", vec![9, 10, 11, 12]),
        ] {
            assert_eq!(
                ids(
                    &rt,
                    &format!("SELECT id FROM ordered_rows WHERE {pred} ORDER BY id")
                ),
                expected
            );
        }
    }

    #[test]
    fn paged_btree_overlay_unique_rollback_and_checkpoint_preserve_results() {
        let (_dir, rt, options) = fixture();
        exec_all(
            &rt,
            &[
                "UPDATE ordered_rows SET id = 40 WHERE id = 1",
                "DELETE FROM ordered_rows WHERE id = 2",
                "INSERT INTO ordered_rows (id, label, payload) VALUES (50, 'new', 'new')",
            ],
        );
        let expected: Vec<_> = std::iter::once(0).chain(3..32).chain([40, 50]).collect();
        let all_sql = "SELECT id FROM ordered_rows WHERE id >= 0 ORDER BY id";
        assert_eq!(ids(&rt, all_sql), expected);
        assert!(rt
            .execute_query("INSERT INTO ordered_rows (id, label) VALUES (40, 'duplicate')")
            .is_err());
        exec_all(
            &rt,
            &["BEGIN", "UPDATE ordered_rows SET id = 60 WHERE id = 3"],
        );
        assert_eq!(
            ids(
                &rt,
                "SELECT id FROM ordered_rows WHERE id >= 40 ORDER BY id"
            ),
            [40, 50, 60]
        );
        exec_all(
            &rt,
            &["SAVEPOINT nested", "DELETE FROM ordered_rows WHERE id = 40"],
        );
        assert_eq!(
            ids(
                &rt,
                "SELECT id FROM ordered_rows WHERE id >= 40 ORDER BY id"
            ),
            [50, 60]
        );
        exec_all(&rt, &["ROLLBACK TO SAVEPOINT nested", "ROLLBACK"]);
        assert_eq!(ids(&rt, all_sql), expected);
        let rt = flush_reopen(rt, &options);
        deny_scan(&rt);
        assert_eq!(ids(&rt, all_sql), expected);
        assert_eq!(ids(&rt, "SELECT id FROM ordered_rows WHERE id BETWEEN 9 AND 12 ORDER BY id DESC LIMIT 2 OFFSET 1"), [11, 10]);
        assert!(rt
            .execute_query("INSERT INTO ordered_rows (id, label) VALUES (40, 'duplicate')")
            .is_err());
    }

    #[test]
    fn paged_btree_large_keys_fall_back_without_losing_rows() {
        let (_dir, rt, options) = fixture();
        exec_p(
            &rt,
            "INSERT INTO ordered_rows (id, label) VALUES (80, $1)",
            &[Value::text("z".repeat(2048))],
        );
        let filter = cmp(
            "ordered_rows",
            "label",
            CompareOp::Ge,
            Value::text("key-30"),
        );
        assert!(lookup_len(&rt, "ordered_rows", &filter).is_none());
        assert_eq!(
            ids(
                &rt,
                "SELECT id FROM ordered_rows WHERE label >= 'key-30' ORDER BY id"
            ),
            [30, 31, 80]
        );
        let rt = flush_reopen(rt, &options);
        assert!(lookup_len(&rt, "ordered_rows", &filter).is_none());
        assert_eq!(
            ids(
                &rt,
                "SELECT id FROM ordered_rows WHERE label >= 'key-30' ORDER BY id"
            ),
            [30, 31, 80]
        );
    }

    #[test]
    fn paged_btree_page_errors_are_authoritative() {
        use crate::storage::engine::{Page, PageType};
        let (_dir, rt, options) = fixture();
        let store = rt.db().store();
        let provider = rt
            .index_store_ref()
            .paged_btrees
            .read()
            .get(&("ordered_rows".into(), "ordered_id".into()))
            .cloned()
            .expect("paged BTREE");
        let index = store
            .secondary_index("ordered_rows", "ordered_id", &provider.identity)
            .expect("root");
        let root = index.root_page_id();
        let pager = store.pager().expect("pager");
        let original = pager.read_page(root).expect("original");
        pager
            .write_page(root, Page::new(PageType::Overflow, root))
            .expect("corrupt fixture");
        rt.execute_query("SELECT id FROM ordered_rows WHERE id BETWEEN 9 AND 12")
            .expect_err("an unreadable range must not become an empty result or fallback scan");
        pager.write_page(root, original).expect("restore");
        let read = "SELECT id FROM ordered_rows WHERE id BETWEEN 9 AND 12 ORDER BY id";
        let error = rt
            .execute_query(read)
            .expect_err("failed proof stays fenced");
        assert!(
            error.to_string().contains("reopen before further access"),
            "{error}"
        );
        drop((index, provider, store, rt));
        let rt = open(&options);
        assert_eq!(ids(&rt, read), [9, 10, 11, 12]);
    }

    #[test]
    fn paged_btree_dangling_posting_requires_authoritative_scan() {
        let (_dir, rt, _opts) = fixture();
        let filter = between("ordered_rows", "id", Value::Integer(9), Value::Integer(9));
        let candidates = rt
            .index_store_ref()
            .paged_btree_lookup("ordered_rows", &filter)
            .expect("initial lookup")
            .expect("paged provider");
        assert_eq!(candidates.len(), 1);
        rt.db()
            .store()
            .get_collection("ordered_rows")
            .expect("ordered rows")
            .delete(candidates[0])
            .expect("remove indexed physical row");
        assert!(
            lookup_len(&rt, "ordered_rows", &filter).is_none(),
            "a posting without its physical entity cannot prove an empty result"
        );
    }

    #[test]
    fn paged_btree_candidate_owner_retains_and_releases_admission() {
        use crate::storage::memory_pools::MemoryPool;
        let (_dir, rt, _opts) = fixture();
        let filter = between("ordered_rows", "id", Value::Integer(9), Value::Integer(12));
        let accounting = rt.memory_accounting();
        let before = accounting.used_bytes(MemoryPool::QueryBuffers);
        let candidates = rt
            .index_store_ref()
            .paged_btree_lookup("ordered_rows", &filter)
            .expect("range")
            .expect("provider");
        assert_eq!(candidates.len(), 4);
        let retained = accounting.used_bytes(MemoryPool::QueryBuffers);
        assert!(retained > before && retained - before <= 64 * 1024);
        let mut iter = candidates.into_iter();
        assert!(iter.next().is_some());
        assert_eq!(accounting.used_bytes(MemoryPool::QueryBuffers), retained);
        drop(iter);
        assert_eq!(accounting.used_bytes(MemoryPool::QueryBuffers), before);
        drop(rt.try_reserve_query_buffer(0).expect("sample"));
        let available = accounting.budget().resolved_bytes - accounting.total_used_bytes();
        let held = rt
            .try_reserve_query_buffer((available - 16 * 1024) as usize)
            .expect("pressure");
        rt.index_store_ref()
            .paged_btree_lookup("ordered_rows", &filter)
            .expect_err("deny before allocating");
        drop(held);
        assert_eq!(
            ids(
                &rt,
                "SELECT id FROM ordered_rows WHERE id BETWEEN 9 AND 12 ORDER BY id"
            ),
            [9, 10, 11, 12]
        );
    }

    #[test]
    fn paged_btree_sixteen_clients_retain_bounded_candidates() {
        use crate::storage::memory_pools::MemoryPool;
        let (_dir, rt, _opts) = fixture();
        let accounting = rt.memory_accounting();
        let before = accounting.used_bytes(MemoryPool::QueryBuffers);
        let barrier = Arc::new(std::sync::Barrier::new(17));
        let (send, receive) = mpsc::channel();
        let workers: Vec<_> = (0..16)
            .map(|_| {
                let (rt, barrier, send) = (rt.clone(), Arc::clone(&barrier), send.clone());
                std::thread::spawn(move || {
                    let filter =
                        between("ordered_rows", "id", Value::Integer(9), Value::Integer(12));
                    let candidates = rt
                        .index_store_ref()
                        .paged_btree_lookup("ordered_rows", &filter);
                    send.send(
                        candidates
                            .as_ref()
                            .map(|ids| ids.as_ref().map(|ids| ids.len()))
                            .map_err(ToString::to_string),
                    )
                    .expect("result");
                    barrier.wait();
                    drop(candidates);
                })
            })
            .collect();
        let results: Vec<_> = (0..16)
            .map(|_| {
                receive
                    .recv_timeout(Duration::from_secs(30))
                    .expect("all clients finish admission")
            })
            .collect();
        let retained = accounting.used_bytes(MemoryPool::QueryBuffers) - before;
        barrier.wait();
        for w in workers {
            w.join().expect("client");
        }
        for r in results {
            assert_eq!(r.expect("admitted"), Some(4));
        }
        assert!(retained <= 16 * 64 * 1024, "{retained}");
        assert_eq!(accounting.used_bytes(MemoryPool::QueryBuffers), before);
    }

    #[test]
    fn paged_btree_drop_recreate_preserves_new_definition() {
        let (_dir, rt, options) = fixture();
        exec(&rt, "DROP INDEX ordered_id ON ordered_rows");
        assert!(!rt
            .index_store_ref()
            .paged_btrees
            .read()
            .contains_key(&("ordered_rows".into(), "ordered_id".into())));
        exec_all(
            &rt,
            &[
                "CREATE INDEX ordered_id ON ordered_rows (label) USING BTREE",
                "INSERT INTO ordered_rows (id, label) VALUES (80, 'key-10')",
            ],
        );
        let rt = flush_reopen(rt, &options);
        deny_scan(&rt);
        assert_eq!(
            ids(
                &rt,
                "SELECT id FROM ordered_rows WHERE label BETWEEN 'key-09' AND 'key-11' ORDER BY id"
            ),
            [9, 10, 11, 80]
        );
    }

    #[test]
    fn paged_btree_null_family_and_numeric_coercion_keep_sql_fallback() {
        let (_dir, rt, options) = fixture();
        exec(
            &rt,
            "INSERT INTO ordered_rows (id, label) VALUES (80, NULL)",
        );
        let filter = cmp(
            "ordered_rows",
            "label",
            CompareOp::Ge,
            Value::text("key-30"),
        );
        assert!(lookup_len(&rt, "ordered_rows", &filter).is_none());
        let rt = flush_reopen(rt, &options);
        assert!(lookup_len(&rt, "ordered_rows", &filter).is_none());
        assert_eq!(
            ids(
                &rt,
                "SELECT id FROM ordered_rows WHERE label >= 'key-30' ORDER BY id"
            ),
            [30, 31]
        );
        assert_eq!(
            ids(
                &rt,
                "SELECT id FROM ordered_rows WHERE id >= 29.0 ORDER BY id"
            ),
            [29, 30, 31, 80]
        );
    }

    fn composite_fixture() -> (tempfile::TempDir, RedDBRuntime, RedDBOptions) {
        let (dir, rt, options) = fixture();
        for (arity, cols) in [
            (2, "account, id"),
            (3, "account, bucket, id"),
            (5, "account, bucket, category, shard, id"),
        ] {
            exec(&rt, &format!("CREATE TABLE compound_{arity} (account TEXT, bucket INTEGER, category TEXT, shard TEXT, id INTEGER)"));
            let uniq = if arity == 2 { "UNIQUE " } else { "" };
            exec(
                &rt,
                &format!(
                    "CREATE {uniq}INDEX compound_key ON compound_{arity} ({cols}) USING BTREE"
                ),
            );
            for account in ["alpha", "alpha-prefix", "beta"] {
                for id in 0..16 {
                    exec_p(&rt, &format!("INSERT INTO compound_{arity} (account, bucket, category, shard, id) VALUES ($1, 1, 'events', 'west', $2)"), &[Value::text(account), Value::Integer(id)]);
                }
            }
        }
        exec(
            &rt,
            "CREATE INDEX range_only ON compound_3 (id) USING BTREE",
        );
        let rt = flush_reopen(flush_reopen(rt, &options), &options);
        (dir, rt, options)
    }

    #[test]
    fn paged_composite_btree_restore_and_prefix_ranges_do_not_scan_source() {
        let (_dir, rt, _opts) = composite_fixture();
        for (arity, prefix) in [
            (2, "account = 'alpha'"),
            (3, "account = 'alpha' AND bucket = 1"),
            (
                5,
                "account = 'alpha' AND bucket = 1 AND category = 'events' AND shard = 'west'",
            ),
        ] {
            let table = format!("compound_{arity}");
            deny_scan_table(&rt, &table);
            rt.rebuild_runtime_indexes_for_table(&table)
                .expect("prepared compound metadata-only restore");
            for (pred, expected) in [
                ("id BETWEEN 9 AND 12", vec![9, 10, 11, 12]),
                ("id > 13", vec![14, 15]),
                ("id >= 15", vec![15]),
                ("id < 2", vec![0, 1]),
                ("id <= 1", vec![0, 1]),
                ("id > 15", vec![]),
            ] {
                assert_eq!(
                    ids(
                        &rt,
                        &format!("SELECT id FROM {table} WHERE {prefix} AND {pred} ORDER BY id")
                    ),
                    expected,
                    "arity={arity} {pred}"
                );
                assert_eq!(
                    ids(
                        &rt,
                        &format!("SELECT id FROM {table} WHERE {pred} AND {prefix} ORDER BY id")
                    ),
                    expected,
                    "reversed arity={arity}"
                );
            }
        }
        assert_eq!(rt.index_store_ref().sorted.memory_bytes(), 0);
    }

    fn compound_filter(bucket: Value) -> Filter {
        and_all([
            eq("compound_3", "account", Value::text("alpha")),
            eq("compound_3", "bucket", bucket),
            between("compound_3", "id", Value::Integer(9), Value::Integer(12)),
        ])
    }

    #[test]
    fn composite_prefix_accepts_is_null_without_a_trailing_range() {
        let filter = and_all([
            eq("monitoring_exports", "status", Value::text("accepted")),
            Filter::IsNull(FieldRef::column("monitoring_exports", "estimated_at")),
        ]);
        let cols = ["status", "estimated_at", "received_at"].map(String::from);
        let range = Range::for_index(&cols, &filter).expect("exact composite prefix");
        assert!(range.contains(&enc_tuple(&[
            Value::text("accepted"),
            Value::Null,
            Value::text("2026-11-06T00:00:00Z")
        ])));
        assert!(!range.contains(&enc_tuple(&[
            Value::text("accepted"),
            Value::text("2026-11-06T00:01:00Z"),
            Value::text("2026-11-06T00:00:00Z")
        ])));
        assert!(!range.contains(&enc_tuple(&[
            Value::text("rejected"),
            Value::Null,
            Value::text("2026-11-06T00:00:00Z")
        ])));
    }

    #[test]
    fn is_not_null_bounds_the_column_after_an_equal_prefix() {
        let field = |col: &str| FieldRef::column("allocations", col);
        let filter = and_all([
            eq("allocations", "environment", Value::text("stg")),
            eq("allocations", "park_id", Value::text("p1")),
            Filter::IsNull(field("completed_at")),
            Filter::IsNotNull(field("streamed_at")),
        ]);
        let cols = [
            "environment",
            "park_id",
            "completed_at",
            "streamed_at",
            "window_start",
        ]
        .map(String::from);
        let range = Range::for_index(&cols, &filter).expect("prefix and IS NOT NULL");
        assert_eq!(range.matched_columns, 4);
        let streamed = |v: Value| {
            enc_tuple(&[
                Value::text("stg"),
                Value::text("p1"),
                Value::Null,
                v,
                Value::text("2026-11-29T00:00:00Z"),
            ])
        };
        assert!(range.contains(&streamed(Value::text("2026-11-29T00:05:00Z"))));
        assert!(range.contains(&streamed(Value::Integer(5))));
        assert!(!range.contains(&streamed(Value::Null)));
        assert!(!range.contains(&enc_tuple(&[
            Value::text("stg"),
            Value::text("p1"),
            Value::text("2026-11-29T00:06:00Z"),
            Value::text("2026-11-29T00:05:00Z")
        ])));
        assert!(!range.contains(&enc_tuple(&[
            Value::text("stg"),
            Value::text("p2"),
            Value::Null,
            Value::text("2026-11-29T00:05:00Z")
        ])));
        let bounded = and_all([
            filter,
            cmp(
                "allocations",
                "streamed_at",
                CompareOp::Lt,
                Value::text("2026-11-29T00:01:00Z"),
            ),
        ]);
        let range = Range::for_index(&cols, &bounded).expect("prefix and both");
        assert!(range.contains(&streamed(Value::text("2026-11-29T00:00:30Z"))));
        assert!(!range.contains(&streamed(Value::text("2026-11-29T00:05:00Z"))));
    }

    #[test]
    fn two_conditions_on_the_range_column_bound_it_on_both_sides() {
        let within = |from: Filter, to: Filter| {
            and_all([
                eq("usage_ratings", "environment", Value::text("stg")),
                eq("usage_ratings", "organization_id", Value::text("org-main")),
                from,
                to,
            ])
        };
        let cols = ["environment", "organization_id", "occurred_at"].map(String::from);
        let key =
            |at: &str| enc_tuple(&[Value::text("stg"), Value::text("org-main"), Value::text(at)]);
        let ge = |v: &str| {
            cmp(
                "usage_ratings",
                "occurred_at",
                CompareOp::Ge,
                Value::text(v),
            )
        };
        let lt = |v: &str| {
            cmp(
                "usage_ratings",
                "occurred_at",
                CompareOp::Lt,
                Value::text(v),
            )
        };

        let day = Range::for_index(&cols, &within(ge("2026-11-20"), lt("2026-11-21")))
            .expect("prefix and both bounds");
        for (ts, ok) in [
            ("2026-11-20", true),
            ("2026-11-20T23:59:59Z", true),
            ("2026-11-19T23:59:59Z", false),
            ("2026-11-21", false),
            ("2026-11-22", false),
        ] {
            assert_eq!(day.contains(&key(ts)), ok, "{ts}");
        }
        let rev = Range::for_index(&cols, &within(lt("2026-11-21"), ge("2026-11-20")))
            .expect("prefix and both bounds");
        assert!(
            rev.contains(&key("2026-11-20"))
                && !rev.contains(&key("2026-11-19"))
                && !rev.contains(&key("2026-11-21"))
        );
        let nothing = Range::for_index(&cols, &within(ge("2026-11-21"), lt("2026-11-20")))
            .expect("prefix and one bound");
        assert!(nothing.contains(&key("2026-11-22")) && !nothing.contains(&key("2026-11-19")));
    }

    #[test]
    fn composite_range_bounds_the_first_column_after_equal_prefix() {
        let filter = and_all([
            eq("jobs", "park_id", Value::Integer(7)),
            eq("jobs", "environment", Value::text("prod")),
            between(
                "jobs",
                "completed_at",
                Value::Integer(100),
                Value::Integer(200),
            ),
        ]);
        let cols = ["park_id", "environment", "completed_at", "id", "window_end"].map(String::from);
        let range = Range::for_index(&cols, &filter).expect("prefix plus middle range");
        assert_eq!(range.matched_columns, 3);
        for completed_at in [100, 150, 200] {
            assert!(range.contains(&enc_tuple(&[
                Value::Integer(7),
                Value::text("prod"),
                Value::Integer(completed_at),
                Value::Integer(99),
                Value::Integer(999)
            ])));
        }
        assert!(!range.contains(&enc_tuple(&[
            Value::Integer(7),
            Value::text("prod"),
            Value::Integer(201),
            Value::Integer(1),
            Value::Integer(1)
        ])));
        assert!(!range.contains(&enc_tuple(&[
            Value::Integer(8),
            Value::text("prod"),
            Value::Integer(150),
            Value::Integer(1),
            Value::Integer(1)
        ])));
    }

    #[test]
    fn composite_middle_range_merges_overlay_in_order_before_limit() {
        let (dir, rt, options) = fixture();
        exec_all(&rt, &[
            "CREATE TABLE jobs (park_id INTEGER NOT NULL, environment TEXT NOT NULL, completed_at INTEGER NOT NULL, id INTEGER NOT NULL, window_end INTEGER NOT NULL)",
            "CREATE INDEX jobs_window ON jobs (park_id, environment, completed_at, id, window_end) USING BTREE",
        ]);
        for id in 0..256 {
            exec(&rt, &format!("INSERT INTO jobs (park_id, environment, completed_at, id, window_end) VALUES (7, 'prod', {id}, {id}, {})", id + 1_000));
        }
        let rt = flush_reopen(rt, &options);
        exec_all(&rt, &[
            "DELETE FROM jobs WHERE id = 103",
            "UPDATE jobs SET completed_at = 300 WHERE id = 104",
            "INSERT INTO jobs (park_id, environment, completed_at, id, window_end) VALUES (7, 'prod', 105, 1050, 2050)",
        ]);
        let filter = and_all([
            eq("jobs", "park_id", Value::Integer(7)),
            eq("jobs", "environment", Value::text("prod")),
            between(
                "jobs",
                "completed_at",
                Value::Integer(100),
                Value::Integer(110),
            ),
        ]);
        let (provider, range) = rt
            .index_store_ref()
            .paged_btree_choices("jobs", &filter)
            .into_iter()
            .next()
            .expect("jobs provider");
        let inserted_key = provider
            .projection
            .project_fields(&[
                ("park_id".into(), Value::Integer(7)),
                ("environment".into(), Value::text("prod")),
                ("completed_at".into(), Value::Integer(105)),
                ("id".into(), Value::Integer(1050)),
                ("window_end".into(), Value::Integer(2050)),
            ])
            .expect("insert projection")
            .expect("insert key");
        {
            let overlay = provider.overlay.read();
            assert_eq!(
                overlay.touched.len(),
                4,
                "delete, MVCC update pair and insert must leave authoritative overlay markers"
            );
            assert!(overlay.postings.contains_key(&inserted_key));
            assert!(range.contains(&inserted_key));
        }
        let candidates = rt
            .index_store_ref()
            .paged_btree_lookup("jobs", &filter)
            .expect("jobs lookup")
            .expect("jobs index");
        let manager = rt
            .db()
            .store()
            .get_collection("jobs")
            .expect("jobs manager");
        let mut candidate_ids: Vec<_> = candidates
            .iter()
            .map(|eid| {
                let entity = manager
                    .try_get(*eid, usize::MAX)
                    .expect("read")
                    .expect("entity");
                crate::application::ports::entity_row_fields_snapshot(&entity)
                    .into_iter()
                    .find_map(|(n, v)| (n == "id").then_some(v))
                    .and_then(|v| match v {
                        Value::Integer(id) => Some(id),
                        _ => None,
                    })
                    .expect("candidate id")
            })
            .collect();
        candidate_ids.sort_unstable();
        assert_eq!(
            candidate_ids,
            [100, 101, 102, 105, 106, 107, 108, 109, 110, 1050]
        );
        assert_eq!(
            ids(&rt, "SELECT id FROM jobs WHERE park_id = 7 AND environment = 'prod' AND completed_at BETWEEN 100 AND 110 ORDER BY completed_at, id, window_end LIMIT 4 OFFSET 2"),
            [102, 105, 1050, 106]
        );
        drop((rt, dir));
    }

    #[test]
    fn paged_composite_exact_null_prefix_without_trailing_range_never_scans_source() {
        let (_dir, rt, options) = fixture();
        exec_all(&rt, &[
            "CREATE TABLE monitoring_exports (status TEXT, estimated_at TEXT, received_at TEXT, payload TEXT)",
            "CREATE INDEX monitoring_pending ON monitoring_exports (status, estimated_at, received_at) USING BTREE",
            "INSERT INTO monitoring_exports (status, estimated_at, received_at, payload) VALUES ('accepted', NULL, '2026-11-06T00:00:02Z', 'second')",
            "INSERT INTO monitoring_exports (status, estimated_at, received_at, payload) VALUES ('accepted', NULL, '2026-11-06T00:00:01Z', 'first')",
            "INSERT INTO monitoring_exports (status, estimated_at, received_at, payload) VALUES ('accepted', '2026-11-06T00:01:00Z', '2026-11-06T00:00:00Z', 'estimated')",
            "INSERT INTO monitoring_exports (status, estimated_at, received_at, payload) VALUES ('rejected', NULL, '2026-11-06T00:00:00Z', 'rejected')",
        ]);
        let rt = flush_reopen(rt, &options);
        deny_scan_table(&rt, "monitoring_exports");
        rt.rebuild_runtime_indexes_for_table("monitoring_exports")
            .expect("prepared monitoring metadata-only restore");
        let res = exec(&rt, "SELECT payload FROM monitoring_exports WHERE status = 'accepted' AND estimated_at IS NULL ORDER BY received_at LIMIT 100");
        let payloads: Vec<_> = res
            .result
            .records
            .iter()
            .map(|r| r.get("payload").expect("payload").clone())
            .collect();
        assert_eq!(payloads, [Value::text("first"), Value::text("second")]);
    }

    #[test]
    fn paged_composite_btree_prefix_families_and_candidate_scope_are_exact() {
        let (_dir, rt, options) = composite_fixture();
        let filter = compound_filter(Value::Integer(1));
        assert_eq!(lookup_len(&rt, "compound_3", &filter), Some(4));
        exec(
            &rt,
            "INSERT INTO compound_3 (account, bucket, id) VALUES ('beta', NULL, 80)",
        );
        rt.flush().expect("publish other prefix family");
        assert_eq!(lookup_len(&rt, "compound_3", &filter), Some(4));
        exec(
            &rt,
            "INSERT INTO compound_3 (account, bucket, id) VALUES ('alpha', NULL, 80)",
        );
        assert!(lookup_len(&rt, "compound_3", &filter).is_none());
        let rt = flush_reopen(rt, &options);
        assert!(lookup_len(&rt, "compound_3", &filter).is_none());
        assert_eq!(ids(&rt, "SELECT id FROM compound_3 WHERE account = 'alpha' AND bucket = 1 AND id BETWEEN 9 AND 12 ORDER BY id"), [9, 10, 11, 12]);
        assert_eq!(ids(&rt, "SELECT id FROM compound_3 WHERE account = 'alpha' AND bucket = 1.0 AND id BETWEEN 9 AND 12 ORDER BY id"), [9, 10, 11, 12]);
    }

    #[test]
    fn paged_composite_btree_unique_overlay_and_rollback_survive_reopen() {
        let (_dir, rt, options) = composite_fixture();
        let alpha_sql =
            "SELECT id FROM compound_2 WHERE account = 'alpha' AND id BETWEEN 0 AND 2 ORDER BY id";
        let moved_sql = "SELECT id FROM compound_2 WHERE account = 'moved' AND id >= 0 ORDER BY id";
        exec(
            &rt,
            "UPDATE compound_2 SET account = 'moved' WHERE account = 'alpha' AND id = 1",
        );
        assert_eq!(ids(&rt, alpha_sql), [0, 2]);
        assert_eq!(ids(&rt, moved_sql), [1]);
        assert!(rt
            .execute_query("INSERT INTO compound_2 (account, id) VALUES ('moved', 1)")
            .is_err());
        exec_all(
            &rt,
            &[
                "INSERT INTO compound_2 (account, id) VALUES ('different', 1)",
                "BEGIN",
                "UPDATE compound_2 SET id = 9 WHERE account = 'moved' AND id = 1",
            ],
        );
        assert_eq!(ids(&rt, moved_sql), [9]);
        exec(&rt, "ROLLBACK");
        let rt = flush_reopen(rt, &options);
        deny_scan_table(&rt, "compound_2");
        assert_eq!(ids(&rt, moved_sql), [1]);
        assert_eq!(ids(&rt, alpha_sql), [0, 2]);
        assert!(rt
            .execute_query("INSERT INTO compound_2 (account, id) VALUES ('moved', 1)")
            .is_err());
    }

    #[test]
    fn paged_composite_btree_oversized_tuple_keeps_scan_fallback() {
        let (_dir, rt, options) = composite_fixture();
        let text = Value::text("z".repeat(600));
        exec_p(&rt, "INSERT INTO compound_5 (account, bucket, category, shard, id) VALUES ('alpha', 1, $1, $2, 80)", &[text.clone(), text.clone()]);
        let rt = flush_reopen(rt, &options);
        let res = exec_p(&rt, "SELECT id FROM compound_5 WHERE account = 'alpha' AND bucket = 1 AND category = $1 AND shard = $2 AND id >= 0", &[text.clone(), text]);
        assert_eq!(res.result.records.len(), 1);
        assert_eq!(res.result.records[0].get("id"), Some(&Value::Integer(80)));
    }
}
