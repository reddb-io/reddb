#[path = "subtree_summary.rs"]
pub(crate) mod subtree_summary;

pub use subtree_summary::{subtree_summary_stats, SubtreeSummaryStatsSnapshot};

#[path = "paged_btree_ordered_end.rs"]
mod ordered_end;
pub(super) use ordered_end::OrderedEnd;

use super::index_store::{
    index_field_value_for_entity, index_field_value_from_entity, IndexMethodKind, IndexStore,
    RegisteredIndex,
};
use super::old_index_entries::OldEntries;
use super::{RedDBRuntime, RuntimeInner};
use crate::storage::unified::hash_index::HashCandidates;
use crate::storage::unified::store::secondary_index::{
    SecondaryIndexIdentity, SecondaryIndexProjector, SECONDARY_KEY_BYTES_MAX,
};
use crate::storage::{EntityData, EntityId, EntityKind, StoreError, UnifiedEntity};
use reddb_engine::storage::ordered_secondary_key::encode_ordered_key;
use reddb_rql::ast::{CompareOp, FieldRef, Filter, OrderByClause};
use reddb_types::encoding::hex;
use reddb_types::{value_to_canonical_key, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::ops::Bound::{self, Excluded, Included, Unbounded};
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, Weak};

const SCAN_REQUIRED: u8 = 255;

const COVERING_CERTIFY_MAX_BASE_ROWS: u64 = 1_000_000;
const COVERING_OVERLAY_MAX_TOUCHED_ELASTIC: usize = 1_024;
const COVERING_OVERLAY_MAX_TOUCHED_TIGHT: usize = 4_096;

#[derive(Debug, Default)]
pub(crate) struct CoveringBtreeAggCounters {
    pub(crate) hits: AtomicU64,
    pub(crate) postings_visited: AtomicU64,
    pub(crate) skip_disabled: AtomicU64,
    pub(crate) skip_no_index: AtomicU64,
    pub(crate) skip_safety_gate: AtomicU64,
    pub(crate) skip_incomplete_coverage: AtomicU64,
    pub(crate) skip_type_or_order: AtomicU64,
    pub(crate) skip_cost_gate: AtomicU64,
    pub(crate) skip_generation_race: AtomicU64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct CoveringBtreeAggStatsSnapshot {
    pub(crate) hits: u64,
    pub(crate) postings_visited: u64,
    pub(crate) skip_disabled: u64,
    pub(crate) skip_no_index: u64,
    pub(crate) skip_safety_gate: u64,
    pub(crate) skip_incomplete_coverage: u64,
    pub(crate) skip_type_or_order: u64,
    pub(crate) skip_cost_gate: u64,
    pub(crate) skip_generation_race: u64,
}

static COVERING_BTREE_AGG_COUNTERS: CoveringBtreeAggCounters = CoveringBtreeAggCounters {
    hits: AtomicU64::new(0),
    postings_visited: AtomicU64::new(0),
    skip_disabled: AtomicU64::new(0),
    skip_no_index: AtomicU64::new(0),
    skip_safety_gate: AtomicU64::new(0),
    skip_incomplete_coverage: AtomicU64::new(0),
    skip_type_or_order: AtomicU64::new(0),
    skip_cost_gate: AtomicU64::new(0),
    skip_generation_race: AtomicU64::new(0),
};

static COVERING_BTREE_AGG_ENV_DISABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();

pub(crate) const ENABLE_BTREE_SUBTREE_SUMMARY_ENV: &str = "REDDB_BTREE_SUBTREE_SUMMARY";

static BTREE_SUBTREE_SUMMARY_ENV_ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
static BTREE_SUBTREE_SUMMARY_OVERRIDE: AtomicU8 = AtomicU8::new(0);

#[inline]
pub(crate) fn btree_subtree_summary_enabled() -> bool {
    match BTREE_SUBTREE_SUMMARY_OVERRIDE.load(Ordering::Relaxed) {
        1 => return false,
        2 => return true,
        _ => {}
    }
    *BTREE_SUBTREE_SUMMARY_ENV_ENABLED.get_or_init(|| {
        std::env::var(ENABLE_BTREE_SUBTREE_SUMMARY_ENV)
            .ok()
            .is_some_and(|raw| {
                matches!(
                    raw.trim().to_ascii_lowercase().as_str(),
                    "1" | "true" | "yes" | "on"
                )
            })
    })
}

#[cfg(test)]
pub(crate) fn subtree_summary_agg_override_lock() -> std::sync::MutexGuard<'static, ()> {
    static LOCK: std::sync::OnceLock<std::sync::Mutex<()>> = std::sync::OnceLock::new();
    LOCK.get_or_init(|| std::sync::Mutex::new(()))
        .lock()
        .unwrap_or_else(|p| p.into_inner())
}

#[cfg(test)]
pub(crate) struct ScopedSubtreeSummaryAggOverride {
    prev: u8,
}

#[cfg(test)]
impl ScopedSubtreeSummaryAggOverride {
    pub(crate) fn force(enabled: bool) -> Self {
        let prev =
            BTREE_SUBTREE_SUMMARY_OVERRIDE.swap(if enabled { 2 } else { 1 }, Ordering::AcqRel);
        Self { prev }
    }
}

#[cfg(test)]
impl Drop for ScopedSubtreeSummaryAggOverride {
    fn drop(&mut self) {
        BTREE_SUBTREE_SUMMARY_OVERRIDE.store(self.prev, Ordering::Release);
    }
}

#[cfg(test)]
thread_local! {
    static TEST_LAST_SUBTREE_AGG_TELEMETRY: std::cell::Cell<Option<subtree_summary::SubtreeAggTelemetry>> =
        const { std::cell::Cell::new(None) };
}

#[cfg(test)]
pub(crate) fn record_last_subtree_agg_telemetry(telemetry: subtree_summary::SubtreeAggTelemetry) {
    TEST_LAST_SUBTREE_AGG_TELEMETRY.with(|slot| slot.set(Some(telemetry)));
}

#[cfg(test)]
pub(crate) fn take_last_subtree_agg_telemetry() -> Option<subtree_summary::SubtreeAggTelemetry> {
    TEST_LAST_SUBTREE_AGG_TELEMETRY.with(|slot| slot.replace(None))
}

#[cfg(test)]
thread_local! {
    static TEST_DISABLE_COVERING_BTREE_AGG: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static TEST_LAST_COVERING_BTREE_AGG_HITS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static TEST_LAST_COVERING_BTREE_AGG_POSTINGS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static TEST_LAST_COVERING_BTREE_SKIP: std::cell::Cell<Option<CoveringBtreeSkipReason>> =
        const { std::cell::Cell::new(None) };
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CoveringBtreeSkipReason {
    Disabled,
    NoIndex,
    SafetyGate,
    IncompleteCoverage,
    TypeOrOrder,
    CostGate,
    GenerationRace,
}

#[inline]
pub(crate) fn covering_btree_agg_disabled() -> bool {
    #[cfg(test)]
    if TEST_DISABLE_COVERING_BTREE_AGG.with(std::cell::Cell::get) {
        return true;
    }
    *COVERING_BTREE_AGG_ENV_DISABLED.get_or_init(|| {
        std::env::var_os("REDDB_DISABLE_COVERING_BTREE_AGG")
            .is_some_and(|v| !v.is_empty() && v != "0")
    })
}

#[cfg(test)]
pub(crate) fn set_test_disable_covering_btree_agg(disabled: bool) {
    TEST_DISABLE_COVERING_BTREE_AGG.with(|slot| slot.set(disabled));
}

#[cfg(test)]
pub(crate) fn reset_test_covering_btree_agg_trace() {
    TEST_LAST_COVERING_BTREE_AGG_HITS.with(|slot| slot.set(0));
    TEST_LAST_COVERING_BTREE_AGG_POSTINGS.with(|slot| slot.set(0));
    TEST_LAST_COVERING_BTREE_SKIP.with(|slot| slot.set(None));
}

#[cfg(test)]
pub(crate) fn test_covering_btree_agg_trace() -> (u64, u64, Option<CoveringBtreeSkipReason>) {
    (
        TEST_LAST_COVERING_BTREE_AGG_HITS.with(std::cell::Cell::get),
        TEST_LAST_COVERING_BTREE_AGG_POSTINGS.with(std::cell::Cell::get),
        TEST_LAST_COVERING_BTREE_SKIP.with(std::cell::Cell::get),
    )
}

#[inline]
pub(crate) fn record_covering_btree_skip(reason: CoveringBtreeSkipReason) {
    match reason {
        CoveringBtreeSkipReason::Disabled => {
            COVERING_BTREE_AGG_COUNTERS
                .skip_disabled
                .fetch_add(1, Ordering::Relaxed);
        }
        CoveringBtreeSkipReason::NoIndex => {
            COVERING_BTREE_AGG_COUNTERS
                .skip_no_index
                .fetch_add(1, Ordering::Relaxed);
        }
        CoveringBtreeSkipReason::SafetyGate => {
            COVERING_BTREE_AGG_COUNTERS
                .skip_safety_gate
                .fetch_add(1, Ordering::Relaxed);
        }
        CoveringBtreeSkipReason::IncompleteCoverage => {
            COVERING_BTREE_AGG_COUNTERS
                .skip_incomplete_coverage
                .fetch_add(1, Ordering::Relaxed);
        }
        CoveringBtreeSkipReason::TypeOrOrder => {
            COVERING_BTREE_AGG_COUNTERS
                .skip_type_or_order
                .fetch_add(1, Ordering::Relaxed);
        }
        CoveringBtreeSkipReason::CostGate => {
            COVERING_BTREE_AGG_COUNTERS
                .skip_cost_gate
                .fetch_add(1, Ordering::Relaxed);
        }
        CoveringBtreeSkipReason::GenerationRace => {
            COVERING_BTREE_AGG_COUNTERS
                .skip_generation_race
                .fetch_add(1, Ordering::Relaxed);
        }
    }
    #[cfg(test)]
    TEST_LAST_COVERING_BTREE_SKIP.with(|slot| slot.set(Some(reason)));
}

#[inline]
pub(crate) fn record_covering_btree_hit(postings_visited: u64) {
    COVERING_BTREE_AGG_COUNTERS
        .hits
        .fetch_add(1, Ordering::Relaxed);
    COVERING_BTREE_AGG_COUNTERS
        .postings_visited
        .fetch_add(postings_visited, Ordering::Relaxed);
    #[cfg(test)]
    {
        TEST_LAST_COVERING_BTREE_AGG_HITS.with(|slot| slot.set(slot.get() + 1));
        TEST_LAST_COVERING_BTREE_AGG_POSTINGS.with(|slot| slot.set(slot.get() + postings_visited));
    }
}

#[cfg(test)]
pub(crate) fn covering_btree_agg_stats() -> CoveringBtreeAggStatsSnapshot {
    CoveringBtreeAggStatsSnapshot {
        hits: COVERING_BTREE_AGG_COUNTERS.hits.load(Ordering::Relaxed),
        postings_visited: COVERING_BTREE_AGG_COUNTERS
            .postings_visited
            .load(Ordering::Relaxed),
        skip_disabled: COVERING_BTREE_AGG_COUNTERS
            .skip_disabled
            .load(Ordering::Relaxed),
        skip_no_index: COVERING_BTREE_AGG_COUNTERS
            .skip_no_index
            .load(Ordering::Relaxed),
        skip_safety_gate: COVERING_BTREE_AGG_COUNTERS
            .skip_safety_gate
            .load(Ordering::Relaxed),
        skip_incomplete_coverage: COVERING_BTREE_AGG_COUNTERS
            .skip_incomplete_coverage
            .load(Ordering::Relaxed),
        skip_type_or_order: COVERING_BTREE_AGG_COUNTERS
            .skip_type_or_order
            .load(Ordering::Relaxed),
        skip_cost_gate: COVERING_BTREE_AGG_COUNTERS
            .skip_cost_gate
            .load(Ordering::Relaxed),
        skip_generation_race: COVERING_BTREE_AGG_COUNTERS
            .skip_generation_race
            .load(Ordering::Relaxed),
    }
}

pub(super) struct BtreeProjection {
    uuid_columns: Arc<[String]>,
    columns: Vec<String>,
    schema: Option<Arc<Vec<String>>>,
    is_document: bool,
}

impl BtreeProjection {
    fn project_fields(
        &self,
        entity_id: EntityId,
        fields: &[(String, Value)],
    ) -> Result<Vec<u8>, StoreError> {
        let mut output = [0; SECONDARY_KEY_BYTES_MAX];
        let mut length = 0;
        for column in &self.columns {
            let value = index_field_value_for_entity(fields, column, self.is_document, entity_id)
                .unwrap_or(std::borrow::Cow::Owned(Value::Null));
            let uuid =
                super::index_store::legacy_index_uuid(&self.uuid_columns, column, value.as_ref());
            let Some(key) = value_to_canonical_key(uuid.as_ref().unwrap_or(value.as_ref())) else {
                return Ok(vec![SCAN_REQUIRED]);
            };
            match encode_ordered_key(&key, &mut output[length..]) {
                Ok(written) => length += written,
                Err(StoreError::ReadLimitExceeded { .. }) => {
                    return Ok(vec![SCAN_REQUIRED]);
                }
                Err(error) => return Err(error),
            }
        }
        Ok(output[..length].to_vec())
    }

    pub(super) fn project_row(
        &self,
        entity: &UnifiedEntity,
        output: &mut [u8; SECONDARY_KEY_BYTES_MAX],
    ) -> Result<Option<(usize, bool)>, StoreError> {
        if entity.xmax != 0 {
            return Ok(None);
        }
        let mut length = 0;
        let mut lacks_column = false;
        for column in &self.columns {
            let value = match (&entity.kind, &entity.data) {
                (EntityKind::TableRow { .. }, EntityData::Row(row)) => {
                    let schema = row.schema.as_ref().or(self.schema.as_ref());
                    if let Some(named) = &row.named {
                        index_field_value_from_entity(
                            column,
                            self.is_document,
                            entity.logical_id(),
                            |name| named.get(name),
                        )
                    } else if let Some(schema) = schema {
                        index_field_value_from_entity(
                            column,
                            self.is_document,
                            entity.logical_id(),
                            |name| {
                                schema
                                    .iter()
                                    .position(|candidate| candidate == name)
                                    .and_then(|position| row.columns.get(position))
                            },
                        )
                    } else if row.columns.is_empty() {
                        None
                    } else {
                        output[0] = SCAN_REQUIRED;
                        return Ok(Some((1, true)));
                    }
                }
                (EntityKind::TimeSeriesPoint(_), EntityData::TimeSeries(ts)) => {
                    super::index_store::index_field_value_of_point(ts, column)
                }
                _ => return Ok(None),
            };
            lacks_column |= value.is_none();
            let value = value.unwrap_or(std::borrow::Cow::Owned(Value::Null));
            let uuid =
                super::index_store::legacy_index_uuid(&self.uuid_columns, column, value.as_ref());
            let Some(key) = value_to_canonical_key(uuid.as_ref().unwrap_or(value.as_ref())) else {
                output[0] = SCAN_REQUIRED;
                return Ok(Some((1, lacks_column)));
            };
            match encode_ordered_key(&key, &mut output[length..]) {
                Ok(written) => length += written,
                Err(StoreError::ReadLimitExceeded { .. }) => {
                    output[0] = SCAN_REQUIRED;
                    return Ok(Some((1, lacks_column)));
                }
                Err(error) => return Err(error),
            }
        }
        Ok(Some((length, lacks_column)))
    }
}

impl SecondaryIndexProjector for BtreeProjection {
    fn project(
        &self,
        entity: &UnifiedEntity,
        output: &mut [u8; SECONDARY_KEY_BYTES_MAX],
    ) -> Result<Option<usize>, StoreError> {
        Ok(self.project_row(entity, output)?.map(|(length, _)| length))
    }
}

fn ordered_identity(
    index: &RegisteredIndex,
    schema: Option<&[String]>,
    uuid_columns: &[String],
    is_document: bool,
    every_row: bool,
) -> SecondaryIndexIdentity {
    let codec_version =
        crate::storage::unified::store::secondary_index::runtime_secondary_index_codec_version();
    let mut digest = Sha256::new();
    digest.update(match codec_version {
        2 => b"runtime-btree-current-ordered-v2".as_slice(),
        _ => b"runtime-btree-current-ordered-v3".as_slice(),
    });
    if is_document && index.columns.iter().any(|name| name == "id") {
        digest.update(b"doc-logical-id-v1");
    }
    if every_row {
        digest.update(b"every-row-v1");
    }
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
    pub(super) collection: String,
    pub(super) name: String,
    pub(super) unique: bool,
    pub(super) identity: SecondaryIndexIdentity,
    pub(super) old_entries: parking_lot::RwLock<Option<Arc<OldEntries>>>,
    pub(super) projection: Arc<BtreeProjection>,
    overlay: parking_lot::RwLock<OverlayBtree>,
    generation: AtomicU64,
    certified_complete_root: parking_lot::RwLock<Option<(u32, u32, bool)>>,
    equality_proof: parking_lot::RwLock<Option<EqualityProof>>,
    subtree_summary: parking_lot::Mutex<Option<subtree_summary::SubtreeSummaryTree>>,
    ends_in_vain: parking_lot::Mutex<ordered_end::EndsInVain>,
}

const UNFENCED_ATTEMPTS: usize = 3;

pub(super) struct ValidatedRangeRows {
    pub(super) rows: Vec<UnifiedEntity>,
    limit_bytes: usize,
    _charge: super::memory_admission::QueryBufferReservation,
}

const RANGE_REUSE_BYTES: usize = 64 * 1024;
const DOCUMENT_RANGE_REUSE_BYTES: usize = 512 * 1024;

struct PostingBudget {
    limit: usize,
    spent: usize,
}

enum Unfenced {
    Done(Option<Vec<EntityId>>),
    Retry,
    Fenced,
}

#[derive(Default)]
struct OverlayBtree {
    last_broad_range: AtomicU64,
    postings: BTreeMap<Vec<u8>, BTreeSet<EntityId>>,
    scan_required: BTreeSet<EntityId>,
    revision: u64,
    touched: std::collections::HashMap<EntityId, (u64, Option<Vec<u8>>)>,
    delta_ring: subtree_summary::OverlayDeltaRing,
    base_prior_keys: std::collections::HashMap<EntityId, subtree_summary::BasePriorKey>,
    bytes: usize,
    holds_every_row: bool,
}

const RANGE_SELECTIVITY: usize = 32;
const RANGE_CANDIDATES_MIN: usize = 64;
const WIDE_RANGE_SELECTIVITY: usize = 5;
const WIDE_RANGE_CANDIDATES_MAX: usize = 200_000;

fn candidates_max(rows: usize, wide: bool) -> usize {
    let narrow = (rows / RANGE_SELECTIVITY).max(RANGE_CANDIDATES_MIN);
    if wide {
        narrow.max((rows / WIDE_RANGE_SELECTIVITY).min(WIDE_RANGE_CANDIDATES_MAX))
    } else {
        narrow
    }
}

const OVERLAY_POSTING_BYTES: usize = 96;
const OVERLAY_ROW_BYTES: usize = 48;
const OVERLAY_REVISION_BYTES: usize = std::mem::size_of::<u64>();
const OVERLAY_ID_BYTES: usize = std::mem::size_of::<EntityId>();

impl OverlayBtree {
    fn record_base_prior(&mut self, entity_id: EntityId, prior: subtree_summary::BasePriorKey) {
        if let std::collections::hash_map::Entry::Vacant(slot) =
            self.base_prior_keys.entry(entity_id)
        {
            self.bytes += OVERLAY_ID_BYTES + OVERLAY_ROW_BYTES + prior.heap_bytes();
            slot.insert(prior);
        }
    }

    fn release_base_prior(&mut self, entity_id: EntityId) {
        if let Some(prior) = self.base_prior_keys.remove(&entity_id) {
            self.release(OVERLAY_ID_BYTES + OVERLAY_ROW_BYTES + prior.heap_bytes());
        }
    }

    fn insert(&mut self, key: Vec<u8>, entity_id: EntityId) {
        self.insert_with_prior(key, entity_id, subtree_summary::BasePriorKey::Absent);
    }

    fn insert_with_prior(
        &mut self,
        key: Vec<u8>,
        entity_id: EntityId,
        prior: subtree_summary::BasePriorKey,
    ) {
        self.record_base_prior(entity_id, prior);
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

    fn has_others(&self, scope: &ScopedFamily) -> bool {
        scope.others().into_iter().any(|(lower, upper)| {
            self.postings
                .range((Included(lower), upper))
                .next()
                .is_some()
        })
    }

    fn remove(&mut self, entity_id: EntityId) {
        self.remove_with_prior(entity_id, subtree_summary::BasePriorKey::Unknown);
    }

    fn remove_with_prior(&mut self, entity_id: EntityId, prior: subtree_summary::BasePriorKey) {
        self.record_base_prior(entity_id, prior);
        self.remove_current(entity_id);
        self.touch(entity_id, None);
    }

    fn touch(&mut self, id: EntityId, key: Option<Vec<u8>>) {
        self.revision = self
            .revision
            .checked_add(1)
            .expect("B-tree overlay revision exhausted");
        self.bytes += OVERLAY_ROW_BYTES + OVERLAY_REVISION_BYTES;
        self.delta_ring.record(self.revision, id);
        self.touched.insert(id, (self.revision, key));
    }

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
        self.holds_every_row &= self.touched.is_empty();
        if self.revision == cut && kept.is_none() {
            let holds_every_row = self.holds_every_row;
            return Some(std::mem::replace(
                self,
                Self {
                    revision: cut,
                    delta_ring: subtree_summary::OverlayDeltaRing::at_revision(cut),
                    holds_every_row,
                    ..Default::default()
                },
            ));
        }
        *self.last_broad_range.get_mut() = 0;
        let mut touched = std::mem::take(&mut self.touched);
        touched.retain(|id, (revision, key)| {
            if *revision > cut {
                let old_heap = if let Some(prior) = self.base_prior_keys.get_mut(id) {
                    let heap = prior.heap_bytes();
                    *prior = subtree_summary::BasePriorKey::Unknown;
                    heap
                } else {
                    0
                };
                if old_heap > 0 {
                    self.release(old_heap);
                }
                return true;
            }
            if kept.is_some_and(|rows| rows.contains(id)) {
                return true;
            }
            self.release_touch(*id, key.as_deref());
            self.release_base_prior(*id);
            false
        });
        self.touched = touched;
        None
    }

    fn memory_bytes(&self) -> u64 {
        (self.bytes + self.delta_ring.memory_bytes()) as u64
    }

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
        let priors = self
            .base_prior_keys
            .values()
            .map(|prior| OVERLAY_ID_BYTES + OVERLAY_ROW_BYTES + prior.heap_bytes())
            .sum::<usize>();
        (postings
            + touched
            + priors
            + self.delta_ring.memory_bytes()
            + self.scan_required.len() * (OVERLAY_ID_BYTES + OVERLAY_ROW_BYTES)) as u64
    }
}

struct Range {
    lower: Bound<Vec<u8>>,
    upper: Bound<Vec<u8>>,
    families: Vec<ScopedFamily>,
    matched_columns: usize,
    order_start: usize,
    range_column: bool,
    may_lack: Vec<usize>,
}

impl Range {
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

#[derive(Clone)]
struct ScopedFamily {
    prefix: Vec<u8>,
    family: u8,
}

impl ScopedFamily {
    fn others(&self) -> [(Vec<u8>, Bound<Vec<u8>>); 2] {
        let under = |family: u8| {
            let mut key = self.prefix.clone();
            key.push(family);
            key
        };
        let end = successor(self.prefix.clone()).map_or(Unbounded, Excluded);
        [
            (under(1), Excluded(under(self.family))),
            (under(self.family + 1), end),
        ]
    }

    fn admits(&self, key: &[u8]) -> Option<bool> {
        let Some(rest) = key.strip_prefix(self.prefix.as_slice()) else {
            return Some(false);
        };
        match rest.first() {
            Some(family) if *family == self.family => Some(true),
            Some(0) => Some(false),
            _ => None,
        }
    }
}

fn successor(mut key: Vec<u8>) -> Option<Vec<u8>> {
    let position = key.iter().rposition(|byte| *byte != u8::MAX)?;
    key[position] += 1;
    key.truncate(position + 1);
    Some(key)
}

fn skip_escaped_ordered_bytes(key: &[u8], at: &mut usize) -> Option<()> {
    loop {
        let byte = *key.get(*at)?;
        *at += 1;
        if byte == 0 {
            match *key.get(*at)? {
                0 => {
                    *at += 1;
                    return Some(());
                }
                255 => *at += 1,
                _ => return None,
            }
        }
    }
}

fn encoded_prefix_len(key: &[u8], values: usize) -> Option<usize> {
    let mut at = 0usize;
    for _ in 0..values {
        let family = *key.get(at)?;
        at += 1;
        match family {
            0 => {}
            1 => at = at.checked_add(1)?,
            2 | 3 | 4 | 5 | 8 | 9 | 21 | 22 | 24 | 25 | 26 | 27 | 28 | 31 | 32 | 33 | 34 | 35
            | 45 => at = at.checked_add(8)?,
            23 => at = at.checked_add(5)?,
            6 | 7 | 10 | 11 | 12 | 13 | 14 | 15 | 18 | 19 | 20 | 29 | 30 | 36 | 37 | 38 | 39
            | 40 | 41 | 44 | 46 => skip_escaped_ordered_bytes(key, &mut at)?,
            16 | 17 | 43 => {
                skip_escaped_ordered_bytes(key, &mut at)?;
                at = at.checked_add(8)?;
            }
            42 => {
                skip_escaped_ordered_bytes(key, &mut at)?;
                skip_escaped_ordered_bytes(key, &mut at)?;
            }
            _ => return None,
        }
    }
    (at <= key.len()).then_some(at)
}

fn bounds_below_typed(
    prefix: &[u8],
    range: &Range,
    has_suffix: bool,
) -> Option<(Bound<Vec<u8>>, Bound<Vec<u8>>)> {
    let family = range
        .families
        .first()
        .map(|scope| scope.family)
        .unwrap_or(ANY_NON_NULL_FAMILY);
    let with_prefix = |key: &Vec<u8>| -> Option<Vec<u8>> {
        if prefix.len() + key.len() > SECONDARY_KEY_BYTES_MAX {
            return None;
        }
        let mut joined = prefix.to_vec();
        joined.extend_from_slice(key);
        Some(joined)
    };
    let with_tag = |tag: u8| -> Option<Vec<u8>> {
        if prefix.len() + 1 > SECONDARY_KEY_BYTES_MAX {
            return None;
        }
        let mut joined = prefix.to_vec();
        joined.push(tag);
        Some(joined)
    };
    let lower = match &range.lower {
        Included(key) => Included(with_prefix(key)?),
        Excluded(key) => Excluded(with_prefix(key)?),
        Unbounded if family != ANY_NON_NULL_FAMILY => Included(with_tag(family)?),
        Unbounded if !prefix.is_empty() => Included(prefix.to_vec()),
        Unbounded => Unbounded,
    };
    let upper = match &range.upper {
        Included(key) if has_suffix => successor(with_prefix(key)?)
            .map(Excluded)
            .unwrap_or(Unbounded),
        Included(key) => Included(with_prefix(key)?),
        Excluded(key) => Excluded(with_prefix(key)?),
        Unbounded if family != ANY_NON_NULL_FAMILY && family < u8::MAX => {
            Excluded(with_tag(family + 1)?)
        }
        Unbounded => successor(prefix.to_vec())
            .map(Excluded)
            .unwrap_or(Unbounded),
    };
    Some((lower, upper))
}

fn has_mixed_non_null_family_under(
    index: &crate::storage::unified::store::secondary_index::SecondaryIndexRead,
    overlay: &OverlayBtree,
    prefix: &[u8],
    family: u8,
) -> Result<bool, StoreError> {
    if family == ANY_NON_NULL_FAMILY || family == 0 {
        return Ok(false);
    }
    if prefix.len() + 1 > SECONDARY_KEY_BYTES_MAX {
        return Ok(true);
    }
    let prefix_end = successor(prefix.to_vec());
    let group_upper = prefix_end.map(Excluded).unwrap_or(Unbounded);

    if family > 1 {
        let mut non_null_start = prefix.to_vec();
        non_null_start.push(1);
        let mut family_start = prefix.to_vec();
        family_start.push(family);
        let mut found = false;
        for_each_merged_posting(
            index,
            overlay,
            Included(non_null_start.as_slice()),
            Excluded(family_start.as_slice()),
            |_, _| {
                found = true;
                Ok(false)
            },
        )?;
        if found {
            return Ok(true);
        }
    }

    if family < u8::MAX {
        let mut family_end = prefix.to_vec();
        family_end.push(family + 1);
        let mut found = false;
        for_each_merged_posting(
            index,
            overlay,
            Included(family_end.as_slice()),
            as_slices(&group_upper),
            |_, _| {
                found = true;
                Ok(false)
            },
        )?;
        if found {
            return Ok(true);
        }
    }
    Ok(false)
}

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

pub(crate) fn as_slices(bound: &Bound<Vec<u8>>) -> Bound<&[u8]> {
    bound.as_ref().map(Vec::as_slice)
}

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
    if overlay.touched.is_empty() && overlay.postings.is_empty() {
        while let Some((length, entity_id)) = cursor.next_posting(&mut posting)? {
            if !visit(&posting[..length], entity_id)? {
                return Ok(());
            }
        }
        return Ok(());
    }
    let has_touched = !overlay.touched.is_empty();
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
        if take_physical {
            let (length, entity_id) = physical.expect("physical posting is present");
            if (!has_touched || !overlay.touched.contains_key(&entity_id))
                && !visit(&posting[..length], entity_id)?
            {
                return Ok(());
            }
            physical = cursor.next_posting(&mut posting)?;
        } else {
            let (key, entity_id) = live.next().expect("live posting is present");
            if !visit(key, entity_id)? {
                return Ok(());
            }
        }
    }
}

fn equality_disjunction(
    filter: &Filter,
    values_max: usize,
) -> Option<(&FieldRef, Vec<reddb_types::Value>)> {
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
        if values.len() > values_max {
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
            matches!(key[0], 2 | 3 | 4 | 6).then_some((key, true))
        }
        Filter::In {
            field: FieldRef::TableColumn {
                column: candidate, ..
            },
            values,
        } if candidate == column && values.len() == 1 && !values[0].is_null() => {
            let key = encode_bound(&values[0])?;
            matches!(key[0], 2 | 3 | 4 | 6).then_some((key, true))
        }
        Filter::IsNull(FieldRef::TableColumn {
            column: candidate, ..
        }) if candidate == column => Some((encode_bound(&Value::Null)?, false)),
        _ => None,
    }
}

const ANY_NON_NULL_FAMILY: u8 = u8::MAX;

impl Range {
    fn from_filter(filter: &Filter) -> Option<(&str, Self)> {
        let (field, lower, upper, family) = match filter {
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
                may_lack: Vec::new(),
            },
        ))
    }

    fn narrowed_by(mut self, other: Self) -> Self {
        if self.families[0].family == ANY_NON_NULL_FAMILY {
            return other;
        }
        if other.families[0].family == ANY_NON_NULL_FAMILY {
            return self;
        }
        if self.families[0].family != other.families[0].family {
            return self;
        }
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
        let mut may_lack = Vec::new();
        let mut append_exact = |position: usize, column: &str| -> Option<()> {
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
            } else {
                may_lack.push(position);
            }
            prefix.extend_from_slice(&key);
            Some(())
        };

        let mut exact_columns = 0;
        for (position, column) in columns.iter().enumerate() {
            if append_exact(position, column).is_none() {
                break;
            }
            exact_columns += 1;
        }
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
            if family != ANY_NON_NULL_FAMILY {
                families.push(ScopedFamily {
                    prefix: prefix.clone(),
                    family,
                });
            }
            let has_suffix = exact_columns + 1 < columns.len();
            (range.lower, range.upper) = bounds_below(&prefix, &range, has_suffix)?;
            may_lack.extend(exact_columns + 1..columns.len());
            range.families = families;
            range.matched_columns = exact_columns + 1;
            range.order_start = exact_columns;
            range.range_column = true;
            range.may_lack = may_lack;
            return Some(range);
        }
        may_lack.extend(exact_columns..columns.len());
        (exact_columns > 0).then(|| Self {
            lower: Included(prefix.clone()),
            upper: successor(prefix).map(Excluded).unwrap_or(Unbounded),
            families,
            matched_columns: exact_columns,
            order_start: exact_columns,
            range_column: false,
            may_lack,
        })
    }

    fn may_miss_unfiled_rows(&self) -> bool {
        (self.matched_columns > 1 || self.may_lack.len() > 1)
            && self.families.iter().all(|scope| !scope.prefix.is_empty())
            && !self.contains(&[SCAN_REQUIRED])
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

struct SkipRange {
    prefix_families: Vec<ScopedFamily>,
    outer_segments: Vec<(Bound<Vec<u8>>, Bound<Vec<u8>>)>,
    skipped_columns: Vec<String>,
    seek_col: usize,
    seek_ranges: Vec<Range>,
    seek_require_family: bool,
    seek_has_suffix: bool,
    may_lack: Vec<usize>,
}

impl SkipRange {
    fn equality_range(key: Vec<u8>) -> Range {
        let family = key[0];
        Range {
            lower: Included(key.clone()),
            upper: Included(key),
            families: vec![ScopedFamily {
                prefix: Vec::new(),
                family,
            }],
            matched_columns: 1,
            order_start: 0,
            range_column: false,
            may_lack: Vec::new(),
        }
    }

    fn extract_in_keys(column: &str, leaves: &[&Filter]) -> Option<(u8, Vec<Vec<u8>>)> {
        for leaf in leaves {
            if !matches!(leaf, Filter::In { .. } | Filter::Or(..)) {
                continue;
            }
            let Some((
                FieldRef::TableColumn {
                    column: candidate, ..
                },
                values,
            )) = equality_disjunction(leaf, IN_LOOKUP_VALUES_MIN)
            else {
                continue;
            };
            if candidate != column || values.is_empty() {
                continue;
            }
            let mut family = None;
            let mut keys = Vec::with_capacity(values.len());
            let mut valid = true;
            for value in &values {
                let Some(encoded) = encode_bound(value) else {
                    valid = false;
                    break;
                };
                if !matches!(encoded[0], 2 | 3 | 4 | 6) {
                    valid = false;
                    break;
                }
                match family {
                    None => family = Some(encoded[0]),
                    Some(expected) if expected != encoded[0] => {
                        valid = false;
                        break;
                    }
                    _ => {}
                }
                keys.push(encoded);
            }
            if valid {
                if let Some(fam) = family {
                    keys.sort_unstable();
                    keys.dedup();
                    return Some((fam, keys));
                }
            }
        }
        None
    }

    fn for_index(columns: &[String], filter: &Filter) -> Option<Self> {
        if columns.len() < 2 {
            return None;
        }
        let leaves = conjuncts(filter)?;
        let mut fixed_prefix = Vec::new();
        let mut prefix_families = Vec::new();
        let mut fixed_cols = 0usize;
        let mut may_lack = Vec::new();
        for column in columns {
            let Some((key, require_homogeneous_family)) = leaves
                .iter()
                .find_map(|leaf| exact_prefix_bound(column, leaf))
            else {
                break;
            };
            if fixed_prefix.len() + key.len() > SECONDARY_KEY_BYTES_MAX {
                return None;
            }
            if require_homogeneous_family {
                prefix_families.push(ScopedFamily {
                    prefix: fixed_prefix.clone(),
                    family: key[0],
                });
            } else {
                may_lack.push(fixed_cols);
            }
            fixed_prefix.extend_from_slice(&key);
            fixed_cols += 1;
        }
        if fixed_cols + 1 >= columns.len() {
            return None;
        }
        let skip_col_name = &columns[fixed_cols];
        let skip_col_range = leaves
            .iter()
            .filter_map(|leaf| {
                let (col, range) = Range::from_filter(leaf)?;
                (col == skip_col_name && range.families[0].family != ANY_NON_NULL_FAMILY)
                    .then_some(range)
            })
            .reduce(Range::narrowed_by);
        let skip_in_keys = if skip_col_range.is_none() {
            Self::extract_in_keys(skip_col_name, &leaves)
        } else {
            None
        };
        let mut chosen_seek: Option<(usize, Vec<Range>, bool)> = None;
        for (col_idx, seek_col_name) in columns.iter().enumerate().skip(fixed_cols + 1) {
            if let Some((key, require_family)) = leaves
                .iter()
                .find_map(|leaf| exact_prefix_bound(seek_col_name, leaf))
            {
                chosen_seek = Some((col_idx, vec![Self::equality_range(key)], require_family));
                break;
            }
            let narrowed_range = leaves
                .iter()
                .filter_map(|leaf| {
                    let (col, range) = Range::from_filter(leaf)?;
                    (col == seek_col_name && range.families[0].family != ANY_NON_NULL_FAMILY)
                        .then_some(range)
                })
                .reduce(Range::narrowed_by);
            if let Some(range) = narrowed_range {
                chosen_seek = Some((col_idx, vec![range], true));
                break;
            }
            if let Some((_, keys)) = Self::extract_in_keys(seek_col_name, &leaves) {
                let ranges = keys.into_iter().map(Self::equality_range).collect();
                chosen_seek = Some((col_idx, ranges, true));
                break;
            }
        }
        let (seek_col, seek_ranges, seek_require_family) = chosen_seek?;
        let skip_col_has_value = skip_col_range.is_some() || skip_in_keys.is_some();
        may_lack.extend((fixed_cols..columns.len()).filter(|position| {
            !(*position == fixed_cols && skip_col_has_value
                || *position == seek_col && seek_require_family)
        }));
        let outer_segments = if let Some(sr) = skip_col_range {
            let fam = sr.families[0].family;
            prefix_families.push(ScopedFamily {
                prefix: fixed_prefix.clone(),
                family: fam,
            });
            vec![bounds_below_typed(&fixed_prefix, &sr, true)?]
        } else if let Some((in_fam, keys)) = skip_in_keys {
            prefix_families.push(ScopedFamily {
                prefix: fixed_prefix.clone(),
                family: in_fam,
            });
            let mut segments = Vec::with_capacity(keys.len());
            for key in keys {
                if fixed_prefix.len() + key.len() > SECONDARY_KEY_BYTES_MAX {
                    return None;
                }
                let mut joined = fixed_prefix.clone();
                joined.extend_from_slice(&key);
                let upper = successor(joined.clone()).map(Excluded).unwrap_or(Unbounded);
                segments.push((Included(joined), upper));
            }
            segments
        } else if fixed_prefix.is_empty() {
            vec![(Unbounded, Excluded(vec![SCAN_REQUIRED]))]
        } else {
            let upper = successor(fixed_prefix.clone())
                .map(Excluded)
                .unwrap_or(Unbounded);
            vec![(Included(fixed_prefix), upper)]
        };

        let skipped_columns = columns[fixed_cols..seek_col].to_vec();
        let seek_has_suffix = seek_col + 1 < columns.len();
        Some(Self {
            prefix_families,
            outer_segments,
            skipped_columns,
            seek_col,
            seek_ranges,
            seek_require_family,
            seek_has_suffix,
            may_lack,
        })
    }
}

#[cfg(test)]
std::thread_local! {
    static LAST_PAGED_SKIP_SCAN_STATS: std::cell::Cell<Option<super::index_store::SkipScanStats>> =
        const { std::cell::Cell::new(None) };
}

#[cfg(test)]
pub(crate) fn take_last_paged_skip_scan_stats() -> Option<super::index_store::SkipScanStats> {
    LAST_PAGED_SKIP_SCAN_STATS.with(|slot| slot.replace(None))
}

impl RuntimeBtreeIndex {
    fn supports_order(&self, range: &Range, order_by: &[OrderByClause]) -> bool {
        let contract = self.runtime.upgrade().and_then(|inner| {
            inner
                .db
                .snapshot()
                .collection_contract_arc(&self.collection)
        });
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
            + self
                .subtree_summary
                .lock()
                .as_ref()
                .map_or(0, |tree| tree.memory_bytes() as u64)
    }

    fn overlay_insert(
        &self,
        entity_id: EntityId,
        fields: &[(String, Value)],
    ) -> Result<(), String> {
        match self.current_key(entity_id, fields)? {
            Some(key) => self.overlay.write().insert(key, entity_id),
            None => self.overlay.write().remove(entity_id),
        }
        Ok(())
    }

    fn current_key(
        &self,
        entity_id: EntityId,
        fields: &[(String, Value)],
    ) -> Result<Option<Vec<u8>>, String> {
        if !fields.is_empty() {
            return self
                .projection
                .project_fields(entity_id, fields)
                .map(Some)
                .map_err(|error| error.to_string());
        }
        let stored = self.runtime.upgrade().and_then(|inner| {
            inner
                .db
                .snapshot()
                .store()
                .get_collection(&self.collection)?
                .get(entity_id)
        });
        let Some(row) = stored else {
            return Ok(Some(vec![SCAN_REQUIRED]));
        };
        let mut key = [0; SECONDARY_KEY_BYTES_MAX];
        let length = self
            .projection
            .project(&row, &mut key)
            .map_err(|error| error.to_string())?;
        Ok(length.map(|length| key[..length].to_vec()))
    }

    fn overlay_insert_columnar_batch(
        &self,
        ids: &[EntityId],
        schema: &[String],
        rows: &[Vec<Value>],
    ) -> Result<bool, String> {
        if ids.is_empty() || rows.is_empty() {
            return Ok(true);
        }
        if self.projection.is_document || self.projection.columns.iter().any(|c| c.contains('.')) {
            return Ok(false);
        }
        let mut slots = Vec::with_capacity(self.projection.columns.len());
        for column in &self.projection.columns {
            slots.push(schema.iter().position(|s| s == column));
        }
        let mut encoded: Vec<(EntityId, Vec<u8>)> = Vec::with_capacity(ids.len());
        let mut output = [0u8; SECONDARY_KEY_BYTES_MAX];
        for (&entity_id, vals) in ids.iter().zip(rows.iter()) {
            let mut length = 0usize;
            let mut scan_required = false;
            for (col_idx, column) in self.projection.columns.iter().enumerate() {
                let value = slots[col_idx]
                    .and_then(|slot| vals.get(slot))
                    .unwrap_or(&Value::Null);
                let uuid = super::index_store::legacy_index_uuid(
                    &self.projection.uuid_columns,
                    column,
                    value,
                );
                let Some(key) = value_to_canonical_key(uuid.as_ref().unwrap_or(value)) else {
                    scan_required = true;
                    break;
                };
                match encode_ordered_key(&key, &mut output[length..]) {
                    Ok(written) => length += written,
                    Err(StoreError::ReadLimitExceeded { .. }) => {
                        scan_required = true;
                        break;
                    }
                    Err(error) => return Err(error.to_string()),
                }
            }
            if scan_required {
                encoded.push((entity_id, vec![SCAN_REQUIRED]));
            } else {
                encoded.push((entity_id, output[..length].to_vec()));
            }
        }
        if !encoded.is_empty() {
            let mut overlay = self.overlay.write();
            for (entity_id, key) in encoded {
                overlay.insert(key, entity_id);
            }
        }
        Ok(true)
    }

    fn overlay_delete(
        &self,
        entity_id: EntityId,
        fields: &[(String, Value)],
    ) -> Result<(), String> {
        let prior = self.prior_key(entity_id, fields)?;
        self.overlay.write().remove_with_prior(entity_id, prior);
        Ok(())
    }

    fn prior_key(
        &self,
        entity_id: EntityId,
        fields: &[(String, Value)],
    ) -> Result<subtree_summary::BasePriorKey, String> {
        if fields.is_empty() {
            return Ok(subtree_summary::BasePriorKey::Unknown);
        }
        self.projection
            .project_fields(entity_id, fields)
            .map(subtree_summary::BasePriorKey::Known)
            .map_err(|error| error.to_string())
    }

    fn overlay_update(
        &self,
        entity_id: EntityId,
        old_fields: &[(String, Value)],
        new_fields: &[(String, Value)],
    ) -> Result<(), String> {
        let prior = self.prior_key(entity_id, old_fields)?;
        let new_key = self.current_key(entity_id, new_fields)?;
        if let (subtree_summary::BasePriorKey::Known(old), Some(new)) = (&prior, &new_key) {
            if old == new {
                return Ok(());
            }
        }
        let mut overlay = self.overlay.write();
        match new_key {
            Some(key) => overlay.insert_with_prior(key, entity_id, prior),
            None => overlay.remove_with_prior(entity_id, prior),
        }
        Ok(())
    }

    fn collection_rows(&self) -> Option<usize> {
        let inner = self.runtime.upgrade()?;
        let runtime = RedDBRuntime {
            inner,
            background_tasks: None,
        };
        let manager = runtime.db().store().get_collection(&self.collection)?;
        Some(manager.count())
    }

    fn postings(
        &self,
        store: &crate::storage::unified::UnifiedStore,
        manager: &crate::storage::unified::SegmentManager,
        fenced: bool,
    ) -> Option<crate::storage::unified::store::secondary_index::SecondaryIndexRead> {
        let identity = self.published_identity();
        let published = if fenced {
            store.secondary_index(&self.collection, &self.name, &identity)
        } else {
            store.secondary_index_unfenced(&self.collection, &self.name, &identity)
        };
        if published.is_some()
            || !super::paged_hash_index::no_rows_on_disk(manager)
            || !self.overlay.read().holds_every_row
        {
            return published;
        }
        store.empty_secondary_index()
    }

    fn has_unfiled_row(
        index: &crate::storage::unified::store::secondary_index::SecondaryIndexRead,
        scratch: &mut [u8; SECONDARY_KEY_BYTES_MAX],
    ) -> Result<bool, StoreError> {
        Ok(index
            .ordered_range(Included(&[SCAN_REQUIRED][..]), Unbounded)?
            .next_posting(scratch)?
            .is_some())
    }

    fn lookup(
        &self,
        range: &Range,
        preserve_index_order: bool,
        wide: bool,
        not_selective: &std::cell::Cell<bool>,
        distinct: Option<&DistinctWalk<'_>>,
    ) -> crate::RedDBResult<Option<HashCandidates>> {
        self.lookup_with_rows(
            range,
            preserve_index_order,
            wide,
            not_selective,
            distinct,
            None,
            None,
        )
    }
    #[allow(clippy::too_many_arguments)]
    fn lookup_with_rows(
        &self,
        range: &Range,
        preserve_index_order: bool,
        wide: bool,
        not_selective: &std::cell::Cell<bool>,
        distinct: Option<&DistinctWalk<'_>>,
        mut reuse: Option<&mut Option<ValidatedRangeRows>>,
        mut budget: Option<&mut PostingBudget>,
    ) -> crate::RedDBResult<Option<HashCandidates>> {
        if !range.admits_a_key() {
            return Ok(Some(HashCandidates::owned(Vec::new(), Box::new(()))));
        }
        if self.misses_rows(&range.may_lack) {
            not_selective.set(true);
            return Ok(None);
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
                wide,
                not_selective,
                distinct,
                reuse.as_deref_mut(),
                budget.as_deref_mut(),
            ) {
                Err(StoreError::ReadLimitExceeded { required_bytes, .. })
                    if limit < ceiling && required_bytes <= ceiling =>
                {
                    limit = limit.saturating_mul(2).max(required_bytes).min(ceiling);
                }
                Err(_) if wide => {
                    not_selective.set(true);
                    return Ok(None);
                }
                result => return result.map_err(crate::RedDBError::from),
            }
        }
    }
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
        let budget = candidates_max(manager.count(), false);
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
                        let scope = ScopedFamily {
                            prefix: group.clone(),
                            family,
                        };
                        for (lower, upper) in scope.others() {
                            let mut other = false;
                            for_each_merged_posting(
                                index,
                                overlay,
                                Included(lower.as_slice()),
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
    #[allow(clippy::too_many_arguments)]
    fn unfenced_range(
        &self,
        store: &crate::storage::unified::UnifiedStore,
        manager: &crate::storage::unified::SegmentManager,
        range: &Range,
        read_bytes_max: usize,
        ids_max: usize,
        wide: bool,
        not_selective: &std::cell::Cell<bool>,
        staged: &mut Option<ValidatedRangeRows>,
        budget: Option<&mut PostingBudget>,
    ) -> Result<Unfenced, StoreError> {
        let generation = self.generation.load(Ordering::Acquire);
        let Some(index) = self.postings(store, manager, false) else {
            return Ok(Unfenced::Fenced);
        };
        let mut posting = [0; SECONDARY_KEY_BYTES_MAX];
        for scope in &range.families {
            for (lower, upper) in scope.others() {
                if index
                    .ordered_range(Included(lower.as_slice()), as_slices(&upper))?
                    .next_posting(&mut posting)?
                    .is_some()
                {
                    return Ok(Unfenced::Done(None));
                }
            }
        }
        if range.may_miss_unfiled_rows() && Self::has_unfiled_row(&index, &mut posting)? {
            return Ok(Unfenced::Done(None));
        }
        let candidates_max = candidates_max(manager.count(), wide);
        let candidates_max = budget.as_ref().map_or(candidates_max, |b| {
            candidates_max.min(b.limit.saturating_sub(b.spent))
        });
        let mut candidates = Vec::new();
        {
            let mut cursor = index.ordered_range(
                range.lower.as_ref().map(Vec::as_slice),
                range.upper.as_ref().map(Vec::as_slice),
            )?;
            while let Some((_, entity_id)) = cursor.next_posting(&mut posting)? {
                if candidates.len() >= candidates_max {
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
        let mut counted = candidates.len();
        {
            let overlay = self.overlay.read();
            if !overlay.scan_required.is_empty() {
                return Ok(Unfenced::Done(None));
            }
            if range.families.iter().any(|scope| overlay.has_others(scope)) {
                return Ok(Unfenced::Done(None));
            }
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
        let cumulative = budget
            .as_ref()
            .map_or(candidates.len(), |b| b.spent.saturating_add(counted));
        if cumulative > ids_max {
            return Err(StoreError::ReadLimitExceeded {
                required_bytes: cumulative.saturating_mul(std::mem::size_of::<EntityId>()),
                limit_bytes: read_bytes_max,
            });
        }
        candidates.sort_unstable();
        let expected = candidates.len();
        let mut ids = Vec::new();
        let mut key = [0; SECONDARY_KEY_BYTES_MAX];
        let mut retained = candidates
            .len()
            .saturating_mul(std::mem::size_of::<UnifiedEntity>());
        if let Some(batch) = staged {
            if retained > batch.limit_bytes
                || batch.rows.try_reserve_exact(candidates.len()).is_err()
            {
                *staged = None;
            }
        }
        let projection_safe = !self.projection.is_document
            && !self.projection.columns.is_empty()
            && !self.projection.columns.iter().any(|c| c.contains('.'))
            && !manager
                .column_schema()
                .is_some_and(|schema| schema.iter().any(|col| col.eq_ignore_ascii_case("body")));
        let needed_owned: Option<Vec<String>> = if !projection_safe {
            None
        } else if staged.is_none() {
            Some(self.projection.columns.clone())
        } else {
            super::query_exec::active_projected_columns_for_collection(&self.collection).map(
                |mut active| {
                    for col in &self.projection.columns {
                        if !active.contains(col) {
                            active.push(col.clone());
                        }
                    }
                    active
                },
            )
        };
        let needed_refs: Vec<&str> = needed_owned
            .as_deref()
            .map(|cols| cols.iter().map(String::as_str).collect())
            .unwrap_or_default();

        let cancel = super::query_budget::QueryCancellationHandle::capture();
        let mut early: Option<Unfenced> = None;
        manager.try_visit_ids_projected(
            &candidates,
            read_bytes_max,
            &needed_refs,
            |position, entity_opt| {
                if wide && position % 1024 == 0 && cancel.is_active() && cancel.check().is_err() {
                    early = Some(Unfenced::Done(None));
                    return Ok(false);
                }
                let Some(entity) = entity_opt else {
                    early = Some(Unfenced::Fenced);
                    return Ok(false);
                };
                let required_bytes = crate::storage::unified::memory_size::entity_bytes(&entity);
                if required_bytes > read_bytes_max {
                    return Err(StoreError::ReadLimitExceeded {
                        required_bytes,
                        limit_bytes: read_bytes_max,
                    });
                }
                if matches!(entity.kind, EntityKind::TableRow { .. })
                    && super::closed_rows::stamp_leaves_index_behind(entity.xmax)
                {
                    early = Some(Unfenced::Fenced);
                    return Ok(false);
                }
                let Some(length) = self.projection.project(&entity, &mut key)? else {
                    return Ok(true);
                };
                let mut outside = false;
                for scope in &range.families {
                    match scope.admits(&key[..length]) {
                        Some(true) => {}
                        Some(false) => {
                            outside = true;
                            break;
                        }
                        None => {
                            early = Some(Unfenced::Fenced);
                            return Ok(false);
                        }
                    }
                }
                if outside || !range.contains(&key[..length]) {
                    return Ok(true);
                }
                if ids.len() == ids_max {
                    return Err(StoreError::ReadLimitExceeded {
                        required_bytes: read_bytes_max
                            .saturating_add(std::mem::size_of::<EntityId>()),
                        limit_bytes: read_bytes_max,
                    });
                }
                ids.push(entity.id);
                let mut drop_staged = false;
                if let Some(batch) = staged.as_mut() {
                    retained = retained.saturating_add(
                        required_bytes.saturating_sub(std::mem::size_of::<UnifiedEntity>()),
                    );
                    if retained <= batch.limit_bytes
                        && matches!(entity.kind, EntityKind::TableRow { .. })
                    {
                        batch.rows.push(entity.into_owned());
                    } else {
                        drop_staged = true;
                    }
                }
                if drop_staged {
                    *staged = None;
                }
                Ok(true)
            },
        )?;
        if let Some(result) = early {
            return Ok(result);
        }
        if staged.is_some() && self.generation.load(Ordering::Acquire) != generation {
            return Ok(Unfenced::Retry);
        }
        if let Some(budget) = budget {
            if ids.len() != expected || ids.windows(2).any(|pair| pair[0] == pair[1]) {
                return Ok(Unfenced::Done(None));
            }
            budget.spent += counted;
        }
        Ok(Unfenced::Done(Some(ids)))
    }
    #[allow(clippy::too_many_arguments)]
    fn lookup_with_limit(
        &self,
        runtime: &RedDBRuntime,
        range: &Range,
        limit: usize,
        preserve_index_order: bool,
        wide: bool,
        not_selective: &std::cell::Cell<bool>,
        distinct: Option<&DistinctWalk<'_>>,
        reuse: Option<&mut Option<ValidatedRangeRows>>,
        mut budget: Option<&mut PostingBudget>,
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
        if distinct.is_none() && !preserve_index_order {
            for _ in 0..UNFENCED_ATTEMPTS {
                let mut staged = if reuse.is_some() && manager.has_backing() {
                    let limit_bytes = if self.projection.is_document {
                        DOCUMENT_RANGE_REUSE_BYTES
                    } else {
                        RANGE_REUSE_BYTES
                    };
                    runtime
                        .try_reserve_query_buffer_from_sample(limit_bytes)
                        .map(|charge| ValidatedRangeRows {
                            rows: Vec::new(),
                            limit_bytes,
                            _charge: charge,
                        })
                } else {
                    None
                };
                match self.unfenced_range(
                    &store,
                    &manager,
                    range,
                    read_bytes_max,
                    ids_max,
                    wide,
                    not_selective,
                    &mut staged,
                    budget.as_deref_mut(),
                )? {
                    Unfenced::Done(found) => {
                        return Ok(found.map(|mut found| {
                            found.sort_unstable();
                            found.dedup();
                            if let (Some(out), Some(mut batch)) = (reuse, staged) {
                                if !found.is_empty() && batch.rows.len() == found.len() {
                                    batch.rows.sort_unstable_by_key(|row| row.id);
                                    *out = Some(batch);
                                }
                            }
                            HashCandidates::owned(found, Box::new(output))
                        }));
                    }
                    Unfenced::Retry | Unfenced::Fenced if budget.is_some() => return Ok(None),
                    Unfenced::Retry => continue,
                    Unfenced::Fenced => break,
                }
            }
        }
        if wide {
            not_selective.set(true);
            return Ok(None);
        }
        let mut ids = Vec::new();
        ids.try_reserve_exact(ids_max)
            .map_err(|error| StoreError::Serialization(error.to_string()))?;
        let _publication = match store.vault_publication_lock.try_lock() {
            Some(guard) => guard,
            None if distinct.is_some() => store.vault_publication_lock.lock(),
            None => {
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
        let Some(index) = self.postings(&store, &manager, true) else {
            return Ok(None);
        };
        let overlay = self.overlay.read();
        let mut key = [0; SECONDARY_KEY_BYTES_MAX];
        for scope in &range.families {
            for (lower, upper) in scope.others() {
                if index
                    .ordered_range(Included(lower.as_slice()), as_slices(&upper))?
                    .next_posting(&mut key)?
                    .is_some()
                {
                    return Ok(None);
                }
            }
        }
        if !overlay.scan_required.is_empty()
            || range.families.iter().any(|scope| overlay.has_others(scope))
            || (range.may_miss_unfiled_rows() && Self::has_unfiled_row(&index, &mut key)?)
        {
            return Ok(None);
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
        let mut posting = [0; SECONDARY_KEY_BYTES_MAX];
        let candidates_max = candidates_max(manager.count(), false);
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
        let has_touched = !overlay.touched.is_empty();
        let mut ordered_candidates = Vec::new();
        ordered_candidates
            .try_reserve(counted.min(ids_max))
            .map_err(|error| StoreError::Serialization(error.to_string()))?;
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
                if has_touched && overlay.touched.contains_key(&entity_id) {
                    continue;
                }
                entity_id
            } else {
                live.next().expect("live candidate is present").1
            };
            if ordered_candidates.len() == ids_max {
                return Err(StoreError::ReadLimitExceeded {
                    required_bytes: counted
                        .max(ids_max.saturating_add(1))
                        .saturating_mul(std::mem::size_of::<EntityId>()),
                    limit_bytes: read_bytes_max,
                });
            }
            ordered_candidates.push(entity_id);
        }
        if ordered_candidates.is_empty() {
            return Ok(Some(HashCandidates::owned(ids, Box::new(output))));
        }
        let mut sorted_ids = if preserve_index_order {
            let mut copy = Vec::new();
            copy.try_reserve_exact(ordered_candidates.len())
                .map_err(|error| StoreError::Serialization(error.to_string()))?;
            copy.extend_from_slice(&ordered_candidates);
            copy
        } else {
            std::mem::take(&mut ordered_candidates)
        };
        sorted_ids.sort_unstable();
        sorted_ids.dedup();

        let mut accepted = Vec::new();
        accepted
            .try_reserve_exact(sorted_ids.len())
            .map_err(|error| StoreError::Serialization(error.to_string()))?;
        accepted.resize(sorted_ids.len(), false);

        let projection_safe = !self.projection.is_document
            && !self.projection.columns.is_empty()
            && !self.projection.columns.iter().any(|c| c.contains('.'))
            && !manager
                .column_schema()
                .is_some_and(|schema| schema.iter().any(|col| col.eq_ignore_ascii_case("body")));
        let needed_refs: Vec<&str> = if projection_safe {
            self.projection.columns.iter().map(String::as_str).collect()
        } else {
            Vec::new()
        };

        let needs_scan = std::cell::Cell::new(false);
        manager.try_visit_ids_projected(
            &sorted_ids,
            read_bytes_max,
            &needed_refs,
            |pos, entity_opt| {
                let Some(entity) = entity_opt else {
                    needs_scan.set(true);
                    return Ok(false);
                };
                let required_bytes = crate::storage::unified::memory_size::entity_bytes(&entity);
                if required_bytes > read_bytes_max {
                    return Err(StoreError::ReadLimitExceeded {
                        required_bytes,
                        limit_bytes: read_bytes_max,
                    });
                }
                if matches!(entity.kind, EntityKind::TableRow { .. })
                    && super::closed_rows::stamp_leaves_index_behind(entity.xmax)
                {
                    needs_scan.set(true);
                    return Ok(false);
                }
                let Some(length) = self.projection.project(&entity, &mut key)? else {
                    return Ok(true);
                };
                for scope in &range.families {
                    match scope.admits(&key[..length]) {
                        Some(true) => {}
                        Some(false) => return Ok(true),
                        None => {
                            needs_scan.set(true);
                            return Ok(false);
                        }
                    }
                }
                if range.contains(&key[..length]) {
                    accepted[pos] = true;
                }
                Ok(true)
            },
        )?;
        if needs_scan.get() {
            return Ok(None);
        }
        if preserve_index_order {
            for entity_id in ordered_candidates {
                if let Ok(pos) = sorted_ids.binary_search(&entity_id) {
                    if accepted[pos] {
                        if ids.len() == ids_max {
                            return Err(StoreError::ReadLimitExceeded {
                                required_bytes: read_bytes_max
                                    .saturating_add(std::mem::size_of::<EntityId>()),
                                limit_bytes: read_bytes_max,
                            });
                        }
                        ids.push(entity_id);
                    }
                }
            }
        } else {
            for (entity_id, keep) in sorted_ids.into_iter().zip(accepted) {
                if keep {
                    if ids.len() == ids_max {
                        return Err(StoreError::ReadLimitExceeded {
                            required_bytes: read_bytes_max
                                .saturating_add(std::mem::size_of::<EntityId>()),
                            limit_bytes: read_bytes_max,
                        });
                    }
                    ids.push(entity_id);
                }
            }
        }
        Ok(Some(HashCandidates::owned(ids, Box::new(output))))
    }

    fn effective_skip_jump_limit(rows: usize) -> usize {
        let base = super::index_store::DEFAULT_SKIP_SCAN_MAX_PREFIX_JUMPS;
        if rows >= 64 {
            base.min((rows / 2).max(16))
        } else {
            base
        }
    }

    fn skip_scan_lookup(&self, skip: &SkipRange) -> crate::RedDBResult<Option<HashCandidates>> {
        if skip.seek_ranges.iter().all(|r| !r.admits_a_key()) {
            return Ok(Some(HashCandidates::owned(Vec::new(), Box::new(()))));
        }
        if self.misses_rows(&skip.may_lack) {
            return Ok(None);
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
            match self.skip_scan_with_limit(&runtime, skip, limit) {
                Err(StoreError::ReadLimitExceeded { required_bytes, .. })
                    if limit < ceiling && required_bytes <= ceiling =>
                {
                    limit = limit.saturating_mul(2).max(required_bytes).min(ceiling);
                }
                result => return result.map_err(crate::RedDBError::from),
            }
        }
    }

    fn skip_scan_with_limit(
        &self,
        runtime: &RedDBRuntime,
        skip: &SkipRange,
        limit: usize,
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
        let mut ids = Vec::new();
        ids.try_reserve_exact(ids_max)
            .map_err(|error| StoreError::Serialization(error.to_string()))?;

        let _publication = store.vault_publication_lock.lock();
        let Some(index) = self.postings(&store, &manager, true) else {
            return Ok(None);
        };
        let overlay = self.overlay.read();
        if !overlay.scan_required.is_empty() {
            return Ok(None);
        }
        let mut key = [0u8; SECONDARY_KEY_BYTES_MAX];
        if index
            .ordered_range(Included(&[SCAN_REQUIRED][..]), Unbounded)?
            .next_posting(&mut key)?
            .is_some()
        {
            return Ok(None);
        }
        for scope in &skip.prefix_families {
            if has_mixed_non_null_family_under(&index, &overlay, &scope.prefix, scope.family)? {
                return Ok(None);
            }
        }

        let rows = manager.count();
        let max_jumps = Self::effective_skip_jump_limit(rows);
        let candidates_max = candidates_max(rows, false);
        let mut stats = super::index_store::SkipScanStats::default();
        let seek_family = skip.seek_ranges[0].families[0].family;

        for (seg_lower, seg_upper) in &skip.outer_segments {
            if !admits_a_key(as_slices(seg_lower), as_slices(seg_upper)) {
                continue;
            }
            let mut cursor = seg_lower.clone();
            loop {
                let mut next_key = None;
                for_each_merged_posting(
                    &index,
                    &overlay,
                    as_slices(&cursor),
                    as_slices(seg_upper),
                    |posting, _| {
                        next_key = Some(posting.to_vec());
                        Ok(false)
                    },
                )?;
                let Some(next_key) = next_key else {
                    break;
                };
                let Some(prefix_len) = encoded_prefix_len(&next_key, skip.seek_col) else {
                    return Ok(None);
                };
                let cur_prefix = next_key[..prefix_len].to_vec();
                stats.prefix_jumps += 1;
                stats.keys_visited += 1;
                if stats.prefix_jumps > max_jumps {
                    #[cfg(test)]
                    LAST_PAGED_SKIP_SCAN_STATS.with(|slot| slot.set(Some(stats)));
                    return Ok(None);
                }

                if skip.seek_require_family
                    && has_mixed_non_null_family_under(&index, &overlay, &cur_prefix, seek_family)?
                {
                    return Ok(None);
                }

                for sr in &skip.seek_ranges {
                    if !sr.admits_a_key() {
                        continue;
                    }
                    let Some((inner_lower, inner_upper)) =
                        bounds_below_typed(&cur_prefix, sr, skip.seek_has_suffix)
                    else {
                        return Ok(None);
                    };
                    let mut refused = false;
                    for_each_merged_posting(
                        &index,
                        &overlay,
                        as_slices(&inner_lower),
                        as_slices(&inner_upper),
                        |posting, entity_id| {
                            stats.keys_visited += 1;
                            if ids.len() >= candidates_max {
                                refused = true;
                                return Ok(false);
                            }
                            let Some(entity) = manager.try_get(entity_id, read_bytes_max)? else {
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
                            let current = self.projection.project(&entity, &mut key)?;
                            if (matches!(entity.kind, EntityKind::TableRow { .. })
                                && entity.xmax != 0)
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
                            Ok(true)
                        },
                    )?;
                    if refused {
                        #[cfg(test)]
                        LAST_PAGED_SKIP_SCAN_STATS.with(|slot| slot.set(Some(stats)));
                        return Ok(None);
                    }
                }

                match successor(cur_prefix) {
                    Some(after) => cursor = Included(after),
                    None => break,
                }
            }
        }

        ids.sort_unstable();
        ids.dedup();
        #[cfg(test)]
        {
            stats.matched_ids = ids.len();
            LAST_PAGED_SKIP_SCAN_STATS.with(|slot| slot.set(Some(stats)));
        }
        Ok(Some(HashCandidates::owned(ids, Box::new(output))))
    }

    fn skip_scan_is_viable(&self, skip: &SkipRange) -> bool {
        if self.misses_rows(&skip.may_lack) {
            return false;
        }
        let Some(inner) = self.runtime.upgrade() else {
            return false;
        };
        let runtime = RedDBRuntime {
            inner,
            background_tasks: None,
        };
        let store = runtime.db().store();
        let Some(manager) = store.get_collection(&self.collection) else {
            return false;
        };
        let rows = manager.count();
        let max_jumps = Self::effective_skip_jump_limit(rows);

        let _publication = store.vault_publication_lock.lock();
        let Some(index) = self.postings(&store, &manager, true) else {
            return false;
        };
        let overlay = self.overlay.read();
        if !overlay.scan_required.is_empty() {
            return false;
        }
        let mut key = [0u8; SECONDARY_KEY_BYTES_MAX];
        if index
            .ordered_range(Included(&[SCAN_REQUIRED][..]), Unbounded)
            .and_then(|mut c| c.next_posting(&mut key))
            .ok()
            .flatten()
            .is_some()
        {
            return false;
        }
        for scope in &skip.prefix_families {
            if has_mixed_non_null_family_under(&index, &overlay, &scope.prefix, scope.family)
                .unwrap_or(true)
            {
                return false;
            }
        }

        let mut jumps = 0usize;
        for (seg_lower, seg_upper) in &skip.outer_segments {
            if !admits_a_key(as_slices(seg_lower), as_slices(seg_upper)) {
                continue;
            }
            let mut cursor = seg_lower.clone();
            loop {
                let mut next_key = None;
                let res = for_each_merged_posting(
                    &index,
                    &overlay,
                    as_slices(&cursor),
                    as_slices(seg_upper),
                    |posting, _| {
                        next_key = Some(posting.to_vec());
                        Ok(false)
                    },
                );
                if res.is_err() {
                    return false;
                }
                let Some(next_key) = next_key else {
                    break;
                };
                let Some(prefix_len) = encoded_prefix_len(&next_key, skip.seek_col) else {
                    return false;
                };
                jumps += 1;
                if jumps > max_jumps {
                    return false;
                }
                match successor(next_key[..prefix_len].to_vec()) {
                    Some(after) => cursor = Included(after),
                    None => break,
                }
            }
        }
        true
    }
}

const IN_LOOKUP_VALUES_MIN: usize = 64;
const IN_LOOKUP_ROWS_PER_VALUE: usize = 64;

const SELECTIVITY_PROBE_POSTINGS_MAX: usize = 256;
const SELECTIVITY_PROBE_POSTINGS_ADAPTIVE_MAX: usize = 2_048;

#[derive(Clone, Copy, Debug)]
struct BtreeChoiceRank {
    is_unique_eq: bool,
    exact_count: Option<usize>,
    exceeds_cap: bool,
    estimated_rows: Option<f64>,
    ordered: bool,
    is_range_choice: bool,
    matched_columns: usize,
    all_equality: bool,
    index_columns_len: usize,
}

impl BtreeChoiceRank {
    fn cmp_with_name(&self, self_name: &str, other: &Self, other_name: &str) -> std::cmp::Ordering {
        other
            .is_unique_eq
            .cmp(&self.is_unique_eq)
            .then_with(|| match (self.exact_count, other.exact_count) {
                (Some(left), Some(right)) => left.cmp(&right),
                (Some(_), None) => std::cmp::Ordering::Less,
                (None, Some(_)) => std::cmp::Ordering::Greater,
                (None, None) => match (self.estimated_rows, other.estimated_rows) {
                    (Some(left), Some(right)) => left.total_cmp(&right),
                    _ => std::cmp::Ordering::Equal,
                },
            })
            .then_with(|| other.ordered.cmp(&self.ordered))
            .then_with(|| other.is_range_choice.cmp(&self.is_range_choice))
            .then_with(|| other.matched_columns.cmp(&self.matched_columns))
            .then_with(|| other.all_equality.cmp(&self.all_equality))
            .then_with(|| other.index_columns_len.cmp(&self.index_columns_len))
            .then_with(|| self_name.cmp(other_name))
    }
}

enum RankedBtreeCandidate {
    Range {
        provider: Arc<RuntimeBtreeIndex>,
        range: Range,
        ordered: bool,
        rank: BtreeChoiceRank,
    },
    InList {
        provider: Arc<RuntimeBtreeIndex>,
        column: String,
        values: Vec<Value>,
        ranges: Vec<Range>,
        rank: BtreeChoiceRank,
    },
}

impl RankedBtreeCandidate {
    fn rank(&self) -> &BtreeChoiceRank {
        match self {
            Self::Range { rank, .. } | Self::InList { rank, .. } => rank,
        }
    }

    fn rank_mut(&mut self) -> &mut BtreeChoiceRank {
        match self {
            Self::Range { rank, .. } | Self::InList { rank, .. } => rank,
        }
    }

    fn name(&self) -> &str {
        match self {
            Self::Range { provider, .. } | Self::InList { provider, .. } => provider.name.as_str(),
        }
    }

    fn provider(&self) -> &Arc<RuntimeBtreeIndex> {
        match self {
            Self::Range { provider, .. } | Self::InList { provider, .. } => provider,
        }
    }
}

fn btree_stats_column_value(value: &Value) -> Option<crate::storage::query::planner::ColumnValue> {
    use crate::storage::query::planner::ColumnValue;
    match value {
        Value::Integer(n) | Value::BigInt(n) => Some(ColumnValue::Int(*n)),
        Value::UnsignedInteger(n) => i64::try_from(*n).ok().map(ColumnValue::Int),
        Value::Float(f) if f.is_finite() => Some(ColumnValue::Float(*f)),
        Value::Text(s) => Some(ColumnValue::Text(s.to_string())),
        _ => None,
    }
}

fn estimate_eq_selectivity_from_stats(
    persisted: &crate::storage::query::planner::stats_catalog::PersistedTableStats,
    column: &str,
    value: &Value,
) -> Option<f64> {
    let col_stats = persisted
        .table
        .as_ref()
        .and_then(|table| table.columns.iter().find(|c| c.name == column));
    let mcv = persisted.mcvs.get(column);
    if let (Some(mcv), Some(cv)) = (mcv, btree_stats_column_value(value)) {
        if let Some(freq) = mcv.frequency_of(&cv) {
            return Some(freq.clamp(0.0, 1.0));
        }
        if let Some(col) = col_stats {
            if col.distinct_count > 0 {
                let residual = (1.0 - mcv.total_frequency()).max(0.0);
                let non_mcv_distinct = col.distinct_count.saturating_sub(mcv.len() as u64).max(1);
                return Some((residual / non_mcv_distinct as f64).clamp(0.0, 1.0));
            }
        }
    }
    col_stats
        .filter(|col| col.distinct_count > 0)
        .map(|col| (1.0 / col.distinct_count as f64).clamp(0.0, 1.0))
}

fn filter_eq_literal_for_column<'a>(leaves: &[&'a Filter], column: &str) -> Option<&'a Value> {
    leaves.iter().find_map(|leaf| match leaf {
        Filter::Compare {
            field: FieldRef::TableColumn {
                column: candidate, ..
            },
            op: CompareOp::Eq,
            value,
        } if candidate == column => Some(value),
        Filter::In {
            field: FieldRef::TableColumn {
                column: candidate, ..
            },
            values,
        } if candidate == column && values.len() == 1 && !values[0].is_null() => Some(&values[0]),
        _ => None,
    })
}

fn estimate_range_rows_from_stats(
    persisted: &crate::storage::query::planner::stats_catalog::PersistedTableStats,
    columns: &[String],
    range: &Range,
    leaves: &[&Filter],
) -> Option<f64> {
    let row_count = persisted.table.as_ref()?.row_count.max(1) as f64;
    let exact_cols = if range.range_column {
        range.matched_columns.saturating_sub(1)
    } else {
        range.matched_columns
    };
    let mut selectivity = 1.0f64;
    let mut used_stats = false;
    for col in columns.iter().take(exact_cols) {
        if let Some(literal) = filter_eq_literal_for_column(leaves, col) {
            if let Some(sel) = estimate_eq_selectivity_from_stats(persisted, col, literal) {
                selectivity *= sel;
                used_stats = true;
            }
        }
    }
    if range.range_column {
        if let Some(range_col) = columns.get(exact_cols) {
            let mut range_sel: Option<f64> = None;
            if let Some(hist) = persisted.histograms.get(range_col) {
                for leaf in leaves {
                    match leaf {
                        Filter::Between {
                            field: FieldRef::TableColumn { column, .. },
                            low,
                            high,
                        } if column == range_col => {
                            let lo = btree_stats_column_value(low);
                            let hi = btree_stats_column_value(high);
                            let sel = hist.range_selectivity(lo.as_ref(), hi.as_ref());
                            range_sel = Some(range_sel.map_or(sel, |cur| cur.min(sel)));
                        }
                        Filter::Compare {
                            field: FieldRef::TableColumn { column, .. },
                            op,
                            value,
                        } if column == range_col => {
                            let cv = btree_stats_column_value(value);
                            let sel = match op {
                                CompareOp::Gt | CompareOp::Ge => {
                                    hist.range_selectivity(cv.as_ref(), None)
                                }
                                CompareOp::Lt | CompareOp::Le => {
                                    hist.range_selectivity(None, cv.as_ref())
                                }
                                _ => continue,
                            };
                            range_sel = Some(range_sel.map_or(sel, |cur| cur.min(sel)));
                        }
                        _ => {}
                    }
                }
            }
            if let Some(sel) = range_sel {
                selectivity *= sel.clamp(0.0, 1.0);
                used_stats = true;
            } else if used_stats {
                selectivity *= 0.25;
            }
        }
    }
    used_stats.then_some((row_count * selectivity).max(0.0))
}

fn estimate_in_rows_from_stats(
    persisted: &crate::storage::query::planner::stats_catalog::PersistedTableStats,
    column: &str,
    values: &[Value],
) -> Option<f64> {
    let row_count = persisted.table.as_ref()?.row_count.max(1) as f64;
    let mut total_sel = 0.0f64;
    let mut any_stats = false;
    for value in values {
        if let Some(sel) = estimate_eq_selectivity_from_stats(persisted, column, value) {
            total_sel += sel;
            any_stats = true;
        }
    }
    any_stats.then_some((row_count * total_sel.min(1.0)).max(0.0))
}

fn execute_paged_btree_in_ranges(
    provider: &RuntimeBtreeIndex,
    ranges: &[Range],
    rows_max: usize,
    wide: bool,
) -> crate::RedDBResult<(Option<HashCandidates>, bool)> {
    let mut ids = Vec::new();
    let mut parts = Vec::with_capacity(ranges.len());
    for range in ranges {
        let not_selective = std::cell::Cell::new(false);
        match provider.lookup(range, false, wide, &not_selective, None)? {
            Some(candidates) => {
                ids.extend_from_slice(&candidates);
                if ids.len() > rows_max {
                    return Ok((None, true));
                }
                parts.push(candidates);
            }
            None => {
                return Ok((None, not_selective.get()));
            }
        }
    }
    ids.sort_unstable();
    ids.dedup();
    Ok((Some(HashCandidates::owned(ids, Box::new(parts))), false))
}

impl RuntimeBtreeIndex {
    fn is_unique_equality(&self, range: &Range) -> bool {
        self.unique
            && !range.range_column
            && range.matched_columns == self.projection.columns.len()
            && range.may_lack.is_empty()
    }

    fn probe_posting_count(
        &self,
        store: &crate::storage::unified::UnifiedStore,
        manager: &crate::storage::unified::SegmentManager,
        range: &Range,
        postings_max: usize,
    ) -> Option<usize> {
        if self.misses_rows(&range.may_lack) {
            return None;
        }
        let (lower, upper) = (as_slices(&range.lower), as_slices(&range.upper));
        if !admits_a_key(lower, upper) {
            return Some(0);
        }
        let published = self.postings(store, manager, false)?;
        let mut counted = 0usize;
        let mut posting = [0u8; SECONDARY_KEY_BYTES_MAX];
        let mut cursor = published.ordered_range(lower, upper).ok()?;
        while counted <= postings_max {
            match cursor.next_posting(&mut posting) {
                Ok(Some(_)) => counted += 1,
                Ok(None) => break,
                Err(_) => return None,
            }
        }
        drop(cursor);
        drop(published);
        if counted <= postings_max {
            let overlay = self.overlay.read();
            if !overlay.scan_required.is_empty() {
                return None;
            }
            for (_, ids) in overlay.postings.range::<[u8], _>((lower, upper)) {
                counted = counted.saturating_add(ids.len());
                if counted > postings_max {
                    break;
                }
            }
        }
        Some(counted.min(postings_max.saturating_add(1)))
    }

    fn probe_in_posting_count(
        &self,
        store: &crate::storage::unified::UnifiedStore,
        manager: &crate::storage::unified::SegmentManager,
        ranges: &[Range],
        postings_max: usize,
    ) -> Option<usize> {
        let mut total = 0usize;
        for range in ranges {
            let remaining = postings_max.saturating_sub(total);
            let count = self.probe_posting_count(store, manager, range, remaining)?;
            total = total.saturating_add(count);
            if total > postings_max {
                return Some(postings_max.saturating_add(1));
            }
        }
        Some(total)
    }
}

const DISTINCT_ROWS_PER_GROUP: usize = 2;

struct DistinctWalk<'a> {
    inner: Option<&'a Range>,
    inner_has_suffix: bool,
    groups_max: usize,
    found: std::cell::Cell<Option<(usize, bool)>>,
}

pub(crate) struct DistinctGroups {
    pub(crate) ids: HashCandidates,
    pub(crate) groups: usize,
    pub(crate) exhausted: bool,
}

pub(super) struct BtreeCheckpoint(Vec<(Arc<RuntimeBtreeIndex>, u64)>);

impl BtreeCheckpoint {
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
                let old_summary = provider.subtree_summary.lock().take();
                let old_overlay = provider.overlay.write().retire_through(cut, rows);
                if old_overlay.is_some() || old_summary.is_some() {
                    Some((old_overlay, old_summary))
                } else {
                    None
                }
            })
            .collect::<Vec<_>>()
    }
}

impl IndexStore {
    fn paged_btree_ranked_candidates(
        &self,
        collection: &str,
        filter: &Filter,
        order_by: &[OrderByClause],
        include_in_lists: bool,
        long_in: bool,
    ) -> Vec<RankedBtreeCandidate> {
        let providers: Vec<Arc<RuntimeBtreeIndex>> = self
            .paged_btrees
            .read()
            .values()
            .filter(|provider| provider.collection == collection)
            .cloned()
            .collect();
        if providers.is_empty() {
            return Vec::new();
        }

        let mut candidates: Vec<RankedBtreeCandidate> = Vec::new();
        for provider in &providers {
            if let Some(range) = Range::for_index(&provider.projection.columns, filter) {
                let ordered = provider.supports_order(&range, order_by);
                let rank = BtreeChoiceRank {
                    is_unique_eq: provider.is_unique_equality(&range),
                    exact_count: None,
                    exceeds_cap: false,
                    estimated_rows: None,
                    ordered,
                    is_range_choice: true,
                    matched_columns: range.matched_columns,
                    all_equality: !range.range_column,
                    index_columns_len: provider.projection.columns.len(),
                };
                candidates.push(RankedBtreeCandidate::Range {
                    provider: Arc::clone(provider),
                    range,
                    ordered,
                    rank,
                });
            }
        }

        let leaves = conjuncts(filter);
        if include_in_lists {
            if let (Some(rows), Some(ref leaves)) =
                (providers.first().and_then(|p| p.collection_rows()), &leaves)
            {
                let values_max = if long_in {
                    (rows / IN_LOOKUP_ROWS_PER_VALUE).max(IN_LOOKUP_VALUES_MIN)
                } else {
                    IN_LOOKUP_VALUES_MIN
                };
                for leaf in leaves {
                    if !matches!(leaf, Filter::In { .. } | Filter::Or(..)) {
                        continue;
                    }
                    let Some((field, values)) = equality_disjunction(leaf, values_max)
                        .filter(|(_, values)| values.len() > 1)
                    else {
                        continue;
                    };
                    let FieldRef::TableColumn {
                        column: field_col, ..
                    } = field
                    else {
                        continue;
                    };
                    for provider in providers.iter().filter(|p| {
                        p.projection.columns.first().map(String::as_str) == Some(field_col.as_str())
                    }) {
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
                        fn lower_key(r: &Range) -> &[u8] {
                            match &r.lower {
                                Bound::Included(bytes) | Bound::Excluded(bytes) => bytes.as_slice(),
                                Bound::Unbounded => &[],
                            }
                        }
                        ranges.sort_by(|a, b| lower_key(a).cmp(lower_key(b)));
                        ranges.dedup_by(|a, b| a.lower == b.lower && a.upper == b.upper);
                        if ranges.is_empty() {
                            continue;
                        }
                        let rank = BtreeChoiceRank {
                            is_unique_eq: false,
                            exact_count: None,
                            exceeds_cap: false,
                            estimated_rows: None,
                            ordered: false,
                            is_range_choice: false,
                            matched_columns: 1,
                            all_equality: true,
                            index_columns_len: provider.projection.columns.len(),
                        };
                        candidates.push(RankedBtreeCandidate::InList {
                            provider: Arc::clone(provider),
                            column: field_col.clone(),
                            values: values.clone(),
                            ranges,
                            rank,
                        });
                    }
                }
            }
        }

        if candidates.len() <= 1 {
            return candidates;
        }
        let has_unique_eq = candidates.iter().any(|c| c.rank().is_unique_eq);
        if !has_unique_eq {
            let store_and_manager = candidates
                .first()
                .and_then(|c| c.provider().runtime.upgrade())
                .and_then(|inner| {
                    let store = inner.db.snapshot().store();
                    let manager = store.get_collection(collection)?;
                    Some((store, manager))
                });
            if let Some((store, manager)) = store_and_manager {
                for candidate in &mut candidates {
                    let probed = match candidate {
                        RankedBtreeCandidate::Range {
                            provider, range, ..
                        } => provider.probe_posting_count(
                            &store,
                            &manager,
                            range,
                            SELECTIVITY_PROBE_POSTINGS_MAX,
                        ),
                        RankedBtreeCandidate::InList {
                            provider, ranges, ..
                        } => provider.probe_in_posting_count(
                            &store,
                            &manager,
                            ranges,
                            SELECTIVITY_PROBE_POSTINGS_MAX,
                        ),
                    };
                    if let Some(count) = probed {
                        if count <= SELECTIVITY_PROBE_POSTINGS_MAX {
                            candidate.rank_mut().exact_count = Some(count);
                        } else {
                            candidate.rank_mut().exceeds_cap = true;
                        }
                    }
                }
                let any_exact = candidates.iter().any(|c| c.rank().exact_count.is_some());
                let capped_count = candidates.iter().filter(|c| c.rank().exceeds_cap).count();
                if !any_exact && capped_count >= 2 {
                    let persisted = crate::storage::query::planner::stats_catalog::load_table_stats(
                        &store, collection,
                    );
                    let mut any_estimated = false;
                    if let Some(ref leaves) = leaves {
                        for candidate in &mut candidates {
                            let est = match candidate {
                                RankedBtreeCandidate::Range {
                                    provider, range, ..
                                } => estimate_range_rows_from_stats(
                                    &persisted,
                                    &provider.projection.columns,
                                    range,
                                    leaves,
                                ),
                                RankedBtreeCandidate::InList { column, values, .. } => {
                                    estimate_in_rows_from_stats(&persisted, column, values)
                                }
                            };
                            if est.is_some() {
                                any_estimated = true;
                                candidate.rank_mut().estimated_rows = est;
                            }
                        }
                    }
                    if !any_estimated {
                        for candidate in &mut candidates {
                            if !candidate.rank().exceeds_cap {
                                continue;
                            }
                            let probed = match candidate {
                                RankedBtreeCandidate::Range {
                                    provider, range, ..
                                } => provider.probe_posting_count(
                                    &store,
                                    &manager,
                                    range,
                                    SELECTIVITY_PROBE_POSTINGS_ADAPTIVE_MAX,
                                ),
                                RankedBtreeCandidate::InList {
                                    provider, ranges, ..
                                } => provider.probe_in_posting_count(
                                    &store,
                                    &manager,
                                    ranges,
                                    SELECTIVITY_PROBE_POSTINGS_ADAPTIVE_MAX,
                                ),
                            };
                            if let Some(count) = probed {
                                if count <= SELECTIVITY_PROBE_POSTINGS_ADAPTIVE_MAX {
                                    candidate.rank_mut().exact_count = Some(count);
                                    candidate.rank_mut().exceeds_cap = false;
                                }
                            }
                        }
                    }
                }
            }
        }

        candidates.sort_by(|left, right| {
            left.rank()
                .cmp_with_name(left.name(), right.rank(), right.name())
        });
        candidates
    }

    pub(crate) fn probe_paged_btree_eq_count(
        &self,
        collection: &str,
        column: &str,
        value: &Value,
        postings_max: usize,
    ) -> Option<(usize, bool)> {
        if !self.has_paged_btrees.load(Ordering::Acquire) {
            return None;
        }
        let provider = self
            .paged_btrees
            .read()
            .values()
            .find(|p| {
                p.collection == collection
                    && p.projection.columns.first().map(String::as_str) == Some(column)
            })
            .cloned()?;
        let equal = Filter::Compare {
            field: FieldRef::column("", column),
            op: CompareOp::Eq,
            value: value.clone(),
        };
        let range = Range::for_index(&provider.projection.columns, &equal)?;
        let inner = provider.runtime.upgrade()?;
        let store = inner.db.snapshot().store();
        let manager = store.get_collection(collection)?;
        let count = provider.probe_posting_count(&store, &manager, &range, postings_max)?;
        Some((count.min(postings_max), count > postings_max))
    }

    pub(crate) fn best_paged_btree_probe_count(
        &self,
        collection: &str,
        filter: &Filter,
        postings_max: usize,
    ) -> Option<(usize, bool)> {
        if !self.has_paged_btrees.load(Ordering::Acquire) {
            return None;
        }
        let candidates = self.paged_btree_ranked_candidates(collection, filter, &[], true, false);
        let best = candidates.first()?;
        if best.rank().is_unique_eq {
            return Some((1, false));
        }
        if let Some(exact) = best.rank().exact_count {
            return Some((exact.min(postings_max), exact > postings_max));
        }
        let inner = best.provider().runtime.upgrade()?;
        let store = inner.db.snapshot().store();
        let manager = store.get_collection(collection)?;
        let count = match best {
            RankedBtreeCandidate::Range {
                provider, range, ..
            } => provider.probe_posting_count(&store, &manager, range, postings_max)?,
            RankedBtreeCandidate::InList {
                provider, ranges, ..
            } => provider.probe_in_posting_count(&store, &manager, ranges, postings_max)?,
        };
        Some((count.min(postings_max), count > postings_max))
    }

    fn paged_btree_choices(
        &self,
        collection: &str,
        filter: &Filter,
    ) -> Vec<(Arc<RuntimeBtreeIndex>, Range)> {
        self.paged_btree_ranked_candidates(collection, filter, &[], false, false)
            .into_iter()
            .filter_map(|candidate| match candidate {
                RankedBtreeCandidate::Range {
                    provider, range, ..
                } => Some((provider, range)),
                RankedBtreeCandidate::InList { .. } => None,
            })
            .collect()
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

    pub(crate) fn paged_btree_overlay_insert(
        &self,
        collection: &str,
        entity_id: EntityId,
        fields: &[(String, Value)],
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
            provider.overlay_insert(entity_id, fields)?;
        }
        Ok(())
    }

    pub(crate) fn paged_btree_overlay_insert_columnar_batch(
        &self,
        collection: &str,
        ids: &[EntityId],
        schema: &[String],
        rows: &[Vec<Value>],
    ) -> Result<(), String> {
        if !self.has_paged_btrees.load(Ordering::Acquire) || ids.is_empty() || rows.is_empty() {
            return Ok(());
        }
        let providers: Vec<_> = self
            .paged_btrees
            .read()
            .values()
            .filter(|provider| provider.collection == collection)
            .cloned()
            .collect();
        if providers.is_empty() {
            return Ok(());
        }
        let mut materialized: Option<Vec<(EntityId, Vec<(String, Value)>)>> = None;
        for provider in providers {
            if !provider.overlay_insert_columnar_batch(ids, schema, rows)? {
                let fallback = materialized.get_or_insert_with(|| {
                    ids.iter()
                        .zip(rows.iter())
                        .map(|(&id, vals)| {
                            (
                                id,
                                schema.iter().cloned().zip(vals.iter().cloned()).collect(),
                            )
                        })
                        .collect()
                });
                for (entity_id, fields) in fallback.iter() {
                    provider.overlay_insert(*entity_id, fields)?;
                }
            }
        }
        Ok(())
    }

    pub(crate) fn paged_btree_overlay_delete(
        &self,
        collection: &str,
        entity_id: EntityId,
        fields: &[(String, Value)],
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
            provider.overlay_delete(entity_id, fields)?;
        }
        Ok(())
    }

    pub(crate) fn paged_btree_forget_rows(&self, collection: &str, rows: &[EntityId]) {
        if !self.has_paged_btrees.load(Ordering::Acquire) {
            return;
        }
        for provider in self.paged_btrees.read().values() {
            if provider.collection == collection {
                let mut overlay = provider.overlay.write();
                for row in rows {
                    overlay.remove(*row);
                }
            }
        }
    }

    pub(crate) fn paged_btree_overlay_update(
        &self,
        collection: &str,
        entity_id: EntityId,
        old_fields: &[(String, Value)],
        new_fields: &[(String, Value)],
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
            provider.overlay_update(entity_id, old_fields, new_fields)?;
        }
        Ok(())
    }

    pub(crate) fn has_paged_btree_for_columns(&self, collection: &str, columns: &[String]) -> bool {
        if !self.has_paged_btrees.load(Ordering::Acquire) {
            return false;
        }
        self.paged_btrees.read().values().any(|provider| {
            provider.collection == collection && provider.projection.columns == columns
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
        let candidates = self.paged_btree_ranked_candidates(collection, filter, &[], true, true);
        let rows_max = candidates
            .first()
            .and_then(|c| c.provider().collection_rows())
            .map(|rows| candidates_max(rows, false));
        for candidate in candidates {
            match candidate {
                RankedBtreeCandidate::Range {
                    provider, range, ..
                } => {
                    let not_selective = std::cell::Cell::new(false);
                    match provider.lookup(&range, false, false, &not_selective, None)? {
                        Some(ids) => return Ok(Some(ids)),
                        None if not_selective.get() => {}
                        None => break,
                    }
                }
                RankedBtreeCandidate::InList {
                    provider, ranges, ..
                } => {
                    let Some(limit) = rows_max else {
                        continue;
                    };
                    let (found, not_selective) =
                        execute_paged_btree_in_ranges(&provider, &ranges, limit, false)?;
                    if let Some(ids) = found {
                        return Ok(Some(ids));
                    }
                    if !not_selective {
                        break;
                    }
                }
            }
        }
        self.paged_btree_skip_scan(collection, filter)
    }

    fn paged_btree_skip_scan_choices(
        &self,
        collection: &str,
        filter: &Filter,
    ) -> Vec<(Arc<RuntimeBtreeIndex>, SkipRange)> {
        let providers: Vec<Arc<RuntimeBtreeIndex>> = self
            .paged_btrees
            .read()
            .values()
            .filter(|provider| provider.collection == collection)
            .cloned()
            .collect();
        let single_col_btrees: std::collections::HashSet<&str> = providers
            .iter()
            .filter(|p| p.projection.columns.len() == 1)
            .map(|p| p.projection.columns[0].as_str())
            .collect();

        let mut choices: Vec<(Arc<RuntimeBtreeIndex>, SkipRange)> = providers
            .iter()
            .filter_map(|provider| {
                let skip = SkipRange::for_index(&provider.projection.columns, filter)?;
                let seek_col_name = &provider.projection.columns[skip.seek_col];
                let is_eq_seek = skip.seek_ranges.iter().all(|r| !r.range_column);
                if is_eq_seek
                    && self
                        .find_hash_index_for_column(collection, seek_col_name)
                        .is_some()
                {
                    return None;
                }
                if skip.prefix_families.is_empty()
                    && single_col_btrees.contains(seek_col_name.as_str())
                {
                    return None;
                }
                Some((Arc::clone(provider), skip))
            })
            .collect();

        choices.sort_by(|(left, ls), (right, rs)| {
            ls.skipped_columns
                .len()
                .cmp(&rs.skipped_columns.len())
                .then_with(|| rs.prefix_families.len().cmp(&ls.prefix_families.len()))
                .then_with(|| {
                    ls.seek_ranges[0]
                        .range_column
                        .cmp(&rs.seek_ranges[0].range_column)
                })
                .then_with(|| left.name.cmp(&right.name))
        });
        choices
    }

    fn paged_btree_skip_scan(
        &self,
        collection: &str,
        filter: &Filter,
    ) -> crate::RedDBResult<Option<HashCandidates>> {
        if self.paged_btrees.read().is_empty() {
            return Ok(None);
        }
        for (provider, skip) in self.paged_btree_skip_scan_choices(collection, filter) {
            if let Some(candidates) = provider.skip_scan_lookup(&skip)? {
                return Ok(Some(candidates));
            }
        }
        Ok(None)
    }

    pub(crate) fn paged_btree_skip_scan_hint(
        &self,
        collection: &str,
        filter: &Filter,
    ) -> Option<Result<(String, Vec<String>, String), ()>> {
        if self.paged_btrees.read().is_empty() {
            return None;
        }
        let choices = self.paged_btree_skip_scan_choices(collection, filter);
        if choices.is_empty() {
            return None;
        }
        for (provider, skip) in choices {
            if provider.skip_scan_is_viable(&skip) {
                let seek_col = provider.projection.columns[skip.seek_col].clone();
                return Some(Ok((provider.name.clone(), skip.skipped_columns, seek_col)));
            }
        }
        Some(Err(()))
    }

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
        let Some(ids) = provider.lookup(&range, true, false, &not_selective, Some(&walk))? else {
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
        self.paged_btree_lookup_with_rows(collection, filter, order_by, None)
    }

    pub(crate) fn paged_btree_wide_lookup(
        &self,
        collection: &str,
        filter: &Filter,
    ) -> crate::RedDBResult<Option<HashCandidates>> {
        if self.paged_btrees.read().is_empty() {
            return Ok(None);
        }
        let candidates = self.paged_btree_ranked_candidates(collection, filter, &[], true, true);
        let rows_max = candidates
            .first()
            .and_then(|c| c.provider().collection_rows())
            .map(|rows| candidates_max(rows, true));
        for candidate in candidates {
            match candidate {
                RankedBtreeCandidate::Range {
                    provider, range, ..
                } => {
                    let not_selective = std::cell::Cell::new(false);
                    match provider.lookup(&range, false, true, &not_selective, None)? {
                        Some(ids) => return Ok(Some(ids)),
                        None if not_selective.get() => {}
                        None => break,
                    }
                }
                RankedBtreeCandidate::InList {
                    provider, ranges, ..
                } => {
                    let Some(limit) = rows_max else {
                        continue;
                    };
                    let (found, not_selective) =
                        execute_paged_btree_in_ranges(&provider, &ranges, limit, true)?;
                    if let Some(ids) = found {
                        return Ok(Some(ids));
                    }
                    if !not_selective {
                        break;
                    }
                }
            }
        }
        Ok(None)
    }

    pub(super) fn paged_btree_lookup_with_rows(
        &self,
        collection: &str,
        filter: &Filter,
        order_by: &[OrderByClause],
        mut reuse: Option<&mut Option<ValidatedRangeRows>>,
    ) -> crate::RedDBResult<(Option<HashCandidates>, bool)> {
        if let Some(slot) = reuse.as_deref_mut() {
            *slot = None;
        }
        if self.paged_btrees.read().is_empty() {
            return Ok((None, false));
        }
        let candidates =
            self.paged_btree_ranked_candidates(collection, filter, order_by, true, false);
        let rows_max = candidates
            .first()
            .and_then(|c| c.provider().collection_rows())
            .map(|rows| candidates_max(rows, false));
        for candidate in candidates {
            match candidate {
                RankedBtreeCandidate::Range {
                    provider,
                    range,
                    ordered,
                    ..
                } => {
                    let not_selective = std::cell::Cell::new(false);
                    match provider.lookup_with_rows(
                        &range,
                        ordered,
                        false,
                        &not_selective,
                        None,
                        reuse.as_deref_mut(),
                        None,
                    )? {
                        Some(ids) => return Ok((Some(ids), ordered)),
                        None if not_selective.get() => {}
                        None => break,
                    }
                }
                RankedBtreeCandidate::InList {
                    provider, ranges, ..
                } => {
                    let Some(limit) = rows_max else {
                        continue;
                    };
                    let (found, not_selective) =
                        execute_paged_btree_in_ranges(&provider, &ranges, limit, false)?;
                    if let Some(ids) = found {
                        return Ok((Some(ids), false));
                    }
                    if !not_selective {
                        break;
                    }
                }
            }
        }
        Ok((self.paged_btree_skip_scan(collection, filter)?, false))
    }
}

pub(crate) const COVERING_BTREE_MAX_AGG_SLOTS: usize = 4;

pub(crate) struct CoveringBtreeGroupAgg {
    pub(crate) key: Value,
    pub(crate) rows: u64,
    pub(crate) sums: [Value; COVERING_BTREE_MAX_AGG_SLOTS],
    pub(crate) avgs: [Value; COVERING_BTREE_MAX_AGG_SLOTS],
}

pub(crate) struct CoveringBtreeAggRequest<'a> {
    pub(crate) table: &'a str,
    pub(crate) group_col: &'a str,
    pub(crate) agg_cols: &'a [&'a str],
    pub(crate) ascending: bool,
    pub(crate) nulls_first: bool,
    pub(crate) offset: Option<u64>,
    pub(crate) limit: Option<u64>,
    pub(crate) max_groups: usize,
    pub(crate) elastic_enabled: bool,
    pub(crate) budget_active: bool,
}

#[derive(Clone, Copy, Default)]
struct CoveringNumericSlot {
    count: u64,
    sum_i128: i128,
    sum_f64: f64,
    has_float: bool,
}

impl CoveringNumericSlot {
    #[inline]
    fn add_int(&mut self, value: i64) {
        self.count += 1;
        if self.has_float {
            self.sum_f64 += value as f64;
        } else if let Some(next) = self.sum_i128.checked_add(i128::from(value)) {
            self.sum_i128 = next;
        } else {
            self.sum_f64 = self.sum_i128 as f64 + value as f64;
            self.has_float = true;
        }
    }

    #[inline]
    fn add_uint(&mut self, value: u64) {
        self.count += 1;
        if self.has_float {
            self.sum_f64 += value as f64;
        } else if let Some(next) = self.sum_i128.checked_add(i128::from(value)) {
            self.sum_i128 = next;
        } else {
            self.sum_f64 = self.sum_i128 as f64 + value as f64;
            self.has_float = true;
        }
    }

    #[inline]
    fn add_float(&mut self, value: f64) {
        if !self.has_float {
            self.sum_f64 = self.sum_i128 as f64;
            self.has_float = true;
        }
        self.count += 1;
        self.sum_f64 += value;
    }

    fn sum_value(&self) -> Value {
        if self.count == 0 {
            Value::Null
        } else if self.has_float {
            Value::Float(self.sum_f64)
        } else if let Ok(n) = i64::try_from(self.sum_i128) {
            Value::Integer(n)
        } else {
            Value::Float(self.sum_i128 as f64)
        }
    }

    fn avg_value(&self) -> Value {
        if self.count == 0 {
            Value::Null
        } else if self.has_float {
            Value::Float(self.sum_f64 / self.count as f64)
        } else {
            Value::Float(self.sum_i128 as f64 / self.count as f64)
        }
    }
}

#[derive(Clone, Copy)]
enum DecodedOrderedNumeric {
    Null,
    Int(i64),
    UInt(u64),
    Float(f64),
}

fn decode_ordered_group_key(raw: &[u8]) -> Option<Value> {
    let tag = *raw.first()?;
    match tag {
        0 => (raw.len() == 1).then_some(Value::Null),
        1 => (raw.len() == 2).then_some(Value::Boolean(raw[1] != 0)),
        2 => {
            let bytes: [u8; 8] = raw.get(1..9)?.try_into().ok()?;
            (raw.len() == 9).then_some(Value::Integer(
                (u64::from_be_bytes(bytes) ^ (1u64 << 63)) as i64,
            ))
        }
        3 => {
            let bytes: [u8; 8] = raw.get(1..9)?.try_into().ok()?;
            (raw.len() == 9).then_some(Value::BigInt(
                (u64::from_be_bytes(bytes) ^ (1u64 << 63)) as i64,
            ))
        }
        4 => {
            let bytes: [u8; 8] = raw.get(1..9)?.try_into().ok()?;
            (raw.len() == 9).then_some(Value::UnsignedInteger(u64::from_be_bytes(bytes)))
        }
        6 => {
            let mut at = 1usize;
            let mut buf = Vec::with_capacity(raw.len().saturating_sub(3));
            loop {
                let b = *raw.get(at)?;
                at += 1;
                if b == 0 {
                    match *raw.get(at)? {
                        0 => {
                            at += 1;
                            break;
                        }
                        255 => {
                            at += 1;
                            buf.push(0);
                        }
                        _ => return None,
                    }
                } else {
                    buf.push(b);
                }
            }
            if at != raw.len() {
                return None;
            }
            let text = String::from_utf8(buf).ok()?;
            Some(Value::text(text))
        }
        _ => None,
    }
}

fn decode_ordered_numeric_at(key: &[u8], at: &mut usize) -> Option<DecodedOrderedNumeric> {
    let tag = *key.get(*at)?;
    *at += 1;
    match tag {
        0 => Some(DecodedOrderedNumeric::Null),
        2 | 3 => {
            let bytes: [u8; 8] = key.get(*at..*at + 8)?.try_into().ok()?;
            *at += 8;
            let val = (u64::from_be_bytes(bytes) ^ (1u64 << 63)) as i64;
            Some(DecodedOrderedNumeric::Int(val))
        }
        4 => {
            let bytes: [u8; 8] = key.get(*at..*at + 8)?.try_into().ok()?;
            *at += 8;
            Some(DecodedOrderedNumeric::UInt(u64::from_be_bytes(bytes)))
        }
        5 => {
            let bytes: [u8; 8] = key.get(*at..*at + 8)?.try_into().ok()?;
            *at += 8;
            let ordered = u64::from_be_bytes(bytes);
            let bits = if ordered & (1u64 << 63) != 0 {
                ordered ^ (1u64 << 63)
            } else {
                !ordered
            };
            let f = f64::from_bits(bits);
            f.is_finite().then_some(DecodedOrderedNumeric::Float(f))
        }
        _ => None,
    }
}

fn accumulate_covering_agg_slots(
    key: &[u8],
    group_len: usize,
    agg_col_positions: &[usize],
    max_col_pos: usize,
    slots: &mut [CoveringNumericSlot; COVERING_BTREE_MAX_AGG_SLOTS],
) -> Option<()> {
    if agg_col_positions.is_empty() {
        return Some(());
    }
    let mut decoded_col0: Option<DecodedOrderedNumeric> = None;
    for (slot_idx, &pos) in agg_col_positions.iter().enumerate() {
        if pos == 0 {
            let val = match decoded_col0 {
                Some(v) => v,
                None => {
                    let mut c0 = 0usize;
                    let v = decode_ordered_numeric_at(key, &mut c0)?;
                    decoded_col0 = Some(v);
                    v
                }
            };
            match val {
                DecodedOrderedNumeric::Null => {}
                DecodedOrderedNumeric::Int(v) => slots[slot_idx].add_int(v),
                DecodedOrderedNumeric::UInt(v) => slots[slot_idx].add_uint(v),
                DecodedOrderedNumeric::Float(v) => slots[slot_idx].add_float(v),
            }
        }
    }
    if max_col_pos == 0 {
        return Some(());
    }
    let mut at = group_len;
    for col_pos in 1..=max_col_pos {
        let needed = agg_col_positions.contains(&col_pos);
        if needed {
            let val = decode_ordered_numeric_at(key, &mut at)?;
            for (slot_idx, &pos) in agg_col_positions.iter().enumerate() {
                if pos == col_pos {
                    match val {
                        DecodedOrderedNumeric::Null => {}
                        DecodedOrderedNumeric::Int(v) => slots[slot_idx].add_int(v),
                        DecodedOrderedNumeric::UInt(v) => slots[slot_idx].add_uint(v),
                        DecodedOrderedNumeric::Float(v) => slots[slot_idx].add_float(v),
                    }
                }
            }
        } else {
            let step = encoded_prefix_len(key.get(at..)?, 1)?;
            at = at.checked_add(step)?;
        }
    }
    Some(())
}

fn finish_covering_group(
    key: Value,
    rows: u64,
    slots: &[CoveringNumericSlot; COVERING_BTREE_MAX_AGG_SLOTS],
    agg_slot_count: usize,
) -> CoveringBtreeGroupAgg {
    let mut sums = [Value::Null, Value::Null, Value::Null, Value::Null];
    let mut avgs = [Value::Null, Value::Null, Value::Null, Value::Null];
    for i in 0..agg_slot_count {
        sums[i] = slots[i].sum_value();
        avgs[i] = slots[i].avg_value();
    }
    CoveringBtreeGroupAgg {
        key,
        rows,
        sums,
        avgs,
    }
}

impl RuntimeBtreeIndex {
    #[allow(clippy::too_many_arguments)]
    fn ensure_base_certified_complete(
        &self,
        index: &crate::storage::unified::store::secondary_index::SecondaryIndexRead,
        backing_source: &dyn reddb_engine::storage::collection_read::CollectionRead,
        format_version: u32,
        read_limit: usize,
        snapshot_manager: &crate::storage::transaction::snapshot::SnapshotManager,
        data_root: u32,
        expected_base_rows: u64,
        cancel: &crate::runtime::query_budget::QueryCancellationHandle,
    ) -> crate::RedDBResult<bool> {
        let index_root = index.root_page_id();
        if let Some((cached_idx, cached_data, complete)) = *self.certified_complete_root.read() {
            if cached_idx == index_root && cached_data == data_root {
                return Ok(complete);
            }
        }
        if expected_base_rows > COVERING_CERTIFY_MAX_BASE_ROWS {
            return Ok(false);
        }
        let mut postings = 0u64;
        let mut has_scan_required = false;
        let mut cancelled_err: Option<crate::RedDBError> = None;
        let scan = index.try_for_each(|key, _| {
            if cancel.is_active() && (postings & 1023) == 0 {
                if let Err(err) = cancel.check() {
                    cancelled_err = Some(err);
                    return Err(StoreError::Serialization("cancelled".into()));
                }
            }
            if key.first() == Some(&SCAN_REQUIRED) {
                has_scan_required = true;
            }
            postings += 1;
            Ok(())
        });
        if let Some(err) = cancelled_err {
            return Err(err);
        }
        scan.map_err(crate::RedDBError::from)?;
        let complete = if has_scan_required {
            false
        } else if postings == expected_base_rows {
            true
        } else if postings < expected_base_rows {
            let mut cursor = backing_source.cursor().map_err(crate::RedDBError::from)?;
            let mut live_rows = 0u64;
            let mut seen = 0u64;
            let mut all_tombstones_committed = true;
            while let Some(record) = cursor
                .next_record(read_limit)
                .map_err(crate::RedDBError::from)?
            {
                if cancel.is_active() && (seen & 1023) == 0 {
                    cancel.check()?;
                }
                seen += 1;
                let (entity, _) = record
                    .decode_with_budget(format_version, read_limit)
                    .map_err(crate::RedDBError::from)?;
                if (entity.xmin != 0
                    && (snapshot_manager.is_aborted(entity.xmin)
                        || snapshot_manager.is_active(entity.xmin)))
                    || (entity.xmax != 0
                        && (snapshot_manager.is_aborted(entity.xmax)
                            || snapshot_manager.is_active(entity.xmax)))
                {
                    all_tombstones_committed = false;
                    break;
                }
                if entity.xmax == 0 {
                    live_rows += 1;
                }
            }
            all_tombstones_committed && postings == live_rows
        } else {
            false
        };
        *self.certified_complete_root.write() = Some((index_root, data_root, complete));
        Ok(complete)
    }
}

pub(super) enum CoveringCount {
    Candidates,
    Sparse(HashCandidates),
    Scan,
    Count(u64),
}

pub(super) const COUNT_CANDIDATE_SELECTIVITY: usize = 32;

#[derive(Clone, Copy)]
struct CountVisibility {
    live: u64,
    min_xid: u64,
    max_xid: u64,
}

impl CountVisibility {
    fn accepts_row(entity: &mut UnifiedEntity, schema: &Option<Arc<Vec<String>>>) -> bool {
        let EntityData::Row(row) = &mut entity.data else {
            return false;
        };
        if row.named.is_none() && row.schema.is_none() {
            row.schema = schema.clone();
            if row.schema.is_none() {
                return false;
            }
        }
        !matches!(row.get_field("body"), Some(Value::Json(_)))
            && !reddb_engine::storage::visibility::entity_moderation_hidden(entity)
    }

    fn certify(
        runtime: &RedDBRuntime,
        manager: &crate::storage::unified::SegmentManager,
        source: &dyn reddb_engine::storage::collection_read::CollectionRead,
        total: u64,
        limit: usize,
    ) -> crate::RedDBResult<Option<Self>> {
        use crate::runtime::query_budget::charge;
        let Some(_workspace) = runtime.try_reserve_query_buffer(limit + 64 * 1024) else {
            return Ok(None);
        };
        let mut base = Self {
            live: 0,
            min_xid: u64::MAX,
            max_xid: 0,
        };
        let format = runtime.db().store().format_version();
        let mut seen = 0u64;
        let schema = manager.column_schema();
        let mut cursor = source.cursor()?;
        loop {
            let record = match cursor.next_record(limit) {
                Ok(Some(record)) => record,
                Ok(None) => break,
                Err(StoreError::ReadLimitExceeded { .. }) => return Ok(None),
                Err(error) => return Err(error.into()),
            };
            let mut entity = match record.decode_with_budget(format, limit) {
                Ok((entity, _)) => entity,
                Err(StoreError::ReadLimitExceeded { .. }) => return Ok(None),
                Err(error) => return Err(error.into()),
            };
            if !Self::accepts_row(&mut entity, &schema) {
                return Ok(None);
            }
            for xid in [entity.xmin, entity.xmax] {
                if xid != 0 {
                    base.min_xid = base.min_xid.min(xid);
                    base.max_xid = base.max_xid.max(xid);
                }
            }
            base.live += u64::from(entity.xmax == 0);
            seen += 1;
            if (seen & 255) == 0 {
                charge(256)?;
            }
        }
        charge(seen % 256)?;
        Ok((seen == total).then_some(base))
    }
}

#[derive(Clone)]
struct EqualityProof {
    generation: u64,
    index_root: u32,
    family: u8,
    manager: Weak<crate::storage::unified::SegmentManager>,
    revision: u64,
    schema_epoch: u64,
    postings: u64,
    visibility: Option<CountVisibility>,
}

impl IndexStore {
    pub(super) fn covering_btree_eq_count(
        &self,
        runtime: &RedDBRuntime,
        manager: &crate::storage::unified::SegmentManager,
        table: &str,
        column: &str,
        value: &Value,
        snapshot: &crate::runtime::impl_core::SnapshotContext,
    ) -> crate::RedDBResult<CoveringCount> {
        use crate::runtime::query_budget::charge;
        if covering_btree_agg_disabled()
            || !self.has_paged_btrees.load(Ordering::Acquire)
            || !manager.has_backing()
            || manager.count() as u64 > COVERING_CERTIFY_MAX_BASE_ROWS
            || runtime.inner.transaction_state.has_active_transactions()
        {
            return Ok(CoveringCount::Candidates);
        }
        let Some(key) = encode_bound(value) else {
            return Ok(CoveringCount::Candidates);
        };
        let Some(provider) = self
            .paged_btrees
            .read()
            .values()
            .find(|provider| {
                provider.collection == table
                    && matches!(provider.projection.columns.as_slice(), [name] if name == column)
                    && !provider
                        .projection
                        .uuid_columns
                        .iter()
                        .any(|name| name == column)
            })
            .cloned()
        else {
            return Ok(CoveringCount::Candidates);
        };
        let store = runtime.db().store();
        let Some(fence) = store.lock_for_saved_answer(manager.count()) else {
            return Ok(CoveringCount::Scan);
        };
        let generation = provider.generation.load(Ordering::Acquire);
        let revision = manager.backing_revision();
        let schema_epoch = manager.column_schema_epoch();
        let dirty = || {
            let overlay = provider.overlay.read();
            !overlay.touched.is_empty()
                || !overlay.postings.is_empty()
                || !overlay.scan_required.is_empty()
        };
        if dirty() {
            return Ok(CoveringCount::Candidates);
        }
        let Some(current) = store
            .get_collection(table)
            .filter(|m| std::ptr::eq(manager, m.as_ref()))
        else {
            return Ok(CoveringCount::Scan);
        };
        let Some(_pin) = manager.clean_backing_cut() else {
            return Ok(CoveringCount::Scan);
        };
        let Some(source) = manager.backing_source() else {
            return Ok(CoveringCount::Scan);
        };
        let Some(index) =
            store.secondary_index_unfenced(table, &provider.name, &provider.published_identity())
        else {
            return Ok(CoveringCount::Scan);
        };
        let total = manager.count() as u64;
        let available = manager.backing_read_bytes_max().unwrap_or(0);
        drop(fence);
        if !index.covers_source(source.as_ref()) || total > COVERING_CERTIFY_MAX_BASE_ROWS {
            return Ok(CoveringCount::Scan);
        }
        charge(0)?;
        let index_root = index.root_page_id();
        let same_base = |p: &EqualityProof| {
            p.revision == revision
                && p.schema_epoch == schema_epoch
                && std::ptr::eq(p.manager.as_ptr(), manager)
        };
        let cached = provider.equality_proof.read().clone();
        let mut rows = 0u64;
        let mut scratch = [0; SECONDARY_KEY_BYTES_MAX];
        let mut proof = if let Some(proof) = cached.filter(|proof| {
            same_base(proof)
                && proof.generation == generation
                && proof.index_root == index_root
                && proof.family == key[0]
        }) {
            let mut cursor = index.ordered_range(Included(&key), Included(&key))?;
            while cursor.next_posting(&mut scratch)?.is_some() {
                rows += 1;
                if (rows & 255) == 0 {
                    charge(256)?;
                }
            }
            charge(rows % 256)?;
            proof
        } else {
            let mut postings = 0u64;
            let mut all = index.ordered_range(Unbounded, Unbounded)?;
            while let Some((len, _)) = all.next_posting(&mut scratch)? {
                if len == 0 || (scratch[0] != 0 && scratch[0] != key[0]) {
                    return Ok(CoveringCount::Scan);
                }
                rows += u64::from(scratch[..len] == key[..]);
                postings += 1;
                if (postings & 255) == 0 {
                    charge(256)?;
                }
            }
            charge(postings % 256)?;
            EqualityProof {
                generation,
                index_root,
                family: key[0],
                manager: Arc::downgrade(&current),
                revision,
                schema_epoch,
                postings,
                visibility: None,
            }
        };
        let still_current = || {
            provider.generation.load(Ordering::Acquire) == generation
                && manager.backing_revision() == revision
                && manager.column_schema_epoch() == schema_epoch
                && !dirty()
                && !runtime.inner.transaction_state.has_active_transactions()
        };
        let base = if let Some(base) = proof.visibility {
            base
        } else {
            let shared = self
                .paged_btrees
                .read()
                .values()
                .filter(|p| p.collection == table)
                .find_map(|p| {
                    let entry = p.equality_proof.read();
                    entry
                        .as_ref()
                        .filter(|p| same_base(p))
                        .and_then(|p| p.visibility)
                });
            let base = if let Some(base) = shared {
                base
            } else if proof.postings == total && rows < total / COUNT_CANDIDATE_SELECTIVITY as u64 {
                if manager.has_observed_row_field("body")
                    || runtime.db().collection_contract(table).is_none_or(|c| {
                        c.schema_mode == crate::catalog::SchemaMode::Dynamic
                            || c.declared_columns.iter().any(|col| col.name == "body")
                    })
                    || !matches!(
                        store.try_get_storage_metadata(&format!("table_custom_fields.{table}")),
                        Ok(None)
                    )
                {
                    return Ok(CoveringCount::Scan);
                }
                let expected = rows as usize;
                let Some(reservation) =
                    runtime.try_reserve_query_buffer(expected * std::mem::size_of::<EntityId>())
                else {
                    return Ok(CoveringCount::Scan);
                };
                let mut ids = Vec::with_capacity(expected);
                let mut cursor = index.ordered_range(Included(&key), Included(&key))?;
                while let Some((_, id)) = cursor.next_posting(&mut scratch)? {
                    if ids.len() >= expected {
                        return Ok(CoveringCount::Scan);
                    }
                    ids.push(id);
                    if (ids.len() & 255) == 0 {
                        charge(256)?;
                    }
                }
                charge(rows % 256)?;
                if ids.len() != expected || !still_current() {
                    return Ok(CoveringCount::Scan);
                }
                *provider.equality_proof.write() = Some(proof);
                return Ok(CoveringCount::Sparse(HashCandidates::owned(
                    ids,
                    Box::new(reservation),
                )));
            } else if let Some(base) = CountVisibility::certify(
                runtime,
                manager,
                source.as_ref(),
                total,
                available.min(1024 * 1024),
            )? {
                base
            } else {
                return Ok(CoveringCount::Scan);
            };
            if base.live != proof.postings {
                record_covering_btree_skip(CoveringBtreeSkipReason::IncompleteCoverage);
                return Ok(CoveringCount::Scan);
            }
            proof.visibility = Some(base);
            *provider.equality_proof.write() = Some(proof);
            base
        };
        if base.max_xid != 0
            && !snapshot.manager.snapshot_covers_count(
                &snapshot.snapshot,
                base.min_xid,
                base.max_xid,
            )
        {
            return Ok(CoveringCount::Scan);
        }
        if !still_current() {
            return Ok(CoveringCount::Scan);
        }
        record_covering_btree_hit(rows);
        Ok(CoveringCount::Count(rows))
    }
}

impl IndexStore {
    pub(crate) fn try_covering_btree_ordered_agg(
        &self,
        runtime: &RedDBRuntime,
        manager: &crate::storage::unified::SegmentManager,
        req: &CoveringBtreeAggRequest<'_>,
        cancel: &crate::runtime::query_budget::QueryCancellationHandle,
    ) -> crate::RedDBResult<Option<Vec<CoveringBtreeGroupAgg>>> {
        if covering_btree_agg_disabled() {
            record_covering_btree_skip(CoveringBtreeSkipReason::Disabled);
            return Ok(None);
        }
        if req.agg_cols.len() > COVERING_BTREE_MAX_AGG_SLOTS {
            record_covering_btree_skip(CoveringBtreeSkipReason::TypeOrOrder);
            return Ok(None);
        }
        if !self.has_paged_btrees.load(Ordering::Acquire) {
            record_covering_btree_skip(CoveringBtreeSkipReason::NoIndex);
            return Ok(None);
        }
        let chosen: Option<(Arc<RuntimeBtreeIndex>, Vec<usize>)> = {
            let guard = self.paged_btrees.read();
            let mut candidates: Vec<(Arc<RuntimeBtreeIndex>, Vec<usize>)> = guard
                .values()
                .filter(|provider| provider.collection == req.table)
                .filter_map(|provider| {
                    let cols = &provider.projection.columns;
                    if cols.first().map(String::as_str) != Some(req.group_col) {
                        return None;
                    }
                    if provider
                        .projection
                        .uuid_columns
                        .iter()
                        .any(|u| u == req.group_col)
                    {
                        return None;
                    }
                    let mut positions = Vec::with_capacity(req.agg_cols.len());
                    for &agg_col in req.agg_cols {
                        if provider
                            .projection
                            .uuid_columns
                            .iter()
                            .any(|u| u == agg_col)
                        {
                            return None;
                        }
                        let pos = cols.iter().position(|c| c == agg_col)?;
                        positions.push(pos);
                    }
                    Some((Arc::clone(provider), positions))
                })
                .collect();
            candidates.sort_by(|(l, _), (r, _)| {
                l.projection
                    .columns
                    .len()
                    .cmp(&r.projection.columns.len())
                    .then_with(|| l.name.cmp(&r.name))
            });
            candidates.into_iter().next()
        };
        let Some((provider, agg_col_positions)) = chosen else {
            record_covering_btree_skip(CoveringBtreeSkipReason::NoIndex);
            return Ok(None);
        };

        let total_rows = manager.count();
        let offset = req
            .offset
            .map(|v| usize::try_from(v).unwrap_or(usize::MAX))
            .unwrap_or(0);
        let limit = req.limit.map(|v| usize::try_from(v).unwrap_or(usize::MAX));
        if req.elastic_enabled && (!req.ascending || limit.is_none()) {
            record_covering_btree_skip(CoveringBtreeSkipReason::CostGate);
            return Ok(None);
        }
        let max_postings_budget: usize = if req.elastic_enabled {
            if total_rows >= 4_096 {
                (total_rows / 8).clamp(512, 8_192)
            } else {
                (total_rows / 4).max(32)
            }
        } else {
            usize::MAX
        };
        let max_overlay_touched = if req.elastic_enabled {
            COVERING_OVERLAY_MAX_TOUCHED_ELASTIC
        } else {
            COVERING_OVERLAY_MAX_TOUCHED_TIGHT
        };
        if runtime.inner.transaction_state.has_active_transactions()
            || self.indexed_mutation_active_for(req.table)
        {
            record_covering_btree_skip(CoveringBtreeSkipReason::SafetyGate);
            return Ok(None);
        }
        let mut_gen0 = self.indexed_mutation_generation_for(req.table);
        let gen0 = provider.generation.load(Ordering::Acquire);
        let (rev0, mut delta_overlay) = {
            let overlay = provider.overlay.read();
            if !overlay.scan_required.is_empty() {
                record_covering_btree_skip(CoveringBtreeSkipReason::IncompleteCoverage);
                return Ok(None);
            }
            if overlay.touched.len() > max_overlay_touched {
                record_covering_btree_skip(CoveringBtreeSkipReason::CostGate);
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

        let store = runtime.db().store();
        let Some(index) = store.secondary_index_unfenced(
            &provider.collection,
            &provider.name,
            &provider.published_identity(),
        ) else {
            record_covering_btree_skip(CoveringBtreeSkipReason::IncompleteCoverage);
            return Ok(None);
        };
        let Some(data_root) = manager.backing_root_page() else {
            record_covering_btree_skip(CoveringBtreeSkipReason::IncompleteCoverage);
            return Ok(None);
        };
        let Some(backing_source) = manager.backing_source() else {
            record_covering_btree_skip(CoveringBtreeSkipReason::IncompleteCoverage);
            return Ok(None);
        };
        if !index.covers_source(backing_source.as_ref()) {
            record_covering_btree_skip(CoveringBtreeSkipReason::GenerationRace);
            return Ok(None);
        }
        let Some(base_rows) = manager.backing_count_at_root(data_root) else {
            record_covering_btree_skip(CoveringBtreeSkipReason::GenerationRace);
            return Ok(None);
        };
        if provider.generation.load(Ordering::Acquire) != gen0 {
            record_covering_btree_skip(CoveringBtreeSkipReason::GenerationRace);
            return Ok(None);
        }
        let read_limit = usize::try_from(runtime.memory_budget().resolved_bytes / 16)
            .unwrap_or(usize::MAX)
            .clamp(1, 16 * 1024 * 1024);
        let snapshot_manager = runtime.inner.transaction_state.snapshot_manager();
        if !provider.ensure_base_certified_complete(
            &index,
            backing_source.as_ref(),
            store.format_version(),
            read_limit,
            &snapshot_manager,
            data_root,
            base_rows,
            cancel,
        )? {
            record_covering_btree_skip(CoveringBtreeSkipReason::IncompleteCoverage);
            return Ok(None);
        }
        if !delta_overlay.touched.is_empty() {
            let mut drop_from_postings: Vec<(EntityId, Vec<u8>)> = Vec::new();
            let mut current = [0; SECONDARY_KEY_BYTES_MAX];
            for (&entity_id, &(_rev, ref key_opt)) in &delta_overlay.touched {
                let entity = manager
                    .try_get(entity_id, read_limit)
                    .map_err(crate::RedDBError::from)?;
                let visible = entity.as_ref().is_some_and(|e| {
                    let xmin_ok = e.xmin == 0
                        || (!snapshot_manager.is_aborted(e.xmin)
                            && !snapshot_manager.is_active(e.xmin));
                    let xmax_ok = e.xmax == 0 || snapshot_manager.is_aborted(e.xmax);
                    xmin_ok && xmax_ok
                });
                match key_opt {
                    Some(key) => {
                        let Some(entity) = entity.filter(|_| visible) else {
                            drop_from_postings.push((entity_id, key.clone()));
                            continue;
                        };
                        let filed = provider
                            .projection
                            .project(&entity, &mut current)
                            .map_err(crate::RedDBError::from)?;
                        if entity.xmax == 0
                            && filed.map(|length| &current[..length]) != Some(key.as_slice())
                        {
                            record_covering_btree_skip(CoveringBtreeSkipReason::IncompleteCoverage);
                            return Ok(None);
                        }
                    }
                    None => {
                        if visible {
                            record_covering_btree_skip(CoveringBtreeSkipReason::SafetyGate);
                            return Ok(None);
                        }
                    }
                }
            }
            for (entity_id, key) in drop_from_postings {
                if let Some(ids) = delta_overlay.postings.get_mut(&key) {
                    ids.remove(&entity_id);
                    if ids.is_empty() {
                        delta_overlay.postings.remove(&key);
                    }
                }
                if let Some(entry) = delta_overlay.touched.get_mut(&entity_id) {
                    entry.1 = None;
                }
            }
        }

        let verify_linearizable = || -> bool {
            provider.generation.load(Ordering::Acquire) == gen0
                && provider.overlay.read().revision == rev0
                && self.indexed_mutation_generation_for(req.table) == mut_gen0
                && !runtime.inner.transaction_state.has_active_transactions()
        };

        if limit == Some(0) {
            if !verify_linearizable() {
                record_covering_btree_skip(CoveringBtreeSkipReason::GenerationRace);
                return Ok(None);
            }
            record_covering_btree_hit(0);
            return Ok(Some(Vec::new()));
        }
        let mut first_non_null_tag: Option<u8> = None;
        for_each_merged_posting(
            &index,
            &delta_overlay,
            Included(&[1u8][..]),
            Unbounded,
            |key, _| {
                first_non_null_tag = key.first().copied();
                Ok(false)
            },
        )
        .map_err(crate::RedDBError::from)?;

        if let Some(fam) = first_non_null_tag {
            if !matches!(fam, 1 | 2 | 3 | 4 | 6) {
                record_covering_btree_skip(CoveringBtreeSkipReason::TypeOrOrder);
                return Ok(None);
            }
            if fam > 1 {
                let mut has_earlier = false;
                for_each_merged_posting(
                    &index,
                    &delta_overlay,
                    Included(&[1u8][..]),
                    Excluded(&[fam][..]),
                    |_, _| {
                        has_earlier = true;
                        Ok(false)
                    },
                )
                .map_err(crate::RedDBError::from)?;
                if has_earlier {
                    record_covering_btree_skip(CoveringBtreeSkipReason::TypeOrOrder);
                    return Ok(None);
                }
            }
            let mut has_later = false;
            for_each_merged_posting(
                &index,
                &delta_overlay,
                Included(&[fam + 1][..]),
                Unbounded,
                |_, _| {
                    has_later = true;
                    Ok(false)
                },
            )
            .map_err(crate::RedDBError::from)?;
            if has_later {
                record_covering_btree_skip(CoveringBtreeSkipReason::TypeOrOrder);
                return Ok(None);
            }
        }

        let max_col_pos = agg_col_positions.iter().copied().max().unwrap_or(0);
        let agg_slot_count = req.agg_cols.len();
        let effective_nulls_first = req.nulls_first;
        let mut postings_visited: u64 = 0;

        let aggregate_null_group = |postings_visited: &mut u64| -> crate::RedDBResult<
            Result<Option<CoveringBtreeGroupAgg>, CoveringBtreeSkipReason>,
        > {
            let mut rows = 0u64;
            let mut slots = [CoveringNumericSlot::default(); COVERING_BTREE_MAX_AGG_SLOTS];
            let mut skip_reason: Option<CoveringBtreeSkipReason> = None;
            let mut abort_err: Option<crate::RedDBError> = None;
            let scan = for_each_merged_posting(
                &index,
                &delta_overlay,
                Included(&[0u8][..]),
                Excluded(&[1u8][..]),
                |key, _| {
                    if req.budget_active {
                        if let Err(err) = crate::runtime::function_budget::charge(1) {
                            abort_err = Some(err);
                            return Ok(false);
                        }
                    }
                    if cancel.is_active() && (*postings_visited & 255) == 0 {
                        if let Err(err) = cancel.check() {
                            abort_err = Some(err);
                            return Ok(false);
                        }
                    }
                    if *postings_visited >= max_postings_budget as u64 {
                        skip_reason = Some(CoveringBtreeSkipReason::CostGate);
                        return Ok(false);
                    }
                    *postings_visited += 1;
                    if key.first() != Some(&0) {
                        skip_reason = Some(CoveringBtreeSkipReason::TypeOrOrder);
                        return Ok(false);
                    }
                    if accumulate_covering_agg_slots(
                        key,
                        1,
                        &agg_col_positions,
                        max_col_pos,
                        &mut slots,
                    )
                    .is_none()
                    {
                        skip_reason = Some(CoveringBtreeSkipReason::TypeOrOrder);
                        return Ok(false);
                    }
                    rows += 1;
                    Ok(true)
                },
            );
            if let Some(err) = abort_err {
                return Err(err);
            }
            scan.map_err(crate::RedDBError::from)?;
            if let Some(reason) = skip_reason {
                return Ok(Err(reason));
            }
            if rows == 0 {
                Ok(Ok(None))
            } else {
                Ok(Ok(Some(finish_covering_group(
                    Value::Null,
                    rows,
                    &slots,
                    agg_slot_count,
                ))))
            }
        };

        let mut results: Vec<CoveringBtreeGroupAgg>;

        if req.ascending {
            let target_groups = limit.map(|lim| offset.saturating_add(lim));
            let cap = limit.unwrap_or(64).min(1024);
            results = Vec::with_capacity(cap);
            let mut groups_seen: usize = 0;

            if effective_nulls_first {
                match aggregate_null_group(&mut postings_visited)? {
                    Ok(Some(null_group)) => {
                        groups_seen += 1;
                        crate::runtime::materialization_limit::check(
                            "aggregation",
                            groups_seen,
                            req.max_groups,
                        )?;
                        if groups_seen > offset {
                            results.push(null_group);
                        }
                    }
                    Ok(None) => {}
                    Err(reason) => {
                        record_covering_btree_skip(reason);
                        return Ok(None);
                    }
                }
            }

            if let Some(fam) = first_non_null_tag {
                let done_early = target_groups.is_some_and(|t| groups_seen >= t);
                if !done_early {
                    let mut cur_group_raw: Vec<u8> = Vec::with_capacity(32);
                    let mut cur_rows: u64 = 0;
                    let mut cur_slots =
                        [CoveringNumericSlot::default(); COVERING_BTREE_MAX_AGG_SLOTS];
                    let mut skip_reason: Option<CoveringBtreeSkipReason> = None;
                    let mut abort_err: Option<crate::RedDBError> = None;
                    let mut hit_target = false;

                    let scan = for_each_merged_posting(
                        &index,
                        &delta_overlay,
                        Included(&[fam][..]),
                        Excluded(&[fam + 1][..]),
                        |key, _| {
                            if req.budget_active {
                                if let Err(err) = crate::runtime::function_budget::charge(1) {
                                    abort_err = Some(err);
                                    return Ok(false);
                                }
                            }
                            if cancel.is_active() && (postings_visited & 255) == 0 {
                                if let Err(err) = cancel.check() {
                                    abort_err = Some(err);
                                    return Ok(false);
                                }
                            }
                            if postings_visited >= max_postings_budget as u64 {
                                skip_reason = Some(CoveringBtreeSkipReason::CostGate);
                                return Ok(false);
                            }
                            postings_visited += 1;

                            let Some(group_len) = encoded_prefix_len(key, 1) else {
                                skip_reason = Some(CoveringBtreeSkipReason::TypeOrOrder);
                                return Ok(false);
                            };
                            let group_slice = &key[..group_len];
                            if cur_rows == 0 {
                                cur_group_raw.clear();
                                cur_group_raw.extend_from_slice(group_slice);
                            } else if group_slice != cur_group_raw.as_slice() {
                                if cur_group_raw.as_slice() >= group_slice {
                                    skip_reason = Some(CoveringBtreeSkipReason::TypeOrOrder);
                                    return Ok(false);
                                }
                                groups_seen += 1;
                                if let Err(err) = crate::runtime::materialization_limit::check(
                                    "aggregation",
                                    groups_seen,
                                    req.max_groups,
                                ) {
                                    abort_err = Some(err);
                                    return Ok(false);
                                }
                                if groups_seen > offset {
                                    let Some(decoded_key) =
                                        decode_ordered_group_key(&cur_group_raw)
                                    else {
                                        skip_reason = Some(CoveringBtreeSkipReason::TypeOrOrder);
                                        return Ok(false);
                                    };
                                    results.push(finish_covering_group(
                                        decoded_key,
                                        cur_rows,
                                        &cur_slots,
                                        agg_slot_count,
                                    ));
                                }
                                if target_groups.is_some_and(|t| groups_seen >= t) {
                                    hit_target = true;
                                    cur_rows = 0;
                                    return Ok(false);
                                }
                                cur_group_raw.clear();
                                cur_group_raw.extend_from_slice(group_slice);
                                cur_rows = 0;
                                cur_slots =
                                    [CoveringNumericSlot::default(); COVERING_BTREE_MAX_AGG_SLOTS];
                            }

                            if accumulate_covering_agg_slots(
                                key,
                                group_len,
                                &agg_col_positions,
                                max_col_pos,
                                &mut cur_slots,
                            )
                            .is_none()
                            {
                                skip_reason = Some(CoveringBtreeSkipReason::TypeOrOrder);
                                return Ok(false);
                            }
                            cur_rows += 1;
                            Ok(true)
                        },
                    );
                    if let Some(err) = abort_err {
                        return Err(err);
                    }
                    scan.map_err(crate::RedDBError::from)?;
                    if let Some(reason) = skip_reason {
                        record_covering_btree_skip(reason);
                        return Ok(None);
                    }
                    if !hit_target && cur_rows > 0 {
                        groups_seen += 1;
                        crate::runtime::materialization_limit::check(
                            "aggregation",
                            groups_seen,
                            req.max_groups,
                        )?;
                        if groups_seen > offset && target_groups.is_none_or(|t| groups_seen <= t) {
                            let Some(decoded_key) = decode_ordered_group_key(&cur_group_raw) else {
                                record_covering_btree_skip(CoveringBtreeSkipReason::TypeOrOrder);
                                return Ok(None);
                            };
                            results.push(finish_covering_group(
                                decoded_key,
                                cur_rows,
                                &cur_slots,
                                agg_slot_count,
                            ));
                        }
                    }
                }
            }

            if !effective_nulls_first && target_groups.is_none_or(|t| groups_seen < t) {
                match aggregate_null_group(&mut postings_visited)? {
                    Ok(Some(null_group)) => {
                        groups_seen += 1;
                        crate::runtime::materialization_limit::check(
                            "aggregation",
                            groups_seen,
                            req.max_groups,
                        )?;
                        if groups_seen > offset {
                            results.push(null_group);
                        }
                    }
                    Ok(None) => {}
                    Err(reason) => {
                        record_covering_btree_skip(reason);
                        return Ok(None);
                    }
                }
            }
        } else {
            let mut non_null_groups: Vec<CoveringBtreeGroupAgg> = Vec::new();
            if let Some(fam) = first_non_null_tag {
                let mut cur_group_raw: Vec<u8> = Vec::with_capacity(32);
                let mut cur_rows: u64 = 0;
                let mut cur_slots = [CoveringNumericSlot::default(); COVERING_BTREE_MAX_AGG_SLOTS];
                let mut skip_reason: Option<CoveringBtreeSkipReason> = None;
                let mut abort_err: Option<crate::RedDBError> = None;

                let scan = for_each_merged_posting(
                    &index,
                    &delta_overlay,
                    Included(&[fam][..]),
                    Excluded(&[fam + 1][..]),
                    |key, _| {
                        if req.budget_active {
                            if let Err(err) = crate::runtime::function_budget::charge(1) {
                                abort_err = Some(err);
                                return Ok(false);
                            }
                        }
                        if cancel.is_active() && (postings_visited & 255) == 0 {
                            if let Err(err) = cancel.check() {
                                abort_err = Some(err);
                                return Ok(false);
                            }
                        }
                        postings_visited += 1;

                        let Some(group_len) = encoded_prefix_len(key, 1) else {
                            skip_reason = Some(CoveringBtreeSkipReason::TypeOrOrder);
                            return Ok(false);
                        };
                        let group_slice = &key[..group_len];
                        if cur_rows == 0 {
                            cur_group_raw.clear();
                            cur_group_raw.extend_from_slice(group_slice);
                        } else if group_slice != cur_group_raw.as_slice() {
                            if cur_group_raw.as_slice() >= group_slice {
                                skip_reason = Some(CoveringBtreeSkipReason::TypeOrOrder);
                                return Ok(false);
                            }
                            if let Err(err) = crate::runtime::materialization_limit::check(
                                "aggregation",
                                non_null_groups.len() + 1,
                                req.max_groups,
                            ) {
                                abort_err = Some(err);
                                return Ok(false);
                            }
                            let Some(decoded_key) = decode_ordered_group_key(&cur_group_raw) else {
                                skip_reason = Some(CoveringBtreeSkipReason::TypeOrOrder);
                                return Ok(false);
                            };
                            non_null_groups.push(finish_covering_group(
                                decoded_key,
                                cur_rows,
                                &cur_slots,
                                agg_slot_count,
                            ));
                            cur_group_raw.clear();
                            cur_group_raw.extend_from_slice(group_slice);
                            cur_rows = 0;
                            cur_slots =
                                [CoveringNumericSlot::default(); COVERING_BTREE_MAX_AGG_SLOTS];
                        }

                        if accumulate_covering_agg_slots(
                            key,
                            group_len,
                            &agg_col_positions,
                            max_col_pos,
                            &mut cur_slots,
                        )
                        .is_none()
                        {
                            skip_reason = Some(CoveringBtreeSkipReason::TypeOrOrder);
                            return Ok(false);
                        }
                        cur_rows += 1;
                        Ok(true)
                    },
                );
                if let Some(err) = abort_err {
                    return Err(err);
                }
                scan.map_err(crate::RedDBError::from)?;
                if let Some(reason) = skip_reason {
                    record_covering_btree_skip(reason);
                    return Ok(None);
                }
                if cur_rows > 0 {
                    crate::runtime::materialization_limit::check(
                        "aggregation",
                        non_null_groups.len() + 1,
                        req.max_groups,
                    )?;
                    let Some(decoded_key) = decode_ordered_group_key(&cur_group_raw) else {
                        record_covering_btree_skip(CoveringBtreeSkipReason::TypeOrOrder);
                        return Ok(None);
                    };
                    non_null_groups.push(finish_covering_group(
                        decoded_key,
                        cur_rows,
                        &cur_slots,
                        agg_slot_count,
                    ));
                }
            }
            let null_group = match aggregate_null_group(&mut postings_visited)? {
                Ok(group) => group,
                Err(reason) => {
                    record_covering_btree_skip(reason);
                    return Ok(None);
                }
            };
            let total_groups = non_null_groups.len() + usize::from(null_group.is_some());
            crate::runtime::materialization_limit::check(
                "aggregation",
                total_groups,
                req.max_groups,
            )?;
            non_null_groups.reverse();
            results = Vec::with_capacity(total_groups);
            if effective_nulls_first {
                if let Some(ng) = null_group {
                    results.push(ng);
                }
                results.extend(non_null_groups);
            } else {
                results.extend(non_null_groups);
                if let Some(ng) = null_group {
                    results.push(ng);
                }
            }
            let start = offset.min(results.len());
            let remaining = results.len() - start;
            let take = limit.unwrap_or(remaining).min(remaining);
            results.truncate(start + take);
            if start > 0 {
                results.drain(0..start);
            }
        }

        if !verify_linearizable() {
            record_covering_btree_skip(CoveringBtreeSkipReason::GenerationRace);
            return Ok(None);
        }
        record_covering_btree_hit(postings_visited);
        Ok(Some(results))
    }
    #[allow(clippy::too_many_arguments, clippy::type_complexity)]
    fn prepare_subtree_summary_provider(
        &self,
        runtime: &RedDBRuntime,
        table: &str,
        provider: &Arc<RuntimeBtreeIndex>,
        agg_col_pos: usize,
        config: subtree_summary::SubtreeSummaryConfig,
        cancel: &crate::runtime::query_budget::QueryCancellationHandle,
    ) -> crate::RedDBResult<
        Result<
            (
                crate::storage::unified::store::secondary_index::SecondaryIndexRead,
                u64,
                u64,
                u32,
                u64,
                usize,
            ),
            subtree_summary::SubtreeFallbackReason,
        >,
    > {
        use subtree_summary::{BasePriorKey, SubtreeFallbackReason, SubtreeSummaryTree};

        if runtime.inner.transaction_state.has_active_transactions()
            || self.indexed_mutation_active_for(table)
        {
            return Ok(Err(SubtreeFallbackReason::ActiveTransaction));
        }

        let store = runtime.db().store();
        let Some(manager) = store.get_collection(table) else {
            return Ok(Err(SubtreeFallbackReason::IncompleteCoverage));
        };

        let mut_gen0 = self.indexed_mutation_generation_for(table);
        let gen0 = provider.generation.load(Ordering::Acquire);

        let Some(index) = store.secondary_index_unfenced(
            &provider.collection,
            &provider.name,
            &provider.published_identity(),
        ) else {
            return Ok(Err(SubtreeFallbackReason::IncompleteCoverage));
        };
        let Some(data_root) = manager.backing_root_page() else {
            return Ok(Err(SubtreeFallbackReason::IncompleteCoverage));
        };
        let Some(backing_source) = manager.backing_source() else {
            return Ok(Err(SubtreeFallbackReason::IncompleteCoverage));
        };
        if !index.covers_source(backing_source.as_ref()) {
            return Ok(Err(SubtreeFallbackReason::GenerationMismatch));
        }
        let Some(base_rows) = manager.backing_count_at_root(data_root) else {
            return Ok(Err(SubtreeFallbackReason::GenerationMismatch));
        };
        if provider.generation.load(Ordering::Acquire) != gen0 {
            return Ok(Err(SubtreeFallbackReason::GenerationMismatch));
        }
        let read_limit = usize::try_from(runtime.memory_budget().resolved_bytes / 16)
            .unwrap_or(usize::MAX)
            .clamp(1, 16 * 1024 * 1024);
        let snapshot_manager = runtime.inner.transaction_state.snapshot_manager();
        if !provider.ensure_base_certified_complete(
            &index,
            backing_source.as_ref(),
            store.format_version(),
            read_limit,
            &snapshot_manager,
            data_root,
            base_rows,
            cancel,
        )? {
            return Ok(Err(SubtreeFallbackReason::IncompleteCoverage));
        }

        let index_root = index.root_page_id();

        let cached_applied_rev: Option<u64> = {
            let guard = provider.subtree_summary.lock();
            guard.as_ref().and_then(|tree| {
                (tree.generation() == gen0
                    && tree.root_page_id() == index_root
                    && tree.agg_col_pos() == agg_col_pos
                    && tree.span_capacity() == config.span_capacity)
                    .then_some(tree.applied_revision())
            })
        };

        let reconcile_entity = |eid: EntityId,
                                key_opt: &Option<Vec<u8>>|
         -> crate::RedDBResult<
            Result<Option<Vec<u8>>, SubtreeFallbackReason>,
        > {
            let entity = manager
                .try_get(eid, read_limit)
                .map_err(crate::RedDBError::from)?;
            let visible_entity = entity.as_ref().filter(|e| {
                let xmin_ok = e.xmin == 0
                    || (!snapshot_manager.is_aborted(e.xmin)
                        && !snapshot_manager.is_active(e.xmin));
                let xmax_ok = e.xmax == 0 || snapshot_manager.is_aborted(e.xmax);
                xmin_ok && xmax_ok
            });
            match (key_opt, visible_entity) {
                (Some(key), Some(e)) => {
                    let mut buf = [0u8; SECONDARY_KEY_BYTES_MAX];
                    match provider.projection.project(e, &mut buf) {
                        Ok(Some(len)) if &buf[..len] == key.as_slice() => Ok(Ok(Some(key.clone()))),
                        _ => Ok(Err(SubtreeFallbackReason::ActiveTransaction)),
                    }
                }
                (Some(_), None) => Ok(Ok(None)),
                (None, None) => Ok(Ok(None)),
                (None, Some(_)) => Ok(Err(SubtreeFallbackReason::ActiveTransaction)),
            }
        };

        enum OverlayPlan {
            Repair {
                rev0: u64,
                deltas: Vec<(EntityId, Option<Vec<u8>>, BasePriorKey)>,
            },
            Build {
                rev0: u64,
                touched_seed: std::collections::HashMap<EntityId, Option<Vec<u8>>>,
            },
        }

        let plan = {
            let overlay = provider.overlay.read();
            if !overlay.scan_required.is_empty() {
                return Ok(Err(SubtreeFallbackReason::IncompleteCoverage));
            }
            let rev0 = overlay.revision;
            if let Some(applied_rev) = cached_applied_rev {
                match overlay.delta_ring.coalesced_ids_since(applied_rev) {
                    Some(ids) => {
                        if overlay.touched.len() > config.max_overlay_churn {
                            return Ok(Err(SubtreeFallbackReason::ChurnGate));
                        }
                        let mut deltas = Vec::with_capacity(ids.len());
                        for eid in ids {
                            if let Some((_, key_opt)) = overlay.touched.get(&eid) {
                                let prior = overlay
                                    .base_prior_keys
                                    .get(&eid)
                                    .cloned()
                                    .unwrap_or(BasePriorKey::Unknown);
                                deltas.push((eid, key_opt.clone(), prior));
                            }
                        }
                        OverlayPlan::Repair { rev0, deltas }
                    }
                    None => {
                        drop(overlay);
                        *provider.subtree_summary.lock() = None;
                        return Ok(Err(SubtreeFallbackReason::RingOverflow));
                    }
                }
            } else {
                if overlay.touched.len() > config.max_overlay_churn {
                    return Ok(Err(SubtreeFallbackReason::ChurnGate));
                }
                let touched_seed = overlay
                    .touched
                    .iter()
                    .map(|(&id, (_, key_opt))| (id, key_opt.clone()))
                    .collect();
                OverlayPlan::Build { rev0, touched_seed }
            }
        };

        let (rev0, repaired_rows) = match plan {
            OverlayPlan::Repair { rev0, mut deltas } => {
                for (eid, key_opt, _) in &mut deltas {
                    match reconcile_entity(*eid, key_opt)? {
                        Ok(resolved) => *key_opt = resolved,
                        Err(reason) => return Ok(Err(reason)),
                    }
                }
                let mut guard = provider.subtree_summary.lock();
                let Some(tree) = guard.as_mut() else {
                    return Ok(Err(SubtreeFallbackReason::GenerationMismatch));
                };
                if tree.generation() != gen0 || tree.root_page_id() != index_root {
                    *guard = None;
                    return Ok(Err(SubtreeFallbackReason::GenerationMismatch));
                }
                match tree.apply_repair_batch(rev0, &deltas) {
                    Ok(repaired) => (rev0, repaired),
                    Err(reason) => {
                        *guard = None;
                        return Ok(Err(reason));
                    }
                }
            }
            OverlayPlan::Build {
                rev0,
                mut touched_seed,
            } => {
                for (&eid, key_opt) in &mut touched_seed {
                    match reconcile_entity(eid, key_opt)? {
                        Ok(resolved) => *key_opt = resolved,
                        Err(reason) => return Ok(Err(reason)),
                    }
                }
                let Some(built) = SubtreeSummaryTree::build(
                    &index,
                    gen0,
                    agg_col_pos,
                    rev0,
                    &touched_seed,
                    config,
                )
                .map_err(crate::RedDBError::from)?
                else {
                    return Ok(Err(SubtreeFallbackReason::UnsupportedTypeOrOverflow));
                };
                if provider.generation.load(Ordering::Acquire) != gen0 {
                    return Ok(Err(SubtreeFallbackReason::GenerationMismatch));
                }
                *provider.subtree_summary.lock() = Some(built);
                (rev0, 0)
            }
        };

        Ok(Ok((index, mut_gen0, gen0, index_root, rev0, repaired_rows)))
    }

    pub(crate) fn paged_btree_subtree_range_agg(
        &self,
        runtime: &RedDBRuntime,
        req: &SubtreeRangeAggRequest<'_>,
        cancel: &crate::runtime::query_budget::QueryCancellationHandle,
    ) -> crate::RedDBResult<
        Result<subtree_summary::SubtreeAggResult, subtree_summary::SubtreeFallbackReason>,
    > {
        use subtree_summary::{
            record_subtree_fallback, record_subtree_hit, NumericSummaryCell, SubtreeAggResult,
            SubtreeAggTelemetry, SubtreeFallbackReason,
        };

        let record_err = |reason: SubtreeFallbackReason| {
            record_subtree_fallback(reason);
            Ok(Err(reason))
        };

        if !self.has_paged_btrees.load(Ordering::Acquire) {
            return record_err(SubtreeFallbackReason::IncompleteCoverage);
        }
        let chosen: Option<(Arc<RuntimeBtreeIndex>, usize)> = {
            let guard = self.paged_btrees.read();
            let mut candidates: Vec<(Arc<RuntimeBtreeIndex>, usize)> = guard
                .values()
                .filter(|provider| {
                    let cols = &provider.projection.columns;
                    let prefix_ok = match (req.prefix_col, req.range_col) {
                        (Some(prefix_col), Some(range_col)) => {
                            cols.first().is_some_and(|c| c == prefix_col)
                                && cols.get(1).is_some_and(|c| c == range_col)
                        }
                        (Some(prefix_col), None) => cols.first().is_some_and(|c| c == prefix_col),
                        (None, Some(range_col)) => cols.first().is_some_and(|c| c == range_col),
                        (None, None) => true,
                    };
                    provider.collection == req.table
                        && req.index_name.is_none_or(|wanted| provider.name == wanted)
                        && prefix_ok
                })
                .filter_map(|provider| {
                    if provider
                        .projection
                        .uuid_columns
                        .iter()
                        .any(|u| u == req.agg_col)
                    {
                        return None;
                    }
                    let pos = provider
                        .projection
                        .columns
                        .iter()
                        .position(|c| c == req.agg_col)?;
                    Some((Arc::clone(provider), pos))
                })
                .collect();
            candidates.sort_by(|(l, _), (r, _)| {
                l.projection
                    .columns
                    .len()
                    .cmp(&r.projection.columns.len())
                    .then_with(|| l.name.cmp(&r.name))
            });
            candidates.into_iter().next()
        };
        let Some((provider, agg_col_pos)) = chosen else {
            return record_err(SubtreeFallbackReason::IncompleteCoverage);
        };

        let (index, mut_gen0, gen0, index_root, rev0, repaired_rows) = match self
            .prepare_subtree_summary_provider(
                runtime,
                req.table,
                &provider,
                agg_col_pos,
                req.config,
                cancel,
            )? {
            Ok(ready) => ready,
            Err(reason) => return record_err(reason),
        };

        let result = if !admits_a_key(req.lower, req.upper) {
            SubtreeAggResult {
                summary: NumericSummaryCell::default(),
                telemetry: SubtreeAggTelemetry {
                    repaired_rows,
                    used_summary: true,
                    ..Default::default()
                },
            }
        } else {
            let mut guard = provider.subtree_summary.lock();
            let Some(tree) = guard.as_mut() else {
                return record_err(SubtreeFallbackReason::GenerationMismatch);
            };
            if tree.generation() != gen0 || tree.root_page_id() != index_root {
                *guard = None;
                return record_err(SubtreeFallbackReason::GenerationMismatch);
            }
            let Some(res) = tree
                .query_range(
                    &index,
                    req.lower,
                    req.upper,
                    req.need_extremes,
                    req.need_sum,
                    repaired_rows,
                )
                .map_err(crate::RedDBError::from)?
            else {
                return record_err(SubtreeFallbackReason::UnsupportedTypeOrOverflow);
            };
            res
        };

        let linearizable = provider.generation.load(Ordering::Acquire) == gen0
            && provider.overlay.read().revision == rev0
            && self.indexed_mutation_generation_for(req.table) == mut_gen0
            && !runtime.inner.transaction_state.has_active_transactions();
        if !linearizable {
            return record_err(SubtreeFallbackReason::GenerationMismatch);
        }

        if result.telemetry.used_summary {
            record_subtree_hit(false, req.prefix_col.is_some(), &result.telemetry);
        } else if let Some(reason) = result.telemetry.fallback_reason {
            record_subtree_fallback(reason);
        }
        Ok(Ok(result))
    }

    pub(crate) fn paged_btree_subtree_grouped_agg(
        &self,
        runtime: &RedDBRuntime,
        req: &SubtreeGroupedAggRequest<'_>,
        cancel: &crate::runtime::query_budget::QueryCancellationHandle,
    ) -> crate::RedDBResult<
        Result<subtree_summary::SubtreeGroupedResult, subtree_summary::SubtreeFallbackReason>,
    > {
        use subtree_summary::{record_subtree_fallback, record_subtree_hit, SubtreeFallbackReason};

        let record_err = |reason: SubtreeFallbackReason| {
            record_subtree_fallback(reason);
            Ok(Err(reason))
        };

        if !self.has_paged_btrees.load(Ordering::Acquire) {
            return record_err(SubtreeFallbackReason::IncompleteCoverage);
        }
        let chosen: Option<(Arc<RuntimeBtreeIndex>, usize)> = {
            let guard = self.paged_btrees.read();
            let mut candidates: Vec<(Arc<RuntimeBtreeIndex>, usize)> = guard
                .values()
                .filter(|provider| {
                    let cols = &provider.projection.columns;
                    provider.collection == req.table
                        && cols.first().is_some_and(|c| c == req.group_col)
                        && req
                            .range_col
                            .is_none_or(|rc| cols.get(1).is_some_and(|c| c == rc))
                        && !provider
                            .projection
                            .uuid_columns
                            .iter()
                            .any(|u| u == req.group_col || u == req.agg_col)
                })
                .filter_map(|provider| {
                    let pos = provider
                        .projection
                        .columns
                        .iter()
                        .position(|c| c == req.agg_col)?;
                    Some((Arc::clone(provider), pos))
                })
                .collect();
            candidates.sort_by(|(l, _), (r, _)| {
                l.projection
                    .columns
                    .len()
                    .cmp(&r.projection.columns.len())
                    .then_with(|| l.name.cmp(&r.name))
            });
            candidates.into_iter().next()
        };
        let Some((provider, agg_col_pos)) = chosen else {
            return record_err(SubtreeFallbackReason::IncompleteCoverage);
        };

        let (index, mut_gen0, gen0, index_root, rev0, repaired_rows) = match self
            .prepare_subtree_summary_provider(
                runtime,
                req.table,
                &provider,
                agg_col_pos,
                req.config,
                cancel,
            )? {
            Ok(ready) => ready,
            Err(reason) => return record_err(reason),
        };

        let result = {
            let mut guard = provider.subtree_summary.lock();
            let Some(tree) = guard.as_mut() else {
                return record_err(SubtreeFallbackReason::GenerationMismatch);
            };
            if tree.generation() != gen0 || tree.root_page_id() != index_root {
                *guard = None;
                return record_err(SubtreeFallbackReason::GenerationMismatch);
            }
            match tree.query_grouped(
                &index,
                req.v_range,
                req.ascending,
                req.nulls_first,
                req.offset,
                req.limit,
                req.max_groups,
                req.need_extremes,
                req.need_sum,
                repaired_rows,
                cancel,
            )? {
                Ok(res) => res,
                Err(reason) => return record_err(reason),
            }
        };

        let linearizable = provider.generation.load(Ordering::Acquire) == gen0
            && provider.overlay.read().revision == rev0
            && self.indexed_mutation_generation_for(req.table) == mut_gen0
            && !runtime.inner.transaction_state.has_active_transactions();
        if !linearizable {
            return record_err(SubtreeFallbackReason::GenerationMismatch);
        }

        if result.telemetry.used_summary {
            record_subtree_hit(true, req.v_range.is_some(), &result.telemetry);
        } else if let Some(reason) = result.telemetry.fallback_reason {
            record_subtree_fallback(reason);
        }
        Ok(Ok(result))
    }

    pub(crate) fn paged_btree_has_subtree_summary(
        &self,
        collection: &str,
        index_name: &str,
    ) -> bool {
        self.paged_btrees
            .read()
            .get(&(collection.to_string(), index_name.to_string()))
            .is_some_and(|provider| provider.subtree_summary.lock().is_some())
    }
}

pub(crate) struct SubtreeRangeAggRequest<'a> {
    pub(crate) table: &'a str,
    pub(crate) index_name: Option<&'a str>,
    pub(crate) prefix_col: Option<&'a str>,
    pub(crate) range_col: Option<&'a str>,
    pub(crate) agg_col: &'a str,
    pub(crate) lower: Bound<&'a [u8]>,
    pub(crate) upper: Bound<&'a [u8]>,
    pub(crate) need_extremes: bool,
    pub(crate) need_sum: bool,
    pub(crate) config: subtree_summary::SubtreeSummaryConfig,
}

pub(crate) struct SubtreeGroupedAggRequest<'a> {
    pub(crate) table: &'a str,
    pub(crate) group_col: &'a str,
    pub(crate) range_col: Option<&'a str>,
    pub(crate) v_range: Option<(&'a [u8], &'a [u8])>,
    pub(crate) agg_col: &'a str,
    pub(crate) ascending: bool,
    pub(crate) nulls_first: bool,
    pub(crate) offset: usize,
    pub(crate) limit: Option<usize>,
    pub(crate) max_groups: usize,
    pub(crate) need_extremes: bool,
    pub(crate) need_sum: bool,
    pub(crate) config: subtree_summary::SubtreeSummaryConfig,
}

pub(crate) fn encode_single_bound(value: &Value) -> Option<Vec<u8>> {
    encode_bound(value)
}

pub(crate) fn encode_compound_prefix_range_bounds(
    prefix: &Value,
    low: Option<&Value>,
    high: Option<&Value>,
) -> Option<(Bound<Vec<u8>>, Bound<Vec<u8>>)> {
    let prefix_bytes = encode_bound(prefix)?;
    let lower = match low {
        None => Included(prefix_bytes.clone()),
        Some(v) => {
            let mut buf = prefix_bytes.clone();
            buf.extend_from_slice(&encode_bound(v)?);
            Included(buf)
        }
    };
    let upper = match high {
        None => successor(prefix_bytes).map(Excluded).unwrap_or(Unbounded),
        Some(v) => {
            let mut buf = prefix_bytes;
            buf.extend_from_slice(&encode_bound(v)?);
            successor(buf).map(Excluded).unwrap_or(Unbounded)
        }
    };
    Some((lower, upper))
}

pub(crate) fn encode_prefix_between_bounds(
    low: Option<&Value>,
    high: Option<&Value>,
) -> Option<(Bound<Vec<u8>>, Bound<Vec<u8>>)> {
    let lower = match low {
        None => Unbounded,
        Some(v) => Included(encode_bound(v)?),
    };
    let upper = match high {
        None => Unbounded,
        Some(v) => {
            let encoded = encode_bound(v)?;
            successor(encoded).map(Excluded).unwrap_or(Unbounded)
        }
    };
    Some((lower, upper))
}

impl RedDBRuntime {
    #[allow(clippy::too_many_arguments)]
    pub fn paged_btree_subtree_range_agg_json(
        &self,
        table: &str,
        index_name: Option<&str>,
        agg_col: &str,
        low: Option<&Value>,
        high: Option<&Value>,
        need_extremes: bool,
        need_sum: bool,
        span_capacity: Option<usize>,
    ) -> crate::RedDBResult<Option<crate::serde_json::Value>> {
        let Some((lower_owned, upper_owned)) = encode_prefix_between_bounds(low, high) else {
            return Ok(None);
        };
        let mut config = subtree_summary::SubtreeSummaryConfig::default();
        if let Some(cap) = span_capacity {
            config.span_capacity = cap.max(1);
        }
        let req = SubtreeRangeAggRequest {
            table,
            index_name,
            prefix_col: None,
            range_col: None,
            agg_col,
            lower: as_slices(&lower_owned),
            upper: as_slices(&upper_owned),
            need_extremes,
            need_sum,
            config,
        };
        let cancel = crate::runtime::query_budget::QueryCancellationHandle::capture();
        match self
            .index_store_ref()
            .paged_btree_subtree_range_agg(self, &req, &cancel)?
        {
            Ok(res) => {
                let sum_val = if res.summary.non_null_count == 0 {
                    Value::Null
                } else {
                    res.summary.sum.to_value()
                };
                let avg_val = res.summary.avg().map_or(Value::Null, Value::Float);
                let min_val = res
                    .summary
                    .min
                    .map_or(Value::Null, subtree_summary::NumericOrderedValue::to_value);
                let max_val = res
                    .summary
                    .max
                    .map_or(Value::Null, subtree_summary::NumericOrderedValue::to_value);
                let telemetry = crate::serde_json::json!({
                    "leaves_total": res.telemetry.leaves_total,
                    "leaves_visited": res.telemetry.leaves_visited,
                    "leaves_skipped": res.telemetry.leaves_skipped,
                    "repaired_rows": res.telemetry.repaired_rows,
                    "repaired_extreme_leaves": res.telemetry.repaired_extreme_leaves,
                    "used_summary": res.telemetry.used_summary,
                    "fallback_reason": res.telemetry.fallback_reason.map(|r| r.as_str()),
                });
                Ok(Some(crate::serde_json::json!({
                    "count": res.summary.count,
                    "non_null_count": res.summary.non_null_count,
                    "sum": sum_val.to_json(),
                    "avg": avg_val.to_json(),
                    "min": min_val.to_json(),
                    "max": max_val.to_json(),
                    "telemetry": telemetry,
                })))
            }
            Err(reason) => {
                let _ = reason.as_str();
                Ok(None)
            }
        }
    }

    pub fn paged_btree_has_subtree_summary(&self, table: &str, index_name: &str) -> bool {
        self.index_store_ref()
            .paged_btree_has_subtree_summary(table, index_name)
    }

    pub fn paged_btree_subtree_summary_stats(&self) -> SubtreeSummaryStatsSnapshot {
        subtree_summary_stats()
    }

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
        let is_document = self
            .db()
            .collection_contract_arc(&index.collection)
            .is_some_and(|c| c.declared_model == crate::catalog::CollectionModel::Document);
        let projection = Arc::new(BtreeProjection {
            uuid_columns: super::index_store::declared_uuid_columns(&self.db(), &index.collection),
            columns: index.columns.clone(),
            schema,
            is_document,
        });
        let schema = projection.schema.as_deref().map(Vec::as_slice);
        let earlier = super::paged_hash_index::earlier_schemas(schema);
        let identity_of = |schema, every_row| {
            ordered_identity(
                index,
                schema,
                &projection.uuid_columns,
                is_document,
                every_row,
            )
        };
        let identity = identity_of(schema, true);
        let predecessors: Vec<_> = earlier
            .iter()
            .map(|earlier| identity_of(*earlier, true))
            .collect();
        let old_entries = OldEntries::of_published_tree(
            self.db()
                .store()
                .published_secondary_identity(&index.collection, &index.name),
            identity_of(schema, false),
            earlier
                .iter()
                .map(|earlier| identity_of(*earlier, false))
                .collect(),
            self.nullable_index_columns(index),
            &projection,
        );
        match &old_entries {
            Some(old) => self.db().store().register_optional_secondary_index_after(
                &index.collection,
                &index.name,
                old.identity.clone(),
                old.before.clone(),
                old.clone(),
            )?,
            None => self.db().store().register_optional_secondary_index_after(
                &index.collection,
                &index.name,
                identity.clone(),
                predecessors,
                projection.clone(),
            )?,
        }
        if index.columns.len() == 1 || index.unique {
            let mut equality = index.clone();
            equality.name = index.hash_lookup_name().into_owned();
            self.prepare_paged_hash_named(
                &equality,
                prepared,
                &equality_storage_name(&index.name),
            )?;
        }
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
            overlay.holds_every_row = super::paged_hash_index::no_rows_on_disk(&manager);
        }
        prepared.paged_btrees.write().insert(
            (index.collection.clone(), index.name.clone()),
            Arc::new(RuntimeBtreeIndex {
                runtime: Arc::downgrade(&self.inner),
                collection: index.collection.clone(),
                name: index.name.clone(),
                unique: index.unique,
                identity,
                old_entries: parking_lot::RwLock::new(old_entries),
                projection,
                overlay: parking_lot::RwLock::new(overlay),
                generation: AtomicU64::new(0),
                certified_complete_root: parking_lot::RwLock::new(None),
                equality_proof: parking_lot::RwLock::new(None),
                subtree_summary: parking_lot::Mutex::new(None),
                ends_in_vain: Default::default(),
            }),
        );
        prepared.has_paged_btrees.store(true, Ordering::Release);
        prepared.drop_unused_sorted(&prepared.registry.read(), &index.collection, &index.columns);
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
    use reddb_rql::ast::{FieldRef, Filter};
    use reddb_types::Value;
    use std::sync::Arc;

    #[test]
    fn covering_equality_count_checks_saved_moderation_markers() {
        let schema = Some(Arc::new(vec![
            "bucket".into(),
            "__moderation_status".into(),
        ]));
        for (marker, eligible) in [("pending", false), ("rejected", false), ("approved", true)] {
            let mut entity = crate::storage::UnifiedEntity::table_row(
                EntityId::new(1),
                "ledger",
                1,
                vec![Value::Integer(3), Value::text(marker)],
            );
            assert_eq!(
                super::CountVisibility::accepts_row(&mut entity, &schema),
                eligible
            );
        }
    }

    thread_local! {
        static POINT_FETCHES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        static RETIRE_ON_FETCH: std::cell::Cell<Option<Arc<super::RuntimeBtreeIndex>>> =
            const { std::cell::Cell::new(None) };
    }

    struct NoScan(Arc<dyn CollectionRead + Send + Sync>);
    impl CollectionRead for NoScan {
        fn as_paged_source(&self) -> Option<&dyn std::any::Any> {
            self.0.as_paged_source()
        }
        fn get_record(
            &self,
            id: EntityId,
            limit: usize,
        ) -> Result<Option<EncodedRecord>, StoreError> {
            POINT_FETCHES.set(POINT_FETCHES.get() + 1);
            if let Some(provider) = RETIRE_ON_FETCH.take() {
                provider
                    .generation
                    .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            }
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

    fn fixture() -> (tempfile::TempDir, RedDBRuntime, RedDBOptions) {
        let directory = tempfile::tempdir().expect("BTREE fixture");
        let options = RedDBOptions::persistent(directory.path().join("btree.rdb"))
            .with_memory_budget(64 * 1024 * 1024)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("profile");
        let seed = RedDBRuntime::with_options(options.clone()).expect("seed");
        seed.exec("CREATE TABLE ordered_rows (id INTEGER, label TEXT, payload TEXT)");
        seed.exec("CREATE UNIQUE INDEX ordered_id ON ordered_rows (id) USING BTREE");
        seed.exec("CREATE INDEX ordered_label ON ordered_rows (label) USING BTREE");
        for id in 0..32 {
            seed.exec_params(
                "INSERT INTO ordered_rows (id, label, payload) VALUES ($1, $2, $3)",
                &[
                    Value::Integer(id),
                    Value::text(format!("key-{id:02}")),
                    Value::text("payload".repeat(2048)),
                ],
            );
        }
        seed.flush().expect("seed checkpoint");
        drop(seed);
        let runtime = open(&options);
        (directory, runtime, options)
    }

    fn open(options: &RedDBOptions) -> RedDBRuntime {
        crate::storage::RedDB::with_disk_residency_for_qualification(|| {
            RedDBRuntime::with_options(options.clone())
        })
        .expect("cold runtime")
    }

    fn deny_scan(runtime: &RedDBRuntime) {
        deny_scan_table(runtime, "ordered_rows");
    }

    fn deny_scan_table(runtime: &RedDBRuntime, table: &str) {
        let store = runtime.db().store();
        let manager = store.get_collection(table).expect("collection");
        let root = manager.backing_root_page().expect("root");
        let count = manager.backing_count_at_root(root).expect("count");
        let inner = manager.backing_source().unwrap_or_else(|| {
            Arc::new(PagedCollection::new(Arc::new(
                crate::storage::engine::BTree::with_root(
                    Arc::clone(store.pager().expect("pager")),
                    root,
                ),
            )))
        });
        manager.install_backing(
            Arc::new(NoScan(inner)),
            root,
            store.format_version(),
            1024 * 1024,
            count,
        );
    }

    fn ids(runtime: &RedDBRuntime, sql: &str) -> Vec<i64> {
        runtime
            .execute_query(sql)
            .expect(sql)
            .result
            .records
            .iter()
            .map(|record| match record.get("id").expect("id") {
                Value::Integer(id) => *id,
                other => panic!("unexpected id {other:?}"),
            })
            .collect()
    }

    #[test]
    fn uuid_equality_and_conjunction_survive_reopen() {
        let directory = tempfile::tempdir().expect("UUID fixture");
        let options = RedDBOptions::persistent(directory.path().join("uuid.rdb"));
        let runtime = RedDBRuntime::with_options(options.clone()).expect("create");
        for sql in [
            "CREATE TABLE events (id INTEGER, uid UUID)",
            "CREATE INDEX events_uid ON events (uid) USING BTREE",
            "INSERT INTO events (id,uid) VALUES (7,'00112233-4455-6677-8899-aabbccddeeff')",
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        let verify = |runtime: &RedDBRuntime| {
            let literal = "'00112233-4455-6677-8899-aabbccddeeff'";
            for predicate in [
                format!("uid={literal}"),
                format!("id=7 AND uid={literal}"),
                format!("uid={literal} AND id=7"),
                format!("uid=CAST({literal} AS UUID)"),
                format!("uid={}", literal.to_uppercase()),
            ] {
                assert_eq!(
                    ids(runtime, &format!("SELECT id FROM events WHERE {predicate}")),
                    [7]
                );
            }
            assert!(ids(
                runtime,
                &format!("SELECT id FROM events WHERE id=8 AND uid={literal}")
            )
            .is_empty());
        };
        verify(&runtime);
        runtime.flush().expect("UUID checkpoint");
        drop(runtime);
        let runtime = RedDBRuntime::with_options(options.clone()).expect("reopen");
        verify(&runtime);
        runtime.exec("CREATE INDEX events_id ON events (id) USING BTREE");
        verify(&runtime);
        runtime.flush().expect("checkpoint both indexes");
        drop(runtime);
        verify(&RedDBRuntime::with_options(options.clone()).expect("reopen"));
    }

    #[test]
    fn uuid_equality_projects_mixed_legacy_and_native_rows() {
        for paged in [false, true] {
            let directory = tempfile::tempdir().expect("mixed UUID fixture");
            let database = directory.path().join("mixed.rdb");
            let mut options = RedDBOptions::persistent(&database);
            if paged {
                options = options
                    .with_memory_budget(64 << 20)
                    .with_storage_profile(crate::StorageDeployPreset::PrimaryReplicaDev.selection())
                    .expect("paged");
                let seed = open(&options);
                seed.exec("CREATE TABLE events (id INTEGER, uid TEXT)");
                seed.exec("CREATE INDEX events_uid ON events (uid) USING BTREE");
                seed.exec(
                    "INSERT INTO events (id,uid) VALUES (7,'00112233445566778899AABBCCDDEEFF')",
                );
                seed.flush().unwrap();
                let mut contract = seed.db().collection_contract("events").unwrap();
                let uid = contract
                    .declared_columns
                    .iter_mut()
                    .find(|column| column.name == "uid")
                    .unwrap();
                uid.data_type = "UUID".into();
                uid.sql_type = Some(reddb_types::SqlTypeName::new("UUID"));
                seed.db().save_collection_contract(contract).unwrap();
                seed.flush().unwrap();
            } else {
                let fixture = include_bytes!("../../tests/fixtures/uuid-index-1.46.0.rdb.gz");
                let mut source = flate2::read::GzDecoder::new(&fixture[..]);
                std::io::copy(&mut source, &mut std::fs::File::create(&database).unwrap()).unwrap();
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
                ids(&rt, "SELECT id FROM events WHERE id=7 AND uid='00112233-4455-6677-8899-aabbccddeeff'"),
                [7],
                "old index on first open, paged={paged}"
            );
            rt.exec(
                "INSERT INTO events (id,uid) VALUES (8,'00112233-4455-6677-8899-aabbccddeeff')",
            );
            let verify = |rt: &RedDBRuntime| {
                let predicate = "uid='00112233-4455-6677-8899-aabbccddeeff'";
                let mut result = ids(rt, &format!("SELECT id FROM events WHERE {predicate}"));
                result.sort_unstable();
                assert_eq!(result, [7, 8]);
                assert_eq!(
                    ids(
                        rt,
                        &format!("SELECT id FROM events WHERE id=7 AND {predicate}")
                    ),
                    [7]
                );
                assert_eq!(
                    ids(
                        rt,
                        &format!("SELECT id FROM events WHERE {predicate} AND id=8")
                    ),
                    [8]
                );
            };
            verify(&rt);
            rt.flush().expect("checkpoint");
            drop(rt);
            let rt = open_fixture();
            verify(&rt);
            rt.exec("UPDATE events SET uid='00000000-0000-0000-0000-000000000009' WHERE id=7 AND uid='00112233-4455-6677-8899-aabbccddeeff'");
            assert_eq!(
                ids(
                    &rt,
                    "SELECT id FROM events WHERE uid='00112233-4455-6677-8899-aabbccddeeff'"
                ),
                [8]
            );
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
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("converted.rdb");
        let fixture = include_bytes!("../../tests/fixtures/uuid-index-1.46.0.rdb.gz");
        let mut source = flate2::read::GzDecoder::new(&fixture[..]);
        std::io::copy(&mut source, &mut std::fs::File::create(&path).unwrap()).unwrap();
        let options = RedDBOptions::persistent(&path)
            .with_memory_budget(64 << 20)
            .with_storage_profile(crate::StorageDeployPreset::PrimaryReplicaDev.selection())
            .unwrap();
        let uid = "uid='00112233-4455-6677-8899-aabbccddeeff'";
        for phase in ["conversion", "reopen"] {
            let runtime = open(&options);
            assert!(runtime.db().store().pager().is_some());
            assert!(
                runtime
                    .index_store_ref()
                    .find_hash_index_for_column("events", "uid")
                    .is_some(),
                "missing UUID index at {phase}"
            );
            let contract = runtime.db().collection_contract("events").expect(phase);
            let column = contract
                .declared_columns
                .iter()
                .find(|c| c.name == "uid")
                .expect(phase);
            assert_eq!(
                reddb_types::knowledge::resolve_type_name(&column.data_type),
                Some(reddb_types::DataType::Uuid),
                "{phase}"
            );
            for predicate in [format!("id=7 AND {uid}"), format!("{uid} AND id=7")] {
                assert_eq!(
                    ids(
                        &runtime,
                        &format!("SELECT id FROM events WHERE {predicate}")
                    ),
                    [7],
                    "{phase}: {predicate}"
                );
            }
            assert!(ids(
                &runtime,
                &format!("SELECT id FROM events WHERE {uid} AND id=8")
            )
            .is_empty());
            runtime.flush().unwrap();
        }
    }

    #[test]
    fn embedded_conversion_replays_committed_wal_before_publishing() {
        let directory = tempfile::tempdir().unwrap();
        let source = directory.path().join("embedded.rdb");
        let runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(&source).with_bounded_disk_residency(false),
        )
        .unwrap();
        runtime.exec("CREATE TABLE events (id INTEGER, uid UUID)");
        runtime.exec("CREATE INDEX events_uid ON events (uid) USING BTREE");
        runtime.flush().unwrap();
        runtime
            .exec("INSERT INTO events (id,uid) VALUES (42,'00112233-4455-6677-8899-aabbccddeeff')");
        let path = directory.path().join("copy.rdb");
        std::fs::copy(&source, &path).unwrap();
        drop(runtime);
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
            let runtime = open(&options);
            assert_eq!(ids(&runtime, "SELECT id FROM events WHERE uid='00112233-4455-6677-8899-aabbccddeeff' AND id=42"), [42]);
            runtime.flush().unwrap();
        }
    }

    #[test]
    fn embedded_conversion_keeps_source_on_invalid_contracts() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("invalid.rdb");
        let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
        runtime
            .db()
            .store()
            .persist_aux_metadata(vec![0xff])
            .unwrap();
        drop(runtime);
        let before = std::fs::read(&path).unwrap();
        let options = RedDBOptions::persistent(&path)
            .with_storage_profile(crate::StorageDeployPreset::PrimaryReplicaDev.selection())
            .unwrap();
        assert!(RedDBRuntime::with_options(options).is_err());
        assert_eq!(std::fs::read(path).unwrap(), before);
    }

    #[test]
    fn in_lists_and_dml_targets_are_answered_by_paged_indexes() {
        let (_directory, runtime, _options) = fixture();
        deny_scan(&runtime);
        let affected = |sql: &str| runtime.execute_query(sql).expect(sql).affected_rows;
        let mut found = ids(
            &runtime,
            "SELECT id FROM ordered_rows WHERE label IN ('key-03', 'key-07', 'missing')",
        );
        found.sort();
        assert_eq!(found, vec![3, 7]);
        assert_eq!(
            affected(
                "UPDATE ordered_rows SET payload = 'in' WHERE label IN ('key-03', 'key-07') \
                 AND payload <> 'in'"
            ),
            2
        );
        assert_eq!(
            affected("UPDATE ordered_rows SET payload = 'equal' WHERE label = 'key-05'"),
            1
        );
        let mut grouped = ids(
            &runtime,
            "SELECT id FROM ordered_rows WHERE payload <> 'none' AND (label = 'key-04' OR label = 'key-06')",
        );
        grouped.sort();
        assert_eq!(grouped, vec![4, 6]);
        assert_eq!(
            ids(&runtime, "SELECT id FROM ordered_rows WHERE (id = 8)"),
            [8]
        );
        assert_eq!(
            affected(
                "UPDATE ordered_rows SET payload = 'grouped' WHERE payload <> 'grouped' \
                 AND (label = 'key-04' OR label = 'key-06')"
            ),
            2
        );
        let bound = |sql: &str, params: &[Value]| {
            runtime
                .execute_query_with_params(sql, params)
                .expect(sql)
                .affected_rows
        };
        assert_eq!(
            bound(
                "UPDATE ordered_rows SET payload = $1 WHERE payload <> $1 AND (id = $2)",
                &[Value::text("bound"), Value::Integer(8)]
            ),
            1
        );
        assert_eq!(
            bound(
                "UPDATE ordered_rows SET payload = $1 WHERE payload <> $1 AND (id = $2 OR id = $3)",
                &[Value::text("bound"), Value::Integer(8), Value::Integer(9)]
            ),
            1,
            "row 8 already holds the value"
        );
        runtime.exec("INSERT INTO ordered_rows (id, label, payload) VALUES (90, 'key-90', 'new')");
        assert_eq!(
            affected(
                "UPDATE ordered_rows SET payload = 'later' WHERE label IN ('key-90', 'key-03')"
            ),
            2
        );
        let mut later = ids(
            &runtime,
            "SELECT id FROM ordered_rows WHERE label IN ('key-90', 'key-03') AND payload = 'later'",
        );
        later.sort();
        assert_eq!(later, vec![3, 90]);
        assert_eq!(
            affected("DELETE FROM ordered_rows WHERE id IN (1, 2, 90)"),
            3
        );
        assert!(ids(
            &runtime,
            "SELECT id FROM ordered_rows WHERE id IN (1, 2, 90)"
        )
        .is_empty());
        assert_eq!(
            ids(&runtime, "SELECT id FROM ordered_rows WHERE id IN (5, 6)").len(),
            2,
            "the untouched rows remain"
        );
    }

    #[test]
    fn range_reads_do_not_wait_for_the_publication_lock() {
        let (_directory, runtime, _options) = fixture();
        runtime.exec("INSERT INTO ordered_rows (id, label, payload) VALUES (40, 'key-40', 'new')");
        ids(
            &runtime,
            "SELECT id FROM ordered_rows WHERE id BETWEEN 1 AND 1",
        );
        assert!(runtime.db().store().result_cache_format_fenced());
        let (held, wait_held) = std::sync::mpsc::channel();
        let (release, wait_release) = std::sync::mpsc::channel::<()>();
        let holder = {
            let runtime = runtime.clone();
            std::thread::spawn(move || {
                let store = runtime.db().store();
                let _publication = store.vault_publication_lock.lock();
                held.send(()).expect("held");
                let _ = wait_release.recv();
            })
        };
        wait_held.recv().expect("lock taken");
        let (done, finished) = std::sync::mpsc::channel();
        let reader = {
            let runtime = runtime.clone();
            std::thread::spawn(move || {
                let between = Filter::Between {
                    field: FieldRef::column("ordered_rows", "id"),
                    low: Value::Integer(3),
                    high: Value::Integer(5),
                };
                let direct = runtime
                    .index_store_ref()
                    .paged_btree_lookup("ordered_rows", &between)
                    .expect("range lookup")
                    .map(|candidates| candidates.len());
                let mut range = ids(
                    &runtime,
                    "SELECT id FROM ordered_rows WHERE id BETWEEN 3 AND 5",
                );
                range.sort();
                let mut listed = ids(
                    &runtime,
                    "SELECT id FROM ordered_rows WHERE label IN ('key-07', 'key-40', 'missing')",
                );
                listed.sort();
                let _ = done.send((direct, range, listed));
            })
        };
        let found = finished
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("a range read waited for the publication lock");
        release.send(()).expect("release");
        holder.join().expect("holder");
        reader.join().expect("reader");
        assert_eq!(found, (Some(3), vec![3, 4, 5], vec![7, 40]));
    }

    #[test]
    fn unfenced_range_reads_find_every_committed_row_across_checkpoints() {
        use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
        let (_directory, runtime, _options) = fixture();
        let inserted = Arc::new(AtomicI64::new(100));
        let stop = Arc::new(AtomicBool::new(false));
        let readers: Vec<_> = (0..2)
            .map(|_| {
                let runtime = runtime.clone();
                let inserted = Arc::clone(&inserted);
                let stop = Arc::clone(&stop);
                std::thread::spawn(move || {
                    let mut reads = 0usize;
                    while !stop.load(Ordering::SeqCst) {
                        let upto = inserted.load(Ordering::SeqCst);
                        if upto == 100 {
                            std::thread::yield_now();
                            continue;
                        }
                        let low = (upto - 6).max(100);
                        let filter = Filter::Between {
                            field: FieldRef::column("ordered_rows", "id"),
                            low: Value::Integer(low),
                            high: Value::Integer(upto - 1),
                        };
                        let expected = usize::try_from(upto - low).expect("count");
                        if let Some(candidates) = runtime
                            .index_store_ref()
                            .paged_btree_lookup("ordered_rows", &filter)
                            .expect("range lookup")
                        {
                            assert!(
                                candidates.len() >= expected,
                                "rows {low}..{upto} committed, {} found",
                                candidates.len()
                            );
                        }
                        reads += 1;
                    }
                    reads
                })
            })
            .collect();
        for id in 100..140 {
            runtime.exec(&format!(
                "INSERT INTO ordered_rows (id, label, payload) VALUES ({id}, 'key-{id}', 'p')"
            ));
            inserted.store(id + 1, Ordering::SeqCst);
            if id % 4 == 3 {
                runtime.checkpoint().expect("checkpoint");
            }
        }
        stop.store(true, Ordering::SeqCst);
        for reader in readers {
            assert!(reader.join().expect("reader") > 0);
        }
        let mut all = ids(
            &runtime,
            "SELECT id FROM ordered_rows WHERE id BETWEEN 100 AND 139",
        );
        all.sort();
        assert_eq!(all, (100..140).collect::<Vec<_>>());
    }

    fn numbers(rows: i64) -> (tempfile::TempDir, RedDBRuntime, RedDBOptions) {
        let directory = tempfile::tempdir().expect("numbers");
        let options = RedDBOptions::persistent(directory.path().join("numbers.rdb"))
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true);
        let runtime = RedDBRuntime::with_options(options.clone()).expect("numbers");
        for sql in [
            "SET CONFIG runtime.result_cache.enabled = false",
            "CREATE TABLE numbers (id INTEGER, v INTEGER)",
            "CREATE INDEX numbers_v ON numbers (v) USING BTREE",
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        add_numbers(&runtime, 0..rows);
        (directory, runtime, options)
    }

    fn add_numbers(runtime: &RedDBRuntime, rows: std::ops::Range<i64>) {
        let rows: Vec<String> = rows.map(|id| format!("({id}, {id})")).collect();
        for rows in rows.chunks(1000) {
            let sql = format!("INSERT INTO numbers (id, v) VALUES {}", rows.join(", "));
            runtime.exec(&sql);
        }
    }

    fn v_between(low: i64, high: i64) -> Filter {
        Filter::Between {
            field: FieldRef::column("numbers", "v"),
            low: Value::Integer(low),
            high: Value::Integer(high),
        }
    }

    fn v_in(values: std::ops::Range<i64>) -> Filter {
        Filter::In {
            field: FieldRef::column("numbers", "v"),
            values: values.map(Value::Integer).collect(),
        }
    }

    fn named(runtime: &RedDBRuntime, filter: &Filter) -> (Option<usize>, Option<usize>) {
        let store = runtime.index_store_ref();
        let (narrow, _) = store
            .paged_btree_lookup_for_query("numbers", filter, &[])
            .expect("narrow lookup");
        let wide = store
            .paged_btree_wide_lookup("numbers", filter)
            .expect("wide lookup");
        (narrow.map(|ids| ids.len()), wide.map(|ids| ids.len()))
    }

    fn sorted_ids(runtime: &RedDBRuntime, sql: &str) -> Vec<i64> {
        let mut found = ids(runtime, sql);
        found.sort_unstable();
        found
    }

    #[test]
    fn b610_a_range_uses_its_index_before_the_first_checkpoint() {
        use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
        let (_directory, runtime, options) = numbers(0);
        runtime.flush().expect("checkpoint without rows");
        add_numbers(&runtime, 0..1000);
        assert_eq!(named(&runtime, &v_between(10, 19)).0, Some(10));
        assert_eq!(named(&runtime, &v_in(10..20)).0, Some(10));

        set_current_connection_id(61003);
        for sql in [
            "DELETE FROM numbers WHERE id = 10",
            "UPDATE numbers SET v = 5000 WHERE id = 11",
            "BEGIN",
            "INSERT INTO numbers (id, v) VALUES (2000, 12)",
            "UPDATE numbers SET v = 6000 WHERE id = 12",
            "DELETE FROM numbers WHERE id = 13",
            "ROLLBACK",
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        clear_current_connection_id();
        let verify = |runtime: &RedDBRuntime, when: &str| {
            assert!(
                named(runtime, &v_between(10, 19)).0.is_some(),
                "{when}: the index did not answer"
            );
            for (condition, expected) in [
                ("v BETWEEN 10 AND 19", (12..20).collect::<Vec<_>>()),
                ("v >= 5000", vec![11]),
                ("v IN (10, 11, 12, 5000, 6000)", vec![11, 12]),
            ] {
                let sql = format!("SELECT id FROM numbers WHERE {condition}");
                assert_eq!(sorted_ids(runtime, &sql), expected, "{when}: {sql}");
            }
        };
        verify(&runtime, "before the checkpoint");
        runtime.flush().expect("checkpoint");
        verify(&runtime, "after the checkpoint");
        runtime.exec("INSERT INTO numbers (id, v) VALUES (3000, 14)");
        runtime.exec("CREATE INDEX numbers_id ON numbers (id) USING BTREE");
        let sql = "SELECT id FROM numbers WHERE id BETWEEN 995 AND 3000";
        assert_eq!(sorted_ids(&runtime, sql), [995, 996, 997, 998, 999, 3000]);
        runtime.exec("DELETE FROM numbers WHERE id = 3000");
        drop(runtime);
        verify(
            &RedDBRuntime::with_options(options).expect("reopen"),
            "after a restart",
        );
    }

    #[test]
    fn b850_a_range_uses_its_index_after_a_rolled_back_insert_is_removed() {
        use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
        let (_directory, mut runtime, options) = numbers(0);
        drop(runtime.background_tasks.take());
        add_numbers(&runtime, 0..1000);
        let rolled_back = |runtime: &RedDBRuntime, id: i64, v: i64| {
            set_current_connection_id(85001);
            for sql in [
                "BEGIN".to_string(),
                format!("INSERT INTO numbers (id, v) VALUES ({id}, {v})"),
                "ROLLBACK".to_string(),
            ] {
                runtime.execute_query(&sql).expect(&sql);
            }
            clear_current_connection_id();
        };
        let clean_up = |runtime: &RedDBRuntime, low: i64, when: &str| {
            let range = v_between(low, low + 9);
            assert_eq!(named(runtime, &range).0, Some(11), "{when}: the extra row");
            for _ in 0..200 {
                runtime.try_reclaim_history_tick();
                if named(runtime, &range).0 != Some(11) {
                    break;
                }
            }
            let sql = format!(
                "SELECT id FROM numbers WHERE v BETWEEN {low} AND {}",
                low + 9
            );
            let expected: Vec<_> = (low..low + 10).collect();
            assert_eq!(sorted_ids(runtime, &sql), expected, "{when}: {sql}");
            assert_eq!(named(runtime, &range).0, Some(10), "{when}: after cleanup");
        };
        rolled_back(&runtime, 2000, 12);
        clean_up(&runtime, 10, "entry in memory");
        rolled_back(&runtime, 2001, 32);
        runtime.flush().expect("checkpoint with the extra row");
        clean_up(&runtime, 30, "entry on disk");
        runtime.exec("INSERT INTO numbers (id, v) VALUES (3000, 32)");
        let verify = |runtime: &RedDBRuntime, when: &str| {
            let sql = "SELECT id FROM numbers WHERE v BETWEEN 30 AND 39";
            let mut expected: Vec<_> = (30..40).collect();
            expected.push(3000);
            assert_eq!(sorted_ids(runtime, sql), expected, "{when}");
            assert_eq!(named(runtime, &v_between(30, 39)).0, Some(11), "{when}");
        };
        verify(&runtime, "before the checkpoint");
        runtime.flush().expect("checkpoint");
        verify(&runtime, "after the checkpoint");
        drop(runtime);
        verify(
            &RedDBRuntime::with_options(options).expect("reopen"),
            "after a restart",
        );
    }

    #[test]
    fn b610_ranges_find_every_row_during_the_first_checkpoint() {
        use std::sync::atomic::{AtomicBool, Ordering};
        for _ in 0..5 {
            let (_directory, runtime, _options) = numbers(400);
            let stop = Arc::new(AtomicBool::new(false));
            let readers: Vec<_> = (0..2)
                .map(|_| {
                    let (runtime, stop) = (runtime.clone(), Arc::clone(&stop));
                    std::thread::spawn(move || {
                        let mut reads = 0usize;
                        while reads == 0 || !stop.load(Ordering::SeqCst) {
                            let (narrow, wide) = named(&runtime, &v_between(100, 109));
                            for found in [narrow, wide].into_iter().flatten() {
                                assert_eq!(found, 10);
                            }
                            reads += 1;
                        }
                    })
                })
                .collect();
            runtime.checkpoint().expect("first checkpoint");
            stop.store(true, Ordering::SeqCst);
            for reader in readers {
                reader.join().expect("reader");
            }
            assert_eq!(named(&runtime, &v_between(100, 109)).0, Some(10));
        }
    }

    #[test]
    fn b610_a_wide_range_uses_its_index() {
        let (_directory, runtime, options) = numbers(2000);
        let verify = |runtime: &RedDBRuntime, when: &str| {
            assert_eq!(
                named(runtime, &v_between(100, 299)),
                (None, Some(200)),
                "{when}: a tenth of the rows"
            );
            assert_eq!(
                named(runtime, &v_between(100, 699)),
                (None, None),
                "{when}: almost a third of the rows"
            );
        };
        verify(&runtime, "before the first checkpoint");
        runtime.flush().expect("checkpoint");
        verify(&runtime, "after the checkpoint");
        drop(runtime);

        let runtime = open(&options);
        runtime.exec("SET CONFIG runtime.result_cache.enabled = false");
        deny_scan_table(&runtime, "numbers");
        verify(&runtime, "after a restart");
        let range = "SELECT id FROM numbers WHERE v BETWEEN 100 AND 299";
        let expected: Vec<i64> = (100..300).collect();
        assert_eq!(sorted_ids(&runtime, range), expected);
        assert_eq!(ids(&runtime, &format!("{range} ORDER BY v")), expected);
        assert_eq!(
            sorted_ids(&runtime, &format!("{range} AND id >= 290")),
            (290..300).collect::<Vec<_>>()
        );
        let accounting = runtime.memory_accounting();
        let available = accounting.budget().resolved_bytes - accounting.total_used_bytes();
        let _pressure = runtime
            .try_reserve_query_buffer((available - 1024) as usize)
            .expect("memory pressure");
        let wide = runtime
            .index_store_ref()
            .paged_btree_wide_lookup("numbers", &v_between(100, 299));
        assert!(wide.expect("no error").is_none());
    }

    #[test]
    fn b610_a_long_list_uses_an_index() {
        let (_directory, runtime, _options) = numbers(12_800);
        for when in ["before the first checkpoint", "after the checkpoint"] {
            assert_eq!(named(&runtime, &v_in(0..64)).0, Some(64), "{when}");
            assert_eq!(named(&runtime, &v_in(0..150)), (None, Some(150)), "{when}");
            assert_eq!(named(&runtime, &v_in(0..250)), (None, None), "{when}");
            for method in ["BTREE", "HASH"] {
                for values in [150, 250] {
                    let list: Vec<String> = (0..values).map(|v| v.to_string()).collect();
                    let sql = format!("SELECT id FROM numbers WHERE v IN ({})", list.join(", "));
                    assert_eq!(
                        sorted_ids(&runtime, &sql),
                        (0..values).collect::<Vec<_>>(),
                        "{when}, {method}"
                    );
                }
                if method == "BTREE" {
                    runtime.exec("CREATE INDEX numbers_hash ON numbers (v) USING HASH");
                } else {
                    runtime.exec("DROP INDEX numbers_hash ON numbers");
                }
            }
            runtime.flush().expect("checkpoint");
        }
    }

    fn document_range_fixture() -> (tempfile::TempDir, RedDBRuntime) {
        let directory = tempfile::tempdir().unwrap();
        let options = RedDBOptions::persistent(directory.path().join("ranges.rdb"))
            .with_memory_budget(64 * 1024 * 1024)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .unwrap();
        let seed = RedDBRuntime::with_options(options.clone()).unwrap();
        seed.exec("CREATE DOCUMENT range_docs");
        seed.exec("CREATE INDEX range_score ON range_docs (score) USING BTREE");
        let mut state = 0x3141_5926_5358_9793u64;
        let payload: String = (0..14 * 1024)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                char::from(b'A' + (state % 26) as u8)
            })
            .collect();
        for score in 0..64 {
            seed.exec(&format!(
                r#"INSERT INTO range_docs DOCUMENT VALUES ({{"score":{score},"payload":"{payload}"}})"#
            ));
        }
        seed.flush().unwrap();
        drop(seed);
        let runtime = open(&options);
        runtime.exec("SET CONFIG runtime.result_cache.enabled = false");
        deny_scan_table(&runtime, "range_docs");
        (directory, runtime)
    }

    #[test]
    fn b147b_document_comparisons_reuse_only_complete_batches() {
        use crate::storage::memory_pools::MemoryPool;
        let (_directory, runtime) = document_range_fixture();
        let accounting = runtime.memory_accounting();
        let before = accounting.used_bytes(MemoryPool::QueryBuffers);
        for (predicate, expected, fetches) in [
            ("< 12", 0..12, 12),
            ("<= 11", 0..12, 12),
            ("> 51", 52..64, 12),
            (">= 52", 52..64, 12),
            ("< 60", 0..60, 120),
            (">= 20 AND score < 32", 20..32, 12),
            ("> 19 AND score <= 31", 20..32, 12),
            ("= 40", 40..41, 1),
        ] {
            let sql = format!("SELECT score FROM range_docs WHERE score {predicate}");
            POINT_FETCHES.set(0);
            let result = runtime.exec(&sql);
            let mut scores = result
                .result
                .records
                .iter()
                .map(|row| match row.get("score") {
                    Some(Value::Integer(n) | Value::BigInt(n)) => *n,
                    other => panic!("unexpected score {other:?}"),
                })
                .collect::<Vec<_>>();
            scores.sort_unstable();
            assert_eq!(scores, expected.collect::<Vec<_>>(), "{sql}");
            assert_eq!(POINT_FETCHES.get(), fetches, "{sql}");
            drop(result);
            assert_eq!(accounting.used_bytes(MemoryPool::QueryBuffers), before);
        }
    }

    #[test]
    fn b147b_document_ranges_discard_retired_and_unaffordable_batches() {
        use crate::storage::memory_pools::MemoryPool;
        use reddb_rql::ast::CompareOp;
        let (_directory, runtime) = document_range_fixture();
        let filter = Filter::Compare {
            field: FieldRef::column("range_docs", "score"),
            op: CompareOp::Lt,
            value: Value::Integer(12),
        };
        let store = runtime.index_store_ref();
        let (provider, _) = store
            .paged_btree_choices("range_docs", &filter)
            .pop()
            .unwrap();
        let accounting = runtime.memory_accounting();
        let before = accounting.used_bytes(MemoryPool::QueryBuffers);
        let lookup = || {
            let mut batch = None;
            let (ids, _) = store
                .paged_btree_lookup_with_rows("range_docs", &filter, &[], Some(&mut batch))
                .unwrap();
            let ids = ids.expect("selective document range");
            assert_eq!(ids.len(), 12);
            (ids.iter().copied().collect::<Vec<_>>(), batch)
        };
        RETIRE_ON_FETCH.set(Some(provider));
        POINT_FETCHES.set(0);
        let (expected, batch) = lookup();
        let batch = batch.expect("reuse the fresh generation");
        assert_eq!(POINT_FETCHES.get(), 24);
        let retained: usize = batch
            .rows
            .iter()
            .map(crate::storage::unified::memory_size::entity_bytes)
            .sum();
        assert!(retained > super::RANGE_REUSE_BYTES);
        assert!(retained <= super::DOCUMENT_RANGE_REUSE_BYTES);
        assert!(batch
            .rows
            .iter()
            .map(|row| row.id)
            .eq(expected.iter().copied()));
        assert_eq!(
            accounting.used_bytes(MemoryPool::QueryBuffers) - before,
            512 * 1024
        );
        drop(batch);
        assert_eq!(accounting.used_bytes(MemoryPool::QueryBuffers), before);
        let available = accounting.budget().resolved_bytes - accounting.total_used_bytes();
        let pressure = runtime
            .try_reserve_query_buffer((available - 640 * 1024) as usize)
            .unwrap();
        let (actual, batch) = lookup();
        assert_eq!(actual, expected);
        assert!(batch.is_none());
        drop(pressure);
        assert_eq!(accounting.used_bytes(MemoryPool::QueryBuffers), before);
    }

    #[test]
    fn b123_between_reuses_only_complete_bounded_paged_batches() {
        let (_directory, runtime, _options) = fixture();
        runtime.exec("SET CONFIG runtime.result_cache.enabled = false");
        deny_scan(&runtime);
        POINT_FETCHES.set(0);
        let mut covered = ids(
            &runtime,
            "SELECT id FROM ordered_rows WHERE id BETWEEN 3 AND 5",
        );
        covered.sort_unstable();
        assert_eq!(covered, vec![3, 4, 5]);
        assert_eq!(
            POINT_FETCHES.get(),
            0,
            "covering SELECT id should avoid heap fetches"
        );
        for (end, expected_fetches) in [(5, 3), (8, 12)] {
            POINT_FETCHES.set(0);
            let sql = format!("SELECT id, payload FROM ordered_rows WHERE id BETWEEN 3 AND {end}");
            let mut found = ids(&runtime, &sql);
            found.sort_unstable();
            assert_eq!(found, (3..=end).collect::<Vec<_>>());
            assert_eq!(POINT_FETCHES.get(), expected_fetches, "{sql}");
        }
        for (filter, expected, expected_fetches) in [
            ("id >= 3 AND id < 6", vec![3, 4, 5], 3),
            ("id < 3", vec![0, 1, 2], 3),
            ("label = 'key-04'", vec![4], 1),
            ("label LIKE 'key-3%'", vec![30, 31], 2),
            ("id >= 3 AND id < 6 AND payload <> 'x'", vec![3, 4, 5], 3),
            ("id >= 3 AND id < 6 AND payload = 'x'", vec![], 3),
            ("label LIKE 'key-0%'", (0..10).collect(), 20),
        ] {
            POINT_FETCHES.set(0);
            let sql = format!("SELECT id, payload FROM ordered_rows WHERE {filter}");
            let mut found = ids(&runtime, &sql);
            found.sort_unstable();
            assert_eq!(found, expected, "{sql}");
            assert_eq!(POINT_FETCHES.get(), expected_fetches, "{sql}");
        }
        assert_eq!(ids(&runtime, "SELECT id FROM ordered_rows WHERE id BETWEEN 3 AND 5 ORDER BY id DESC LIMIT 1 OFFSET 1"), [4]);
        assert_eq!(
            ids(
                &runtime,
                "SELECT id FROM ordered_rows WHERE id BETWEEN 3 AND 5 AND label = 'key-04'"
            ),
            [4]
        );
        let cancel = crate::runtime::query_budget::RequestCancellation::new();
        let _scope = cancel.install();
        cancel.cancel();
        let result = runtime.execute_query("SELECT id FROM ordered_rows WHERE id BETWEEN 3 AND 5");
        assert!(result.is_err(), "cancelled range must not publish rows");
    }

    #[test]
    fn b123_between_retries_a_generation_change_during_hydration() {
        let (_directory, runtime, _options) = fixture();
        deny_scan(&runtime);
        let filter = Filter::Between {
            field: FieldRef::column("ordered_rows", "id"),
            low: Value::Integer(3),
            high: Value::Integer(5),
        };
        let store = runtime.index_store_ref();
        let (provider, _) = store
            .paged_btree_choices("ordered_rows", &filter)
            .pop()
            .unwrap();
        RETIRE_ON_FETCH.set(Some(provider));
        POINT_FETCHES.set(0);
        let mut batch = None;
        let (ids, _) = store
            .paged_btree_lookup_with_rows("ordered_rows", &filter, &[], Some(&mut batch))
            .unwrap();
        let ids = ids.expect("selective range");
        let batch = batch.expect("second attempt must stage its own rows");
        assert_eq!(
            POINT_FETCHES.get(),
            6,
            "discard the invalidated three-row attempt"
        );
        assert_eq!(ids.len(), 3);
        assert!(batch.rows.iter().map(|row| row.id).eq(ids.iter().copied()));
    }

    #[test]
    fn b123_sparse_between_preserves_masking_snapshots_and_expiry() {
        use crate::runtime::execution_context::{
            clear_current_auth_identity, set_current_auth_identity,
        };
        let directory = tempfile::tempdir().unwrap();
        let options = RedDBOptions::persistent(directory.path().join("sparse.rdb"))
            .with_memory_budget(64 * 1024 * 1024)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .unwrap();
        let runtime = RedDBRuntime::with_options(options.clone()).unwrap();
        runtime.exec("CREATE TABLE sparse_items (id INT, score INT, note TEXT MASKED WITH REDACT) WITH TTL 3600 s");
        runtime.exec("CREATE INDEX score_idx ON sparse_items (score) USING BTREE");
        let values = (0..96)
            .map(|i| format!("({i}, {}, 'private')", if i % 31 == 0 { 7 } else { 42 }))
            .collect::<Vec<_>>()
            .join(",");
        runtime.exec(&format!(
            "INSERT INTO sparse_items (id, score, note) VALUES {values}"
        ));
        let sql = "SELECT id FROM sparse_items WHERE score BETWEEN 6 AND 8 ORDER BY id";
        let expected = [0, 31, 62, 93];
        assert_eq!(ids(&runtime, sql), expected);
        runtime.checkpoint().unwrap();
        drop(runtime);
        let runtime = open(&options);
        runtime.exec("SET CONFIG runtime.result_cache.enabled = false");
        assert_eq!(ids(&runtime, sql), expected);
        {
            struct ClearIdentity;
            impl Drop for ClearIdentity {
                fn drop(&mut self) {
                    clear_current_auth_identity();
                }
            }
            let _identity = ClearIdentity;
            set_current_auth_identity("reader".into(), crate::auth::Role::Read);
            let rows = runtime.exec("SELECT note FROM sparse_items WHERE score BETWEEN 6 AND 8");
            assert_eq!(rows.result.records.len(), expected.len());
            assert!(rows
                .result
                .records
                .iter()
                .all(|row| row.get("note") == Some(&Value::text("REDACTED"))));
        }
        runtime.exec("BEGIN");
        runtime.exec("UPDATE sparse_items SET score = 9 WHERE id = 31");
        assert_eq!(ids(&runtime, sql), [0, 62, 93]);
        runtime.exec("ROLLBACK");
        assert_eq!(ids(&runtime, sql), expected);
        runtime.exec("DELETE FROM sparse_items WHERE id = 62");
        assert_eq!(ids(&runtime, sql), [0, 31, 93]);
        let batch = crate::runtime::retention_sweeper::DISK_RESIDENT_SWEEPER_BATCH;
        for _ in 0..96usize.div_ceil(batch) + 1 {
            if runtime.sweep_individual_ttl_tick_at(batch, u64::MAX) == 0 {
                break;
            }
        }
        assert!(ids(&runtime, sql).is_empty());
        assert!(ids(&runtime, "SELECT id FROM sparse_items").is_empty());
    }

    #[test]
    fn a_range_with_no_key_between_its_bounds_finds_no_rows() {
        let (_directory, runtime, _options) = fixture();
        runtime.exec("INSERT INTO ordered_rows (id, label, payload) VALUES (40, 'key-40', 'new')");
        assert!(ids(
            &runtime,
            "SELECT id FROM ordered_rows WHERE id BETWEEN 5 AND 3"
        )
        .is_empty());
        assert!(ids(
            &runtime,
            "SELECT id FROM ordered_rows WHERE id >= 9 AND id <= 2"
        )
        .is_empty());
    }

    #[test]
    fn later_sql_writes_remain_searchable_after_an_older_index_cut_is_retired() {
        let (_directory, runtime, _options) = fixture();
        let cut = runtime.index_store_ref().paged_btree_checkpoint();
        for stmt in [
            "UPDATE ordered_rows SET id = 40 WHERE id = 1",
            "DELETE FROM ordered_rows WHERE id = 2",
            "INSERT INTO ordered_rows (id, label, payload) VALUES (50, 'new', 'new')",
        ] {
            runtime.execute_query(stmt).expect(stmt);
        }
        drop(cut.publish(&Default::default()));
        for key in [40, 50] {
            let filter = Filter::Between {
                field: FieldRef::column("ordered_rows", "id"),
                low: Value::Integer(key),
                high: Value::Integer(key),
            };
            let candidates = runtime
                .index_store_ref()
                .paged_btree_lookup("ordered_rows", &filter)
                .expect("index lookup")
                .expect("ordered index must answer without a scan");
            assert_eq!(candidates.len(), 1, "missing key {key}");
        }
        assert_eq!(
            ids(
                &runtime,
                "SELECT id FROM ordered_rows WHERE id >= 40 ORDER BY id"
            ),
            [40, 50]
        );
        assert!(ids(
            &runtime,
            "SELECT id FROM ordered_rows WHERE id BETWEEN 1 AND 2"
        )
        .is_empty());
    }

    #[test]
    fn checkpoint_keeps_index_changes_after_its_cut() {
        let mut overlay = super::OverlayBtree::default();
        let ids = [1, 2, 3, 4, 5].map(EntityId::new);
        for id in ids[..3].iter().copied() {
            overlay.insert(vec![1], id);
        }
        let cut = overlay.revision;
        overlay.remove(ids[1]);
        overlay.insert(vec![2], ids[2]);
        overlay.insert(vec![2], ids[3]);
        overlay.insert(vec![super::SCAN_REQUIRED], ids[4]);

        assert!(overlay
            .retire_through(cut, crate::storage::unified::hash_index::DeferredRows::None)
            .is_none());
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
        drop(overlay.retire_through(
            next,
            crate::storage::unified::hash_index::DeferredRows::None,
        ));
        assert_eq!(overlay.memory_bytes(), 0);
        overlay.insert(vec![3], ids[0]);
        assert!(overlay
            .retire_through(
                next,
                crate::storage::unified::hash_index::DeferredRows::None
            )
            .is_none());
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
            let key = match next() % 5 {
                0 => vec![super::SCAN_REQUIRED],
                _ => vec![b'k'; 2 + (next() % 24) as usize],
            };
            match next() % 3 {
                0 | 1 => overlay.insert(key, id),
                _ => overlay.remove(id),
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
        let (_directory, runtime, options) = fixture();
        for id in 100..400 {
            runtime.exec_params(
                "INSERT INTO ordered_rows (id, label, payload) VALUES ($1, $2, $3)",
                &[
                    Value::Integer(id),
                    Value::text("bulk"),
                    Value::text("payload"),
                ],
            );
        }
        runtime.flush().expect("checkpoint");
        drop(runtime);
        let runtime = open(&options);
        let bulk = "SELECT id FROM ordered_rows WHERE label = 'bulk' ORDER BY id";
        let one = "SELECT id FROM ordered_rows WHERE label = 'key-05' ORDER BY id";
        assert_eq!(ids(&runtime, bulk), (100..400).collect::<Vec<_>>());
        assert_eq!(ids(&runtime, one), vec![5]);
        let label = |value: &str| Filter::Compare {
            field: FieldRef::column("ordered_rows", "label"),
            op: reddb_rql::ast::CompareOp::Eq,
            value: Value::text(value),
        };
        let lookup = |value: &str| {
            runtime
                .index_store_ref()
                .paged_btree_lookup("ordered_rows", &label(value))
                .expect("lookup")
                .map(|candidates| candidates.len())
        };
        assert_eq!(lookup("key-05"), Some(1));
        assert_eq!(lookup("bulk"), None);
        let store = runtime.db().store();
        let publication = store.vault_publication_lock.lock();
        let (done, result) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                done.send(lookup("bulk")).expect("broad range");
                assert_eq!(lookup("key-05"), Some(1));
            });
            let broad = result.recv_timeout(std::time::Duration::from_secs(5));
            drop(publication);
            assert_eq!(broad.expect("broad probe waited for publication"), None);
        });
    }

    #[test]
    fn a_declined_index_gives_way_to_one_that_bounds_another_column() {
        let (_directory, runtime, options) = fixture();
        runtime
            .exec("CREATE TABLE windows (id INTEGER, owner TEXT, opened INTEGER, closed INTEGER)");
        runtime.exec("CREATE INDEX windows_opened ON windows (owner, opened) USING BTREE");
        runtime.exec("CREATE INDEX windows_closed ON windows (owner, closed) USING BTREE");
        for id in 0..300 {
            runtime.exec_params(
                "INSERT INTO windows (id, owner, opened, closed) VALUES ($1, 'primary', $2, $3)",
                &[
                    Value::Integer(id),
                    Value::Integer(id * 10),
                    Value::Integer(id * 10 + 10),
                ],
            );
        }
        runtime.flush().expect("checkpoint");
        drop(runtime);
        let runtime = open(&options);
        let compare = |column: &str, op, value| Filter::Compare {
            field: FieldRef::column("windows", column),
            op,
            value,
        };
        use reddb_rql::ast::CompareOp::{Eq, Gt, Lt};
        let overlap = Filter::And(
            Box::new(compare("owner", Eq, Value::text("primary"))),
            Box::new(Filter::And(
                Box::new(compare("opened", Lt, Value::Integer(3010))),
                Box::new(compare("closed", Gt, Value::Integer(2990))),
            )),
        );
        let candidates = runtime
            .index_store_ref()
            .paged_btree_lookup("windows", &overlap)
            .expect("lookup")
            .expect("the index on the closing bound answers");
        assert_eq!(candidates.len(), 1);
        assert_eq!(
            ids(
                &runtime,
                "SELECT id FROM windows WHERE owner = 'primary' AND opened < 3010 AND closed > 2990"
            ),
            vec![299]
        );
    }

    #[test]
    fn statements_do_not_queue_behind_the_publication_fence() {
        let (_directory, runtime, _options) = fixture();
        let statements = [
            "SELECT 1",
            "SELECT id FROM ordered_rows WHERE payload = 'absent'",
        ];
        runtime.exec("SELECT 2");
        let store = runtime.db().store();
        let (held, holding) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::channel::<()>();
        let (done, finished) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            let store = &store;
            scope.spawn(move || {
                let _publication = store.vault_publication_lock.lock();
                held.send(()).expect("fence taken");
                released.recv().expect("fence released");
            });
            holding.recv().expect("fence held");
            let runtime = &runtime;
            scope.spawn(move || {
                for sql in statements {
                    runtime.execute_query(sql).expect(sql);
                }
                done.send(()).expect("statements finished");
            });
            let outcome = finished.recv_timeout(std::time::Duration::from_secs(20));
            release.send(()).expect("release the fence");
            outcome.expect("a statement waited for the publication fence");
        });
    }

    #[test]
    fn one_walk_after_a_restart_finds_the_live_version_of_every_row() {
        let (_directory, runtime, options) = fixture();
        for id in 1..=4 {
            runtime.exec(&format!(
                "UPDATE ordered_rows SET payload = 'second' WHERE id = {id}"
            ));
        }
        runtime.flush().expect("checkpoint");
        drop(runtime);
        let runtime = open(&options);
        runtime.exec("UPDATE ordered_rows SET payload = 'third' WHERE id = 1");
        deny_scan(&runtime);
        for id in 2..=4 {
            runtime.exec(&format!(
                "UPDATE ordered_rows SET payload = 'third' WHERE id = {id}"
            ));
        }
    }

    #[test]
    fn maintenance_removal_does_not_queue_behind_a_walk_of_the_collection() {
        use std::time::{Duration, Instant};

        let (_directory, runtime, _options) = fixture();
        let store = runtime.db().store();
        let manager = store.get_collection("ordered_rows").expect("collection");
        assert!(manager.has_backing(), "the walk must use the on-disk base");
        let mut ids = Vec::new();
        manager
            .try_for_each_entity(usize::MAX, |entity| {
                ids.push(entity.id);
                true
            })
            .expect("row ids");
        let victim = ids[0];
        let (walking, started) = std::sync::mpsc::channel();
        let (finish, finished) = std::sync::mpsc::channel::<()>();
        std::thread::scope(|scope| {
            let walk = &manager;
            scope.spawn(move || {
                let mut reported = false;
                walk.try_for_each_entity(usize::MAX, |_| {
                    if !reported {
                        reported = true;
                        walking.send(()).expect("walk started");
                        finished
                            .recv_timeout(Duration::from_secs(30))
                            .expect("walk released");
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
        let removed = store
            .delete_batch_between_walks("ordered_rows", &[victim])
            .expect("maintenance removal");
        assert_eq!(removed, vec![victim]);
    }

    #[test]
    fn opening_the_store_does_not_checkpoint_for_an_index_a_user_declared() {
        let (_directory, runtime, options) = fixture();
        let compare = |column: &str, value| Filter::Compare {
            field: FieldRef::column("ordered_rows", column),
            op: reddb_rql::ast::CompareOp::Eq,
            value,
        };
        let pair = Filter::And(
            Box::new(compare("label", Value::text("key-05"))),
            Box::new(compare("id", Value::Integer(5))),
        );
        let lookup = |runtime: &RedDBRuntime| {
            runtime
                .index_store_ref()
                .paged_btree_lookup("ordered_rows", &pair)
                .expect("lookup")
                .map(|candidates| candidates.len())
        };
        runtime
            .execute_query("CREATE INDEX ordered_label_id ON ordered_rows (label, id) USING BTREE")
            .expect("declare");
        assert!(runtime
            .db()
            .store()
            .secondary_index_root("ordered_rows", "ordered_label_id")
            .is_some());
        assert_eq!(lookup(&runtime), Some(1));
        runtime
            .db()
            .store()
            .rebuild_secondary_indices_on_next_checkpoint("ordered_rows", &["ordered_label_id"]);
        runtime
            .db()
            .store()
            .flush_paged_registry()
            .expect("persist missing optional index");
        drop(runtime);

        let runtime = open(&options);
        assert_eq!(
            runtime
                .db()
                .store()
                .secondary_index_root("ordered_rows", "ordered_label_id"),
            None
        );
        assert_eq!(
            ids(
                &runtime,
                "SELECT id FROM ordered_rows WHERE label = 'key-05' AND id = 5"
            ),
            vec![5]
        );
        runtime.flush().expect("checkpoint");
        assert!(runtime
            .db()
            .store()
            .secondary_index_root("ordered_rows", "ordered_label_id")
            .is_some());
        assert_eq!(lookup(&runtime), Some(1));
    }

    #[test]
    fn paged_btree_prepared_restore_and_ranges_never_scan_source() {
        let (_directory, runtime, options) = fixture();
        drop(runtime);
        let runtime = open(&options);
        deny_scan(&runtime);
        runtime
            .rebuild_runtime_indexes_for_table("ordered_rows")
            .expect("prepared metadata-only BTREE restore");
        assert_eq!(
            runtime.index_store_ref().sorted.memory_bytes(),
            0,
            "no resident sorted postings"
        );
        for (predicate, expected) in [
            ("id BETWEEN 9 AND 12", vec![9, 10, 11, 12]),
            ("id > 28", vec![29, 30, 31]),
            ("id >= 30", vec![30, 31]),
            ("id < 2", vec![0, 1]),
            ("id <= 1", vec![0, 1]),
            ("label BETWEEN 'key-09' AND 'key-12'", vec![9, 10, 11, 12]),
        ] {
            assert_eq!(
                ids(
                    &runtime,
                    &format!("SELECT id FROM ordered_rows WHERE {predicate} ORDER BY id")
                ),
                expected
            );
        }
    }
    #[test]
    fn paged_btree_overlay_unique_rollback_and_checkpoint_preserve_results() {
        let (_directory, runtime, options) = fixture();
        for sql in [
            "UPDATE ordered_rows SET id = 40 WHERE id = 1",
            "DELETE FROM ordered_rows WHERE id = 2",
            "INSERT INTO ordered_rows (id, label, payload) VALUES (50, 'new', 'new')",
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        let expected: Vec<_> = std::iter::once(0).chain(3..32).chain([40, 50]).collect();
        assert_eq!(
            ids(
                &runtime,
                "SELECT id FROM ordered_rows WHERE id >= 0 ORDER BY id"
            ),
            expected
        );
        assert!(runtime
            .execute_query("INSERT INTO ordered_rows (id, label) VALUES (40, 'duplicate')")
            .is_err());
        runtime.exec("BEGIN");
        runtime.exec("UPDATE ordered_rows SET id = 60 WHERE id = 3");
        assert_eq!(
            ids(
                &runtime,
                "SELECT id FROM ordered_rows WHERE id >= 40 ORDER BY id"
            ),
            [40, 50, 60]
        );
        runtime.exec("SAVEPOINT nested");
        runtime.exec("DELETE FROM ordered_rows WHERE id = 40");
        assert_eq!(
            ids(
                &runtime,
                "SELECT id FROM ordered_rows WHERE id >= 40 ORDER BY id"
            ),
            [50, 60]
        );
        runtime.exec("ROLLBACK TO SAVEPOINT nested");
        runtime.exec("ROLLBACK");
        assert_eq!(
            ids(
                &runtime,
                "SELECT id FROM ordered_rows WHERE id >= 0 ORDER BY id"
            ),
            expected
        );
        runtime.flush().expect("rebase");
        drop(runtime);
        let runtime = open(&options);
        deny_scan(&runtime);
        assert_eq!(
            ids(
                &runtime,
                "SELECT id FROM ordered_rows WHERE id >= 0 ORDER BY id"
            ),
            expected
        );
        assert_eq!(ids(&runtime, "SELECT id FROM ordered_rows WHERE id BETWEEN 9 AND 12 ORDER BY id DESC LIMIT 2 OFFSET 1"), [11, 10]);
        assert!(runtime
            .execute_query("INSERT INTO ordered_rows (id, label) VALUES (40, 'duplicate')")
            .is_err());
    }

    #[test]
    fn paged_btree_large_keys_fall_back_without_losing_rows() {
        use super::*;
        let (_directory, runtime, options) = fixture();
        runtime.exec_params(
            "INSERT INTO ordered_rows (id, label) VALUES (80, $1)",
            &[Value::text("z".repeat(2048))],
        );
        let filter = Filter::Compare {
            field: FieldRef::column("ordered_rows", "label"),
            op: CompareOp::Ge,
            value: Value::text("key-30"),
        };
        assert!(runtime
            .index_store_ref()
            .paged_btree_lookup("ordered_rows", &filter)
            .expect("overlay overflow")
            .is_none());
        assert_eq!(
            ids(
                &runtime,
                "SELECT id FROM ordered_rows WHERE label >= 'key-30' ORDER BY id"
            ),
            [30, 31, 80]
        );
        runtime.flush().expect("publish overflow marker");
        drop(runtime);
        let runtime = open(&options);
        assert!(runtime
            .index_store_ref()
            .paged_btree_lookup("ordered_rows", &filter)
            .expect("base overflow")
            .is_none());
        assert_eq!(
            ids(
                &runtime,
                "SELECT id FROM ordered_rows WHERE label >= 'key-30' ORDER BY id"
            ),
            [30, 31, 80]
        );
    }

    #[test]
    fn paged_btree_page_errors_are_authoritative() {
        use crate::storage::engine::{Page, PageType};
        let (_directory, runtime, options) = fixture();
        let store = runtime.db().store();
        let provider = runtime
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
        runtime.exec_err("SELECT id FROM ordered_rows WHERE id BETWEEN 9 AND 12");
        pager.write_page(root, original).expect("restore");
        let read = "SELECT id FROM ordered_rows WHERE id BETWEEN 9 AND 12 ORDER BY id";
        let error = runtime.exec_err(read);
        assert!(
            error.to_string().contains("reopen before further access"),
            "{error}"
        );
        drop(index);
        drop(provider);
        drop(store);
        drop(runtime);
        let runtime = open(&options);
        assert_eq!(ids(&runtime, read), [9, 10, 11, 12]);
    }

    #[test]
    fn paged_btree_dangling_posting_requires_authoritative_scan() {
        let (_directory, runtime, _options) = fixture();
        let filter = Filter::Between {
            field: FieldRef::column("ordered_rows", "id"),
            low: Value::Integer(9),
            high: Value::Integer(9),
        };
        let candidates = runtime
            .index_store_ref()
            .paged_btree_lookup("ordered_rows", &filter)
            .expect("initial lookup")
            .expect("paged provider");
        assert_eq!(candidates.len(), 1);
        let physical_id = candidates[0];
        runtime
            .db()
            .store()
            .get_collection("ordered_rows")
            .expect("ordered rows")
            .delete(physical_id)
            .expect("remove indexed physical row");

        assert!(
            runtime
                .index_store_ref()
                .paged_btree_lookup("ordered_rows", &filter)
                .expect("dangling lookup")
                .is_none(),
            "a posting without its physical entity cannot prove an empty result"
        );
    }

    #[test]
    fn paged_btree_candidate_owner_retains_and_releases_admission() {
        use super::*;
        use crate::storage::memory_pools::MemoryPool;
        let (_directory, runtime, _options) = fixture();
        let filter = Filter::Between {
            field: FieldRef::column("ordered_rows", "id"),
            low: Value::Integer(9),
            high: Value::Integer(12),
        };
        let accounting = runtime.memory_accounting();
        let before = accounting.used_bytes(MemoryPool::QueryBuffers);
        let candidates = runtime
            .index_store_ref()
            .paged_btree_lookup("ordered_rows", &filter)
            .expect("range")
            .expect("provider");
        assert_eq!(candidates.len(), 4);
        let retained = accounting.used_bytes(MemoryPool::QueryBuffers);
        assert!(retained > before);
        assert!(retained - before <= 64 * 1024);
        let mut iterator = candidates.into_iter();
        assert!(iterator.next().is_some());
        assert_eq!(accounting.used_bytes(MemoryPool::QueryBuffers), retained);
        drop(iterator);
        assert_eq!(accounting.used_bytes(MemoryPool::QueryBuffers), before);
        drop(runtime.try_reserve_query_buffer(0).expect("sample"));
        let available = accounting.budget().resolved_bytes - accounting.total_used_bytes();
        let held = runtime
            .try_reserve_query_buffer((available - 16 * 1024) as usize)
            .expect("pressure");
        runtime
            .index_store_ref()
            .paged_btree_lookup("ordered_rows", &filter)
            .expect_err("deny before allocating");
        drop(held);
        assert_eq!(
            ids(
                &runtime,
                "SELECT id FROM ordered_rows WHERE id BETWEEN 9 AND 12 ORDER BY id"
            ),
            [9, 10, 11, 12]
        );
    }

    #[test]
    fn paged_btree_sixteen_clients_retain_bounded_candidates() {
        use super::*;
        use crate::storage::memory_pools::MemoryPool;
        let (_directory, runtime, _options) = fixture();
        let accounting = runtime.memory_accounting();
        let before = accounting.used_bytes(MemoryPool::QueryBuffers);
        let barrier = Arc::new(std::sync::Barrier::new(17));
        let (send, receive) = std::sync::mpsc::channel();
        let mut workers = Vec::new();
        for _ in 0..16 {
            let runtime = runtime.clone();
            let barrier = Arc::clone(&barrier);
            let send = send.clone();
            workers.push(std::thread::spawn(move || {
                let filter = Filter::Between {
                    field: FieldRef::column("ordered_rows", "id"),
                    low: Value::Integer(9),
                    high: Value::Integer(12),
                };
                let candidates = runtime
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
            }));
        }
        let results: Vec<_> = (0..16)
            .map(|_| {
                receive
                    .recv_timeout(std::time::Duration::from_secs(30))
                    .expect("all clients finish admission")
            })
            .collect();
        let retained = accounting.used_bytes(MemoryPool::QueryBuffers) - before;
        barrier.wait();
        for worker in workers {
            worker.join().expect("client");
        }
        for result in results {
            assert_eq!(result.expect("admitted"), Some(4));
        }
        assert!(retained <= 16 * 64 * 1024, "{retained}");
        assert_eq!(accounting.used_bytes(MemoryPool::QueryBuffers), before);
    }

    #[test]
    fn paged_btree_drop_recreate_preserves_new_definition() {
        let (_directory, runtime, options) = fixture();
        runtime.exec("DROP INDEX ordered_id ON ordered_rows");
        assert!(!runtime
            .index_store_ref()
            .paged_btrees
            .read()
            .contains_key(&("ordered_rows".into(), "ordered_id".into())));
        runtime.exec("CREATE INDEX ordered_id ON ordered_rows (label) USING BTREE");
        runtime.exec("INSERT INTO ordered_rows (id, label) VALUES (80, 'key-10')");
        runtime.flush().expect("checkpoint");
        drop(runtime);
        let runtime = open(&options);
        deny_scan(&runtime);
        assert_eq!(
            ids(
                &runtime,
                "SELECT id FROM ordered_rows WHERE label BETWEEN 'key-09' AND 'key-11' ORDER BY id"
            ),
            [9, 10, 11, 80]
        );
    }

    #[test]
    fn like_prefix_reads_the_text_index_and_rechecks_the_upper_bound() {
        let (_directory, runtime, _options) = fixture();
        deny_scan_table(&runtime, "ordered_rows");
        runtime.invalidate_result_cache();
        for (pattern, expected) in [
            ("key-3%", vec![30, 31]),
            ("key-30%", vec![30]),
            ("key-32%", vec![]),
        ] {
            let sql =
                format!("SELECT id FROM ordered_rows WHERE label LIKE '{pattern}' ORDER BY id");
            assert_eq!(ids(&runtime, &sql), expected, "{sql}");
        }
    }

    #[test]
    fn like_prefix_matches_an_unindexed_column_after_edits_and_with_escapes() {
        let (_directory, runtime, _options) = fixture();
        runtime.exec("CREATE TABLE plain_labels (id INTEGER, label TEXT)");
        for table in ["ordered_rows", "plain_labels"] {
            for (i, label) in [r"tag\a", "tag_a", "tag%", "tag", "tah", "TAG", "tagged"]
                .iter()
                .enumerate()
            {
                runtime.exec_params(
                    &format!("INSERT INTO {table} (id, label) VALUES ($1, $2)"),
                    &[Value::Integer(50 + i as i64), Value::text(*label)],
                );
            }
            runtime.exec(&format!(
                "UPDATE {table} SET label = 'tagged' WHERE id = 55"
            ));
            runtime.exec(&format!("DELETE FROM {table} WHERE id = 56"));
        }
        for pattern in [r"tag\%", r"tag\_%", r"tag\%%", "tag_%", "tag%", "tagged%"] {
            let sql = |table: &str| {
                format!(
                "SELECT id FROM {table} WHERE label LIKE '{pattern}' ORDER BY label DESC, id LIMIT 5"
            )
            };
            let expected = ids(&runtime, &sql("plain_labels"));
            assert_eq!(ids(&runtime, &sql("ordered_rows")), expected, "{pattern}");
            if pattern == "tagged%" {
                assert_eq!(expected, [55]);
            }
        }
    }

    #[test]
    fn like_prefix_preserves_unicode_nulls_and_patterns_after_reopening() {
        let (_directory, runtime, options) = fixture();
        runtime.exec(
            "INSERT INTO ordered_rows (id, label) VALUES (32, 'é'), (33, 'école'), (34, 'ê'), (35, NULL), (36, 'École'), (37, 'é%')"
        );
        let check = |db: &RedDBRuntime| {
            for (pattern, expected) in [
                ("é%", vec![32, 33, 37]),
                ("É%", vec![36]),
                ("é_", vec![37]),
                ("%cole", vec![33, 36]),
                ("é%le", vec![33]),
                ("é", vec![32]),
            ] {
                let sql =
                    format!("SELECT id FROM ordered_rows WHERE label LIKE '{pattern}' ORDER BY id");
                assert_eq!(ids(db, &sql), expected, "{sql}");
            }
            assert_eq!(
                ids(db, "SELECT id FROM ordered_rows WHERE label LIKE 'é%' ORDER BY id LIMIT 1 OFFSET 1"),
                [33]
            );
            assert_eq!(
                ids(
                    db,
                    r#"SELECT id FROM ordered_rows WHERE label COLLATE "C" LIKE 'é%' ORDER BY id"#
                ),
                [32, 33, 37]
            );
        };
        check(&runtime);
        runtime.flush().expect("checkpoint");
        drop(runtime);
        check(&open(&options));
    }

    #[test]
    fn a_range_beside_null_keys_uses_the_index_and_coerced_numbers_do_not_change_it() {
        use super::*;
        let (_directory, runtime, options) = fixture();
        runtime.exec("INSERT INTO ordered_rows (id, label) VALUES (80, NULL)");
        let filter = Filter::Compare {
            field: FieldRef::column("ordered_rows", "label"),
            op: CompareOp::Ge,
            value: Value::text("key-30"),
        };
        assert!(runtime
            .index_store_ref()
            .paged_btree_lookup("ordered_rows", &filter)
            .expect("overlay")
            .is_some());
        runtime.flush().expect("checkpoint");
        drop(runtime);
        let runtime = open(&options);
        assert!(runtime
            .index_store_ref()
            .paged_btree_lookup("ordered_rows", &filter)
            .expect("base")
            .is_some());
        assert_eq!(
            ids(
                &runtime,
                "SELECT id FROM ordered_rows WHERE label >= 'key-30' ORDER BY id"
            ),
            [30, 31]
        );
        assert_eq!(
            ids(
                &runtime,
                "SELECT id FROM ordered_rows WHERE id >= 29.0 ORDER BY id"
            ),
            [29, 30, 31, 80]
        );
    }

    fn composite_fixture() -> (tempfile::TempDir, RedDBRuntime, RedDBOptions) {
        let (directory, runtime, options) = fixture();
        for (arity, columns) in [
            (2, "account, id"),
            (3, "account, bucket, id"),
            (5, "account, bucket, category, shard, id"),
        ] {
            runtime.exec(&format!("CREATE TABLE compound_{arity} (account TEXT, bucket INTEGER, category TEXT, shard TEXT, id INTEGER)"));
            let uniqueness = if arity == 2 { "UNIQUE " } else { "" };
            runtime.exec(&format!(
                "CREATE {uniqueness}INDEX compound_key ON compound_{arity} ({columns}) USING BTREE"
            ));
            for account in ["alpha", "alpha-prefix", "beta"] {
                for id in 0..16 {
                    runtime.exec_params(&format!("INSERT INTO compound_{arity} (account, bucket, category, shard, id) VALUES ($1, 1, 'events', 'west', $2)"), &[Value::text(account), Value::Integer(id)]);
                }
            }
        }
        runtime.exec("CREATE INDEX range_only ON compound_3 (id) USING BTREE");
        runtime.flush().expect("persist");
        drop(runtime);
        let runtime = open(&options);
        runtime.flush().expect("prepared roots");
        drop(runtime);
        let runtime = open(&options);
        (directory, runtime, options)
    }

    #[test]
    fn paged_composite_btree_restore_and_prefix_ranges_do_not_scan_source() {
        let (_directory, runtime, _options) = composite_fixture();
        for (arity, prefix) in [
            (2, "account = 'alpha'"),
            (3, "account = 'alpha' AND bucket = 1"),
            (
                5,
                "account = 'alpha' AND bucket = 1 AND category = 'events' AND shard = 'west'",
            ),
        ] {
            let table = format!("compound_{arity}");
            deny_scan_table(&runtime, &table);
            runtime
                .rebuild_runtime_indexes_for_table(&table)
                .expect("prepared compound metadata-only restore");
            for (predicate, expected) in [
                ("id BETWEEN 9 AND 12", vec![9, 10, 11, 12]),
                ("id > 13", vec![14, 15]),
                ("id >= 15", vec![15]),
                ("id < 2", vec![0, 1]),
                ("id <= 1", vec![0, 1]),
                ("id > 15", vec![]),
            ] {
                assert_eq!(
                    ids(
                        &runtime,
                        &format!(
                            "SELECT id FROM {table} WHERE {prefix} AND {predicate} ORDER BY id"
                        )
                    ),
                    expected,
                    "arity={arity} {predicate}"
                );
                assert_eq!(
                    ids(
                        &runtime,
                        &format!(
                            "SELECT id FROM {table} WHERE {predicate} AND {prefix} ORDER BY id"
                        )
                    ),
                    expected,
                    "reversed arity={arity}"
                );
            }
        }
        assert_eq!(runtime.index_store_ref().sorted.memory_bytes(), 0);
    }

    fn compound_filter(bucket: Value) -> reddb_rql::ast::Filter {
        use reddb_rql::ast::{CompareOp, FieldRef, Filter};
        Filter::And(
            Box::new(Filter::Compare {
                field: FieldRef::column("compound_3", "account"),
                op: CompareOp::Eq,
                value: Value::text("alpha"),
            }),
            Box::new(Filter::And(
                Box::new(Filter::Compare {
                    field: FieldRef::column("compound_3", "bucket"),
                    op: CompareOp::Eq,
                    value: bucket,
                }),
                Box::new(Filter::Between {
                    field: FieldRef::column("compound_3", "id"),
                    low: Value::Integer(9),
                    high: Value::Integer(12),
                }),
            )),
        )
    }

    #[test]
    fn composite_prefix_accepts_is_null_without_a_trailing_range() {
        use reddb_rql::ast::{CompareOp, FieldRef, Filter};

        let filter = Filter::And(
            Box::new(Filter::Compare {
                field: FieldRef::column("monitoring_exports", "status"),
                op: CompareOp::Eq,
                value: Value::text("accepted"),
            }),
            Box::new(Filter::IsNull(FieldRef::column(
                "monitoring_exports",
                "estimated_at",
            ))),
        );
        let columns = [
            "status".to_string(),
            "estimated_at".to_string(),
            "received_at".to_string(),
        ];
        let range = Range::for_index(&columns, &filter).expect("exact composite prefix");
        let tuple = |values: &[Value]| {
            values
                .iter()
                .flat_map(|value| encode_bound(value).expect("ordered value"))
                .collect::<Vec<_>>()
        };

        assert!(range.contains(&tuple(&[
            Value::text("accepted"),
            Value::Null,
            Value::text("2026-11-06T00:00:00Z"),
        ])));
        assert!(!range.contains(&tuple(&[
            Value::text("accepted"),
            Value::text("2026-11-06T00:01:00Z"),
            Value::text("2026-11-06T00:00:00Z"),
        ])));
        assert!(!range.contains(&tuple(&[
            Value::text("rejected"),
            Value::Null,
            Value::text("2026-11-06T00:00:00Z"),
        ])));
    }

    #[test]
    fn is_not_null_bounds_the_column_after_an_equal_prefix() {
        use reddb_rql::ast::{CompareOp, FieldRef, Filter};

        let field = |column: &str| FieldRef::column("allocations", column);
        let equality = |column: &str, value: Value| Filter::Compare {
            field: field(column),
            op: CompareOp::Eq,
            value,
        };
        let filter = Filter::And(
            Box::new(equality("environment", Value::text("stg"))),
            Box::new(Filter::And(
                Box::new(equality("park_id", Value::text("p1"))),
                Box::new(Filter::And(
                    Box::new(Filter::IsNull(field("completed_at"))),
                    Box::new(Filter::IsNotNull(field("streamed_at"))),
                )),
            )),
        );
        let columns = [
            "environment".to_string(),
            "park_id".to_string(),
            "completed_at".to_string(),
            "streamed_at".to_string(),
            "window_start".to_string(),
        ];
        let range = Range::for_index(&columns, &filter).expect("prefix and IS NOT NULL");
        assert_eq!(range.matched_columns, 4);
        let key = |values: &[Value]| {
            values
                .iter()
                .flat_map(|value| encode_bound(value).expect("ordered value"))
                .collect::<Vec<_>>()
        };
        let streamed = |streamed_at: Value| {
            key(&[
                Value::text("stg"),
                Value::text("p1"),
                Value::Null,
                streamed_at,
                Value::text("2026-11-29T00:00:00Z"),
            ])
        };
        assert!(range.contains(&streamed(Value::text("2026-11-29T00:05:00Z"))));
        assert!(range.contains(&streamed(Value::Integer(5))));
        assert!(!range.contains(&streamed(Value::Null)));
        assert!(!range.contains(&key(&[
            Value::text("stg"),
            Value::text("p1"),
            Value::text("2026-11-29T00:06:00Z"),
            Value::text("2026-11-29T00:05:00Z"),
        ])));
        assert!(!range.contains(&key(&[
            Value::text("stg"),
            Value::text("p2"),
            Value::Null,
            Value::text("2026-11-29T00:05:00Z"),
        ])));
        let bounded = Filter::And(
            Box::new(filter.clone()),
            Box::new(Filter::Compare {
                field: field("streamed_at"),
                op: CompareOp::Lt,
                value: Value::text("2026-11-29T00:01:00Z"),
            }),
        );
        let range = Range::for_index(&columns, &bounded).expect("prefix and both");
        assert!(range.contains(&streamed(Value::text("2026-11-29T00:00:30Z"))));
        assert!(!range.contains(&streamed(Value::text("2026-11-29T00:05:00Z"))));
    }

    #[test]
    fn two_conditions_on_the_range_column_bound_it_on_both_sides() {
        use reddb_rql::ast::{CompareOp, FieldRef, Filter};

        let compare = |column: &str, op: CompareOp, value: &str| Filter::Compare {
            field: FieldRef::column("usage_ratings", column),
            op,
            value: Value::text(value),
        };
        let within = |from: Filter, to: Filter| {
            Filter::And(
                Box::new(compare("environment", CompareOp::Eq, "stg")),
                Box::new(Filter::And(
                    Box::new(compare("organization_id", CompareOp::Eq, "org-main")),
                    Box::new(Filter::And(Box::new(from), Box::new(to))),
                )),
            )
        };
        let columns = [
            "environment".to_string(),
            "organization_id".to_string(),
            "occurred_at".to_string(),
        ];
        let key = |occurred_at: &str| {
            ["stg", "org-main", occurred_at]
                .iter()
                .flat_map(|value| encode_bound(&Value::text(*value)).expect("ordered value"))
                .collect::<Vec<_>>()
        };

        let day = Range::for_index(
            &columns,
            &within(
                compare("occurred_at", CompareOp::Ge, "2026-11-20"),
                compare("occurred_at", CompareOp::Lt, "2026-11-21"),
            ),
        )
        .expect("prefix and both bounds");
        assert!(day.contains(&key("2026-11-20")));
        assert!(day.contains(&key("2026-11-20T23:59:59Z")));
        assert!(!day.contains(&key("2026-11-19T23:59:59Z")));
        assert!(!day.contains(&key("2026-11-21")));
        assert!(!day.contains(&key("2026-11-22")));
        let day = Range::for_index(
            &columns,
            &within(
                compare("occurred_at", CompareOp::Lt, "2026-11-21"),
                compare("occurred_at", CompareOp::Ge, "2026-11-20"),
            ),
        )
        .expect("prefix and both bounds");
        assert!(day.contains(&key("2026-11-20")));
        assert!(!day.contains(&key("2026-11-19")));
        assert!(!day.contains(&key("2026-11-21")));
        let nothing = Range::for_index(
            &columns,
            &within(
                compare("occurred_at", CompareOp::Ge, "2026-11-21"),
                compare("occurred_at", CompareOp::Lt, "2026-11-20"),
            ),
        )
        .expect("prefix and one bound");
        assert!(nothing.contains(&key("2026-11-22")));
        assert!(!nothing.contains(&key("2026-11-19")));
    }

    #[test]
    fn composite_range_bounds_the_first_column_after_equal_prefix() {
        use reddb_rql::ast::{CompareOp, FieldRef, Filter};

        let equality = |column: &str, value: Value| Filter::Compare {
            field: FieldRef::column("jobs", column),
            op: CompareOp::Eq,
            value,
        };
        let filter = Filter::And(
            Box::new(equality("park_id", Value::Integer(7))),
            Box::new(Filter::And(
                Box::new(equality("environment", Value::text("prod"))),
                Box::new(Filter::Between {
                    field: FieldRef::column("jobs", "completed_at"),
                    low: Value::Integer(100),
                    high: Value::Integer(200),
                }),
            )),
        );
        let columns = [
            "park_id".to_string(),
            "environment".to_string(),
            "completed_at".to_string(),
            "id".to_string(),
            "window_end".to_string(),
        ];
        let range = Range::for_index(&columns, &filter).expect("prefix plus middle range");
        assert_eq!(range.matched_columns, 3);
        let tuple = |values: &[Value]| {
            values
                .iter()
                .flat_map(|value| encode_bound(value).expect("ordered value"))
                .collect::<Vec<_>>()
        };

        for completed_at in [100, 150, 200] {
            assert!(range.contains(&tuple(&[
                Value::Integer(7),
                Value::text("prod"),
                Value::Integer(completed_at),
                Value::Integer(99),
                Value::Integer(999),
            ])));
        }
        assert!(!range.contains(&tuple(&[
            Value::Integer(7),
            Value::text("prod"),
            Value::Integer(201),
            Value::Integer(1),
            Value::Integer(1),
        ])));
        assert!(!range.contains(&tuple(&[
            Value::Integer(8),
            Value::text("prod"),
            Value::Integer(150),
            Value::Integer(1),
            Value::Integer(1),
        ])));
    }

    #[test]
    fn composite_middle_range_merges_overlay_in_order_before_limit() {
        use reddb_rql::ast::{CompareOp, FieldRef, Filter};

        let (directory, runtime, options) = fixture();
        runtime.exec(
            "CREATE TABLE jobs (park_id INTEGER NOT NULL, environment TEXT NOT NULL, \
                 completed_at INTEGER NOT NULL, id INTEGER NOT NULL, window_end INTEGER NOT NULL)",
        );
        runtime.exec(
            "CREATE INDEX jobs_window ON jobs \
                 (park_id, environment, completed_at, id, window_end) USING BTREE",
        );
        for id in 0..256 {
            runtime.exec(&format!(
                "INSERT INTO jobs (park_id, environment, completed_at, id, window_end) \
                     VALUES (7, 'prod', {id}, {id}, {})",
                id + 1_000
            ));
        }
        runtime.flush().expect("jobs checkpoint");
        drop(runtime);

        let runtime = open(&options);
        for statement in [
            "DELETE FROM jobs WHERE id = 103".to_string(),
            "UPDATE jobs SET completed_at = 300 WHERE id = 104".to_string(),
            "INSERT INTO jobs (park_id, environment, completed_at, id, window_end) \
             VALUES (7, 'prod', 105, 1050, 2050)"
                .to_string(),
        ] {
            runtime.execute_query(&statement).expect(&statement);
        }
        let filter = Filter::And(
            Box::new(Filter::Compare {
                field: FieldRef::column("jobs", "park_id"),
                op: CompareOp::Eq,
                value: Value::Integer(7),
            }),
            Box::new(Filter::And(
                Box::new(Filter::Compare {
                    field: FieldRef::column("jobs", "environment"),
                    op: CompareOp::Eq,
                    value: Value::text("prod"),
                }),
                Box::new(Filter::Between {
                    field: FieldRef::column("jobs", "completed_at"),
                    low: Value::Integer(100),
                    high: Value::Integer(110),
                }),
            )),
        );
        let (provider, range) = runtime
            .index_store_ref()
            .paged_btree_choices("jobs", &filter)
            .into_iter()
            .next()
            .expect("jobs provider");
        let inserted_key = provider
            .projection
            .project_fields(
                EntityId::new(0),
                &[
                    ("park_id".into(), Value::Integer(7)),
                    ("environment".into(), Value::text("prod")),
                    ("completed_at".into(), Value::Integer(105)),
                    ("id".into(), Value::Integer(1050)),
                    ("window_end".into(), Value::Integer(2050)),
                ],
            )
            .expect("insert projection");
        {
            let overlay = provider.overlay.read();
            assert_eq!(
                overlay.touched.len(),
                4,
                "delete, MVCC update pair and insert must leave authoritative overlay markers"
            );
            assert!(
                overlay.postings.contains_key(&inserted_key),
                "the inserted composite key must be present in the live overlay"
            );
            assert!(range.contains(&inserted_key));
        }
        let candidates = runtime
            .index_store_ref()
            .paged_btree_lookup("jobs", &filter)
            .expect("jobs lookup")
            .expect("jobs index");
        let manager = runtime
            .db()
            .store()
            .get_collection("jobs")
            .expect("jobs manager");
        let mut candidate_ids = candidates
            .iter()
            .map(|entity_id| {
                let entity = manager
                    .try_get(*entity_id, usize::MAX)
                    .expect("candidate read")
                    .expect("candidate entity");
                crate::application::ports::entity_row_fields_snapshot(&entity)
                    .into_iter()
                    .find_map(|(name, value)| (name == "id").then_some(value))
                    .and_then(|value| match value {
                        Value::Integer(id) => Some(id),
                        _ => None,
                    })
                    .expect("candidate id")
            })
            .collect::<Vec<_>>();
        candidate_ids.sort_unstable();
        assert_eq!(
            candidate_ids,
            [100, 101, 102, 105, 106, 107, 108, 109, 110, 1050],
            "the seek must return only the bounded physical and live-overlay entries"
        );
        assert_eq!(
            ids(
                &runtime,
                "SELECT id FROM jobs WHERE park_id = 7 AND environment = 'prod' \
                 AND completed_at BETWEEN 100 AND 110 \
                 ORDER BY completed_at, id, window_end LIMIT 4 OFFSET 2"
            ),
            [102, 105, 1050, 106]
        );
        drop(runtime);
        drop(directory);
    }

    #[test]
    fn paged_composite_exact_null_prefix_without_trailing_range_never_scans_source() {
        let (_directory, runtime, options) = fixture();
        runtime
            .exec("CREATE TABLE monitoring_exports (status TEXT, estimated_at TEXT, received_at TEXT, payload TEXT)");
        runtime
            .exec("CREATE INDEX monitoring_pending ON monitoring_exports (status, estimated_at, received_at) USING BTREE");
        for values in [
            "('accepted', NULL, '2026-11-06T00:00:02Z', 'second')",
            "('accepted', NULL, '2026-11-06T00:00:01Z', 'first')",
            "('accepted', '2026-11-06T00:01:00Z', '2026-11-06T00:00:00Z', 'estimated')",
            "('rejected', NULL, '2026-11-06T00:00:00Z', 'rejected')",
        ] {
            runtime
                .exec(&format!(
                    "INSERT INTO monitoring_exports (status, estimated_at, received_at, payload) VALUES {values}"
                ));
        }
        runtime.flush().expect("monitoring checkpoint");
        drop(runtime);

        let runtime = open(&options);
        deny_scan_table(&runtime, "monitoring_exports");
        runtime
            .rebuild_runtime_indexes_for_table("monitoring_exports")
            .expect("prepared monitoring metadata-only restore");
        let result = runtime
            .exec("SELECT payload FROM monitoring_exports WHERE status = 'accepted' AND estimated_at IS NULL ORDER BY received_at LIMIT 100");
        let payloads: Vec<_> = result
            .result
            .records
            .iter()
            .map(|record| record.get("payload").expect("payload").clone())
            .collect();
        assert_eq!(payloads, [Value::text("first"), Value::text("second")]);
    }

    #[test]
    fn paged_composite_btree_prefix_families_and_candidate_scope_are_exact() {
        let (_directory, runtime, options) = composite_fixture();
        let filter = compound_filter(Value::Integer(1));
        assert_eq!(
            runtime
                .index_store_ref()
                .paged_btree_lookup("compound_3", &filter)
                .expect("lookup")
                .expect("compound provider")
                .len(),
            4
        );
        runtime.exec("INSERT INTO compound_3 (account, bucket, id) VALUES ('beta', NULL, 80)");
        runtime.flush().expect("publish other prefix family");
        assert_eq!(
            runtime
                .index_store_ref()
                .paged_btree_lookup("compound_3", &filter)
                .expect("scoped family")
                .expect("unrelated NULL does not disable alpha prefix")
                .len(),
            4
        );
        runtime.exec("INSERT INTO compound_3 (account, bucket, id) VALUES ('alpha', NULL, 80)");
        let found = |runtime: &RedDBRuntime| {
            runtime
                .index_store_ref()
                .paged_btree_lookup("compound_3", &filter)
                .expect("lookup")
                .map(|ids| ids.len())
        };
        assert_eq!(found(&runtime), Some(4));
        runtime.flush().expect("publish mixed target prefix");
        drop(runtime);
        let runtime = open(&options);
        assert_eq!(found(&runtime), Some(4));
        assert_eq!(ids(&runtime, "SELECT id FROM compound_3 WHERE account = 'alpha' AND bucket = 1 AND id BETWEEN 9 AND 12 ORDER BY id"), [9,10,11,12]);
        assert_eq!(ids(&runtime, "SELECT id FROM compound_3 WHERE account = 'alpha' AND bucket = 1.0 AND id BETWEEN 9 AND 12 ORDER BY id"), [9,10,11,12]);
    }

    #[test]
    fn paged_composite_btree_unique_overlay_and_rollback_survive_reopen() {
        let (_directory, runtime, options) = composite_fixture();
        runtime.exec("UPDATE compound_2 SET account = 'moved' WHERE account = 'alpha' AND id = 1");
        assert_eq!(ids(&runtime, "SELECT id FROM compound_2 WHERE account = 'alpha' AND id BETWEEN 0 AND 2 ORDER BY id"), [0,2]);
        assert_eq!(
            ids(
                &runtime,
                "SELECT id FROM compound_2 WHERE account = 'moved' AND id >= 0 ORDER BY id"
            ),
            [1]
        );
        assert!(runtime
            .execute_query("INSERT INTO compound_2 (account, id) VALUES ('moved', 1)")
            .is_err());
        runtime.exec("INSERT INTO compound_2 (account, id) VALUES ('different', 1)");
        runtime.exec("BEGIN");
        runtime.exec("UPDATE compound_2 SET id = 9 WHERE account = 'moved' AND id = 1");
        assert_eq!(
            ids(
                &runtime,
                "SELECT id FROM compound_2 WHERE account = 'moved' AND id >= 0 ORDER BY id"
            ),
            [9]
        );
        runtime.exec("ROLLBACK");
        runtime.flush().expect("publish");
        drop(runtime);
        let runtime = open(&options);
        deny_scan_table(&runtime, "compound_2");
        assert_eq!(
            ids(
                &runtime,
                "SELECT id FROM compound_2 WHERE account = 'moved' AND id >= 0 ORDER BY id"
            ),
            [1]
        );
        assert_eq!(ids(&runtime, "SELECT id FROM compound_2 WHERE account = 'alpha' AND id BETWEEN 0 AND 2 ORDER BY id"), [0,2]);
        assert!(runtime
            .execute_query("INSERT INTO compound_2 (account, id) VALUES ('moved', 1)")
            .is_err());
    }

    #[test]
    fn paged_composite_btree_oversized_tuple_keeps_scan_fallback() {
        let (_directory, runtime, options) = composite_fixture();
        let text = Value::text("z".repeat(600));
        runtime.exec_params("INSERT INTO compound_5 (account, bucket, category, shard, id) VALUES ('alpha', 1, $1, $2, 80)", &[text.clone(),text.clone()]);
        runtime.flush().expect("overflow marker");
        drop(runtime);
        let runtime = open(&options);
        let result = runtime.exec_params("SELECT id FROM compound_5 WHERE account = 'alpha' AND bucket = 1 AND category = $1 AND shard = $2 AND id >= 0", &[text.clone(), text]);
        assert_eq!(result.result.records.len(), 1);
        assert_eq!(
            result.result.records[0].get("id"),
            Some(&Value::Integer(80))
        );
    }

    fn find_explain_node<'a>(
        node: &'a crate::storage::query::planner::CanonicalLogicalNode,
        op: &str,
    ) -> Option<&'a crate::storage::query::planner::CanonicalLogicalNode> {
        if node.operator == op {
            return Some(node);
        }
        for child in &node.children {
            if let Some(found) = find_explain_node(child, op) {
                return Some(found);
            }
        }
        None
    }

    #[test]
    fn paged_composite_btree_skip_scan_2col_eq_between_in_nulls_never_scans_source() {
        let directory = tempfile::tempdir().expect("paged skip scan fixture");
        let options = RedDBOptions::persistent(directory.path().join("skip2.rdb"))
            .with_memory_budget(64 * 1024 * 1024)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("profile");
        let seed = RedDBRuntime::with_options(options.clone()).expect("seed");
        seed.exec("CREATE TABLE events_paged (region TEXT, created_at INTEGER, id INTEGER)");
        seed.exec("CREATE INDEX idx_paged_rc ON events_paged (region, created_at) USING BTREE");
        let mut expected_100 = Vec::new();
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
            seed.exec_params(
                "INSERT INTO events_paged (region, created_at, id) VALUES ($1, NULL, $2)",
                &[region.clone(), Value::Integer(900_000 + r_idx)],
            );
            for ts in 0..150i64 {
                let row_id = r_idx * 1000 + ts;
                seed.exec_params(
                    "INSERT INTO events_paged (region, created_at, id) VALUES ($1, $2, $3)",
                    &[region.clone(), Value::Integer(ts), Value::Integer(row_id)],
                );
                if ts == 100 {
                    expected_100.push(row_id);
                    if (2..=4).contains(&r_idx) {
                        expected_r2_r4.push(row_id);
                    }
                    if r_idx == 1 || r_idx == 6 {
                        expected_in.push(row_id);
                    }
                }
                if (50..=52).contains(&ts) {
                    expected_between.push(row_id);
                }
                if ts < 2 {
                    expected_lt_2.push(row_id);
                }
            }
        }
        expected_100.sort_unstable();
        expected_between.sort_unstable();
        expected_lt_2.sort_unstable();
        expected_r2_r4.sort_unstable();
        expected_in.sort_unstable();

        seed.flush().expect("publish paged btree");
        drop(seed);

        let runtime = open(&options);
        deny_scan_table(&runtime, "events_paged");
        let _ = super::take_last_paged_skip_scan_stats();
        assert_eq!(
            ids(
                &runtime,
                "SELECT id FROM events_paged WHERE created_at = 100 ORDER BY id"
            ),
            expected_100
        );
        let stats = super::take_last_paged_skip_scan_stats().expect("paged skip scan stats");
        assert_eq!(stats.prefix_jumps, 9);
        assert_eq!(stats.matched_ids, 9);
        assert!(stats.keys_visited < 40, "got {}", stats.keys_visited);
        assert_eq!(
            ids(
                &runtime,
                "SELECT id FROM events_paged WHERE created_at BETWEEN 50 AND 52 ORDER BY id"
            ),
            expected_between
        );
        let stats = super::take_last_paged_skip_scan_stats().expect("paged between stats");
        assert_eq!(stats.prefix_jumps, 9);
        assert_eq!(
            ids(
                &runtime,
                "SELECT id FROM events_paged WHERE created_at < 2 ORDER BY id"
            ),
            expected_lt_2
        );
        assert_eq!(
            ids(
                &runtime,
                "SELECT id FROM events_paged WHERE region BETWEEN 'r2' AND 'r4' AND created_at = 100 ORDER BY id"
            ),
            expected_r2_r4
        );
        let stats = super::take_last_paged_skip_scan_stats().expect("paged leading range stats");
        assert_eq!(stats.prefix_jumps, 3);
        assert_eq!(
            ids(
                &runtime,
                "SELECT id FROM events_paged WHERE region IN ('r1', 'r6') AND created_at = 100 ORDER BY id"
            ),
            expected_in
        );
        let stats = super::take_last_paged_skip_scan_stats().expect("paged leading IN stats");
        assert_eq!(stats.prefix_jumps, 2);
        let explain = runtime
            .explain_query("SELECT * FROM events_paged WHERE created_at = 100")
            .expect("explain paged skip");
        let skip_node = find_explain_node(&explain.logical_plan.root, "index_skip_scan")
            .expect("paged EXPLAIN index_skip_scan");
        assert_eq!(
            skip_node.details.get("index").map(String::as_str),
            Some("idx_paged_rc")
        );
        assert_eq!(
            skip_node.details.get("skipped_columns").map(String::as_str),
            Some("region")
        );
        assert_eq!(
            skip_node.details.get("seek_column").map(String::as_str),
            Some("created_at")
        );
        drop(runtime);
        let runtime = open(&options);
        runtime.exec("DELETE FROM events_paged WHERE region = 'r1' AND created_at = 100");
        runtime.exec("INSERT INTO events_paged (region, created_at, id) VALUES ('r9', 100, 9100)");
        runtime.exec(
            "UPDATE events_paged SET created_at = 100 WHERE region = 'r2' AND created_at = 101",
        );
        expected_100.retain(|id| *id != 1100);
        expected_100.push(9100);
        expected_100.push(2101);
        expected_100.sort_unstable();
        let _ = super::take_last_paged_skip_scan_stats();
        assert_eq!(
            ids(
                &runtime,
                "SELECT id FROM events_paged WHERE created_at = 100 ORDER BY id"
            ),
            expected_100
        );
        let stats = super::take_last_paged_skip_scan_stats().expect("live overlay skip scan stats");
        assert_eq!(
            stats.prefix_jumps, 10,
            "9 published prefixes + live overlay 'r9'"
        );
        assert_eq!(stats.matched_ids, expected_100.len());
        assert!(stats.keys_visited < 50, "got {}", stats.keys_visited);
        runtime.exec("BEGIN");
        runtime.exec("INSERT INTO events_paged (region, created_at, id) VALUES ('r9', 100, 99100)");
        runtime.exec("ROLLBACK");
        assert_eq!(
            ids(
                &runtime,
                "SELECT id FROM events_paged WHERE created_at = 100 ORDER BY id"
            ),
            expected_100
        );
        runtime.flush().expect("publish after rollback");
        drop(runtime);
        let runtime = open(&options);
        deny_scan_table(&runtime, "events_paged");
        assert_eq!(
            ids(
                &runtime,
                "SELECT id FROM events_paged WHERE created_at = 100 ORDER BY id"
            ),
            expected_100
        );
    }

    #[test]
    fn paged_composite_btree_skip_scan_3col_intermediate_skip_never_scans_source() {
        let directory = tempfile::tempdir().expect("paged 3col skip fixture");
        let options = RedDBOptions::persistent(directory.path().join("skip3.rdb"))
            .with_memory_budget(64 * 1024 * 1024)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("profile");
        let seed = RedDBRuntime::with_options(options.clone()).expect("seed");
        seed.exec("CREATE TABLE metrics_paged (tenant TEXT, env TEXT, ts INTEGER, id INTEGER)");
        seed.exec("CREATE INDEX idx_paged_tet ON metrics_paged (tenant, env, ts) USING BTREE");
        let mut expected_eq = Vec::new();
        let mut expected_rng = Vec::new();
        for t in 0..2i64 {
            for e in 0..4i64 {
                for ts in 0..150i64 {
                    let row_id = t * 10_000 + e * 1000 + ts;
                    seed.exec_params(
                        "INSERT INTO metrics_paged (tenant, env, ts, id) VALUES ($1, $2, $3, $4)",
                        &[
                            Value::text(format!("t{t}")),
                            Value::text(format!("e{e}")),
                            Value::Integer(ts),
                            Value::Integer(row_id),
                        ],
                    );
                    if t == 1 && ts == 77 {
                        expected_eq.push(row_id);
                    }
                    if t == 1 && (10..=11).contains(&ts) {
                        expected_rng.push(row_id);
                    }
                }
            }
        }
        expected_eq.sort_unstable();
        expected_rng.sort_unstable();
        seed.flush().expect("publish 3col");
        drop(seed);

        let runtime = open(&options);
        deny_scan_table(&runtime, "metrics_paged");
        let _ = super::take_last_paged_skip_scan_stats();
        assert_eq!(
            ids(
                &runtime,
                "SELECT id FROM metrics_paged WHERE tenant = 't1' AND ts = 77 ORDER BY id"
            ),
            expected_eq
        );
        let stats = super::take_last_paged_skip_scan_stats().expect("paged 3col eq stats");
        assert_eq!(stats.prefix_jumps, 4);
        assert_eq!(stats.matched_ids, 4);

        assert_eq!(
            ids(
                &runtime,
                "SELECT id FROM metrics_paged WHERE tenant = 't1' AND ts BETWEEN 10 AND 11 ORDER BY id"
            ),
            expected_rng
        );
        let stats = super::take_last_paged_skip_scan_stats().expect("paged 3col between stats");
        assert_eq!(stats.prefix_jumps, 4);

        let explain = runtime
            .explain_query("SELECT * FROM metrics_paged WHERE tenant = 't1' AND ts = 77")
            .expect("explain 3col");
        let skip_node = find_explain_node(&explain.logical_plan.root, "index_skip_scan")
            .expect("paged 3col EXPLAIN index_skip_scan");
        assert_eq!(
            skip_node.details.get("skipped_columns").map(String::as_str),
            Some("env")
        );
        assert_eq!(
            skip_node.details.get("seek_column").map(String::as_str),
            Some("ts")
        );
    }

    #[test]
    fn paged_composite_btree_skip_scan_high_cardinality_falls_back_cleanly() {
        let directory = tempfile::tempdir().expect("paged high card fixture");
        let options = RedDBOptions::persistent(directory.path().join("skip_hc.rdb"))
            .with_memory_budget(64 * 1024 * 1024)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("profile");
        let seed = RedDBRuntime::with_options(options.clone()).expect("seed");
        seed.exec("CREATE TABLE uuids_paged (uid TEXT, bucket INTEGER, id INTEGER)");
        seed.exec("CREATE INDEX idx_paged_ub ON uuids_paged (uid, bucket) USING BTREE");
        for i in 0..600i64 {
            seed.exec_params(
                "INSERT INTO uuids_paged (uid, bucket, id) VALUES ($1, $2, $3)",
                &[
                    Value::text(format!("uid-{i:06}")),
                    Value::Integer(i % 10),
                    Value::Integer(i),
                ],
            );
        }
        seed.flush().expect("publish");
        drop(seed);

        let runtime = open(&options);
        let explain = runtime
            .explain_query("SELECT * FROM uuids_paged WHERE bucket = 7")
            .expect("explain hc");
        assert!(
            find_explain_node(&explain.logical_plan.root, "index_skip_scan").is_none(),
            "high-cardinality paged prefix must NOT report index_skip_scan"
        );
        assert!(
            find_explain_node(&explain.logical_plan.root, "table_scan").is_some(),
            "high-cardinality paged prefix must report table_scan"
        );
        assert_eq!(
            ids(
                &runtime,
                "SELECT id FROM uuids_paged WHERE bucket = 7 ORDER BY id"
            )
            .len(),
            60
        );
    }

    fn b71b_values_match(got: &Value, want: &Value) -> bool {
        match (got, want) {
            (Value::Float(a), Value::Float(b)) => {
                (a - b).abs() <= 1e-6 * a.abs().max(b.abs()).max(1.0)
            }
            (Value::Float(a), Value::Integer(b)) | (Value::Integer(b), Value::Float(a)) => {
                (*a - *b as f64).abs() <= 1e-6 * a.abs().max((*b as f64).abs()).max(1.0)
            }
            (Value::UnsignedInteger(a), Value::Integer(b))
            | (Value::Integer(b), Value::UnsignedInteger(a)) => i64::try_from(*a).ok() == Some(*b),
            _ => got == want,
        }
    }

    fn b71b_assert_oracle_parity(
        runtime: &RedDBRuntime,
        sql: &str,
    ) -> (u64, u64, Option<super::CoveringBtreeSkipReason>) {
        runtime.invalidate_result_cache();
        super::set_test_disable_covering_btree_agg(true);
        let oracle = runtime.execute_query(sql).expect(sql).result;
        super::set_test_disable_covering_btree_agg(false);
        runtime.invalidate_result_cache();
        super::reset_test_covering_btree_agg_trace();
        let actual = runtime.execute_query(sql).expect(sql).result;
        let trace = super::test_covering_btree_agg_trace();
        assert_eq!(
            actual.columns, oracle.columns,
            "columns mismatch for `{sql}`"
        );
        assert_eq!(
            actual.records.len(),
            oracle.records.len(),
            "row count mismatch for `{sql}`: actual={} oracle={}",
            actual.records.len(),
            oracle.records.len()
        );
        for (idx, (got_rec, want_rec)) in
            actual.records.iter().zip(oracle.records.iter()).enumerate()
        {
            for col in &oracle.columns {
                let got_val = got_rec.get(col).cloned().unwrap_or(Value::Null);
                let want_val = want_rec.get(col).cloned().unwrap_or(Value::Null);
                assert!(
                    b71b_values_match(&got_val, &want_val),
                    "mismatch for `{sql}` row {idx} col `{col}`: got={got_val:?} want={want_val:?}"
                );
            }
        }
        trace
    }

    #[test]
    fn b71b_covering_btree_ordered_agg_oracle_parity_asc_desc_nulls_limits_negatives_overflow() {
        let directory = tempfile::tempdir().expect("b71b parity fixture");
        let options = RedDBOptions::persistent(directory.path().join("b71b_parity.rdb"))
            .with_memory_budget(128 * 1024 * 1024)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("profile");
        let seed = RedDBRuntime::with_options(options.clone()).expect("seed");
        seed.exec(
            "CREATE TABLE orders (id INTEGER PRIMARY KEY, tenant_id INTEGER, amount INTEGER, payload TEXT)",
        );
        seed.exec("CREATE INDEX ix_orders_ta ON orders (tenant_id, amount) USING BTREE");
        seed.exec(
            "CREATE TABLE unindexed_orders (id INTEGER PRIMARY KEY, tenant_id INTEGER NOT NULL, amount INTEGER)",
        );
        seed.exec(
            "CREATE TABLE empty_orders (id INTEGER PRIMARY KEY, tenant_id INTEGER, amount INTEGER)",
        );
        seed.exec("CREATE INDEX ix_empty_ta ON empty_orders (tenant_id, amount) USING BTREE");
        seed.exec(
            "CREATE TABLE overflow_orders (id INTEGER PRIMARY KEY, tenant_id INTEGER NOT NULL, amount INTEGER NOT NULL)",
        );
        seed.exec("CREATE INDEX ix_ov_ta ON overflow_orders (tenant_id, amount) USING BTREE");
        let mut id = 1i64;
        for g in -100..100i64 {
            for r in 0..10i64 {
                let amount = if g == 1 || (r == 0 && g % 5 == 0) {
                    Value::Null
                } else {
                    Value::Integer((id * 37) % 1009 - 504)
                };
                seed.exec_params(
                    "INSERT INTO orders (id, tenant_id, amount, payload) VALUES ($1, $2, $3, $4)",
                    &[
                        Value::Integer(id),
                        Value::Integer(g),
                        amount,
                        Value::text("payload-pad-1234567890"),
                    ],
                );
                id += 1;
            }
        }
        for r in 0..7i64 {
            let amount = if r % 2 == 0 {
                Value::Integer(100 + r)
            } else {
                Value::Null
            };
            seed.exec_params(
                "INSERT INTO orders (id, tenant_id, amount, payload) VALUES ($1, $2, $3, $4)",
                &[
                    Value::Integer(id),
                    Value::Null,
                    amount,
                    Value::text("null-group"),
                ],
            );
            id += 1;
        }
        for i in 1..=60i64 {
            seed.exec_params(
                "INSERT INTO unindexed_orders (id, tenant_id, amount) VALUES ($1, $2, $3)",
                &[
                    Value::Integer(i),
                    Value::Integer(i % 12),
                    Value::Integer(i * 3),
                ],
            );
        }
        let huge = i64::MAX / 2;
        for i in 1..=4i64 {
            seed.exec_params(
                "INSERT INTO overflow_orders (id, tenant_id, amount) VALUES ($1, $2, $3)",
                &[Value::Integer(i), Value::Integer(1), Value::Integer(huge)],
            );
        }
        seed.checkpoint().expect("checkpoint");
        drop(seed);

        let runtime = open(&options);
        assert!(
            !std::sync::Arc::clone(&runtime.inner.memory_accounting)
                .elastic_slab_pool()
                .is_enabled(),
            "128 MiB fixture should run in tight-memory mode"
        );

        let queries = [
            "SELECT tenant_id, COUNT(*) AS n, SUM(amount) AS total, AVG(amount) AS mean_val FROM orders GROUP BY tenant_id ORDER BY tenant_id ASC",
            "SELECT tenant_id, COUNT(*) AS n, SUM(amount) AS total, AVG(amount) AS mean_val FROM orders GROUP BY tenant_id ORDER BY tenant_id ASC NULLS FIRST",
            "SELECT tenant_id, COUNT(*) AS n, SUM(amount) AS total, AVG(amount) AS mean_val FROM orders GROUP BY tenant_id ORDER BY tenant_id ASC NULLS LAST",
            "SELECT tenant_id, COUNT(*) AS n, SUM(amount) AS total, AVG(amount) AS mean_val FROM orders GROUP BY tenant_id ORDER BY tenant_id ASC LIMIT 10",
            "SELECT tenant_id, COUNT(*) AS n, SUM(amount) AS total, AVG(amount) AS mean_val FROM orders GROUP BY tenant_id ORDER BY tenant_id ASC OFFSET 5 LIMIT 10",
            "SELECT tenant_id, COUNT(*) AS n, SUM(amount) AS total, AVG(amount) AS mean_val FROM orders GROUP BY tenant_id ORDER BY tenant_id ASC NULLS FIRST OFFSET 2 LIMIT 8",
            "SELECT tenant_id, COUNT(*) AS n, SUM(amount) AS total, AVG(amount) AS mean_val FROM orders GROUP BY tenant_id ORDER BY tenant_id ASC LIMIT 0",
            "SELECT tenant_id, COUNT(*) AS n, SUM(amount) AS total, AVG(amount) AS mean_val FROM orders GROUP BY tenant_id ORDER BY tenant_id DESC",
            "SELECT tenant_id, COUNT(*) AS n, SUM(amount) AS total, AVG(amount) AS mean_val FROM orders GROUP BY tenant_id ORDER BY tenant_id DESC NULLS FIRST",
            "SELECT tenant_id, COUNT(*) AS n, SUM(amount) AS total, AVG(amount) AS mean_val FROM orders GROUP BY tenant_id ORDER BY tenant_id DESC NULLS LAST",
            "SELECT tenant_id, COUNT(*) AS n, SUM(amount) AS total, AVG(amount) AS mean_val FROM orders GROUP BY tenant_id ORDER BY tenant_id DESC OFFSET 3 LIMIT 7",
            "SELECT tenant_id, COUNT(*) AS n FROM orders GROUP BY tenant_id ORDER BY tenant_id ASC LIMIT 15",
        ];
        for sql in queries {
            let (hits, postings, skip) = b71b_assert_oracle_parity(&runtime, sql);
            assert_eq!(
                hits, 1,
                "expected covering BTREE hit for `{sql}` (skip={skip:?})"
            );
            if sql.contains("LIMIT 10") && !sql.contains("DESC") && !sql.contains("OFFSET") {
                assert!(
                    postings <= 120,
                    "expected early-stop prefix scan for `{sql}`, got postings={postings}"
                );
            }
            if sql.contains("LIMIT 0") {
                assert_eq!(postings, 0, "LIMIT 0 must visit 0 postings");
            }
        }
        let (empty_hits, empty_postings, _) = b71b_assert_oracle_parity(
            &runtime,
            "SELECT tenant_id, COUNT(*) AS n, SUM(amount) AS total FROM empty_orders GROUP BY tenant_id ORDER BY tenant_id ASC LIMIT 10",
        );
        assert_eq!(empty_hits, 1);
        assert_eq!(empty_postings, 0);
        let (ov_hits, _, _) = b71b_assert_oracle_parity(
            &runtime,
            "SELECT tenant_id, COUNT(*) AS n, SUM(amount) AS total, AVG(amount) AS avg_v FROM overflow_orders GROUP BY tenant_id ORDER BY tenant_id ASC LIMIT 5",
        );
        assert_eq!(ov_hits, 1);
        let btree_count_before = runtime.index_store_ref().paged_btrees.read().len();
        let (unidx_hits, _, unidx_skip) = b71b_assert_oracle_parity(
            &runtime,
            "SELECT tenant_id, COUNT(*) AS n, SUM(amount) AS total FROM unindexed_orders GROUP BY tenant_id ORDER BY tenant_id ASC LIMIT 5",
        );
        assert_eq!(unidx_hits, 0);
        assert_eq!(unidx_skip, Some(super::CoveringBtreeSkipReason::NoIndex));
        assert_eq!(
            runtime.index_store_ref().paged_btrees.read().len(),
            btree_count_before,
            "B-71b must never create automatic indexes"
        );
        deny_scan_table(&runtime, "orders");
        runtime.invalidate_result_cache();
        super::reset_test_covering_btree_agg_trace();
        let no_scan_res = runtime
            .exec(
                "SELECT tenant_id, COUNT(*) AS n, SUM(amount) AS total, AVG(amount) AS mean_val FROM orders GROUP BY tenant_id ORDER BY tenant_id ASC LIMIT 10",
            );
        assert_eq!(no_scan_res.result.records.len(), 10);
        let (ns_hits, ns_postings, _) = super::test_covering_btree_agg_trace();
        assert_eq!(ns_hits, 1);
        assert!(ns_postings <= 120, "ns_postings={ns_postings}");
        {
            let store = runtime.db().store();
            let manager = store.get_collection("orders").expect("orders");
            let root = manager.backing_root_page().expect("root");
            let count = manager.backing_count_at_root(root).expect("count");
            manager.install_backing(
                Arc::new(PagedCollection::new(Arc::new(
                    crate::storage::engine::BTree::with_root(
                        Arc::clone(store.pager().expect("pager")),
                        root,
                    ),
                ))),
                root,
                store.format_version(),
                1024 * 1024,
                count,
            );
        }
        let (sb_hits, _, sb_skip) = b71b_assert_oracle_parity(
            &runtime,
            "SELECT tenant_id, COUNT(*) AS n, SUM(amount) AS total, AVG(amount) AS mean_val FROM orders GROUP BY tenant_id ORDER BY tenant_id ASC LIMIT 10",
        );
        assert_eq!(sb_hits, 0, "mismatched base handle must fail closed");
        assert_eq!(
            sb_skip,
            Some(super::CoveringBtreeSkipReason::GenerationRace)
        );
    }

    #[test]
    fn b71b_covering_btree_ordered_agg_live_dirty_overlay_merge_and_reopen() {
        let directory = tempfile::tempdir().expect("b71b dirty overlay fixture");
        let options = RedDBOptions::persistent(directory.path().join("b71b_dirty.rdb"))
            .with_memory_budget(128 * 1024 * 1024)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("profile");
        let seed = RedDBRuntime::with_options(options.clone()).expect("seed");
        seed.exec(
            "CREATE TABLE ledger (id INTEGER PRIMARY KEY, tenant_id INTEGER, amount INTEGER)",
        );
        seed.exec("CREATE INDEX ix_ledger_ta ON ledger (tenant_id, amount) USING BTREE");
        for i in 1..=600i64 {
            let tenant = (i % 60) - 30;
            seed.exec_params(
                "INSERT INTO ledger (id, tenant_id, amount) VALUES ($1, $2, $3)",
                &[
                    Value::Integer(i),
                    Value::Integer(tenant),
                    Value::Integer(i * 5),
                ],
            );
        }
        seed.checkpoint().expect("checkpoint");
        drop(seed);

        let runtime = open(&options);
        runtime.exec("DELETE FROM ledger WHERE tenant_id = -30");
        runtime.exec("UPDATE ledger SET tenant_id = -999, amount = 777 WHERE id IN (1, 61, 121)");
        runtime.exec("UPDATE ledger SET amount = NULL WHERE id = 2");
        runtime
            .exec(
                "INSERT INTO ledger (id, tenant_id, amount) VALUES (9001, -1000, -50), (9002, -1000, 150), (9003, -29, 333), (9004, NULL, 42)",
            );

        for sql in [
            "SELECT tenant_id, COUNT(*) AS n, SUM(amount) AS total, AVG(amount) AS mean_val FROM ledger GROUP BY tenant_id ORDER BY tenant_id ASC LIMIT 10",
            "SELECT tenant_id, COUNT(*) AS n, SUM(amount) AS total, AVG(amount) AS mean_val FROM ledger GROUP BY tenant_id ORDER BY tenant_id ASC OFFSET 3 LIMIT 8",
            "SELECT tenant_id, COUNT(*) AS n, SUM(amount) AS total, AVG(amount) AS mean_val FROM ledger GROUP BY tenant_id ORDER BY tenant_id DESC LIMIT 10",
            "SELECT tenant_id, COUNT(*) AS n, SUM(amount) AS total, AVG(amount) AS mean_val FROM ledger GROUP BY tenant_id ORDER BY tenant_id ASC NULLS FIRST LIMIT 5",
        ] {
            let (hits, _, skip) = b71b_assert_oracle_parity(&runtime, sql);
            assert_eq!(
                hits, 1,
                "live dirty overlay merge must hit covering BTREE with exact parity for `{sql}` (skip={skip:?})"
            );
        }
        runtime.checkpoint().expect("checkpoint after dirty");
        drop(runtime);
        let reopened = open(&options);
        let (hits, _, skip) = b71b_assert_oracle_parity(
            &reopened,
            "SELECT tenant_id, COUNT(*) AS n, SUM(amount) AS total, AVG(amount) AS mean_val FROM ledger GROUP BY tenant_id ORDER BY tenant_id ASC LIMIT 10",
        );
        assert_eq!(hits, 1, "reopened skip={skip:?}");
    }

    #[test]
    fn b71b_covering_btree_ordered_agg_counts_a_row_without_the_field() {
        let directory = tempfile::tempdir().expect("b71b missing field fixture");
        let options = RedDBOptions::persistent(directory.path().join("b71b_missing.rdb"))
            .with_memory_budget(128 * 1024 * 1024)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("profile");
        let seed = RedDBRuntime::with_options(options.clone()).expect("seed");
        seed.exec(
            "CREATE TABLE sparse_orders (id INTEGER PRIMARY KEY, tenant_id INTEGER NOT NULL, amount INTEGER)",
        );
        seed.exec("CREATE INDEX ix_sparse_ta ON sparse_orders (tenant_id, amount) USING BTREE");
        for i in 1..=100i64 {
            seed.exec_params(
                "INSERT INTO sparse_orders (id, tenant_id, amount) VALUES ($1, $2, $3)",
                &[
                    Value::Integer(i),
                    Value::Integer(i % 10),
                    Value::Integer(10),
                ],
            );
        }
        seed.checkpoint().expect("checkpoint complete base");
        drop(seed);

        let runtime = open(&options);
        let sql = "SELECT tenant_id, COUNT(*) AS n, SUM(amount) AS total FROM sparse_orders GROUP BY tenant_id ORDER BY tenant_id ASC LIMIT 5";
        let (hits_clean, _, _) = b71b_assert_oracle_parity(&runtime, sql);
        assert_eq!(hits_clean, 1);
        runtime.exec("INSERT INTO sparse_orders (id, tenant_id) VALUES (9999, 1)");
        let (hits_dirty, _, skip_dirty) = b71b_assert_oracle_parity(&runtime, sql);
        assert_eq!((hits_dirty, skip_dirty), (1, None));

        runtime
            .checkpoint()
            .expect("checkpoint with missing-field row");
        drop(runtime);
        let reopened = open(&options);
        let (hits_reopen, _, skip_reopen) = b71b_assert_oracle_parity(&reopened, sql);
        assert_eq!((hits_reopen, skip_reopen), (1, None));
        reopened.invalidate_result_cache();
        let grouped = reopened.exec(sql);
        let tenant_one = grouped
            .result
            .records
            .iter()
            .find(|r| r.get("tenant_id") == Some(&Value::Integer(1)))
            .expect("tenant_id=1 group present");
        assert_eq!(tenant_one.get("n"), Some(&Value::Integer(11)));
    }

    #[test]
    fn b71b_covering_btree_ordered_agg_ttl_ssi_tx_and_rollback_negative_controls() {
        let directory = tempfile::tempdir().expect("b71b safety gates fixture");
        let options = RedDBOptions::persistent(directory.path().join("b71b_safety.rdb"))
            .with_memory_budget(128 * 1024 * 1024)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("profile");
        let seed = RedDBRuntime::with_options(options.clone()).expect("seed");
        seed.exec(
            "CREATE TABLE ttl_orders (id INTEGER PRIMARY KEY, tenant_id INTEGER NOT NULL, amount INTEGER) WITH TTL 60 s",
        );
        seed.exec("CREATE INDEX ix_ttl_ta ON ttl_orders (tenant_id, amount) USING BTREE");
        seed.exec(
            "CREATE TABLE masked_orders (id INTEGER PRIMARY KEY, tenant_id INTEGER NOT NULL, amount INTEGER MASKED WITH DEFAULT)",
        );
        seed.exec("CREATE INDEX ix_masked_ta ON masked_orders (tenant_id, amount) USING BTREE");
        seed.exec(
            "CREATE TABLE plain_orders (id INTEGER PRIMARY KEY, tenant_id INTEGER NOT NULL, amount INTEGER)",
        );
        seed.exec("CREATE INDEX ix_plain_ta ON plain_orders (tenant_id, amount) USING BTREE");
        for i in 1..=100i64 {
            seed.exec_params(
                "INSERT INTO ttl_orders (id, tenant_id, amount) VALUES ($1, $2, $3)",
                &[Value::Integer(i), Value::Integer(i % 20), Value::Integer(i)],
            );
            seed.exec_params(
                "INSERT INTO masked_orders (id, tenant_id, amount) VALUES ($1, $2, $3)",
                &[Value::Integer(i), Value::Integer(i % 20), Value::Integer(i)],
            );
            seed.exec_params(
                "INSERT INTO plain_orders (id, tenant_id, amount) VALUES ($1, $2, $3)",
                &[Value::Integer(i), Value::Integer(i % 20), Value::Integer(i)],
            );
        }
        seed.checkpoint().expect("checkpoint");
        drop(seed);

        let runtime = open(&options);
        runtime.invalidate_result_cache();
        super::reset_test_covering_btree_agg_trace();
        let ttl_res = runtime
            .exec(
                "SELECT tenant_id, COUNT(*) AS n, SUM(amount) AS total FROM ttl_orders GROUP BY tenant_id ORDER BY tenant_id ASC LIMIT 5",
            );
        assert_eq!(ttl_res.result.records.len(), 5);
        assert_eq!(super::test_covering_btree_agg_trace().0, 0);
        {
            struct AuthResetGuard;
            impl Drop for AuthResetGuard {
                fn drop(&mut self) {
                    crate::runtime::execution_context::clear_current_auth_identity();
                    crate::runtime::execution_context::set_anonymous_request(false);
                }
            }
            let _auth_guard = AuthResetGuard;
            crate::runtime::execution_context::set_anonymous_request(false);
            crate::runtime::execution_context::set_current_auth_principal(
                crate::auth::UserId::platform("b71b_analyst"),
                crate::auth::Role::Read,
            );
            let (mask_hits, _, _) = b71b_assert_oracle_parity(
                &runtime,
                "SELECT tenant_id, COUNT(*) AS n, SUM(amount) AS total FROM masked_orders GROUP BY tenant_id ORDER BY tenant_id ASC LIMIT 5",
            );
            assert_eq!(mask_hits, 0, "masked table must never use covering BTREE");
        }

        let plain_sql = "SELECT tenant_id, COUNT(*) AS n, SUM(amount) AS total FROM plain_orders GROUP BY tenant_id ORDER BY tenant_id ASC LIMIT 5";
        runtime.exec("BEGIN ISOLATION LEVEL SERIALIZABLE");
        let (ssi_hits, _, ssi_skip) = b71b_assert_oracle_parity(&runtime, plain_sql);
        assert_eq!(ssi_hits, 0);
        assert_eq!(ssi_skip, Some(super::CoveringBtreeSkipReason::SafetyGate));
        runtime.exec("ROLLBACK");
        runtime.exec("BEGIN");
        runtime.exec("INSERT INTO plain_orders (id, tenant_id, amount) VALUES (9999, -50, 1234)");
        let (tx_hits, _, tx_skip) = b71b_assert_oracle_parity(&runtime, plain_sql);
        assert_eq!(tx_hits, 0);
        assert_eq!(tx_skip, Some(super::CoveringBtreeSkipReason::SafetyGate));
        let in_tx = runtime.exec(plain_sql);
        assert_eq!(
            in_tx.result.records[0].get("tenant_id"),
            Some(&Value::Integer(-50))
        );
        runtime.exec("ROLLBACK");
        let before_disabled = super::covering_btree_agg_stats().skip_disabled;
        runtime.invalidate_result_cache();
        super::set_test_disable_covering_btree_agg(true);
        super::reset_test_covering_btree_agg_trace();
        let _ = runtime.exec(plain_sql);
        let (dis_hits, _, dis_skip) = super::test_covering_btree_agg_trace();
        assert_eq!(dis_hits, 0);
        assert_eq!(dis_skip, Some(super::CoveringBtreeSkipReason::Disabled));
        assert!(super::covering_btree_agg_stats().skip_disabled > before_disabled);
        super::set_test_disable_covering_btree_agg(false);
        let (restored_hits, _, _) = b71b_assert_oracle_parity(&runtime, plain_sql);
        assert_eq!(restored_hits, 1);
        runtime
            .index_store_ref()
            .mark_collection_non_queryable("plain_orders");
        let (stale_hits, _, stale_skip) = b71b_assert_oracle_parity(&runtime, plain_sql);
        assert_eq!(stale_hits, 0);
        assert_eq!(stale_skip, Some(super::CoveringBtreeSkipReason::SafetyGate));
    }

    #[test]
    fn b71b_covering_btree_ordered_agg_cost_gate_low_cardinality_and_high_skew_fallback() {
        let directory = tempfile::tempdir().expect("b71b cost gate fixture");
        let options = RedDBOptions::persistent(directory.path().join("b71b_cost.rdb"))
            .with_memory_budget(4 * 1024 * 1024 * 1024)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("profile");
        let seed = RedDBRuntime::with_options(options.clone()).expect("seed");
        for tbl in ["uniform_t", "low_card_t", "skew_first_t", "skew_last_t"] {
            seed.exec(&format!(
                "CREATE TABLE {tbl} (id INTEGER PRIMARY KEY, tenant_id INTEGER NOT NULL, amount INTEGER NOT NULL)"
            ));
            seed.exec(&format!(
                "CREATE INDEX ix_{tbl} ON {tbl} (tenant_id, amount) USING BTREE"
            ));
        }
        let n = 4_800i64;
        for start in (0..n).step_by(100) {
            let end = (start + 100).min(n);
            let mut u_vals = Vec::with_capacity(100);
            let mut lc_vals = Vec::with_capacity(100);
            let mut sf_vals = Vec::with_capacity(100);
            let mut sl_vals = Vec::with_capacity(100);
            for j in start..end {
                let id = j + 1;
                let amt = (id * 17) % 1000;
                u_vals.push(format!("({id},{},{amt})", j % 240));
                lc_vals.push(format!("({id},{},{amt})", j % 4));
                let sf_k = if j < (n * 9) / 10 { -1000 } else { j % 240 };
                let sl_k = if j < (n * 9) / 10 { 1000 } else { j % 240 };
                sf_vals.push(format!("({id},{sf_k},{amt})"));
                sl_vals.push(format!("({id},{sl_k},{amt})"));
            }
            for (tbl, vals) in [
                ("uniform_t", u_vals),
                ("low_card_t", lc_vals),
                ("skew_first_t", sf_vals),
                ("skew_last_t", sl_vals),
            ] {
                seed.exec(&format!(
                    "INSERT INTO {tbl} (id, tenant_id, amount) VALUES {}",
                    vals.join(",")
                ));
            }
        }
        seed.checkpoint().expect("checkpoint cost tables");
        drop(seed);

        let runtime = open(&options);
        assert!(
            std::sync::Arc::clone(&runtime.inner.memory_accounting)
                .elastic_slab_pool()
                .is_enabled(),
            "4 GiB fixture must have elastic slab pool enabled"
        );
        let (u_hits, u_postings, u_skip) = b71b_assert_oracle_parity(
            &runtime,
            "SELECT tenant_id, COUNT(*) AS n, SUM(amount) AS total FROM uniform_t GROUP BY tenant_id ORDER BY tenant_id ASC LIMIT 5",
        );
        assert_eq!(u_hits, 1, "uniform prefix must hit (skip={u_skip:?})");
        assert!(u_postings <= 150, "u_postings={u_postings}");
        for sql in [
            "SELECT tenant_id, COUNT(*) AS n, SUM(amount) AS total FROM uniform_t GROUP BY tenant_id ORDER BY tenant_id ASC",
            "SELECT tenant_id, COUNT(*) AS n, SUM(amount) AS total FROM uniform_t GROUP BY tenant_id ORDER BY tenant_id DESC LIMIT 5",
        ] {
            let (hits, postings, skip) = b71b_assert_oracle_parity(&runtime, sql);
            assert_eq!(hits, 0);
            assert_eq!(postings, 0);
            assert_eq!(skip, Some(super::CoveringBtreeSkipReason::CostGate));
        }
        let (lc_hits, _, lc_skip) = b71b_assert_oracle_parity(
            &runtime,
            "SELECT tenant_id, COUNT(*) AS n, SUM(amount) AS total FROM low_card_t GROUP BY tenant_id ORDER BY tenant_id ASC LIMIT 2",
        );
        assert_eq!(lc_hits, 0, "low-cardinality table must bail via CostGate");
        assert_eq!(lc_skip, Some(super::CoveringBtreeSkipReason::CostGate));
        let (sf_hits, _, sf_skip) = b71b_assert_oracle_parity(
            &runtime,
            "SELECT tenant_id, COUNT(*) AS n, SUM(amount) AS total FROM skew_first_t GROUP BY tenant_id ORDER BY tenant_id ASC LIMIT 2",
        );
        assert_eq!(sf_hits, 0, "90%-hot first key must bail via CostGate");
        assert_eq!(sf_skip, Some(super::CoveringBtreeSkipReason::CostGate));
        let (sl_hits, sl_postings, sl_skip) = b71b_assert_oracle_parity(
            &runtime,
            "SELECT tenant_id, COUNT(*) AS n, SUM(amount) AS total FROM skew_last_t GROUP BY tenant_id ORDER BY tenant_id ASC LIMIT 2",
        );
        assert_eq!(
            sl_hits, 1,
            "90%-hot last key prefix must hit covering BTREE (skip={sl_skip:?})"
        );
        assert!(sl_postings <= 50, "sl_postings={sl_postings}");
        for start in (0..1_100i64).step_by(100) {
            let vals: Vec<String> = (start..start + 100)
                .map(|j| format!("({},{},{})", 10_000 + j, j % 240, j))
                .collect();
            runtime.exec(&format!(
                "INSERT INTO uniform_t (id, tenant_id, amount) VALUES {}",
                vals.join(",")
            ));
        }
        let (ov_hits, _, ov_skip) = b71b_assert_oracle_parity(
            &runtime,
            "SELECT tenant_id, COUNT(*) AS n, SUM(amount) AS total FROM uniform_t GROUP BY tenant_id ORDER BY tenant_id ASC LIMIT 5",
        );
        assert_eq!(ov_hits, 0, "oversized dirty overlay must bail via CostGate");
        assert_eq!(ov_skip, Some(super::CoveringBtreeSkipReason::CostGate));
    }

    fn b74a_sql_oracle(
        runtime: &RedDBRuntime,
        table: &str,
        lo: Option<i64>,
        hi: Option<i64>,
    ) -> (u64, u64, Value, Value, Value, Value) {
        let where_clause = match (lo, hi) {
            (Some(l), Some(h)) => format!(" WHERE bucket BETWEEN {l} AND {h}"),
            (Some(l), None) => format!(" WHERE bucket >= {l}"),
            (None, Some(h)) => format!(" WHERE bucket <= {h}"),
            (None, None) => String::new(),
        };
        let sql = format!(
            "SELECT COUNT(*) AS cnt, COUNT(amount) AS nn, SUM(amount) AS s, AVG(amount) AS a, MIN(amount) AS mn, MAX(amount) AS mx FROM {table}{where_clause}"
        );
        let result = runtime.exec(&sql);
        assert_eq!(result.result.records.len(), 1);
        let row = &result.result.records[0];
        let count = match row.get("cnt").unwrap_or(&Value::Null) {
            Value::Integer(n) => *n as u64,
            Value::BigInt(n) => *n as u64,
            Value::UnsignedInteger(n) => *n,
            other => panic!("unexpected COUNT(*) value: {other:?}"),
        };
        let non_null = match row.get("nn").unwrap_or(&Value::Null) {
            Value::Integer(n) => *n as u64,
            Value::BigInt(n) => *n as u64,
            Value::UnsignedInteger(n) => *n,
            other => panic!("unexpected COUNT(amount) value: {other:?}"),
        };
        (
            count,
            non_null,
            row.get("s").cloned().unwrap_or(Value::Null),
            row.get("a").cloned().unwrap_or(Value::Null),
            row.get("mn").cloned().unwrap_or(Value::Null),
            row.get("mx").cloned().unwrap_or(Value::Null),
        )
    }

    fn b74a_assert_summary_matches_oracle(
        runtime: &RedDBRuntime,
        table: &str,
        index_name: &str,
        lo: Option<i64>,
        hi: Option<i64>,
        span_capacity: usize,
    ) -> super::subtree_summary::SubtreeAggResult {
        let low_val = lo.map(Value::Integer);
        let high_val = hi.map(Value::Integer);
        let (lower_owned, upper_owned) =
            super::encode_prefix_between_bounds(low_val.as_ref(), high_val.as_ref())
                .expect("encode bounds");
        let req = super::SubtreeRangeAggRequest {
            table,
            index_name: Some(index_name),
            prefix_col: None,
            range_col: None,
            agg_col: "amount",
            lower: super::as_slices(&lower_owned),
            upper: super::as_slices(&upper_owned),
            need_extremes: true,
            need_sum: true,
            config: super::subtree_summary::SubtreeSummaryConfig {
                span_capacity,
                ..Default::default()
            },
        };
        let cancel = crate::runtime::query_budget::QueryCancellationHandle::capture();
        let res = runtime
            .index_store_ref()
            .paged_btree_subtree_range_agg(runtime, &req, &cancel)
            .expect("subtree range agg call")
            .expect("subtree summary should answer");

        let (o_cnt, o_nn, o_sum, o_avg, o_min, o_max) = b74a_sql_oracle(runtime, table, lo, hi);
        assert_eq!(
            res.summary.count, o_cnt,
            "COUNT(*) mismatch for {lo:?}..={hi:?}"
        );
        assert_eq!(
            res.summary.non_null_count, o_nn,
            "COUNT(amount) mismatch for {lo:?}..={hi:?}"
        );
        let got_sum = if res.summary.non_null_count == 0 {
            Value::Null
        } else {
            res.summary.sum.to_value()
        };
        match (&got_sum, &o_sum) {
            (Value::Float(a), Value::Float(b)) => {
                assert!((a - b).abs() < 1e-6, "SUM float mismatch: {a} vs {b}");
            }
            _ => assert_eq!(got_sum, o_sum, "SUM mismatch for {lo:?}..={hi:?}"),
        }
        let got_avg = res.summary.avg().map_or(Value::Null, Value::Float);
        match (&got_avg, &o_avg) {
            (Value::Float(a), Value::Float(b)) => {
                assert!((a - b).abs() < 1e-6, "AVG mismatch: {a} vs {b}");
            }
            _ => assert_eq!(got_avg, o_avg, "AVG mismatch for {lo:?}..={hi:?}"),
        }
        let got_min = res.summary.min.map_or(
            Value::Null,
            super::subtree_summary::NumericOrderedValue::to_value,
        );
        let got_max = res.summary.max.map_or(
            Value::Null,
            super::subtree_summary::NumericOrderedValue::to_value,
        );
        assert_eq!(got_min, o_min, "MIN mismatch for {lo:?}..={hi:?}");
        assert_eq!(got_max, o_max, "MAX mismatch for {lo:?}..={hi:?}");
        res
    }

    #[test]
    fn b74a_multi_leaf_between_exact_parity_and_leaf_skip() {
        let dir = tempfile::tempdir().expect("tempdir");
        let options = RedDBOptions::persistent(dir.path().join("b74a_multi_leaf.rdb"))
            .with_memory_budget(64 * 1024 * 1024)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("profile");
        let runtime = open(&options);
        runtime.exec("CREATE TABLE b74a_metrics (id INTEGER, bucket INTEGER, amount INTEGER)");
        runtime.exec(
            "CREATE INDEX idx_b74a_bucket_amount ON b74a_metrics (bucket, amount) USING BTREE",
        );
        let mut id = 1i64;
        for bucket_start in (0..150i64).step_by(5) {
            let mut vals = Vec::with_capacity(150);
            for bucket in bucket_start..(bucket_start + 5) {
                for j in 0..30i64 {
                    if (bucket + j) % 19 == 0 {
                        vals.push(format!("({id},{bucket},NULL)"));
                    } else {
                        let amount = ((bucket * 37 + j * 13) % 500) - 120;
                        vals.push(format!("({id},{bucket},{amount})"));
                    }
                    id += 1;
                }
            }
            runtime.exec(&format!(
                "INSERT INTO b74a_metrics (id, bucket, amount) VALUES {}",
                vals.join(",")
            ));
        }
        runtime.flush().expect("checkpoint");
        assert!(
            !runtime.paged_btree_has_subtree_summary("b74a_metrics", "idx_b74a_bucket_amount"),
            "adjunct subtree summary must be strictly opt-in (None by default)"
        );
        let wide_default = b74a_assert_summary_matches_oracle(
            &runtime,
            "b74a_metrics",
            "idx_b74a_bucket_amount",
            Some(15),
            Some(135),
            512,
        );
        assert!(wide_default.telemetry.used_summary);
        assert!(
            wide_default.telemetry.leaves_skipped >= 5,
            "expected >= 5 skipped leaves, got {:?}",
            wide_default.telemetry
        );
        assert!(
            wide_default.telemetry.leaves_visited <= 2,
            "expected <= 2 boundary leaves visited, got {:?}",
            wide_default.telemetry
        );
        assert!(runtime.paged_btree_has_subtree_summary("b74a_metrics", "idx_b74a_bucket_amount"));
        let small = b74a_assert_summary_matches_oracle(
            &runtime,
            "b74a_metrics",
            "idx_b74a_bucket_amount",
            Some(50),
            Some(51),
            512,
        );
        assert!(!small.telemetry.used_summary);
        assert_eq!(
            small.telemetry.fallback_reason,
            Some(super::subtree_summary::SubtreeFallbackReason::SmallGroup)
        );
        assert_eq!(small.telemetry.leaves_skipped, 0);
        let wide_64 = b74a_assert_summary_matches_oracle(
            &runtime,
            "b74a_metrics",
            "idx_b74a_bucket_amount",
            Some(20),
            Some(125),
            64,
        );
        assert!(wide_64.telemetry.used_summary);
        assert!(wide_64.telemetry.leaves_skipped >= 40);
        assert!(wide_64.telemetry.leaves_visited <= 2);
        let full = b74a_assert_summary_matches_oracle(
            &runtime,
            "b74a_metrics",
            "idx_b74a_bucket_amount",
            None,
            None,
            64,
        );
        assert!(full.telemetry.used_summary);
        assert_eq!(full.telemetry.leaves_visited, 0);
        assert_eq!(full.telemetry.leaves_skipped, full.telemetry.leaves_total);
        let empty = b74a_assert_summary_matches_oracle(
            &runtime,
            "b74a_metrics",
            "idx_b74a_bucket_amount",
            Some(120),
            Some(30),
            64,
        );
        assert_eq!(empty.summary.count, 0);
        assert_eq!(empty.summary.non_null_count, 0);
        let json = runtime
            .paged_btree_subtree_range_agg_json(
                "b74a_metrics",
                Some("idx_b74a_bucket_amount"),
                "amount",
                Some(&Value::Integer(20)),
                Some(&Value::Integer(125)),
                true,
                true,
                Some(64),
            )
            .expect("json call")
            .expect("json result");
        assert_eq!(json["count"].as_u64(), Some(wide_64.summary.count));
        assert_eq!(
            json["non_null_count"].as_u64(),
            Some(wide_64.summary.non_null_count)
        );
        assert_eq!(json["telemetry"]["used_summary"].as_bool(), Some(true));
    }

    #[test]
    fn b74a_repair_on_read_insert_update_delete_extremes_nulls_and_mixed_types() {
        let dir = tempfile::tempdir().expect("tempdir");
        let options = RedDBOptions::persistent(dir.path().join("b74a_repair.rdb"))
            .with_memory_budget(64 * 1024 * 1024)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("profile");
        let runtime = open(&options);
        runtime.exec("CREATE TABLE b74a_rw (id INTEGER, bucket INTEGER, amount INTEGER)");
        runtime.exec("CREATE INDEX idx_b74a_rw ON b74a_rw (bucket, amount) USING BTREE");
        let mut id = 1i64;
        for chunk in (1..=120i64).step_by(10) {
            let mut vals = Vec::with_capacity(100);
            for bucket in chunk..(chunk + 10) {
                for j in 0..10i64 {
                    let amount = if bucket == 60 && j == 0 {
                        -99_999
                    } else if bucket == 60 && j == 9 {
                        99_999
                    } else {
                        bucket * 10 + j
                    };
                    vals.push(format!("({id},{bucket},{amount})"));
                    id += 1;
                }
            }
            runtime.exec(&format!(
                "INSERT INTO b74a_rw (id, bucket, amount) VALUES {}",
                vals.join(",")
            ));
        }
        runtime.flush().expect("checkpoint");
        let base = b74a_assert_summary_matches_oracle(
            &runtime,
            "b74a_rw",
            "idx_b74a_rw",
            Some(15),
            Some(105),
            64,
        );
        assert!(base.telemetry.used_summary);
        assert!(base.telemetry.leaves_skipped >= 10);
        assert_eq!(base.telemetry.repaired_rows, 0);
        runtime.exec(
            "INSERT INTO b74a_rw (id, bucket, amount) VALUES \
                 (5001, 55, 4242), (5002, -5, 777), (5003, 500, 888), (5004, 55, NULL)",
        );
        let after_ins = b74a_assert_summary_matches_oracle(
            &runtime,
            "b74a_rw",
            "idx_b74a_rw",
            Some(15),
            Some(105),
            64,
        );
        assert!(after_ins.telemetry.used_summary);
        assert_eq!(after_ins.telemetry.repaired_rows, 4);
        let full_after_ins =
            b74a_assert_summary_matches_oracle(&runtime, "b74a_rw", "idx_b74a_rw", None, None, 64);
        assert_eq!(full_after_ins.telemetry.repaired_rows, 0);
        runtime.exec("UPDATE b74a_rw SET amount = 12345 WHERE bucket = 50 AND amount = 500");
        runtime.exec("UPDATE b74a_rw SET bucket = 200 WHERE bucket = 40 AND amount = 401");
        runtime.exec(
            "UPDATE b74a_rw SET bucket = 45, amount = -7777 WHERE bucket = 2 AND amount = 21",
        );
        let after_upd = b74a_assert_summary_matches_oracle(
            &runtime,
            "b74a_rw",
            "idx_b74a_rw",
            Some(15),
            Some(105),
            64,
        );
        assert!(after_upd.telemetry.used_summary);
        assert!(after_upd.telemetry.repaired_rows >= 3);
        runtime.exec("DELETE FROM b74a_rw WHERE bucket = 60 AND amount = -99999");
        runtime.exec("DELETE FROM b74a_rw WHERE bucket = 60 AND amount = 99999");
        let after_del_extremes = b74a_assert_summary_matches_oracle(
            &runtime,
            "b74a_rw",
            "idx_b74a_rw",
            Some(15),
            Some(105),
            64,
        );
        assert!(after_del_extremes.telemetry.used_summary);
        assert_eq!(after_del_extremes.telemetry.repaired_rows, 2);
        assert!(
            after_del_extremes.telemetry.repaired_extreme_leaves >= 1,
            "deleting interior MIN/MAX must trigger targeted leaf extreme repair: {:?}",
            after_del_extremes.telemetry
        );
        runtime.exec("BEGIN");
        runtime.exec("INSERT INTO b74a_rw (id, bucket, amount) VALUES (9001, 55, 555555)");
        runtime.exec("ROLLBACK");
        let after_rollback = b74a_assert_summary_matches_oracle(
            &runtime,
            "b74a_rw",
            "idx_b74a_rw",
            Some(15),
            Some(105),
            64,
        );
        assert_eq!(
            after_rollback.summary.count,
            after_del_extremes.summary.count
        );
        assert_eq!(after_rollback.summary.sum, after_del_extremes.summary.sum);
        runtime.exec("CREATE TABLE b74a_flt (id INTEGER, bucket INTEGER, amount FLOAT)");
        runtime.exec("CREATE INDEX idx_b74a_flt ON b74a_flt (bucket, amount) USING BTREE");
        let mut fid = 1i64;
        for chunk in (1..=60i64).step_by(10) {
            let mut vals = Vec::with_capacity(100);
            for bucket in chunk..(chunk + 10) {
                for j in 0..10i64 {
                    let amount = if bucket == 30 && j == 0 {
                        1.0e12_f64
                    } else {
                        (bucket as f64) * 0.25 + (j as f64) * 0.125
                    };
                    vals.push(format!("({fid},{bucket},{amount})"));
                    fid += 1;
                }
            }
            runtime.exec(&format!(
                "INSERT INTO b74a_flt (id, bucket, amount) VALUES {}",
                vals.join(",")
            ));
        }
        runtime.flush().expect("float checkpoint");
        let _ = b74a_assert_summary_matches_oracle(
            &runtime,
            "b74a_flt",
            "idx_b74a_flt",
            Some(5),
            Some(55),
            64,
        );
        runtime.exec("DELETE FROM b74a_flt WHERE bucket = 30 AND amount > 1000000.0");
        let flt_after = b74a_assert_summary_matches_oracle(
            &runtime,
            "b74a_flt",
            "idx_b74a_flt",
            Some(5),
            Some(55),
            64,
        );
        assert!(flt_after.telemetry.used_summary);
        assert!(
            flt_after.telemetry.repaired_extreme_leaves >= 1,
            "deleting float must trigger targeted leaf sum recompute"
        );
    }

    #[test]
    fn b74a_deferred_delete_revision_le_cut_never_resurrects() {
        use super::subtree_summary::{BasePriorKey, SubtreeSummaryConfig, SubtreeSummaryTree};
        use crate::storage::unified::hash_index::DeferredRows;

        let dir = tempfile::tempdir().expect("tempdir");
        let options = RedDBOptions::persistent(dir.path().join("b74a_deferred.rdb"))
            .with_memory_budget(64 * 1024 * 1024)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("profile");
        let runtime = open(&options);
        runtime.exec("CREATE TABLE b74a_def (id INTEGER, bucket INTEGER, amount INTEGER)");
        runtime.exec("CREATE INDEX idx_b74a_def ON b74a_def (bucket, amount) USING BTREE");
        let mut id = 1i64;
        for chunk in (0..60i64).step_by(10) {
            let mut vals = Vec::with_capacity(100);
            for bucket in chunk..(chunk + 10) {
                for j in 0..10i64 {
                    let amount = bucket * 100 + j + 1;
                    vals.push(format!("({id},{bucket},{amount})"));
                    id += 1;
                }
            }
            runtime.exec(&format!(
                "INSERT INTO b74a_def (id, bucket, amount) VALUES {}",
                vals.join(",")
            ));
        }
        runtime.flush().expect("checkpoint");
        let provider = runtime
            .index_store_ref()
            .paged_btrees
            .read()
            .get(&("b74a_def".to_string(), "idx_b74a_def".to_string()))
            .cloned()
            .expect("provider");
        let index = runtime
            .db()
            .store()
            .secondary_index_unfenced(&provider.collection, &provider.name, &provider.identity)
            .expect("published index");

        let mut all_base: Vec<(Vec<u8>, EntityId, i64)> = Vec::new();
        index
            .try_for_each(|key, eid| {
                let Some(super::subtree_summary::NumericOrderedValue::Integer(amt)) =
                    super::subtree_summary::decode_ordered_numeric_column(key, 1).expect("decode")
                else {
                    panic!("expected integer amount");
                };
                all_base.push((key.to_vec(), eid, amt));
                Ok(())
            })
            .expect("scan base");
        assert_eq!(all_base.len(), 600);
        let (victim_key, victim_id, victim_amount) = all_base[300].clone();
        let (second_victim_key, second_victim_id, second_victim_amount) = all_base[350].clone();
        let mut overlay = super::OverlayBtree::default();
        overlay.remove_with_prior(victim_id, BasePriorKey::Known(victim_key.clone()));
        let cut = overlay.revision;
        let new_eid = EntityId::new(999_999);
        let new_key = provider
            .projection
            .project_fields(
                new_eid,
                &[
                    ("bucket".to_string(), Value::Integer(30)),
                    ("amount".to_string(), Value::Integer(7777)),
                ],
            )
            .expect("project");
        overlay.insert_with_prior(new_key.clone(), new_eid, BasePriorKey::Absent);

        let deferred_set: std::collections::HashSet<EntityId> =
            std::iter::once(victim_id).collect();
        assert!(overlay
            .retire_through(cut, DeferredRows::Rows(&deferred_set))
            .is_none());
        assert_eq!(
            overlay.memory_bytes(),
            overlay.recounted_bytes(),
            "memory accounting must remain exact after deferred retire_through"
        );
        let (victim_rev, victim_entry) = &overlay.touched[&victim_id];
        assert!(*victim_rev <= cut);
        assert!(victim_entry.is_none());
        assert_eq!(
            overlay.base_prior_keys.get(&victim_id),
            Some(&BasePriorKey::Known(victim_key))
        );
        let touched_seed: std::collections::HashMap<EntityId, Option<Vec<u8>>> = overlay
            .touched
            .iter()
            .map(|(&eid, (_, k))| (eid, k.clone()))
            .collect();
        let config = SubtreeSummaryConfig {
            span_capacity: 64,
            ..Default::default()
        };
        let mut tree =
            SubtreeSummaryTree::build(&index, 1, 1, overlay.revision, &touched_seed, config)
                .expect("build")
                .expect("tree");

        let expected_count = (all_base.len() as u64) - 1 + 1;
        let expected_sum: i128 = all_base
            .iter()
            .map(|(_, _, a)| i128::from(*a))
            .sum::<i128>()
            - i128::from(victim_amount)
            + 7777;
        let res = tree
            .query_range(&index, super::Unbounded, super::Unbounded, true, true, 0)
            .expect("query")
            .expect("result");
        assert!(res.telemetry.used_summary);
        assert_eq!(
            res.summary.count, expected_count,
            "CRITICAL P0: deferred DELETE with rev <= cut MUST NOT resurrect!"
        );
        assert_eq!(
            res.summary.sum,
            super::subtree_summary::NumericSum::Int(expected_sum)
        );
        overlay.remove_with_prior(second_victim_id, BasePriorKey::Known(second_victim_key));
        let ids = overlay
            .delta_ring
            .coalesced_ids_since(tree.applied_revision())
            .expect("ring ids");
        assert_eq!(ids, vec![second_victim_id]);
        let deltas: Vec<_> = ids
            .into_iter()
            .map(|eid| {
                let (_, key_opt) = &overlay.touched[&eid];
                let prior = overlay.base_prior_keys[&eid].clone();
                (eid, key_opt.clone(), prior)
            })
            .collect();
        let repaired = tree
            .apply_repair_batch(overlay.revision, &deltas)
            .expect("repair");
        assert_eq!(repaired, 1);
        let res2 = tree
            .query_range(
                &index,
                super::Unbounded,
                super::Unbounded,
                true,
                true,
                repaired,
            )
            .expect("query2")
            .expect("result2");
        assert_eq!(res2.summary.count, expected_count - 1);
        assert_eq!(
            res2.summary.sum,
            super::subtree_summary::NumericSum::Int(
                expected_sum - i128::from(second_victim_amount)
            )
        );
    }

    #[test]
    fn b74a_ring_overflow_generation_bump_reopen_invalidation_and_zero_disk_diff() {
        use super::subtree_summary::{
            OverlayDeltaRing, SubtreeFallbackReason, SubtreeSummaryConfig,
            OVERLAY_DELTA_RING_CAPACITY,
        };
        let mut ring = OverlayDeltaRing::default();
        for rev in 1..=(OVERLAY_DELTA_RING_CAPACITY as u64) {
            ring.record(rev, EntityId::new(rev % 37));
        }
        let ids_ok = ring
            .coalesced_ids_since(0)
            .expect("exact capacity 1024 must succeed");
        assert_eq!(ids_ok.len(), 37);
        ring.record((OVERLAY_DELTA_RING_CAPACITY as u64) + 1, EntityId::new(99));
        assert!(
            ring.coalesced_ids_since(0).is_none(),
            "1,025th revision must fail closed with None"
        );
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("b74a_lifecycle.rdb");
        let options = RedDBOptions::persistent(&db_path)
            .with_memory_budget(64 * 1024 * 1024)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("profile");
        let runtime = open(&options);
        runtime.exec("CREATE TABLE b74a_life (id INTEGER, bucket INTEGER, amount INTEGER)");
        runtime.exec("CREATE INDEX idx_b74a_life ON b74a_life (bucket, amount) USING BTREE");
        let mut id = 1i64;
        for chunk in (0..60i64).step_by(10) {
            let mut vals = Vec::with_capacity(100);
            for bucket in chunk..(chunk + 10) {
                for j in 0..10i64 {
                    vals.push(format!("({id},{bucket},{})", bucket * 10 + j));
                    id += 1;
                }
            }
            runtime.exec(&format!(
                "INSERT INTO b74a_life (id, bucket, amount) VALUES {}",
                vals.join(",")
            ));
        }
        runtime.flush().expect("checkpoint 1");
        let r0 = b74a_assert_summary_matches_oracle(
            &runtime,
            "b74a_life",
            "idx_b74a_life",
            Some(5),
            Some(55),
            64,
        );
        assert!(r0.telemetry.used_summary);
        assert!(runtime.paged_btree_has_subtree_summary("b74a_life", "idx_b74a_life"));
        for step in 0..1_025i64 {
            runtime.exec(&format!(
                "UPDATE b74a_life SET amount = {} WHERE id = 1",
                10_000 + step
            ));
        }
        let (lower_owned, upper_owned) = super::encode_prefix_between_bounds(
            Some(&Value::Integer(5)),
            Some(&Value::Integer(55)),
        )
        .expect("bounds");
        let req = super::SubtreeRangeAggRequest {
            table: "b74a_life",
            index_name: Some("idx_b74a_life"),
            prefix_col: None,
            range_col: None,
            agg_col: "amount",
            lower: super::as_slices(&lower_owned),
            upper: super::as_slices(&upper_owned),
            need_extremes: true,
            need_sum: true,
            config: SubtreeSummaryConfig {
                span_capacity: 64,
                ..Default::default()
            },
        };
        let cancel = crate::runtime::query_budget::QueryCancellationHandle::capture();
        let overflow_err = runtime
            .index_store_ref()
            .paged_btree_subtree_range_agg(&runtime, &req, &cancel)
            .expect("call")
            .expect_err("must fail closed on ring overflow");
        assert_eq!(overflow_err, SubtreeFallbackReason::RingOverflow);
        assert!(
            !runtime.paged_btree_has_subtree_summary("b74a_life", "idx_b74a_life"),
            "ring overflow must evict stale summary"
        );
        let churn_err = runtime
            .index_store_ref()
            .paged_btree_subtree_range_agg(&runtime, &req, &cancel)
            .expect("call")
            .expect_err("must fail closed on churn gate");
        assert_eq!(churn_err, SubtreeFallbackReason::ChurnGate);
        let mut high_churn_req = req;
        high_churn_req.config.max_overlay_churn = 4_096;
        let rebuilt = runtime
            .index_store_ref()
            .paged_btree_subtree_range_agg(&runtime, &high_churn_req, &cancel)
            .expect("call")
            .expect("rebuild should succeed");
        assert!(rebuilt.telemetry.used_summary);
        let (o_cnt, o_nn, o_sum, _, o_min, o_max) =
            b74a_sql_oracle(&runtime, "b74a_life", Some(5), Some(55));
        assert_eq!(rebuilt.summary.count, o_cnt);
        assert_eq!(rebuilt.summary.non_null_count, o_nn);
        assert_eq!(rebuilt.summary.sum.to_value(), o_sum);
        assert_eq!(
            rebuilt.summary.min.map_or(
                Value::Null,
                super::subtree_summary::NumericOrderedValue::to_value
            ),
            o_min
        );
        assert_eq!(
            rebuilt.summary.max.map_or(
                Value::Null,
                super::subtree_summary::NumericOrderedValue::to_value
            ),
            o_max
        );
        assert!(runtime.paged_btree_has_subtree_summary("b74a_life", "idx_b74a_life"));
        runtime.flush().expect("checkpoint 2");
        assert!(
            !runtime.paged_btree_has_subtree_summary("b74a_life", "idx_b74a_life"),
            "checkpoint generation bump must invalidate cached subtree summary"
        );
        drop(runtime);
        let bytes_before = std::fs::read(&db_path).expect("read rdb before");

        let runtime2 = open(&options);
        assert!(
            !runtime2.paged_btree_has_subtree_summary("b74a_life", "idx_b74a_life"),
            "fresh reopen must start with zero attached subtree summary"
        );
        let after_reopen = b74a_assert_summary_matches_oracle(
            &runtime2,
            "b74a_life",
            "idx_b74a_life",
            Some(5),
            Some(55),
            64,
        );
        assert!(after_reopen.telemetry.used_summary);
        assert!(after_reopen.telemetry.leaves_skipped >= 4);
        assert!(runtime2.paged_btree_has_subtree_summary("b74a_life", "idx_b74a_life"));
        drop(runtime2);
        let bytes_after = std::fs::read(&db_path).expect("read rdb after");
        assert_eq!(
            bytes_before, bytes_after,
            "adjunct subtree summary must be strictly in-RAM with 0 disk bytes written"
        );
    }

    #[test]
    fn b74a_duplicate_boundary_keys_stay_strictly_disjoint() {
        let dir = tempfile::tempdir().expect("tempdir");
        let options = RedDBOptions::persistent(dir.path().join("b74a_dups.rdb"))
            .with_memory_budget(64 * 1024 * 1024)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("profile");
        let runtime = open(&options);
        runtime.exec("CREATE TABLE b74a_dup (id INTEGER, bucket INTEGER, amount INTEGER)");
        runtime.exec("CREATE INDEX idx_b74a_dup ON b74a_dup (bucket, amount) USING BTREE");
        let mut id = 1i64;
        for group in (0..40i64).step_by(4) {
            let mut vals = Vec::with_capacity(100);
            for g in group..(group + 4) {
                for _ in 0..25 {
                    vals.push(format!("({id},{g},{})", g * 7));
                    id += 1;
                }
            }
            runtime.exec(&format!(
                "INSERT INTO b74a_dup (id, bucket, amount) VALUES {}",
                vals.join(",")
            ));
        }
        runtime.flush().expect("checkpoint");

        for (lo, hi) in [(0, 39), (3, 35), (8, 28), (12, 24), (1, 10)] {
            let r = b74a_assert_summary_matches_oracle(
                &runtime,
                "b74a_dup",
                "idx_b74a_dup",
                Some(lo),
                Some(hi),
                64,
            );
            assert!(
                r.telemetry.used_summary,
                "range {lo}..={hi} should use summary"
            );
        }
        runtime.exec("DELETE FROM b74a_dup WHERE id IN (51, 52, 126, 251, 501)");
        runtime.exec("UPDATE b74a_dup SET amount = 999 WHERE id IN (76, 301)");

        for (lo, hi) in [(0, 39), (2, 36), (5, 30), (10, 25)] {
            let _ = b74a_assert_summary_matches_oracle(
                &runtime,
                "b74a_dup",
                "idx_b74a_dup",
                Some(lo),
                Some(hi),
                64,
            );
        }
    }

    #[test]
    fn b74c_grouped_deferred_delete_non_resurrection_and_duplicate_boundary_keys() {
        use super::subtree_summary::{
            BasePriorKey, NumericSum, SubtreeSummaryConfig, SubtreeSummaryTree,
        };
        use crate::storage::unified::hash_index::DeferredRows;

        let dir = tempfile::tempdir().expect("tempdir");
        let options = RedDBOptions::persistent(dir.path().join("b74c_def_dup.rdb"))
            .with_memory_budget(64 * 1024 * 1024)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("profile");
        let runtime = crate::storage::RedDB::with_disk_residency_for_qualification(|| {
            RedDBRuntime::with_options(options.clone())
        })
        .expect("runtime");
        runtime.exec("CREATE TABLE b74c_dup (id INTEGER, bucket INTEGER, amount INTEGER)");
        runtime.exec("CREATE INDEX idx_b74c_dup ON b74c_dup (bucket, amount) USING BTREE");
        let mut id = 1i64;
        for bucket in [1i64, 2, 3] {
            let mut vals = Vec::with_capacity(260);
            for _ in 0..100 {
                vals.push(format!("({id}, {bucket}, 42)"));
                id += 1;
            }
            for j in 0..160i64 {
                vals.push(format!("({id}, {bucket}, {})", j + 100));
                id += 1;
            }
            runtime.exec(&format!(
                "INSERT INTO b74c_dup (id, bucket, amount) VALUES {}",
                vals.join(",")
            ));
        }
        runtime.flush().expect("checkpoint");

        let provider = {
            let guard = runtime.index_store_ref().paged_btrees.read();
            Arc::clone(
                guard
                    .get(&("b74c_dup".to_string(), "idx_b74c_dup".to_string()))
                    .expect("provider"),
            )
        };
        let store = runtime.db().store();
        let index = store
            .secondary_index_unfenced(&provider.collection, &provider.name, &provider.identity)
            .expect("published index");

        let mut all_base: Vec<(Vec<u8>, EntityId, i64, i64)> = Vec::new();
        index
            .try_for_each(|key, eid| {
                let b_len = super::encoded_prefix_len(key, 1).expect("prefix len");
                let Some(Value::Integer(b)) = super::decode_ordered_group_key(&key[..b_len]) else {
                    panic!("expected integer bucket");
                };
                let Some(super::subtree_summary::NumericOrderedValue::Integer(a)) =
                    super::subtree_summary::decode_ordered_numeric_column(key, 1).expect("decode")
                else {
                    panic!("expected integer amount");
                };
                all_base.push((key.to_vec(), eid, b, a));
                Ok(())
            })
            .expect("walk base");
        assert_eq!(all_base.len(), 780);
        let (v1_key, v1_id, _, v1_amt) = all_base[50].clone();
        let (v2_key, v2_id, _, v2_amt) = all_base[380].clone();
        let mut overlay = super::OverlayBtree::default();
        overlay.remove_with_prior(v1_id, BasePriorKey::Known(v1_key));
        overlay.remove_with_prior(v2_id, BasePriorKey::Known(v2_key));
        let cut = overlay.revision;

        let new_eid = EntityId::new(888_888);
        let new_key = provider
            .projection
            .project_fields(
                new_eid,
                &[
                    ("bucket".to_string(), Value::Integer(3)),
                    ("amount".to_string(), Value::Integer(5000)),
                ],
            )
            .expect("project");
        overlay.insert_with_prior(new_key, new_eid, BasePriorKey::Absent);

        let deferred_set: std::collections::HashSet<EntityId> =
            [v1_id, v2_id].into_iter().collect();
        assert!(overlay
            .retire_through(cut, DeferredRows::Rows(&deferred_set))
            .is_none());

        let touched_seed: std::collections::HashMap<EntityId, Option<Vec<u8>>> = overlay
            .touched
            .iter()
            .map(|(&eid, (_, k))| (eid, k.clone()))
            .collect();
        let mut tree = SubtreeSummaryTree::build(
            &index,
            1,
            1,
            overlay.revision,
            &touched_seed,
            SubtreeSummaryConfig {
                span_capacity: 64,
                ..Default::default()
            },
        )
        .expect("build")
        .expect("tree");

        let cancel = crate::runtime::query_budget::QueryCancellationHandle::capture();
        let grouped = tree
            .query_grouped(
                &index, None, true, true, 0, None, 1000, true, true, 0, &cancel,
            )
            .expect("grouped")
            .expect("ok");

        assert!(
            grouped.telemetry.used_summary && grouped.telemetry.leaves_skipped > 0,
            "large groups with duplicate boundary keys must skip interior leaves: {:?}",
            grouped.telemetry
        );
        assert_eq!(grouped.groups.len(), 3);

        let base_sum_per_group: i128 = 100 * 42 + (0..160i128).map(|j| j + 100).sum::<i128>();
        assert_eq!(grouped.groups[0].0, Value::Integer(1));
        assert_eq!(grouped.groups[0].1.count, 259);
        assert_eq!(
            grouped.groups[0].1.sum,
            NumericSum::Int(base_sum_per_group - i128::from(v1_amt))
        );

        assert_eq!(grouped.groups[1].0, Value::Integer(2));
        assert_eq!(grouped.groups[1].1.count, 259);
        assert_eq!(
            grouped.groups[1].1.sum,
            NumericSum::Int(base_sum_per_group - i128::from(v2_amt))
        );

        assert_eq!(grouped.groups[2].0, Value::Integer(3));
        assert_eq!(grouped.groups[2].1.count, 261);
        assert_eq!(
            grouped.groups[2].1.sum,
            NumericSum::Int(base_sum_per_group + 5000)
        );
    }

    #[test]
    fn paged_btree_selectivity_ranking_beats_alphabetical_order_and_in_lists() {
        let directory = tempfile::tempdir().expect("skewed btree fixture dir");
        let options = RedDBOptions::persistent(directory.path().join("skewed_btree.rdb"))
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true);
        let seed = RedDBRuntime::with_options(options.clone()).expect("seed runtime");

        for sql in [
            "CREATE TABLE turn_items (
                turn_item_id TEXT,
                thread_id TEXT,
                run_id TEXT,
                node_id TEXT,
                type TEXT,
                status TEXT
            )",
            "CREATE INDEX idx_a_thread_id ON turn_items (thread_id) USING BTREE",
            "CREATE INDEX idx_b_type ON turn_items (type) USING BTREE",
            "CREATE INDEX idx_c_run_id ON turn_items (run_id) USING BTREE",
            "CREATE INDEX idx_d_node_id ON turn_items (node_id) USING BTREE",
            "CREATE UNIQUE INDEX idx_z_turn_item_id ON turn_items (turn_item_id) USING BTREE",
            "CREATE TABLE orchestration_events (
                event_id INTEGER,
                aggregate_kind TEXT,
                stream_id TEXT,
                stream_version INTEGER
            )",
            "CREATE INDEX idx_a_aggregate_kind ON orchestration_events (aggregate_kind) USING BTREE",
            "CREATE INDEX idx_z_stream_id ON orchestration_events (stream_id) USING BTREE",
            "CREATE INDEX idx_z_stream_version ON orchestration_events (stream_version) USING BTREE",
        ] {
            seed.execute_query(sql).expect(sql);
        }
        for chunk_start in (0..2_000usize).step_by(200) {
            let items = (chunk_start..chunk_start + 200)
                .map(|i| {
                    let thread = if i < 1_000 {
                        "thread-hot".to_string()
                    } else {
                        format!("thread-{}", i / 5)
                    };
                    let item_type = if i < 5 {
                        "run_interrupt_request"
                    } else if i % 2 == 0 {
                        "user_message"
                    } else if i % 3 == 0 {
                        "tool_call"
                    } else if i % 5 == 0 {
                        "assistant_message"
                    } else {
                        "text_delta"
                    };
                    let status = if i % 3 == 0 {
                        "cancelled"
                    } else if i % 2 == 0 {
                        "completed"
                    } else {
                        "running"
                    };
                    format!(
                        "('item-{i}', '{thread}', 'run-{}', 'node-{i}', '{item_type}', '{status}')",
                        i / 5
                    )
                })
                .collect::<Vec<_>>()
                .join(", ");
            seed.execute_query(&format!(
                "INSERT INTO turn_items (turn_item_id, thread_id, run_id, node_id, type, status) VALUES {items}"
            ))
            .expect("insert turn_items");

            let events = (chunk_start..chunk_start + 200)
                .map(|i| {
                    let kind = if i % 2 == 0 { "thread" } else { "run" };
                    format!("({i}, '{kind}', 'stream-{}', {})", i / 5, (i % 5) + 1)
                })
                .collect::<Vec<_>>()
                .join(", ");
            seed.execute_query(&format!(
                "INSERT INTO orchestration_events (event_id, aggregate_kind, stream_id, stream_version) VALUES {events}"
            ))
            .expect("insert orchestration_events");
        }
        seed.checkpoint().expect("checkpoint seed");
        drop(seed);

        for phase in ["without_analyze", "with_analyze"] {
            let runtime = open(&options);
            runtime
                .execute_query("SET CONFIG runtime.result_cache.enabled = false")
                .expect("disable result cache");
            if phase == "with_analyze" {
                runtime
                    .execute_query("ANALYZE turn_items")
                    .expect("analyze turn_items");
                runtime
                    .execute_query("ANALYZE orchestration_events")
                    .expect("analyze orchestration_events");
                use crate::storage::query::planner::stats_provider::CatalogStatsProvider;
                use crate::storage::query::planner::StatsProvider;
                let db = runtime.db();
                let stats_provider = CatalogStatsProvider::from_db(db.as_ref());
                assert!(
                    stats_provider
                        .index_stats("turn_items", "thread_id")
                        .is_some(),
                    "ANALYZE must persist turn_items stats before NoScan"
                );
            }
            deny_scan_table(&runtime, "turn_items");
            deny_scan_table(&runtime, "orchestration_events");
            let pk_filter = Filter::And(
                Box::new(Filter::Compare {
                    field: FieldRef::column("turn_items", "thread_id"),
                    op: reddb_rql::ast::CompareOp::Eq,
                    value: Value::text("thread-hot"),
                }),
                Box::new(Filter::Compare {
                    field: FieldRef::column("turn_items", "turn_item_id"),
                    op: reddb_rql::ast::CompareOp::Eq,
                    value: Value::text("item-42"),
                }),
            );
            let choices = runtime
                .index_store_ref()
                .paged_btree_choices("turn_items", &pk_filter);
            assert_eq!(
                choices.first().expect("ranked choice").0.name,
                "idx_z_turn_item_id",
                "{phase}: UNIQUE equality must outrank alphabetical idx_a_thread_id"
            );
            POINT_FETCHES.set(0);
            let p1 = runtime
                .execute_query(
                    "SELECT turn_item_id FROM turn_items
                     WHERE thread_id = 'thread-hot'
                       AND type = 'run_interrupt_request'
                       AND status <> 'cancelled'",
                )
                .expect("pattern 1");
            assert_eq!(p1.result.records.len(), 3, "{phase}: pattern 1 count");
            assert!(
                POINT_FETCHES.get() <= 20,
                "{phase}: pattern 1 fetched {} rows (expected <= 20, not 1,000)",
                POINT_FETCHES.get()
            );
            POINT_FETCHES.set(0);
            let p2 = runtime
                .execute_query(
                    "SELECT turn_item_id FROM turn_items
                     WHERE run_id IN ('run-2', 'run-3', 'run-4', 'run-5', 'run-6')
                       AND thread_id = 'thread-hot'
                       AND type = 'user_message'",
                )
                .expect("pattern 2");
            assert!(
                !p2.result.records.is_empty(),
                "{phase}: pattern 2 non-empty"
            );
            assert!(
                POINT_FETCHES.get() <= 60,
                "{phase}: pattern 2 fetched {} rows (expected <= 60, not 1,000)",
                POINT_FETCHES.get()
            );
            POINT_FETCHES.set(0);
            let p3 = runtime
                .execute_query(
                    "SELECT turn_item_id FROM turn_items
                     WHERE node_id IN ('node-42') AND thread_id = 'thread-hot'",
                )
                .expect("pattern 3");
            assert_eq!(p3.result.records.len(), 1, "{phase}: pattern 3 count");
            assert!(
                POINT_FETCHES.get() <= 4,
                "{phase}: pattern 3 fetched {} rows (expected <= 4)",
                POINT_FETCHES.get()
            );
            POINT_FETCHES.set(0);
            let p4 = runtime
                .execute_query(
                    "SELECT event_id, stream_version FROM orchestration_events
                     WHERE aggregate_kind = 'thread' AND stream_id = 'stream-4'
                     ORDER BY stream_version DESC LIMIT 1",
                )
                .expect("pattern 4");
            assert_eq!(p4.result.records.len(), 1, "{phase}: pattern 4 count");
            assert_eq!(
                p4.result.records[0].get("stream_version"),
                Some(&Value::Integer(5)),
                "{phase}: pattern 4 max stream_version"
            );
            assert!(
                POINT_FETCHES.get() <= 20,
                "{phase}: pattern 4 fetched {} rows (expected <= 20, not 1,000)",
                POINT_FETCHES.get()
            );
            POINT_FETCHES.set(0);
            let p5 = runtime
                .execute_query(
                    "SELECT turn_item_id FROM turn_items
                     WHERE thread_id = 'thread-hot' AND turn_item_id = 'item-42'
                     LIMIT 1",
                )
                .expect("pattern 5");
            assert_eq!(p5.result.records.len(), 1, "{phase}: pattern 5 count");
            assert!(
                POINT_FETCHES.get() <= 4,
                "{phase}: pattern 5 fetched {} rows (expected <= 4)",
                POINT_FETCHES.get()
            );
        }
    }
}
