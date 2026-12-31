use std::cmp::Ordering as CmpOrdering;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use parking_lot::{Mutex, MutexGuard, RwLock};

use super::entity::{EntityData, EntityId, EntityKind, UnifiedEntity};
use super::tokenization::{
    push_text_tokens, push_text_tokens_into, push_u64_id_tokens_into, push_value_tokens,
    push_value_tokens_into, TokenSink, MAX_INDEX_TOKENS,
};
use reddb_types::Value;

const MAX_FIELD_INDEX_PAIRS: usize = 1024;
const PARALLEL_PREPARE_THRESHOLD: usize = 64;
pub const BM25_K1: f32 = 1.2;
pub const BM25_B: f32 = 0.75;

type CollectionId = u32;

#[derive(Debug, Clone)]
pub struct ContextPosting {
    pub entity_id: EntityId,
    pub collection: String,
    pub field: String,
}

#[derive(Debug, Clone, Copy)]
struct CompactTokenPosting {
    entity_id: EntityId,
    doc_len: u32,
    tf: u32,
}

const _: () = assert!(std::mem::size_of::<CompactTokenPosting>() == 16);

#[derive(Debug, Clone)]
pub struct ContextSearchHit {
    pub entity_id: EntityId,
    pub collection: String,
    pub score: f32,
    pub matched_tokens: usize,
    pub total_tokens: usize,
}

#[derive(Debug, Clone, Default)]
pub struct ContextIndexStats {
    pub indexed_entities: usize,
    pub token_count: usize,
    pub field_value_count: usize,
    pub total_postings: usize,
}

#[derive(Debug, Clone)]
struct EntityKeys {
    collection_id: CollectionId,
    token_keys: Vec<String>,
    field_value_keys: Vec<(String, String)>,
    fields_indexed: bool,
}

impl EntityKeys {
    #[inline]
    fn doc_len_u32(&self) -> u32 {
        let len = self.token_keys.len().max(1);
        u32::try_from(len).expect("invariant: entity token count fits in u32")
    }
    #[inline]
    fn doc_len_u64(&self) -> u64 {
        u64::from(self.doc_len_u32())
    }
}

#[derive(Debug, Clone, Default)]
pub struct CollectionOverlaySnapshot {
    pub ram_doc_count: usize,
    pub ram_total_doc_tokens: u64,
    pub retired_count: usize,
    pub shadowed_ids: HashSet<u64>,
    pub postings_by_token: Vec<Vec<(EntityId, u32, u32)>>,
}

#[derive(Debug, Default)]
struct ReverseIndex {
    entries: HashMap<u64, EntityKeys>,
    total_doc_tokens: u64,
    collection_doc_stats: HashMap<CollectionId, (usize, u64)>,
    collection_seen_counts: HashMap<CollectionId, usize>,
    unindexed_field_counts: HashMap<CollectionId, usize>,
    overlay_retired: HashSet<u64>,
}

impl ReverseIndex {
    fn insert(
        &mut self,
        entity_id: u64,
        keys: EntityKeys,
        count_as_new: bool,
    ) -> Option<EntityKeys> {
        let added_tokens = keys.doc_len_u64();
        let collection_id = keys.collection_id;
        let fields_indexed = keys.fields_indexed;
        self.overlay_retired.remove(&entity_id);
        let previous = self.entries.insert(entity_id, keys);
        if let Some(prev) = &previous {
            self.subtract_tokens(prev.doc_len_u64());
            self.decrement_collection_doc_stats(prev.collection_id, prev.doc_len_u64());
            if !prev.fields_indexed {
                self.decrement_unindexed_fields(prev.collection_id);
            }
        } else if count_as_new {
            *self
                .collection_seen_counts
                .entry(collection_id)
                .or_insert(0) += 1;
        }
        let stats = self
            .collection_doc_stats
            .entry(collection_id)
            .or_insert((0, 0));
        stats.0 = stats
            .0
            .checked_add(1)
            .expect("invariant: collection doc_count overflow");
        stats.1 = stats
            .1
            .checked_add(added_tokens)
            .expect("invariant: collection total_doc_tokens overflow");
        if !fields_indexed {
            *self
                .unindexed_field_counts
                .entry(collection_id)
                .or_insert(0) += 1;
        }
        self.total_doc_tokens = self
            .total_doc_tokens
            .checked_add(added_tokens)
            .expect("invariant: total_doc_tokens overflow");
        previous
    }
    fn remove(&mut self, entity_id: u64) -> Option<EntityKeys> {
        let removed = self.entries.remove(&entity_id)?;
        self.subtract_tokens(removed.doc_len_u64());
        self.decrement_collection_doc_stats(removed.collection_id, removed.doc_len_u64());
        if !removed.fields_indexed {
            self.decrement_unindexed_fields(removed.collection_id);
        }
        Some(removed)
    }
    fn decrement_collection_doc_stats(&mut self, collection_id: CollectionId, doc_len: u64) {
        let stats = self
            .collection_doc_stats
            .get_mut(&collection_id)
            .expect("invariant: collection_doc_stats entry missing");
        assert!(
            stats.0 > 0 && stats.1 >= doc_len,
            "invariant: collection_doc_stats underflow (count={}, tokens={} < {doc_len})",
            stats.0,
            stats.1
        );
        stats.0 -= 1;
        stats.1 -= doc_len;
        if stats.0 == 0 {
            assert_eq!(
                stats.1, 0,
                "invariant: empty collection must have zero total_doc_tokens"
            );
            self.collection_doc_stats.remove(&collection_id);
        }
    }
    fn attach_field_values(
        &mut self,
        entity_id: u64,
        expected_collection_id: CollectionId,
        field_value_keys: Vec<(String, String)>,
    ) -> bool {
        let Some(entry) = self.entries.get_mut(&entity_id) else {
            return false;
        };
        if entry.collection_id != expected_collection_id || entry.fields_indexed {
            return false;
        }
        assert!(
            entry.field_value_keys.is_empty(),
            "invariant: unindexed entity must have empty field_value_keys"
        );
        entry.field_value_keys = field_value_keys;
        entry.fields_indexed = true;
        self.decrement_unindexed_fields(expected_collection_id);
        true
    }
    fn unindexed_field_count(&self, collection_id: CollectionId) -> usize {
        self.unindexed_field_counts
            .get(&collection_id)
            .copied()
            .unwrap_or(0)
    }
    fn decrement_unindexed_fields(&mut self, collection_id: CollectionId) {
        let count = self
            .unindexed_field_counts
            .get_mut(&collection_id)
            .expect("invariant: unindexed_field_counts entry missing");
        assert!(*count > 0, "invariant: unindexed_field_counts underflow");
        *count -= 1;
        if *count == 0 {
            self.unindexed_field_counts.remove(&collection_id);
        }
    }
    fn subtract_tokens(&mut self, doc_len: u64) {
        assert!(
            self.total_doc_tokens >= doc_len,
            "invariant: total_doc_tokens underflow ({} < {doc_len})",
            self.total_doc_tokens
        );
        self.total_doc_tokens -= doc_len;
    }
    fn clear(&mut self) {
        self.entries.clear();
        self.total_doc_tokens = 0;
        self.collection_doc_stats.clear();
        self.collection_seen_counts.clear();
        self.unindexed_field_counts.clear();
        self.overlay_retired.clear();
    }
}

#[derive(Debug, Default)]
struct CollectionRegistry {
    enabled: HashSet<String>,
    hydrated: HashSet<String>,
    fields_hydrated: HashSet<String>,
    fields_active: HashSet<CollectionId>,
    disk_backed: HashSet<String>,
    fields: HashMap<String, Arc<[String]>>,
    name_to_id: HashMap<String, CollectionId>,
    id_to_name: Vec<String>,
}

enum AllowedCollections {
    All,
    Empty,
    Single(CollectionId),
    Many(HashSet<CollectionId>),
}

impl AllowedCollections {
    #[inline]
    fn contains(&self, id: CollectionId) -> bool {
        match self {
            Self::All => true,
            Self::Empty => false,
            Self::Single(target) => *target == id,
            Self::Many(set) => set.contains(&id),
        }
    }
}

impl CollectionRegistry {
    fn intern(&mut self, collection: &str) -> CollectionId {
        if let Some(&id) = self.name_to_id.get(collection) {
            return id;
        }
        let id = u32::try_from(self.id_to_name.len())
            .expect("invariant: interned collection count exceeds u32::MAX");
        let owned = collection.to_string();
        self.id_to_name.push(owned.clone());
        self.name_to_id.insert(owned, id);
        id
    }
    #[inline]
    fn id_of(&self, collection: &str) -> Option<CollectionId> {
        self.name_to_id.get(collection).copied()
    }
    #[inline]
    fn name_of(&self, id: CollectionId) -> &str {
        self.id_to_name
            .get(id as usize)
            .map(String::as_str)
            .expect("invariant: interned collection id must exist")
    }
    fn resolve_allowed(&self, allowed: Option<&BTreeSet<String>>) -> AllowedCollections {
        let Some(allowed) = allowed else {
            return AllowedCollections::All;
        };
        let mut single: Option<CollectionId> = None;
        let mut many: Option<HashSet<CollectionId>> = None;
        for name in allowed {
            let Some(id) = self.id_of(name) else {
                continue;
            };
            if let Some(set) = many.as_mut() {
                set.insert(id);
            } else if let Some(first) = single {
                if first != id {
                    let mut set = HashSet::with_capacity(allowed.len());
                    set.insert(first);
                    set.insert(id);
                    many = Some(set);
                }
            } else {
                single = Some(id);
            }
        }
        if let Some(set) = many {
            AllowedCollections::Many(set)
        } else if let Some(id) = single {
            AllowedCollections::Single(id)
        } else {
            AllowedCollections::Empty
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct RankedCandidate {
    entity_id: EntityId,
    collection_id: CollectionId,
    score: f32,
}

impl PartialEq for RankedCandidate {
    fn eq(&self, other: &Self) -> bool {
        self.score.to_bits() == other.score.to_bits() && self.entity_id == other.entity_id
    }
}

impl Eq for RankedCandidate {}

impl Ord for RankedCandidate {
    fn cmp(&self, other: &Self) -> CmpOrdering {
        other
            .score
            .total_cmp(&self.score)
            .then_with(|| self.entity_id.raw().cmp(&other.entity_id.raw()))
    }
}

impl PartialOrd for RankedCandidate {
    fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
        Some(self.cmp(other))
    }
}

type TokenPostingBuckets = Vec<(CollectionId, Vec<CompactTokenPosting>)>;
type FieldPostingBuckets = Vec<(CollectionId, Vec<EntityId>)>;

struct PreparedEntity {
    entity_id: u64,
    source_index: usize,
    keys: EntityKeys,
    doc_len: u32,
}

enum CollectionConfigAction {
    None,
    ResetSeenCount(Option<CollectionId>),
    PurgeCollection(CollectionId),
}

pub struct ContextIndex {
    tokens: RwLock<BTreeMap<String, TokenPostingBuckets>>,
    field_values: RwLock<BTreeMap<(String, String), FieldPostingBuckets>>,
    reverse: RwLock<ReverseIndex>,
    collections: RwLock<CollectionRegistry>,
    write_lock: Mutex<()>,
    hydration_lock: Mutex<()>,
    has_enabled: AtomicBool,
    has_indexed: AtomicBool,
    has_disk_backed: AtomicBool,
    lazy_field_index: AtomicBool,
}

impl ContextIndex {
    pub fn new() -> Self {
        Self::new_with_field_mode(false)
    }
    pub fn with_lazy_field_index() -> Self {
        Self::new_with_field_mode(true)
    }
    fn new_with_field_mode(lazy_field_index: bool) -> Self {
        Self {
            tokens: RwLock::new(BTreeMap::new()),
            field_values: RwLock::new(BTreeMap::new()),
            reverse: RwLock::new(ReverseIndex::default()),
            collections: RwLock::new(CollectionRegistry::default()),
            write_lock: Mutex::new(()),
            hydration_lock: Mutex::new(()),
            has_enabled: AtomicBool::new(false),
            has_indexed: AtomicBool::new(false),
            has_disk_backed: AtomicBool::new(false),
            lazy_field_index: AtomicBool::new(lazy_field_index),
        }
    }
    pub fn set_lazy_field_index(&self, lazy: bool) {
        self.lazy_field_index.store(lazy, Ordering::Release);
    }
    pub fn set_collection_enabled(&self, collection: &str, enabled: bool) {
        self.configure_collection(collection, enabled, &[]);
    }
    pub fn configure_collection(&self, collection: &str, enabled: bool, fields: &[String]) {
        let normalized_fields: Vec<String> = fields
            .iter()
            .map(|field| field.trim())
            .filter(|field| !field.is_empty())
            .map(str::to_owned)
            .collect();
        let new_fields: Option<Arc<[String]>> =
            (!normalized_fields.is_empty()).then(|| Arc::from(normalized_fields));
        let action = {
            let mut registry = self.collections.write();
            let action = if enabled {
                let collection_id = registry.intern(collection);
                let was_enabled = !registry.enabled.insert(collection.to_string());
                let prev_fields = registry.fields.get(collection).cloned();
                let fields_changed = was_enabled && prev_fields.as_deref() != new_fields.as_deref();
                match new_fields {
                    Some(selected) => {
                        registry.fields.insert(collection.to_string(), selected);
                    }
                    None => {
                        registry.fields.remove(collection);
                    }
                }
                if fields_changed {
                    registry.hydrated.remove(collection);
                    registry.fields_hydrated.remove(collection);
                    registry.fields_active.remove(&collection_id);
                    registry.disk_backed.remove(collection);
                    CollectionConfigAction::PurgeCollection(collection_id)
                } else {
                    CollectionConfigAction::None
                }
            } else {
                registry.enabled.remove(collection);
                registry.hydrated.remove(collection);
                registry.fields_hydrated.remove(collection);
                registry.disk_backed.remove(collection);
                registry.fields.remove(collection);
                let reset_id = registry.id_of(collection);
                if let Some(collection_id) = reset_id {
                    registry.fields_active.remove(&collection_id);
                }
                CollectionConfigAction::ResetSeenCount(reset_id)
            };
            self.has_enabled
                .store(!registry.enabled.is_empty(), Ordering::Release);
            self.has_disk_backed
                .store(!registry.disk_backed.is_empty(), Ordering::Release);
            action
        };
        match action {
            CollectionConfigAction::None => {}
            CollectionConfigAction::ResetSeenCount(Some(collection_id)) => {
                let _write_guard = self.write_lock.lock();
                self.reverse
                    .write()
                    .collection_seen_counts
                    .remove(&collection_id);
            }
            CollectionConfigAction::ResetSeenCount(None) => {}
            CollectionConfigAction::PurgeCollection(collection_id) => {
                let _write_guard = self.write_lock.lock();
                self.purge_collection_entries_locked(collection_id);
            }
        }
    }
    fn purge_collection_entries_locked(&self, collection_id: CollectionId) {
        let mut token_index = self.tokens.write();
        let mut field_index = self.field_values.write();
        let mut reverse = self.reverse.write();
        let entity_ids: Vec<u64> = reverse
            .entries
            .iter()
            .filter_map(|(&entity_id, keys)| {
                (keys.collection_id == collection_id).then_some(entity_id)
            })
            .collect();
        for entity_id_raw in entity_ids {
            if let Some(keys) = reverse.remove(entity_id_raw) {
                let entity_id = EntityId::new(entity_id_raw);
                for key in &keys.token_keys {
                    remove_token_posting(&mut token_index, key, collection_id, entity_id);
                }
                for key in &keys.field_value_keys {
                    remove_field_posting(&mut field_index, key, collection_id, entity_id);
                }
            }
        }
        reverse.collection_seen_counts.remove(&collection_id);
        reverse.unindexed_field_counts.remove(&collection_id);
        if reverse.entries.is_empty() {
            self.has_indexed.store(false, Ordering::Release);
        }
    }
    pub fn collection_fields(&self, collection: &str) -> Option<Arc<[String]>> {
        self.collections.read().fields.get(collection).cloned()
    }
    pub fn enabled_collections(&self) -> Vec<String> {
        if !self.has_enabled.load(Ordering::Acquire) {
            return Vec::new();
        }
        self.collections.read().enabled.iter().cloned().collect()
    }
    pub fn set_collection_disk_backed(&self, collection: &str, disk_backed: bool) {
        let mut registry = self.collections.write();
        if disk_backed && registry.enabled.contains(collection) {
            registry.disk_backed.insert(collection.to_string());
        } else {
            registry.disk_backed.remove(collection);
        }
        self.has_disk_backed
            .store(!registry.disk_backed.is_empty(), Ordering::Release);
    }
    #[inline]
    pub fn is_collection_disk_backed(&self, collection: &str) -> bool {
        if !self.has_disk_backed.load(Ordering::Acquire) {
            return false;
        }
        self.collections.read().disk_backed.contains(collection)
    }
    #[inline]
    pub fn is_collection_enabled(&self, collection: &str) -> bool {
        if !self.has_enabled.load(Ordering::Acquire) {
            return false;
        }
        self.collections.read().enabled.contains(collection)
    }
    #[inline]
    pub fn is_collection_hydrated(&self, collection: &str) -> bool {
        if !self.has_enabled.load(Ordering::Acquire) {
            return false;
        }
        self.collections.read().hydrated.contains(collection)
    }
    pub fn mark_collection_hydrated(&self, collection: &str) {
        let mut registry = self.collections.write();
        if registry.enabled.contains(collection) {
            registry.hydrated.insert(collection.to_string());
        }
    }
    #[inline]
    pub fn is_collection_fields_hydrated(&self, collection: &str) -> bool {
        if !self.has_enabled.load(Ordering::Acquire) {
            return false;
        }
        let registry = self.collections.read();
        if !self.lazy_field_index.load(Ordering::Acquire) {
            return registry.hydrated.contains(collection);
        }
        registry.fields_hydrated.contains(collection)
    }
    pub fn collections_needing_field_hydration(&self) -> Vec<String> {
        if !self.has_enabled.load(Ordering::Acquire) {
            return Vec::new();
        }
        let registry = self.collections.read();
        let eager = !self.lazy_field_index.load(Ordering::Acquire);
        registry
            .enabled
            .iter()
            .filter(|collection| {
                if eager {
                    !registry.hydrated.contains(*collection)
                } else {
                    !registry.fields_hydrated.contains(*collection)
                }
            })
            .cloned()
            .collect()
    }
    pub fn activate_collection_field_index(&self, collection: &str) {
        let _write_guard = self.write_lock.lock();
        let mut registry = self.collections.write();
        if registry.enabled.contains(collection) {
            let collection_id = registry
                .id_of(collection)
                .expect("invariant: enabled collection must be interned");
            registry.fields_active.insert(collection_id);
        }
    }
    pub fn collection_unindexed_field_count(&self, collection: &str) -> usize {
        let Some(collection_id) = self.collections.read().id_of(collection) else {
            return 0;
        };
        self.reverse.read().unindexed_field_count(collection_id)
    }
    pub fn mark_collection_fields_hydrated(&self, collection: &str) -> bool {
        let _write_guard = self.write_lock.lock();
        let Some(collection_id) = self.collections.read().id_of(collection) else {
            return false;
        };
        if self.reverse.read().unindexed_field_count(collection_id) != 0 {
            return false;
        }
        let mut registry = self.collections.write();
        if registry.enabled.contains(collection) {
            registry.fields_active.insert(collection_id);
            registry.fields_hydrated.insert(collection.to_string());
            true
        } else {
            false
        }
    }
    pub fn collection_seen_count(&self, collection: &str) -> usize {
        let Some(collection_id) = self.collections.read().id_of(collection) else {
            return 0;
        };
        self.reverse
            .read()
            .collection_seen_counts
            .get(&collection_id)
            .copied()
            .unwrap_or(0)
    }
    pub fn lock_hydration(&self) -> MutexGuard<'_, ()> {
        self.hydration_lock.lock()
    }
    pub fn total_doc_tokens(&self) -> u64 {
        self.reverse.read().total_doc_tokens
    }
    pub fn clear(&self) {
        let _write_guard = self.write_lock.lock();
        let mut tokens = self.tokens.write();
        let mut field_values = self.field_values.write();
        let mut reverse = self.reverse.write();
        let mut collections = self.collections.write();
        tokens.clear();
        field_values.clear();
        reverse.clear();
        collections.hydrated.clear();
        collections.fields_hydrated.clear();
        collections.fields_active.clear();
        collections.disk_backed.clear();
        self.has_indexed.store(false, Ordering::Release);
        self.has_disk_backed.store(false, Ordering::Release);
    }
    fn collection_index_params(
        &self,
        collection: &str,
    ) -> Option<(CollectionId, Option<Arc<[String]>>, bool)> {
        if !self.has_enabled.load(Ordering::Acquire) {
            return None;
        }
        let registry = self.collections.read();
        if !registry.enabled.contains(collection) {
            return None;
        }
        let collection_id = registry
            .id_of(collection)
            .expect("invariant: enabled collection must be interned");
        let fields_filter = registry.fields.get(collection).cloned();
        let include_fields = !self.lazy_field_index.load(Ordering::Acquire)
            || registry.fields_active.contains(&collection_id);
        Some((collection_id, fields_filter, include_fields))
    }
    #[inline]
    fn is_field_index_active_id(&self, collection_id: CollectionId) -> bool {
        !self.lazy_field_index.load(Ordering::Acquire)
            || self
                .collections
                .read()
                .fields_active
                .contains(&collection_id)
    }
    pub fn index_entity(&self, collection: &str, entity: &UnifiedEntity) {
        let Some((collection_id, fields_filter, include_fields)) =
            self.collection_index_params(collection)
        else {
            return;
        };
        let prepared = vec![prepare_single_entity(
            collection_id,
            0,
            entity,
            fields_filter.as_deref(),
            include_fields,
        )];
        self.apply_prepared_entities(
            collection_id,
            prepared,
            &[entity],
            fields_filter.as_deref(),
            include_fields,
            false,
        );
    }
    pub fn index_entities<'a, I>(&self, collection: &str, entities: I)
    where
        I: IntoIterator<Item = &'a UnifiedEntity>,
    {
        let Some((collection_id, fields_filter, include_fields)) =
            self.collection_index_params(collection)
        else {
            return;
        };
        let batch: Vec<&'a UnifiedEntity> = entities.into_iter().collect();
        if batch.is_empty() {
            return;
        }
        let prepared = prepare_entities_slice(
            collection_id,
            &batch,
            fields_filter.as_deref(),
            include_fields,
        );
        self.apply_prepared_entities(
            collection_id,
            prepared,
            &batch,
            fields_filter.as_deref(),
            include_fields,
            false,
        );
    }
    pub fn index_entities_if_absent<'a, I>(&self, collection: &str, entities: I)
    where
        I: IntoIterator<Item = &'a UnifiedEntity>,
    {
        let Some((collection_id, fields_filter, include_fields)) =
            self.collection_index_params(collection)
        else {
            return;
        };
        let absent: Vec<&'a UnifiedEntity> = {
            let reverse = self.reverse.read();
            entities
                .into_iter()
                .filter(|entity| !reverse.entries.contains_key(&entity.id.raw()))
                .collect()
        };
        if absent.is_empty() {
            return;
        }
        let prepared = prepare_entities_slice(
            collection_id,
            &absent,
            fields_filter.as_deref(),
            include_fields,
        );
        self.apply_prepared_entities(
            collection_id,
            prepared,
            &absent,
            fields_filter.as_deref(),
            include_fields,
            true,
        );
    }
    pub fn hydrate_field_values_for_existing<'a, I>(&self, collection: &str, entities: I)
    where
        I: IntoIterator<Item = &'a UnifiedEntity>,
    {
        let Some((collection_id, fields_filter, _)) = self.collection_index_params(collection)
        else {
            return;
        };
        let missing_fields: Vec<&'a UnifiedEntity> = {
            let reverse = self.reverse.read();
            entities
                .into_iter()
                .filter(|entity| {
                    reverse.entries.get(&entity.id.raw()).is_some_and(|keys| {
                        keys.collection_id == collection_id && !keys.fields_indexed
                    })
                })
                .collect()
        };
        if missing_fields.is_empty() {
            return;
        }
        let prepared_fields = prepare_field_pairs_slice(&missing_fields, fields_filter.as_deref());
        self.apply_prepared_field_pairs(collection_id, prepared_fields);
    }
    pub fn hydrate_entities_full<'a, I>(&self, collection: &str, entities: I)
    where
        I: IntoIterator<Item = &'a UnifiedEntity>,
    {
        let Some((collection_id, fields_filter, _)) = self.collection_index_params(collection)
        else {
            return;
        };
        let mut absent: Vec<&'a UnifiedEntity> = Vec::new();
        let mut missing_fields: Vec<&'a UnifiedEntity> = Vec::new();
        {
            let reverse = self.reverse.read();
            for entity in entities {
                match reverse.entries.get(&entity.id.raw()) {
                    None => absent.push(entity),
                    Some(keys) if keys.collection_id == collection_id && !keys.fields_indexed => {
                        missing_fields.push(entity);
                    }
                    Some(_) => {}
                }
            }
        }
        if !absent.is_empty() {
            let prepared =
                prepare_entities_slice(collection_id, &absent, fields_filter.as_deref(), true);
            self.apply_prepared_entities(
                collection_id,
                prepared,
                &absent,
                fields_filter.as_deref(),
                true,
                true,
            );
        }
        if !missing_fields.is_empty() {
            let prepared_fields =
                prepare_field_pairs_slice(&missing_fields, fields_filter.as_deref());
            self.apply_prepared_field_pairs(collection_id, prepared_fields);
        }
    }
    fn apply_prepared_field_pairs(
        &self,
        collection_id: CollectionId,
        prepared_fields: Vec<(u64, Vec<(String, String)>)>,
    ) {
        if prepared_fields.is_empty() {
            return;
        }
        let _write_guard = self.write_lock.lock();
        let needs_field_lock = prepared_fields.iter().any(|(_, pairs)| !pairs.is_empty());
        let mut field_index = needs_field_lock.then(|| self.field_values.write());
        let mut reverse = self.reverse.write();
        for (entity_id_raw, pairs) in prepared_fields {
            let still_pending = reverse
                .entries
                .get(&entity_id_raw)
                .is_some_and(|keys| keys.collection_id == collection_id && !keys.fields_indexed);
            if !still_pending {
                continue;
            }
            if let Some(field_index) = field_index.as_deref_mut() {
                let entity_id = EntityId::new(entity_id_raw);
                for key in &pairs {
                    insert_field_posting(field_index, key, collection_id, entity_id);
                }
            }
            let attached = reverse.attach_field_values(entity_id_raw, collection_id, pairs);
            assert!(
                attached,
                "invariant: validated pending field hydration entry must attach"
            );
        }
    }
    fn apply_prepared_entities(
        &self,
        collection_id: CollectionId,
        mut prepared: Vec<PreparedEntity>,
        source_entities: &[&UnifiedEntity],
        fields_filter: Option<&[String]>,
        prepared_with_fields: bool,
        skip_if_present: bool,
    ) {
        let _write_guard = self.write_lock.lock();
        if !prepared_with_fields && self.is_field_index_active_id(collection_id) {
            for item in &mut prepared {
                let entity = source_entities[item.source_index];
                assert_eq!(
                    entity.id.raw(),
                    item.entity_id,
                    "invariant: prepared source entity id mismatch"
                );
                item.keys.field_value_keys =
                    extract_field_lookup_pairs_for_fields(entity, fields_filter);
                item.keys.fields_indexed = true;
            }
        }
        let needs_field_lock = prepared
            .iter()
            .any(|item| !item.keys.field_value_keys.is_empty())
            || (!skip_if_present && {
                let reverse = self.reverse.read();
                prepared.iter().any(|item| {
                    reverse
                        .entries
                        .get(&item.entity_id)
                        .is_some_and(|keys| !keys.field_value_keys.is_empty())
                })
            });
        let mut token_index = self.tokens.write();
        let mut field_index = needs_field_lock.then(|| self.field_values.write());
        let mut reverse = self.reverse.write();
        let previous_keys: Vec<(u64, EntityKeys)> = if skip_if_present {
            prepared.retain(|item| !reverse.entries.contains_key(&item.entity_id));
            if prepared.is_empty() {
                return;
            }
            Vec::new()
        } else {
            prepared
                .iter()
                .filter_map(|item| {
                    reverse
                        .remove(item.entity_id)
                        .map(|keys| (item.entity_id, keys))
                })
                .collect()
        };
        let replaced_same_collection: HashSet<u64> = previous_keys
            .iter()
            .filter_map(|(entity_id, keys)| {
                (keys.collection_id == collection_id).then_some(*entity_id)
            })
            .collect();
        for (entity_id, keys) in &previous_keys {
            let entity_id = EntityId::new(*entity_id);
            for key in &keys.token_keys {
                remove_token_posting(&mut token_index, key, keys.collection_id, entity_id);
            }
            if let Some(field_index) = field_index.as_deref_mut() {
                for key in &keys.field_value_keys {
                    remove_field_posting(field_index, key, keys.collection_id, entity_id);
                }
            } else {
                assert!(
                    keys.field_value_keys.is_empty(),
                    "invariant: field_values write lock required when removing field postings"
                );
            }
        }
        for item in prepared {
            let entity_id = EntityId::new(item.entity_id);
            let posting = CompactTokenPosting {
                entity_id,
                doc_len: item.doc_len,
                tf: 1,
            };
            for token in &item.keys.token_keys {
                insert_token_posting(&mut token_index, token, collection_id, posting);
            }
            if let Some(field_index) = field_index.as_deref_mut() {
                for key in &item.keys.field_value_keys {
                    insert_field_posting(field_index, key, collection_id, entity_id);
                }
            } else {
                assert!(
                    item.keys.field_value_keys.is_empty(),
                    "invariant: field_values write lock required when inserting field postings"
                );
            }
            let count_as_new = !replaced_same_collection.contains(&item.entity_id);
            let _ = reverse.insert(item.entity_id, item.keys, count_as_new);
        }
        if !reverse.entries.is_empty() {
            self.has_indexed.store(true, Ordering::Release);
        }
    }
    pub fn remove_entity(&self, entity_id: EntityId) {
        let has_disk_backed = self.has_disk_backed.load(Ordering::Acquire);
        if !has_disk_backed && !self.has_indexed.load(Ordering::Acquire) {
            return;
        }
        if !has_disk_backed && !self.reverse.read().entries.contains_key(&entity_id.raw()) {
            return;
        }
        self.remove_entity_inner(entity_id, false);
    }
    pub fn retire_entity_for_overlay(&self, entity_id: EntityId) {
        self.remove_entity_inner(entity_id, true);
    }
    fn remove_entity_inner(&self, entity_id: EntityId, force_record_retired: bool) {
        let _write_guard = self.write_lock.lock();
        let record_retired = force_record_retired || self.has_disk_backed.load(Ordering::Acquire);
        let needs_field_lock = self
            .reverse
            .read()
            .entries
            .get(&entity_id.raw())
            .is_some_and(|keys| !keys.field_value_keys.is_empty());
        let mut token_index = self.tokens.write();
        let mut field_index = needs_field_lock.then(|| self.field_values.write());
        let mut reverse = self.reverse.write();
        let removed = reverse.remove(entity_id.raw());
        if record_retired {
            reverse.overlay_retired.insert(entity_id.raw());
        }
        let Some(keys) = removed else {
            return;
        };
        if reverse.entries.is_empty() {
            self.has_indexed.store(false, Ordering::Release);
        }
        for key in &keys.token_keys {
            remove_token_posting(&mut token_index, key, keys.collection_id, entity_id);
        }
        if let Some(field_index) = field_index.as_deref_mut() {
            for key in &keys.field_value_keys {
                remove_field_posting(field_index, key, keys.collection_id, entity_id);
            }
        } else {
            assert!(
                keys.field_value_keys.is_empty(),
                "invariant: field_values write lock required when removing entity field postings"
            );
        }
    }
    pub fn snapshot_collection_overlay(
        &self,
        collection: &str,
        query_tokens: &[String],
    ) -> CollectionOverlaySnapshot {
        // Lock order matches `clear`: tokens -> reverse -> collections.
        let token_index = self.tokens.read();
        let reverse = self.reverse.read();
        let registry = self.collections.read();
        let Some(collection_id) = registry.id_of(collection) else {
            return CollectionOverlaySnapshot {
                postings_by_token: vec![Vec::new(); query_tokens.len()],
                ..CollectionOverlaySnapshot::default()
            };
        };
        let (ram_doc_count, ram_total_doc_tokens) = reverse
            .collection_doc_stats
            .get(&collection_id)
            .copied()
            .unwrap_or((0, 0));
        let retired_count = reverse.overlay_retired.len();
        let mut shadowed_ids = if ram_doc_count == 0 && retired_count == 0 {
            HashSet::new()
        } else {
            let mut set = HashSet::with_capacity(ram_doc_count.saturating_add(retired_count));
            set.extend(reverse.overlay_retired.iter().copied());
            if ram_doc_count > 0 {
                for (&entity_id, keys) in &reverse.entries {
                    if keys.collection_id == collection_id {
                        set.insert(entity_id);
                    }
                }
            }
            set
        };
        let mut postings_by_token = Vec::with_capacity(query_tokens.len());
        for token in query_tokens {
            let mut postings = Vec::new();
            if ram_doc_count > 0 {
                if let Some(buckets) = token_index.get(token) {
                    if let Some((_, list)) = buckets.iter().find(|(cid, _)| *cid == collection_id) {
                        postings.reserve(list.len());
                        for posting in list {
                            postings.push((posting.entity_id, posting.doc_len, posting.tf));
                        }
                    }
                }
            }
            postings_by_token.push(postings);
        }
        shadowed_ids.shrink_to_fit();
        CollectionOverlaySnapshot {
            ram_doc_count,
            ram_total_doc_tokens,
            retired_count,
            shadowed_ids,
            postings_by_token,
        }
    }
    pub fn retire_collection_overlay(
        &self,
        collection: &str,
        keep_ids: Option<&HashSet<EntityId>>,
    ) {
        let _write_guard = self.write_lock.lock();
        let mut token_index = self.tokens.write();
        let mut field_index = self.field_values.write();
        let mut reverse = self.reverse.write();
        let mut registry = self.collections.write();
        if registry.enabled.contains(collection) {
            registry.disk_backed.insert(collection.to_string());
        }
        self.has_disk_backed
            .store(!registry.disk_backed.is_empty(), Ordering::Release);
        registry.hydrated.remove(collection);
        registry.fields_hydrated.remove(collection);
        let Some(collection_id) = registry.id_of(collection) else {
            return;
        };
        registry.fields_active.remove(&collection_id);
        let to_remove: Vec<u64> = reverse
            .entries
            .iter()
            .filter_map(|(&entity_id, keys)| {
                if keys.collection_id != collection_id {
                    return None;
                }
                if keep_ids.is_some_and(|keep| keep.contains(&EntityId::new(entity_id))) {
                    return None;
                }
                Some(entity_id)
            })
            .collect();
        for entity_id_raw in to_remove {
            if let Some(keys) = reverse.remove(entity_id_raw) {
                let entity_id = EntityId::new(entity_id_raw);
                for key in &keys.token_keys {
                    remove_token_posting(&mut token_index, key, collection_id, entity_id);
                }
                for key in &keys.field_value_keys {
                    remove_field_posting(&mut field_index, key, collection_id, entity_id);
                }
            }
        }
        let remaining = reverse
            .collection_doc_stats
            .get(&collection_id)
            .map_or(0, |(count, _)| *count);
        if remaining == 0 {
            reverse.collection_seen_counts.remove(&collection_id);
            reverse.unindexed_field_counts.remove(&collection_id);
        } else {
            reverse
                .collection_seen_counts
                .insert(collection_id, remaining);
        }
        self.has_indexed
            .store(!reverse.entries.is_empty(), Ordering::Release);
    }
    pub fn prune_overlay_retired(&self, keep_ids: Option<&HashSet<EntityId>>) {
        let _write_guard = self.write_lock.lock();
        let mut reverse = self.reverse.write();
        match keep_ids {
            None => reverse.overlay_retired.clear(),
            Some(keep) => {
                reverse
                    .overlay_retired
                    .retain(|id| keep.contains(&EntityId::new(*id)));
            }
        }
    }
    pub fn search(
        &self,
        query: &str,
        limit: usize,
        allowed_collections: Option<&BTreeSet<String>>,
    ) -> Vec<ContextSearchHit> {
        let query_tokens = tokenize_query(query);
        if query_tokens.is_empty() {
            return Vec::new();
        }
        let max_results = limit.max(1);
        let allowed = self.collections.read().resolve_allowed(allowed_collections);
        if matches!(allowed, AllowedCollections::Empty) {
            return Vec::new();
        }
        let mut scored: HashMap<u64, (CollectionId, usize)> = HashMap::new();
        {
            let index = self.tokens.read();
            for token in &query_tokens {
                let Some(buckets) = index.get(token) else {
                    continue;
                };
                for (collection_id, postings) in buckets {
                    if !allowed.contains(*collection_id) {
                        continue;
                    }
                    for posting in postings {
                        let entry = scored
                            .entry(posting.entity_id.raw())
                            .or_insert((*collection_id, 0));
                        entry.1 += 1;
                    }
                }
            }
        }
        if scored.is_empty() {
            return Vec::new();
        }
        let total_tokens = query_tokens.len();
        let total_tokens_f32 = total_tokens.max(1) as f32;
        let mut ranked: Vec<(u64, CollectionId, usize, f32)> = scored
            .into_iter()
            .map(|(entity_id, (collection_id, overlap))| {
                let score = (overlap as f32 / total_tokens_f32).min(1.0);
                (entity_id, collection_id, overlap, score)
            })
            .collect();
        let cmp = |a: &(u64, CollectionId, usize, f32), b: &(u64, CollectionId, usize, f32)| {
            b.3.total_cmp(&a.3).then_with(|| a.0.cmp(&b.0))
        };
        if ranked.len() > max_results {
            ranked.select_nth_unstable_by(max_results, cmp);
            ranked.truncate(max_results);
        }
        ranked.sort_unstable_by(cmp);
        let registry = self.collections.read();
        ranked
            .into_iter()
            .map(
                |(entity_id, collection_id, overlap, score)| ContextSearchHit {
                    entity_id: EntityId::new(entity_id),
                    collection: registry.name_of(collection_id).to_string(),
                    score,
                    matched_tokens: overlap,
                    total_tokens,
                },
            )
            .collect()
    }
    pub fn search_bm25(
        &self,
        query: &str,
        limit: usize,
        allowed_collections: Option<&BTreeSet<String>>,
    ) -> Vec<ContextSearchHit> {
        let query_tokens = tokenize_query(query);
        if query_tokens.is_empty() {
            return Vec::new();
        }
        let max_results = limit.max(1);
        let allowed = self.collections.read().resolve_allowed(allowed_collections);
        if matches!(allowed, AllowedCollections::Empty) {
            return Vec::new();
        }
        let token_index = self.tokens.read();
        let (doc_count_usize, total_doc_tokens) = {
            let reverse = self.reverse.read();
            (reverse.entries.len(), reverse.total_doc_tokens)
        };
        if doc_count_usize == 0 {
            return Vec::new();
        }
        let doc_count = doc_count_usize as f32;
        let avg_doc_len = (total_doc_tokens as f32 / doc_count).max(1.0);
        if query_tokens.len() == 1 {
            let Some(buckets) = token_index.get(&query_tokens[0]) else {
                return Vec::new();
            };
            let winners = bm25_single_token_candidates(
                buckets,
                &allowed,
                doc_count,
                avg_doc_len,
                max_results,
            );
            drop(token_index);
            if winners.is_empty() {
                return Vec::new();
            }
            let registry = self.collections.read();
            return winners
                .into_iter()
                .map(|winner| ContextSearchHit {
                    entity_id: winner.entity_id,
                    collection: registry.name_of(winner.collection_id).to_string(),
                    score: winner.score,
                    matched_tokens: 1,
                    total_tokens: 1,
                })
                .collect();
        }
        let mut scored: HashMap<u64, (CollectionId, f32, usize)> = HashMap::new();
        for token in &query_tokens {
            let Some(buckets) = token_index.get(token) else {
                continue;
            };
            let df_usize = matching_posting_count(buckets, &allowed);
            if df_usize == 0 {
                continue;
            }
            let df = df_usize as f32;
            let idf = bm25_idf(doc_count, df);
            for (collection_id, postings) in buckets {
                if !allowed.contains(*collection_id) {
                    continue;
                }
                for posting in postings {
                    let term_score = bm25_term_score(idf, posting, avg_doc_len);
                    let entry =
                        scored
                            .entry(posting.entity_id.raw())
                            .or_insert((*collection_id, 0.0, 0));
                    entry.1 += term_score;
                    entry.2 += 1;
                }
            }
        }
        drop(token_index);
        if scored.is_empty() {
            return Vec::new();
        }
        let mut ranked: Vec<(u64, CollectionId, f32, usize)> = scored
            .into_iter()
            .map(|(entity_id, (collection_id, score, matched_tokens))| {
                (entity_id, collection_id, score, matched_tokens)
            })
            .collect();
        let cmp = |a: &(u64, CollectionId, f32, usize), b: &(u64, CollectionId, f32, usize)| {
            b.2.total_cmp(&a.2).then_with(|| a.0.cmp(&b.0))
        };
        if ranked.len() > max_results {
            ranked.select_nth_unstable_by(max_results, cmp);
            ranked.truncate(max_results);
        }
        ranked.sort_unstable_by(cmp);
        let total_tokens = query_tokens.len();
        let registry = self.collections.read();
        ranked
            .into_iter()
            .map(
                |(entity_id, collection_id, score, matched_tokens)| ContextSearchHit {
                    entity_id: EntityId::new(entity_id),
                    collection: registry.name_of(collection_id).to_string(),
                    score,
                    matched_tokens,
                    total_tokens,
                },
            )
            .collect()
    }
    pub fn search_field(
        &self,
        field: &str,
        value: &str,
        exact: bool,
        limit: usize,
        allowed_collections: Option<&BTreeSet<String>>,
    ) -> Vec<ContextSearchHit> {
        let field_tokens = tokenize_field_name(field);
        let value_tokens = if exact {
            tokenize_exact(value)
        } else {
            tokenize_query(value)
        };
        if field_tokens.is_empty() || value_tokens.is_empty() {
            return Vec::new();
        }
        let max_results = limit.max(1);
        let allowed = self.collections.read().resolve_allowed(allowed_collections);
        if matches!(allowed, AllowedCollections::Empty) {
            return Vec::new();
        }
        let mut scored: HashMap<u64, (CollectionId, usize)> = HashMap::new();
        let mut total_pairs = 0usize;
        {
            let index = self.field_values.read();
            for field_token in &field_tokens {
                for value_token in &value_tokens {
                    total_pairs += 1;
                    if let Some(buckets) = index.get(&(field_token.clone(), value_token.clone())) {
                        for (collection_id, postings) in buckets {
                            if !allowed.contains(*collection_id) {
                                continue;
                            }
                            for entity_id in postings {
                                let entry =
                                    scored.entry(entity_id.raw()).or_insert((*collection_id, 0));
                                entry.1 += 1;
                            }
                        }
                    }
                }
            }
        }
        if scored.is_empty() {
            return Vec::new();
        }
        let total_pairs_f32 = total_pairs.max(1) as f32;
        let mut ranked: Vec<(u64, CollectionId, usize, f32)> = scored
            .into_iter()
            .map(|(entity_id, (collection_id, overlap))| {
                let score = (overlap as f32 / total_pairs_f32).min(1.0);
                (entity_id, collection_id, overlap, score)
            })
            .collect();
        let cmp = |a: &(u64, CollectionId, usize, f32), b: &(u64, CollectionId, usize, f32)| {
            b.3.total_cmp(&a.3).then_with(|| a.0.cmp(&b.0))
        };
        if ranked.len() > max_results {
            ranked.select_nth_unstable_by(max_results, cmp);
            ranked.truncate(max_results);
        }
        ranked.sort_unstable_by(cmp);
        let registry = self.collections.read();
        ranked
            .into_iter()
            .map(
                |(entity_id, collection_id, overlap, score)| ContextSearchHit {
                    entity_id: EntityId::new(entity_id),
                    collection: registry.name_of(collection_id).to_string(),
                    score,
                    matched_tokens: overlap,
                    total_tokens: total_pairs,
                },
            )
            .collect()
    }
    pub fn stats(&self) -> ContextIndexStats {
        let (token_count, total_postings) = {
            let token_index = self.tokens.read();
            let count = token_index.len();
            let postings = token_index
                .values()
                .flat_map(|buckets| buckets.iter())
                .map(|(_, list)| list.len())
                .sum();
            (count, postings)
        };
        let field_value_count = self.field_values.read().len();
        let indexed_entities = self.reverse.read().entries.len();
        ContextIndexStats {
            indexed_entities,
            token_count,
            field_value_count,
            total_postings,
        }
    }
}

impl Default for ContextIndex {
    fn default() -> Self {
        Self::new()
    }
}

#[inline]
fn matching_posting_count(buckets: &TokenPostingBuckets, allowed: &AllowedCollections) -> usize {
    buckets
        .iter()
        .filter(|(collection_id, _)| allowed.contains(*collection_id))
        .map(|(_, postings)| postings.len())
        .sum()
}

#[inline]
pub fn bm25_idf(doc_count: f32, df: f32) -> f32 {
    let effective_doc_count = doc_count.max(df);
    ((effective_doc_count - df + 0.5) / (df + 0.5) + 1.0).ln()
}

#[inline]
pub fn bm25_tf_component(tf: u32, doc_len: u32, avg_doc_len: f32) -> f32 {
    let tf = tf as f32;
    let doc_len = doc_len as f32;
    (tf * (BM25_K1 + 1.0)) / (tf + BM25_K1 * (1.0 - BM25_B + BM25_B * doc_len / avg_doc_len))
}

#[inline]
fn bm25_term_score(idf: f32, posting: &CompactTokenPosting, avg_doc_len: f32) -> f32 {
    idf * bm25_tf_component(posting.tf, posting.doc_len, avg_doc_len)
}

fn bm25_single_token_candidates(
    buckets: &TokenPostingBuckets,
    allowed: &AllowedCollections,
    doc_count: f32,
    avg_doc_len: f32,
    max_results: usize,
) -> Vec<RankedCandidate> {
    let df_usize = matching_posting_count(buckets, allowed);
    if df_usize == 0 {
        return Vec::new();
    }
    let idf = bm25_idf(doc_count, df_usize as f32);
    if max_results < df_usize {
        let mut heap = BinaryHeap::with_capacity(max_results.saturating_add(1));
        for (collection_id, postings) in buckets {
            if !allowed.contains(*collection_id) {
                continue;
            }
            for posting in postings {
                let score = bm25_term_score(idf, posting, avg_doc_len);
                let candidate = RankedCandidate {
                    entity_id: posting.entity_id,
                    collection_id: *collection_id,
                    score,
                };
                if heap.len() < max_results {
                    heap.push(candidate);
                } else if let Some(worst) = heap.peek() {
                    if candidate < *worst {
                        let _ = heap.pop();
                        heap.push(candidate);
                    }
                }
            }
        }
        heap.into_sorted_vec()
    } else {
        let mut all = Vec::with_capacity(df_usize);
        for (collection_id, postings) in buckets {
            if !allowed.contains(*collection_id) {
                continue;
            }
            for posting in postings {
                let score = bm25_term_score(idf, posting, avg_doc_len);
                all.push(RankedCandidate {
                    entity_id: posting.entity_id,
                    collection_id: *collection_id,
                    score,
                });
            }
        }
        all.sort_unstable();
        all
    }
}

// Cold hydration back-of-the-envelope: 20k rows in 1,024-row batches with Rayon parallel
// extraction + skipped field_values (~1,024 pairs/row) + single-pass scratch normalization
// reduces hydration work by ~3-5x on CPU and eliminates the unused field_values BTreeMap RAM.
fn prepare_single_entity(
    collection_id: CollectionId,
    source_index: usize,
    entity: &UnifiedEntity,
    fields_filter: Option<&[String]>,
    include_fields: bool,
) -> PreparedEntity {
    let token_keys = extract_entity_tokens_for_fields(entity, fields_filter);
    let field_value_keys = if include_fields {
        extract_field_lookup_pairs_for_fields(entity, fields_filter)
    } else {
        Vec::new()
    };
    let keys = EntityKeys {
        collection_id,
        token_keys,
        field_value_keys,
        fields_indexed: include_fields,
    };
    let doc_len = keys.doc_len_u32();
    PreparedEntity {
        entity_id: entity.id.raw(),
        source_index,
        keys,
        doc_len,
    }
}

fn prepare_entities_slice(
    collection_id: CollectionId,
    entities: &[&UnifiedEntity],
    fields_filter: Option<&[String]>,
    include_fields: bool,
) -> Vec<PreparedEntity> {
    let mut prepared: Vec<PreparedEntity> = {
        #[cfg(all(feature = "full", not(target_arch = "wasm32")))]
        {
            if entities.len() >= PARALLEL_PREPARE_THRESHOLD {
                use rayon::prelude::*;
                entities
                    .par_iter()
                    .enumerate()
                    .map(|(idx, entity)| {
                        prepare_single_entity(
                            collection_id,
                            idx,
                            entity,
                            fields_filter,
                            include_fields,
                        )
                    })
                    .collect()
            } else {
                entities
                    .iter()
                    .enumerate()
                    .map(|(idx, entity)| {
                        prepare_single_entity(
                            collection_id,
                            idx,
                            entity,
                            fields_filter,
                            include_fields,
                        )
                    })
                    .collect()
            }
        }
        #[cfg(not(all(feature = "full", not(target_arch = "wasm32"))))]
        {
            entities
                .iter()
                .enumerate()
                .map(|(idx, entity)| {
                    prepare_single_entity(collection_id, idx, entity, fields_filter, include_fields)
                })
                .collect()
        }
    };
    dedup_by_last_entity_id(&mut prepared, |item| item.entity_id);
    prepared
}

fn prepare_field_pairs_slice(
    entities: &[&UnifiedEntity],
    fields_filter: Option<&[String]>,
) -> Vec<(u64, Vec<(String, String)>)> {
    let mut prepared: Vec<(u64, Vec<(String, String)>)> = {
        #[cfg(all(feature = "full", not(target_arch = "wasm32")))]
        {
            if entities.len() >= PARALLEL_PREPARE_THRESHOLD {
                use rayon::prelude::*;
                entities
                    .par_iter()
                    .map(|entity| {
                        (
                            entity.id.raw(),
                            extract_field_lookup_pairs_for_fields(entity, fields_filter),
                        )
                    })
                    .collect()
            } else {
                entities
                    .iter()
                    .map(|entity| {
                        (
                            entity.id.raw(),
                            extract_field_lookup_pairs_for_fields(entity, fields_filter),
                        )
                    })
                    .collect()
            }
        }
        #[cfg(not(all(feature = "full", not(target_arch = "wasm32"))))]
        {
            entities
                .iter()
                .map(|entity| {
                    (
                        entity.id.raw(),
                        extract_field_lookup_pairs_for_fields(entity, fields_filter),
                    )
                })
                .collect()
        }
    };
    dedup_by_last_entity_id(&mut prepared, |(entity_id, _)| *entity_id);
    prepared
}

fn dedup_by_last_entity_id<T>(items: &mut Vec<T>, entity_id_of: impl Fn(&T) -> u64) {
    if items.len() <= 1 {
        return;
    }
    let mut last_index_by_id: HashMap<u64, usize> = HashMap::with_capacity(items.len());
    let mut has_duplicates = false;
    for (idx, item) in items.iter().enumerate() {
        if last_index_by_id.insert(entity_id_of(item), idx).is_some() {
            has_duplicates = true;
        }
    }
    if has_duplicates {
        let mut deduped = Vec::with_capacity(last_index_by_id.len());
        for (idx, item) in std::mem::take(items).into_iter().enumerate() {
            if last_index_by_id.get(&entity_id_of(&item)) == Some(&idx) {
                deduped.push(item);
            }
        }
        *items = deduped;
    }
}

fn remove_token_posting(
    index: &mut BTreeMap<String, TokenPostingBuckets>,
    token: &str,
    collection_id: CollectionId,
    entity_id: EntityId,
) {
    let Some(buckets) = index.get_mut(token) else {
        return;
    };
    if let Some(bucket_pos) = buckets.iter().position(|(cid, _)| *cid == collection_id) {
        let postings = &mut buckets[bucket_pos].1;
        if let Some(pos) = postings.iter().position(|p| p.entity_id == entity_id) {
            postings.swap_remove(pos);
        }
        if postings.is_empty() {
            buckets.swap_remove(bucket_pos);
        }
    }
    if buckets.is_empty() {
        index.remove(token);
    }
}

fn insert_token_posting(
    index: &mut BTreeMap<String, TokenPostingBuckets>,
    token: &str,
    collection_id: CollectionId,
    posting: CompactTokenPosting,
) {
    if let Some(buckets) = index.get_mut(token) {
        if let Some((_, postings)) = buckets.iter_mut().find(|(cid, _)| *cid == collection_id) {
            postings.push(posting);
        } else {
            buckets.push((collection_id, vec![posting]));
        }
        return;
    }
    index.insert(token.to_string(), vec![(collection_id, vec![posting])]);
}

fn remove_field_posting(
    index: &mut BTreeMap<(String, String), FieldPostingBuckets>,
    key: &(String, String),
    collection_id: CollectionId,
    entity_id: EntityId,
) {
    let Some(buckets) = index.get_mut(key) else {
        return;
    };
    if let Some(bucket_pos) = buckets.iter().position(|(cid, _)| *cid == collection_id) {
        let postings = &mut buckets[bucket_pos].1;
        if let Some(pos) = postings.iter().position(|id| *id == entity_id) {
            postings.swap_remove(pos);
        }
        if postings.is_empty() {
            buckets.swap_remove(bucket_pos);
        }
    }
    if buckets.is_empty() {
        index.remove(key);
    }
}

fn insert_field_posting(
    index: &mut BTreeMap<(String, String), FieldPostingBuckets>,
    key: &(String, String),
    collection_id: CollectionId,
    entity_id: EntityId,
) {
    if let Some(buckets) = index.get_mut(key) {
        if let Some((_, postings)) = buckets.iter_mut().find(|(cid, _)| *cid == collection_id) {
            postings.push(entity_id);
        } else {
            buckets.push((collection_id, vec![entity_id]));
        }
        return;
    }
    index.insert(key.clone(), vec![(collection_id, vec![entity_id])]);
}

pub fn tokenize_query(query: &str) -> Vec<String> {
    let mut tokens = BTreeSet::new();
    push_text_tokens(&mut tokens, query, true);
    tokens.into_iter().take(MAX_INDEX_TOKENS).collect()
}

pub fn tokenize_exact(value: &str) -> Vec<String> {
    let mut tokens = BTreeSet::new();
    push_text_tokens(&mut tokens, value, false);
    tokens.into_iter().take(MAX_INDEX_TOKENS).collect()
}

pub fn tokenize_field_name(field: &str) -> Vec<String> {
    let mut tokens = BTreeSet::new();
    push_text_tokens(&mut tokens, field, false);
    tokens.into_iter().take(MAX_INDEX_TOKENS).collect()
}

pub fn entity_tokens_for_search(entity: &UnifiedEntity) -> Vec<String> {
    let mut tokens = extract_entity_tokens(entity);
    tokens.sort_unstable();
    tokens.dedup();
    tokens
}

struct EntityTokenCollector {
    seen: HashSet<String>,
    scratch: Vec<String>,
    buf: String,
}

impl EntityTokenCollector {
    fn new() -> Self {
        Self {
            seen: HashSet::with_capacity(32),
            scratch: Vec::with_capacity(16),
            buf: String::with_capacity(64),
        }
    }

    #[inline]
    fn is_full(&self) -> bool {
        self.seen.len() >= MAX_INDEX_TOKENS
    }

    fn flush(&mut self) {
        if self.scratch.is_empty() {
            return;
        }
        if self.seen.len().saturating_add(self.scratch.len()) <= MAX_INDEX_TOKENS {
            for token in self.scratch.drain(..) {
                self.seen.insert(token);
            }
            return;
        }
        self.scratch.sort_unstable();
        self.scratch.dedup();
        for token in self.scratch.drain(..) {
            if self.seen.len() >= MAX_INDEX_TOKENS {
                break;
            }
            self.seen.insert(token);
        }
    }

    fn finish(self) -> Vec<String> {
        self.seen.into_iter().collect()
    }
}

impl TokenSink for EntityTokenCollector {
    #[inline]
    fn scratch_buf(&mut self) -> &mut String {
        &mut self.buf
    }

    #[inline]
    fn commit_scratch(&mut self) {
        if !self.buf.is_empty() && !self.seen.contains(self.buf.as_str()) {
            self.scratch.push(self.buf.as_str().to_owned());
        }
    }

    #[inline]
    fn is_at_limit(&mut self) -> bool {
        if self.seen.len() >= MAX_INDEX_TOKENS {
            return true;
        }
        if self.scratch.len() < MAX_INDEX_TOKENS {
            return false;
        }
        self.scratch.sort_unstable();
        self.scratch.dedup();
        self.scratch.len() >= MAX_INDEX_TOKENS
    }
}

fn sorted_map_entries<'a>(map: &'a HashMap<String, Value>) -> Vec<(&'a str, &'a Value)> {
    let mut entries: Vec<(&'a str, &'a Value)> = map.iter().map(|(k, v)| (k.as_str(), v)).collect();
    if entries.len() > 1 {
        entries.sort_unstable_by_key(|(key, _)| *key);
    }
    entries
}

fn lookup_named_field_entry<'a>(
    map: &'a HashMap<String, Value>,
    field: &str,
) -> Option<(&'a str, &'a Value)> {
    if let Some((key, value)) = map.get_key_value(field) {
        return Some((key.as_str(), value));
    }
    map.iter()
        .find(|(key, _)| key.eq_ignore_ascii_case(field))
        .map(|(key, value)| (key.as_str(), value))
}

fn lookup_schema_field_entry<'a>(
    schema: &'a [String],
    columns: &'a [Value],
    field: &str,
) -> Option<(&'a str, &'a Value)> {
    let idx = schema
        .iter()
        .position(|column| column == field)
        .or_else(|| {
            schema
                .iter()
                .position(|column| column.eq_ignore_ascii_case(field))
        })?;
    let value = columns.get(idx)?;
    Some((schema[idx].as_str(), value))
}

fn extract_entity_tokens(entity: &UnifiedEntity) -> Vec<String> {
    extract_entity_tokens_for_fields(entity, None)
}

fn extract_entity_tokens_for_fields(
    entity: &UnifiedEntity,
    fields_filter: Option<&[String]>,
) -> Vec<String> {
    extract_entity_tokens_for_fields_with_schema(entity, fields_filter, None)
}

pub fn extract_entity_tokens_for_fields_with_schema(
    entity: &UnifiedEntity,
    fields_filter: Option<&[String]>,
    fallback_schema: Option<&[String]>,
) -> Vec<String> {
    let mut collector = EntityTokenCollector::new();
    if let Some(selected_fields) = fields_filter {
        extract_selected_field_tokens(&mut collector, entity, selected_fields, fallback_schema);
        return collector.finish();
    }
    push_u64_id_tokens_into(&mut collector, entity.id.raw());
    push_text_tokens_into(&mut collector, entity.kind.collection(), false);
    push_text_tokens_into(&mut collector, entity.kind.storage_type(), false);
    collector.flush();
    match &entity.kind {
        EntityKind::TableRow { row_id, .. } => {
            push_u64_id_tokens_into(&mut collector, *row_id);
            collector.flush();
        }
        EntityKind::GraphNode(ref node) => {
            push_text_tokens_into(&mut collector, &node.label, false);
            push_text_tokens_into(&mut collector, &node.node_type, false);
            collector.flush();
        }
        EntityKind::GraphEdge(ref edge) => {
            push_text_tokens_into(&mut collector, &edge.label, false);
            push_text_tokens_into(&mut collector, &edge.from_node, false);
            push_text_tokens_into(&mut collector, &edge.to_node, false);
            collector.flush();
        }
        EntityKind::Vector { collection } => {
            push_text_tokens_into(&mut collector, collection, false);
            collector.flush();
        }
        EntityKind::TimeSeriesPoint(_) | EntityKind::QueueMessage { .. } => {}
    }
    match &entity.data {
        EntityData::Row(row) => {
            if let Some(named) = row.named.as_ref() {
                for (key, value) in sorted_map_entries(named) {
                    if collector.is_full() {
                        break;
                    }
                    push_text_tokens_into(&mut collector, key, false);
                    push_value_tokens_into(&mut collector, value);
                    collector.flush();
                }
            } else if let Some(schema) = row
                .schema
                .as_deref()
                .map(Vec::as_slice)
                .or(fallback_schema)
                .filter(|schema| schema.len() == row.columns.len())
            {
                let mut entries: Vec<(&str, &Value)> = schema
                    .iter()
                    .map(String::as_str)
                    .zip(&row.columns)
                    .collect();
                if entries.len() > 1 {
                    entries.sort_unstable_by_key(|(key, _)| *key);
                }
                for (key, value) in entries {
                    if collector.is_full() {
                        break;
                    }
                    push_text_tokens_into(&mut collector, key, false);
                    push_value_tokens_into(&mut collector, value);
                    collector.flush();
                }
            } else {
                for value in &row.columns {
                    if collector.is_full() {
                        break;
                    }
                    push_value_tokens_into(&mut collector, value);
                    collector.flush();
                }
            }
        }
        EntityData::Node(node) => {
            for (key, value) in sorted_map_entries(&node.properties) {
                if collector.is_full() {
                    break;
                }
                push_text_tokens_into(&mut collector, key, false);
                push_value_tokens_into(&mut collector, value);
                collector.flush();
            }
        }
        EntityData::Edge(edge) => {
            push_text_tokens_into(&mut collector, &edge.weight.to_string(), false);
            collector.flush();
            for (key, value) in sorted_map_entries(&edge.properties) {
                if collector.is_full() {
                    break;
                }
                push_text_tokens_into(&mut collector, key, false);
                push_value_tokens_into(&mut collector, value);
                collector.flush();
            }
        }
        EntityData::Vector(vector) => {
            if let Some(content) = vector.content.as_ref() {
                push_text_tokens_into(&mut collector, content, true);
                collector.flush();
            }
        }
        EntityData::TimeSeries(_) | EntityData::QueueMessage(_) => {}
    }
    for xref in entity.cross_refs() {
        if collector.is_full() {
            break;
        }
        push_u64_id_tokens_into(&mut collector, xref.target.raw());
        push_text_tokens_into(&mut collector, &xref.target_collection, false);
        push_text_tokens_into(&mut collector, &format!("{:?}", xref.ref_type), false);
        collector.flush();
    }
    collector.finish()
}

fn extract_selected_field_tokens(
    collector: &mut EntityTokenCollector,
    entity: &UnifiedEntity,
    selected_fields: &[String],
    fallback_schema: Option<&[String]>,
) {
    match &entity.data {
        EntityData::Row(row) => {
            if let Some(named) = row.named.as_ref() {
                for field in selected_fields {
                    if collector.is_full() {
                        break;
                    }
                    if let Some((_, value)) = lookup_named_field_entry(named, field) {
                        push_value_tokens_into(collector, value);
                        collector.flush();
                    }
                }
            } else if let Some(schema) =
                row.schema.as_deref().map(Vec::as_slice).or(fallback_schema)
            {
                for field in selected_fields {
                    if collector.is_full() {
                        break;
                    }
                    if let Some((_, value)) = lookup_schema_field_entry(schema, &row.columns, field)
                    {
                        push_value_tokens_into(collector, value);
                        collector.flush();
                    }
                }
            }
        }
        EntityData::Node(node) => {
            for field in selected_fields {
                if collector.is_full() {
                    break;
                }
                if let Some((_, value)) = lookup_named_field_entry(&node.properties, field) {
                    push_value_tokens_into(collector, value);
                    collector.flush();
                }
            }
        }
        EntityData::Edge(edge) => {
            for field in selected_fields {
                if collector.is_full() {
                    break;
                }
                if let Some((_, value)) = lookup_named_field_entry(&edge.properties, field) {
                    push_value_tokens_into(collector, value);
                    collector.flush();
                }
            }
        }
        EntityData::Vector(vector) => {
            if selected_fields
                .iter()
                .any(|field| field.eq_ignore_ascii_case("content"))
            {
                if let Some(content) = vector.content.as_ref() {
                    push_text_tokens_into(collector, content, true);
                    collector.flush();
                }
            }
        }
        EntityData::TimeSeries(_) | EntityData::QueueMessage(_) => {}
    }
}

fn push_field_value_pairs(pairs: &mut BTreeSet<(String, String)>, field: &str, value: &Value) {
    if pairs.len() >= MAX_FIELD_INDEX_PAIRS {
        return;
    }
    let mut field_tokens = BTreeSet::new();
    push_text_tokens(&mut field_tokens, field, false);
    let mut value_tokens = BTreeSet::new();
    push_value_tokens(&mut value_tokens, value);
    for field_token in &field_tokens {
        for value_token in &value_tokens {
            if field_token.is_empty() || value_token.is_empty() {
                continue;
            }
            pairs.insert((field_token.clone(), value_token.clone()));
            if pairs.len() >= MAX_FIELD_INDEX_PAIRS {
                return;
            }
        }
    }
}

fn push_map_field_pairs(
    pairs: &mut BTreeSet<(String, String)>,
    map: &HashMap<String, Value>,
    fields_filter: Option<&[String]>,
) {
    if let Some(selected_fields) = fields_filter {
        for field in selected_fields {
            if let Some((actual_key, value)) = lookup_named_field_entry(map, field) {
                push_field_value_pairs(pairs, actual_key, value);
                if pairs.len() >= MAX_FIELD_INDEX_PAIRS {
                    break;
                }
            }
        }
    } else {
        for (field, value) in map {
            push_field_value_pairs(pairs, field, value);
            if pairs.len() >= MAX_FIELD_INDEX_PAIRS {
                break;
            }
        }
    }
}

fn extract_field_lookup_pairs_for_fields(
    entity: &UnifiedEntity,
    fields_filter: Option<&[String]>,
) -> Vec<(String, String)> {
    let mut pairs = BTreeSet::new();
    match &entity.data {
        EntityData::Row(row) => {
            if let Some(named) = row.named.as_ref() {
                push_map_field_pairs(&mut pairs, named, fields_filter);
            } else if let Some(schema) = row.schema.as_ref() {
                if let Some(selected_fields) = fields_filter {
                    for field in selected_fields {
                        if let Some((actual_key, value)) =
                            lookup_schema_field_entry(schema, &row.columns, field)
                        {
                            push_field_value_pairs(&mut pairs, actual_key, value);
                            if pairs.len() >= MAX_FIELD_INDEX_PAIRS {
                                break;
                            }
                        }
                    }
                } else {
                    for (field, value) in schema.iter().zip(&row.columns) {
                        push_field_value_pairs(&mut pairs, field, value);
                        if pairs.len() >= MAX_FIELD_INDEX_PAIRS {
                            break;
                        }
                    }
                }
            }
        }
        EntityData::Node(node) => push_map_field_pairs(&mut pairs, &node.properties, fields_filter),
        EntityData::Edge(edge) => push_map_field_pairs(&mut pairs, &edge.properties, fields_filter),
        EntityData::Vector(vector) => {
            let content_selected = fields_filter.is_none_or(|selected_fields| {
                selected_fields
                    .iter()
                    .any(|field| field.eq_ignore_ascii_case("content"))
            });
            if content_selected {
                if let Some(content) = vector.content.as_ref() {
                    let mut value_tokens = BTreeSet::new();
                    push_text_tokens(&mut value_tokens, content, true);
                    for token in value_tokens {
                        pairs.insert(("content".to_string(), token));
                        if pairs.len() >= MAX_FIELD_INDEX_PAIRS {
                            break;
                        }
                    }
                }
            }
        }
        EntityData::TimeSeries(_) | EntityData::QueueMessage(_) => {}
    }
    pairs.into_iter().collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::entity::{EntityData, EntityKind, RowData};
    use std::collections::HashMap;
    fn make_row_entity(id: u64, table: &str, fields: Vec<(&str, Value)>) -> UnifiedEntity {
        let named: HashMap<String, Value> = fields
            .into_iter()
            .map(|(k, v)| (k.to_string(), v))
            .collect();
        UnifiedEntity::new(
            EntityId::new(id),
            EntityKind::TableRow {
                table: std::sync::Arc::from(table),
                row_id: id,
            },
            EntityData::Row(RowData {
                named: Some(Box::new(named)),
                ..Default::default()
            }),
        )
    }
    #[test]
    fn test_index_and_search() {
        let index = ContextIndex::new();
        index.set_collection_enabled("customers", true);
        let entity = make_row_entity(
            1,
            "customers",
            vec![
                ("name", Value::text("Alice".to_string())),
                ("cpf", Value::text("000.000.000-00".to_string())),
            ],
        );
        index.index_entity("customers", &entity);
        let results = index.search("000.000.000-00", 10, None);
        assert!(!results.is_empty());
        assert_eq!(results[0].entity_id, EntityId::new(1));
        assert_eq!(results[0].collection, "customers");
    }
    #[test]
    fn test_field_search() {
        let index = ContextIndex::new();
        index.set_collection_enabled("customers", true);
        let entity = make_row_entity(
            42,
            "customers",
            vec![("cpf", Value::text("000.000.000-00".to_string()))],
        );
        index.index_entity("customers", &entity);
        let results = index.search_field("cpf", "000.000.000-00", true, 10, None);
        assert!(!results.is_empty());
        assert_eq!(results[0].entity_id, EntityId::new(42));
    }
    #[test]
    fn test_remove_entity() {
        let index = ContextIndex::new();
        index.set_collection_enabled("test", true);
        let entity = make_row_entity(1, "test", vec![("key", Value::text("value".to_string()))]);
        index.index_entity("test", &entity);
        assert!(!index.search("value", 10, None).is_empty());
        index.remove_entity(EntityId::new(1));
        assert!(index.search("value", 10, None).is_empty());
    }
    #[test]
    fn test_collection_filtering() {
        let index = ContextIndex::new();
        index.set_collection_enabled("col_a", true);
        index.set_collection_enabled("col_b", true);
        let e1 = make_row_entity(1, "col_a", vec![("name", Value::text("Alice".to_string()))]);
        let e2 = make_row_entity(2, "col_b", vec![("name", Value::text("Alice".to_string()))]);
        index.index_entity("col_a", &e1);
        index.index_entity("col_b", &e2);
        let all = index.search("alice", 10, None);
        assert_eq!(all.len(), 2);
        let allowed: BTreeSet<String> = ["col_a".to_string()].into();
        let filtered = index.search("alice", 10, Some(&allowed));
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0].collection, "col_a");
    }
    #[test]
    fn test_bm25_search_ranks_more_specific_document_first() {
        let index = ContextIndex::new();
        index.set_collection_enabled("docs", true);
        let specific = make_row_entity(
            1,
            "docs",
            vec![("body", Value::text("passport renewal".to_string()))],
        );
        let broad = make_row_entity(
            2,
            "docs",
            vec![(
                "body",
                Value::text(
                    "passport renewal travel hotel airline visa luggage itinerary".to_string(),
                ),
            )],
        );
        index.index_entity("docs", &specific);
        index.index_entity("docs", &broad);
        let results = index.search_bm25("passport renewal", 10, None);
        assert_eq!(results.len(), 2);
        assert_eq!(results[0].entity_id, EntityId::new(1));
        assert!(results[0].score > results[1].score);
    }
    #[test]
    fn test_bm25_search_respects_collection_filter() {
        let index = ContextIndex::new();
        index.set_collection_enabled("visible", true);
        index.set_collection_enabled("hidden", true);
        let visible = make_row_entity(1, "visible", vec![("body", Value::text("alice"))]);
        let hidden = make_row_entity(2, "hidden", vec![("body", Value::text("alice"))]);
        index.index_entity("visible", &visible);
        index.index_entity("hidden", &hidden);
        let allowed: BTreeSet<String> = ["visible".to_string()].into();
        let filtered = index.search_bm25("alice", 10, Some(&allowed));
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0].collection, "visible");
    }
    #[test]
    fn test_stats() {
        let index = ContextIndex::new();
        index.set_collection_enabled("test", true);
        let entity = make_row_entity(1, "test", vec![("k", Value::text("v".to_string()))]);
        index.index_entity("test", &entity);
        let stats = index.stats();
        assert_eq!(stats.indexed_entities, 1);
        assert!(stats.token_count > 0);
        assert!(index.total_doc_tokens() > 0);
    }
    #[test]
    fn test_total_doc_tokens_incremental_and_clear() {
        let index = ContextIndex::new();
        index.set_collection_enabled("docs", true);
        let short = make_row_entity(1, "docs", vec![("body", Value::text("reddb"))]);
        let long = make_row_entity(
            2,
            "docs",
            vec![(
                "body",
                Value::text("reddb embedded database engine fast inverted bm25 index"),
            )],
        );
        let short_len = extract_entity_tokens(&short).len().max(1) as u64;
        let long_len = extract_entity_tokens(&long).len().max(1) as u64;
        index.index_entity("docs", &short);
        assert_eq!(index.total_doc_tokens(), short_len);
        assert_eq!(index.collection_seen_count("docs"), 1);
        index.index_entity("docs", &long);
        assert_eq!(index.total_doc_tokens(), short_len + long_len);
        assert_eq!(index.collection_seen_count("docs"), 2);
        let replacement = make_row_entity(2, "docs", vec![("body", Value::text("reddb concise"))]);
        let replacement_len = extract_entity_tokens(&replacement).len().max(1) as u64;
        index.index_entity("docs", &replacement);
        assert_eq!(index.total_doc_tokens(), short_len + replacement_len);
        assert_eq!(index.collection_seen_count("docs"), 2);
        let dup_old = make_row_entity(3, "docs", vec![("body", Value::text("stale token"))]);
        let dup_new = make_row_entity(3, "docs", vec![("body", Value::text("fresh token"))]);
        let dup_new_len = extract_entity_tokens(&dup_new).len().max(1) as u64;
        index.index_entities("docs", [&dup_old, &dup_new]);
        assert!(index.search_bm25("stale", 10, None).is_empty());
        assert_eq!(index.search_bm25("fresh", 10, None).len(), 1);
        assert_eq!(
            index.total_doc_tokens(),
            short_len + replacement_len + dup_new_len
        );
        index.remove_entity(EntityId::new(1));
        assert_eq!(index.total_doc_tokens(), replacement_len + dup_new_len);
        index.clear();
        assert_eq!(index.total_doc_tokens(), 0);
        assert_eq!(index.stats().indexed_entities, 0);
        assert!(index.is_collection_enabled("docs"));
        assert!(!index.is_collection_hydrated("docs"));
    }
    #[test]
    fn test_bm25_single_token_topk_and_tie_breaking() {
        let index = ContextIndex::new();
        index.set_collection_enabled("docs", true);
        let entities: Vec<UnifiedEntity> = (1..=30u64)
            .map(|id| {
                let padding = " extra".repeat((id % 5) as usize);
                make_row_entity(
                    id,
                    "docs",
                    vec![("body", Value::text(format!("reddb{padding}")))],
                )
            })
            .collect();
        index.index_entities("docs", entities.iter());
        let all = index.search_bm25("reddb", 100, None);
        assert_eq!(all.len(), 30);
        let top5 = index.search_bm25("reddb", 5, None);
        assert_eq!(top5.len(), 5);
        for (got, expected) in top5.iter().zip(all.iter().take(5)) {
            assert_eq!(got.entity_id, expected.entity_id);
            assert!((got.score - expected.score).abs() < 1e-6);
        }
        let top5_ids: Vec<u64> = top5.iter().map(|h| h.entity_id.raw()).collect();
        assert_eq!(top5_ids, vec![5, 10, 15, 20, 25]);
    }
    #[test]
    fn test_index_entities_if_absent_preserves_existing_versions() {
        let index = ContextIndex::new();
        index.set_collection_enabled("docs", true);
        let newer = make_row_entity(1, "docs", vec![("body", Value::text("fresh"))]);
        index.index_entity("docs", &newer);
        let stale = make_row_entity(1, "docs", vec![("body", Value::text("stale"))]);
        let missing = make_row_entity(2, "docs", vec![("body", Value::text("hydrated"))]);
        index.index_entities_if_absent("docs", [&stale, &missing]);
        assert!(index.search_bm25("stale", 10, None).is_empty());
        assert_eq!(index.search_bm25("fresh", 10, None).len(), 1);
        assert_eq!(index.search_bm25("hydrated", 10, None).len(), 1);
        assert_eq!(index.stats().indexed_entities, 2);
    }
    fn make_columnar_row_entity(
        id: u64,
        table: &str,
        schema: &Arc<Vec<String>>,
        columns: Vec<Value>,
    ) -> UnifiedEntity {
        UnifiedEntity::new(
            EntityId::new(id),
            EntityKind::TableRow {
                table: Arc::from(table),
                row_id: id,
            },
            EntityData::Row(RowData {
                columns,
                named: None,
                schema: Some(Arc::clone(schema)),
            }),
        )
    }
    #[test]
    fn test_configured_fields_only_indexes_selected_fields() {
        let index = ContextIndex::new();
        index.configure_collection("restricted_named", true, &["col1".to_string()]);
        index.configure_collection("restricted_col", true, &["col1".to_string()]);
        index.configure_collection("all_fields", true, &[]);

        let named_entity = make_row_entity(
            1,
            "restricted_named",
            vec![
                ("col1", Value::text("alpha_selected")),
                ("col2", Value::text("beta_hidden")),
            ],
        );
        let schema = Arc::new(vec![
            "id".to_string(),
            "col1".to_string(),
            "col2".to_string(),
        ]);
        let columnar_entity = make_columnar_row_entity(
            2,
            "restricted_col",
            &schema,
            vec![
                Value::Integer(2),
                Value::text("gamma_selected"),
                Value::text("delta_hidden"),
            ],
        );
        let all_entity = make_columnar_row_entity(
            3,
            "all_fields",
            &schema,
            vec![
                Value::Integer(3),
                Value::text("epsilon_col1"),
                Value::text("zeta_col2"),
            ],
        );

        index.index_entity("restricted_named", &named_entity);
        index.index_entity("restricted_col", &columnar_entity);
        index.index_entity("all_fields", &all_entity);

        assert_eq!(index.search_bm25("alpha_selected", 10, None).len(), 1);
        assert!(index.search_bm25("beta_hidden", 10, None).is_empty());
        assert!(index.search("restricted_named", 10, None).is_empty());
        assert_eq!(
            index
                .search_field("col1", "alpha_selected", true, 10, None)
                .len(),
            1
        );
        assert!(index
            .search_field("col2", "beta_hidden", true, 10, None)
            .is_empty());

        assert_eq!(index.search_bm25("gamma_selected", 10, None).len(), 1);
        assert!(index.search_bm25("delta_hidden", 10, None).is_empty());
        assert_eq!(
            index
                .search_field("col1", "gamma_selected", true, 10, None)
                .len(),
            1
        );
        assert!(index
            .search_field("col2", "delta_hidden", true, 10, None)
            .is_empty());

        assert_eq!(index.search_bm25("epsilon_col1", 10, None).len(), 1);
        assert_eq!(index.search_bm25("zeta_col2", 10, None).len(), 1);
        assert_eq!(
            index
                .search_field("col2", "zeta_col2", true, 10, None)
                .len(),
            1
        );
    }
    #[test]
    fn test_lazy_field_index_skips_fields_and_hydrates_on_demand() {
        let index = ContextIndex::with_lazy_field_index();
        index.set_collection_enabled("customers", true);
        let schema = Arc::new(vec!["name".to_string(), "cpf".to_string()]);
        let e1 = make_columnar_row_entity(
            1,
            "customers",
            &schema,
            vec![Value::text("Alice"), Value::text("000.000.000-01")],
        );
        let e2 = make_columnar_row_entity(
            2,
            "customers",
            &schema,
            vec![Value::text("Bob"), Value::text("000.000.000-02")],
        );
        index.index_entities("customers", [&e1, &e2]);
        index.mark_collection_hydrated("customers");

        assert_eq!(index.stats().indexed_entities, 2);
        assert_eq!(index.stats().field_value_count, 0);
        assert!(!index.is_collection_fields_hydrated("customers"));
        assert_eq!(index.collection_unindexed_field_count("customers"), 2);
        assert_eq!(index.search_bm25("alice", 10, None).len(), 1);
        assert!(index
            .search_field("cpf", "000.000.000-01", true, 10, None)
            .is_empty());

        index.activate_collection_field_index("customers");
        index.hydrate_field_values_for_existing("customers", [&e1, &e2]);
        assert!(index.mark_collection_fields_hydrated("customers"));
        assert!(index.is_collection_fields_hydrated("customers"));
        assert_eq!(index.collection_unindexed_field_count("customers"), 0);
        assert!(index.stats().field_value_count > 0);
        assert_eq!(
            index.search_field("cpf", "000.000.000-01", true, 10, None)[0].entity_id,
            EntityId::new(1)
        );
        assert_eq!(
            index.search_field("cpf", "000.000.000-02", true, 10, None)[0].entity_id,
            EntityId::new(2)
        );

        let e1_updated = make_columnar_row_entity(
            1,
            "customers",
            &schema,
            vec![Value::text("Alice"), Value::text("999.999.999-99")],
        );
        index.index_entity("customers", &e1_updated);
        assert!(index
            .search_field("cpf", "000.000.000-01", true, 10, None)
            .is_empty());
        assert_eq!(
            index.search_field("cpf", "999.999.999-99", true, 10, None)[0].entity_id,
            EntityId::new(1)
        );

        index.remove_entity(EntityId::new(2));
        assert!(index
            .search_field("cpf", "000.000.000-02", true, 10, None)
            .is_empty());

        index.clear();
        assert_eq!(index.stats().field_value_count, 0);
        assert!(!index.is_collection_fields_hydrated("customers"));
        assert_eq!(index.collection_unindexed_field_count("customers"), 0);
    }
    #[test]
    fn test_parallel_prepare_matches_single_entity_indexing() {
        let sequential = ContextIndex::new();
        let parallel = ContextIndex::new();
        sequential.set_collection_enabled("docs", true);
        parallel.set_collection_enabled("docs", true);

        let mut entities: Vec<UnifiedEntity> = (1..=320u64)
            .map(|id| {
                let extra = " token".repeat(usize::try_from(id % 7).expect("invariant: mod 7"));
                make_row_entity(
                    id,
                    "docs",
                    vec![
                        ("title", Value::text(format!("Item-{id}: RedDB Engine"))),
                        (
                            "body",
                            Value::text(format!("rust search query{extra} id-{id}")),
                        ),
                        (
                            "score",
                            Value::Integer(-i64::try_from(id).expect("invariant: small id")),
                        ),
                    ],
                )
            })
            .collect();
        // Include duplicate entity ID to verify last-wins deduplication parity in parallel path.
        entities.push(make_row_entity(
            42,
            "docs",
            vec![
                ("title", Value::text("Replacement-42: RedDB Engine")),
                ("body", Value::text("replacement payload unique_marker_42")),
            ],
        ));

        for entity in &entities {
            sequential.index_entity("docs", entity);
        }
        parallel.index_entities("docs", entities.iter());

        let seq_stats = sequential.stats();
        let par_stats = parallel.stats();
        assert_eq!(par_stats.indexed_entities, seq_stats.indexed_entities);
        assert_eq!(par_stats.token_count, seq_stats.token_count);
        assert_eq!(par_stats.field_value_count, seq_stats.field_value_count);
        assert_eq!(par_stats.total_postings, seq_stats.total_postings);
        assert_eq!(parallel.total_doc_tokens(), sequential.total_doc_tokens());

        for query in ["reddb", "rust search", "unique_marker_42", "item-42"] {
            let seq_hits = sequential.search_bm25(query, 50, None);
            let par_hits = parallel.search_bm25(query, 50, None);
            assert_eq!(par_hits.len(), seq_hits.len(), "query={query}");
            for (got, expected) in par_hits.iter().zip(seq_hits.iter()) {
                assert_eq!(got.entity_id, expected.entity_id, "query={query}");
                assert!((got.score - expected.score).abs() < 1e-6, "query={query}");
            }
        }
        let seq_field =
            sequential.search_field("title", "Replacement-42: RedDB Engine", true, 10, None);
        let par_field =
            parallel.search_field("title", "Replacement-42: RedDB Engine", true, 10, None);
        assert_eq!(par_field.len(), seq_field.len());
        assert_eq!(par_field[0].entity_id, EntityId::new(42));
    }
    #[test]
    fn test_tokenization_truncation_and_special_variants() {
        let variants = make_row_entity(
            7,
            "docs",
            vec![
                ("neg", Value::Integer(-99)),
                ("colon", Value::text("prefix:val-1")),
            ],
        );
        let variant_tokens = entity_tokens_for_search(&variants);
        assert!(variant_tokens.binary_search(&"_99".to_string()).is_ok());
        assert!(variant_tokens.binary_search(&"99".to_string()).is_ok());
        assert!(variant_tokens.binary_search(&"val_1".to_string()).is_ok());
        assert!(variant_tokens.binary_search(&"val1".to_string()).is_ok());

        let many: Vec<Value> = (0..400)
            .map(|i| Value::text(format!("word-{i:04}")))
            .collect();
        let truncated = make_row_entity(8, "docs", vec![("list", Value::Array(many))]);
        let tokens = entity_tokens_for_search(&truncated);
        assert_eq!(tokens.len(), MAX_INDEX_TOKENS);
    }
    #[test]
    fn test_disk_backed_overlay_retirement_and_schema_fallback() {
        let index = ContextIndex::with_lazy_field_index();
        index.configure_collection("docs", true, &["body".to_string()]);
        index.set_collection_disk_backed("docs", true);
        assert!(index.is_collection_disk_backed("docs"));

        // Removing an entity that only exists on disk must record it in overlay_retired.
        index.remove_entity(EntityId::new(10));
        index.retire_entity_for_overlay(EntityId::new(20));

        let live_1 = make_row_entity(101, "docs", vec![("body", Value::text("phoenix nebula"))]);
        let live_2 = make_row_entity(102, "docs", vec![("body", Value::text("aurora pulse"))]);
        index.index_entities("docs", [&live_1, &live_2]);

        // Re-indexing a retired ID un-retires it (e.g., rollback of delete).
        let revived = make_row_entity(10, "docs", vec![("body", Value::text("revived star"))]);
        index.index_entity("docs", &revived);

        let snap = index.snapshot_collection_overlay(
            "docs",
            &[
                "phoenix".to_string(),
                "revived".to_string(),
                "missing".to_string(),
            ],
        );
        assert_eq!(snap.ram_doc_count, 3);
        assert!(snap.ram_total_doc_tokens >= 3);
        assert_eq!(snap.retired_count, 1); // only 20 remains retired; 10 was revived
        assert!(snap.shadowed_ids.contains(&20));
        assert!(snap.shadowed_ids.contains(&10));
        assert!(snap.shadowed_ids.contains(&101));
        assert!(snap.shadowed_ids.contains(&102));
        assert_eq!(snap.postings_by_token[0].len(), 1);
        assert_eq!(snap.postings_by_token[0][0].0, EntityId::new(101));
        assert_eq!(snap.postings_by_token[1].len(), 1);
        assert_eq!(snap.postings_by_token[1][0].0, EntityId::new(10));
        assert!(snap.postings_by_token[2].is_empty());

        // Retire overlay while keeping deferred entity 102.
        let keep = HashSet::from([EntityId::new(102)]);
        index.retire_collection_overlay("docs", Some(&keep));
        index.prune_overlay_retired(Some(&keep));
        let after_partial = index.snapshot_collection_overlay("docs", &["aurora".to_string()]);
        assert_eq!(after_partial.ram_doc_count, 1);
        assert_eq!(after_partial.retired_count, 0);
        assert_eq!(after_partial.postings_by_token[0].len(), 1);
        assert_eq!(after_partial.postings_by_token[0][0].0, EntityId::new(102));

        // Full retirement clears remaining entries.
        index.retire_collection_overlay("docs", None);
        index.prune_overlay_retired(None);
        let after_full = index.snapshot_collection_overlay("docs", &["aurora".to_string()]);
        assert_eq!(after_full.ram_doc_count, 0);
        assert!(after_full.shadowed_ids.is_empty());
        assert!(after_full.postings_by_token[0].is_empty());

        // Fallback schema resolves positional columnar rows without embedded schema.
        let positional = UnifiedEntity::new(
            EntityId::new(500),
            EntityKind::TableRow {
                table: Arc::from("docs"),
                row_id: 500,
            },
            EntityData::Row(RowData {
                columns: vec![
                    Value::Integer(500),
                    Value::text("selected_token"),
                    Value::text("ignored_token"),
                ],
                named: None,
                schema: None,
            }),
        );
        let schema = vec!["id".to_string(), "body".to_string(), "notes".to_string()];
        let extracted = extract_entity_tokens_for_fields_with_schema(
            &positional,
            Some(&["body".to_string()]),
            Some(&schema),
        );
        assert!(extracted.contains(&"selected_token".to_string()));
        assert!(!extracted.contains(&"ignored_token".to_string()));
    }
}
