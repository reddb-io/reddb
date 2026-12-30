//! Context Index — dedicated cross-structure inverted index for context search.
//!
//! Replaces the `_mm_index.*` / `_mm_field_index.*` metadata hack with a proper
//! inverted index structure that maps tokens and field:value pairs to posting lists.
//!
//! # Architecture
//!
//! ```text
//! ┌──────────────────────────────────────────────────────────────────────┐
//! │                          ContextIndex                                │
//! ├──────────────────────────────────────────────────────────────────────┤
//! │  ┌──────────────────────────────┐  ┌──────────────────────────────┐  │
//! │  │  Token Index                 │  │  Field-Value Index           │  │
//! │  │  BTreeMap<token, postings>   │  │  BTreeMap<(f,v), postings>  │  │
//! │  │                              │  │                              │  │
//! │  │  "00000000000" → [e42, e99]  │  │  ("cpf","081...") → [e42]   │  │
//! │  │  "alice" → [e42, e55]       │  │  ("name","alice") → [e55]   │  │
//! │  └──────────────────────────────┘  └──────────────────────────────┘  │
//! └──────────────────────────────────────────────────────────────────────┘
//! ```

use std::cmp::Ordering as CmpOrdering;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};

use parking_lot::{Mutex, MutexGuard, RwLock};

use super::entity::{EntityData, EntityId, EntityKind, UnifiedEntity};
use super::tokenization::{push_text_tokens, push_value_tokens, MAX_INDEX_TOKENS};
use reddb_types::Value;

const MAX_FIELD_INDEX_PAIRS: usize = 1024;
const BM25_K1: f32 = 1.2;
const BM25_B: f32 = 0.75;

type CollectionId = u32;

// ============================================================================
// Types
// ============================================================================

/// A posting entry pointing to a specific entity in a collection.
#[derive(Debug, Clone)]
pub struct ContextPosting {
    pub entity_id: EntityId,
    pub collection: String,
    pub field: String,
}

/// Compact, deduplicated posting stored per `(token, collection)` bucket.
///
/// Storing `doc_len` (clamped to `>= 1`) and `tf` inline eliminates per-posting
/// `reverse` hash lookups and heap string allocations during BM25 scoring.
#[derive(Debug, Clone, Copy)]
struct CompactTokenPosting {
    entity_id: EntityId,
    doc_len: u32,
    tf: u32,
}

const _: () = assert!(std::mem::size_of::<CompactTokenPosting>() == 16);

/// A search hit from the context index.
#[derive(Debug, Clone)]
pub struct ContextSearchHit {
    pub entity_id: EntityId,
    pub collection: String,
    pub score: f32,
    pub matched_tokens: usize,
    pub total_tokens: usize,
}

/// Statistics about the context index.
#[derive(Debug, Clone, Default)]
pub struct ContextIndexStats {
    pub indexed_entities: usize,
    pub token_count: usize,
    pub field_value_count: usize,
    pub total_postings: usize,
}

/// Keys tracked per entity for O(k) removal.
#[derive(Debug, Clone)]
struct EntityKeys {
    collection_id: CollectionId,
    token_keys: Vec<String>,
    field_value_keys: Vec<(String, String)>,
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

/// Reverse index with incremental BM25 corpus length accounting.
#[derive(Debug, Default)]
struct ReverseIndex {
    entries: HashMap<u64, EntityKeys>,
    /// Incremental sum of `keys.doc_len_u64()` across `entries` so BM25
    /// computes `avg_doc_len` in O(1) instead of scanning all indexed docs.
    total_doc_tokens: u64,
    /// Distinct entity count admitted per collection since creation or
    /// disablement (never decremented on delete because MVCC tombstones remain
    /// counted in `SegmentManager::count()` until vacuum).
    collection_seen_counts: HashMap<CollectionId, usize>,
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
        let previous = self.entries.insert(entity_id, keys);
        if let Some(prev) = &previous {
            self.subtract_tokens(prev.doc_len_u64());
        } else if count_as_new {
            *self
                .collection_seen_counts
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
        Some(removed)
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
        self.collection_seen_counts.clear();
    }
}

#[derive(Debug, Default)]
struct CollectionRegistry {
    enabled: HashSet<String>,
    hydrated: HashSet<String>,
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

/// Top-K heap entry ordered so the *worst* candidate (lowest score, or highest
/// entity ID on tie) sits at the root of a max-`BinaryHeap`.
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
    keys: EntityKeys,
    doc_len: u32,
}

// ============================================================================
// ContextIndex
// ============================================================================

/// Dedicated cross-structure inverted index for context search.
///
/// Uses a reverse index (`entity_id → keys`) so that removal is O(k) where k
/// is the number of tokens for that entity, instead of O(total_tokens).
///
/// Canonical lock order (readers never acquire `write_lock` or `hydration_lock`):
/// `hydration_lock` → `write_lock` → `tokens` → `field_values` → `reverse` → `collections`.
pub struct ContextIndex {
    /// Token → per-collection deduplicated posting lists.
    tokens: RwLock<BTreeMap<String, TokenPostingBuckets>>,
    /// (field, value_token) → per-collection deduplicated entity IDs.
    field_values: RwLock<BTreeMap<(String, String), FieldPostingBuckets>>,
    /// Reverse index + incremental corpus token totals.
    reverse: RwLock<ReverseIndex>,
    /// Collection opt-in, hydration markers, and collection-name interning.
    collections: RwLock<CollectionRegistry>,
    /// Serializes structural index mutations so `tokens`, `field_values`, and
    /// `reverse` never interleave into orphan postings or drifted counters.
    write_lock: Mutex<()>,
    /// Serializes one-time lazy hydration scans on reopened collections.
    hydration_lock: Mutex<()>,
    /// Lock-free fast gate: false until at least one collection opts in.
    has_enabled: AtomicBool,
    /// Lock-free fast gate: false while `reverse` is empty so `remove_entity`
    /// skips acquiring locks on every OLTP delete/update.
    has_indexed: AtomicBool,
}

impl ContextIndex {
    /// Create a new empty context index.
    pub fn new() -> Self {
        Self {
            tokens: RwLock::new(BTreeMap::new()),
            field_values: RwLock::new(BTreeMap::new()),
            reverse: RwLock::new(ReverseIndex::default()),
            collections: RwLock::new(CollectionRegistry::default()),
            write_lock: Mutex::new(()),
            hydration_lock: Mutex::new(()),
            has_enabled: AtomicBool::new(false),
            has_indexed: AtomicBool::new(false),
        }
    }

    /// Opt a collection in or out of context indexing. Driven by
    /// `CREATE TABLE ... WITH context_index = true` at DDL time.
    pub fn set_collection_enabled(&self, collection: &str, enabled: bool) {
        let reset_id = {
            let mut registry = self.collections.write();
            let reset_id = if enabled {
                registry.enabled.insert(collection.to_string());
                None
            } else {
                registry.enabled.remove(collection);
                registry.hydrated.remove(collection);
                registry.id_of(collection)
            };
            self.has_enabled
                .store(!registry.enabled.is_empty(), Ordering::Release);
            reset_id
        };
        if let Some(collection_id) = reset_id {
            let _write_guard = self.write_lock.lock();
            self.reverse
                .write()
                .collection_seen_counts
                .remove(&collection_id);
        }
    }

    /// Whether writes to this collection should land in the index.
    #[inline]
    pub fn is_collection_enabled(&self, collection: &str) -> bool {
        if !self.has_enabled.load(Ordering::Acquire) {
            return false;
        }
        self.collections.read().enabled.contains(collection)
    }

    /// Whether persisted rows for `collection` have been confirmed hydrated in
    /// this in-memory `ContextIndex` instance.
    #[inline]
    pub fn is_collection_hydrated(&self, collection: &str) -> bool {
        if !self.has_enabled.load(Ordering::Acquire) {
            return false;
        }
        self.collections.read().hydrated.contains(collection)
    }

    /// Record that `collection` has been fully hydrated in this index instance.
    pub fn mark_collection_hydrated(&self, collection: &str) {
        let mut registry = self.collections.write();
        if registry.enabled.contains(collection) {
            registry.hydrated.insert(collection.to_string());
        }
    }

    /// Count of distinct entities admitted to this index for `collection` since
    /// creation (or since the collection was last disabled).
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

    /// Serialize one-time lazy hydration scans across concurrent readers.
    pub fn lock_hydration(&self) -> MutexGuard<'_, ()> {
        self.hydration_lock.lock()
    }

    /// Current incremental sum of indexed document token lengths across all
    /// indexed entities.
    pub fn total_doc_tokens(&self) -> u64 {
        self.reverse.read().total_doc_tokens
    }

    /// Remove all indexed postings and reverse-index entries while keeping the
    /// set of opted-in collections intact.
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
        self.has_indexed.store(false, Ordering::Release);
    }

    /// Index an entity — extracts tokens and field:value pairs into posting lists.
    pub fn index_entity(&self, collection: &str, entity: &UnifiedEntity) {
        if !self.is_collection_enabled(collection) {
            return;
        }
        self.index_entities(collection, std::iter::once(entity));
    }

    /// Batch variant of `index_entity` that amortizes lock traffic across
    /// multiple rewrites.
    pub fn index_entities<'a, I>(&self, collection: &str, entities: I)
    where
        I: IntoIterator<Item = &'a UnifiedEntity>,
    {
        if !self.is_collection_enabled(collection) {
            return;
        }
        let collection_id = self.collections.write().intern(collection);
        let prepared = prepare_entities(collection_id, entities);
        if prepared.is_empty() {
            return;
        }
        self.apply_prepared_entities(collection_id, prepared, false);
    }

    /// Batch-index only entities not yet present in `reverse`.
    ///
    /// Used by lazy post-reopen hydration so persisted cold rows are indexed
    /// without overwriting newer in-session writes.
    pub fn index_entities_if_absent<'a, I>(&self, collection: &str, entities: I)
    where
        I: IntoIterator<Item = &'a UnifiedEntity>,
    {
        if !self.is_collection_enabled(collection) {
            return;
        }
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
        let collection_id = self.collections.write().intern(collection);
        let prepared = prepare_entities(collection_id, absent);
        if prepared.is_empty() {
            return;
        }
        self.apply_prepared_entities(collection_id, prepared, true);
    }

    fn apply_prepared_entities(
        &self,
        collection_id: CollectionId,
        mut prepared: Vec<PreparedEntity>,
        skip_if_present: bool,
    ) {
        let _write_guard = self.write_lock.lock();
        let mut token_index = self.tokens.write();
        let mut field_index = self.field_values.write();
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
            for key in &keys.field_value_keys {
                remove_field_posting(&mut field_index, key, keys.collection_id, entity_id);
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
            for key in &item.keys.field_value_keys {
                insert_field_posting(&mut field_index, key, collection_id, entity_id);
            }
            let count_as_new = !replaced_same_collection.contains(&item.entity_id);
            let _ = reverse.insert(item.entity_id, item.keys, count_as_new);
        }

        if !reverse.entries.is_empty() {
            self.has_indexed.store(true, Ordering::Release);
        }
    }

    /// Remove all postings for an entity. O(k) where k = entity's token count.
    pub fn remove_entity(&self, entity_id: EntityId) {
        if !self.has_indexed.load(Ordering::Acquire) {
            return;
        }
        // Fast read-only probe so deletes on non-indexed collections never
        // take write locks on `tokens` / `field_values`.
        if !self.reverse.read().entries.contains_key(&entity_id.raw()) {
            return;
        }
        let _write_guard = self.write_lock.lock();
        let mut token_index = self.tokens.write();
        let mut field_index = self.field_values.write();
        let mut reverse = self.reverse.write();
        let Some(keys) = reverse.remove(entity_id.raw()) else {
            return;
        };
        if reverse.entries.is_empty() {
            self.has_indexed.store(false, Ordering::Release);
        }

        for key in &keys.token_keys {
            remove_token_posting(&mut token_index, key, keys.collection_id, entity_id);
        }
        for key in &keys.field_value_keys {
            remove_field_posting(&mut field_index, key, keys.collection_id, entity_id);
        }
    }

    /// Search by tokens — tokenizes the query, looks up posting lists, and scores by overlap.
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

    /// Search by tokens using BM25-style sparse ranking.
    ///
    /// Corpus average document length is maintained incrementally in O(1),
    /// and postings are deduplicated per `(token, collection)` so `df` is
    /// computed directly from posting counts without per-query `HashSet`
    /// allocations.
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

        // Single-token fast path: postings across matching collection buckets
        // are disjoint by entity_id, so we score directly into a bounded top-K
        // heap without building a HashMap.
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

    /// Search by field:value — direct lookup in the field-value index.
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

    /// Return index statistics.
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
fn bm25_idf(doc_count: f32, df: f32) -> f32 {
    let effective_doc_count = doc_count.max(df);
    ((effective_doc_count - df + 0.5) / (df + 0.5) + 1.0).ln()
}

#[inline]
fn bm25_term_score(idf: f32, posting: &CompactTokenPosting, avg_doc_len: f32) -> f32 {
    let tf = posting.tf as f32;
    let doc_len = posting.doc_len as f32;
    let tf_component =
        (tf * (BM25_K1 + 1.0)) / (tf + BM25_K1 * (1.0 - BM25_B + BM25_B * doc_len / avg_doc_len));
    idf * tf_component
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

fn prepare_entities<'a, I>(collection_id: CollectionId, entities: I) -> Vec<PreparedEntity>
where
    I: IntoIterator<Item = &'a UnifiedEntity>,
{
    let mut prepared: Vec<PreparedEntity> = entities
        .into_iter()
        .map(|entity| {
            let token_keys = extract_entity_tokens(entity);
            let field_value_keys = extract_field_lookup_pairs(entity);
            let keys = EntityKeys {
                collection_id,
                token_keys,
                field_value_keys,
            };
            let doc_len = keys.doc_len_u32();
            PreparedEntity {
                entity_id: entity.id.raw(),
                keys,
                doc_len,
            }
        })
        .collect();

    // Preserve the uniqueness invariant (at most one posting per entity per
    // token) even if the caller passes duplicate entity IDs in one batch.
    if prepared.len() > 1 {
        let mut last_index_by_id: HashMap<u64, usize> = HashMap::with_capacity(prepared.len());
        let mut has_duplicates = false;
        for (idx, item) in prepared.iter().enumerate() {
            if last_index_by_id.insert(item.entity_id, idx).is_some() {
                has_duplicates = true;
            }
        }
        if has_duplicates {
            let mut deduped = Vec::with_capacity(last_index_by_id.len());
            for (idx, item) in prepared.into_iter().enumerate() {
                if last_index_by_id.get(&item.entity_id) == Some(&idx) {
                    deduped.push(item);
                }
            }
            prepared = deduped;
        }
    }

    prepared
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

// ============================================================================
// Tokenization — extracts tokens from entities for indexing
// ============================================================================

/// Tokenize a query string into normalized tokens for searching.
pub fn tokenize_query(query: &str) -> Vec<String> {
    let mut tokens = BTreeSet::new();
    push_text_tokens(&mut tokens, query, true);
    tokens.into_iter().take(MAX_INDEX_TOKENS).collect()
}

/// Tokenize a value exactly (no word splitting).
pub fn tokenize_exact(value: &str) -> Vec<String> {
    let mut tokens = BTreeSet::new();
    push_text_tokens(&mut tokens, value, false);
    tokens.into_iter().take(MAX_INDEX_TOKENS).collect()
}

/// Tokenize a field name (no word splitting).
pub fn tokenize_field_name(field: &str) -> Vec<String> {
    let mut tokens = BTreeSet::new();
    push_text_tokens(&mut tokens, field, false);
    tokens.into_iter().take(MAX_INDEX_TOKENS).collect()
}

/// Generate sorted tokens for search comparison (used in global scan fallback).
/// Sorted for O(log n) binary_search lookups.
pub fn entity_tokens_for_search(entity: &UnifiedEntity) -> Vec<String> {
    let mut tokens = extract_entity_tokens(entity);
    tokens.sort_unstable();
    tokens.dedup();
    tokens
}

fn flush_entity_tokens(
    scratch: &mut BTreeSet<String>,
    seen: &mut HashSet<String>,
    ordered: &mut Vec<String>,
) {
    for token in std::mem::take(scratch) {
        if ordered.len() >= MAX_INDEX_TOKENS {
            return;
        }
        if seen.insert(token.clone()) {
            ordered.push(token);
        }
    }
}

/// Extract all unique indexable tokens from an entity (capped at `MAX_INDEX_TOKENS`).
fn extract_entity_tokens(entity: &UnifiedEntity) -> Vec<String> {
    let mut ordered: Vec<String> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    let mut scratch: BTreeSet<String> = BTreeSet::new();

    // Entity identifiers
    push_text_tokens(&mut scratch, &entity.id.raw().to_string(), false);
    push_text_tokens(&mut scratch, &entity.id.to_string(), false);
    push_text_tokens(&mut scratch, entity.kind.collection(), false);
    push_text_tokens(&mut scratch, entity.kind.storage_type(), false);
    flush_entity_tokens(&mut scratch, &mut seen, &mut ordered);

    // Kind-specific tokens
    match &entity.kind {
        EntityKind::TableRow { row_id, .. } => {
            push_text_tokens(&mut scratch, &row_id.to_string(), false);
            push_text_tokens(&mut scratch, &format!("e{row_id}"), false);
            flush_entity_tokens(&mut scratch, &mut seen, &mut ordered);
        }
        EntityKind::GraphNode(ref node) => {
            push_text_tokens(&mut scratch, &node.label, false);
            push_text_tokens(&mut scratch, &node.node_type, false);
            flush_entity_tokens(&mut scratch, &mut seen, &mut ordered);
        }
        EntityKind::GraphEdge(ref edge) => {
            push_text_tokens(&mut scratch, &edge.label, false);
            push_text_tokens(&mut scratch, &edge.from_node, false);
            push_text_tokens(&mut scratch, &edge.to_node, false);
            flush_entity_tokens(&mut scratch, &mut seen, &mut ordered);
        }
        EntityKind::Vector { collection } => {
            push_text_tokens(&mut scratch, collection, false);
            flush_entity_tokens(&mut scratch, &mut seen, &mut ordered);
        }
        EntityKind::TimeSeriesPoint(_) | EntityKind::QueueMessage { .. } => {}
    }

    // Data field tokens
    match &entity.data {
        EntityData::Row(row) => {
            if let Some(named) = row.named.as_ref() {
                for (key, value) in named.iter() {
                    if ordered.len() >= MAX_INDEX_TOKENS {
                        break;
                    }
                    push_text_tokens(&mut scratch, key, false);
                    push_value_tokens(&mut scratch, value);
                    flush_entity_tokens(&mut scratch, &mut seen, &mut ordered);
                }
            } else {
                for value in &row.columns {
                    if ordered.len() >= MAX_INDEX_TOKENS {
                        break;
                    }
                    push_value_tokens(&mut scratch, value);
                    flush_entity_tokens(&mut scratch, &mut seen, &mut ordered);
                }
            }
        }
        EntityData::Node(node) => {
            for (key, value) in &node.properties {
                if ordered.len() >= MAX_INDEX_TOKENS {
                    break;
                }
                push_text_tokens(&mut scratch, key, false);
                push_value_tokens(&mut scratch, value);
                flush_entity_tokens(&mut scratch, &mut seen, &mut ordered);
            }
        }
        EntityData::Edge(edge) => {
            push_text_tokens(&mut scratch, &edge.weight.to_string(), false);
            flush_entity_tokens(&mut scratch, &mut seen, &mut ordered);
            for (key, value) in &edge.properties {
                if ordered.len() >= MAX_INDEX_TOKENS {
                    break;
                }
                push_text_tokens(&mut scratch, key, false);
                push_value_tokens(&mut scratch, value);
                flush_entity_tokens(&mut scratch, &mut seen, &mut ordered);
            }
        }
        EntityData::Vector(vector) => {
            if let Some(content) = vector.content.as_ref() {
                push_text_tokens(&mut scratch, content, true);
                flush_entity_tokens(&mut scratch, &mut seen, &mut ordered);
            }
        }
        EntityData::TimeSeries(_) | EntityData::QueueMessage(_) => {}
    }

    // Cross-reference tokens
    for xref in entity.cross_refs() {
        if ordered.len() >= MAX_INDEX_TOKENS {
            break;
        }
        push_text_tokens(&mut scratch, &xref.target.raw().to_string(), false);
        push_text_tokens(&mut scratch, &xref.target.to_string(), false);
        push_text_tokens(&mut scratch, &xref.target_collection, false);
        push_text_tokens(&mut scratch, &format!("{:?}", xref.ref_type), false);
        flush_entity_tokens(&mut scratch, &mut seen, &mut ordered);
    }

    ordered
}

/// Extract field:value pairs for the field-value index.
fn extract_field_lookup_pairs(entity: &UnifiedEntity) -> Vec<(String, String)> {
    let mut pairs = BTreeSet::new();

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

    match &entity.data {
        EntityData::Row(row) => {
            if let Some(named) = row.named.as_ref() {
                for (field, value) in named.iter() {
                    push_field_value_pairs(&mut pairs, field, value);
                    if pairs.len() >= MAX_FIELD_INDEX_PAIRS {
                        break;
                    }
                }
            }
        }
        EntityData::Node(node) => {
            for (field, value) in &node.properties {
                push_field_value_pairs(&mut pairs, field, value);
                if pairs.len() >= MAX_FIELD_INDEX_PAIRS {
                    break;
                }
            }
        }
        EntityData::Edge(edge) => {
            for (field, value) in &edge.properties {
                push_field_value_pairs(&mut pairs, field, value);
                if pairs.len() >= MAX_FIELD_INDEX_PAIRS {
                    break;
                }
            }
        }
        EntityData::Vector(vector) => {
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
                columns: Vec::new(),
                named: Some(Box::new(named)),
                schema: None,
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
        assert!(
            results[0].score > results[1].score,
            "shorter exact document should outrank broader match: {results:?}"
        );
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

        // In-place replacement updates total_doc_tokens without inflating seen count.
        let replacement = make_row_entity(2, "docs", vec![("body", Value::text("reddb concise"))]);
        let replacement_len = extract_entity_tokens(&replacement).len().max(1) as u64;
        index.index_entity("docs", &replacement);
        assert_eq!(index.total_doc_tokens(), short_len + replacement_len);
        assert_eq!(index.collection_seen_count("docs"), 2);

        // Duplicate entity IDs within one batch keep only the latest entry.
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
                // Shorter docs should get higher BM25 scores; equal-length docs
                // break ties by ascending EntityId.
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
        // Shortest docs are ids 5, 10, 15, 20, 25 (id % 5 == 0), sorted ascending by id.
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
}
