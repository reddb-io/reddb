//! Canonical resident store state and reads shared by native and browser hosts.
//!
//! Hosts own catalog publication, durable mutations, pager fallback and WAL policy.
//! Internal fields remain available to host mutation adapters so their existing
//! lock/publication order is preserved during the store extraction.
#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

use super::context_index::ContextIndex;
use super::entity::{CrossRef, EntityId, EntityKind, RefType, UnifiedEntity};
use super::entity_cache::EntityCache;
use super::error::StoreError;
use super::manager::ManagerConfig;
use super::manager::SavedRow;
use super::manager::SegmentManager;
use super::metadata::Metadata;
use super::metadata::MetadataFilter;
use parking_lot::RwLock;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

/// The nodes of one graph by label.
#[derive(Default)]
pub struct GraphLabels {
    pub ids: HashMap<String, Vec<EntityId>>,
    /// Opening a file adds no nodes here, so that it stays quick. The first
    /// lookup reads them ([`ResidentStore::complete_graph_labels`]).
    pub complete: bool,
}

/// Resident state of one store. This type supplies no durable commit boundary.
#[doc(hidden)]
pub struct ResidentStore {
    /// Whether the paged registry on page 1 must be rewritten before the next flush.
    #[doc(hidden)]
    pub paged_registry_dirty: AtomicBool,
    /// Monotonic reader floor for snapshots of databases that use foreign keys.
    pub foreign_keys_required: AtomicBool,
    /// Counts how often `unindex_cross_refs_batch` took the read-only fast
    /// path (no inbound refs, no outbound refs for any deleted id) and so
    /// avoided acquiring the `cross_refs` / `reverse_refs` write locks.
    /// Used by tests to pin the early-exit; cheap relaxed counter otherwise.
    #[doc(hidden)]
    pub unindex_cross_refs_fast_path: AtomicU64,

    /// Global entity ID counter
    #[doc(hidden)]
    pub next_entity_id: AtomicU64,
    /// Optional 16-bit node namespace prefix (`prefix << 48`) for multi-writer
    /// sharded clusters so concurrent writers on different nodes allocate
    /// globally disjoint `EntityId`s (`0` in standalone / primary-replica).
    #[doc(hidden)]
    pub entity_id_node_prefix: AtomicU64,
    /// Monotonic low-48-bit sequence high-water mark observed across all
    /// recovered/registered entities. Kept separate from `next_entity_id` so
    /// standalone 64-bit entity IDs (`prefix == 0`, e.g. `1 << 60`) are
    /// preserved unchanged while cluster boot (`set_cluster_entity_id_prefix`)
    /// can never rewind behind local sequences when a higher-tagged remote
    /// peer entity (`node-3` > `node-1`) was replayed before prefix attachment.
    #[doc(hidden)]
    pub cluster_seq_high_water: AtomicU64,
    /// Collections by name
    #[doc(hidden)]
    pub collections: RwLock<HashMap<String, Arc<SegmentManager>>>,
    /// Forward cross-references: source_id → [(target_id, ref_type, target_collection)]
    #[doc(hidden)]
    pub cross_refs: RwLock<HashMap<EntityId, Vec<(EntityId, RefType, String)>>>,
    /// Reverse cross-references: target_id → [(source_id, ref_type, source_collection)]
    #[doc(hidden)]
    pub reverse_refs: RwLock<HashMap<EntityId, Vec<(EntityId, RefType, String)>>>,
    /// Cross-structure context index for unified search
    #[doc(hidden)]
    pub context_index: ContextIndex,
    /// Hot entity cache — sharded bounded LRU for `get_any` lookups.
    /// See `entity_cache.rs` for the rationale; this replaced a single
    /// `RwLock<HashMap>` that serialised every `delete_batch` invalidation.
    #[doc(hidden)]
    pub entity_cache: EntityCache,
    /// Graph node label index: (collection, label) → Vec<EntityId>.
    /// O(1) lookup for MATCH (n:Label) graph patterns — avoids full collection scan.
    #[doc(hidden)]
    pub graph_label_index: RwLock<HashMap<String, GraphLabels>>,
    /// Opaque store-level auxiliary metadata persisted inside the binary dump
    /// (store format V10+). RedDB uses this to carry collection contracts
    /// through the single-file artifact so a collection's `declared_model`
    /// (e.g. `kv`) survives a restart instead of being re-inferred as a table.
    /// The store treats the bytes as opaque; only RedDB interprets them.
    #[doc(hidden)]
    pub aux_metadata: RwLock<Vec<u8>>,
}

impl ResidentStore {
    pub fn new() -> Self {
        Self {
            paged_registry_dirty: AtomicBool::new(false),
            foreign_keys_required: AtomicBool::new(false),
            unindex_cross_refs_fast_path: AtomicU64::new(0),
            next_entity_id: AtomicU64::new(1),
            entity_id_node_prefix: AtomicU64::new(0),
            cluster_seq_high_water: AtomicU64::new(1),
            collections: RwLock::new(HashMap::new()),
            cross_refs: RwLock::new(HashMap::new()),
            reverse_refs: RwLock::new(HashMap::new()),
            context_index: ContextIndex::new(),
            entity_cache: EntityCache::new(),
            graph_label_index: RwLock::new(HashMap::new()),
            aux_metadata: RwLock::new(Vec::new()),
        }
    }

    /// Lower 48-bit sequence mask used when a 16-bit cluster node tag is stored
    /// in bits 48..64 of an `EntityId`.
    pub const CLUSTER_SEQ_MASK: u64 = 0x0000_FFFF_FFFF_FFFF;

    /// Returns the currently installed 16-bit cluster node tag (`0` when running
    /// in standalone or primary/replica mode).
    #[inline]
    pub fn cluster_entity_id_prefix(&self) -> u64 {
        self.entity_id_node_prefix.load(Ordering::Acquire)
    }

    /// Record a low-48-bit cluster sequence high-water mark (`next` value, i.e.
    /// `max_seen_seq + 1`) so attaching a cluster prefix never rewinds behind it.
    pub fn observe_cluster_entity_seq(&self, seq_next: u64) {
        let masked = (seq_next & Self::CLUSTER_SEQ_MASK).max(1);
        self.cluster_seq_high_water
            .fetch_max(masked, Ordering::SeqCst);
        if self.entity_id_node_prefix.load(Ordering::Acquire) != 0 {
            self.next_entity_id.fetch_max(masked, Ordering::SeqCst);
        }
    }

    /// Configure a non-zero 16-bit cluster node prefix (`1..=65535`) so this
    /// node allocates globally collision-free `EntityId`s (`(tag << 48) | seq`).
    pub fn set_cluster_entity_id_prefix(&self, node_tag: u16) {
        self.entity_id_node_prefix
            .store(u64::from(node_tag), Ordering::Release);
        if node_tag != 0 {
            let seq_hw = self.cluster_seq_high_water.load(Ordering::SeqCst);
            // Strip any stale top-16-bit node tag that could have been restored
            // from an older manifest or pre-prefix WAL replay, and ensure the
            // 48-bit local sequence starts at least at `cluster_seq_high_water`.
            let _ = self
                .next_entity_id
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |cur| {
                    let cur_seq = cur & Self::CLUSTER_SEQ_MASK;
                    let target = cur_seq.max(seq_hw).max(1);
                    (cur != target).then_some(target)
                });
        }
    }

    pub fn next_entity_id(&self) -> EntityId {
        let prefix = self.entity_id_node_prefix.load(Ordering::Acquire);
        let seq = self.next_entity_id.fetch_add(1, Ordering::SeqCst);
        if prefix == 0 {
            EntityId::new(seq)
        } else {
            EntityId::new((prefix << 48) | (seq & Self::CLUSTER_SEQ_MASK))
        }
    }

    pub fn reserve_entity_ids(&self, n: u64) -> std::ops::Range<u64> {
        let prefix = self.entity_id_node_prefix.load(Ordering::Acquire);
        let start = self.next_entity_id.fetch_add(n, Ordering::SeqCst);
        if prefix == 0 {
            start..start + n
        } else {
            let base = (prefix << 48) | (start & Self::CLUSTER_SEQ_MASK);
            base..base.saturating_add(n)
        }
    }

    pub fn register_entity_id(&self, id: EntityId) {
        let prefix = self.entity_id_node_prefix.load(Ordering::Acquire);
        let raw = id.raw();
        let tag = raw >> 48;
        if prefix != 0 && tag != 0 && tag != prefix {
            // Replicated entity from a remote cluster owner: never advance
            // this node's local sequence namespace.
            return;
        }
        let seq_candidate = (raw & Self::CLUSTER_SEQ_MASK)
            .saturating_add(1)
            .min(Self::CLUSTER_SEQ_MASK);
        self.cluster_seq_high_water
            .fetch_max(seq_candidate, Ordering::SeqCst);

        let candidate = if prefix == 0 {
            raw.saturating_add(1)
        } else {
            seq_candidate
        };
        self.next_entity_id.fetch_max(candidate, Ordering::SeqCst);
    }

    /// Batch variant of [`Self::register_entity_id`] that scans a slice of IDs
    /// in one pass without per-entity atomic contention, preserving both raw
    /// standalone high-water marks and 48-bit cluster sequence high-water marks.
    pub fn register_entity_ids(&self, ids: &[EntityId]) {
        if ids.is_empty() {
            return;
        }
        let prefix = self.entity_id_node_prefix.load(Ordering::Acquire);
        let mut max_raw = 0u64;
        let mut max_seq = 0u64;
        for &id in ids {
            let raw = id.raw();
            let tag = raw >> 48;
            if prefix != 0 && tag != 0 && tag != prefix {
                continue;
            }
            max_raw = max_raw.max(raw);
            max_seq = max_seq.max(raw & Self::CLUSTER_SEQ_MASK);
        }
        if max_seq > 0 {
            let seq_candidate = max_seq.saturating_add(1).min(Self::CLUSTER_SEQ_MASK);
            self.cluster_seq_high_water
                .fetch_max(seq_candidate, Ordering::SeqCst);
            if prefix != 0 {
                self.next_entity_id
                    .fetch_max(seq_candidate, Ordering::SeqCst);
                return;
            }
        }
        if prefix == 0 && max_raw > 0 {
            self.next_entity_id
                .fetch_max(max_raw.saturating_add(1), Ordering::SeqCst);
        }
    }

    pub fn update_graph_label_index(&self, collection: &str, label: &str, entity_id: EntityId) {
        let mut idx = self.graph_label_index.write();
        if !idx.contains_key(collection) {
            idx.insert(collection.to_string(), GraphLabels::default());
        }
        let ids = &mut idx.get_mut(collection).expect("inserted above").ids;
        match ids.get_mut(label) {
            Some(ids) => ids.push(entity_id),
            None => {
                ids.insert(label.to_string(), vec![entity_id]);
            }
        }
    }

    /// Whether the label index has every node of `collection`, also those that
    /// only the file has.
    pub fn graph_labels_complete(&self, collection: &str) -> bool {
        self.graph_label_index
            .read()
            .get(collection)
            .is_some_and(|labels| labels.complete)
    }

    /// Adds the nodes of `collection` that were read from the file. Nodes that
    /// were written meanwhile are in the index already.
    pub fn complete_graph_labels(&self, collection: &str, stored: HashMap<String, Vec<EntityId>>) {
        let mut idx = self.graph_label_index.write();
        let labels = idx.entry(collection.to_string()).or_default();
        // Into the map from the file, usually the larger one: a second copy of
        // a million labels takes 160 MB.
        for (label, mut written) in std::mem::replace(&mut labels.ids, stored) {
            let ids = labels.ids.entry(label).or_default();
            ids.append(&mut written);
            ids.sort_unstable();
            ids.dedup();
        }
        labels.complete = true;
    }

    pub fn remove_from_graph_label_index(&self, collection: &str, entity_id: EntityId) {
        self.remove_from_graph_label_index_batch(collection, &[entity_id]);
    }

    pub fn remove_from_graph_label_index_batch(&self, collection: &str, entity_ids: &[EntityId]) {
        if entity_ids.is_empty() || !self.graph_label_index.read().contains_key(collection) {
            return;
        }
        let id_set: std::collections::HashSet<EntityId> = entity_ids.iter().copied().collect();
        if let Some(labels) = self.graph_label_index.write().get_mut(collection) {
            labels.ids.retain(|_, ids| {
                ids.retain(|id| !id_set.contains(id));
                !ids.is_empty()
            });
        }
    }

    pub fn lookup_graph_nodes_by_label(&self, label: &str) -> Vec<EntityId> {
        let idx = self.graph_label_index.read();
        idx.values()
            .filter_map(|labels| labels.ids.get(label))
            .flatten()
            .copied()
            .collect()
    }

    pub fn lookup_graph_nodes_by_label_in(&self, collection: &str, label: &str) -> Vec<EntityId> {
        let idx = self.graph_label_index.read();
        idx.get(collection)
            .and_then(|labels| labels.ids.get(label))
            .cloned()
            .unwrap_or_default()
    }

    pub fn get_collection(&self, name: &str) -> Option<Arc<SegmentManager>> {
        self.collections
            .read()
            .get(super::system_collection_names::canonical_or_self(name))
            .map(Arc::clone)
    }

    pub fn context_index(&self) -> &ContextIndex {
        &self.context_index
    }

    pub fn set_aux_metadata(&self, bytes: Vec<u8>) {
        *self.aux_metadata.write() = bytes;
    }

    pub fn aux_metadata(&self) -> Vec<u8> {
        self.aux_metadata.read().clone()
    }

    pub fn list_collections(&self) -> Vec<String> {
        self.collections.read().keys().cloned().collect()
    }

    pub fn table_row_versions_by_logical_id(
        &self,
        collection: &str,
        logical_id: EntityId,
    ) -> Vec<UnifiedEntity> {
        self.get_collection(collection)
            .map(|manager| {
                manager.query_all(|entity| {
                    matches!(entity.kind, EntityKind::TableRow { .. })
                        && entity.logical_id() == logical_id
                })
            })
            .unwrap_or_default()
    }

    pub fn get_any(&self, id: EntityId) -> Option<(String, UnifiedEntity)> {
        // Sharded LRU probe: hits / misses are counted by `EntityCache::get`,
        // so external observers can read `entity_cache_hit_rate()` without
        // any extra wiring on the call site.
        if let Some(cached) = self.entity_cache.get(id.raw()) {
            return Some(cached);
        }

        // Cache miss — fall back to the full collection scan, then memoise.
        let collections = self.collections.read();
        for (name, manager) in collections.iter() {
            if let Some(entity) = manager.get(id) {
                let result = (name.clone(), entity);
                // Drop the collections read guard before taking any cache
                // lock — the cache shards are independent, but releasing
                // here keeps `collections` contention low.
                drop(collections);
                self.entity_cache.insert(id.raw(), result.clone());
                return Some(result);
            }
        }
        None
    }

    pub fn entity_cache_hit_rate(&self) -> Option<f64> {
        self.entity_cache.hit_rate()
    }

    pub fn entity_cache_stats(&self) -> crate::storage::entity_cache::EntityCacheStats {
        self.entity_cache.stats()
    }

    pub fn get_refs_from(&self, id: EntityId) -> Vec<(EntityId, RefType, String)> {
        self.cross_refs.read().get(&id).cloned().unwrap_or_default()
    }

    pub fn get_refs_to(&self, id: EntityId) -> Vec<(EntityId, RefType, String)> {
        self.reverse_refs
            .read()
            .get(&id)
            .cloned()
            .unwrap_or_default()
    }

    pub fn query_all<F>(&self, filter: F) -> Vec<(String, UnifiedEntity)>
    where
        F: Fn(&UnifiedEntity) -> bool + Clone + Send + Sync,
    {
        // Issue #815 — snapshot the (name, manager) handles under a brief
        // read lock, then release the `collections` lock *before* the
        // potentially long per-collection scan. Holding `collections.read()`
        // across a full-store scan let a large `/catalog` snapshot block (and
        // be blocked by) the replica apply loop's collection-creation writes:
        // under parking_lot a writer waiting behind the long read parks every
        // subsequent reader, so `/catalog` and readiness wedged during a big
        // WAL re-apply. The managers are `Arc`-shared with their own internal
        // locks, so scanning them off the map lock is safe and keeps the HTTP
        // surface responsive.
        let pairs: Vec<(String, Arc<SegmentManager>)> = {
            let collections = self.collections.read();
            collections
                .iter()
                .map(|(name, mgr)| (name.clone(), Arc::clone(mgr)))
                .collect()
        };

        let use_parallel = pairs.len() > 1 && crate::execution::should_parallelize();
        if !use_parallel {
            // Single collection — no parallelism overhead
            return pairs
                .into_iter()
                .flat_map(|(name, mgr)| {
                    mgr.query_all(filter.clone())
                        .into_iter()
                        .map(move |e| (name.clone(), e))
                })
                .collect();
        }

        // Multiple collections — scan in parallel
        let filter_ref = &filter;
        let collection_results: Vec<Vec<(String, UnifiedEntity)>> = std::thread::scope(|s| {
            pairs
                .iter()
                .map(|(name, manager)| {
                    let name = (*name).clone();
                    s.spawn(move || {
                        manager
                            .query_all(|e| filter_ref(e))
                            .into_iter()
                            .map(|e| (name.clone(), e))
                            .collect::<Vec<_>>()
                    })
                })
                .collect::<Vec<_>>()
                .into_iter()
                .map(|h| h.join().unwrap_or_default())
                .collect()
        });

        collection_results.into_iter().flatten().collect()
    }

    pub fn scan<F>(
        &self,
        snapshot: Option<&crate::transaction::read::SnapshotContext>,
        filter: F,
    ) -> Vec<(String, UnifiedEntity)>
    where
        F: Fn(&UnifiedEntity) -> bool + Clone + Send + Sync,
    {
        let pairs: Vec<(String, Arc<SegmentManager>)> = {
            let collections = self.collections.read();
            collections
                .iter()
                .map(|(name, manager)| (name.clone(), Arc::clone(manager)))
                .collect()
        };

        let use_parallel = pairs.len() > 1 && crate::execution::should_parallelize();
        if !use_parallel {
            return pairs
                .into_iter()
                .flat_map(|(name, manager)| {
                    manager
                        .scan(snapshot, filter.clone())
                        .into_iter()
                        .map(move |entity| (name.clone(), entity))
                })
                .collect();
        }

        let filter_ref = &filter;
        let collection_results: Vec<Vec<(String, UnifiedEntity)>> = std::thread::scope(|scope| {
            pairs
                .iter()
                .map(|(name, manager)| {
                    let name = name.clone();
                    scope.spawn(move || {
                        manager
                            .scan(snapshot, |entity| filter_ref(entity))
                            .into_iter()
                            .map(|entity| (name.clone(), entity))
                            .collect::<Vec<_>>()
                    })
                })
                .collect::<Vec<_>>()
                .into_iter()
                .map(|handle| handle.join().unwrap_or_default())
                .collect()
        });

        collection_results.into_iter().flatten().collect()
    }

    pub fn filter_metadata_all(
        &self,
        filters: &[(String, MetadataFilter)],
    ) -> Vec<(String, EntityId)> {
        let mut results = Vec::new();
        let collections = self.collections.read();

        for (name, manager) in collections.iter() {
            for id in manager.filter_metadata(filters) {
                results.push((name.clone(), id));
            }
        }

        results
    }
}

impl ResidentStore {
    pub fn index_cross_refs(
        &self,
        entity: &UnifiedEntity,
        collection: &str,
    ) -> Result<(), StoreError> {
        self.index_entity_refs(entity, collection, false)
    }

    pub(super) fn index_entity_refs(
        &self,
        entity: &UnifiedEntity,
        collection: &str,
        restoring: bool,
    ) -> Result<(), StoreError> {
        let mut registry_dirty = false;
        for cross_ref in entity.cross_refs() {
            if cross_ref.target_collection.is_empty() {
                continue;
            }
            // A private snapshot builds both indexes from empty. A new source/target/kind
            // cannot already occur in the reverse list, even at a high-degree target.
            // The forward and reverse keys use different collection names.
            let mut check_reverse = !restoring;
            {
                let mut forward = self.cross_refs.write();
                let refs = forward.entry(cross_ref.source).or_default();
                let inserted = !refs.iter().any(|(id, kind, coll)| {
                    if *id != cross_ref.target || *kind != cross_ref.ref_type {
                        return false;
                    }
                    check_reverse = true;
                    coll == &cross_ref.target_collection
                });
                if inserted {
                    refs.push((
                        cross_ref.target,
                        cross_ref.ref_type,
                        cross_ref.target_collection.clone(),
                    ));
                    registry_dirty = true;
                }
            }

            {
                let mut reverse = self.reverse_refs.write();
                let refs = reverse.entry(cross_ref.target).or_default();
                let inserted = !check_reverse
                    || !refs.iter().any(|(id, kind, coll)| {
                        *id == cross_ref.source && *kind == cross_ref.ref_type && coll == collection
                    });
                if inserted {
                    refs.push((cross_ref.source, cross_ref.ref_type, collection.to_string()));
                    registry_dirty = true;
                }
            }
        }

        if registry_dirty {
            self.mark_paged_registry_dirty();
        }

        Ok(())
    }

    pub fn unindex_cross_refs(&self, id: EntityId) -> Result<(), StoreError> {
        // Both lists have every reference: a row that is in neither has none.
        if !self.cross_refs.read().contains_key(&id) && !self.reverse_refs.read().contains_key(&id)
        {
            self.mark_paged_registry_dirty();
            return Ok(());
        }
        // Remove forward refs
        self.cross_refs.write().remove(&id);

        // Remove from reverse refs (scan all)
        let mut reverse = self.reverse_refs.write();
        for refs in reverse.values_mut() {
            refs.retain(|(source, _, _)| *source != id);
        }
        reverse.remove(&id);
        self.mark_paged_registry_dirty();

        Ok(())
    }

    pub fn unindex_cross_refs_batch(&self, ids: &[EntityId]) -> Result<(), StoreError> {
        if ids.is_empty() {
            return Ok(());
        }

        let id_set: std::collections::HashSet<EntityId> = ids.iter().copied().collect();

        // Read-only probe: under steady-state delete workloads most rows have
        // no cross-refs at all, so both maps are entirely cold for the batch.
        // Acquiring the write lock to scan `reverse_refs.values_mut()` over an
        // unrelated dictionary was the dominant cost in #85's `delete_sequential`
        // profile. The read-lock probe below is O(|ids|) hashmap lookups against
        // each map, vs. O(|reverse_refs|) for the write-path scan it replaces.
        //
        // Decision: skip the write path iff
        //   - no deleted id is a key in `cross_refs`  (no outbound refs to drop,
        //     and so no `(deleted_id, _, _)` source entry exists anywhere in
        //     `reverse_refs.values()` either — the two maps are kept in sync by
        //     `add_cross_ref`), AND
        //   - no deleted id is a key in `reverse_refs` (no inbound refs to drop).
        let needs_forward_cleanup = {
            let forward = self.cross_refs.read();
            id_set.iter().any(|id| forward.contains_key(id))
        };
        let needs_reverse_cleanup = {
            let reverse = self.reverse_refs.read();
            id_set.iter().any(|id| reverse.contains_key(id))
        };

        if !needs_forward_cleanup && !needs_reverse_cleanup {
            self.unindex_cross_refs_fast_path
                .fetch_add(1, Ordering::Relaxed);
            return Ok(());
        }

        if needs_forward_cleanup {
            let mut forward = self.cross_refs.write();
            for id in &id_set {
                forward.remove(id);
            }
        }

        if needs_reverse_cleanup || needs_forward_cleanup {
            // The inner `values_mut()` scan is only needed when at least one
            // deleted id was a *source* somewhere — which, by the invariant
            // above, can only happen when it had outbound forward refs.
            let mut reverse = self.reverse_refs.write();
            if needs_forward_cleanup {
                for refs in reverse.values_mut() {
                    refs.retain(|(source, _, _)| !id_set.contains(source));
                }
            }
            reverse.retain(|target, refs| !id_set.contains(target) && !refs.is_empty());
        }
        self.mark_paged_registry_dirty();

        Ok(())
    }

    pub fn unindex_cross_refs_fast_path_hits(&self) -> u64 {
        self.unindex_cross_refs_fast_path.load(Ordering::Relaxed)
    }

    pub fn mark_paged_registry_dirty(&self) {
        self.paged_registry_dirty.store(true, Ordering::Release);
    }

    pub fn create_collection_in_memory(
        &self,
        name: &str,
        manager_config: &ManagerConfig,
    ) -> Result<(), StoreError> {
        let name = super::system_collection_names::canonical_or_self(name);
        let mut collections = self.collections.write();
        if collections.contains_key(name) {
            return Ok(());
        }
        let manager = SegmentManager::with_config(name, manager_config.clone());
        collections.insert(name.to_string(), Arc::new(manager));
        self.mark_paged_registry_dirty();
        Ok(())
    }
}

/// A row of the log, ready to be applied to its collection.
pub struct LoggedRow {
    entity: UnifiedEntity,
    metadata: Option<Metadata>,
    saved: SavedRow,
    /// The base in which `saved` was looked up.
    revision: u64,
}

impl LoggedRow {
    /// Decode a row and look up what the saved state has of it. Rows of the
    /// same collection can be read at the same time, and in any order.
    pub fn read(
        manager: &SegmentManager,
        record: &[u8],
        format_version: u32,
    ) -> Result<Self, StoreError> {
        let (mut entity, metadata) =
            super::metadata_codec::deserialize_entity_record(record, format_version)
                .map_err(StoreError::Serialization)?;
        // Before the lookup: a base that is replaced meanwhile has another one.
        let revision = manager.backing_revision();
        let saved = manager.saved_row(entity.id)?;
        manager.prepare_logged_row(&mut entity);
        Ok(Self {
            entity,
            metadata,
            saved,
            revision,
        })
    }

    pub fn refers_to_others(&self) -> bool {
        !self.entity.cross_refs().is_empty()
    }
}

impl ResidentStore {
    pub fn apply_replayed_upsert(
        &self,
        collection: &str,
        record: &[u8],
        format_version: u32,
        manager_config: &ManagerConfig,
    ) -> Result<EntityId, StoreError> {
        self.create_collection_in_memory(collection, manager_config)?;
        let manager = self
            .get_collection(collection)
            .ok_or_else(|| StoreError::CollectionNotFound(collection.to_string()))?;
        let row = LoggedRow::read(&manager, record, format_version)?;
        self.apply_logged_row(collection, &manager, row)
    }

    /// Rows of a collection are applied in the order of the log.
    pub fn apply_logged_row(
        &self,
        collection: &str,
        manager: &SegmentManager,
        row: LoggedRow,
    ) -> Result<EntityId, StoreError> {
        let LoggedRow {
            entity,
            metadata,
            saved,
            revision,
        } = row;
        let entity_id = entity.id;
        self.register_entity_id(entity_id);
        if let EntityKind::TableRow { row_id, .. } = &entity.kind {
            manager.register_row_id(*row_id);
        }

        self.context_index.remove_entity(entity_id);
        self.unindex_cross_refs(entity_id)?;
        self.remove_from_graph_label_index(collection, entity_id);

        // Index while `entity` is still owned locally so we move it directly into
        // `manager` without a redundant `UnifiedEntity::clone()`.
        self.context_index.index_entity(collection, &entity);
        if let EntityKind::GraphNode(node) = &entity.kind {
            self.update_graph_label_index(collection, &node.label, entity_id);
        }
        self.index_cross_refs(&entity, collection)?;

        manager.restore_logged_row(entity, metadata, saved, revision)?;
        Ok(entity_id)
    }

    /// Whether changes of one collection leave the state of the others alone.
    /// Otherwise the order of the log counts between collections too.
    pub fn collections_are_independent(&self) -> bool {
        !self.context_index.is_used()
            && self.cross_refs.read().is_empty()
            && self.reverse_refs.read().is_empty()
    }
}

impl ResidentStore {
    pub fn drop_collection_in_memory(
        &self,
        name: &str,
        retire_index: impl FnOnce(),
    ) -> Result<(), StoreError> {
        let name = super::system_collection_names::canonical_or_self(name);
        let manager = {
            let mut collections = self.collections.write();
            match collections.remove(name) {
                Some(manager) => manager,
                None => return Ok(()),
            }
        };

        let entities = manager.query_all(|_| true);
        let entity_ids: Vec<EntityId> = entities.iter().map(|entity| entity.id).collect();
        for entity_id in &entity_ids {
            self.context_index.remove_entity(*entity_id);
            let _ = self.unindex_cross_refs(*entity_id);
        }
        retire_index();
        self.entity_cache.retain(|entity_id, (collection, _)| {
            collection != name && !entity_ids.iter().any(|id| id.raw() == entity_id)
        });
        self.graph_label_index.write().remove(name);
        self.mark_paged_registry_dirty();
        Ok(())
    }

    pub fn apply_replayed_delete(
        &self,
        collection: &str,
        id: EntityId,
        update_index: impl FnOnce(),
    ) -> Result<(), StoreError> {
        self.entity_cache.remove(id.raw());
        if let Some(manager) = self.get_collection(collection) {
            let deleted = manager.delete(id)?;
            if !deleted {
                return Ok(());
            }
        } else {
            return Ok(());
        }

        update_index();

        let _ = self.unindex_cross_refs(id);
        self.remove_from_graph_label_index(collection, id);
        self.context_index.remove_entity(id);
        Ok(())
    }

    pub fn apply_replayed_bulk_stamp_xmax(
        &self,
        collection: &str,
        stamp: u64,
        branch_epoch: Option<u64>,
        entity_ids: &[u64],
    ) -> Result<Vec<EntityId>, StoreError> {
        if entity_ids.is_empty() {
            return Ok(Vec::new());
        }
        let Some(manager) = self.get_collection(collection) else {
            return Ok(Vec::new());
        };
        let ids: Vec<EntityId> = entity_ids.iter().copied().map(EntityId::new).collect();
        self.entity_cache.remove_many(entity_ids.iter().copied());
        let missed = manager.set_xmax_batch_growing_in_place(&ids, stamp, branch_epoch);
        let mut stamped_ids: Vec<EntityId> = if missed.is_empty() {
            ids
        } else {
            let missed_set: std::collections::HashSet<EntityId> = missed.iter().copied().collect();
            let mut out: Vec<EntityId> = ids
                .into_iter()
                .filter(|id| !missed_set.contains(id))
                .collect();
            for id in missed {
                if let Some(mut entity) = manager.try_get(id, usize::MAX)? {
                    if let Some(epoch) = branch_epoch {
                        entity.set_branch_xmax(epoch, stamp);
                    } else {
                        entity.set_xmax(stamp);
                    }
                    manager.update(entity)?;
                    out.push(id);
                }
            }
            out
        };
        stamped_ids.shrink_to_fit();
        Ok(stamped_ids)
    }

    pub fn apply_replayed_bulk_delete(
        &self,
        collection: &str,
        entity_ids: &[u64],
    ) -> Result<Vec<EntityId>, StoreError> {
        if entity_ids.is_empty() {
            return Ok(Vec::new());
        }
        self.entity_cache.remove_many(entity_ids.iter().copied());
        let Some(manager) = self.get_collection(collection) else {
            return Ok(Vec::new());
        };
        let ids: Vec<EntityId> = entity_ids.iter().copied().map(EntityId::new).collect();
        let deleted_ids = manager.delete_batch(&ids)?;
        if deleted_ids.is_empty() {
            return Ok(deleted_ids);
        }
        let _ = self.unindex_cross_refs_batch(&deleted_ids);
        self.remove_from_graph_label_index_batch(collection, &deleted_ids);
        for &id in &deleted_ids {
            self.context_index.remove_entity(id);
        }
        manager.free_replayed_deletes();
        Ok(deleted_ids)
    }

    pub fn swap_collection_state(
        &self,
        name: &str,
        new_manager: Arc<SegmentManager>,
        prepared: &[UnifiedEntity],
    ) {
        {
            let mut collections = self.collections.write();
            collections.insert(name.to_string(), new_manager);
        }

        self.entity_cache
            .retain(|_, (collection, _)| collection != name);
        self.remove_from_graph_label_index_batch(
            name,
            &prepared.iter().map(|e| e.id).collect::<Vec<_>>(),
        );
    }

    pub fn prepare_replayed_refresh_collection(
        &self,
        collection: &str,
        records: &[Vec<u8>],
        format_version: u32,
        manager_config: &ManagerConfig,
    ) -> Result<(Arc<SegmentManager>, Vec<UnifiedEntity>), StoreError> {
        let previous = self.get_collection(collection);
        let new_manager = Arc::new(
            SegmentManager::with_config(collection, manager_config.clone())
                .with_locks_of(previous.as_deref()),
        );

        let mut prepared: Vec<UnifiedEntity> = Vec::with_capacity(records.len());
        for record in records {
            let (entity, _metadata) =
                super::metadata_codec::deserialize_entity_record(record, format_version)
                    .map_err(StoreError::Serialization)?;
            self.register_entity_id(entity.id);
            if let EntityKind::TableRow { row_id, .. } = &entity.kind {
                new_manager.register_row_id(*row_id);
            }
            prepared.push(entity);
        }

        if !prepared.is_empty() {
            new_manager.bulk_insert(prepared.clone()).map_err(|e| {
                StoreError::Io(std::io::Error::other(format!(
                    "replay refresh_collection: bulk_insert failed: {e}"
                )))
            })?;
        }

        Ok((new_manager, prepared))
    }
}

impl Default for ResidentStore {
    fn default() -> Self {
        Self::new()
    }
}

impl ResidentStore {
    /// Replay without a paged index. Hosts retain their existing private-recovery
    /// publication fence and rebuild or update durable indexes separately.
    pub fn apply_replayed_action(
        &self,
        action: &super::store_wal::StoreWalAction,
        format_version: u32,
        manager_config: &ManagerConfig,
    ) -> Result<(), StoreError> {
        super::store_wal::apply_replayed_action(
            &ResidentReplayTarget {
                store: self,
                format_version,
                manager_config,
            },
            action,
        )
    }
}

struct ResidentReplayTarget<'a> {
    store: &'a ResidentStore,
    format_version: u32,
    manager_config: &'a ManagerConfig,
}

impl super::store_wal::StoreReplayTarget for ResidentReplayTarget<'_> {
    fn set_aux_metadata(&self, bytes: &[u8]) -> Result<(), StoreError> {
        let bytes = crate::catalog::codec::canonicalize_collection_contract_blob(bytes)
            .map_err(|err| StoreError::Serialization(err.to_string()))?;
        self.store.set_aux_metadata(bytes);
        Ok(())
    }
    fn has_collection(&self, name: &str) -> bool {
        self.store.get_collection(name).is_some()
    }
    fn create_collection(&self, name: &str) -> Result<(), StoreError> {
        self.store
            .create_collection_in_memory(name, self.manager_config)
    }
    fn drop_collection(&self, name: &str) -> Result<(), StoreError> {
        self.store.drop_collection_in_memory(name, || {})
    }
    fn upsert(&self, collection: &str, record: &[u8]) -> Result<(), StoreError> {
        self.store.apply_replayed_upsert(
            collection,
            record,
            self.format_version,
            self.manager_config,
        )?;
        Ok(())
    }
    fn delete(&self, collection: &str, id: EntityId) -> Result<(), StoreError> {
        self.store.apply_replayed_delete(collection, id, || {})
    }
    fn bulk_stamp_xmax(
        &self,
        collection: &str,
        stamp: u64,
        branch_epoch: Option<u64>,
        entity_ids: &[u64],
    ) -> Result<(), StoreError> {
        let _ = self.store.apply_replayed_bulk_stamp_xmax(
            collection,
            stamp,
            branch_epoch,
            entity_ids,
        )?;
        Ok(())
    }
    fn bulk_delete(&self, collection: &str, entity_ids: &[u64]) -> Result<(), StoreError> {
        let _ = self
            .store
            .apply_replayed_bulk_delete(collection, entity_ids)?;
        Ok(())
    }
    fn refresh(&self, collection: &str, records: &[Vec<u8>]) -> Result<(), StoreError> {
        let (manager, prepared) = self.store.prepare_replayed_refresh_collection(
            collection,
            records,
            self.format_version,
            self.manager_config,
        )?;
        self.store
            .swap_collection_state(collection, manager, &prepared);
        Ok(())
    }
}

impl ResidentStore {
    pub fn get_or_create_collection(
        &self,
        name: impl Into<String>,
        manager_config: &ManagerConfig,
    ) -> Arc<SegmentManager> {
        let name = super::system_collection_names::canonical_owned(name.into());
        // Fast path: shared read lock — zero contention for existing collections
        {
            let collections = self.collections.read();
            if let Some(manager) = collections.get(&name) {
                return Arc::clone(manager);
            }
        }
        // Slow path: exclusive write lock — only when collection is missing
        let mut collections = self.collections.write();
        // Double-check after acquiring write lock (another thread may have created it)
        if let Some(manager) = collections.get(&name) {
            return Arc::clone(manager);
        }
        let manager = Arc::new(SegmentManager::with_config(&name, manager_config.clone()));
        collections.insert(name, Arc::clone(&manager));
        self.mark_paged_registry_dirty();
        manager
    }

    #[allow(clippy::too_many_arguments)]
    pub fn add_cross_ref_in_memory(
        &self,
        source_collection: &str,
        source_id: EntityId,
        target_collection: &str,
        target_id: EntityId,
        ref_type: RefType,
        weight: f32,
        max_cross_refs: usize,
        persist_entity: impl FnOnce(&UnifiedEntity) -> Result<(), StoreError>,
    ) -> Result<bool, StoreError> {
        // Check source exists
        let source_manager = self
            .get_collection(source_collection)
            .ok_or_else(|| StoreError::CollectionNotFound(source_collection.to_string()))?;

        if source_manager.get(source_id).is_none() {
            return Err(StoreError::EntityNotFound(source_id));
        }

        // Check target exists
        let target_manager = self
            .get_collection(target_collection)
            .ok_or_else(|| StoreError::CollectionNotFound(target_collection.to_string()))?;

        if target_manager.get(target_id).is_none() {
            return Err(StoreError::EntityNotFound(target_id));
        }

        // Check limits
        let current_refs = self
            .cross_refs
            .read()
            .get(&source_id)
            .map_or(0, |v| v.len());

        if current_refs >= max_cross_refs {
            return Err(StoreError::TooManyRefs(source_id));
        }

        let mut registry_dirty = false;
        {
            let mut forward = self.cross_refs.write();
            let refs = forward.entry(source_id).or_default();
            let inserted = !refs.iter().any(|(id, kind, coll)| {
                *id == target_id && *kind == ref_type && coll == target_collection
            });
            if inserted {
                refs.push((target_id, ref_type, target_collection.to_string()));
                registry_dirty = true;
            }
        }

        {
            let mut reverse = self.reverse_refs.write();
            let refs = reverse.entry(target_id).or_default();
            let inserted = !refs.iter().any(|(id, kind, coll)| {
                *id == source_id && *kind == ref_type && coll == source_collection
            });
            if inserted {
                refs.push((source_id, ref_type, source_collection.to_string()));
                registry_dirty = true;
            }
        }

        if let Some(mut entity) = source_manager.get(source_id) {
            if !entity.cross_refs().iter().any(|xref| {
                xref.target == target_id
                    && xref.ref_type == ref_type
                    && xref.target_collection == target_collection
            }) {
                let cross_ref = CrossRef::with_weight(
                    source_id,
                    target_id,
                    target_collection,
                    ref_type,
                    weight,
                );
                entity.add_cross_ref(cross_ref);
                let _ = source_manager.update(entity.clone());
                registry_dirty = true;
                persist_entity(&entity)?;
            }
        }

        if registry_dirty {
            self.mark_paged_registry_dirty();
        }

        Ok(registry_dirty)
    }
}

#[cfg(test)]
mod entity_id_prefix_tests {
    use super::*;

    #[test]
    fn pre_prefix_recovery_never_rewinds_lower_tagged_node_sequence() {
        // Reproduces B-19: during boot/WAL replay before `set_cluster_entity_id_prefix(1)`
        // is attached, a mirrored entity from node-3 (`3 << 48 | 100`) has a larger raw
        // u64 than node-1's own entity (`1 << 48 | 11_520`). Previously `register_entity_id`
        // overwrote `next_entity_id` with `3 << 48 | 101`, causing node-1 to rewind to 101
        // and collide with `Segment(AlreadyExists)` after `set_cluster_entity_id_prefix(1)`.
        let store = ResidentStore::new();
        let node1_high = EntityId::new((1u64 << 48) | 11_520);
        let node3_low = EntityId::new((3u64 << 48) | 100);
        store.register_entity_id(node1_high);
        store.register_entity_id(node3_low);
        store.set_cluster_entity_id_prefix(1);

        let allocated = store.next_entity_id();
        assert_eq!(allocated, EntityId::new((1u64 << 48) | 11_521));

        // Remote-tagged entities registered after prefix attachment never move local seq.
        store.register_entity_id(EntityId::new((3u64 << 48) | 99_999));
        let next = store.next_entity_id();
        assert_eq!(next, EntityId::new((1u64 << 48) | 11_522));
    }

    #[test]
    fn set_cluster_entity_id_prefix_strips_stale_high_tag_bits() {
        let store = ResidentStore::new();
        store
            .next_entity_id
            .store((3u64 << 48) | 42_000, Ordering::SeqCst);
        store.set_cluster_entity_id_prefix(1);
        assert_eq!(store.next_entity_id(), EntityId::new((1u64 << 48) | 42_000));
    }

    #[test]
    fn standalone_large_64bit_entity_ids_are_preserved() {
        let store = ResidentStore::new();
        let high_water = 1_u64 << 60;
        store.register_entity_id(EntityId::new(high_water));
        assert_eq!(store.next_entity_id(), EntityId::new(high_water + 1));
    }

    #[test]
    fn bulk_register_entity_ids_preserves_local_seq_over_higher_remote_tag() {
        let store = ResidentStore::new();
        store.register_entity_ids(&[
            EntityId::new((1u64 << 48) | 11_520),
            EntityId::new((3u64 << 48) | 100),
        ]);
        store.set_cluster_entity_id_prefix(1);
        assert_eq!(store.next_entity_id(), EntityId::new((1u64 << 48) | 11_521));
    }
}
