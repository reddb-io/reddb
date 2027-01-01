#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

use super::context_index::ContextIndex;
use super::entity::{CrossRef, EntityId, EntityKind, RefType, UnifiedEntity};
use super::entity_cache::EntityCache;
use super::error::StoreError;
use super::manager::{ManagerConfig, SegmentManager};
use super::metadata::MetadataFilter;
use parking_lot::RwLock;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

#[derive(Default)]
pub struct GraphLabels {
    pub ids: HashMap<String, Vec<EntityId>>,
    pub complete: bool,
}

#[doc(hidden)]
pub struct ResidentStore {
    #[doc(hidden)]
    pub paged_registry_dirty: AtomicBool,
    pub foreign_keys_required: AtomicBool,
    #[doc(hidden)]
    pub unindex_cross_refs_fast_path: AtomicU64,
    #[doc(hidden)]
    pub next_entity_id: AtomicU64,
    #[doc(hidden)]
    pub entity_id_node_prefix: AtomicU64,
    #[doc(hidden)]
    pub cluster_seq_high_water: AtomicU64,
    #[doc(hidden)]
    pub collections: RwLock<HashMap<String, Arc<SegmentManager>>>,
    #[doc(hidden)]
    pub cross_refs: RwLock<HashMap<EntityId, Vec<(EntityId, RefType, String)>>>,
    #[doc(hidden)]
    pub reverse_refs: RwLock<HashMap<EntityId, Vec<(EntityId, RefType, String)>>>,
    #[doc(hidden)]
    pub context_index: ContextIndex,
    #[doc(hidden)]
    pub entity_cache: EntityCache,
    #[doc(hidden)]
    pub graph_label_index: RwLock<HashMap<String, GraphLabels>>,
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
    pub const CLUSTER_SEQ_MASK: u64 = 0x0000_FFFF_FFFF_FFFF;
    #[inline]
    pub fn cluster_entity_id_prefix(&self) -> u64 {
        self.entity_id_node_prefix.load(Ordering::Acquire)
    }
    pub fn observe_cluster_entity_seq(&self, seq_next: u64) {
        let masked = (seq_next & Self::CLUSTER_SEQ_MASK).max(1);
        self.cluster_seq_high_water
            .fetch_max(masked, Ordering::SeqCst);
        if self.entity_id_node_prefix.load(Ordering::Acquire) != 0 {
            self.next_entity_id.fetch_max(masked, Ordering::SeqCst);
        }
    }
    pub fn set_cluster_entity_id_prefix(&self, node_tag: u16) {
        self.entity_id_node_prefix
            .store(u64::from(node_tag), Ordering::Release);
        if node_tag != 0 {
            let seq_hw = self.cluster_seq_high_water.load(Ordering::SeqCst);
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
    pub fn graph_labels_complete(&self, collection: &str) -> bool {
        self.graph_label_index
            .read()
            .get(collection)
            .is_some_and(|labels| labels.complete)
    }
    pub fn complete_graph_labels(&self, collection: &str, stored: HashMap<String, Vec<EntityId>>) {
        let mut idx = self.graph_label_index.write();
        let labels = idx.entry(collection.to_string()).or_default();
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
        if let Some(cached) = self.entity_cache.get(id.raw()) {
            return Some(cached);
        }
        let collections = self.collections.read();
        for (name, manager) in collections.iter() {
            if let Some(entity) = manager.get(id) {
                let result = (name.clone(), entity);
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
    #[inline(always)]
    pub fn query_all<F>(&self, filter: F) -> Vec<(String, UnifiedEntity)>
    where
        F: Fn(&UnifiedEntity) -> bool + Clone + Send + Sync,
    {
        self.query_all_dyn(&filter)
    }
    fn query_all_dyn(
        &self,
        filter: &(dyn Fn(&UnifiedEntity) -> bool + Sync),
    ) -> Vec<(String, UnifiedEntity)> {
        let pairs: Vec<(String, Arc<SegmentManager>)> = {
            let collections = self.collections.read();
            collections
                .iter()
                .map(|(name, mgr)| (name.clone(), Arc::clone(mgr)))
                .collect()
        };
        let use_parallel = pairs.len() > 1 && crate::execution::should_parallelize();
        if !use_parallel {
            return pairs
                .into_iter()
                .flat_map(|(name, mgr)| {
                    mgr.query_all_dyn(filter)
                        .into_iter()
                        .map(move |e| (name.clone(), e))
                })
                .collect();
        }
        let collection_results: Vec<Vec<(String, UnifiedEntity)>> = std::thread::scope(|s| {
            pairs
                .iter()
                .map(|(name, manager)| {
                    let name = (*name).clone();
                    s.spawn(move || {
                        manager
                            .query_all_dyn(filter)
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
    #[inline(always)]
    pub fn scan<F>(
        &self,
        snapshot: Option<&crate::transaction::read::SnapshotContext>,
        filter: F,
    ) -> Vec<(String, UnifiedEntity)>
    where
        F: Fn(&UnifiedEntity) -> bool + Clone + Send + Sync,
    {
        self.scan_dyn(snapshot, &filter)
    }
    fn scan_dyn(
        &self,
        snapshot: Option<&crate::transaction::read::SnapshotContext>,
        filter: &(dyn Fn(&UnifiedEntity) -> bool + Sync),
    ) -> Vec<(String, UnifiedEntity)> {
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
                        .scan_dyn(snapshot, filter)
                        .into_iter()
                        .map(move |entity| (name.clone(), entity))
                })
                .collect();
        }
        let collection_results: Vec<Vec<(String, UnifiedEntity)>> = std::thread::scope(|scope| {
            pairs
                .iter()
                .map(|(name, manager)| {
                    let name = name.clone();
                    scope.spawn(move || {
                        manager
                            .scan_dyn(snapshot, filter)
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
        self.cross_refs.write().remove(&id);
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

impl ResidentStore {
    pub fn apply_replayed_upsert(
        &self,
        collection: &str,
        record: &[u8],
        format_version: u32,
        manager_config: &ManagerConfig,
    ) -> Result<EntityId, StoreError> {
        self.create_collection_in_memory(collection, manager_config)?;
        let (entity, metadata) =
            super::metadata_codec::deserialize_entity_record(record, format_version)
                .map_err(StoreError::Serialization)?;
        self.apply_prepared_upsert_entity(collection, entity, metadata, manager_config)
    }
    pub fn apply_prepared_upsert_entity(
        &self,
        collection: &str,
        mut entity: UnifiedEntity,
        metadata: Option<crate::storage::metadata::Metadata>,
        manager_config: &ManagerConfig,
    ) -> Result<EntityId, StoreError> {
        self.create_collection_in_memory(collection, manager_config)?;
        let manager = self
            .get_collection(collection)
            .ok_or_else(|| StoreError::CollectionNotFound(collection.to_string()))?;
        let entity_id = entity.id;
        self.register_entity_id(entity_id);
        if let EntityKind::TableRow { row_id, .. } = &entity.kind {
            manager.register_row_id(*row_id);
        }
        let existing = manager.try_get(entity_id, usize::MAX)?.is_some();
        self.context_index.remove_entity(entity_id);
        let _ = self.unindex_cross_refs(entity_id);
        self.remove_from_graph_label_index(collection, entity_id);
        self.context_index.index_entity(collection, &entity);
        if let EntityKind::GraphNode(node) = &entity.kind {
            self.update_graph_label_index(collection, &node.label, entity_id);
        }
        self.index_cross_refs(&entity, collection)?;
        if existing {
            manager.restore_snapshot_row_layout(&mut entity);
            manager
                .update_with_metadata(entity, metadata.as_ref())
                .map_err(StoreError::from)?;
        } else {
            manager.restore_snapshot_entity(entity)?;
            if let Some(metadata) = metadata {
                manager.set_metadata(entity_id, metadata)?;
            }
        }
        Ok(entity_id)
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
        {
            let collections = self.collections.read();
            if let Some(manager) = collections.get(&name) {
                return Arc::clone(manager);
            }
        }
        let mut collections = self.collections.write();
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
        let source_manager = self
            .get_collection(source_collection)
            .ok_or_else(|| StoreError::CollectionNotFound(source_collection.to_string()))?;
        if source_manager.get(source_id).is_none() {
            return Err(StoreError::EntityNotFound(source_id));
        }
        let target_manager = self
            .get_collection(target_collection)
            .ok_or_else(|| StoreError::CollectionNotFound(target_collection.to_string()))?;
        if target_manager.get(target_id).is_none() {
            return Err(StoreError::EntityNotFound(target_id));
        }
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
        let store = ResidentStore::new();
        let node1_high = EntityId::new((1u64 << 48) | 11_520);
        let node3_low = EntityId::new((3u64 << 48) | 100);
        store.register_entity_id(node1_high);
        store.register_entity_id(node3_low);
        store.set_cluster_entity_id_prefix(1);
        let allocated = store.next_entity_id();
        assert_eq!(allocated, EntityId::new((1u64 << 48) | 11_521));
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
