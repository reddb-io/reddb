use super::*;

thread_local! {
    static DEFER_PAGED_REGISTRY_FLUSH: std::cell::Cell<(u32, bool)> =
        const { std::cell::Cell::new((0, false)) };
    static SUPPRESS_WRITE_HLC_STAMPING: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
    #[cfg(test)]
    static PROGRESS_READ_WAIT: std::cell::Cell<Option<std::sync::mpsc::Sender<()>>> =
        const { std::cell::Cell::new(None) };
}

#[cfg(test)]
thread_local! {
    pub(crate) static ROW_VERSION_WALKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

const DELETE_AND_FREE_ROWS: usize = if cfg!(test) { 100 } else { 50_000 };

fn cmp_serialized_key(a: &(Vec<u8>, Vec<u8>), b: &(Vec<u8>, Vec<u8>)) -> std::cmp::Ordering {
    a.0.cmp(&b.0)
}

impl UnifiedStore {
    pub(crate) fn canonical_collection(name: &str) -> &str {
        reddb_engine::storage::system_collection_names::canonical_or_self(name)
    }
    pub(crate) fn set_replicated_entity_limit(&self, bytes: usize) {
        self.replicated_entity_limit
            .store(bytes, std::sync::atomic::Ordering::Release);
    }
    pub(crate) fn ensure_entity_replicable(
        &self,
        entity: &UnifiedEntity,
    ) -> Result<(), StoreError> {
        let limit_bytes = self
            .replicated_entity_limit
            .load(std::sync::atomic::Ordering::Acquire);
        if limit_bytes == 0
            || crate::storage::unified::memory_size::entity_bytes(entity) <= limit_bytes / 2
        {
            return Ok(());
        }
        if matches!(&entity.kind, EntityKind::TableRow { table, .. } if table.starts_with("red.")) {
            return Ok(());
        }
        let entity_bytes = Self::serialize_entity(entity, self.format_version()).len();
        if entity_bytes > limit_bytes {
            return Err(StoreError::TooLargeToReplicate {
                entity_bytes,
                limit_bytes,
            });
        }
        Ok(())
    }
    pub(crate) fn ensure_entity_format_supported(
        &self,
        entity: &UnifiedEntity,
    ) -> Result<(), StoreError> {
        self.ensure_entity_replicable(entity)?;
        if self.pager.is_none() && self.config.embedded_wal_path.is_none() {
            return Ok(());
        }
        let required = reddb_engine::storage::entity_codec::required_format_version(entity);
        let current = self.format_version();
        if current < required {
            return Err(StoreError::Io(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                format!(
                    "entity requires store format version {required}, but database uses legacy \
                     format version {current}; migrate the database before persisting time-series \
                     extra fields"
                ),
            )));
        }
        Ok(())
    }
    pub(crate) fn insert_vault_version(
        &self,
        collection: &str,
        entity: UnifiedEntity,
        metadata: Metadata,
    ) -> Result<(), StoreError> {
        assert!(matches!(entity.data, EntityData::Row(_)));
        super::secret_guard::ensure_protected(collection, &entity)?;
        let manager = self
            .get_collection(collection)
            .ok_or_else(|| StoreError::CollectionNotFound(collection.into()))?;
        self.pending_vault_versions.write().insert(entity.id);
        let id = manager.insert(entity)?;
        self.register_entity_id(id);
        if !metadata.fields.is_empty() {
            manager.set_metadata(id, metadata)?;
        }
        let entity = manager
            .get(id)
            .expect("inserted vault version remains in memory");
        self.persist_entities_to_pager_wal_only(collection, &[entity])
    }
    pub(crate) fn persist_entities_to_pager(
        &self,
        collection: &str,
        entities: &[UnifiedEntity],
    ) -> Result<(), StoreError> {
        self.persist_entities_impl(collection, entities, false)
    }
    pub(crate) fn persist_entity_refs_to_pager(
        &self,
        collection: &str,
        entities: &[&UnifiedEntity],
    ) -> Result<(), StoreError> {
        self.persist_entity_refs_impl(collection, entities, false)
    }
    pub(crate) fn persist_entity_refs_to_pager_wal_only(
        &self,
        collection: &str,
        entities: &[&UnifiedEntity],
    ) -> Result<(), StoreError> {
        self.persist_entity_refs_impl(collection, entities, true)
    }
    fn persist_entity_refs_impl(
        &self,
        collection: &str,
        entities: &[&UnifiedEntity],
        skip_btree: bool,
    ) -> Result<(), StoreError> {
        let collection = Self::canonical_collection(collection);
        let skip_btree = skip_btree || self.immutable_paged_base()?;
        if entities.is_empty() {
            return Ok(());
        }
        if self.is_read_only() || (self.pager.is_none() && self.config.embedded_wal_path.is_none())
        {
            return Ok(());
        }
        for entity in entities {
            self.ensure_entity_format_supported(entity)?;
        }
        let required_capabilities = entities.iter().fold(0, |required, entity| {
            required | reddb_engine::storage::entity_codec::required_file_capabilities(entity)
        });
        self.fence_required_capabilities(required_capabilities)?;
        let fv = self.format_version();
        let manager = self
            .get_collection(collection)
            .ok_or_else(|| StoreError::CollectionNotFound(collection.to_string()))?;
        let mut serialized: Vec<(Vec<u8>, Vec<u8>)> = entities
            .iter()
            .map(|entity| {
                let metadata = manager.get_metadata(entity.id);
                (
                    entity.id.raw().to_be_bytes().to_vec(),
                    Self::serialize_entity_record(entity, metadata.as_ref(), fv),
                )
            })
            .collect();
        serialized.sort_by(cmp_serialized_key);
        if !skip_btree
            && !Self::deferred_store_wal_capture_active()
            && !self.immutable_paged_base()?
        {
            let Some(pager) = &self.pager else {
                let records: Vec<Vec<u8>> =
                    serialized.into_iter().map(|(_id, record)| record).collect();
                self.finish_paged_write([StoreWalAction::BulkUpsertEntityRecords {
                    collection: collection.to_string(),
                    records,
                }])?;
                return Ok(());
            };
            let mut btree_indices = self.btree_indices.write();
            let btree = btree_indices
                .entry(collection.to_string())
                .or_insert_with(|| Arc::new(BTree::new(Arc::clone(pager))));
            let root_before = btree.root_page_id();
            btree.upsert_batch_sorted(&serialized).map_err(|e| {
                StoreError::Io(std::io::Error::other(format!("B-tree upsert error: {}", e)))
            })?;
            let root_after = btree.root_page_id();
            drop(btree_indices);
            if root_before != root_after {
                self.mark_paged_registry_dirty();
            }
        }
        let records: Vec<Vec<u8>> = serialized.into_iter().map(|(_id, record)| record).collect();
        self.finish_paged_write_for_projection(
            [StoreWalAction::BulkUpsertEntityRecords {
                collection: collection.to_string(),
                records,
            }],
            skip_btree,
        )?;
        Ok(())
    }
    pub(crate) fn persist_entities_to_pager_wal_only(
        &self,
        collection: &str,
        entities: &[UnifiedEntity],
    ) -> Result<(), StoreError> {
        self.persist_entities_impl(collection, entities, true)
    }
    fn persist_entities_impl(
        &self,
        collection: &str,
        entities: &[UnifiedEntity],
        skip_btree: bool,
    ) -> Result<(), StoreError> {
        let collection = Self::canonical_collection(collection);
        let skip_btree = skip_btree || self.immutable_paged_base()?;
        if entities.is_empty() {
            return Ok(());
        }
        if self.is_read_only() || (self.pager.is_none() && self.config.embedded_wal_path.is_none())
        {
            return Ok(());
        }
        for entity in entities {
            self.ensure_entity_format_supported(entity)?;
        }
        let required_capabilities = entities.iter().fold(0, |required, entity| {
            required | reddb_engine::storage::entity_codec::required_file_capabilities(entity)
        });
        self.fence_required_capabilities(required_capabilities)?;
        let fv = self.format_version();
        let manager = self
            .get_collection(collection)
            .ok_or_else(|| StoreError::CollectionNotFound(collection.to_string()))?;
        let needs_btree = !skip_btree
            && !Self::deferred_store_wal_capture_active()
            && self.pager.is_some()
            && !self.immutable_paged_base()?;
        if !needs_btree {
            let serialize_one = |entity: &UnifiedEntity| {
                let metadata = manager.get_metadata(entity.id);
                Self::serialize_entity_record(entity, metadata.as_ref(), fv)
            };
            let records: Vec<Vec<u8>> = if entities.len() >= 8_192 {
                use rayon::prelude::*;
                entities.par_iter().map(serialize_one).collect()
            } else {
                entities.iter().map(serialize_one).collect()
            };
            self.finish_paged_write_for_projection(
                [StoreWalAction::BulkUpsertEntityRecords {
                    collection: collection.to_string(),
                    records,
                }],
                skip_btree,
            )?;
            return Ok(());
        }
        let mut serialized: Vec<(Vec<u8>, Vec<u8>)> = entities
            .iter()
            .map(|entity| {
                let metadata = manager.get_metadata(entity.id);
                (
                    entity.id.raw().to_be_bytes().to_vec(),
                    Self::serialize_entity_record(entity, metadata.as_ref(), fv),
                )
            })
            .collect();
        serialized.sort_by(cmp_serialized_key);
        if let Some(pager) = &self.pager {
            let mut btree_indices = self.btree_indices.write();
            let btree = btree_indices
                .entry(collection.to_string())
                .or_insert_with(|| Arc::new(BTree::new(Arc::clone(pager))));
            let root_before = btree.root_page_id();
            btree.upsert_batch_sorted(&serialized).map_err(|e| {
                StoreError::Io(std::io::Error::other(format!("B-tree upsert error: {}", e)))
            })?;
            let root_after = btree.root_page_id();
            drop(btree_indices);
            if root_before != root_after {
                self.mark_paged_registry_dirty();
            }
        }
        let records: Vec<Vec<u8>> = serialized.into_iter().map(|(_id, record)| record).collect();
        self.finish_paged_write_for_projection(
            [StoreWalAction::BulkUpsertEntityRecords {
                collection: collection.to_string(),
                records,
            }],
            skip_btree,
        )?;
        Ok(())
    }
    pub(crate) fn persist_bulk_stamp_xmax(
        &self,
        collection: &str,
        stamp: u64,
        branch_epoch: Option<u64>,
        entity_ids: &[EntityId],
    ) -> Result<(), StoreError> {
        let collection = Self::canonical_collection(collection);
        if entity_ids.is_empty() {
            return Ok(());
        }
        if self.is_read_only() || (self.pager.is_none() && self.config.embedded_wal_path.is_none())
        {
            return Ok(());
        }
        let ids: Vec<u64> = entity_ids.iter().map(|id| id.raw()).collect();
        self.finish_paged_write_for_projection(
            [StoreWalAction::BulkStampXmax {
                collection: collection.to_string(),
                stamp,
                branch_epoch,
                entity_ids: ids,
            }],
            false,
        )
    }
    pub(crate) fn update_graph_label_index(
        &self,
        collection: &str,
        label: &str,
        entity_id: EntityId,
    ) {
        self.resident
            .update_graph_label_index(collection, label, entity_id)
    }
    pub(crate) fn remove_from_graph_label_index(&self, collection: &str, entity_id: EntityId) {
        self.resident
            .remove_from_graph_label_index(collection, entity_id)
    }
    pub(crate) fn remove_from_graph_label_index_batch(
        &self,
        collection: &str,
        entity_ids: &[EntityId],
    ) {
        self.resident
            .remove_from_graph_label_index_batch(collection, entity_ids)
    }
    pub(crate) fn graph_labels_complete(&self, collection: &str) -> bool {
        self.resident.graph_labels_complete(collection)
    }
    pub(crate) fn complete_graph_labels(
        &self,
        collection: &str,
        stored: HashMap<String, Vec<EntityId>>,
    ) {
        self.resident.complete_graph_labels(collection, stored)
    }
    pub fn lookup_graph_nodes_by_label(&self, label: &str) -> Vec<EntityId> {
        self.resident.lookup_graph_nodes_by_label(label)
    }
    pub fn lookup_graph_nodes_by_label_in(&self, collection: &str, label: &str) -> Vec<EntityId> {
        self.resident
            .lookup_graph_nodes_by_label_in(collection, label)
    }
    pub fn create_collection(&self, name: impl Into<String>) -> Result<(), StoreError> {
        let name = reddb_engine::storage::system_collection_names::canonical_owned(name.into());
        let _publication = self.vault_publication_lock.lock();
        let mut collections = self.resident.collections.write();
        if collections.contains_key(&name) {
            return Err(StoreError::CollectionExists(name));
        }
        let manager = SegmentManager::with_config(&name, self.config.manager_config.clone());
        collections.insert(name.clone(), Arc::new(manager));
        drop(collections);
        self.mark_paged_registry_dirty();
        self.finish_paged_write([StoreWalAction::CreateCollection { name }])?;
        Ok(())
    }
    pub fn get_or_create_collection(&self, name: impl Into<String>) -> Arc<SegmentManager> {
        self.resident.get_or_create_collection(
            reddb_engine::storage::system_collection_names::canonical_owned(name.into()),
            &self.config.manager_config,
        )
    }
    pub fn get_collection(&self, name: &str) -> Option<Arc<SegmentManager>> {
        self.resident
            .get_collection(Self::canonical_collection(name))
    }
    pub fn context_index(&self) -> &ContextIndex {
        self.resident.context_index()
    }
    pub fn take_replayed_turbo_inserts(&self, collection: &str) -> Option<Vec<(u64, Vec<f32>)>> {
        let mut map = self.replayed_turbo_inserts.lock();
        map.remove(Self::canonical_collection(collection))
    }
    pub(super) fn forget_sketch_changes_before(
        &self,
        action: &StoreWalAction,
    ) -> Result<(), StoreError> {
        let (collection, records) = match action {
            StoreWalAction::UpsertEntityRecord { collection, record } => {
                (collection, std::slice::from_ref(record))
            }
            StoreWalAction::BulkUpsertEntityRecords {
                collection,
                records,
            } => (collection, records.as_slice()),
            _ => return Ok(()),
        };
        if collection != crate::runtime::SKETCHES_STATE_COLLECTION {
            return Ok(());
        }
        let mut changes = self.replayed_probabilistic_deltas.lock();
        for record in records {
            if changes.is_empty() {
                break;
            }
            let (row, _) = Self::deserialize_entity_record(record, self.format_version())?;
            if let Some((kind, name)) = crate::runtime::sketch_of_state_row(&row) {
                changes.retain(|change| change.0 != kind || change.2 != name);
            }
        }
        Ok(())
    }
    pub(crate) fn take_replayed_probabilistic_deltas(&self) -> Vec<(u8, u8, String, Vec<Vec<u8>>)> {
        let mut deltas = self.replayed_probabilistic_deltas.lock();
        std::mem::take(&mut *deltas)
    }
    pub fn set_config_tree(&self, prefix: &str, json: &crate::serde_json::Value) -> usize {
        self.try_set_config_tree(prefix, json).unwrap_or_default()
    }
    pub fn try_set_config_tree(
        &self,
        prefix: &str,
        json: &crate::serde_json::Value,
    ) -> Result<usize, StoreError> {
        super::config_keys::validate_config_key(prefix)?;
        self.try_set_key_value_tree("red.config", prefix, json, None)
    }
    pub fn try_set_storage_metadata(
        &self,
        key: &str,
        value: &crate::serde_json::Value,
    ) -> Result<usize, StoreError> {
        self.try_set_key_value_tree("red.storage.metadata", key, value, None)
    }
    pub(crate) fn try_set_storage_metadata_value(
        &self,
        key: &str,
        value: reddb_types::Value,
    ) -> Result<usize, StoreError> {
        self.try_set_key_value_pairs(
            "red.storage.metadata",
            key,
            vec![(key.to_string(), value)],
            None,
        )
    }
    pub(crate) fn stage_storage_metadata_value(
        &self,
        key: &str,
        value: reddb_types::Value,
        rows: &mut RowPublication,
    ) -> Result<(), StoreError> {
        self.try_set_key_value_pairs(
            "red.storage.metadata",
            key,
            vec![(key.to_string(), value)],
            Some(rows),
        )?;
        Ok(())
    }
    pub(crate) fn publish_sql_identity_current(
        &self,
        key: &str,
        last: i64,
    ) -> Result<(), StoreError> {
        self.publish_storage_metadata_and_rows(
            key,
            &crate::serde_json::Value::String(last.to_string()),
            RowPublication::default(),
        )
    }
    pub(crate) fn publish_sql_identity_checked(
        &self,
        key: &str,
        event: &str,
    ) -> Result<(), StoreError> {
        self.publish_storage_metadata_and_rows(
            &format!("{key}.checked"),
            &crate::serde_json::Value::String(event.to_owned()),
            RowPublication::default(),
        )
    }
    pub(crate) fn publish_storage_metadata_and_rows(
        &self,
        key: &str,
        metadata: &crate::serde_json::Value,
        mut rows: RowPublication,
    ) -> Result<(), StoreError> {
        let _publication = self.vault_publication_lock.lock();
        self.try_set_key_value_tree("red.storage.metadata", key, metadata, Some(&mut rows))?;
        self.publish_control_rows(rows, DeferredStoreWalActions::default())
    }
    pub(crate) fn try_set_fork_metadata(
        &self,
        key: &str,
        value: &crate::serde_json::Value,
    ) -> Result<usize, StoreError> {
        self.try_set_key_value_tree("red.storage.forks", key, value, None)
    }
    pub(crate) fn try_get_fork_metadata(
        &self,
        key: &str,
    ) -> Result<Option<reddb_types::Value>, StoreError> {
        self.try_get_key_value("red.storage.forks", key)
    }
    pub(crate) fn stage_range_cursor(
        &self,
        collection: &str,
        range_id: u64,
        cursor: Option<RangeCursor>,
    ) -> Result<(), StoreError> {
        self.stage_range_cursor_inner(collection, range_id, cursor.map(|cursor| (cursor, None)))
    }
    pub(crate) fn stage_range_cursor_with_committed_lsn(
        &self,
        collection: &str,
        range_id: u64,
        cursor: Option<(RangeCursor, u64)>,
    ) -> Result<(), StoreError> {
        self.stage_range_cursor_inner(
            collection,
            range_id,
            cursor.map(|(cursor, committed_lsn)| (cursor, Some(committed_lsn))),
        )
    }
    pub(crate) fn stage_range_committed_lsn(
        &self,
        collection: &str,
        range_id: u64,
        committed_lsn: u64,
    ) -> Result<u64, StoreError> {
        let _publication = self.vault_publication_lock.lock();
        let Some((cursor, prev_committed_lsn)) =
            self.range_cursor_with_committed_lsn(collection, range_id)?
        else {
            return Ok(0);
        };
        let next_committed_lsn = prev_committed_lsn.max(committed_lsn).min(cursor.lsn);
        if next_committed_lsn == prev_committed_lsn {
            return Ok(next_committed_lsn);
        }
        self.stage_range_cursor_with_committed_lsn(
            collection,
            range_id,
            Some((cursor, next_committed_lsn)),
        )?;
        assert!(
            next_committed_lsn >= prev_committed_lsn && next_committed_lsn <= cursor.lsn,
            "invariant: range committed_lsn is monotonic and bounded by applied lsn"
        );
        Ok(next_committed_lsn)
    }
    fn stage_range_cursor_inner(
        &self,
        collection: &str,
        range_id: u64,
        cursor: Option<(RangeCursor, Option<u64>)>,
    ) -> Result<(), StoreError> {
        let key = RangeCursor::key(collection, range_id);
        if Self::deferred_store_wal_capture_active() {
            let cached_id = self.range_cursor_ids.read().get(&key).copied();
            if let Some(existing_id) = cached_id {
                let _publication = self.vault_publication_lock.lock();
                if let Some(manager) =
                    self.get_collection(super::range_cursor::RANGE_CURSOR_COLLECTION)
                {
                    if let Some(existing) = manager.get(existing_id) {
                        if let EntityData::Row(row) = &existing.data {
                            if matches!(
                                row.get_field("key"),
                                Some(reddb_types::Value::Text(k)) if k.as_ref() == key.as_str()
                            ) {
                                let existing_value = row.get_field("value");
                                let value = match cursor {
                                    None => reddb_types::Value::Blob(Vec::new()),
                                    Some((cursor, committed_override)) => {
                                        let committed_lsn = match committed_override {
                                            Some(explicit) => explicit.min(cursor.lsn),
                                            None => Self::decode_range_cursor_value(
                                                existing_value.cloned(),
                                            )
                                            .map_or(0, |(_, prev_committed)| prev_committed)
                                            .min(cursor.lsn),
                                        };
                                        reddb_types::Value::Blob(
                                            cursor.encode_binary_v2(committed_lsn),
                                        )
                                    }
                                };
                                if existing_value == Some(&value) {
                                    return Ok(());
                                }
                                let replacement = UnifiedEntity::new(
                                    existing_id,
                                    EntityKind::TableRow {
                                        table: Arc::from(
                                            super::range_cursor::RANGE_CURSOR_COLLECTION,
                                        ),
                                        row_id: 0,
                                    },
                                    EntityData::Row(RowData {
                                        named: Some(Box::new(
                                            [
                                                ("key".to_string(), reddb_types::Value::text(key)),
                                                ("value".to_string(), value),
                                            ]
                                            .into_iter()
                                            .collect(),
                                        )),
                                        ..Default::default()
                                    }),
                                );
                                self.resident.entity_cache.remove(existing_id.raw());
                                manager.update_with_metadata(replacement, None)?;
                                let canonical = manager
                                    .get(existing_id)
                                    .ok_or(StoreError::EntityNotFound(existing_id))?;
                                self.persist_entities_to_pager_wal_only(
                                    super::range_cursor::RANGE_CURSOR_COLLECTION,
                                    &[canonical],
                                )?;
                                return Ok(());
                            }
                        }
                    }
                }
                self.range_cursor_ids.write().remove(&key);
            }
        }
        let value = match cursor {
            None => reddb_types::Value::Blob(Vec::new()),
            Some((cursor, committed_override)) => {
                let committed_lsn = match committed_override {
                    Some(explicit) => explicit.min(cursor.lsn),
                    None => self
                        .range_cursor_with_committed_lsn(collection, range_id)?
                        .map_or(0, |(_, prev_committed)| prev_committed)
                        .min(cursor.lsn),
                };
                reddb_types::Value::Blob(cursor.encode_binary_v2(committed_lsn))
            }
        };
        self.try_set_key_value_pairs(
            super::range_cursor::RANGE_CURSOR_COLLECTION,
            &key,
            vec![(key.clone(), value)],
            None,
        )?;
        if let Some(manager) = self.get_collection(super::range_cursor::RANGE_CURSOR_COLLECTION) {
            let mut newest: Option<EntityId> = None;
            let mut record = |entity: &UnifiedEntity| {
                if let EntityData::Row(row) = &entity.data {
                    if matches!(
                        row.get_field("key"),
                        Some(reddb_types::Value::Text(k)) if k.as_ref() == key.as_str()
                    ) && newest.is_none_or(|prev| entity.id.raw() > prev.raw())
                    {
                        newest = Some(entity.id);
                    }
                }
                true
            };
            let _ = if manager.has_backing() {
                manager.try_for_each_key_entity(&key, &mut record)
            } else {
                manager.try_for_each_entity(usize::MAX, &mut record)
            };
            if let Some(id) = newest {
                self.range_cursor_ids.write().insert(key, id);
            }
        }
        Ok(())
    }
    fn decode_range_cursor_value(value: Option<reddb_types::Value>) -> Option<(RangeCursor, u64)> {
        match value {
            Some(reddb_types::Value::Blob(bytes)) => RangeCursor::decode_binary_v2(&bytes),
            Some(reddb_types::Value::Text(text)) => {
                RangeCursor::decode(&text).map(|cursor| (cursor, 0))
            }
            _ => None,
        }
    }
    fn read_range_cursor_raw(&self, key: &str) -> Result<Option<reddb_types::Value>, StoreError> {
        let cached_id = self.range_cursor_ids.read().get(key).copied();
        if let Some(id) = cached_id {
            if let Some(manager) = self.get_collection(super::range_cursor::RANGE_CURSOR_COLLECTION)
            {
                match manager.get(id) {
                    Some(entity) => match &entity.data {
                        EntityData::Row(row)
                            if matches!(
                                row.get_field("key"),
                                Some(reddb_types::Value::Text(k)) if k.as_ref() == key
                            ) =>
                        {
                            Ok(row.get_field("value").cloned())
                        }
                        _ => {
                            self.range_cursor_ids.write().remove(key);
                            self.try_get_key_value(
                                super::range_cursor::RANGE_CURSOR_COLLECTION,
                                key,
                            )
                        }
                    },
                    None => {
                        self.range_cursor_ids.write().remove(key);
                        self.try_get_key_value(super::range_cursor::RANGE_CURSOR_COLLECTION, key)
                    }
                }
            } else {
                self.range_cursor_ids.write().remove(key);
                Ok(None)
            }
        } else {
            self.try_get_key_value(super::range_cursor::RANGE_CURSOR_COLLECTION, key)
        }
    }
    pub(crate) fn range_cursor_with_committed_lsn(
        &self,
        collection: &str,
        range_id: u64,
    ) -> Result<Option<(RangeCursor, u64)>, StoreError> {
        let key = RangeCursor::key(collection, range_id);
        let value = self.read_range_cursor_raw(&key)?;
        Ok(Self::decode_range_cursor_value(value))
    }
    pub(crate) fn range_cursor(
        &self,
        collection: &str,
        range_id: u64,
    ) -> Result<Option<RangeCursor>, StoreError> {
        Ok(self
            .range_cursor_with_committed_lsn(collection, range_id)?
            .map(|(cursor, _)| cursor))
    }
    pub(crate) fn range_committed_lsn(
        &self,
        collection: &str,
        range_id: u64,
    ) -> Result<u64, StoreError> {
        Ok(self
            .range_cursor_with_committed_lsn(collection, range_id)?
            .map_or(0, |(_, committed_lsn)| committed_lsn))
    }
    pub(crate) fn publish_replica_control(
        &self,
        manifest: Option<(&str, &crate::serde_json::Value)>,
        config: &crate::serde_json::Value,
    ) -> Result<(), StoreError> {
        self.publish_replica_control_with_wal(
            manifest.as_slice(),
            config,
            DeferredStoreWalActions::default(),
        )
    }
    pub(crate) fn publish_replica_control_with_wal(
        &self,
        metadata: &[(&str, &crate::serde_json::Value)],
        config: &crate::serde_json::Value,
        replay_wal: DeferredStoreWalActions,
    ) -> Result<(), StoreError> {
        let _publication = self.vault_publication_lock.lock();
        let mut rows = RowPublication::default();
        for &(key, value) in metadata {
            self.try_set_key_value_tree("red.storage.metadata", key, value, Some(&mut rows))?;
        }
        self.try_set_key_value_tree("red.config", "replication", config, Some(&mut rows))?;
        let result = self.publish_replica_control_rows(rows, replay_wal);
        self.config_reads.write().clear();
        result
    }
    pub(crate) fn publish_replica_control_values_with_wal(
        &self,
        metadata: &[(&str, reddb_types::Value)],
        config: &crate::serde_json::Value,
        replay_wal: DeferredStoreWalActions,
    ) -> Result<(), StoreError> {
        self.publish_replica_control_values_with_wal_mode(metadata, config, replay_wal, false)
    }
    pub(crate) fn publish_stage_backed_replica_control_values_with_wal(
        &self,
        metadata: &[(&str, reddb_types::Value)],
        config: &crate::serde_json::Value,
        replay_wal: DeferredStoreWalActions,
    ) -> Result<(), StoreError> {
        self.publish_replica_control_values_with_wal_mode(metadata, config, replay_wal, true)
    }
    fn publish_replica_control_values_with_wal_mode(
        &self,
        metadata: &[(&str, reddb_types::Value)],
        config: &crate::serde_json::Value,
        replay_wal: DeferredStoreWalActions,
        stage_backed: bool,
    ) -> Result<(), StoreError> {
        let _publication = self.vault_publication_lock.lock();
        let mut rows = RowPublication::default();
        for (key, value) in metadata {
            self.try_set_key_value_pairs(
                "red.storage.metadata",
                key,
                vec![((*key).to_string(), value.clone())],
                Some(&mut rows),
            )?;
        }
        self.try_set_key_value_tree("red.config", "replication", config, Some(&mut rows))?;
        let result = if stage_backed {
            self.publish_stage_backed_replica_control_rows(rows, replay_wal)
        } else {
            self.publish_replica_control_rows(rows, replay_wal)
        };
        self.config_reads.write().clear();
        result
    }
    fn try_set_key_value_tree(
        &self,
        collection: &str,
        prefix: &str,
        json: &crate::serde_json::Value,
        publication: Option<&mut RowPublication>,
    ) -> Result<usize, StoreError> {
        let mut pairs = Vec::new();
        flatten_config_json(prefix, json, &mut pairs);
        self.try_set_key_value_pairs(collection, prefix, pairs, publication)
    }
    pub(crate) fn try_set_key_value_pairs(
        &self,
        collection: &str,
        prefix: &str,
        pairs: Vec<(String, reddb_types::Value)>,
        mut publication: Option<&mut RowPublication>,
    ) -> Result<usize, StoreError> {
        let _publication = self.vault_publication_lock.lock();
        if Self::canonical_collection(collection) == "red.config" {
            for (key, _) in &pairs {
                super::config_keys::validate_config_key(key)?;
            }
        }
        let manager = self.get_or_create_collection(collection);
        let mut previous: HashMap<String, Vec<(EntityId, Option<reddb_types::Value>)>> = pairs
            .iter()
            .map(|(key, _)| (key.clone(), Vec::new()))
            .collect();
        let mut capture = |entity: &UnifiedEntity| {
            if let EntityData::Row(row) = &entity.data {
                if let Some(reddb_types::Value::Text(key)) = row.get_field("key") {
                    if let Some(rows) = previous.get_mut(key.as_ref()) {
                        rows.push((entity.id, row.get_field("value").cloned()));
                    }
                }
            }
            true
        };
        if manager.has_backing() {
            for (key, _) in &pairs {
                manager.try_for_each_key_entity(key, &mut capture)?;
            }
        } else {
            manager.try_for_each_entity(usize::MAX, &mut capture)?;
        }
        let batch_system = collection == "red.config"
            && prefix == "system"
            && self.config.embedded_wal_path.is_some()
            && !Self::deferred_store_wal_capture_active();
        let mut system_rows = Vec::new();
        let mut saved = 0;
        for (key, value) in pairs {
            let stale = previous.remove(&key).unwrap_or_default();
            if let [(_, Some(current))] = stale.as_slice() {
                if *current == value {
                    saved += 1;
                    continue;
                }
            }
            let stale: Vec<EntityId> = stale.into_iter().map(|(id, _)| id).collect();
            let reserved = if collection == "red.storage.metadata"
                && key == "physical"
                && publication.is_none()
                && self.next_entity_id_snapshot() == crate::storage::FIRST_USER_ENTITY_ID
            {
                self.boot_metadata_id.swap(0, Ordering::AcqRel)
            } else {
                0
            };
            let entity = UnifiedEntity::new(
                EntityId::new(reserved),
                EntityKind::TableRow {
                    table: Arc::from(collection),
                    row_id: 0,
                },
                EntityData::Row(RowData {
                    named: Some(Box::new(
                        [
                            ("key".to_string(), reddb_types::Value::text(key)),
                            ("value".to_string(), value),
                        ]
                        .into_iter()
                        .collect(),
                    )),
                    ..Default::default()
                }),
            );
            if let Some(rows) = &mut publication {
                if let [existing_id] = stale.as_slice() {
                    if reserved == 0 {
                        let mut replacement = entity;
                        replacement.id = *existing_id;
                        rows.replacements
                            .push((collection.to_owned(), replacement, None));
                        saved += 1;
                        continue;
                    }
                }
                rows.inserts.push((collection.to_owned(), entity, None));
                rows.deletes
                    .extend(stale.into_iter().map(|id| (collection.to_owned(), id)));
                saved += 1;
                continue;
            }
            if batch_system {
                system_rows.push((entity, stale));
                saved += 1;
                continue;
            }
            if let [existing_id] = stale.as_slice() {
                if reserved == 0 && Self::deferred_store_wal_capture_active() {
                    let mut replacement = entity;
                    replacement.id = *existing_id;
                    self.resident.entity_cache.remove(existing_id.raw());
                    manager.update_with_metadata(replacement, None)?;
                    let canonical = manager
                        .get(*existing_id)
                        .ok_or(StoreError::EntityNotFound(*existing_id))?;
                    self.persist_entities_to_pager_wal_only(collection, &[canonical])?;
                    if Self::canonical_collection(collection) == "red.config" {
                        self.config_reads.write().clear();
                    }
                    saved += 1;
                    continue;
                }
            }
            self.insert_auto(collection, entity)?;
            saved += 1;
            if !stale.is_empty() {
                self.delete_batch(collection, &stale)?;
            }
        }
        if !system_rows.is_empty() {
            self.write_system_config_batch(system_rows)?;
        }
        Ok(saved)
    }
    pub fn get_config(&self, key: &str) -> Option<reddb_types::Value> {
        self.try_get_config(key).ok().flatten()
    }
    #[cfg(test)]
    pub(crate) fn observe_replication_read_wait(&self, tx: std::sync::mpsc::Sender<()>) {
        assert!(PROGRESS_READ_WAIT.replace(Some(tx)).is_none());
    }
    pub fn try_get_config(&self, key: &str) -> Result<Option<reddb_types::Value>, StoreError> {
        super::config_keys::validate_config_key(key)?;
        let _progress = matches!(
            key,
            "replication.last_applied_lsn"
                | "replication.replayed_wal"
                | "replication.last_seen_primary_lsn"
                | "replication.last_seen_oldest_lsn"
        )
        .then(|| {
            #[cfg(test)]
            if let Some(tx) = PROGRESS_READ_WAIT.take() {
                assert!(self.vault_publication_lock.try_lock().is_none());
                tx.send(()).expect("report blocked replication read");
            }
            self.vault_publication_lock.lock()
        });
        let Some(manager) = self.get_collection("red.config") else {
            return Ok(None);
        };
        let stamp = Self::collection_stamp(&manager);
        {
            let cached = self.config_reads.read();
            if cached.stamp == Some(stamp) {
                if let Some(value) = cached.values.get(key) {
                    return Ok(value.clone());
                }
                if cached.complete {
                    return Ok(None);
                }
            }
        }
        let read = Self::newest_with_key(&manager, key).ok();
        let entity = match read.filter(|_| Self::collection_stamp(&manager) == stamp) {
            Some(entity) => entity,
            None => self.try_get_key_value_entity("red.config", key)?,
        };
        let value = entity.and_then(Self::key_value_of);
        let mut cached = self.config_reads.write();
        if cached.stamp != Some(stamp) {
            cached.clear();
            cached.stamp = Some(stamp);
        }
        cached.values.insert(key.to_string(), value.clone());
        Ok(value)
    }
    pub(crate) fn load_boot_config_snapshot(&self) -> Result<BootConfigSnapshot, StoreError> {
        let Some(manager) = self.get_collection("red.config") else {
            return Ok(BootConfigSnapshot::default());
        };
        let stamp = Self::collection_stamp(&manager);
        let mut entries: HashMap<String, (u64, Option<reddb_types::Value>)> = HashMap::new();
        let mut latest_values: HashMap<String, (u64, reddb_types::Value)> = HashMap::new();
        manager.try_for_each_entity(usize::MAX, |entity| {
            let Some(row) = entity.data.as_row() else {
                return true;
            };
            let Some(reddb_types::Value::Text(key)) = row.get_field("key") else {
                return true;
            };
            let id = entity.id.raw();
            let value = row.get_field("value").cloned();
            match entries.get_mut(key.as_ref()) {
                Some(existing) => {
                    if id >= existing.0 {
                        *existing = (id, value.clone());
                    }
                }
                None => {
                    entries.insert(key.to_string(), (id, value.clone()));
                }
            }
            if let Some(val) = value {
                match latest_values.get_mut(key.as_ref()) {
                    Some(existing) => {
                        if id >= existing.0 {
                            *existing = (id, val);
                        }
                    }
                    None => {
                        latest_values.insert(key.to_string(), (id, val));
                    }
                }
            }
            true
        })?;
        if Self::collection_stamp(&manager) == stamp {
            let mut cached = self.config_reads.write();
            cached.stamp = Some(stamp);
            cached.complete = true;
            cached.values = latest_values
                .into_iter()
                .map(|(k, (_, v))| (k, Some(v)))
                .collect();
        }
        Ok(BootConfigSnapshot { entries })
    }
    pub(crate) fn try_get_config_entity(
        &self,
        key: &str,
    ) -> Result<Option<UnifiedEntity>, StoreError> {
        super::config_keys::validate_config_key(key)?;
        self.try_get_key_value_entity("red.config", key)
    }
    pub fn try_get_storage_metadata(
        &self,
        key: &str,
    ) -> Result<Option<reddb_types::Value>, StoreError> {
        self.try_get_key_value("red.storage.metadata", key)
    }
    pub(super) fn check_collection_models(&self) -> std::io::Result<()> {
        let document = self
            .try_get_storage_metadata(super::PHYSICAL_METADATA_KEY)
            .map_err(|error| std::io::Error::other(error.to_string()))?;
        match document {
            Some(reddb_types::Value::Text(document)) => {
                crate::physical::check_collection_models(&document)
            }
            _ => Ok(()),
        }
    }
    fn try_get_key_value(
        &self,
        collection: &str,
        key: &str,
    ) -> Result<Option<reddb_types::Value>, StoreError> {
        Ok(self
            .try_get_key_value_entity(collection, key)?
            .and_then(Self::key_value_of))
    }
    fn key_value_of(entity: UnifiedEntity) -> Option<reddb_types::Value> {
        entity
            .data
            .as_row()
            .and_then(|row| row.get_field("value"))
            .cloned()
    }
    fn try_get_key_value_entity(
        &self,
        collection: &str,
        key: &str,
    ) -> Result<Option<UnifiedEntity>, StoreError> {
        let Some(manager) = self.get_collection(collection) else {
            return Ok(None);
        };
        let _publication = manager
            .has_backing()
            .then(|| self.vault_publication_lock.lock());
        Self::newest_with_key(&manager, key)
    }
    fn newest_with_key(
        manager: &SegmentManager,
        key: &str,
    ) -> Result<Option<UnifiedEntity>, StoreError> {
        let mut latest: Option<UnifiedEntity> = None;
        manager.try_for_each_key_entity(key, |entity| {
            if let EntityData::Row(row) = &entity.data {
                let key_matches = matches!(row.get_field("key"), Some(reddb_types::Value::Text(stored)) if stored.as_ref() == key);
                if key_matches
                    && row.get_field("value").is_some()
                    && latest.as_ref().is_none_or(|current| entity.id >= current.id)
                {
                    latest = Some(entity.clone());
                }
            }
            true
        })?;
        Ok(latest)
    }
    pub fn set_aux_metadata(&self, bytes: Vec<u8>) {
        self.resident.set_aux_metadata(bytes)
    }
    pub(crate) fn persist_aux_metadata(&self, bytes: Vec<u8>) -> Result<(), StoreError> {
        let bytes = reddb_engine::catalog::codec::canonicalize_collection_contract_blob(&bytes)
            .map_err(|err| StoreError::Serialization(err.to_string()))?;
        let _publication = self.vault_publication_lock.lock();
        let action = StoreWalAction::SetAuxMetadata {
            bytes: bytes.clone(),
        };
        self.with_aux_metadata(bytes, || {
            Self::outside_deferred_capture(|| self.finish_paged_write([action]))
        })
    }
    fn with_aux_metadata(
        &self,
        bytes: Vec<u8>,
        write: impl FnOnce() -> Result<(), StoreError>,
    ) -> Result<(), StoreError> {
        let before = self.resident.aux_metadata();
        self.resident.set_aux_metadata(bytes);
        let written = write();
        if written.is_err() {
            self.resident.set_aux_metadata(before);
        }
        written
    }
    pub(crate) fn publish_aux_metadata_and_rows(
        &self,
        bytes: Vec<u8>,
        rows: RowPublication,
    ) -> Result<(), StoreError> {
        let bytes = reddb_engine::catalog::codec::canonicalize_collection_contract_blob(&bytes)
            .map_err(|err| StoreError::Serialization(err.to_string()))?;
        let _publication = self.vault_publication_lock.lock();
        let mut actions = DeferredStoreWalActions::default();
        actions.push(StoreWalAction::SetAuxMetadata {
            bytes: bytes.clone(),
        });
        self.with_aux_metadata(bytes, || self.publish_control_rows(rows, actions))
    }
    pub fn aux_metadata(&self) -> Vec<u8> {
        self.resident.aux_metadata()
    }
    pub fn list_collections(&self) -> Vec<String> {
        self.resident.list_collections()
    }
    pub fn drop_collection(&self, name: &str) -> Result<(), StoreError> {
        let name = Self::canonical_collection(name);
        let _vault_guard = self.vault_publication_lock.lock();
        let manager = {
            let mut collections = self.resident.collections.write();
            collections
                .remove(name)
                .ok_or_else(|| StoreError::CollectionNotFound(name.to_string()))?
        };
        let mut entity_ids: Vec<EntityId> = Vec::new();
        manager.for_each_entity(|entity| {
            entity_ids.push(entity.id);
            true
        });
        entity_ids.sort_unstable_by_key(|id| id.raw());
        let dropped = |id: u64| entity_ids.binary_search_by_key(&id, |id| id.raw()).is_ok();
        for entity_id in &entity_ids {
            self.resident.context_index.remove_entity(*entity_id);
            let _ = self.unindex_cross_refs(*entity_id);
        }
        if let Some(tree) = self.btree_indices.write().remove(name) {
            self.retire_btree(tree);
        }
        if let Some(index) = self.key_indices.write().remove(name) {
            for tree in index.trees() {
                self.retire_btree(Arc::clone(tree));
            }
        }
        self.secondary_index_specs.write().remove(name);
        self.resident
            .entity_cache
            .retain(|entity_id, (collection, _)| collection != name && !dropped(entity_id));
        self.resident.cross_refs.write().retain(|source_id, refs| {
            refs.retain(|(target_id, _, target_collection)| {
                target_collection != name && !dropped(target_id.raw())
            });
            !dropped(source_id.raw())
        });
        self.resident
            .reverse_refs
            .write()
            .retain(|target_id, refs| {
                refs.retain(|(source_id, _, source_collection)| {
                    source_collection != name && !dropped(source_id.raw())
                });
                !dropped(target_id.raw())
            });
        self.mark_paged_registry_dirty();
        self.finish_paged_write([StoreWalAction::DropCollection {
            name: name.to_string(),
        }])?;
        Ok(())
    }
    pub fn set_hlc_stamping_enabled(&self, enabled: bool) {
        self.hlc_stamping_enabled.store(enabled, Ordering::Release);
    }
    #[inline]
    pub fn hlc_stamping_enabled(&self) -> bool {
        self.hlc_stamping_enabled.load(Ordering::Acquire)
    }
    pub(crate) fn suppress_write_hlc_stamping() -> impl Drop {
        struct SuppressGuard;
        impl Drop for SuppressGuard {
            fn drop(&mut self) {
                SUPPRESS_WRITE_HLC_STAMPING.with(|depth| depth.set(depth.get().saturating_sub(1)));
            }
        }
        SUPPRESS_WRITE_HLC_STAMPING.with(|depth| depth.set(depth.get().saturating_add(1)));
        SuppressGuard
    }
    #[inline]
    pub(crate) fn should_stamp_write_hlc(&self) -> bool {
        self.hlc_stamping_enabled()
            && self.format_version() >= reddb_file::native_store::STORE_VERSION_V14
            && SUPPRESS_WRITE_HLC_STAMPING.with(|depth| depth.get() == 0)
    }
    #[inline]
    pub(crate) fn current_write_hlc(&self) -> reddb_engine::hlc::HlcTimestamp {
        self.write_hlc.current()
    }
    pub(crate) fn next_write_hlc(&self) -> reddb_engine::hlc::HlcTimestamp {
        match self.write_hlc.now() {
            Ok(ts) => ts,
            Err(_) => {
                let now_ms =
                    u64::try_from(reddb_engine::query::runtime::temporal::current_unix_ms())
                        .unwrap_or(0);
                reddb_engine::hlc::HlcTimestamp::new(now_ms, 0)
            }
        }
    }
    pub(crate) fn observe_write_hlc(&self, ts: reddb_engine::hlc::HlcTimestamp) {
        if !ts.is_zero() {
            let _ = self.write_hlc.observe(ts);
        }
    }
    #[inline]
    fn ensure_commit_hlc(&self, entity: &mut UnifiedEntity) {
        match entity.commit_hlc() {
            Some(ts) => self.observe_write_hlc(ts),
            None if self.should_stamp_write_hlc() => entity.set_commit_hlc(self.next_write_hlc()),
            None => {}
        }
    }
    pub fn insert(&self, collection: &str, entity: UnifiedEntity) -> Result<EntityId, StoreError> {
        let collection = Self::canonical_collection(collection);
        super::config_keys::validate_config_entity(collection, &entity)?;
        self.ensure_entity_format_supported(&entity)?;
        super::secret_guard::ensure_protected(collection, &entity)?;
        let manager = self
            .get_collection(collection)
            .ok_or_else(|| StoreError::CollectionNotFound(collection.to_string()))?;
        let mut entity = entity;
        entity.canonicalize_system_collection_names();
        if entity.id.raw() == 0 {
            entity.id = self.next_entity_id();
        } else {
            self.register_entity_id(entity.id);
        }
        if let EntityKind::TableRow { ref mut row_id, .. } = entity.kind {
            if *row_id == 0 {
                *row_id = manager.next_row_id();
            } else {
                manager.register_row_id(*row_id);
            }
        }
        entity.ensure_table_logical_id();
        self.ensure_commit_hlc(&mut entity);
        let graph_node_label: Option<String> = if let EntityKind::GraphNode(ref node) = entity.kind
        {
            Some(node.label.clone())
        } else {
            None
        };
        let id = manager.insert(entity)?;
        self.register_entity_id(id);
        if let Some(ref label) = graph_node_label {
            self.update_graph_label_index(collection, label, id);
        }
        let mut registry_dirty = false;
        let immutable = self.immutable_paged_base()?;
        if let Some(pager) = self
            .pager
            .as_ref()
            .filter(|_| !Self::deferred_store_wal_capture_active() && !immutable)
        {
            if let Some(entity) = manager.get(id) {
                let mut btree_indices = self.btree_indices.write();
                let btree = btree_indices
                    .entry(collection.to_string())
                    .or_insert_with(|| Arc::new(BTree::new(Arc::clone(pager))));
                let root_before = btree.root_page_id();
                let key = id.raw().to_be_bytes();
                let metadata = manager.get_metadata(id);
                let value = Self::serialize_entity_record(
                    &entity,
                    metadata.as_ref(),
                    self.format_version(),
                );
                let _ = btree.insert(&key, &value);
                registry_dirty = root_before != btree.root_page_id();
            }
        }
        if self.config.auto_index_refs {
            if let Some(entity) = manager.get(id) {
                self.index_cross_refs(&entity, collection)?;
            }
        }
        if self.pager.is_some() || self.config.embedded_wal_path.is_some() {
            let actions = manager
                .get(id)
                .map(|entity| {
                    let metadata = manager.get_metadata(id);
                    vec![StoreWalAction::upsert_entity(
                        collection,
                        &entity,
                        metadata.as_ref(),
                        self.format_version(),
                    )]
                })
                .unwrap_or_default();
            if registry_dirty {
                self.mark_paged_registry_dirty();
            }
            self.finish_paged_write(actions)?;
        } else {
            self.note_in_memory_result_mutation(collection)?;
        }
        Ok(id)
    }
    pub fn bulk_insert(
        &self,
        collection: &str,
        mut entities: Vec<UnifiedEntity>,
    ) -> Result<Vec<EntityId>, StoreError> {
        let collection = Self::canonical_collection(collection);
        for entity in &entities {
            self.ensure_entity_format_supported(entity)?;
            super::secret_guard::ensure_protected(collection, entity)?;
        }
        if collection.starts_with("red.") {
            for entity in &mut entities {
                entity.canonicalize_system_collection_names();
                super::config_keys::validate_config_entity(collection, entity)?;
            }
        }
        let mut publication = Some(self.lock_publication_for_collection(collection));
        #[cfg(not(test))]
        let trace = {
            static BULK_TIMING: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
            *BULK_TIMING.get_or_init(|| {
                matches!(
                    std::env::var("REDDB_BULK_TIMING").ok().as_deref(),
                    Some("1") | Some("true") | Some("on")
                )
            })
        };
        #[cfg(test)]
        let trace = matches!(
            std::env::var("REDDB_BULK_TIMING").ok().as_deref(),
            Some("1") | Some("true") | Some("on")
        );
        let t_start = trace.then(std::time::Instant::now);
        let n = entities.len();
        let manager = self.get_or_create_collection(collection);
        let t_get_coll = t_start.map_or(std::time::Duration::ZERO, |t| t.elapsed());
        let t0 = trace.then(std::time::Instant::now);
        let n_missing_entity_ids = entities.iter().filter(|e| e.id.raw() == 0).count() as u64;
        let n_missing_row_ids = entities
            .iter()
            .filter(|e| matches!(e.kind, EntityKind::TableRow { row_id: 0, .. }))
            .count() as u64;
        let mut entity_id_range = if n_missing_entity_ids > 0 {
            self.reserve_entity_ids(n_missing_entity_ids)
        } else {
            0..0
        };
        let mut row_id_range = if n_missing_row_ids > 0 {
            manager.reserve_row_ids(n_missing_row_ids)
        } else {
            0..0
        };
        let stamp_hlc = self.should_stamp_write_hlc();
        let mut batch_hlc: Option<reddb_engine::hlc::HlcTimestamp> = None;
        for entity in &mut entities {
            if entity.id.raw() == 0 {
                let next = entity_id_range
                    .next()
                    .expect("reserved entity-id range exhausted");
                entity.id = EntityId::new(next);
            } else {
                self.register_entity_id(entity.id);
            }
            if let EntityKind::TableRow { ref mut row_id, .. } = entity.kind {
                if *row_id == 0 {
                    *row_id = row_id_range
                        .next()
                        .expect("reserved row-id range exhausted");
                } else {
                    manager.register_row_id(*row_id);
                }
            }
            entity.ensure_table_logical_id();
            match entity.commit_hlc() {
                Some(ts) => self.observe_write_hlc(ts),
                None if stamp_hlc => {
                    let ts = *batch_hlc.get_or_insert_with(|| self.next_write_hlc());
                    entity.set_commit_hlc(ts);
                }
                None => {}
            }
        }
        let t_assign_ids = t0.map_or(std::time::Duration::ZERO, |t| t.elapsed());
        let graph_labels: Vec<(String, EntityId)> = entities
            .iter()
            .filter_map(|e| match &e.kind {
                EntityKind::GraphNode(node) => Some((node.label.clone(), e.id)),
                _ => None,
            })
            .collect();
        let t0 = trace.then(std::time::Instant::now);
        let ids = manager.bulk_insert(entities)?;
        super::commit::note_deferred_insert(collection, &ids);
        self.announced_rows_arrived(collection, ids.len());
        let t_manager = t0.map_or(std::time::Duration::ZERO, |t| t.elapsed());
        self.register_entity_ids(&ids);
        #[cfg(not(test))]
        let skip_btree_requested = {
            static SKIP_PERSIST: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
            *SKIP_PERSIST.get_or_init(|| {
                matches!(
                    std::env::var("REDDB_BULK_SKIP_PERSIST_UNSAFE")
                        .ok()
                        .as_deref(),
                    Some("1") | Some("true") | Some("on")
                )
            })
        };
        #[cfg(test)]
        let skip_btree_requested = matches!(
            std::env::var("REDDB_BULK_SKIP_PERSIST_UNSAFE")
                .ok()
                .as_deref(),
            Some("1") | Some("true") | Some("on")
        );
        let skip_btree = skip_btree_requested && self.pager.is_none();
        if skip_btree_requested && !skip_btree {
            static IGNORED: std::sync::OnceLock<()> = std::sync::OnceLock::new();
            IGNORED.get_or_init(|| {
                tracing::warn!(
                    "REDDB_BULK_SKIP_PERSIST_UNSAFE set but durable pager is \
                     active — flag ignored; bulk inserts will be persisted normally"
                );
            });
        } else if skip_btree {
            static WARNED: std::sync::OnceLock<()> = std::sync::OnceLock::new();
            WARNED.get_or_init(|| {
                tracing::warn!(
                    "REDDB_BULK_SKIP_PERSIST_UNSAFE set (ephemeral/no-pager mode) — \
                     bulk inserts NOT durable; data will be lost on restart"
                );
            });
        }
        let immutable_base = self.immutable_paged_base()?;
        let needs_btree = !skip_btree
            && !Self::deferred_store_wal_capture_active()
            && !immutable_base
            && self.pager.is_some();
        let t0 = trace.then(std::time::Instant::now);
        let mut serialized_btree: Option<Vec<(Vec<u8>, Vec<u8>)>> = None;
        let mut serialized_wal_only: Option<Vec<Vec<u8>>> = None;
        if self.pager.is_some() || self.config.embedded_wal_path.is_some() {
            let fv = self.format_version();
            if needs_btree {
                let serial_map = |id: &EntityId| {
                    manager
                        .get_with(*id, |entity| {
                            (
                                id.raw().to_be_bytes().to_vec(),
                                Self::serialize_entity_record(entity, None, fv),
                            )
                        })
                        .expect("bulk-inserted entity must remain in the fenced segment")
                };
                if ids.len() >= 8_192 {
                    use rayon::prelude::*;
                    serialized_btree = Some(ids.par_iter().map(serial_map).collect());
                } else {
                    serialized_btree = Some(ids.iter().map(serial_map).collect());
                }
            } else {
                let fast_wal = manager.with_growing_read(|seg| {
                    let slice = seg.flat_slice_for_contiguous_ids(&ids)?;
                    if slice.len() >= 8_192 {
                        use rayon::prelude::*;
                        Some(
                            slice
                                .par_iter()
                                .map(|entity| Self::serialize_entity_record(entity, None, fv))
                                .collect::<Vec<Vec<u8>>>(),
                        )
                    } else {
                        Some(Self::serialize_entity_records_batch(slice, fv))
                    }
                });
                if let Some(Some(records)) = fast_wal {
                    serialized_wal_only = Some(records);
                } else {
                    let serial_map = |id: &EntityId| {
                        manager
                            .get_with(*id, |entity| {
                                Self::serialize_entity_record(entity, None, fv)
                            })
                            .expect("bulk-inserted entity must remain in the fenced segment")
                    };
                    if ids.len() >= 8_192 {
                        use rayon::prelude::*;
                        serialized_wal_only = Some(ids.par_iter().map(serial_map).collect());
                    } else {
                        serialized_wal_only = Some(ids.iter().map(serial_map).collect());
                    }
                }
            }
        }
        let t_serialize = t0.map_or(std::time::Duration::ZERO, |t| t.elapsed());
        for (label, entity_id) in &graph_labels {
            self.update_graph_label_index(collection, label, *entity_id);
        }
        let mut t_btree_lock = std::time::Duration::ZERO;
        let mut t_btree_insert = std::time::Duration::ZERO;
        let mut t_flush = std::time::Duration::ZERO;
        if needs_btree {
            if let (Some(pager), Some(batch)) = (&self.pager, serialized_btree.as_ref()) {
                let t0 = trace.then(std::time::Instant::now);
                let mut btree_indices = self.btree_indices.write();
                let btree = btree_indices
                    .entry(collection.to_string())
                    .or_insert_with(|| Arc::new(BTree::new(Arc::clone(pager))));
                let root_before = btree.root_page_id();
                t_btree_lock = t0.map_or(std::time::Duration::ZERO, |t| t.elapsed());
                let t0 = trace.then(std::time::Instant::now);
                let _ = btree.bulk_insert_sorted(batch);
                t_btree_insert = t0.map_or(std::time::Duration::ZERO, |t| t.elapsed());
                let registry_dirty = root_before != btree.root_page_id();
                let t0 = trace.then(std::time::Instant::now);
                if registry_dirty {
                    self.mark_paged_registry_dirty();
                }
                t_flush = t0.map_or(std::time::Duration::ZERO, |t| t.elapsed());
            }
        }
        let actions = if let Some(records) = serialized_wal_only {
            vec![StoreWalAction::BulkUpsertEntityRecords {
                collection: collection.to_string(),
                records,
            }]
        } else if let Some(batch) = serialized_btree {
            let records: Vec<Vec<u8>> = batch.into_iter().map(|(_key, record)| record).collect();
            vec![StoreWalAction::BulkUpsertEntityRecords {
                collection: collection.to_string(),
                records,
            }]
        } else {
            Vec::new()
        };
        let pending_grouped = if !actions.is_empty() {
            self.enqueue_grouped_actions_with_projection(&actions, immutable_base)
        } else {
            Ok(None)
        };
        let wal_result = match pending_grouped {
            Ok(Some(mut pending)) => {
                drop(publication.take());
                let res = self.complete_grouped_actions_with_resident(&mut pending, &actions, true);
                drop(pending);
                res
            }
            Ok(None) => self.finish_paged_write_for_projection(actions, immutable_base),
            Err(error) => Err(error),
        };
        if let Err(error) = wal_result {
            let _rollback_publication = publication
                .is_none()
                .then(|| self.lock_publication_for_collection(collection));
            for id in &ids {
                self.apply_replayed_action(
                    &StoreWalAction::DeleteEntityRecord {
                        collection: collection.to_string(),
                        entity_id: id.raw(),
                    },
                    true,
                )?;
            }
            return Err(error);
        }
        if let Some(t_start) = t_start {
            tracing::debug!(
                n,
                total = ?t_start.elapsed(),
                get_coll = ?t_get_coll,
                assign = ?t_assign_ids,
                serialize = ?t_serialize,
                manager = ?t_manager,
                btree_lock = ?t_btree_lock,
                btree = ?t_btree_insert,
                flush = ?t_flush,
                "bulk_insert timing"
            );
        }
        Ok(ids)
    }
    pub(crate) fn bulk_insert_preserialized_for_replica(
        &self,
        collection: &str,
        entities: Vec<UnifiedEntity>,
        pre_serialized: Vec<Vec<u8>>,
    ) -> Result<Vec<EntityId>, StoreError> {
        let collection = Self::canonical_collection(collection);
        if entities.is_empty() {
            return Ok(Vec::new());
        }
        crate::bail_if!(
            !Self::deferred_store_wal_capture_active(),
            StoreError::Internal(
                "bulk_insert_preserialized_for_replica requires active deferred WAL capture".into()
            )
        );
        crate::bail_if!(
            !self.vault_publication_lock.is_owned_by_current_thread(),
            StoreError::Internal(
                "bulk_insert_preserialized_for_replica requires vault_publication_lock".into()
            )
        );
        crate::bail_if!(
            entities.len() != pre_serialized.len(),
            StoreError::Internal("bulk_insert_preserialized_for_replica count mismatch".into())
        );
        let mut max_row_id = 0u64;
        let mut max_seq = 0u64;
        for entity in &entities {
            self.ensure_entity_format_supported(entity)?;
            super::secret_guard::ensure_protected(collection, entity)?;
            if let EntityKind::TableRow { row_id, .. } = entity.kind {
                max_row_id = max_row_id.max(row_id);
            }
            max_seq = max_seq.max(entity.sequence_id);
        }
        let manager = self.get_or_create_collection(collection);
        if max_row_id > 0 {
            manager.register_row_id(max_row_id);
        }
        manager.restore_sequence_id_next(max_seq.saturating_add(1));
        let ids = manager.bulk_insert_preserving_sequence(entities)?;
        super::commit::note_deferred_insert(collection, &ids);
        self.announced_rows_arrived(collection, ids.len());
        self.register_entity_ids(&ids);
        let immutable_base = self.immutable_paged_base()?;
        if self.pager.is_some() || self.config.embedded_wal_path.is_some() {
            let actions = vec![StoreWalAction::BulkUpsertEntityRecords {
                collection: collection.to_string(),
                records: pre_serialized,
            }];
            self.finish_paged_write_for_projection(actions, immutable_base)?;
        }
        Ok(ids)
    }
    pub(crate) fn validate_bulk_insert_entities(
        &self,
        collection: &str,
        entities: &[UnifiedEntity],
    ) -> Result<(), StoreError> {
        let collection = Self::canonical_collection(collection);
        for entity in entities {
            self.ensure_entity_format_supported(entity)?;
            super::secret_guard::ensure_protected(collection, entity)?;
        }
        Ok(())
    }
    fn bulk_insert_btree_slices(&self, collection: &str, keys: &[[u8; 8]], values: &[&[u8]]) {
        let Some(pager) = &self.pager else {
            return;
        };
        let batch: Vec<(&[u8], &[u8])> = keys
            .iter()
            .zip(values.iter())
            .map(|(k, v)| (k.as_slice(), *v))
            .collect();
        let mut btree_indices = self.btree_indices.write();
        let btree = btree_indices
            .entry(collection.to_string())
            .or_insert_with(|| Arc::new(BTree::new(Arc::clone(pager))));
        let root_before = btree.root_page_id();
        let _ = btree.bulk_insert_sorted_slices(&batch);
        if root_before != btree.root_page_id() {
            self.mark_paged_registry_dirty();
        }
    }
    pub(crate) fn bulk_insert_preserialized_staged(
        &self,
        collection: &str,
        manager: &Arc<SegmentManager>,
        entities: Vec<UnifiedEntity>,
        pre_serialized: Option<Vec<Vec<u8>>>,
    ) -> Result<(Vec<EntityId>, Option<StoreWalAction>), StoreError> {
        let collection = Self::canonical_collection(collection);
        self.validate_bulk_insert_entities(collection, &entities)?;
        let ids = manager.bulk_insert_preserving_sequence(entities)?;
        super::commit::note_deferred_insert(collection, &ids);
        self.announced_rows_arrived(collection, ids.len());
        let immutable_base = self.immutable_paged_base()?;
        let needs_btree =
            !Self::deferred_store_wal_capture_active() && !immutable_base && self.pager.is_some();
        if needs_btree {
            if let Some(records) = pre_serialized.as_ref() {
                let keys: Vec<[u8; 8]> = ids.iter().map(|id| id.raw().to_be_bytes()).collect();
                let values: Vec<&[u8]> = records.iter().map(Vec::as_slice).collect();
                self.bulk_insert_btree_slices(collection, &keys, &values);
            }
        }
        let row_action = pre_serialized.map(|records| StoreWalAction::BulkUpsertEntityRecords {
            collection: collection.to_string(),
            records,
        });
        Ok((ids, row_action))
    }
    pub(crate) fn bulk_insert_preframed_staged(
        &self,
        collection: &str,
        manager: &Arc<SegmentManager>,
        entities: Vec<UnifiedEntity>,
        prepared: Option<&super::checkpoint_wal::PreparedBulkWalAction>,
        prevalidated: bool,
    ) -> Result<Vec<EntityId>, StoreError> {
        let collection = Self::canonical_collection(collection);
        if !prevalidated {
            self.validate_bulk_insert_entities(collection, &entities)?;
        }
        let ids = manager.bulk_insert_preserving_sequence(entities)?;
        super::commit::note_deferred_insert(collection, &ids);
        self.announced_rows_arrived(collection, ids.len());
        let immutable_base = self.immutable_paged_base()?;
        let needs_btree =
            !Self::deferred_store_wal_capture_active() && !immutable_base && self.pager.is_some();
        if needs_btree {
            if let Some(prep) = prepared {
                debug_assert_eq!(prep.row_refs.len(), ids.len());
                let bytes = prep.action_bytes();
                let mut keys = Vec::with_capacity(prep.row_refs.len());
                let mut values = Vec::with_capacity(prep.row_refs.len());
                for r in &prep.row_refs {
                    if let Some(slice) = bytes.get(r.offset..r.offset + r.length as usize) {
                        keys.push(r.entity_id.raw().to_be_bytes());
                        values.push(slice);
                    }
                }
                self.bulk_insert_btree_slices(collection, &keys, &values);
            }
        }
        Ok(ids)
    }
    #[allow(clippy::type_complexity)]
    pub(crate) fn bulk_insert_preframed_enqueued(
        &self,
        collection: &str,
        manager: &Arc<SegmentManager>,
        entities: Vec<UnifiedEntity>,
        prepared: Option<super::checkpoint_wal::PreparedBulkWalAction>,
    ) -> Result<
        (
            Vec<EntityId>,
            Option<(
                super::commit::PendingResultCacheAppend,
                Option<super::checkpoint_wal::PreparedBulkWalAction>,
            )>,
        ),
        StoreError,
    > {
        let collection = Self::canonical_collection(collection);
        self.validate_bulk_insert_entities(collection, &entities)?;
        let publication = self.lock_publication_for_collection(collection);
        let ids = manager.bulk_insert_preserving_sequence(entities)?;
        super::commit::note_deferred_insert(collection, &ids);
        self.announced_rows_arrived(collection, ids.len());
        let immutable_base = self.immutable_paged_base()?;
        let needs_btree =
            !Self::deferred_store_wal_capture_active() && !immutable_base && self.pager.is_some();
        if needs_btree {
            if let Some(prep) = prepared.as_ref() {
                let bytes = prep.action_bytes();
                let mut keys = Vec::with_capacity(prep.row_refs.len());
                let mut values = Vec::with_capacity(prep.row_refs.len());
                for r in &prep.row_refs {
                    if let Some(slice) = bytes.get(r.offset..r.offset + r.length as usize) {
                        keys.push(r.entity_id.raw().to_be_bytes());
                        values.push(slice);
                    }
                }
                self.bulk_insert_btree_slices(collection, &keys, &values);
            }
        }
        let Some(prep) = prepared else {
            return Ok((ids, None));
        };
        let track = self.config.resident_memory_bytes_max.is_some() || immutable_base;
        match self.enqueue_preframed_grouped_action(&prep, track) {
            Ok(Some(pending)) => {
                drop(publication);
                let embedded_fallback = self.config.embedded_wal_path.is_some().then_some(prep);
                Ok((ids, Some((pending, embedded_fallback))))
            }
            Ok(None) => {
                let res = self.finish_preframed_paged_write(&prep, track);
                if let Err(error) = res {
                    for id in &ids {
                        let _ = self.apply_replayed_action(
                            &StoreWalAction::DeleteEntityRecord {
                                collection: collection.to_string(),
                                entity_id: id.raw(),
                            },
                            true,
                        );
                    }
                    return Err(error);
                }
                Ok((ids, None))
            }
            Err(error) => {
                for id in &ids {
                    let _ = self.apply_replayed_action(
                        &StoreWalAction::DeleteEntityRecord {
                            collection: collection.to_string(),
                            entity_id: id.raw(),
                        },
                        true,
                    );
                }
                Err(error)
            }
        }
    }
    pub(crate) fn complete_preframed_batch_commit(
        &self,
        collection: &str,
        ids: &[EntityId],
        mut pending: super::commit::PendingResultCacheAppend,
        embedded_fallback: Option<super::checkpoint_wal::PreparedBulkWalAction>,
    ) -> Result<(), StoreError> {
        let collection = Self::canonical_collection(collection);
        let res = self.complete_preframed_grouped_action(&mut pending, embedded_fallback.as_ref());
        drop(pending);
        if let Err(error) = res {
            let _rollback_publication = self.vault_publication_lock.lock();
            for id in ids {
                let _ = self.apply_replayed_action(
                    &StoreWalAction::DeleteEntityRecord {
                        collection: collection.to_string(),
                        entity_id: id.raw(),
                    },
                    true,
                );
            }
            return Err(error);
        }
        Ok(())
    }
    pub(crate) fn remove_refused_rows(&self, collection: &str, ids: &[EntityId]) {
        let _publication = self.vault_publication_lock.lock();
        for id in ids {
            let deletion = StoreWalAction::DeleteEntityRecord {
                collection: collection.to_string(),
                entity_id: id.raw(),
            };
            if let Err(error) = self.apply_replayed_action(&deletion, true) {
                tracing::error!(%error, collection, %id, "a refused row stays in memory");
            }
        }
    }
    pub fn insert_auto(
        &self,
        collection: &str,
        entity: UnifiedEntity,
    ) -> Result<EntityId, StoreError> {
        self.insert_auto_with_metadata(collection, entity, None)
    }
    pub fn insert_auto_with_metadata(
        &self,
        collection: &str,
        entity: UnifiedEntity,
        metadata: Option<Metadata>,
    ) -> Result<EntityId, StoreError> {
        let (id, mut pending) =
            self.insert_auto_enqueued_with_metadata(collection, None, entity, metadata)?;
        if let Some((mut wal_pending, actions, unversioned_before)) = pending.take() {
            if let Err(error) = self.complete_grouped_actions(&mut wal_pending, &actions) {
                let _publication = self.vault_publication_lock.lock();
                self.apply_replayed_action(
                    &StoreWalAction::DeleteEntityRecord {
                        collection: Self::canonical_collection(collection).to_string(),
                        entity_id: id.raw(),
                    },
                    true,
                )?;
                return Err(error);
            }
            if let Some((manager, before)) = unversioned_before {
                self.note_paged_insert(
                    Self::canonical_collection(collection),
                    &manager,
                    &before,
                    id,
                );
            }
        }
        Ok(id)
    }
    #[allow(clippy::type_complexity)]
    pub(crate) fn insert_auto_enqueued(
        &self,
        collection: &str,
        entity: UnifiedEntity,
    ) -> Result<
        (
            EntityId,
            Option<(
                super::commit::PendingResultCacheAppend,
                Vec<StoreWalAction>,
                Option<(Arc<SegmentManager>, Vec<(u64, u64)>)>,
            )>,
        ),
        StoreError,
    > {
        self.insert_auto_enqueued_with_metadata(collection, None, entity, None)
    }
    #[allow(clippy::type_complexity)]
    pub(crate) fn insert_auto_enqueued_with_manager(
        &self,
        collection: &str,
        manager: &Arc<SegmentManager>,
        entity: UnifiedEntity,
    ) -> Result<
        (
            EntityId,
            Option<(
                super::commit::PendingResultCacheAppend,
                Vec<StoreWalAction>,
                Option<(Arc<SegmentManager>, Vec<(u64, u64)>)>,
            )>,
        ),
        StoreError,
    > {
        self.insert_auto_enqueued_with_metadata(collection, Some(manager), entity, None)
    }
    #[allow(clippy::type_complexity)]
    fn insert_auto_enqueued_with_metadata(
        &self,
        collection: &str,
        cached_manager: Option<&Arc<SegmentManager>>,
        entity: UnifiedEntity,
        metadata: Option<Metadata>,
    ) -> Result<
        (
            EntityId,
            Option<(
                super::commit::PendingResultCacheAppend,
                Vec<StoreWalAction>,
                Option<(Arc<SegmentManager>, Vec<(u64, u64)>)>,
            )>,
        ),
        StoreError,
    > {
        let metadata = metadata.filter(|m| !m.fields.is_empty());
        let collection = Self::canonical_collection(collection);
        super::config_keys::validate_config_entity(collection, &entity)?;
        self.ensure_entity_format_supported(&entity)?;
        super::secret_guard::ensure_protected(collection, &entity)?;
        let mut publication = Some(self.lock_publication_for_collection(collection));
        let owned_manager;
        let manager: &Arc<SegmentManager> = match cached_manager {
            Some(mgr) => mgr,
            None => {
                owned_manager = self.get_or_create_collection(collection);
                &owned_manager
            }
        };
        let mut entity = entity;
        entity.canonicalize_system_collection_names();
        if entity.id.raw() == 0 {
            entity.id = self.next_entity_id();
        } else {
            self.register_entity_id(entity.id);
        }
        if let EntityKind::TableRow { ref mut row_id, .. } = entity.kind {
            if *row_id == 0 {
                *row_id = manager.next_row_id();
            } else {
                manager.register_row_id(*row_id);
            }
        }
        entity.ensure_table_logical_id();
        self.ensure_commit_hlc(&mut entity);
        let graph_node_label: Option<String> = if let EntityKind::GraphNode(ref node) = entity.kind
        {
            Some(node.label.clone())
        } else {
            None
        };
        self.resident
            .context_index
            .index_entity(collection, &entity);
        let persist_record = self.pager.is_some() || self.config.embedded_wal_path.is_some();
        if self.config.auto_index_refs {
            self.index_cross_refs(&entity, collection)?;
        }
        let paged_btree = if persist_record
            && !Self::deferred_store_wal_capture_active()
            && !self.immutable_paged_base()?
        {
            self.get_or_create_btree(collection)
        } else {
            None
        };
        let persist_fence = paged_btree
            .as_ref()
            .map(|_| self.btree_indices.read_recursive());
        let before = paged_btree.as_ref().map(|_| manager.checkpoint_revisions());
        let unversioned = entity.xmin == 0 && entity.xmax == 0;
        let format_version = self.format_version();
        let (id, serialized_record) = if persist_record {
            let (id, rec) = manager.insert_and_map(entity, |stored| {
                Self::serialize_entity_record(stored, metadata.as_ref(), format_version)
            })?;
            (id, Some(rec))
        } else {
            (manager.insert(entity)?, None)
        };
        super::commit::note_deferred_insert(collection, &[id]);
        if let Some(metadata) = metadata {
            manager.set_metadata(id, metadata)?;
        }
        if let Some(ref label) = graph_node_label {
            self.update_graph_label_index(collection, label, id);
        }
        let mut registry_dirty = false;
        if let (Some(btree), Some(record)) = (paged_btree.as_ref(), serialized_record.as_ref()) {
            let root_before = btree.root_page_id();
            let key = id.raw().to_be_bytes();
            btree.insert(&key, record).map_err(|e| {
                StoreError::Io(std::io::Error::other(format!(
                    "B-tree insert error while inserting '{collection}'/{id}: {e}"
                )))
            })?;
            registry_dirty = root_before != btree.root_page_id();
        }
        drop(persist_fence);
        if self.pager.is_some() || self.config.embedded_wal_path.is_some() {
            let actions = serialized_record
                .map(|record| {
                    vec![StoreWalAction::UpsertEntityRecord {
                        collection: collection.to_string(),
                        record,
                    }]
                })
                .unwrap_or_default();
            if registry_dirty {
                self.mark_paged_registry_dirty();
            }
            match self.enqueue_grouped_actions(&actions) {
                Ok(Some(pending)) => {
                    drop(publication.take());
                    let unversioned_before = (unversioned
                        && !Self::deferred_store_wal_capture_active())
                    .then(|| before.map(|b| (Arc::clone(manager), b)))
                    .flatten();
                    return Ok((id, Some((pending, actions, unversioned_before))));
                }
                Ok(None) => {
                    if let Err(error) = self.finish_paged_write(actions) {
                        debug_assert!(self.vault_publication_lock.is_owned_by_current_thread());
                        self.apply_replayed_action(
                            &StoreWalAction::DeleteEntityRecord {
                                collection: collection.to_string(),
                                entity_id: id.raw(),
                            },
                            true,
                        )?;
                        return Err(error);
                    }
                }
                Err(error) => {
                    debug_assert!(self.vault_publication_lock.is_owned_by_current_thread());
                    self.apply_replayed_action(
                        &StoreWalAction::DeleteEntityRecord {
                            collection: collection.to_string(),
                            entity_id: id.raw(),
                        },
                        true,
                    )?;
                    return Err(error);
                }
            }
        } else {
            self.note_in_memory_result_mutation(collection)?;
        }
        if unversioned && !Self::deferred_store_wal_capture_active() {
            if let Some(before) = before {
                self.note_paged_insert(collection, manager, &before, id);
            }
        }
        Ok((id, None))
    }
    pub(crate) fn insert_auto_staged(
        &self,
        collection: &str,
        entity: UnifiedEntity,
    ) -> Result<(EntityId, Option<StoreWalAction>, Option<Vec<u8>>), StoreError> {
        let collection = Self::canonical_collection(collection);
        super::config_keys::validate_config_entity(collection, &entity)?;
        self.ensure_entity_format_supported(&entity)?;
        super::secret_guard::ensure_protected(collection, &entity)?;
        let _publication = self.vault_publication_lock.lock();
        let manager = self.get_or_create_collection(collection);
        let mut entity = entity;
        entity.canonicalize_system_collection_names();
        if entity.id.raw() == 0 {
            entity.id = self.next_entity_id();
        } else {
            self.register_entity_id(entity.id);
        }
        if let EntityKind::TableRow { ref mut row_id, .. } = entity.kind {
            if *row_id == 0 {
                *row_id = manager.next_row_id();
            } else {
                manager.register_row_id(*row_id);
            }
        }
        entity.ensure_table_logical_id();
        self.ensure_commit_hlc(&mut entity);
        let graph_node_label: Option<String> = if let EntityKind::GraphNode(ref node) = entity.kind
        {
            Some(node.label.clone())
        } else {
            None
        };
        self.resident
            .context_index
            .index_entity(collection, &entity);
        let persist_record = self.pager.is_some() || self.config.embedded_wal_path.is_some();
        if self.config.auto_index_refs {
            self.index_cross_refs(&entity, collection)?;
        }
        let paged_btree = if persist_record
            && !Self::deferred_store_wal_capture_active()
            && !self.immutable_paged_base()?
        {
            self.get_or_create_btree(collection)
        } else {
            None
        };
        let persist_fence = paged_btree
            .as_ref()
            .map(|_| self.btree_indices.read_recursive());
        let format_version = self.format_version();
        let (id, serialized_record, entity_bytes) = if persist_record {
            let (id, (rec, ent_bytes)) = manager.insert_and_map(entity, |stored| {
                (
                    Self::serialize_entity_record(stored, None, format_version),
                    Self::serialize_entity(stored, format_version),
                )
            })?;
            (id, Some(rec), Some(ent_bytes))
        } else {
            let (id, ent_bytes) = manager.insert_and_map(entity, |stored| {
                Self::serialize_entity(stored, format_version)
            })?;
            (id, None, Some(ent_bytes))
        };
        super::commit::note_deferred_insert(collection, &[id]);
        if let Some(ref label) = graph_node_label {
            self.update_graph_label_index(collection, label, id);
        }
        let mut registry_dirty = false;
        if let (Some(btree), Some(record)) = (paged_btree.as_ref(), serialized_record.as_ref()) {
            let root_before = btree.root_page_id();
            let key = id.raw().to_be_bytes();
            btree.insert(&key, record).map_err(|e| {
                StoreError::Io(std::io::Error::other(format!(
                    "B-tree insert error while inserting '{collection}'/{id}: {e}"
                )))
            })?;
            registry_dirty = root_before != btree.root_page_id();
        }
        drop(persist_fence);
        if registry_dirty {
            self.mark_paged_registry_dirty();
        }
        let wal_action = if persist_record {
            serialized_record.map(|record| StoreWalAction::UpsertEntityRecord {
                collection: collection.to_string(),
                record,
            })
        } else {
            self.note_in_memory_result_mutation(collection)?;
            None
        };
        Ok((id, wal_action, entity_bytes))
    }
    pub fn get(&self, collection: &str, id: EntityId) -> Option<UnifiedEntity> {
        self.try_get(collection, id, usize::MAX).ok().flatten()
    }
    pub fn try_get(
        &self,
        collection: &str,
        id: EntityId,
        limit_bytes: usize,
    ) -> Result<Option<UnifiedEntity>, StoreError> {
        let Some(manager) = self.get_collection(collection) else {
            return Ok(None);
        };
        manager.try_get(id, limit_bytes)
    }
    pub fn try_get_with_metadata(
        &self,
        collection: &str,
        id: EntityId,
        limit_bytes: usize,
    ) -> Result<Option<(UnifiedEntity, Option<Metadata>)>, StoreError> {
        let Some(manager) = self.get_collection(collection) else {
            return Ok(None);
        };
        if let Some(entity) = manager.get_with(id, |entity| entity.clone()) {
            let metadata = match manager.get_metadata(id) {
                Some(metadata) => Some(metadata),
                None => manager.try_get_metadata(id, limit_bytes)?,
            };
            return Ok(Some((entity, metadata)));
        }
        Ok(manager
            .try_get_cold_with_metadata(id, limit_bytes)?
            .map(|(entity, metadata, _rev)| (entity, metadata)))
    }
    pub fn get_table_row_by_logical_id(
        &self,
        collection: &str,
        logical_id: EntityId,
    ) -> Option<UnifiedEntity> {
        if let Some(entity) = self.get(collection, logical_id) {
            if matches!(entity.kind, EntityKind::TableRow { .. })
                && entity.logical_id() == logical_id
                && entity.xmax == 0
            {
                return Some(entity);
            }
        }
        let manager = self.get_collection(collection)?;
        if let Some(entity) = manager.hinted_live_row_version(logical_id) {
            return Some(entity);
        }
        let mut matches = manager.query_all(|entity| {
            matches!(entity.kind, EntityKind::TableRow { .. }) && entity.logical_id() == logical_id
        });
        let selected = matches
            .iter()
            .find(|entity| entity.xmax == 0)
            .cloned()
            .or_else(|| matches.pop());
        Self::remember_scanned_live_row_version(&manager, logical_id, selected.as_ref());
        selected
    }
    fn remember_scanned_live_row_version(
        manager: &SegmentManager,
        logical_id: EntityId,
        selected: Option<&UnifiedEntity>,
    ) {
        if let Some(entity) = selected {
            if entity.id != logical_id && entity.xmax == 0 && entity.branch_version().is_none() {
                manager.remember_live_row_version(logical_id, entity.id);
            }
        }
    }
    pub fn table_row_versions_by_logical_id(
        &self,
        collection: &str,
        logical_id: EntityId,
    ) -> Vec<UnifiedEntity> {
        self.resident
            .table_row_versions_by_logical_id(collection, logical_id)
    }
    pub(crate) fn try_for_each_table_row_version(
        &self,
        collection: &str,
        logical_id: EntityId,
        visit: impl FnMut(&UnifiedEntity) -> bool,
    ) -> Result<(), StoreError> {
        self.try_for_each_version_of_rows(collection, |row| row == logical_id, visit)
    }
    pub(crate) fn try_for_each_version_of_rows(
        &self,
        collection: &str,
        wanted: impl Fn(EntityId) -> bool,
        mut visit: impl FnMut(&UnifiedEntity) -> bool,
    ) -> Result<(), StoreError> {
        let Some(manager) = self.get_collection(collection) else {
            return Ok(());
        };
        #[cfg(test)]
        ROW_VERSION_WALKS.with(|walks| walks.set(walks.get() + 1));
        let mut walked = Vec::new();
        let result = manager.try_for_each_entity(usize::MAX, |entity| {
            if !matches!(entity.kind, EntityKind::TableRow { .. }) {
                return true;
            }
            let row = entity.logical_id();
            let live_elsewhere =
                entity.id != row && entity.xmax == 0 && entity.branch_version().is_none();
            if !wanted(row) {
                if live_elsewhere && walked.len() < SegmentManager::WALKED_LIVE_ROW_VERSIONS_MAX {
                    walked.push((row, entity.id));
                }
                return true;
            }
            if live_elsewhere {
                manager.remember_live_row_version(row, entity.id);
            }
            visit(entity)
        });
        manager.remember_walked_live_row_versions(walked);
        result
    }
    fn vcs_never_used(&self) -> bool {
        self.get_collection(crate::application::vcs_collections::SETTINGS)
            .is_none_or(|settings| settings.identity_counters().0 <= 1)
    }
    pub(crate) fn try_superseded_open_versions(
        &self,
        collection: &str,
        is_aborted: impl Fn(u64) -> bool,
    ) -> Result<Vec<UnifiedEntity>, StoreError> {
        if self.single_versions.lock().contains(collection) || !self.vcs_never_used() {
            return Ok(Vec::new());
        }
        let Some(manager) = self.get_collection(collection) else {
            return Ok(Vec::new());
        };
        #[cfg(test)]
        ROW_VERSION_WALKS.with(|walks| walks.set(walks.get() + 1));
        let is_open = |entity: &UnifiedEntity| {
            matches!(entity.kind, EntityKind::TableRow { .. })
                && entity.branch_version().is_none()
                && (entity.xmax == 0 || is_aborted(entity.xmax))
                && !is_aborted(entity.xmin)
        };
        let mut rows = roaring::RoaringTreemap::new();
        let mut doubled = std::collections::HashSet::new();
        let mut walked = Vec::new();
        manager.try_for_each_entity(usize::MAX, |entity| {
            if is_open(entity) {
                let row = entity.logical_id();
                if !rows.insert(row.raw()) {
                    doubled.insert(row);
                }
                if entity.id != row
                    && entity.xmax == 0
                    && walked.len() < SegmentManager::WALKED_LIVE_ROW_VERSIONS_MAX
                {
                    walked.push((row, entity.id));
                }
            }
            true
        })?;
        manager.remember_walked_live_row_versions(walked);
        let mut candidates = HashMap::<EntityId, std::collections::BTreeSet<EntityId>>::new();
        if !doubled.is_empty() {
            manager.try_for_each_entity(usize::MAX, |entity| {
                if is_open(entity) && doubled.contains(&entity.logical_id()) {
                    candidates
                        .entry(entity.logical_id())
                        .or_default()
                        .insert(entity.id);
                }
                true
            })?;
        }
        let mut superseded = Vec::new();
        for (row, ids) in candidates {
            let mut open = Vec::with_capacity(ids.len());
            for id in ids {
                open.extend(manager.try_get(id, usize::MAX)?.filter(is_open));
            }
            open.sort_unstable_by_key(|entity| (entity.xmin, entity.id));
            if open.len() > 1 {
                if let Some(newest) = open.pop() {
                    manager.remember_live_row_version(row, newest.id);
                }
                superseded.append(&mut open);
            }
        }
        if superseded.is_empty() {
            self.single_versions.lock().insert(collection.to_string());
        }
        Ok(superseded)
    }
    pub(crate) fn try_live_table_row_head(
        &self,
        collection: &str,
        logical_id: EntityId,
    ) -> Result<Option<UnifiedEntity>, StoreError> {
        if !self.vcs_never_used() {
            return Ok(None);
        }
        let Some(manager) = self.get_collection(collection) else {
            return Ok(None);
        };
        if let Some(entity) = manager.try_get(logical_id, usize::MAX)? {
            if matches!(entity.kind, EntityKind::TableRow { .. })
                && entity.logical_id() == logical_id
                && entity.xmax == 0
                && entity.branch_version().is_none()
            {
                return Ok(Some(entity));
            }
        }
        manager.try_hinted_live_row_version(logical_id, usize::MAX)
    }
    pub(crate) fn try_live_table_row_at(
        &self,
        collection: &str,
        physical_id: EntityId,
        logical_id: EntityId,
    ) -> Result<Option<UnifiedEntity>, StoreError> {
        if !self.vcs_never_used() {
            return Ok(None);
        }
        Ok(self
            .try_get(collection, physical_id, usize::MAX)?
            .filter(|entity| {
                matches!(entity.kind, EntityKind::TableRow { .. })
                    && entity.logical_id() == logical_id
                    && entity.xmax == 0
                    && entity.branch_version().is_none()
            }))
    }
    pub(crate) fn try_get_table_row_by_logical_id(
        &self,
        collection: &str,
        logical_id: EntityId,
    ) -> Result<Option<UnifiedEntity>, StoreError> {
        let Some(manager) = self.get_collection(collection) else {
            return Ok(None);
        };
        if let Some(entity) = manager.try_get(logical_id, usize::MAX)? {
            if matches!(entity.kind, EntityKind::TableRow { .. })
                && entity.logical_id() == logical_id
                && entity.xmax == 0
            {
                return Ok(Some(entity));
            }
        }
        if let Some(entity) = manager.try_hinted_live_row_version(logical_id, usize::MAX)? {
            return Ok(Some(entity));
        }
        let mut selected = None;
        self.try_for_each_table_row_version(collection, logical_id, |entity| {
            selected = Some(entity.clone());
            entity.xmax != 0
        })?;
        manager.restore_owned_row_schemas(selected.iter_mut());
        Self::remember_scanned_live_row_version(&manager, logical_id, selected.as_ref());
        Ok(selected)
    }
    pub fn vacuum_mvcc_history(
        &self,
        collection: &str,
        cutoff_xid: u64,
    ) -> Result<MvccVacuumStats, StoreError> {
        self.vacuum_mvcc_history_inner(collection, cutoff_xid, false)
    }
    pub(crate) fn vacuum_mvcc_history_for_full_compaction(
        &self,
        collection: &str,
        cutoff_xid: u64,
    ) -> Result<MvccVacuumStats, StoreError> {
        self.vacuum_mvcc_history_inner(collection, cutoff_xid, self.pager.is_some())
    }
    fn vacuum_mvcc_history_inner(
        &self,
        collection: &str,
        cutoff_xid: u64,
        defer_paged_btree_rebuild: bool,
    ) -> Result<MvccVacuumStats, StoreError> {
        let manager = self
            .get_collection(collection)
            .ok_or_else(|| StoreError::CollectionNotFound(collection.to_string()))?;
        let mut logical: Vec<u64> = Vec::new();
        manager.for_each_entity(|entity| {
            if matches!(entity.kind, EntityKind::TableRow { .. }) && entity.xmax != 0 {
                logical.push(entity.logical_id().raw());
            }
            true
        });
        if logical.is_empty() {
            return Ok(MvccVacuumStats::default());
        }
        let trims = !manager.has_backing() && logical.len() >= DELETE_AND_FREE_ROWS / 5;
        if trims {
            crate::runtime::release_unused_pages_now(0, 0);
        }
        logical.sort_unstable();
        logical.dedup();
        let mut has_live = vec![false; logical.len()];
        let mut max_xmin = vec![0u64; logical.len()];
        manager.for_each_entity(|entity| {
            if !matches!(entity.kind, EntityKind::TableRow { .. }) {
                return true;
            }
            if let Ok(at) = logical.binary_search(&entity.logical_id().raw()) {
                has_live[at] |= entity.xmax == 0;
                max_xmin[at] = max_xmin[at].max(entity.xmin);
            }
            true
        });
        let mut stats = MvccVacuumStats::default();
        let mut reclaim_ids = Vec::with_capacity(logical.len());
        manager.for_each_entity(|entity| {
            if !matches!(entity.kind, EntityKind::TableRow { .. }) || entity.xmax == 0 {
                return true;
            }
            stats.scanned_versions += 1;
            let (has_live_version, max_xmin) = logical
                .binary_search(&entity.logical_id().raw())
                .map_or((false, entity.xmin), |at| (has_live[at], max_xmin[at]));
            let is_delete_tombstone = !has_live_version && entity.xmin == max_xmin;
            if entity.xmax < cutoff_xid {
                stats.reclaimed_versions += 1;
                if is_delete_tombstone {
                    stats.reclaimed_tombstones += 1;
                } else {
                    stats.reclaimed_history_versions += 1;
                }
                reclaim_ids.push(entity.id);
            } else {
                stats.retained_versions += 1;
                if is_delete_tombstone {
                    stats.retained_tombstones += 1;
                } else {
                    stats.retained_history_versions += 1;
                }
            }
            true
        });
        drop((logical, has_live, max_xmin));
        if trims {
            crate::runtime::release_unused_pages_now(0, 0);
        }
        if !manager.has_backing() && !defer_paged_btree_rebuild {
            for ids in reclaim_ids.chunks(DELETE_AND_FREE_ROWS) {
                self.delete_batch(collection, ids)?;
                manager.free_deleted_rows(false, || {
                    if trims {
                        crate::runtime::release_unused_pages_now(0, 0);
                    }
                });
            }
        } else if !reclaim_ids.is_empty() {
            if defer_paged_btree_rebuild {
                self.delete_batch_deferring_paged_btree(collection, &reclaim_ids)?;
            } else {
                self.delete_batch(collection, &reclaim_ids)?;
            }
        }
        Ok(stats)
    }
    pub(crate) fn install_versioned_table_row_update(
        &self,
        collection: &str,
        old_version: UnifiedEntity,
        new_version: UnifiedEntity,
        metadata: Option<&Metadata>,
    ) -> Result<(), StoreError> {
        if let Some((mut pending, actions)) = self.install_versioned_table_row_update_enqueued(
            collection,
            old_version,
            new_version,
            metadata,
        )? {
            self.complete_grouped_actions(&mut pending, &actions)?;
        }
        Ok(())
    }
    pub(crate) fn install_versioned_table_row_update_enqueued(
        &self,
        collection: &str,
        old_version: UnifiedEntity,
        new_version: UnifiedEntity,
        metadata: Option<&Metadata>,
    ) -> Result<Option<(super::commit::PendingResultCacheAppend, Vec<StoreWalAction>)>, StoreError>
    {
        self.install_versioned_table_row_update_enqueued_with_cold_hint(
            collection,
            old_version,
            new_version,
            metadata,
            None,
        )
    }
    pub(crate) fn install_versioned_table_row_update_enqueued_with_cold_hint(
        &self,
        collection: &str,
        mut old_version: UnifiedEntity,
        mut new_version: UnifiedEntity,
        metadata: Option<&Metadata>,
        cold_old_hint: Option<(Option<Metadata>, u64)>,
    ) -> Result<Option<(super::commit::PendingResultCacheAppend, Vec<StoreWalAction>)>, StoreError>
    {
        super::config_keys::validate_config_entity(collection, &new_version)?;
        self.ensure_entity_replicable(&new_version)?;
        super::secret_guard::ensure_update_protected(collection, &old_version, &new_version)?;
        new_version.clear_delete_hlc();
        if self.should_stamp_write_hlc()
            || old_version.commit_hlc().is_some()
            || new_version.commit_hlc().is_some()
        {
            let prev_commit = old_version.commit_hlc();
            let update_hlc = match new_version.commit_hlc() {
                Some(ts) if prev_commit.is_none_or(|prev| ts > prev) => {
                    self.observe_write_hlc(ts);
                    ts
                }
                _ => {
                    let mut ts = self.next_write_hlc();
                    if let Some(prev) = prev_commit {
                        if ts <= prev {
                            ts = prev.next_logical().unwrap_or_else(|| {
                                reddb_engine::hlc::HlcTimestamp::new(
                                    prev.physical_ms.saturating_add(1),
                                    0,
                                )
                            });
                            self.observe_write_hlc(ts);
                        }
                    }
                    new_version.set_commit_hlc(ts);
                    ts
                }
            };
            if old_version.xmax != 0 {
                old_version.set_delete_hlc(update_hlc);
            }
        }
        let manager = self
            .get_collection(collection)
            .ok_or_else(|| StoreError::CollectionNotFound(collection.to_string()))?;
        let old_id = old_version.id;
        let new_id = new_version.id;
        let (cold_meta_for_old, cold_backing_rev) = match cold_old_hint {
            Some((cold_meta, rev)) => (cold_meta, Some(rev)),
            None => (None, None),
        };
        let inherited_metadata = metadata
            .cloned()
            .or_else(|| cold_meta_for_old.clone())
            .or_else(|| manager.get_metadata(old_id));
        self.resident.entity_cache.remove(old_id.raw());
        self.resident.entity_cache.remove(new_id.raw());
        if let Some(rev) = cold_backing_rev {
            manager.update_replacing_backed(old_version, cold_meta_for_old, rev)?;
        } else {
            manager.update(old_version)?;
        }
        #[cfg(test)]
        if let Some(hook) = self.test_versioned_update_after_old.lock().clone() {
            hook();
        }
        #[cfg(test)]
        if self
            .test_fail_versioned_update_phase
            .compare_exchange(1, 0, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
        {
            return Err(StoreError::Io(std::io::Error::other(
                "injected update failure after old version",
            )));
        }
        self.resident.context_index.remove_entity(old_id);
        self.register_entity_id(new_version.id);
        if let EntityKind::TableRow { ref mut row_id, .. } = new_version.kind {
            if *row_id == 0 {
                *row_id = manager.next_row_id();
            } else {
                manager.register_row_id(*row_id);
            }
        }
        new_version.ensure_table_logical_id();
        let needs_post_insert_entity = self
            .resident
            .context_index
            .is_collection_enabled(collection)
            || self.config.auto_index_refs;
        if needs_post_insert_entity {
            manager.insert(new_version.clone())?;
        } else {
            manager.insert(new_version)?;
            // Dummy binding won't be accessed below because `needs_post_insert_entity` is false.
            #[cfg(test)]
            if self
                .test_fail_versioned_update_phase
                .compare_exchange(2, 0, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                return Err(StoreError::Io(std::io::Error::other(
                    "injected update failure after new version",
                )));
            }
            let has_new_metadata = if let Some(metadata) = inherited_metadata {
                manager.set_metadata(new_id, metadata)?;
                true
            } else {
                false
            };
            let persist_record = self.pager.is_some()
                || self.config.embedded_wal_path.is_some()
                || Self::deferred_store_wal_capture_active();
            if !persist_record {
                if !self.is_read_only() {
                    self.full_compact_clean.store(false, Ordering::Release);
                    self.note_in_memory_result_mutation(collection)?;
                }
                return Ok(None);
            }
            let old_metadata = manager.get_metadata(old_id);
            let new_metadata = if has_new_metadata {
                manager.get_metadata(new_id)
            } else {
                None
            };
            let fv = self.format_version();
            let records = vec![
                manager
                    .get_with(old_id, |entity| {
                        Self::serialize_entity_record(entity, old_metadata.as_ref(), fv)
                    })
                    .ok_or(StoreError::EntityNotFound(old_id))?,
                manager
                    .get_with(new_id, |entity| {
                        Self::serialize_entity_record(entity, new_metadata.as_ref(), fv)
                    })
                    .ok_or(StoreError::EntityNotFound(new_id))?,
            ];
            let actions = vec![StoreWalAction::BulkUpsertEntityRecords {
                collection: collection.to_string(),
                records,
            }];
            if let Some(pending) = self.enqueue_grouped_actions_with_projection(&actions, true)? {
                return Ok(Some((pending, actions)));
            }
            self.finish_paged_write_for_projection(actions, true)?;
            return Ok(None);
        }
        #[cfg(test)]
        if self
            .test_fail_versioned_update_phase
            .compare_exchange(2, 0, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
        {
            return Err(StoreError::Io(std::io::Error::other(
                "injected update failure after new version",
            )));
        }
        let has_new_metadata = if let Some(metadata) = inherited_metadata {
            manager.set_metadata(new_id, metadata)?;
            true
        } else {
            false
        };
        self.resident
            .context_index
            .index_entity(collection, &new_version);
        if self.config.auto_index_refs {
            self.index_cross_refs(&new_version, collection)?;
        }
        let persist_record = self.pager.is_some()
            || self.config.embedded_wal_path.is_some()
            || Self::deferred_store_wal_capture_active();
        if !persist_record {
            if !self.is_read_only() {
                self.full_compact_clean.store(false, Ordering::Release);
                self.note_in_memory_result_mutation(collection)?;
            }
            return Ok(None);
        }
        let old_metadata = manager.get_metadata(old_id);
        let new_metadata = if has_new_metadata {
            manager.get_metadata(new_id)
        } else {
            None
        };
        let fv = self.format_version();
        let records = vec![
            manager
                .get_with(old_id, |entity| {
                    Self::serialize_entity_record(entity, old_metadata.as_ref(), fv)
                })
                .ok_or(StoreError::EntityNotFound(old_id))?,
            manager
                .get_with(new_id, |entity| {
                    Self::serialize_entity_record(entity, new_metadata.as_ref(), fv)
                })
                .ok_or(StoreError::EntityNotFound(new_id))?,
        ];
        let actions = vec![StoreWalAction::BulkUpsertEntityRecords {
            collection: collection.to_string(),
            records,
        }];
        if let Some(pending) = self.enqueue_grouped_actions_with_projection(&actions, true)? {
            return Ok(Some((pending, actions)));
        }
        self.finish_paged_write_for_projection(actions, true)?;
        Ok(None)
    }
    pub fn get_batch(&self, collection: &str, ids: &[EntityId]) -> Vec<Option<UnifiedEntity>> {
        match self.get_collection(collection) {
            Some(manager) => manager.get_many(ids),
            None => vec![None; ids.len()],
        }
    }
    pub fn try_get_batch(
        &self,
        collection: &str,
        ids: &[EntityId],
        read_bytes_max: usize,
    ) -> Result<Vec<Option<UnifiedEntity>>, StoreError> {
        match self.get_collection(collection) {
            Some(manager) => manager.try_get_many(ids, read_bytes_max),
            None => Ok(vec![None; ids.len()]),
        }
    }
    pub fn get_any(&self, id: EntityId) -> Option<(String, UnifiedEntity)> {
        self.resident.get_any(id)
    }
    pub fn entity_cache_hit_rate(&self) -> Option<f64> {
        self.resident.entity_cache_hit_rate()
    }
    pub fn entity_cache_stats(&self) -> super::super::entity_cache::EntityCacheStats {
        self.resident.entity_cache_stats()
    }
    pub fn delete(&self, collection: &str, id: EntityId) -> Result<bool, StoreError> {
        let collection = Self::canonical_collection(collection);
        let publication = self.lock_publication_for_collection(collection);
        self.resident.entity_cache.remove(id.raw());
        let manager = self
            .get_collection(collection)
            .ok_or_else(|| StoreError::CollectionNotFound(collection.to_string()))?;
        let deleted = manager.delete(id)?;
        if !deleted {
            return Ok(false);
        }
        let mut registry_dirty = false;
        if self.pager.is_some() && !self.is_read_only() && !self.immutable_paged_base()? {
            let btree_indices = self.btree_indices.read();
            if let Some(btree) = btree_indices.get(collection) {
                let root_before = btree.root_page_id();
                let key = id.raw().to_be_bytes();
                let _ = btree.delete(&key);
                registry_dirty = root_before != btree.root_page_id();
            }
        }
        self.unindex_cross_refs(id)?;
        self.remove_from_graph_label_index(collection, id);
        if registry_dirty {
            self.mark_paged_registry_dirty();
        }
        let actions = [StoreWalAction::DeleteEntityRecord {
            collection: collection.to_string(),
            entity_id: id.raw(),
        }];
        if let Some(mut pending) = self.enqueue_grouped_actions(&actions)? {
            drop(publication);
            self.complete_grouped_actions(&mut pending, &actions)?;
        } else {
            self.finish_paged_write(actions)?;
        }
        Ok(true)
    }
    pub fn delete_batch(
        &self,
        collection: &str,
        ids: &[EntityId],
    ) -> Result<Vec<EntityId>, StoreError> {
        self.delete_batch_waiting(collection, ids, None)
    }
    pub(crate) fn delete_all_rows(
        &self,
        collection: &str,
        ids: &[EntityId],
    ) -> Result<Vec<EntityId>, StoreError> {
        let manager = self
            .get_collection(collection)
            .ok_or_else(|| StoreError::CollectionNotFound(collection.to_string()))?;
        if manager.has_backing() {
            return self.delete_batch(collection, ids);
        }
        let mut deleted = Vec::with_capacity(ids.len());
        for ids in ids.chunks(DELETE_AND_FREE_ROWS) {
            deleted.extend(self.delete_batch(collection, ids)?);
            manager.free_deleted_rows(true, || {});
            if ids.len() == DELETE_AND_FREE_ROWS {
                crate::runtime::release_unused_pages_now(0, 0);
            }
        }
        Ok(deleted)
    }
    pub(crate) fn log_row_removal(&self, collection: &str, id: EntityId) -> Result<(), StoreError> {
        self.finish_paged_write([StoreWalAction::DeleteEntityRecord {
            collection: collection.to_string(),
            entity_id: id.raw(),
        }])
    }
    pub(crate) fn forget_rows(&self, collection: &str, ids: &[EntityId]) -> Result<(), StoreError> {
        let _publication = self.vault_publication_lock.lock();
        let capture =
            (!Self::deferred_store_wal_capture_active()).then(|| StoreWalCaptureGuard::begin(None));
        let removed = self.delete_batch(collection, ids);
        if let Some(capture) = capture {
            let _ = capture.finish();
        }
        self.confirm_removals_logged_elsewhere(collection, &removed?);
        Ok(())
    }
    pub(crate) fn confirm_removals_logged_elsewhere(&self, collection: &str, removed: &[EntityId]) {
        if self.config.resident_memory_bytes_max.is_some()
            && self.commit.is_some()
            && self.config.embedded_wal_path.is_none()
        {
            if let Some(manager) = self.get_collection(collection) {
                manager.confirm_logged_removals(removed);
            }
        }
    }
    pub(crate) fn delete_batch_between_walks(
        &self,
        collection: &str,
        ids: &[EntityId],
    ) -> Result<Vec<EntityId>, StoreError> {
        self.delete_batch_waiting(
            collection,
            ids,
            Some(super::mvcc_reclaim::MAINTENANCE_WALK_WAIT),
        )
    }
    fn delete_batch_waiting(
        &self,
        collection: &str,
        ids: &[EntityId],
        between_walks: Option<std::time::Duration>,
    ) -> Result<Vec<EntityId>, StoreError> {
        self.delete_batch_inner(collection, ids, between_walks, false)
    }
    fn delete_batch_deferring_paged_btree(
        &self,
        collection: &str,
        ids: &[EntityId],
    ) -> Result<Vec<EntityId>, StoreError> {
        self.delete_batch_inner(collection, ids, None, true)
    }
    fn delete_batch_inner(
        &self,
        collection: &str,
        ids: &[EntityId],
        between_walks: Option<std::time::Duration>,
        defer_paged_btree_rebuild: bool,
    ) -> Result<Vec<EntityId>, StoreError> {
        let collection = Self::canonical_collection(collection);
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let _publication = self.vault_publication_lock.lock();
        self.resident
            .entity_cache
            .remove_many(ids.iter().map(|id| id.raw()));
        let manager = self
            .get_collection(collection)
            .ok_or_else(|| StoreError::CollectionNotFound(collection.to_string()))?;
        let before = self.pager.as_ref().map(|_| manager.checkpoint_revisions());
        let deleted_ids = match between_walks {
            Some(wait) => manager.delete_batch_between_walks(ids, wait)?,
            None => manager.delete_batch(ids)?,
        };
        if deleted_ids.is_empty() {
            return Ok(deleted_ids);
        }
        let mut registry_dirty = false;
        let mut updated_tree = false;
        if !defer_paged_btree_rebuild
            && self.pager.is_some()
            && !self.is_read_only()
            && !self.immutable_paged_base()?
        {
            let btree_indices = self.btree_indices.read();
            if let Some(btree) = btree_indices.get(collection) {
                updated_tree = true;
                let root_before = btree.root_page_id();
                for id in &deleted_ids {
                    let key = id.raw().to_be_bytes();
                    updated_tree &= btree.delete(&key).is_ok();
                }
                registry_dirty = root_before != btree.root_page_id();
            }
        }
        self.unindex_cross_refs_batch(&deleted_ids)?;
        self.remove_from_graph_label_index_batch(collection, &deleted_ids);
        if registry_dirty {
            self.mark_paged_registry_dirty();
        }
        let actions = if deleted_ids.len() == 1 {
            vec![StoreWalAction::DeleteEntityRecord {
                collection: collection.to_string(),
                entity_id: deleted_ids[0].raw(),
            }]
        } else {
            vec![StoreWalAction::BulkDeleteEntityRecords {
                collection: collection.to_string(),
                entity_ids: deleted_ids.iter().map(|id| id.raw()).collect(),
            }]
        };
        self.finish_paged_write(actions)?;
        if self.config.resident_memory_bytes_max.is_some()
            && self.commit.is_some()
            && self.config.embedded_wal_path.is_none()
            && !self.is_read_only()
            && !Self::deferred_store_wal_capture_active()
        {
            manager.confirm_logged_removals(&deleted_ids);
        }
        if updated_tree {
            if Self::note_deferred_paged_registry_flush() {
            } else if !Self::deferred_store_wal_capture_active() {
                self.flush_paged_registry()?;
            }
        }
        if !defer_paged_btree_rebuild {
            if let Some(before) = before {
                if updated_tree || self.project_resident_gc(collection, &deleted_ids)? {
                    self.note_paged_delete(collection, &manager, &before, &deleted_ids);
                }
            }
        }
        Ok(deleted_ids)
    }
    pub(crate) fn with_deferred_paged_registry_flush<T>(&self, f: impl FnOnce() -> T) -> (T, bool) {
        struct Reset {
            prev_depth: u32,
            prev_needed: bool,
        }
        impl Drop for Reset {
            fn drop(&mut self) {
                DEFER_PAGED_REGISTRY_FLUSH.with(|s| {
                    let (_, needed) = s.get();
                    s.set((self.prev_depth, self.prev_needed || needed));
                });
            }
        }
        let (prev_depth, prev_needed) = DEFER_PAGED_REGISTRY_FLUSH.with(|s| {
            let prev = s.get();
            s.set((prev.0.saturating_add(1), false));
            prev
        });
        let _guard = Reset {
            prev_depth,
            prev_needed,
        };
        let out = f();
        let needed = DEFER_PAGED_REGISTRY_FLUSH.with(|s| s.get().1);
        (out, needed)
    }
    fn note_deferred_paged_registry_flush() -> bool {
        DEFER_PAGED_REGISTRY_FLUSH.with(|s| {
            let (depth, _) = s.get();
            if depth > 0 {
                s.set((depth, true));
                true
            } else {
                false
            }
        })
    }
    pub fn set_metadata(
        &self,
        collection: &str,
        id: EntityId,
        metadata: Metadata,
    ) -> Result<(), StoreError> {
        let manager = self
            .get_collection(collection)
            .ok_or_else(|| StoreError::CollectionNotFound(collection.to_string()))?;
        manager.set_metadata(id, metadata)?;
        if let Some(entity) = manager.get(id) {
            self.persist_entities_to_pager(collection, std::slice::from_ref(&entity))?;
        }
        Ok(())
    }
    pub fn get_metadata(&self, collection: &str, id: EntityId) -> Option<Metadata> {
        self.try_get_metadata(collection, id, usize::MAX)
            .ok()
            .flatten()
    }
    pub fn try_get_metadata(
        &self,
        collection: &str,
        id: EntityId,
        limit_bytes: usize,
    ) -> Result<Option<Metadata>, StoreError> {
        let Some(manager) = self.get_collection(collection) else {
            return Ok(None);
        };
        manager.try_get_metadata(id, limit_bytes)
    }
    pub fn add_cross_ref(
        &self,
        source_collection: &str,
        source_id: EntityId,
        target_collection: &str,
        target_id: EntityId,
        ref_type: RefType,
        weight: f32,
    ) -> Result<(), StoreError> {
        let source_collection = Self::canonical_collection(source_collection);
        let target_collection = Self::canonical_collection(target_collection);
        let registry_dirty = self.resident.add_cross_ref_in_memory(
            source_collection,
            source_id,
            target_collection,
            target_id,
            ref_type,
            weight,
            self.config.max_cross_refs,
            |entity| {
                self.persist_entities_to_pager(source_collection, std::slice::from_ref(entity))
            },
        )?;
        if registry_dirty
            && matches!(
                self.config.durability_mode,
                crate::api::DurabilityMode::Strict
            )
        {
            self.flush_paged_state()?;
        }
        Ok(())
    }
    pub fn get_refs_from(&self, id: EntityId) -> Vec<(EntityId, RefType, String)> {
        self.resident.get_refs_from(id)
    }
    pub fn get_refs_to(&self, id: EntityId) -> Vec<(EntityId, RefType, String)> {
        self.resident.get_refs_to(id)
    }
    pub fn expand_refs(
        &self,
        id: EntityId,
        depth: u32,
        ref_types: Option<&[RefType]>,
    ) -> Vec<(UnifiedEntity, u32, RefType)> {
        let mut results = Vec::new();
        let mut visited = std::collections::HashSet::new();
        visited.insert(id);
        self.expand_refs_recursive(id, depth, ref_types, &mut visited, &mut results, 1);
        results
    }
    fn expand_refs_recursive(
        &self,
        id: EntityId,
        max_depth: u32,
        ref_types: Option<&[RefType]>,
        visited: &mut std::collections::HashSet<EntityId>,
        results: &mut Vec<(UnifiedEntity, u32, RefType)>,
        current_depth: u32,
    ) {
        if current_depth > max_depth {
            return;
        }
        for (target_id, ref_type, target_collection) in self.get_refs_from(id) {
            if visited.contains(&target_id) {
                continue;
            }
            if let Some(types) = ref_types {
                if !types.contains(&ref_type) {
                    continue;
                }
            }
            visited.insert(target_id);
            if let Some(entity) = self.get(&target_collection, target_id) {
                results.push((entity, current_depth, ref_type));
                self.expand_refs_recursive(
                    target_id,
                    max_depth,
                    ref_types,
                    visited,
                    results,
                    current_depth + 1,
                );
            }
        }
    }
    pub(crate) fn index_cross_refs(
        &self,
        entity: &UnifiedEntity,
        collection: &str,
    ) -> Result<(), StoreError> {
        self.resident.index_cross_refs(entity, collection)
    }
    pub(crate) fn unindex_cross_refs(&self, id: EntityId) -> Result<(), StoreError> {
        self.resident.unindex_cross_refs(id)
    }
    pub(crate) fn unindex_cross_refs_batch(&self, ids: &[EntityId]) -> Result<(), StoreError> {
        self.resident.unindex_cross_refs_batch(ids)
    }
    pub fn unindex_cross_refs_fast_path_hits(&self) -> u64 {
        self.resident.unindex_cross_refs_fast_path_hits()
    }
    pub(crate) fn for_each_stored_row(
        &self,
        manager: &SegmentManager,
        mut visit: impl FnMut(&UnifiedEntity, Option<Metadata>) -> bool,
    ) -> Result<(), StoreError> {
        let publication = self.vault_publication_lock.lock();
        let Some(rows) = manager.try_paged_physical_cursor()? else {
            manager.for_each_entity_with_metadata_in_id_order(visit);
            return Ok(());
        };
        drop(publication);
        for row in rows {
            let (entity, metadata) = row?;
            if !visit(&entity, metadata) {
                break;
            }
        }
        Ok(())
    }
    pub fn query_all<F>(&self, filter: F) -> Vec<(String, UnifiedEntity)>
    where
        F: Fn(&UnifiedEntity) -> bool + Clone + Send + Sync,
    {
        self.resident.query_all(filter)
    }
    pub fn scan<F>(
        &self,
        snapshot: Option<&crate::runtime::impl_core::SnapshotContext>,
        filter: F,
    ) -> Vec<(String, UnifiedEntity)>
    where
        F: Fn(&UnifiedEntity) -> bool + Clone + Send + Sync,
    {
        self.resident.scan(snapshot, filter)
    }
    pub fn filter_metadata_all(
        &self,
        filters: &[(String, MetadataFilter)],
    ) -> Vec<(String, EntityId)> {
        self.resident.filter_metadata_all(filters)
    }
    pub fn stats(&self) -> StoreStats {
        let pairs: Vec<(String, Arc<SegmentManager>)> = {
            let collections = self.resident.collections.read();
            collections
                .iter()
                .map(|(name, mgr)| (name.clone(), Arc::clone(mgr)))
                .collect()
        };
        let mut stats = StoreStats {
            collection_count: pairs.len(),
            ..Default::default()
        };
        for (name, manager) in &pairs {
            let manager_stats = manager.stats();
            stats.total_entities += manager_stats.total_entities;
            stats.total_memory_bytes += manager_stats.total_memory_bytes;
            stats.total_memory_bytes += manager.checkpoint_tracking_bytes();
            stats.collections.insert(name.clone(), manager_stats);
        }
        stats.total_memory_bytes += self.checkpoint_durable_rows.read().memory_bytes();
        stats.total_memory_bytes += self
            .checkpoint_versions
            .read()
            .values()
            .filter_map(|version| version.deferred_rows.as_ref())
            .map(|rows| rows.capacity() * std::mem::size_of::<EntityId>())
            .sum::<usize>();
        stats
    }
    pub fn run_maintenance(&self) -> Result<(), StoreError> {
        let collections = self.resident.collections.read();
        for manager in collections.values() {
            manager.run_maintenance()?;
        }
        Ok(())
    }
    pub fn reclaimable_segment_bytes(&self) -> u64 {
        let collections = self.resident.collections.read();
        collections
            .values()
            .map(|manager| manager.reclaimable_bytes())
            .fold(0, u64::saturating_add)
    }
    pub fn pressure_consolidation_tick(&self) -> bool {
        let managers: Vec<_> = self.resident.collections.read().values().cloned().collect();
        let mut advanced = false;
        for manager in &managers {
            advanced |= manager.pressure_consolidation_tick();
        }
        advanced
    }
}

fn flatten_config_json(
    prefix: &str,
    value: &crate::serde_json::Value,
    out: &mut Vec<(String, reddb_types::Value)>,
) {
    use reddb_types::Value;
    match value {
        crate::serde_json::Value::Object(map) => {
            for (k, v) in map {
                let key = if prefix.is_empty() {
                    k.clone()
                } else {
                    format!("{prefix}.{k}")
                };
                flatten_config_json(&key, v, out);
            }
        }
        crate::serde_json::Value::String(s) => {
            out.push((prefix.to_string(), Value::text(s.clone())));
        }
        crate::serde_json::Value::Integer(n) => {
            out.push((prefix.to_string(), Value::Integer(*n)));
        }
        crate::serde_json::Value::Number(n) => {
            if n.fract().abs() < f64::EPSILON {
                out.push((prefix.to_string(), Value::UnsignedInteger(*n as u64)));
            } else {
                out.push((prefix.to_string(), Value::Float(*n)));
            }
        }
        crate::serde_json::Value::Decimal(n) => {
            out.push((prefix.to_string(), Value::DecimalText(n.clone())));
        }
        crate::serde_json::Value::Bool(b) => {
            out.push((prefix.to_string(), Value::Boolean(*b)));
        }
        crate::serde_json::Value::Null => {
            out.push((prefix.to_string(), Value::Null));
        }
        crate::serde_json::Value::Array(_) => {
            let json_str = crate::serde_json::to_string(value).unwrap_or_default();
            out.push((prefix.to_string(), Value::text(json_str)));
        }
    }
}
