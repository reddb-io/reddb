use super::*;

thread_local! {
    static DEFER_PAGED_REGISTRY_FLUSH: std::cell::Cell<(u32, bool)> =
        const { std::cell::Cell::new((0, false)) };
    #[cfg(test)]
    static PROGRESS_READ_WAIT: std::cell::Cell<Option<std::sync::mpsc::Sender<()>>> =
        const { std::cell::Cell::new(None) };
}

#[cfg(test)]
thread_local! {
    /// How often this thread read a whole collection for the versions of one row.
    pub(crate) static ROW_VERSION_WALKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Rows deleted before the memory of their segments is given back.
const DELETE_AND_FREE_ROWS: usize = if cfg!(test) { 100 } else { 50_000 };

impl UnifiedStore {
    pub(crate) fn canonical_collection(name: &str) -> &str {
        reddb_engine::storage::system_collection_names::canonical_or_self(name)
    }

    /// Fail closed BEFORE any in-memory or WAL mutation when persisting an
    /// entity that requires a newer native entity codec than this store's
    /// persisted `format_version` (`B-88a`, e.g. `TimeSeriesData.fields` on a
    /// legacy `< V12` database).
    /// Set the largest entity this server accepts as a primary; zero removes
    /// the limit.
    pub(crate) fn set_replicated_entity_limit(&self, bytes: usize) {
        self.replicated_entity_limit
            .store(bytes, std::sync::atomic::Ordering::Release);
    }

    /// Refuse an entity whose replication record would not fit in one gRPC
    /// message. Once stored, such an entity would stop every replica. Callers
    /// check before they change anything.
    pub(crate) fn ensure_entity_replicable(
        &self,
        entity: &UnifiedEntity,
    ) -> Result<(), StoreError> {
        let limit_bytes = self
            .replicated_entity_limit
            .load(std::sync::atomic::Ordering::Acquire);
        // Serialize only what is already near the limit in memory.
        if limit_bytes == 0
            || crate::storage::unified::memory_size::entity_bytes(entity) <= limit_bytes / 2
        {
            return Ok(());
        }
        // Internal collections are not sent to replicas row by row.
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

    /// Checks every new entity before it is stored.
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

    /// Vault versions are WAL-backed in memory until a committed checkpoint.
    /// Preparing a commit must not dirty pager pages: eviction or an auth
    /// flush could otherwise persist a version before its WAL batch exists.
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
        self.persist_entities_impl(collection, entities, /* skip_btree= */ false)
    }

    /// Same as `persist_entities_to_pager` but takes `&[&UnifiedEntity]` so
    /// callers that already hold references (SQL UPDATE fast path) don't
    /// have to clone a `Vec<UnifiedEntity>` just to satisfy the signature.
    pub(crate) fn persist_entity_refs_to_pager(
        &self,
        collection: &str,
        entities: &[&UnifiedEntity],
    ) -> Result<(), StoreError> {
        self.persist_entity_refs_impl(collection, entities, /* skip_btree= */ false)
    }

    /// Reference-taking WAL-only variant — see
    /// `persist_entities_to_pager_wal_only` for semantics.
    pub(crate) fn persist_entity_refs_to_pager_wal_only(
        &self,
        collection: &str,
        entities: &[&UnifiedEntity],
    ) -> Result<(), StoreError> {
        self.persist_entity_refs_impl(collection, entities, /* skip_btree= */ true)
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
        serialized.sort_by(|a, b| a.0.cmp(&b.0));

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

    /// PG-HOT-like UPDATE persist: emit the WAL record so the update
    /// survives a crash, but skip the in-line B-tree upsert. Reads
    /// continue to see the new entity because `manager.get()` prefers
    /// the segment over the B-tree; WAL replay re-applies the upsert
    /// to the B-tree on recovery so the two views converge before
    /// any stale B-tree page can be surfaced.
    ///
    /// Safe to use only when the caller has already updated the
    /// segment in-place (so live reads see the new value). Cuts out
    /// the dominant cost of single-row UPDATEs: per-entity serialize
    /// + leaf descent + page decompress / compress / write_page.
    pub(crate) fn persist_entities_to_pager_wal_only(
        &self,
        collection: &str,
        entities: &[UnifiedEntity],
    ) -> Result<(), StoreError> {
        self.persist_entities_impl(collection, entities, /* skip_btree= */ true)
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
        // u64 IDs encoded as big-endian — lex order = numeric order.
        serialized.sort_by(|a, b| a.0.cmp(&b.0));

        if let Some(pager) = &self.pager {
            let mut btree_indices = self.btree_indices.write();
            let btree = btree_indices
                .entry(collection.to_string())
                .or_insert_with(|| Arc::new(BTree::new(Arc::clone(pager))));
            let root_before = btree.root_page_id();

            // Walks each distinct leaf once, applies all in-place overwrites
            // that belong there under one read+write. Keys that miss or grow
            // fall back to the per-key `upsert` path internally.
            btree.upsert_batch_sorted(&serialized).map_err(|e| {
                StoreError::Io(std::io::Error::other(format!("B-tree upsert error: {}", e)))
            })?;
            let root_after = btree.root_page_id();
            drop(btree_indices);
            if root_before != root_after {
                self.mark_paged_registry_dirty();
            }
        }
        // One WAL action covering the whole bulk.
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

    /// Persist a compact MVCC bulk tombstone stamp (`BulkStampXmax`) carrying
    /// only `(stamp, branch_epoch, entity_ids)` instead of full row payloads.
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

    /// Insert a label→entity_id mapping into the graph label index.
    pub(crate) fn update_graph_label_index(
        &self,
        collection: &str,
        label: &str,
        entity_id: EntityId,
    ) {
        self.resident
            .update_graph_label_index(collection, label, entity_id)
    }

    /// Remove a specific entity_id from the graph label index (called on delete).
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

    /// Look up entity IDs for a graph node label across all collections.
    pub fn lookup_graph_nodes_by_label(&self, label: &str) -> Vec<EntityId> {
        self.resident.lookup_graph_nodes_by_label(label)
    }

    /// Look up entity IDs for a graph node label scoped to a single collection.
    pub fn lookup_graph_nodes_by_label_in(&self, collection: &str, label: &str) -> Vec<EntityId> {
        self.resident
            .lookup_graph_nodes_by_label_in(collection, label)
    }

    pub fn create_collection(&self, name: impl Into<String>) -> Result<(), StoreError> {
        let name = reddb_engine::storage::system_collection_names::canonical_owned(name.into());
        // Serialize collection identity changes with catalog/WAL publication.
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

    /// Get or create a collection
    pub fn get_or_create_collection(&self, name: impl Into<String>) -> Arc<SegmentManager> {
        self.resident.get_or_create_collection(
            reddb_engine::storage::system_collection_names::canonical_owned(name.into()),
            &self.config.manager_config,
        )
    }

    /// Get a collection
    pub fn get_collection(&self, name: &str) -> Option<Arc<SegmentManager>> {
        self.resident
            .get_collection(Self::canonical_collection(name))
    }

    /// Get the context index for cross-structure search.
    pub fn context_index(&self) -> &ContextIndex {
        self.resident.context_index()
    }

    /// Drain WAL-replayed `VectorInsert` records for `collection`
    /// (issue #694). Returns `None` when nothing was captured at open
    /// time (in-memory mode, fresh database, or non-turbo collection).
    /// One-shot: the caller owns the records after this call, the
    /// store's internal buffer is cleared for that collection.
    pub fn take_replayed_turbo_inserts(&self, collection: &str) -> Option<Vec<(u64, Vec<f32>)>> {
        let mut map = self.replayed_turbo_inserts.lock();
        map.remove(Self::canonical_collection(collection))
    }

    /// A stored row holds the whole state of its sketch, so changes before it
    /// in the log must not be added to it again.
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

    /// Set multiple config KV pairs at once from a JSON tree.
    /// Keys are flattened with dot-notation: `{"a":{"b":1}}` → `a.b = 1`.
    ///
    /// `red.config` is last-writer-wins (ADR 0014): each write replaces the
    /// key's earlier rows. Appending instead grew the store on every boot,
    /// since boot re-seeds keys such as `system.*`.
    pub fn set_config_tree(&self, prefix: &str, json: &crate::serde_json::Value) -> usize {
        // Historical best-effort adapter. Authoritative callers propagate the
        // result of try_set_config_tree instead of ignoring failed persistence.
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

    /// Storage control documents are isolated from application CONFIG reads.
    pub fn try_set_storage_metadata(
        &self,
        key: &str,
        value: &crate::serde_json::Value,
    ) -> Result<usize, StoreError> {
        self.try_set_key_value_tree("red.storage.metadata", key, value, None)
    }

    /// Store a typed `Value` (such as binary `Value::Blob` with automatic C3
    /// TOAST compression) under `red.storage.metadata`.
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

    /// A reserved SQL identity range is a control write. Its values are
    /// consumed even if the statement inserting them is rolled back.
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

    /// The counter `key` was compared with its rows after `event`.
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

    /// Record how far this node has applied one cluster range, or `None` when
    /// that is about to become unknown. Inside a WAL capture the position
    /// joins the group of the batch that reached it.
    ///
    /// Preserves any previously persisted `committed_lsn` watermark (clamped to
    /// `cursor.lsn`) so legacy callers updating `RangeCursor` never regress or
    /// erase durable commit watermarks.
    pub(crate) fn stage_range_cursor(
        &self,
        collection: &str,
        range_id: u64,
        cursor: Option<RangeCursor>,
    ) -> Result<(), StoreError> {
        self.stage_range_cursor_inner(collection, range_id, cursor.map(|cursor| (cursor, None)))
    }

    /// Stage a cluster range cursor together with an explicit durable
    /// `committed_lsn` watermark (clamped to `cursor.lsn`) using the v2 binary
    /// codec (`0x00`/`0x01` when `committed_lsn == 0`, `0x02`/`0x03` otherwise).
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

    /// Monotonically advance the persisted `committed_lsn` watermark for an
    /// existing range cursor, clamping to `cursor.lsn` and refusing to regress.
    /// Returns the resulting durable `committed_lsn` (`0` if no cursor exists).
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
                                        columns: Vec::new(),
                                        named: Some(Box::new(
                                            [
                                                ("key".to_string(), reddb_types::Value::text(key)),
                                                ("value".to_string(), value),
                                            ]
                                            .into_iter()
                                            .collect(),
                                        )),
                                        schema: None,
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
        // Populate O(1) cursor EntityId cache for subsequent in-place updates.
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

    /// Publish replica config keys and an optional relay manifest in one durable write.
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
        let result = self.publish_control_rows(rows, replay_wal);
        self.config_reads.write().values.clear();
        result
    }

    /// Binary-native variant of [`Self::publish_replica_control_with_wal`]
    /// storing raw `Value::Blob` metadata entries (automatic C3 TOAST zstd
    /// compression, zero hex bloat) updated in place with the replica cursor
    /// and replayed user rows inside a single WAL `fdatasync`.
    pub(crate) fn publish_replica_control_values_with_wal(
        &self,
        metadata: &[(&str, reddb_types::Value)],
        config: &crate::serde_json::Value,
        replay_wal: DeferredStoreWalActions,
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
        let result = self.publish_control_rows(rows, replay_wal);
        self.config_reads.write().values.clear();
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

    pub(super) fn try_set_key_value_pairs(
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
        // Existing rows per key, with the value each one holds.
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
            // Rewriting a key with the value it already holds is a no-op.
            // Boot re-seeds the same config every time, and each write is a
            // durable WAL append with its own fsync.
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
                    columns: Vec::new(),
                    named: Some(Box::new(
                        [
                            ("key".to_string(), reddb_types::Value::text(key)),
                            ("value".to_string(), value),
                        ]
                        .into_iter()
                        .collect(),
                    )),
                    schema: None,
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
            // When updating a single existing control/cursor row inside an
            // active deferred WAL capture (e.g. hot-mirror `stage_range_cursor`),
            // update the existing EntityId in place so we emit ONE WAL-only
            // upsert instead of INSERT + DELETE + B-tree tombstone churn.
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
                        self.config_reads.write().values.clear();
                    }
                    saved += 1;
                    continue;
                }
            }
            // Insert before removing multiple old rows: a failure in between
            // leaves a duplicate that readers resolve to the newest row.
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

    /// Read a single config value from `red.config` by dot-notation key.
    /// When a key has several rows the newest one wins, like every other
    /// `red.config` reader.
    pub fn get_config(&self, key: &str) -> Option<reddb_types::Value> {
        // Historical best-effort adapter; bootstrap and authoritative runtime
        // callers use try_get_config so a fault cannot become a default value.
        self.try_get_config(key).ok().flatten()
    }

    #[cfg(test)]
    pub(crate) fn observe_replication_read_wait(&self, tx: std::sync::mpsc::Sender<()>) {
        assert!(PROGRESS_READ_WAIT.replace(Some(tx)).is_none());
    }

    pub fn try_get_config(&self, key: &str) -> Result<Option<reddb_types::Value>, StoreError> {
        super::config_keys::validate_config_key(key)?;
        // These keys can be staged together before their durable publication.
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
        // Sampled before the read: a write that lands meanwhile moves the
        // stamp, so the value stored under the old one is dropped next time.
        let current_stamp = || {
            (
                Arc::as_ptr(&manager) as usize,
                manager.backing_root_page(),
                manager.backing_read_bytes_max(),
                manager.count(),
                manager.checkpoint_revisions(),
            )
        };
        let stamp = current_stamp();
        {
            let cached = self.config_reads.read();
            if cached.stamp.as_ref() == Some(&stamp) {
                if let Some(value) = cached.values.get(key) {
                    return Ok(value.clone());
                }
            }
        }
        // Every statement reads settings, and a large one holds the publication
        // lock to its end. So this read does not wait for that lock: it keeps the
        // rows on disk as they are, and the stamp tells whether a row in memory
        // changed meanwhile.
        let read = Self::newest_with_key(&manager, key).ok();
        let entity = match read.filter(|_| current_stamp() == stamp) {
            Some(entity) => entity,
            None => self.try_get_key_value_entity("red.config", key)?,
        };
        let value = entity.and_then(Self::key_value_of);
        let mut cached = self.config_reads.write();
        if cached.stamp.as_ref() != Some(&stamp) {
            cached.values.clear();
            cached.stamp = Some(stamp);
        }
        cached.values.insert(key.to_string(), value.clone());
        Ok(value)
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

    /// Refuse the database before recovery writes to it, if one of its
    /// collections has a model this version can't read.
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

    /// Replace the opaque store-level auxiliary metadata blob. Persisted
    /// inside the binary dump (store format V10+); see the `aux_metadata`
    /// field. RedDB uses it to carry collection contracts through the
    /// single-file artifact.
    pub fn set_aux_metadata(&self, bytes: Vec<u8>) {
        self.resident.set_aux_metadata(bytes)
    }

    /// Persist single-file contracts through the same commit fence as rows.
    /// Memory-only stores retain the same auxiliary snapshot behavior.
    ///
    /// They are the contracts of every session, so they never wait for the
    /// `COMMIT` of one, see [`Self::outside_deferred_capture`].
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

    /// The new bytes are in memory before `write` puts them into the log. A
    /// full log ends with a snapshot of the memory instead of the entry, which
    /// then has to have them. The caller holds the publication lock.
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

    /// Read the opaque store-level auxiliary metadata blob. Empty when unset.
    pub fn aux_metadata(&self) -> Vec<u8> {
        self.resident.aux_metadata()
    }

    /// List all collections
    pub fn list_collections(&self) -> Vec<String> {
        self.resident.list_collections()
    }

    /// Drop a collection
    pub fn drop_collection(&self, name: &str) -> Result<(), StoreError> {
        let name = Self::canonical_collection(name);
        let _vault_guard = self.vault_publication_lock.lock();
        let manager = {
            let mut collections = self.resident.collections.write();

            collections
                .remove(name)
                .ok_or_else(|| StoreError::CollectionNotFound(name.to_string()))?
        };

        // No copy of the rows: DROP helps a server at its memory limit.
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

    /// Insert an entity into a collection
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
        // Assign per-table sequential row_id if not set
        if let EntityKind::TableRow { ref mut row_id, .. } = entity.kind {
            if *row_id == 0 {
                *row_id = manager.next_row_id();
            } else {
                manager.register_row_id(*row_id);
            }
        }
        entity.ensure_table_logical_id();
        // Capture graph node label before entity is moved into the manager
        let graph_node_label: Option<String> = if let EntityKind::GraphNode(ref node) = entity.kind
        {
            Some(node.label.clone())
        } else {
            None
        };

        let id = manager.insert(entity)?;
        self.register_entity_id(id);

        // Update graph label index for GraphNode entities
        if let Some(ref label) = graph_node_label {
            self.update_graph_label_index(collection, label, id);
        }

        // Captured transactions stay WAL-only until commit; pager flushes must
        // never make an unfinished row durable.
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
                // Ignore duplicate key errors (update scenario)
                let _ = btree.insert(&key, &value);
                registry_dirty = root_before != btree.root_page_id();
            }
        }

        // Index cross-references if enabled
        if self.config.auto_index_refs {
            if let Some(entity) = manager.get(id) {
                self.index_cross_refs(&entity, collection)?;
            }
        }

        // Perf: skip WAL-action construction when the store is
        // pagerless. For in-memory benchmarks this saved another
        // `manager.get(id)` + `serialize_entity_record` per call.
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

    /// Turbo bulk insert — optimized fast path.
    ///
    /// Single lock for the entire batch. Skips bloom filter,
    /// context index, and cross-ref indexing. B-tree writes are batched.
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
        // A transaction can begin after checkpoint visibility is frozen.
        // Fence the entire row batch, including its captured or committed WAL.
        let mut publication = Some(self.lock_publication_for_collection(collection));
        // REDDB_BULK_TIMING=1 prints a per-call breakdown of the bulk
        // insert path to stderr. Off by default — used by the reddb
        // benchmark harness to locate ingest bottlenecks.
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

        // Assign IDs and per-table row_ids before serialization. Bulk
        // insert must follow the same global ID semantics as
        // insert()/insert_auto(). Reserve ID ranges in single fetch_add
        // calls instead of one-per-entity. The overwhelming common case
        // is "every entity comes in with id==0 and kind==TableRow with
        // row_id==0" (the wire bulk insert path). Any entity that
        // already carries an id or row_id falls back to the individual
        // register_* path to preserve those semantics exactly.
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
        }
        let t_assign_ids = t0.map_or(std::time::Duration::ZERO, |t| t.elapsed());

        // Capture graph node labels only when GraphNode entities are present
        // (zero allocation for TableRow batches).
        let graph_labels: Vec<(String, EntityId)> = entities
            .iter()
            .filter_map(|e| match &e.kind {
                EntityKind::GraphNode(node) => Some((node.label.clone(), e.id)),
                _ => None,
            })
            .collect();

        // Move entities into segment before serializing their canonical image:
        // bulk insertion assigns sequence identities used by checkpoint proofs.
        let t0 = trace.then(std::time::Instant::now);
        let ids = manager.bulk_insert(entities)?;
        super::commit::note_deferred_insert(collection, &ids);
        self.announced_rows_arrived(collection, ids.len());
        let t_manager = t0.map_or(std::time::Duration::ZERO, |t| t.elapsed());
        self.register_entity_ids(&ids);

        // Compute `immutable_base` and `skip_btree` BEFORE serializing so
        // WAL-only batches (`serverless` with tree proofs and `embedded`) skip
        // allocating 25k temporary 8-byte key `Vec<u8>`s.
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

        // Serialize for B-tree and WAL from the installed segment rows.
        // `serialize_entity_record` is pure; with `n >= 512` the rayon
        // fan-out amortises dispatch overhead across cores.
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
                // Lock-free contiguous-slice fast path: acquire the growing
                // segment read lock ONCE instead of 2*N cross-core RwLock
                // bounces across Rayon worker threads.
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

        // Update graph label index for bulk-inserted GraphNode entities
        for (label, entity_id) in &graph_labels {
            self.update_graph_label_index(collection, label, *entity_id);
        }

        // Batch B-tree write from pre-serialized data.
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

        // Fold N per-entity `UpsertEntityRecord` actions into one
        // `BulkUpsertEntityRecords`.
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
        // A batch that skipped the published tree reaches it through the next
        // checkpoint, which projects each row from its exact WAL image. The
        // tree is skipped whenever the base is immutable, not only under
        // bounded residency: without the image the checkpoint has neither the
        // rows nor their proof and rebuilds the whole collection.
        //
        // Split-phase WAL unlock: enqueue into the group-commit ring while
        // still fenced by `_publication`, then release `vault_publication_lock`
        // BEFORE waiting on `fdatasync` so concurrent batches and readers never
        // stall behind disk latency.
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
            // Rows are already installed in the resident segment. A failed
            // WAL publication must not leave a successful-looking scan.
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

    /// Parallel-prep split-phase bulk insert (`M-14` Pillar 1A): caller has
    /// already assigned contiguous `entity.id`, `row_id`, `logical_id`, and
    /// `sequence_id` values and pre-serialized WAL records OUTSIDE all locks.
    /// Stage a pre-serialized multi-row batch into the resident segment (and
    /// mutable B-tree when applicable) WITHOUT enqueueing or fsyncing the WAL
    /// yet (`M-07` Part 6B).
    ///
    /// Caller MUST hold `self.vault_publication_lock` continuously from this
    /// call through `RedDBRuntime::enqueue_autocommit_primary_batch_outbox_with_actions`
    /// so user rows and their `RBO1`/`RCB1` replication outbox land atomically
    /// in ONE `.rdb` WAL `TxCommitBatch` and ONE coalesced `fdatasync`.
    pub(crate) fn bulk_insert_preserialized_staged(
        &self,
        collection: &str,
        manager: &Arc<SegmentManager>,
        entities: Vec<UnifiedEntity>,
        pre_serialized: Option<Vec<Vec<u8>>>,
    ) -> Result<(Vec<EntityId>, Option<StoreWalAction>), StoreError> {
        let collection = Self::canonical_collection(collection);
        for entity in &entities {
            self.ensure_entity_format_supported(entity)?;
            super::secret_guard::ensure_protected(collection, entity)?;
        }
        let ids = manager.bulk_insert_preserving_sequence(entities)?;
        super::commit::note_deferred_insert(collection, &ids);
        self.announced_rows_arrived(collection, ids.len());
        let immutable_base = self.immutable_paged_base()?;
        let needs_btree =
            !Self::deferred_store_wal_capture_active() && !immutable_base && self.pager.is_some();

        if needs_btree {
            if let (Some(pager), Some(records)) = (&self.pager, pre_serialized.as_ref()) {
                let batch: Vec<(Vec<u8>, Vec<u8>)> = ids
                    .iter()
                    .zip(records.iter())
                    .map(|(id, rec)| (id.raw().to_be_bytes().to_vec(), rec.clone()))
                    .collect();
                let mut btree_indices = self.btree_indices.write();
                let btree = btree_indices
                    .entry(collection.to_string())
                    .or_insert_with(|| Arc::new(BTree::new(Arc::clone(pager))));
                let root_before = btree.root_page_id();
                let _ = btree.bulk_insert_sorted(&batch);
                if root_before != btree.root_page_id() {
                    self.mark_paged_registry_dirty();
                }
            }
        }

        let row_action = pre_serialized.map(|records| StoreWalAction::BulkUpsertEntityRecords {
            collection: collection.to_string(),
            records,
        });
        Ok((ids, row_action))
    }

    /// Stage and enqueue a pre-serialized, pre-hashed bulk-insert batch (`M-15`
    /// Slice 2) so zero per-row `Vec<u8>` allocations, zero `StoreWalAction`
    /// clones, zero `encode()` copies, and zero payload CRC32 scans occur under
    /// `vault_publication_lock` or the WAL staging mutex.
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
        for entity in &entities {
            self.ensure_entity_format_supported(entity)?;
            super::secret_guard::ensure_protected(collection, entity)?;
        }
        let publication = self.lock_publication_for_collection(collection);
        let ids = manager.bulk_insert_preserving_sequence(entities)?;
        super::commit::note_deferred_insert(collection, &ids);
        self.announced_rows_arrived(collection, ids.len());
        let immutable_base = self.immutable_paged_base()?;
        let needs_btree =
            !Self::deferred_store_wal_capture_active() && !immutable_base && self.pager.is_some();

        if needs_btree {
            if let (Some(pager), Some(prep)) = (&self.pager, prepared.as_ref()) {
                let bytes = prep.action_bytes();
                let batch: Vec<(Vec<u8>, Vec<u8>)> = prep
                    .row_refs
                    .iter()
                    .filter_map(|r| {
                        let slice = bytes.get(r.offset..r.offset + r.length as usize)?;
                        Some((r.entity_id.raw().to_be_bytes().to_vec(), slice.to_vec()))
                    })
                    .collect();
                let mut btree_indices = self.btree_indices.write();
                let btree = btree_indices
                    .entry(collection.to_string())
                    .or_insert_with(|| Arc::new(BTree::new(Arc::clone(pager))));
                let root_before = btree.root_page_id();
                let _ = btree.bulk_insert_sorted(&batch);
                if root_before != btree.root_page_id() {
                    self.mark_paged_registry_dirty();
                }
            }
        }

        let Some(prep) = prepared else {
            return Ok((ids, None));
        };
        let track = self.config.resident_memory_bytes_max.is_some() || immutable_base;
        match self.enqueue_preframed_grouped_action(&prep, track) {
            Ok(Some(pending)) => {
                drop(publication);
                // Paged completions never touch `prep` again, so drop the flat
                // action buffer immediately; Embedded keeps it only for rare
                // WAL-full overflow recovery.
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

    /// Take rows out of memory whose log record was refused.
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

    /// Insert an entity, creating collection if needed
    pub fn insert_auto(
        &self,
        collection: &str,
        entity: UnifiedEntity,
    ) -> Result<EntityId, StoreError> {
        self.insert_auto_with_metadata(collection, entity, None)
    }

    /// Atomically insert an entity together with optional metadata in a single
    /// WAL record and publication fence.
    pub fn insert_auto_with_metadata(
        &self,
        collection: &str,
        entity: UnifiedEntity,
        metadata: Option<Metadata>,
    ) -> Result<EntityId, StoreError> {
        let (id, mut pending) =
            self.insert_auto_enqueued_with_metadata(collection, entity, metadata)?;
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

    /// Split-phase variant of [`Self::insert_auto`] for `WalDurableGrouped`
    /// mode: installs the entity in memory and enqueues its WAL batch under
    /// `vault_publication_lock`, then releases `vault_publication_lock` and
    /// returns the pending durability handle so callers (e.g. `MutationEngine`)
    /// can populate secondary indexes and release collection constraint locks
    /// before awaiting the coalesced group-commit `fsync`.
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
        self.insert_auto_enqueued_with_metadata(collection, entity, None)
    }

    #[allow(clippy::type_complexity)]
    fn insert_auto_enqueued_with_metadata(
        &self,
        collection: &str,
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
        // Include the WAL append in the checkpoint publication fence.
        let mut publication = Some(self.lock_publication_for_collection(collection));
        let manager = self.get_or_create_collection(collection);
        let mut entity = entity;
        entity.canonicalize_system_collection_names();
        if entity.id.raw() == 0 {
            entity.id = self.next_entity_id();
        } else {
            self.register_entity_id(entity.id);
        }
        // Assign per-table sequential row_id if not set
        if let EntityKind::TableRow { ref mut row_id, .. } = entity.kind {
            if *row_id == 0 {
                *row_id = manager.next_row_id();
            } else {
                manager.register_row_id(*row_id);
            }
        }
        entity.ensure_table_logical_id();

        // Capture graph node label before entity is moved into the manager
        let graph_node_label: Option<String> = if let EntityKind::GraphNode(ref node) = entity.kind
        {
            Some(node.label.clone())
        } else {
            None
        };
        // Index into context index before consuming the entity
        self.resident
            .context_index
            .index_entity(collection, &entity);

        // Serialize the canonical segment image after insertion: the segment
        // assigns its sequence identity. Borrow it instead of cloning payloads.
        let persist_record = self.pager.is_some() || self.config.embedded_wal_path.is_some();
        if self.config.auto_index_refs {
            self.index_cross_refs(&entity, collection)?;
        }

        // #2376: `persist()` rebuilds every collection B-tree from the
        // manager under `btree_indices.write()`. Hold the read side from the
        // manager insert through the B-tree insert so a rebuild observes
        // both or neither. Otherwise the rebuild re-inserts this row from the
        // manager and one of the two B-tree inserts fails on a duplicate key,
        // or lands mid-rebuild and tears the tree.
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
        // `register_entity_id` already advances the atomic counter on
        // the allocation path above (`self.next_entity_id()`), so the
        // second call here is a no-op CAS loop on the hot path. Only
        // needed for the caller-supplied-id branch which happens via
        // the `register_entity_id` call on line 573.

        // Update graph label index for GraphNode entities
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

        // Perf: pagerless → skip WAL-action construction (saves a
        // third manager.get + entity serialize per insert). For
        // in-memory runtimes finish_paged_write is a no-op.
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
                    .then(|| before.map(|b| (manager, b)))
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
                self.note_paged_insert(collection, &manager, &before, id);
            }
        }
        Ok((id, None))
    }

    /// Stage a single-row insert in memory and B-tree under the caller's
    /// unbroken `vault_publication_lock` without enqueuing its WAL action yet.
    ///
    /// Used by autocommit Primary replication (`M-07`) to fuse the user data
    /// row and its `RBO1` replication outbox row into ONE atomic `TxCommitBatch`
    /// and ONE coalesced `.rdb` WAL `fdatasync`, while also returning the
    /// serialized entity bytes for CDC so no second store lookup is required.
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

    /// Get an entity from a collection
    ///
    /// Prefers the live SegmentManager view so reads after update/delete observe
    /// the current in-memory state even when the paged B-tree image has not been
    /// refreshed yet. Falls back to the B-tree image for recovery-oriented reads.
    pub fn get(&self, collection: &str, id: EntityId) -> Option<UnifiedEntity> {
        // Historical best-effort adapter. Authoritative host reads use try_get
        // so a failed cold read cannot become a successful "missing" result.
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

    /// Fallible single-probe read of an entity together with its metadata.
    ///
    /// Decodes a cold paged B-tree record once when callers need both the
    /// payload and its metadata (e.g. filtered vector search and RLS).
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

    /// Resolve a table row by stable logical identity.
    ///
    /// Legacy rows use `logical_id == id`, so the physical-id lookup remains
    /// the fast path. Versioned rows may have a different physical id and fall
    /// back to a scan until the history-store/index slices add a dedicated map.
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

    /// Spare the next reader the scan that just found this live version.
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

    /// Reads the collection once for the versions of all rows that `wanted`
    /// accepts.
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
        // The walk passes every row of the collection, not only this one.
        // Hints live in memory, so after a restart every row whose live
        // version sits in the disk base has none: without this, each of them
        // costs its own walk the next time it is resolved.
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
            // The walk just paid for this; spare the next reader.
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

    /// Versions that are still open although their row has a newer open one.
    /// An older fault can have left them, and such a row is visible twice.
    /// Reads the collection once after a start, and again only while it finds
    /// some. The same read fills the hints for `try_live_table_row_head`.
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
            // A writer can replace a row while it is being read, so that both
            // versions look open. The older one was closed first: ask again.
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

    /// Head of a row's version chain without walking the collection: the
    /// physical row itself while it was never replaced, else the hinted live
    /// version. Declined once any collection opted into VCS, where branch
    /// versions of one row can be visible side by side.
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

    /// [`Self::try_live_table_row_head`] for a caller that already knows a
    /// physical version of the row, usually from an index or a scan. `None`
    /// when that version was replaced since; it needs no hint otherwise.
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
        // Preserve the current-row policy: first live version, otherwise the
        // last matching physical version. Retain only one owned candidate.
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

    /// Reclaim dead MVCC history immediately prior to `VACUUM FULL` paged
    /// compaction. Still removes the dead versions from `SegmentManager` and
    /// logs `DeleteEntityRecord`s durably to the WAL, but skips per-key
    /// mutations on the old paged B-tree that `vacuum_full_compact` is about to
    /// rebuild from scratch.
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
        // Only rows with a dead version: VACUUM must also work on a server at
        // its memory limit.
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
        // The DELETE before this can have left a lot of unused memory behind.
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

    /// Variant of [`Self::install_versioned_table_row_update`] that returns a
    /// pending embedded group-commit handle when `WalDurableGrouped` embedded
    /// mode is active, allowing callers to release `vault_publication_lock`
    /// before waiting on the WAL fsync so concurrent writers coalesce.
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

    /// Cold-aware variant of [`Self::install_versioned_table_row_update_enqueued`]
    /// (`B-35c`): when the caller already decoded `old_version` and its
    /// persisted metadata from a pinned backing generation, installs
    /// `old_version` directly via `SegmentManager::update_replacing_backed`
    /// without re-reading the B-tree under `vault_publication_lock`.
    pub(crate) fn install_versioned_table_row_update_enqueued_with_cold_hint(
        &self,
        collection: &str,
        old_version: UnifiedEntity,
        mut new_version: UnifiedEntity,
        metadata: Option<&Metadata>,
        cold_old_hint: Option<(Option<Metadata>, u64)>,
    ) -> Result<Option<(super::commit::PendingResultCacheAppend, Vec<StoreWalAction>)>, StoreError>
    {
        super::config_keys::validate_config_entity(collection, &new_version)?;
        self.ensure_entity_replicable(&new_version)?;
        super::secret_guard::ensure_update_protected(collection, &old_version, &new_version)?;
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
        manager.insert(new_version.clone())?;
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

        let old_metadata = manager.get_metadata(old_id);
        let new_metadata = if has_new_metadata {
            manager.get_metadata(new_id)
        } else {
            None
        };
        let fv = self.format_version();
        // The inserted segment assigns the sequence identity. Persist that
        // canonical image, rather than the caller's pre-insertion clone.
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

    /// Batch-fetch multiple entities from the same collection in minimal lock acquisitions.
    ///
    /// Preferred over N individual `get()` calls in indexed-scan loops (sorted index,
    /// bitmap, hash). Reduces lock acquisitions from N×3 to 2-3 total.
    /// Preserves input order: `result[i]` corresponds to `ids[i]`.
    pub fn get_batch(&self, collection: &str, ids: &[EntityId]) -> Vec<Option<UnifiedEntity>> {
        match self.get_collection(collection) {
            Some(manager) => manager.get_many(ids),
            None => vec![None; ids.len()],
        }
    }

    /// Preserve I/O failures when fetching indexed query candidates.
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

    /// Get an entity from any collection
    pub fn get_any(&self, id: EntityId) -> Option<(String, UnifiedEntity)> {
        self.resident.get_any(id)
    }

    /// Hit rate of the store's entity cache (`get_any` lookups).
    ///
    /// Returns `None` until the cache has served at least one lookup.
    /// Exposed for observability — e.g. dashboards distinguishing graph
    /// workloads (high hit rate) from OLTP DML (≈ 0 % hit rate).
    pub fn entity_cache_hit_rate(&self) -> Option<f64> {
        self.resident.entity_cache_hit_rate()
    }

    /// Snapshot of cache hit / miss / eviction counters and current size.
    pub fn entity_cache_stats(&self) -> super::super::entity_cache::EntityCacheStats {
        self.resident.entity_cache_stats()
    }

    /// Delete an entity
    pub fn delete(&self, collection: &str, id: EntityId) -> Result<bool, StoreError> {
        let collection = Self::canonical_collection(collection);
        let publication = self.lock_publication_for_collection(collection);
        // Invalidate entity cache (read-lock probe; no write lock when cold).
        self.resident.entity_cache.remove(id.raw());
        let manager = self
            .get_collection(collection)
            .ok_or_else(|| StoreError::CollectionNotFound(collection.to_string()))?;

        let deleted = manager.delete(id)?;
        if !deleted {
            return Ok(false);
        }

        // Remove from B-tree index if active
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

        // Remove cross-references
        self.unindex_cross_refs(id)?;

        // Remove from graph label index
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

    /// Delete every row of a collection, a part at a time. A deleted row in
    /// memory keeps its place until the rows around it are moved, and its
    /// deletion needs memory too: TRUNCATE must free some before it goes on.
    /// The caller captures the log records, so it stays one commit.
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

    /// Log the removal of a row that stays in memory until its transaction ends.
    pub(crate) fn log_row_removal(&self, collection: &str, id: EntityId) -> Result<(), StoreError> {
        self.finish_paged_write([StoreWalAction::DeleteEntityRecord {
            collection: collection.to_string(),
            entity_id: id.raw(),
        }])
    }

    /// Take rows out of memory without a log record: COMMIT has written their
    /// removal already, or ROLLBACK means that the log never had them.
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

    /// `removed` left memory while a caller captured the log records, and that
    /// caller has written them. Otherwise the next checkpoint writes the whole
    /// collection again.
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

    /// [`delete_batch`](Self::delete_batch) for maintenance: rows of a
    /// collection that is being walked are left for a later pass instead of
    /// waiting for the walk under the publication fence.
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
        // Physical reclamation must publish its mutation and WAL record under
        // the same fence as checkpoint snapshots and WAL truncation.
        let _publication = self.vault_publication_lock.lock();

        // Sharded invalidation. The bounded LRU's shard write lock is
        // only acquired when the shard actually carries one of these ids,
        // so the bench-typical zero-hit `delete_sequential` workload never
        // takes a write lock here at all.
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
                    // An aborted, never-published row is already absent. Its
                    // durable physical removal also leaves the tree in sync.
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
            // Paced GC must also pace publication: otherwise grouped WAL
            // workloads can retain detached pages until a distant checkpoint.
            // Publish roots and the deferred-page ledger without re-encoding
            // unchanged row payloads. When an enclosing metadata write or
            // batched config seed is about to publish the registry right after
            // this batch, defer instead of issuing a duplicate 14-fsync flush.
            if Self::note_deferred_paged_registry_flush() {
                // Deferred to enclosing publisher.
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

    /// Set metadata for an entity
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

    /// Get metadata for an entity (resident or cold paged backing).
    pub fn get_metadata(&self, collection: &str, id: EntityId) -> Option<Metadata> {
        // Historical best-effort adapter mirroring `Self::get`. Authoritative
        // host reads use `try_get_metadata` so a failed cold read cannot become
        // a successful "missing" result.
        self.try_get_metadata(collection, id, usize::MAX)
            .ok()
            .flatten()
    }

    /// Fallible metadata access for authoritative reads and mutation preimages.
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

    /// Add a cross-reference between entities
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

    /// Get cross-references from an entity
    pub fn get_refs_from(&self, id: EntityId) -> Vec<(EntityId, RefType, String)> {
        self.resident.get_refs_from(id)
    }

    /// Get cross-references to an entity
    pub fn get_refs_to(&self, id: EntityId) -> Vec<(EntityId, RefType, String)> {
        self.resident.get_refs_to(id)
    }

    /// Expand cross-references to get related entities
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

                // Recurse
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

    /// Index cross-references from an entity
    pub(crate) fn index_cross_refs(
        &self,
        entity: &UnifiedEntity,
        collection: &str,
    ) -> Result<(), StoreError> {
        self.resident.index_cross_refs(entity, collection)
    }

    /// Remove cross-references for an entity
    pub(crate) fn unindex_cross_refs(&self, id: EntityId) -> Result<(), StoreError> {
        self.resident.unindex_cross_refs(id)
    }

    pub(crate) fn unindex_cross_refs_batch(&self, ids: &[EntityId]) -> Result<(), StoreError> {
        self.resident.unindex_cross_refs_batch(ids)
    }

    /// Test/observability hook: number of times `unindex_cross_refs_batch`
    /// took the read-only fast path. Used to pin the early-exit in tests
    /// and as a cheap signal in delete-heavy benchmarks.
    pub fn unindex_cross_refs_fast_path_hits(&self) -> u64 {
        self.resident.unindex_cross_refs_fast_path_hits()
    }

    /// Visit every row of a collection with its metadata, on disk and in memory,
    /// old versions included. Writers wait only while the view is taken, not
    /// while a large collection is read from disk.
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

    /// Query across all collections with a filter
    pub fn query_all<F>(&self, filter: F) -> Vec<(String, UnifiedEntity)>
    where
        F: Fn(&UnifiedEntity) -> bool + Clone + Send + Sync,
    {
        self.resident.query_all(filter)
    }

    /// Scan every collection under an explicit MVCC snapshot.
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

    /// Filter by metadata across all collections
    pub fn filter_metadata_all(
        &self,
        filters: &[(String, MetadataFilter)],
    ) -> Vec<(String, EntityId)> {
        self.resident.filter_metadata_all(filters)
    }

    /// Get statistics
    pub fn stats(&self) -> StoreStats {
        // Issue #815 — snapshot the manager handles, drop the `collections`
        // read lock, then gather per-collection stats off the map lock. The
        // readiness probe (via `health()`) walks `stats()`, so holding the
        // store lock across a full-store stats scan was part of the same
        // wedge that froze `/catalog` during a large replica re-apply.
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

    /// Run maintenance on all collections
    pub fn run_maintenance(&self) -> Result<(), StoreError> {
        let collections = self.resident.collections.read();
        for manager in collections.values() {
            manager.run_maintenance()?;
        }
        Ok(())
    }

    /// Bytes pressure consolidation could plausibly return across collections.
    pub fn reclaimable_segment_bytes(&self) -> u64 {
        let collections = self.resident.collections.read();
        collections
            .values()
            .map(|manager| manager.reclaimable_bytes())
            .fold(0, u64::saturating_add)
    }

    /// Advance pressure-triggered consolidation by one paced tick per
    /// collection. Returns true if any collection started or advanced a run.
    pub fn pressure_consolidation_tick(&self) -> bool {
        let managers: Vec<_> = self.resident.collections.read().values().cloned().collect();
        // A plain loop, not `any()`: every collection must receive its tick —
        // short-circuiting on the first advanced run would starve the rest.
        let mut advanced = false;
        for manager in &managers {
            advanced |= manager.pressure_consolidation_tick();
        }
        advanced
    }
}

/// Flatten a JSON value into dot-notation key-value pairs for red.config.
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
