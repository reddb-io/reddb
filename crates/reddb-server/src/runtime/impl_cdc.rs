use super::*;
use crate::application::entity::metadata_to_json;
use crate::replication::cdc::{server_json_to_wire_json, ChangeRecord};
use crate::runtime::impl_core::current_connection_id;
use std::time::{SystemTime, UNIX_EPOCH};

impl RedDBRuntime {
    // Embedded WASM has local CDC but no PostgreSQL publication transport.
    #[cfg(target_family = "wasm")]
    pub(super) fn published_old_key(
        &self,
        _collection: &str,
        _fields: &[(String, reddb_types::Value)],
    ) -> RedDBResult<Option<Vec<(String, String)>>> {
        Ok(None)
    }

    #[cfg(not(target_family = "wasm"))]
    pub(super) fn published_old_key(
        &self,
        collection: &str,
        fields: &[(String, reddb_types::Value)],
    ) -> RedDBResult<Option<Vec<(String, String)>>> {
        if self.primary_replication().is_none() {
            return Ok(None);
        }
        let Some(contract) = self.db().collection_contract_arc(collection) else {
            return Ok(None);
        };
        if contract.pg_publications.is_empty() {
            return Ok(None);
        }
        let table = contract.table_def.as_ref().ok_or_else(|| {
            RedDBError::InvalidOperation(format!(
                "published relation {collection} has no table definition"
            ))
        })?;
        let mut key = Vec::with_capacity(table.primary_key.len());
        for name in &table.primary_key {
            let value = fields
                .iter()
                .find(|(column, _)| column == name)
                .and_then(|(_, value)| crate::wire::postgres::value_to_pg_wire_bytes(value))
                .ok_or_else(|| {
                    RedDBError::InvalidOperation(format!("missing replica identity column {name}"))
                })?;
            key.push((
                name.clone(),
                String::from_utf8(value)
                    .map_err(|error| RedDBError::InvalidOperation(error.to_string()))?,
            ));
        }
        Ok(Some(key))
    }

    pub(super) fn latest_metadata_for(
        &self,
        collection: &str,
        entity_id: u64,
    ) -> Option<reddb_wire::replication::ChangeRecordJsonValue> {
        self.inner
            .db
            .snapshot()
            .store()
            .get_metadata(collection, EntityId::new(entity_id))
            .map(|metadata| server_json_to_wire_json(metadata_to_json(&metadata)))
    }

    /// Repairs an insert or update without its row: the row was read again for
    /// the record, and it was gone or could not be read. A row that provably
    /// doesn't exist becomes a delete. One that exists is added as it is now;
    /// its later changes have records of their own. Otherwise the record stays
    /// as it is and a replica refuses it.
    fn complete_logical_record(&self, record: &mut ChangeRecord) {
        if !record.is_without_row() {
            return;
        }
        let store = self.inner.db.snapshot().store();
        // Under this lock no other write has taken a row away to put it back.
        let _publication = store.vault_publication_lock.lock();
        let row = store
            .get_collection(&record.collection)
            .map_or(Ok(None), |manager| {
                manager.try_get(EntityId::new(record.entity_id), usize::MAX)
            });
        match row {
            // Not finished: the deletion can still be rolled back.
            Ok(Some(row)) if self.snapshot_manager().is_active(row.xmax) => {}
            Ok(Some(row)) => {
                record.entity_bytes =
                    Some(UnifiedStore::serialize_entity(&row, store.format_version()));
                record.metadata = self.latest_metadata_for(&record.collection, record.entity_id);
            }
            Ok(None) => {
                record.operation = crate::replication::cdc::ChangeOperation::Delete;
                record.metadata = None;
            }
            Err(error) => tracing::warn!(
                target: "reddb::replication",
                lsn = record.lsn,
                collection = %record.collection,
                entity_id = record.entity_id,
                %error,
                "a record for the replicas has no row"
            ),
        }
    }

    /// [`Self::complete_logical_record`] for a record from the log, where an
    /// earlier version can have left one. `None`: it is complete.
    pub(crate) fn completed_logical_record_bytes(&self, bytes: &[u8]) -> Option<Vec<u8>> {
        if !ChangeRecord::lacks_row(bytes) {
            return None;
        }
        let mut record = ChangeRecord::decode(bytes).ok()?;
        self.complete_logical_record(&mut record);
        (!record.is_without_row()).then(|| record.encode_compact())
    }

    /// Keep the tenant of rows for the events of their deletion, so that
    /// `/changes` can show it to the users of that tenant. Call it before the
    /// rows leave the store; rows that only got a deletion mark can still be
    /// read afterwards. Free for a table without a tenant column.
    pub(crate) fn note_deleted_tenants(
        &self,
        operation: crate::replication::cdc::ChangeOperation,
        collection: &str,
        ids: &[EntityId],
    ) {
        if operation != crate::replication::cdc::ChangeOperation::Delete
            || !super::rls_injection::rls_is_enabled(self, collection)
        {
            return;
        }
        let Some(column) = self.tenant_column(collection) else {
            return;
        };
        let db = self.inner.db.snapshot();
        let Some(manager) = db.store().get_collection(collection) else {
            return;
        };
        // The feed keeps only the newest events.
        let first = ids.len().saturating_sub(self.inner.cdc.max_size());
        let mut last: Option<Arc<str>> = None;
        let mut rows = Vec::new();
        for id in &ids[first..] {
            // Gone already: the note was made before.
            let Some(entity) = manager.get(*id) else {
                continue;
            };
            let mut tenant = super::query_exec::stored_text(&db, &entity, collection, &column);
            // Most rows of one statement share a tenant: keep its text once.
            if tenant.is_some() && tenant == last {
                tenant.clone_from(&last);
            } else {
                last.clone_from(&tenant);
            }
            rows.push((id.raw(), tenant));
        }
        self.inner.cdc.note_deleted_tenants(collection, rows);
    }

    /// Drop the changes of rows that the caller can't read.
    pub(crate) fn retain_readable_changes(
        &self,
        events: &mut Vec<crate::replication::cdc::ChangeEvent>,
    ) -> RedDBResult<()> {
        self.retain_listable(events, |event| Some(event.collection.as_str()));
        let mut limited: Vec<&str> = events
            .iter()
            .map(|event| event.collection.as_str())
            .collect();
        limited.sort_unstable();
        limited.dedup();
        limited.retain(|collection| super::rls_injection::caller_reads_a_part(self, collection));
        if limited.is_empty() {
            return Ok(());
        }
        // One scope for all: a policy that fails hides the rows it protects.
        let _policies = self.row_policy_scope();
        for collection in limited {
            super::rls_injection::admitted(
                self.prepare_entity_policies(collection, &[reddb_rql::ast::PolicyAction::Select])
                    .map(|_| ()),
            );
        }
        let (snapshot, _retention) = self.native_read_snapshot()?;
        let _snapshot = super::impl_core::CurrentSnapshotGuard::install(snapshot.clone());
        // One row often has several events.
        let mut known = std::collections::HashMap::<(String, u64), bool>::new();
        for event in std::mem::take(events) {
            let readable = if !super::rls_injection::caller_reads_a_part(self, &event.collection) {
                true
            } else if let Some(kv) = &event.kv {
                super::rls_injection::admitted(super::rls_injection::kv_watch_event_passes_rls(
                    self, kv,
                ))
            } else if event.operation == crate::replication::cdc::ChangeOperation::Delete {
                event.tenant.is_some()
                    && event.tenant.as_deref()
                        == super::execution_context::current_tenant().as_deref()
                    && self.only_the_tenant_limits_reads(&event.collection)
            } else {
                let row = (event.collection.clone(), event.entity_id);
                match known.get(&row) {
                    Some(readable) => *readable,
                    None => {
                        let readable = self.changed_row_is_readable(&row.0, row.1, &snapshot)?;
                        known.insert(row, readable);
                        readable
                    }
                }
            };
            if readable {
                events.push(event);
            }
        }
        Ok(())
    }

    /// Test the stored row of an event with the policy. Without a walk through
    /// the collection: a row that isn't found this way is left out.
    fn changed_row_is_readable(
        &self,
        collection: &str,
        id: u64,
        snapshot: &super::impl_core::SnapshotContext,
    ) -> RedDBResult<bool> {
        let store = self.inner.db.snapshot().store();
        let Some(manager) = store.get_collection(collection) else {
            return Ok(false);
        };
        let id = EntityId::new(id);
        let visible = |entity: &UnifiedEntity| {
            super::impl_core::entity_visible_with_context(Some(snapshot), entity)
        };
        let stored = manager.try_get(id, usize::MAX)?;
        let row = stored.as_ref().map_or(id, UnifiedEntity::logical_id);
        let mut entity = stored.filter(visible);
        if entity.is_none() {
            // An `UPDATE` stored the row under another number.
            entity = manager
                .try_hinted_live_row_version(row, usize::MAX)?
                .filter(visible);
        }
        manager.restore_owned_row_schemas(entity.iter_mut());
        match entity {
            Some(entity) => Ok(super::rls_injection::admitted(
                super::rls_injection::entity_passes_rls_action(
                    self,
                    collection,
                    reddb_rql::ast::PolicyAction::Select,
                    &entity,
                ),
            )),
            None => Ok(false),
        }
    }

    /// Emit a CDC record without invalidating the result cache.
    ///
    /// Used by `MutationEngine::append_batch` which calls
    /// `invalidate_result_cache` once for the whole batch before this
    /// loop, avoiding N write-lock acquisitions.
    pub(crate) fn cdc_emit_no_cache_invalidate(
        &self,
        operation: crate::replication::cdc::ChangeOperation,
        collection: &str,
        entity_id: u64,
        entity_kind: &str,
    ) -> RedDBResult<u64> {
        self.note_deleted_tenants(operation, collection, &[EntityId::new(entity_id)]);
        let lsn = self.log_change(operation, collection, entity_kind, entity_id, None);

        // Append to logical WAL replication buffer (if primary mode)
        if self.primary_replication().is_some() {
            let store = self.inner.db.snapshot().store();
            let entity = if operation == crate::replication::cdc::ChangeOperation::Delete {
                None
            } else {
                store.get(collection, EntityId::new(entity_id))
            };
            let mut record = ChangeRecord {
                term: self.current_replication_term(),
                lsn,
                timestamp: SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as u64,
                operation,
                collection: collection.to_string(),
                entity_id,
                entity_kind: entity_kind.to_string(),
                entity_bytes: entity
                    .as_ref()
                    .map(|e| UnifiedStore::serialize_entity(e, store.format_version())),
                metadata: self.latest_metadata_for(collection, entity_id),
                publication: None,
                old_key: None,
                refresh_records: None,
                range_id: None,
                ownership_epoch: None,
            };
            self.complete_logical_record(&mut record);
            self.stage_or_publish_logical_record(record)?;
        }
        Ok(lsn)
    }

    pub(crate) fn cdc_emit_insert_batch_no_cache_invalidate(
        &self,
        collection: &str,
        ids: &[EntityId],
        entity_kind: &str,
    ) -> RedDBResult<Vec<u64>> {
        self.cdc_emit_batch_no_cache_invalidate(
            crate::replication::cdc::ChangeOperation::Insert,
            collection,
            ids,
            entity_kind,
        )
    }

    pub(crate) fn cdc_emit_batch_no_cache_invalidate(
        &self,
        operation: crate::replication::cdc::ChangeOperation,
        collection: &str,
        ids: &[EntityId],
        entity_kind: &str,
    ) -> RedDBResult<Vec<u64>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }

        self.note_deleted_tenants(operation, collection, ids);
        // Reserve all CDC LSNs under one lock regardless of replication mode.
        let lsns = self.log_changes(
            operation,
            collection,
            entity_kind,
            ids.iter().map(|id| id.raw()),
        );
        if self.primary_replication().is_none() {
            return Ok(lsns);
        }

        // Batch all logical WAL records for this statement into a single
        // outbox + primary WAL segment + `LogicalWalSpool` commit instead of paying
        // per-row fsyncs across multi-row INSERT / DELETE / COPY statements.
        let store = self.inner.db.snapshot().store();
        let format_version = store.format_version();
        let term = self.current_replication_term();
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        let is_delete = operation == crate::replication::cdc::ChangeOperation::Delete;
        let mut records = Vec::with_capacity(ids.len());
        for (&id, &lsn) in ids.iter().zip(lsns.iter()) {
            let entity_id = id.raw();
            let entity = if is_delete {
                None
            } else {
                store.get(collection, id)
            };
            let mut record = ChangeRecord {
                term,
                lsn,
                timestamp,
                operation,
                collection: collection.to_string(),
                entity_id,
                entity_kind: entity_kind.to_string(),
                entity_bytes: entity
                    .as_ref()
                    .map(|e| UnifiedStore::serialize_entity(e, format_version)),
                metadata: self.latest_metadata_for(collection, entity_id),
                publication: None,
                old_key: None,
                refresh_records: None,
                range_id: None,
                ownership_epoch: None,
            };
            self.complete_logical_record(&mut record);
            records.push(record);
        }
        self.stage_or_publish_logical_records(records)?;
        Ok(lsns)
    }

    pub fn cdc_emit(
        &self,
        operation: crate::replication::cdc::ChangeOperation,
        collection: &str,
        entity_id: u64,
        entity_kind: &str,
    ) -> RedDBResult<u64> {
        self.cdc_emit_with_replaced_id(operation, collection, entity_id, entity_kind, None)
    }

    pub(crate) fn cdc_emit_with_replaced_id(
        &self,
        operation: crate::replication::cdc::ChangeOperation,
        collection: &str,
        entity_id: u64,
        entity_kind: &str,
        replaced_id: Option<EntityId>,
    ) -> RedDBResult<u64> {
        self.cdc_emit_with_identity(
            operation,
            collection,
            entity_id,
            entity_kind,
            replaced_id,
            None,
        )
    }

    pub(super) fn cdc_emit_with_identity(
        &self,
        operation: crate::replication::cdc::ChangeOperation,
        collection: &str,
        entity_id: u64,
        entity_kind: &str,
        replaced_id: Option<EntityId>,
        old_key: Option<Vec<(String, String)>>,
    ) -> RedDBResult<u64> {
        self.note_deleted_tenants(operation, collection, &[EntityId::new(entity_id)]);
        let lsn = self.log_change(operation, collection, entity_kind, entity_id, None);
        // Perf: prior to this we called `invalidate_result_cache()`
        // which wipes EVERY cached query, across every table, under
        // a write lock — turning each INSERT into a serialisation
        // point for all readers. Swap to the per-table variant so
        // unrelated query caches survive.
        self.invalidate_result_cache_for_table(collection);

        // Append to logical WAL replication buffer (if primary mode)
        if self.primary_replication().is_some() {
            let store = self.inner.db.snapshot().store();
            let entity = if operation == crate::replication::cdc::ChangeOperation::Delete {
                None
            } else {
                store.get(collection, EntityId::new(entity_id))
            };
            let mut record = ChangeRecord {
                term: self.current_replication_term(),
                lsn,
                timestamp: SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as u64,
                operation,
                collection: collection.to_string(),
                entity_id,
                entity_kind: entity_kind.to_string(),
                entity_bytes: entity
                    .as_ref()
                    .map(|entity| UnifiedStore::serialize_entity(entity, store.format_version())),
                metadata: self.latest_metadata_for(collection, entity_id),
                publication: None,
                old_key,
                refresh_records: None,
                range_id: None,
                ownership_epoch: None,
            };
            self.complete_logical_record(&mut record);
            // One source commit and one replica cursor for the entire keyed replacement.
            let record = if let Some(previous) = replaced_id {
                let deletion = ChangeRecord {
                    term: record.term,
                    lsn,
                    timestamp: record.timestamp,
                    operation: crate::replication::cdc::ChangeOperation::Delete,
                    collection: collection.to_owned(),
                    entity_id: previous.raw(),
                    entity_kind: entity_kind.to_owned(),
                    entity_bytes: None,
                    metadata: None,
                    publication: None,
                    old_key: None,
                    refresh_records: None,
                    range_id: record.range_id,
                    ownership_epoch: record.ownership_epoch,
                };
                let term = record.term;
                ChangeRecord::for_transaction(lsn, record.timestamp, vec![deletion, record])
                    .with_term(term)
            } else {
                record
            };
            self.stage_keyed_logical_record(record)?;
        }
        Ok(lsn)
    }

    /// Byte ceiling for retained [`crate::replication::cdc::KvWatchEvent`]
    /// payloads in the CDC ring (`1/64` of the resolved process memory budget,
    /// clamped to `256 KiB ..= 4 MiB`, `B-46`).
    pub(crate) fn cdc_kv_payload_budget_bytes(&self) -> usize {
        const MIN_BYTES: u64 = 256 * 1024;
        const MAX_BYTES: u64 = crate::replication::cdc::DEFAULT_MAX_KV_PAYLOAD_BYTES as u64;
        let scaled = (self.memory_budget().resolved_bytes / 64).clamp(MIN_BYTES, MAX_BYTES);
        usize::try_from(scaled).unwrap_or(crate::replication::cdc::DEFAULT_MAX_KV_PAYLOAD_BYTES)
    }

    pub(crate) fn cdc_emit_kv(
        &self,
        operation: crate::replication::cdc::ChangeOperation,
        collection: &str,
        key: &str,
        entity_id: u64,
        before: Option<crate::json::Value>,
        after: Option<crate::json::Value>,
    ) -> u64 {
        self.inner
            .cdc
            .ensure_payload_budget(self.cdc_kv_payload_budget_bytes());
        let has_active_watchers = self.inner.kv_stats.watch_streams_active() > 0;
        let lsn = self.inner.cdc.emit_kv_with_watchers(
            operation,
            collection,
            key,
            entity_id,
            before,
            after,
            has_active_watchers,
        );
        self.inner.kv_stats.incr_watch_events_emitted();
        self.invalidate_result_cache_for_table(collection);
        lsn
    }

    pub(crate) fn record_kv_watch_event(
        &self,
        operation: crate::replication::cdc::ChangeOperation,
        collection: &str,
        key: &str,
        entity_id: u64,
        before: Option<crate::json::Value>,
        after: Option<crate::json::Value>,
    ) {
        if let Some(writer_xid) = self.current_xid().map(OpenXid::for_bookkeeping) {
            let conn_id = current_connection_id();
            let event = crate::replication::cdc::KvWatchEvent {
                collection: collection.to_string(),
                key: key.to_string(),
                op: operation,
                before,
                after,
                lsn: 0,
                committed_at: 0,
                dropped_event_count: 0,
            };
            self.inner
                .pending_kv_watch_events
                .write()
                .entry(conn_id)
                .or_default()
                .push((writer_xid, event));
            return;
        }

        self.cdc_emit_kv(operation, collection, key, entity_id, before, after);
    }

    pub(crate) fn cdc_emit_prebuilt(
        &self,
        operation: crate::replication::cdc::ChangeOperation,
        collection: &str,
        entity: &UnifiedEntity,
        entity_kind: &str,
        metadata: Option<&crate::storage::Metadata>,
        invalidate_cache: bool,
    ) -> RedDBResult<u64> {
        self.cdc_emit_prebuilt_with_columns(
            operation,
            collection,
            entity,
            entity_kind,
            metadata,
            invalidate_cache,
            None,
            &[],
        )
    }

    /// `cdc_emit_prebuilt` plus the list of column names whose values
    /// changed on this update. Callers that have already computed a
    /// `RowDamageVector` pass it here so downstream CDC consumers can
    /// filter events by touched column without re-diffing.
    /// `changed_columns` is only meaningful for `Update` operations —
    /// insert and delete events ignore it.
    pub(crate) fn cdc_emit_prebuilt_with_columns(
        &self,
        operation: crate::replication::cdc::ChangeOperation,
        collection: &str,
        entity: &UnifiedEntity,
        entity_kind: &str,
        metadata: Option<&crate::storage::Metadata>,
        invalidate_cache: bool,
        changed_columns: Option<Vec<String>>,
        previous_fields: &[(String, reddb_types::Value)],
    ) -> RedDBResult<u64> {
        if invalidate_cache {
            self.invalidate_result_cache();
        }

        let public_id = entity.logical_id().raw();
        let lsn = self.log_change(
            operation,
            collection,
            entity_kind,
            public_id,
            changed_columns,
        );

        if self.primary_replication().is_some() {
            let record = self.prebuilt_record(
                lsn,
                operation,
                collection,
                entity,
                entity_kind,
                metadata,
                previous_fields,
            )?;
            self.stage_or_publish_logical_record(record)?;
        }

        Ok(lsn)
    }

    /// What a replica gets for `entity` as it is now.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn prebuilt_record(
        &self,
        lsn: u64,
        operation: crate::replication::cdc::ChangeOperation,
        collection: &str,
        entity: &UnifiedEntity,
        entity_kind: &str,
        metadata: Option<&crate::storage::Metadata>,
        previous_fields: &[(String, reddb_types::Value)],
    ) -> RedDBResult<ChangeRecord> {
        let store = self.inner.db.snapshot().store();
        Ok(ChangeRecord {
            term: self.current_replication_term(),
            lsn,
            timestamp: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64,
            operation,
            collection: collection.to_string(),
            entity_id: entity.id.raw(),
            entity_kind: entity_kind.to_string(),
            entity_bytes: Some(UnifiedStore::serialize_entity(
                entity,
                store.format_version(),
            )),
            metadata: metadata
                .map(metadata_to_json)
                .map(server_json_to_wire_json)
                .or_else(|| self.latest_metadata_for(collection, entity.id.raw())),
            publication: None,
            old_key: if operation == crate::replication::cdc::ChangeOperation::Update {
                self.published_old_key(collection, previous_fields)?
            } else {
                None
            },
            refresh_records: None,
            range_id: None,
            ownership_epoch: None,
        })
    }

    /// What replicas get for rows of `collection` that a statement deletes.
    pub(super) fn deletion_records(
        &self,
        collection: &str,
        ids: &[EntityId],
        old_keys: &HashMap<EntityId, Vec<(String, String)>>,
    ) -> Vec<ChangeRecord> {
        let term = self.current_replication_term();
        let timestamp = crate::utils::now_unix_millis();
        let mut records: Vec<_> = ids
            .iter()
            .map(|id| ChangeRecord {
                term,
                lsn: 0,
                timestamp,
                operation: crate::replication::cdc::ChangeOperation::Delete,
                collection: collection.to_string(),
                entity_id: id.raw(),
                entity_kind: "entity".into(),
                entity_bytes: None,
                metadata: self.latest_metadata_for(collection, id.raw()),
                publication: None,
                old_key: old_keys.get(id).cloned(),
                refresh_records: None,
                range_id: None,
                ownership_epoch: None,
            })
            .collect();
        for record in &mut records {
            self.capture_publication(record);
        }
        records
    }

    pub(crate) fn cdc_emit_prebuilt_batch<'a, I>(
        &self,
        operation: crate::replication::cdc::ChangeOperation,
        entity_kind: &str,
        items: I,
        invalidate_cache: bool,
    ) -> RedDBResult<()>
    where
        I: IntoIterator<
            Item = (
                &'a str,
                &'a UnifiedEntity,
                Option<&'a crate::storage::Metadata>,
            ),
        >,
    {
        let items: Vec<(&str, &UnifiedEntity, Option<&crate::storage::Metadata>)> =
            items.into_iter().collect();
        if items.is_empty() {
            return Ok(());
        }

        if invalidate_cache {
            self.invalidate_result_cache();
        }

        if self.primary_replication().is_none() {
            for (collection, entity, metadata) in items {
                self.cdc_emit_prebuilt(
                    operation,
                    collection,
                    entity,
                    entity_kind,
                    metadata,
                    false,
                )?;
            }
            return Ok(());
        }

        let store = self.inner.db.snapshot().store();
        let format_version = store.format_version();
        let term = self.current_replication_term();
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        let mut records = Vec::with_capacity(items.len());
        for (collection, entity, metadata) in items {
            let public_id = entity.logical_id().raw();
            let lsn = self.log_change(operation, collection, entity_kind, public_id, None);
            records.push(ChangeRecord {
                term,
                lsn,
                timestamp,
                operation,
                collection: collection.to_string(),
                entity_id: entity.id.raw(),
                entity_kind: entity_kind.to_string(),
                entity_bytes: Some(UnifiedStore::serialize_entity(entity, format_version)),
                metadata: metadata
                    .map(metadata_to_json)
                    .map(server_json_to_wire_json)
                    .or_else(|| self.latest_metadata_for(collection, entity.id.raw())),
                publication: None,
                old_key: None,
                refresh_records: None,
                range_id: None,
                ownership_epoch: None,
            });
        }
        self.stage_or_publish_logical_records(records)?;
        Ok(())
    }

    /// Poll CDC events since a given LSN.
    pub fn cdc_poll(
        &self,
        since_lsn: u64,
        max_count: usize,
    ) -> Vec<crate::replication::cdc::ChangeEvent> {
        self.inner.cdc.poll(since_lsn, max_count)
    }

    /// Current event cursor for CDC polling. A committed replication batch
    /// can contain several events, so this is not a replica ACK position.
    pub fn cdc_current_lsn(&self) -> u64 {
        self.inner.cdc.current_lsn()
    }

    /// Configured maximum number of change events retained in the in-memory CDC
    /// ring buffer.
    pub fn cdc_buffer_capacity(&self) -> usize {
        self.inner.cdc.max_size()
    }

    /// Published logical commit frontier; standalone instances retain their
    /// local event cursor. Request-specific receipts are handled separately.
    pub fn replication_commit_lsn(&self) -> u64 {
        if self.primary_replication().is_some() {
            self.primary_logical_head_lsn()
        } else {
            self.cdc_current_lsn()
        }
    }

    /// Runs a write and returns the number that replicas must reach before the
    /// client hears "done". That is the write's own last record, which an
    /// earlier writer may still have to publish (B-406).
    pub(crate) fn with_commit_lsn<T>(&self, write: impl FnOnce() -> T) -> (T, u64) {
        let receipt = super::transactional_replication::CommitReceiptScope::begin(self);
        let result = write();
        let own = receipt.lsn();
        (result, own.unwrap_or_else(|| self.replication_commit_lsn()))
    }

    pub fn kv_watch_events_since(
        &self,
        collection: &str,
        key: &str,
        since_lsn: u64,
        max_count: usize,
    ) -> RedDBResult<Vec<crate::replication::cdc::KvWatchEvent>> {
        self.kv_watch_batch_since(collection, key, since_lsn, max_count)
            .map(|(events, _)| events)
    }

    pub(crate) fn kv_watch_batch_since(
        &self,
        collection: &str,
        key: &str,
        since_lsn: u64,
        max_count: usize,
    ) -> RedDBResult<(Vec<crate::replication::cdc::KvWatchEvent>, u64)> {
        let _row_policies =
            self.prepare_entity_policies(collection, &[reddb_rql::ast::PolicyAction::Select])?;
        let events = self.inner.cdc.poll(since_lsn, max_count);
        let scanned_through = events.last().map(|event| event.lsn).unwrap_or(since_lsn);
        let visible = events
            .into_iter()
            .filter_map(|event| event.kv.map(|kv| *kv))
            .filter(|event| event.collection == collection && event.key == key)
            .filter(|event| {
                crate::runtime::rls_injection::admitted(
                    crate::runtime::rls_injection::kv_watch_event_passes_rls(self, event),
                )
            })
            .collect();
        Ok((visible, scanned_through))
    }

    pub fn kv_watch_events_since_prefix(
        &self,
        collection: &str,
        prefix: &str,
        since_lsn: u64,
        max_count: usize,
    ) -> RedDBResult<Vec<crate::replication::cdc::KvWatchEvent>> {
        self.kv_watch_batch_since_prefix(collection, prefix, since_lsn, max_count)
            .map(|(events, _)| events)
    }

    pub(crate) fn kv_watch_batch_since_prefix(
        &self,
        collection: &str,
        prefix: &str,
        since_lsn: u64,
        max_count: usize,
    ) -> RedDBResult<(Vec<crate::replication::cdc::KvWatchEvent>, u64)> {
        let _row_policies =
            self.prepare_entity_policies(collection, &[reddb_rql::ast::PolicyAction::Select])?;
        let events = self.inner.cdc.poll(since_lsn, max_count);
        let scanned_through = events.last().map(|event| event.lsn).unwrap_or(since_lsn);
        let visible = events
            .into_iter()
            .filter_map(|event| event.kv.map(|kv| *kv))
            .filter(|event| event.collection == collection && event.key.starts_with(prefix))
            .filter(|event| {
                crate::runtime::rls_injection::admitted(
                    crate::runtime::rls_injection::kv_watch_event_passes_rls(self, event),
                )
            })
            .collect();
        Ok((visible, scanned_through))
    }

    pub(crate) fn kv_watch_subscribe<'a>(
        &'a self,
        collection: impl Into<String>,
        key: impl Into<String>,
        from_lsn: Option<u64>,
    ) -> crate::runtime::kv_watch::KvWatchStream<'a> {
        crate::runtime::kv_watch::KvWatchStream::subscribe(
            &self.inner.cdc,
            &self.inner.kv_stats,
            collection,
            key,
            from_lsn,
            self.kv_watch_idle_timeout_ms(),
        )
    }

    pub(crate) fn kv_watch_subscribe_prefix<'a>(
        &'a self,
        collection: impl Into<String>,
        prefix: impl Into<String>,
        from_lsn: Option<u64>,
    ) -> crate::runtime::kv_watch::KvWatchStream<'a> {
        crate::runtime::kv_watch::KvWatchStream::subscribe_prefix(
            &self.inner.cdc,
            &self.inner.kv_stats,
            collection,
            prefix,
            from_lsn,
            self.kv_watch_idle_timeout_ms(),
        )
    }

    pub(crate) fn kv_watch_idle_timeout_ms(&self) -> u64 {
        self.config_u64("kv.watch.idle_timeout_ms", 60_000)
    }
}

#[cfg(test)]
mod hidden_rows_tests {
    use super::super::execution_context::{clear_current_tenant, set_current_tenant};
    use super::super::masking::tests::{as_user, setup_auth_runtime};
    use super::*;
    use crate::auth::Role;
    use crate::replication::cdc::ChangeOperation;
    use reddb_types::Value;

    fn as_tenant<R>(tenant: &str, run: impl FnOnce() -> R) -> R {
        as_user("writer", Role::Write, || {
            set_current_tenant(tenant.to_string());
            let result = run();
            clear_current_tenant();
            result
        })
    }

    /// Two rows of `acme`, three of `globex`.
    fn shared_table() -> RedDBRuntime {
        let (runtime, _auth) = setup_auth_runtime();
        for sql in [
            "CREATE TABLE notes (org TEXT, n INT)",
            "INSERT INTO notes (org, n) VALUES ('acme', 1), ('acme', 2)",
            "INSERT INTO notes (org, n) VALUES ('globex', 1), ('globex', 2), ('globex', 3)",
            "CREATE TABLE open_notes (n INT)",
            "INSERT INTO open_notes (n) VALUES (1)",
            "ALTER TABLE notes ENABLE TENANCY ON (org)",
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        runtime
    }

    fn changes(runtime: &RedDBRuntime, operation: ChangeOperation) -> usize {
        let mut events = runtime.cdc_poll(0, 1_000);
        runtime
            .retain_readable_changes(&mut events)
            .expect("changes");
        events
            .iter()
            .filter(|event| event.collection == "notes" && event.operation == operation)
            .count()
    }

    fn cell(runtime: &RedDBRuntime, sql: &str, column: &str) -> Value {
        let answer = runtime.execute_query(sql).expect(sql);
        answer.result.records[0]
            .get(column)
            .cloned()
            .expect("column")
    }

    #[test]
    fn changes_name_only_rows_that_the_caller_can_read() {
        let runtime = shared_table();
        let inserted = |runtime: &RedDBRuntime| changes(runtime, ChangeOperation::Insert);
        assert_eq!(inserted(&runtime), 5);
        assert_eq!(as_tenant("acme", || inserted(&runtime)), 2);
        assert_eq!(as_tenant("globex", || inserted(&runtime)), 3);

        // The new version of the row has another number.
        let sql = "UPDATE notes SET n = 20 WHERE n = 2";
        let answer = as_tenant("acme", || runtime.execute_query(sql)).expect(sql);
        assert_eq!(answer.affected_rows, 1);
        assert_eq!(as_tenant("acme", || inserted(&runtime)), 2);
        assert_eq!(as_tenant("globex", || inserted(&runtime)), 3);
    }

    #[test]
    fn a_deletion_is_listed_for_the_tenant_of_the_row() {
        let runtime = shared_table();
        let deleted = |runtime: &RedDBRuntime| changes(runtime, ChangeOperation::Delete);
        // Without a tenant a statement changes no row of this table.
        for (tenant, sql) in [
            ("acme", "DELETE FROM notes WHERE n = 2"),
            ("globex", "DELETE FROM notes WHERE n = 2"),
            ("globex", "DELETE FROM notes WHERE n = 3"),
        ] {
            let answer = as_tenant(tenant, || runtime.execute_query(sql)).expect(sql);
            assert_eq!(answer.affected_rows, 1, "{tenant}: {sql}");
        }
        assert_eq!(deleted(&runtime), 3);
        assert_eq!(as_tenant("acme", || deleted(&runtime)), 1);
        assert_eq!(as_tenant("globex", || deleted(&runtime)), 2);
        assert_eq!(as_tenant("other", || deleted(&runtime)), 0);

        // With another policy the tenant alone doesn't decide.
        runtime
            .execute_query("CREATE POLICY small ON notes FOR SELECT USING (n < 2)")
            .expect("policy");
        assert_eq!(as_tenant("acme", || deleted(&runtime)), 0);
        assert_eq!(deleted(&runtime), 3);
    }

    #[test]
    fn listings_and_plans_leave_out_counts_of_hidden_rows() {
        let runtime = shared_table();
        let rows = |table: &str| {
            let sql = format!("SELECT row_count FROM red.tables WHERE name = '{table}'");
            cell(&runtime, &sql, "row_count")
        };
        let estimate = |table: &str| {
            let sql = format!("EXPLAIN SELECT * FROM {table}");
            cell(&runtime, &sql, "estimated_rows")
        };
        let whole = rows("notes");
        assert_ne!(whole, Value::Null);
        assert_ne!(estimate("notes"), Value::Null);
        as_tenant("acme", || {
            assert_eq!(rows("notes"), Value::Null);
            assert_ne!(rows("open_notes"), Value::Null);
            assert_eq!(estimate("notes"), Value::Null);
            assert_ne!(estimate("open_notes"), Value::Null);

            let catalog = runtime.catalog_for_caller();
            let count = |name: &str| {
                catalog
                    .collections
                    .iter()
                    .find(|item| item.name == name)
                    .expect("listed")
                    .entities
            };
            assert_eq!(count("notes"), crate::catalog::COUNT_LEFT_OUT);
            assert_eq!(count("open_notes"), 1);
            assert_eq!(
                catalog.summary.total_entities,
                crate::catalog::COUNT_LEFT_OUT
            );
        });
        assert_eq!(rows("notes"), whole);
    }

    #[test]
    fn totals_of_all_tenants_are_left_out_for_a_tenant() {
        let runtime = shared_table();
        let total = |runtime: &RedDBRuntime| runtime.stats_for_caller().store.total_entities;
        let all = runtime.stats().store.total_entities;
        assert!(all >= 6);
        assert_eq!(total(&runtime), all);
        assert_eq!(as_user("writer", Role::Write, || total(&runtime)), all);
        let member = crate::auth::UserId::scoped("acme", "member");
        super::super::execution_context::set_current_auth_principal(member, Role::Admin);
        let seen = total(&runtime);
        super::super::execution_context::clear_current_auth_identity();
        assert_eq!(seen, crate::catalog::COUNT_LEFT_OUT);
    }
}
