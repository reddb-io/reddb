//! DML batch-flush / delete / secondary-index refresh helpers extracted from
//! `impl_dml`.
//!
//! Behaviour-preserving move (issue #1634). Names and behaviour are unchanged
//! from `impl_dml`; the only adjustment is `pub(super)` visibility on the
//! methods still called from the sibling `impl_dml` UPDATE/DELETE paths
//! (`delete_entities_batch`, `flush_update_chunk`, `persist_update_chunk`) so
//! they keep calling them by bare name.

use super::impl_dml_update_analysis::*;
use super::transactional_replication::StatementRecords;
use super::*;
use crate::application::entity::AppliedEntityMutation;
use crate::application::ports::entity_row_fields_snapshot;
use crate::storage::transaction::snapshot::ClosedVersion;
use crate::storage::unified::store::{RowPublication, VersionedRowPublication};

#[cfg(test)]
thread_local! {
    /// Called once when an update of this thread is committed and the indexes
    /// don't know its new version yet. Unlike a hook of the index store, it
    /// leaves the fast way of other statements on.
    pub(super) static UPDATE_COMMITTED: std::cell::Cell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::Cell::new(None) };
    /// The next refresh of the index entries of this thread fails.
    pub(super) static FAIL_INDEX_ENTRY: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    /// An UPDATE of this thread can't store the block after so many others.
    pub(super) static FAIL_BLOCK_AFTER: std::cell::Cell<Option<usize>> =
        const { std::cell::Cell::new(None) };
}
/// The indexed fields of a row before and after an update.
pub(super) struct IndexChange {
    old_id: EntityId,
    new_id: EntityId,
    xid: u64,
    old: Vec<(String, reddb_types::Value)>,
    new: Vec<(String, reddb_types::Value)>,
}

/// The fields of a row before and after an update, with those that only an
/// index knows.
struct IndexedImages {
    columns: std::collections::HashSet<String>,
    pre: Vec<(String, reddb_types::Value)>,
    post: Vec<(String, reddb_types::Value)>,
}

#[derive(Default)]
pub(crate) struct DeleteBatchResult {
    pub(crate) affected: u64,
    /// The deleted rows, each with its position in the change log. In a
    /// transaction, the rows are only here for events, and the position is one
    /// reserved for the event.
    pub(super) changes: Vec<(EntityId, u64)>,
    pub(super) pre_images: HashMap<u64, UnifiedEntity>,
    pub(super) returned: Vec<UnifiedRecord>,
    // Event snapshots and rollback images share admission until both owners end.
    _reservations: Vec<std::rc::Rc<super::memory_admission::OwnedMemoryReservation>>,
}

impl RedDBRuntime {
    /// Correlate CDC with actual physical identities, including skipped inputs.
    /// Transactional tombstones defer their CDC until commit.
    pub(crate) fn delete_entities_batch(
        &self,
        collection: &str,
        ids: &[EntityId],
        topology_guard: crate::runtime::lock_order::TopologyRead<'_>,
        filter: Option<super::having_exists::DeletePredicate<'_>>,
        capture_pre_images: bool,
        capture_returning: bool,
    ) -> RedDBResult<DeleteBatchResult> {
        self.delete_entities_batch_holding(
            collection,
            ids,
            topology_guard,
            filter,
            capture_pre_images,
            capture_returning,
            None,
        )
    }

    /// [`Self::delete_entities_batch`] for a caller that holds the row already.
    /// `ids` is then the version it has read.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn delete_entities_batch_holding(
        &self,
        collection: &str,
        ids: &[EntityId],
        _topology_guard: crate::runtime::lock_order::TopologyRead<'_>,
        filter: Option<super::having_exists::DeletePredicate<'_>>,
        capture_pre_images: bool,
        capture_returning: bool,
        held: Option<super::row_reservation::HeldRow<'_>>,
    ) -> RedDBResult<DeleteBatchResult> {
        if ids.is_empty() {
            return Ok(DeleteBatchResult::default());
        }

        let _indexed_mutation = self.begin_row_mutation(collection);

        let store = self.db().store();
        let Some(manager) = store.get_collection(collection) else {
            return Ok(DeleteBatchResult::default());
        };

        let bulk_table_lock = ids.len() > 256
            && self.current_xid().is_none()
            && !super::delete_publication::is_captured();
        let mut closes: Vec<_> = ids
            .iter()
            .map(|&id| ClosedVersion { id, row: None })
            .collect();
        let (row_locks, _row_reservations) = if let Some(held) = held {
            debug_assert_eq!(ids.len(), 1, "one row is held");
            for version in &mut closes {
                version.row = manager.get_with(version.id, |entity| entity.logical_id());
            }
            (
                super::delete_publication::DeleteLocks::PerRow(held.locks),
                held.reservation,
            )
        } else if bulk_table_lock {
            let reservations = self.reserve_table_bulk_write(collection)?;
            let table_guard = self.inner.rmw_locks.lock_table_exclusive(collection);
            (
                super::delete_publication::DeleteLocks::TableExclusive(table_guard),
                reservations,
            )
        } else {
            let mut logical_ids = Vec::with_capacity(ids.len());
            for version in &mut closes {
                version.row = match manager.get_with(version.id, |entity| entity.logical_id()) {
                    None => store
                        .try_get(collection, version.id, usize::MAX)?
                        .map(|entity| entity.logical_id()),
                    found => found,
                };
                logical_ids.extend(version.row);
            }
            let reservations =
                self.reserve_table_rows(collection, logical_ids.clone(), false, false)?;
            let locks =
                super::delete_publication::lock_delete_rows(self, collection, &logical_ids)?;
            (
                super::delete_publication::DeleteLocks::PerRow(locks),
                reservations,
            )
        };
        // The order stays: reservation, row RMW, then store publication.
        let _publication = store.vault_publication_lock.lock();
        // In a transaction, no other row than these can be deleted.
        let active_xid = self.write_xid_closing(collection, closes);
        let conn_id = crate::runtime::impl_core::current_connection_id();
        let mut preimages = Vec::new();
        let published = self.primary_replication().is_some()
            && self
                .db()
                .collection_contract_arc(collection)
                .is_some_and(|contract| !contract.pg_publications.is_empty());
        let mut old_keys = HashMap::new();
        let mut reservations = super::memory_admission::MutationMemoryReservations::new(self);
        let mut physical_delete_ids = Vec::new();
        let mut index_delete_fields = Vec::new();
        let mut pre_images = HashMap::new();
        let mut returned = Vec::new();
        let mut physical_returning = HashMap::new();
        // A waited autocommit writer must recheck what its predecessor
        // committed, rather than overwriting an older snapshot's xmax.
        let snapshot = if active_xid.is_none() {
            super::execution_context::fresh_current_snapshot()
        } else {
            super::impl_core::capture_current_snapshot()
        };
        let resolver = super::table_row_mvcc_resolver::TableRowMvccReadResolver::captured(snapshot);
        let versioned_collection = self.vcs_is_versioned(collection)?;
        let stored = super::record_search::StoredRows::of(&self.db(), collection);

        // For maintenance, the SQL predicate only selects candidate IDs.
        // The locked row must still pass its TTL or retention deadline check.
        let recheck_expiry = super::retention_sweeper::ttl_expiry_now_ms().is_some()
            || super::retention_sweeper::explicit_retention_now_ms(collection).is_some();

        // Compile the DELETE WHERE filter once against the collection schema so
        // bulk deletes don't re-interpret the AST 20,000 times after locking.
        let compiled_delete_filter = filter.and_then(|pred| {
            if recheck_expiry || pred.exists.is_some() {
                return None;
            }
            let compiled = match manager.column_schema() {
                Some(schema) => super::query_exec::CompiledEntityFilter::compile_with_schema(
                    pred.filter,
                    collection,
                    collection,
                    &schema,
                ),
                None => super::query_exec::CompiledEntityFilter::compile(
                    pred.filter,
                    collection,
                    collection,
                ),
            };
            (!compiled.has_fallback()).then_some(compiled)
        });

        // A primary logs what it sends to its replicas together with the rows.
        // A statement that collects its writes does that at its end.
        let mut records = (!UnifiedStore::deferred_store_wal_capture_active())
            .then(|| self.statement_records(ids.len()))
            .flatten();

        // Zero-clone bulk autocommit DELETE fast path:
        // When we already hold `TableExclusive` + `reserve_table_bulk_write` +
        // `vault_publication_lock`, and no pre-images, RETURNING, logical PG
        // publications, VCS branches, TTL/retention sweeps, or small paged
        // `WalRowReference` proofs are required, scan candidates by reference
        // under a single growing read lock, stamp `xmax` in place without
        // cloning `UnifiedEntity`s, log one compact `BulkStampXmax` WAL frame,
        // and remove secondary-index entries directly from `manager`.
        let can_zero_clone_bulk = bulk_table_lock
            && !capture_pre_images
            && !capture_returning
            && !published
            && active_xid.is_none()
            && !versioned_collection
            && !self.has_graph_contract(collection)
            && (store.config().embedded_wal_path.is_some()
                || ids.len() > reddb_engine::storage::segment::CHECKPOINT_MUTATIONS_MAX
                || store.pager().is_none())
            && !recheck_expiry
            && (filter.is_none() || compiled_delete_filter.is_some());
        #[cfg(test)]
        let can_zero_clone_bulk =
            can_zero_clone_bulk && self.index_store_ref().mutation_hook.lock().is_none();
        if can_zero_clone_bulk {
            let mut matched_ids: Vec<EntityId> = Vec::new();
            let mut can_use_fast = false;
            let mut eval_error: Option<RedDBError> = None;
            if let Some(ok) = manager.with_growing_read(|growing| {
                matched_ids.reserve(ids.len());
                for &id in ids {
                    let Some(entity) = growing.get_ref(id) else {
                        return false;
                    };
                    if !matches!(entity.kind, crate::storage::EntityKind::TableRow { .. })
                        || !matches!(entity.data, EntityData::Row(_))
                        || entity.xmax != 0
                        || entity.branch_version().is_some()
                    {
                        return false;
                    }
                    if resolver.resolve_candidate(entity).is_none() {
                        return false;
                    }
                    if let Some(compiled) = compiled_delete_filter.as_ref() {
                        match compiled.try_evaluate(&stored.read(entity)) {
                            Ok(super::query_exec::CompiledEntityFilterDecision::Match) => {
                                matched_ids.push(entity.id);
                            }
                            Ok(super::query_exec::CompiledEntityFilterDecision::Reject) => {}
                            Ok(super::query_exec::CompiledEntityFilterDecision::NeedsFallback) => {
                                return false;
                            }
                            Err(err) => {
                                eval_error = Some(err);
                                return false;
                            }
                        }
                    } else {
                        matched_ids.push(entity.id);
                    }
                }
                true
            }) {
                can_use_fast = ok;
            }
            if let Some(err) = eval_error {
                return Err(err);
            }
            if can_use_fast {
                if matched_ids.is_empty() {
                    return Ok(DeleteBatchResult::default());
                }
                let scratch_bytes = (matched_ids.len() * std::mem::size_of::<EntityId>()) as u64;
                reservations.admit_growth(scratch_bytes, "delete")?;
                let _admission = self.index_store_ref().admit_mutation();
                let stamp = self.snapshot_manager().begin_listed_in(collection);
                self.snapshot_manager().will_close(
                    stamp,
                    collection,
                    matched_ids
                        .iter()
                        .map(|&id| ClosedVersion { id, row: None }),
                );
                let missed = manager.set_xmax_batch_growing_in_place(&matched_ids, stamp, None);
                debug_assert!(
                    missed.is_empty(),
                    "zero-clone bulk delete missed growing rows under publication fence"
                );
                if let Err(error) = self.log_deletions(
                    collection,
                    &old_keys,
                    records.as_mut(),
                    || {
                        store
                            .persist_bulk_stamp_xmax(collection, stamp, None, &matched_ids)
                            .map_err(|error| RedDBError::Internal(error.to_string()))
                    },
                    |()| matched_ids.clone(),
                ) {
                    let _ = manager.set_xmax_batch_growing_in_place(&matched_ids, 0, None);
                    self.snapshot_manager().rollback(stamp);
                    return Err(error);
                }
                self.snapshot_manager().commit(stamp);
                manager.remove_metadata_expiry_batch(&matched_ids);
                let index_result = self
                    .index_store_ref()
                    .index_entity_delete_from_manager(collection, &manager, &matched_ids)
                    .map_err(RedDBError::Internal);
                if store.context_index().is_collection_enabled(collection) {
                    for &id in &matched_ids {
                        store.context_index().remove_entity(id);
                    }
                }
                index_result?;
                self.invalidate_result_cache_for_table(collection);
                let lsns = self.announce_deletions(collection, &matched_ids, records.is_some())?;
                if let Some(records) = records {
                    records.send()?;
                }
                let affected = matched_ids.len() as u64;
                let changes: Vec<(EntityId, u64)> = matched_ids.into_iter().zip(lsns).collect();
                drop(row_locks);
                return Ok(DeleteBatchResult {
                    affected,
                    changes,
                    pre_images,
                    returned,
                    _reservations: reservations.into_owned(),
                });
            }
        }

        // A row that is in memory for good has its values in the bounds of its
        // segment already. Only one that comes from disk can widen them.
        let bounds_can_grow = store.config().resident_memory_bytes_max.is_some();
        // Finish every fallible source read before allocating a writer or
        // publishing a tombstone. A later read cannot turn into a partial delete.
        for &id in ids {
            let Some(mut entity) = manager.try_get(id, usize::MAX)? else {
                continue;
            };
            if active_xid.is_none()
                && matches!(entity.kind, crate::storage::EntityKind::TableRow { .. })
                && resolver.resolve_candidate(&entity).is_none()
            {
                let Some(current) =
                    resolver.try_resolve_logical_id(&store, collection, entity.logical_id())?
                else {
                    continue;
                };
                entity = current;
            }
            let versioned_graph = (versioned_collection
                || active_xid.is_some()
                || self.graph_insert_xid().is_some()
                || self.has_graph_contract(collection))
                && matches!(entity.data, EntityData::Node(_) | EntityData::Edge(_));
            let versioned_vector =
                versioned_collection && matches!(entity.data, EntityData::Vector(_));
            if matches!(entity.data, EntityData::Row(_)) || versioned_graph || versioned_vector {
                let visible = if matches!(entity.kind, crate::storage::EntityKind::TableRow { .. })
                {
                    resolver.resolve_candidate(&entity).is_some()
                } else if versioned_vector || versioned_graph {
                    resolver.resolve_read_candidate(&entity).is_some()
                } else {
                    entity.xmax == 0
                };
                let filter_matched = if let Some(ref compiled) = compiled_delete_filter {
                    compiled
                        .try_evaluate(&stored.read(&entity))?
                        .try_resolve_with_fallback(|| {
                            self.delete_candidate_matches_filter(collection, &entity, filter)
                        })?
                } else {
                    self.delete_candidate_matches_filter(collection, &entity, filter)?
                };
                if !visible || !filter_matched {
                    continue;
                }
                // Retained preimages, postimages and the resident replacement
                // overlap through WAL publication. Keep their admission owned
                // by the rollback journal, including a captured event callback.
                let bounds = if bounds_can_grow {
                    crate::storage::unified::memory_size::entity_zone_growth_bytes(&entity)
                } else {
                    0
                };
                let bytes = crate::storage::unified::memory_size::entity_bytes(&entity)
                    .saturating_add(bounds)
                    .saturating_mul(
                        3 + usize::from(capture_pre_images) + usize::from(capture_returning),
                    ) as u64;
                reservations.admit_growth(bytes, "delete")?;
                if capture_pre_images {
                    pre_images.insert(entity.id.raw(), entity.clone());
                }
                if published {
                    let fields = entity_row_fields_snapshot(&entity);
                    if let Some(key) = self.published_old_key(collection, &fields)? {
                        old_keys.insert(entity.id, key);
                    }
                }
                preimages.push(entity);
            } else {
                if !self.delete_candidate_matches_filter(collection, &entity, filter)? {
                    continue;
                }
                if capture_pre_images {
                    reservations.admit_growth(
                        crate::storage::unified::memory_size::entity_bytes(&entity) as u64,
                        "delete event",
                    )?;
                    pre_images.insert(entity.id.raw(), entity.clone());
                }
                let fields = entity_row_fields_snapshot(&entity);
                if published {
                    if let Some(key) = self.published_old_key(collection, &fields)? {
                        old_keys.insert(entity.id, key);
                    }
                }
                if !fields.is_empty() {
                    index_delete_fields.push((id, fields));
                }
                if capture_returning {
                    reservations.admit_growth(
                        crate::storage::unified::memory_size::entity_bytes(&entity) as u64,
                        "delete returning",
                    )?;
                    physical_returning.insert(
                        id,
                        super::record_search::runtime_any_record_from_entity_ref(
                            &stored.read(&entity),
                        ),
                    );
                }
                physical_delete_ids.push(id);
            }
        }

        if active_xid.is_some() && !physical_delete_ids.is_empty() {
            return Err(RedDBError::InvalidOperation(
                "non-MVCC entity DELETE is not supported inside an explicit transaction"
                    .to_string(),
            ));
        }

        let mut affected = preimages.len() as u64;
        let mut changes = Vec::with_capacity(preimages.len() + physical_delete_ids.len());
        let owned_reservations = reservations.into_owned();
        if !preimages.is_empty() {
            let mut publication = super::delete_publication::DeletePublication::new(
                self,
                collection,
                Arc::clone(&manager),
                preimages,
                owned_reservations.clone(),
                active_xid,
                row_locks,
            );
            let persistence = (|| -> RedDBResult<Vec<UnifiedEntity>> {
                let entities = publication.apply()?;
                // Never dirty tree pages before this batch has durable WAL.
                // Checkpoint and WAL replay merge the resident replacements.
                self.log_deletions(
                    collection,
                    &old_keys,
                    records.as_mut(),
                    || self.persist_delete_postimages(collection, &entities),
                    |()| entities.iter().map(|entity| entity.id).collect(),
                )?;
                Ok(entities)
            })();
            let entities = match persistence {
                Ok(entities) => entities,
                Err(error) => {
                    publication.abort()?;
                    return Err(error);
                }
            };
            if capture_returning {
                returned.extend(entities.iter().filter_map(|entity| {
                    super::record_search::runtime_any_record_from_entity_ref(&stored.read(entity))
                }));
            }
            let tombstoned_ids: Vec<_> = entities.into_iter().map(|entity| entity.id).collect();
            if active_xid.is_some() {
                publication.finish_transaction(conn_id);
                // The change log gets its entry with the COMMIT. An event is a
                // message of this transaction, so it is queued now.
                if capture_pre_images {
                    let first = self.inner.cdc.reserve(tombstoned_ids.len());
                    changes.extend(tombstoned_ids.iter().copied().zip(first..));
                }
                for id in tombstoned_ids {
                    if let Some(key) = old_keys.remove(&id) {
                        self.stage_published_delete(collection, id, key)?;
                    }
                }
            } else {
                // With event capture, visibility and index removal wait for
                // the outer WAL append. Failure there restores the preimages.
                publication.finish_autocommit()?;
                if (old_keys.is_empty() || records.is_some()) && !tombstoned_ids.is_empty() {
                    self.invalidate_result_cache_for_table(collection);
                    let lsns =
                        self.announce_deletions(collection, &tombstoned_ids, records.is_some())?;
                    for (id, lsn) in tombstoned_ids.into_iter().zip(lsns) {
                        changes.push((id, lsn));
                    }
                } else {
                    for id in tombstoned_ids {
                        changes.push((
                            id,
                            self.cdc_emit_with_identity(
                                crate::replication::cdc::ChangeOperation::Delete,
                                collection,
                                id.raw(),
                                "entity",
                                None,
                                old_keys.remove(&id),
                            )?,
                        ));
                    }
                }
            }
        }

        let delete = crate::replication::cdc::ChangeOperation::Delete;
        self.note_deleted_tenants(delete, collection, &physical_delete_ids);
        let deleted_ids = self.log_deletions(
            collection,
            &old_keys,
            records.as_mut(),
            || {
                store
                    .delete_batch(collection, &physical_delete_ids)
                    .map_err(|error| RedDBError::Internal(error.to_string()))
            },
            Vec::clone,
        )?;
        if records.is_some() {
            store.confirm_removals_logged_elsewhere(collection, &deleted_ids);
        }
        #[cfg(test)]
        if !deleted_ids.is_empty() {
            self.index_store_ref().mutation_test_hook(
                collection,
                super::index_store::MutationTestPhase::StoragePublished,
            );
        }
        affected += deleted_ids.len() as u64;
        for id in &deleted_ids {
            if let Some(Some(row)) = physical_returning.remove(id) {
                returned.push(row);
            }
            if let Some((_, fields)) = index_delete_fields
                .iter()
                .find(|(indexed_id, _)| indexed_id == id)
            {
                self.index_store_ref()
                    .index_entity_delete(collection, *id, fields)
                    .map_err(RedDBError::Internal)?;
            }
            store.context_index().remove_entity(*id);
            if records.is_some() {
                self.invalidate_result_cache_for_table(collection);
                let lsns = self.announce_deletions(collection, &[*id], true)?;
                changes.extend(lsns.into_iter().map(|lsn| (*id, lsn)));
                continue;
            }
            changes.push((
                *id,
                self.cdc_emit_with_identity(
                    crate::replication::cdc::ChangeOperation::Delete,
                    collection,
                    id.raw(),
                    "entity",
                    None,
                    old_keys.remove(id),
                )?,
            ));
        }
        if let Some(records) = records {
            records.send()?;
        }

        Ok(DeleteBatchResult {
            affected,
            changes,
            pre_images,
            returned,
            _reservations: owned_reservations,
        })
    }

    /// Runs `write`, which stages and logs the deletion of rows. On a primary
    /// (`statement`), what it logs and the records of the deleted rows become
    /// one log batch. The caller holds the publication fence.
    fn log_deletions<T>(
        &self,
        collection: &str,
        old_keys: &HashMap<EntityId, Vec<(String, String)>>,
        statement: Option<&mut StatementRecords<'_>>,
        write: impl FnOnce() -> RedDBResult<T>,
        deleted: impl FnOnce(&T) -> Vec<EntityId>,
    ) -> RedDBResult<T> {
        let Some(statement) = statement else {
            return write();
        };
        let capture = crate::storage::unified::store::StoreWalCaptureGuard::begin(None);
        let written = write();
        let actions = capture.finish();
        let written = written?;
        let records = self.deletion_records(collection, &deleted(&written), old_keys);
        let logged = self.log_rows_and_records(actions, records, 0)?;
        statement.last_lsn = self.finish_logged_records(logged)?.max(statement.last_lsn);
        Ok(written)
    }

    /// Change events for deleted rows, and their records unless they are
    /// logged already.
    fn announce_deletions(
        &self,
        collection: &str,
        ids: &[EntityId],
        records_logged: bool,
    ) -> RedDBResult<Vec<u64>> {
        let operation = crate::replication::cdc::ChangeOperation::Delete;
        if !records_logged {
            return self.cdc_emit_batch_no_cache_invalidate(operation, collection, ids, "entity");
        }
        self.note_deleted_tenants(operation, collection, ids);
        Ok(self.inner.cdc.emit_batch_same_collection(
            operation,
            collection,
            "entity",
            ids.iter().map(|id| id.raw()),
        ))
    }

    fn delete_candidate_matches_filter(
        &self,
        collection: &str,
        entity: &UnifiedEntity,
        filter: Option<super::having_exists::DeletePredicate<'_>>,
    ) -> RedDBResult<bool> {
        if let Some(now_ms) = super::retention_sweeper::ttl_expiry_now_ms() {
            let cascaded = super::retention_sweeper::is_ttl_cascade_entity(collection, entity.id);
            if !cascaded
                && !self
                    .db()
                    .try_entity_expired_at(collection, entity, now_ms)
                    .map_err(|error| RedDBError::Internal(error.to_string()))?
            {
                return Ok(false);
            }
        }
        if let Some(now_ms) = super::retention_sweeper::explicit_retention_now_ms(collection) {
            let expired = self
                .db()
                .collection_contract_arc(collection)
                .is_some_and(|contract| {
                    super::retention_filter::explicit_policy_expired(&contract, entity, now_ms)
                });
            if !expired {
                return Ok(false);
            }
        }
        let Some(filter) = filter else {
            return Ok(true);
        };
        filter.matches(self, collection, entity)
    }

    /// Flushes context-index updates and CDC for each applied mutation.
    /// Returns one LSN per entity in the same order as `applied`.
    ///
    /// `records` holds the records of these rows if
    /// [`Self::persist_update_chunk`] has logged them.
    pub(super) fn flush_update_chunk(
        &self,
        applied: &[&AppliedEntityMutation],
        records: Option<StatementRecords<'_>>,
        topology_guard: crate::runtime::lock_order::TopologyRead<'_>,
    ) -> RedDBResult<Vec<u64>> {
        if applied.is_empty() {
            return Ok(Vec::new());
        }

        let store = self.db().store();
        if store
            .context_index()
            .is_collection_enabled(&applied[0].collection)
            && applied.iter().any(|item| item.context_index_dirty)
        {
            store.context_index().index_entities(
                &applied[0].collection,
                applied
                    .iter()
                    .filter(|item| item.context_index_dirty)
                    .map(|item| &item.entity),
            );
        }

        self.refresh_indexes_of_updates(applied.iter().copied())?;

        drop(topology_guard);
        #[cfg(test)]
        self.index_store_ref().mutation_test_hook(
            &applied[0].collection,
            super::index_store::MutationTestPhase::BeforeEvents,
        );
        let mut lsns = Vec::with_capacity(applied.len());
        for item in applied {
            let kind = update_cdc_item_kind(self, &item.collection, &item.entity);
            if records.is_some() {
                lsns.push(self.inner.cdc.emit(
                    crate::replication::cdc::ChangeOperation::Update,
                    &item.collection,
                    item.entity.logical_id().raw(),
                    kind,
                ));
                continue;
            }
            let lsn = self.cdc_emit_prebuilt_with_columns(
                crate::replication::cdc::ChangeOperation::Update,
                &item.collection,
                &item.entity,
                kind,
                item.metadata.as_ref(),
                false,
                None,
                &item.pre_mutation_fields(),
            )?;
            lsns.push(lsn);
        }
        if let Some(records) = records {
            records.send()?;
        }
        Ok(lsns)
    }

    /// The index entries of changed rows. The rows are stored. If one of them
    /// can't get its entries, the others still do, and no query uses these
    /// indexes any more. The check of a UNIQUE key still reads them.
    pub(crate) fn refresh_indexes_of_updates<'a>(
        &self,
        applied: impl IntoIterator<Item = &'a AppliedEntityMutation>,
    ) -> RedDBResult<()> {
        self.refresh_each_index_entry(applied.into_iter().map(|item| {
            let refreshed = self.refresh_update_secondary_indexes(item);
            (item.collection.as_str(), refreshed)
        }))
    }

    /// `rows` refreshes the entries of one row at a time.
    pub(super) fn refresh_each_index_entry<'a>(
        &self,
        rows: impl Iterator<Item = (&'a str, RedDBResult<()>)>,
    ) -> RedDBResult<()> {
        let mut refreshed = Ok(());
        for (collection, row) in rows {
            if let Err(error) = row {
                self.index_store_ref()
                    .mark_collection_incomplete(collection);
                refreshed = refreshed.and(Err(error));
            }
        }
        if refreshed.is_err() {
            self.invalidate_plan_cache();
            self.invalidate_result_cache();
        }
        refreshed
    }

    /// Stores new versions and logs what the replicas get for them in the same
    /// batch, so a crash keeps both or neither (B-452).
    pub(crate) fn persist_updates_with_records(
        &self,
        applied: &[AppliedEntityMutation],
        kind: fn(&Self, &str, &UnifiedEntity) -> &'static str,
        statement: &mut StatementRecords<'_>,
    ) -> RedDBResult<()> {
        let write = || {
            self.persist_applied_entity_mutations(applied)?;
            let records = applied
                .iter()
                .map(|item| {
                    self.prebuilt_record(
                        0,
                        crate::replication::cdc::ChangeOperation::Update,
                        &item.collection,
                        &item.entity,
                        kind(self, &item.collection, &item.entity),
                        item.metadata.as_ref(),
                        &item.pre_mutation_fields(),
                    )
                })
                .collect::<RedDBResult<Vec<_>>>()?;
            self.stage_or_publish_logical_records(records)
        };
        if UnifiedStore::deferred_store_wal_capture_active() {
            // The statement logs its rows and records at its end.
            write()
        } else {
            self.with_deferred_store_wal_for_dml_chunk(&mut statement.last_lsn, write)
        }
    }

    pub(super) fn persist_update_chunk(
        &self,
        applied: &[AppliedEntityMutation],
        records: Option<&mut StatementRecords<'_>>,
    ) -> RedDBResult<()> {
        #[cfg(test)]
        if let Some(before) = FAIL_BLOCK_AFTER.get() {
            FAIL_BLOCK_AFTER.set(before.checked_sub(1));
            if before == 0 {
                return Err(RedDBError::Internal("injected block failure".to_string()));
            }
        }
        // A single update can share a WAL append with other callers. A
        // multi-row chunk uses the statement's own capture, preserving writes
        // completed before a later item fails.
        if let Some(records) = records {
            self.persist_updates_with_records(applied, update_cdc_item_kind, records)?;
        } else if applied.is_empty() || UnifiedStore::deferred_store_wal_capture_active() {
            // The statement logs all its rows at its end, also a last block of
            // one row.
            self.persist_applied_entity_mutations(applied)?;
        } else if let [item] = applied {
            if !self.try_publish_grouped_update(item)? {
                self.persist_applied_entity_mutations(applied)?;
            }
        } else {
            self.with_deferred_store_wal_for_dml_chunk(&mut 0, || {
                self.persist_applied_entity_mutations(applied)
            })?;
        }
        #[cfg(test)]
        if let Some(first) = applied.first() {
            self.index_store_ref().mutation_test_hook(
                &first.collection,
                super::index_store::MutationTestPhase::StoragePublished,
            );
        }
        #[cfg(test)]
        if let Some(pause) = UPDATE_COMMITTED.take() {
            pause();
        }
        Ok(())
    }

    fn try_publish_grouped_update(&self, item: &AppliedEntityMutation) -> RedDBResult<bool> {
        let (Some(previous), Some(update)) = (&item.replaced_entity, &item.autocommit_update)
        else {
            return Ok(false);
        };
        let store = self.db().store();
        // When `WalDurableGrouped` runs with zero timer linger (`window_ms == 0`,
        // the default NVMe/SSD auto-tuned profile), bypass the serial
        // `RowPublicationQueue` (which holds `vault_publication_lock` across
        // `fdatasync`) so `persist_applied_entity_mutations` enqueues directly
        // into `XLogFlushPipelined` and drops `vault_publication_lock` BEFORE
        // awaiting `fdatasync` (`M-14`).
        if !store.can_group_row_updates()
            || store.config().group_commit.window_ms == 0
            || previous.branch_version().is_some()
            || item.entity.branch_version().is_some()
            || !self
                .db()
                .collection_contract_arc(&item.collection)
                .is_some_and(|contract| {
                    contract.declared_model == crate::catalog::CollectionModel::TABLE
                })
        {
            return Ok(false);
        }
        crate::runtime::chunk_list::list_chunks_of_new_rows(
            &self.db(),
            &item.collection,
            [&item.entity],
        );
        let runtime = self.clone();
        let commit = Arc::clone(update);
        let publication = VersionedRowPublication {
            collection: item.collection.clone(),
            previous: previous.clone(),
            replacement: item.entity.clone(),
            previous_xmax: item.replaced_entity_previous_xmax,
            metadata: if item.persist_metadata {
                item.metadata.clone()
            } else {
                None
            },
            on_durable: Box::new(move || commit.commit()),
        };
        store
            .prepare_and_publish_rows(move |_, _| {
                // Changing the collection's VCS mode while it was queued must
                // not publish an unstamped version under the checkpoint fence.
                if runtime
                    .vcs_is_versioned(&publication.collection)
                    .map_err(|error| {
                        crate::storage::unified::StoreError::Io(std::io::Error::other(
                            error.to_string(),
                        ))
                    })?
                {
                    return Err(crate::storage::unified::StoreError::Io(
                        std::io::Error::other("branch changed during update; retry the statement"),
                    ));
                }
                Ok((
                    RowPublication {
                        versioned_update: Some(publication),
                        ..RowPublication::default()
                    },
                    (),
                ))
            })
            .map_err(|error| RedDBError::Internal(error.to_string()))?;
        Ok(true)
    }

    fn refresh_update_secondary_indexes(&self, applied: &AppliedEntityMutation) -> RedDBResult<()> {
        #[cfg(test)]
        if FAIL_INDEX_ENTRY.take() {
            return Err(RedDBError::Internal("injected index failure".to_string()));
        }
        if applied.replaced_entity.is_some() {
            return self.index_change_of(applied).map_or(Ok(()), |change| {
                self.apply_index_change(&applied.collection, &change)
            });
        }
        let Some(IndexedImages { columns, pre, post }) = self.indexed_images(applied) else {
            return Ok(());
        };
        let damage = crate::application::entity::row_damage_vector(&pre, &post);
        if damage
            .touched_columns()
            .into_iter()
            .any(|col| columns.contains(col))
        {
            self.index_store_ref()
                .index_entity_update(&applied.collection, applied.id, &pre, &post)
                .map_err(crate::RedDBError::Internal)?;
        }
        Ok(())
    }

    /// What the indexes get for a row whose old version stays.
    pub(super) fn index_change_of(&self, applied: &AppliedEntityMutation) -> Option<IndexChange> {
        let old_id = applied.replaced_entity.as_ref()?.id;
        let IndexedImages { columns, pre, post } = self.indexed_images(applied)?;
        let indexed = |mut fields: Vec<(String, reddb_types::Value)>| {
            fields.retain(|(column, _)| columns.contains(column));
            fields.shrink_to_fit();
            fields
        };
        Some(IndexChange {
            old_id,
            new_id: applied.entity.id,
            xid: applied.entity.xmin,
            old: indexed(pre),
            new: indexed(post),
        })
    }

    /// The row is committed: an older snapshot needs the old entry until then.
    pub(super) fn apply_index_change(
        &self,
        collection: &str,
        change: &IndexChange,
    ) -> RedDBResult<()> {
        #[cfg(test)]
        if FAIL_INDEX_ENTRY.take() {
            return Err(RedDBError::Internal("injected index failure".to_string()));
        }
        self.index_store_ref()
            .index_entity_replace_version(
                collection,
                change.old_id,
                change.new_id,
                &change.old,
                &change.new,
                || self.snapshot_manager().is_active(change.xid),
            )
            .map_err(crate::RedDBError::Internal)
    }

    /// `None` if no index has to learn of the change.
    fn indexed_images(&self, applied: &AppliedEntityMutation) -> Option<IndexedImages> {
        let before = applied.pre_mutation_fields();
        if before.is_empty() {
            return None;
        }
        let post = entity_row_fields_snapshot(&applied.entity);
        if post.is_empty() {
            return None;
        }

        // Use the parent-expanded set so that dot-path indexes (e.g.
        // "body.service.tier") are triggered when the root field ("body")
        // is modified.
        let indexed_cols = self
            .index_store_ref()
            .indexed_columns_set_with_parents(&applied.collection);
        if indexed_cols.is_empty() {
            return None;
        }

        // Single-source documents keep promoted index columns (`score`) in the
        // body, not as stored fields, and fall back to the row logical ID when
        // top-level `"id"` is absent from a Document body (`B-90c`). Resolve
        // each indexed column and fold it into the field snapshots so the diff
        // below sees the value move — for an ordinary stored column this adds
        // nothing.
        let pre_logical_id = applied
            .replaced_entity
            .as_ref()
            .map(|e| e.logical_id())
            .unwrap_or_else(|| applied.entity.logical_id());
        let pre = self
            .index_store_ref()
            .augment_body_derived_index_fields_for_entity(
                &applied.collection,
                pre_logical_id,
                &before,
                &indexed_cols,
            );
        let post = self
            .index_store_ref()
            .augment_body_derived_index_fields_for_entity(
                &applied.collection,
                applied.entity.logical_id(),
                &post,
                &indexed_cols,
            );
        Some(IndexedImages {
            columns: indexed_cols,
            pre,
            post,
        })
    }
}
