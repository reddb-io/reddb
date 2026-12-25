//! Tombstone rollback ownership through the durable autocommit boundary.
use super::memory_admission::OwnedMemoryReservation;
use super::*;
use std::cell::RefCell;

thread_local! {
    static DEFERRED_DELETES: RefCell<Option<Vec<DeletePublication>>> = const { RefCell::new(None) };
}

#[cfg(test)]
pub(super) fn pending_lock_keys(runtime: &RedDBRuntime, collection: &str) -> Vec<String> {
    DEFERRED_DELETES.with(|slot| {
        slot.borrow()
            .as_ref()
            .into_iter()
            .flatten()
            .filter(|pending| {
                pending.collection == collection
                    && Arc::ptr_eq(&pending.runtime.inner, &runtime.inner)
            })
            .flat_map(|pending| match &pending.row_locks {
                DeleteLocks::PerRow(locks) => {
                    locks.iter().map(|(key, _)| key.clone()).collect::<Vec<_>>()
                }
                DeleteLocks::TableExclusive(_) => Vec::new(),
            })
            .collect()
    })
}

use std::rc::Rc;

pub(super) type DeleteRowLocks = Vec<(String, Rc<super::OwnedRmwRowLockGuard>)>;

pub(super) enum DeleteLocks {
    PerRow(DeleteRowLocks),
    TableExclusive(super::OwnedRmwTableWriteGuard),
}

pub(super) fn is_captured() -> bool {
    DEFERRED_DELETES.with(|slot| slot.borrow().is_some())
}

pub(super) fn event_writer(runtime: &RedDBRuntime) -> Option<u64> {
    DEFERRED_DELETES.with(|slot| {
        slot.borrow()
            .as_ref()?
            .iter()
            .rev()
            .find(|deletion| Arc::ptr_eq(&deletion.runtime.inner, &runtime.inner))
            .map(|deletion| deletion.stamp)
    })
}

/// Outbox inserts inherit the DELETE writer, so neither readers nor a
/// checkpoint can observe a false event from a failed WAL append. The temporary
/// own-writer context also preserves queue ordering across captured batches.
pub(super) fn event_context(
    runtime: &RedDBRuntime,
) -> Option<super::execution_context::SnapshotContext> {
    event_writer(runtime)?;
    let mut context = super::execution_context::capture_current_snapshot()?;
    DEFERRED_DELETES.with(|slot| {
        for deletion in slot.borrow().as_ref().expect("delete event scope") {
            if Arc::ptr_eq(&deletion.runtime.inner, &runtime.inner) {
                context.own_xids.insert(deletion.stamp);
            }
        }
    });
    Some(context)
}

/// Captured callbacks retain earlier batches' locks. Establish one global
/// order before splitting targets, sharing UPDATE's exact identity key.
pub(super) fn order_target_ids(
    runtime: &RedDBRuntime,
    collection: &str,
    mut ids: Vec<EntityId>,
) -> RedDBResult<Vec<EntityId>> {
    let store = runtime.db().store();
    let manager = store
        .get_collection(collection)
        .ok_or_else(|| RedDBError::NotFound(collection.into()))?;
    // A decimal u64 lock key fits in 24 bytes. Allow 64 bytes of capacity
    // per key plus its slot; reuse the incoming ID vector for the result.
    let bytes =
        (ids.len() as u64).saturating_mul((std::mem::size_of::<(String, EntityId)>() + 64) as u64);
    let _scratch = runtime.admit_non_evictable_growth(
        crate::storage::memory_pools::MemoryPool::SegmentArena,
        "delete lock ordering",
        bytes,
    )?;
    let mut ordered = Vec::with_capacity(ids.len());
    let mut budget_failure = None;
    manager.try_for_each_id(&ids, usize::MAX, |_, entity| {
        if let Err(error) = super::query_budget::charge(1) {
            budget_failure = Some(error);
            return false;
        }
        ordered.push((super::RmwLockTable::row_key(entity.logical_id()), entity.id));
        true
    })?;
    if let Some(error) = budget_failure {
        return Err(error);
    }
    super::query_budget::charge(0)?;
    ordered.sort_unstable_by(|left, right| left.0.cmp(&right.0).then_with(|| left.1.cmp(&right.1)));
    super::query_budget::charge(0)?;
    let retained = ordered.len();
    for (destination, (_, id)) in ids.iter_mut().zip(ordered) {
        *destination = id;
    }
    ids.truncate(retained);
    Ok(ids)
}

/// Use UPDATE's same logical-row locks, in the same global order, before
/// taking the store publication fence. Captured batches retain their locks.
pub(super) fn lock_delete_rows(
    runtime: &RedDBRuntime,
    collection: &str,
    logical_ids: &[EntityId],
) -> RedDBResult<DeleteRowLocks> {
    let mut keys = Vec::with_capacity(logical_ids.len());
    for &logical_id in logical_ids {
        super::query_budget::charge(1)?;
        keys.push(super::RmwLockTable::row_key(logical_id));
    }
    keys.sort_unstable();
    keys.dedup();
    let held_map: std::collections::HashMap<String, Rc<super::OwnedRmwRowLockGuard>> =
        DEFERRED_DELETES.with(|slot| {
            let mut map = std::collections::HashMap::new();
            for pending in slot
                .borrow()
                .as_ref()
                .into_iter()
                .flatten()
                .filter(|pending| {
                    pending.collection == collection
                        && Arc::ptr_eq(&pending.runtime.inner, &runtime.inner)
                })
            {
                if let DeleteLocks::PerRow(locks) = &pending.row_locks {
                    for (held, guard) in locks {
                        map.entry(held.clone()).or_insert_with(|| Rc::clone(guard));
                    }
                }
            }
            map
        });
    let mut locks = Vec::with_capacity(keys.len());
    for key in keys {
        super::query_budget::charge(1)?;
        let guard = held_map.get(&key).cloned().unwrap_or_else(|| {
            Rc::new(
                runtime
                    .inner
                    .rmw_locks
                    .lock_for(collection, &key)
                    .lock_owned(),
            )
        });
        locks.push((key, guard));
    }
    Ok(locks)
}

pub(super) struct DeletePublication {
    runtime: RedDBRuntime,
    collection: String,
    manager: Arc<crate::storage::SegmentManager>,
    preimages: Vec<UnifiedEntity>,
    _reservations: Vec<Rc<OwnedMemoryReservation>>,
    row_locks: DeleteLocks,
    autocommit_xid: Option<u64>,
    stamp: u64,
    branch_epoch: Option<u64>,
    published: usize,
    finished: bool,
    confirming: bool,
    /// Held until the transaction has ended.
    _admission: super::index_store::MutationAdmission,
}

impl DeletePublication {
    pub(super) fn new(
        runtime: &RedDBRuntime,
        collection: &str,
        manager: Arc<crate::storage::SegmentManager>,
        preimages: Vec<UnifiedEntity>,
        reservations: Vec<Rc<OwnedMemoryReservation>>,
        active_xid: Option<u64>,
        row_locks: DeleteLocks,
    ) -> Self {
        // Before the transaction opens: a reader of the collection scans for
        // as long as one it cannot see is open.
        let admission = runtime.index_store_ref().admit_mutation();
        let autocommit_xid = active_xid
            .is_none()
            .then(|| runtime.snapshot_manager().begin_in(collection));
        Self {
            runtime: runtime.clone(),
            collection: collection.into(),
            manager,
            preimages,
            _reservations: reservations,
            row_locks,
            autocommit_xid,
            stamp: active_xid.or(autocommit_xid).expect("delete has a writer"),
            branch_epoch: None,
            published: 0,
            finished: false,
            confirming: false,
            _admission: admission,
        }
    }

    pub(super) fn apply(&mut self) -> RedDBResult<Vec<UnifiedEntity>> {
        let store = self.runtime.db().store();
        let _publication = store.vault_publication_lock.lock();
        self.branch_epoch = self.runtime.vcs_writer_epoch(&self.collection)?;
        let mut postimages = Vec::with_capacity(self.preimages.len());

        // Fast batch path for uncontested resident growing-segment deletes:
        // verify predecessor invariants in one read pass, then stamp `xmax` in
        // place under a single growing-segment write lock (avoiding N clones,
        // N lock acquires, N column-zone rescans, and N index snapshot diffs).
        let can_fast_stamp = !self.preimages.is_empty()
            && self.preimages.iter().all(|original| {
                let xmax = self
                    .branch_epoch
                    .map_or(original.xmax, |epoch| original.branch_xmax(epoch));
                xmax == 0
            });
        #[cfg(test)]
        let can_fast_stamp = can_fast_stamp
            && self
                .runtime
                .index_store_ref()
                .mutation_hook
                .lock()
                .is_none();

        if can_fast_stamp {
            let ids: Vec<EntityId> = self.preimages.iter().map(|e| e.id).collect();
            let stamped = self
                .manager
                .set_xmax_batch_growing(&ids, self.stamp, self.branch_epoch);
            for (original, maybe_postimage) in self.preimages.iter().zip(stamped) {
                if let Some(entity) = maybe_postimage {
                    self.published += 1;
                    postimages.push(entity);
                    continue;
                }
                let mut entity = self
                    .manager
                    .try_get(original.id, usize::MAX)?
                    .ok_or_else(|| RedDBError::NotFound(original.id.to_string()))?;
                let xmax = self
                    .branch_epoch
                    .map_or(entity.xmax, |epoch| entity.branch_xmax(epoch));
                if self.autocommit_xid.is_some() {
                    self.runtime.check_autocommit_predecessor(
                        &self.collection,
                        entity.logical_id(),
                        xmax,
                    )?;
                }
                if !self.runtime.xid_is_committed(xmax) {
                    if xmax != 0 && xmax != self.stamp {
                        self.runtime
                            .snapshot_manager()
                            .record_contested_predecessor(entity.id, self.branch_epoch, xmax);
                    }
                    if let Some(epoch) = self.branch_epoch {
                        entity.set_branch_xmax(epoch, self.stamp);
                    } else {
                        entity.set_xmax(self.stamp);
                    }
                }
                self.manager
                    .update(entity.clone())
                    .map_err(|e| RedDBError::Internal(e.to_string()))?;
                self.published += 1;
                postimages.push(entity);
            }
            return Ok(postimages);
        }

        for original in &self.preimages {
            let mut entity = self
                .manager
                .try_get(original.id, usize::MAX)?
                .ok_or_else(|| RedDBError::NotFound(original.id.to_string()))?;
            let xmax = self
                .branch_epoch
                .map_or(entity.xmax, |epoch| entity.branch_xmax(epoch));
            if self.autocommit_xid.is_some() {
                self.runtime.check_autocommit_predecessor(
                    &self.collection,
                    entity.logical_id(),
                    xmax,
                )?;
            }
            if !self.runtime.xid_is_committed(xmax) {
                if xmax != 0 && xmax != self.stamp {
                    self.runtime
                        .snapshot_manager()
                        .record_contested_predecessor(entity.id, self.branch_epoch, xmax);
                }
                if let Some(epoch) = self.branch_epoch {
                    entity.set_branch_xmax(epoch, self.stamp);
                } else {
                    entity.set_xmax(self.stamp);
                }
            }
            self.manager
                .update(entity.clone())
                .map_err(|e| RedDBError::Internal(e.to_string()))?;
            self.published += 1;
            #[cfg(test)]
            self.runtime.index_store_ref().mutation_test_hook(
                &self.collection,
                super::index_store::MutationTestPhase::StoragePublished,
            );
            postimages.push(entity);
        }
        Ok(postimages)
    }

    pub(super) fn finish_transaction(mut self, connection_id: u64) {
        for original in &self.preimages {
            let previous = self
                .branch_epoch
                .map_or(original.xmax, |epoch| original.branch_xmax(epoch));
            if previous != 0 && previous != self.stamp {
                self.runtime
                    .snapshot_manager()
                    .record_contested_predecessor(original.id, self.branch_epoch, self.stamp);
            }
            self.runtime.record_pending_tombstone(
                connection_id,
                &self.collection,
                original.id,
                self.stamp,
                previous,
                self.branch_epoch,
            );
        }
        self.finished = true;
    }

    pub(super) fn finish_autocommit(self) -> RedDBResult<()> {
        DEFERRED_DELETES.with(|slot| {
            if let Some(pending) = slot.borrow_mut().as_mut() {
                pending.push(self);
                Ok(())
            } else {
                self.commit()
            }
        })
    }

    /// Explicit constant UPDATEs do not retain the row RMW lock. Reject their
    /// interference before WAL, including an active competitor: this avoids
    /// acknowledging a DELETE whose stamp has already been replaced. Aborted
    /// competing stamps may safely be replaced under the publication fence.
    fn prepare(&mut self) -> RedDBResult<()> {
        let snapshots = self.runtime.snapshot_manager();
        for original in &self.preimages[..self.published] {
            let mut current = self
                .manager
                .try_get(original.id, usize::MAX)?
                .ok_or_else(|| {
                    RedDBRuntime::conflict_error(
                        &self.collection,
                        original.logical_id(),
                        self.stamp,
                    )
                })?;
            if current.xmin != original.xmin || current.logical_id() != original.logical_id() {
                return Err(RedDBRuntime::conflict_error(
                    &self.collection,
                    original.logical_id(),
                    current.xmin,
                ));
            }
            let original_xmax = self
                .branch_epoch
                .map_or(original.xmax, |epoch| original.branch_xmax(epoch));
            let current_xmax = self
                .branch_epoch
                .map_or(current.xmax, |epoch| current.branch_xmax(epoch));
            for xid in [original_xmax, current_xmax] {
                if xid != 0 && xid != self.stamp && !snapshots.is_aborted(xid) {
                    return Err(RedDBRuntime::conflict_error(
                        &self.collection,
                        original.logical_id(),
                        xid,
                    ));
                }
            }
            if current_xmax != self.stamp {
                if let Some(epoch) = self.branch_epoch {
                    current.set_branch_xmax(epoch, self.stamp);
                } else {
                    current.set_xmax(self.stamp);
                }
                self.manager
                    .update(current)
                    .map_err(|error| RedDBError::Internal(error.to_string()))?;
            }
        }
        Ok(())
    }

    /// The deletion is on the disk: hide its rows from new readers. Takes no
    /// lock of the store, the caller may hold the epoch of a log lane.
    fn make_visible(&mut self) {
        self.runtime
            .snapshot_manager()
            .commit(self.autocommit_xid.expect("autocommit writer"));
        // Durable visibility is irreversible even if a later index repair fails.
        self.finished = true;
    }

    /// This deletion will wait for the disk without the lock of the store.
    /// Before its first row is marked.
    pub(super) fn begin_confirming(&mut self) {
        self.confirming = true;
        self.runtime
            .snapshot_manager()
            .set_confirming(self.stamp, true);
    }

    fn end_confirming(&mut self) {
        if std::mem::take(&mut self.confirming) {
            self.runtime
                .snapshot_manager()
                .set_confirming(self.stamp, false);
        }
    }

    /// The log needed no wait.
    pub(super) fn already_written(&mut self) {
        self.make_visible();
        self.end_confirming();
    }

    /// Waits for the disk with the row locks, without the lock of the store.
    /// Readers and checkpoints see the rows until the deletion is on the disk.
    pub(super) fn complete(
        &mut self,
        pending: crate::storage::unified::PendingResultCacheAppend,
        release_store: impl FnOnce(),
    ) -> RedDBResult<()> {
        release_store();
        #[cfg(test)]
        self.runtime.index_store_ref().mutation_test_hook(
            &self.collection,
            super::index_store::MutationTestPhase::WaitingForDisk,
        );
        let written = pending
            .complete_before_visible(|| {
                #[cfg(test)]
                self.runtime.index_store_ref().mutation_test_hook(
                    &self.collection,
                    super::index_store::MutationTestPhase::LoggedBeforeCommit,
                );
                self.make_visible();
            })
            .map_err(|error| RedDBError::Internal(error.to_string()));
        self.end_confirming();
        written
    }

    fn commit(mut self) -> RedDBResult<()> {
        let runtime = self.runtime.clone();
        let _indexed_mutation = runtime
            .index_store_ref()
            .begin_indexed_mutation(&self.collection);
        if !self.finished {
            self.make_visible();
        }
        #[cfg(test)]
        self.runtime.index_store_ref().mutation_test_hook(
            &self.collection,
            super::index_store::MutationTestPhase::DeleteVisibilityCommitted,
        );
        let store = self.runtime.db().store();
        let _publication = store.vault_publication_lock.lock();
        let ids: Vec<EntityId> = self.preimages.iter().map(|e| e.id).collect();
        self.manager.remove_metadata_expiry_batch(&ids);
        let failure = self
            .runtime
            .index_store_ref()
            .index_entity_delete_batch(&self.collection, &self.preimages)
            .err()
            .map(RedDBError::Internal);
        if store
            .context_index()
            .is_collection_enabled(&self.collection)
        {
            for id in &ids {
                store.context_index().remove_entity(*id);
            }
        }
        failure.map_or(Ok(()), Err)
    }

    pub(super) fn abort(&mut self) -> RedDBResult<()> {
        // Whoever waits for this deletion may hold the lock of the store.
        self.end_confirming();
        let _indexed_mutation = self
            .runtime
            .index_store_ref()
            .begin_indexed_mutation(&self.collection);
        let store = self.runtime.db().store();
        let _publication = store.vault_publication_lock.lock();
        let mut failure = None;
        for original in self.preimages[..self.published].iter().rev() {
            if let Some(epoch) = self.branch_epoch {
                match self.manager.try_get(original.id, usize::MAX) {
                    Ok(Some(mut current)) if current.branch_xmax(epoch) == self.stamp => {
                        current.set_branch_xmax(epoch, original.branch_xmax(epoch));
                        if let Err(error) = self.manager.update(current) {
                            failure.get_or_insert(RedDBError::Internal(error.to_string()));
                        }
                    }
                    Err(error) => {
                        failure.get_or_insert(RedDBError::Internal(error.to_string()));
                    }
                    _ => {}
                }
                continue;
            }
            if self
                .manager
                .get_with(original.id, |entity| entity.xmax == self.stamp)
                == Some(true)
            {
                if let Err(error) = self.manager.update(original.clone()) {
                    failure.get_or_insert(RedDBError::Internal(format!(
                        "delete rollback failed: {error}"
                    )));
                }
            }
        }
        if let Some(xid) = self.autocommit_xid {
            self.runtime.snapshot_manager().rollback(xid);
        }
        self.finished = true;
        failure.map_or(Ok(()), Err)
    }
}

impl Drop for DeletePublication {
    fn drop(&mut self) {
        if !self.finished {
            if let Err(error) = self.abort() {
                tracing::error!(%error, "delete publication rollback failed");
            }
        }
    }
}

pub(super) struct DeletePublicationScope {
    active: bool,
}

impl DeletePublicationScope {
    pub(super) fn begin() -> Self {
        DEFERRED_DELETES.with(|slot| {
            assert!(slot.borrow().is_none(), "delete WAL scopes cannot nest");
            *slot.borrow_mut() = Some(Vec::new());
        });
        Self { active: true }
    }

    pub(super) fn has_pending(&self) -> bool {
        DEFERRED_DELETES.with(|slot| {
            slot.borrow()
                .as_ref()
                .is_some_and(|pending| !pending.is_empty())
        })
    }

    /// Take topology readers only after callbacks finish. Hold them and the
    /// checkpoint fence through validation, WAL append and visibility/index
    /// publication. Any failure drops the rollback owner inside that fence, and
    /// with it the captured updates, so their collections are among them. The
    /// captured deletions still hold their row locks: the statement has their
    /// topology already (`with_deferred_store_wal_for_delete`).
    pub(super) fn publish(
        self,
        runtime: &RedDBRuntime,
        append: impl FnOnce() -> RedDBResult<()>,
    ) -> RedDBResult<()> {
        let topologies = DEFERRED_DELETES.with(|slot| {
            let pending = slot.borrow();
            let mut topologies = std::collections::BTreeMap::new();
            for deletion in pending.as_ref().expect("delete WAL scope") {
                topologies
                    .entry(deletion.collection.clone())
                    .or_insert_with(|| {
                        deletion
                            .runtime
                            .index_store_ref()
                            .collection_topology_lock(&deletion.collection)
                    });
            }
            for collection in super::mvcc_lifecycle::captured_update_collections() {
                let topology = runtime
                    .index_store_ref()
                    .collection_topology_lock(&collection);
                topologies.entry(collection).or_insert(topology);
            }
            topologies.into_values().collect::<Vec<_>>()
        });
        let _topology_guards: Vec<_> = topologies.iter().map(|lock| lock.read()).collect();
        let store = runtime.db().store();
        let _publication = store.vault_publication_lock.lock();
        (|| {
            DEFERRED_DELETES.with(|slot| {
                for deletion in slot.borrow_mut().as_mut().expect("delete WAL scope") {
                    deletion.prepare()?;
                }
                Ok::<(), RedDBError>(())
            })?;
            append()?;
            self.commit()
        })()
    }

    fn commit(mut self) -> RedDBResult<()> {
        let pending =
            DEFERRED_DELETES.with(|slot| slot.borrow_mut().take().expect("delete WAL scope"));
        self.active = false;
        let mut failure = None;
        for deletion in pending {
            if let Err(error) = deletion.commit() {
                failure.get_or_insert(error);
            }
        }
        failure.map_or(Ok(()), Err)
    }
}

impl Drop for DeletePublicationScope {
    fn drop(&mut self) {
        if self.active {
            let pending = DEFERRED_DELETES.with(|slot| slot.borrow_mut().take());
            if let Some(pending) = pending {
                for deletion in pending.into_iter().rev() {
                    drop(deletion);
                }
            }
        }
    }
}
