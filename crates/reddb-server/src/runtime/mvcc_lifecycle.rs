//! MVCC pending-action lifecycle & commit-time conflict detection.
//!
//! Extracted from `impl_core.rs` (impl_core slice 3/10, issue #1624). Houses
//! the five MVCC families that PRD #1620 (TM v2) will extend:
//!
//! - **Pending write-set records** — deferred tombstones, versioned updates,
//!   store-WAL actions, and event-emission gating for DML.
//! - **First-committer-wins conflict checks** — snapshot conflict detection
//!   and logical/table-row write-conflict guards.
//! - **Commit/rollback finalization** — stamp restore, tombstone/versioned
//!   update finalize/revive, and savepoint-scoped revival.
//! - **Transactional side-effect queues** — queue wakes, claim-lock release,
//!   and KV watch events flushed at commit / dropped at rollback.
//! - **Snapshot / xid accessors** — the per-connection snapshot, xid, and
//!   vacuum-cutoff surface used by transports and tests.
//!
//! Behaviour-preserving move: every item keeps its name, signature and
//! visibility so `execute_query_inner` and sibling-file callers need no
//! call-site edits.

use super::execution_context::current_connection_id;
use super::memory_admission::CheckpointBoundary;
use super::tree_writer::TreeWriter;
use super::*;
use crate::replication::cdc::ChangeRecord;
use crate::storage::unified::store::publication_fence::PublicationFenceGuard;
use crate::storage::unified::store::BatchOnDisk;

thread_local! {
    #[cfg(test)]
    static DOCUMENT_BEFORE_WAIT: std::cell::Cell<Option<Box<dyn FnOnce()>>> = const { std::cell::Cell::new(None) };
    static DEFERRED_UPDATES: std::cell::RefCell<Option<Vec<DeferredUpdate>>> = const { std::cell::RefCell::new(None) };
    static GRAPH_INSERT_WRITER: std::cell::Cell<Option<(usize, u64, u64)>> = const { std::cell::Cell::new(None) };
    static DML_CAPTURE_OWNER: std::cell::Cell<Option<(usize, u64, bool)>> = const { std::cell::Cell::new(None) };
    static DML_CAPTURE_GRAPH_WRITER: std::cell::RefCell<Option<GraphInsertWriter>> = const { std::cell::RefCell::new(None) };
    static DML_CAPTURE_RECORDS: std::cell::RefCell<Vec<ChangeRecord>> = const { std::cell::RefCell::new(Vec::new()) };
    static CHUNKS_CHECKPOINT_BY_VOLUME: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Keys written by a transaction that is about to commit. See
/// [`RedDBRuntime::lock_written_keys`].
pub(super) struct WrittenKeys {
    keys: std::collections::BTreeMap<String, Vec<String>>,
    _locks: Vec<super::OwnedRmwRowLockGuard>,
}

// One synchronous SQL autocommit statement owns the projection. The
// deferred entity WAL already contains each dense vector. A second,
// per-vector WAL append would replay a prefix after a crash.
struct TurboBatch {
    owner: (usize, u64),
    state: Arc<super::vector_turbo_kind::TurboCollectionState>,
    rows: Vec<(EntityId, Vec<f32>)>,
}

thread_local! {
    static TURBO_BATCH: std::cell::RefCell<Option<TurboBatch>> = const { std::cell::RefCell::new(None) };
}

pub(super) struct TurboBatchGuard;

impl Drop for TurboBatchGuard {
    fn drop(&mut self) {
        TURBO_BATCH.with(|slot| slot.take());
    }
}

impl RedDBRuntime {
    pub(super) fn begin_turbo_batch(
        &self,
        collection: &str,
    ) -> RedDBResult<Option<TurboBatchGuard>> {
        self.check_collection_privilege(reddb_rql::ast::PolicyAction::Insert, collection)?;
        let db = self.db();
        let Some(state) = db.turbo_state(collection) else {
            return Ok(None);
        };
        // Lazy population scans the entity manager. Complete it before any
        // provisional rows exist, even if a reader races the first insert.
        state.ensure_populated(&db.store(), collection)?;
        TURBO_BATCH.with(|slot| {
            if slot.borrow().is_some() || UnifiedStore::deferred_store_wal_capture_active() {
                return Err(RedDBError::InvalidOperation(
                    "a Turbo batch cannot start inside another WAL capture".into(),
                ));
            }
            slot.replace(Some(TurboBatch {
                owner: (Arc::as_ptr(&self.inner) as usize, current_connection_id()),
                state,
                rows: Vec::new(),
            }));
            Ok(Some(TurboBatchGuard))
        })
    }

    pub(crate) fn defer_turbo_insert(
        &self,
        state: &Arc<super::vector_turbo_kind::TurboCollectionState>,
        id: EntityId,
        dense: Vec<f32>,
    ) -> Option<Vec<f32>> {
        TURBO_BATCH.with(|slot| {
            if let Some(batch) = slot.borrow_mut().as_mut() {
                if batch.owner == (Arc::as_ptr(&self.inner) as usize, current_connection_id())
                    && Arc::ptr_eq(&batch.state, state)
                {
                    batch.rows.push((id, dense));
                    return None;
                }
            }
            Some(dense)
        })
    }

    // Run under the publication fence after WAL success and before the XID
    // becomes visible. Failure before this point drops the private rows.
    fn publish_turbo_batch(&self, connection: u64) {
        let batch = TURBO_BATCH.with(|slot| {
            slot.borrow_mut()
                .take_if(|b| b.owner == (Arc::as_ptr(&self.inner) as usize, connection))
        });
        let Some(batch) = batch else { return };
        let mut index = batch.state.index.write();
        for (id, dense) in batch.rows {
            index.insert_slice(id, &dense);
        }
    }
}

struct GraphInsertWriter {
    manager: std::sync::Arc<crate::storage::transaction::snapshot::SnapshotManager>,
    xid: u64,
    finished: bool,
}

impl GraphInsertWriter {
    fn begin(runtime: &RedDBRuntime) -> Self {
        let manager = runtime.snapshot_manager();
        let xid = manager.begin();
        let identity = std::sync::Arc::as_ptr(&runtime.inner) as usize;
        GRAPH_INSERT_WRITER.with(|slot| {
            assert!(slot
                .replace(Some((identity, current_connection_id(), xid)))
                .is_none());
        });
        Self {
            manager,
            xid,
            finished: false,
        }
    }

    fn commit(&mut self) {
        self.manager.commit(self.xid);
        self.finished = true;
    }
}

impl Drop for GraphInsertWriter {
    fn drop(&mut self) {
        GRAPH_INSERT_WRITER.with(|slot| slot.set(None));
        if !self.finished {
            self.manager.rollback(self.xid);
        }
    }
}

struct DeferredUpdate {
    runtime: RedDBRuntime,
    collection: String,
    old_id: EntityId,
    new_id: EntityId,
    previous_xmax: u64,
    update: Arc<crate::application::entity::AutocommitUpdate>,
    committed: bool,
}

impl Drop for DeferredUpdate {
    fn drop(&mut self) {
        if !self.committed {
            let topology = self
                .runtime
                .index_store_ref()
                .collection_topology_lock(&self.collection);
            if let Err(error) = self.runtime.revive_versioned_update(
                &self.collection,
                self.old_id,
                self.new_id,
                self.update.xid,
                self.previous_xmax,
                topology.read(),
            ) {
                tracing::error!(%error, "autocommit update rollback failed");
            }
        }
    }
}

/// What a statement that deletes rows locks before it begins.
enum LocksOfDelete {
    All(crate::runtime::lock_order::CollectionLocks),
    Rows(crate::runtime::lock_order::LocksBeforeKeys),
}

/// Held for the whole statement. One of the two is there.
struct HeldLocksOfDelete<'a> {
    _all: Option<crate::runtime::lock_order::HeldCollectionLocks<'a>>,
    _rows: Option<(
        Option<crate::application::collection_contract_enforcer::RowConstraintGuard<'a>>,
        crate::runtime::lock_order::TopologyRead<'a>,
    )>,
}

impl LocksOfDelete {
    fn lock(&self) -> HeldLocksOfDelete<'_> {
        let (all, rows) = match self {
            Self::All(locks) => (Some(locks.lock()), None),
            Self::Rows(locks) => (None, Some(locks.lock())),
        };
        HeldLocksOfDelete {
            _all: all,
            _rows: rows,
        }
    }
}

/// Until dropped, no group finishes the queue messages that this autocommit
/// statement sends as events. They appear only when the statement is published.
struct EventPushes<'a>(&'a RedDBRuntime);

impl Drop for EventPushes<'_> {
    fn drop(&mut self) {
        let connection = current_connection_id();
        if !UnifiedStore::deferred_store_wal_capture_active()
            && !self.0.connection_in_transaction(connection)
        {
            self.0.inner.queue_hot_index.flush_txn_dirty(connection);
        }
    }
}

struct DeferredUpdates;

/// The row version that a statement of an open transaction replaced or closed,
/// as the statement found it. A checkpoint can move the version to the disk
/// before COMMIT looks for a conflict.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ReplacedVersion {
    row: crate::storage::EntityId,
    made_by: crate::storage::transaction::snapshot::Xid,
    /// It had itself replaced a version of the row. Then its maker is an
    /// earlier writer of the row, and an INSERT is not.
    replaced_another: bool,
    /// Whether it may be gone, or made by anybody. A queue hands out messages
    /// that came after the snapshot, and removes old ones.
    is_state: bool,
}

impl ReplacedVersion {
    /// `branch` is the writer epoch of the branch that the statement changes.
    pub(crate) fn of(version: &crate::storage::UnifiedEntity, branch: Option<u64>) -> Self {
        let row = version.logical_id();
        let of_other_branch = branch.is_some_and(|epoch| {
            version
                .branch_version()
                .is_some_and(|version| version.origin != epoch)
        });
        Self {
            row,
            made_by: version.xmin,
            replaced_another: version.id != row && !of_other_branch,
            is_state: false,
        }
    }

    /// A message of a queue, or a row that the server keeps for itself.
    pub(crate) fn state(row: crate::storage::EntityId) -> Self {
        Self {
            row,
            made_by: 0,
            replaced_another: false,
            is_state: true,
        }
    }
}

/// A row that a transaction wrote, for the check of its COMMIT.
struct WrittenRow {
    collection: String,
    replaced: ReplacedVersion,
    /// The physical version it replaced or closed.
    old_id: crate::storage::EntityId,
    /// The version it made, after an UPDATE.
    new_id: Option<crate::storage::EntityId>,
    /// The mark that the statement found on the old version.
    previous_xmax: crate::storage::transaction::snapshot::Xid,
    branch: Option<u64>,
}

#[cfg(test)]
thread_local! {
    /// Collections this thread's commits walked for the other versions of
    /// the rows they wrote.
    pub(crate) static COMMIT_CONFLICT_WALKS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

impl DeferredUpdates {
    fn begin() -> Self {
        DEFERRED_UPDATES.with(|slot| {
            assert!(slot.borrow().is_none(), "update WAL scopes cannot nest");
            *slot.borrow_mut() = Some(Vec::new());
        });
        Self
    }

    /// Their versions are in the log. The caller still holds the fence under
    /// which they were logged.
    fn note_logged(&self, snapshots: &crate::storage::transaction::snapshot::SnapshotManager) {
        DEFERRED_UPDATES.with(|slot| {
            for pending in slot.borrow().as_ref().expect("update WAL scope") {
                snapshots.note_logged(pending.update.xid);
            }
        });
    }

    fn commit(&self) {
        DEFERRED_UPDATES.with(|slot| {
            for mut pending in slot.borrow_mut().take().expect("update WAL scope") {
                let update = &pending.update;
                update.commit();
                pending.committed = true;
                pending
                    .runtime
                    .index_store_ref()
                    .forget_moved_keys([pending.old_id]);
            }
        });
    }

    fn prepare(&self) -> RedDBResult<()> {
        DEFERRED_UPDATES.with(|slot| {
            for pending in slot.borrow().as_ref().expect("update WAL scope") {
                let store = pending.runtime.db().store();
                let Some(manager) = store.get_collection(&pending.collection) else {
                    return Err(RedDBError::Internal(
                        "updated collection disappeared".into(),
                    ));
                };
                let epoch = manager
                    .try_get(pending.new_id, usize::MAX)?
                    .and_then(|entity| entity.branch_version().map(|version| version.origin));
                let old_owned = manager
                    .try_get(pending.old_id, usize::MAX)
                    .map_err(|error| RedDBError::Internal(error.to_string()))?
                    .is_some_and(|old| {
                        epoch.map_or(old.xmax, |epoch| old.branch_xmax(epoch)) == pending.update.xid
                    });
                let new_owned = manager
                    .try_get(pending.new_id, usize::MAX)
                    .map_err(|error| RedDBError::Internal(error.to_string()))?
                    .is_some_and(|new| new.xmin == pending.update.xid);
                if !old_owned || !new_owned {
                    return Err(RedDBRuntime::conflict_error(
                        &pending.collection,
                        pending.old_id,
                        pending.update.xid,
                    ));
                }
            }
            Ok(())
        })
    }
}

impl Drop for DeferredUpdates {
    fn drop(&mut self) {
        let pending = DEFERRED_UPDATES.with(|slot| slot.borrow_mut().take());
        if let Some(pending) = pending {
            for update in pending.into_iter().rev() {
                drop(update);
            }
        }
    }
}

/// The collections of the updates that this thread has captured.
pub(super) fn captured_update_collections() -> std::collections::BTreeSet<String> {
    DEFERRED_UPDATES.with(|slot| {
        let pending = slot.borrow();
        let updates = pending.iter().flatten();
        updates.map(|update| update.collection.clone()).collect()
    })
}

pub(crate) fn autocommit_update_capture_available() -> bool {
    DEFERRED_UPDATES.with(|slot| slot.borrow().is_some())
}

pub(crate) fn publish_autocommit_update(
    runtime: &RedDBRuntime,
    item: &crate::application::entity::AppliedEntityMutation,
    update: &Arc<crate::application::entity::AutocommitUpdate>,
) {
    if UnifiedStore::deferred_store_wal_capture_active() {
        DEFERRED_UPDATES.with(|slot| {
            slot.borrow_mut()
                .as_mut()
                .expect("update WAL scope")
                .push(DeferredUpdate {
                    runtime: runtime.clone(),
                    collection: item.collection.clone(),
                    old_id: item.replaced_entity.as_ref().expect("versioned update").id,
                    new_id: item.entity.id,
                    previous_xmax: item.replaced_entity_previous_xmax,
                    update: Arc::clone(update),
                    committed: false,
                });
        });
    } else {
        update.commit();
    }
}

/// The replicas must not get the rows that a failed statement takes back.
fn leave_out_records(records: &mut Vec<ChangeRecord>, refused: &[(String, Vec<EntityId>)]) {
    let refused: std::collections::HashSet<(&str, u64)> = refused
        .iter()
        .flat_map(|(collection, ids)| ids.iter().map(|id| (collection.as_str(), id.raw())))
        .collect();
    records.retain(|record| !refused.contains(&(record.collection.as_str(), record.entity_id)));
}

/// An unwinding DML callback must not leave a thread-local capture installed.
struct DmlWalCapture(bool);

struct CapturedDmlWal {
    actions: crate::storage::unified::DeferredStoreWalActions,
    /// What the statement sends to the replicas. Logged together with
    /// `actions`, so a crash keeps both or neither (B-452).
    records: Vec<ChangeRecord>,
    graph_writer: Option<GraphInsertWriter>,
}

impl DmlWalCapture {
    fn begin(runtime: &RedDBRuntime, transactional: bool) -> Self {
        assert!(
            !UnifiedStore::deferred_store_wal_capture_active(),
            "DML WAL captures cannot nest"
        );
        let identity = std::sync::Arc::as_ptr(&runtime.inner) as usize;
        DML_CAPTURE_OWNER.with(|slot| {
            assert!(slot
                .replace(Some((identity, current_connection_id(), transactional)))
                .is_none());
        });
        UnifiedStore::begin_deferred_store_wal_capture();
        DML_CAPTURE_RECORDS.with(|slot| slot.borrow_mut().clear());
        Self(true)
    }

    fn finish(mut self) -> CapturedDmlWal {
        self.0 = false;
        DML_CAPTURE_OWNER.with(|slot| slot.set(None));
        CapturedDmlWal {
            actions: UnifiedStore::take_deferred_store_wal_capture(),
            records: DML_CAPTURE_RECORDS.with(|slot| std::mem::take(&mut *slot.borrow_mut())),
            graph_writer: DML_CAPTURE_GRAPH_WRITER.with(|slot| slot.borrow_mut().take()),
        }
    }
}

impl Drop for DmlWalCapture {
    fn drop(&mut self) {
        if self.0 {
            DML_CAPTURE_OWNER.with(|slot| slot.set(None));
            let _ = UnifiedStore::take_deferred_store_wal_capture();
            DML_CAPTURE_RECORDS.with(|slot| slot.borrow_mut().clear());
            DML_CAPTURE_GRAPH_WRITER.with(|slot| drop(slot.borrow_mut().take()));
        }
    }
}

/// An open transaction. Its number is not public as it is: whoever stamps rows
/// with it has to name their collection, see [`RedDBRuntime::write_xid`].
/// Readers of a collection rely on that to use its indexes while a transaction
/// that changes other collections, or none, stays open.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OpenXid(crate::storage::transaction::snapshot::Xid);

impl OpenXid {
    /// The number, for a record about the transaction and never for a row.
    pub(crate) fn for_bookkeeping(self) -> crate::storage::transaction::snapshot::Xid {
        self.0
    }
}

impl RedDBRuntime {
    /// Keeps `records` until the rows of the running autocommit statement are
    /// logged. Returns `false`, and leaves them alone, if no such statement
    /// collects its writes on this connection.
    pub(super) fn keep_records_for_statement(&self, records: &mut Vec<ChangeRecord>) -> bool {
        let statement = (
            std::sync::Arc::as_ptr(&self.inner) as usize,
            current_connection_id(),
            false,
        );
        if DML_CAPTURE_OWNER.with(|slot| slot.get()) != Some(statement) {
            return false;
        }
        DML_CAPTURE_RECORDS.with(|slot| slot.borrow_mut().append(records));
        true
    }

    /// Refresh an autocommit state mutation after acquiring its publication
    /// fence. Explicit transactions retain their original read snapshot.
    pub(super) fn vcs_state_write_snapshot(
        &self,
        collection: &str,
    ) -> RedDBResult<(
        super::execution_context::SnapshotContext,
        crate::storage::transaction::snapshot::SnapshotRetentionGuard,
    )> {
        self.vcs_writer_epoch(collection)?;
        let (mut context, retention) = self.native_read_snapshot()?;
        if self.current_xid().is_none() {
            context.snapshot = self.snapshot_manager().fresh_read_snapshot();
            context.branch = self.vcs_branch_read_view(&context.snapshot, None)?;
        }
        Ok((context, retention))
    }

    /// Append one native state version. The caller serializes its logical key
    /// before taking the publication fence and owns the enclosing WAL capture.
    pub(crate) fn insert_vcs_state_version(
        &self,
        collection: &str,
        mut entity: UnifiedEntity,
        previous: Option<EntityId>,
    ) -> RedDBResult<EntityId> {
        let store = self.db().store();
        let epoch = self.vcs_writer_epoch(collection)?.ok_or_else(|| {
            RedDBError::InvalidOperation("state version requires a versioned collection".into())
        })?;
        let xid = self
            .write_xid(collection)
            .or_else(|| self.graph_insert_xid())
            .ok_or_else(|| {
                RedDBError::InvalidOperation("state version requires a WAL writer".into())
            })?;
        entity.id = store.next_entity_id();
        entity.set_xmin(xid);
        entity.set_xmax(0);
        entity.clear_branch_version();
        entity.set_branch_origin(epoch);
        let id = entity.id;
        if let Some(previous) = previous {
            let mut old = store
                .try_get(collection, previous, usize::MAX)?
                .ok_or_else(|| RedDBError::NotFound(previous.to_string()))?;
            let row = old.logical_id();
            entity.set_logical_id(row);
            if let (
                crate::storage::EntityKind::TableRow {
                    row_id: destination,
                    ..
                },
                crate::storage::EntityKind::TableRow { row_id: source, .. },
            ) = (&mut entity.kind, &old.kind)
            {
                *destination = *source;
            }
            let previous_xmax = old.branch_xmax(epoch);
            old.set_branch_xmax(epoch, xid);
            store.install_versioned_table_row_update(collection, old, entity, None)?;
            if self.current_xid().is_some() {
                self.record_pending_versioned_update(
                    current_connection_id(),
                    collection,
                    previous,
                    id,
                    xid,
                    previous_xmax,
                    ReplacedVersion::state(row),
                );
            }
        } else {
            store.insert_auto(collection, entity)?;
        }
        Ok(id)
    }

    pub(crate) fn graph_insert_xid(&self) -> Option<u64> {
        let identity = std::sync::Arc::as_ptr(&self.inner) as usize;
        GRAPH_INSERT_WRITER.with(|slot| {
            slot.get().and_then(|(owner, conn, xid)| {
                (owner == identity && conn == current_connection_id()).then_some(xid)
            })
        })
    }

    /// Publish a versioned graph or vector insert after its WAL batch.
    pub(crate) fn with_versioned_graph_insert<T>(
        &self,
        f: impl FnOnce() -> RedDBResult<T>,
    ) -> RedDBResult<T> {
        self.with_insert_writer(None, None, f)
    }

    /// `document` is the statement of a document insert, `tree` a command that
    /// changes a tree.
    pub(super) fn with_insert_writer<T>(
        &self,
        document: Option<&InsertQuery>,
        tree: Option<&TreeWriter<'_>>,
        f: impl FnOnce() -> RedDBResult<T>,
    ) -> RedDBResult<T> {
        let identity = std::sync::Arc::as_ptr(&self.inner) as usize;
        let connection_id = current_connection_id();
        if self.current_xid().is_some() {
            if UnifiedStore::deferred_store_wal_capture_active() {
                if DML_CAPTURE_OWNER.with(|slot| slot.get())
                    == Some((identity, connection_id, true))
                {
                    return f();
                }
                return Err(RedDBError::InvalidOperation(
                    "versioned entity insertion cannot join an unrelated WAL capture".to_string(),
                ));
            }
            return self.with_deferred_store_wal_if_transaction(f);
        }
        if self.graph_insert_xid().is_some() {
            return f();
        }
        if UnifiedStore::deferred_store_wal_capture_active() {
            if DML_CAPTURE_OWNER.with(|slot| slot.get()) != Some((identity, connection_id, false))
                || GRAPH_INSERT_WRITER.with(|slot| slot.get().is_some())
            {
                return Err(RedDBError::InvalidOperation(
                    "versioned entity insertion cannot join an unrelated WAL capture".to_string(),
                ));
            }
            let writer = GraphInsertWriter::begin(self);
            let result = f();
            DML_CAPTURE_GRAPH_WRITER.with(|slot| {
                assert!(slot.borrow_mut().replace(writer).is_none());
            });
            return result;
        }
        self.checkpoint_before_statement()?;
        let locks = match tree {
            Some(tree) => Some(self.locks_to_delete_from(tree.collection)?),
            None => None,
        };
        let mut last_lsn = 0;
        let result = {
            let _locks = locks.as_ref().map(LocksOfDelete::lock);
            // The locks of a change let no other command in anyway.
            let _turn = match (tree, &locks) {
                (Some(tree), Some(LocksOfDelete::Rows(_))) => Some(tree.wait_for_turn(self)),
                _ => None,
            };
            let result = self.write_as_inserts(document, tree.is_some(), &mut last_lsn, f);
            if let Some(tree) = tree {
                tree.finish(result.is_ok());
            }
            result
        };
        let sent = self.send_logged_records(last_lsn);
        let value = result?;
        sent?;
        Ok(value)
    }

    /// The part of [`Self::with_insert_writer`] that needs its locks. Sets
    /// `last_lsn` to the last record for the replicas.
    fn write_as_inserts<T>(
        &self,
        document: Option<&InsertQuery>,
        one_record: bool,
        last_lsn: &mut u64,
        f: impl FnOnce() -> RedDBResult<T>,
    ) -> RedDBResult<T> {
        let connection_id = current_connection_id();
        let _event_pushes = EventPushes(self);
        let deletions = super::delete_publication::DeletePublicationScope::begin();
        let updates = DeferredUpdates::begin();
        let mut writer = GraphInsertWriter::begin(self);
        let store = self.db().store();
        let document = document.filter(|query| {
            query.values.len().max(query.value_exprs.len()) == 1 && query.on_conflict.is_none()
        });
        let _document_writer = document.map(|_| store.track_document_writer());
        let capture = DmlWalCapture::begin(self, false);
        let result = f();
        let CapturedDmlWal {
            mut actions,
            mut records,
            mut graph_writer,
        } = capture.finish();
        let inserted = actions.take_inserted();
        if result.is_err() {
            self.remove_refused_rows(inserted);
            self.flush_deferred_cache_invalidation();
            return result;
        }
        #[cfg(test)]
        crate::runtime::insert_wait::run_before_commit()?;
        let simple_document = document.filter(|query| {
            graph_writer.is_none()
                && !deletions.has_pending()
                && DEFERRED_UPDATES.with(|slot| slot.borrow().as_ref().is_some_and(Vec::is_empty))
                && !store.vault_publication_lock.is_owned_by_current_thread()
                && matches!(
                    self.replication_role(),
                    crate::replication::ReplicationRole::Standalone
                )
                && !self.has_cluster_coordinator()
                && self.primary_replication().is_none()
                && !self.insert_may_emit_events(query)
                && !self.needs_constraint_publication(&query.table)
                && !self.index_store_ref().has_unique_index(&query.table)
                && matches!(self.vcs_is_versioned(&query.table), Ok(false))
        });
        let mut pending = None;
        let published = deletions
            .publish(self, || {
                updates.prepare()?;
                if simple_document
                    .is_some_and(|q| store.can_group_document_insert(&q.table, &actions))
                {
                    // The outer delete scope and the nested enqueue fence must
                    // both be gone before waiting for other document writers.
                    pending = store
                        .enqueue_deferred_store_wal_actions(actions)
                        .map_err(|err| RedDBError::Internal(err.to_string()))?;
                    if pending.is_none() {
                        writer.commit();
                    }
                    updates.commit();
                    return Ok(());
                }
                if one_record {
                    super::transactional_replication::forget_outdated_rows(&store, &mut records)?;
                    records = super::queue_records::join(records);
                }
                let logged = self.log_rows_and_records(actions, records, 0)?;
                *last_lsn = self.finish_logged_records(logged)?;
                self.publish_turbo_batch(connection_id);
                if let Some(writer) = &mut graph_writer {
                    writer.commit();
                }
                writer.commit();
                updates.commit();
                Ok(())
            })
            .and_then(|()| {
                if let Some((append, _)) = pending {
                    #[cfg(test)]
                    DOCUMENT_BEFORE_WAIT.with(|hook| {
                        if let Some(pause) = hook.take() {
                            pause();
                        }
                    });
                    append
                        .complete_document_insert(|| writer.commit())
                        .map_err(|err| RedDBError::Internal(err.to_string()))?;
                }
                Ok(())
            });
        if published.is_err() {
            self.remove_refused_rows(inserted);
        }
        self.flush_deferred_cache_invalidation();
        published?;
        result
    }

    /// Take the rows of a statement out of memory whose log record was
    /// refused.
    fn remove_refused_rows(&self, inserted: Vec<(String, Vec<EntityId>)>) {
        let store = self.db().store();
        for (collection, ids) in inserted {
            // Another statement can use a new series as soon as it is listed.
            if collection == super::impl_timeseries::TIMESERIES_SERIES_COLLECTION {
                continue;
            }
            let topology = self.index_store_ref().collection_topology_lock(&collection);
            // The topology lock comes before the store lock.
            let _topology = (!store.vault_publication_lock.is_owned_by_current_thread())
                .then(|| topology.read());
            let _publication = store.vault_publication_lock.lock();
            if let Some(manager) = store.get_collection(&collection) {
                let removed = self.index_store_ref().index_entity_delete_from_manager(
                    &collection,
                    &manager,
                    &ids,
                );
                if let Err(error) = removed {
                    tracing::error!(%error, collection, "an index keeps a refused row");
                }
            }
            if store.context_index().is_collection_enabled(&collection) {
                for id in &ids {
                    store.context_index().remove_entity(*id);
                }
            }
            store.remove_refused_rows(&collection, &ids);
        }
    }

    pub(crate) fn with_graph_insert_for_dml<T>(
        &self,
        query: &InsertQuery,
        f: impl FnOnce() -> RedDBResult<T>,
    ) -> RedDBResult<T> {
        // Always wrap DOCUMENT autocommit inserts in `with_insert_writer`
        // so single-row and multi-row inserts share ONE commit-boundary MVCC XID
        // (`xmin > 0`, published atomically after WAL commit) instead of leaving
        // `xmin = 0` (`XID_NONE`) visible to concurrent `REPEATABLE READ` snapshots.
        let is_document_insert = matches!(query.entity_type, InsertEntityType::Document)
            || (matches!(query.entity_type, InsertEntityType::Row)
                && self
                    .inner
                    .db
                    .snapshot()
                    .collection_contract_arc(&query.table)
                    .is_some_and(|c| {
                        c.declared_model == crate::catalog::CollectionModel::Document
                    }));
        if is_document_insert {
            self.with_insert_writer(Some(query), None, f)
        } else if Self::is_vector_batch(query)
            || (matches!(
                query.entity_type,
                InsertEntityType::Node | InsertEntityType::Edge | InsertEntityType::Vector
            ) && (self.vcs_is_versioned(&query.table)?
                || self.has_graph_contract(&query.table)))
        {
            // All rows need the same active xmin from their first save. WAL
            // capture alone would leave a failed statement's prefix visible.
            self.with_versioned_graph_insert(f)
        } else {
            // Batch multi-row autocommit INSERTs for TimeSeries models into a
            // single atomic WAL commit instead of issuing one fsync per row
            // (table rows already use `bulk_insert`).
            let batch_multi_row_wal = (query.values.len() > 1 || query.value_exprs.len() > 1)
                && matches!(query.entity_type, InsertEntityType::Row)
                && self
                    .inner
                    .db
                    .snapshot()
                    .collection_contract_arc(&query.table)
                    .is_some_and(|c| c.declared_model.is_timeseries());
            self.with_deferred_store_wal_for_dml(
                self.insert_may_emit_events(query) || batch_multi_row_wal,
                f,
            )
        }
    }

    pub(crate) fn rollback_connection(
        &self,
        connection_id: u64,
    ) -> RedDBResult<Option<crate::storage::transaction::snapshot::TxnContext>> {
        let _turn = self.turn_to_roll_back(connection_id);
        self.undo_connection(connection_id)
    }

    pub(super) fn undo_connection(
        &self,
        connection_id: u64,
    ) -> RedDBResult<Option<crate::storage::transaction::snapshot::TxnContext>> {
        // Keep writer XIDs active until undo has consumed their row fields.
        // Otherwise GC can reclaim an aborted version while undo waits for
        // index backfill, leaving the version's secondary-index entries behind.
        let undo = self.revive_pending_versioned_updates(connection_id);
        self.revive_pending_tombstones(connection_id);
        let context = self.inner.transaction_state.rollback(connection_id);
        self.discard_pending_queue_dedup(connection_id);
        self.discard_pending_kv_watch_events(connection_id);
        self.discard_pending_queue_wakes(connection_id);
        self.discard_pending_store_wal_actions(connection_id);
        self.release_pending_claim_locks(connection_id);
        self.discard_pending_vault_writes(connection_id)?;
        undo?;
        Ok(context)
    }

    /// Record that the running transaction has marked `id` in `collection`
    /// for deletion (Phase 2.3.2b MVCC tombstones). `stamper_xid` is the
    /// xid that was written into `xmax` — either the parent txn xid or
    /// the innermost savepoint sub-xid. Savepoint rollback filters by
    /// this xid to revive only its own tombstones.
    pub(crate) fn record_pending_tombstone(
        &self,
        conn_id: u64,
        collection: &str,
        id: crate::storage::unified::entity::EntityId,
        stamper_xid: crate::storage::transaction::snapshot::Xid,
        previous_xmax: crate::storage::transaction::snapshot::Xid,
        branch_epoch: Option<u64>,
        replaced: ReplacedVersion,
    ) {
        self.inner
            .pending_tombstones
            .write()
            .entry(conn_id)
            .or_default()
            .push((
                collection.to_string(),
                id,
                stamper_xid,
                previous_xmax,
                branch_epoch,
                replaced,
            ));
    }

    pub(crate) fn record_pending_versioned_update(
        &self,
        conn_id: u64,
        collection: &str,
        old_id: crate::storage::unified::entity::EntityId,
        new_id: crate::storage::unified::entity::EntityId,
        stamper_xid: crate::storage::transaction::snapshot::Xid,
        previous_xmax: crate::storage::transaction::snapshot::Xid,
        replaced: ReplacedVersion,
    ) {
        self.inner
            .pending_versioned_updates
            .write()
            .entry(conn_id)
            .or_default()
            .push((
                collection.to_string(),
                old_id,
                new_id,
                stamper_xid,
                previous_xmax,
                replaced,
            ));
    }

    pub(crate) fn record_pending_queue_dedup(
        &self,
        conn_id: u64,
        queue: &str,
        dedup_key: &str,
        metadata_id: crate::storage::unified::entity::EntityId,
    ) {
        self.inner
            .pending_queue_dedup
            .write()
            .entry(conn_id)
            .or_default()
            .push((queue.to_string(), dedup_key.to_string(), metadata_id));
    }

    pub(crate) fn with_deferred_store_wal_if_transaction<T>(
        &self,
        f: impl FnOnce() -> RedDBResult<T>,
    ) -> RedDBResult<T> {
        let conn_id = current_connection_id();
        if !self.inner.transaction_state.in_transaction(conn_id) {
            return f();
        }
        let _turn = self.turn_to_write()?;

        let logical_start = self
            .inner
            .pending_logical_records
            .lock()
            .get(&conn_id)
            .map_or(0, |pending| pending.len());
        let changes_start = self
            .inner
            .pending_changes
            .lock()
            .get(&conn_id)
            .map_or(0, |pending| pending.received());
        let capture = DmlWalCapture::begin(self, true);
        let result = f();
        let CapturedDmlWal {
            mut actions,
            graph_writer,
            ..
        } = capture.finish();
        // A rollback hides these rows, so nothing has to remember them.
        drop(actions.take_inserted());
        if graph_writer.is_some() {
            return Err(RedDBError::InvalidOperation(
                "autocommit graph writer cannot join a transaction WAL capture".to_string(),
            ));
        }
        self.flush_deferred_cache_invalidation();
        match result {
            Ok(value) => {
                self.record_pending_store_wal_actions(conn_id, actions);
                Ok(value)
            }
            Err(err) => {
                if let Some(records) = self.inner.pending_logical_records.lock().get_mut(&conn_id) {
                    records.truncate(logical_start);
                }
                if let Some(changes) = self.inner.pending_changes.lock().get_mut(&conn_id) {
                    changes.back_to(changes_start);
                }
                Err(err)
            }
        }
    }

    /// The caller holds the publication fence. Keep individual WAL actions
    /// bounded while appending the complete set before CDC or row visibility.
    pub(super) fn persist_delete_postimages(
        &self,
        collection: &str,
        entities: &[UnifiedEntity],
    ) -> RedDBResult<()> {
        let store = self.db().store();
        if entities.len() > 1
            && (store.config().embedded_wal_path.is_some()
                || entities.len() > reddb_engine::storage::segment::CHECKPOINT_MUTATIONS_MAX
                || store.pager().is_none())
        {
            let stamp = entities[0].xmax;
            if stamp != 0
                && entities
                    .iter()
                    .all(|e| e.xmax == stamp && e.branch_version().is_none())
            {
                let ids: Vec<EntityId> = entities.iter().map(|e| e.id).collect();
                store.persist_bulk_stamp_xmax(collection, stamp, None, &ids)?;
                return Ok(());
            }
        }
        let size = super::impl_dml::UPDATE_APPLY_CHUNK_SIZE;
        let capture = (entities.len() > size && !UnifiedStore::deferred_store_wal_capture_active())
            .then(|| DmlWalCapture::begin(self, false));
        for chunk in entities.chunks(size) {
            store.persist_entities_to_pager_wal_only(collection, chunk)?;
        }
        if let Some(capture) = capture {
            store.append_deferred_store_wal_actions(capture.finish().actions)?;
        }
        Ok(())
    }

    pub(crate) fn with_deferred_store_wal_for_dml<T>(
        &self,
        capture_autocommit_events: bool,
        f: impl FnOnce() -> RedDBResult<T>,
    ) -> RedDBResult<T> {
        self.with_deferred_store_wal_and_records(capture_autocommit_events, None, f)
    }

    /// A `DELETE` with events keeps its row locks until everything is written,
    /// and that step needs the topology. So the topology comes first and stays.
    pub(crate) fn with_deferred_store_wal_for_delete<T>(
        &self,
        query: &DeleteQuery,
        f: impl FnOnce() -> RedDBResult<T>,
    ) -> RedDBResult<T> {
        self.with_deferred_store_wal_and_records(
            self.delete_may_emit_events(query),
            Some(&query.table),
            f,
        )
    }

    /// The same choice as in `execute_delete`.
    fn locks_to_delete_from(&self, table: &str) -> RedDBResult<LocksOfDelete> {
        Ok(
            if self.vcs_is_versioned(table)? || self.needs_constraint_publication(table) {
                LocksOfDelete::All(self.locks_to_change(table))
            } else {
                LocksOfDelete::Rows(self.locks_before_keys(table))
            },
        )
    }

    /// A whole statement, and then its records for the replicas.
    fn with_deferred_store_wal_and_records<T>(
        &self,
        capture_autocommit_events: bool,
        deletes_from: Option<&str>,
        f: impl FnOnce() -> RedDBResult<T>,
    ) -> RedDBResult<T> {
        let mut last_lsn = 0;
        let result = self.with_deferred_store_wal(
            capture_autocommit_events,
            CheckpointBoundary::Statement,
            deletes_from,
            &mut last_lsn,
            f,
        );
        let sent = self.send_logged_records(last_lsn);
        let value = result?;
        sent?;
        Ok(value)
    }

    /// One chunk of a statement that is already running. The statement took
    /// its checkpoint by volume, if one was due, before it began; between its
    /// chunks only memory can ask for another, unless the statement said the
    /// collection is one a checkpoint should not be left to copy.
    ///
    /// Sets `last_lsn` to the last record that was logged with the chunk. The
    /// statement sends the records after its indexes have the new rows.
    pub(crate) fn with_deferred_store_wal_for_dml_chunk<T>(
        &self,
        last_lsn: &mut u64,
        f: impl FnOnce() -> RedDBResult<T>,
    ) -> RedDBResult<T> {
        let boundary = if CHUNKS_CHECKPOINT_BY_VOLUME.with(|allowed| allowed.get()) {
            CheckpointBoundary::LargeUpdateChunk
        } else {
            CheckpointBoundary::Growth
        };
        self.with_deferred_store_wal(true, boundary, None, last_lsn, f)
    }

    /// Decide, for the chunks a statement is about to write, whether a
    /// checkpoint by volume may come between them. Holds until dropped.
    pub(crate) fn chunk_checkpoints_for(&self, collection: &str, rows: usize) -> ChunkCheckpoints {
        let allowed = self
            .inner
            .db
            .snapshot()
            .store()
            .chunks_checkpoint_by_volume(collection, rows);
        ChunkCheckpoints(CHUNKS_CHECKPOINT_BY_VOLUME.with(|slot| slot.replace(allowed)))
    }

    fn with_deferred_store_wal<T>(
        &self,
        capture_autocommit_events: bool,
        boundary: CheckpointBoundary,
        deletes_from: Option<&str>,
        last_lsn: &mut u64,
        f: impl FnOnce() -> RedDBResult<T>,
    ) -> RedDBResult<T> {
        let conn_id = current_connection_id();
        if self.inner.transaction_state.in_transaction(conn_id) {
            return self.with_deferred_store_wal_if_transaction(f);
        }
        self.checkpoint_when_due(0, boundary)?;
        if !capture_autocommit_events {
            return f();
        }

        let locks = match deletes_from {
            Some(table) => Some(self.locks_to_delete_from(table)?),
            None => None,
        };
        let _locks = locks.as_ref().map(LocksOfDelete::lock);
        let _event_pushes = EventPushes(self);
        let deletions = super::delete_publication::DeletePublicationScope::begin();
        let updates = DeferredUpdates::begin();
        let capture = DmlWalCapture::begin(self, false);
        let result = f();
        let CapturedDmlWal {
            mut actions,
            mut records,
            mut graph_writer,
        } = capture.finish();
        let has_private_rows = deletions.has_pending() || graph_writer.is_some();
        // A chunk that fails has not handed over its records. Take its rows
        // back too, or the replicas would miss them.
        let chunk_without_records =
            boundary != CheckpointBoundary::Statement && self.primary_replication().is_some();
        if result.is_err() && (has_private_rows || chunk_without_records) {
            self.remove_refused_rows(actions.take_inserted());
            self.flush_deferred_cache_invalidation();
            return result;
        }
        let inserted = if result.is_ok() {
            actions.take_inserted()
        } else {
            // What else the statement changed stands in memory and needs its
            // log record; its rows can go.
            let series = super::impl_timeseries::TIMESERIES_SERIES_COLLECTION;
            let refused = actions.leave_out_inserted(series);
            leave_out_records(&mut records, &refused);
            self.remove_refused_rows(refused);
            Vec::new()
        };
        let waits_inside = has_private_rows || records.is_empty();
        let mut waiting = None;
        let published = deletions
            .publish(self, || {
                updates.prepare()?;
                let logged = self.log_rows_and_records(actions, records, 0)?;
                if waits_inside {
                    *last_lsn = self.finish_logged_records(logged)?;
                    if let Some(writer) = &mut graph_writer {
                        writer.commit();
                    }
                    updates.commit();
                } else {
                    updates.note_logged(&self.snapshot_manager());
                    waiting = Some(logged);
                }
                Ok(())
            })
            .and_then(|()| {
                // Without the fence, so that other writers share the disk write.
                if let Some(logged) = waiting {
                    *last_lsn = self.finish_logged_records(logged)?;
                    #[cfg(test)]
                    self.index_store_ref().mutation_test_hook(
                        "",
                        crate::runtime::MutationTestPhase::LoggedBeforeCommit,
                    );
                    updates.commit();
                }
                Ok(())
            });
        if published.is_err() {
            self.remove_refused_rows(inserted);
        }
        self.flush_deferred_cache_invalidation();
        published?;
        result
    }

    pub(crate) fn insert_may_emit_events(&self, query: &InsertQuery) -> bool {
        !query.suppress_events
            && self.collection_has_event_subscriptions_for_operation(
                &query.table,
                crate::catalog::SubscriptionOperation::Insert,
            )
    }

    pub(crate) fn update_may_emit_events(&self, query: &UpdateQuery) -> bool {
        !query.suppress_events
            && self.collection_has_event_subscriptions_for_operation(
                &query.table,
                crate::catalog::SubscriptionOperation::Update,
            )
    }

    pub(crate) fn delete_may_emit_events(&self, query: &DeleteQuery) -> bool {
        !query.suppress_events
            && self.collection_has_event_subscriptions_for_operation(
                &query.table,
                crate::catalog::SubscriptionOperation::Delete,
            )
    }

    fn collection_has_event_subscriptions_for_operation(
        &self,
        collection: &str,
        operation: crate::catalog::SubscriptionOperation,
    ) -> bool {
        let Some(contract) = self.db().collection_contract_arc(collection) else {
            return false;
        };
        contract.subscriptions.iter().any(|subscription| {
            subscription.enabled
                && (subscription.ops_filter.is_empty()
                    || subscription.ops_filter.contains(&operation))
        })
    }

    pub(crate) fn record_pending_store_wal_actions(
        &self,
        conn_id: u64,
        actions: crate::storage::unified::DeferredStoreWalActions,
    ) {
        if actions.is_empty() {
            return;
        }
        let xid = self.current_xid().map(OpenXid::for_bookkeeping);
        // The check covers every collection that has or can have an index. A
        // system collection can't get one from `CREATE INDEX`, and some of
        // its rows change at once, whatever the transaction does.
        let unindexed = |name: &str| {
            super::impl_ddl::is_system_schema_name(name)
                && self.index_store_ref().list_indices(name).is_empty()
        };
        debug_assert_eq!(
            xid.and_then(|xid| {
                let manager = self.snapshot_manager();
                actions.changed_collection(|name| {
                    !unindexed(name) && !manager.counts_as_writer_of(xid, name)
                })
            }),
            None,
            "a transaction changed rows without `write_xid`"
        );
        let mut guard = self.inner.pending_store_wal_actions.write();
        guard
            .entry(conn_id)
            .or_default()
            .push((xid.unwrap_or(0), actions));
    }

    /// Whether the COMMIT of `conn_id` may give back the store lock while it
    /// waits for the disk. Call it before the COMMIT takes the lock for the
    /// changes: what it holds already it can't give back.
    ///
    /// Not on a primary, whose replicas get the changes in the order of the
    /// log, not for SERIALIZABLE, whose check looks at what is committed, not
    /// for messages with a `DEDUP` key, which a single push looks for among the
    /// rows it sees, and not for vectors that go into an index in memory after
    /// they are logged: a checkpoint could cut the log before that.
    pub(super) fn can_commit_without_lock(
        &self,
        conn_id: u64,
        isolation: crate::storage::transaction::IsolationLevel,
    ) -> bool {
        let owner = (Arc::as_ptr(&self.inner) as usize, conn_id);
        isolation != crate::storage::transaction::IsolationLevel::Serializable
            && self.primary_replication().is_none()
            && !self
                .inner
                .db
                .snapshot()
                .store()
                .vault_publication_lock
                .is_owned_by_current_thread()
            && self
                .inner
                .pending_logical_records
                .lock()
                .get(&conn_id)
                .is_none_or(|records| records.is_empty())
            && !self.inner.pending_queue_dedup.read().contains_key(&conn_id)
            && TURBO_BATCH.with(|slot| {
                let batch = slot.borrow();
                batch.as_ref().is_none_or(|batch| batch.owner != owner)
            })
    }

    /// Logs the changes of a transaction, whose numbers are `own_xids`, and
    /// returns when they are on disk. Keep what it returns until the transaction
    /// is visible: the store lock, or the promise that no checkpoint starts.
    ///
    /// Without the lock nobody sees the rows yet, but whoever changes one of
    /// them has lost. An error gives back the lock as well.
    pub(super) fn log_transaction<'a>(
        &self,
        conn_id: u64,
        own_xids: &HashSet<crate::storage::transaction::snapshot::Xid>,
        publication: PublicationFenceGuard<'a>,
        may_wait_later: bool,
    ) -> RedDBResult<(Option<PublicationFenceGuard<'a>>, Option<BatchOnDisk>)> {
        if !may_wait_later {
            self.flush_pending_store_wal_actions(conn_id)?;
            return Ok((Some(publication), None));
        }
        self.inner.pending_logical_records.lock().remove(&conn_id);
        let actions = self.take_pending_store_wal_actions(conn_id);
        let store = self.inner.db.snapshot().store();
        let failed =
            |error: crate::storage::unified::StoreError| RedDBError::Internal(error.to_string());
        let Some(queued) = store.queue_transaction(actions).map_err(failed)? else {
            return Ok((Some(publication), None));
        };
        let snapshots = self.snapshot_manager();
        for xid in own_xids {
            if snapshots.is_active(*xid) {
                snapshots.note_logged(*xid);
            }
        }
        drop(publication);
        #[cfg(test)]
        self.index_store_ref()
            .mutation_test_hook("", super::index_store::MutationTestPhase::TransactionQueued);
        // Other transactions share this flush.
        let on_disk = queued.wait_for_the_disk().map_err(failed)?;
        Ok((None, Some(on_disk)))
    }

    pub(crate) fn flush_pending_store_wal_actions(&self, conn_id: u64) -> RedDBResult<()> {
        let actions = self.take_pending_store_wal_actions(conn_id);
        self.commit_transactional_replication(conn_id, actions)?;
        self.publish_turbo_batch(conn_id);
        Ok(())
    }

    /// The changes of the transaction, without those of savepoints that were
    /// rolled back.
    fn take_pending_store_wal_actions(
        &self,
        conn_id: u64,
    ) -> crate::storage::unified::DeferredStoreWalActions {
        let groups = self
            .inner
            .pending_store_wal_actions
            .write()
            .remove(&conn_id)
            .unwrap_or_default();
        let mut actions = crate::storage::unified::DeferredStoreWalActions::default();
        for (xid, group) in groups {
            if !self.snapshot_manager().is_aborted(xid) {
                actions.extend(group);
            }
        }
        actions
    }

    pub(crate) fn discard_pending_store_wal_actions(&self, conn_id: u64) {
        self.inner.pending_commit_policies.lock().remove(&conn_id);
        self.inner.pending_logical_records.lock().remove(&conn_id);
        self.inner
            .pending_store_wal_actions
            .write()
            .remove(&conn_id);
    }

    fn xid_conflicts_with_snapshot(
        &self,
        xid: crate::storage::transaction::snapshot::Xid,
        snapshot: &crate::storage::transaction::snapshot::Snapshot,
        own_xids: &std::collections::HashSet<crate::storage::transaction::snapshot::Xid>,
    ) -> bool {
        !own_xids.contains(&xid)
            && (xid > snapshot.xid || snapshot.in_progress.contains(&xid))
            && self.xid_is_committed(xid)
    }

    /// Also for a writer that is in the log and waits for the disk: whoever
    /// comes after it must not change the same row.
    pub(crate) fn xid_is_committed(&self, xid: u64) -> bool {
        if xid == 0 {
            return false;
        }
        let snapshots = self.snapshot_manager();
        !snapshots.is_undecided(xid) && !snapshots.is_aborted(xid)
    }

    pub(crate) fn check_autocommit_predecessor(
        &self,
        collection: &str,
        logical_id: crate::storage::EntityId,
        xmax: u64,
    ) -> RedDBResult<()> {
        if xmax != 0 && !self.snapshot_manager().is_aborted(xmax) {
            return Err(Self::conflict_error(collection, logical_id, xmax));
        }
        Ok(())
    }

    pub(super) fn conflict_error(
        collection: &str,
        logical_id: crate::storage::unified::entity::EntityId,
        xid: crate::storage::transaction::snapshot::Xid,
    ) -> RedDBError {
        RedDBError::Query(format!(
            "serialization conflict: table row {collection}/{} was modified by concurrent transaction {xid}",
            logical_id.raw()
        ))
    }

    /// The versions of the table `collection` that other writers closed since
    /// `snapshot`, each with its writer. `None` if that is not known.
    ///
    /// Whoever makes a new version of a row closes the one before it, and the
    /// snapshot manager lists what is closed in a table. There is no list for
    /// documents, keys and everything else, nor on a server that has applied
    /// changes of another one.
    fn closed_in_table_since(
        &self,
        collection: &str,
        snapshot: &crate::storage::transaction::snapshot::Snapshot,
        own_xids: &HashSet<crate::storage::transaction::snapshot::Xid>,
    ) -> Option<
        Vec<(
            crate::storage::transaction::snapshot::Xid,
            crate::storage::transaction::snapshot::ClosedVersion,
        )>,
    > {
        self.db()
            .collection_contract_arc(collection)
            .filter(|contract| contract.declared_model == crate::catalog::CollectionModel::TABLE)?;
        self.snapshot_manager().closed_by_others_since(
            snapshot,
            own_xids,
            collection,
            crate::storage::transaction::snapshot::CLOSED_ROWS_MAX,
        )
    }

    /// What the open transactions found on the versions of `collection` that
    /// they marked: by version and transaction, the mark before.
    fn marks_found_by_open_writers(
        &self,
        collection: &str,
    ) -> HashMap<
        (
            crate::storage::EntityId,
            crate::storage::transaction::snapshot::Xid,
        ),
        crate::storage::transaction::snapshot::Xid,
    > {
        let mut found = HashMap::new();
        for updates in self.inner.pending_versioned_updates.read().values() {
            for (name, old_id, _, xid, previous, _) in updates {
                if name == collection {
                    found.entry((*old_id, *xid)).or_insert(*previous);
                }
            }
        }
        for tombstones in self.inner.pending_tombstones.read().values() {
            for (name, id, xid, previous, ..) in tombstones {
                if name == collection {
                    found.entry((*id, *xid)).or_insert(*previous);
                }
            }
        }
        found
    }

    /// Fails if somebody else has changed one of the `written` rows of
    /// `collection` and committed since `snapshot`. The answer does not depend
    /// on which versions a checkpoint has moved to the disk.
    ///
    /// Every version but the first closed the one before it, so the version
    /// that the transaction replaced knows who came after it. If the last one to
    /// mark it is still open, that one has noted which mark it found. The other
    /// versions of a row are looked for only if such a note is missing, because
    /// an undo is running, and on a branch.
    fn check_rows_written_by_others(
        &self,
        collection: &str,
        written: &[&WrittenRow],
        snapshot: &crate::storage::transaction::snapshot::Snapshot,
        own_xids: &HashSet<crate::storage::transaction::snapshot::Xid>,
    ) -> RedDBResult<()> {
        let store = self.inner.db.snapshot().store();
        let Some(manager) = store.get_collection(collection) else {
            return Ok(());
        };
        for row in written {
            let maker = row
                .replaced
                .replaced_another
                .then_some(row.replaced.made_by);
            for xid in maker.into_iter().chain([row.previous_xmax]) {
                if self.xid_conflicts_with_snapshot(xid, snapshot, own_xids) {
                    return Err(Self::conflict_error(collection, row.replaced.row, xid));
                }
            }
        }

        let on_branch = written.iter().any(|row| row.branch.is_some());
        let closed = if on_branch {
            None
        } else {
            self.closed_in_table_since(collection, snapshot, own_xids)
        };
        // Rows of which a committed writer said that it closes a version. It
        // can have failed before it did: the version itself decides.
        let mut touched = HashSet::new();
        if let Some(closed) = &closed {
            let mut rows = HashSet::with_capacity(written.len());
            let mut versions = HashMap::with_capacity(written.len());
            for row in written {
                rows.insert(row.replaced.row);
                versions.insert(row.old_id, row.replaced.row);
            }
            for (writer, version) in closed {
                let row = version
                    .row
                    .or_else(|| versions.get(&version.id).copied())
                    .filter(|row| rows.contains(row));
                if let Some(row) = row {
                    if self.xid_is_committed(*writer) {
                        touched.insert(row);
                    }
                }
            }
            if touched.is_empty() {
                return Ok(());
            }
        }

        let mut unsure = HashSet::new();
        let mut marks_found = None;
        for row in written {
            if closed.is_some() && !touched.contains(&row.replaced.row) {
                continue;
            }
            let mark = |version: &crate::storage::UnifiedEntity| {
                row.branch
                    .map_or(version.xmax, |epoch| version.branch_xmax(epoch))
            };
            let mut xmax = match manager.get_with(row.old_id, mark) {
                Some(xmax) => xmax,
                None => match manager.try_get(row.old_id, usize::MAX)? {
                    Some(version) => mark(&version),
                    None if row.replaced.is_state || own_xids.contains(&row.replaced.made_by) => {
                        continue
                    }
                    // A TRUNCATE or a DELETE that keeps no old versions.
                    None => {
                        return Err(RedDBError::Query(format!(
                            "serialization conflict: table row {collection}/{} was removed by another client",
                            row.replaced.row.raw()
                        )))
                    }
                },
            };
            let mut seen = HashSet::new();
            loop {
                if self.xid_conflicts_with_snapshot(xmax, snapshot, own_xids) {
                    return Err(Self::conflict_error(collection, row.replaced.row, xmax));
                }
                if xmax == 0 || own_xids.contains(&xmax) || self.xid_is_committed(xmax) {
                    break;
                }
                let found =
                    marks_found.get_or_insert_with(|| self.marks_found_by_open_writers(collection));
                match found.get(&(row.old_id, xmax)) {
                    Some(previous) if seen.insert(xmax) => xmax = *previous,
                    _ => {
                        unsure.insert(row.replaced.row);
                        break;
                    }
                }
            }
        }
        if on_branch {
            unsure = written.iter().map(|row| row.replaced.row).collect();
        }
        if unsure.is_empty() {
            return Ok(());
        }

        #[cfg(test)]
        COMMIT_CONFLICT_WALKS.with(|walks| walks.set(walks.get() + 1));
        let mut own_versions = HashSet::with_capacity(written.len() * 2);
        let mut branches = HashMap::new();
        for row in written {
            own_versions.insert(row.old_id);
            own_versions.extend(row.new_id);
            branches.insert(row.replaced.row, row.branch);
        }
        let conflict = |version: &crate::storage::UnifiedEntity| {
            let row = version.logical_id();
            if !unsure.contains(&row) || own_versions.contains(&version.id) {
                return None;
            }
            let of_other_branch = branches[&row].is_some_and(|epoch| {
                version
                    .branch_version()
                    .is_some_and(|version| version.origin != epoch)
            });
            [version.xmin, version.xmax]
                .into_iter()
                .find(|xid| {
                    !of_other_branch && self.xid_conflicts_with_snapshot(*xid, snapshot, own_xids)
                })
                .map(|xid| Self::conflict_error(collection, row, xid))
        };
        let mut found = None;
        let visit = |version: &crate::storage::UnifiedEntity| {
            found = conflict(version);
            found.is_none()
        };
        if on_branch {
            manager.for_each_entity(visit);
        } else {
            manager.try_for_each_entity(usize::MAX, visit)?;
        }
        found.map_or(Ok(()), Err)
    }

    pub(crate) fn check_table_row_write_conflicts(
        &self,
        conn_id: u64,
        snapshot: &crate::storage::transaction::snapshot::Snapshot,
        own_xids: &std::collections::HashSet<crate::storage::transaction::snapshot::Xid>,
        isolation: crate::storage::transaction::IsolationLevel,
    ) -> RedDBResult<()> {
        let mut written = Vec::new();
        let store = self.inner.db.snapshot().store();
        if let Some(updates) = self.inner.pending_versioned_updates.read().get(&conn_id) {
            for (collection, old_id, new_id, _, previous_xmax, replaced) in updates {
                let branch = store.get_collection(collection).and_then(|manager| {
                    manager
                        .get_with(*new_id, |version| {
                            version.branch_version().map(|version| version.origin)
                        })
                        .flatten()
                });
                written.push(WrittenRow {
                    collection: collection.clone(),
                    replaced: *replaced,
                    old_id: *old_id,
                    new_id: Some(*new_id),
                    previous_xmax: *previous_xmax,
                    branch,
                });
            }
        }
        if let Some(tombstones) = self.inner.pending_tombstones.read().get(&conn_id) {
            for (collection, id, _, previous_xmax, branch, replaced) in tombstones {
                written.push(WrittenRow {
                    collection: collection.clone(),
                    replaced: *replaced,
                    old_id: *id,
                    new_id: None,
                    previous_xmax: *previous_xmax,
                    branch: *branch,
                });
            }
        }
        let mut by_collection = std::collections::BTreeMap::<&str, Vec<&WrittenRow>>::new();
        for row in &written {
            by_collection.entry(&row.collection).or_default().push(row);
        }
        for (collection, rows) in &mut by_collection {
            // Neighbours are on the same page, if they have to be read.
            rows.sort_unstable_by_key(|row| row.old_id);
            self.check_rows_written_by_others(collection, rows, snapshot, own_xids)?;
        }

        let serializable = isolation == crate::storage::transaction::IsolationLevel::Serializable;
        let serializable_write_set: HashSet<_> = written
            .iter()
            .filter(|_| serializable)
            .map(|row| (row.collection.clone(), row.replaced.row))
            .collect();
        if serializable
            && self
                .inner
                .transaction_state
                .snapshot_manager()
                .serializable_commit_would_be_dangerous(
                    *own_xids.iter().min().unwrap_or(&0),
                    &serializable_write_set,
                )
        {
            return Err(RedDBError::Query(
                "serialization conflict: serializable transaction would complete rw-antidependency dangerous structure".to_string(),
            ));
        }

        Ok(())
    }

    /// The running transaction stores rows for these keys.
    pub(super) fn record_pending_kv_keys<'k>(
        &self,
        collection: &str,
        keys: impl Iterator<Item = &'k str>,
    ) {
        let Some(xid) = self.current_xid().map(OpenXid::for_bookkeeping) else {
            return;
        };
        self.inner
            .pending_kv_keys
            .write()
            .entry(current_connection_id())
            .or_default()
            .extend(keys.map(|key| (xid, collection.to_string(), key.to_string())));
    }

    /// The keys that the transaction wrote, with their locks. COMMIT holds
    /// them, as `KV PUT` does, from its look for rows of other writers until
    /// its own rows are visible. Take them before the publication fence.
    pub(super) fn lock_written_keys(&self, conn_id: u64) -> WrittenKeys {
        let mut keys = std::collections::BTreeMap::<_, Vec<_>>::new();
        if let Some(pending) = self.inner.pending_kv_keys.read().get(&conn_id) {
            for (_, collection, key) in pending {
                keys.entry(collection.clone())
                    .or_default()
                    .push(key.clone());
            }
        }
        let mut locks = Vec::new();
        for (collection, keys) in &mut keys {
            keys.sort_unstable();
            keys.dedup();
            locks.extend(
                self.inner
                    .rmw_locks
                    .lock_all(collection, keys.iter().map(String::as_str)),
            );
        }
        WrittenKeys {
            keys,
            _locks: locks,
        }
    }

    /// Refuse a COMMIT that would leave a key with two rows: another writer
    /// stored one after this transaction began.
    pub(super) fn check_key_write_conflicts(
        &self,
        written: &WrittenKeys,
        snapshot: &crate::storage::transaction::snapshot::Snapshot,
        own_xids: &std::collections::HashSet<crate::storage::transaction::snapshot::Xid>,
    ) -> RedDBResult<()> {
        let store = self.inner.db.snapshot().store();
        for (collection, keys) in &written.keys {
            let Some(rows) = store.get_collection(collection) else {
                continue;
            };
            let manager = self.snapshot_manager();
            let now = manager.fresh_read_snapshot();
            let branch = if self.vcs_is_versioned(collection)? {
                self.vcs_branch_read_view(&now, None)?
            } else {
                None
            };
            let view = super::impl_core::SnapshotContext {
                branch,
                snapshot: now,
                manager,
                own_xids: own_xids.clone(),
                requires_index_fallback: false,
                hidden_writers_only: false,
                serializable_reader: None,
            };
            for key in keys {
                for (row, _) in rows.try_visible_key_entities(key, &view)? {
                    if self.xid_conflicts_with_snapshot(row.xmin, snapshot, own_xids) {
                        return Err(RedDBError::Query(format!(
                            "serialization conflict: key {collection}.{key} was modified by concurrent transaction {}",
                            row.xmin
                        )));
                    }
                }
            }
        }
        Ok(())
    }

    /// A COMMIT that waited for the store lock while this server became a
    /// replica must not store anything.
    pub(crate) fn check_changes_can_be_stored(&self, has_changes: bool) -> RedDBResult<()> {
        if has_changes && self.inner.write_gate.is_replica() {
            return Err(RedDBError::ReadOnly(
                "this server is a replica: the transaction is rolled back, \
                 repeat it on the primary"
                    .to_string(),
            ));
        }
        Ok(())
    }

    pub(crate) fn check_queue_dedup_write_conflicts(
        &self,
        conn_id: u64,
        snapshot: &crate::storage::transaction::snapshot::Snapshot,
        own_xids: &std::collections::HashSet<crate::storage::transaction::snapshot::Xid>,
    ) -> RedDBResult<()> {
        let pending = self
            .inner
            .pending_queue_dedup
            .read()
            .get(&conn_id)
            .cloned()
            .unwrap_or_default();
        if pending.is_empty() {
            return Ok(());
        }

        let store = self.inner.db.snapshot().store();
        let Some(manager) = store.get_collection(crate::runtime::impl_queue::QUEUE_META_COLLECTION)
        else {
            return Ok(());
        };

        for (queue, dedup_key, metadata_id) in pending {
            // With row policies, tenants don't share keys, see
            // `find_queue_duplicate`.
            let tenant = |row: &crate::storage::unified::entity::RowData| {
                crate::runtime::impl_queue::row_text(row, "tenant")
            };
            let own_tenant = manager
                .get(metadata_id)
                .and_then(|entity| entity.data.as_row().and_then(tenant));
            for candidate in manager.query_all(|entity| {
                entity.data.as_row().is_some_and(|row| {
                    crate::runtime::impl_queue::row_text(row, "kind").as_deref()
                        == Some(crate::runtime::impl_queue::KIND_QUEUE_PUSH_DEDUP)
                        && crate::runtime::impl_queue::row_text(row, "queue").as_deref()
                            == Some(&queue)
                        && crate::runtime::impl_queue::row_text(row, "dedup_key").as_deref()
                            == Some(&dedup_key)
                        && tenant(row) == own_tenant
                })
            }) {
                if candidate.id == metadata_id
                    || self
                        .inner
                        .transaction_state
                        .snapshot_manager()
                        .is_aborted(candidate.xmin)
                {
                    continue;
                }
                if self.xid_conflicts_with_snapshot(candidate.xmin, snapshot, own_xids) {
                    return Err(RedDBError::Query(format!(
                        "serialization conflict: queue dedup key {queue}/{dedup_key} was modified by concurrent transaction {}",
                        candidate.xmin
                    )));
                }
            }
        }
        Ok(())
    }

    /// Marks what the transaction replaced and closed as closed by it. Somebody
    /// who was rolled back in the meantime can have marked it in between.
    pub(crate) fn restore_pending_write_stamps(&self, conn_id: u64) -> RedDBResult<()> {
        let versioned_updates = self
            .inner
            .pending_versioned_updates
            .read()
            .get(&conn_id)
            .cloned()
            .unwrap_or_default();
        let tombstones = self
            .inner
            .pending_tombstones
            .read()
            .get(&conn_id)
            .cloned()
            .unwrap_or_default();

        let store = self.inner.db.snapshot().store();
        let _publication = store.vault_publication_lock.lock();
        for (collection, old_id, new_id, xid, ..) in versioned_updates {
            if let Some(manager) = store.get_collection(&collection) {
                let epoch = manager
                    .get(new_id)
                    .and_then(|entity| entity.branch_version().map(|version| version.origin));
                if let Some(mut entity) = manager.try_get(old_id, usize::MAX)? {
                    if let Some(epoch) = epoch {
                        entity.set_branch_xmax(epoch, xid);
                    } else {
                        entity.set_xmax(xid);
                    }
                    let _ = manager.update(entity);
                }
            }
        }
        for (collection, id, xid, _, epoch, _) in tombstones {
            if let Some(manager) = store.get_collection(&collection) {
                if let Some(mut entity) = manager.try_get(id, usize::MAX)? {
                    if let Some(epoch) = epoch {
                        entity.set_branch_xmax(epoch, xid);
                    } else {
                        entity.set_xmax(xid);
                    }
                    let _ = manager.update(entity);
                }
            }
        }
        Ok(())
    }

    pub(crate) fn finalize_pending_versioned_updates(&self, conn_id: u64) {
        let committed = self
            .inner
            .pending_versioned_updates
            .write()
            .remove(&conn_id);
        self.index_store_ref().forget_moved_keys(
            committed
                .into_iter()
                .flatten()
                .map(|(_, old_id, ..)| old_id),
        );
    }

    pub(crate) fn finalize_pending_queue_dedup(&self, conn_id: u64) {
        self.inner.pending_queue_dedup.write().remove(&conn_id);
    }

    pub(crate) fn discard_pending_queue_dedup(&self, conn_id: u64) {
        let Some(pending) = self.inner.pending_queue_dedup.write().remove(&conn_id) else {
            return;
        };
        let store = self.inner.db.snapshot().store();
        for (_queue, _dedup_key, metadata_id) in pending {
            let _ = store.delete(
                crate::runtime::impl_queue::QUEUE_META_COLLECTION,
                metadata_id,
            );
        }
    }

    /// The collections with updates of the open transaction, sorted by name.
    pub(crate) fn topologies_of_updates(
        &self,
        conn_id: u64,
    ) -> Vec<crate::runtime::lock_order::CollectionTopology> {
        let updates = self.inner.pending_versioned_updates.read();
        let collections: std::collections::BTreeSet<&String> = updates
            .get(&conn_id)
            .into_iter()
            .flatten()
            .map(|(collection, ..)| collection)
            .collect();
        let indexes = self.index_store_ref();
        collections
            .into_iter()
            .map(|collection| indexes.collection_topology_lock(collection))
            .collect()
    }

    pub(crate) fn revive_pending_versioned_updates(&self, conn_id: u64) -> RedDBResult<()> {
        let Some(pending) = self
            .inner
            .pending_versioned_updates
            .write()
            .remove(&conn_id)
        else {
            return Ok(());
        };
        // Undo newest versions first so repeated writes restore the original chain.
        // The journal is gone: an error in one row must not leave out the rest.
        let mut failure = None;
        for (collection, old_id, new_id, xid, previous_xmax, _) in pending.into_iter().rev() {
            let topology_lock = self.index_store_ref().collection_topology_lock(&collection);
            #[cfg(test)]
            self.index_store_ref().mutation_test_hook(
                &collection,
                super::index_store::MutationTestPhase::BeforeUndoTopology,
            );
            if let Err(error) = self.revive_versioned_update(
                &collection,
                old_id,
                new_id,
                xid,
                previous_xmax,
                topology_lock.read(),
            ) {
                failure.get_or_insert(error);
            }
        }
        failure.map_or(Ok(()), Err)
    }

    /// The mark that the undo of a later writer puts back on a row: the one it
    /// found there, unless the writer of that one is undone as well.
    pub(crate) fn mark_before(&self, previous_xmax: u64) -> u64 {
        if previous_xmax != 0 && self.snapshot_manager().is_undone(previous_xmax) {
            0
        } else {
            previous_xmax
        }
    }

    /// Undoes one versioned UPDATE. The old version and its index entries are
    /// back before the new version and its entries go: at no moment does an
    /// INSERT that checks a unique key find the key without a version.
    pub(crate) fn revive_versioned_update(
        &self,
        collection: &str,
        old_id: crate::storage::EntityId,
        new_id: crate::storage::EntityId,
        xid: u64,
        previous_xmax: u64,
        _topology_guard: crate::runtime::lock_order::TopologyRead<'_>,
    ) -> RedDBResult<()> {
        let _indexed_mutation = self.begin_row_mutation(collection);
        let store = self.inner.db.snapshot().store();
        let _publication = store.vault_publication_lock.lock();
        self.snapshot_manager().note_undoing(xid);
        let new = store.get(collection, new_id);
        let epoch = new
            .as_ref()
            .and_then(|entity| entity.branch_version().map(|version| version.origin));
        let mut old_fields = None;
        if let Some(manager) = store.get_collection(collection) {
            if let Some(mut old) = manager.get(old_id) {
                let mut closed_by = epoch.map_or(old.xmax, |epoch| old.branch_xmax(epoch));
                if closed_by == xid {
                    closed_by = self.mark_before(previous_xmax);
                    if let Some(epoch) = epoch {
                        old.set_branch_xmax(epoch, closed_by);
                    } else {
                        old.set_xmax(closed_by);
                    }
                    manager
                        .update(old.clone())
                        .map_err(|error| RedDBError::Internal(error.to_string()))?;
                    store.context_index().index_entity(collection, &old);
                    super::impl_kv::restore_kv_tag_index_for_entity(self, &store, collection, &old);
                }
                // Another writer may have marked the old version after this
                // one did. Its undo takes back the mark and does not know that
                // this UPDATE removed the entries: they are put back here
                // unless that writer has committed.
                if !self.xid_is_committed(closed_by) {
                    old_fields = Some(crate::application::ports::entity_row_fields_snapshot(&old));
                }
            }
        }
        let new_fields = new
            .as_ref()
            .map(crate::application::ports::entity_row_fields_snapshot);
        let indexed = self
            .index_store_ref()
            .index_entity_undo_version(
                collection,
                new_fields.as_deref().map(|fields| (new_id, fields)),
                old_fields.as_deref().map(|fields| (old_id, fields)),
            )
            .map_err(RedDBError::Internal);
        #[cfg(test)]
        self.index_store_ref().mutation_test_hook(
            collection,
            super::index_store::MutationTestPhase::UndoIndexRemoved,
        );
        store
            .delete_batch(collection, &[new_id])
            .map_err(|error| RedDBError::Internal(error.to_string()))?;
        #[cfg(test)]
        self.index_store_ref().mutation_test_hook(
            collection,
            super::index_store::MutationTestPhase::UndoVersionRemoved,
        );
        indexed
    }

    /// Flush tombstones on COMMIT. The xmax stamp is already the durable
    /// delete marker; commit only drops the rollback journal and emits
    /// side effects. Physical reclamation is left for VACUUM so old
    /// snapshots can still resolve the pre-delete row version.
    pub(crate) fn finalize_pending_tombstones(&self, conn_id: u64) {
        self.keep_queue_changes(conn_id);
        self.log_transaction_changes(conn_id);
        let Some(pending) = self.inner.pending_tombstones.write().remove(&conn_id) else {
            return;
        };
        if pending.is_empty() {
            return;
        }

        let store = self.inner.db.snapshot().store();
        for (collection, id, ..) in pending {
            if let Some(manager) = store.get_collection(&collection) {
                manager.remove_metadata_expiry(id);
            }
            store.context_index().remove_entity(id);
            self.invalidate_result_cache_for_table(&collection);
            // Primary CDC identities are allocated before the durable outbox
            // captures their restart frontier.
            if self.primary_replication().is_none() {
                let delete = crate::replication::cdc::ChangeOperation::Delete;
                self.note_deleted_tenants(delete, &collection, &[id]);
                self.inner.cdc.emit(delete, &collection, id.raw(), "entity");
            }
        }
    }

    /// Revive tombstones on ROLLBACK — reset `xmax` to 0 so the tuples
    /// become visible again to future snapshots. Best-effort: a row
    /// already reclaimed by a concurrent VACUUM stays gone, but VACUUM
    /// never reclaims tuples whose xmax is still referenced by any
    /// active snapshot, so this case is only reachable via external
    /// storage corruption.
    pub(crate) fn revive_pending_tombstones(&self, conn_id: u64) {
        self.undo_queue_changes(conn_id, 0);
        let Some(pending) = self.inner.pending_tombstones.write().remove(&conn_id) else {
            return;
        };

        let store = self.inner.db.snapshot().store();
        let _publication = store.vault_publication_lock.lock();
        for (collection, id, xid, previous_xmax, epoch, _) in pending {
            self.snapshot_manager().note_undoing(xid);
            let Some(manager) = store.get_collection(&collection) else {
                continue;
            };
            if let Some(mut entity) = manager.get(id) {
                if epoch.map_or(entity.xmax, |epoch| entity.branch_xmax(epoch)) == xid {
                    let previous_xmax = self.mark_before(previous_xmax);
                    if let Some(epoch) = epoch {
                        entity.set_branch_xmax(epoch, previous_xmax);
                    } else {
                        entity.set_xmax(previous_xmax);
                    }
                    let _ = manager.update(entity.clone());
                    store.context_index().index_entity(&collection, &entity);
                    super::impl_kv::restore_kv_tag_index_for_entity(
                        self,
                        &store,
                        &collection,
                        &entity,
                    );
                }
            }
        }
    }

    /// Slice C of PRD #718 — accessor for the local wait registry.
    pub fn queue_wait_registry(
        &self,
    ) -> std::sync::Arc<crate::runtime::queue_wait_registry::QueueWaitRegistry> {
        self.inner.queue_wait_registry.clone()
    }

    /// Buffer a `(scope, queue)` wake on the current connection so it
    /// fires post-COMMIT, or notify immediately if no transaction is
    /// open (autocommit path). The wait registry only ever observes
    /// notifies for committed work — rollback drops the buffer.
    pub(crate) fn record_queue_wake(&self, scope: &str, queue: &str) {
        if self.current_xid().is_some() {
            let conn_id = current_connection_id();
            self.inner
                .pending_queue_wakes
                .write()
                .entry(conn_id)
                .or_default()
                .push((scope.to_string(), queue.to_string()));
            return;
        }
        self.inner.queue_wait_registry.notify(scope, queue);
    }

    pub(crate) fn finalize_pending_queue_wakes(&self, conn_id: u64) {
        self.inner.queue_hot_index.flush_txn_dirty(conn_id);
        let Some(pending) = self.inner.pending_queue_wakes.write().remove(&conn_id) else {
            return;
        };
        for (scope, queue) in pending {
            self.inner.queue_wait_registry.notify(&scope, &queue);
        }
    }

    pub(crate) fn discard_pending_queue_wakes(&self, conn_id: u64) {
        self.inner.queue_hot_index.flush_txn_dirty(conn_id);
        self.inner.pending_queue_wakes.write().remove(&conn_id);
    }

    pub(crate) fn release_pending_claim_locks(&self, conn_id: u64) {
        self.inner.row_reservations.release(conn_id, 0);
        self.inner
            .pending_claim_locks
            .write()
            .retain(|_, owner| *owner != conn_id);
    }

    pub(crate) fn finalize_pending_kv_watch_events(&self, conn_id: u64) {
        self.inner.pending_kv_keys.write().remove(&conn_id);
        let Some(pending) = self.inner.pending_kv_watch_events.write().remove(&conn_id) else {
            return;
        };
        for (_, event) in pending {
            self.cdc_emit_kv(
                event.op,
                &event.collection,
                &event.key,
                0,
                event.before,
                event.after,
            );
        }
    }

    pub(crate) fn discard_pending_kv_watch_events(&self, conn_id: u64) {
        self.inner.pending_kv_keys.write().remove(&conn_id);
        self.inner.pending_kv_watch_events.write().remove(&conn_id);
        self.discard_transaction_changes(conn_id);
    }

    /// Phase 1.1 MVCC universal: post-save hook that stamps `xmin` on a
    /// freshly-inserted entity when the current connection holds an
    /// open transaction. Used by graph / queue / timeseries
    /// write paths that go through the DevX builder API (`db.node(...)
    /// .save()` and friends) — those live in the storage crate and
    /// can't reach `current_xid()` without crossing layers, so the
    /// application layer calls this helper right after `save()` to
    /// finalise the MVCC stamp.
    ///
    /// Autocommit (outside BEGIN) is a no-op — no extra lookup or
    /// write, so the non-transactional hot path stays untouched.
    ///
    /// Best-effort: if the collection or entity disappears between
    /// the save and the stamp (concurrent DROP), we silently skip.
    pub(crate) fn stamp_xmin_if_in_txn(
        &self,
        collection: &str,
        id: crate::storage::unified::entity::EntityId,
    ) {
        let Some(xid) = self.write_xid(collection) else {
            return;
        };
        let store = self.inner.db.snapshot().store();
        let Some(manager) = store.get_collection(collection) else {
            return;
        };
        if let Some(mut entity) = manager.get(id) {
            entity.set_xmin(xid);
            let _ = manager.update(entity);
        }
    }

    /// Revive tombstones stamped by `stamper_xid` or any sub-xid
    /// allocated after it (Phase 2.3.2e savepoint rollback). Any
    /// pending entries with `xid < stamper_xid` stay queued because
    /// they belong to the enclosing scope — they'll either flush on
    /// COMMIT or revive on an outer ROLLBACK TO SAVEPOINT.
    ///
    /// Returns the number of tuples whose `xmax` was wiped back to 0.
    pub(crate) fn revive_tombstones_since(&self, conn_id: u64, stamper_xid: u64) -> usize {
        self.undo_queue_changes(conn_id, stamper_xid);
        let store = self.inner.db.snapshot().store();
        let _publication = store.vault_publication_lock.lock();
        let mut guard = self.inner.pending_tombstones.write();
        let Some(pending) = guard.get_mut(&conn_id) else {
            return 0;
        };

        let mut revived = 0usize;
        pending.retain(|(collection, id, xid, previous_xmax, epoch, _)| {
            if *xid < stamper_xid {
                // Stamped before the savepoint — keep in queue.
                return true;
            }
            self.snapshot_manager().note_undoing(*xid);
            if let Some(manager) = store.get_collection(collection) {
                if let Some(mut entity) = manager.get(*id) {
                    if epoch.map_or(entity.xmax, |epoch| entity.branch_xmax(epoch)) == *xid {
                        let previous_xmax = self.mark_before(*previous_xmax);
                        if let Some(epoch) = epoch {
                            entity.set_branch_xmax(*epoch, previous_xmax);
                        } else {
                            entity.set_xmax(previous_xmax);
                        }
                        let _ = manager.update(entity.clone());
                        store.context_index().index_entity(collection, &entity);
                        super::impl_kv::restore_kv_tag_index_for_entity(
                            self, &store, collection, &entity,
                        );
                        revived += 1;
                    }
                }
            }
            false
        });
        if pending.is_empty() {
            guard.remove(&conn_id);
        }
        revived
    }

    /// Return the snapshot the current connection should use for visibility
    /// checks (Phase 2.3 PG parity).
    ///
    /// * If the connection is inside a READ COMMITTED transaction, capture
    ///   a fresh statement snapshot while preserving the transaction's xid
    ///   and write-set lifecycle.
    /// * If the connection is inside a SNAPSHOT transaction, reuse the
    ///   snapshot stored in its `TxnContext`.
    /// * Otherwise (autocommit), capture a fresh snapshot tied to an
    ///   implicit xid=0 — the read path treats pre-MVCC rows as always
    ///   visible so this degrades to "see everything committed".
    pub fn current_snapshot(&self) -> crate::storage::transaction::snapshot::Snapshot {
        self.inner
            .transaction_state
            .current_snapshot(current_connection_id())
    }

    /// The active transaction of the current connection, or `None` when
    /// running outside a BEGIN/COMMIT block. A write path that stamps
    /// `xmin`/`xmax` on tuples gets the number from
    /// [`write_xid`](Self::write_xid) instead.
    /// Phase 2.3.2e: when a savepoint is open, `writer_xid` returns the
    /// sub-xid so new writes can be selectively rolled back. Otherwise
    /// the parent txn's xid is returned, matching pre-savepoint
    /// behaviour. Callers that need the enclosing *transaction* xid
    /// (e.g. VACUUM min-active calculations) should read `ctx.xid`
    /// directly.
    pub fn current_xid(&self) -> Option<OpenXid> {
        self.inner
            .transaction_state
            .writer_xid(current_connection_id())
            .map(OpenXid)
    }

    /// The number with which the current connection's transaction changes rows
    /// of `collection`, or `None` outside of one. From here on the
    /// transaction counts as a writer of `collection`, so take the number
    /// before the first row or index entry changes; see
    /// [`SnapshotManager::will_change`](crate::storage::transaction::snapshot::SnapshotManager::will_change).
    pub(crate) fn write_xid(
        &self,
        collection: &str,
    ) -> Option<crate::storage::transaction::snapshot::Xid> {
        let xid = self
            .inner
            .transaction_state
            .writer_xid(current_connection_id())?;
        self.snapshot_manager().will_change(xid, collection);
        Some(xid)
    }

    /// [`write_xid`](Self::write_xid) for a change that closes the row
    /// versions `closes` and no other, or none at all. A reader that still
    /// needs one of them finds it although the indexes have lost it.
    pub(crate) fn write_xid_closing<I>(
        &self,
        collection: &str,
        closes: I,
    ) -> Option<crate::storage::transaction::snapshot::Xid>
    where
        I: IntoIterator<Item = crate::storage::transaction::snapshot::ClosedVersion>,
        I::IntoIter: ExactSizeIterator,
    {
        let xid = self
            .inner
            .transaction_state
            .writer_xid(current_connection_id())?;
        let manager = self.snapshot_manager();
        manager.will_change_listed(xid, collection);
        manager.will_close(xid, collection, closes);
        Some(xid)
    }

    /// Marks `collection` while one of its writers that lists what it closes
    /// changes its index entries. Only the rows of a table are listed.
    pub(crate) fn begin_row_mutation(
        &self,
        collection: &str,
    ) -> super::index_store::IndexedMutationGuard<'_> {
        let indexes = self.index_store_ref();
        if self
            .db()
            .collection_contract_arc(collection)
            .is_some_and(|contract| {
                contract.declared_model == crate::catalog::CollectionModel::TABLE
            })
        {
            indexes.begin_listed_mutation(collection)
        } else {
            indexes.begin_indexed_mutation(collection)
        }
    }

    /// Marks the time between the commit of the first of `applied` and the
    /// last of their index entries, for autocommit UPDATEs.
    pub(crate) fn begin_update_publication(
        &self,
        collection: &str,
        applied: &[crate::application::entity::AppliedEntityMutation],
    ) -> Option<super::index_store::IndexedMutationGuard<'_>> {
        let first = applied
            .iter()
            .find_map(|item| item.autocommit_update.as_ref())?;
        Some(
            self.index_store_ref()
                .begin_update_publication(collection, first.xid),
        )
    }

    pub(crate) fn own_transaction_xids(&self) -> std::collections::HashSet<u64> {
        let mut xids = self
            .inner
            .transaction_state
            .own_xids(current_connection_id());
        if let Some(xid) = self.graph_insert_xid() {
            xids.insert(xid);
        }
        xids
    }

    /// `true` when the given connection id has an open `BEGIN`. Issue
    /// #760 — `OpenStream` consults this to refuse output streams that
    /// would otherwise collide with an interactive transaction (see
    /// ADR 0029 "Transaction interaction").
    pub fn connection_in_transaction(&self, conn_id: u64) -> bool {
        self.inner.transaction_state.in_transaction(conn_id)
    }

    /// Access the shared `SnapshotManager` — useful for VACUUM to compute
    /// the oldest-active xid when reclaiming dead tuples.
    pub fn snapshot_manager(&self) -> Arc<crate::storage::transaction::snapshot::SnapshotManager> {
        self.inner.transaction_state.snapshot_manager()
    }

    pub(crate) fn mvcc_vacuum_cutoff_xid(&self) -> crate::storage::transaction::snapshot::Xid {
        self.mvcc_cutoff_xid(true)
    }

    /// Reclamation horizon for one collection (#2895). VCS commit pins are
    /// permanent and rehydrated on every open, so honoring them everywhere
    /// froze history reclamation for the whole store after the first commit
    /// (every `APPLY MIGRATION` records one). Only versioned collections and
    /// internal metadata serve `AS OF` reads, so only they keep those pins;
    /// live transactions and captured statement snapshots still protect
    /// every collection.
    ///
    /// Reclaimers decide under `vault_publication_lock`, which also fences
    /// `vcs_set_versioned`, so the decision cannot race an opt-in.
    pub(crate) fn mvcc_vacuum_cutoff_xid_for(
        &self,
        collection: &str,
    ) -> RedDBResult<crate::storage::transaction::snapshot::Xid> {
        // The control-event ledger is outside the VCS, and its reads hide an
        // expired event by the clock whatever they are `AS OF`: no read can
        // address an event that retention removed. Honouring commit pins there
        // kept every removed event on disk for as long as any commit existed.
        let addressable_by_as_of = collection != super::control_events::CONTROL_EVENTS_COLLECTION
            && (collection.starts_with("red_")
                || collection.starts_with("red.")
                || self.vcs_is_versioned(collection)?);
        Ok(self.mvcc_cutoff_xid(addressable_by_as_of))
    }

    fn mvcc_cutoff_xid(
        &self,
        honor_commit_pins: bool,
    ) -> crate::storage::transaction::snapshot::Xid {
        let manager = self.inner.transaction_state.snapshot_manager();
        let next_xid = manager.peek_next_xid();
        let mut cutoff = next_xid;
        let oldest_required = if honor_commit_pins {
            manager.oldest_required_xid()
        } else {
            manager.oldest_live_required_xid()
        };
        if let Some(oldest_required) = oldest_required {
            cutoff = cutoff.min(oldest_required);
        }
        let retention_xids = self.config_u64("runtime.mvcc.vacuum_retention_xids", 0);
        if retention_xids > 0 {
            cutoff = cutoff.min(next_xid.saturating_sub(retention_xids));
        }
        cutoff
    }

    /// Own-tx xids (parent + open/released savepoints) for the current
    /// connection. Transports + tests that build a `SnapshotContext`
    /// manually (outside the `execute_query` scope) need this set so
    /// the writer's own uncommitted tuples stay visible to self.
    pub fn current_txn_own_xids(
        &self,
    ) -> std::collections::HashSet<crate::storage::transaction::snapshot::Xid> {
        self.inner
            .transaction_state
            .own_xids(current_connection_id())
    }
}

/// The answer of [`RedDBRuntime::chunk_checkpoints_for`], in force while it lives.
pub(crate) struct ChunkCheckpoints(bool);

impl Drop for ChunkCheckpoints {
    fn drop(&mut self) {
        CHUNKS_CHECKPOINT_BY_VOLUME.with(|slot| slot.set(self.0));
    }
}

#[cfg(test)]
mod b109a_document_mvcc_tests {
    use super::*;
    use crate::application::entity::CreateDocumentInput;
    use crate::application::ports::RuntimeEntityPort;
    use crate::runtime::execution_context::{
        clear_current_connection_id, set_current_connection_id,
    };
    use reddb_types::Value;

    struct ConnGuard(u64);
    impl ConnGuard {
        fn enter(conn_id: u64) -> Self {
            let prev = current_connection_id();
            set_current_connection_id(conn_id);
            Self(prev)
        }
    }
    impl Drop for ConnGuard {
        fn drop(&mut self) {
            if self.0 == 0 {
                clear_current_connection_id();
            } else {
                set_current_connection_id(self.0);
            }
        }
    }

    fn exec_conn(rt: &RedDBRuntime, conn_id: u64, sql: &str) -> RuntimeQueryResult {
        let _guard = ConnGuard::enter(conn_id);
        rt.execute_query(sql)
            .unwrap_or_else(|e| panic!("conn={conn_id} sql=`{sql}` failed: {e}"))
    }

    fn doc_tuples(res: &RuntimeQueryResult) -> Vec<(i64, i64)> {
        res.result
            .records
            .iter()
            .map(|r| {
                let doc_id = match r.get("doc_id") {
                    Some(Value::Integer(n)) => *n,
                    Some(Value::UnsignedInteger(n)) => *n as i64,
                    other => panic!("unexpected doc_id: {other:?}"),
                };
                let score = match r.get("score") {
                    Some(Value::Integer(n)) => *n,
                    Some(Value::UnsignedInteger(n)) => *n as i64,
                    other => panic!("unexpected score: {other:?}"),
                };
                (doc_id, score)
            })
            .collect()
    }

    fn b138_open(path: &std::path::Path) -> RedDBRuntime {
        let rt = RedDBRuntime::with_options(
            crate::RedDBOptions::persistent(path)
                .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped),
        )
        .unwrap();
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .unwrap();
        rt
    }

    const B138_READ: &str = "SELECT doc_id, score FROM docs ORDER BY doc_id";
    const B138_INSERT: &str = r#"INSERT INTO docs DOCUMENT VALUES ({"doc_id":1,"score":10})"#;

    #[test]
    fn b138_grouped_documents_coalesce_eight_writers() {
        use std::sync::mpsc;
        use std::time::Duration;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("group.rdb");
        let rt = b138_open(&path);
        exec_conn(&rt, 1, "CREATE COLLECTION docs KIND document");
        let store = rt.db().store();
        let before = store.wal_fsync_count();
        // Park each writer *after* enqueue. The first writer retaining either
        // publication fence would prevent the other seven from arriving.
        std::thread::scope(|scope| {
            let (ready, arrivals) = mpsc::channel();
            let mut releases = Vec::new();
            for id in 1..=8 {
                let (release, wait) = mpsc::channel();
                releases.push(release);
                let ready = ready.clone();
                let rt = &rt;
                scope.spawn(move || {
                    DOCUMENT_BEFORE_WAIT.with(|hook| {
                        hook.set(Some(Box::new(move || {
                            ready.send(()).unwrap();
                            wait.recv_timeout(Duration::from_secs(30)).unwrap();
                        })))
                    });
                    exec_conn(
                        rt,
                        id,
                        &format!(
                            r#"INSERT INTO docs DOCUMENT VALUES ({{"doc_id":{id},"score":10}})"#
                        ),
                    );
                });
            }
            drop(ready);
            for _ in 0..8 {
                arrivals
                    .recv_timeout(Duration::from_secs(30))
                    .expect("all writers enqueued");
            }
            for release in releases {
                release.send(()).unwrap();
            }
        });
        let syncs = store.wal_fsync_count() - before;
        assert!(
            (1..8).contains(&syncs),
            "expected shared durability, got {syncs} syncs"
        );
        assert_eq!(
            doc_tuples(&exec_conn(&rt, 9, B138_READ)),
            (1..=8).map(|id| (id, 10)).collect::<Vec<_>>()
        );
    }

    #[test]
    fn b138_checkpoint_and_repeatable_read_during_document_commit() {
        use std::sync::mpsc;
        use std::time::Duration;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("cut.rdb");
        {
            let rt = b138_open(&path);
            exec_conn(&rt, 1, "CREATE COLLECTION docs KIND document");
            let store = rt.db().store();
            std::thread::scope(|scope| {
                let (ready, arrived) = mpsc::channel();
                let (release, wait) = mpsc::channel();
                let writer = &rt;
                scope.spawn(move || {
                    DOCUMENT_BEFORE_WAIT.with(|hook| {
                        hook.set(Some(Box::new(move || {
                            ready.send(()).unwrap();
                            wait.recv_timeout(Duration::from_secs(30)).unwrap();
                        })))
                    });
                    exec_conn(writer, 2, B138_INSERT);
                });
                arrived.recv_timeout(Duration::from_secs(30)).unwrap();
                exec_conn(&rt, 3, "BEGIN ISOLATION LEVEL REPEATABLE READ");
                assert!(doc_tuples(&exec_conn(&rt, 3, B138_READ)).is_empty());
                // The writer must be able to finish and publish while the
                // checkpoint thread owns the exclusive publication fence.
                let _guard = store.vault_publication_lock.lock();
                release.send(()).unwrap();
                store.persist().unwrap();
            });
            assert!(doc_tuples(&exec_conn(&rt, 3, B138_READ)).is_empty());
            exec_conn(&rt, 3, "COMMIT");
            assert_eq!(doc_tuples(&exec_conn(&rt, 3, B138_READ)), vec![(1, 10)]);
        }
        let reopened = b138_open(&path);
        assert_eq!(
            doc_tuples(&exec_conn(&reopened, 4, B138_READ)),
            vec![(1, 10)]
        );
    }

    #[test]
    fn b138_failed_document_append_rolls_back_xid_and_reopens_empty() {
        use std::sync::atomic::Ordering;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("failure.rdb");
        {
            let rt = b138_open(&path);
            exec_conn(&rt, 1, "CREATE COLLECTION docs KIND document");
            let store = rt.db().store();
            store
                .test_require_deferred_publication_fence
                .store(true, Ordering::Release);
            store
                .test_fail_deferred_wal_append
                .store(true, Ordering::Release);
            let err = rt.execute_query(B138_INSERT).unwrap_err();
            assert!(
                err.to_string()
                    .contains("injected deferred WAL append failure"),
                "{err}"
            );
            assert_eq!(rt.snapshot_manager().oldest_active_xid(), None);
            assert!(doc_tuples(&exec_conn(&rt, 1, B138_READ)).is_empty());
            rt.checkpoint().unwrap();
        }
        assert!(doc_tuples(&exec_conn(&b138_open(&path), 2, B138_READ)).is_empty());
    }

    #[test]
    fn b138_noneligible_document_inserts_keep_fenced_publication() {
        use crate::api::DurabilityMode;
        let directory = tempfile::tempdir().unwrap();
        let rt = b138_open(&directory.path().join("fallback.rdb"));
        exec_conn(&rt, 1, "CREATE COLLECTION docs KIND document");
        let store = rt.db().store();
        DOCUMENT_BEFORE_WAIT
            .with(|hook| hook.set(Some(Box::new(|| panic!("unexpected grouped document")))));
        let scope = store.begin_deferred_fsync_scope();
        exec_conn(&rt, 1, B138_INSERT);
        assert_eq!(scope.finish().len(), 0);
        store
            .set_live_durability(DurabilityMode::Strict, None)
            .unwrap();
        exec_conn(&rt, 1, B138_INSERT);
        store
            .set_live_durability(DurabilityMode::WalDurableGrouped, None)
            .unwrap();
        store.set_collection_async_window_ms("docs", Some(10));
        exec_conn(&rt, 1, B138_INSERT);
        store.set_collection_async_window_ms("docs", None);
        exec_conn(
            &rt,
            1,
            &format!(r#"{B138_INSERT}, ({{"doc_id":2,"score":20}})"#),
        );
        exec_conn(&rt, 1, "BEGIN");
        exec_conn(&rt, 1, B138_INSERT);
        exec_conn(&rt, 1, "ROLLBACK");
        DOCUMENT_BEFORE_WAIT.with(|hook| assert!(hook.take().is_some()));
        assert_eq!(doc_tuples(&exec_conn(&rt, 1, B138_READ)).len(), 5);
    }

    fn verify_rr_cycle(rt: &RedDBRuntime, insert_id: i64, update_id: i64, delete_id: i64) {
        let full_sql = "SELECT doc_id, score FROM b109_docs ORDER BY score DESC, doc_id ASC";
        let page_sql =
            "SELECT doc_id, score FROM b109_docs ORDER BY score DESC, doc_id ASC LIMIT 10 OFFSET 5";

        // Reader on conn 20 opens a REPEATABLE READ snapshot and captures baseline reads.
        exec_conn(rt, 20, "BEGIN ISOLATION LEVEL REPEATABLE READ");
        let rr_full_before = doc_tuples(&exec_conn(rt, 20, full_sql));
        let rr_page_before = doc_tuples(&exec_conn(rt, 20, page_sql));
        assert!(
            rr_full_before.iter().any(|(d, _)| *d == 0),
            "legacy xmin=0 document must remain readable inside REPEATABLE READ"
        );
        assert!(
            rr_full_before.iter().any(|(d, _)| *d == update_id),
            "target update doc must exist before mutations"
        );
        assert!(
            rr_full_before.iter().any(|(d, _)| *d == delete_id),
            "target delete doc must exist before mutations"
        );
        assert!(
            !rr_full_before.iter().any(|(d, _)| *d == insert_id),
            "new insert doc must not exist before concurrent insert"
        );

        // Writer on conn 10 executes concurrent autocommit single-row INSERT,
        // multi-row INSERT, direct EntityPort::create_document, UPDATE, and DELETE.
        exec_conn(
            rt,
            10,
            &format!(
                r#"INSERT INTO b109_docs DOCUMENT VALUES ({{"doc_id": {insert_id}, "score": 9999}})"#
            ),
        );
        let batch_a = insert_id + 100;
        let batch_b = insert_id + 101;
        exec_conn(
            rt,
            10,
            &format!(
                r#"INSERT INTO b109_docs DOCUMENT VALUES ({{"doc_id": {batch_a}, "score": 9998}}), ({{"doc_id": {batch_b}, "score": 9997}})"#
            ),
        );
        let api_id = insert_id + 200;
        let api_out = {
            let _g = ConnGuard::enter(10);
            rt.create_document(CreateDocumentInput {
                collection: "b109_docs".to_string(),
                body: crate::json!({"doc_id": api_id, "score": 9996}),
                metadata: Vec::new(),
                node_links: Vec::new(),
                vector_links: Vec::new(),
            })
            .expect("direct create_document")
        };
        assert!(
            api_out.entity.as_ref().is_some_and(|e| e.xmin > 0),
            "direct create_document must stamp non-zero xmin"
        );
        exec_conn(
            rt,
            10,
            &format!("UPDATE b109_docs SET score = 8888 WHERE doc_id = {update_id}"),
        );
        exec_conn(
            rt,
            10,
            &format!("DELETE FROM b109_docs WHERE doc_id = {delete_id}"),
        );

        // Verify all rows of the multi-row autocommit INSERT share ONE non-zero xmin.
        {
            let mgr = rt
                .db()
                .store()
                .get_collection("b109_docs")
                .expect("collection");
            let mut batch_xmins = Vec::new();
            mgr.for_each_entity(|e| {
                if let crate::storage::EntityData::Row(ref row) = e.data {
                    if let Some(ref named) = row.named {
                        if let Some(Value::Json(raw)) = named.get("body") {
                            if let Some(Value::Integer(did)) =
                                crate::document_body::read_body_field(raw, "doc_id")
                            {
                                if did == batch_a || did == batch_b {
                                    batch_xmins.push(e.xmin);
                                }
                                if did == insert_id {
                                    assert!(e.xmin > 0, "autocommit doc must have xmin > 0");
                                }
                            }
                        }
                    }
                }
                true
            });
            assert_eq!(batch_xmins.len(), 2, "both multi-row docs must exist");
            assert!(batch_xmins[0] > 0, "multi-row xmin must be non-zero");
            assert_eq!(
                batch_xmins[0], batch_xmins[1],
                "multi-row autocommit DOCUMENT insert must share one single commit-boundary xmin"
            );
        }

        // Reader on conn 20 MUST still see bit-for-bit identical full & paginated tuples!
        let rr_full_after = doc_tuples(&exec_conn(rt, 20, full_sql));
        let rr_page_after = doc_tuples(&exec_conn(rt, 20, page_sql));
        assert_eq!(
            rr_full_after, rr_full_before,
            "REPEATABLE READ full DOCUMENT scan must isolate concurrent INSERT/UPDATE/DELETE"
        );
        assert_eq!(
            rr_page_after, rr_page_before,
            "REPEATABLE READ paginated DOCUMENT scan must isolate concurrent INSERT/UPDATE/DELETE"
        );

        // Autocommit control on conn 10 sees every mutation immediately.
        let auto_full = doc_tuples(&exec_conn(rt, 10, full_sql));
        assert!(auto_full.contains(&(insert_id, 9999)));
        assert!(auto_full.contains(&(batch_a, 9998)));
        assert!(auto_full.contains(&(batch_b, 9997)));
        assert!(auto_full.contains(&(api_id, 9996)));
        assert!(auto_full.contains(&(update_id, 8888)));
        assert!(!auto_full.iter().any(|(d, _)| *d == delete_id));
        assert!(auto_full.iter().any(|(d, _)| *d == 0));

        // After COMMIT, conn 20 sees the exact same post-mutation state as autocommit.
        exec_conn(rt, 20, "COMMIT");
        let post_commit_full = doc_tuples(&exec_conn(rt, 20, full_sql));
        assert_eq!(
            post_commit_full, auto_full,
            "post-COMMIT DOCUMENT read must observe all committed mutations"
        );
    }

    #[test]
    fn b109a_document_repeatable_read_isolates_concurrent_insert_update_delete_resident_and_reopened(
    ) {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("b109a_docs.rdb");

        {
            let rt = RedDBRuntime::with_options(crate::RedDBOptions::persistent(&db_path))
                .expect("open persistent rt");
            rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
                .expect("disable cache");
            rt.execute_query("CREATE COLLECTION b109_docs KIND document")
                .expect("create document collection");

            // Seed 40 baseline documents (1..=40) via multi-row autocommit INSERT.
            let values = (1i64..=40)
                .map(|i| {
                    let score = ((i * 37) % 100) + 10;
                    format!(r#"({{"doc_id": {i}, "score": {score}}})"#)
                })
                .collect::<Vec<_>>()
                .join(", ");
            exec_conn(
                &rt,
                10,
                &format!("INSERT INTO b109_docs DOCUMENT VALUES {values}"),
            );

            // Inject a legacy pre-MVCC `xmin = 0` document directly via RowBuilder::save()
            // to guarantee legacy `.rdb` entities with `xmin = 0` stay 100% readable.
            let legacy_body = crate::document_body::serialize_document_body(
                &crate::json!({"doc_id": 0, "score": 5}),
                rt.binary_document_body_enabled(),
            )
            .expect("serialize legacy body");
            let legacy_id = rt
                .db()
                .row("b109_docs", vec![("body", Value::Json(legacy_body))])
                .save()
                .expect("insert legacy xmin=0 doc");
            let legacy_entity = rt
                .db()
                .store()
                .get("b109_docs", legacy_id)
                .expect("legacy entity");
            assert_eq!(legacy_entity.xmin, 0, "legacy control must have xmin == 0");

            // Phase 1: Resident DOCUMENT collection RR isolation (INSERT 41, UPDATE 35, DELETE 16).
            verify_rr_cycle(&rt, 41, 35, 16);

            // Checkpoint & flush to persistent `.rdb` before cold reopen.
            rt.checkpoint().expect("checkpoint b109a");
            rt.graceful_shutdown(true).expect("shutdown");
        }

        // Phase 2: Cold reopen persistent `.rdb` — verify backed/reopened RR isolation + legacy xmin=0!
        {
            let rt = RedDBRuntime::with_options(crate::RedDBOptions::persistent(&db_path))
                .expect("reopen persistent rt");
            rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
                .expect("disable cache");
            verify_rr_cycle(&rt, 51, 34, 15);
            rt.graceful_shutdown(true).expect("shutdown reopened");
        }
    }
}
