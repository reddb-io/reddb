//! Primary `QueueStore` adapter (slice 7 of PRD #527 / issue #534).
//!
//! Production-grade implementation of `lifecycle::QueueStore` against the
//! real `UnifiedStore`. Lets `QueueLifecycle` drive deliver/ack/nack/dlq
//! through an actual engine instead of the in-memory fake.
//!
//! The adapter owns the production storage implementation for
//! `QueueLifecycle`. It still understands legacy `queue_pending` rows so
//! in-flight deliveries created before the cutover can be resolved, but
//! new lifecycle POP/MOVE/delete paths are owned here.
//!
//! Lifecycle policy comes from the indexed queue configuration row, which also
//! supplies the catalog descriptor. Hot operations never build a full catalog.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::storage::queue::lifecycle::{
    BumpedAttempt, DeliveryId, MessageId, PendingDeliveryView, QueueSide, QueueStore,
    QueueStoreError, QueueTxn, QueueTxnContext, Result, DEFAULT_READ_MAX_ATTEMPTS,
};
#[cfg(test)]
use crate::storage::unified::entity::QueueMessageData;
use crate::storage::unified::entity::RowData;
use crate::storage::{EntityData, EntityId, EntityKind, UnifiedEntity, UnifiedStore};
use reddb_types::Value;

use super::impl_core::current_connection_id;
use super::queue_lifecycle::LifecycleConfig;
use super::queue_records::QueueRecords;
use super::RedDBRuntime;

const QUEUE_META_COLLECTION: &str = super::queue_storage_index::META_COLLECTION;
/// Most messages that a READ takes from the list in memory in one step.
const READ_PAGE_MAX: usize = 1024;
const KIND_PENDING_LC: &str = "queue_pending_lc";
const KIND_ACKED_LC: &str = "queue_acked_lc";
const KIND_ATTEMPTS_LC: &str = "queue_attempts_lc";
pub(super) const KIND_GROUP_OFFSET_LC: &str = "queue_group_offset_lc";

/// Result of repositioning a Fanout consumer group's O(1) offset watermark.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct GroupSeekOutcome {
    pub committed_position: u64,
    pub committed_offset: u64,
    pub lag: u64,
}

/// Authoritative durable confirmed progress for one Fanout consumer group
/// `(queue, group)` inside `red.queue.meta` (`B-86`).
///
/// Captures ONLY durable confirmed state (never volatile `GroupRead` leases):
/// - `watermark`: contiguous `(committed_position, committed_message_id)` from
///   `KIND_GROUP_OFFSET_LC`
/// - `residual_acked_ids`: sorted, deduplicated out-of-order confirmed
///   `message_id`s from `KIND_ACKED_LC` strictly above the watermark.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct FanoutGroupDurableState {
    pub watermark: Option<(u64, u64)>,
    pub residual_acked_ids: Vec<u64>,
}

/// Legacy meta-row kind written by the pre-lifecycle delivery path
/// (`impl_queue::save_queue_pending`). The lifecycle adapter reads these
/// so a message reserved through the legacy path is visible to
/// `QueueLifecycle` instead of surfacing `UnknownDelivery` — closing the
/// parallel-meta-row divergence (issue #625, prereq B for the atomic flip).
const KIND_PENDING_LEGACY: &str = "queue_pending";

#[derive(Default)]
struct QueueMetaCdcChanges {
    deleted: Vec<EntityId>,
    inserted: Vec<UnifiedEntity>,
}

/// `QueueStore` implementation backed by `UnifiedStore`. Holds a clone of
/// the runtime so it can reach the store + catalog without `&Engine`
/// leaking into `QueueLifecycle`.
pub(crate) struct PrimaryQueueStore {
    runtime: RedDBRuntime,
}

fn queue_error(error: impl std::fmt::Display) -> QueueStoreError {
    QueueStoreError::UnknownQueue(error.to_string())
}

/// The queue change itself is stored already. An error means that its record
/// is not, so replicas never get it. A record that only waits for the
/// replication log is not an error: a later write or a restart sends it.
fn recorded<T>(result: crate::api::RedDBResult<T>) -> Result<()> {
    match result {
        Ok(_) => Ok(()),
        Err(crate::api::RedDBError::CommitUncertain { .. }) => {
            tracing::warn!("a stored queue change is not in the replication log yet");
            Ok(())
        }
        Err(error) => {
            tracing::error!(error = %error, "the record of a stored queue change could not be stored, replicas do not get it");
            Err(QueueStoreError::NotRecorded)
        }
    }
}

/// An error after some messages were taken: the caller must still get them.
fn popped_before(
    popped: Vec<(MessageId, Value)>,
    error: QueueStoreError,
) -> Result<(Vec<(MessageId, Value)>, bool)> {
    if popped.is_empty() {
        return Err(error);
    }
    tracing::warn!(error = %error, "a queue pop returns only a part of the messages");
    Ok((popped, true))
}

/// The messages that earlier commands of the same write remove or deliver, for
/// the group of a FANOUT queue only the deliveries to that group.
fn taken_in_this_write(
    previous: &[crate::storage::unified::store::RowPublication],
    queue: &str,
    fanout_group: Option<&str>,
) -> std::collections::HashSet<MessageId> {
    let mut taken = std::collections::HashSet::new();
    for plan in previous {
        for (collection, id) in &plan.deletes {
            if collection == queue {
                taken.insert(id.raw());
            }
        }
        for (collection, entity, _) in &plan.inserts {
            if collection != QUEUE_META_COLLECTION {
                continue;
            }
            let Some(row) = entity.data.as_row() else {
                continue;
            };
            if row_text(row, "kind").as_deref() == Some(KIND_PENDING_LC)
                && row_text(row, "queue").as_deref() == Some(queue)
                && fanout_group.is_none_or(|group| row_text(row, "group").as_deref() == Some(group))
            {
                if let Some(id) = row_u64(row, "message_id") {
                    taken.insert(id);
                }
            }
        }
    }
    taken
}

#[cfg(test)]
thread_local! {
    /// POP reads the whole queue, as it does inside a transaction.
    pub(super) static POP_READS_THE_QUEUE: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    /// Runs once when a POP has chosen its messages and has not taken them yet.
    pub(super) static BEFORE_TAKE: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
fn before_take() {
    if let Some(action) = BEFORE_TAKE.with(|action| action.borrow_mut().take()) {
        action();
    }
}

impl PrimaryQueueStore {
    pub(crate) fn new(runtime: RedDBRuntime) -> Self {
        Self { runtime }
    }

    /// Mint a [`QueueTxn`] bound to this adapter's runtime connection.
    ///
    /// Production callers (the eventual Statement-frame wiring, slice 12)
    /// hand this txn to `QueueLifecycle` so ack/purge retire the
    /// underlying message through the runtime's MVCC path
    /// (`current_xid → set_xmax → record_pending_tombstone`) — making the
    /// retirement participate in the caller's transaction and revive on
    /// rollback. No new internal transaction is opened.
    pub(crate) fn new_txn(&self) -> QueueTxn {
        QueueTxn::with_context(Arc::new(RuntimeQueueBridge {
            runtime: self.runtime.clone(),
        }))
    }

    fn store(&self) -> Arc<UnifiedStore> {
        self.runtime.db().store()
    }

    /// Snapshot `red.queue.meta` deletes and inserts from a `RowPublication`
    /// BEFORE it is published so primary-replica replication can emit exact
    /// outbox CDC records AFTER `vault_publication_lock` is released.
    /// Zero allocations when `primary_replication()` is `None` (standalone / 3N).
    fn capture_meta_cdc(
        &self,
        rows: &crate::storage::unified::store::RowPublication,
    ) -> QueueMetaCdcChanges {
        if rows.records.is_some() || self.runtime.primary_replication().is_none() {
            return QueueMetaCdcChanges::default();
        }
        let mut out = QueueMetaCdcChanges::default();
        for (col, eid) in &rows.deletes {
            if col == QUEUE_META_COLLECTION {
                out.deleted.push(*eid);
            }
        }
        for (col, entity, _) in &rows.replacements {
            if col == QUEUE_META_COLLECTION {
                out.deleted.push(entity.id);
                out.inserted.push(entity.clone());
            }
        }
        for (col, entity, _) in &rows.inserts {
            if col == QUEUE_META_COLLECTION {
                out.inserted.push(entity.clone());
            }
        }
        out
    }

    /// Emit batched `QUEUE_META_COLLECTION` CDC delete + insert records for
    /// primary-replica replication. Callers MUST NOT hold `vault_publication_lock`.
    ///
    /// The change is stored already, so the caller must finish its work before
    /// it returns this error. A read must not return it at all: that would only
    /// hide delivered messages from their consumer.
    fn emit_meta_cdc(&self, changes: &QueueMetaCdcChanges) -> Result<()> {
        if self.runtime.primary_replication().is_none() {
            return Ok(());
        }
        let mut sent = Ok(());
        if !changes.deleted.is_empty() {
            sent = recorded(self.runtime.cdc_emit_batch_no_cache_invalidate(
                crate::replication::cdc::ChangeOperation::Delete,
                QUEUE_META_COLLECTION,
                &changes.deleted,
                "queue_meta",
            ));
        }
        if !changes.inserted.is_empty() {
            sent = sent.and(recorded(
                self.runtime.cdc_emit_prebuilt_batch(
                    crate::replication::cdc::ChangeOperation::Insert,
                    "queue_meta",
                    changes
                        .inserted
                        .iter()
                        .map(|entity| (QUEUE_META_COLLECTION, entity, None)),
                    false,
                ),
            ));
        }
        sent
    }

    /// Announces a publication: with the records that were logged with its
    /// rows, or by logging them now. Errors are as for [`Self::emit_meta_cdc`].
    fn send_rows(
        &self,
        records: &Option<Arc<QueueRecords>>,
        changes: &QueueMetaCdcChanges,
    ) -> Result<()> {
        match records {
            Some(records) => recorded(records.send()),
            None => self.emit_meta_cdc(changes),
        }
    }

    /// Removes and adds rows of `red.queue.meta`, in one write if the command
    /// is not a part of something larger.
    fn change_meta_rows(
        &self,
        removed: &[EntityId],
        added: Option<HashMap<String, Value>>,
    ) -> Result<()> {
        let store = self.store();
        if !self.runtime.queue_autocommit(&store) {
            let mut deleted = Vec::with_capacity(removed.len());
            for &id in removed {
                if super::vcs_queue::delete_metadata(store.as_ref(), id).is_ok() {
                    deleted.push(id);
                }
            }
            let _ = self.emit_meta_delete_ids(&deleted);
            return match added {
                Some(fields) => self.insert_meta_row(fields),
                None => Ok(()),
            };
        }
        let mut rows = crate::storage::unified::store::RowPublication::default();
        for &id in removed {
            rows.deletes.push((QUEUE_META_COLLECTION.to_string(), id));
        }
        if let Some(fields) = added {
            let row =
                super::impl_queue::new_meta_row(store.as_ref(), fields).map_err(queue_error)?;
            rows.inserts
                .push((QUEUE_META_COLLECTION.to_string(), row, None));
        }
        let stored = self.runtime.store_queue_rows(rows).map_err(queue_error)?;
        recorded(stored.send())
    }

    /// Rows of an operation on a versioned queue go out with the rest of it, see
    /// `vcs_queue::record_change`.
    fn sends_meta_rows(&self) -> bool {
        self.runtime.primary_replication().is_some()
            && super::vcs_queue::runtime(self.store().as_ref()).is_none()
    }

    fn emit_meta_delete_ids(&self, deleted: &[EntityId]) -> Result<()> {
        if deleted.is_empty() || !self.sends_meta_rows() {
            return Ok(());
        }
        self.runtime
            .cdc_emit_batch_no_cache_invalidate(
                crate::replication::cdc::ChangeOperation::Delete,
                QUEUE_META_COLLECTION,
                deleted,
                "queue_meta",
            )
            .map_err(|error| QueueStoreError::UnknownQueue(error.to_string()))?;
        Ok(())
    }

    /// Retire the underlying queue message through the runtime MVCC path.
    ///
    /// Routes the deletion through `delete_message_with_state`, which —
    /// inside an open transaction — stamps `xmax` and records a pending
    /// tombstone (rollback-safe), and under autocommit falls back to a
    /// hard delete. When the caller supplied a context-bound `txn`
    /// (production), the retire is driven by `record_pending_tombstone`
    /// itself; otherwise (no-context unit-test path) we drive it here off
    /// this adapter's own runtime handle so the adapter stays correct
    /// standalone. Either way the message is retired exactly once.
    fn retire_message_mvcc(
        &self,
        txn: &QueueTxn,
        queue: &str,
        message_id: MessageId,
    ) -> Result<()> {
        let store = self.store();
        if super::vcs_queue::runtime(store.as_ref()).is_some() {
            return delete_message_with_state(
                Some(&self.runtime),
                store.as_ref(),
                queue,
                message_id,
            );
        }
        txn.record_pending_tombstone(queue, message_id)?;
        if !txn.has_context() {
            delete_message_with_state(Some(&self.runtime), store.as_ref(), queue, message_id)?;
        }
        Ok(())
    }

    /// Validate the entire ACK set before retiring any message. The publication
    /// fence protects preimages and keeps all removals in one durable WAL batch.
    pub(crate) fn ack_many(
        &self,
        txn: &QueueTxn,
        delivery_ids: &[String],
        fanout: bool,
    ) -> Result<()> {
        let store = self.store();
        if UnifiedStore::deferred_store_wal_capture_active() || self.runtime.current_xid().is_some()
        {
            let _publication = store.vault_publication_lock.lock();
            self.prepare_ack_rows(delivery_ids, fanout, &[])?;
            for delivery in delivery_ids {
                if fanout {
                    self.retire_for_group(txn, delivery)?;
                } else {
                    self.ack_pending(txn, delivery)?;
                }
            }
            return Ok(());
        }
        let adapter = Self::new(self.runtime.clone());
        let delivery_ids = delivery_ids.to_vec();
        let records = self.runtime.queue_records(false);
        let log_with_rows = QueueRecords::log_with_rows(&records);
        let published = store.prepare_and_publish_rows(move |_, previous| {
            match adapter.prepare_ack_rows(&delivery_ids, fanout, previous) {
                Ok((mut rows, pending)) => {
                    rows.records = log_with_rows;
                    let meta_cdc = adapter.capture_meta_cdc(&rows);
                    Ok((rows, Ok((pending, meta_cdc))))
                }
                Err(error) => Ok((
                    crate::storage::unified::store::RowPublication::default(),
                    Err(error),
                )),
            }
        });
        let (pending, meta_cdc) = match published {
            Ok(Ok(result)) => result,
            Ok(Err(error)) => return Err(error),
            Err(error) => {
                // Roll back any optimistic hot-index update on WAL failure.
                self.runtime.queue_hot_index().invalidate_all();
                return Err(QueueStoreError::UnknownQueue(error.to_string()));
            }
        };
        let mut sent = self.send_rows(&records, &meta_cdc);
        if !fanout {
            if super::vcs_queue::runtime(store.as_ref()).is_some() {
                for (_, row) in &pending {
                    self.retire_message_mvcc(txn, &row.queue, row.message_id)?;
                }
            } else {
                // `prepare_and_publish_rows` already durably deleted each message
                // and its meta rows in one WAL batch; only emit CDC + release
                // per-message in-memory locks.
                for (_, row) in &pending {
                    if records.is_none() {
                        sent = sent.and(recorded(self.runtime.cdc_emit(
                            crate::replication::cdc::ChangeOperation::Delete,
                            &row.queue,
                            row.message_id,
                            "queue_message",
                        )));
                    }
                    super::impl_queue::forget_queue_message_lock(
                        &self.runtime,
                        &row.queue,
                        EntityId::new(row.message_id),
                    );
                }
            }
        }
        sent
    }

    /// Fast-path atomic batch ACK by `(queue, group, message_ids)`: resolves
    /// all pending deliveries in O(batch) from the hot pending index inside the
    /// single group-commit publication fence, avoiding double resolution and
    /// per-message metadata scans.
    pub(crate) fn ack_batch_by_message_ids(
        &self,
        txn: &QueueTxn,
        queue: &str,
        group: &str,
        message_ids: &[MessageId],
        fanout: bool,
    ) -> Result<()> {
        let store = self.store();
        if !self.hot_index_eligible(queue) {
            let _publication = store.vault_publication_lock.lock();
            let mut deliveries = Vec::with_capacity(message_ids.len());
            for &message_id in message_ids {
                let delivery = self
                    .find_pending_by_key(queue, message_id, group)
                    .filter(|_| self.admits(queue, message_id))
                    .ok_or_else(|| {
                        QueueStoreError::UnknownDelivery(format!(
                            "no pending delivery for message '{message_id}'"
                        ))
                    })?;
                deliveries.push(delivery);
            }
            drop(_publication);
            let res = self.ack_many(txn, &deliveries, fanout);
            self.runtime.queue_hot_index().invalidate_queue(queue);
            return res;
        }
        let adapter = Self::new(self.runtime.clone());
        let queue_owned = queue.to_string();
        let group_owned = group.to_string();
        let ids_owned = message_ids.to_vec();
        let records = self.runtime.queue_records(false);
        let log_with_rows = QueueRecords::log_with_rows(&records);
        let published = store.prepare_and_publish_rows(move |store, previous| {
            match adapter.prepare_ack_rows_by_keys(
                store,
                &queue_owned,
                &group_owned,
                &ids_owned,
                fanout,
                previous,
            ) {
                Ok((mut rows, acked)) => {
                    rows.records = log_with_rows;
                    let meta_cdc = adapter.capture_meta_cdc(&rows);
                    Ok((rows, Ok((acked, meta_cdc))))
                }
                Err(error) => Ok((
                    crate::storage::unified::store::RowPublication::default(),
                    Err(error),
                )),
            }
        });
        let (acked, meta_cdc) = match published {
            Ok(Ok(result)) => result,
            Ok(Err(error)) => return Err(error),
            Err(error) => {
                self.runtime.queue_hot_index().invalidate_queue(queue);
                return Err(QueueStoreError::UnknownQueue(error.to_string()));
            }
        };
        let mut sent = self.send_rows(&records, &meta_cdc);
        if !fanout {
            for message_id in acked {
                if records.is_none() {
                    sent = sent.and(recorded(self.runtime.cdc_emit(
                        crate::replication::cdc::ChangeOperation::Delete,
                        queue,
                        message_id,
                        "queue_message",
                    )));
                }
                super::impl_queue::forget_queue_message_lock(
                    &self.runtime,
                    queue,
                    EntityId::new(message_id),
                );
            }
        }
        sent
    }

    fn prepare_ack_rows_by_keys(
        &self,
        store: &UnifiedStore,
        queue: &str,
        group: &str,
        message_ids: &[MessageId],
        fanout: bool,
        previous: &[crate::storage::unified::store::RowPublication],
    ) -> Result<(
        crate::storage::unified::store::RowPublication,
        Vec<MessageId>,
    )> {
        let hot = self.runtime.queue_hot_index();
        self.ensure_pending_seeded(queue);
        let mut seen = std::collections::HashSet::with_capacity(message_ids.len());
        let mut targets = Vec::with_capacity(message_ids.len());
        for &message_id in message_ids {
            if message_ids.len() > 1 && !seen.insert(message_id) {
                return Err(QueueStoreError::UnknownDelivery(format!(
                    "duplicate delivery for message: {message_id}"
                )));
            }
            let target = match hot.resolve_ack_by_key(store, queue, group, message_id) {
                Some(Some(hit)) => hit,
                Some(None) => {
                    // Check legacy pending migration path on miss.
                    if let Some((eid, migrated)) =
                        self.migrate_legacy_pending(queue, message_id, group)
                    {
                        hot.invalidate_pending(queue);
                        self.ensure_pending_seeded(queue);
                        match hot.resolve_ack_by_key(store, queue, group, message_id) {
                            Some(Some(hit)) => hit,
                            _ => super::queue_hot_index::HotAckTarget {
                                entry: super::queue_hot_index::HotPendingEntry {
                                    entity_id: eid,
                                    queue: migrated.queue,
                                    group: migrated.group,
                                    message_id: migrated.message_id,
                                    delivery_id: migrated.delivery_id,
                                    consumer: migrated.consumer,
                                    lock_deadline_ns: migrated.lock_deadline_ns,
                                    attempts: migrated.attempts,
                                },
                                work_meta_deletes: vec![eid],
                                fanout_attempts_deletes: Vec::new(),
                            },
                        }
                    } else {
                        return Err(QueueStoreError::UnknownDelivery(format!(
                            "no pending delivery for message '{message_id}'"
                        )));
                    }
                }
                None => {
                    // Stale cached entity_id: re-seed pending cache once and retry.
                    hot.invalidate_pending(queue);
                    self.ensure_pending_seeded(queue);
                    match hot.resolve_ack_by_key(store, queue, group, message_id) {
                        Some(Some(hit)) => hit,
                        _ => {
                            return Err(QueueStoreError::UnknownDelivery(format!(
                                "no pending delivery for message '{message_id}'"
                            )));
                        }
                    }
                }
            };
            if store.get(queue, EntityId::new(message_id)).is_none() {
                return Err(QueueStoreError::UnknownDelivery(format!(
                    "no pending delivery for message '{message_id}'"
                )));
            }
            targets.push(target);
        }

        let mut rows = crate::storage::unified::store::RowPublication::default();
        let mut acked_hot = Vec::with_capacity(targets.len());
        let mut acked_ids = Vec::with_capacity(targets.len());
        let mut fanout_deliveries = Vec::new();
        for target in targets {
            let msg_id = target.entry.message_id;
            if fanout {
                rows.deletes
                    .push((QUEUE_META_COLLECTION.to_string(), target.entry.entity_id));
                for id in target.fanout_attempts_deletes {
                    rows.deletes.push((QUEUE_META_COLLECTION.to_string(), id));
                }
                fanout_deliveries.push(target.entry);
            } else {
                rows.deletes
                    .push((queue.to_string(), EntityId::new(msg_id)));
                for id in target.work_meta_deletes {
                    rows.deletes.push((QUEUE_META_COLLECTION.to_string(), id));
                }
                acked_hot.push((target.entry, None));
            }
            acked_ids.push(msg_id);
        }
        let fanout_hot_plan = if fanout {
            Some(self.plan_and_emit_fanout_ack_rows(
                store,
                queue,
                group,
                &acked_ids,
                fanout_deliveries,
                previous,
                &mut rows,
            ))
        } else {
            None
        };
        if Self::deletes_overlap_previous(&rows.deletes, previous) {
            return Err(QueueStoreError::UnknownDelivery(
                "delivery already acknowledged in this publication".into(),
            ));
        }
        if let Some(plan) = fanout_hot_plan {
            self.apply_fanout_hot_plan(queue, group, plan);
        } else {
            hot.record_acked(queue, &acked_hot, false);
        }
        Ok((rows, acked_ids))
    }

    fn collect_previous_meta_eids(
        previous: &[crate::storage::unified::store::RowPublication],
    ) -> (
        std::collections::HashSet<EntityId>,
        std::collections::HashSet<EntityId>,
    ) {
        let mut inserted = std::collections::HashSet::new();
        let mut deleted = std::collections::HashSet::new();
        for plan in previous {
            for (col, entity, _) in &plan.inserts {
                if col == QUEUE_META_COLLECTION {
                    inserted.insert(entity.id);
                }
            }
            for (col, entity, _) in &plan.replacements {
                if col == QUEUE_META_COLLECTION {
                    inserted.insert(entity.id);
                    deleted.insert(entity.id);
                }
            }
            for (col, id) in &plan.deletes {
                if col == QUEUE_META_COLLECTION {
                    deleted.insert(*id);
                }
            }
        }
        (inserted, deleted)
    }

    #[allow(clippy::too_many_arguments)]
    fn plan_and_emit_fanout_ack_rows(
        &self,
        store: &UnifiedStore,
        queue: &str,
        group: &str,
        acked_msg_ids: &[MessageId],
        removed_deliveries: Vec<super::queue_hot_index::HotPendingEntry>,
        previous: &[crate::storage::unified::store::RowPublication],
        rows: &mut crate::storage::unified::store::RowPublication,
    ) -> FanoutHotApply {
        let hot = self.runtime.queue_hot_index();
        self.ensure_ready_seeded(queue);
        self.ensure_pending_seeded(queue);
        let (prev_ins, prev_del) = Self::collect_previous_meta_eids(previous);
        if let Some(plan) =
            hot.plan_fanout_ack_watermark(queue, group, acked_msg_ids, &prev_ins, &prev_del)
        {
            for eid in plan.delete_meta_eids {
                rows.deletes.push((QUEUE_META_COLLECTION.to_string(), eid));
            }
            let new_watermark_eid = plan.new_watermark.map(|(wm_pos, wm_id)| {
                let wm_eid = store.next_entity_id();
                let fields = group_offset_fields(queue, group, wm_pos, wm_id);
                rows.inserts.push((
                    QUEUE_META_COLLECTION.to_string(),
                    queue_meta_entity_with_id(wm_eid, fields),
                    None,
                ));
                wm_eid
            });
            let mut residual_acked = Vec::with_capacity(plan.residual_acked_ids.len());
            for mid in plan.residual_acked_ids {
                let acked_eid = store.next_entity_id();
                let fields = HashMap::from([
                    ("kind".into(), Value::text(KIND_ACKED_LC)),
                    ("queue".into(), Value::text(queue)),
                    ("group".into(), Value::text(group)),
                    ("message_id".into(), Value::UnsignedInteger(mid)),
                ]);
                rows.inserts.push((
                    QUEUE_META_COLLECTION.to_string(),
                    queue_meta_entity_with_id(acked_eid, fields),
                    None,
                ));
                residual_acked.push((mid, acked_eid));
            }
            FanoutHotApply::Watermark {
                removed_deliveries,
                new_watermark: plan.new_watermark,
                new_watermark_eid,
                deferred_delete_eids: plan.deferred_delete_eids,
                absorbed_acked_ids: plan.absorbed_acked_ids,
                residual_acked,
            }
        } else {
            let mut residual_acked = Vec::with_capacity(acked_msg_ids.len());
            for &mid in acked_msg_ids {
                let acked_eid = store.next_entity_id();
                let fields = HashMap::from([
                    ("kind".into(), Value::text(KIND_ACKED_LC)),
                    ("queue".into(), Value::text(queue)),
                    ("group".into(), Value::text(group)),
                    ("message_id".into(), Value::UnsignedInteger(mid)),
                ]);
                rows.inserts.push((
                    QUEUE_META_COLLECTION.to_string(),
                    queue_meta_entity_with_id(acked_eid, fields),
                    None,
                ));
                residual_acked.push((mid, acked_eid));
            }
            FanoutHotApply::Fallback {
                removed_deliveries,
                residual_acked,
            }
        }
    }

    fn apply_fanout_hot_plan(&self, queue: &str, group: &str, plan: FanoutHotApply) {
        let hot = self.runtime.queue_hot_index();
        match plan {
            FanoutHotApply::Watermark {
                removed_deliveries,
                new_watermark,
                new_watermark_eid,
                deferred_delete_eids,
                absorbed_acked_ids,
                residual_acked,
            } => {
                hot.apply_fanout_watermark_ack(
                    queue,
                    group,
                    &removed_deliveries,
                    new_watermark,
                    new_watermark_eid,
                    &deferred_delete_eids,
                    &absorbed_acked_ids,
                    &residual_acked,
                );
            }
            FanoutHotApply::Fallback {
                removed_deliveries,
                residual_acked,
            } => {
                hot.apply_fanout_watermark_ack(
                    queue,
                    group,
                    &removed_deliveries,
                    None,
                    None,
                    &[],
                    &[],
                    &residual_acked,
                );
            }
        }
    }

    fn deletes_overlap_previous(
        deletes: &[(String, EntityId)],
        previous: &[crate::storage::unified::store::RowPublication],
    ) -> bool {
        if previous.is_empty() || deletes.is_empty() {
            return false;
        }
        let mut prior_deletes = std::collections::HashSet::new();
        for plan in previous {
            for item in &plan.deletes {
                prior_deletes.insert((item.0.as_str(), item.1));
            }
        }
        deletes
            .iter()
            .any(|(col, id)| prior_deletes.contains(&(col.as_str(), *id)))
    }

    fn prepare_ack_rows(
        &self,
        delivery_ids: &[String],
        fanout: bool,
        previous: &[crate::storage::unified::store::RowPublication],
    ) -> Result<(
        crate::storage::unified::store::RowPublication,
        Vec<(EntityId, PendingRow)>,
    )> {
        let store = self.store();
        let hot = self.runtime.queue_hot_index();
        let mut seen = std::collections::HashSet::with_capacity(delivery_ids.len());
        let mut rows = crate::storage::unified::store::RowPublication::default();
        let mut pending = Vec::with_capacity(delivery_ids.len());
        let mut hot_updates: HashMap<
            String,
            Vec<(super::queue_hot_index::HotPendingEntry, Option<EntityId>)>,
        > = HashMap::new();
        let mut fanout_hot_batches: HashMap<
            (String, String),
            (Vec<MessageId>, Vec<super::queue_hot_index::HotPendingEntry>),
        > = HashMap::new();

        for delivery in delivery_ids {
            if delivery_ids.len() > 1 && !seen.insert(delivery) {
                return Err(QueueStoreError::UnknownDelivery(format!(
                    "duplicate delivery: {delivery}"
                )));
            }
            if let Some(target) = hot.resolve_ack_by_delivery(store.as_ref(), delivery) {
                if self.hot_index_eligible(&target.entry.queue)
                    && store
                        .get(&target.entry.queue, EntityId::new(target.entry.message_id))
                        .is_some()
                {
                    let pending_eid = target.entry.entity_id;
                    let row = PendingRow {
                        queue: target.entry.queue.clone(),
                        group: target.entry.group.clone(),
                        message_id: target.entry.message_id,
                        delivery_id: target.entry.delivery_id.clone(),
                        consumer: target.entry.consumer.clone(),
                        lock_deadline_ns: target.entry.lock_deadline_ns,
                        attempts: target.entry.attempts,
                    };
                    if fanout {
                        rows.deletes
                            .push((QUEUE_META_COLLECTION.to_string(), pending_eid));
                        for id in target.fanout_attempts_deletes {
                            rows.deletes.push((QUEUE_META_COLLECTION.to_string(), id));
                        }
                        let bucket = fanout_hot_batches
                            .entry((row.queue.clone(), row.group.clone()))
                            .or_default();
                        bucket.0.push(row.message_id);
                        bucket.1.push(target.entry);
                    } else {
                        rows.deletes
                            .push((row.queue.clone(), EntityId::new(row.message_id)));
                        for id in target.work_meta_deletes {
                            rows.deletes.push((QUEUE_META_COLLECTION.to_string(), id));
                        }
                        hot_updates
                            .entry(row.queue.clone())
                            .or_default()
                            .push((target.entry, None));
                    }
                    pending.push((pending_eid, row));
                    continue;
                }
            }

            let (pending_id, row) = self
                .find_pending_by_delivery(delivery)
                .ok_or_else(|| QueueStoreError::UnknownDelivery(delivery.clone()))?;
            if fanout {
                rows.deletes
                    .push((QUEUE_META_COLLECTION.to_string(), pending_id));
                rows.deletes.extend(
                    self.subject_rows(
                        KIND_ATTEMPTS_LC,
                        &row.queue,
                        Some(&row.group),
                        Some(row.message_id),
                    )
                    .into_iter()
                    .map(|(id, _)| (QUEUE_META_COLLECTION.to_string(), id)),
                );
                let fields = HashMap::from([
                    ("kind".into(), Value::text(KIND_ACKED_LC)),
                    ("queue".into(), Value::text(row.queue.clone())),
                    ("group".into(), Value::text(row.group.clone())),
                    ("message_id".into(), Value::UnsignedInteger(row.message_id)),
                ]);
                let acked_eid = store.next_entity_id();
                rows.inserts.push((
                    QUEUE_META_COLLECTION.to_string(),
                    queue_meta_entity_with_id(acked_eid, fields),
                    None,
                ));
            } else {
                rows.deletes
                    .push((row.queue.clone(), EntityId::new(row.message_id)));
                for kind in [
                    KIND_PENDING_LC,
                    KIND_ACKED_LC,
                    KIND_ATTEMPTS_LC,
                    KIND_PENDING_LEGACY,
                    "queue_retry",
                ] {
                    rows.deletes.extend(
                        self.subject_rows(kind, &row.queue, None, Some(row.message_id))
                            .into_iter()
                            .map(|(id, _)| (QUEUE_META_COLLECTION.to_string(), id)),
                    );
                }
            }
            hot.invalidate_queue(&row.queue);
            pending.push((pending_id, row));
        }
        let mut fanout_hot_plans = Vec::with_capacity(fanout_hot_batches.len());
        for ((queue, group), (msg_ids, deliveries)) in fanout_hot_batches {
            let plan = self.plan_and_emit_fanout_ack_rows(
                store.as_ref(),
                &queue,
                &group,
                &msg_ids,
                deliveries,
                previous,
                &mut rows,
            );
            fanout_hot_plans.push((queue, group, plan));
        }
        // Earlier accepted ACKs still exist in the store until the shared
        // publication. Reject overlap per request, before submitting any rows.
        if Self::deletes_overlap_previous(&rows.deletes, previous) {
            return Err(QueueStoreError::UnknownDelivery(
                "delivery already acknowledged in this publication".into(),
            ));
        }
        for (queue, group, plan) in fanout_hot_plans {
            self.apply_fanout_hot_plan(&queue, &group, plan);
        }
        for (queue, entries) in hot_updates {
            hot.record_acked(&queue, &entries, false);
        }
        Ok((rows, pending))
    }

    fn prepare_deadline_refresh(
        &self,
        delivery_id: &str,
        deadline: Instant,
        previous: &[crate::storage::unified::store::RowPublication],
    ) -> Result<(crate::storage::unified::store::RowPublication, String)> {
        let (pending_id, pending) = self
            .find_pending_by_delivery(delivery_id)
            .ok_or_else(|| QueueStoreError::UnknownDelivery(delivery_id.to_string()))?;
        let target = (QUEUE_META_COLLECTION.to_string(), pending_id);
        if previous.iter().any(|plan| plan.deletes.contains(&target)) {
            return Err(QueueStoreError::UnknownDelivery(delivery_id.to_string()));
        }

        let mut rows = crate::storage::unified::store::RowPublication::default();
        rows.deletes.push(target);
        let refreshed_eid = self.store().next_entity_id();
        let queue = pending.queue.clone();
        rows.inserts.push((
            QUEUE_META_COLLECTION.to_string(),
            queue_meta_entity_with_id(refreshed_eid, pending_fields(pending, deadline)),
            None,
        ));
        Ok((rows, queue))
    }

    fn hot_index_eligible(&self, queue: &str) -> bool {
        let store = self.store();
        self.runtime.current_xid().is_none()
            && !UnifiedStore::deferred_store_wal_capture_active()
            && !self.runtime.is_rls_enabled(queue)
            && super::impl_core::capture_current_snapshot()
                .is_none_or(|snapshot| snapshot.branch.is_none())
            && super::vcs_queue::runtime(store.as_ref()).is_none()
    }

    // The `ensure_*_seeded` functions read the queue and keep the result. Both
    // happen under the publication fence. Otherwise a push or an ACK that was
    // published between the two would be missing from the result, and a FANOUT
    // group would skip those messages for good (B-515).
    fn ensure_pending_seeded(&self, queue: &str) {
        let hot = self.runtime.queue_hot_index();
        if hot.is_pending_seeded(queue) {
            return;
        }
        let store = self.store();
        let _publication = store.vault_publication_lock.lock();
        if hot.is_pending_seeded(queue) {
            return;
        }
        let mut seed = super::queue_hot_index::PendingSeed::default();
        let use_disk_index =
            store.config().resident_memory_bytes_max.is_some() && store.pager().is_some();
        if use_disk_index {
            for (eid, row) in self.subject_rows(KIND_PENDING_LC, queue, None, None) {
                if let Some(pending) = PendingRow::from_row(&row) {
                    seed.pending.push(super::queue_hot_index::HotPendingEntry {
                        entity_id: eid,
                        queue: pending.queue,
                        group: pending.group,
                        message_id: pending.message_id,
                        delivery_id: pending.delivery_id,
                        consumer: pending.consumer,
                        lock_deadline_ns: pending.lock_deadline_ns,
                        attempts: pending.attempts,
                    });
                }
            }
            for (eid, row) in self.subject_rows(KIND_ACKED_LC, queue, None, None) {
                if let (Some(group), Some(mid)) =
                    (row_text(&row, "group"), row_u64(&row, "message_id"))
                {
                    seed.acked_by_group.push((group, mid, eid));
                }
            }
            for (eid, row) in self.subject_rows(KIND_GROUP_OFFSET_LC, queue, None, None) {
                if let (Some(group), Some(pos), Some(mid)) = (
                    row_text(&row, "group"),
                    row_u64(&row, "committed_position"),
                    row_u64(&row, "committed_message_id"),
                ) {
                    seed.group_offsets.push((group, pos, mid, eid));
                }
            }
            for (eid, row) in self.subject_rows(KIND_ATTEMPTS_LC, queue, None, None) {
                if let (Some(group), Some(mid), Some(attempts)) = (
                    row_text(&row, "group"),
                    row_u64(&row, "message_id"),
                    row_u64(&row, "attempts"),
                ) {
                    seed.attempts.push((group, mid, attempts as u32, eid));
                }
            }
            for kind in [KIND_PENDING_LEGACY, "queue_retry"] {
                for (eid, row) in self.subject_rows(kind, queue, None, None) {
                    if let Some(mid) = row_u64(&row, "message_id") {
                        seed.extra_meta.push((mid, eid));
                        if kind == KIND_PENDING_LEGACY {
                            seed.has_legacy_pending = true;
                        }
                    }
                }
            }
        } else {
            for (eid, row) in self.meta_rows(|r| row_text(r, "queue").as_deref() == Some(queue)) {
                match row_text(&row, "kind").as_deref() {
                    Some(KIND_PENDING_LC) => {
                        if let Some(pending) = PendingRow::from_row(&row) {
                            seed.pending.push(super::queue_hot_index::HotPendingEntry {
                                entity_id: eid,
                                queue: pending.queue,
                                group: pending.group,
                                message_id: pending.message_id,
                                delivery_id: pending.delivery_id,
                                consumer: pending.consumer,
                                lock_deadline_ns: pending.lock_deadline_ns,
                                attempts: pending.attempts,
                            });
                        }
                    }
                    Some(KIND_ACKED_LC) => {
                        if let (Some(group), Some(mid)) =
                            (row_text(&row, "group"), row_u64(&row, "message_id"))
                        {
                            seed.acked_by_group.push((group, mid, eid));
                        }
                    }
                    Some(KIND_GROUP_OFFSET_LC) => {
                        if let (Some(group), Some(pos), Some(mid)) = (
                            row_text(&row, "group"),
                            row_u64(&row, "committed_position"),
                            row_u64(&row, "committed_message_id"),
                        ) {
                            seed.group_offsets.push((group, pos, mid, eid));
                        }
                    }
                    Some(KIND_ATTEMPTS_LC) => {
                        if let (Some(group), Some(mid), Some(attempts)) = (
                            row_text(&row, "group"),
                            row_u64(&row, "message_id"),
                            row_u64(&row, "attempts"),
                        ) {
                            seed.attempts.push((group, mid, attempts as u32, eid));
                        }
                    }
                    Some(KIND_PENDING_LEGACY) => {
                        if let Some(mid) = row_u64(&row, "message_id") {
                            seed.extra_meta.push((mid, eid));
                            seed.has_legacy_pending = true;
                        }
                    }
                    Some("queue_retry") => {
                        if let Some(mid) = row_u64(&row, "message_id") {
                            seed.extra_meta.push((mid, eid));
                        }
                    }
                    _ => {}
                }
            }
        }
        self.drop_finished_acks_later(queue, &mut seed);
        hot.seed_pending(queue, seed);
    }

    /// Single ACKs at or before the progress of their group are finished: the
    /// ACK that took them into the progress couldn't delete those of its own
    /// publication. Hand them to the next ACK, which deletes the old progress.
    fn drop_finished_acks_later(
        &self,
        queue: &str,
        seed: &mut super::queue_hot_index::PendingSeed,
    ) {
        if seed.acked_by_group.is_empty() || seed.group_offsets.is_empty() {
            return;
        }
        let store = self.store();
        let mut progress: HashMap<String, (u64, MessageId)> = HashMap::new();
        for (group, position, message_id, _) in &seed.group_offsets {
            let last = progress.entry(group.clone()).or_default();
            *last = (*last).max((*position, *message_id));
        }
        let group_offsets = &mut seed.group_offsets;
        seed.acked_by_group.retain(|(group, message_id, row)| {
            let Some(&last) = progress.get(group) else {
                return true;
            };
            let position = store
                .get(queue, EntityId::new(*message_id))
                .and_then(|message| match message.kind {
                    EntityKind::QueueMessage { position, .. } => Some(position),
                    _ => None,
                });
            let finished = position.is_some_and(|position| (position, *message_id) <= last);
            if finished {
                group_offsets.push((group.clone(), last.0, last.1, *row));
            }
            !finished
        });
    }

    fn ensure_ready_seeded(&self, queue: &str) {
        let store = self.store();
        let hot = self.runtime.queue_hot_index();
        if hot.is_ready_seeded(store.as_ref(), queue) {
            return;
        }
        let _publication = store.vault_publication_lock.lock();
        if hot.is_ready_seeded(store.as_ref(), queue) {
            return;
        }
        let (messages, leaving_from) = self.committed_messages(queue);
        let ordered: Vec<(MessageId, u64)> = messages
            .into_iter()
            .map(|m| (m.id.raw(), m.position))
            .collect();
        let non_empty = !ordered.is_empty();
        // When seeding a freshly empty queue, delayed/ordering flags start false
        // (zero metadata lookups on the hot path until a delayed or keyed push
        // flips them). When seeding a pre-existing queue after restart, keep
        // them conservatively true so per-candidate metadata checks stay exact.
        hot.seed_ready(queue, ordered, true, non_empty, non_empty, leaving_from);
    }

    // New READ reservations have already excluded legacy pending rows.
    // Call under the publication fence so validation and planning share a view.
    fn prepare_pending_read_rows(
        &self,
        queue: &str,
        message_ids: &[MessageId],
        group: &str,
        consumer: &str,
        deadline: Instant,
        count_attempt: bool,
    ) -> (
        crate::storage::unified::store::RowPublication,
        Vec<(DeliveryId, u32)>,
    ) {
        let store = self.store();
        let deadline_ns = instant_to_unix_ns(deadline);
        let mut rows = crate::storage::unified::store::RowPublication::default();
        let mut deliveries = Vec::with_capacity(message_ids.len());
        for &message_id in message_ids {
            let existing = self.find_pending_entry_by_key(queue, message_id, group);
            let delivery = existing
                .as_ref()
                .map(|(_, row)| row.delivery_id.clone())
                .unwrap_or_else(new_delivery_id);
            if let Some((id, _)) = existing {
                rows.deletes.push((QUEUE_META_COLLECTION.to_string(), id));
            }
            let (attempts, write_attempts_row) = if count_attempt {
                let existing_attempts_rows =
                    self.subject_rows(KIND_ATTEMPTS_LC, queue, Some(group), Some(message_id));
                let prior = self.read_attempts(queue, message_id, group);
                let next = prior.saturating_add(1);
                let needs_row = prior > 0 || !existing_attempts_rows.is_empty();
                if needs_row {
                    for (id, _) in existing_attempts_rows {
                        rows.deletes.push((QUEUE_META_COLLECTION.to_string(), id));
                    }
                }
                (next, needs_row)
            } else {
                (1, false)
            };
            let pending_eid = store.next_entity_id();
            let mut fields = HashMap::from([
                ("kind".into(), Value::text(KIND_PENDING_LC)),
                ("queue".into(), Value::text(queue)),
                ("group".into(), Value::text(group)),
                ("message_id".into(), Value::UnsignedInteger(message_id)),
                ("delivery_id".into(), Value::text(delivery.clone())),
                ("consumer".into(), Value::text(consumer)),
                (
                    "lock_deadline_ns".into(),
                    Value::UnsignedInteger(deadline_ns),
                ),
            ]);
            if count_attempt {
                fields.insert("attempts".into(), Value::UnsignedInteger(attempts as u64));
            }
            rows.inserts.push((
                QUEUE_META_COLLECTION.to_string(),
                queue_meta_entity_with_id(pending_eid, fields),
                None,
            ));
            if write_attempts_row {
                let attempts_eid = store.next_entity_id();
                let fields = HashMap::from([
                    ("kind".into(), Value::text(KIND_ATTEMPTS_LC)),
                    ("queue".into(), Value::text(queue)),
                    ("group".into(), Value::text(group)),
                    ("message_id".into(), Value::UnsignedInteger(message_id)),
                    ("attempts".into(), Value::UnsignedInteger(attempts as u64)),
                ]);
                rows.inserts.push((
                    QUEUE_META_COLLECTION.to_string(),
                    queue_meta_entity_with_id(attempts_eid, fields),
                    None,
                ));
            }
            deliveries.push((delivery, attempts));
        }
        (rows, deliveries)
    }

    /// Durable ACK for a batch of messages holding live volatile work leases:
    /// validates leases across striped RAM partitions, durably deletes ONLY the
    /// message entities in one WAL group commit (zero `red.queue.meta` writes or
    /// deletes), then retires the volatile leases on durability confirmation.
    pub(crate) fn ack_volatile_batch(
        &self,
        queue: &str,
        group: &str,
        message_ids: &[MessageId],
    ) -> Result<()> {
        let store = self.store();
        let volatile = self.runtime.queue_hot_index().volatile();
        let now_ns = now_unix_ns();
        volatile.validate_ack_by_keys(queue, group, message_ids, now_ns)?;
        let mut deletes = Vec::with_capacity(message_ids.len());
        for &mid in message_ids {
            if store.get(queue, EntityId::new(mid)).is_none() {
                return Err(QueueStoreError::UnknownDelivery(format!(
                    "no pending delivery for message '{mid}'"
                )));
            }
            deletes.push((queue.to_string(), EntityId::new(mid)));
        }
        let records = self.runtime.queue_records(false);
        store
            .publish_rows(crate::storage::unified::store::RowPublication {
                deletes,
                records: QueueRecords::log_with_rows(&records),
                ..Default::default()
            })
            .map_err(|error| QueueStoreError::UnknownQueue(error.to_string()))?;
        volatile.commit_ack_by_keys(queue, message_ids);
        let mut sent = self.send_rows(&records, &QueueMetaCdcChanges::default());
        for &mid in message_ids {
            if records.is_none() {
                sent = sent.and(recorded(self.runtime.cdc_emit(
                    crate::replication::cdc::ChangeOperation::Delete,
                    queue,
                    mid,
                    "queue_message",
                )));
            }
            super::impl_queue::forget_queue_message_lock(&self.runtime, queue, EntityId::new(mid));
        }
        sent
    }

    /// Durable single-message ACK for a live volatile delivery lease.
    pub(crate) fn ack_volatile_delivery(
        &self,
        queue: &str,
        delivery_id: &str,
    ) -> Result<Option<super::queue_striped_volatile::VolatileLeaseSnapshot>> {
        let store = self.store();
        let volatile = self.runtime.queue_hot_index().volatile();
        let now_ns = now_unix_ns();
        let Some(lease) = volatile.resolve_delivery(queue, delivery_id, now_ns) else {
            return Ok(None);
        };
        if store.get(queue, EntityId::new(lease.message_id)).is_none() {
            volatile.commit_ack_by_keys(queue, &[lease.message_id]);
            return Err(QueueStoreError::UnknownDelivery(delivery_id.to_string()));
        }
        let records = self.runtime.queue_records(false);
        store
            .publish_rows(crate::storage::unified::store::RowPublication {
                deletes: vec![(queue.to_string(), EntityId::new(lease.message_id))],
                records: QueueRecords::log_with_rows(&records),
                ..Default::default()
            })
            .map_err(|error| QueueStoreError::UnknownQueue(error.to_string()))?;
        volatile.commit_ack_by_keys(queue, &[lease.message_id]);
        let sent = match &records {
            Some(records) => recorded(records.send()),
            None => recorded(self.runtime.cdc_emit(
                crate::replication::cdc::ChangeOperation::Delete,
                queue,
                lease.message_id,
                "queue_message",
            )),
        };
        super::impl_queue::forget_queue_message_lock(
            &self.runtime,
            queue,
            EntityId::new(lease.message_id),
        );
        sent.map(|()| Some(lease))
    }

    /// Durable O(1) watermark ACK for a batch of live volatile Fanout leases:
    /// validates leases in per-group RAM, commits the single `queue_group_offset_lc`
    /// watermark update in one `WalDurableGrouped` publication, then clears the
    /// volatile Fanout leases on durability confirmation.
    pub(crate) fn ack_volatile_fanout_batch(
        &self,
        queue: &str,
        group: &str,
        message_ids: &[MessageId],
    ) -> Result<()> {
        let store = self.store();
        let volatile = self.runtime.queue_hot_index().volatile();
        let now_ns = now_unix_ns();
        volatile.fanout_validate_ack_by_keys(queue, group, message_ids, now_ns)?;
        for &mid in message_ids {
            if store.get(queue, EntityId::new(mid)).is_none() {
                return Err(QueueStoreError::UnknownDelivery(format!(
                    "no pending delivery for message '{mid}'"
                )));
            }
        }
        let adapter = Self::new(self.runtime.clone());
        let queue_owned = queue.to_string();
        let group_owned = group.to_string();
        let ids_owned = message_ids.to_vec();
        let records = self.runtime.queue_records(false);
        let log_with_rows = QueueRecords::log_with_rows(&records);
        let published = store.prepare_rows_with_discard(move |store, previous, discard| {
            let mut rows = crate::storage::unified::store::RowPublication {
                records: log_with_rows,
                ..Default::default()
            };
            let plan = adapter.plan_and_emit_fanout_ack_rows(
                store,
                &queue_owned,
                &group_owned,
                &ids_owned,
                Vec::new(),
                previous,
                &mut rows,
            );
            if Self::deletes_overlap_previous(&rows.deletes, previous) {
                return Ok((
                    crate::storage::unified::store::RowPublication::default(),
                    Err(QueueStoreError::UnknownDelivery(
                        "delivery already acknowledged in this publication".into(),
                    )),
                ));
            }
            adapter.apply_fanout_hot_plan(&queue_owned, &group_owned, plan);
            let meta_cdc = adapter.capture_meta_cdc(&rows);
            // Discard speculative offsets and ACKs before the next preparation.
            // Live delivery handles belong to the volatile registry.
            *discard = Some(Box::new(move || {
                adapter
                    .runtime
                    .queue_hot_index()
                    .reload_pending(&queue_owned)
            }));
            Ok((rows, Ok(meta_cdc)))
        });
        match published {
            Ok(Ok(meta_cdc)) => {
                volatile.fanout_commit_ack_by_keys(queue, group, message_ids);
                self.send_rows(&records, &meta_cdc)
            }
            Ok(Err(error)) => Err(error),
            Err(error) => Err(QueueStoreError::UnknownQueue(error.to_string())),
        }
    }

    /// Durable single-message O(1) watermark ACK for a live volatile Fanout delivery.
    pub(crate) fn ack_volatile_fanout_delivery(
        &self,
        queue: &str,
        delivery_id: &str,
    ) -> Result<Option<super::queue_striped_volatile::VolatileLeaseSnapshot>> {
        let store = self.store();
        let volatile = self.runtime.queue_hot_index().volatile();
        let now_ns = now_unix_ns();
        let Some(lease) = volatile.fanout_resolve_delivery(queue, delivery_id, now_ns) else {
            return Ok(None);
        };
        if store.get(queue, EntityId::new(lease.message_id)).is_none() {
            volatile.fanout_commit_ack_by_keys(queue, &lease.group, &[lease.message_id]);
            return Err(QueueStoreError::UnknownDelivery(delivery_id.to_string()));
        }
        self.ack_volatile_fanout_batch(queue, &lease.group, &[lease.message_id])?;
        Ok(Some(lease))
    }

    fn ensure_dlq(&self, target: &str) -> Result<()> {
        let store = self.store();
        if store.get_collection(target).is_none()
            && super::ddl::polymorphic_resolver::create_if_missing(
                &self.runtime.db(),
                target,
                crate::catalog::CollectionModel::Queue,
            )
            .map_err(queue_error)?
        {
            super::queue_storage_index::prepare_queue(&self.runtime, target)
                .map_err(queue_error)?;
        }
        Ok(())
    }

    /// Plan the source retirement and the destination insert under the same
    /// fence. An exhausted volatile lease stays live until publication succeeds.
    pub(super) fn retire_exhausted(
        &self,
        queue: &str,
        group: &str,
        message_id: MessageId,
        delivery_id: &str,
        volatile: bool,
        fanout: bool,
        target: Option<&str>,
    ) -> Result<()> {
        use crate::storage::unified::store::RowPublication;
        let store = self.store();
        let hot = self.runtime.queue_hot_index();
        let fence = store.vault_publication_lock.lock();
        if volatile {
            let lease = if fanout {
                hot.volatile()
                    .fanout_resolve_delivery(queue, delivery_id, now_unix_ns())
            } else {
                hot.volatile()
                    .resolve_delivery(queue, delivery_id, now_unix_ns())
            };
            if !lease.is_some_and(|l| l.message_id == message_id && l.group == group) {
                return Err(QueueStoreError::UnknownDelivery(delivery_id.into()));
            }
        }
        let mut pushed = None;
        let mut reservations = None;
        let mut destination = None;
        if let Some(target) = target {
            self.ensure_dlq(target)?;
            let payload = self
                .read_message(queue, message_id)
                .ok_or_else(|| QueueStoreError::UnknownDelivery(delivery_id.into()))?;
            let key = self.read_ordering_key(queue, message_id);
            let config = super::impl_queue::load_queue_config(&store, target);
            if config.priority && key.is_some() {
                return Err(queue_error(
                    "ordering keys are not supported on priority queues",
                ));
            }
            let super::impl_queue::PreparedQueuePush {
                mut entity,
                position,
                guard,
                admission,
            } = self
                .runtime
                .prepare_queue_push(
                    &store,
                    target,
                    &config,
                    reddb_rql::ast::QueueSide::Right,
                    payload,
                    None,
                )
                .map_err(queue_error)?;
            entity.id = store.next_entity_id();
            let metadata = (config.ttl_ms.is_some() || key.is_some()).then(|| {
                super::impl_queue::queue_message_metadata(config.ttl_ms, None, key.as_deref())
            });
            pushed = Some((target, position, entity.id.raw(), key.is_some()));
            reservations = Some((guard, admission));
            destination = Some((target.to_owned(), entity, metadata));
        }

        let mut plan = None;
        let mut rows = if volatile {
            let mut rows = RowPublication::default();
            if fanout {
                plan = Some(self.plan_and_emit_fanout_ack_rows(
                    &store,
                    queue,
                    group,
                    &[message_id],
                    Vec::new(),
                    &[],
                    &mut rows,
                ));
            } else {
                rows.deletes
                    .push((queue.to_owned(), EntityId::new(message_id)));
            }
            rows
        } else {
            self.prepare_ack_rows(&[delivery_id.to_owned()], fanout, &[])?
                .0
        };
        if let Some(insert) = destination {
            rows.inserts.push(insert);
        }
        if let Err(error) = self.runtime.publish_queue_retirement(rows) {
            if !volatile {
                hot.invalidate_queue(queue);
            }
            return Err(queue_error(error));
        }
        if let Some(plan) = plan {
            self.apply_fanout_hot_plan(queue, group, plan);
            hot.volatile()
                .fanout_commit_ack_by_keys(queue, group, &[message_id]);
        } else if volatile {
            hot.volatile().commit_ack_by_keys(queue, &[message_id]);
            hot.remove_ready_id(queue, message_id);
        }
        if !fanout {
            super::impl_queue::forget_queue_message_lock(
                &self.runtime,
                queue,
                EntityId::new(message_id),
            );
        }
        if let Some((target, position, id, keyed)) = pushed {
            hot.record_pushed(target, &[(position, id)], false, keyed);
            self.runtime.invalidate_queue_result_cache(target);
        }
        drop(reservations);
        drop(fence);
        if let Some(target) = target {
            self.runtime
                .record_queue_wake(&super::impl_queue::queue_wait_scope(), target);
        }
        if self.runtime.primary_replication().is_some() {
            if let Err(error) = self.runtime.recover_transactional_replication() {
                tracing::warn!(error = %error, "a stored queue change is not in the replication log yet");
            }
        }
        Ok(())
    }

    /// Reposition a Fanout consumer group's O(1) offset watermark atomically,
    /// clearing any stale in-flight leases and per-message ACK rows for that group.
    pub(crate) fn seek_group_offset(
        &self,
        queue: &str,
        group: &str,
        target: reddb_rql::ast::QueueGroupSeekTarget,
    ) -> Result<GroupSeekOutcome> {
        use reddb_rql::ast::QueueGroupSeekTarget;
        if self.runtime.current_xid().is_some() {
            return Err(QueueStoreError::UnknownQueue(
                "QUEUE GROUP SEEK is autocommit-only: explicit BEGIN/ROLLBACK transactions are not supported for FANOUT consumer-group progress"
                    .to_string(),
            ));
        }
        let store = self.store();
        let in_txn = UnifiedStore::deferred_store_wal_capture_active()
            || self.runtime.current_xid().is_some();

        let compute_and_collect = || {
            let ordered = self.list_queue_messages(queue);
            let total = ordered.len();
            let (new_watermark, committed_offset, lag) = match target {
                QueueGroupSeekTarget::Earliest => (None, 0u64, total as u64),
                QueueGroupSeekTarget::Latest => (
                    ordered.last().map(|m| (m.position, m.id.raw())),
                    total as u64,
                    0u64,
                ),
                QueueGroupSeekTarget::Offset(n) => {
                    if n == 0 {
                        (None, 0u64, total as u64)
                    } else if (n as usize) >= total {
                        (
                            ordered.last().map(|m| (m.position, m.id.raw())),
                            total as u64,
                            0u64,
                        )
                    } else {
                        let idx = (n as usize) - 1;
                        let wm = (ordered[idx].position, ordered[idx].id.raw());
                        (Some(wm), n, (total as u64).saturating_sub(n))
                    }
                }
                QueueGroupSeekTarget::Position(pos) => {
                    if pos == 0 {
                        (None, 0u64, total as u64)
                    } else {
                        let idx = ordered.partition_point(|m| m.position < pos);
                        let wm = Some((pos.saturating_sub(1), u64::MAX));
                        (wm, idx as u64, (total - idx) as u64)
                    }
                }
            };
            let mut old_meta_eids = Vec::new();
            for kind in [
                KIND_PENDING_LC,
                KIND_PENDING_LEGACY,
                KIND_ACKED_LC,
                KIND_ATTEMPTS_LC,
                KIND_GROUP_OFFSET_LC,
            ] {
                for (eid, _) in self.subject_rows(kind, queue, Some(group), None) {
                    old_meta_eids.push(eid);
                }
            }
            old_meta_eids.sort_unstable_by_key(|e| e.raw());
            old_meta_eids.dedup();
            let committed_position = new_watermark.map_or(0, |(pos, _)| pos);
            (
                new_watermark,
                old_meta_eids,
                GroupSeekOutcome {
                    committed_position,
                    committed_offset,
                    lag,
                },
            )
        };

        if in_txn || !self.hot_index_eligible(queue) {
            let _publication = store.vault_publication_lock.lock();
            let (new_watermark, old_meta_eids, outcome) = compute_and_collect();
            let mut deleted_eids = Vec::with_capacity(old_meta_eids.len());
            for eid in old_meta_eids {
                if super::vcs_queue::delete_metadata(store.as_ref(), eid).is_ok() {
                    deleted_eids.push(eid);
                }
            }
            let inserted_wm_eid = if let Some((wm_pos, wm_id)) = new_watermark {
                Some(self.insert_meta_row_raw(group_offset_fields(queue, group, wm_pos, wm_id))?)
            } else {
                None
            };
            self.runtime.queue_hot_index().invalidate_pending(queue);
            drop(_publication);
            self.emit_meta_delete_ids(&deleted_eids)?;
            if let Some(eid) = inserted_wm_eid {
                if self.sends_meta_rows() {
                    self.runtime
                        .cdc_emit_no_cache_invalidate(
                            crate::replication::cdc::ChangeOperation::Insert,
                            QUEUE_META_COLLECTION,
                            eid.raw(),
                            "queue_meta",
                        )
                        .map_err(|error| QueueStoreError::UnknownQueue(error.to_string()))?;
                }
            }
            return Ok(outcome);
        }

        let _publication = store.vault_publication_lock.lock();
        let (new_watermark, old_meta_eids, outcome) = compute_and_collect();
        let mut rows = crate::storage::unified::store::RowPublication::default();
        for eid in old_meta_eids {
            rows.deletes.push((QUEUE_META_COLLECTION.to_string(), eid));
        }
        let new_wm_eid = new_watermark.map(|(wm_pos, wm_id)| {
            let eid = store.next_entity_id();
            rows.inserts.push((
                QUEUE_META_COLLECTION.to_string(),
                queue_meta_entity_with_id(eid, group_offset_fields(queue, group, wm_pos, wm_id)),
                None,
            ));
            eid
        });
        let records = self.runtime.queue_records(false);
        rows.records = QueueRecords::log_with_rows(&records);
        let meta_cdc = self.capture_meta_cdc(&rows);
        store
            .publish_rows(rows)
            .map_err(|error| QueueStoreError::UnknownQueue(error.to_string()))?;
        self.runtime
            .queue_hot_index()
            .apply_group_seek(queue, group, new_watermark, new_wm_eid);
        drop(_publication);
        self.send_rows(&records, &meta_cdc)?;
        Ok(outcome)
    }

    /// Returns `true` if `queue` is configured with `QueueMode::Fanout`.
    pub(crate) fn is_fanout_queue(&self, queue: &str) -> bool {
        let store = self.store();
        super::impl_queue::load_queue_config(store.as_ref(), queue).mode
            == crate::storage::queue::QueueMode::Fanout
    }

    /// Resolve the target consumer group for a Fanout `QUEUE ACK` command
    /// (including `DELIVERY '<did>'` handles where `group` is omitted in SQL).
    pub(crate) fn resolve_fanout_ack_group(
        &self,
        queue: &str,
        group: &str,
        delivery_id: Option<&str>,
    ) -> Option<String> {
        if !group.is_empty() {
            return Some(group.to_string());
        }
        let did = delivery_id?;
        let now_ns = now_unix_ns();
        if let Some(lease) = self
            .runtime
            .queue_hot_index()
            .volatile()
            .fanout_resolve_delivery(queue, did, now_ns)
        {
            return Some(lease.group);
        }
        let store = self.store();
        if let Some(hit) = self
            .runtime
            .queue_hot_index()
            .resolve_ack_by_delivery(store.as_ref(), did)
            .filter(|hit| hit.entry.queue == queue)
        {
            return Some(hit.entry.group);
        }
        self.find_pending_by_delivery(did)
            .filter(|(_, row)| row.queue == queue)
            .map(|(_, row)| row.group)
    }

    /// Snapshot the authoritative durable confirmed state (`KIND_GROUP_OFFSET_LC`
    /// watermark + `KIND_ACKED_LC` out-of-order confirmed IDs) for `(queue, group)`.
    pub(crate) fn snapshot_fanout_group_durable_state(
        &self,
        queue: &str,
        group: &str,
    ) -> FanoutGroupDurableState {
        let mut watermark: Option<(u64, u64)> = None;
        for (_, row) in self.subject_rows(KIND_GROUP_OFFSET_LC, queue, Some(group), None) {
            if let (Some(pos), Some(mid)) = (
                row_u64(&row, "committed_position"),
                row_u64(&row, "committed_message_id"),
            ) {
                watermark = Some(match watermark {
                    Some(prev) => prev.max((pos, mid)),
                    None => (pos, mid),
                });
            }
        }
        let mut residual_acked_ids: Vec<u64> = self
            .subject_rows(KIND_ACKED_LC, queue, Some(group), None)
            .into_iter()
            .filter_map(|(_, row)| row_u64(&row, "message_id"))
            .collect();
        residual_acked_ids.sort_unstable();
        residual_acked_ids.dedup();
        FanoutGroupDurableState {
            watermark,
            residual_acked_ids,
        }
    }

    /// Atomically apply a replicated durable Fanout group state (`watermark` +
    /// out-of-order `residual_acked_ids`) onto a mirror's `red.queue.meta`
    /// without re-executing deliveries or touching any other consumer group (`B-86`).
    pub(crate) fn apply_replicated_fanout_group_state(
        &self,
        queue: &str,
        group: &str,
        incoming: &FanoutGroupDurableState,
        allow_regression: bool,
    ) -> Result<()> {
        let store = self.store();
        let _publication = store.vault_publication_lock.lock();
        let created = store.get_collection(QUEUE_META_COLLECTION).is_none();
        let _ = store.get_or_create_collection(QUEUE_META_COLLECTION);
        if created {
            let _ = super::queue_storage_index::prepare_meta_store(store.as_ref());
        }

        let current = self.snapshot_fanout_group_durable_state(queue, group);
        let (target_watermark, target_acked): (Option<(u64, u64)>, Vec<u64>) = if allow_regression {
            let mut ids = incoming.residual_acked_ids.clone();
            ids.sort_unstable();
            ids.dedup();
            (incoming.watermark, ids)
        } else {
            let wm = match (current.watermark, incoming.watermark) {
                (Some(a), Some(b)) => Some(a.max(b)),
                (Some(a), None) => Some(a),
                (None, b) => b,
            };
            let mut ids = if incoming.watermark >= current.watermark {
                incoming.residual_acked_ids.clone()
            } else {
                let mut merged = current.residual_acked_ids.clone();
                merged.extend_from_slice(&incoming.residual_acked_ids);
                merged
            };
            ids.sort_unstable();
            ids.dedup();
            (wm, ids)
        };

        let acked_set: std::collections::HashSet<u64> = target_acked.iter().copied().collect();
        let mut old_meta_eids = Vec::new();
        for kind in [KIND_GROUP_OFFSET_LC, KIND_ACKED_LC] {
            for (eid, _) in self.subject_rows(kind, queue, Some(group), None) {
                old_meta_eids.push(eid);
            }
        }
        if allow_regression {
            for kind in [KIND_PENDING_LC, KIND_PENDING_LEGACY, KIND_ATTEMPTS_LC] {
                for (eid, _) in self.subject_rows(kind, queue, Some(group), None) {
                    old_meta_eids.push(eid);
                }
            }
        } else {
            for kind in [KIND_PENDING_LC, KIND_PENDING_LEGACY, KIND_ATTEMPTS_LC] {
                for (eid, row) in self.subject_rows(kind, queue, Some(group), None) {
                    if let Some(mid) = row_u64(&row, "message_id") {
                        let absorbed_by_wm = target_watermark
                            .is_some_and(|(_, wm_id)| wm_id != u64::MAX && mid <= wm_id);
                        if absorbed_by_wm || acked_set.contains(&mid) {
                            old_meta_eids.push(eid);
                        }
                    }
                }
            }
        }
        old_meta_eids.sort_unstable_by_key(|e| e.raw());
        old_meta_eids.dedup();

        let mut rows = crate::storage::unified::store::RowPublication::default();
        for eid in old_meta_eids {
            rows.deletes.push((QUEUE_META_COLLECTION.to_string(), eid));
        }
        if let Some((wm_pos, wm_id)) = target_watermark {
            let eid = store.next_entity_id();
            rows.inserts.push((
                QUEUE_META_COLLECTION.to_string(),
                queue_meta_entity_with_id(eid, group_offset_fields(queue, group, wm_pos, wm_id)),
                None,
            ));
        }
        for mid in &target_acked {
            let eid = store.next_entity_id();
            let fields = HashMap::from([
                ("kind".into(), Value::text(KIND_ACKED_LC)),
                ("queue".into(), Value::text(queue)),
                ("group".into(), Value::text(group)),
                ("message_id".into(), Value::UnsignedInteger(*mid)),
            ]);
            rows.inserts.push((
                QUEUE_META_COLLECTION.to_string(),
                queue_meta_entity_with_id(eid, fields),
                None,
            ));
        }
        store
            .publish_rows(rows)
            .map_err(|error| QueueStoreError::UnknownQueue(error.to_string()))?;

        self.runtime.queue_hot_index().invalidate_pending(queue);
        self.runtime
            .queue_hot_index()
            .volatile()
            .invalidate_fanout_group(queue, group);
        Ok(())
    }

    /// Batch ordinary autocommit READs before taking the publication fence.
    /// Expiry, ordered keys, exhausted attempts and explicit transactions keep
    /// their existing lifecycle path. No provisional reservation escapes RAM.
    pub(crate) fn try_group_read_batched(
        &self,
        queue: &str,
        group: &str,
        consumer: &str,
        count: usize,
    ) -> Result<Option<Vec<super::queue_lifecycle::DeliveredMessage>>> {
        if count == 0 || count > 256 || !self.hot_index_eligible(queue) {
            return Ok(None);
        }
        let store = self.store();
        let cfg = self
            .runtime
            .queue_hot_index()
            .get_or_load_config(queue, || {
                super::impl_queue::load_queue_config(store.as_ref(), queue)
            });
        if cfg.lease_durability == reddb_rql::ast::QueueLeaseDurability::Volatile {
            match cfg.mode {
                crate::storage::queue::QueueMode::Work => {
                    if let Some(delivered) =
                        self.try_group_read_volatile(queue, group, consumer, count, &cfg)?
                    {
                        return Ok(Some(delivered));
                    }
                }
                crate::storage::queue::QueueMode::Fanout => {
                    if let Some(delivered) =
                        self.try_group_read_volatile_fanout(queue, group, consumer, count, &cfg)?
                    {
                        return Ok(Some(delivered));
                    }
                }
            }
        }
        let adapter = Self::new(self.runtime.clone());
        let snapshot = super::execution_context::snapshot_bundle();
        let queue_owned = queue.to_string();
        let group_owned = group.to_string();
        let consumer_owned = consumer.to_string();
        let records = self.runtime.queue_records(false);
        let log_with_rows = QueueRecords::log_with_rows(&records);
        let published = store.prepare_and_publish_rows(move |_, previous| {
            super::execution_context::with_snapshot_bundle(&snapshot, || {
                adapter.prepare_group_read(
                    &queue_owned,
                    &group_owned,
                    &consumer_owned,
                    count,
                    previous,
                )
            })
            .map(|(mut rows, delivered)| {
                rows.records = log_with_rows;
                let meta_cdc = adapter.capture_meta_cdc(&rows);
                (rows, (delivered, meta_cdc))
            })
            .map_err(|error| {
                crate::storage::StoreError::Io(std::io::Error::other(error.to_string()))
            })
        });
        let (delivered, meta_cdc) = match published {
            Ok(result) => result,
            Err(error) => {
                // Roll back any optimistic hot-index pending insert on WAL failure.
                self.runtime.queue_hot_index().invalidate_queue(queue);
                return Err(QueueStoreError::UnknownQueue(error.to_string()));
            }
        };
        // The messages are taken, so their consumer gets them in any case.
        let _ = self.send_rows(&records, &meta_cdc);
        if let Some((mode, messages)) = delivered {
            if !messages.is_empty() {
                self.runtime.queue_telemetry().record_delivered(
                    queue,
                    group,
                    mode.as_str(),
                    messages.len() as u64,
                );
            }
            return Ok(Some(messages));
        }
        Ok(None)
    }

    fn ensure_volatile_seeded(&self, queue: &str) {
        let store = self.store();
        let volatile = self.runtime.queue_hot_index().volatile();
        if volatile.is_seeded(store.as_ref(), queue) {
            return;
        }
        let _publication = store.vault_publication_lock.lock();
        if volatile.is_seeded(store.as_ref(), queue) {
            return;
        }
        let durable_pending: std::collections::HashSet<MessageId> =
            self.pending_message_ids(queue, None).into_iter().collect();
        let ordered: Vec<(MessageId, u64)> = self
            .committed_messages(queue)
            .0
            .into_iter()
            .filter(|m| !durable_pending.contains(&m.id.raw()))
            .map(|m| (m.id.raw(), m.position))
            .collect();
        let non_empty = !ordered.is_empty();
        volatile.seed_queue(queue, ordered, non_empty, non_empty);
    }

    /// Zero-fsync, lock-striped work-stealing `QUEUE READ` for Work queues with
    /// `LEASE_DURABILITY VOLATILE`. Never acquires `vault_publication_lock` or
    /// writes `red.queue.meta`; keeps `PUSH` and `ACK` 100% durable.
    fn try_group_read_volatile(
        &self,
        queue: &str,
        group: &str,
        consumer: &str,
        count: usize,
        config: &super::impl_queue::QueueRuntimeConfig,
    ) -> Result<Option<Vec<super::queue_lifecycle::DeliveredMessage>>> {
        let store = self.store();
        let hot = self.runtime.queue_hot_index();
        let volatile = hot.volatile();
        self.ensure_volatile_seeded(queue);

        let wall_now_ns = now_unix_ns();
        // Messages that were being processed when the queue changed from
        // DURABLE to VOLATILE come back after their deadline (B-517).
        self.ensure_pending_seeded(queue);
        if hot.has_expired_deadline(queue, wall_now_ns).unwrap_or(true) {
            self.reclaim_expired(&self.new_txn(), queue, Instant::now())?;
        }
        let lock_deadline_ns =
            wall_now_ns.saturating_add(config.lock_deadline_ms.saturating_mul(1_000_000));
        let snap = super::execution_context::capture_current_snapshot();
        let mut delivered = Vec::with_capacity(count);
        let mut delivered_claims = Vec::with_capacity(count);
        // Messages that can't be delivered yet. They stay claimed until the end,
        // so that the next step gets the messages behind them.
        let mut put_back = Vec::new();
        let release = |claims: &[super::queue_striped_volatile::VolatileLeaseSnapshot]| {
            for claim in claims {
                volatile.release_unconsumed_claim(queue, claim, true);
            }
        };

        'search: while delivered.len() < count {
            let wanted = (count - delivered.len()).max(put_back.len().min(READ_PAGE_MAX));
            let claim_batch = || {
                volatile.claim_batch(
                    queue,
                    group,
                    consumer,
                    wanted,
                    wall_now_ns,
                    lock_deadline_ns,
                )
            };
            let mut batch = claim_batch();
            if delivered.is_empty()
                && put_back.is_empty()
                && batch
                    .as_ref()
                    .is_some_and(|batch| batch.claims.is_empty() && batch.truncated)
            {
                volatile.invalidate_queue(queue);
                self.ensure_volatile_seeded(queue);
                batch = claim_batch();
            }
            let Some(batch) = batch else {
                if delivered.is_empty() {
                    return Ok(None);
                }
                break;
            };

            for (idx, claim) in batch.claims.iter().enumerate() {
                if delivered.len() >= count {
                    put_back.extend_from_slice(&batch.claims[idx..]);
                    break;
                }
                let entity_id = EntityId::new(claim.message_id);
                let entity = match store.try_get(queue, entity_id, usize::MAX) {
                    Ok(Some(entity)) => entity,
                    Ok(None) => {
                        volatile.release_unconsumed_claim(queue, claim, false);
                        continue;
                    }
                    Err(error) => {
                        super::vcs_queue::record_error(error);
                        release(&batch.claims[idx..]);
                        release(&put_back);
                        return Ok(None);
                    }
                };
                if !super::execution_context::entity_visible_with_context(snap.as_ref(), &entity)
                    || self.runtime.queue_message_is_leaving(entity.xmax)
                {
                    put_back.push(claim.clone());
                    continue;
                }
                let (payload, max_attempts) = match entity.data {
                    EntityData::QueueMessage(data) if !data.acked => {
                        (data.payload, data.max_attempts)
                    }
                    _ => {
                        volatile.release_unconsumed_claim(queue, claim, false);
                        continue;
                    }
                };
                if batch.has_delayed || batch.has_ordering_keys {
                    if let Some(md) = store.get_metadata(queue, entity_id) {
                        if batch.has_delayed {
                            let available_at = match md.get("_available_at_ns") {
                                Some(crate::storage::unified::MetadataValue::Timestamp(t)) => {
                                    Some(*t)
                                }
                                Some(crate::storage::unified::MetadataValue::Int(i)) if *i >= 0 => {
                                    Some(*i as u64)
                                }
                                _ => None,
                            };
                            if available_at.is_some_and(|at| at > wall_now_ns) {
                                put_back.push(claim.clone());
                                continue;
                            }
                        }
                        if batch.has_ordering_keys && md.get("_ordering_key").is_some() {
                            release(&batch.claims[idx..]);
                            if delivered.is_empty() {
                                release(&put_back);
                                return Ok(None);
                            }
                            break 'search;
                        }
                    }
                }
                if claim.attempts > max_attempts {
                    if let Err(error) = self.retire_exhausted(
                        queue,
                        group,
                        claim.message_id,
                        &claim.delivery_id,
                        true,
                        false,
                        config.dlq.as_deref(),
                    ) {
                        release(&batch.claims);
                        release(&put_back);
                        release(&delivered_claims);
                        return Err(error);
                    }
                    continue;
                }
                delivered.push(super::queue_lifecycle::DeliveredMessage {
                    delivery_id: claim.delivery_id.clone(),
                    message_id: claim.message_id,
                    payload,
                    consumer: consumer.to_string(),
                    delivery_count: claim.attempts,
                });
                delivered_claims.push(claim.clone());
            }
            if batch.claims.len() < wanted {
                break;
            }
        }
        release(&put_back);

        if !delivered.is_empty() {
            self.runtime.queue_telemetry().record_delivered(
                queue,
                group,
                config.mode.as_str(),
                delivered.len() as u64,
            );
        }
        Ok(Some(delivered))
    }

    /// Zero-fsync, per-group lock-isolated `QUEUE READ` for Fanout queues with
    /// `LEASE_DURABILITY VOLATILE`. Starts strictly after the group's O(1)
    /// committed offset watermark without acquiring `vault_publication_lock` or
    /// writing `red.queue.meta`.
    fn try_group_read_volatile_fanout(
        &self,
        queue: &str,
        group: &str,
        consumer: &str,
        count: usize,
        config: &super::impl_queue::QueueRuntimeConfig,
    ) -> Result<Option<Vec<super::queue_lifecycle::DeliveredMessage>>> {
        let store = self.store();
        let hot = self.runtime.queue_hot_index();
        self.ensure_pending_seeded(queue);
        self.ensure_ready_seeded(queue);

        let wall_now_ns = now_unix_ns();
        // If pre-existing durable pending rows exist and have expired (e.g.
        // right after `ALTER QUEUE ... SET LEASE_DURABILITY VOLATILE`),
        // release them here: the durable path doesn't know which other
        // messages are leased in memory.
        if hot.has_legacy_pending(queue) {
            return Ok(None);
        }
        if hot.has_expired_deadline(queue, wall_now_ns).unwrap_or(true) {
            self.reclaim_expired(&self.new_txn(), queue, Instant::now())?;
            self.ensure_pending_seeded(queue);
        }

        let lock_deadline_ns =
            wall_now_ns.saturating_add(config.lock_deadline_ms.saturating_mul(1_000_000));
        let snap = super::execution_context::capture_current_snapshot();
        let mut delivered = Vec::with_capacity(count);
        let mut delivered_claims = Vec::with_capacity(count);
        // As in a WORK queue: claimed until the end.
        let mut put_back = Vec::new();
        let release = |claims: &[super::queue_striped_volatile::VolatileLeaseSnapshot]| {
            for claim in claims {
                hot.volatile()
                    .fanout_release_unconsumed(queue, group, claim);
            }
        };
        let mut fetch_limit = count.saturating_mul(2).max(count);
        let mut at_the_end_of_the_list = false;

        'search: while delivered.len() < count {
            let Some((claims, (has_delayed, has_ordering_keys, needs_refill))) =
                hot.volatile().fanout_claim_with(
                    queue,
                    group,
                    consumer,
                    wall_now_ns,
                    lock_deadline_ns,
                    |active_volatile| {
                        let (items, delayed, keyed, refill) = hot
                            .select_fanout_candidates_with_positions(
                                queue,
                                group,
                                active_volatile,
                                fetch_limit,
                            )?;
                        Some((items, (delayed, keyed, refill)))
                    },
                )
            else {
                if delivered.is_empty() {
                    release(&put_back);
                    return Ok(None);
                }
                break;
            };
            at_the_end_of_the_list = needs_refill;

            for (idx, claim) in claims.iter().enumerate() {
                if delivered.len() >= count {
                    put_back.extend_from_slice(&claims[idx..]);
                    break;
                }
                let entity_id = EntityId::new(claim.message_id);
                let entity = match store.try_get(queue, entity_id, usize::MAX) {
                    Ok(Some(entity)) => entity,
                    Ok(None) => {
                        hot.volatile()
                            .fanout_release_unconsumed(queue, group, claim);
                        hot.remove_ready_id(queue, claim.message_id);
                        continue;
                    }
                    Err(error) => {
                        super::vcs_queue::record_error(error);
                        release(&claims[idx..]);
                        release(&put_back);
                        return Ok(None);
                    }
                };
                if !super::execution_context::entity_visible_with_context(snap.as_ref(), &entity)
                    || self.runtime.queue_message_is_leaving(entity.xmax)
                {
                    put_back.push(claim.clone());
                    continue;
                }
                let (payload, max_attempts) = match entity.data {
                    EntityData::QueueMessage(data) if !data.acked => {
                        (data.payload, data.max_attempts)
                    }
                    _ => {
                        hot.volatile()
                            .fanout_release_unconsumed(queue, group, claim);
                        hot.remove_ready_id(queue, claim.message_id);
                        continue;
                    }
                };
                if has_delayed || has_ordering_keys {
                    if let Some(md) = store.get_metadata(queue, entity_id) {
                        if has_delayed {
                            let available_at = match md.get("_available_at_ns") {
                                Some(crate::storage::unified::MetadataValue::Timestamp(t)) => {
                                    Some(*t)
                                }
                                Some(crate::storage::unified::MetadataValue::Int(i)) if *i >= 0 => {
                                    Some(*i as u64)
                                }
                                _ => None,
                            };
                            if available_at.is_some_and(|at| at > wall_now_ns) {
                                put_back.push(claim.clone());
                                continue;
                            }
                        }
                        if has_ordering_keys && md.get("_ordering_key").is_some() {
                            release(&claims[idx..]);
                            if delivered.is_empty() {
                                release(&put_back);
                                return Ok(None);
                            }
                            break 'search;
                        }
                    }
                }
                if claim.attempts > max_attempts {
                    if let Err(error) = self.retire_exhausted(
                        queue,
                        group,
                        claim.message_id,
                        &claim.delivery_id,
                        true,
                        true,
                        config.dlq.as_deref(),
                    ) {
                        release(&claims);
                        release(&put_back);
                        release(&delivered_claims);
                        return Err(error);
                    }
                    continue;
                }
                delivered.push(super::queue_lifecycle::DeliveredMessage {
                    delivery_id: claim.delivery_id.clone(),
                    message_id: claim.message_id,
                    payload,
                    consumer: consumer.to_string(),
                    delivery_count: claim.attempts,
                });
                delivered_claims.push(claim.clone());
            }
            if claims.len() < fetch_limit {
                break;
            }
            fetch_limit = fetch_limit
                .saturating_mul(2)
                .min(READ_PAGE_MAX.max(fetch_limit));
        }
        release(&put_back);

        if delivered.is_empty() && at_the_end_of_the_list {
            return Ok(None);
        }
        if !delivered.is_empty() {
            self.runtime.queue_telemetry().record_delivered(
                queue,
                group,
                config.mode.as_str(),
                delivered.len() as u64,
            );
        }
        Ok(Some(delivered))
    }

    fn prepare_group_read(
        &self,
        queue: &str,
        group: &str,
        consumer: &str,
        count: usize,
        previous: &[crate::storage::unified::store::RowPublication],
    ) -> Result<(
        crate::storage::unified::store::RowPublication,
        Option<(
            crate::storage::queue::QueueMode,
            Vec<super::queue_lifecycle::DeliveredMessage>,
        )>,
    )> {
        use crate::storage::queue::QueueMode;
        use crate::storage::unified::store::RowPublication;
        let store = self.store();
        let hot = self.runtime.queue_hot_index();
        self.ensure_pending_seeded(queue);
        self.ensure_ready_seeded(queue);

        let now = Instant::now();
        let now_ns = instant_to_unix_ns(now);
        if hot.has_expired_deadline(queue, now_ns).unwrap_or(true) {
            return Ok((RowPublication::default(), None));
        }
        // If legacy `queue_pending` rows exist for this queue, keep the
        // authoritative fallback path until they are migrated/cleared.
        if hot.has_legacy_pending(queue) {
            return Ok((RowPublication::default(), None));
        }

        let config = self.lifecycle_config(queue);
        let fanout_group = matches!(config.mode, QueueMode::Fanout).then_some(group);

        let reserved = taken_in_this_write(previous, queue, fanout_group);
        let snap = super::execution_context::capture_current_snapshot();
        let wall_now_ns = now_unix_ns();
        let mut selected: Vec<(MessageId, Value, u32, Vec<EntityId>)> = Vec::with_capacity(count);
        // Messages that can't be delivered yet, delayed ones for example, must
        // not hide the others: the search goes on up to the end of the queue.
        let mut page = count.saturating_mul(2);
        let mut after = None;
        let mut refilled = false;
        'search: loop {
            let Some(selection) = hot.select_available_candidates(
                queue,
                QueueSide::Left,
                fanout_group,
                &reserved,
                after,
                page,
            ) else {
                return Ok((RowPublication::default(), None));
            };
            for &(position, message_id) in &selection.entries {
                if selected.len() >= count {
                    break 'search;
                }
                after = Some((position, message_id));
                let entity_id = EntityId::new(message_id);
                let entity = match store.try_get(queue, entity_id, usize::MAX) {
                    Ok(Some(entity)) => entity,
                    Ok(None) => {
                        hot.remove_ready_id(queue, message_id);
                        continue;
                    }
                    Err(error) => {
                        super::vcs_queue::record_error(error);
                        return Ok((RowPublication::default(), None));
                    }
                };
                if !super::execution_context::entity_visible_with_context(snap.as_ref(), &entity)
                    || self.runtime.queue_message_is_leaving(entity.xmax)
                {
                    continue;
                }
                let (payload, max_attempts) = match entity.data {
                    EntityData::QueueMessage(data) if !data.acked => {
                        (data.payload, data.max_attempts)
                    }
                    _ => {
                        hot.remove_ready_id(queue, message_id);
                        continue;
                    }
                };
                if selection.has_delayed || selection.has_ordering_keys {
                    if let Some(md) = store.get_metadata(queue, entity_id) {
                        if selection.has_delayed {
                            let available_at = match md.get("_available_at_ns") {
                                Some(crate::storage::unified::MetadataValue::Timestamp(t)) => {
                                    Some(*t)
                                }
                                Some(crate::storage::unified::MetadataValue::Int(i)) if *i >= 0 => {
                                    Some(*i as u64)
                                }
                                _ => None,
                            };
                            if available_at.is_some_and(|at| at > wall_now_ns) {
                                continue;
                            }
                        }
                        if selection.has_ordering_keys && md.get("_ordering_key").is_some() {
                            return Ok((RowPublication::default(), None));
                        }
                    }
                }
                let (attempts, existing_attempts_ids) = if config.mode == QueueMode::Work {
                    let (prior, ids) =
                        hot.attempts_info(queue, group, message_id)
                            .unwrap_or_else(|| {
                                (self.read_attempts(queue, message_id, group), Vec::new())
                            });
                    (prior.saturating_add(1), ids)
                } else {
                    (1, Vec::new())
                };
                if attempts > max_attempts {
                    return Ok((RowPublication::default(), None));
                }
                selected.push((message_id, payload, attempts, existing_attempts_ids));
            }
            if selected.len() >= count {
                break;
            }
            if selection.entries.len() == page {
                page = page.saturating_mul(2).min(READ_PAGE_MAX);
                continue;
            }
            if !selection.needs_refill {
                break;
            }
            // The list in memory has only the first messages of the queue, and
            // too few of them can be delivered: read the whole queue.
            if refilled {
                return Ok((RowPublication::default(), None));
            }
            hot.reload_ready(queue);
            self.ensure_ready_seeded(queue);
            refilled = true;
        }

        if selected.is_empty() {
            return Ok((RowPublication::default(), Some((config.mode, Vec::new()))));
        }

        let deadline = now + config.lock_duration;
        let deadline_ns = instant_to_unix_ns(deadline);
        let count_attempt = config.mode == QueueMode::Work;
        let mut rows = RowPublication::default();
        let mut hot_entries = Vec::with_capacity(selected.len());
        let mut updated_attempts = Vec::new();
        let mut messages = Vec::with_capacity(selected.len());

        for (message_id, payload, attempts, existing_attempts_ids) in selected {
            let delivery_id = new_delivery_id();
            let pending_eid = store.next_entity_id();
            let mut fields = HashMap::from([
                ("kind".into(), Value::text(KIND_PENDING_LC)),
                ("queue".into(), Value::text(queue)),
                ("group".into(), Value::text(group)),
                ("message_id".into(), Value::UnsignedInteger(message_id)),
                ("delivery_id".into(), Value::text(delivery_id.clone())),
                ("consumer".into(), Value::text(consumer)),
                (
                    "lock_deadline_ns".into(),
                    Value::UnsignedInteger(deadline_ns),
                ),
            ]);
            if count_attempt {
                fields.insert("attempts".into(), Value::UnsignedInteger(attempts as u64));
            }
            rows.inserts.push((
                QUEUE_META_COLLECTION.to_string(),
                queue_meta_entity_with_id(pending_eid, fields),
                None,
            ));

            // Only emit a separate `queue_attempts_lc` row when retrying
            // (attempts > 1) or replacing a pre-existing attempts row. On
            // first delivery, `attempts = 1` lives directly on `queue_pending_lc`.
            if count_attempt && (attempts > 1 || !existing_attempts_ids.is_empty()) {
                for id in existing_attempts_ids {
                    rows.deletes.push((QUEUE_META_COLLECTION.to_string(), id));
                }
                let attempts_eid = store.next_entity_id();
                let afields = HashMap::from([
                    ("kind".into(), Value::text(KIND_ATTEMPTS_LC)),
                    ("queue".into(), Value::text(queue)),
                    ("group".into(), Value::text(group)),
                    ("message_id".into(), Value::UnsignedInteger(message_id)),
                    ("attempts".into(), Value::UnsignedInteger(attempts as u64)),
                ]);
                rows.inserts.push((
                    QUEUE_META_COLLECTION.to_string(),
                    queue_meta_entity_with_id(attempts_eid, afields),
                    None,
                ));
                updated_attempts.push((group.to_string(), message_id, attempts, attempts_eid));
            }

            hot_entries.push(super::queue_hot_index::HotPendingEntry {
                entity_id: pending_eid,
                queue: queue.to_string(),
                group: group.to_string(),
                message_id,
                delivery_id: delivery_id.clone(),
                consumer: consumer.to_string(),
                lock_deadline_ns: deadline_ns,
                attempts: count_attempt.then_some(attempts),
            });
            messages.push(super::queue_lifecycle::DeliveredMessage {
                delivery_id,
                message_id,
                payload,
                consumer: consumer.to_string(),
                delivery_count: attempts,
            });
        }

        hot.record_pending_deliveries(queue, &hot_entries, &updated_attempts);
        Ok((rows, Some((config.mode, messages))))
    }

    /// POP from the list in memory that READ uses, so its cost doesn't depend on
    /// how many messages wait. The second value is false if the list couldn't
    /// give everything: the caller then looks for the rest in the whole queue.
    fn pop_listed(
        &self,
        queue: &str,
        side: QueueSide,
        count: usize,
    ) -> Result<(Vec<(MessageId, Value)>, bool)> {
        // Also false with row policies, so nothing has to be checked for them.
        if !self.hot_index_eligible(queue) {
            return Ok((Vec::new(), false));
        }
        #[cfg(test)]
        if POP_READS_THE_QUEUE.get() {
            return Ok((Vec::new(), false));
        }
        let store = self.store();
        let hot = self.runtime.queue_hot_index();
        let config = hot.get_or_load_config(queue, || {
            super::impl_queue::load_queue_config(store.as_ref(), queue)
        });
        if config.mode == crate::storage::queue::QueueMode::Fanout
            || config.lease_durability == reddb_rql::ast::QueueLeaseDurability::Volatile
        {
            return Ok((Vec::new(), false));
        }
        self.ensure_pending_seeded(queue);
        self.ensure_ready_seeded(queue);
        if hot.has_legacy_pending(queue) {
            return Ok((Vec::new(), false));
        }

        let snapshot = super::execution_context::capture_current_snapshot();
        let now_ns = now_unix_ns();
        let nothing_reserved = std::collections::HashSet::new();
        let mut popped: Vec<(MessageId, Value)> = Vec::new();
        let mut page = count.min(READ_PAGE_MAX);
        let mut after = None;
        let mut refilled = false;
        while popped.len() < count {
            let selection = hot
                .select_available_candidates(queue, side, None, &nothing_reserved, after, page)
                // A long list has only the first messages of the queue.
                .filter(|selection| selection.complete || side == QueueSide::Left);
            let Some(selection) = selection else {
                break;
            };
            let mut found = Vec::new();
            let mut looked_at = 0;
            for &(position, message_id) in &selection.entries {
                if popped.len() + found.len() >= count {
                    break;
                }
                looked_at += 1;
                after = Some((position, message_id));
                let id = EntityId::new(message_id);
                let message = match store.try_get(queue, id, usize::MAX) {
                    Ok(Some(message)) => message,
                    Ok(None) => {
                        hot.remove_ready_id(queue, message_id);
                        continue;
                    }
                    Err(error) => return popped_before(popped, queue_error(error)),
                };
                if !super::execution_context::entity_visible_with_context(
                    snapshot.as_ref(),
                    &message,
                ) || self.runtime.queue_message_is_leaving(message.xmax)
                    || (selection.has_delayed
                        && super::impl_queue::read_message_available_at_ns(&store, queue, id)
                            .is_some_and(|at| at > now_ns))
                {
                    continue;
                }
                match message.data {
                    EntityData::QueueMessage(data) if !data.acked => {
                        found.push((message_id, data.payload));
                    }
                    _ => {}
                }
            }
            // QUEUE MOVE keeps these locks until its messages are stored.
            let locks: Vec<_> = found
                .iter()
                .map(|&(id, _)| {
                    super::impl_queue::queue_message_lock_handle(
                        &self.runtime,
                        queue,
                        EntityId::new(id),
                    )
                })
                .collect();
            let (ids, guards): (Vec<_>, Vec<_>) = found
                .iter()
                .zip(&locks)
                .filter_map(|(&(id, _), lock)| Some((id, lock.try_lock()?)))
                .unzip();
            if !ids.is_empty() {
                match self.take_messages(queue, ids) {
                    Ok(taken) => {
                        popped.extend(found.into_iter().filter(|(id, _)| taken.contains(id)));
                    }
                    Err(error) => return popped_before(popped, error),
                }
            }
            drop(guards);
            if looked_at < selection.entries.len() {
                continue;
            }
            if selection.entries.len() == page {
                page = page.saturating_mul(2).min(READ_PAGE_MAX);
                continue;
            }
            if selection.complete {
                return Ok((popped, true));
            }
            if refilled {
                break;
            }
            hot.reload_ready(queue);
            self.ensure_ready_seeded(queue);
            refilled = true;
        }
        let enough = popped.len() >= count;
        Ok((popped, enough))
    }

    /// Deletes those of `ids` that nobody else has taken, in one write, and
    /// returns them.
    fn take_messages(
        &self,
        queue: &str,
        ids: Vec<MessageId>,
    ) -> Result<std::collections::HashSet<MessageId>> {
        #[cfg(test)]
        before_take();
        let adapter = Self::new(self.runtime.clone());
        let queue_owned = queue.to_string();
        let records = self.runtime.queue_records(false);
        let log_with_rows = QueueRecords::log_with_rows(&records);
        let published = self
            .store()
            .prepare_and_publish_rows(move |store, previous| {
                let (mut rows, taken) = adapter.prepare_take(store, &queue_owned, ids, previous)?;
                rows.records = log_with_rows;
                let meta_cdc = adapter.capture_meta_cdc(&rows);
                Ok((rows, (taken, meta_cdc)))
            });
        let (taken, meta_cdc) = match published {
            Ok(result) => result,
            Err(error) => {
                self.runtime.queue_hot_index().invalidate_queue(queue);
                return Err(queue_error(error));
            }
        };
        // The messages are taken, so their consumer gets them in any case.
        let _ = self.send_rows(&records, &meta_cdc);
        for &id in &taken {
            if records.is_none() {
                let _ = recorded(self.runtime.cdc_emit(
                    crate::replication::cdc::ChangeOperation::Delete,
                    queue,
                    id,
                    "queue_message",
                ));
            }
            super::impl_queue::forget_queue_message_lock(&self.runtime, queue, EntityId::new(id));
        }
        Ok(taken.into_iter().collect())
    }

    /// Runs while nobody else can store anything, possibly on the thread of
    /// another command: a READ can have delivered a message since it was listed.
    fn prepare_take(
        &self,
        store: &UnifiedStore,
        queue: &str,
        ids: Vec<MessageId>,
        previous: &[crate::storage::unified::store::RowPublication],
    ) -> std::result::Result<
        (
            crate::storage::unified::store::RowPublication,
            Vec<MessageId>,
        ),
        crate::storage::StoreError,
    > {
        self.ensure_pending_seeded(queue);
        let hot = self.runtime.queue_hot_index();
        let reserved = taken_in_this_write(previous, queue, None);
        let now_ns = now_unix_ns();
        let mut rows = crate::storage::unified::store::RowPublication::default();
        let mut taken = Vec::with_capacity(ids.len());
        for id in ids {
            let is_free = !reserved.contains(&id)
                && !hot.volatile().is_leased(queue, id, now_ns)
                && store
                    .try_get(queue, EntityId::new(id), usize::MAX)?
                    .is_some_and(|message| !self.runtime.queue_message_is_leaving(message.xmax));
            let Some(meta) = is_free
                .then(|| hot.rows_of_free_message(queue, id))
                .flatten()
            else {
                continue;
            };
            // The message first: a replica that takes over in between must not
            // deliver it again.
            rows.deletes.push((queue.to_string(), EntityId::new(id)));
            for row in meta {
                if !super::queue_records::taken_before(previous, QUEUE_META_COLLECTION, row)
                    && store
                        .try_get(QUEUE_META_COLLECTION, row, usize::MAX)?
                        .is_some()
                {
                    rows.deletes.push((QUEUE_META_COLLECTION.to_string(), row));
                }
            }
            taken.push(id);
        }
        hot.record_popped(queue, &taken);
        Ok((rows, taken))
    }

    /// Read only this queue's indexed configuration, including its cold base.
    /// Cached on `QueueHotIndex` for autocommit main-branch calls and
    /// invalidated immediately on CREATE/ALTER/DROP QUEUE.
    pub(crate) fn lifecycle_config(&self, queue: &str) -> LifecycleConfig {
        let store = self.store();
        let config = if self.hot_index_eligible(queue) {
            self.runtime
                .queue_hot_index()
                .get_or_load_config(queue, || {
                    super::impl_queue::load_queue_config(store.as_ref(), queue)
                })
        } else {
            super::impl_queue::load_queue_config(store.as_ref(), queue)
        };
        LifecycleConfig {
            lock_duration: Duration::from_millis(config.lock_deadline_ms),
            dlq_target: config.dlq,
            mode: config.mode,
        }
    }

    fn queue_exists(&self, queue: &str) -> bool {
        self.store().get_collection(queue).is_some()
    }

    fn meta_rows<F>(&self, predicate: F) -> Vec<(EntityId, RowData)>
    where
        F: Fn(&RowData) -> bool + Sync,
    {
        let store = self.store();
        match super::vcs_queue::metadata_rows(store.as_ref(), predicate) {
            Ok(rows) => rows,
            Err(error) => {
                super::vcs_queue::record_error(&error);
                tracing::warn!(error = %error, "queue metadata scan failed");
                Vec::new()
            }
        }
    }

    fn subject_rows(
        &self,
        kind: &str,
        queue: &str,
        group: Option<&str>,
        message_id: Option<MessageId>,
    ) -> Vec<(EntityId, RowData)> {
        match super::queue_storage_index::subject_rows(
            &self.runtime,
            kind,
            queue,
            group,
            message_id,
        ) {
            Ok(Some(rows)) => rows,
            Ok(None) => self.meta_rows(|row| {
                row_text(row, "kind").as_deref() == Some(kind)
                    && row_text(row, "queue").as_deref() == Some(queue)
                    && group
                        .map(|group| row_text(row, "group").as_deref() == Some(group))
                        .unwrap_or(true)
                    && message_id
                        .map(|id| row_u64(row, "message_id") == Some(id))
                        .unwrap_or(true)
            }),
            Err(error) => {
                super::vcs_queue::record_error(&error);
                tracing::warn!(error = %error, "queue meta index read failed; using resident fallback");
                self.meta_rows(|row| {
                    row_text(row, "kind").as_deref() == Some(kind)
                        && row_text(row, "queue").as_deref() == Some(queue)
                        && group
                            .map(|group| row_text(row, "group").as_deref() == Some(group))
                            .unwrap_or(true)
                        && message_id
                            .map(|id| row_u64(row, "message_id") == Some(id))
                            .unwrap_or(true)
                })
            }
        }
    }

    fn delivery_rows(&self, delivery_id: &str) -> Vec<(EntityId, RowData)> {
        match super::queue_storage_index::delivery_rows(&self.runtime, delivery_id) {
            Ok(Some(rows)) => rows,
            Ok(None) => {
                self.meta_rows(|row| row_text(row, "delivery_id").as_deref() == Some(delivery_id))
            }
            Err(error) => {
                super::vcs_queue::record_error(&error);
                tracing::warn!(error = %error, "queue delivery index read failed; using resident fallback");
                self.meta_rows(|row| row_text(row, "delivery_id").as_deref() == Some(delivery_id))
            }
        }
    }

    fn insert_meta_row_raw(&self, fields: HashMap<String, Value>) -> Result<EntityId> {
        super::impl_queue::insert_meta_row(self.store().as_ref(), fields)
            .map_err(|error| QueueStoreError::UnknownQueue(error.to_string()))
    }

    fn insert_meta_row(&self, fields: HashMap<String, Value>) -> Result<()> {
        if self.runtime.queue_autocommit(&self.store()) {
            return self.change_meta_rows(&[], Some(fields));
        }
        let eid = self.insert_meta_row_raw(fields)?;
        self.runtime
            .send_queue_meta(crate::replication::cdc::ChangeOperation::Insert, &[eid])
            .map_err(|error| QueueStoreError::UnknownQueue(error.to_string()))
    }

    fn find_pending_by_delivery(&self, delivery_id: &str) -> Option<(EntityId, PendingRow)> {
        self.delivery_rows(delivery_id)
            .into_iter()
            .find(|(_, row)| row_text(row, "kind").as_deref() == Some(KIND_PENDING_LC))
            .and_then(|(eid, row)| Some((eid, PendingRow::from_row(&row)?)))
            .filter(|(_, row)| self.read_message(&row.queue, row.message_id).is_some())
    }

    fn find_pending_entry_by_key(
        &self,
        queue: &str,
        message_id: MessageId,
        group: &str,
    ) -> Option<(EntityId, PendingRow)> {
        let lifecycle_hit = self
            .subject_rows(KIND_PENDING_LC, queue, Some(group), Some(message_id))
            .into_iter()
            .next()
            .and_then(|(eid, row)| Some((eid, PendingRow::from_row(&row)?)));
        if lifecycle_hit.is_some() {
            return lifecycle_hit;
        }
        // Compat path: no lifecycle row exists, but the legacy delivery
        // path may have reserved this message under a `queue_pending` row.
        // Migrate it into the lifecycle representation so the rest of the
        // adapter (ack / release / bump / read_lock_deadline, all keyed by
        // delivery_id) resolves it through the normal `*_lc` machinery.
        self.migrate_legacy_pending(queue, message_id, group)
    }

    /// One-shot migration of a single legacy `queue_pending` row into the
    /// lifecycle representation. Forges a `delivery_id`, writes the
    /// `queue_pending_lc` row (anchoring the lock deadline to the legacy
    /// `delivered_at_ns` plus the queue's configured lock window), carries
    /// the legacy `delivery_count` over to `queue_attempts_lc` so the
    /// attempt counters agree across both views, then deletes the legacy
    /// row — leaving the message pending in exactly one representation.
    /// Returns the freshly-written lifecycle entry, or `None` when no
    /// matching legacy row exists.
    fn migrate_legacy_pending(
        &self,
        queue: &str,
        message_id: MessageId,
        group: &str,
    ) -> Option<(EntityId, PendingRow)> {
        let queue_owned = queue.to_string();
        let group_owned = group.to_string();
        let (legacy_eid, delivered_at_ns, delivery_count, consumer) = self
            .subject_rows(
                KIND_PENDING_LEGACY,
                &queue_owned,
                Some(&group_owned),
                Some(message_id),
            )
            .into_iter()
            .next()
            .map(|(eid, row)| {
                let delivered = row_u64(&row, "delivered_at_ns").unwrap_or_else(now_unix_ns);
                let count = row_u64(&row, "delivery_count").unwrap_or(1) as u32;
                let consumer = row_text(&row, "consumer").unwrap_or_default();
                (eid, delivered, count, consumer)
            })?;

        let delivery_id = new_delivery_id();
        let lock_ms = self.lifecycle_config(queue).lock_duration.as_millis() as u64;
        let deadline_ns = delivered_at_ns.saturating_add(lock_ms.saturating_mul(1_000_000));

        let mut fields = HashMap::new();
        fields.insert("kind".into(), Value::text(KIND_PENDING_LC.to_string()));
        fields.insert("queue".into(), Value::text(queue.to_string()));
        fields.insert("group".into(), Value::text(group.to_string()));
        fields.insert("message_id".into(), Value::UnsignedInteger(message_id));
        fields.insert("delivery_id".into(), Value::text(delivery_id.clone()));
        fields.insert("consumer".into(), Value::text(consumer));
        fields.insert(
            "lock_deadline_ns".into(),
            Value::UnsignedInteger(deadline_ns),
        );
        self.insert_meta_row(fields).ok()?;

        // Carry the legacy delivery_count across so the attempt counter
        // is consistent between the two views for the same message.
        if delivery_count > 0 {
            let _ = self.write_attempts(queue, message_id, group, delivery_count);
        }

        // Drop the legacy row last — only after the lifecycle row is
        // durably in place, so a failure mid-migration never strands the
        // message in *neither* representation.
        let _ = super::vcs_queue::delete_metadata(self.store().as_ref(), legacy_eid);
        self.runtime.queue_hot_index().invalidate_pending(queue);

        self.find_pending_by_delivery(&delivery_id)
    }

    /// Message ids currently reserved through the legacy `queue_pending`
    /// path on `queue` (optionally scoped to `group`). Read-only — used to
    /// keep legacy-pending messages out of the lifecycle "available" view
    /// without migrating them (migration only happens on explicit resolve).
    fn legacy_pending_message_ids(&self, queue: &str, group: Option<&str>) -> Vec<MessageId> {
        let queue_owned = queue.to_string();
        let group_owned = group.map(|g| g.to_string());
        self.subject_rows(
            KIND_PENDING_LEGACY,
            &queue_owned,
            group_owned.as_deref(),
            None,
        )
        .into_iter()
        .filter_map(|(_, row)| row_u64(&row, "message_id"))
        .collect()
    }

    fn read_attempts_row_only(&self, queue: &str, message_id: MessageId, group: &str) -> u32 {
        self.subject_rows(KIND_ATTEMPTS_LC, queue, Some(group), Some(message_id))
            .into_iter()
            .next()
            .and_then(|(_, row)| row_u64(&row, "attempts").map(|v| v as u32))
            .unwrap_or(0)
    }

    pub(crate) fn read_attempts(&self, queue: &str, message_id: MessageId, group: &str) -> u32 {
        let from_attempts = self.read_attempts_row_only(queue, message_id, group);
        let from_pending = self
            .subject_rows(KIND_PENDING_LC, queue, Some(group), Some(message_id))
            .into_iter()
            .filter_map(|(_, row)| row_u64(&row, "attempts").map(|v| v as u32))
            .max()
            .unwrap_or(0);
        from_attempts.max(from_pending)
    }

    /// Attempts per message of `queue`, for every message delivered at least once.
    pub(crate) fn recorded_attempts(&self, queue: &str) -> HashMap<MessageId, u64> {
        let mut recorded = HashMap::new();
        for kind in [KIND_ATTEMPTS_LC, KIND_PENDING_LC] {
            for (_, row) in self.subject_rows(kind, queue, None, None) {
                if let (Some(message_id), Some(attempts)) =
                    (row_u64(&row, "message_id"), row_u64(&row, "attempts"))
                {
                    let highest = recorded.entry(message_id).or_insert(0);
                    *highest = attempts.max(*highest);
                }
            }
        }
        recorded
    }

    fn write_attempts(
        &self,
        queue: &str,
        message_id: MessageId,
        group: &str,
        attempts: u32,
    ) -> Result<()> {
        let old = self.attempts_rows(queue, message_id, group);
        let mut fields = HashMap::new();
        fields.insert("kind".into(), Value::text(KIND_ATTEMPTS_LC.to_string()));
        fields.insert("queue".into(), Value::text(queue.to_string()));
        fields.insert("group".into(), Value::text(group.to_string()));
        fields.insert("message_id".into(), Value::UnsignedInteger(message_id));
        fields.insert("attempts".into(), Value::UnsignedInteger(attempts as u64));
        self.change_meta_rows(&old, Some(fields))?;

        let store = self.store();
        // ROLLBACK takes back the row above, not a change of the message.
        if super::vcs_queue::runtime(store.as_ref()).is_some()
            || self.runtime.current_xid().is_some()
        {
            return Ok(());
        }
        self.show_attempts(queue, message_id, attempts);
        Ok(())
    }

    /// The count that the message itself shows. The metadata row decides.
    fn show_attempts(&self, queue: &str, message_id: MessageId, attempts: u32) {
        if let Some(manager) = self.store().get_collection(queue) {
            if let Some(mut entity) = manager.get(EntityId::new(message_id)) {
                if let EntityData::QueueMessage(message) = &mut entity.data {
                    message.attempts = attempts;
                    let _ = manager.update(entity);
                }
            }
        }
    }

    /// Autocommit has no transaction around the rows of one queue command, so
    /// each command must publish its rows together.
    fn publishes_alone(&self) -> bool {
        !UnifiedStore::deferred_store_wal_capture_active() && self.runtime.current_xid().is_none()
    }

    /// Take away the reservation of a delivery that failed and store its
    /// attempt count, both in one WAL batch. Written one after the other, a
    /// crash in between counted the same delivery again or lost all earlier
    /// ones. Call under the publication lock, only when `publishes_alone`.
    fn publish_failed_delivery(
        &self,
        pending_id: EntityId,
        queue: &str,
        group: &str,
        message_id: MessageId,
        attempts: u32,
    ) -> Result<(Option<Arc<QueueRecords>>, QueueMetaCdcChanges)> {
        let store = self.store();
        let mut rows = crate::storage::unified::store::RowPublication::default();
        rows.deletes
            .push((QUEUE_META_COLLECTION.to_string(), pending_id));
        for (id, _) in self.subject_rows(KIND_ATTEMPTS_LC, queue, Some(group), Some(message_id)) {
            rows.deletes.push((QUEUE_META_COLLECTION.to_string(), id));
        }
        let fields = HashMap::from([
            ("kind".into(), Value::text(KIND_ATTEMPTS_LC)),
            ("queue".into(), Value::text(queue)),
            ("group".into(), Value::text(group)),
            ("message_id".into(), Value::UnsignedInteger(message_id)),
            ("attempts".into(), Value::UnsignedInteger(attempts as u64)),
        ]);
        rows.inserts.push((
            QUEUE_META_COLLECTION.to_string(),
            queue_meta_entity_with_id(store.next_entity_id(), fields),
            None,
        ));
        let records = self.runtime.queue_records(false);
        rows.records = QueueRecords::log_with_rows(&records);
        let meta_cdc = self.capture_meta_cdc(&rows);
        store.publish_rows(rows).map_err(queue_error)?;
        self.show_attempts(queue, message_id, attempts);
        self.runtime.queue_hot_index().reload_pending(queue);
        Ok((records, meta_cdc))
    }

    fn attempts_rows(&self, queue: &str, message_id: MessageId, group: &str) -> Vec<EntityId> {
        self.subject_rows(KIND_ATTEMPTS_LC, queue, Some(group), Some(message_id))
            .into_iter()
            .map(|(id, _)| id)
            .collect()
    }

    fn clear_attempts(&self, queue: &str, message_id: MessageId, group: &str) {
        let old = self.attempts_rows(queue, message_id, group);
        let _ = self.change_meta_rows(&old, None);
    }

    fn pending_message_ids(&self, queue: &str, group: Option<&str>) -> Vec<MessageId> {
        let queue_owned = queue.to_string();
        let group_owned = group.map(|g| g.to_string());
        let mut ids: Vec<MessageId> = self
            .subject_rows(KIND_PENDING_LC, &queue_owned, group_owned.as_deref(), None)
            .into_iter()
            .filter_map(|(_, row)| row_u64(&row, "message_id"))
            .collect();
        // Union the legacy `queue_pending` reservations so a message
        // reserved through the legacy delivery path stays out of the
        // lifecycle "available" set — otherwise `deliver` would forge a
        // second, parallel pending row for the same message (issue #625).
        ids.extend(self.legacy_pending_message_ids(queue, group));
        ids
    }

    fn acked_message_ids(&self, queue: &str, group: &str) -> Vec<MessageId> {
        self.subject_rows(KIND_ACKED_LC, queue, Some(group), None)
            .into_iter()
            .filter_map(|(_, row)| row_u64(&row, "message_id"))
            .collect()
    }

    fn group_offset_watermark(&self, queue: &str, group: &str) -> Option<(u64, MessageId)> {
        self.subject_rows(KIND_GROUP_OFFSET_LC, queue, Some(group), None)
            .into_iter()
            .filter_map(|(_, row)| {
                Some((
                    row_u64(&row, "committed_position")?,
                    row_u64(&row, "committed_message_id")?,
                ))
            })
            .max()
    }

    fn list_queue_messages(&self, queue: &str) -> Vec<QueueMessageOrdered> {
        match super::queue_storage_index::ordered_messages(&self.runtime, queue) {
            Ok(Some(rows)) => {
                return rows
                    .into_iter()
                    .map(|(id, position, xmax)| QueueMessageOrdered { id, position, xmax })
                    .collect();
            }
            Ok(None) => {}
            Err(error) => {
                super::vcs_queue::record_error(&error);
                tracing::warn!(error = %error, "queue position index read failed; using resident fallback");
            }
        }
        let store = self.store();
        let Some(manager) = store.get_collection(queue) else {
            return Vec::new();
        };
        // Honour the calling connection's MVCC snapshot: a queue message
        // retired through `delete_message_with_state` inside a transaction
        // stamps `xmax` and is only invisible to consumers once the txn
        // commits — same contract the legacy `load_queue_message_views_with_runtime`
        // applies. Without this, a committed lifecycle ack still surfaces
        // the message on subsequent reads.
        let snap_ctx = crate::runtime::impl_core::capture_current_snapshot();
        let (mut out, _) =
            manager.scan_project_zoned_with_stats(snap_ctx.as_ref(), &[], |entity| {
                let position = match &entity.kind {
                    EntityKind::QueueMessage { position, .. } => *position,
                    _ => return None,
                };
                let data = match &entity.data {
                    EntityData::QueueMessage(d) => d,
                    _ => return None,
                };
                if data.acked {
                    return None;
                }
                Some(QueueMessageOrdered {
                    id: entity.id,
                    position,
                    xmax: entity.xmax,
                })
            });
        out.sort_by_key(|m| m.position);
        out
    }

    /// The messages that a consumer may take: the visible ones without those
    /// that another open transaction is removing. VERSIONED queues find such a
    /// conflict at COMMIT.
    fn list_free_messages(&self, queue: &str) -> Vec<QueueMessageOrdered> {
        let mut messages = self.list_queue_messages(queue);
        if super::vcs_queue::runtime(self.store().as_ref()).is_none() {
            messages.retain(|message| !self.runtime.queue_message_is_leaving(message.xmax));
        }
        messages
    }

    /// The free messages for a list that every client uses, and the lowest
    /// position that an open transaction is removing. Call under the publication
    /// fence. The snapshot of the statement can be older than a COMMIT that has
    /// already cleared the list: its messages would then be missing for good.
    fn committed_messages(&self, queue: &str) -> (Vec<QueueMessageOrdered>, Option<u64>) {
        let manager = self.runtime.snapshot_manager();
        let (snapshot, _retention) = manager.fresh_retained_snapshot();
        let _snapshot =
            super::impl_core::CurrentSnapshotGuard::install(super::impl_core::SnapshotContext {
                branch: None,
                snapshot,
                manager,
                own_xids: std::collections::HashSet::new(),
                requires_index_fallback: true,
                hidden_writers_only: false,
                serializable_reader: None,
            });
        let (leaving, free): (Vec<_>, Vec<_>) = self
            .list_queue_messages(queue)
            .into_iter()
            .partition(|message| self.runtime.queue_message_is_leaving(message.xmax));
        (free, leaving.iter().map(|message| message.position).min())
    }

    #[cfg(test)]
    fn next_position(&self, queue: &str) -> Result<u64> {
        let store = self.store();
        match super::queue_storage_index::position_boundary(store.as_ref(), queue, true) {
            Ok(Some(boundary)) => {
                return Ok(boundary.map(|position| position + 1).unwrap_or(1 << 32));
            }
            Ok(None) => {}
            Err(error) => {
                super::vcs_queue::record_error(&error);
                tracing::warn!(error = %error, "queue boundary index read failed; using resident fallback");
            }
        }
        let Some(manager) = store.get_collection(queue) else {
            return Err(QueueStoreError::UnknownQueue(queue.to_string()));
        };
        let mut max = None;
        let snapshot = super::execution_context::capture_current_snapshot();
        manager
            .try_for_each_entity(usize::MAX, |entity| {
                if super::execution_context::entity_visible_with_context(snapshot.as_ref(), entity)
                {
                    if let EntityKind::QueueMessage { position, .. } = entity.kind {
                        max = Some(max.map_or(position, |previous: u64| previous.max(position)));
                    }
                }
                true
            })
            .map_err(|error| QueueStoreError::UnknownQueue(error.to_string()))?;
        Ok(max.map(|p| p + 1).unwrap_or(1 << 32))
    }
}

/// Production [`QueueTxnContext`]: retires the underlying queue message
/// through the runtime MVCC path (`delete_message_with_state` →
/// `current_xid → set_xmax → record_pending_tombstone`), so a lifecycle
/// ack/purge that rolls back leaves the message visible again and a
/// committed one removes it — parity with the legacy delivery path. Holds
/// a clone of the runtime; the live xid / connection are resolved from
/// the caller's Statement-frame thread at retire time. No new transaction
/// is opened.
pub(crate) struct RuntimeQueueBridge {
    runtime: RedDBRuntime,
}

impl QueueTxnContext for RuntimeQueueBridge {
    fn retire_message(&self, queue: &str, message_id: MessageId) -> Result<()> {
        let store = self.runtime.db().store();
        delete_message_with_state(Some(&self.runtime), store.as_ref(), queue, message_id)
    }
}

fn delete_message_with_state(
    runtime: Option<&RedDBRuntime>,
    store: &UnifiedStore,
    queue: &str,
    message_id: MessageId,
) -> Result<()> {
    if super::vcs_queue::retire(store, queue, EntityId::new(message_id))
        .map_err(|error| QueueStoreError::UnknownQueue(error.to_string()))?
    {
        remove_message_state(store, queue, message_id);
        return Ok(());
    }
    let entity_id = EntityId::new(message_id);
    if let Some(runtime) = runtime {
        if let Some(xid) = runtime.write_xid(queue) {
            let _publication = store.vault_publication_lock.lock();
            // A checkpoint can have moved the message to disk. Looked for only in
            // memory, it was deleted at once, and ROLLBACK did not bring it back.
            let entity = store
                .try_get(queue, entity_id, usize::MAX)
                .map_err(queue_error)?;
            if let Some(mut entity) = entity {
                let previous_xmax = entity.xmax;
                if runtime.queue_message_is_leaving(previous_xmax) {
                    if runtime.own_transaction_xids().contains(&previous_xmax) {
                        return Ok(());
                    }
                    return Err(QueueStoreError::Conflict(format!(
                        "message '{message_id}' of queue '{queue}' is being removed by transaction {previous_xmax}; retry after it ends"
                    )));
                }
                entity.set_xmax(xid);
                // COMMIT writes this to the log with the other changes of the
                // transaction. Without it, a crash brings the message back.
                store
                    .persist_entities_to_pager_wal_only(queue, std::slice::from_ref(&entity))
                    .map_err(queue_error)?;
                store
                    .get_collection(queue)
                    .ok_or_else(|| QueueStoreError::UnknownQueue(queue.to_string()))?
                    .update(entity)
                    .map_err(queue_error)?;
                runtime.record_pending_tombstone(
                    current_connection_id(),
                    queue,
                    entity_id,
                    xid,
                    previous_xmax,
                    None,
                );
                super::impl_queue::forget_queue_message_lock(runtime, queue, entity_id);
                return Ok(());
            }
        }
    }

    if let Some(runtime) = runtime.filter(|runtime| runtime.queue_autocommit(store)) {
        let mut rows = crate::storage::unified::store::RowPublication::default();
        // The message first: a replica that takes over in between must not
        // deliver it again.
        rows.deletes.push((queue.to_string(), entity_id));
        for id in message_state_rows(store, queue, message_id) {
            rows.deletes.push((QUEUE_META_COLLECTION.to_string(), id));
        }
        let stored = runtime.store_queue_rows(rows).map_err(queue_error)?;
        super::impl_queue::forget_queue_message_lock(runtime, queue, entity_id);
        return recorded(stored.send());
    }

    let deleted_meta = remove_message_state(store, queue, message_id);
    store
        .delete(queue, entity_id)
        .map_err(|_| QueueStoreError::UnknownQueue(queue.to_string()))?;
    if let Some(runtime) = runtime {
        if runtime.primary_replication().is_some() && !deleted_meta.is_empty() {
            let _ = runtime.cdc_emit_batch_no_cache_invalidate(
                crate::replication::cdc::ChangeOperation::Delete,
                QUEUE_META_COLLECTION,
                &deleted_meta,
                "queue_meta",
            );
        }
        let _ = runtime.cdc_emit(
            crate::replication::cdc::ChangeOperation::Delete,
            queue,
            entity_id.raw(),
            "queue_message",
        );
        super::impl_queue::forget_queue_message_lock(runtime, queue, entity_id);
    }
    Ok(())
}

fn remove_message_state(store: &UnifiedStore, queue: &str, message_id: MessageId) -> Vec<EntityId> {
    let mut rows = message_state_rows(store, queue, message_id);
    rows.retain(|&id| super::vcs_queue::delete_metadata(store, id).is_ok());
    rows
}

/// The rows of `red.queue.meta` that belong to one message.
pub(super) fn message_state_rows(
    store: &UnifiedStore,
    queue: &str,
    message_id: MessageId,
) -> Vec<EntityId> {
    let kinds = [
        KIND_PENDING_LC,
        KIND_ACKED_LC,
        KIND_ATTEMPTS_LC,
        KIND_PENDING_LEGACY,
        "queue_retry",
    ];
    let indexed = kinds
        .iter()
        .map(|kind| {
            super::queue_storage_index::subject_rows_store(
                store,
                kind,
                queue,
                None,
                Some(message_id),
            )
        })
        .collect::<crate::RedDBResult<Vec<_>>>();
    match indexed {
        Ok(results) if results.iter().all(Option::is_some) => results
            .into_iter()
            .flatten()
            .flatten()
            .map(|(id, _)| id)
            .collect(),
        Ok(_) | Err(_) => super::impl_queue::meta_row_ids(store, |row| {
            let kind = super::impl_queue::row_text(row, "kind");
            matches!(
                kind.as_deref(),
                Some(KIND_PENDING_LC)
                    | Some(KIND_ACKED_LC)
                    | Some(KIND_ATTEMPTS_LC)
                    | Some(KIND_PENDING_LEGACY)
                    | Some("queue_retry")
            ) && super::impl_queue::row_text(row, "queue").as_deref() == Some(queue)
                && super::impl_queue::row_u64(row, "message_id") == Some(message_id)
        }),
    }
}

enum FanoutHotApply {
    Watermark {
        removed_deliveries: Vec<super::queue_hot_index::HotPendingEntry>,
        new_watermark: Option<(u64, MessageId)>,
        new_watermark_eid: Option<EntityId>,
        deferred_delete_eids: Vec<EntityId>,
        absorbed_acked_ids: Vec<MessageId>,
        residual_acked: Vec<(MessageId, EntityId)>,
    },
    Fallback {
        removed_deliveries: Vec<super::queue_hot_index::HotPendingEntry>,
        residual_acked: Vec<(MessageId, EntityId)>,
    },
}

/// The stored progress of the consumer groups of `queue`, as `(position, message)`.
/// The message itself can be gone, by TTL or `POP` for example.
pub(super) fn group_progress(
    store: &UnifiedStore,
    queue: &str,
) -> crate::RedDBResult<Vec<(u64, MessageId)>> {
    let rows = match super::queue_storage_index::subject_rows_store(
        store,
        KIND_GROUP_OFFSET_LC,
        queue,
        None,
        None,
    )? {
        Some(rows) => rows,
        None => super::vcs_queue::metadata_rows(store, |row| {
            row_text(row, "kind").as_deref() == Some(KIND_GROUP_OFFSET_LC)
                && row_text(row, "queue").as_deref() == Some(queue)
        })?,
    };
    Ok(rows
        .iter()
        .filter_map(|(_, row)| {
            Some((
                row_u64(row, "committed_position")?,
                row_u64(row, "committed_message_id")?,
            ))
        })
        .collect())
}

/// The highest position that a group has finished.
pub(super) fn finished_position(
    store: &UnifiedStore,
    queue: &str,
) -> crate::RedDBResult<Option<u64>> {
    Ok(group_progress(store, queue)?
        .into_iter()
        // SEEK TO POSITION names a place, which no message needs to have.
        .filter(|(_, message)| *message != u64::MAX)
        .map(|(position, _)| position)
        .max())
}

fn group_offset_fields(
    queue: &str,
    group: &str,
    committed_position: u64,
    committed_message_id: MessageId,
) -> HashMap<String, Value> {
    HashMap::from([
        ("kind".into(), Value::text(KIND_GROUP_OFFSET_LC)),
        ("queue".into(), Value::text(queue)),
        ("group".into(), Value::text(group)),
        (
            "committed_position".into(),
            Value::UnsignedInteger(committed_position),
        ),
        (
            "committed_message_id".into(),
            Value::UnsignedInteger(committed_message_id),
        ),
    ])
}

#[derive(Debug, Clone)]
struct PendingRow {
    queue: String,
    group: String,
    message_id: MessageId,
    delivery_id: DeliveryId,
    consumer: String,
    lock_deadline_ns: u64,
    attempts: Option<u32>,
}

fn pending_fields(pending: PendingRow, deadline: Instant) -> HashMap<String, Value> {
    let mut fields = HashMap::from([
        ("kind".into(), Value::text(KIND_PENDING_LC)),
        ("queue".into(), Value::text(pending.queue)),
        ("group".into(), Value::text(pending.group)),
        (
            "message_id".into(),
            Value::UnsignedInteger(pending.message_id),
        ),
        ("delivery_id".into(), Value::text(pending.delivery_id)),
        ("consumer".into(), Value::text(pending.consumer)),
        (
            "lock_deadline_ns".into(),
            Value::UnsignedInteger(instant_to_unix_ns(deadline)),
        ),
    ]);
    if let Some(attempts) = pending.attempts {
        fields.insert("attempts".into(), Value::UnsignedInteger(attempts as u64));
    }
    fields
}

impl PendingRow {
    fn from_row(row: &RowData) -> Option<Self> {
        Some(Self {
            queue: row_text(row, "queue")?,
            group: row_text(row, "group")?,
            message_id: row_u64(row, "message_id")?,
            delivery_id: row_text(row, "delivery_id")?,
            consumer: row_text(row, "consumer").unwrap_or_default(),
            lock_deadline_ns: row_u64(row, "lock_deadline_ns")?,
            attempts: row_u64(row, "attempts").map(|v| v as u32),
        })
    }
}

#[derive(Debug, Clone)]
struct QueueMessageOrdered {
    id: EntityId,
    position: u64,
    xmax: u64,
}

impl QueueStore for PrimaryQueueStore {
    fn admits(&self, queue: &str, message_id: MessageId) -> bool {
        self.runtime.queue_message_admitted(
            queue,
            EntityId::new(message_id),
            &[reddb_rql::ast::PolicyAction::Select],
        )
    }

    fn available_messages(&self, queue: &str, side: QueueSide) -> Vec<MessageId> {
        let pending: std::collections::HashSet<MessageId> =
            self.pending_message_ids(queue, None).into_iter().collect();
        let now_ns = now_unix_ns();
        let store = self.store();
        let mut out: Vec<MessageId> = self
            .list_free_messages(queue)
            .into_iter()
            .map(|m| m.id.raw())
            .filter(|id| !pending.contains(id))
            .filter(|id| {
                // Issue #722: skip messages with a future `available_at_ns`.
                super::impl_queue::read_message_available_at_ns(
                    store.as_ref(),
                    queue,
                    EntityId::new(*id),
                )
                .is_none_or(|at| at <= now_ns)
            })
            .collect();
        if matches!(side, QueueSide::Right) {
            out.reverse();
        }
        out
    }

    fn available_messages_for_group(
        &self,
        queue: &str,
        group: &str,
        side: QueueSide,
    ) -> Vec<MessageId> {
        let pending: std::collections::HashSet<MessageId> = self
            .pending_message_ids(queue, Some(group))
            .into_iter()
            .collect();
        let acked: std::collections::HashSet<MessageId> =
            self.acked_message_ids(queue, group).into_iter().collect();
        let watermark = self.group_offset_watermark(queue, group);
        let now_ns = now_unix_ns();
        let store = self.store();
        let mut out: Vec<MessageId> = self
            .list_free_messages(queue)
            .into_iter()
            .filter(|m| watermark.is_none_or(|wm| (m.position, m.id.raw()) > wm))
            .map(|m| m.id.raw())
            .filter(|id| !pending.contains(id) && !acked.contains(id))
            .filter(|id| {
                // Issue #722: skip delayed messages.
                super::impl_queue::read_message_available_at_ns(
                    store.as_ref(),
                    queue,
                    EntityId::new(*id),
                )
                .is_none_or(|at| at <= now_ns)
            })
            .collect();
        if matches!(side, QueueSide::Right) {
            out.reverse();
        }
        out
    }

    fn find_pending_by_key(
        &self,
        queue: &str,
        message_id: MessageId,
        group: &str,
    ) -> Option<DeliveryId> {
        self.find_pending_entry_by_key(queue, message_id, group)
            .map(|(_, row)| row.delivery_id)
    }

    fn mark_pending(
        &self,
        _txn: &QueueTxn,
        queue: &str,
        message_id: MessageId,
        group: &str,
        consumer: &str,
        deadline: Instant,
    ) -> Result<DeliveryId> {
        if !self.queue_exists(queue) {
            return Err(QueueStoreError::UnknownQueue(queue.to_string()));
        }
        let deadline_ns = instant_to_unix_ns(deadline);
        if let Some((entity_id, existing)) =
            self.find_pending_entry_by_key(queue, message_id, group)
        {
            // Refresh deadline; same delivery_id and count.
            let mut fields = HashMap::new();
            fields.insert("kind".into(), Value::text(KIND_PENDING_LC.to_string()));
            fields.insert("queue".into(), Value::text(queue.to_string()));
            fields.insert("group".into(), Value::text(group.to_string()));
            fields.insert("message_id".into(), Value::UnsignedInteger(message_id));
            fields.insert(
                "delivery_id".into(),
                Value::text(existing.delivery_id.clone()),
            );
            fields.insert("consumer".into(), Value::text(consumer.to_string()));
            fields.insert(
                "lock_deadline_ns".into(),
                Value::UnsignedInteger(deadline_ns),
            );
            if let Some(attempts) = existing.attempts {
                fields.insert("attempts".into(), Value::UnsignedInteger(attempts as u64));
            }
            self.change_meta_rows(&[entity_id], Some(fields))?;
            self.runtime.queue_hot_index().invalidate_pending(queue);
            return Ok(existing.delivery_id);
        }

        let delivery_id = new_delivery_id();
        let mut fields = HashMap::new();
        fields.insert("kind".into(), Value::text(KIND_PENDING_LC.to_string()));
        fields.insert("queue".into(), Value::text(queue.to_string()));
        fields.insert("group".into(), Value::text(group.to_string()));
        fields.insert("message_id".into(), Value::UnsignedInteger(message_id));
        fields.insert("delivery_id".into(), Value::text(delivery_id.clone()));
        fields.insert("consumer".into(), Value::text(consumer.to_string()));
        fields.insert(
            "lock_deadline_ns".into(),
            Value::UnsignedInteger(deadline_ns),
        );
        self.insert_meta_row(fields)?;
        self.runtime.queue_hot_index().invalidate_pending(queue);
        Ok(delivery_id)
    }

    fn mark_pending_for_read(
        &self,
        txn: &QueueTxn,
        queue: &str,
        message_id: MessageId,
        group: &str,
        consumer: &str,
        deadline: Instant,
        count_attempt: bool,
    ) -> Result<(DeliveryId, u32)> {
        self.mark_pending_many_for_read(
            txn,
            queue,
            &[message_id],
            group,
            consumer,
            deadline,
            count_attempt,
        )
        .map(|mut deliveries| deliveries.pop().expect("one requested delivery"))
    }

    fn mark_pending_many_for_read(
        &self,
        txn: &QueueTxn,
        queue: &str,
        message_ids: &[MessageId],
        group: &str,
        consumer: &str,
        deadline: Instant,
        count_attempt: bool,
    ) -> Result<Vec<(DeliveryId, u32)>> {
        if UnifiedStore::deferred_store_wal_capture_active() || self.runtime.current_xid().is_some()
        {
            return message_ids
                .iter()
                .map(|&message_id| {
                    let delivery =
                        self.mark_pending(txn, queue, message_id, group, consumer, deadline)?;
                    let attempts = if count_attempt {
                        self.bump_attempt(txn, &delivery)?.attempts
                    } else {
                        1
                    };
                    Ok((delivery, attempts))
                })
                .collect();
        }
        let store = self.store();
        let _publication = store.vault_publication_lock.lock();
        if !self.queue_exists(queue) {
            return Err(QueueStoreError::UnknownQueue(queue.to_string()));
        }
        let (mut rows, deliveries) = self.prepare_pending_read_rows(
            queue,
            message_ids,
            group,
            consumer,
            deadline,
            count_attempt,
        );
        let records = self.runtime.queue_records(false);
        rows.records = QueueRecords::log_with_rows(&records);
        let meta_cdc = self.capture_meta_cdc(&rows);
        store
            .publish_rows(rows)
            .map_err(|error| QueueStoreError::UnknownQueue(error.to_string()))?;
        self.runtime.queue_hot_index().invalidate_pending(queue);
        for (&message_id, (_, attempts)) in message_ids.iter().zip(&deliveries) {
            if count_attempt {
                if let Some(manager) = store.get_collection(queue) {
                    if let Some(mut entity) = manager.get(EntityId::new(message_id)) {
                        if let EntityData::QueueMessage(message) = &mut entity.data {
                            message.attempts = *attempts;
                            let _ = manager.update(entity);
                        }
                    }
                }
            }
        }
        drop(_publication);
        // The messages are taken, so their consumer gets them in any case.
        let _ = self.send_rows(&records, &meta_cdc);
        Ok(deliveries)
    }

    fn release_pending(&self, _txn: &QueueTxn, delivery_id: &str) -> Result<()> {
        if let Some((entity_id, row)) = self.find_pending_by_delivery(delivery_id) {
            if let Some(attempts) = row.attempts.filter(|&a| a > 0) {
                if self.read_attempts_row_only(&row.queue, row.message_id, &row.group) < attempts {
                    self.write_attempts(&row.queue, row.message_id, &row.group, attempts)?;
                }
            }
            if self.runtime.queue_autocommit(&self.store()) {
                self.change_meta_rows(&[entity_id], None)?;
            } else {
                super::vcs_queue::delete_metadata(self.store().as_ref(), entity_id)
                    .map_err(queue_error)?;
                let _ = self.emit_meta_delete_ids(&[entity_id]);
            }
            self.runtime
                .queue_hot_index()
                .invalidate_pending(&row.queue);
        }
        Ok(())
    }

    fn ack_pending(&self, txn: &QueueTxn, delivery_id: &str) -> Result<()> {
        if !UnifiedStore::deferred_store_wal_capture_active()
            && self.runtime.current_xid().is_none()
        {
            return self.ack_many(txn, &[delivery_id.to_string()], false);
        }
        let (entity_id, row) = self
            .find_pending_by_delivery(delivery_id)
            .ok_or_else(|| QueueStoreError::UnknownDelivery(delivery_id.to_string()))?;
        // Clear the adapter's own bookkeeping rows eagerly (pending +
        // attempts): these are lifecycle meta-state, not the durable
        // message.
        super::vcs_queue::delete_metadata(self.store().as_ref(), entity_id).map_err(queue_error)?;
        let _ = self.emit_meta_delete_ids(&[entity_id]);
        self.clear_attempts(&row.queue, row.message_id, &row.group);
        // Retire the underlying message through the runtime MVCC path
        // (current_xid → set_xmax → record_pending_tombstone) rather than
        // an immediate hard delete, so an ack inside a statement that
        // rolls back leaves the message visible again.
        self.retire_message_mvcc(txn, &row.queue, row.message_id)?;
        self.runtime.queue_hot_index().invalidate_queue(&row.queue);
        Ok(())
    }

    fn retire_for_group(&self, _txn: &QueueTxn, delivery_id: &str) -> Result<()> {
        if self.runtime.current_xid().is_some() {
            return Err(QueueStoreError::UnknownQueue(
                "FANOUT consumer-group ACK is autocommit-only: explicit BEGIN/ROLLBACK transactions are not supported for FANOUT consumer-group progress"
                    .to_string(),
            ));
        }
        if !UnifiedStore::deferred_store_wal_capture_active()
            && self.runtime.current_xid().is_none()
        {
            return self.ack_many(_txn, &[delivery_id.to_string()], true);
        }
        let (entity_id, row) = self
            .find_pending_by_delivery(delivery_id)
            .ok_or_else(|| QueueStoreError::UnknownDelivery(delivery_id.to_string()))?;
        if super::vcs_queue::delete_metadata(self.store().as_ref(), entity_id).is_ok() {
            let _ = self.emit_meta_delete_ids(&[entity_id]);
        }
        self.clear_attempts(&row.queue, row.message_id, &row.group);

        let mut fields = HashMap::new();
        fields.insert("kind".into(), Value::text(KIND_ACKED_LC.to_string()));
        fields.insert("queue".into(), Value::text(row.queue.clone()));
        fields.insert("group".into(), Value::text(row.group.clone()));
        fields.insert("message_id".into(), Value::UnsignedInteger(row.message_id));
        let res = self.insert_meta_row(fields);
        self.runtime
            .queue_hot_index()
            .invalidate_pending(&row.queue);
        res
    }

    fn bump_attempt(&self, _txn: &QueueTxn, delivery_id: &str) -> Result<BumpedAttempt> {
        let (_, row) = self
            .find_pending_by_delivery(delivery_id)
            .ok_or_else(|| QueueStoreError::UnknownDelivery(delivery_id.to_string()))?;
        let current = self.read_attempts(&row.queue, row.message_id, &row.group);
        let next = current.saturating_add(1);
        self.write_attempts(&row.queue, row.message_id, &row.group, next)?;
        self.runtime
            .queue_hot_index()
            .invalidate_pending(&row.queue);
        Ok(BumpedAttempt {
            attempts: next,
            queue: row.queue,
            message_id: row.message_id,
            group: row.group,
            consumer: row.consumer,
        })
    }

    fn release_failed(&self, txn: &QueueTxn, delivery_id: &str) -> Result<()> {
        if !self.publishes_alone() {
            self.bump_attempt(txn, delivery_id)?;
            return self.release_pending(txn, delivery_id);
        }
        let store = self.store();
        let publication = store.vault_publication_lock.lock();
        // Looked up under the lock: a second NACK of the same delivery finds
        // nothing and doesn't count it again.
        let (pending_id, row) = self
            .find_pending_by_delivery(delivery_id)
            .ok_or_else(|| QueueStoreError::UnknownDelivery(delivery_id.to_string()))?;
        let attempts = self
            .read_attempts(&row.queue, row.message_id, &row.group)
            .saturating_add(1);
        let (records, meta_cdc) = self.publish_failed_delivery(
            pending_id,
            &row.queue,
            &row.group,
            row.message_id,
            attempts,
        )?;
        drop(publication);
        self.send_rows(&records, &meta_cdc)
    }

    fn read_pending_attempt(&self, delivery_id: &str) -> Result<BumpedAttempt> {
        let (_, row) = self
            .find_pending_by_delivery(delivery_id)
            .ok_or_else(|| QueueStoreError::UnknownDelivery(delivery_id.to_string()))?;
        let attempts = row.attempts.unwrap_or(0).max(self.read_attempts_row_only(
            &row.queue,
            row.message_id,
            &row.group,
        ));
        Ok(BumpedAttempt {
            attempts,
            queue: row.queue,
            message_id: row.message_id,
            group: row.group,
            consumer: row.consumer,
        })
    }

    fn refresh_pending_deadline(
        &self,
        _txn: &QueueTxn,
        delivery_id: &str,
        deadline: Instant,
    ) -> Result<()> {
        if !UnifiedStore::deferred_store_wal_capture_active()
            && self.runtime.current_xid().is_none()
        {
            let store = self.store();
            let adapter = Self::new(self.runtime.clone());
            let delivery_id = delivery_id.to_string();
            let records = self.runtime.queue_records(false);
            let log_with_rows = QueueRecords::log_with_rows(&records);
            let res = store
                .prepare_and_publish_rows(move |_, previous| {
                    let prepared =
                        adapter.prepare_deadline_refresh(&delivery_id, deadline, previous);
                    match prepared {
                        Ok((mut rows, queue)) => {
                            rows.records = log_with_rows;
                            let meta_cdc = adapter.capture_meta_cdc(&rows);
                            Ok((rows, Ok((queue, meta_cdc))))
                        }
                        Err(error) => Ok((
                            crate::storage::unified::store::RowPublication::default(),
                            Err(error),
                        )),
                    }
                })
                .map_err(|error| QueueStoreError::UnknownQueue(error.to_string()))?;
            let (queue, meta_cdc) = res?;
            // Only this stored delivery changed. Leases that are only in memory,
            // of this and of other queues, still belong to their consumers.
            self.runtime.queue_hot_index().reload_pending(&queue);
            return self.send_rows(&records, &meta_cdc);
        }

        let store = self.store();
        let _publication = store.vault_publication_lock.lock();
        let (entity_id, pending) = self
            .find_pending_by_delivery(delivery_id)
            .ok_or_else(|| QueueStoreError::UnknownDelivery(delivery_id.to_string()))?;
        let queue_name = pending.queue.clone();
        super::vcs_queue::delete_metadata(store.as_ref(), entity_id)
            .map_err(|error| QueueStoreError::UnknownQueue(error.to_string()))?;

        let new_eid = self.insert_meta_row_raw(pending_fields(pending, deadline))?;
        self.runtime
            .queue_hot_index()
            .invalidate_pending(&queue_name);
        drop(_publication);
        self.emit_meta_delete_ids(&[entity_id])?;
        if self.sends_meta_rows() {
            self.runtime
                .cdc_emit_no_cache_invalidate(
                    crate::replication::cdc::ChangeOperation::Insert,
                    QUEUE_META_COLLECTION,
                    new_eid.raw(),
                    "queue_meta",
                )
                .map_err(|error| QueueStoreError::UnknownQueue(error.to_string()))?;
        }
        Ok(())
    }

    fn read_max_attempts(&self, queue: &str, message_id: MessageId) -> u32 {
        // Mirrors `impl_queue::queue_message_max_attempts`: the value is
        // stamped onto each `QueueMessageData` at push time from the
        // descriptor's `max_attempts`. Falling back to the crate-wide
        // default when the message is missing or the entity isn't a
        // queue message keeps the trait surface total — the caller
        // shouldn't have to handle "deleted underneath us" here.
        let store = self.store();
        let Some(entity) = store.get(queue, EntityId::new(message_id)) else {
            return DEFAULT_READ_MAX_ATTEMPTS;
        };
        match entity.data {
            EntityData::QueueMessage(data) => data.max_attempts,
            _ => DEFAULT_READ_MAX_ATTEMPTS,
        }
    }

    fn promote_dlq(
        &self,
        txn: &QueueTxn,
        delivery_id: &str,
        fanout: bool,
        target: &str,
    ) -> Result<()> {
        let pending = self.read_pending_attempt(delivery_id)?;
        if self.runtime.current_xid().is_some() || UnifiedStore::deferred_store_wal_capture_active()
        {
            // Join an existing transaction instead of starting a second WAL publication.
            if fanout && self.runtime.current_xid().is_some() {
                return Err(queue_error("FANOUT queue retirement is autocommit-only"));
            }
            let payload = self
                .read_pending_payload(delivery_id)
                .ok_or_else(|| QueueStoreError::UnknownDelivery(delivery_id.into()))?;
            let key = self.read_ordering_key(&pending.queue, pending.message_id);
            self.enqueue_dlq(txn, target, payload, key.as_deref())?;
            return if fanout {
                self.retire_for_group(txn, delivery_id)
            } else {
                self.ack_pending(txn, delivery_id)
            };
        }
        self.retire_exhausted(
            &pending.queue,
            &pending.group,
            pending.message_id,
            delivery_id,
            false,
            fanout,
            Some(target),
        )
    }

    fn enqueue_dlq(
        &self,
        _txn: &QueueTxn,
        dlq_target: &str,
        original: Value,
        ordering_key: Option<&str>,
    ) -> Result<()> {
        self.ensure_dlq(dlq_target)?;
        // The server moves the message, possibly one of another tenant whose
        // lease expired, so the caller's policies don't apply.
        let command = reddb_rql::ast::QueueCommand::Push {
            queue: dlq_target.to_owned(),
            value: original,
            side: reddb_rql::ast::QueueSide::Right,
            priority: None,
            key: ordering_key.map(str::to_owned),
            available: None,
            dedup_key: None,
        };
        // Part of a read or an answer, which holds locks: no checkpoint here.
        super::queue_policies::as_server(|| {
            self.runtime.with_active_write_collection(dlq_target, || {
                self.runtime.execute_queue_command("QUEUE PUSH", &command)
            })
        })
        .map(|_| ())
        .map_err(queue_error)
    }

    fn read_lock_deadline(&self, delivery_id: &str) -> Option<Instant> {
        let (_, row) = self.find_pending_by_delivery(delivery_id)?;
        let now_ns = now_unix_ns();
        // Persisted deadline is unix-ns; convert to a live Instant by
        // anchoring to Instant::now(). Sub-second drift across the
        // conversion is acceptable — `Instant` is intrinsically wall-
        // clock-unsafe and lock expiry semantics use this only as an
        // approximation for the deadline-eviction loop (slice 8).
        let remaining_ns = row.lock_deadline_ns.saturating_sub(now_ns);
        Some(Instant::now() + Duration::from_nanos(remaining_ns))
    }

    fn read_message(&self, queue: &str, message_id: MessageId) -> Option<Value> {
        let store = self.store();
        // Queue selection can return a disk-only message after cold boot.
        // The store lookup merges the resident overlay with the paged base.
        let entity = match store.try_get(queue, EntityId::new(message_id), usize::MAX) {
            Ok(entity) => entity?,
            Err(error) => {
                super::vcs_queue::record_error(error);
                return None;
            }
        };
        if !super::execution_context::entity_visible_with_context(
            super::execution_context::capture_current_snapshot().as_ref(),
            &entity,
        ) {
            return None;
        }
        match entity.data {
            EntityData::QueueMessage(data) if !data.acked => Some(data.payload),
            _ => None,
        }
    }

    fn read_ordering_key(&self, queue: &str, message_id: MessageId) -> Option<String> {
        let store = self.store();
        super::impl_queue::read_message_ordering_key(
            store.as_ref(),
            queue,
            EntityId::new(message_id),
        )
    }

    fn ordering_key_in_flight(&self, queue: &str, group: &str, ordering_key: &str) -> bool {
        self.pending_message_ids(queue, Some(group))
            .into_iter()
            .any(|message_id| {
                self.read_ordering_key(queue, message_id)
                    .is_some_and(|key| key == ordering_key)
            })
    }

    fn read_pending_payload(&self, delivery_id: &str) -> Option<Value> {
        let (_, row) = self.find_pending_by_delivery(delivery_id)?;
        self.read_message(&row.queue, row.message_id)
    }

    fn purge_queue(&self, txn: &QueueTxn, queue: &str) -> Result<usize> {
        // Snapshot every message id on the queue so the tombstones we
        // record match the rows we actually remove. Pending rows may
        // reference message ids that are still present in
        // `list_queue_messages` (mark_pending does not remove the
        // underlying message) so the queue's own listing is the
        // authoritative source. Anything that *only* lives in the
        // pending meta-row stream (no backing queue message) gets
        // tombstoned too — matches the in-memory contract.
        let mut ids: Vec<MessageId> = self
            .list_queue_messages(queue)
            .into_iter()
            .map(|m| m.id.raw())
            .collect();
        for pending_id in self.pending_message_ids(queue, None) {
            if !ids.contains(&pending_id) {
                ids.push(pending_id);
            }
        }
        ids.sort_unstable();
        ids.dedup();
        let queued = ids.len();
        ids.retain(|id| {
            self.runtime.queue_message_admitted(
                queue,
                EntityId::new(*id),
                super::queue_policies::TAKE_MESSAGE,
            )
        });

        // Retire each message through the runtime MVCC path (rollback-safe)
        // rather than an immediate hard delete; `retire_message_mvcc` also
        // records the per-message tombstone on `txn`, in the same shape
        // `ack_pending` uses.
        for message_id in &ids {
            self.retire_message_mvcc(txn, queue, *message_id)?;
        }
        let mut old_meta = Vec::new();
        if ids.len() < queued {
            // Messages that the caller may not remove stay, with their
            // deliveries and the progress of the groups.
            for message_id in &ids {
                old_meta.extend(message_state_rows(
                    self.store().as_ref(),
                    queue,
                    *message_id,
                ));
            }
        } else {
            // Sweep every meta-row keyed off this queue (pending, acked,
            // attempts, group offsets) — none of them are meaningful once the
            // underlying messages are gone.
            for kind in [
                KIND_PENDING_LC,
                KIND_ACKED_LC,
                KIND_ATTEMPTS_LC,
                KIND_GROUP_OFFSET_LC,
            ] {
                old_meta.extend(
                    self.subject_rows(kind, queue, None, None)
                        .into_iter()
                        .map(|(id, _)| id),
                );
            }
        }
        for rows in old_meta.chunks(1024) {
            self.change_meta_rows(rows, None)?;
        }
        self.runtime.queue_hot_index().invalidate_queue(queue);

        Ok(ids.len())
    }

    fn pending_deliveries_for_queue(&self, queue: &str) -> Vec<PendingDeliveryView> {
        // Walk every `queue_pending_lc` meta-row scoped to this queue and
        // hydrate it into the trait-level view. The persisted deadline is
        // unix-ns; convert to a live `Instant` the same way
        // `read_lock_deadline` does so the caller compares against
        // `Clock::now()` in a single domain.
        let now_i = Instant::now();
        let now_w = now_unix_ns();
        self.subject_rows(KIND_PENDING_LC, queue, None, None)
            .into_iter()
            .filter_map(|(_, row)| {
                let pending = PendingRow::from_row(&row)?;
                let deadline = if pending.lock_deadline_ns >= now_w {
                    now_i + Duration::from_nanos(pending.lock_deadline_ns - now_w)
                } else {
                    now_i - Duration::from_nanos(now_w - pending.lock_deadline_ns)
                };
                Some(PendingDeliveryView {
                    delivery_id: pending.delivery_id,
                    queue: pending.queue,
                    message_id: pending.message_id,
                    group: pending.group,
                    deadline,
                })
            })
            .collect()
    }

    fn reclaim_expired(&self, txn: &QueueTxn, queue: &str, now: Instant) -> Result<()> {
        // Persisted deadlines are wall-clock unix-ns (see
        // `instant_to_unix_ns` at `mark_pending` time). Convert the
        // monotonic `now` argument the same way so the comparison
        // happens in a single domain.
        let now_ns = instant_to_unix_ns(now);
        let alone = self.publishes_alone();
        let store = self.store();
        let rows = match super::queue_storage_index::deadline_rows(&self.runtime, queue, now_ns) {
            Ok(Some(rows)) => rows,
            Ok(None) => self.subject_rows(KIND_PENDING_LC, queue, None, None),
            Err(error) => {
                super::vcs_queue::record_error(&error);
                tracing::warn!(error = %error, "queue deadline index read failed; using resident fallback");
                self.subject_rows(KIND_PENDING_LC, queue, None, None)
            }
        };
        let mut expired = Vec::new();
        let mut released = Vec::new();
        for (id, row) in rows {
            if row_text(&row, "kind").as_deref() == Some(KIND_PENDING_LC)
                && row_u64(&row, "lock_deadline_ns").is_some_and(|deadline| deadline <= now_ns)
            {
                // Retire an exhausted lease while its handle is still durable. A
                // failed DLQ write must leave the same pending row available for retry.
                if let (Some(group), Some(message_id)) =
                    (row_text(&row, "group"), row_u64(&row, "message_id"))
                {
                    let config = self.lifecycle_config(queue);
                    let fanout = config.mode == crate::storage::queue::QueueMode::Fanout;
                    let prior = self.read_attempts_row_only(queue, message_id, &group);
                    // WORK embeds deliveries. FANOUT counts failures per group,
                    // so an expired lease consumes one additional attempt.
                    let attempts = if fanout {
                        prior.saturating_add(1)
                    } else {
                        (row_u64(&row, "attempts").unwrap_or(1) as u32).max(prior)
                    };
                    if let Some(target) = config.dlq_target.as_deref() {
                        if attempts >= self.read_max_attempts(queue, message_id) {
                            let delivery = row_text(&row, "delivery_id").ok_or_else(|| {
                                QueueStoreError::UnknownDelivery(message_id.to_string())
                            })?;
                            self.promote_dlq(txn, &delivery, fanout, target)?;
                            continue;
                        }
                    }
                    if prior < attempts {
                        if alone {
                            let publication = store.vault_publication_lock.lock();
                            // Another reader, a NACK or an EXTEND can have changed
                            // this delivery since the search.
                            let unchanged = row_text(&row, "delivery_id").is_none_or(|delivery| {
                                self.delivery_rows(&delivery)
                                    .into_iter()
                                    .any(|(current, _)| current == id)
                            });
                            if !unchanged {
                                continue;
                            }
                            let (records, meta_cdc) = self
                                .publish_failed_delivery(id, queue, &group, message_id, attempts)?;
                            drop(publication);
                            // The change is stored, so the read goes on.
                            let _ = self.send_rows(&records, &meta_cdc);
                            released.push(message_id);
                            continue;
                        }
                        self.write_attempts(queue, message_id, &group, attempts)?;
                    }
                }
                expired.push(id);
                released.extend(row_u64(&row, "message_id"));
            }
        }
        for rows in expired.chunks(1024) {
            self.change_meta_rows(rows, None)?;
        }
        if !released.is_empty() {
            let hot = self.runtime.queue_hot_index();
            hot.reload_pending(queue);
            // The in-memory list of a WORK queue left these messages out while
            // they were being processed.
            let released: Vec<(u64, MessageId)> = released
                .into_iter()
                .filter_map(|id| {
                    let message = store.try_get(queue, EntityId::new(id), usize::MAX).ok()??;
                    match message.kind {
                        EntityKind::QueueMessage { position, .. } => Some((position, id)),
                        _ => None,
                    }
                })
                .collect();
            hot.volatile().record_pushed(queue, &released, true, true);
        }
        Ok(())
    }

    fn pop_available(
        &self,
        txn: &QueueTxn,
        queue: &str,
        side: QueueSide,
        count: usize,
    ) -> Result<Vec<(MessageId, Value)>> {
        if !self.queue_exists(queue) {
            return Err(QueueStoreError::UnknownQueue(queue.to_string()));
        }
        if count == 0 {
            return Ok(Vec::new());
        }
        let (mut popped, done) = self.pop_listed(queue, side, count)?;
        if done {
            return Ok(popped);
        }
        let on_a_branch = super::impl_core::capture_current_snapshot()
            .is_some_and(|snapshot| snapshot.branch.is_some());
        for message_id in self.available_messages(queue, side) {
            if popped.len() >= count {
                break;
            }

            let entity_id = EntityId::new(message_id);
            if !self.runtime.queue_message_admitted(
                queue,
                entity_id,
                super::queue_policies::TAKE_MESSAGE,
            ) {
                continue;
            }
            let message_lock =
                super::impl_queue::queue_message_lock_handle(&self.runtime, queue, entity_id);
            let Some(_guard) = message_lock.try_lock() else {
                continue;
            };
            // A READ publishes its deliveries under this lock. In a transaction
            // the removal needs no disk write before COMMIT.
            let store = self.store();
            let _publication = self
                .runtime
                .current_xid()
                .is_some()
                .then(|| store.vault_publication_lock.lock());
            // Another consumer can have taken the message since it was listed.
            if !super::impl_queue::queue_message_is_free(
                &self.runtime,
                store.as_ref(),
                queue,
                entity_id,
            )
            .map_err(queue_error)?
            {
                continue;
            }
            if self.pending_message_ids(queue, None).contains(&message_id)
                || self.runtime.queue_hot_index().volatile().is_leased(
                    queue,
                    message_id,
                    now_unix_ns(),
                )
            {
                continue;
            }
            let Some(payload) = self.read_message(queue, message_id) else {
                continue;
            };

            if self.runtime.queue_autocommit(&store) && !on_a_branch {
                match self.take_messages(queue, vec![message_id]) {
                    Ok(taken) if taken.contains(&message_id) => {
                        popped.push((message_id, payload));
                    }
                    Ok(_) => {}
                    Err(error) => return popped_before(popped, error).map(|(popped, _)| popped),
                }
                continue;
            }
            popped.push((message_id, payload));
            self.retire_message_mvcc(txn, queue, message_id)?;
        }
        if !popped.is_empty() {
            self.runtime.queue_hot_index().invalidate_queue(queue);
        }
        Ok(popped)
    }

    fn delete_with_state(&self, txn: &QueueTxn, queue: &str, message_id: MessageId) -> Result<()> {
        if !self.queue_exists(queue) {
            return Err(QueueStoreError::UnknownQueue(queue.to_string()));
        }
        if super::vcs_queue::runtime(self.store().as_ref()).is_some() {
            return delete_message_with_state(
                Some(&self.runtime),
                self.store().as_ref(),
                queue,
                message_id,
            );
        }
        if txn.has_context() {
            return txn.record_pending_tombstone(queue, message_id);
        }
        let store = self.runtime.db().store();
        let res = delete_message_with_state(Some(&self.runtime), store.as_ref(), queue, message_id);
        self.runtime.queue_hot_index().invalidate_queue(queue);
        res
    }

    fn move_to_queue(
        &self,
        txn: &QueueTxn,
        source: &str,
        dest: &str,
        side: QueueSide,
        count: usize,
    ) -> Result<usize> {
        // Atomic-ish move: pop the source-side messages (retiring them
        // through the MVCC tombstone path), then insert each payload on
        // `dest` via the same `enqueue` machinery the inline
        // `impl_queue::execute_queue_move` uses. On insert failure the
        // already-inserted destination rows are rolled back; the source
        // pops have already retired, so on rollback they revive via
        // MVCC when the surrounding statement aborts.
        if count == 0 {
            return Ok(0);
        }
        let store = self.runtime.db().store();
        let popped = self.pop_available(txn, source, side, count)?;
        if popped.is_empty() {
            return Ok(0);
        }
        let xid = self.runtime.write_xid(dest);
        let (positions, _push) = self
            .runtime
            .reserve_queue_positions(&store, dest, reddb_rql::ast::QueueSide::Right, popped.len())
            .map_err(|error| QueueStoreError::UnknownQueue(error.to_string()))?;
        let mut inserted: Vec<EntityId> = Vec::with_capacity(popped.len());
        for ((_, payload), &position) in popped.iter().zip(&positions) {
            match super::impl_queue::insert_moved_queue_message_payload(
                &store, dest, position, payload, xid,
            ) {
                Ok(id) => inserted.push(id),
                Err(_) => {
                    for id in inserted {
                        let _ = store.delete(dest, id);
                    }
                    return Err(QueueStoreError::UnknownQueue(dest.to_string()));
                }
            }
        }
        self.runtime.queue_hot_index().invalidate_queue(source);
        self.runtime.queue_hot_index().invalidate_queue(dest);
        self.runtime
            .send_stored_messages(dest, &inserted)
            .map_err(|error| QueueStoreError::UnknownQueue(error.to_string()))?;
        Ok(popped.len())
    }

    fn reclaim_expired_dedup(&self, _txn: &QueueTxn, queue: &str, now_ns: u64) -> Result<usize> {
        let store = self.runtime.db().store();
        let expired = super::impl_queue::reclaim_expired_queue_dedup(store.as_ref(), queue, now_ns)
            .map_err(|err| QueueStoreError::UnknownQueue(err.to_string()))?;
        let _ = self.emit_meta_delete_ids(&expired);
        Ok(expired.len())
    }

    fn find_dedup(&self, queue: &str, dedup_key: &str, now_ns: u64) -> Result<Option<MessageId>> {
        let store = self.runtime.db().store();
        super::impl_queue::find_queue_dedup(store.as_ref(), queue, dedup_key, now_ns)
            .map(|id| id.map(|id| id.raw()))
            .map_err(|err| QueueStoreError::UnknownQueue(err.to_string()))
    }

    fn record_dedup(
        &self,
        _txn: &QueueTxn,
        queue: &str,
        dedup_key: &str,
        message_id: MessageId,
        expires_at_ns: u64,
    ) -> Result<()> {
        let store = self.runtime.db().store();
        let metadata_id = super::impl_queue::record_queue_dedup(
            store.as_ref(),
            queue,
            dedup_key,
            EntityId::new(message_id),
            expires_at_ns,
            None,
        )
        .map_err(|err| QueueStoreError::UnknownQueue(err.to_string()))?;
        self.runtime
            .stamp_xmin_if_in_txn(super::impl_queue::QUEUE_META_COLLECTION, metadata_id);
        if self.runtime.current_xid().is_some() || UnifiedStore::deferred_store_wal_capture_active()
        {
            self.runtime.record_pending_queue_dedup(
                current_connection_id(),
                queue,
                dedup_key,
                metadata_id,
            );
        }
        self.runtime
            .send_queue_meta(
                crate::replication::cdc::ChangeOperation::Insert,
                &[metadata_id],
            )
            .map_err(|error| QueueStoreError::UnknownQueue(error.to_string()))
    }
}

fn queue_meta_entity_with_id(id: EntityId, fields: HashMap<String, Value>) -> UnifiedEntity {
    UnifiedEntity::new(
        id,
        EntityKind::TableRow {
            table: Arc::from(QUEUE_META_COLLECTION),
            row_id: id.raw(),
        },
        EntityData::Row(RowData {
            columns: Vec::new(),
            named: Some(Box::new(fields)),
            schema: None,
        }),
    )
}

fn row_text(row: &RowData, field: &str) -> Option<String> {
    match row.get_field(field)? {
        Value::Text(value) => Some(value.to_string()),
        _ => None,
    }
}

fn row_u64(row: &RowData, field: &str) -> Option<u64> {
    match row.get_field(field)? {
        Value::UnsignedInteger(v) => Some(*v),
        Value::Integer(v) if *v >= 0 => Some(*v as u64),
        _ => None,
    }
}

fn now_unix_ns() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64
}

fn instant_to_unix_ns(deadline: Instant) -> u64 {
    let now_i = Instant::now();
    let now_w = now_unix_ns();
    if deadline >= now_i {
        now_w + (deadline - now_i).as_nanos() as u64
    } else {
        now_w.saturating_sub((now_i - deadline).as_nanos() as u64)
    }
}

fn new_delivery_id() -> DeliveryId {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = now_unix_ns();
    let mut bytes = [0u8; 16];
    bytes[..8].copy_from_slice(&n.to_le_bytes());
    bytes[8..].copy_from_slice(&nanos.to_le_bytes());
    let hash = blake3::hash(&bytes);
    base32_lower(&hash.as_bytes()[..15])
}

fn base32_lower(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 32] = b"abcdefghijklmnopqrstuvwxyz234567";
    let mut out = String::with_capacity((bytes.len() * 8).div_ceil(5));
    let mut buf: u32 = 0;
    let mut bits: u32 = 0;
    for &b in bytes {
        buf = (buf << 8) | b as u32;
        bits += 8;
        while bits >= 5 {
            bits -= 5;
            let idx = ((buf >> bits) & 0x1f) as usize;
            out.push(ALPHABET[idx] as char);
        }
    }
    if bits > 0 {
        let idx = ((buf << (5 - bits)) & 0x1f) as usize;
        out.push(ALPHABET[idx] as char);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::RedDBOptions;
    use crate::runtime::queue_lifecycle::{QueueLifecycle, RetirementOutcome};
    use crate::storage::queue::QueueMode;
    use crate::RedDBRuntime;

    fn boot() -> RedDBRuntime {
        RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime boots")
    }

    fn push(rt: &RedDBRuntime, queue: &str, payload: &str) {
        rt.execute_query(&format!("QUEUE PUSH {queue} '{payload}'"))
            .expect("push");
    }

    fn list_message_ids(store: &PrimaryQueueStore, queue: &str) -> Vec<MessageId> {
        store
            .list_queue_messages(queue)
            .into_iter()
            .map(|m| m.id.raw())
            .collect()
    }

    fn batch_ids(rt: &RedDBRuntime, queue: &str, group: &str, count: usize) -> Vec<String> {
        rt.execute_query(&format!(
            "QUEUE READ {queue} GROUP {group} CONSUMER c COUNT {count}"
        ))
        .expect("read")
        .result
        .records
        .iter()
        .map(|row| {
            let Some(Value::Text(id)) = row.get("message_id") else {
                panic!("message id")
            };
            format!("'{id}'")
        })
        .collect()
    }

    #[cfg(unix)]
    fn committed_queue_batches(path: &std::path::Path) -> usize {
        crate::storage::wal::WalReader::open(reddb_file::unified_wal_path(path))
            .expect("WAL")
            .iter()
            .collect::<std::io::Result<Vec<_>>>()
            .expect("records")
            .into_iter()
            .filter(|(_, record)| {
                matches!(record, crate::storage::wal::WalRecord::TxCommitBatch { .. })
            })
            .count()
    }

    #[cfg(unix)]
    #[test]
    fn concurrent_queue_delivery_and_ack_preserve_ownership_after_cold_boot() {
        const CONSUMERS: usize = 8;
        const PER_CONSUMER: usize = 4;
        for bounded in [false, true] {
            let directory = tempfile::tempdir().expect("directory");
            let path = directory.path().join("concurrent.rdb");
            let options = || {
                RedDBOptions::persistent(&path)
                    .with_memory_budget(64 * 1024 * 1024)
                    .with_bounded_disk_residency(bounded)
                    .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped)
                    .with_group_commit_window_ms(20)
                    .with_group_commit_max_statements(CONSUMERS)
            };
            let runtime = RedDBRuntime::with_options(options()).expect("runtime");
            runtime
                .execute_query("CREATE QUEUE competing")
                .expect("queue");
            runtime
                .execute_query("QUEUE GROUP CREATE competing workers")
                .expect("group");
            for message in 0..CONSUMERS * PER_CONSUMER {
                push(&runtime, "competing", &format!("message-{message}"));
            }
            runtime.checkpoint().expect("cold source rows");
            let before_delivery = bounded.then(|| committed_queue_batches(&path));
            let start = Arc::new(std::sync::Barrier::new(CONSUMERS));
            let deliveries = std::thread::scope(|scope| {
                let readers: Vec<_> = (0..CONSUMERS)
                    .map(|consumer| {
                        let runtime = &runtime;
                        let start = Arc::clone(&start);
                        scope.spawn(move || {
                            super::super::impl_core::set_current_connection_id(
                                80_000 + consumer as u64,
                            );
                            start.wait();
                            let result = runtime
                                .execute_query(&format!(
                                    "QUEUE READ competing GROUP workers CONSUMER c{consumer} COUNT {PER_CONSUMER}"
                                ))
                                .expect("concurrent read");
                            assert_eq!(result.result.records.len(), PER_CONSUMER);
                            result.result.records.into_iter().map(|row| {
                                let Some(Value::Text(id)) = row.get("message_id") else {
                                    panic!("message id")
                                };
                                id.to_string()
                            }).collect::<Vec<_>>()
                        })
                    })
                    .collect();
                readers
                    .into_iter()
                    .map(|reader| reader.join().expect("reader"))
                    .collect::<Vec<_>>()
            });
            let unique: std::collections::HashSet<_> = deliveries.iter().flatten().collect();
            assert_eq!(
                unique.len(),
                CONSUMERS * PER_CONSUMER,
                "exclusive ownership"
            );
            if let Some(before) = before_delivery {
                let delivery_batches = committed_queue_batches(&path) - before;
                assert!(
                    delivery_batches > 0 && delivery_batches < CONSUMERS,
                    "concurrent READs must share durable publications: {delivery_batches}"
                );
            }
            assert!(batch_ids(&runtime, "competing", "workers", 1).is_empty());

            // Race the same ACK set twice. Exactly one caller may retire it;
            // unrelated ACKs must still commit successfully.
            let start = Arc::new(std::sync::Barrier::new(CONSUMERS + 1));
            let before_ack = bounded.then(|| committed_queue_batches(&path));
            std::thread::scope(|scope| {
                let writers: Vec<_> = (0..=CONSUMERS)
                    .map(|writer| {
                        let runtime = &runtime;
                        let start = Arc::clone(&start);
                        let ids = &deliveries[writer % CONSUMERS];
                        scope.spawn(move || {
                            super::super::impl_core::set_current_connection_id(
                                81_000 + writer as u64,
                            );
                            let ids = ids
                                .iter()
                                .map(|id| format!("'{id}'"))
                                .collect::<Vec<_>>()
                                .join(",");
                            start.wait();
                            runtime
                                .execute_query(&format!(
                                    "QUEUE ACK competing BATCH GROUP workers ({ids})"
                                ))
                                .is_ok()
                        })
                    })
                    .collect();
                let successes: Vec<_> = writers
                    .into_iter()
                    .map(|writer| writer.join().expect("writer"))
                    .collect();
                assert_ne!(successes[0], successes[CONSUMERS], "one ACK wins");
                assert!(successes[1..CONSUMERS].iter().all(|success| *success));
            });
            if let Some(before) = before_ack {
                let ack_batches = committed_queue_batches(&path) - before;
                assert!(
                    ack_batches > 0 && ack_batches < CONSUMERS,
                    "concurrent ACKs must share durable publications: {ack_batches}"
                );
            }
            drop(runtime);
            // First boot replays WAL; later boots read checkpointed state.
            for _ in 0..3 {
                let runtime = RedDBRuntime::with_options(options()).expect("cold boot");
                assert!(
                    batch_ids(&runtime, "competing", "workers", CONSUMERS * PER_CONSUMER)
                        .is_empty()
                );
                assert!(runtime
                    .execute_query("QUEUE PENDING competing GROUP workers")
                    .expect("pending")
                    .result
                    .records
                    .is_empty());
                assert!(runtime
                    .execute_query("QUEUE PEEK competing 100")
                    .expect("retired payloads")
                    .result
                    .records
                    .is_empty());
                runtime.checkpoint().expect("checkpoint");
            }
        }
    }

    #[test]
    fn ack_batch_validates_all_handles_and_preserves_fanout_groups() {
        let rt = boot();
        for mode in ["WORK", "FANOUT"] {
            let q = format!("batch_{}", mode.to_lowercase());
            rt.execute_query(&format!("CREATE QUEUE {q} {mode}"))
                .expect("queue");
            for group in ["a", "b"] {
                rt.execute_query(&format!("QUEUE GROUP CREATE {q} {group}"))
                    .expect("group");
            }
            for value in ["one", "two", "three"] {
                push(&rt, &q, value);
            }
            let ids = batch_ids(&rt, &q, "a", 3);
            assert_eq!(ids.len(), 3);
            for bad in [
                format!("{}, '99999999'", ids[0]),
                format!("{}, {}", ids[0], ids[0]),
            ] {
                assert!(rt
                    .execute_query(&format!("QUEUE ACK {q} BATCH GROUP a ({bad})"))
                    .is_err());
                assert_eq!(
                    rt.execute_query(&format!("QUEUE PENDING {q} GROUP a"))
                        .expect("pending")
                        .result
                        .records
                        .len(),
                    3
                );
            }
            rt.execute_query(&format!("QUEUE ACK {q} BATCH GROUP a ({})", ids.join(",")))
                .expect("ack");
            assert!(batch_ids(&rt, &q, "a", 3).is_empty());
            assert_eq!(
                batch_ids(&rt, &q, "b", 3).len(),
                if mode == "FANOUT" { 3 } else { 0 }
            );
        }
    }

    #[test]
    fn ack_batch_rollback_restores_messages() {
        let rt = boot();
        rt.execute_query("CREATE QUEUE batch_tx").expect("queue");
        rt.execute_query("QUEUE GROUP CREATE batch_tx workers")
            .expect("group");
        for value in ["one", "two"] {
            push(&rt, "batch_tx", value);
        }
        let ids = batch_ids(&rt, "batch_tx", "workers", 2);
        rt.execute_query("BEGIN").expect("begin");
        rt.execute_query(&format!(
            "QUEUE ACK batch_tx BATCH GROUP workers ({})",
            ids.join(",")
        ))
        .expect("ack");
        rt.execute_query("ROLLBACK").expect("rollback");
        assert_eq!(
            rt.execute_query("SELECT payload FROM QUEUE batch_tx")
                .expect("messages")
                .result
                .records
                .len(),
            2
        );
        // As before the transaction: in work with their consumer.
        assert!(batch_ids(&rt, "batch_tx", "workers", 2).is_empty());
        rt.execute_query(&format!(
            "QUEUE ACK batch_tx BATCH GROUP workers ({})",
            ids.join(",")
        ))
        .expect("the same deliveries after rollback");
        assert!(rt
            .execute_query("SELECT payload FROM QUEUE batch_tx")
            .expect("messages")
            .result
            .records
            .is_empty());
    }

    #[test]
    fn queue_table_join_filters_relevance_without_consuming_messages() {
        let rt = boot();
        rt.execute_query("CREATE QUEUE email_jobs").expect("queue");
        rt.execute_query("CREATE TABLE recipients (email TEXT, opened BOOLEAN)")
            .expect("table");
        rt.execute_query("INSERT INTO recipients (email, opened) VALUES ('a@example.com', false), ('b@example.com', true)").expect("rows");
        push(&rt, "email_jobs", "a@example.com");
        push(&rt, "email_jobs", "b@example.com");
        let sql = "SELECT q.payload FROM email_jobs q JOIN recipients r ON q.payload = r.email WHERE r.opened = false";
        let relevant = rt.execute_query(sql).expect("join");
        assert_eq!(relevant.result.records.len(), 1);
        assert_eq!(
            relevant.result.records[0].get("q.payload"),
            Some(&Value::text("a@example.com"))
        );
        rt.execute_query("UPDATE recipients SET opened = true WHERE email = 'a@example.com'")
            .expect("opened");
        assert!(rt
            .execute_query(sql)
            .expect("fresh relevance")
            .result
            .records
            .is_empty());
        assert_eq!(
            rt.execute_query("QUEUE PEEK email_jobs 10")
                .expect("unconsumed")
                .result
                .records
                .len(),
            2
        );
    }

    #[cfg(unix)]
    #[test]
    fn paged_delivery_and_ack_each_publish_one_wal_batch() {
        for mode in [
            crate::api::DurabilityMode::Strict,
            crate::api::DurabilityMode::WalDurableGrouped,
        ] {
            for count in [3usize, 257] {
                let directory = tempfile::tempdir().expect("directory");
                let path = directory.path().join("data.rdb");
                let rt = RedDBRuntime::with_options(
                    crate::RedDBOptions::persistent(&path)
                        .with_memory_budget(64 * 1024 * 1024)
                        .with_bounded_disk_residency(true)
                        .with_durability_mode(mode),
                )
                .expect("runtime");
                rt.execute_query("CREATE QUEUE batches").expect("queue");
                rt.execute_query("QUEUE GROUP CREATE batches workers")
                    .expect("group");
                for _ in 0..count {
                    push(&rt, "batches", "payload");
                }
                rt.checkpoint().expect("base checkpoint");
                let batches = || {
                    crate::storage::wal::WalReader::open(reddb_file::unified_wal_path(&path))
                        .expect("WAL")
                        .iter()
                        .collect::<std::io::Result<Vec<_>>>()
                        .expect("records")
                        .into_iter()
                        .filter(|(_, record)| {
                            matches!(record, crate::storage::wal::WalRecord::TxCommitBatch { .. })
                        })
                        .count()
                };
                let before = batches();
                let result = rt
                    .execute_query(&format!(
                        "QUEUE READ batches GROUP workers CONSUMER c COUNT {count}"
                    ))
                    .expect("read");
                assert_eq!(
                    batches() - before,
                    count.div_ceil(256),
                    "bounded reservation and attempt batches"
                );
                assert_eq!(result.result.records.len(), count);
                let before = batches();
                for chunk in result.result.records.chunks(256) {
                    let ids = chunk
                        .iter()
                        .map(|row| {
                            let Some(Value::Text(id)) = row.get("message_id") else {
                                panic!("message id")
                            };
                            format!("'{id}'")
                        })
                        .collect::<Vec<_>>()
                        .join(",");
                    rt.execute_query(&format!("QUEUE ACK batches BATCH GROUP workers ({ids})"))
                        .expect("ACK batch");
                }
                assert_eq!(
                    batches() - before,
                    count.div_ceil(256),
                    "bounded message and metadata retirement batches"
                );
            }
        }
    }

    #[test]
    fn failed_delivery_and_ack_do_not_publish_partial_queue_state() {
        let rt = boot();
        rt.execute_query("CREATE QUEUE publication_queue")
            .expect("queue");
        push(&rt, "publication_queue", "payload");
        let ps = PrimaryQueueStore::new(rt.clone());
        let message = ps.list_queue_messages("publication_queue")[0].id.raw();
        let store = rt.db().store();
        let txn = ps.new_txn();
        store
            .test_fail_deferred_wal_append
            .store(true, std::sync::atomic::Ordering::Release);
        assert!(ps
            .mark_pending_for_read(
                &txn,
                "publication_queue",
                message,
                "workers",
                "c",
                Instant::now() + Duration::from_secs(60),
                true
            )
            .is_err());
        assert!(ps
            .find_pending_by_key("publication_queue", message, "workers")
            .is_none());
        assert_eq!(ps.read_attempts("publication_queue", message, "workers"), 0);
        let (delivery, attempts) = ps
            .mark_pending_for_read(
                &txn,
                "publication_queue",
                message,
                "workers",
                "c",
                Instant::now() + Duration::from_secs(60),
                true,
            )
            .expect("reserve");
        assert_eq!(attempts, 1);
        store
            .test_fail_deferred_wal_append
            .store(true, std::sync::atomic::Ordering::Release);
        assert!(ps.ack_pending(&txn, &delivery).is_err());
        assert!(ps.read_message("publication_queue", message).is_some());
        assert_eq!(
            ps.find_pending_by_key("publication_queue", message, "workers"),
            Some(delivery.clone())
        );
        assert_eq!(ps.read_attempts("publication_queue", message, "workers"), 1);
        ps.ack_pending(&txn, &delivery).expect("retry ACK");
        assert!(ps.read_message("publication_queue", message).is_none());
        assert!(ps
            .find_pending_by_key("publication_queue", message, "workers")
            .is_none());
    }

    #[test]
    fn a_queue_change_without_a_record_for_the_replicas_is_an_error() {
        let rt = RedDBRuntime::with_options(
            RedDBOptions::in_memory()
                .with_replication(crate::replication::ReplicationConfig::primary()),
        )
        .expect("primary");
        let ps = PrimaryQueueStore::new(rt.clone());
        // Records of a collection that doesn't exist are left out.
        rt.db()
            .store()
            .get_or_create_collection(QUEUE_META_COLLECTION);
        let changes = QueueMetaCdcChanges {
            deleted: vec![EntityId::new(7)],
            inserted: Vec::new(),
        };
        rt.db()
            .store()
            .test_fail_deferred_wal_append
            .store(true, std::sync::atomic::Ordering::Release);
        assert!(matches!(
            ps.emit_meta_cdc(&changes),
            Err(QueueStoreError::NotRecorded)
        ));
        ps.emit_meta_cdc(&changes).expect("the record is stored");
    }

    #[test]
    fn a_full_dead_letter_queue_does_not_keep_the_other_messages_from_the_reader() {
        let rt = boot();
        for sql in [
            "CREATE QUEUE dead MAX_SIZE 1",
            "CREATE QUEUE jobs WORK MAX_ATTEMPTS 1",
        ] {
            rt.execute_query(sql).expect(sql);
        }
        push(&rt, "dead", "already there");
        push(&rt, "jobs", "used up");
        push(&rt, "jobs", "new");
        let jobs = QueueLifecycle::new(
            PrimaryQueueStore::new(rt.clone()),
            LifecycleConfig {
                dlq_target: Some("dead".into()),
                ..LifecycleConfig::default()
            },
        );
        let ps = PrimaryQueueStore::new(rt.clone());
        let txn = ps.new_txn();
        let first = jobs
            .group_read(&txn, "jobs", "workers", "c", 1)
            .expect("the only attempt of the first message");
        ps.release_pending(&txn, &first[0].delivery_id)
            .expect("back in the queue");
        let second = jobs
            .group_read(&txn, "jobs", "workers", "c", 2)
            .expect("the dead letter queue is full, the second message is not affected");
        assert_eq!(second.len(), 1);
        assert_eq!(second[0].payload, Value::text("new"));
        ps.release_pending(
            &txn,
            &ps.find_pending_by_key("jobs", first[0].message_id, "workers")
                .expect("still in the queue"),
        )
        .expect("back in the queue");
        assert!(
            jobs.group_read(&txn, "jobs", "workers", "c", 2).is_err(),
            "with nothing to hand over, the reader learns why"
        );
    }

    #[test]
    fn failed_multi_message_publication_restores_every_delivery_and_ack() {
        let rt = boot();
        rt.execute_query("CREATE QUEUE batch_failure")
            .expect("queue");
        for value in ["one", "two", "three"] {
            push(&rt, "batch_failure", value);
        }
        let ps = PrimaryQueueStore::new(rt.clone());
        let messages = list_message_ids(&ps, "batch_failure");
        let store = rt.db().store();
        let txn = ps.new_txn();
        store
            .test_fail_deferred_wal_append
            .store(true, std::sync::atomic::Ordering::Release);
        assert!(ps
            .mark_pending_many_for_read(
                &txn,
                "batch_failure",
                &messages,
                "workers",
                "c",
                Instant::now() + Duration::from_secs(60),
                true
            )
            .is_err());
        for &message in &messages {
            assert!(ps
                .find_pending_by_key("batch_failure", message, "workers")
                .is_none());
            assert_eq!(ps.read_attempts("batch_failure", message, "workers"), 0);
        }
        let deliveries = ps
            .mark_pending_many_for_read(
                &txn,
                "batch_failure",
                &messages,
                "workers",
                "c",
                Instant::now() + Duration::from_secs(60),
                true,
            )
            .expect("reserve")
            .into_iter()
            .map(|(delivery, attempts)| {
                assert_eq!(attempts, 1);
                delivery
            })
            .collect::<Vec<_>>();
        store
            .test_fail_deferred_wal_append
            .store(true, std::sync::atomic::Ordering::Release);
        assert!(ps.ack_many(&txn, &deliveries, false).is_err());
        for (&message, delivery) in messages.iter().zip(&deliveries) {
            assert!(ps.read_message("batch_failure", message).is_some());
            assert_eq!(
                ps.find_pending_by_key("batch_failure", message, "workers"),
                Some(delivery.clone())
            );
            assert_eq!(ps.read_attempts("batch_failure", message, "workers"), 1);
        }
        ps.ack_many(&txn, &deliveries, false).expect("retry ack");
        assert!(list_message_ids(&ps, "batch_failure").is_empty());
    }

    #[test]
    fn queue_selection_and_next_position_do_not_copy_payloads() {
        use crate::storage::no_malloc_hot_paths::measure_allocations;
        let observe = |payload_bytes| {
            let runtime = boot();
            let store = runtime.db().store();
            let manager = store.get_or_create_collection("projection");
            for id in (1..=128).rev() {
                manager
                    .insert(UnifiedEntity::new(
                        EntityId::new(id),
                        EntityKind::QueueMessage {
                            queue: "projection".into(),
                            position: id * 10,
                        },
                        EntityData::QueueMessage(Box::new(QueueMessageData {
                            payload: Value::Blob(vec![7; payload_bytes]),
                            priority: None,
                            enqueued_at_ns: 0,
                            attempts: 0,
                            max_attempts: 0,
                            acked: id == 64,
                        })),
                    ))
                    .expect("queue message");
            }
            let adapter = PrimaryQueueStore::new(runtime);
            let ((left, right, next), allocations) = measure_allocations(|| {
                (
                    adapter.available_messages("projection", QueueSide::Left),
                    adapter.available_messages("projection", QueueSide::Right),
                    adapter.next_position("projection").expect("position"),
                )
            });
            let expected: Vec<_> = (1..=128).filter(|id| *id != 64).collect();
            assert_eq!(left, expected);
            assert_eq!(right, expected.into_iter().rev().collect::<Vec<_>>());
            assert_eq!(next, 1281);
            allocations
        };
        let empty = observe(0);
        let large = observe(32 * 1024);
        assert!(
            large.allocated_bytes <= empty.allocated_bytes + 64 * 1024,
            "queue selection copied payloads: {empty:?} -> {large:?}"
        );
        eprintln!(
            "queue selection allocated bytes, empty/32 KiB payload: {} / {}",
            empty.allocated_bytes, large.allocated_bytes
        );
    }

    #[test]
    fn lifecycle_config_reads_from_descriptor() {
        let rt = boot();
        rt.execute_query(
            "CREATE QUEUE qcfg MAX_ATTEMPTS 7 LOCK_DEADLINE_MS 4000 WITH DLQ qcfg_dlq",
        )
        .expect("create");
        // Push a message so the descriptor's `MAX_ATTEMPTS 7` lands on
        // a `QueueMessageData` row — that's where `read_max_attempts`
        // now sources the per-message budget.
        push(&rt, "qcfg", "p");

        let ps = PrimaryQueueStore::new(rt);
        let cfg = ps.lifecycle_config("qcfg");
        assert_eq!(cfg.lock_duration, Duration::from_millis(4000));
        assert_eq!(cfg.dlq_target.as_deref(), Some("qcfg_dlq"));

        let msgs = ps.list_queue_messages("qcfg");
        assert_eq!(msgs.len(), 1);
        assert_eq!(
            ps.read_max_attempts("qcfg", msgs[0].id.raw()),
            7,
            "per-message max_attempts must match the descriptor's value",
        );
    }

    #[test]
    fn queue_delivery_and_ack_do_not_scan_catalog_payloads() {
        let rt = boot();
        rt.execute_query("CREATE TABLE unrelated (id INT)")
            .expect("table");
        for id in 0..64 {
            rt.execute_query(&format!("INSERT INTO unrelated (id) VALUES ({id})"))
                .expect("unrelated data");
        }
        rt.execute_query("CREATE QUEUE hot_queue").expect("queue");
        rt.execute_query("QUEUE GROUP CREATE hot_queue workers")
            .expect("group");
        for batch in [false, true] {
            push(&rt, "hot_queue", "payload");
            crate::catalog::take_observed_entities_for_test();
            let ids = batch_ids(&rt, "hot_queue", "workers", 1);
            let sql = if batch {
                format!("QUEUE ACK hot_queue BATCH GROUP workers ({})", ids[0])
            } else {
                format!("QUEUE ACK hot_queue GROUP workers {}", ids[0])
            };
            rt.execute_query(&sql).expect("ACK");
            assert_eq!(
                crate::catalog::take_observed_entities_for_test(),
                0,
                "delivery/ACK must not inspect unrelated collection payloads"
            );
        }
    }

    #[test]
    fn queue_lifecycle_policy_tracks_alter_and_cold_boot() {
        let directory = tempfile::tempdir().expect("fixture");
        let options = RedDBOptions::persistent(directory.path().join("data.rdb"))
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true);
        for boot_index in 0..3 {
            let rt = crate::storage::RedDB::with_disk_residency_for_qualification(|| {
                RedDBRuntime::with_options(options.clone())
            })
            .expect("runtime");
            if boot_index == 0 {
                rt.execute_query(
                    "CREATE QUEUE policies FANOUT LOCK_DEADLINE_MS 4000 WITH DLQ failures",
                )
                .expect("queue");
            }
            let ps = PrimaryQueueStore::new(rt.clone());
            let config = ps.lifecycle_config("policies");
            assert_eq!(
                config.mode,
                if boot_index < 2 {
                    QueueMode::Fanout
                } else {
                    QueueMode::Work
                }
            );
            assert_eq!(
                config.lock_duration,
                Duration::from_millis(if boot_index < 2 { 4000 } else { 9000 })
            );
            assert_eq!(
                config.dlq_target.as_deref(),
                Some(if boot_index < 2 {
                    "failures"
                } else {
                    "other_failures"
                })
            );
            if boot_index == 1 {
                rt.execute_query("ALTER QUEUE policies SET MODE WORK")
                    .expect("mode");
                rt.execute_query("ALTER QUEUE policies SET LOCK_DEADLINE_MS 9000")
                    .expect("deadline");
                rt.execute_query("ALTER QUEUE policies SET DLQ other_failures")
                    .expect("DLQ");
                let updated = ps.lifecycle_config("policies");
                assert_eq!(updated.mode, QueueMode::Work);
                assert_eq!(updated.lock_duration, Duration::from_millis(9000));
                assert_eq!(updated.dlq_target.as_deref(), Some("other_failures"));
            }
            rt.checkpoint().expect("checkpoint policy");
        }
    }

    #[test]
    fn lifecycle_config_falls_back_to_defaults_for_unknown_queue() {
        use reddb_rql::ast::DEFAULT_QUEUE_LOCK_DEADLINE_MS;
        let rt = boot();
        let ps = PrimaryQueueStore::new(rt);
        let cfg = ps.lifecycle_config("missing");
        assert_eq!(
            cfg.lock_duration,
            Duration::from_millis(DEFAULT_QUEUE_LOCK_DEADLINE_MS)
        );
        assert!(cfg.dlq_target.is_none());
        // No queue → `read_max_attempts` falls back to the crate default
        // rather than erroring; keeps the trait surface total.
        assert_eq!(
            ps.read_max_attempts("missing", 0),
            DEFAULT_READ_MAX_ATTEMPTS,
        );
    }

    #[test]
    fn deliver_then_ack_round_trip_against_real_engine() {
        let rt = boot();
        rt.execute_query("CREATE QUEUE qround").expect("create");
        push(&rt, "qround", "alpha");
        push(&rt, "qround", "beta");

        let ps = PrimaryQueueStore::new(rt);
        let lc = QueueLifecycle::new(ps, LifecycleConfig::default());

        let first = lc
            .deliver(&QueueTxn::new(), "qround", "workers", 1)
            .expect("deliver");
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].payload, Value::text("alpha"));
        assert!(!first[0].delivery_id.is_empty());

        // Pending row blocks redelivery of the same message.
        let second = lc
            .deliver(&QueueTxn::new(), "qround", "workers", 1)
            .expect("deliver-2");
        assert_eq!(second.len(), 1);
        assert_ne!(second[0].delivery_id, first[0].delivery_id);
        assert_eq!(second[0].payload, Value::text("beta"));

        lc.ack(&QueueTxn::new(), &first[0].delivery_id)
            .expect("ack");

        // After ack the underlying message is gone — only `beta` remains and it's pending.
        let remaining = list_message_ids(&lc.store_ref(), "qround");
        assert_eq!(remaining.len(), 1);

        lc.ack(&QueueTxn::new(), &second[0].delivery_id)
            .expect("ack-2");
        assert!(list_message_ids(&lc.store_ref(), "qround").is_empty());
    }

    #[test]
    fn nack_requeues_below_max_then_promotes_to_dlq_against_real_engine() {
        let rt = boot();
        rt.execute_query("CREATE QUEUE qdlq MAX_ATTEMPTS 2 WITH DLQ qdlq_dlq")
            .expect("create");
        push(&rt, "qdlq", "payload");

        let ps = PrimaryQueueStore::new(rt);
        let cfg = ps.lifecycle_config("qdlq");
        let lc = QueueLifecycle::new(ps, cfg);

        // First nack → Requeued.
        let a = lc
            .deliver(&QueueTxn::new(), "qdlq", "workers", 1)
            .expect("deliver-a");
        assert_eq!(a[0].payload, Value::text("payload"));
        lc.nack(&QueueTxn::new(), &a[0].delivery_id)
            .expect("nack-a");

        // Second nack → MovedToDlq.
        let b = lc
            .deliver(&QueueTxn::new(), "qdlq", "workers", 1)
            .expect("deliver-b");
        assert_eq!(b[0].payload, Value::text("payload"), "redelivered original");
        lc.nack(&QueueTxn::new(), &b[0].delivery_id)
            .expect("nack-b");

        assert_eq!(
            lc.recorded_outcomes(),
            vec![
                RetirementOutcome::Requeued,
                RetirementOutcome::MovedToDlq("qdlq_dlq".to_string()),
            ]
        );

        // Source queue is now empty.
        assert!(lc
            .deliver(&QueueTxn::new(), "qdlq", "workers", 1)
            .unwrap()
            .is_empty());

        // DLQ has the original payload.
        let dlq_msgs = lc.store_ref().list_queue_messages("qdlq_dlq");
        assert_eq!(dlq_msgs.len(), 1);
        assert_eq!(
            lc.store_ref()
                .read_message("qdlq_dlq", dlq_msgs[0].id.raw()),
            Some(Value::text("payload"))
        );
    }

    #[test]
    fn mark_pending_persists_delivery_id_and_lock_deadline() {
        let rt = boot();
        rt.execute_query("CREATE QUEUE qpersist").expect("create");
        push(&rt, "qpersist", "p1");

        let ps = PrimaryQueueStore::new(rt);
        let msgs = ps.list_queue_messages("qpersist");
        assert_eq!(msgs.len(), 1);
        let mid = msgs[0].id.raw();

        let deadline = Instant::now() + Duration::from_millis(1500);
        let t = QueueTxn::new();
        let id = ps
            .mark_pending(&t, "qpersist", mid, "g", "c", deadline)
            .expect("mark");
        assert!(!id.is_empty());
        // Persisted delivery_id is base32-lower.
        assert!(id.chars().all(|c| matches!(c, 'a'..='z' | '2'..='7')));

        // read_lock_deadline returns a live Instant within the expected window.
        let observed = ps.read_lock_deadline(&id).expect("deadline");
        let now = Instant::now();
        assert!(observed >= now, "deadline must be in the future");
        assert!(
            observed - now <= Duration::from_millis(2500),
            "deadline should be within original window"
        );

        // Idempotent on same key.
        let id2 = ps
            .mark_pending(
                &t,
                "qpersist",
                mid,
                "g",
                "c",
                deadline + Duration::from_millis(500),
            )
            .expect("mark-2");
        assert_eq!(id, id2);
    }

    #[test]
    fn mark_pending_on_unknown_queue_errors() {
        let rt = boot();
        let ps = PrimaryQueueStore::new(rt);
        let t = QueueTxn::new();
        let err = ps
            .mark_pending(
                &t,
                "nope",
                1,
                "g",
                "c",
                Instant::now() + Duration::from_secs(1),
            )
            .unwrap_err();
        assert!(matches!(err, QueueStoreError::UnknownQueue(_)));
    }

    #[test]
    fn cold_reopen_uses_persisted_queue_indices_without_changing_ack_retry() {
        let directory = tempfile::tempdir().expect("queue index fixture");
        let path = directory.path().join("queues.rdb");
        let options = RedDBOptions::persistent(path.clone())
            .with_memory_budget(64 * 1024 * 1024)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("profile");
        let runtime = RedDBRuntime::with_options(options.clone()).expect("seed runtime");
        runtime
            .execute_query("CREATE QUEUE indexed_queue MAX_ATTEMPTS 7")
            .expect("queue");
        push(&runtime, "indexed_queue", "first");
        push(&runtime, "indexed_queue", "second");
        let seed = PrimaryQueueStore::new(runtime.clone());
        let message_id = seed.list_queue_messages("indexed_queue")[0].id.raw();
        let transaction = QueueTxn::new();
        let delivery_id = seed
            .mark_pending(
                &transaction,
                "indexed_queue",
                message_id,
                "workers",
                "worker-1",
                Instant::now() + Duration::from_secs(30),
            )
            .expect("pending");
        assert_eq!(
            seed.bump_attempt(&transaction, &delivery_id)
                .expect("attempt")
                .attempts,
            1
        );
        // Publish the one-time result-cache metadata before repeated cold
        // boots start comparing queue index roots. The queue contract is that
        // unchanged queue data reuses its roots; a store-format activation is
        // an unrelated structural checkpoint.
        assert!(runtime.result_cache_snapshot().0.is_some());
        runtime.flush().expect("queue checkpoint");
        drop(seed);
        drop(runtime);

        let reopened = crate::storage::RedDB::with_disk_residency_for_qualification(|| {
            RedDBRuntime::with_options(options.clone())
        })
        .expect("cold runtime");
        assert!(
            crate::runtime::queue_storage_index::ordered_messages(&reopened, "indexed_queue")
                .expect("position index")
                .is_some()
        );
        assert!(
            crate::runtime::queue_storage_index::delivery_rows(&reopened, &delivery_id)
                .expect("delivery index")
                .is_some()
        );
        let store = PrimaryQueueStore::new(reopened);
        assert_eq!(
            store.read_message("indexed_queue", message_id),
            Some(Value::text("first"))
        );
        assert_eq!(store.read_max_attempts("indexed_queue", message_id), 7);
        let restored = store
            .read_pending_attempt(&delivery_id)
            .expect("pending after reopen");
        assert_eq!(restored.message_id, message_id);
        assert_eq!(restored.attempts, 1);
        store
            .ack_pending(&QueueTxn::new(), &delivery_id)
            .expect("ack after reopen");
        assert_eq!(
            store
                .available_messages("indexed_queue", QueueSide::Left)
                .len(),
            1
        );
        store.runtime.flush().expect("ack checkpoint");
        assert!(
            store
                .runtime
                .db()
                .store()
                .pager()
                .expect("paged queue store")
                .header()
                .expect("queue file header")
                .version
                >= reddb_file::file_format::PAGE_RESULT_CACHE_DISK_FILE_VERSION,
            "disk-resident checkpoint must promote the cache-aware file format"
        );
        drop(store);

        let mut warmed_pages = 0;
        let mut warmed_bytes = 0;
        let mut published_roots = None;
        for boot in 0..5 {
            let runtime = crate::storage::RedDB::with_disk_residency_for_qualification(|| {
                RedDBRuntime::with_options(options.clone())
            })
            .expect("repeat cold runtime");
            assert!(crate::runtime::queue_storage_index::ordered_messages(
                &runtime,
                "indexed_queue"
            )
            .expect("published queue position index")
            .is_some());
            runtime.flush().expect("repeat cold checkpoint");
            let roots = crate::runtime::queue_storage_index::published_roots(
                runtime.db().store().as_ref(),
                "indexed_queue",
            )
            .expect("all queue index roots published");
            match &published_roots {
                Some(expected) => assert_eq!(
                    &roots, expected,
                    "unchanged queue cold boot replaced a published index root at boot {boot}"
                ),
                None => published_roots = Some(roots),
            }
            let pages = runtime
                .db()
                .store()
                .pager()
                .expect("paged queue store")
                .page_count()
                .expect("queue page count");
            let bytes = std::fs::metadata(&path).expect("queue database file").len();
            if boot == 1 {
                warmed_pages = pages;
                warmed_bytes = bytes;
            } else if boot > 1 {
                assert!(
                    pages <= warmed_pages + 32,
                    "unchanged queue cold boot grew from {warmed_pages} to {pages} pages at boot {boot}"
                );
                assert!(
                    bytes <= warmed_bytes + 32 * crate::storage::engine::PAGE_SIZE as u64,
                    "unchanged queue cold boot grew from {warmed_bytes} to {bytes} bytes at boot {boot}"
                );
            }
            drop(runtime);
        }
    }

    #[test]
    fn ack_unknown_delivery_errors() {
        let rt = boot();
        let ps = PrimaryQueueStore::new(rt);
        let t = QueueTxn::new();
        let err = ps.ack_pending(&t, "nope").unwrap_err();
        assert!(matches!(err, QueueStoreError::UnknownDelivery(_)));
    }

    // Issue #625 — legacy `queue_pending` divergence. A message reserved
    // through the pre-lifecycle delivery path (`QUEUE READ`, which persists
    // a `queue_pending` meta-row) must be resolvable and ack-able through
    // the lifecycle adapter. `_work_default` is the WORK-mode default
    // consumer group the legacy read path auto-creates when GROUP is
    // omitted (see `impl_queue::WORK_DEFAULT_GROUP`).
    const WORK_DEFAULT_GROUP: &str = "_work_default";

    #[test]
    fn legacy_pending_is_resolvable_and_ackable_via_lifecycle() {
        let rt = boot();
        rt.execute_query("CREATE QUEUE qlegacy").expect("create");
        push(&rt, "qlegacy", "legacy-payload");

        // Reserve via the LEGACY delivery path — persists a `queue_pending`
        // row, never a `queue_pending_lc` row.
        rt.execute_query("QUEUE READ qlegacy CONSUMER c1 COUNT 1")
            .expect("legacy read reserves the message");

        let ps = PrimaryQueueStore::new(rt);
        let msgs = ps.list_queue_messages("qlegacy");
        assert_eq!(msgs.len(), 1);
        let mid = msgs[0].id.raw();

        // The lifecycle adapter must SEE the legacy pending state.
        let delivery_id = ps
            .find_pending_by_key("qlegacy", mid, WORK_DEFAULT_GROUP)
            .expect("legacy-reserved message must resolve through the lifecycle adapter");
        assert!(!delivery_id.is_empty());

        // Idempotent: a second resolve returns the same handle (the first
        // call migrated the row into the lifecycle representation).
        assert_eq!(
            ps.find_pending_by_key("qlegacy", mid, WORK_DEFAULT_GROUP)
                .as_deref(),
            Some(delivery_id.as_str()),
        );

        // ...and the handle is ack-able through the lifecycle adapter.
        let t = QueueTxn::new();
        ps.ack_pending(&t, &delivery_id)
            .expect("ack legacy-reserved message via lifecycle adapter");
        assert!(
            ps.list_queue_messages("qlegacy").is_empty(),
            "message must be gone after lifecycle ack",
        );
    }

    #[test]
    fn legacy_pending_excluded_from_available_and_counters_agree() {
        let rt = boot();
        rt.execute_query("CREATE QUEUE qcount").expect("create");
        push(&rt, "qcount", "p");

        // Legacy read reserves the message and stamps delivery_count = 1.
        rt.execute_query("QUEUE READ qcount CONSUMER c1 COUNT 1")
            .expect("legacy read");

        let ps = PrimaryQueueStore::new(rt);
        let mid = ps.list_queue_messages("qcount")[0].id.raw();

        // No double-counting: a legacy-pending message must not look
        // available to the lifecycle adapter, or `deliver` would reserve a
        // *second*, parallel `queue_pending_lc` row for the same message.
        assert!(
            ps.available_messages("qcount", QueueSide::Left).is_empty(),
            "legacy-pending message must not appear available to the lifecycle adapter",
        );

        // Resolving migrates the row; the lifecycle attempts counter must
        // agree with the legacy delivery_count (1) for the same message.
        let _ = ps
            .find_pending_by_key("qcount", mid, WORK_DEFAULT_GROUP)
            .expect("resolve");
        assert_eq!(
            ps.read_attempts("qcount", mid, WORK_DEFAULT_GROUP),
            1,
            "lifecycle attempts must match the legacy delivery_count",
        );

        // Exactly one representation after the slice: the message is
        // pending once (the legacy row was migrated away, not duplicated).
        let pending = ps.pending_message_ids("qcount", None);
        assert_eq!(
            pending.iter().filter(|&&m| m == mid).count(),
            1,
            "message must be pending in exactly one representation",
        );
    }

    // Issue #624 — QueueTxn wired to runtime MVCC (rollback-safe ack).
    //
    // A lifecycle ack runs the underlying message retirement through
    // `current_xid → set_xmax → record_pending_tombstone` instead of an
    // immediate hard delete. Inside a transaction that rolls back, the
    // message must be visible again; on commit it must be gone — parity
    // with the pre-lifecycle delete-with-state behavior.
    //
    // Observable through the legacy `QUEUE READ` path, which applies MVCC
    // snapshot visibility (so a committed tombstone hides the message and
    // a rolled-back one revives it). `new_txn()` binds the live runtime
    // connection so `ack_pending` drives the real MVCC retire.

    #[test]
    fn lifecycle_ack_rolled_back_revives_message() {
        let rt = boot();
        rt.execute_query("CREATE QUEUE qrollback").expect("create");
        push(&rt, "qrollback", "m");

        let ps = PrimaryQueueStore::new(rt.clone());
        let mid = ps.list_queue_messages("qrollback")[0].id.raw();

        // Reserve a lifecycle delivery, then ack it *inside* a transaction
        // and roll back. The MVCC retire must be undone.
        let txn = ps.new_txn();
        let did = ps
            .mark_pending(
                &txn,
                "qrollback",
                mid,
                "g",
                "c",
                Instant::now() + Duration::from_secs(30),
            )
            .expect("reserve");

        rt.execute_query("BEGIN").expect("begin");
        ps.ack_pending(&txn, &did).expect("ack inside txn");
        rt.execute_query("ROLLBACK").expect("rollback");

        let read = rt
            .execute_query("QUEUE READ qrollback CONSUMER c COUNT 5")
            .expect("read after rollback");
        assert_eq!(
            read.result.len(),
            1,
            "rolled-back lifecycle ack must leave the message visible again",
        );
    }

    #[test]
    fn lifecycle_ack_committed_removes_message_matches_legacy() {
        let rt = boot();
        rt.execute_query("CREATE QUEUE qcommit").expect("create");
        push(&rt, "qcommit", "m");

        let ps = PrimaryQueueStore::new(rt.clone());
        let mid = ps.list_queue_messages("qcommit")[0].id.raw();

        let txn = ps.new_txn();
        let did = ps
            .mark_pending(
                &txn,
                "qcommit",
                mid,
                "g",
                "c",
                Instant::now() + Duration::from_secs(30),
            )
            .expect("reserve");

        rt.execute_query("BEGIN").expect("begin");
        ps.ack_pending(&txn, &did).expect("ack inside txn");
        rt.execute_query("COMMIT").expect("commit");

        let read = rt
            .execute_query("QUEUE READ qcommit CONSUMER c COUNT 5")
            .expect("read after commit");
        assert!(
            read.result.is_empty(),
            "committed lifecycle ack must remove the message \
             (parity with delete_message_with_state)",
        );
        // The retire is also observable on the bound txn — exactly one
        // tombstone for the acked message.
        assert_eq!(
            txn.recorded_tombstones(),
            vec![crate::storage::queue::lifecycle::TombstoneRecord {
                queue: "qcommit".to_string(),
                message_id: mid,
            }],
        );
    }

    #[test]
    fn fanout_ack_retires_only_caller_group_against_real_engine() {
        let rt = boot();
        rt.execute_query("CREATE QUEUE qfan FANOUT")
            .expect("create");
        push(&rt, "qfan", "shared");

        let ps = PrimaryQueueStore::new(rt);
        let cfg = ps.lifecycle_config("qfan");
        assert_eq!(cfg.mode, QueueMode::Fanout);
        let lc = QueueLifecycle::new(ps, cfg);

        let a = lc
            .deliver(&QueueTxn::new(), "qfan", "subs.a", 1)
            .expect("deliver-a");
        let b = lc
            .deliver(&QueueTxn::new(), "qfan", "subs.b", 1)
            .expect("deliver-b");
        assert_eq!(a[0].payload, Value::text("shared"));
        assert_eq!(b[0].payload, Value::text("shared"));
        assert_ne!(a[0].delivery_id, b[0].delivery_id);

        lc.ack(&QueueTxn::new(), &a[0].delivery_id).expect("ack-a");
        // A no longer sees the message; B's pending row remains valid.
        assert!(lc
            .deliver(&QueueTxn::new(), "qfan", "subs.a", 1)
            .unwrap()
            .is_empty());
        lc.ack(&QueueTxn::new(), &b[0].delivery_id).expect("ack-b");
    }

    #[test]
    fn push_batch_delivers_fifo_skips_first_attempts_row_and_acks_cleanly() {
        let rt = boot();
        rt.execute_query("CREATE QUEUE qbatch").expect("create");
        rt.execute_query("QUEUE GROUP CREATE qbatch workers")
            .expect("group");
        let vals = (0..32)
            .map(|i| format!("'msg-{i:02}'"))
            .collect::<Vec<_>>()
            .join(", ");
        let pushed = rt
            .execute_query(&format!("QUEUE PUSH qbatch BATCH ({vals})"))
            .expect("push batch");
        assert_eq!(pushed.affected_rows, 32);
        assert_eq!(pushed.result.records.len(), 32);

        let read = rt
            .execute_query("QUEUE READ qbatch GROUP workers CONSUMER c0 COUNT 32")
            .expect("read batch");
        assert_eq!(read.result.records.len(), 32);
        for (i, rec) in read.result.records.iter().enumerate() {
            assert_eq!(
                rec.get("payload"),
                Some(&Value::text(format!("msg-{i:02}")))
            );
            assert_eq!(rec.get("delivery_count"), Some(&Value::UnsignedInteger(1)));
        }

        // Verify zero `queue_attempts_lc` meta rows were written on first delivery.
        let ps = PrimaryQueueStore::new(rt.clone());
        assert!(
            ps.subject_rows(KIND_ATTEMPTS_LC, "qbatch", None, None)
                .is_empty(),
            "first delivery should embed attempts on queue_pending_lc without extra queue_attempts_lc rows"
        );
        assert_eq!(
            ps.subject_rows(KIND_PENDING_LC, "qbatch", None, None).len(),
            32
        );

        let ids = read
            .result
            .records
            .iter()
            .map(|r| match r.get("message_id") {
                Some(Value::Text(s)) => format!("'{s}'"),
                other => panic!("unexpected message_id: {other:?}"),
            })
            .collect::<Vec<_>>()
            .join(", ");
        rt.execute_query(&format!("QUEUE ACK qbatch BATCH GROUP workers ({ids})"))
            .expect("ack batch");

        let len = rt.execute_query("QUEUE LEN qbatch").expect("len");
        assert_eq!(
            len.result.records[0].get("len"),
            Some(&Value::UnsignedInteger(0))
        );
        assert!(ps
            .subject_rows(KIND_PENDING_LC, "qbatch", None, None)
            .is_empty());
    }

    #[test]
    fn merged_attempts_persist_across_reopen_and_nack_reaches_dlq() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("queue_attempts_reopen.rdb");
        let options = RedDBOptions::persistent(path.clone());
        let rt = RedDBRuntime::with_options(options.clone()).expect("open");
        rt.execute_query("CREATE QUEUE qretry MAX_ATTEMPTS 2 WITH DLQ qretry_dlq")
            .expect("create");
        rt.execute_query("QUEUE GROUP CREATE qretry workers")
            .expect("group");
        rt.execute_query("QUEUE PUSH qretry 'job-1'").expect("push");

        let first = rt
            .execute_query("QUEUE READ qretry GROUP workers CONSUMER c0 COUNT 1")
            .expect("first read");
        assert_eq!(first.result.records.len(), 1);
        assert_eq!(
            first.result.records[0].get("delivery_count"),
            Some(&Value::UnsignedInteger(1))
        );
        let did1 = match first.result.records[0].get("delivery_id") {
            Some(Value::Text(s)) => s.to_string(),
            other => panic!("expected delivery_id, got {other:?}"),
        };
        let mid = match first.result.records[0].get("message_id") {
            Some(Value::Text(s)) => s.trim_start_matches('e').parse::<u64>().unwrap(),
            other => panic!("expected message_id, got {other:?}"),
        };
        rt.flush().expect("flush");
        drop(rt);

        // Cold reopen must preserve attempts=1 directly from queue_pending_lc.
        let rt2 = RedDBRuntime::with_options(options).expect("reopen");
        let ps2 = PrimaryQueueStore::new(rt2.clone());
        assert_eq!(ps2.read_attempts("qretry", mid, "workers"), 1);
        assert_eq!(
            ps2.read_pending_attempt(&did1).expect("pending").attempts,
            1
        );

        // The first NACK gives the message back, the second READ is delivery 2.
        rt2.execute_query(&format!("QUEUE NACK qretry WITH delivery_id = '{did1}'"))
            .expect("nack 1");
        let second = rt2
            .execute_query("QUEUE READ qretry GROUP workers CONSUMER c0 COUNT 1")
            .expect("second read");
        assert_eq!(second.result.records.len(), 1);
        assert_eq!(
            second.result.records[0].get("delivery_count"),
            Some(&Value::UnsignedInteger(2))
        );
        let did2 = match second.result.records[0].get("delivery_id") {
            Some(Value::Text(s)) => s.to_string(),
            other => panic!("expected delivery_id, got {other:?}"),
        };

        // Both deliveries are used up, so the second NACK moves it to the DLQ.
        rt2.execute_query(&format!("QUEUE NACK qretry WITH delivery_id = '{did2}'"))
            .expect("nack 2");
        let dlq = rt2
            .execute_query("QUEUE POP qretry_dlq COUNT 5")
            .expect("pop dlq");
        assert_eq!(dlq.result.records.len(), 1);
        assert_eq!(
            dlq.result.records[0].get("payload"),
            Some(&Value::text("job-1"))
        );
    }

    #[test]
    fn merged_attempts_preserved_across_lease_expiry_reclaim() {
        let rt = boot();
        rt.execute_query("CREATE QUEUE qexpire MAX_ATTEMPTS 5 LOCK_DEADLINE_MS 50")
            .expect("create");
        rt.execute_query("QUEUE GROUP CREATE qexpire workers")
            .expect("group");
        rt.execute_query("QUEUE PUSH qexpire 'exp-job'")
            .expect("push");

        let r1 = rt
            .execute_query("QUEUE READ qexpire GROUP workers CONSUMER c0 COUNT 1")
            .expect("read 1");
        assert_eq!(
            r1.result.records[0].get("delivery_count"),
            Some(&Value::UnsignedInteger(1))
        );

        std::thread::sleep(Duration::from_millis(80));

        let r2 = rt
            .execute_query("QUEUE READ qexpire GROUP workers CONSUMER c1 COUNT 1")
            .expect("read 2 after expiry");
        assert_eq!(r2.result.records.len(), 1);
        assert_eq!(
            r2.result.records[0].get("delivery_count"),
            Some(&Value::UnsignedInteger(2)),
            "reclaimed expired first delivery must advance delivery_count to 2"
        );
    }

    #[test]
    fn push_batch_respects_transaction_rollback_and_commit() {
        let rt = boot();
        rt.execute_query("CREATE QUEUE qtxn").expect("create");
        rt.execute_query("QUEUE GROUP CREATE qtxn workers")
            .expect("group");

        rt.execute_query("BEGIN").expect("begin 1");
        rt.execute_query("QUEUE PUSH qtxn BATCH ('rb1', 'rb2', 'rb3')")
            .expect("push batch in txn");
        rt.execute_query("ROLLBACK").expect("rollback");

        let empty = rt
            .execute_query("QUEUE READ qtxn GROUP workers CONSUMER c0 COUNT 10")
            .expect("read after rollback");
        assert!(empty.result.records.is_empty());

        rt.execute_query("BEGIN").expect("begin 2");
        rt.execute_query("QUEUE PUSH qtxn BATCH ('ok1', 'ok2')")
            .expect("push batch 2");
        rt.execute_query("COMMIT").expect("commit");

        let got = rt
            .execute_query("QUEUE READ qtxn GROUP workers CONSUMER c0 COUNT 10")
            .expect("read after commit");
        let payloads: Vec<_> = got
            .result
            .records
            .iter()
            .filter_map(|r| r.get("payload").cloned())
            .collect();
        assert_eq!(payloads, vec![Value::text("ok1"), Value::text("ok2")]);
    }

    #[test]
    fn concurrent_push_batch_read_and_ack_batch_preserves_exact_integrity() {
        use std::collections::HashSet;
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::Mutex;

        let rt = boot();
        rt.execute_query("CREATE QUEUE qconc").expect("create");
        rt.execute_query("QUEUE GROUP CREATE qconc workers")
            .expect("group");

        let n_prod = 4usize;
        let batches_per_prod = 15usize;
        let batch_size = 16usize;
        let total = n_prod * batches_per_prod * batch_size;

        let prod_done = Arc::new(AtomicBool::new(false));
        let seen = Arc::new(Mutex::new(HashSet::<String>::with_capacity(total)));
        let dups = Arc::new(Mutex::new(Vec::<String>::new()));

        let mut p_handles = Vec::new();
        for p in 0..n_prod {
            let rt_p = rt.clone();
            p_handles.push(std::thread::spawn(move || {
                for b in 0..batches_per_prod {
                    let vals = (0..batch_size)
                        .map(|i| format!("'p{p}-b{b}-i{i}'"))
                        .collect::<Vec<_>>()
                        .join(", ");
                    rt_p.execute_query(&format!("QUEUE PUSH qconc BATCH ({vals})"))
                        .expect("concurrent push batch");
                }
            }));
        }

        let mut c_handles = Vec::new();
        for c in 0..4usize {
            let rt_c = rt.clone();
            let done_c = Arc::clone(&prod_done);
            let seen_c = Arc::clone(&seen);
            let dups_c = Arc::clone(&dups);
            c_handles.push(std::thread::spawn(move || {
                let mut empty_after_done = 0u32;
                loop {
                    let read = rt_c
                        .execute_query(&format!(
                            "QUEUE READ qconc GROUP workers CONSUMER c{c} COUNT 16"
                        ))
                        .expect("concurrent read");
                    if read.result.records.is_empty() {
                        if done_c.load(Ordering::Acquire) {
                            empty_after_done += 1;
                            if empty_after_done >= 5 {
                                break;
                            }
                        }
                        std::thread::yield_now();
                        continue;
                    }
                    empty_after_done = 0;
                    let ids = read
                        .result
                        .records
                        .iter()
                        .map(|r| match r.get("message_id") {
                            Some(Value::Text(s)) => format!("'{s}'"),
                            other => panic!("unexpected id: {other:?}"),
                        })
                        .collect::<Vec<_>>()
                        .join(", ");
                    rt_c.execute_query(&format!("QUEUE ACK qconc BATCH GROUP workers ({ids})"))
                        .expect("concurrent ack batch");
                    let mut guard = seen_c.lock().unwrap();
                    for r in &read.result.records {
                        if let Some(Value::Text(p)) = r.get("payload") {
                            if !guard.insert(p.to_string()) {
                                dups_c.lock().unwrap().push(p.to_string());
                            }
                        }
                    }
                }
            }));
        }

        for h in p_handles {
            h.join().expect("producer joined");
        }
        prod_done.store(true, Ordering::Release);
        for h in c_handles {
            h.join().expect("consumer joined");
        }

        assert!(
            dups.lock().unwrap().is_empty(),
            "duplicate deliveries detected: {:?}",
            dups.lock().unwrap()
        );
        assert_eq!(seen.lock().unwrap().len(), total);
        let len = rt.execute_query("QUEUE LEN qconc").expect("len");
        assert_eq!(
            len.result.records[0].get("len"),
            Some(&Value::UnsignedInteger(0))
        );
    }

    #[test]
    fn b170c_dlq_reads_use_target_policy_after_nack_or_expiry() {
        for volatile in [false, true] {
            for (expire, reopen) in [(false, false), (false, true), (true, false), (true, true)] {
                let dir = tempfile::tempdir().unwrap();
                let options = RedDBOptions::persistent(dir.path().join("promote.rdb"));
                let rt = RedDBRuntime::with_options(options.clone()).unwrap();
                let durability = if volatile { "VOLATILE" } else { "DURABLE" };
                rt.execute_query("CREATE QUEUE dead MAX_ATTEMPTS 7")
                    .unwrap();
                rt.execute_query("QUEUE GROUP CREATE dead readers").unwrap();
                rt.execute_query(&format!(
                    "CREATE QUEUE jobs LEASE_DURABILITY {durability} MAX_ATTEMPTS 1 LOCK_DEADLINE_MS 600000 WITH DLQ dead"
                )).unwrap();
                rt.execute_query("QUEUE GROUP CREATE jobs workers").unwrap();
                push(&rt, "jobs", "poison");
                let read = "QUEUE READ jobs GROUP workers CONSUMER c COUNT 1";
                let result = rt.execute_query(read).unwrap();
                let Some(Value::Text(id)) = result.result.records[0].get("delivery_id") else {
                    panic!("missing handle")
                };
                let ps = PrimaryQueueStore::new(rt.clone());
                if expire {
                    if volatile {
                        rt.queue_hot_index()
                            .volatile()
                            .extend_delivery("jobs", id, 1, now_unix_ns())
                            .unwrap();
                    } else {
                        ps.refresh_pending_deadline(&ps.new_txn(), id, Instant::now())
                            .unwrap();
                    }
                    assert!(rt.execute_query(read).unwrap().result.records.is_empty());
                } else {
                    let nack = format!("QUEUE NACK jobs WITH delivery_id = '{id}'");
                    rt.db()
                        .store()
                        .test_fail_deferred_wal_append
                        .store(true, std::sync::atomic::Ordering::Release);
                    assert!(rt.execute_query(&nack).is_err());
                    assert_eq!(list_message_ids(&ps, "jobs").len(), 1);
                    assert!(list_message_ids(&ps, "dead").is_empty());
                    rt.execute_query(&nack).unwrap();
                }
                assert!(list_message_ids(&ps, "jobs").is_empty());
                let ids = list_message_ids(&ps, "dead");
                assert_eq!(ids.len(), 1, "{durability}, expire={expire}");
                assert_eq!(ps.read_max_attempts("dead", ids[0]), 7);
                drop(ps);
                // A separate group READ after reopen must be able to reserve the
                // promoted payload. Exercise live and reopened first reads.
                let rt = if reopen {
                    rt.checkpoint().unwrap();
                    drop(rt);
                    RedDBRuntime::with_options(options).unwrap()
                } else {
                    rt
                };
                let promoted = rt
                    .execute_query("QUEUE READ dead GROUP readers CONSUMER d COUNT 1")
                    .unwrap();
                assert_eq!(
                    promoted.result.records.len(),
                    1,
                    "{durability}, expire={expire}"
                );
                assert_eq!(
                    promoted.result.records[0].get("payload"),
                    Some(&Value::text("poison"))
                );
                assert_eq!(
                    promoted.result.records[0].get("delivery_count"),
                    Some(&Value::UnsignedInteger(1))
                );
            }
        }
    }

    #[test]
    fn b170c_fanout_expiry_promotes_only_the_exhausted_group() {
        for durability in ["DURABLE", "VOLATILE"] {
            let rt = boot();
            rt.execute_query("CREATE QUEUE dead MAX_ATTEMPTS 7")
                .unwrap();
            rt.execute_query(&format!(
                "CREATE QUEUE jobs FANOUT LEASE_DURABILITY {durability} MAX_ATTEMPTS 2 LOCK_DEADLINE_MS 600000 WITH DLQ dead"
            )).unwrap();
            for group in ["workers", "observers"] {
                rt.execute_query(&format!("QUEUE GROUP CREATE jobs {group}"))
                    .unwrap();
            }
            push(&rt, "jobs", "poison");
            let ps = PrimaryQueueStore::new(rt.clone());
            let read = "QUEUE READ jobs GROUP workers CONSUMER c COUNT 1";
            for _ in 0..2 {
                let result = rt.execute_query(read).unwrap();
                let Some(Value::Text(id)) = result.result.records[0].get("delivery_id") else {
                    panic!("missing handle")
                };
                if durability == "VOLATILE" {
                    rt.queue_hot_index()
                        .volatile()
                        .fanout_extend_delivery("jobs", id, 1, now_unix_ns())
                        .unwrap();
                } else {
                    ps.refresh_pending_deadline(&ps.new_txn(), id, Instant::now())
                        .unwrap();
                }
            }
            assert!(rt.execute_query(read).unwrap().result.records.is_empty());
            assert_eq!(list_message_ids(&ps, "dead").len(), 1);
            let other = rt
                .execute_query("QUEUE READ jobs GROUP observers CONSUMER d COUNT 1")
                .unwrap();
            assert_eq!(
                other.result.records[0].get("payload"),
                Some(&Value::text("poison"))
            );
            assert!(rt.execute_query(read).unwrap().result.records.is_empty());
            assert_eq!(list_message_ids(&ps, "dead").len(), 1);
        }
    }

    #[test]
    fn b170a_volatile_restart_rejects_stale_work_and_fanout_handles() {
        for mode in ["", "FANOUT"] {
            let dir = tempfile::tempdir().unwrap();
            let options = RedDBOptions::persistent(dir.path().join("volatile.rdb"));
            let read = |rt: &RedDBRuntime| {
                let result = rt
                    .execute_query("QUEUE READ jobs GROUP workers CONSUMER c COUNT 2")
                    .unwrap();
                assert_eq!(result.result.records.len(), 2);
                result
                    .result
                    .records
                    .iter()
                    .map(|row| {
                        let Some(Value::Text(id)) = row.get("delivery_id") else {
                            panic!("delivery handle missing")
                        };
                        id.to_string()
                    })
                    .collect::<Vec<_>>()
            };
            let stale = {
                let rt = RedDBRuntime::with_options(options.clone()).unwrap();
                rt.execute_query(&format!(
                    "CREATE QUEUE jobs {mode} LEASE_DURABILITY VOLATILE LOCK_DEADLINE_MS 600000"
                ))
                .unwrap();
                rt.execute_query("QUEUE GROUP CREATE jobs workers").unwrap();
                rt.execute_query("QUEUE PUSH jobs BATCH ('one', 'two')")
                    .unwrap();
                let ids = read(&rt);
                rt.flush().unwrap();
                ids
            };
            let rt = RedDBRuntime::with_options(options).unwrap();
            let live = read(&rt);
            for id in &stale {
                assert!(!live.contains(id));
                for verb in ["ACK", "NACK", "EXTEND"] {
                    let sql = format!("QUEUE {verb} jobs WITH delivery_id = '{id}'");
                    assert!(rt.execute_query(&sql).is_err(), "{mode}: {sql}");
                }
            }
            let batch = |second: &str| {
                format!(
                    "QUEUE ACK jobs BATCH GROUP workers ('{}', '{second}')",
                    live[0]
                )
            };
            assert!(rt.execute_query(&batch(&stale[1])).is_err());
            for id in &live {
                rt.execute_query(&format!("QUEUE EXTEND jobs WITH delivery_id = '{id}'"))
                    .unwrap();
            }
            rt.execute_query(&batch(&live[1])).unwrap();
            assert!(rt.execute_query(&batch(&live[1])).is_err());
            assert!(rt
                .execute_query("QUEUE READ jobs GROUP workers CONSUMER c COUNT 2")
                .unwrap()
                .result
                .records
                .is_empty());
        }
    }

    #[test]
    fn volatile_lease_queue_writes_zero_pending_meta_and_survives_reopen() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("queue_volatile_crash.rdb");
        let options = RedDBOptions::persistent(path);
        let rt = RedDBRuntime::with_options(options.clone()).expect("open");
        rt.execute_query("CREATE QUEUE qvol LEASE_DURABILITY VOLATILE")
            .expect("create");
        rt.execute_query("QUEUE GROUP CREATE qvol workers")
            .expect("group");

        let vals = (0..50)
            .map(|i| format!("'vmsg-{i:02}'"))
            .collect::<Vec<_>>()
            .join(", ");
        rt.execute_query(&format!("QUEUE PUSH qvol BATCH ({vals})"))
            .expect("push 50");

        let r1 = rt
            .execute_query("QUEUE READ qvol GROUP workers CONSUMER c0 COUNT 25")
            .expect("read 25");
        assert_eq!(r1.result.records.len(), 25);

        // Zero pending/attempts rows written to red.queue.meta!
        let ps = PrimaryQueueStore::new(rt.clone());
        assert!(ps
            .subject_rows(KIND_PENDING_LC, "qvol", None, None)
            .is_empty());
        assert!(ps
            .subject_rows(KIND_ATTEMPTS_LC, "qvol", None, None)
            .is_empty());

        let ids = r1
            .result
            .records
            .iter()
            .map(|r| match r.get("message_id") {
                Some(Value::Text(s)) => format!("'{s}'"),
                other => panic!("unexpected id: {other:?}"),
            })
            .collect::<Vec<_>>()
            .join(", ");
        rt.execute_query(&format!("QUEUE ACK qvol BATCH GROUP workers ({ids})"))
            .expect("ack 25");

        // Read 10 more without ACKing (in-flight at simulated crash time).
        let r2 = rt
            .execute_query("QUEUE READ qvol GROUP workers CONSUMER c0 COUNT 10")
            .expect("read 10 in-flight");
        assert_eq!(r2.result.records.len(), 10);
        let pending_view = rt
            .execute_query("QUEUE PENDING qvol GROUP workers")
            .expect("pending");
        assert_eq!(pending_view.result.records.len(), 10);

        rt.flush().expect("flush");
        drop(ps);
        drop(rt);

        // Cold reopen: the 25 ACKed messages stay gone; all 25 un-ACKed messages
        // (including the 10 that were in-flight at crash time) recover immediately.
        let rt2 = RedDBRuntime::with_options(options).expect("reopen");
        let recovered = rt2
            .execute_query("QUEUE READ qvol GROUP workers CONSUMER c1 COUNT 50")
            .expect("recover");
        assert_eq!(recovered.result.records.len(), 25);
        let mut got: Vec<String> = recovered
            .result
            .records
            .iter()
            .filter_map(|r| match r.get("payload") {
                Some(Value::Text(s)) => Some(s.to_string()),
                _ => None,
            })
            .collect();
        got.sort();
        let expected: Vec<String> = (25..50).map(|i| format!("vmsg-{i:02}")).collect();
        assert_eq!(got, expected);
    }

    #[test]
    fn volatile_lease_extend_expiry_and_nack_to_dlq() {
        let rt = boot();
        rt.execute_query(
            "CREATE QUEUE qvol_dlq LEASE_DURABILITY VOLATILE MAX_ATTEMPTS 2 LOCK_DEADLINE_MS 60 WITH DLQ qvol_failed",
        )
        .expect("create");
        rt.execute_query("QUEUE GROUP CREATE qvol_dlq workers")
            .expect("group");
        rt.execute_query("QUEUE PUSH qvol_dlq 'fragile'")
            .expect("push");

        let r1 = rt
            .execute_query("QUEUE READ qvol_dlq GROUP workers CONSUMER c0 COUNT 1")
            .expect("read 1");
        assert_eq!(
            r1.result.records[0].get("delivery_count"),
            Some(&Value::UnsignedInteger(1))
        );
        let did1 = match r1.result.records[0].get("delivery_id") {
            Some(Value::Text(s)) => s.to_string(),
            other => panic!("expected delivery_id: {other:?}"),
        };
        rt.execute_query(&format!(
            "QUEUE EXTEND qvol_dlq WITH delivery_id = '{did1}'"
        ))
        .expect("extend volatile lease");

        // Wait past extended deadline -> reclaims cleanly and bumps attempt to 2.
        std::thread::sleep(Duration::from_millis(85));
        let r2 = rt
            .execute_query("QUEUE READ qvol_dlq GROUP workers CONSUMER c1 COUNT 1")
            .expect("read 2");
        assert_eq!(r2.result.records.len(), 1);
        assert_eq!(
            r2.result.records[0].get("delivery_count"),
            Some(&Value::UnsignedInteger(2))
        );
        let did2 = match r2.result.records[0].get("delivery_id") {
            Some(Value::Text(s)) => s.to_string(),
            other => panic!("expected delivery_id: {other:?}"),
        };

        // Delivery 2 of 2 fails -> durably promotes to DLQ!
        rt.execute_query(&format!("QUEUE NACK qvol_dlq WITH delivery_id = '{did2}'"))
            .expect("nack to dlq");
        let dlq = rt
            .execute_query("QUEUE POP qvol_failed COUNT 5")
            .expect("pop dlq");
        assert_eq!(dlq.result.records.len(), 1);
        assert_eq!(
            dlq.result.records[0].get("payload"),
            Some(&Value::text("fragile"))
        );
    }

    #[test]
    fn volatile_lease_concurrent_striped_work_stealing_zero_loss_zero_dups() {
        use std::collections::HashSet;
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::Mutex;

        let rt = boot();
        rt.execute_query("CREATE QUEUE qvol_conc LEASE_DURABILITY VOLATILE")
            .expect("create");
        rt.execute_query("QUEUE GROUP CREATE qvol_conc workers")
            .expect("group");

        let n_prod = 4usize;
        let batches_per_prod = 20usize;
        let batch_size = 16usize;
        let total = n_prod * batches_per_prod * batch_size;

        let prod_done = Arc::new(AtomicBool::new(false));
        let seen = Arc::new(Mutex::new(HashSet::<String>::with_capacity(total)));
        let dups = Arc::new(Mutex::new(Vec::<String>::new()));

        let mut p_handles = Vec::new();
        for p in 0..n_prod {
            let rt_p = rt.clone();
            p_handles.push(std::thread::spawn(move || {
                for b in 0..batches_per_prod {
                    let vals = (0..batch_size)
                        .map(|i| format!("'vp{p}-b{b}-i{i}'"))
                        .collect::<Vec<_>>()
                        .join(", ");
                    rt_p.execute_query(&format!("QUEUE PUSH qvol_conc BATCH ({vals})"))
                        .expect("push batch");
                }
            }));
        }

        let mut c_handles = Vec::new();
        for c in 0..8usize {
            let rt_c = rt.clone();
            let done_c = Arc::clone(&prod_done);
            let seen_c = Arc::clone(&seen);
            let dups_c = Arc::clone(&dups);
            c_handles.push(std::thread::spawn(move || {
                let mut empty = 0u32;
                loop {
                    let read = rt_c
                        .execute_query(&format!(
                            "QUEUE READ qvol_conc GROUP workers CONSUMER c{c} COUNT 16"
                        ))
                        .expect("volatile read");
                    if read.result.records.is_empty() {
                        if done_c.load(Ordering::Acquire) {
                            empty += 1;
                            if empty >= 5 {
                                break;
                            }
                        }
                        std::thread::yield_now();
                        continue;
                    }
                    empty = 0;
                    let ids = read
                        .result
                        .records
                        .iter()
                        .map(|r| match r.get("message_id") {
                            Some(Value::Text(s)) => format!("'{s}'"),
                            other => panic!("unexpected id: {other:?}"),
                        })
                        .collect::<Vec<_>>()
                        .join(", ");
                    rt_c.execute_query(&format!("QUEUE ACK qvol_conc BATCH GROUP workers ({ids})"))
                        .expect("volatile ack batch");
                    let mut guard = seen_c.lock().unwrap();
                    for r in &read.result.records {
                        if let Some(Value::Text(p)) = r.get("payload") {
                            if !guard.insert(p.to_string()) {
                                dups_c.lock().unwrap().push(p.to_string());
                            }
                        }
                    }
                }
            }));
        }

        for h in p_handles {
            h.join().expect("prod joined");
        }
        prod_done.store(true, Ordering::Release);
        for h in c_handles {
            h.join().expect("cons joined");
        }

        assert!(dups.lock().unwrap().is_empty());
        assert_eq!(seen.lock().unwrap().len(), total);
        let ps = PrimaryQueueStore::new(rt.clone());
        assert!(ps
            .subject_rows(KIND_PENDING_LC, "qvol_conc", None, None)
            .is_empty());
        let len = rt.execute_query("QUEUE LEN qvol_conc").expect("len");
        assert_eq!(
            len.result.records[0].get("len"),
            Some(&Value::UnsignedInteger(0))
        );
    }

    #[test]
    fn fanout_contiguous_ack_persists_single_watermark_row_not_per_message_acked() {
        let rt = boot();
        rt.execute_query("CREATE QUEUE ev_o1 FANOUT")
            .expect("create fanout");
        rt.execute_query("QUEUE GROUP CREATE ev_o1 analytics")
            .expect("g1");
        rt.execute_query("QUEUE GROUP CREATE ev_o1 billing")
            .expect("g2");

        let vals = (0..40)
            .map(|i| format!("'ev-{i:02}'"))
            .collect::<Vec<_>>()
            .join(", ");
        rt.execute_query(&format!("QUEUE PUSH ev_o1 BATCH ({vals})"))
            .expect("push 40");

        for _ in 0..2 {
            let read = rt
                .execute_query("QUEUE READ ev_o1 GROUP analytics CONSUMER a0 COUNT 20")
                .expect("read 20");
            assert_eq!(read.result.records.len(), 20);
            let ids = read
                .result
                .records
                .iter()
                .map(|r| match r.get("message_id") {
                    Some(Value::Text(s)) => format!("'{s}'"),
                    other => panic!("unexpected id: {other:?}"),
                })
                .collect::<Vec<_>>()
                .join(", ");
            rt.execute_query(&format!("QUEUE ACK ev_o1 BATCH GROUP analytics ({ids})"))
                .expect("ack 20");
        }

        // O(1) metadata invariant: zero per-message `queue_acked_lc` rows,
        // exactly ONE `queue_group_offset_lc` watermark row for `analytics`!
        let ps = PrimaryQueueStore::new(rt.clone());
        assert!(
            ps.subject_rows(KIND_ACKED_LC, "ev_o1", Some("analytics"), None)
                .is_empty(),
            "contiguous fanout ACKs must not accumulate queue_acked_lc rows"
        );
        assert_eq!(
            ps.subject_rows(KIND_GROUP_OFFSET_LC, "ev_o1", Some("analytics"), None)
                .len(),
            1
        );

        // `analytics` sees 0 remaining; independent `billing` still sees all 40.
        let a_done = rt
            .execute_query("QUEUE READ ev_o1 GROUP analytics CONSUMER a0 COUNT 10")
            .expect("analytics drained");
        assert!(a_done.result.records.is_empty());

        let b_all = rt
            .execute_query("QUEUE READ ev_o1 GROUP billing CONSUMER b0 COUNT 50")
            .expect("billing reads all");
        assert_eq!(b_all.result.records.len(), 40);
    }

    #[test]
    fn fanout_out_of_order_acks_compact_into_single_watermark_when_gap_closes() {
        let rt = boot();
        rt.execute_query("CREATE QUEUE ev_ooo FANOUT")
            .expect("create");
        rt.execute_query("QUEUE GROUP CREATE ev_ooo g1")
            .expect("group");
        rt.execute_query("QUEUE PUSH ev_ooo BATCH ('m0', 'm1', 'm2', 'm3')")
            .expect("push");

        let read = rt
            .execute_query("QUEUE READ ev_ooo GROUP g1 CONSUMER c0 COUNT 4")
            .expect("read 4");
        assert_eq!(read.result.records.len(), 4);
        let dids: Vec<String> = read
            .result
            .records
            .iter()
            .map(|r| match r.get("delivery_id") {
                Some(Value::Text(s)) => s.to_string(),
                other => panic!("expected delivery_id: {other:?}"),
            })
            .collect();

        // ACK m2 and m1 out of order (gap at m0).
        rt.execute_query(&format!(
            "QUEUE ACK ev_ooo WITH delivery_id = '{}'",
            dids[2]
        ))
        .expect("ack m2");
        rt.execute_query(&format!(
            "QUEUE ACK ev_ooo WITH delivery_id = '{}'",
            dids[1]
        ))
        .expect("ack m1");
        let ps = PrimaryQueueStore::new(rt.clone());
        assert_eq!(
            ps.subject_rows(KIND_ACKED_LC, "ev_ooo", Some("g1"), None)
                .len(),
            2
        );
        assert!(ps
            .subject_rows(KIND_GROUP_OFFSET_LC, "ev_ooo", Some("g1"), None)
            .is_empty());

        // Closing the gap at m0 absorbs m0 + m1 + m2 into ONE watermark row!
        rt.execute_query(&format!(
            "QUEUE ACK ev_ooo WITH delivery_id = '{}'",
            dids[0]
        ))
        .expect("ack m0");
        assert!(
            ps.subject_rows(KIND_ACKED_LC, "ev_ooo", Some("g1"), None)
                .is_empty(),
            "closing out-of-order gap must compact absorbed queue_acked_lc rows"
        );
        assert_eq!(
            ps.subject_rows(KIND_GROUP_OFFSET_LC, "ev_ooo", Some("g1"), None)
                .len(),
            1
        );

        // ACK m3 advances watermark again; still 1 row and 0 remaining.
        rt.execute_query(&format!(
            "QUEUE ACK ev_ooo WITH delivery_id = '{}'",
            dids[3]
        ))
        .expect("ack m3");
        assert_eq!(
            ps.subject_rows(KIND_GROUP_OFFSET_LC, "ev_ooo", Some("g1"), None)
                .len(),
            1
        );
        let none = rt
            .execute_query("QUEUE READ ev_ooo GROUP g1 CONSUMER c0 COUNT 5")
            .expect("read drained");
        assert!(none.result.records.is_empty());
    }

    #[test]
    fn fanout_group_seek_earliest_latest_offset_position_and_cold_reopen() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("fanout_seek_reopen.rdb");
        let options = RedDBOptions::persistent(path);
        let rt = RedDBRuntime::with_options(options.clone()).expect("open");

        rt.execute_query("CREATE QUEUE work_only").expect("work");
        rt.execute_query("QUEUE GROUP CREATE work_only wg")
            .expect("wg");
        assert!(
            rt.execute_query("QUEUE GROUP SEEK work_only wg TO EARLIEST")
                .is_err(),
            "QUEUE GROUP SEEK must reject WORK queues"
        );

        rt.execute_query("CREATE QUEUE ev_seek FANOUT")
            .expect("fanout");
        rt.execute_query("QUEUE GROUP CREATE ev_seek g1")
            .expect("g1");
        rt.execute_query("QUEUE GROUP CREATE ev_seek g2")
            .expect("g2");

        let vals = (0..20)
            .map(|i| format!("'s-{i:02}'"))
            .collect::<Vec<_>>()
            .join(", ");
        rt.execute_query(&format!("QUEUE PUSH ev_seek BATCH ({vals})"))
            .expect("push 20");

        // Drain all 20 for g1, and first 5 for g2.
        let g1_all = rt
            .execute_query("QUEUE READ ev_seek GROUP g1 CONSUMER c1 COUNT 20")
            .expect("g1 read 20");
        let g1_ids = g1_all
            .result
            .records
            .iter()
            .map(|r| match r.get("message_id") {
                Some(Value::Text(s)) => format!("'{s}'"),
                other => panic!("{other:?}"),
            })
            .collect::<Vec<_>>()
            .join(", ");
        rt.execute_query(&format!("QUEUE ACK ev_seek BATCH GROUP g1 ({g1_ids})"))
            .expect("g1 ack 20");

        let g2_five = rt
            .execute_query("QUEUE READ ev_seek GROUP g2 CONSUMER c2 COUNT 5")
            .expect("g2 read 5");
        let g2_ids = g2_five
            .result
            .records
            .iter()
            .map(|r| match r.get("message_id") {
                Some(Value::Text(s)) => format!("'{s}'"),
                other => panic!("{other:?}"),
            })
            .collect::<Vec<_>>()
            .join(", ");
        rt.execute_query(&format!("QUEUE ACK ev_seek BATCH GROUP g2 ({g2_ids})"))
            .expect("g2 ack 5");

        // Seek g1 to OFFSET 10 -> lag == 10, read 5 (s-10..s-14), ACK them.
        let seek_off = rt
            .execute_query("QUEUE GROUP SEEK ev_seek g1 TO OFFSET 10")
            .expect("seek offset 10");
        assert_eq!(
            seek_off.result.records[0].get("committed_offset"),
            Some(&Value::UnsignedInteger(10))
        );
        assert_eq!(
            seek_off.result.records[0].get("lag"),
            Some(&Value::UnsignedInteger(10))
        );
        let mid_pos = match seek_off.result.records[0].get("committed_position") {
            Some(Value::UnsignedInteger(p)) => *p,
            other => panic!("expected committed_position: {other:?}"),
        };

        let r_mid = rt
            .execute_query("QUEUE READ ev_seek GROUP g1 CONSUMER c1 COUNT 5")
            .expect("read 5 from offset 10");
        let mid_payloads: Vec<_> = r_mid
            .result
            .records
            .iter()
            .filter_map(|r| r.get("payload").cloned())
            .collect();
        assert_eq!(
            mid_payloads,
            vec![
                Value::text("s-10"),
                Value::text("s-11"),
                Value::text("s-12"),
                Value::text("s-13"),
                Value::text("s-14"),
            ]
        );
        let mid_ids = r_mid
            .result
            .records
            .iter()
            .map(|r| match r.get("message_id") {
                Some(Value::Text(s)) => format!("'{s}'"),
                other => panic!("{other:?}"),
            })
            .collect::<Vec<_>>()
            .join(", ");
        rt.execute_query(&format!("QUEUE ACK ev_seek BATCH GROUP g1 ({mid_ids})"))
            .expect("ack mid 5");

        // Flush + cold reopen: g1 must resume at s-15..s-19, g2 at s-05..s-19.
        rt.flush().expect("flush");
        drop(rt);
        let rt2 = RedDBRuntime::with_options(options).expect("reopen");

        let g1_tail = rt2
            .execute_query("QUEUE READ ev_seek GROUP g1 CONSUMER c1 COUNT 10")
            .expect("g1 tail");
        let g1_tail_payloads: Vec<_> = g1_tail
            .result
            .records
            .iter()
            .filter_map(|r| r.get("payload").cloned())
            .collect();
        assert_eq!(
            g1_tail_payloads,
            (15..20)
                .map(|i| Value::text(format!("s-{i:02}")))
                .collect::<Vec<_>>()
        );

        let g2_rest = rt2
            .execute_query("QUEUE READ ev_seek GROUP g2 CONSUMER c2 COUNT 20")
            .expect("g2 rest");
        assert_eq!(g2_rest.result.records.len(), 15);
        assert_eq!(
            g2_rest.result.records[0].get("payload"),
            Some(&Value::text("s-05"))
        );

        // Seek g1 TO POSITION (mid_pos + 1) -> starts at s-10 again!
        let seek_pos = rt2
            .execute_query(&format!(
                "QUEUE GROUP SEEK ev_seek g1 TO POSITION '{}'",
                mid_pos + 1
            ))
            .expect("seek position");
        assert_eq!(
            seek_pos.result.records[0].get("lag"),
            Some(&Value::UnsignedInteger(10))
        );
        let from_pos = rt2
            .execute_query("QUEUE READ ev_seek GROUP g1 CONSUMER c1 COUNT 1")
            .expect("read from pos");
        assert_eq!(
            from_pos.result.records[0].get("payload"),
            Some(&Value::text("s-10"))
        );

        // Seek g1 TO EARLIEST -> replays from s-00!
        let seek_early = rt2
            .execute_query("QUEUE GROUP SEEK ev_seek g1 TO EARLIEST")
            .expect("seek earliest");
        assert_eq!(
            seek_early.result.records[0].get("lag"),
            Some(&Value::UnsignedInteger(20))
        );
        let replay = rt2
            .execute_query("QUEUE READ ev_seek GROUP g1 CONSUMER c1 COUNT 2")
            .expect("replay");
        assert_eq!(
            replay.result.records[0].get("payload"),
            Some(&Value::text("s-00"))
        );

        // Seek g1 TO LATEST -> lag == 0; only future pushes delivered.
        let seek_latest = rt2
            .execute_query("QUEUE GROUP SEEK ev_seek g1 TO LATEST")
            .expect("seek latest");
        assert_eq!(
            seek_latest.result.records[0].get("lag"),
            Some(&Value::UnsignedInteger(0))
        );
        assert!(rt2
            .execute_query("QUEUE READ ev_seek GROUP g1 CONSUMER c1 COUNT 5")
            .expect("read at latest")
            .result
            .records
            .is_empty());
        rt2.execute_query("QUEUE PUSH ev_seek 's-20'")
            .expect("push future");
        let after_latest = rt2
            .execute_query("QUEUE READ ev_seek GROUP g1 CONSUMER c1 COUNT 5")
            .expect("read future");
        assert_eq!(after_latest.result.records.len(), 1);
        assert_eq!(
            after_latest.result.records[0].get("payload"),
            Some(&Value::text("s-20"))
        );
    }

    #[test]
    fn failed_volatile_fanout_ack_preserves_live_handles_and_the_gap() {
        const Q: &str = "fanout_failure";
        let dir = tempfile::tempdir().expect("tempdir");
        let options = RedDBOptions::persistent(dir.path().join("fanout_failure.rdb"));
        let rt = RedDBRuntime::with_options(options.clone()).expect("open");
        rt.execute_query(
            "CREATE QUEUE fanout_failure FANOUT LEASE_DURABILITY VOLATILE LOCK_DEADLINE_MS 600000",
        )
        .expect("create");
        for group in ["g1", "g2"] {
            rt.execute_query(&format!("QUEUE GROUP CREATE {Q} {group}"))
                .expect("group");
        }
        rt.execute_query("QUEUE PUSH fanout_failure BATCH ('one','two','three')")
            .expect("push");
        let ps = PrimaryQueueStore::new(rt.clone());
        let read = |group: &str| {
            let result = rt
                .execute_query(&format!("QUEUE READ {Q} GROUP {group} CONSUMER c COUNT 3"))
                .expect("read");
            assert_eq!(result.result.records.len(), 3);
            result
                .result
                .records
                .iter()
                .map(|row| {
                    let Some(Value::Text(id)) = row.get("delivery_id") else {
                        panic!("missing delivery id")
                    };
                    rt.queue_hot_index()
                        .volatile()
                        .fanout_resolve_delivery(Q, id.as_ref(), now_unix_ns())
                        .expect("live delivery")
                })
                .collect::<Vec<_>>()
        };
        let first = read("g1");
        let other = read("g2");
        for handles in [&first, &other] {
            ps.ack_volatile_fanout_delivery(Q, &handles[0].delivery_id)
                .expect("commit first")
                .expect("first lease");
        }
        rt.db()
            .store()
            .test_fail_deferred_wal_append
            .store(true, std::sync::atomic::Ordering::Release);
        let error = ps
            .ack_volatile_fanout_delivery(Q, &first[1].delivery_id)
            .expect_err("injected failure");
        assert!(error
            .to_string()
            .contains("injected row publication failure"));
        for handles in [&first, &other] {
            let volatile = rt.queue_hot_index().volatile();
            assert!(volatile
                .fanout_resolve_delivery(Q, &handles[0].delivery_id, now_unix_ns())
                .is_none());
            for original in &handles[1..] {
                let live = volatile
                    .fanout_resolve_delivery(Q, &original.delivery_id, now_unix_ns())
                    .expect("original lease");
                assert_eq!(live.group, original.group);
                assert_eq!(live.message_id, original.message_id);
                assert_eq!(live.consumer, original.consumer);
                assert_eq!(live.lock_deadline_ns, original.lock_deadline_ns);
                assert_eq!(live.attempts, original.attempts);
            }
            assert!(batch_ids(&rt, Q, &handles[0].group, 3).is_empty());
        }
        rt.execute_query(&format!(
            "QUEUE EXTEND {Q} WITH delivery_id = '{}'",
            other[1].delivery_id
        ))
        .expect("extend original lease");
        // A different delivery may commit without closing the gap left by the failed ACK.
        for lease in [&other[1], &first[2]] {
            ps.ack_volatile_fanout_delivery(Q, &lease.delivery_id)
                .expect("independent ack")
                .expect("original handle");
        }
        drop(ps);
        rt.checkpoint().expect("checkpoint");
        drop(rt);
        let reopened = RedDBRuntime::with_options(options).expect("reopen");
        assert_eq!(
            batch_ids(&reopened, Q, "g1", 3),
            [format!("'{}'", first[1].message_id)]
        );
        assert_eq!(
            batch_ids(&reopened, Q, "g2", 3),
            [format!("'{}'", other[2].message_id)]
        );
    }

    #[test]
    fn volatile_fanout_leases_zero_pending_meta_watermark_ack_and_reopen() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("fanout_volatile_reopen.rdb");
        let options = RedDBOptions::persistent(path);
        let rt = RedDBRuntime::with_options(options.clone()).expect("open");

        rt.execute_query(
            "CREATE QUEUE ev_vol FANOUT LEASE_DURABILITY VOLATILE MAX_ATTEMPTS 2 WITH DLQ ev_vol_dlq",
        )
        .expect("create");
        rt.execute_query("QUEUE GROUP CREATE ev_vol g1")
            .expect("g1");
        rt.execute_query("QUEUE GROUP CREATE ev_vol g2")
            .expect("g2");

        let vals = (0..25)
            .map(|i| format!("'vf-{i:02}'"))
            .collect::<Vec<_>>()
            .join(", ");
        rt.execute_query(&format!("QUEUE PUSH ev_vol BATCH ({vals})"))
            .expect("push 25");

        let r1 = rt
            .execute_query("QUEUE READ ev_vol GROUP g1 CONSUMER c0 COUNT 15")
            .expect("read 15");
        assert_eq!(r1.result.records.len(), 15);

        // Zero durable pending rows written for volatile Fanout READ!
        let ps = PrimaryQueueStore::new(rt.clone());
        assert!(ps
            .subject_rows(KIND_PENDING_LC, "ev_vol", None, None)
            .is_empty());
        let pend = rt
            .execute_query("QUEUE PENDING ev_vol GROUP g1")
            .expect("pending");
        assert_eq!(pend.result.records.len(), 15);

        // Extend first delivery purely in RAM.
        let did0 = match r1.result.records[0].get("delivery_id") {
            Some(Value::Text(s)) => s.to_string(),
            other => panic!("expected delivery_id: {other:?}"),
        };
        assert!(did0.starts_with("vf_"));
        rt.execute_query(&format!("QUEUE EXTEND ev_vol WITH delivery_id = '{did0}'"))
            .expect("extend volatile fanout");

        // ACK first 10 via batch (leaving 5 in-flight!).
        let ack_ids = r1.result.records[..10]
            .iter()
            .map(|r| match r.get("message_id") {
                Some(Value::Text(s)) => format!("'{s}'"),
                other => panic!("{other:?}"),
            })
            .collect::<Vec<_>>()
            .join(", ");
        rt.execute_query(&format!("QUEUE ACK ev_vol BATCH GROUP g1 ({ack_ids})"))
            .expect("ack 10");
        assert!(ps
            .subject_rows(KIND_ACKED_LC, "ev_vol", Some("g1"), None)
            .is_empty());
        assert_eq!(
            ps.subject_rows(KIND_GROUP_OFFSET_LC, "ev_vol", Some("g1"), None)
                .len(),
            1
        );

        // Exhaust one message on g2 via NACK twice -> copies to DLQ & retires
        // for g2 ONLY without deleting the message for g1!
        let g2_one = rt
            .execute_query("QUEUE READ ev_vol GROUP g2 CONSUMER b0 COUNT 1")
            .expect("g2 read 1");
        let g2_did1 = match g2_one.result.records[0].get("delivery_id") {
            Some(Value::Text(s)) => s.to_string(),
            other => panic!("{other:?}"),
        };
        rt.execute_query(&format!("QUEUE NACK ev_vol WITH delivery_id = '{g2_did1}'"))
            .expect("nack 1");
        let g2_retry = rt
            .execute_query("QUEUE READ ev_vol GROUP g2 CONSUMER b0 COUNT 1")
            .expect("g2 retry");
        let g2_did2 = match g2_retry.result.records[0].get("delivery_id") {
            Some(Value::Text(s)) => s.to_string(),
            other => panic!("{other:?}"),
        };
        rt.execute_query(&format!("QUEUE NACK ev_vol WITH delivery_id = '{g2_did2}'"))
            .expect("nack 2 -> dlq");
        let dlq = rt
            .execute_query("QUEUE POP ev_vol_dlq COUNT 5")
            .expect("pop dlq");
        assert_eq!(dlq.result.records.len(), 1);
        assert_eq!(
            dlq.result.records[0].get("payload"),
            Some(&Value::text("vf-00"))
        );

        // Cold reopen: g1 recovers all 15 un-ACKed messages (vf-10..vf-24),
        // including the 5 that were in-flight at crash time; g2 resumes at vf-01.
        rt.flush().expect("flush");
        drop(ps);
        drop(rt);
        let rt2 = RedDBRuntime::with_options(options).expect("reopen");

        let g1_rec = rt2
            .execute_query("QUEUE READ ev_vol GROUP g1 CONSUMER c1 COUNT 30")
            .expect("g1 recover");
        assert_eq!(g1_rec.result.records.len(), 15);
        assert_eq!(
            g1_rec.result.records[0].get("payload"),
            Some(&Value::text("vf-10"))
        );
        let g2_rec = rt2
            .execute_query("QUEUE READ ev_vol GROUP g2 CONSUMER b1 COUNT 30")
            .expect("g2 recover");
        assert_eq!(g2_rec.result.records.len(), 24);
        assert_eq!(
            g2_rec.result.records[0].get("payload"),
            Some(&Value::text("vf-01"))
        );
    }

    #[test]
    fn messages_in_progress_survive_a_change_to_volatile() {
        for kind in ["WORK", "FANOUT"] {
            let rt = boot();
            let read = |consumer: &str| {
                rt.execute_query(&format!(
                    "QUEUE READ switched GROUP g CONSUMER {consumer} COUNT 10"
                ))
                .expect("read")
                .result
                .records
                .iter()
                .map(|record| {
                    let text = |name: &str| match record.get(name) {
                        Some(Value::Text(text)) => text.to_string(),
                        other => panic!("unexpected {name}: {other:?}"),
                    };
                    (text("payload"), text("message_id"), text("delivery_id"))
                })
                .collect::<Vec<_>>()
            };
            let ack = |id: &str| {
                rt.execute_query(&format!("QUEUE ACK switched BATCH GROUP g ('{id}')"))
                    .is_ok()
            };
            rt.execute_query(&format!(
                "CREATE QUEUE switched {kind} LEASE_DURABILITY DURABLE LOCK_DEADLINE_MS 1500"
            ))
            .expect("create");
            rt.execute_query("QUEUE GROUP CREATE switched g")
                .expect("group");
            for payload in ["a", "b", "c", "d"] {
                push(&rt, "switched", payload);
            }
            let held = read("before");
            assert_eq!(held.len(), 4, "{kind}");
            rt.execute_query("ALTER QUEUE switched SET LEASE_DURABILITY VOLATILE")
                .expect("alter");

            // The worker can still finish what it has, with both forms of ACK.
            rt.execute_query(&format!(
                "QUEUE ACK switched WITH delivery_id = '{}'",
                held[0].2
            ))
            .expect("ACK by delivery");
            assert!(ack(&held[1].1), "{kind}: ACK by message");
            assert!(!ack(&held[1].1), "{kind}: a second ACK is refused");
            assert!(read("other").is_empty(), "{kind}: c and d are held");

            push(&rt, "switched", "later");
            let later = read("other");
            assert_eq!(later.len(), 1, "{kind}");

            std::thread::sleep(Duration::from_millis(1100));
            rt.execute_query(&format!(
                "QUEUE EXTEND switched WITH delivery_id = '{}'",
                later[0].2
            ))
            .expect("extend");
            std::thread::sleep(Duration::from_millis(500));
            let back = read("after");
            let mut payloads: Vec<_> = back.iter().map(|m| m.0.as_str()).collect();
            payloads.sort_unstable();
            assert_eq!(payloads, ["c", "d"], "{kind}: they come back once");
            for message in back.iter().chain(&later) {
                assert!(ack(&message.1), "{kind}: {}", message.0);
            }
        }
    }

    #[test]
    fn first_read_of_a_queue_waits_for_writes_in_progress() {
        for (kind, durability) in [
            ("FANOUT", "VOLATILE"),
            ("FANOUT", "DURABLE"),
            ("WORK", "VOLATILE"),
            ("WORK", "DURABLE"),
        ] {
            let rt = boot();
            rt.execute_query(&format!(
                "CREATE QUEUE first_read {kind} LEASE_DURABILITY {durability}"
            ))
            .expect("create");
            rt.execute_query("QUEUE GROUP CREATE first_read g")
                .expect("group");
            for index in 0..20 {
                push(&rt, "first_read", &format!("before-{index}"));
            }
            // The state right after a start.
            let hot = rt.queue_hot_index();
            hot.invalidate_queue("first_read");
            let store = rt.db().store();
            let publication = store.vault_publication_lock.lock();
            let reader = {
                let rt = rt.clone();
                std::thread::spawn(move || {
                    rt.execute_query("QUEUE READ first_read GROUP g CONSUMER c COUNT 50")
                        .expect("read")
                        .result
                        .records
                        .len()
                })
            };
            std::thread::sleep(Duration::from_millis(200));
            assert!(
                !hot.is_pending_seeded("first_read")
                    && !hot.is_ready_seeded(store.as_ref(), "first_read")
                    && !hot.volatile().is_seeded(store.as_ref(), "first_read"),
                "{kind} {durability}: the lists were loaded during a write"
            );
            push(&rt, "first_read", "during");
            drop(publication);
            let mut seen = reader.join().expect("reader");
            seen += rt
                .execute_query("QUEUE READ first_read GROUP g CONSUMER c COUNT 50")
                .expect("read the rest")
                .result
                .records
                .len();
            assert_eq!(seen, 21, "{kind} {durability}");
        }
    }

    /// The statement that loads the list can be older than a COMMIT that has just
    /// cleared it.
    #[test]
    fn a_list_loaded_by_an_older_statement_has_the_committed_messages() {
        use crate::runtime::impl_core::{CurrentSnapshotGuard, SnapshotContext};
        use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
        let mut wrong = Vec::new();
        for kind in ["WORK", "FANOUT"] {
            for durability in ["DURABLE", "VOLATILE"] {
                let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
                let run = |connection: u64, sql: &str| {
                    set_current_connection_id(connection);
                    let result = rt.execute_query(sql);
                    clear_current_connection_id();
                    result.unwrap_or_else(|error| panic!("{sql}: {error}"))
                };
                run(
                    2,
                    &format!("CREATE QUEUE q {kind} LEASE_DURABILITY {durability}"),
                );
                run(2, "QUEUE GROUP CREATE q g");
                run(2, "QUEUE PUSH q 'one'");
                run(1, "BEGIN");
                run(1, "QUEUE PUSH q 'two'");
                let manager = rt.snapshot_manager();
                let (snapshot, _retention) = manager.fresh_retained_snapshot();
                run(1, "COMMIT");
                {
                    let _older = CurrentSnapshotGuard::install(SnapshotContext {
                        branch: None,
                        snapshot,
                        manager,
                        own_xids: Default::default(),
                        requires_index_fallback: true,
                        hidden_writers_only: false,
                        serializable_reader: None,
                    });
                    let ps = PrimaryQueueStore::new(rt.clone());
                    ps.ensure_ready_seeded("q");
                    ps.ensure_volatile_seeded("q");
                }
                let read = run(2, "QUEUE READ q GROUP g CONSUMER c COUNT 10");
                if read.result.records.len() != 2 {
                    wrong.push(format!("{kind} {durability}: {:?}", read.result.records));
                }
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    #[test]
    fn fanout_volatile_multi_group_concurrent_drain_zero_loss_zero_dups() {
        use std::collections::HashSet;
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::Mutex;

        let rt = boot();
        rt.execute_query("CREATE QUEUE ev_conc FANOUT LEASE_DURABILITY VOLATILE")
            .expect("create");
        rt.execute_query("QUEUE GROUP CREATE ev_conc g_fast")
            .expect("g_fast");
        rt.execute_query("QUEUE GROUP CREATE ev_conc g_audit")
            .expect("g_audit");

        let n_prod = 2usize;
        let batches_per_prod = 20usize;
        let batch_size = 16usize;
        let total = n_prod * batches_per_prod * batch_size;

        let prod_done = Arc::new(AtomicBool::new(false));
        let mut p_handles = Vec::new();
        for p in 0..n_prod {
            let rt_p = rt.clone();
            p_handles.push(std::thread::spawn(move || {
                for b in 0..batches_per_prod {
                    let vals = (0..batch_size)
                        .map(|i| format!("'fp{p}-b{b}-i{i}'"))
                        .collect::<Vec<_>>()
                        .join(", ");
                    rt_p.execute_query(&format!("QUEUE PUSH ev_conc BATCH ({vals})"))
                        .expect("push batch");
                }
            }));
        }

        let groups = ["g_fast", "g_audit"];
        let mut group_seen = Vec::new();
        let mut group_dups = Vec::new();
        let mut c_handles = Vec::new();

        for &grp in &groups {
            let seen = Arc::new(Mutex::new(HashSet::<String>::with_capacity(total)));
            let dups = Arc::new(Mutex::new(Vec::<String>::new()));
            group_seen.push(Arc::clone(&seen));
            group_dups.push(Arc::clone(&dups));
            for c in 0..4usize {
                let rt_c = rt.clone();
                let done_c = Arc::clone(&prod_done);
                let seen_c = Arc::clone(&seen);
                let dups_c = Arc::clone(&dups);
                c_handles.push(std::thread::spawn(move || {
                    let mut empty = 0u32;
                    loop {
                        let read = rt_c
                            .execute_query(&format!(
                                "QUEUE READ ev_conc GROUP {grp} CONSUMER c{c} COUNT 16"
                            ))
                            .expect("volatile fanout read");
                        if read.result.records.is_empty() {
                            if done_c.load(Ordering::Acquire) {
                                empty += 1;
                                if empty >= 8 {
                                    break;
                                }
                            }
                            std::thread::yield_now();
                            continue;
                        }
                        empty = 0;
                        let ids = read
                            .result
                            .records
                            .iter()
                            .map(|r| match r.get("message_id") {
                                Some(Value::Text(s)) => format!("'{s}'"),
                                other => panic!("unexpected id: {other:?}"),
                            })
                            .collect::<Vec<_>>()
                            .join(", ");
                        rt_c.execute_query(&format!("QUEUE ACK ev_conc BATCH GROUP {grp} ({ids})"))
                            .expect("volatile fanout ack batch");
                        let mut guard = seen_c.lock().unwrap();
                        for r in &read.result.records {
                            if let Some(Value::Text(p)) = r.get("payload") {
                                if !guard.insert(p.to_string()) {
                                    dups_c.lock().unwrap().push(p.to_string());
                                }
                            }
                        }
                    }
                }));
            }
        }

        for h in p_handles {
            h.join().expect("prod joined");
        }
        prod_done.store(true, Ordering::Release);
        for h in c_handles {
            h.join().expect("cons joined");
        }

        for (idx, grp) in groups.iter().enumerate() {
            assert!(
                group_dups[idx].lock().unwrap().is_empty(),
                "group {grp} observed duplicate deliveries"
            );
            assert_eq!(
                group_seen[idx].lock().unwrap().len(),
                total,
                "group {grp} missed messages"
            );
        }

        let ps = PrimaryQueueStore::new(rt.clone());
        assert!(ps
            .subject_rows(KIND_PENDING_LC, "ev_conc", None, None)
            .is_empty());
        // The last ACK of a group can share its write with an earlier one. The
        // row of that one stays until the next ACK, inside the group's progress.
        let positions: HashMap<_, _> = ps
            .list_queue_messages("ev_conc")
            .iter()
            .map(|message| (message.id.raw(), message.position))
            .collect();
        for (_, row) in ps.subject_rows(KIND_ACKED_LC, "ev_conc", None, None) {
            let group = row_text(&row, "group").expect("group");
            let message = row_u64(&row, "message_id").expect("message");
            assert!(
                Some((positions[&message], message))
                    <= ps.group_offset_watermark("ev_conc", &group),
                "group {group} has not finished message {message}"
            );
        }
        // Fanout retains messages so instant replay works via QUEUE GROUP SEEK.
        let len = rt.execute_query("QUEUE LEN ev_conc").expect("len");
        assert_eq!(
            len.result.records[0].get("len"),
            Some(&Value::UnsignedInteger(total as u64))
        );
    }

    /// Read and acknowledge the only message that `group` has left.
    fn take_one(rt: &RedDBRuntime, queue: &str, group: &str) {
        let read = rt
            .execute_query(&format!("QUEUE READ {queue} GROUP {group} CONSUMER c"))
            .expect("read");
        assert_eq!(read.result.records.len(), 1, "{queue} {group}");
        let Some(Value::Text(id)) = read.result.records[0].get("message_id") else {
            panic!("no message ID: {:?}", read.result.records);
        };
        rt.execute_query(&format!("QUEUE ACK {queue} BATCH GROUP {group} ('{id}')"))
            .expect("ack");
    }

    /// The server forgets which records the next ACK has to delete, for example
    /// at a restart. It finds them again, and keeps those that still count.
    #[test]
    fn single_acks_behind_the_progress_are_deleted_after_a_reload() {
        for lease in ["DURABLE", "VOLATILE"] {
            let rt = boot();
            for sql in [
                format!("CREATE QUEUE q FANOUT LEASE_DURABILITY {lease}").as_str(),
                "QUEUE GROUP CREATE q g",
                "QUEUE GROUP CREATE q other",
            ] {
                rt.execute_query(sql).expect(sql);
            }
            for text in ["1", "2", "3"] {
                rt.execute_query(&format!("QUEUE PUSH q '{text}'"))
                    .expect("push");
                take_one(&rt, "q", "g");
            }
            let ps = PrimaryQueueStore::new(rt.clone());
            let ids: Vec<MessageId> = ps
                .committed_messages("q")
                .0
                .iter()
                .map(|message| message.id.raw())
                .collect();
            assert_eq!(ids.len(), 3);
            for (group, message_id) in [("g", ids[0]), ("g", ids[2]), ("other", ids[1])] {
                ps.insert_meta_row(HashMap::from([
                    ("kind".into(), Value::text(KIND_ACKED_LC)),
                    ("queue".into(), Value::text("q")),
                    ("group".into(), Value::text(group)),
                    ("message_id".into(), Value::UnsignedInteger(message_id)),
                ]))
                .expect("record");
            }
            rt.queue_hot_index().invalidate_queue("q");

            rt.execute_query("QUEUE PUSH q '4'").expect("push");
            take_one(&rt, "q", "g");
            let left = |group| ps.subject_rows(KIND_ACKED_LC, "q", Some(group), None).len();
            assert_eq!(left("g"), 0, "{lease}");
            assert_eq!(left("other"), 1, "{lease}: it still counts");
            let read = rt
                .execute_query("QUEUE READ q GROUP other CONSUMER c COUNT 10")
                .expect("read");
            assert_eq!(read.result.records.len(), 3, "{lease}: 1, 3 and 4");
        }
    }
}
