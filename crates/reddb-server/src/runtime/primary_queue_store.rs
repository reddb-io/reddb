use crate::bail_if;
use crate::replication::cdc::ChangeOperation;
use crate::storage::queue::lifecycle::{
    BumpedAttempt, DeliveryId, MessageId, PendingDeliveryView, QueueSide, QueueStore,
    QueueStoreError, QueueTxn, QueueTxnContext, Result, DEFAULT_READ_MAX_ATTEMPTS,
};
use crate::storage::queue::QueueMode;
#[cfg(test)]
use crate::storage::unified::entity::QueueMessageData;
use crate::storage::unified::entity::RowData;
use crate::storage::unified::store::RowPublication;
use crate::storage::unified::MetadataValue;
use crate::storage::{EntityData, EntityId, EntityKind, StoreError, UnifiedEntity, UnifiedStore};
use reddb_rql::ast::{PolicyAction, QueueLeaseDurability};
use reddb_types::Value;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use super::execution_context;
use super::impl_core::current_connection_id;
use super::impl_queue;
use super::queue_hot_index::{HotAckTarget, HotPendingEntry, PendingSeed, QueueHotIndex};
use super::queue_lifecycle::{DeliveredMessage, LifecycleConfig};
use super::queue_records::QueueRecords;
use super::queue_storage_index;
use super::queue_striped_volatile::VolatileLeaseSnapshot;
use super::vcs_queue;
use super::RedDBRuntime;

const QUEUE_META_COLLECTION: &str = queue_storage_index::META_COLLECTION;
const READ_PAGE_MAX: usize = 1024;
const KIND_PENDING_LC: &str = "queue_pending_lc";
const KIND_ACKED_LC: &str = "queue_acked_lc";
const KIND_ATTEMPTS_LC: &str = "queue_attempts_lc";
pub(super) const KIND_GROUP_OFFSET_LC: &str = "queue_group_offset_lc";
const KIND_PENDING_LEGACY: &str = "queue_pending";
const ALL_MESSAGE_META_KINDS: [&str; 5] = [
    KIND_PENDING_LC,
    KIND_ACKED_LC,
    KIND_ATTEMPTS_LC,
    KIND_PENDING_LEGACY,
    "queue_retry",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct GroupSeekOutcome {
    pub committed_position: u64,
    pub committed_offset: u64,
    pub lag: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct FanoutGroupDurableState {
    pub watermark: Option<(u64, u64)>,
    pub residual_acked_ids: Vec<u64>,
}

#[derive(Default)]
struct QueueMetaCdcChanges {
    deleted: Vec<EntityId>,
    inserted: Vec<UnifiedEntity>,
}

pub(crate) struct PrimaryQueueStore {
    runtime: RedDBRuntime,
}

fn queue_error(e: impl std::fmt::Display) -> QueueStoreError {
    QueueStoreError::UnknownQueue(e.to_string())
}

fn unknown_delivery(d: impl Into<String>) -> QueueStoreError {
    QueueStoreError::UnknownDelivery(d.into())
}

fn missing_pending(mid: MessageId) -> QueueStoreError {
    unknown_delivery(format!("no pending delivery for message '{mid}'"))
}

fn recorded<T>(res: crate::api::RedDBResult<T>) -> Result<()> {
    match res {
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

fn popped_before(
    popped: Vec<(MessageId, Value)>,
    error: QueueStoreError,
) -> Result<(Vec<(MessageId, Value)>, bool)> {
    bail_if!(popped.is_empty(), error);
    tracing::warn!(error = %error, "a queue pop returns only a part of the messages");
    Ok((popped, true))
}

fn ensure_messages_exist(store: &UnifiedStore, q: &str, ids: &[MessageId]) -> Result<()> {
    for &mid in ids {
        bail_if!(
            store.get(q, EntityId::new(mid)).is_none(),
            missing_pending(mid)
        );
    }
    Ok(())
}

fn sort_dedup<T: Ord>(v: &mut Vec<T>) {
    v.sort_unstable();
    v.dedup();
}

fn indexed_or<T>(res: crate::RedDBResult<Option<T>>, msg: &str, fb: impl FnOnce() -> T) -> T {
    match res {
        Ok(Some(v)) => v,
        Ok(None) => fb(),
        Err(error) => {
            vcs_queue::record_error(&error);
            tracing::warn!(error = %error, "{msg}");
            fb()
        }
    }
}

fn delivered(
    delivery_id: String,
    message_id: MessageId,
    payload: Value,
    c: &str,
    delivery_count: u32,
) -> DeliveredMessage {
    DeliveredMessage {
        delivery_id,
        message_id,
        payload,
        consumer: c.to_string(),
        delivery_count,
    }
}

fn uval(n: u64) -> Value {
    Value::UnsignedInteger(n)
}

fn taken_in_this_write(prev: &[RowPublication], q: &str, fg: Option<&str>) -> HashSet<MessageId> {
    let mut taken = HashSet::new();
    for plan in prev {
        for (col, id) in &plan.deletes {
            if col == q {
                taken.insert(id.raw());
            }
        }
        for (col, entity, _) in &plan.inserts {
            let Some(row) = (col == QUEUE_META_COLLECTION)
                .then(|| entity.data.as_row())
                .flatten()
            else {
                continue;
            };
            if row_text(row, "kind").as_deref() == Some(KIND_PENDING_LC)
                && row_text(row, "queue").as_deref() == Some(q)
                && fg.is_none_or(|g| row_text(row, "group").as_deref() == Some(g))
            {
                taken.extend(row_u64(row, "message_id"));
            }
        }
    }
    taken
}

#[cfg(test)]
thread_local! {
    pub(super) static POP_READS_THE_QUEUE: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    pub(super) static BEFORE_TAKE: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
fn before_take() {
    if let Some(action) = BEFORE_TAKE.with(|a| a.borrow_mut().take()) {
        action();
    }
}

impl PrimaryQueueStore {
    pub(crate) fn new(runtime: RedDBRuntime) -> Self {
        Self { runtime }
    }

    pub(crate) fn new_txn(&self) -> QueueTxn {
        QueueTxn::with_context(Arc::new(RuntimeQueueBridge {
            runtime: self.runtime.clone(),
        }))
    }

    fn store(&self) -> Arc<UnifiedStore> {
        self.runtime.db().store()
    }

    fn hot(&self) -> &QueueHotIndex {
        self.runtime.queue_hot_index()
    }

    fn capture_meta_cdc(&self, rows: &RowPublication) -> QueueMetaCdcChanges {
        if rows.records.is_some() || self.runtime.primary_replication().is_none() {
            return QueueMetaCdcChanges::default();
        }
        let mut out = QueueMetaCdcChanges::default();
        for (col, eid) in &rows.deletes {
            if col == QUEUE_META_COLLECTION {
                out.deleted.push(*eid);
            }
        }
        for (col, e, _) in &rows.replacements {
            if col == QUEUE_META_COLLECTION {
                out.deleted.push(e.id);
                out.inserted.push(e.clone());
            }
        }
        for (col, e, _) in &rows.inserts {
            if col == QUEUE_META_COLLECTION {
                out.inserted.push(e.clone());
            }
        }
        out
    }

    fn emit_meta_cdc(&self, c: &QueueMetaCdcChanges) -> Result<()> {
        if self.runtime.primary_replication().is_none() {
            return Ok(());
        }
        let mut sent = Ok(());
        if !c.deleted.is_empty() {
            sent = recorded(self.runtime.cdc_emit_batch_no_cache_invalidate(
                ChangeOperation::Delete,
                QUEUE_META_COLLECTION,
                &c.deleted,
                "queue_meta",
            ));
        }
        if !c.inserted.is_empty() {
            sent = sent.and(recorded(self.runtime.cdc_emit_prebuilt_batch(
                ChangeOperation::Insert,
                "queue_meta",
                c.inserted.iter().map(|e| (QUEUE_META_COLLECTION, e, None)),
                false,
            )));
        }
        sent
    }

    fn send_rows(&self, recs: &Option<Arc<QueueRecords>>, cdc: &QueueMetaCdcChanges) -> Result<()> {
        match recs {
            Some(r) => recorded(r.send()),
            None => self.emit_meta_cdc(cdc),
        }
    }

    fn require_pending(&self, did: &str) -> Result<(EntityId, PendingRow)> {
        self.find_pending_by_delivery(did)
            .ok_or_else(|| unknown_delivery(did))
    }

    fn require_queue(&self, q: &str) -> Result<()> {
        bail_if!(
            !self.queue_exists(q),
            QueueStoreError::UnknownQueue(q.to_string())
        );
        Ok(())
    }

    fn subject_eids(
        &self,
        kinds: &[&str],
        q: &str,
        g: Option<&str>,
        mid: Option<MessageId>,
    ) -> Vec<EntityId> {
        kinds
            .iter()
            .flat_map(|k| self.subject_rows(k, q, g, mid))
            .map(|(id, _)| id)
            .collect()
    }

    fn load_cached_config(&self, q: &str) -> impl_queue::QueueRuntimeConfig {
        let store = self.store();
        self.hot()
            .get_or_load_config(q, || impl_queue::load_queue_config(store.as_ref(), q))
    }

    fn publish_direct_rows(
        &self,
        store: &UnifiedStore,
        mut rows: RowPublication,
    ) -> Result<(Option<Arc<QueueRecords>>, QueueMetaCdcChanges)> {
        let recs = self.runtime.queue_records(false);
        rows.records = QueueRecords::log_with_rows(&recs);
        let cdc = self.capture_meta_cdc(&rows);
        store.publish_rows(rows).map_err(queue_error)?;
        Ok((recs, cdc))
    }

    fn delete_meta_best_effort(&self, ids: impl IntoIterator<Item = EntityId>) -> Vec<EntityId> {
        let store = self.store();
        ids.into_iter()
            .filter(|&id| vcs_queue::delete_metadata(store.as_ref(), id).is_ok())
            .collect()
    }

    fn publish_prepared<T: Send + 'static>(
        &self,
        on_err: impl FnOnce(),
        prepare: impl FnOnce(&Self, &UnifiedStore, &[RowPublication]) -> Result<(RowPublication, T)>
            + Send
            + 'static,
    ) -> Result<(T, Option<Arc<QueueRecords>>, QueueMetaCdcChanges)> {
        let adapter = Self::new(self.runtime.clone());
        let recs = self.runtime.queue_records(false);
        let log = QueueRecords::log_with_rows(&recs);
        let published =
            self.store()
                .prepare_and_publish_queue_rows(move |store, prev| {
                    match prepare(&adapter, store, prev) {
                        Ok((mut rows, val)) => {
                            rows.records = log;
                            let cdc = adapter.capture_meta_cdc(&rows);
                            Ok((rows, Ok((val, cdc))))
                        }
                        Err(e) => Ok((RowPublication::default(), Err(e))),
                    }
                });
        match published {
            Ok(Ok((val, cdc))) => Ok((val, recs, cdc)),
            Ok(Err(e)) => Err(e),
            Err(e) => {
                on_err();
                Err(queue_error(e))
            }
        }
    }

    fn finish_work_delete(
        &self,
        q: &str,
        id: MessageId,
        recs: &Option<Arc<QueueRecords>>,
        sent: &mut Result<()>,
    ) {
        if recs.is_none() {
            let next =
                recorded(
                    self.runtime
                        .cdc_emit(ChangeOperation::Delete, q, id, "queue_message"),
                );
            if sent.is_ok() {
                *sent = next;
            }
        }
        impl_queue::forget_queue_message_lock(&self.runtime, q, EntityId::new(id));
    }

    fn change_meta_rows(
        &self,
        removed: &[EntityId],
        added: Option<HashMap<String, Value>>,
    ) -> Result<()> {
        let store = self.store();
        if !self.runtime.queue_autocommit(&store) {
            let del = self.delete_meta_best_effort(removed.iter().copied());
            let _ = self.emit_meta_delete_ids(&del);
            return added.map_or(Ok(()), |f| self.insert_meta_row(f));
        }
        let mut rows = RowPublication::default();
        push_meta_deletes(&mut rows, removed.iter().copied());
        if let Some(fields) = added {
            let row = impl_queue::new_meta_row(store.as_ref(), fields).map_err(queue_error)?;
            rows.inserts
                .push((QUEUE_META_COLLECTION.to_string(), row, None));
        }
        let stored = self.runtime.store_queue_rows(rows).map_err(queue_error)?;
        recorded(stored.send())
    }

    fn sends_meta_rows(&self) -> bool {
        self.runtime.primary_replication().is_some()
            && vcs_queue::runtime(self.store().as_ref()).is_none()
    }

    fn emit_meta_delete_ids(&self, deleted: &[EntityId]) -> Result<()> {
        if deleted.is_empty() || !self.sends_meta_rows() {
            return Ok(());
        }
        self.runtime
            .cdc_emit_batch_no_cache_invalidate(
                ChangeOperation::Delete,
                QUEUE_META_COLLECTION,
                deleted,
                "queue_meta",
            )
            .map_err(queue_error)?;
        Ok(())
    }

    fn emit_meta_insert_id(&self, eid: EntityId) -> Result<()> {
        if !self.sends_meta_rows() {
            return Ok(());
        }
        self.runtime
            .cdc_emit_no_cache_invalidate(
                ChangeOperation::Insert,
                QUEUE_META_COLLECTION,
                eid.raw(),
                "queue_meta",
            )
            .map_err(queue_error)?;
        Ok(())
    }

    fn retire_message_mvcc(&self, txn: &QueueTxn, q: &str, mid: MessageId) -> Result<()> {
        let store = self.store();
        if vcs_queue::runtime(store.as_ref()).is_some() {
            return delete_message_with_state(Some(&self.runtime), store.as_ref(), q, mid);
        }
        txn.record_pending_tombstone(q, mid)?;
        if !txn.has_context() {
            delete_message_with_state(Some(&self.runtime), store.as_ref(), q, mid)?;
        }
        Ok(())
    }

    pub(crate) fn ack_many(&self, txn: &QueueTxn, dids: &[String], fanout: bool) -> Result<()> {
        let store = self.store();
        if !self.publishes_alone() {
            let _pub = store.vault_publication_lock.lock();
            self.prepare_ack_rows(dids, fanout, &[])?;
            for d in dids {
                if fanout {
                    self.retire_for_group(txn, d)?;
                } else {
                    self.ack_pending(txn, d)?;
                }
            }
            return Ok(());
        }
        let dids = dids.to_vec();
        let (pending, recs, cdc) = self.publish_prepared(
            || self.hot().invalidate_all(),
            move |a, _, prev| a.prepare_ack_rows(&dids, fanout, prev),
        )?;
        let mut sent = self.send_rows(&recs, &cdc);
        if !fanout {
            if vcs_queue::runtime(store.as_ref()).is_some() {
                for (_, row) in &pending {
                    self.retire_message_mvcc(txn, &row.queue, row.message_id)?;
                }
            } else {
                for (_, row) in &pending {
                    self.finish_work_delete(&row.queue, row.message_id, &recs, &mut sent);
                }
            }
        }
        sent
    }

    pub(crate) fn ack_batch_by_message_ids(
        &self,
        txn: &QueueTxn,
        q: &str,
        g: &str,
        mids: &[MessageId],
        fanout: bool,
    ) -> Result<()> {
        let store = self.store();
        if !self.hot_index_eligible(q) {
            let _pub = store.vault_publication_lock.lock();
            let mut deliveries = Vec::with_capacity(mids.len());
            for &mid in mids {
                let d = self
                    .find_pending_by_key(q, mid, g)
                    .filter(|_| self.admits(q, mid))
                    .ok_or_else(|| missing_pending(mid))?;
                deliveries.push(d);
            }
            drop(_pub);
            let res = self.ack_many(txn, &deliveries, fanout);
            self.hot().invalidate_queue(q);
            return res;
        }
        let (qo, go, ids) = (q.to_string(), g.to_string(), mids.to_vec());
        let (acked, recs, cdc) = self.publish_prepared(
            || self.hot().invalidate_queue(q),
            move |a, s, prev| a.prepare_ack_rows_by_keys(s, &qo, &go, &ids, fanout, prev),
        )?;
        let mut sent = self.send_rows(&recs, &cdc);
        if !fanout {
            for mid in acked {
                self.finish_work_delete(q, mid, &recs, &mut sent);
            }
        }
        sent
    }

    fn prepare_ack_rows_by_keys(
        &self,
        store: &UnifiedStore,
        q: &str,
        g: &str,
        mids: &[MessageId],
        fanout: bool,
        prev: &[RowPublication],
    ) -> Result<(RowPublication, Vec<MessageId>)> {
        let hot = self.hot();
        self.ensure_pending_seeded(q);
        let mut seen = HashSet::with_capacity(mids.len());
        let mut targets = Vec::with_capacity(mids.len());
        for &mid in mids {
            bail_if!(
                mids.len() > 1 && !seen.insert(mid),
                unknown_delivery(format!("duplicate delivery for message: {mid}"))
            );
            let target = match hot.resolve_ack_by_key(store, q, g, mid) {
                Some(Some(hit)) => hit,
                hit_state => {
                    let migrated = if matches!(hit_state, Some(None)) {
                        Some(
                            self.migrate_legacy_pending(q, mid, g)
                                .ok_or_else(|| missing_pending(mid))?,
                        )
                    } else {
                        None
                    };
                    hot.invalidate_pending(q);
                    self.ensure_pending_seeded(q);
                    match hot.resolve_ack_by_key(store, q, g, mid) {
                        Some(Some(hit)) => hit,
                        _ => match migrated {
                            Some((eid, row)) => HotAckTarget {
                                entry: row.into_hot(eid),
                                work_meta_deletes: vec![eid],
                                fanout_attempts_deletes: Vec::new(),
                            },
                            None => return Err(missing_pending(mid)),
                        },
                    }
                }
            };
            bail_if!(
                store.get(q, EntityId::new(mid)).is_none(),
                missing_pending(mid)
            );
            targets.push(target);
        }

        let mut rows = RowPublication::default();
        let (mut acked_hot, mut acked_ids, mut fanout_del) = (
            Vec::with_capacity(targets.len()),
            Vec::with_capacity(targets.len()),
            Vec::new(),
        );
        for target in targets {
            let mid = target.entry.message_id;
            push_hot_ack_deletes(&mut rows, &target, q, fanout);
            if fanout {
                fanout_del.push(target.entry);
            } else {
                acked_hot.push((target.entry, None));
            }
            acked_ids.push(mid);
        }
        let fanout_plan = fanout.then(|| {
            self.plan_and_emit_fanout_ack_rows(store, q, g, &acked_ids, fanout_del, prev, &mut rows)
        });
        Self::check_no_overlap(&rows.deletes, prev)?;
        if let Some(plan) = fanout_plan {
            self.apply_fanout_hot_plan(q, g, plan);
        } else {
            hot.record_acked(q, &acked_hot, false);
        }
        Ok((rows, acked_ids))
    }

    fn collect_previous_meta_eids(
        prev: &[RowPublication],
    ) -> (HashSet<EntityId>, HashSet<EntityId>) {
        let (mut ins, mut del) = (HashSet::new(), HashSet::new());
        for p in prev {
            for (c, e, _) in &p.inserts {
                if c == QUEUE_META_COLLECTION {
                    ins.insert(e.id);
                }
            }
            for (c, e, _) in &p.replacements {
                if c == QUEUE_META_COLLECTION {
                    ins.insert(e.id);
                    del.insert(e.id);
                }
            }
            for (c, id) in &p.deletes {
                if c == QUEUE_META_COLLECTION {
                    del.insert(*id);
                }
            }
        }
        (ins, del)
    }

    fn plan_and_emit_fanout_ack_rows(
        &self,
        store: &UnifiedStore,
        q: &str,
        g: &str,
        acked_ids: &[MessageId],
        removed: Vec<HotPendingEntry>,
        prev: &[RowPublication],
        rows: &mut RowPublication,
    ) -> FanoutHotApply {
        let hot = self.hot();
        self.ensure_ready_seeded(q);
        self.ensure_pending_seeded(q);
        let (prev_ins, prev_del) = Self::collect_previous_meta_eids(prev);
        if let Some(plan) = hot.plan_fanout_ack_watermark(q, g, acked_ids, &prev_ins, &prev_del) {
            push_meta_deletes(rows, plan.delete_meta_eids);
            let new_watermark_eid = plan
                .new_watermark
                .map(|(pos, id)| push_meta_insert(store, rows, group_offset_fields(q, g, pos, id)));
            let residual_acked = push_acked_rows(store, rows, q, g, &plan.residual_acked_ids);
            FanoutHotApply {
                removed_deliveries: removed,
                new_watermark: plan.new_watermark,
                new_watermark_eid,
                deferred_delete_eids: plan.deferred_delete_eids,
                absorbed_acked_ids: plan.absorbed_acked_ids,
                residual_acked,
            }
        } else {
            let residual_acked = push_acked_rows(store, rows, q, g, acked_ids);
            FanoutHotApply {
                removed_deliveries: removed,
                residual_acked,
                ..Default::default()
            }
        }
    }

    fn apply_fanout_hot_plan(&self, q: &str, g: &str, p: FanoutHotApply) {
        self.hot().apply_fanout_watermark_ack(
            q,
            g,
            &p.removed_deliveries,
            p.new_watermark,
            p.new_watermark_eid,
            &p.deferred_delete_eids,
            &p.absorbed_acked_ids,
            &p.residual_acked,
        );
    }

    fn check_no_overlap(deletes: &[(String, EntityId)], prev: &[RowPublication]) -> Result<()> {
        if !prev.is_empty() && !deletes.is_empty() {
            let prior: HashSet<(&str, EntityId)> = prev
                .iter()
                .flat_map(|p| p.deletes.iter().map(|(c, id)| (c.as_str(), *id)))
                .collect();
            bail_if!(
                deletes
                    .iter()
                    .any(|(c, id)| prior.contains(&(c.as_str(), *id))),
                unknown_delivery("delivery already acknowledged in this publication")
            );
        }
        Ok(())
    }

    fn prepare_ack_rows(
        &self,
        dids: &[String],
        fanout: bool,
        prev: &[RowPublication],
    ) -> Result<(RowPublication, Vec<(EntityId, PendingRow)>)> {
        let (store, hot) = (self.store(), self.hot());
        let mut seen = HashSet::with_capacity(dids.len());
        let mut rows = RowPublication::default();
        let mut pending = Vec::with_capacity(dids.len());
        let mut hot_updates: HashMap<String, Vec<(HotPendingEntry, Option<EntityId>)>> =
            HashMap::new();
        let mut fanout_batches: HashMap<(String, String), (Vec<MessageId>, Vec<HotPendingEntry>)> =
            HashMap::new();

        for d in dids {
            bail_if!(
                dids.len() > 1 && !seen.insert(d),
                unknown_delivery(format!("duplicate delivery: {d}"))
            );
            if let Some(target) = hot.resolve_ack_by_delivery(store.as_ref(), d) {
                if self.hot_index_eligible(&target.entry.queue)
                    && store
                        .get(&target.entry.queue, EntityId::new(target.entry.message_id))
                        .is_some()
                {
                    let eid = target.entry.entity_id;
                    let row = PendingRow::from_hot(&target.entry);
                    push_hot_ack_deletes(&mut rows, &target, &row.queue, fanout);
                    if fanout {
                        let b = fanout_batches
                            .entry((row.queue.clone(), row.group.clone()))
                            .or_default();
                        b.0.push(row.message_id);
                        b.1.push(target.entry);
                    } else {
                        hot_updates
                            .entry(row.queue.clone())
                            .or_default()
                            .push((target.entry, None));
                    }
                    pending.push((eid, row));
                    continue;
                }
            }
            let (pid, row) = self.require_pending(d)?;
            if fanout {
                push_meta_deletes(&mut rows, [pid]);
                push_meta_deletes(
                    &mut rows,
                    self.attempts_rows(&row.queue, row.message_id, &row.group),
                );
                push_meta_insert(
                    &store,
                    &mut rows,
                    acked_fields(&row.queue, &row.group, row.message_id),
                );
            } else {
                rows.deletes
                    .push((row.queue.clone(), EntityId::new(row.message_id)));
                push_meta_deletes(
                    &mut rows,
                    self.subject_eids(
                        &ALL_MESSAGE_META_KINDS,
                        &row.queue,
                        None,
                        Some(row.message_id),
                    ),
                );
            }
            hot.invalidate_queue(&row.queue);
            pending.push((pid, row));
        }
        let fanout_plans: Vec<_> = fanout_batches
            .into_iter()
            .map(|((q, g), (mids, del))| {
                let p = self.plan_and_emit_fanout_ack_rows(
                    store.as_ref(),
                    &q,
                    &g,
                    &mids,
                    del,
                    prev,
                    &mut rows,
                );
                (q, g, p)
            })
            .collect();
        Self::check_no_overlap(&rows.deletes, prev)?;
        for (q, g, p) in fanout_plans {
            self.apply_fanout_hot_plan(&q, &g, p);
        }
        for (q, entries) in hot_updates {
            hot.record_acked(&q, &entries, false);
        }
        Ok((rows, pending))
    }

    fn prepare_deadline_refresh(
        &self,
        did: &str,
        deadline: Instant,
        prev: &[RowPublication],
    ) -> Result<(RowPublication, String)> {
        let (pid, pending) = self.require_pending(did)?;
        let target = (QUEUE_META_COLLECTION.to_string(), pid);
        bail_if!(
            prev.iter().any(|p| p.deletes.contains(&target)),
            unknown_delivery(did)
        );
        let mut rows = RowPublication::default();
        rows.deletes.push(target);
        let q = pending.queue.clone();
        push_meta_insert(&self.store(), &mut rows, pending_fields(pending, deadline));
        Ok((rows, q))
    }

    fn hot_index_eligible(&self, q: &str) -> bool {
        let store = self.store();
        self.publishes_alone()
            && !self.runtime.is_rls_enabled(q)
            && super::impl_core::capture_current_snapshot().is_none_or(|s| s.branch.is_none())
            && vcs_queue::runtime(store.as_ref()).is_none()
    }

    fn ensure_pending_seeded(&self, q: &str) {
        let hot = self.hot();
        if hot.is_pending_seeded(q) {
            return;
        }
        let store = self.store();
        let _pub = store.vault_publication_lock.lock();
        if hot.is_pending_seeded(q) {
            return;
        }
        let mut seed = PendingSeed::default();
        if store.config().resident_memory_bytes_max.is_some() && store.pager().is_some() {
            let kinds = [
                KIND_PENDING_LC,
                KIND_ACKED_LC,
                KIND_GROUP_OFFSET_LC,
                KIND_ATTEMPTS_LC,
                KIND_PENDING_LEGACY,
                "queue_retry",
            ];
            for kind in kinds {
                for (eid, row) in self.subject_rows(kind, q, None, None) {
                    ingest_pending_seed_row(&mut seed, kind, eid, &row);
                }
            }
        } else {
            for (eid, row) in self.meta_rows(|r| row_text(r, "queue").as_deref() == Some(q)) {
                if let Some(kind) = row_text(&row, "kind") {
                    ingest_pending_seed_row(&mut seed, &kind, eid, &row);
                }
            }
        }
        self.drop_finished_acks_later(q, &mut seed);
        hot.seed_pending(q, seed);
    }

    fn drop_finished_acks_later(&self, q: &str, seed: &mut PendingSeed) {
        if seed.acked_by_group.is_empty() || seed.group_offsets.is_empty() {
            return;
        }
        let store = self.store();
        let mut progress: HashMap<String, (u64, MessageId)> = HashMap::new();
        for (g, pos, mid, _) in &seed.group_offsets {
            let last = progress.entry(g.clone()).or_default();
            *last = (*last).max((*pos, *mid));
        }
        let offsets = &mut seed.group_offsets;
        seed.acked_by_group.retain(|(g, mid, row)| {
            let Some(&last) = progress.get(g) else {
                return true;
            };
            let pos = store
                .get(q, EntityId::new(*mid))
                .and_then(|m| match m.kind {
                    EntityKind::QueueMessage { position, .. } => Some(position),
                    _ => None,
                });
            let finished = pos.is_some_and(|p| (p, *mid) <= last);
            if finished {
                offsets.push((g.clone(), last.0, last.1, *row));
            }
            !finished
        });
    }

    fn ensure_ready_seeded(&self, q: &str) {
        let (store, hot) = (self.store(), self.hot());
        if hot.is_ready_seeded(store.as_ref(), q) {
            return;
        }
        let _pub = store.vault_publication_lock.lock();
        if hot.is_ready_seeded(store.as_ref(), q) {
            return;
        }
        let (msgs, leaving) = self.committed_messages(q);
        let ordered: Vec<_> = msgs.into_iter().map(|m| (m.id.raw(), m.position)).collect();
        let has = !ordered.is_empty();
        hot.seed_ready(q, ordered, true, has, has, leaving);
    }

    fn prepare_pending_read_rows(
        &self,
        q: &str,
        mids: &[MessageId],
        g: &str,
        c: &str,
        deadline: Instant,
        count_attempt: bool,
    ) -> (RowPublication, Vec<(DeliveryId, u32)>) {
        let (store, deadline_ns) = (self.store(), instant_to_unix_ns(deadline));
        let (mut rows, mut dels) = (RowPublication::default(), Vec::with_capacity(mids.len()));
        for &mid in mids {
            let existing = self.find_pending_entry_by_key(q, mid, g);
            let delivery = existing
                .as_ref()
                .map(|(_, r)| r.delivery_id.clone())
                .unwrap_or_else(new_delivery_id);
            if let Some((id, _)) = existing {
                push_meta_deletes(&mut rows, [id]);
            }
            let (attempts, write_att) = if count_attempt {
                let old_att = self.attempts_rows(q, mid, g);
                let prior = self.read_attempts(q, mid, g);
                let needs = prior > 0 || !old_att.is_empty();
                if needs {
                    push_meta_deletes(&mut rows, old_att);
                }
                (prior.saturating_add(1), needs)
            } else {
                (1, false)
            };
            push_meta_insert(
                &store,
                &mut rows,
                pending_row_fields(
                    q,
                    g,
                    mid,
                    &delivery,
                    c,
                    deadline_ns,
                    count_attempt.then_some(attempts),
                ),
            );
            if write_att {
                push_meta_insert(&store, &mut rows, attempts_fields(q, g, mid, attempts));
            }
            dels.push((delivery, attempts));
        }
        (rows, dels)
    }

    fn publish_volatile_work_acks(
        &self,
        store: &UnifiedStore,
        q: &str,
        ids: &[MessageId],
    ) -> Result<()> {
        let recs = self.runtime.queue_records(false);
        store
            .publish_queue_rows(RowPublication {
                deletes: ids
                    .iter()
                    .map(|&id| (q.to_string(), EntityId::new(id)))
                    .collect(),
                records: QueueRecords::log_with_rows(&recs),
                ..Default::default()
            })
            .map_err(queue_error)?;
        self.hot().volatile().commit_ack_by_keys(q, ids);
        let mut sent = self.send_rows(&recs, &QueueMetaCdcChanges::default());
        for &id in ids {
            self.finish_work_delete(q, id, &recs, &mut sent);
        }
        sent
    }

    pub(crate) fn ack_volatile_batch(&self, q: &str, g: &str, mids: &[MessageId]) -> Result<()> {
        let store = self.store();
        self.hot()
            .volatile()
            .validate_ack_by_keys(q, g, mids, now_unix_ns())?;
        ensure_messages_exist(&store, q, mids)?;
        self.publish_volatile_work_acks(&store, q, mids)
    }

    fn ack_volatile_one(
        &self,
        q: &str,
        did: &str,
        fanout: bool,
    ) -> Result<Option<VolatileLeaseSnapshot>> {
        let (store, vol, now) = (self.store(), self.hot().volatile(), now_unix_ns());
        let lease = if fanout {
            vol.fanout_resolve_delivery(q, did, now)
        } else {
            vol.resolve_delivery(q, did, now)
        };
        let Some(lease) = lease else {
            return Ok(None);
        };
        let mid = lease.message_id;
        if store.get(q, EntityId::new(mid)).is_none() {
            if fanout {
                vol.fanout_commit_ack_by_keys(q, &lease.group, &[mid]);
            } else {
                vol.commit_ack_by_keys(q, &[mid]);
            }
            return Err(unknown_delivery(did));
        }
        if fanout {
            self.ack_volatile_fanout_batch(q, &lease.group, &[mid])?;
        } else {
            self.publish_volatile_work_acks(&store, q, &[mid])?;
        }
        Ok(Some(lease))
    }

    pub(crate) fn ack_volatile_delivery(
        &self,
        q: &str,
        did: &str,
    ) -> Result<Option<VolatileLeaseSnapshot>> {
        self.ack_volatile_one(q, did, false)
    }

    pub(crate) fn ack_volatile_fanout_batch(
        &self,
        q: &str,
        g: &str,
        mids: &[MessageId],
    ) -> Result<()> {
        let (store, vol) = (self.store(), self.hot().volatile());
        vol.fanout_validate_ack_by_keys(q, g, mids, now_unix_ns())?;
        ensure_messages_exist(&store, q, mids)?;
        let (a, qo, go, ids) = (
            Self::new(self.runtime.clone()),
            q.to_string(),
            g.to_string(),
            mids.to_vec(),
        );
        let recs = self.runtime.queue_records(false);
        let log = QueueRecords::log_with_rows(&recs);
        let pub_res = store.prepare_queue_rows_with_discard(move |s, prev, discard| {
            let mut rows = RowPublication {
                records: log,
                ..Default::default()
            };
            let plan =
                a.plan_and_emit_fanout_ack_rows(s, &qo, &go, &ids, Vec::new(), prev, &mut rows);
            if let Err(err) = Self::check_no_overlap(&rows.deletes, prev) {
                return Ok((RowPublication::default(), Err(err)));
            }
            a.apply_fanout_hot_plan(&qo, &go, plan);
            let cdc = a.capture_meta_cdc(&rows);
            *discard = Some(Box::new(move || a.hot().reload_pending(&qo)));
            Ok((rows, Ok(cdc)))
        });
        match pub_res {
            Ok(Ok(cdc)) => {
                vol.fanout_commit_ack_by_keys(q, g, mids);
                self.send_rows(&recs, &cdc)
            }
            Ok(Err(e)) => Err(e),
            Err(e) => Err(queue_error(e)),
        }
    }

    pub(crate) fn ack_volatile_fanout_delivery(
        &self,
        q: &str,
        did: &str,
    ) -> Result<Option<VolatileLeaseSnapshot>> {
        self.ack_volatile_one(q, did, true)
    }

    fn ensure_dlq(&self, target: &str) -> Result<()> {
        if self.store().get_collection(target).is_none()
            && super::ddl::polymorphic_resolver::create_if_missing(
                &self.runtime.db(),
                target,
                crate::catalog::CollectionModel::Queue,
            )
            .map_err(queue_error)?
        {
            queue_storage_index::prepare_queue(&self.runtime, target).map_err(queue_error)?;
        }
        Ok(())
    }

    pub(super) fn retire_exhausted(
        &self,
        q: &str,
        g: &str,
        mid: MessageId,
        did: &str,
        volatile: bool,
        fanout: bool,
        target: Option<&str>,
    ) -> Result<()> {
        let (store, hot) = (self.store(), self.hot());
        let fence = store.vault_publication_lock.lock();
        if volatile {
            let (vol, now) = (hot.volatile(), now_unix_ns());
            let lease = if fanout {
                vol.fanout_resolve_delivery(q, did, now)
            } else {
                vol.resolve_delivery(q, did, now)
            };
            bail_if!(
                !lease.is_some_and(|l| l.message_id == mid && l.group == g),
                unknown_delivery(did)
            );
        }
        let (mut pushed, mut resv, mut dest) = (None, None, None);
        if let Some(dst) = target {
            self.ensure_dlq(dst)?;
            let payload = self
                .read_message(q, mid)
                .ok_or_else(|| unknown_delivery(did))?;
            let key = self.read_ordering_key(q, mid);
            let cfg = impl_queue::load_queue_config(&store, dst);
            bail_if!(
                cfg.priority && key.is_some(),
                queue_error("ordering keys are not supported on priority queues")
            );
            let side = reddb_rql::ast::QueueSide::Right;
            let mut p = self
                .runtime
                .prepare_queue_push(&store, dst, &cfg, side, payload, None)
                .map_err(queue_error)?;
            p.entity.id = store.next_entity_id();
            let meta = (cfg.ttl_ms.is_some() || key.is_some())
                .then(|| impl_queue::queue_message_metadata(cfg.ttl_ms, None, key.as_deref()));
            pushed = Some((dst, p.position, p.entity.id.raw(), key.is_some()));
            resv = Some((p.guard, p.admission));
            dest = Some((dst.to_owned(), p.entity, meta));
        }
        let mut plan = None;
        let mut rows = if volatile {
            let mut rows = RowPublication::default();
            if fanout {
                plan = Some(self.plan_and_emit_fanout_ack_rows(
                    &store,
                    q,
                    g,
                    &[mid],
                    Vec::new(),
                    &[],
                    &mut rows,
                ));
            } else {
                rows.deletes.push((q.to_owned(), EntityId::new(mid)));
            }
            rows
        } else {
            self.prepare_ack_rows(&[did.to_owned()], fanout, &[])?.0
        };
        if let Some(ins) = dest {
            rows.inserts.push(ins);
        }
        if let Err(e) = self.runtime.publish_queue_retirement(rows) {
            if !volatile {
                hot.invalidate_queue(q);
            }
            return Err(queue_error(e));
        }
        if let Some(plan) = plan {
            self.apply_fanout_hot_plan(q, g, plan);
            hot.volatile().fanout_commit_ack_by_keys(q, g, &[mid]);
        } else if volatile {
            hot.volatile().commit_ack_by_keys(q, &[mid]);
            hot.remove_ready_id(q, mid);
        }
        if !fanout {
            impl_queue::forget_queue_message_lock(&self.runtime, q, EntityId::new(mid));
        }
        if let Some((dst, pos, id, keyed)) = pushed {
            hot.record_pushed(dst, &[(pos, id)], false, keyed);
            self.runtime.invalidate_queue_result_cache(dst);
        }
        drop(resv);
        drop(fence);
        if let Some(dst) = target {
            self.runtime
                .record_queue_wake(&impl_queue::queue_wait_scope(), dst);
        }
        if self.runtime.primary_replication().is_some() {
            if let Err(error) = self.runtime.publish_ready_outboxes_fast() {
                tracing::warn!(error = %error, "a stored queue change is not in the replication log yet");
            }
        }
        Ok(())
    }

    pub(crate) fn seek_group_offset(
        &self,
        q: &str,
        g: &str,
        target: reddb_rql::ast::QueueGroupSeekTarget,
    ) -> Result<GroupSeekOutcome> {
        use reddb_rql::ast::QueueGroupSeekTarget as T;
        bail_if!(
            self.runtime.current_xid().is_some(),
            queue_error(
                "QUEUE GROUP SEEK is autocommit-only: explicit BEGIN/ROLLBACK transactions are not supported for FANOUT consumer-group progress"
            )
        );
        let store = self.store();
        let _pub = store.vault_publication_lock.lock();
        let ordered = self.list_queue_messages(q);
        let total = ordered.len();
        let (wm, committed_offset, lag) = match target {
            T::Earliest | T::Offset(0) | T::Position(0) => (None, 0u64, total as u64),
            T::Offset(n) if (n as usize) < total => {
                let m = &ordered[(n as usize) - 1];
                (
                    Some((m.position, m.id.raw())),
                    n,
                    (total as u64).saturating_sub(n),
                )
            }
            T::Latest | T::Offset(_) => (
                ordered.last().map(|m| (m.position, m.id.raw())),
                total as u64,
                0,
            ),
            T::Position(pos) => {
                let idx = ordered.partition_point(|m| m.position < pos);
                (
                    Some((pos.saturating_sub(1), u64::MAX)),
                    idx as u64,
                    (total - idx) as u64,
                )
            }
        };
        let kinds = [
            KIND_PENDING_LC,
            KIND_PENDING_LEGACY,
            KIND_ACKED_LC,
            KIND_ATTEMPTS_LC,
            KIND_GROUP_OFFSET_LC,
        ];
        let mut old = self.subject_eids(&kinds, q, Some(g), None);
        sort_dedup(&mut old);
        let outcome = GroupSeekOutcome {
            committed_position: wm.map_or(0, |(p, _)| p),
            committed_offset,
            lag,
        };
        if !self.hot_index_eligible(q) {
            let del = self.delete_meta_best_effort(old);
            let ins = wm
                .map(|(p, id)| self.insert_meta_row_raw(group_offset_fields(q, g, p, id)))
                .transpose()?;
            self.hot().invalidate_pending(q);
            drop(_pub);
            self.emit_meta_delete_ids(&del)?;
            if let Some(eid) = ins {
                self.emit_meta_insert_id(eid)?;
            }
            return Ok(outcome);
        }
        let mut rows = RowPublication::default();
        push_meta_deletes(&mut rows, old);
        let new_wm_eid =
            wm.map(|(p, id)| push_meta_insert(&store, &mut rows, group_offset_fields(q, g, p, id)));
        let (recs, cdc) = self.publish_direct_rows(&store, rows)?;
        self.hot().apply_group_seek(q, g, wm, new_wm_eid);
        drop(_pub);
        self.send_rows(&recs, &cdc)?;
        Ok(outcome)
    }

    pub(crate) fn is_fanout_queue(&self, q: &str) -> bool {
        impl_queue::load_queue_config(self.store().as_ref(), q).mode == QueueMode::Fanout
    }

    pub(crate) fn resolve_fanout_ack_group(
        &self,
        q: &str,
        g: &str,
        did: Option<&str>,
    ) -> Option<String> {
        if !g.is_empty() {
            return Some(g.to_string());
        }
        let did = did?;
        let hot = self.hot();
        if let Some(l) = hot
            .volatile()
            .fanout_resolve_delivery(q, did, now_unix_ns())
        {
            return Some(l.group);
        }
        if let Some(h) = hot
            .resolve_ack_by_delivery(self.store().as_ref(), did)
            .filter(|h| h.entry.queue == q)
        {
            return Some(h.entry.group);
        }
        self.find_pending_by_delivery(did)
            .filter(|(_, r)| r.queue == q)
            .map(|(_, r)| r.group)
    }

    pub(crate) fn snapshot_fanout_group_durable_state(
        &self,
        q: &str,
        g: &str,
    ) -> FanoutGroupDurableState {
        let mut residual_acked_ids = self.acked_message_ids(q, g);
        sort_dedup(&mut residual_acked_ids);
        FanoutGroupDurableState {
            watermark: self.group_offset_watermark(q, g),
            residual_acked_ids,
        }
    }

    pub(crate) fn apply_replicated_fanout_group_state(
        &self,
        q: &str,
        g: &str,
        incoming: &FanoutGroupDurableState,
        allow_regression: bool,
    ) -> Result<()> {
        let store = self.store();
        let _pub = store.vault_publication_lock.lock();
        let created = store.get_collection(QUEUE_META_COLLECTION).is_none();
        let _ = store.get_or_create_collection(QUEUE_META_COLLECTION);
        if created {
            let _ = queue_storage_index::prepare_meta_store(store.as_ref());
        }
        let cur = self.snapshot_fanout_group_durable_state(q, g);
        let (wm, mut acked) = if allow_regression {
            (incoming.watermark, incoming.residual_acked_ids.clone())
        } else {
            let wm = match (cur.watermark, incoming.watermark) {
                (Some(a), Some(b)) => Some(a.max(b)),
                (a, b) => a.or(b),
            };
            let mut ids = incoming.residual_acked_ids.clone();
            if incoming.watermark < cur.watermark {
                ids.extend_from_slice(&cur.residual_acked_ids);
            }
            (wm, ids)
        };
        sort_dedup(&mut acked);
        let acked_set: HashSet<u64> = acked.iter().copied().collect();
        let mut old = self.subject_eids(&[KIND_GROUP_OFFSET_LC, KIND_ACKED_LC], q, Some(g), None);
        for kind in [KIND_PENDING_LC, KIND_PENDING_LEGACY, KIND_ATTEMPTS_LC] {
            for (eid, row) in self.subject_rows(kind, q, Some(g), None) {
                if allow_regression
                    || row_u64(&row, "message_id").is_some_and(|mid| {
                        wm.is_some_and(|(_, wid)| wid != u64::MAX && mid <= wid)
                            || acked_set.contains(&mid)
                    })
                {
                    old.push(eid);
                }
            }
        }
        sort_dedup(&mut old);
        let mut rows = RowPublication::default();
        push_meta_deletes(&mut rows, old);
        if let Some((pos, id)) = wm {
            push_meta_insert(&store, &mut rows, group_offset_fields(q, g, pos, id));
        }
        push_acked_rows(&store, &mut rows, q, g, &acked);
        store.publish_rows(rows).map_err(queue_error)?;
        let hot = self.hot();
        hot.invalidate_pending(q);
        hot.volatile().invalidate_fanout_group(q, g);
        Ok(())
    }

    pub(crate) fn try_group_read_batched(
        &self,
        q: &str,
        g: &str,
        c: &str,
        count: usize,
    ) -> Result<Option<Vec<DeliveredMessage>>> {
        if count == 0 || count > 256 || !self.hot_index_eligible(q) {
            return Ok(None);
        }
        let cfg = self.load_cached_config(q);
        if cfg.lease_durability == QueueLeaseDurability::Volatile {
            if let Some(d) =
                self.try_group_read_volatile(q, g, c, count, &cfg, cfg.mode == QueueMode::Fanout)?
            {
                return Ok(Some(d));
            }
        }
        let snap = execution_context::snapshot_bundle();
        let (qo, go, co) = (q.to_string(), g.to_string(), c.to_string());
        let (delivered, recs, cdc) = self.publish_prepared(
            || self.hot().invalidate_queue(q),
            move |a, _, prev| {
                execution_context::with_snapshot_bundle(&snap, || {
                    a.prepare_group_read(&qo, &go, &co, count, prev)
                })
            },
        )?;
        let _ = self.send_rows(&recs, &cdc);
        if let Some((mode, msgs)) = delivered {
            if !msgs.is_empty() {
                self.runtime.queue_telemetry().record_delivered(
                    q,
                    g,
                    mode.as_str(),
                    msgs.len() as u64,
                );
            }
            return Ok(Some(msgs));
        }
        Ok(None)
    }

    fn ensure_volatile_seeded(&self, q: &str) {
        let (store, vol) = (self.store(), self.hot().volatile());
        if vol.is_seeded(store.as_ref(), q) {
            return;
        }
        let _pub = store.vault_publication_lock.lock();
        if vol.is_seeded(store.as_ref(), q) {
            return;
        }
        let pending: HashSet<MessageId> = self.pending_message_ids(q, None).into_iter().collect();
        let ordered: Vec<_> = self
            .committed_messages(q)
            .0
            .into_iter()
            .filter(|m| !pending.contains(&m.id.raw()))
            .map(|m| (m.id.raw(), m.position))
            .collect();
        let has = !ordered.is_empty();
        vol.seed_queue(q, ordered, has, has);
    }

    fn inspect_read_candidate(
        &self,
        store: &UnifiedStore,
        q: &str,
        mid: MessageId,
        snap: Option<&super::impl_core::SnapshotContext>,
        flags: (bool, bool),
        now_ns: u64,
    ) -> ReadCandidate {
        let (has_delayed, has_keys) = flags;
        let eid = EntityId::new(mid);
        let entity = match store.try_get(q, eid, usize::MAX) {
            Ok(Some(e)) => e,
            Ok(None) => return ReadCandidate::Gone,
            Err(e) => {
                vcs_queue::record_error(e);
                return ReadCandidate::ReadError;
            }
        };
        if !execution_context::entity_visible_with_context(snap, &entity)
            || self.runtime.queue_message_is_leaving(entity.xmax)
        {
            return ReadCandidate::Skip;
        }
        let (payload, max_att) = match entity.data {
            EntityData::QueueMessage(d) if !d.acked => (d.payload, d.max_attempts),
            _ => return ReadCandidate::Gone,
        };
        if has_delayed || has_keys {
            if let Some(md) = store.get_metadata(q, eid) {
                if has_delayed {
                    let at = match md.get("_available_at_ns") {
                        Some(MetadataValue::Timestamp(t)) => Some(*t),
                        Some(MetadataValue::Int(i)) if *i >= 0 => Some(*i as u64),
                        _ => None,
                    };
                    if at.is_some_and(|t| t > now_ns) {
                        return ReadCandidate::Skip;
                    }
                }
                if has_keys && md.get("_ordering_key").is_some() {
                    return ReadCandidate::OrderingKey;
                }
            }
        }
        ReadCandidate::Ready(payload, max_att)
    }

    fn try_group_read_volatile(
        &self,
        q: &str,
        g: &str,
        c: &str,
        count: usize,
        cfg: &impl_queue::QueueRuntimeConfig,
        fanout: bool,
    ) -> Result<Option<Vec<DeliveredMessage>>> {
        let (store, hot, now_ns) = (self.store(), self.hot(), now_unix_ns());
        let vol = hot.volatile();
        if fanout {
            self.ensure_pending_seeded(q);
            self.ensure_ready_seeded(q);
            if hot.has_legacy_pending(q) {
                return Ok(None);
            }
        } else {
            self.ensure_volatile_seeded(q);
            self.ensure_pending_seeded(q);
        }
        if hot.has_expired_deadline(q, now_ns).unwrap_or(true) {
            self.reclaim_expired(&self.new_txn(), q, Instant::now())?;
            if fanout {
                self.ensure_pending_seeded(q);
            }
        }
        let dl_ns = now_ns.saturating_add(cfg.lock_deadline_ms.saturating_mul(1_000_000));
        let snap = execution_context::capture_current_snapshot();
        let (mut msgs, mut out, mut pb) = (
            Vec::with_capacity(count),
            Vec::with_capacity(count),
            Vec::new(),
        );
        let rel = |cls: &[VolatileLeaseSnapshot]| {
            for cl in cls {
                if fanout {
                    vol.fanout_release_unconsumed(q, g, cl);
                } else {
                    vol.release_unconsumed_claim(q, cl, true);
                }
            }
        };
        let (mut lim, mut at_end) = (count.saturating_mul(2).max(count), false);

        'search: while msgs.len() < count {
            let claimed = if fanout {
                vol.fanout_claim_with(q, g, c, now_ns, dl_ns, |active| {
                    let (items, d, k, r) =
                        hot.select_fanout_candidates_with_positions(q, g, active, lim)?;
                    Some((items, (d, k, r)))
                })
                .map(|(cls, (d, k, r))| {
                    at_end = r;
                    (cls, (d, k), lim)
                })
            } else {
                let want = (count - msgs.len()).max(pb.len().min(READ_PAGE_MAX));
                let claim = || vol.claim_batch(q, g, c, want, now_ns, dl_ns);
                let mut batch = claim();
                if msgs.is_empty()
                    && pb.is_empty()
                    && batch
                        .as_ref()
                        .is_some_and(|b| b.claims.is_empty() && b.truncated)
                {
                    vol.invalidate_queue(q);
                    self.ensure_volatile_seeded(q);
                    batch = claim();
                }
                batch.map(|b| (b.claims, (b.has_delayed, b.has_ordering_keys), want))
            };
            let Some((claims, flags, stop)) = claimed else {
                if msgs.is_empty() {
                    rel(&pb);
                    return Ok(None);
                }
                break;
            };
            for (idx, cl) in claims.iter().enumerate() {
                if msgs.len() >= count {
                    pb.extend_from_slice(&claims[idx..]);
                    break;
                }
                let cand = self.inspect_read_candidate(
                    &store,
                    q,
                    cl.message_id,
                    snap.as_ref(),
                    flags,
                    now_ns,
                );
                let (payload, max_att) = match cand {
                    ReadCandidate::Ready(p, m) => (p, m),
                    ReadCandidate::Gone => {
                        if fanout {
                            vol.fanout_release_unconsumed(q, g, cl);
                            hot.remove_ready_id(q, cl.message_id);
                        } else {
                            vol.release_unconsumed_claim(q, cl, false);
                        }
                        continue;
                    }
                    ReadCandidate::Skip => {
                        pb.push(cl.clone());
                        continue;
                    }
                    ReadCandidate::ReadError => {
                        rel(&claims[idx..]);
                        rel(&pb);
                        return Ok(None);
                    }
                    ReadCandidate::OrderingKey => {
                        rel(&claims[idx..]);
                        if msgs.is_empty() {
                            rel(&pb);
                            return Ok(None);
                        }
                        break 'search;
                    }
                };
                if cl.attempts > max_att {
                    let dlq = cfg.dlq.as_deref();
                    if let Err(e) = self.retire_exhausted(
                        q,
                        g,
                        cl.message_id,
                        &cl.delivery_id,
                        true,
                        fanout,
                        dlq,
                    ) {
                        for s in [&claims[..], &pb, &out] {
                            rel(s);
                        }
                        return Err(e);
                    }
                    continue;
                }
                msgs.push(delivered(
                    cl.delivery_id.clone(),
                    cl.message_id,
                    payload,
                    c,
                    cl.attempts,
                ));
                out.push(cl.clone());
            }
            if claims.len() < stop {
                break;
            }
            if fanout {
                lim = lim.saturating_mul(2).min(READ_PAGE_MAX.max(lim));
            }
        }
        rel(&pb);
        if fanout && msgs.is_empty() && at_end {
            return Ok(None);
        }
        if !msgs.is_empty() {
            let n = msgs.len() as u64;
            self.runtime
                .queue_telemetry()
                .record_delivered(q, g, cfg.mode.as_str(), n);
        }
        Ok(Some(msgs))
    }

    fn prepare_group_read(
        &self,
        q: &str,
        g: &str,
        c: &str,
        count: usize,
        prev: &[RowPublication],
    ) -> Result<(RowPublication, Option<(QueueMode, Vec<DeliveredMessage>)>)> {
        let (store, hot, now) = (self.store(), self.hot(), Instant::now());
        self.ensure_pending_seeded(q);
        self.ensure_ready_seeded(q);
        if hot
            .has_expired_deadline(q, instant_to_unix_ns(now))
            .unwrap_or(true)
            || hot.has_legacy_pending(q)
        {
            return Ok((RowPublication::default(), None));
        }
        let cfg = self.lifecycle_config(q);
        let fg = matches!(cfg.mode, QueueMode::Fanout).then_some(g);
        let reserved = taken_in_this_write(prev, q, fg);
        let (snap, now_ns) = (execution_context::capture_current_snapshot(), now_unix_ns());
        let (mut sel_rows, mut page, mut after, mut refilled) = (
            Vec::with_capacity(count),
            count.saturating_mul(2),
            None,
            false,
        );
        'search: loop {
            let Some(sel) =
                hot.select_available_candidates(q, QueueSide::Left, fg, &reserved, after, page)
            else {
                return Ok((RowPublication::default(), None));
            };
            let flags = (sel.has_delayed, sel.has_ordering_keys);
            for &(pos, mid) in &sel.entries {
                if sel_rows.len() >= count {
                    break 'search;
                }
                after = Some((pos, mid));
                let (payload, max_att) =
                    match self.inspect_read_candidate(&store, q, mid, snap.as_ref(), flags, now_ns)
                    {
                        ReadCandidate::Ready(p, m) => (p, m),
                        ReadCandidate::Gone => {
                            hot.remove_ready_id(q, mid);
                            continue;
                        }
                        ReadCandidate::Skip => continue,
                        ReadCandidate::OrderingKey | ReadCandidate::ReadError => {
                            return Ok((RowPublication::default(), None))
                        }
                    };
                let (att, old_att) = if cfg.mode == QueueMode::Work {
                    let (prior, ids) = hot
                        .attempts_info(q, g, mid)
                        .unwrap_or_else(|| (self.read_attempts(q, mid, g), Vec::new()));
                    (prior.saturating_add(1), ids)
                } else {
                    (1, Vec::new())
                };
                if att > max_att {
                    return Ok((RowPublication::default(), None));
                }
                sel_rows.push((mid, payload, att, old_att));
            }
            if sel_rows.len() >= count {
                break;
            }
            if sel.entries.len() == page {
                page = page.saturating_mul(2).min(READ_PAGE_MAX);
                continue;
            }
            if !sel.needs_refill {
                break;
            }
            if refilled {
                return Ok((RowPublication::default(), None));
            }
            hot.reload_ready(q);
            self.ensure_ready_seeded(q);
            refilled = true;
        }
        if sel_rows.is_empty() {
            return Ok((RowPublication::default(), Some((cfg.mode, Vec::new()))));
        }
        let (dl_ns, count_att) = (
            instant_to_unix_ns(now + cfg.lock_duration),
            cfg.mode == QueueMode::Work,
        );
        let mut rows = RowPublication::default();
        let (mut hot_entries, mut upd_att, mut msgs) = (
            Vec::with_capacity(sel_rows.len()),
            Vec::new(),
            Vec::with_capacity(sel_rows.len()),
        );
        for (mid, payload, att, old_att) in sel_rows {
            let did = new_delivery_id();
            let f = pending_row_fields(q, g, mid, &did, c, dl_ns, count_att.then_some(att));
            let peid = push_meta_insert(&store, &mut rows, f);
            if count_att && (att > 1 || !old_att.is_empty()) {
                push_meta_deletes(&mut rows, old_att);
                let aeid = push_meta_insert(&store, &mut rows, attempts_fields(q, g, mid, att));
                upd_att.push((g.to_string(), mid, att, aeid));
            }
            hot_entries.push(HotPendingEntry {
                entity_id: peid,
                queue: q.to_string(),
                group: g.to_string(),
                message_id: mid,
                delivery_id: did.clone(),
                consumer: c.to_string(),
                lock_deadline_ns: dl_ns,
                attempts: count_att.then_some(att),
            });
            msgs.push(delivered(did, mid, payload, c, att));
        }
        hot.record_pending_deliveries(q, &hot_entries, &upd_att);
        Ok((rows, Some((cfg.mode, msgs))))
    }

    fn pop_listed(
        &self,
        q: &str,
        side: QueueSide,
        count: usize,
    ) -> Result<(Vec<(MessageId, Value)>, bool)> {
        if !self.hot_index_eligible(q) {
            return Ok((Vec::new(), false));
        }
        #[cfg(test)]
        if POP_READS_THE_QUEUE.get() {
            return Ok((Vec::new(), false));
        }
        let (store, hot) = (self.store(), self.hot());
        let cfg = self.load_cached_config(q);
        if cfg.mode == QueueMode::Fanout || cfg.lease_durability == QueueLeaseDurability::Volatile {
            return Ok((Vec::new(), false));
        }
        self.ensure_pending_seeded(q);
        self.ensure_ready_seeded(q);
        if hot.has_legacy_pending(q) {
            return Ok((Vec::new(), false));
        }
        let (snap, now_ns, empty) = (
            execution_context::capture_current_snapshot(),
            now_unix_ns(),
            HashSet::new(),
        );
        let (mut popped, mut page, mut after, mut refilled) =
            (Vec::new(), count.min(READ_PAGE_MAX), None, false);
        while popped.len() < count {
            let Some(sel) = hot
                .select_available_candidates(q, side, None, &empty, after, page)
                .filter(|s| s.complete || side == QueueSide::Left)
            else {
                break;
            };
            let (mut found, mut looked) = (Vec::new(), 0);
            for &(pos, mid) in &sel.entries {
                if popped.len() + found.len() >= count {
                    break;
                }
                looked += 1;
                after = Some((pos, mid));
                let id = EntityId::new(mid);
                let msg = match store.try_get(q, id, usize::MAX) {
                    Ok(Some(m)) => m,
                    Ok(None) => {
                        hot.remove_ready_id(q, mid);
                        continue;
                    }
                    Err(e) => return popped_before(popped, queue_error(e)),
                };
                let delayed = sel.has_delayed
                    && impl_queue::read_message_available_at_ns(&store, q, id)
                        .is_some_and(|at| at > now_ns);
                if !execution_context::entity_visible_with_context(snap.as_ref(), &msg)
                    || self.runtime.queue_message_is_leaving(msg.xmax)
                    || delayed
                {
                    continue;
                }
                if let EntityData::QueueMessage(d) = msg.data {
                    if !d.acked {
                        found.push((mid, d.payload));
                    }
                }
            }
            let locks: Vec<_> = found
                .iter()
                .map(|&(id, _)| {
                    impl_queue::queue_message_lock_handle(&self.runtime, q, EntityId::new(id))
                })
                .collect();
            let (ids, guards): (Vec<_>, Vec<_>) = found
                .iter()
                .zip(&locks)
                .filter_map(|(&(id, _), lock)| Some((id, lock.try_lock()?)))
                .unzip();
            if !ids.is_empty() {
                match self.take_messages(q, ids) {
                    Ok(taken) => {
                        popped.extend(found.into_iter().filter(|(id, _)| taken.contains(id)))
                    }
                    Err(e) => return popped_before(popped, e),
                }
            }
            drop(guards);
            if looked < sel.entries.len() {
                continue;
            }
            if sel.entries.len() == page {
                page = page.saturating_mul(2).min(READ_PAGE_MAX);
                continue;
            }
            if sel.complete {
                return Ok((popped, true));
            }
            if refilled {
                break;
            }
            hot.reload_ready(q);
            self.ensure_ready_seeded(q);
            refilled = true;
        }
        let enough = popped.len() >= count;
        Ok((popped, enough))
    }

    fn take_messages(&self, q: &str, ids: Vec<MessageId>) -> Result<HashSet<MessageId>> {
        #[cfg(test)]
        before_take();
        let qo = q.to_string();
        let (taken, recs, cdc) = self.publish_prepared(
            || self.hot().invalidate_queue(q),
            move |a, s, prev| {
                a.prepare_take(s, &qo, ids, prev).map_err(|e| {
                    a.hot().invalidate_queue(&qo);
                    queue_error(e)
                })
            },
        )?;
        let _ = self.send_rows(&recs, &cdc);
        let mut ignored = Ok(());
        for &id in &taken {
            self.finish_work_delete(q, id, &recs, &mut ignored);
        }
        Ok(taken.into_iter().collect())
    }

    fn prepare_take(
        &self,
        store: &UnifiedStore,
        q: &str,
        ids: Vec<MessageId>,
        prev: &[RowPublication],
    ) -> std::result::Result<(RowPublication, Vec<MessageId>), StoreError> {
        self.ensure_pending_seeded(q);
        let (hot, reserved, now_ns) = (
            self.hot(),
            taken_in_this_write(prev, q, None),
            now_unix_ns(),
        );
        let (mut rows, mut taken) = (RowPublication::default(), Vec::with_capacity(ids.len()));
        for id in ids {
            let free = !reserved.contains(&id)
                && !hot.volatile().is_leased(q, id, now_ns)
                && store
                    .try_get(q, EntityId::new(id), usize::MAX)?
                    .is_some_and(|m| !self.runtime.queue_message_is_leaving(m.xmax));
            let Some(meta) = free.then(|| hot.rows_of_free_message(q, id)).flatten() else {
                continue;
            };
            rows.deletes.push((q.to_string(), EntityId::new(id)));
            for row in meta {
                if !super::queue_records::taken_before(prev, QUEUE_META_COLLECTION, row)
                    && store
                        .try_get(QUEUE_META_COLLECTION, row, usize::MAX)?
                        .is_some()
                {
                    rows.deletes.push((QUEUE_META_COLLECTION.to_string(), row));
                }
            }
            taken.push(id);
        }
        hot.record_popped(q, &taken);
        Ok((rows, taken))
    }

    pub(crate) fn lifecycle_config(&self, q: &str) -> LifecycleConfig {
        let cfg = if self.hot_index_eligible(q) {
            self.load_cached_config(q)
        } else {
            impl_queue::load_queue_config(self.store().as_ref(), q)
        };
        LifecycleConfig {
            lock_duration: Duration::from_millis(cfg.lock_deadline_ms),
            dlq_target: cfg.dlq,
            mode: cfg.mode,
        }
    }

    fn queue_exists(&self, q: &str) -> bool {
        self.store().get_collection(q).is_some()
    }

    fn meta_rows<F: Fn(&RowData) -> bool + Sync>(&self, pred: F) -> Vec<(EntityId, RowData)> {
        match vcs_queue::metadata_rows(self.store().as_ref(), pred) {
            Ok(rows) => rows,
            Err(error) => {
                vcs_queue::record_error(&error);
                tracing::warn!(error = %error, "queue metadata scan failed");
                Vec::new()
            }
        }
    }

    fn subject_rows(
        &self,
        kind: &str,
        q: &str,
        g: Option<&str>,
        mid: Option<MessageId>,
    ) -> Vec<(EntityId, RowData)> {
        indexed_or(
            queue_storage_index::subject_rows(&self.runtime, kind, q, g, mid),
            "queue meta index read failed; using resident fallback",
            || {
                self.meta_rows(|r| {
                    row_text(r, "kind").as_deref() == Some(kind)
                        && row_text(r, "queue").as_deref() == Some(q)
                        && g.is_none_or(|g| row_text(r, "group").as_deref() == Some(g))
                        && mid.is_none_or(|id| row_u64(r, "message_id") == Some(id))
                })
            },
        )
    }

    fn delivery_rows(&self, did: &str) -> Vec<(EntityId, RowData)> {
        indexed_or(
            queue_storage_index::delivery_rows(&self.runtime, did),
            "queue delivery index read failed; using resident fallback",
            || self.meta_rows(|r| row_text(r, "delivery_id").as_deref() == Some(did)),
        )
    }

    fn insert_meta_row_raw(&self, fields: HashMap<String, Value>) -> Result<EntityId> {
        impl_queue::insert_meta_row(self.store().as_ref(), fields).map_err(queue_error)
    }

    fn insert_meta_row(&self, fields: HashMap<String, Value>) -> Result<()> {
        if self.runtime.queue_autocommit(&self.store()) {
            return self.change_meta_rows(&[], Some(fields));
        }
        let eid = self.insert_meta_row_raw(fields)?;
        self.runtime
            .send_queue_meta(ChangeOperation::Insert, &[eid])
            .map_err(queue_error)
    }

    fn find_pending_by_delivery(&self, did: &str) -> Option<(EntityId, PendingRow)> {
        self.delivery_rows(did)
            .into_iter()
            .find(|(_, r)| row_text(r, "kind").as_deref() == Some(KIND_PENDING_LC))
            .and_then(|(id, r)| Some((id, PendingRow::from_row(&r)?)))
            .filter(|(_, r)| self.read_message(&r.queue, r.message_id).is_some())
    }

    fn find_pending_entry_by_key(
        &self,
        q: &str,
        mid: MessageId,
        g: &str,
    ) -> Option<(EntityId, PendingRow)> {
        self.subject_rows(KIND_PENDING_LC, q, Some(g), Some(mid))
            .into_iter()
            .next()
            .and_then(|(id, r)| Some((id, PendingRow::from_row(&r)?)))
            .or_else(|| self.migrate_legacy_pending(q, mid, g))
    }

    fn migrate_legacy_pending(
        &self,
        q: &str,
        mid: MessageId,
        g: &str,
    ) -> Option<(EntityId, PendingRow)> {
        let (legacy_eid, delivered, count, c) = self
            .subject_rows(KIND_PENDING_LEGACY, q, Some(g), Some(mid))
            .into_iter()
            .next()
            .map(|(eid, r)| {
                (
                    eid,
                    row_u64(&r, "delivered_at_ns").unwrap_or_else(now_unix_ns),
                    row_u64(&r, "delivery_count").unwrap_or(1) as u32,
                    row_text(&r, "consumer").unwrap_or_default(),
                )
            })?;
        let did = new_delivery_id();
        let lock_ms = self.lifecycle_config(q).lock_duration.as_millis() as u64;
        let deadline_ns = delivered.saturating_add(lock_ms.saturating_mul(1_000_000));
        self.insert_meta_row(pending_row_fields(q, g, mid, &did, &c, deadline_ns, None))
            .ok()?;
        if count > 0 {
            let _ = self.write_attempts(q, mid, g, count);
        }
        let _ = vcs_queue::delete_metadata(self.store().as_ref(), legacy_eid);
        self.hot().invalidate_pending(q);
        self.find_pending_by_delivery(&did)
    }

    fn legacy_pending_message_ids(&self, q: &str, g: Option<&str>) -> Vec<MessageId> {
        self.subject_rows(KIND_PENDING_LEGACY, q, g, None)
            .into_iter()
            .filter_map(|(_, r)| row_u64(&r, "message_id"))
            .collect()
    }

    fn read_attempts_row_only(&self, q: &str, mid: MessageId, g: &str) -> u32 {
        self.subject_rows(KIND_ATTEMPTS_LC, q, Some(g), Some(mid))
            .into_iter()
            .next()
            .and_then(|(_, r)| row_u64(&r, "attempts").map(|v| v as u32))
            .unwrap_or(0)
    }

    pub(crate) fn read_attempts(&self, q: &str, mid: MessageId, g: &str) -> u32 {
        let from_att = self.read_attempts_row_only(q, mid, g);
        let from_pend = self
            .subject_rows(KIND_PENDING_LC, q, Some(g), Some(mid))
            .into_iter()
            .filter_map(|(_, r)| row_u64(&r, "attempts").map(|v| v as u32))
            .max()
            .unwrap_or(0);
        from_att.max(from_pend)
    }

    pub(crate) fn recorded_attempts(&self, q: &str) -> HashMap<MessageId, u64> {
        let mut out = HashMap::new();
        for kind in [KIND_ATTEMPTS_LC, KIND_PENDING_LC] {
            for (_, r) in self.subject_rows(kind, q, None, None) {
                if let (Some(mid), Some(att)) = (row_u64(&r, "message_id"), row_u64(&r, "attempts"))
                {
                    let hi = out.entry(mid).or_insert(0);
                    *hi = att.max(*hi);
                }
            }
        }
        out
    }

    fn write_attempts(&self, q: &str, mid: MessageId, g: &str, att: u32) -> Result<()> {
        let old = self.attempts_rows(q, mid, g);
        self.change_meta_rows(&old, Some(attempts_fields(q, g, mid, att)))?;
        if vcs_queue::runtime(self.store().as_ref()).is_some()
            || self.runtime.current_xid().is_some()
        {
            return Ok(());
        }
        self.show_attempts(q, mid, att);
        Ok(())
    }

    fn show_attempts(&self, q: &str, mid: MessageId, att: u32) {
        if let Some(mgr) = self.store().get_collection(q) {
            if let Some(mut e) = mgr.get(EntityId::new(mid)) {
                if let EntityData::QueueMessage(m) = &mut e.data {
                    m.attempts = att;
                    let _ = mgr.update(e);
                }
            }
        }
    }

    fn publishes_alone(&self) -> bool {
        !UnifiedStore::deferred_store_wal_capture_active() && self.runtime.current_xid().is_none()
    }

    fn publish_failed_delivery(
        &self,
        pid: EntityId,
        q: &str,
        g: &str,
        mid: MessageId,
        att: u32,
    ) -> Result<(Option<Arc<QueueRecords>>, QueueMetaCdcChanges)> {
        let store = self.store();
        let mut rows = RowPublication::default();
        push_meta_deletes(&mut rows, [pid]);
        push_meta_deletes(&mut rows, self.attempts_rows(q, mid, g));
        push_meta_insert(&store, &mut rows, attempts_fields(q, g, mid, att));
        let res = self.publish_direct_rows(&store, rows)?;
        self.show_attempts(q, mid, att);
        self.hot().reload_pending(q);
        Ok(res)
    }

    fn attempts_rows(&self, q: &str, mid: MessageId, g: &str) -> Vec<EntityId> {
        self.subject_eids(&[KIND_ATTEMPTS_LC], q, Some(g), Some(mid))
    }

    fn clear_attempts(&self, q: &str, mid: MessageId, g: &str) {
        let _ = self.change_meta_rows(&self.attempts_rows(q, mid, g), None);
    }

    fn pending_message_ids(&self, q: &str, g: Option<&str>) -> Vec<MessageId> {
        let mut ids: Vec<_> = self
            .subject_rows(KIND_PENDING_LC, q, g, None)
            .into_iter()
            .filter_map(|(_, r)| row_u64(&r, "message_id"))
            .collect();
        ids.extend(self.legacy_pending_message_ids(q, g));
        ids
    }

    fn acked_message_ids(&self, q: &str, g: &str) -> Vec<MessageId> {
        self.subject_rows(KIND_ACKED_LC, q, Some(g), None)
            .into_iter()
            .filter_map(|(_, r)| row_u64(&r, "message_id"))
            .collect()
    }

    fn group_offset_watermark(&self, q: &str, g: &str) -> Option<(u64, MessageId)> {
        self.subject_rows(KIND_GROUP_OFFSET_LC, q, Some(g), None)
            .into_iter()
            .filter_map(|(_, r)| {
                Some((
                    row_u64(&r, "committed_position")?,
                    row_u64(&r, "committed_message_id")?,
                ))
            })
            .max()
    }

    fn list_queue_messages(&self, q: &str) -> Vec<QueueMessageOrdered> {
        let idx = queue_storage_index::ordered_messages(&self.runtime, q).map(|opt| {
            opt.map(|rows| {
                rows.into_iter()
                    .map(|(id, position, xmax)| QueueMessageOrdered { id, position, xmax })
                    .collect()
            })
        });
        indexed_or(
            idx,
            "queue position index read failed; using resident fallback",
            || {
                let Some(mgr) = self.store().get_collection(q) else {
                    return Vec::new();
                };
                let snap = crate::runtime::impl_core::capture_current_snapshot();
                let (mut out, _) = mgr.scan_project_zoned_with_stats(snap.as_ref(), &[], |e| {
                    let (EntityKind::QueueMessage { position, .. }, EntityData::QueueMessage(d)) =
                        (&e.kind, &e.data)
                    else {
                        return None;
                    };
                    (!d.acked).then_some(QueueMessageOrdered {
                        id: e.id,
                        position: *position,
                        xmax: e.xmax,
                    })
                });
                out.sort_by_key(|m| m.position);
                out
            },
        )
    }

    fn list_free_messages(&self, q: &str) -> Vec<QueueMessageOrdered> {
        let mut msgs = self.list_queue_messages(q);
        if vcs_queue::runtime(self.store().as_ref()).is_none() {
            msgs.retain(|m| !self.runtime.queue_message_is_leaving(m.xmax));
        }
        msgs
    }

    fn available_messages_inner(
        &self,
        q: &str,
        g: Option<&str>,
        side: QueueSide,
    ) -> Vec<MessageId> {
        let pending: HashSet<_> = self.pending_message_ids(q, g).into_iter().collect();
        let acked: HashSet<_> = g
            .map(|g| self.acked_message_ids(q, g).into_iter().collect())
            .unwrap_or_default();
        let wm = g.and_then(|g| self.group_offset_watermark(q, g));
        let (now_ns, store) = (now_unix_ns(), self.store());
        let mut out: Vec<MessageId> = self
            .list_free_messages(q)
            .into_iter()
            .filter(|m| wm.is_none_or(|wm| (m.position, m.id.raw()) > wm))
            .map(|m| m.id.raw())
            .filter(|id| !pending.contains(id) && !acked.contains(id))
            .filter(|id| {
                impl_queue::read_message_available_at_ns(store.as_ref(), q, EntityId::new(*id))
                    .is_none_or(|at| at <= now_ns)
            })
            .collect();
        if matches!(side, QueueSide::Right) {
            out.reverse();
        }
        out
    }

    fn committed_messages(&self, q: &str) -> (Vec<QueueMessageOrdered>, Option<u64>) {
        let mgr = self.runtime.snapshot_manager();
        let (snapshot, _ret) = mgr.fresh_retained_snapshot();
        let _snap =
            super::impl_core::CurrentSnapshotGuard::install(super::impl_core::SnapshotContext {
                branch: None,
                snapshot,
                manager: mgr,
                own_xids: HashSet::new(),
                requires_index_fallback: true,
                hidden_writers_only: false,
                serializable_reader: None,
            });
        let (leaving, free): (Vec<_>, Vec<_>) = self
            .list_queue_messages(q)
            .into_iter()
            .partition(|m| self.runtime.queue_message_is_leaving(m.xmax));
        (free, leaving.iter().map(|m| m.position).min())
    }

    #[cfg(test)]
    fn next_position(&self, q: &str) -> Result<u64> {
        let store = self.store();
        match queue_storage_index::position_boundary(store.as_ref(), q, true) {
            Ok(Some(b)) => return Ok(b.map_or(1 << 32, |p| p + 1)),
            Ok(None) => {}
            Err(error) => {
                vcs_queue::record_error(&error);
                tracing::warn!(error = %error, "queue boundary index read failed; using resident fallback");
            }
        }
        let Some(mgr) = store.get_collection(q) else {
            return Err(QueueStoreError::UnknownQueue(q.to_string()));
        };
        let (mut max, snap) = (None, execution_context::capture_current_snapshot());
        mgr.try_for_each_entity(usize::MAX, |entity| {
            if execution_context::entity_visible_with_context(snap.as_ref(), entity) {
                if let EntityKind::QueueMessage { position, .. } = entity.kind {
                    max = Some(max.map_or(position, |p: u64| p.max(position)));
                }
            }
            true
        })
        .map_err(queue_error)?;
        Ok(max.map_or(1 << 32, |p| p + 1))
    }
}

pub(crate) struct RuntimeQueueBridge {
    runtime: RedDBRuntime,
}

impl QueueTxnContext for RuntimeQueueBridge {
    fn retire_message(&self, q: &str, mid: MessageId) -> Result<()> {
        delete_message_with_state(
            Some(&self.runtime),
            self.runtime.db().store().as_ref(),
            q,
            mid,
        )
    }
}

fn delete_message_with_state(
    runtime: Option<&RedDBRuntime>,
    store: &UnifiedStore,
    q: &str,
    mid: MessageId,
) -> Result<()> {
    let eid = EntityId::new(mid);
    if vcs_queue::retire(store, q, eid).map_err(queue_error)? {
        remove_message_state(store, q, mid);
        return Ok(());
    }
    if let Some(rt) = runtime {
        if let Some(xid) = rt.write_xid(q) {
            let _pub = store.vault_publication_lock.lock();
            if let Some(mut e) = store.try_get(q, eid, usize::MAX).map_err(queue_error)? {
                let prev = e.xmax;
                if rt.queue_message_is_leaving(prev) {
                    if rt.own_transaction_xids().contains(&prev) {
                        return Ok(());
                    }
                    return Err(QueueStoreError::Conflict(format!(
                        "message '{mid}' of queue '{q}' is being removed by transaction {prev}; retry after it ends"
                    )));
                }
                e.set_xmax(xid);
                let row = e.logical_id();
                store
                    .persist_entities_to_pager_wal_only(q, std::slice::from_ref(&e))
                    .map_err(queue_error)?;
                let col = store
                    .get_collection(q)
                    .ok_or_else(|| QueueStoreError::UnknownQueue(q.to_string()))?;
                col.update(e).map_err(queue_error)?;
                let rep = super::mvcc_lifecycle::ReplacedVersion::state(row);
                rt.record_pending_tombstone(current_connection_id(), q, eid, xid, prev, None, rep);
                impl_queue::forget_queue_message_lock(rt, q, eid);
                return Ok(());
            }
        }
    }
    if let Some(rt) = runtime.filter(|rt| rt.queue_autocommit(store)) {
        let mut rows = RowPublication::default();
        rows.deletes.push((q.to_string(), eid));
        push_meta_deletes(&mut rows, message_state_rows(store, q, mid));
        let stored = rt.store_queue_rows(rows).map_err(queue_error)?;
        impl_queue::forget_queue_message_lock(rt, q, eid);
        return recorded(stored.send());
    }
    let del_meta = remove_message_state(store, q, mid);
    store
        .delete(q, eid)
        .map_err(|_| QueueStoreError::UnknownQueue(q.to_string()))?;
    if let Some(rt) = runtime {
        if rt.primary_replication().is_some() && !del_meta.is_empty() {
            let _ = rt.cdc_emit_batch_no_cache_invalidate(
                ChangeOperation::Delete,
                QUEUE_META_COLLECTION,
                &del_meta,
                "queue_meta",
            );
        }
        let _ = rt.cdc_emit(ChangeOperation::Delete, q, eid.raw(), "queue_message");
        impl_queue::forget_queue_message_lock(rt, q, eid);
    }
    Ok(())
}

fn remove_message_state(store: &UnifiedStore, q: &str, mid: MessageId) -> Vec<EntityId> {
    let mut rows = message_state_rows(store, q, mid);
    rows.retain(|&id| vcs_queue::delete_metadata(store, id).is_ok());
    rows
}

pub(super) fn message_state_rows(store: &UnifiedStore, q: &str, mid: MessageId) -> Vec<EntityId> {
    let indexed = ALL_MESSAGE_META_KINDS
        .iter()
        .map(|k| queue_storage_index::subject_rows_store(store, k, q, None, Some(mid)))
        .collect::<crate::RedDBResult<Vec<_>>>();
    match indexed {
        Ok(res) if res.iter().all(Option::is_some) => res
            .into_iter()
            .flatten()
            .flatten()
            .map(|(id, _)| id)
            .collect(),
        Ok(_) | Err(_) => impl_queue::meta_row_ids(store, |r| {
            impl_queue::row_text(r, "kind")
                .is_some_and(|k| ALL_MESSAGE_META_KINDS.contains(&k.as_str()))
                && impl_queue::row_text(r, "queue").as_deref() == Some(q)
                && impl_queue::row_u64(r, "message_id") == Some(mid)
        }),
    }
}

#[derive(Default)]
struct FanoutHotApply {
    removed_deliveries: Vec<HotPendingEntry>,
    new_watermark: Option<(u64, MessageId)>,
    new_watermark_eid: Option<EntityId>,
    deferred_delete_eids: Vec<EntityId>,
    absorbed_acked_ids: Vec<MessageId>,
    residual_acked: Vec<(MessageId, EntityId)>,
}

enum ReadCandidate {
    Ready(Value, u32),
    Gone,
    Skip,
    OrderingKey,
    ReadError,
}

fn push_meta_insert(
    store: &UnifiedStore,
    rows: &mut RowPublication,
    fields: HashMap<String, Value>,
) -> EntityId {
    let eid = store.next_entity_id();
    rows.inserts.push((
        QUEUE_META_COLLECTION.to_string(),
        queue_meta_entity_with_id(eid, fields),
        None,
    ));
    eid
}

fn push_meta_deletes(rows: &mut RowPublication, ids: impl IntoIterator<Item = EntityId>) {
    for id in ids {
        rows.deletes.push((QUEUE_META_COLLECTION.to_string(), id));
    }
}

fn push_acked_rows(
    store: &UnifiedStore,
    rows: &mut RowPublication,
    q: &str,
    g: &str,
    ids: &[MessageId],
) -> Vec<(MessageId, EntityId)> {
    ids.iter()
        .map(|&mid| (mid, push_meta_insert(store, rows, acked_fields(q, g, mid))))
        .collect()
}

fn push_hot_ack_deletes(rows: &mut RowPublication, t: &HotAckTarget, q: &str, fanout: bool) {
    if fanout {
        push_meta_deletes(rows, [t.entry.entity_id]);
        push_meta_deletes(rows, t.fanout_attempts_deletes.iter().copied());
    } else {
        rows.deletes
            .push((q.to_string(), EntityId::new(t.entry.message_id)));
        push_meta_deletes(rows, t.work_meta_deletes.iter().copied());
    }
}

fn ingest_pending_seed_row(seed: &mut PendingSeed, kind: &str, eid: EntityId, r: &RowData) {
    match kind {
        KIND_PENDING_LC => {
            if let Some(p) = PendingRow::from_row(r) {
                seed.pending.push(p.into_hot(eid));
            }
        }
        KIND_ACKED_LC => {
            if let (Some(g), Some(mid)) = (row_text(r, "group"), row_u64(r, "message_id")) {
                seed.acked_by_group.push((g, mid, eid));
            }
        }
        KIND_GROUP_OFFSET_LC => {
            if let (Some(g), Some(pos), Some(mid)) = (
                row_text(r, "group"),
                row_u64(r, "committed_position"),
                row_u64(r, "committed_message_id"),
            ) {
                seed.group_offsets.push((g, pos, mid, eid));
            }
        }
        KIND_ATTEMPTS_LC => {
            if let (Some(g), Some(mid), Some(att)) = (
                row_text(r, "group"),
                row_u64(r, "message_id"),
                row_u64(r, "attempts"),
            ) {
                seed.attempts.push((g, mid, att as u32, eid));
            }
        }
        KIND_PENDING_LEGACY | "queue_retry" => {
            if let Some(mid) = row_u64(r, "message_id") {
                seed.extra_meta.push((mid, eid));
                if kind == KIND_PENDING_LEGACY {
                    seed.has_legacy_pending = true;
                }
            }
        }
        _ => {}
    }
}

fn meta_fields(
    kind: &str,
    q: &str,
    g: &str,
    extra: impl IntoIterator<Item = (&'static str, Value)>,
) -> HashMap<String, Value> {
    let mut f = HashMap::from([
        ("kind".into(), Value::text(kind)),
        ("queue".into(), Value::text(q)),
        ("group".into(), Value::text(g)),
    ]);
    f.extend(extra.into_iter().map(|(k, v)| (k.into(), v)));
    f
}

fn acked_fields(q: &str, g: &str, mid: MessageId) -> HashMap<String, Value> {
    meta_fields(KIND_ACKED_LC, q, g, [("message_id", uval(mid))])
}

fn attempts_fields(q: &str, g: &str, mid: MessageId, att: u32) -> HashMap<String, Value> {
    let extra = [("message_id", uval(mid)), ("attempts", uval(att as u64))];
    meta_fields(KIND_ATTEMPTS_LC, q, g, extra)
}

fn pending_row_fields(
    q: &str,
    g: &str,
    mid: MessageId,
    did: &str,
    c: &str,
    deadline_ns: u64,
    attempts: Option<u32>,
) -> HashMap<String, Value> {
    let extra = [
        ("message_id", uval(mid)),
        ("delivery_id", Value::text(did)),
        ("consumer", Value::text(c)),
        ("lock_deadline_ns", uval(deadline_ns)),
    ];
    let mut f = meta_fields(KIND_PENDING_LC, q, g, extra);
    if let Some(att) = attempts {
        f.insert("attempts".into(), uval(att as u64));
    }
    f
}

pub(super) fn group_progress(
    store: &UnifiedStore,
    q: &str,
) -> crate::RedDBResult<Vec<(u64, MessageId)>> {
    let rows = match queue_storage_index::subject_rows_store(
        store,
        KIND_GROUP_OFFSET_LC,
        q,
        None,
        None,
    )? {
        Some(rows) => rows,
        None => vcs_queue::metadata_rows(store, |r| {
            row_text(r, "kind").as_deref() == Some(KIND_GROUP_OFFSET_LC)
                && row_text(r, "queue").as_deref() == Some(q)
        })?,
    };
    Ok(rows
        .iter()
        .filter_map(|(_, r)| {
            Some((
                row_u64(r, "committed_position")?,
                row_u64(r, "committed_message_id")?,
            ))
        })
        .collect())
}

pub(super) fn finished_position(store: &UnifiedStore, q: &str) -> crate::RedDBResult<Option<u64>> {
    Ok(group_progress(store, q)?
        .into_iter()
        .filter(|(_, m)| *m != u64::MAX)
        .map(|(p, _)| p)
        .max())
}

fn group_offset_fields(q: &str, g: &str, pos: u64, mid: MessageId) -> HashMap<String, Value> {
    let extra = [
        ("committed_position", uval(pos)),
        ("committed_message_id", uval(mid)),
    ];
    meta_fields(KIND_GROUP_OFFSET_LC, q, g, extra)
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

fn pending_fields(p: PendingRow, deadline: Instant) -> HashMap<String, Value> {
    pending_row_fields(
        &p.queue,
        &p.group,
        p.message_id,
        &p.delivery_id,
        &p.consumer,
        instant_to_unix_ns(deadline),
        p.attempts,
    )
}

impl PendingRow {
    fn from_row(r: &RowData) -> Option<Self> {
        Some(Self {
            queue: row_text(r, "queue")?,
            group: row_text(r, "group")?,
            message_id: row_u64(r, "message_id")?,
            delivery_id: row_text(r, "delivery_id")?,
            consumer: row_text(r, "consumer").unwrap_or_default(),
            lock_deadline_ns: row_u64(r, "lock_deadline_ns")?,
            attempts: row_u64(r, "attempts").map(|v| v as u32),
        })
    }

    fn from_hot(e: &HotPendingEntry) -> Self {
        Self {
            queue: e.queue.clone(),
            group: e.group.clone(),
            message_id: e.message_id,
            delivery_id: e.delivery_id.clone(),
            consumer: e.consumer.clone(),
            lock_deadline_ns: e.lock_deadline_ns,
            attempts: e.attempts,
        }
    }

    fn into_hot(self, entity_id: EntityId) -> HotPendingEntry {
        HotPendingEntry {
            entity_id,
            queue: self.queue,
            group: self.group,
            message_id: self.message_id,
            delivery_id: self.delivery_id,
            consumer: self.consumer,
            lock_deadline_ns: self.lock_deadline_ns,
            attempts: self.attempts,
        }
    }

    fn into_bumped(self, attempts: u32) -> BumpedAttempt {
        BumpedAttempt {
            attempts,
            queue: self.queue,
            message_id: self.message_id,
            group: self.group,
            consumer: self.consumer,
        }
    }
}

#[derive(Debug, Clone)]
struct QueueMessageOrdered {
    id: EntityId,
    position: u64,
    xmax: u64,
}

impl QueueStore for PrimaryQueueStore {
    fn admits(&self, q: &str, mid: MessageId) -> bool {
        self.runtime
            .queue_message_admitted(q, EntityId::new(mid), &[PolicyAction::Select])
    }

    fn available_messages(&self, q: &str, side: QueueSide) -> Vec<MessageId> {
        self.available_messages_inner(q, None, side)
    }

    fn available_messages_for_group(&self, q: &str, g: &str, side: QueueSide) -> Vec<MessageId> {
        self.available_messages_inner(q, Some(g), side)
    }

    fn find_pending_by_key(&self, q: &str, mid: MessageId, g: &str) -> Option<DeliveryId> {
        self.find_pending_entry_by_key(q, mid, g)
            .map(|(_, r)| r.delivery_id)
    }

    fn mark_pending(
        &self,
        _txn: &QueueTxn,
        q: &str,
        mid: MessageId,
        g: &str,
        c: &str,
        deadline: Instant,
    ) -> Result<DeliveryId> {
        self.require_queue(q)?;
        let (old_id, did, att) = match self.find_pending_entry_by_key(q, mid, g) {
            Some((id, r)) => (Some(id), r.delivery_id, r.attempts),
            None => (None, new_delivery_id(), None),
        };
        let fields = pending_row_fields(q, g, mid, &did, c, instant_to_unix_ns(deadline), att);
        if let Some(eid) = old_id {
            self.change_meta_rows(&[eid], Some(fields))?;
        } else {
            self.insert_meta_row(fields)?;
        }
        self.hot().invalidate_pending(q);
        Ok(did)
    }

    fn mark_pending_for_read(
        &self,
        txn: &QueueTxn,
        q: &str,
        mid: MessageId,
        g: &str,
        c: &str,
        deadline: Instant,
        count_att: bool,
    ) -> Result<(DeliveryId, u32)> {
        Ok(self
            .mark_pending_many_for_read(txn, q, &[mid], g, c, deadline, count_att)?
            .pop()
            .unwrap())
    }

    fn mark_pending_many_for_read(
        &self,
        txn: &QueueTxn,
        q: &str,
        mids: &[MessageId],
        g: &str,
        c: &str,
        deadline: Instant,
        count_att: bool,
    ) -> Result<Vec<(DeliveryId, u32)>> {
        if !self.publishes_alone() {
            return mids
                .iter()
                .map(|&mid| {
                    let d = self.mark_pending(txn, q, mid, g, c, deadline)?;
                    let att = if count_att {
                        self.bump_attempt(txn, &d)?.attempts
                    } else {
                        1
                    };
                    Ok((d, att))
                })
                .collect();
        }
        let store = self.store();
        let _pub = store.vault_publication_lock.lock();
        self.require_queue(q)?;
        let (rows, dels) = self.prepare_pending_read_rows(q, mids, g, c, deadline, count_att);
        let (recs, cdc) = self.publish_direct_rows(&store, rows)?;
        self.hot().invalidate_pending(q);
        if count_att {
            for (&mid, (_, att)) in mids.iter().zip(&dels) {
                self.show_attempts(q, mid, *att);
            }
        }
        drop(_pub);
        let _ = self.send_rows(&recs, &cdc);
        Ok(dels)
    }

    fn release_pending(&self, _txn: &QueueTxn, did: &str) -> Result<()> {
        if let Some((eid, row)) = self.find_pending_by_delivery(did) {
            if let Some(att) = row.attempts.filter(|&a| a > 0) {
                if self.read_attempts_row_only(&row.queue, row.message_id, &row.group) < att {
                    self.write_attempts(&row.queue, row.message_id, &row.group, att)?;
                }
            }
            if self.runtime.queue_autocommit(&self.store()) {
                self.change_meta_rows(&[eid], None)?;
            } else {
                vcs_queue::delete_metadata(self.store().as_ref(), eid).map_err(queue_error)?;
                let _ = self.emit_meta_delete_ids(&[eid]);
            }
            self.hot().invalidate_pending(&row.queue);
        }
        Ok(())
    }

    fn ack_pending(&self, txn: &QueueTxn, did: &str) -> Result<()> {
        if self.publishes_alone() {
            return self.ack_many(txn, &[did.to_string()], false);
        }
        let (eid, row) = self.require_pending(did)?;
        vcs_queue::delete_metadata(self.store().as_ref(), eid).map_err(queue_error)?;
        let _ = self.emit_meta_delete_ids(&[eid]);
        self.clear_attempts(&row.queue, row.message_id, &row.group);
        self.retire_message_mvcc(txn, &row.queue, row.message_id)?;
        self.hot().invalidate_queue(&row.queue);
        Ok(())
    }

    fn retire_for_group(&self, txn: &QueueTxn, did: &str) -> Result<()> {
        bail_if!(
            self.runtime.current_xid().is_some(),
            queue_error(
                "FANOUT consumer-group ACK is autocommit-only: explicit BEGIN/ROLLBACK transactions are not supported for FANOUT consumer-group progress"
            )
        );
        if self.publishes_alone() {
            return self.ack_many(txn, &[did.to_string()], true);
        }
        let (eid, row) = self.require_pending(did)?;
        if vcs_queue::delete_metadata(self.store().as_ref(), eid).is_ok() {
            let _ = self.emit_meta_delete_ids(&[eid]);
        }
        self.clear_attempts(&row.queue, row.message_id, &row.group);
        let res = self.insert_meta_row(acked_fields(&row.queue, &row.group, row.message_id));
        self.hot().invalidate_pending(&row.queue);
        res
    }

    fn bump_attempt(&self, _txn: &QueueTxn, did: &str) -> Result<BumpedAttempt> {
        let (_, row) = self.require_pending(did)?;
        let next = self
            .read_attempts(&row.queue, row.message_id, &row.group)
            .saturating_add(1);
        self.write_attempts(&row.queue, row.message_id, &row.group, next)?;
        self.hot().invalidate_pending(&row.queue);
        Ok(row.into_bumped(next))
    }

    fn release_failed(&self, txn: &QueueTxn, did: &str) -> Result<()> {
        if !self.publishes_alone() {
            self.bump_attempt(txn, did)?;
            return self.release_pending(txn, did);
        }
        let store = self.store();
        let pub_lock = store.vault_publication_lock.lock();
        let (pid, row) = self.require_pending(did)?;
        let att = self
            .read_attempts(&row.queue, row.message_id, &row.group)
            .saturating_add(1);
        let (recs, cdc) =
            self.publish_failed_delivery(pid, &row.queue, &row.group, row.message_id, att)?;
        drop(pub_lock);
        self.send_rows(&recs, &cdc)
    }

    fn read_pending_attempt(&self, did: &str) -> Result<BumpedAttempt> {
        let (_, row) = self.require_pending(did)?;
        let r_att = self.read_attempts_row_only(&row.queue, row.message_id, &row.group);
        let att = row.attempts.unwrap_or(0).max(r_att);
        Ok(row.into_bumped(att))
    }

    fn refresh_pending_deadline(
        &self,
        _txn: &QueueTxn,
        did: &str,
        deadline: Instant,
    ) -> Result<()> {
        if self.publishes_alone() {
            let did = did.to_string();
            let (q, recs, cdc) = self.publish_prepared(
                || {},
                move |a, _, prev| a.prepare_deadline_refresh(&did, deadline, prev),
            )?;
            self.hot().reload_pending(&q);
            return self.send_rows(&recs, &cdc);
        }
        let store = self.store();
        let _pub = store.vault_publication_lock.lock();
        let (eid, pending) = self.require_pending(did)?;
        let q = pending.queue.clone();
        vcs_queue::delete_metadata(store.as_ref(), eid).map_err(queue_error)?;
        let new_eid = self.insert_meta_row_raw(pending_fields(pending, deadline))?;
        self.hot().invalidate_pending(&q);
        drop(_pub);
        self.emit_meta_delete_ids(&[eid])?;
        self.emit_meta_insert_id(new_eid)
    }

    fn read_max_attempts(&self, q: &str, mid: MessageId) -> u32 {
        match self.store().get(q, EntityId::new(mid)).map(|e| e.data) {
            Some(EntityData::QueueMessage(d)) => d.max_attempts,
            _ => DEFAULT_READ_MAX_ATTEMPTS,
        }
    }

    fn promote_dlq(&self, txn: &QueueTxn, did: &str, fanout: bool, target: &str) -> Result<()> {
        let pending = self.read_pending_attempt(did)?;
        if !self.publishes_alone() {
            bail_if!(
                fanout && self.runtime.current_xid().is_some(),
                queue_error("FANOUT queue retirement is autocommit-only")
            );
            let payload = self
                .read_pending_payload(did)
                .ok_or_else(|| unknown_delivery(did))?;
            let key = self.read_ordering_key(&pending.queue, pending.message_id);
            self.enqueue_dlq(txn, target, payload, key.as_deref())?;
            return if fanout {
                self.retire_for_group(txn, did)
            } else {
                self.ack_pending(txn, did)
            };
        }
        self.retire_exhausted(
            &pending.queue,
            &pending.group,
            pending.message_id,
            did,
            false,
            fanout,
            Some(target),
        )
    }

    fn enqueue_dlq(
        &self,
        _txn: &QueueTxn,
        target: &str,
        value: Value,
        key: Option<&str>,
    ) -> Result<()> {
        self.ensure_dlq(target)?;
        let cmd = reddb_rql::ast::QueueCommand::Push {
            queue: target.to_owned(),
            value,
            side: reddb_rql::ast::QueueSide::Right,
            priority: None,
            key: key.map(str::to_owned),
            available: None,
            dedup_key: None,
        };
        super::queue_policies::as_server(|| self.runtime.execute_queue_command("QUEUE PUSH", &cmd))
            .map(|_| ())
            .map_err(queue_error)
    }

    fn read_lock_deadline(&self, did: &str) -> Option<Instant> {
        let (_, row) = self.find_pending_by_delivery(did)?;
        Some(
            Instant::now()
                + Duration::from_nanos(row.lock_deadline_ns.saturating_sub(now_unix_ns())),
        )
    }

    fn read_message(&self, q: &str, mid: MessageId) -> Option<Value> {
        let entity = match self.store().try_get(q, EntityId::new(mid), usize::MAX) {
            Ok(e) => e?,
            Err(e) => {
                vcs_queue::record_error(e);
                return None;
            }
        };
        if !execution_context::entity_visible_with_context(
            execution_context::capture_current_snapshot().as_ref(),
            &entity,
        ) {
            return None;
        }
        match entity.data {
            EntityData::QueueMessage(d) if !d.acked => Some(d.payload),
            _ => None,
        }
    }

    fn read_ordering_key(&self, q: &str, mid: MessageId) -> Option<String> {
        impl_queue::read_message_ordering_key(self.store().as_ref(), q, EntityId::new(mid))
    }

    fn ordering_key_in_flight(&self, q: &str, g: &str, key: &str) -> bool {
        self.pending_message_ids(q, Some(g))
            .into_iter()
            .any(|mid| self.read_ordering_key(q, mid).is_some_and(|k| k == key))
    }

    fn read_pending_payload(&self, did: &str) -> Option<Value> {
        let (_, row) = self.find_pending_by_delivery(did)?;
        self.read_message(&row.queue, row.message_id)
    }

    fn purge_queue(&self, txn: &QueueTxn, q: &str) -> Result<usize> {
        let mut ids: Vec<_> = self
            .list_queue_messages(q)
            .into_iter()
            .map(|m| m.id.raw())
            .chain(self.pending_message_ids(q, None))
            .collect();
        sort_dedup(&mut ids);
        let queued = ids.len();
        ids.retain(|&id| {
            self.runtime.queue_message_admitted(
                q,
                EntityId::new(id),
                super::queue_policies::TAKE_MESSAGE,
            )
        });
        for &mid in &ids {
            self.retire_message_mvcc(txn, q, mid)?;
        }
        let old = if ids.len() < queued {
            let store = self.store();
            ids.iter()
                .flat_map(|&mid| message_state_rows(store.as_ref(), q, mid))
                .collect()
        } else {
            let kinds = [
                KIND_PENDING_LC,
                KIND_ACKED_LC,
                KIND_ATTEMPTS_LC,
                KIND_GROUP_OFFSET_LC,
            ];
            self.subject_eids(&kinds, q, None, None)
        };
        for chunk in old.chunks(1024) {
            self.change_meta_rows(chunk, None)?;
        }
        self.hot().invalidate_queue(q);
        Ok(ids.len())
    }

    fn pending_deliveries_for_queue(&self, q: &str) -> Vec<PendingDeliveryView> {
        let (now_i, now_w) = (Instant::now(), now_unix_ns());
        self.subject_rows(KIND_PENDING_LC, q, None, None)
            .into_iter()
            .filter_map(|(_, r)| {
                let p = PendingRow::from_row(&r)?;
                let deadline = if p.lock_deadline_ns >= now_w {
                    now_i + Duration::from_nanos(p.lock_deadline_ns - now_w)
                } else {
                    now_i - Duration::from_nanos(now_w - p.lock_deadline_ns)
                };
                Some(PendingDeliveryView {
                    delivery_id: p.delivery_id,
                    queue: p.queue,
                    message_id: p.message_id,
                    group: p.group,
                    deadline,
                })
            })
            .collect()
    }

    fn reclaim_expired(&self, txn: &QueueTxn, q: &str, now: Instant) -> Result<()> {
        let (now_ns, alone, store) = (
            instant_to_unix_ns(now),
            self.publishes_alone(),
            self.store(),
        );
        let rows = indexed_or(
            queue_storage_index::deadline_rows(&self.runtime, q, now_ns),
            "queue deadline index read failed; using resident fallback",
            || self.subject_rows(KIND_PENDING_LC, q, None, None),
        );
        let (mut expired, mut released) = (Vec::new(), Vec::new());
        for (id, row) in rows {
            if row_text(&row, "kind").as_deref() != Some(KIND_PENDING_LC)
                || !row_u64(&row, "lock_deadline_ns").is_some_and(|d| d <= now_ns)
            {
                continue;
            }
            if let (Some(g), Some(mid)) = (row_text(&row, "group"), row_u64(&row, "message_id")) {
                let cfg = self.lifecycle_config(q);
                let fanout = cfg.mode == QueueMode::Fanout;
                let prior = self.read_attempts_row_only(q, mid, &g);
                let att = if fanout {
                    prior.saturating_add(1)
                } else {
                    (row_u64(&row, "attempts").unwrap_or(1) as u32).max(prior)
                };
                if let Some(target) = cfg.dlq_target.as_deref() {
                    if att >= self.read_max_attempts(q, mid) {
                        let d = row_text(&row, "delivery_id")
                            .ok_or_else(|| unknown_delivery(mid.to_string()))?;
                        self.promote_dlq(txn, &d, fanout, target)?;
                        continue;
                    }
                }
                if prior < att {
                    if alone {
                        let pub_lock = store.vault_publication_lock.lock();
                        if !row_text(&row, "delivery_id").is_none_or(|d| {
                            self.delivery_rows(&d).into_iter().any(|(cur, _)| cur == id)
                        }) {
                            continue;
                        }
                        let (recs, cdc) = self.publish_failed_delivery(id, q, &g, mid, att)?;
                        drop(pub_lock);
                        let _ = self.send_rows(&recs, &cdc);
                        released.push(mid);
                        continue;
                    }
                    self.write_attempts(q, mid, &g, att)?;
                }
            }
            expired.push(id);
            released.extend(row_u64(&row, "message_id"));
        }
        for chunk in expired.chunks(1024) {
            self.change_meta_rows(chunk, None)?;
        }
        if !released.is_empty() {
            let hot = self.hot();
            hot.reload_pending(q);
            let pushed: Vec<_> = released
                .into_iter()
                .filter_map(|id| {
                    match store.try_get(q, EntityId::new(id), usize::MAX).ok()??.kind {
                        EntityKind::QueueMessage { position, .. } => Some((position, id)),
                        _ => None,
                    }
                })
                .collect();
            hot.volatile().record_pushed(q, &pushed, true, true);
        }
        Ok(())
    }

    fn pop_available(
        &self,
        txn: &QueueTxn,
        q: &str,
        side: QueueSide,
        count: usize,
    ) -> Result<Vec<(MessageId, Value)>> {
        self.require_queue(q)?;
        if count == 0 {
            return Ok(Vec::new());
        }
        let (mut popped, done) = self.pop_listed(q, side, count)?;
        if done {
            return Ok(popped);
        }
        let on_branch =
            super::impl_core::capture_current_snapshot().is_some_and(|s| s.branch.is_some());
        for mid in self.available_messages(q, side) {
            if popped.len() >= count {
                break;
            }
            let eid = EntityId::new(mid);
            if !self
                .runtime
                .queue_message_admitted(q, eid, super::queue_policies::TAKE_MESSAGE)
            {
                continue;
            }
            let lock = impl_queue::queue_message_lock_handle(&self.runtime, q, eid);
            let Some(_guard) = lock.try_lock() else {
                continue;
            };
            let store = self.store();
            let _pub = self
                .runtime
                .current_xid()
                .is_some()
                .then(|| store.vault_publication_lock.lock());
            if !impl_queue::queue_message_is_free(&self.runtime, store.as_ref(), q, eid)
                .map_err(queue_error)?
                || self.pending_message_ids(q, None).contains(&mid)
                || self.hot().volatile().is_leased(q, mid, now_unix_ns())
            {
                continue;
            }
            let Some(payload) = self.read_message(q, mid) else {
                continue;
            };
            if self.runtime.queue_autocommit(&store) && !on_branch {
                match self.take_messages(q, vec![mid]) {
                    Ok(taken) if taken.contains(&mid) => popped.push((mid, payload)),
                    Ok(_) => {}
                    Err(e) => return popped_before(popped, e).map(|(p, _)| p),
                }
                continue;
            }
            popped.push((mid, payload));
            self.retire_message_mvcc(txn, q, mid)?;
        }
        if !popped.is_empty() {
            self.hot().invalidate_queue(q);
        }
        Ok(popped)
    }

    fn delete_with_state(&self, txn: &QueueTxn, q: &str, mid: MessageId) -> Result<()> {
        self.require_queue(q)?;
        let store = self.store();
        if vcs_queue::runtime(store.as_ref()).is_some() {
            return delete_message_with_state(Some(&self.runtime), store.as_ref(), q, mid);
        }
        if txn.has_context() {
            return txn.record_pending_tombstone(q, mid);
        }
        let res = delete_message_with_state(Some(&self.runtime), store.as_ref(), q, mid);
        self.hot().invalidate_queue(q);
        res
    }

    fn move_to_queue(
        &self,
        txn: &QueueTxn,
        src: &str,
        dst: &str,
        side: QueueSide,
        count: usize,
    ) -> Result<usize> {
        if count == 0 {
            return Ok(0);
        }
        let store = self.store();
        let popped = self.pop_available(txn, src, side, count)?;
        if popped.is_empty() {
            return Ok(0);
        }
        let xid = self.runtime.write_xid(dst);
        let (positions, _push) = self
            .runtime
            .reserve_queue_positions(&store, dst, reddb_rql::ast::QueueSide::Right, popped.len())
            .map_err(queue_error)?;
        let mut inserted = Vec::with_capacity(popped.len());
        for ((_, payload), &pos) in popped.iter().zip(&positions) {
            match impl_queue::insert_moved_queue_message_payload(&store, dst, pos, payload, xid) {
                Ok(id) => inserted.push(id),
                Err(_) => {
                    for id in inserted {
                        let _ = store.delete(dst, id);
                    }
                    return Err(QueueStoreError::UnknownQueue(dst.to_string()));
                }
            }
        }
        let hot = self.hot();
        hot.invalidate_queue(src);
        hot.invalidate_queue(dst);
        self.runtime
            .send_stored_messages(dst, &inserted)
            .map_err(queue_error)?;
        Ok(popped.len())
    }

    fn reclaim_expired_dedup(&self, _txn: &QueueTxn, q: &str, now_ns: u64) -> Result<usize> {
        let expired = impl_queue::reclaim_expired_queue_dedup(self.store().as_ref(), q, now_ns)
            .map_err(queue_error)?;
        let _ = self.emit_meta_delete_ids(&expired);
        Ok(expired.len())
    }

    fn find_dedup(&self, q: &str, key: &str, now_ns: u64) -> Result<Option<MessageId>> {
        impl_queue::find_queue_dedup(self.store().as_ref(), q, key, now_ns)
            .map(|id| id.map(|id| id.raw()))
            .map_err(queue_error)
    }

    fn record_dedup(
        &self,
        _txn: &QueueTxn,
        q: &str,
        key: &str,
        mid: MessageId,
        exp_ns: u64,
    ) -> Result<()> {
        let id = impl_queue::record_queue_dedup(
            self.store().as_ref(),
            q,
            key,
            EntityId::new(mid),
            exp_ns,
            None,
        )
        .map_err(queue_error)?;
        self.runtime
            .stamp_xmin_if_in_txn(impl_queue::QUEUE_META_COLLECTION, id);
        if !self.publishes_alone() {
            self.runtime
                .record_pending_queue_dedup(current_connection_id(), q, None, key, id);
        }
        self.runtime
            .send_queue_meta(ChangeOperation::Insert, &[id])
            .map_err(queue_error)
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
            named: Some(Box::new(fields)),
            ..Default::default()
        }),
    )
}

fn row_text(r: &RowData, field: &str) -> Option<String> {
    match r.get_field(field)? {
        Value::Text(v) => Some(v.to_string()),
        _ => None,
    }
}

fn row_u64(r: &RowData, field: &str) -> Option<u64> {
    match r.get_field(field)? {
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
    let (now_i, now_w) = (Instant::now(), now_unix_ns());
    if deadline >= now_i {
        now_w + (deadline - now_i).as_nanos() as u64
    } else {
        now_w.saturating_sub((now_i - deadline).as_nanos() as u64)
    }
}

fn new_delivery_id() -> DeliveryId {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let mut bytes = [0u8; 16];
    bytes[..8].copy_from_slice(&COUNTER.fetch_add(1, Ordering::Relaxed).to_le_bytes());
    bytes[8..].copy_from_slice(&now_unix_ns().to_le_bytes());
    base32_lower(&blake3::hash(&bytes).as_bytes()[..15])
}

fn base32_lower(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 32] = b"abcdefghijklmnopqrstuvwxyz234567";
    let mut out = String::with_capacity((bytes.len() * 8).div_ceil(5));
    let (mut buf, mut bits): (u32, u32) = (0, 0);
    for &b in bytes {
        buf = (buf << 8) | b as u32;
        bits += 8;
        while bits >= 5 {
            bits -= 5;
            out.push(ALPHABET[((buf >> bits) & 0x1f) as usize] as char);
        }
    }
    if bits > 0 {
        out.push(ALPHABET[((buf << (5 - bits)) & 0x1f) as usize] as char);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::RedDBOptions;
    use crate::runtime::queue_lifecycle::{QueueLifecycle, RetirementOutcome};
    use crate::storage::query::unified::UnifiedRecord;
    use crate::RedDBRuntime;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Mutex;

    const WORK_DEFAULT_GROUP: &str = "_work_default";

    fn boot() -> RedDBRuntime {
        RedDBRuntime::mem()
    }

    fn open_db(opts: &RedDBOptions) -> RedDBRuntime {
        RedDBRuntime::with_options(opts.clone()).unwrap()
    }

    fn temp_db(name: &str) -> (tempfile::TempDir, RedDBOptions, RedDBRuntime) {
        let dir = tempfile::tempdir().unwrap();
        let opts = RedDBOptions::persistent(dir.path().join(name));
        let rt = open_db(&opts);
        (dir, opts, rt)
    }

    fn push(rt: &RedDBRuntime, q: &str, payload: &str) {
        rt.exec(&format!("QUEUE PUSH {q} '{payload}'"));
    }

    fn push_all(rt: &RedDBRuntime, q: &str, vals: &[&str]) {
        for v in vals {
            push(rt, q, v);
        }
    }

    fn create_q(rt: &RedDBRuntime, ddl: &str, q: &str, groups: &[&str]) {
        rt.exec(ddl);
        for g in groups {
            rt.exec(&format!("QUEUE GROUP CREATE {q} {g}"));
        }
    }

    fn mem_q(ddl: &str, q: &str, groups: &[&str]) -> RedDBRuntime {
        let rt = boot();
        create_q(&rt, ddl, q, groups);
        rt
    }

    fn plen(rt: &RedDBRuntime, q: &str, g: &str) -> usize {
        rt.rows(&format!("QUEUE PENDING {q} GROUP {g}")).len()
    }

    fn rec_u64(r: &UnifiedRecord, col: &str) -> Option<u64> {
        match r.get(col) {
            Some(Value::UnsignedInteger(n)) => Some(*n),
            _ => None,
        }
    }

    fn rec_txt<'a>(r: &'a UnifiedRecord, col: &str) -> Option<&'a str> {
        match r.get(col) {
            Some(Value::Text(s)) => Some(s.as_ref()),
            _ => None,
        }
    }

    fn mark_p(
        ps: &PrimaryQueueStore,
        txn: &QueueTxn,
        q: &str,
        mid: MessageId,
        g: &str,
        c: &str,
        ms: u64,
    ) -> DeliveryId {
        let dl = Instant::now() + Duration::from_millis(ms);
        ps.mark_pending(txn, q, mid, g, c, dl).unwrap()
    }

    fn expire_del(
        rt: &RedDBRuntime,
        ps: &PrimaryQueueStore,
        q: &str,
        did: &str,
        vol: bool,
        fanout: bool,
    ) {
        if vol {
            let v = rt.queue_hot_index().volatile();
            if fanout {
                v.fanout_extend_delivery(q, did, 1, now_unix_ns()).unwrap();
            } else {
                v.extend_delivery(q, did, 1, now_unix_ns()).unwrap();
            }
        } else {
            ps.refresh_pending_deadline(&ps.new_txn(), did, Instant::now())
                .unwrap();
        }
    }

    fn assert_failed_pub_restores(q: &str, vals: &[&str], multi: bool) {
        let rt = boot();
        rt.exec(&format!("CREATE QUEUE {q}"));
        push_all(&rt, q, vals);
        let ps = PrimaryQueueStore::new(rt.clone());
        let msgs = msg_ids(&ps, q);
        let txn = ps.new_txn();
        let dl = Instant::now() + Duration::from_secs(60);
        let mark = || {
            if multi {
                ps.mark_pending_many_for_read(&txn, q, &msgs, "workers", "c", dl, true)
            } else {
                ps.mark_pending_for_read(&txn, q, msgs[0], "workers", "c", dl, true)
                    .map(|x| vec![x])
            }
        };
        let ack = |d: &[String]| {
            if multi {
                ps.ack_many(&txn, d, false)
            } else {
                ps.ack_pending(&txn, &d[0])
            }
        };
        fail_next_wal(&rt);
        assert!(mark().is_err());
        for &m in &msgs {
            assert!(ps.find_pending_by_key(q, m, "workers").is_none());
            assert_eq!(ps.read_attempts(q, m, "workers"), 0);
        }
        let dels: Vec<_> = mark()
            .unwrap()
            .into_iter()
            .map(|(d, a)| {
                assert_eq!(a, 1);
                d
            })
            .collect();
        fail_next_wal(&rt);
        assert!(ack(&dels).is_err());
        for (&m, d) in msgs.iter().zip(&dels) {
            assert!(ps.read_message(q, m).is_some());
            assert_eq!(ps.find_pending_by_key(q, m, "workers"), Some(d.clone()));
            assert_eq!(ps.read_attempts(q, m, "workers"), 1);
        }
        ack(&dels).unwrap();
        if multi {
            assert!(msg_ids(&ps, q).is_empty());
        } else {
            assert!(ps.read_message(q, msgs[0]).is_none());
            assert!(ps.find_pending_by_key(q, msgs[0], "workers").is_none());
        }
    }

    fn push_seq(rt: &RedDBRuntime, q: &str, pfx: &str, n: usize) -> (u64, usize) {
        let vals = (0..n)
            .map(|i| format!("'{pfx}-{i:02}'"))
            .collect::<Vec<_>>()
            .join(", ");
        let res = rt.exec(&format!("QUEUE PUSH {q} BATCH ({vals})"));
        (res.affected_rows, res.result.records.len())
    }

    fn msg_ids(ps: &PrimaryQueueStore, q: &str) -> Vec<MessageId> {
        ps.list_queue_messages(q)
            .into_iter()
            .map(|m| m.id.raw())
            .collect()
    }

    fn rec_str(r: &UnifiedRecord, col: &str) -> String {
        match r.get(col) {
            Some(Value::Text(s)) => s.to_string(),
            other => panic!("{col} {other:?}"),
        }
    }

    fn rg(rt: &RedDBRuntime, q: &str, g: &str, c: &str, n: usize) -> Vec<UnifiedRecord> {
        rt.rows(&format!("QUEUE READ {q} GROUP {g} CONSUMER {c} COUNT {n}"))
    }

    fn read_did(rt: &RedDBRuntime, q: &str, g: &str, c: &str) -> String {
        rec_str(&rg(rt, q, g, c, 1)[0], "delivery_id")
    }

    fn bids(rt: &RedDBRuntime, q: &str, g: &str, n: usize) -> Vec<String> {
        rg(rt, q, g, "c", n)
            .iter()
            .map(|r| format!("'{}'", rec_str(r, "message_id")))
            .collect()
    }

    fn ack_recs(rt: &RedDBRuntime, q: &str, g: &str, recs: &[UnifiedRecord]) {
        let ids = recs
            .iter()
            .map(|r| format!("'{}'", rec_str(r, "message_id")))
            .collect::<Vec<_>>()
            .join(", ");
        rt.exec(&format!("QUEUE ACK {q} BATCH GROUP {g} ({ids})"));
    }

    fn did_cmd(rt: &RedDBRuntime, verb: &str, q: &str, did: &str) {
        rt.exec(&format!("QUEUE {verb} {q} WITH delivery_id = '{did}'"));
    }

    fn fail_next_wal(rt: &RedDBRuntime) {
        rt.db()
            .store()
            .test_fail_deferred_wal_append
            .store(true, Ordering::Release);
    }

    fn chk_meta(ps: &PrimaryQueueStore, kind: &str, q: &str, g: Option<&str>, n: usize) {
        assert_eq!(ps.subject_rows(kind, q, g, None).len(), n);
    }

    fn chk_qlen(rt: &RedDBRuntime, q: &str, n: u64) {
        let got = rt
            .rows(&format!("QUEUE LEN {q}"))
            .first()
            .and_then(|r| r.get("len"))
            .cloned();
        assert_eq!(got, Some(Value::UnsignedInteger(n)));
    }

    fn payloads(recs: &[UnifiedRecord]) -> Vec<Value> {
        recs.iter()
            .filter_map(|r| r.get("payload").cloned())
            .collect()
    }

    fn setup_tx_ack(
        q: &str,
    ) -> (
        RedDBRuntime,
        PrimaryQueueStore,
        QueueTxn,
        MessageId,
        DeliveryId,
    ) {
        let rt = boot();
        rt.exec(&format!("CREATE QUEUE {q}"));
        push(&rt, q, "m");
        let ps = PrimaryQueueStore::new(rt.clone());
        let mid = ps.list_queue_messages(q)[0].id.raw();
        let txn = ps.new_txn();
        let did = mark_p(&ps, &txn, q, mid, "g", "c", 30_000);
        (rt, ps, txn, mid, did)
    }

    fn dids_of(recs: &[UnifiedRecord]) -> Vec<String> {
        recs.iter().map(|r| rec_str(r, "delivery_id")).collect()
    }

    fn bounded_opts(path: &std::path::Path, bounded: bool) -> RedDBOptions {
        RedDBOptions::persistent(path)
            .with_memory_budget(64 << 20)
            .with_bounded_disk_residency(bounded)
    }

    fn run_concurrent_drain(
        rt: &RedDBRuntime,
        q: &str,
        pfx: &str,
        groups: &[&str],
        n_prod: usize,
        batches: usize,
        batch_sz: usize,
        c_per_g: usize,
        empty_lim: u32,
    ) -> usize {
        let (total, done) = (
            n_prod * batches * batch_sz,
            Arc::new(AtomicBool::new(false)),
        );
        let prods: Vec<_> = (0..n_prod)
            .map(|p| {
                let (rt_p, q, pfx) = (rt.clone(), q.to_string(), pfx.to_string());
                std::thread::spawn(move || {
                    for b in 0..batches {
                        let vals: Vec<_> = (0..batch_sz)
                            .map(|i| format!("'{pfx}{p}-b{b}-i{i}'"))
                            .collect();
                        rt_p.exec(&format!("QUEUE PUSH {q} BATCH ({})", vals.join(", ")));
                    }
                })
            })
            .collect();
        let (mut checks, mut cons) = (Vec::new(), Vec::new());
        for &grp in groups {
            let seen = Arc::new(Mutex::new(HashSet::<String>::with_capacity(total)));
            let dups = Arc::new(Mutex::new(Vec::<String>::new()));
            checks.push((Arc::clone(&seen), Arc::clone(&dups)));
            for c in 0..c_per_g {
                let (rt_c, q, g) = (rt.clone(), q.to_string(), grp.to_string());
                let (done_c, seen_c, dups_c) =
                    (Arc::clone(&done), Arc::clone(&seen), Arc::clone(&dups));
                cons.push(std::thread::spawn(move || {
                    let mut empty = 0u32;
                    loop {
                        let recs = rg(&rt_c, &q, &g, &format!("c{c}"), 16);
                        if recs.is_empty() {
                            if done_c.load(Ordering::Acquire) {
                                empty += 1;
                                if empty >= empty_lim {
                                    break;
                                }
                            }
                            std::thread::yield_now();
                            continue;
                        }
                        empty = 0;
                        ack_recs(&rt_c, &q, &g, &recs);
                        let mut guard = seen_c.lock().unwrap();
                        for r in &recs {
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
        for h in prods {
            h.join().unwrap();
        }
        done.store(true, Ordering::Release);
        for h in cons {
            h.join().unwrap();
        }
        for (seen, dups) in checks {
            let d = dups.lock().unwrap();
            assert!(d.is_empty(), "{d:?}");
            assert_eq!(seen.lock().unwrap().len(), total);
        }
        total
    }

    #[cfg(unix)]
    fn committed_queue_batches(path: &std::path::Path) -> usize {
        use crate::storage::wal::{WalReader, WalRecord::TxCommitBatch};
        WalReader::open(reddb_file::unified_wal_path(path))
            .unwrap()
            .iter()
            .collect::<std::io::Result<Vec<_>>>()
            .unwrap()
            .into_iter()
            .filter(|(_, r)| matches!(r, TxCommitBatch { .. }))
            .count()
    }

    #[cfg(unix)]
    #[test]
    fn concurrent_queue_delivery_and_ack_preserve_ownership_after_cold_boot() {
        const C: usize = 8;
        const N: usize = 4;
        for bounded in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("concurrent.rdb");
            let opts = || {
                bounded_opts(&path, bounded)
                    .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped)
                    .with_group_commit_window_ms(20)
                    .with_group_commit_max_statements(C)
            };
            let rt = open_db(&opts());
            create_q(&rt, "CREATE QUEUE competing", "competing", &["workers"]);
            for m in 0..C * N {
                push(&rt, "competing", &format!("message-{m}"));
            }
            rt.checkpoint().unwrap();
            let before_del = bounded.then(|| committed_queue_batches(&path));
            let start = Arc::new(std::sync::Barrier::new(C));
            let deliveries = std::thread::scope(|s| {
                let rs: Vec<_> = (0..C)
                    .map(|c| {
                        let (rt, start) = (&rt, Arc::clone(&start));
                        s.spawn(move || {
                            super::super::impl_core::set_current_connection_id(80_000 + c as u64);
                            start.wait();
                            let recs = rg(rt, "competing", "workers", &format!("c{c}"), N);
                            assert_eq!(recs.len(), N);
                            recs.iter()
                                .map(|r| rec_str(r, "message_id"))
                                .collect::<Vec<_>>()
                        })
                    })
                    .collect();
                rs.into_iter()
                    .map(|r| r.join().unwrap())
                    .collect::<Vec<_>>()
            });
            assert_eq!(
                deliveries.iter().flatten().collect::<HashSet<_>>().len(),
                C * N
            );
            if let Some(b) = before_del {
                let batches = committed_queue_batches(&path) - b;
                assert!(batches > 0 && batches < C);
            }
            assert!(bids(&rt, "competing", "workers", 1).is_empty());
            let start = Arc::new(std::sync::Barrier::new(C + 1));
            let before_ack = bounded.then(|| committed_queue_batches(&path));
            std::thread::scope(|s| {
                let ws: Vec<_> = (0..=C)
                    .map(|w| {
                        let (rt, start, ids) = (&rt, Arc::clone(&start), &deliveries[w % C]);
                        s.spawn(move || {
                            super::super::impl_core::set_current_connection_id(81_000 + w as u64);
                            let ids: Vec<_> = ids.iter().map(|id| format!("'{id}'")).collect();
                            let sql = format!(
                                "QUEUE ACK competing BATCH GROUP workers ({})",
                                ids.join(",")
                            );
                            start.wait();
                            rt.execute_query(&sql).is_ok()
                        })
                    })
                    .collect();
                let ok: Vec<_> = ws.into_iter().map(|w| w.join().unwrap()).collect();
                assert_ne!(ok[0], ok[C]);
                assert!(ok[1..C].iter().all(|s| *s));
            });
            if let Some(b) = before_ack {
                let batches = committed_queue_batches(&path) - b;
                assert!(batches > 0 && batches < C);
            }
            drop(rt);
            for _ in 0..3 {
                let rt = open_db(&opts());
                assert!(bids(&rt, "competing", "workers", C * N).is_empty());
                assert_eq!(plen(&rt, "competing", "workers"), 0);
                assert!(rt.rows("QUEUE PEEK competing 100").is_empty());
                rt.checkpoint().unwrap();
            }
        }
    }

    #[test]
    fn ack_batch_validates_all_handles_and_preserves_fanout_groups() {
        let rt = boot();
        for mode in ["WORK", "FANOUT"] {
            let q = format!("batch_{}", mode.to_lowercase());
            create_q(&rt, &format!("CREATE QUEUE {q} {mode}"), &q, &["a", "b"]);
            push_all(&rt, &q, &["one", "two", "three"]);
            let ids = bids(&rt, &q, "a", 3);
            assert_eq!(ids.len(), 3);
            for bad in [
                format!("{}, '99999999'", ids[0]),
                format!("{}, {}", ids[0], ids[0]),
            ] {
                let sql = format!("QUEUE ACK {q} BATCH GROUP a ({bad})");
                assert!(rt.execute_query(&sql).is_err());
                assert_eq!(plen(&rt, &q, "a"), 3);
            }
            rt.exec(&format!("QUEUE ACK {q} BATCH GROUP a ({})", ids.join(",")));
            assert!(bids(&rt, &q, "a", 3).is_empty());
            assert_eq!(
                bids(&rt, &q, "b", 3).len(),
                if mode == "FANOUT" { 3 } else { 0 }
            );
        }
    }

    #[test]
    fn ack_batch_rollback_restores_messages() {
        let rt = mem_q("CREATE QUEUE batch_tx", "batch_tx", &["workers"]);
        push_all(&rt, "batch_tx", &["one", "two"]);
        let ids = bids(&rt, "batch_tx", "workers", 2);
        let ack = format!("QUEUE ACK batch_tx BATCH GROUP workers ({})", ids.join(","));
        rt.exec("BEGIN");
        rt.exec(&ack);
        rt.exec("ROLLBACK");
        assert_eq!(rt.rows("SELECT payload FROM QUEUE batch_tx").len(), 2);
        assert!(bids(&rt, "batch_tx", "workers", 2).is_empty());
        rt.exec(&ack);
        assert!(rt.rows("SELECT payload FROM QUEUE batch_tx").is_empty());
    }

    #[test]
    fn queue_table_join_filters_relevance_without_consuming_messages() {
        let rt = boot();
        rt.exec("CREATE QUEUE email_jobs");
        rt.exec("CREATE TABLE recipients (email TEXT, opened BOOLEAN)");
        rt.exec("INSERT INTO recipients (email, opened) VALUES ('a@example.com', false), ('b@example.com', true)");
        push_all(&rt, "email_jobs", &["a@example.com", "b@example.com"]);
        let sql = "SELECT q.payload FROM email_jobs q JOIN recipients r ON q.payload = r.email WHERE r.opened = false";
        let rel = rt.rows(sql);
        assert_eq!(rel.len(), 1);
        assert_eq!(rec_txt(&rel[0], "q.payload"), Some("a@example.com"));
        rt.exec("UPDATE recipients SET opened = true WHERE email = 'a@example.com'");
        assert!(rt.rows(sql).is_empty());
        assert_eq!(rt.rows("QUEUE PEEK email_jobs 10").len(), 2);
    }

    #[cfg(unix)]
    #[test]
    fn paged_delivery_and_ack_each_publish_one_wal_batch() {
        use crate::api::DurabilityMode;
        for mode in [DurabilityMode::Strict, DurabilityMode::WalDurableGrouped] {
            for count in [3usize, 257] {
                let dir = tempfile::tempdir().unwrap();
                let path = dir.path().join("data.rdb");
                let opts = bounded_opts(&path, true).with_durability_mode(mode);
                let rt = open_db(&opts);
                create_q(&rt, "CREATE QUEUE batches", "batches", &["workers"]);
                for _ in 0..count {
                    push(&rt, "batches", "payload");
                }
                rt.checkpoint().unwrap();
                let before = committed_queue_batches(&path);
                let recs = rg(&rt, "batches", "workers", "c", count);
                assert_eq!(committed_queue_batches(&path) - before, count.div_ceil(256));
                assert_eq!(recs.len(), count);
                let before = committed_queue_batches(&path);
                for chunk in recs.chunks(256) {
                    ack_recs(&rt, "batches", "workers", chunk);
                }
                assert_eq!(committed_queue_batches(&path) - before, count.div_ceil(256));
            }
        }
    }

    #[test]
    fn failed_delivery_and_ack_do_not_publish_partial_queue_state() {
        assert_failed_pub_restores("publication_queue", &["payload"], false);
    }

    #[test]
    fn a_queue_change_without_a_record_for_the_replicas_is_an_error() {
        let opts = RedDBOptions::in_memory()
            .with_replication(crate::replication::ReplicationConfig::primary());
        let rt = RedDBRuntime::with_options(opts).unwrap();
        let ps = PrimaryQueueStore::new(rt.clone());
        rt.db()
            .store()
            .get_or_create_collection(QUEUE_META_COLLECTION);
        let c = QueueMetaCdcChanges {
            deleted: vec![EntityId::new(7)],
            inserted: Vec::new(),
        };
        fail_next_wal(&rt);
        assert!(matches!(
            ps.emit_meta_cdc(&c),
            Err(QueueStoreError::NotRecorded)
        ));
        ps.emit_meta_cdc(&c).unwrap();
    }

    #[test]
    fn a_full_dead_letter_queue_does_not_keep_the_other_messages_from_the_reader() {
        let rt = boot();
        rt.exec("CREATE QUEUE dead MAX_SIZE 1");
        rt.exec("CREATE QUEUE jobs WORK MAX_ATTEMPTS 1");
        push(&rt, "dead", "already there");
        push_all(&rt, "jobs", &["used up", "new"]);
        let cfg = LifecycleConfig {
            dlq_target: Some("dead".into()),
            ..LifecycleConfig::default()
        };
        let jobs = QueueLifecycle::new(PrimaryQueueStore::new(rt.clone()), cfg);
        let ps = PrimaryQueueStore::new(rt);
        let txn = ps.new_txn();
        let first = jobs.group_read(&txn, "jobs", "workers", "c", 1).unwrap();
        ps.release_pending(&txn, &first[0].delivery_id).unwrap();
        let second = jobs.group_read(&txn, "jobs", "workers", "c", 2).unwrap();
        assert_eq!((second.len(), &second[0].payload), (1, &Value::text("new")));
        let retry_id = ps
            .find_pending_by_key("jobs", first[0].message_id, "workers")
            .unwrap();
        ps.release_pending(&txn, &retry_id).unwrap();
        assert!(jobs.group_read(&txn, "jobs", "workers", "c", 2).is_err());
    }

    #[test]
    fn failed_multi_message_publication_restores_every_delivery_and_ack() {
        assert_failed_pub_restores("batch_failure", &["one", "two", "three"], true);
    }

    #[test]
    fn queue_selection_and_next_position_do_not_copy_payloads() {
        use crate::storage::no_malloc_hot_paths::measure_allocations;
        let observe = |bytes| {
            let rt = boot();
            let mgr = rt.db().store().get_or_create_collection("projection");
            for id in (1..=128).rev() {
                let kind = EntityKind::QueueMessage {
                    queue: "projection".into(),
                    position: id * 10,
                };
                let data = QueueMessageData {
                    payload: Value::Blob(vec![7; bytes]),
                    priority: None,
                    enqueued_at_ns: 0,
                    attempts: 0,
                    max_attempts: 0,
                    acked: id == 64,
                };
                mgr.insert(UnifiedEntity::new(
                    EntityId::new(id),
                    kind,
                    EntityData::QueueMessage(Box::new(data)),
                ))
                .unwrap();
            }
            let ps = PrimaryQueueStore::new(rt);
            let ((l, r, next), allocs) = measure_allocations(|| {
                (
                    ps.available_messages("projection", QueueSide::Left),
                    ps.available_messages("projection", QueueSide::Right),
                    ps.next_position("projection").unwrap(),
                )
            });
            let exp: Vec<_> = (1..=128).filter(|&id| id != 64).collect();
            assert_eq!(l, exp);
            assert_eq!(r, exp.into_iter().rev().collect::<Vec<_>>());
            assert_eq!(next, 1281);
            allocs
        };
        let (empty, large) = (observe(0), observe(32 * 1024));
        assert!(large.allocated_bytes <= empty.allocated_bytes + 64 * 1024);
        eprintln!(
            "queue selection allocated bytes, empty/32 KiB payload: {} / {}",
            empty.allocated_bytes, large.allocated_bytes
        );
    }

    #[test]
    fn lifecycle_config_reads_from_descriptor() {
        let rt = boot();
        rt.exec("CREATE QUEUE qcfg MAX_ATTEMPTS 7 LOCK_DEADLINE_MS 4000 WITH DLQ qcfg_dlq");
        push(&rt, "qcfg", "p");
        let ps = PrimaryQueueStore::new(rt);
        let cfg = ps.lifecycle_config("qcfg");
        assert_eq!(cfg.lock_duration, Duration::from_millis(4000));
        assert_eq!(cfg.dlq_target.as_deref(), Some("qcfg_dlq"));
        let msgs = ps.list_queue_messages("qcfg");
        assert_eq!(msgs.len(), 1);
        assert_eq!(ps.read_max_attempts("qcfg", msgs[0].id.raw()), 7);
    }

    #[test]
    fn queue_delivery_and_ack_do_not_scan_catalog_payloads() {
        let rt = boot();
        rt.exec("CREATE TABLE unrelated (id INT)");
        for id in 0..64 {
            rt.exec(&format!("INSERT INTO unrelated (id) VALUES ({id})"));
        }
        create_q(&rt, "CREATE QUEUE hot_queue", "hot_queue", &["workers"]);
        for batch in [false, true] {
            push(&rt, "hot_queue", "payload");
            crate::catalog::take_observed_entities_for_test();
            let id = &bids(&rt, "hot_queue", "workers", 1)[0];
            let sql = if batch {
                format!("QUEUE ACK hot_queue BATCH GROUP workers ({id})")
            } else {
                format!("QUEUE ACK hot_queue GROUP workers {id}")
            };
            rt.exec(&sql);
            assert_eq!(crate::catalog::take_observed_entities_for_test(), 0);
        }
    }

    #[test]
    fn queue_lifecycle_policy_tracks_alter_and_cold_boot() {
        let dir = tempfile::tempdir().unwrap();
        let opts = bounded_opts(&dir.path().join("data.rdb"), true);
        for boot_i in 0..3 {
            let rt =
                crate::storage::RedDB::with_disk_residency_for_qualification(|| open_db(&opts));
            if boot_i == 0 {
                rt.exec("CREATE QUEUE policies FANOUT LOCK_DEADLINE_MS 4000 WITH DLQ failures");
            }
            let ps = PrimaryQueueStore::new(rt.clone());
            let check = |mode, ms, dlq| {
                let c = ps.lifecycle_config("policies");
                assert_eq!((c.mode, c.lock_duration), (mode, Duration::from_millis(ms)));
                assert_eq!(c.dlq_target.as_deref(), Some(dlq));
            };
            if boot_i < 2 {
                check(QueueMode::Fanout, 4000, "failures");
            } else {
                check(QueueMode::Work, 9000, "other_failures");
            }
            if boot_i == 1 {
                rt.exec("ALTER QUEUE policies SET MODE WORK");
                rt.exec("ALTER QUEUE policies SET LOCK_DEADLINE_MS 9000");
                rt.exec("ALTER QUEUE policies SET DLQ other_failures");
                check(QueueMode::Work, 9000, "other_failures");
            }
            rt.checkpoint().unwrap();
        }
    }

    #[test]
    fn lifecycle_config_falls_back_to_defaults_for_unknown_queue() {
        use reddb_rql::ast::DEFAULT_QUEUE_LOCK_DEADLINE_MS;
        let ps = PrimaryQueueStore::new(boot());
        let cfg = ps.lifecycle_config("missing");
        assert_eq!(
            cfg.lock_duration,
            Duration::from_millis(DEFAULT_QUEUE_LOCK_DEADLINE_MS)
        );
        assert!(cfg.dlq_target.is_none());
        assert_eq!(
            ps.read_max_attempts("missing", 0),
            DEFAULT_READ_MAX_ATTEMPTS
        );
    }

    #[test]
    fn deliver_then_ack_round_trip_against_real_engine() {
        let rt = boot();
        rt.exec("CREATE QUEUE qround");
        push_all(&rt, "qround", &["alpha", "beta"]);
        let lc = QueueLifecycle::new(PrimaryQueueStore::new(rt), LifecycleConfig::default());
        let t = QueueTxn::new();
        let a = lc.deliver(&t, "qround", "workers", 1).unwrap();
        assert_eq!((a.len(), &a[0].payload), (1, &Value::text("alpha")));
        assert!(!a[0].delivery_id.is_empty());
        let b = lc.deliver(&t, "qround", "workers", 1).unwrap();
        assert_eq!((b.len(), &b[0].payload), (1, &Value::text("beta")));
        assert_ne!(b[0].delivery_id, a[0].delivery_id);
        lc.ack(&t, &a[0].delivery_id).unwrap();
        assert_eq!(msg_ids(&lc.store_ref(), "qround").len(), 1);
        lc.ack(&t, &b[0].delivery_id).unwrap();
        assert!(msg_ids(&lc.store_ref(), "qround").is_empty());
    }

    #[test]
    fn nack_requeues_below_max_then_promotes_to_dlq_against_real_engine() {
        let rt = boot();
        rt.exec("CREATE QUEUE qdlq MAX_ATTEMPTS 2 WITH DLQ qdlq_dlq");
        push(&rt, "qdlq", "payload");
        let ps = PrimaryQueueStore::new(rt);
        let cfg = ps.lifecycle_config("qdlq");
        let lc = QueueLifecycle::new(ps, cfg);
        let t = QueueTxn::new();
        for _ in 0..2 {
            let b = lc.deliver(&t, "qdlq", "workers", 1).unwrap();
            assert_eq!(b[0].payload, Value::text("payload"));
            lc.nack(&t, &b[0].delivery_id).unwrap();
        }
        let exp = [
            RetirementOutcome::Requeued,
            RetirementOutcome::MovedToDlq("qdlq_dlq".into()),
        ];
        assert_eq!(lc.recorded_outcomes(), exp);
        assert!(lc.deliver(&t, "qdlq", "workers", 1).unwrap().is_empty());
        let dlq = lc.store_ref().list_queue_messages("qdlq_dlq");
        assert_eq!(dlq.len(), 1);
        let got = lc.store_ref().read_message("qdlq_dlq", dlq[0].id.raw());
        assert_eq!(got, Some(Value::text("payload")));
    }

    #[test]
    fn mark_pending_persists_delivery_id_and_lock_deadline() {
        let rt = boot();
        rt.exec("CREATE QUEUE qpersist");
        push(&rt, "qpersist", "p1");
        let ps = PrimaryQueueStore::new(rt);
        let msgs = ps.list_queue_messages("qpersist");
        assert_eq!(msgs.len(), 1);
        let (mid, t) = (msgs[0].id.raw(), QueueTxn::new());
        let id = mark_p(&ps, &t, "qpersist", mid, "g", "c", 1500);
        assert!(!id.is_empty() && id.chars().all(|c| matches!(c, 'a'..='z' | '2'..='7')));
        let (obs, now) = (ps.read_lock_deadline(&id).unwrap(), Instant::now());
        assert!(obs >= now && obs - now <= Duration::from_millis(2500));
        assert_eq!(id, mark_p(&ps, &t, "qpersist", mid, "g", "c", 2000));
    }

    #[test]
    fn mark_pending_on_unknown_queue_errors() {
        let ps = PrimaryQueueStore::new(boot());
        let dl = Instant::now() + Duration::from_secs(1);
        let err = ps
            .mark_pending(&QueueTxn::new(), "nope", 1, "g", "c", dl)
            .unwrap_err();
        assert!(matches!(err, QueueStoreError::UnknownQueue(_)));
    }

    #[test]
    fn cold_reopen_uses_persisted_queue_indices_without_changing_ack_retry() {
        const Q: &str = "indexed_queue";
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("queues.rdb");
        let prof = crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection();
        let opts = RedDBOptions::persistent(path.clone())
            .with_memory_budget(64 << 20)
            .with_storage_profile(prof)
            .unwrap();
        let open_q =
            || crate::storage::RedDB::with_disk_residency_for_qualification(|| open_db(&opts));
        let (mid, did) = {
            let rt = open_db(&opts);
            rt.exec("CREATE QUEUE indexed_queue MAX_ATTEMPTS 7");
            push_all(&rt, Q, &["first", "second"]);
            let seed = PrimaryQueueStore::new(rt.clone());
            let mid = seed.list_queue_messages(Q)[0].id.raw();
            let txn = QueueTxn::new();
            let did = mark_p(&seed, &txn, Q, mid, "workers", "worker-1", 30_000);
            assert_eq!(seed.bump_attempt(&txn, &did).unwrap().attempts, 1);
            assert!(rt.result_cache_snapshot().0.is_some());
            rt.flush().unwrap();
            (mid, did)
        };
        {
            let rt = open_q();
            assert!(queue_storage_index::ordered_messages(&rt, Q)
                .unwrap()
                .is_some());
            assert!(queue_storage_index::delivery_rows(&rt, &did)
                .unwrap()
                .is_some());
            let ps = PrimaryQueueStore::new(rt);
            assert_eq!(ps.read_message(Q, mid), Some(Value::text("first")));
            assert_eq!(ps.read_max_attempts(Q, mid), 7);
            let r = ps.read_pending_attempt(&did).unwrap();
            assert_eq!((r.message_id, r.attempts), (mid, 1));
            ps.ack_pending(&QueueTxn::new(), &did).unwrap();
            assert_eq!(ps.available_messages(Q, QueueSide::Left).len(), 1);
            ps.runtime.flush().unwrap();
            let store = ps.runtime.db().store();
            let ver = store.pager().unwrap().header().unwrap().version;
            assert!(ver >= reddb_file::file_format::PAGE_RESULT_CACHE_DISK_FILE_VERSION);
        }
        let (mut w_pages, mut w_bytes, mut pub_roots) = (0, 0, None);
        for boot_i in 0..5 {
            let rt = open_q();
            assert!(queue_storage_index::ordered_messages(&rt, Q)
                .unwrap()
                .is_some());
            rt.flush().unwrap();
            let store = rt.db().store();
            let roots = queue_storage_index::published_roots(store.as_ref(), Q).unwrap();
            match &pub_roots {
                Some(exp) => assert_eq!(&roots, exp),
                None => pub_roots = Some(roots),
            }
            let pages = store.pager().unwrap().page_count().unwrap();
            let bytes = std::fs::metadata(&path).unwrap().len();
            if boot_i == 1 {
                (w_pages, w_bytes) = (pages, bytes);
            } else if boot_i > 1 {
                assert!(pages <= w_pages + 32);
                assert!(bytes <= w_bytes + 32 * crate::storage::engine::PAGE_SIZE as u64);
            }
        }
    }

    #[test]
    fn ack_unknown_delivery_errors() {
        let ps = PrimaryQueueStore::new(boot());
        let err = ps.ack_pending(&QueueTxn::new(), "nope").unwrap_err();
        assert!(matches!(err, QueueStoreError::UnknownDelivery(_)));
    }

    #[test]
    fn legacy_pending_is_resolvable_and_ackable_via_lifecycle() {
        let rt = boot();
        rt.exec("CREATE QUEUE qlegacy");
        push(&rt, "qlegacy", "legacy-payload");
        rt.exec("QUEUE READ qlegacy CONSUMER c1 COUNT 1");
        let ps = PrimaryQueueStore::new(rt);
        let msgs = ps.list_queue_messages("qlegacy");
        assert_eq!(msgs.len(), 1);
        let mid = msgs[0].id.raw();
        let did = ps
            .find_pending_by_key("qlegacy", mid, WORK_DEFAULT_GROUP)
            .unwrap();
        assert!(!did.is_empty());
        let again = ps.find_pending_by_key("qlegacy", mid, WORK_DEFAULT_GROUP);
        assert_eq!(again.as_deref(), Some(did.as_str()));
        ps.ack_pending(&QueueTxn::new(), &did).unwrap();
        assert!(ps.list_queue_messages("qlegacy").is_empty());
    }

    #[test]
    fn legacy_pending_excluded_from_available_and_counters_agree() {
        let rt = boot();
        rt.exec("CREATE QUEUE qcount");
        push(&rt, "qcount", "p");
        rt.exec("QUEUE READ qcount CONSUMER c1 COUNT 1");
        let ps = PrimaryQueueStore::new(rt);
        let mid = ps.list_queue_messages("qcount")[0].id.raw();
        assert!(ps.available_messages("qcount", QueueSide::Left).is_empty());
        let _ = ps
            .find_pending_by_key("qcount", mid, WORK_DEFAULT_GROUP)
            .unwrap();
        assert_eq!(ps.read_attempts("qcount", mid, WORK_DEFAULT_GROUP), 1);
        let cnt = ps
            .pending_message_ids("qcount", None)
            .iter()
            .filter(|&&m| m == mid)
            .count();
        assert_eq!(cnt, 1);
    }

    #[test]
    fn lifecycle_ack_rolled_back_revives_message() {
        let (rt, ps, txn, _, did) = setup_tx_ack("qrollback");
        rt.exec("BEGIN");
        ps.ack_pending(&txn, &did).unwrap();
        rt.exec("ROLLBACK");
        assert_eq!(rt.rows("QUEUE READ qrollback CONSUMER c COUNT 5").len(), 1);
    }

    #[test]
    fn lifecycle_ack_committed_removes_message_matches_legacy() {
        let (rt, ps, txn, mid, did) = setup_tx_ack("qcommit");
        rt.exec("BEGIN");
        ps.ack_pending(&txn, &did).unwrap();
        rt.exec("COMMIT");
        assert!(rt.rows("QUEUE READ qcommit CONSUMER c COUNT 5").is_empty());
        let exp = crate::storage::queue::lifecycle::TombstoneRecord {
            queue: "qcommit".into(),
            message_id: mid,
        };
        assert_eq!(txn.recorded_tombstones(), vec![exp]);
    }

    #[test]
    fn fanout_ack_retires_only_caller_group_against_real_engine() {
        let rt = boot();
        rt.exec("CREATE QUEUE qfan FANOUT");
        push(&rt, "qfan", "shared");
        let ps = PrimaryQueueStore::new(rt);
        let cfg = ps.lifecycle_config("qfan");
        assert_eq!(cfg.mode, QueueMode::Fanout);
        let lc = QueueLifecycle::new(ps, cfg);
        let t = QueueTxn::new();
        let a = lc.deliver(&t, "qfan", "subs.a", 1).unwrap();
        let b = lc.deliver(&t, "qfan", "subs.b", 1).unwrap();
        assert_eq!(
            (&a[0].payload, &b[0].payload),
            (&Value::text("shared"), &Value::text("shared"))
        );
        assert_ne!(a[0].delivery_id, b[0].delivery_id);
        lc.ack(&t, &a[0].delivery_id).unwrap();
        assert!(lc.deliver(&t, "qfan", "subs.a", 1).unwrap().is_empty());
        lc.ack(&t, &b[0].delivery_id).unwrap();
    }

    #[test]
    fn push_batch_delivers_fifo_skips_first_attempts_row_and_acks_cleanly() {
        let rt = mem_q("CREATE QUEUE qbatch", "qbatch", &["workers"]);
        assert_eq!(push_seq(&rt, "qbatch", "msg", 32), (32, 32));
        let recs = rg(&rt, "qbatch", "workers", "c0", 32);
        assert_eq!(recs.len(), 32);
        for (i, rec) in recs.iter().enumerate() {
            let exp = Value::text(format!("msg-{i:02}"));
            assert_eq!(rec.get("payload"), Some(&exp));
            assert_eq!(rec_u64(rec, "delivery_count"), Some(1));
        }
        let ps = PrimaryQueueStore::new(rt.clone());
        chk_meta(&ps, KIND_ATTEMPTS_LC, "qbatch", None, 0);
        chk_meta(&ps, KIND_PENDING_LC, "qbatch", None, 32);
        ack_recs(&rt, "qbatch", "workers", &recs);
        chk_qlen(&rt, "qbatch", 0);
        chk_meta(&ps, KIND_PENDING_LC, "qbatch", None, 0);
    }

    #[test]
    fn merged_attempts_persist_across_reopen_and_nack_reaches_dlq() {
        let (_dir, opts, rt) = temp_db("queue_attempts_reopen.rdb");
        let ddl = "CREATE QUEUE qretry MAX_ATTEMPTS 2 WITH DLQ qretry_dlq";
        create_q(&rt, ddl, "qretry", &["workers"]);
        push(&rt, "qretry", "job-1");
        let r1 = rg(&rt, "qretry", "workers", "c0", 1);
        assert_eq!((r1.len(), rec_u64(&r1[0], "delivery_count")), (1, Some(1)));
        let did1 = rec_str(&r1[0], "delivery_id");
        let raw_mid = rec_str(&r1[0], "message_id");
        let mid: u64 = raw_mid.trim_start_matches('e').parse().unwrap();
        rt.flush().unwrap();
        drop(rt);
        let rt2 = open_db(&opts);
        let ps2 = PrimaryQueueStore::new(rt2.clone());
        assert_eq!(ps2.read_attempts("qretry", mid, "workers"), 1);
        assert_eq!(ps2.read_pending_attempt(&did1).unwrap().attempts, 1);
        did_cmd(&rt2, "NACK", "qretry", &did1);
        let r2 = rg(&rt2, "qretry", "workers", "c0", 1);
        assert_eq!((r2.len(), rec_u64(&r2[0], "delivery_count")), (1, Some(2)));
        did_cmd(&rt2, "NACK", "qretry", &rec_str(&r2[0], "delivery_id"));
        let dlq = rt2.rows("QUEUE POP qretry_dlq COUNT 5");
        assert_eq!((dlq.len(), rec_txt(&dlq[0], "payload")), (1, Some("job-1")));
    }

    #[test]
    fn merged_attempts_preserved_across_lease_expiry_reclaim() {
        let ddl = "CREATE QUEUE qexpire MAX_ATTEMPTS 5 LOCK_DEADLINE_MS 50";
        let rt = mem_q(ddl, "qexpire", &["workers"]);
        push(&rt, "qexpire", "exp-job");
        let r1 = rg(&rt, "qexpire", "workers", "c0", 1);
        assert_eq!(rec_u64(&r1[0], "delivery_count"), Some(1));
        std::thread::sleep(Duration::from_millis(80));
        let r2 = rg(&rt, "qexpire", "workers", "c1", 1);
        assert_eq!((r2.len(), rec_u64(&r2[0], "delivery_count")), (1, Some(2)));
    }

    #[test]
    fn push_batch_respects_transaction_rollback_and_commit() {
        let rt = mem_q("CREATE QUEUE qtxn", "qtxn", &["workers"]);
        rt.exec("BEGIN");
        rt.exec("QUEUE PUSH qtxn BATCH ('rb1', 'rb2', 'rb3')");
        rt.exec("ROLLBACK");
        assert!(rg(&rt, "qtxn", "workers", "c0", 10).is_empty());
        rt.exec("BEGIN");
        rt.exec("QUEUE PUSH qtxn BATCH ('ok1', 'ok2')");
        rt.exec("COMMIT");
        let got = payloads(&rg(&rt, "qtxn", "workers", "c0", 10));
        assert_eq!(got, vec![Value::text("ok1"), Value::text("ok2")]);
    }

    #[test]
    fn concurrent_push_batch_read_and_ack_batch_preserves_exact_integrity() {
        let rt = mem_q("CREATE QUEUE qconc", "qconc", &["workers"]);
        run_concurrent_drain(&rt, "qconc", "p", &["workers"], 4, 15, 16, 4, 5);
        chk_qlen(&rt, "qconc", 0);
    }

    #[test]
    fn b170c_dlq_reads_use_target_policy_after_nack_or_expiry() {
        for volatile in [false, true] {
            for (expire, reopen) in [(false, false), (false, true), (true, false), (true, true)] {
                let (_dir, opts, rt) = temp_db("promote.rdb");
                let dur = if volatile { "VOLATILE" } else { "DURABLE" };
                create_q(
                    &rt,
                    "CREATE QUEUE dead MAX_ATTEMPTS 7",
                    "dead",
                    &["readers"],
                );
                let ddl = format!("CREATE QUEUE jobs LEASE_DURABILITY {dur} MAX_ATTEMPTS 1 LOCK_DEADLINE_MS 600000 WITH DLQ dead");
                create_q(&rt, &ddl, "jobs", &["workers"]);
                push(&rt, "jobs", "poison");
                let id = read_did(&rt, "jobs", "workers", "c");
                let ps = PrimaryQueueStore::new(rt.clone());
                if expire {
                    expire_del(&rt, &ps, "jobs", &id, volatile, false);
                    assert!(rg(&rt, "jobs", "workers", "c", 1).is_empty());
                } else {
                    let nack = format!("QUEUE NACK jobs WITH delivery_id = '{id}'");
                    fail_next_wal(&rt);
                    assert!(rt.execute_query(&nack).is_err());
                    assert_eq!(msg_ids(&ps, "jobs").len(), 1);
                    assert!(msg_ids(&ps, "dead").is_empty());
                    rt.exec(&nack);
                }
                assert!(msg_ids(&ps, "jobs").is_empty());
                let ids = msg_ids(&ps, "dead");
                assert_eq!(ids.len(), 1);
                assert_eq!(ps.read_max_attempts("dead", ids[0]), 7);
                drop(ps);
                let rt = if reopen {
                    rt.checkpoint().unwrap();
                    drop(rt);
                    open_db(&opts)
                } else {
                    rt
                };
                let p = rg(&rt, "dead", "readers", "d", 1);
                assert_eq!((p.len(), rec_txt(&p[0], "payload")), (1, Some("poison")));
                assert_eq!(rec_u64(&p[0], "delivery_count"), Some(1));
            }
        }
    }

    #[test]
    fn b170c_fanout_expiry_promotes_only_the_exhausted_group() {
        for dur in ["DURABLE", "VOLATILE"] {
            let rt = boot();
            rt.exec("CREATE QUEUE dead MAX_ATTEMPTS 7");
            let ddl = format!("CREATE QUEUE jobs FANOUT LEASE_DURABILITY {dur} MAX_ATTEMPTS 2 LOCK_DEADLINE_MS 600000 WITH DLQ dead");
            create_q(&rt, &ddl, "jobs", &["workers", "observers"]);
            push(&rt, "jobs", "poison");
            let ps = PrimaryQueueStore::new(rt.clone());
            for _ in 0..2 {
                let id = read_did(&rt, "jobs", "workers", "c");
                expire_del(&rt, &ps, "jobs", &id, dur == "VOLATILE", true);
            }
            assert!(rg(&rt, "jobs", "workers", "c", 1).is_empty());
            assert_eq!(msg_ids(&ps, "dead").len(), 1);
            let obs = rg(&rt, "jobs", "observers", "d", 1);
            assert_eq!(rec_txt(&obs[0], "payload"), Some("poison"));
            assert!(rg(&rt, "jobs", "workers", "c", 1).is_empty());
            assert_eq!(msg_ids(&ps, "dead").len(), 1);
        }
    }

    #[test]
    fn b170a_volatile_restart_rejects_stale_work_and_fanout_handles() {
        for mode in ["", "FANOUT"] {
            let (_dir, opts, rt) = temp_db("volatile.rdb");
            let read_dids = |rt: &RedDBRuntime| {
                let recs = rg(rt, "jobs", "workers", "c", 2);
                assert_eq!(recs.len(), 2);
                dids_of(&recs)
            };
            let ddl = format!(
                "CREATE QUEUE jobs {mode} LEASE_DURABILITY VOLATILE LOCK_DEADLINE_MS 600000"
            );
            create_q(&rt, &ddl, "jobs", &["workers"]);
            rt.exec("QUEUE PUSH jobs BATCH ('one', 'two')");
            let stale = read_dids(&rt);
            rt.flush().unwrap();
            drop(rt);
            let rt = open_db(&opts);
            let live = read_dids(&rt);
            for id in &stale {
                assert!(!live.contains(id));
                for verb in ["ACK", "NACK", "EXTEND"] {
                    let sql = format!("QUEUE {verb} jobs WITH delivery_id = '{id}'");
                    assert!(rt.execute_query(&sql).is_err());
                }
            }
            let batch =
                |s: &str| format!("QUEUE ACK jobs BATCH GROUP workers ('{}', '{s}')", live[0]);
            assert!(rt.execute_query(&batch(&stale[1])).is_err());
            for id in &live {
                did_cmd(&rt, "EXTEND", "jobs", id);
            }
            rt.exec(&batch(&live[1]));
            assert!(rt.execute_query(&batch(&live[1])).is_err());
            assert!(rg(&rt, "jobs", "workers", "c", 2).is_empty());
        }
    }

    #[test]
    fn volatile_lease_queue_writes_zero_pending_meta_and_survives_reopen() {
        let (_dir, opts, rt) = temp_db("queue_volatile_crash.rdb");
        let ddl = "CREATE QUEUE qvol LEASE_DURABILITY VOLATILE";
        create_q(&rt, ddl, "qvol", &["workers"]);
        push_seq(&rt, "qvol", "vmsg", 50);
        let r1 = rg(&rt, "qvol", "workers", "c0", 25);
        assert_eq!(r1.len(), 25);
        let ps = PrimaryQueueStore::new(rt.clone());
        chk_meta(&ps, KIND_PENDING_LC, "qvol", None, 0);
        chk_meta(&ps, KIND_ATTEMPTS_LC, "qvol", None, 0);
        ack_recs(&rt, "qvol", "workers", &r1);
        assert_eq!(rg(&rt, "qvol", "workers", "c0", 10).len(), 10);
        assert_eq!(plen(&rt, "qvol", "workers"), 10);
        rt.flush().unwrap();
        drop(ps);
        drop(rt);
        let rt2 = open_db(&opts);
        let rec = rg(&rt2, "qvol", "workers", "c1", 50);
        assert_eq!(rec.len(), 25);
        let mut got: Vec<_> = rec
            .iter()
            .filter_map(|r| rec_txt(r, "payload").map(str::to_string))
            .collect();
        got.sort();
        let exp: Vec<_> = (25..50).map(|i| format!("vmsg-{i:02}")).collect();
        assert_eq!(got, exp);
    }

    #[test]
    fn volatile_lease_extend_expiry_and_nack_to_dlq() {
        let ddl = "CREATE QUEUE qvol_dlq LEASE_DURABILITY VOLATILE MAX_ATTEMPTS 2 LOCK_DEADLINE_MS 60 WITH DLQ qvol_failed";
        let rt = mem_q(ddl, "qvol_dlq", &["workers"]);
        push(&rt, "qvol_dlq", "fragile");
        let r1 = rg(&rt, "qvol_dlq", "workers", "c0", 1);
        assert_eq!(rec_u64(&r1[0], "delivery_count"), Some(1));
        did_cmd(&rt, "EXTEND", "qvol_dlq", &rec_str(&r1[0], "delivery_id"));
        std::thread::sleep(Duration::from_millis(85));
        let r2 = rg(&rt, "qvol_dlq", "workers", "c1", 1);
        assert_eq!((r2.len(), rec_u64(&r2[0], "delivery_count")), (1, Some(2)));
        did_cmd(&rt, "NACK", "qvol_dlq", &rec_str(&r2[0], "delivery_id"));
        let dlq = rt.rows("QUEUE POP qvol_failed COUNT 5");
        assert_eq!(
            (dlq.len(), rec_txt(&dlq[0], "payload")),
            (1, Some("fragile"))
        );
    }

    #[test]
    fn volatile_lease_concurrent_striped_work_stealing_zero_loss_zero_dups() {
        let ddl = "CREATE QUEUE qvol_conc LEASE_DURABILITY VOLATILE";
        let rt = mem_q(ddl, "qvol_conc", &["workers"]);
        run_concurrent_drain(&rt, "qvol_conc", "vp", &["workers"], 4, 20, 16, 8, 5);
        let ps = PrimaryQueueStore::new(rt.clone());
        chk_meta(&ps, KIND_PENDING_LC, "qvol_conc", None, 0);
        chk_qlen(&rt, "qvol_conc", 0);
    }

    #[test]
    fn fanout_contiguous_ack_persists_single_watermark_row_not_per_message_acked() {
        let rt = mem_q(
            "CREATE QUEUE ev_o1 FANOUT",
            "ev_o1",
            &["analytics", "billing"],
        );
        push_seq(&rt, "ev_o1", "ev", 40);
        for _ in 0..2 {
            let recs = rg(&rt, "ev_o1", "analytics", "a0", 20);
            assert_eq!(recs.len(), 20);
            ack_recs(&rt, "ev_o1", "analytics", &recs);
        }
        let ps = PrimaryQueueStore::new(rt.clone());
        chk_meta(&ps, KIND_ACKED_LC, "ev_o1", Some("analytics"), 0);
        chk_meta(&ps, KIND_GROUP_OFFSET_LC, "ev_o1", Some("analytics"), 1);
        assert!(rg(&rt, "ev_o1", "analytics", "a0", 10).is_empty());
        assert_eq!(rg(&rt, "ev_o1", "billing", "b0", 50).len(), 40);
    }

    #[test]
    fn fanout_out_of_order_acks_compact_into_single_watermark_when_gap_closes() {
        let rt = mem_q("CREATE QUEUE ev_ooo FANOUT", "ev_ooo", &["g1"]);
        rt.exec("QUEUE PUSH ev_ooo BATCH ('m0', 'm1', 'm2', 'm3')");
        let recs = rg(&rt, "ev_ooo", "g1", "c0", 4);
        assert_eq!(recs.len(), 4);
        let dids = dids_of(&recs);
        did_cmd(&rt, "ACK", "ev_ooo", &dids[2]);
        did_cmd(&rt, "ACK", "ev_ooo", &dids[1]);
        let ps = PrimaryQueueStore::new(rt.clone());
        chk_meta(&ps, KIND_ACKED_LC, "ev_ooo", Some("g1"), 2);
        chk_meta(&ps, KIND_GROUP_OFFSET_LC, "ev_ooo", Some("g1"), 0);
        did_cmd(&rt, "ACK", "ev_ooo", &dids[0]);
        chk_meta(&ps, KIND_ACKED_LC, "ev_ooo", Some("g1"), 0);
        chk_meta(&ps, KIND_GROUP_OFFSET_LC, "ev_ooo", Some("g1"), 1);
        did_cmd(&rt, "ACK", "ev_ooo", &dids[3]);
        chk_meta(&ps, KIND_GROUP_OFFSET_LC, "ev_ooo", Some("g1"), 1);
        assert!(rg(&rt, "ev_ooo", "g1", "c0", 5).is_empty());
    }

    #[test]
    fn fanout_group_seek_earliest_latest_offset_position_and_cold_reopen() {
        let (_dir, opts, rt) = temp_db("fanout_seek_reopen.rdb");
        create_q(&rt, "CREATE QUEUE work_only", "work_only", &["wg"]);
        assert!(rt
            .execute_query("QUEUE GROUP SEEK work_only wg TO EARLIEST")
            .is_err());

        create_q(&rt, "CREATE QUEUE ev_seek FANOUT", "ev_seek", &["g1", "g2"]);
        push_seq(&rt, "ev_seek", "s", 20);
        ack_recs(&rt, "ev_seek", "g1", &rg(&rt, "ev_seek", "g1", "c1", 20));
        ack_recs(&rt, "ev_seek", "g2", &rg(&rt, "ev_seek", "g2", "c2", 5));

        let off = rt.rows("QUEUE GROUP SEEK ev_seek g1 TO OFFSET 10");
        assert_eq!(
            (
                rec_u64(&off[0], "committed_offset"),
                rec_u64(&off[0], "lag")
            ),
            (Some(10), Some(10))
        );
        let mid_pos = rec_u64(&off[0], "committed_position").unwrap();

        let r_mid = rg(&rt, "ev_seek", "g1", "c1", 5);
        let seq = |r: std::ops::Range<usize>| {
            r.map(|i| Value::text(format!("s-{i:02}")))
                .collect::<Vec<_>>()
        };
        assert_eq!(payloads(&r_mid), seq(10..15));
        ack_recs(&rt, "ev_seek", "g1", &r_mid);
        rt.flush().unwrap();
        drop(rt);

        let rt2 = open_db(&opts);
        assert_eq!(payloads(&rg(&rt2, "ev_seek", "g1", "c1", 10)), seq(15..20));
        let g2 = rg(&rt2, "ev_seek", "g2", "c2", 20);
        assert_eq!((g2.len(), rec_txt(&g2[0], "payload")), (15, Some("s-05")));

        let seek_pos = format!("QUEUE GROUP SEEK ev_seek g1 TO POSITION '{}'", mid_pos + 1);
        assert_eq!(rec_u64(&rt2.rows(&seek_pos)[0], "lag"), Some(10));
        assert_eq!(
            rec_txt(&rg(&rt2, "ev_seek", "g1", "c1", 1)[0], "payload"),
            Some("s-10")
        );
        assert_eq!(
            rec_u64(
                &rt2.rows("QUEUE GROUP SEEK ev_seek g1 TO EARLIEST")[0],
                "lag"
            ),
            Some(20)
        );
        assert_eq!(
            rec_txt(&rg(&rt2, "ev_seek", "g1", "c1", 2)[0], "payload"),
            Some("s-00")
        );
        assert_eq!(
            rec_u64(&rt2.rows("QUEUE GROUP SEEK ev_seek g1 TO LATEST")[0], "lag"),
            Some(0)
        );
        assert!(rg(&rt2, "ev_seek", "g1", "c1", 5).is_empty());
        push(&rt2, "ev_seek", "s-20");
        let after = rg(&rt2, "ev_seek", "g1", "c1", 5);
        assert_eq!(
            (after.len(), rec_txt(&after[0], "payload")),
            (1, Some("s-20"))
        );
    }

    #[test]
    fn failed_volatile_fanout_ack_preserves_live_handles_and_the_gap() {
        const Q: &str = "fanout_failure";
        let (_dir, opts, rt) = temp_db("fanout_failure.rdb");
        let ddl =
            "CREATE QUEUE fanout_failure FANOUT LEASE_DURABILITY VOLATILE LOCK_DEADLINE_MS 600000";
        create_q(&rt, ddl, Q, &["g1", "g2"]);
        rt.exec("QUEUE PUSH fanout_failure BATCH ('one','two','three')");
        let ps = PrimaryQueueStore::new(rt.clone());
        let vol = rt.queue_hot_index().volatile();
        let resolve = |d: &str| vol.fanout_resolve_delivery(Q, d, now_unix_ns());
        let read = |g: &str| {
            let recs = rg(&rt, Q, g, "c", 3);
            assert_eq!(recs.len(), 3);
            dids_of(&recs)
                .iter()
                .map(|d| resolve(d).unwrap())
                .collect::<Vec<_>>()
        };
        let (first, other) = (read("g1"), read("g2"));
        for h in [&first, &other] {
            ps.ack_volatile_fanout_delivery(Q, &h[0].delivery_id)
                .unwrap()
                .unwrap();
        }
        fail_next_wal(&rt);
        let err = ps
            .ack_volatile_fanout_delivery(Q, &first[1].delivery_id)
            .unwrap_err();
        assert!(err.to_string().contains("injected row publication failure"));
        for h in [&first, &other] {
            assert!(resolve(&h[0].delivery_id).is_none());
            for o in &h[1..] {
                let l = resolve(&o.delivery_id).unwrap();
                assert_eq!(
                    (&l.group, l.message_id, &l.consumer),
                    (&o.group, o.message_id, &o.consumer)
                );
                assert_eq!(
                    (l.lock_deadline_ns, l.attempts),
                    (o.lock_deadline_ns, o.attempts)
                );
            }
            assert!(bids(&rt, Q, &h[0].group, 3).is_empty());
        }
        did_cmd(&rt, "EXTEND", Q, &other[1].delivery_id);
        for l in [&other[1], &first[2]] {
            ps.ack_volatile_fanout_delivery(Q, &l.delivery_id)
                .unwrap()
                .unwrap();
        }
        drop(ps);
        rt.checkpoint().unwrap();
        drop(rt);
        let rt2 = open_db(&opts);
        assert_eq!(
            bids(&rt2, Q, "g1", 3),
            [format!("'{}'", first[1].message_id)]
        );
        assert_eq!(
            bids(&rt2, Q, "g2", 3),
            [format!("'{}'", other[2].message_id)]
        );
    }

    #[test]
    fn volatile_fanout_leases_zero_pending_meta_watermark_ack_and_reopen() {
        let (_dir, opts, rt) = temp_db("fanout_volatile_reopen.rdb");
        let ddl = "CREATE QUEUE ev_vol FANOUT LEASE_DURABILITY VOLATILE MAX_ATTEMPTS 2 WITH DLQ ev_vol_dlq";
        create_q(&rt, ddl, "ev_vol", &["g1", "g2"]);
        push_seq(&rt, "ev_vol", "vf", 25);
        let r1 = rg(&rt, "ev_vol", "g1", "c0", 15);
        assert_eq!(r1.len(), 15);
        let ps = PrimaryQueueStore::new(rt.clone());
        chk_meta(&ps, KIND_PENDING_LC, "ev_vol", None, 0);
        assert_eq!(plen(&rt, "ev_vol", "g1"), 15);
        let did0 = rec_str(&r1[0], "delivery_id");
        assert!(did0.starts_with("vf_"));
        did_cmd(&rt, "EXTEND", "ev_vol", &did0);
        ack_recs(&rt, "ev_vol", "g1", &r1[..10]);
        chk_meta(&ps, KIND_ACKED_LC, "ev_vol", Some("g1"), 0);
        chk_meta(&ps, KIND_GROUP_OFFSET_LC, "ev_vol", Some("g1"), 1);
        for _ in 0..2 {
            did_cmd(&rt, "NACK", "ev_vol", &read_did(&rt, "ev_vol", "g2", "b0"));
        }
        let dlq = rt.rows("QUEUE POP ev_vol_dlq COUNT 5");
        assert_eq!((dlq.len(), rec_txt(&dlq[0], "payload")), (1, Some("vf-00")));
        rt.flush().unwrap();
        drop(ps);
        drop(rt);
        let rt2 = open_db(&opts);
        let g1 = rg(&rt2, "ev_vol", "g1", "c1", 30);
        assert_eq!((g1.len(), rec_txt(&g1[0], "payload")), (15, Some("vf-10")));
        let g2 = rg(&rt2, "ev_vol", "g2", "b1", 30);
        assert_eq!((g2.len(), rec_txt(&g2[0], "payload")), (24, Some("vf-01")));
    }

    #[test]
    fn messages_in_progress_survive_a_change_to_volatile() {
        for kind in ["WORK", "FANOUT"] {
            let ddl = format!(
                "CREATE QUEUE switched {kind} LEASE_DURABILITY DURABLE LOCK_DEADLINE_MS 1500"
            );
            let rt = mem_q(&ddl, "switched", &["g"]);
            let read = |c: &str| {
                rg(&rt, "switched", "g", c, 10)
                    .iter()
                    .map(|r| {
                        (
                            rec_str(r, "payload"),
                            rec_str(r, "message_id"),
                            rec_str(r, "delivery_id"),
                        )
                    })
                    .collect::<Vec<_>>()
            };
            let ack = |id: &str| {
                rt.execute_query(&format!("QUEUE ACK switched BATCH GROUP g ('{id}')"))
                    .is_ok()
            };
            push_all(&rt, "switched", &["a", "b", "c", "d"]);
            let held = read("before");
            assert_eq!(held.len(), 4);
            rt.exec("ALTER QUEUE switched SET LEASE_DURABILITY VOLATILE");
            did_cmd(&rt, "ACK", "switched", &held[0].2);
            assert!(ack(&held[1].1) && !ack(&held[1].1));
            assert!(read("other").is_empty());
            push(&rt, "switched", "later");
            let later = read("other");
            assert_eq!(later.len(), 1);
            std::thread::sleep(Duration::from_millis(1100));
            did_cmd(&rt, "EXTEND", "switched", &later[0].2);
            std::thread::sleep(Duration::from_millis(500));
            let back = read("after");
            let mut ps: Vec<_> = back.iter().map(|m| m.0.as_str()).collect();
            ps.sort_unstable();
            assert_eq!(ps, ["c", "d"]);
            for m in back.iter().chain(&later) {
                assert!(ack(&m.1));
            }
        }
    }

    #[test]
    fn first_read_of_a_queue_waits_for_writes_in_progress() {
        for kind in ["FANOUT", "WORK"] {
            for dur in ["VOLATILE", "DURABLE"] {
                let ddl = format!("CREATE QUEUE first_read {kind} LEASE_DURABILITY {dur}");
                let rt = mem_q(&ddl, "first_read", &["g"]);
                for i in 0..20 {
                    push(&rt, "first_read", &format!("before-{i}"));
                }
                let (hot, store) = (rt.queue_hot_index(), rt.db().store());
                hot.invalidate_queue("first_read");
                let pub_lock = store.vault_publication_lock.lock();
                let rt_bg = rt.clone();
                let reader =
                    std::thread::spawn(move || rg(&rt_bg, "first_read", "g", "c", 50).len());
                std::thread::sleep(Duration::from_millis(200));
                assert!(
                    !hot.is_pending_seeded("first_read")
                        && !hot.is_ready_seeded(store.as_ref(), "first_read")
                        && !hot.volatile().is_seeded(store.as_ref(), "first_read")
                );
                push(&rt, "first_read", "during");
                drop(pub_lock);
                assert_eq!(
                    reader.join().unwrap() + rg(&rt, "first_read", "g", "c", 50).len(),
                    21
                );
            }
        }
    }

    #[test]
    fn a_list_loaded_by_an_older_statement_has_the_committed_messages() {
        use crate::runtime::impl_core::{CurrentSnapshotGuard, SnapshotContext};
        use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
        let mut wrong = Vec::new();
        for kind in ["WORK", "FANOUT"] {
            for dur in ["DURABLE", "VOLATILE"] {
                let rt = boot();
                let run = |conn: u64, sql: &str| {
                    set_current_connection_id(conn);
                    let res = rt.execute_query(sql);
                    clear_current_connection_id();
                    res.unwrap_or_else(|e| panic!("{sql}: {e}"))
                };
                run(2, &format!("CREATE QUEUE q {kind} LEASE_DURABILITY {dur}"));
                run(2, "QUEUE GROUP CREATE q g");
                run(2, "QUEUE PUSH q 'one'");
                run(1, "BEGIN");
                run(1, "QUEUE PUSH q 'two'");
                let mgr = rt.snapshot_manager();
                let (snapshot, _ret) = mgr.fresh_retained_snapshot();
                run(1, "COMMIT");
                {
                    let _older = CurrentSnapshotGuard::install(SnapshotContext {
                        branch: None,
                        snapshot,
                        manager: mgr,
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
                    wrong.push(format!("{kind} {dur}: {:?}", read.result.records));
                }
            }
        }
        assert!(wrong.is_empty());
    }

    #[test]
    fn fanout_volatile_multi_group_concurrent_drain_zero_loss_zero_dups() {
        let ddl = "CREATE QUEUE ev_conc FANOUT LEASE_DURABILITY VOLATILE";
        let rt = mem_q(ddl, "ev_conc", &["g_fast", "g_audit"]);
        let total = run_concurrent_drain(
            &rt,
            "ev_conc",
            "fp",
            &["g_fast", "g_audit"],
            2,
            20,
            16,
            4,
            8,
        );
        let ps = PrimaryQueueStore::new(rt.clone());
        chk_meta(&ps, KIND_PENDING_LC, "ev_conc", None, 0);
        let pos: HashMap<_, _> = ps
            .list_queue_messages("ev_conc")
            .iter()
            .map(|m| (m.id.raw(), m.position))
            .collect();
        for (_, r) in ps.subject_rows(KIND_ACKED_LC, "ev_conc", None, None) {
            let (g, m) = (
                row_text(&r, "group").unwrap(),
                row_u64(&r, "message_id").unwrap(),
            );
            assert!(Some((pos[&m], m)) <= ps.group_offset_watermark("ev_conc", &g));
        }
        chk_qlen(&rt, "ev_conc", total as u64);
    }

    fn take_one(rt: &RedDBRuntime, q: &str, g: &str) {
        let recs = rt.rows(&format!("QUEUE READ {q} GROUP {g} CONSUMER c"));
        assert_eq!(recs.len(), 1);
        ack_recs(rt, q, g, &recs);
    }

    #[test]
    fn single_acks_behind_the_progress_are_deleted_after_a_reload() {
        for lease in ["DURABLE", "VOLATILE"] {
            let ddl = format!("CREATE QUEUE q FANOUT LEASE_DURABILITY {lease}");
            let rt = mem_q(&ddl, "q", &["g", "other"]);
            for text in ["1", "2", "3"] {
                push(&rt, "q", text);
                take_one(&rt, "q", "g");
            }
            let ps = PrimaryQueueStore::new(rt.clone());
            let ids: Vec<_> = ps
                .committed_messages("q")
                .0
                .iter()
                .map(|m| m.id.raw())
                .collect();
            assert_eq!(ids.len(), 3);
            for (g, mid) in [("g", ids[0]), ("g", ids[2]), ("other", ids[1])] {
                ps.insert_meta_row(acked_fields("q", g, mid)).unwrap();
            }
            rt.queue_hot_index().invalidate_queue("q");
            push(&rt, "q", "4");
            take_one(&rt, "q", "g");
            chk_meta(&ps, KIND_ACKED_LC, "q", Some("g"), 0);
            chk_meta(&ps, KIND_ACKED_LC, "q", Some("other"), 1);
            assert_eq!(rg(&rt, "q", "other", "c", 10).len(), 3);
        }
    }
}
