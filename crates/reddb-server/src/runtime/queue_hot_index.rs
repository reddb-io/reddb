use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::Bound;
#[cfg(test)]
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use parking_lot::{Mutex, RwLock};

use crate::storage::profile::DeployProfile;
use crate::storage::queue::lifecycle::{DeliveryId, MessageId, QueueSide};
use crate::storage::{EntityId, UnifiedStore};

use super::impl_queue::{QueueRuntimeConfig, QUEUE_POSITION_CENTER};

const GIB: u64 = 1 << 30;

const ABSORBED_PER_ACK: usize = 4_096;

#[derive(Debug, Clone)]
pub(crate) struct HotPendingEntry {
    pub entity_id: EntityId,
    pub queue: String,
    pub group: String,
    pub message_id: MessageId,
    pub delivery_id: DeliveryId,
    pub consumer: String,
    pub lock_deadline_ns: u64,
    pub attempts: Option<u32>,
}

#[derive(Debug, Clone, Copy)]
struct PositionBounds {
    min_pos: u64,
    max_pos: u64,
    has_any: bool,
    observed_count: usize,
    stale: bool,
}

impl PositionBounds {
    fn with_stored(self, stored: Self) -> Self {
        if !self.has_any {
            return stored;
        }
        let (min_pos, max_pos) = if stored.has_any {
            (
                self.min_pos.min(stored.min_pos),
                self.max_pos.max(stored.max_pos),
            )
        } else {
            (self.min_pos, self.max_pos)
        };
        Self {
            min_pos,
            max_pos,
            has_any: true,
            observed_count: if self.stale {
                stored.observed_count
            } else {
                self.observed_count.max(stored.observed_count)
            },
            stale: false,
        }
    }

    fn after_progress(mut self, finished: u64) -> Self {
        if self.has_any {
            self.max_pos = self.max_pos.max(finished);
        } else {
            self.max_pos = self.max_pos.max(finished.saturating_add(1));
            self.min_pos = self.max_pos;
        }
        self
    }
}

pub(crate) struct StoredPositions {
    pub messages: Option<(u64, u64)>,
    pub finished: Option<u64>,
}

#[derive(Debug)]
struct ReadyOrderCache {
    entries: BTreeMap<(u64, MessageId), ()>,
    id_to_pos: HashMap<MessageId, u64>,
    complete: bool,
    has_delayed: bool,
    has_ordering_keys: bool,
    leaving_from: Option<u64>,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct HotGroupOffset {
    pub watermark: Option<(u64, MessageId)>,
    pub entity_ids: Vec<EntityId>,
}

#[derive(Debug, Clone)]
pub(crate) struct FanoutAckWatermarkPlan {
    pub new_watermark: Option<(u64, MessageId)>,
    pub delete_meta_eids: Vec<EntityId>,
    pub deferred_delete_eids: Vec<EntityId>,
    pub residual_acked_ids: Vec<MessageId>,
    pub absorbed_acked_ids: Vec<MessageId>,
}

#[derive(Debug, Default)]
struct PendingMetaCache {
    by_delivery: HashMap<DeliveryId, HotPendingEntry>,
    by_key: HashMap<(String, MessageId), DeliveryId>,
    pending_msg_ids: HashSet<MessageId>,
    pending_by_group: HashMap<String, HashSet<MessageId>>,
    acked_by_group: HashMap<String, HashMap<MessageId, Vec<EntityId>>>,
    group_offsets: HashMap<String, HotGroupOffset>,
    attempts_by_key: HashMap<(String, MessageId), (u32, Vec<EntityId>)>,
    extra_meta_by_msg: HashMap<MessageId, Vec<EntityId>>,
    deadlines: BTreeMap<(u64, u64), ()>,
    has_legacy_pending: bool,
}

impl PendingMetaCache {
    fn insert_pending(&mut self, entry: HotPendingEntry) {
        let key = (entry.group.clone(), entry.message_id);
        if let Some(old_delivery) = self.by_key.insert(key, entry.delivery_id.clone()) {
            if let Some(old) = self.by_delivery.remove(&old_delivery) {
                self.deadlines
                    .remove(&(old.lock_deadline_ns, old.entity_id.raw()));
            }
        }
        self.pending_msg_ids.insert(entry.message_id);
        self.pending_by_group
            .entry(entry.group.clone())
            .or_default()
            .insert(entry.message_id);
        self.deadlines
            .insert((entry.lock_deadline_ns, entry.entity_id.raw()), ());
        self.by_delivery.insert(entry.delivery_id.clone(), entry);
    }

    fn remove_by_delivery(&mut self, delivery_id: &str) -> Option<HotPendingEntry> {
        let removed = self.by_delivery.remove(delivery_id)?;
        self.deadlines
            .remove(&(removed.lock_deadline_ns, removed.entity_id.raw()));
        self.by_key
            .remove(&(removed.group.clone(), removed.message_id));
        if let Some(group_set) = self.pending_by_group.get_mut(&removed.group) {
            group_set.remove(&removed.message_id);
            if group_set.is_empty() {
                self.pending_by_group.remove(&removed.group);
            }
        }
        let still_pending_elsewhere = self
            .pending_by_group
            .values()
            .any(|set| set.contains(&removed.message_id));
        if !still_pending_elsewhere {
            self.pending_msg_ids.remove(&removed.message_id);
        }
        Some(removed)
    }

    fn has_expired(&self, now_ns: u64) -> bool {
        self.deadlines
            .first_key_value()
            .is_some_and(|((deadline, _), _)| *deadline <= now_ns)
    }

    fn attempts_for(&self, group: &str, message_id: MessageId) -> u32 {
        let row_attempts = self
            .attempts_by_key
            .get(&(group.to_string(), message_id))
            .map(|(attempts, _)| *attempts)
            .unwrap_or(0);
        let pending_attempts = self
            .by_key
            .get(&(group.to_string(), message_id))
            .and_then(|did| self.by_delivery.get(did))
            .and_then(|entry| entry.attempts)
            .unwrap_or(0);
        row_attempts.max(pending_attempts)
    }

    fn collect_work_ack_meta_deletes(&self, message_id: MessageId) -> Vec<EntityId> {
        let mut out: Vec<EntityId> = self
            .deliveries_of(message_id)
            .iter()
            .filter_map(|delivery| self.by_delivery.get(delivery))
            .map(|entry| entry.entity_id)
            .collect();
        for ((_, mid), (_, ids)) in &self.attempts_by_key {
            if *mid == message_id {
                out.extend_from_slice(ids);
            }
        }
        if let Some(extra) = self.extra_meta_by_msg.get(&message_id) {
            out.extend_from_slice(extra);
        }
        out.sort_unstable_by_key(|id| id.raw());
        out.dedup();
        out
    }

    fn deliveries_of(&self, message_id: MessageId) -> Vec<DeliveryId> {
        if !self.pending_msg_ids.contains(&message_id) {
            return Vec::new();
        }
        self.pending_by_group
            .iter()
            .filter(|(_, messages)| messages.contains(&message_id))
            .filter_map(|(group, _)| self.by_key.get(&(group.clone(), message_id)))
            .cloned()
            .collect()
    }

    fn remove_all_for_message(&mut self, message_id: MessageId) {
        for delivery in self.deliveries_of(message_id) {
            let _ = self.remove_by_delivery(&delivery);
        }
        self.attempts_by_key
            .retain(|(_, mid), _| *mid != message_id);
        self.extra_meta_by_msg.remove(&message_id);
        for map in self.acked_by_group.values_mut() {
            map.remove(&message_id);
        }
    }
}

#[derive(Debug, Default)]
pub(crate) struct PendingSeed {
    pub pending: Vec<HotPendingEntry>,
    pub acked_by_group: Vec<(String, MessageId, EntityId)>,
    pub group_offsets: Vec<(String, u64, MessageId, EntityId)>,
    pub attempts: Vec<(String, MessageId, u32, EntityId)>,
    pub extra_meta: Vec<(MessageId, EntityId)>,
    pub has_legacy_pending: bool,
}

#[derive(Debug)]
pub(crate) struct ReadySelection {
    pub entries: Vec<(u64, MessageId)>,
    pub has_delayed: bool,
    pub has_ordering_keys: bool,
    pub needs_refill: bool,
    pub complete: bool,
}

#[derive(Debug, Clone)]
pub(crate) struct HotAckTarget {
    pub entry: HotPendingEntry,
    pub work_meta_deletes: Vec<EntityId>,
    pub fanout_attempts_deletes: Vec<EntityId>,
}

#[derive(Debug, Default)]
struct QueueHotState {
    config: Option<QueueRuntimeConfig>,
    known_groups: HashSet<String>,
    positions: Option<PositionBounds>,
    ready: Option<ReadyOrderCache>,
    pending: Option<PendingMetaCache>,
    pending_pushes: BTreeMap<u64, u32>,
    open_pushes: HashMap<u64, u64>,
    progress_known: bool,
}

impl QueueHotState {
    fn clear(&mut self) {
        self.forget_positions();
        *self = Self {
            positions: self.positions,
            pending_pushes: std::mem::take(&mut self.pending_pushes),
            open_pushes: std::mem::take(&mut self.open_pushes),
            progress_known: self.progress_known,
            ..Self::default()
        };
    }

    fn progress_limit(&self) -> Option<u64> {
        let running = self.pending_pushes.first_key_value().map(|(&pos, _)| pos);
        let open = self.open_pushes.values().copied().min();
        let leaving = self.ready.as_ref().and_then(|ready| ready.leaving_from);
        running.into_iter().chain(open).chain(leaving).min()
    }

    fn forget_positions(&mut self) {
        if let Some(bounds) = &mut self.positions {
            bounds.stale = true;
        }
    }
}

pub(crate) struct PushPositionGuard {
    slot: Arc<Mutex<QueueHotState>>,
    min_pos: u64,
}

impl Drop for PushPositionGuard {
    fn drop(&mut self) {
        let mut state = self.slot.lock();
        if let Some(count) = state.pending_pushes.get_mut(&self.min_pos) {
            if *count <= 1 {
                state.pending_pushes.remove(&self.min_pos);
            } else {
                *count -= 1;
            }
        }
    }
}

pub(crate) struct QueueHotIndex {
    queues: RwLock<HashMap<String, Arc<Mutex<QueueHotState>>>>,
    txn_dirty_queues: RwLock<HashMap<u64, HashSet<String>>>,
    max_ready_entries_per_queue: usize,
    volatile: super::queue_striped_volatile::QueueVolatileRegistry,
    #[cfg(test)]
    pub(super) test_ready_entries_max: AtomicUsize,
}

impl QueueHotIndex {
    pub(crate) fn new(
        memory_budget_bytes: u64,
        effective_vcpus: f64,
        profile: DeployProfile,
    ) -> Self {
        let max_ready_entries_per_queue = if matches!(profile, DeployProfile::Serverless) {
            4_096
        } else if memory_budget_bytes <= 2 * GIB {
            65_536
        } else {
            262_144
        };
        Self {
            queues: RwLock::new(HashMap::new()),
            txn_dirty_queues: RwLock::new(HashMap::new()),
            max_ready_entries_per_queue,
            volatile: super::queue_striped_volatile::QueueVolatileRegistry::new(
                memory_budget_bytes,
                effective_vcpus,
                profile,
            ),
            #[cfg(test)]
            test_ready_entries_max: AtomicUsize::new(0),
        }
    }

    pub(crate) fn volatile(&self) -> &super::queue_striped_volatile::QueueVolatileRegistry {
        &self.volatile
    }

    pub(crate) fn max_ready_entries_per_queue(&self) -> usize {
        self.max_ready_entries_per_queue
    }

    fn ready_entries_max(&self) -> usize {
        #[cfg(test)]
        if let max @ 1.. = self.test_ready_entries_max.load(Ordering::Relaxed) {
            return max;
        }
        self.max_ready_entries_per_queue
    }

    fn slot(&self, queue: &str) -> Arc<Mutex<QueueHotState>> {
        if let Some(existing) = self.queues.read().get(queue) {
            return Arc::clone(existing);
        }
        let mut map = self.queues.write();
        Arc::clone(
            map.entry(queue.to_string())
                .or_insert_with(|| Arc::new(Mutex::new(QueueHotState::default()))),
        )
    }

    pub(crate) fn invalidate_queue(&self, queue: &str) {
        self.volatile.invalidate_queue(queue);
        if let Some(slot) = self.queues.read().get(queue).cloned() {
            slot.lock().clear();
        }
    }

    pub(crate) fn invalidate_pending(&self, queue: &str) {
        self.volatile.invalidate_queue(queue);
        if let Some(slot) = self.queues.read().get(queue).cloned() {
            let mut state = slot.lock();
            state.pending = None;
            state.progress_known = false;
            state.forget_positions();
        }
    }

    pub(crate) fn reload_pending(&self, queue: &str) {
        if let Some(slot) = self.queues.read().get(queue).cloned() {
            slot.lock().pending = None;
        }
    }

    pub(crate) fn invalidate_messages(&self, queue: &str) {
        self.volatile.invalidate_queue(queue);
        if let Some(slot) = self.queues.read().get(queue).cloned() {
            let mut state = slot.lock();
            state.ready = None;
            state.forget_positions();
        }
    }

    pub(crate) fn reload_ready(&self, queue: &str) {
        self.volatile.invalidate_queue(queue);
        if let Some(slot) = self.queues.read().get(queue).cloned() {
            slot.lock().ready = None;
        }
    }

    pub(crate) fn invalidate_all(&self) {
        self.volatile.invalidate_all();
        let slots: Vec<_> = self.queues.read().values().cloned().collect();
        for slot in slots {
            let mut state = slot.lock();
            state.clear();
            state.progress_known = false;
        }
    }

    pub(crate) fn mark_txn_dirty(&self, conn_id: u64, queue: &str) {
        self.txn_dirty_queues
            .write()
            .entry(conn_id)
            .or_default()
            .insert(queue.to_string());
    }

    pub(crate) fn invalidate_txn_dirty(&self, conn_id: u64) {
        let queues = self.txn_dirty_queues.read().get(&conn_id).cloned();
        for queue in queues.into_iter().flatten() {
            self.invalidate_queue(&queue);
        }
    }

    pub(crate) fn flush_txn_dirty(&self, conn_id: u64) {
        if !self.txn_dirty_queues.read().contains_key(&conn_id) {
            return;
        }
        let Some(queues) = self.txn_dirty_queues.write().remove(&conn_id) else {
            return;
        };
        for queue in queues {
            self.volatile.invalidate_queue(&queue);
            if let Some(slot) = self.queues.read().get(&queue).cloned() {
                let mut state = slot.lock();
                state.clear();
                state.open_pushes.remove(&conn_id);
            }
        }
    }

    pub(super) fn get_or_load_config(
        &self,
        queue: &str,
        loader: impl FnOnce() -> QueueRuntimeConfig,
    ) -> QueueRuntimeConfig {
        let slot = self.slot(queue);
        {
            let state = slot.lock();
            if let Some(cfg) = &state.config {
                return cfg.clone();
            }
        }
        let loaded = loader();
        let mut state = slot.lock();
        state.config = Some(loaded.clone());
        loaded
    }

    pub(super) fn set_config(&self, queue: &str, config: QueueRuntimeConfig) {
        let slot = self.slot(queue);
        slot.lock().config = Some(config);
    }

    pub(crate) fn has_known_group(&self, queue: &str, group: &str) -> bool {
        self.queues
            .read()
            .get(queue)
            .is_some_and(|slot| slot.lock().known_groups.contains(group))
    }

    pub(crate) fn record_known_group(&self, queue: &str, group: &str) {
        let slot = self.slot(queue);
        slot.lock().known_groups.insert(group.to_string());
    }

    pub(crate) fn reserve_positions(
        &self,
        store: &UnifiedStore,
        queue: &str,
        side: QueueSide,
        count: usize,
        transaction: Option<u64>,
        seed_bounds: impl FnOnce(bool) -> Result<StoredPositions, crate::RedDBError>,
    ) -> Result<(Vec<u64>, Option<PushPositionGuard>), crate::RedDBError> {
        if count == 0 {
            return Ok((Vec::new(), None));
        }
        if let Some(connection) = transaction {
            self.mark_txn_dirty(connection, queue);
        }
        let current_resident = store.get_collection(queue).map_or(0, |m| m.count());
        let slot = self.slot(queue);
        let mut state = slot.lock();
        let known = state
            .positions
            .filter(|bounds| !bounds.stale && current_resident <= bounds.observed_count);
        let known = match known {
            Some(bounds) => bounds,
            None => {
                let read_progress = !state.progress_known;
                drop(state);
                let StoredPositions { messages, finished } = seed_bounds(read_progress)?;
                state = slot.lock();
                state.progress_known |= read_progress;
                let (min_pos, max_pos) =
                    messages.unwrap_or((QUEUE_POSITION_CENTER, QUEUE_POSITION_CENTER));
                let stored = PositionBounds {
                    min_pos,
                    max_pos,
                    has_any: messages.is_some(),
                    observed_count: current_resident,
                    stale: false,
                };
                let known = match state.positions {
                    Some(reserved) => reserved.with_stored(stored),
                    None => stored,
                };
                match finished {
                    Some(finished) => known.after_progress(finished),
                    None => known,
                }
            }
        };
        let bounds = state.positions.insert(known);
        let mut out = Vec::with_capacity(count);
        for _ in 0..count {
            let pos = if !bounds.has_any {
                bounds.has_any = true;
                bounds.max_pos
            } else {
                match side {
                    QueueSide::Right => {
                        bounds.max_pos = bounds.max_pos.saturating_add(1);
                        bounds.max_pos
                    }
                    QueueSide::Left => {
                        bounds.min_pos = bounds.min_pos.saturating_sub(1);
                        bounds.min_pos
                    }
                }
            };
            out.push(pos);
        }
        bounds.observed_count = bounds
            .observed_count
            .max(current_resident)
            .saturating_add(count);
        let min_pos = out.iter().copied().min().expect("count > 0");
        *state.pending_pushes.entry(min_pos).or_insert(0) += 1;
        if let Some(connection) = transaction {
            let lowest = state.open_pushes.entry(connection).or_insert(min_pos);
            *lowest = min_pos.min(*lowest);
        }
        drop(state);
        Ok((out, Some(PushPositionGuard { slot, min_pos })))
    }

    pub(crate) fn record_pushed(
        &self,
        queue: &str,
        items: &[(u64, MessageId)],
        has_delayed: bool,
        has_ordering_key: bool,
    ) {
        if items.is_empty() {
            return;
        }
        self.volatile
            .record_pushed(queue, items, has_delayed, has_ordering_key);
        let Some(slot) = self.queues.read().get(queue).cloned() else {
            return;
        };
        let mut state = slot.lock();
        if let Some(ready) = state.ready.as_mut() {
            if has_delayed {
                ready.has_delayed = true;
            }
            if has_ordering_key {
                ready.has_ordering_keys = true;
            }
            for &(pos, id) in items {
                let last = ready.entries.last_key_value().map(|(&last, _)| last);
                let at_the_end = last.is_none_or(|last| last < (pos, id));
                let full = ready.entries.len() >= self.ready_entries_max();
                if at_the_end && (full || !ready.complete) {
                    ready.complete = false;
                    continue;
                }
                if let Some(last) = last.filter(|_| full) {
                    ready.entries.remove(&last);
                    ready.id_to_pos.remove(&last.1);
                    ready.complete = false;
                }
                if let Some(old_pos) = ready.id_to_pos.insert(id, pos) {
                    ready.entries.remove(&(old_pos, id));
                }
                ready.entries.insert((pos, id), ());
            }
        }
    }

    pub(crate) fn is_ready_seeded(&self, store: &UnifiedStore, queue: &str) -> bool {
        let Some(slot) = self.queues.read().get(queue).cloned() else {
            return false;
        };
        let state = slot.lock();
        let Some(ready) = state.ready.as_ref() else {
            return false;
        };
        if ready.entries.is_empty() {
            let resident = store.get_collection(queue).map_or(0, |m| m.count());
            if resident > 0 {
                return false;
            }
        }
        true
    }

    pub(crate) fn seed_ready(
        &self,
        queue: &str,
        ordered: Vec<(MessageId, u64)>,
        complete: bool,
        has_delayed: bool,
        has_ordering_keys: bool,
        leaving_from: Option<u64>,
    ) {
        let slot = self.slot(queue);
        let mut entries = BTreeMap::new();
        let mut id_to_pos = HashMap::with_capacity(ordered.len().min(self.ready_entries_max()));
        let mut is_complete = complete;
        for (id, pos) in ordered {
            if entries.len() >= self.ready_entries_max() {
                is_complete = false;
                break;
            }
            entries.insert((pos, id), ());
            id_to_pos.insert(id, pos);
        }
        slot.lock().ready = Some(ReadyOrderCache {
            entries,
            id_to_pos,
            complete: is_complete,
            has_delayed,
            has_ordering_keys,
            leaving_from,
        });
    }

    pub(crate) fn remove_ready_id(&self, queue: &str, message_id: MessageId) {
        if let Some(slot) = self.queues.read().get(queue).cloned() {
            let mut state = slot.lock();
            if let Some(ready) = state.ready.as_mut() {
                if let Some(pos) = ready.id_to_pos.remove(&message_id) {
                    ready.entries.remove(&(pos, message_id));
                }
            }
        }
    }

    pub(crate) fn is_pending_seeded(&self, queue: &str) -> bool {
        self.queues
            .read()
            .get(queue)
            .is_some_and(|slot| slot.lock().pending.is_some())
    }

    pub(crate) fn seed_pending(&self, queue: &str, seed: PendingSeed) {
        let slot = self.slot(queue);
        let mut cache = PendingMetaCache::default();
        for entry in seed.pending {
            cache.insert_pending(entry);
        }
        for (group, msg_id, eid) in seed.acked_by_group {
            cache
                .acked_by_group
                .entry(group)
                .or_default()
                .entry(msg_id)
                .or_default()
                .push(eid);
            cache.extra_meta_by_msg.entry(msg_id).or_default().push(eid);
        }
        for (group, pos, msg_id, eid) in seed.group_offsets {
            let entry = cache.group_offsets.entry(group).or_default();
            entry.watermark = Some(match entry.watermark {
                Some(prev) => prev.max((pos, msg_id)),
                None => (pos, msg_id),
            });
            entry.entity_ids.push(eid);
        }
        for (group, msg_id, attempts, eid) in seed.attempts {
            let entry = cache
                .attempts_by_key
                .entry((group, msg_id))
                .or_insert_with(|| (0, Vec::new()));
            entry.0 = entry.0.max(attempts);
            entry.1.push(eid);
        }
        for (msg_id, eid) in seed.extra_meta {
            cache.extra_meta_by_msg.entry(msg_id).or_default().push(eid);
        }
        cache.has_legacy_pending = seed.has_legacy_pending;
        slot.lock().pending = Some(cache);
    }

    pub(crate) fn has_legacy_pending(&self, queue: &str) -> bool {
        self.queues.read().get(queue).is_some_and(|slot| {
            slot.lock()
                .pending
                .as_ref()
                .is_some_and(|p| p.has_legacy_pending)
        })
    }

    pub(crate) fn has_expired_deadline(&self, queue: &str, now_ns: u64) -> Option<bool> {
        let slot = self.queues.read().get(queue).cloned()?;
        let state = slot.lock();
        state.pending.as_ref().map(|p| p.has_expired(now_ns))
    }

    pub(crate) fn select_available_candidates(
        &self,
        queue: &str,
        side: QueueSide,
        fanout_group: Option<&str>,
        reserved: &HashSet<MessageId>,
        after: Option<(u64, MessageId)>,
        limit: usize,
    ) -> Option<ReadySelection> {
        let slot = self.queues.read().get(queue).cloned()?;
        let state = slot.lock();
        let ready = state.ready.as_ref()?;
        let pending = state.pending.as_ref()?;

        let mut entries = Vec::with_capacity(limit);
        let is_excluded = |id: MessageId| -> bool {
            if reserved.contains(&id) {
                return true;
            }
            match fanout_group {
                None => pending.pending_msg_ids.contains(&id),
                Some(group) => {
                    pending
                        .pending_by_group
                        .get(group)
                        .is_some_and(|set| set.contains(&id))
                        || pending
                            .acked_by_group
                            .get(group)
                            .is_some_and(|map| map.contains_key(&id))
                }
            }
        };

        let watermark = fanout_group.and_then(|g| {
            pending
                .group_offsets
                .get(g)
                .and_then(|offset| offset.watermark)
        });
        let excluded = |entry: Option<(u64, MessageId)>| match entry {
            Some(entry) => Bound::Excluded(entry),
            None => Bound::Unbounded,
        };
        let fanout_frontier = if fanout_group.is_some() {
            state.pending_pushes.first_key_value().map(|(&pos, _)| pos)
        } else {
            None
        };

        match side {
            QueueSide::Left => {
                for &(pos, id) in ready
                    .entries
                    .range((excluded(watermark.max(after)), Bound::Unbounded))
                    .map(|(k, _)| k)
                {
                    if fanout_frontier.is_some_and(|f| pos >= f) {
                        break;
                    }
                    if !is_excluded(id) {
                        entries.push((pos, id));
                        if entries.len() >= limit {
                            break;
                        }
                    }
                }
            }
            QueueSide::Right => {
                for &(pos, id) in ready
                    .entries
                    .range((excluded(watermark), excluded(after)))
                    .rev()
                    .map(|(k, _)| k)
                {
                    if fanout_frontier.is_some_and(|f| pos >= f) {
                        continue;
                    }
                    if !is_excluded(id) {
                        entries.push((pos, id));
                        if entries.len() >= limit {
                            break;
                        }
                    }
                }
            }
        }

        let needs_refill = entries.len() < limit && !ready.complete;
        Some(ReadySelection {
            entries,
            has_delayed: ready.has_delayed,
            has_ordering_keys: ready.has_ordering_keys,
            needs_refill,
            complete: ready.complete,
        })
    }

    pub(crate) fn rows_of_free_message(
        &self,
        queue: &str,
        message_id: MessageId,
    ) -> Option<Vec<EntityId>> {
        let slot = self.queues.read().get(queue).cloned()?;
        let state = slot.lock();
        let pending = state.pending.as_ref()?;
        (!pending.pending_msg_ids.contains(&message_id))
            .then(|| pending.collect_work_ack_meta_deletes(message_id))
    }

    pub(crate) fn record_popped(&self, queue: &str, message_ids: &[MessageId]) {
        let Some(slot) = self.queues.read().get(queue).cloned() else {
            return;
        };
        let mut state = slot.lock();
        let state = &mut *state;
        for &message_id in message_ids {
            if let Some(pending) = state.pending.as_mut() {
                pending.remove_all_for_message(message_id);
            }
            if let Some(ready) = state.ready.as_mut() {
                if let Some(pos) = ready.id_to_pos.remove(&message_id) {
                    ready.entries.remove(&(pos, message_id));
                }
            }
        }
    }

    pub(crate) fn attempts_info(
        &self,
        queue: &str,
        group: &str,
        message_id: MessageId,
    ) -> Option<(u32, Vec<EntityId>)> {
        let slot = self.queues.read().get(queue).cloned()?;
        let state = slot.lock();
        let pending = state.pending.as_ref()?;
        let attempts = pending.attempts_for(group, message_id);
        let row_ids = pending
            .attempts_by_key
            .get(&(group.to_string(), message_id))
            .map(|(_, ids)| ids.clone())
            .unwrap_or_default();
        Some((attempts, row_ids))
    }

    pub(crate) fn record_pending_deliveries(
        &self,
        queue: &str,
        entries: &[HotPendingEntry],
        updated_attempts: &[(String, MessageId, u32, EntityId)],
    ) {
        let Some(slot) = self.queues.read().get(queue).cloned() else {
            return;
        };
        let mut state = slot.lock();
        let Some(pending) = state.pending.as_mut() else {
            return;
        };
        for entry in entries {
            pending.insert_pending(entry.clone());
        }
        for (group, msg_id, attempts, eid) in updated_attempts {
            pending
                .attempts_by_key
                .insert((group.clone(), *msg_id), (*attempts, vec![*eid]));
        }
    }

    pub(crate) fn resolve_ack_by_key(
        &self,
        store: &UnifiedStore,
        queue: &str,
        group: &str,
        message_id: MessageId,
    ) -> Option<Option<HotAckTarget>> {
        let slot = self.queues.read().get(queue).cloned()?;
        let state = slot.lock();
        let pending = state.pending.as_ref()?;
        let Some(delivery_id) = pending.by_key.get(&(group.to_string(), message_id)) else {
            return Some(None);
        };
        let Some(entry) = pending.by_delivery.get(delivery_id) else {
            return Some(None);
        };
        store.get(super::queue_storage_index::META_COLLECTION, entry.entity_id)?;
        let work_meta_deletes = pending.collect_work_ack_meta_deletes(message_id);
        let fanout_attempts_deletes = pending
            .attempts_by_key
            .get(&(group.to_string(), message_id))
            .map(|(_, ids)| ids.clone())
            .unwrap_or_default();
        Some(Some(HotAckTarget {
            entry: entry.clone(),
            work_meta_deletes,
            fanout_attempts_deletes,
        }))
    }

    pub(crate) fn resolve_ack_by_delivery(
        &self,
        store: &UnifiedStore,
        delivery_id: &str,
    ) -> Option<HotAckTarget> {
        let slots: Vec<Arc<Mutex<QueueHotState>>> = self.queues.read().values().cloned().collect();
        for slot in slots {
            let state = slot.lock();
            let Some(pending) = state.pending.as_ref() else {
                continue;
            };
            let Some(entry) = pending.by_delivery.get(delivery_id) else {
                continue;
            };
            store.get(super::queue_storage_index::META_COLLECTION, entry.entity_id)?;
            let work_meta_deletes = pending.collect_work_ack_meta_deletes(entry.message_id);
            let fanout_attempts_deletes = pending
                .attempts_by_key
                .get(&(entry.group.clone(), entry.message_id))
                .map(|(_, ids)| ids.clone())
                .unwrap_or_default();
            return Some(HotAckTarget {
                entry: entry.clone(),
                work_meta_deletes,
                fanout_attempts_deletes,
            });
        }
        None
    }

    pub(crate) fn select_fanout_candidates_with_positions(
        &self,
        queue: &str,
        group: &str,
        reserved: &HashSet<MessageId>,
        limit: usize,
    ) -> Option<(Vec<(MessageId, u64)>, bool, bool, bool)> {
        let slot = self.queues.read().get(queue).cloned()?;
        let state = slot.lock();
        let ready = state.ready.as_ref()?;
        let pending = state.pending.as_ref()?;

        let start_bound = match pending.group_offsets.get(group).and_then(|o| o.watermark) {
            Some(wm) => Bound::Excluded(wm),
            None => Bound::Unbounded,
        };
        let push_frontier = state.pending_pushes.first_key_value().map(|(&pos, _)| pos);
        let mut out = Vec::with_capacity(limit);
        for &(pos, id) in ready
            .entries
            .range((start_bound, Bound::Unbounded))
            .map(|(k, _)| k)
        {
            if push_frontier.is_some_and(|f| pos >= f) {
                break;
            }
            if reserved.contains(&id)
                || pending
                    .pending_by_group
                    .get(group)
                    .is_some_and(|set| set.contains(&id))
                || pending
                    .acked_by_group
                    .get(group)
                    .is_some_and(|map| map.contains_key(&id))
            {
                continue;
            }
            out.push((id, pos));
            if out.len() >= limit {
                break;
            }
        }
        let needs_refill = out.len() < limit && !ready.complete;
        Some((
            out,
            ready.has_delayed,
            ready.has_ordering_keys,
            needs_refill,
        ))
    }

    pub(crate) fn plan_fanout_ack_watermark(
        &self,
        queue: &str,
        group: &str,
        acked_msg_ids: &[MessageId],
        previous_inserted_eids: &HashSet<EntityId>,
        previous_deleted_eids: &HashSet<EntityId>,
    ) -> Option<FanoutAckWatermarkPlan> {
        let slot = self.queues.read().get(queue).cloned()?;
        let state = slot.lock();
        let ready = state.ready.as_ref()?;
        let pending = state.pending.as_ref()?;

        if !acked_msg_ids
            .iter()
            .all(|id| ready.id_to_pos.contains_key(id))
        {
            return None;
        }

        let cur_offset = pending.group_offsets.get(group);
        let cur_wm = cur_offset.and_then(|o| o.watermark);
        let cur_acked = pending.acked_by_group.get(group);
        let new_set: HashSet<MessageId> = acked_msg_ids.iter().copied().collect();

        let start_bound = match cur_wm {
            Some(wm) => Bound::Excluded(wm),
            None => Bound::Unbounded,
        };
        let progress_limit = state.progress_limit();
        let mut advanced_wm: Option<(u64, MessageId)> = None;
        let mut absorbed_new: HashSet<MessageId> = HashSet::new();
        let mut absorbed_old: Vec<MessageId> = Vec::new();
        for &(pos, id) in ready
            .entries
            .range((start_bound, Bound::Unbounded))
            .map(|(k, _)| k)
        {
            if progress_limit.is_some_and(|limit| pos >= limit)
                || absorbed_old.len() >= ABSORBED_PER_ACK
            {
                break;
            }
            if new_set.contains(&id) {
                advanced_wm = Some((pos, id));
                absorbed_new.insert(id);
                if cur_acked.is_some_and(|m| m.contains_key(&id)) {
                    absorbed_old.push(id);
                }
            } else if cur_acked.is_some_and(|m| m.contains_key(&id)) {
                advanced_wm = Some((pos, id));
                absorbed_old.push(id);
            } else {
                break;
            }
        }

        let mut residual_acked_ids = Vec::new();
        for &id in acked_msg_ids {
            if absorbed_new.contains(&id) {
                continue;
            }
            let pos = ready.id_to_pos[&id];
            if cur_wm.is_some_and(|wm| (pos, id) <= wm) {
                continue;
            }
            residual_acked_ids.push(id);
        }

        let mut delete_meta_eids = Vec::new();
        let mut deferred_delete_eids = Vec::new();
        if advanced_wm.is_some() {
            let mut candidates = Vec::new();
            if let Some(offset) = cur_offset {
                candidates.extend_from_slice(&offset.entity_ids);
            }
            if let Some(acked_map) = cur_acked {
                for &old_id in &absorbed_old {
                    if let Some(eids) = acked_map.get(&old_id) {
                        candidates.extend_from_slice(eids);
                    }
                }
            }
            candidates.sort_unstable_by_key(|e| e.raw());
            candidates.dedup();
            for eid in candidates {
                if previous_deleted_eids.contains(&eid) {
                    continue;
                }
                if previous_inserted_eids.contains(&eid) {
                    deferred_delete_eids.push(eid);
                } else {
                    delete_meta_eids.push(eid);
                }
            }
        }

        Some(FanoutAckWatermarkPlan {
            new_watermark: advanced_wm,
            delete_meta_eids,
            deferred_delete_eids,
            residual_acked_ids,
            absorbed_acked_ids: absorbed_old,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn apply_fanout_watermark_ack(
        &self,
        queue: &str,
        group: &str,
        removed_deliveries: &[HotPendingEntry],
        new_watermark: Option<(u64, MessageId)>,
        new_watermark_eid: Option<EntityId>,
        deferred_delete_eids: &[EntityId],
        absorbed_acked_ids: &[MessageId],
        residual_acked: &[(MessageId, EntityId)],
    ) {
        let Some(slot) = self.queues.read().get(queue).cloned() else {
            return;
        };
        let mut state = slot.lock();
        let Some(pending) = state.pending.as_mut() else {
            return;
        };
        for entry in removed_deliveries {
            let _ = pending.remove_by_delivery(&entry.delivery_id);
            pending
                .attempts_by_key
                .remove(&(entry.group.clone(), entry.message_id));
        }
        if !absorbed_acked_ids.is_empty() {
            if let Some(acked_map) = pending.acked_by_group.get_mut(group) {
                for mid in absorbed_acked_ids {
                    let Some(rows) = acked_map.remove(mid) else {
                        continue;
                    };
                    if let Some(extra) = pending.extra_meta_by_msg.get_mut(mid) {
                        extra.retain(|row| !rows.contains(row));
                        if extra.is_empty() {
                            pending.extra_meta_by_msg.remove(mid);
                        }
                    }
                }
                if acked_map.is_empty() {
                    pending.acked_by_group.remove(group);
                }
            }
        }
        for &(mid, eid) in residual_acked {
            pending
                .acked_by_group
                .entry(group.to_string())
                .or_default()
                .entry(mid)
                .or_default()
                .push(eid);
            pending.extra_meta_by_msg.entry(mid).or_default().push(eid);
        }
        if let Some(wm) = new_watermark {
            let mut entity_ids = deferred_delete_eids.to_vec();
            if let Some(eid) = new_watermark_eid {
                entity_ids.push(eid);
            }
            pending.group_offsets.insert(
                group.to_string(),
                HotGroupOffset {
                    watermark: Some(wm),
                    entity_ids,
                },
            );
        }
    }

    pub(crate) fn apply_group_seek(
        &self,
        queue: &str,
        group: &str,
        new_watermark: Option<(u64, MessageId)>,
        new_watermark_eid: Option<EntityId>,
    ) {
        self.volatile.invalidate_fanout_group(queue, group);
        let Some(slot) = self.queues.read().get(queue).cloned() else {
            return;
        };
        let mut state = slot.lock();
        let Some(pending) = state.pending.as_mut() else {
            return;
        };
        let group_deliveries: Vec<DeliveryId> = pending
            .by_delivery
            .values()
            .filter(|e| e.group == group)
            .map(|e| e.delivery_id.clone())
            .collect();
        for did in group_deliveries {
            let _ = pending.remove_by_delivery(&did);
        }
        pending.attempts_by_key.retain(|(g, _), _| g != group);
        pending.acked_by_group.remove(group);
        match new_watermark {
            Some(wm) => {
                pending.group_offsets.insert(
                    group.to_string(),
                    HotGroupOffset {
                        watermark: Some(wm),
                        entity_ids: new_watermark_eid.into_iter().collect(),
                    },
                );
            }
            None => {
                pending.group_offsets.remove(group);
            }
        }
    }

    pub(crate) fn record_acked(
        &self,
        queue: &str,
        acked: &[(HotPendingEntry, Option<EntityId>)],
        fanout: bool,
    ) {
        let Some(slot) = self.queues.read().get(queue).cloned() else {
            return;
        };
        let mut state = slot.lock();
        for (entry, fanout_acked_eid) in acked {
            if fanout {
                if let Some(pending) = state.pending.as_mut() {
                    let _ = pending.remove_by_delivery(&entry.delivery_id);
                    pending
                        .attempts_by_key
                        .remove(&(entry.group.clone(), entry.message_id));
                    let eids = pending
                        .acked_by_group
                        .entry(entry.group.clone())
                        .or_default()
                        .entry(entry.message_id)
                        .or_default();
                    if let Some(eid) = fanout_acked_eid {
                        eids.push(*eid);
                        pending
                            .extra_meta_by_msg
                            .entry(entry.message_id)
                            .or_default()
                            .push(*eid);
                    }
                }
            } else {
                if let Some(pending) = state.pending.as_mut() {
                    pending.remove_all_for_message(entry.message_id);
                }
                if let Some(ready) = state.ready.as_mut() {
                    if let Some(pos) = ready.id_to_pos.remove(&entry.message_id) {
                        ready.entries.remove(&(pos, entry.message_id));
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_pending(
        queue: &str,
        group: &str,
        id: u64,
        did: &str,
        deadline: u64,
    ) -> HotPendingEntry {
        HotPendingEntry {
            entity_id: EntityId::new(10_000 + id),
            queue: queue.to_string(),
            group: group.to_string(),
            message_id: id,
            delivery_id: did.to_string(),
            consumer: "c1".to_string(),
            lock_deadline_ns: deadline,
            attempts: Some(1),
        }
    }

    #[test]
    fn ready_and_pending_selection_skips_pending_and_respects_fifo_and_limit() {
        let hot = QueueHotIndex::new(3 * GIB, 3.0, DeployProfile::Embedded);
        assert_eq!(hot.max_ready_entries_per_queue(), 262_144);

        hot.seed_ready(
            "orders",
            vec![(101, 10), (102, 11), (103, 12), (104, 13)],
            true,
            false,
            false,
            None,
        );
        hot.seed_pending(
            "orders",
            PendingSeed {
                pending: vec![sample_pending("orders", "g1", 102, "d-102", 5_000)],
                ..Default::default()
            },
        );

        assert_eq!(hot.has_expired_deadline("orders", 4_999), Some(false));
        assert_eq!(hot.has_expired_deadline("orders", 5_000), Some(true));

        let reserved = HashSet::from([103u64]);
        let sel = hot
            .select_available_candidates("orders", QueueSide::Left, None, &reserved, None, 2)
            .expect("seeded");
        assert_eq!(sel.entries, vec![(10, 101), (13, 104)]);
        assert!(!sel.has_delayed);
        assert!(!sel.has_ordering_keys);
        assert!(!sel.needs_refill);

        for (side, order) in [
            (QueueSide::Left, [101, 103, 104]),
            (QueueSide::Right, [104, 103, 101]),
        ] {
            let mut after = None;
            let mut seen = Vec::new();
            loop {
                let next = hot
                    .select_available_candidates("orders", side, None, &HashSet::new(), after, 1)
                    .expect("seeded");
                let Some(&entry) = next.entries.last() else {
                    break;
                };
                seen.push(entry.1);
                after = Some(entry);
            }
            assert_eq!(seen, order);
        }
    }

    #[test]
    fn serverless_caps_ready_entries_strictly_and_flags_refill() {
        let hot = QueueHotIndex::new(256 << 20, 2.0, DeployProfile::Serverless);
        assert_eq!(hot.max_ready_entries_per_queue(), 4_096);

        let items: Vec<(u64, u64)> = (1..=5_000).map(|i| (i, i)).collect();
        hot.seed_ready("bigq", items, true, false, false, None);
        hot.seed_pending("bigq", PendingSeed::default());

        let reserved: HashSet<u64> = (1..=4_096).collect();
        let sel = hot
            .select_available_candidates("bigq", QueueSide::Left, None, &reserved, None, 4)
            .expect("seeded");
        assert!(sel.entries.is_empty());
        assert!(sel.needs_refill);
    }

    #[test]
    fn a_new_message_never_passes_the_ones_outside_the_list() {
        let hot = QueueHotIndex::new(256 << 20, 2.0, DeployProfile::Serverless);
        let entries = || {
            let none = HashSet::new();
            let selection = hot
                .select_available_candidates("q", QueueSide::Left, None, &none, None, 100)
                .expect("seeded");
            let ids: Vec<u64> = selection.entries.iter().map(|&(_, id)| id).collect();
            (ids, selection.complete)
        };
        hot.test_ready_entries_max.store(3, Ordering::Relaxed);
        hot.seed_pending("q", PendingSeed::default());
        let stored = (1..=5).map(|id| (id, 10 + id)).collect();
        hot.seed_ready("q", stored, true, false, false, None);
        assert_eq!(entries(), (vec![1, 2, 3], false));

        hot.record_popped("q", &[1]);
        hot.record_pushed("q", &[(16, 6)], false, false);
        assert_eq!(entries(), (vec![2, 3], false));
        hot.record_pushed("q", &[(9, 7)], false, false);
        assert_eq!(entries(), (vec![7, 2, 3], false));
        hot.record_popped("q", &[7, 2, 3]);
        hot.record_pushed("q", &[(17, 8)], false, false);
        assert_eq!(entries(), (vec![], false));

        hot.seed_ready("q", vec![(1, 11), (2, 12)], true, false, false, None);
        hot.record_pushed("q", &[(13, 3)], false, false);
        assert_eq!(entries(), (vec![1, 2, 3], true));
        hot.record_pushed("q", &[(14, 4)], false, false);
        hot.record_popped("q", &[1]);
        hot.record_pushed("q", &[(15, 5)], false, false);
        assert_eq!(entries(), (vec![2, 3], false));
    }

    #[test]
    fn ack_and_invalidate_clear_deadlines_and_ready_entries() {
        let hot = QueueHotIndex::new(2 * GIB, 4.0, DeployProfile::Embedded);
        hot.seed_ready("q", vec![(1, 1), (2, 2)], true, false, false, None);
        hot.seed_pending("q", PendingSeed::default());

        let p1 = sample_pending("q", "g", 1, "d1", 100);
        let p2 = sample_pending("q", "g", 2, "d2", 200);
        hot.record_pending_deliveries("q", &[p1.clone(), p2.clone()], &[]);
        assert_eq!(hot.has_expired_deadline("q", 150), Some(true));

        hot.record_acked("q", &[(p1, None)], false);
        assert_eq!(hot.has_expired_deadline("q", 150), Some(false));
        assert_eq!(hot.has_expired_deadline("q", 200), Some(true));

        hot.invalidate_queue("q");
        assert!(!hot.is_pending_seeded("q"));
    }

    fn push_position(
        hot: &QueueHotIndex,
        store: &UnifiedStore,
        side: QueueSide,
        meanwhile: impl FnOnce(),
    ) -> u64 {
        hot.reserve_positions(store, "q", side, 1, None, |_| {
            meanwhile();
            Ok(StoredPositions {
                messages: Some((10, 20)),
                finished: None,
            })
        })
        .expect("position")
        .0[0]
    }

    #[test]
    fn pushes_go_on_while_other_clients_clear_the_positions() {
        let hot = QueueHotIndex::new(2 * GIB, 4.0, DeployProfile::Embedded);
        let store = UnifiedStore::new();
        let stop = std::sync::atomic::AtomicBool::new(false);
        let mut positions = std::thread::scope(|threads| {
            threads.spawn(|| {
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    hot.invalidate_messages("q");
                    hot.invalidate_queue("q");
                    hot.invalidate_all();
                }
            });
            let pushes: Vec<_> = (0..4)
                .map(|_| {
                    threads.spawn(|| {
                        (0..50_000)
                            .map(|_| push_position(&hot, &store, QueueSide::Right, || {}))
                            .collect::<Vec<_>>()
                    })
                })
                .collect();
            let finished: Vec<_> = pushes.into_iter().map(|push| push.join()).collect();
            stop.store(true, std::sync::atomic::Ordering::Relaxed);
            finished
                .into_iter()
                .flat_map(|positions| positions.expect("a push failed"))
                .collect::<Vec<_>>()
        });
        positions.sort_unstable();
        assert_eq!(positions, (21..200_021).collect::<Vec<_>>());
    }

    #[test]
    fn a_position_is_given_out_once() {
        for clear in [
            |_: &QueueHotIndex| {},
            |hot: &QueueHotIndex| hot.invalidate_messages("q"),
            |hot: &QueueHotIndex| hot.invalidate_queue("q"),
            |hot: &QueueHotIndex| hot.invalidate_all(),
        ] {
            let hot = QueueHotIndex::new(2 * GIB, 4.0, DeployProfile::Embedded);
            let store = UnifiedStore::new();
            let mut other = 0;
            let own = push_position(&hot, &store, QueueSide::Right, || {
                other = push_position(&hot, &store, QueueSide::Right, || {});
                clear(&hot);
            });
            assert_eq!((other, own), (21, 22));
            clear(&hot);
            assert_eq!(push_position(&hot, &store, QueueSide::Right, || {}), 23);
            assert_eq!(push_position(&hot, &store, QueueSide::Left, || {}), 9);
            clear(&hot);
            assert_eq!(push_position(&hot, &store, QueueSide::Left, || {}), 8);
        }
    }

    #[test]
    fn one_ack_takes_a_part_of_many_earlier_ones() {
        let hot = QueueHotIndex::new(2 * GIB, 4.0, DeployProfile::Embedded);
        let last = 2 * ABSORBED_PER_ACK as u64 + 10;
        let messages = (1..=last).map(|id| (id, id)).collect();
        hot.seed_ready("q", messages, true, false, false, None);
        let acked = (2..=last)
            .map(|id| ("g".to_string(), id, EntityId::new(100_000 + id)))
            .collect();
        hot.seed_pending(
            "q",
            PendingSeed {
                acked_by_group: acked,
                ..Default::default()
            },
        );
        let mut progress = 1;
        for expected in [ABSORBED_PER_ACK, ABSORBED_PER_ACK, 9] {
            let plan = hot
                .plan_fanout_ack_watermark("q", "g", &[1], &HashSet::new(), &HashSet::new())
                .expect("plan");
            assert_eq!(plan.absorbed_acked_ids.len(), expected);
            progress += expected as u64;
            assert_eq!(plan.new_watermark, Some((progress, progress)));
            let remembered = |hot: &QueueHotIndex| {
                let slot = hot.slot("q");
                let state = slot.lock();
                let pending = state.pending.as_ref().expect("seeded");
                pending.extra_meta_by_msg.len()
            };
            let before = remembered(&hot);
            assert!(plan.residual_acked_ids.is_empty());
            hot.apply_fanout_watermark_ack(
                "q",
                "g",
                &[],
                plan.new_watermark,
                None,
                &[],
                &plan.absorbed_acked_ids,
                &[],
            );
            assert_eq!(remembered(&hot), before - expected);
        }
    }

    #[test]
    fn txn_dirty_tracking_invalidates_touched_queues_on_flush() {
        let hot = QueueHotIndex::new(2 * GIB, 4.0, DeployProfile::Embedded);
        hot.seed_pending("q_txn", PendingSeed::default());
        assert!(hot.is_pending_seeded("q_txn"));

        hot.mark_txn_dirty(42, "q_txn");
        hot.flush_txn_dirty(42);
        assert!(!hot.is_pending_seeded("q_txn"));
    }
}
