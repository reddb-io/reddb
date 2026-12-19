//! Per-queue lock-striped hot in-memory index for O(1) position allocation,
//! O(1) config/group lookups, O(1) expired-lease detection, O(batch) candidate
//! selection, and O(batch) ACK resolution.
//!
//! Durability & consistency contract:
//! - `UnifiedStore` + WAL remain the sole authoritative source of truth.
//! - Every entry starts unseeded (`None`) and lazily hydrates from storage on
//!   first autocommit main-branch access.
//! - Explicit transactions, VCS branches, deferred WAL capture, and RLS-enabled
//!   queues bypass the cache; transaction commit/rollback and cold mutations
//!   (`ALTER`, `DROP`, `PURGE`, `MOVE`, `NACK`, `CLAIM`, `POP`, failed WAL
//!   publications) invalidate the affected queue immediately.
//! - Memory footprint is strictly bounded by the boot-time `HardwareEnvelope`
//!   and `DeployProfile` (serverless stays tightly capped at 4,096 entries/queue;
//!   larger RAM envelopes expand up to 262,144 entries/queue while keeping each
//!   queue under a few MiB).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use parking_lot::{Mutex, RwLock};

use crate::storage::profile::DeployProfile;
use crate::storage::queue::lifecycle::{DeliveryId, MessageId, QueueSide};
use crate::storage::{EntityId, UnifiedStore};

use super::impl_queue::{QueueRuntimeConfig, QUEUE_POSITION_CENTER};

const GIB: u64 = 1 << 30;

/// Cached copy of a durable `queue_pending_lc` row in `red.queue.meta`.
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
    /// Resident entity count observed at last seed/update; if `manager.count()`
    /// grows unexpectedly (e.g. a raw storage bypass insert), re-seed.
    observed_count: usize,
}

#[derive(Debug)]
struct ReadyOrderCache {
    /// Strict FIFO `(position, message_id)` ordering.
    entries: BTreeMap<(u64, MessageId), ()>,
    id_to_pos: HashMap<MessageId, u64>,
    /// True when `entries` covers every live unacked message in the queue.
    complete: bool,
    /// True if any message in the queue may carry `available_at_ns` metadata.
    has_delayed: bool,
    /// True if any message in the queue may carry an ordering `key` metadata.
    has_ordering_keys: bool,
}

#[derive(Debug, Default)]
struct PendingMetaCache {
    by_delivery: HashMap<DeliveryId, HotPendingEntry>,
    by_key: HashMap<(String, MessageId), DeliveryId>,
    /// All pending message IDs across every group (Work-mode exclusion).
    pending_msg_ids: HashSet<MessageId>,
    /// Pending message IDs per group (Fanout-mode exclusion).
    pending_by_group: HashMap<String, HashSet<MessageId>>,
    /// Acked message IDs per group (Fanout-mode exclusion).
    acked_by_group: HashMap<String, HashSet<MessageId>>,
    /// Durable `queue_attempts_lc` rows keyed by `(group, message_id)`.
    attempts_by_key: HashMap<(String, MessageId), (u32, Vec<EntityId>)>,
    /// Extra per-message meta rows (`queue_pending` legacy, `queue_retry`,
    /// `queue_acked_lc`) to delete alongside the message on Work-mode ACK.
    extra_meta_by_msg: HashMap<MessageId, Vec<EntityId>>,
    /// Ordered `(lock_deadline_ns, entity_id_raw)` for O(1) expired check.
    deadlines: BTreeMap<(u64, u64), ()>,
    /// True if any legacy `queue_pending` meta row existed at seed time.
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
        let mut out = Vec::new();
        for entry in self.by_delivery.values() {
            if entry.message_id == message_id {
                out.push(entry.entity_id);
            }
        }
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

    fn remove_all_for_message(&mut self, message_id: MessageId) {
        let deliveries: Vec<DeliveryId> = self
            .by_delivery
            .values()
            .filter(|entry| entry.message_id == message_id)
            .map(|entry| entry.delivery_id.clone())
            .collect();
        for delivery in deliveries {
            let _ = self.remove_by_delivery(&delivery);
        }
        self.attempts_by_key
            .retain(|(_, mid), _| *mid != message_id);
        self.extra_meta_by_msg.remove(&message_id);
        for set in self.acked_by_group.values_mut() {
            set.remove(&message_id);
        }
    }
}

/// Seed data supplied by `PrimaryQueueStore` when hydrating a queue's pending
/// metadata cache from the authoritative store.
#[derive(Debug, Default)]
pub(crate) struct PendingSeed {
    pub pending: Vec<HotPendingEntry>,
    pub acked_by_group: Vec<(String, MessageId, EntityId)>,
    pub attempts: Vec<(String, MessageId, u32, EntityId)>,
    pub extra_meta: Vec<(MessageId, EntityId)>,
    pub has_legacy_pending: bool,
}

/// Result of selecting up to `limit` available candidate message IDs from the
/// hot ready index.
#[derive(Debug)]
pub(crate) struct ReadySelection {
    pub ids: Vec<MessageId>,
    pub has_delayed: bool,
    pub has_ordering_keys: bool,
    /// True when the ready cache had fewer eligible items than requested AND
    /// was truncated (`!complete`), signaling the caller to re-seed from store.
    pub needs_refill: bool,
}

/// Resolved ACK entry for a single message from the hot pending index.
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
}

/// Runtime-owned, per-queue lock-striped hot index.
pub(crate) struct QueueHotIndex {
    queues: RwLock<HashMap<String, Arc<Mutex<QueueHotState>>>>,
    txn_dirty_queues: RwLock<HashMap<u64, HashSet<String>>>,
    max_ready_entries_per_queue: usize,
    volatile: super::queue_striped_volatile::QueueVolatileRegistry,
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
        }
    }

    pub(crate) fn volatile(&self) -> &super::queue_striped_volatile::QueueVolatileRegistry {
        &self.volatile
    }

    pub(crate) fn max_ready_entries_per_queue(&self) -> usize {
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

    /// Drop all cached hot state for `queue`. Safe to call on any cold
    /// mutation, DDL change, or failed WAL publication.
    pub(crate) fn invalidate_queue(&self, queue: &str) {
        self.volatile.invalidate_queue(queue);
        if let Some(slot) = self.queues.read().get(queue).cloned() {
            let mut state = slot.lock();
            *state = QueueHotState::default();
        }
    }

    /// Drop cached pending/attempts metadata for `queue` while retaining config
    /// and position bounds.
    pub(crate) fn invalidate_pending(&self, queue: &str) {
        self.volatile.invalidate_queue(queue);
        if let Some(slot) = self.queues.read().get(queue).cloned() {
            let mut state = slot.lock();
            state.pending = None;
        }
    }

    /// Drop cached ready order + positions for `queue` (e.g. after POP/MOVE/PURGE).
    pub(crate) fn invalidate_messages(&self, queue: &str) {
        self.volatile.invalidate_queue(queue);
        if let Some(slot) = self.queues.read().get(queue).cloned() {
            let mut state = slot.lock();
            state.ready = None;
            state.positions = None;
        }
    }

    /// Drop all cached queues (e.g. snapshot restore / drop).
    pub(crate) fn invalidate_all(&self) {
        self.volatile.invalidate_all();
        let slots: Vec<_> = self.queues.read().values().cloned().collect();
        for slot in slots {
            *slot.lock() = QueueHotState::default();
        }
    }

    /// Record that `conn_id` mutated `queue` inside an open explicit transaction
    /// so COMMIT/ROLLBACK invalidates it cleanly.
    pub(crate) fn mark_txn_dirty(&self, conn_id: u64, queue: &str) {
        self.txn_dirty_queues
            .write()
            .entry(conn_id)
            .or_default()
            .insert(queue.to_string());
    }

    /// Flush and invalidate every queue touched by `conn_id`'s transaction.
    pub(crate) fn flush_txn_dirty(&self, conn_id: u64) {
        let Some(queues) = self.txn_dirty_queues.write().remove(&conn_id) else {
            return;
        };
        for queue in queues {
            self.invalidate_queue(&queue);
        }
    }

    // ------------------------------------------------------------------
    // Config & Consumer Group Caches
    // ------------------------------------------------------------------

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

    // ------------------------------------------------------------------
    // O(1) Position Allocation
    // ------------------------------------------------------------------

    /// Reserve `count` strictly ordered positions on `side` in O(1) after the
    /// initial seed. Returns the starting position for element 0:
    /// - `QueueSide::Right`: positions are `start, start + 1, ..., start + count - 1`.
    /// - `QueueSide::Left`: positions are `start, start - 1, ..., start - (count - 1)`.
    pub(crate) fn reserve_positions(
        &self,
        store: &UnifiedStore,
        queue: &str,
        side: QueueSide,
        count: usize,
        seed_bounds: impl FnOnce() -> Result<Option<(u64, u64)>, crate::RedDBError>,
    ) -> Result<Vec<u64>, crate::RedDBError> {
        if count == 0 {
            return Ok(Vec::new());
        }
        let current_resident = store.get_collection(queue).map_or(0, |m| m.count());
        let slot = self.slot(queue);
        let needs_seed = {
            let state = slot.lock();
            match state.positions {
                None => true,
                // If entities appeared outside the hot index (e.g. direct raw
                // manager insert), re-seed from authoritative storage.
                Some(b) => current_resident > b.observed_count,
            }
        };
        if needs_seed {
            let bounds = seed_bounds()?;
            let mut state = slot.lock();
            state.positions = Some(match bounds {
                Some((min_pos, max_pos)) => PositionBounds {
                    min_pos,
                    max_pos,
                    has_any: true,
                    observed_count: current_resident,
                },
                None => PositionBounds {
                    min_pos: QUEUE_POSITION_CENTER,
                    max_pos: QUEUE_POSITION_CENTER,
                    has_any: false,
                    observed_count: current_resident,
                },
            });
        }
        let mut state = slot.lock();
        let bounds = state.positions.as_mut().expect("seeded above");
        let mut out = Vec::with_capacity(count);
        for _ in 0..count {
            let pos = if !bounds.has_any {
                bounds.has_any = true;
                bounds.min_pos = QUEUE_POSITION_CENTER;
                bounds.max_pos = QUEUE_POSITION_CENTER;
                QUEUE_POSITION_CENTER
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
        Ok(out)
    }

    // ------------------------------------------------------------------
    // Ready Order Index (O(log N) insert/remove, O(limit) take)
    // ------------------------------------------------------------------

    /// Record durable enqueued `(position, message_id)` pairs into the ready
    /// cache if already seeded.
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
                if ready.entries.len() < self.max_ready_entries_per_queue {
                    if let Some(old_pos) = ready.id_to_pos.insert(id, pos) {
                        ready.entries.remove(&(old_pos, id));
                    }
                    ready.entries.insert((pos, id), ());
                } else if let Some((&(last_pos, last_id), _)) = ready.entries.last_key_value() {
                    // Only insert if strictly earlier than the tail of our
                    // bounded window (e.g. LPUSH); otherwise mark truncated.
                    if (pos, id) < (last_pos, last_id) {
                        ready.entries.remove(&(last_pos, last_id));
                        ready.id_to_pos.remove(&last_id);
                        ready.entries.insert((pos, id), ());
                        ready.id_to_pos.insert(id, pos);
                    }
                    ready.complete = false;
                }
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
            // Guard against a raw bypass insert or an in-flight push whose
            // caller has not yet invoked `record_pushed`.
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
    ) {
        let slot = self.slot(queue);
        let mut entries = BTreeMap::new();
        let mut id_to_pos =
            HashMap::with_capacity(ordered.len().min(self.max_ready_entries_per_queue));
        let mut is_complete = complete;
        for (id, pos) in ordered {
            if entries.len() >= self.max_ready_entries_per_queue {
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
        });
    }

    /// Remove a message ID that was found missing/acked in authoritative store.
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

    // ------------------------------------------------------------------
    // Pending Metadata Index (O(1) expired check, O(batch) read & ACK)
    // ------------------------------------------------------------------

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
                .insert(msg_id);
            cache.extra_meta_by_msg.entry(msg_id).or_default().push(eid);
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

    /// Check in O(1) whether `queue` has any expired pending lease at `now_ns`.
    /// Returns `None` if pending cache is not yet seeded.
    pub(crate) fn has_expired_deadline(&self, queue: &str, now_ns: u64) -> Option<bool> {
        let slot = self.queues.read().get(queue).cloned()?;
        let state = slot.lock();
        state.pending.as_ref().map(|p| p.has_expired(now_ns))
    }

    /// Select up to `limit` available candidate message IDs from the hot ready
    /// & pending caches in O(limit + skipped). Returns `None` if either cache
    /// is unseeded.
    pub(crate) fn select_available_candidates(
        &self,
        queue: &str,
        side: QueueSide,
        fanout_group: Option<&str>,
        reserved: &HashSet<MessageId>,
        limit: usize,
    ) -> Option<ReadySelection> {
        let slot = self.queues.read().get(queue).cloned()?;
        let state = slot.lock();
        let ready = state.ready.as_ref()?;
        let pending = state.pending.as_ref()?;

        let mut ids = Vec::with_capacity(limit);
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
                            .is_some_and(|set| set.contains(&id))
                }
            }
        };

        match side {
            QueueSide::Left => {
                for &(_, id) in ready.entries.keys() {
                    if !is_excluded(id) {
                        ids.push(id);
                        if ids.len() >= limit {
                            break;
                        }
                    }
                }
            }
            QueueSide::Right => {
                for &(_, id) in ready.entries.keys().rev() {
                    if !is_excluded(id) {
                        ids.push(id);
                        if ids.len() >= limit {
                            break;
                        }
                    }
                }
            }
        }

        let needs_refill = ids.len() < limit && !ready.complete;
        Some(ReadySelection {
            ids,
            has_delayed: ready.has_delayed,
            has_ordering_keys: ready.has_ordering_keys,
            needs_refill,
        })
    }

    /// O(1) lookup of prior attempts + any existing `queue_attempts_lc` row IDs
    /// for `(queue, group, message_id)` when pending cache is seeded.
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

    /// Record newly prepared pending deliveries into the hot pending cache.
    /// Called under `vault_publication_lock` during `prepare_group_read`.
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

    /// Resolve a pending delivery by `(queue, group, message_id)` in O(1) from
    /// the hot pending cache, verifying the `pending.entity_id` still exists in
    /// `UnifiedStore` (guards against any uncommitted failed publication).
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
        // Authoritative O(1) presence validation against store.
        if store
            .get(super::queue_storage_index::META_COLLECTION, entry.entity_id)
            .is_none()
        {
            return None;
        }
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

    /// Resolve a pending delivery by `delivery_id` across all cached queues in
    /// O(queues) (typically 1–4 queues), verifying authoritative store presence.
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
            if store
                .get(super::queue_storage_index::META_COLLECTION, entry.entity_id)
                .is_none()
            {
                return None;
            }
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

    /// Apply durable ACK removals to both `ready` and `pending` caches for `queue`.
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
                    pending
                        .acked_by_group
                        .entry(entry.group.clone())
                        .or_default()
                        .insert(entry.message_id);
                    if let Some(eid) = fanout_acked_eid {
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
            .select_available_candidates("orders", QueueSide::Left, None, &reserved, 2)
            .expect("seeded");
        assert_eq!(sel.ids, vec![101, 104]);
        assert!(!sel.has_delayed);
        assert!(!sel.has_ordering_keys);
        assert!(!sel.needs_refill);
    }

    #[test]
    fn serverless_caps_ready_entries_strictly_and_flags_refill() {
        let hot = QueueHotIndex::new(256 << 20, 2.0, DeployProfile::Serverless);
        assert_eq!(hot.max_ready_entries_per_queue(), 4_096);

        let items: Vec<(u64, u64)> = (1..=5_000).map(|i| (i, i)).collect();
        hot.seed_ready("bigq", items, true, false, false);
        hot.seed_pending("bigq", PendingSeed::default());

        // Mark all 4,096 cached entries reserved to verify needs_refill fires.
        let reserved: HashSet<u64> = (1..=4_096).collect();
        let sel = hot
            .select_available_candidates("bigq", QueueSide::Left, None, &reserved, 4)
            .expect("seeded");
        assert!(sel.ids.is_empty());
        assert!(sel.needs_refill);
    }

    #[test]
    fn ack_and_invalidate_clear_deadlines_and_ready_entries() {
        let hot = QueueHotIndex::new(2 * GIB, 4.0, DeployProfile::Embedded);
        hot.seed_ready("q", vec![(1, 1), (2, 2)], true, false, false);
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
