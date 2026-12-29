//! Durable Stream Coordinator: offset allocation, Kafka `read_committed` LSO
//! visibility-order fencing, consumer group partition assignment, live tailing
//! wait registry, and Prometheus telemetry (ADR 0090 / issue #2344).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex};
use tokio::sync::Notify;

use super::queue_wait_registry::WaitOutcome;
use super::stream_storage_index;
use crate::storage::{EntityId, UnifiedStore};

/// Default consumer group member heartbeat lease duration (30 s).
pub(crate) const CONSUMER_LEASE_TTL_MS_DEFAULT: u64 = 30_000;

/// Config key controlling the maximum allowed `STREAM READ ... WAIT <duration>`.
pub(crate) const STREAM_MAX_WAIT_MS_CONFIG_KEY: &str = "stream.max_wait_ms";

/// Default maximum wait duration for `STREAM READ ... WAIT` (60 s).
pub(crate) const STREAM_MAX_WAIT_MS_DEFAULT: u64 = 60_000;

/// Default deduplication window when `DEDUP` is supplied on a stream without an
/// explicit `DEDUP_WINDOW` (5 minutes, matching SQS/queue defaults).
pub(crate) const STREAM_DEDUP_WINDOW_MS_DEFAULT: u64 = 300_000;

/// Per-`(stream, partition)` offset allocator, `read_committed` Last Stable
/// Offset (LSO) visibility fence, and O(log N) resident `offset -> EntityId` index.
struct PartitionState {
    /// Highest offset allocated so far (committed or uncommitted).
    allocated_tail: u64,
    /// Highest offset whose write has committed/published.
    committed_tail: u64,
    /// Active uncommitted or in-flight `(offset, reservation_token)` entries.
    /// `last_stable_offset` never advances past `min(active_uncommitted) - 1`.
    active_uncommitted: BTreeSet<(u64, u64)>,
    /// O(log N) resident `offset -> EntityId` lookup enabling instant range
    /// fetches and sub-millisecond live `StreamSubscribe` tailing.
    offset_index: BTreeMap<u64, EntityId>,
}

impl PartitionState {
    fn from_persisted(tail: u64, offset_index: BTreeMap<u64, EntityId>) -> Self {
        Self {
            allocated_tail: tail,
            committed_tail: tail,
            active_uncommitted: BTreeSet::new(),
            offset_index,
        }
    }

    fn last_stable_offset(&self) -> u64 {
        match self.active_uncommitted.first() {
            Some(&(min_uncommitted, _)) => {
                min_uncommitted.saturating_sub(1).min(self.committed_tail)
            }
            None => self.committed_tail,
        }
    }
}

/// Reservation returned when allocating one or more contiguous offsets on a
/// partition. Must be committed or aborted so the LSO fence advances cleanly.
#[derive(Debug, Clone)]
pub(crate) struct OffsetReservation {
    pub(crate) stream: String,
    pub(crate) partition: u32,
    pub(crate) first_offset: u64,
    pub(crate) count: u64,
    pub(crate) token: u64,
}

impl OffsetReservation {
    pub(crate) fn last_offset(&self) -> u64 {
        self.first_offset
            .saturating_add(self.count.saturating_sub(1))
    }
}

/// RAII guard for autocommit appends: if an error occurs before `commit()` is
/// invoked, `Drop` automatically releases the LSO reservation so readers can
/// never wedge on an aborted write.
pub(crate) struct AutoCommitOffsetGuard<'a> {
    coordinator: &'a StreamCoordinator,
    reservation: Option<OffsetReservation>,
}

impl<'a> AutoCommitOffsetGuard<'a> {
    pub(crate) fn reservation(&self) -> &OffsetReservation {
        self.reservation
            .as_ref()
            .expect("invariant: reservation active until commit or drop")
    }

    /// Mark the autocommit write published, advancing LSO and waking waiters.
    pub(crate) fn commit(mut self, scope: &str) {
        if let Some(res) = self.reservation.take() {
            self.coordinator.complete_reservation(&res, true, scope);
        }
    }
}

impl Drop for AutoCommitOffsetGuard<'_> {
    fn drop(&mut self) {
        if let Some(res) = self.reservation.take() {
            self.coordinator.complete_reservation(&res, false, "global");
        }
    }
}

pub(crate) struct WaitSlot {
    generation: Mutex<u64>,
    cond: Condvar,
    notify: Notify,
}

impl WaitSlot {
    fn new() -> Self {
        Self {
            generation: Mutex::new(0),
            cond: Condvar::new(),
            notify: Notify::new(),
        }
    }
}

/// Lost-wake-free wait registry for `STREAM READ ... WAIT` and RedWire
/// `StreamSubscribe` (mirrors `QueueWaitRegistry`).
pub(crate) struct StreamWaitRegistry {
    slots: Mutex<HashMap<(String, String), Arc<WaitSlot>>>,
    cancelled: AtomicBool,
}

impl Default for StreamWaitRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl StreamWaitRegistry {
    pub(crate) fn new() -> Self {
        Self {
            slots: Mutex::new(HashMap::new()),
            cancelled: AtomicBool::new(false),
        }
    }

    pub(crate) fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    fn slot_for(&self, scope: &str, stream: &str) -> Arc<WaitSlot> {
        let key = (scope.to_string(), stream.to_string());
        let mut slots = self.slots.lock();
        Arc::clone(
            slots
                .entry(key)
                .or_insert_with(|| Arc::new(WaitSlot::new())),
        )
    }

    pub(crate) fn snapshot_generation(&self, scope: &str, stream: &str) -> (Arc<WaitSlot>, u64) {
        let slot = self.slot_for(scope, stream);
        let generation = *slot.generation.lock();
        (slot, generation)
    }

    pub(crate) fn notify(&self, scope: &str, stream: &str) {
        let slot = {
            let slots = self.slots.lock();
            slots.get(&(scope.to_string(), stream.to_string())).cloned()
        };
        if let Some(slot) = slot {
            let mut generation = slot.generation.lock();
            *generation = generation.wrapping_add(1);
            slot.cond.notify_all();
            slot.notify.notify_waiters();
        }
    }

    pub(crate) fn wait_sync(
        &self,
        slot: &Arc<WaitSlot>,
        observed_generation: u64,
        deadline: Instant,
    ) -> WaitOutcome {
        if self.is_cancelled() {
            return WaitOutcome::Cancelled;
        }
        let mut generation = slot.generation.lock();
        loop {
            if self.is_cancelled() {
                return WaitOutcome::Cancelled;
            }
            if *generation != observed_generation {
                return WaitOutcome::Woken;
            }
            let now = Instant::now();
            if now >= deadline {
                return WaitOutcome::Timeout;
            }
            let wait_res = slot.cond.wait_until(&mut generation, deadline);
            if self.is_cancelled() {
                return WaitOutcome::Cancelled;
            }
            if *generation != observed_generation {
                return WaitOutcome::Woken;
            }
            if wait_res.timed_out() {
                return WaitOutcome::Timeout;
            }
        }
    }

    pub(crate) async fn wait_async(
        &self,
        slot: &Arc<WaitSlot>,
        observed_generation: u64,
        timeout: Duration,
    ) -> WaitOutcome {
        if self.is_cancelled() {
            return WaitOutcome::Cancelled;
        }
        let notified = slot.notify.notified();
        {
            let generation = slot.generation.lock();
            if self.is_cancelled() {
                return WaitOutcome::Cancelled;
            }
            if *generation != observed_generation {
                return WaitOutcome::Woken;
            }
        }
        match tokio::time::timeout(timeout, notified).await {
            Ok(()) => {
                if self.is_cancelled() {
                    WaitOutcome::Cancelled
                } else {
                    WaitOutcome::Woken
                }
            }
            Err(_) => {
                if self.is_cancelled() {
                    WaitOutcome::Cancelled
                } else {
                    WaitOutcome::Timeout
                }
            }
        }
    }

    pub(crate) fn cancel_all(&self) {
        self.cancelled.store(true, Ordering::Release);
        let slots: Vec<Arc<WaitSlot>> = self.slots.lock().values().cloned().collect();
        for slot in slots {
            let mut generation = slot.generation.lock();
            *generation = generation.wrapping_add(1);
            slot.cond.notify_all();
            slot.notify.notify_waiters();
        }
    }
}

/// Lock-free Prometheus telemetry counters for durable streams (ADR 0090).
#[derive(Default)]
pub(crate) struct StreamTelemetry {
    pub(crate) appends_total: AtomicU64,
    pub(crate) append_bytes_total: AtomicU64,
    pub(crate) reads_total: AtomicU64,
    pub(crate) dedup_hits_total: AtomicU64,
    pub(crate) retention_trimmed_total: AtomicU64,
    pub(crate) compacted_total: AtomicU64,
    pub(crate) wait_started_total: AtomicU64,
    pub(crate) wait_woken_total: AtomicU64,
    pub(crate) wait_timed_out_total: AtomicU64,
    pub(crate) wait_cancelled_total: AtomicU64,
    pub(crate) wait_active: AtomicU64,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct StreamTelemetrySnapshot {
    pub(crate) appends_total: u64,
    pub(crate) append_bytes_total: u64,
    pub(crate) reads_total: u64,
    pub(crate) dedup_hits_total: u64,
    pub(crate) retention_trimmed_total: u64,
    pub(crate) compacted_total: u64,
    pub(crate) wait_started_total: u64,
    pub(crate) wait_woken_total: u64,
    pub(crate) wait_timed_out_total: u64,
    pub(crate) wait_cancelled_total: u64,
    pub(crate) wait_active: u64,
}

impl StreamTelemetry {
    pub(crate) fn snapshot(&self) -> StreamTelemetrySnapshot {
        StreamTelemetrySnapshot {
            appends_total: self.appends_total.load(Ordering::Relaxed),
            append_bytes_total: self.append_bytes_total.load(Ordering::Relaxed),
            reads_total: self.reads_total.load(Ordering::Relaxed),
            dedup_hits_total: self.dedup_hits_total.load(Ordering::Relaxed),
            retention_trimmed_total: self.retention_trimmed_total.load(Ordering::Relaxed),
            compacted_total: self.compacted_total.load(Ordering::Relaxed),
            wait_started_total: self.wait_started_total.load(Ordering::Relaxed),
            wait_woken_total: self.wait_woken_total.load(Ordering::Relaxed),
            wait_timed_out_total: self.wait_timed_out_total.load(Ordering::Relaxed),
            wait_cancelled_total: self.wait_cancelled_total.load(Ordering::Relaxed),
            wait_active: self.wait_active.load(Ordering::Relaxed),
        }
    }
}

/// Process-local coordinator managing durable stream partition tails, LSO
/// transaction fences, keyless round-robin counters, consumer-group partition
/// leases, wait notifications, and metrics.
pub(crate) struct StreamCoordinator {
    partitions: Mutex<HashMap<(String, u32), PartitionState>>,
    /// Per-connection uncommitted transactional reservations, released strictly
    /// on COMMIT (`finalize_tx`) or ROLLBACK/abort (`discard_tx`).
    tx_reservations: Mutex<HashMap<u64, Vec<(OffsetReservation, String)>>>,
    /// Round-robin partition selectors for keyless appends per stream.
    round_robin: Mutex<HashMap<String, u64>>,
    /// Cooperative consumer-group member leases: `(stream, group)` -> `consumer -> expires_at_ms`.
    group_members: Mutex<HashMap<(String, String), BTreeMap<String, u64>>>,
    next_token: AtomicU64,
    pub(crate) wait_registry: Arc<StreamWaitRegistry>,
    pub(crate) telemetry: Arc<StreamTelemetry>,
}

impl Default for StreamCoordinator {
    fn default() -> Self {
        Self::new()
    }
}

impl StreamCoordinator {
    pub(crate) fn new() -> Self {
        Self {
            partitions: Mutex::new(HashMap::new()),
            tx_reservations: Mutex::new(HashMap::new()),
            round_robin: Mutex::new(HashMap::new()),
            group_members: Mutex::new(HashMap::new()),
            next_token: AtomicU64::new(1),
            wait_registry: Arc::new(StreamWaitRegistry::new()),
            telemetry: Arc::new(StreamTelemetry::default()),
        }
    }

    /// Deterministically route a record to a partition (`0..partition_count`).
    ///
    /// - Explicit `partition` wins (caller must validate `< partition_count`).
    /// - `KEY` hashes via `blake3(key) % partition_count` for strict per-key FIFO.
    /// - Keyless appends round-robin evenly across partitions.
    pub(crate) fn choose_partition(
        &self,
        stream: &str,
        partition_count: u32,
        explicit_partition: Option<u32>,
        key: Option<&str>,
    ) -> u32 {
        assert!(partition_count >= 1, "invariant: stream has >= 1 partition");
        if let Some(partition) = explicit_partition {
            return partition;
        }
        if partition_count == 1 {
            return 0;
        }
        if let Some(key) = key {
            let digest = blake3::hash(key.as_bytes());
            let mut prefix = [0u8; 8];
            prefix.copy_from_slice(&digest.as_bytes()[..8]);
            let slot = u64::from_be_bytes(prefix) % u64::from(partition_count);
            return u32::try_from(slot).expect("invariant: modulo u32 fits u32");
        }
        let mut rr = self.round_robin.lock();
        let counter = rr.entry(stream.to_string()).or_insert(0);
        let chosen = *counter % u64::from(partition_count);
        *counter = counter.wrapping_add(1);
        u32::try_from(chosen).expect("invariant: modulo u32 fits u32")
    }

    fn ensure_partition_loaded<'a>(
        map: &'a mut HashMap<(String, u32), PartitionState>,
        store: &UnifiedStore,
        stream: &str,
        partition: u32,
    ) -> &'a mut PartitionState {
        map.entry((stream.to_string(), partition))
            .or_insert_with(|| {
                let (persisted, resident_index) =
                    stream_storage_index::load_partition_tail_and_resident_index(
                        store, stream, partition,
                    );
                PartitionState::from_persisted(persisted, resident_index)
            })
    }

    /// Record newly written `(partition, offset, entity_id)` entries into the
    /// per-partition O(log N) resident offset index before LSO advances.
    pub(crate) fn record_appended_entities(
        &self,
        store: &UnifiedStore,
        stream: &str,
        records: &[(u32, u64, EntityId)],
    ) {
        if records.is_empty() {
            return;
        }
        let mut map = self.partitions.lock();
        for &(partition, offset, entity_id) in records {
            let state = Self::ensure_partition_loaded(&mut map, store, stream, partition);
            state.offset_index.insert(offset, entity_id);
        }
    }

    /// Remove trimmed or log-compacted offsets from the resident offset index.
    pub(crate) fn remove_indexed_offsets(&self, stream: &str, partition: u32, offsets: &[u64]) {
        if offsets.is_empty() {
            return;
        }
        let mut map = self.partitions.lock();
        if let Some(state) = map.get_mut(&(stream.to_string(), partition)) {
            for off in offsets {
                state.offset_index.remove(off);
            }
        }
    }

    /// Collect up to `max_count` ascending `(offset, EntityId)` entries within
    /// `[from_offset, max_offset]` from the O(log N) resident offset index.
    pub(crate) fn collect_indexed_offsets_window(
        &self,
        store: &UnifiedStore,
        stream: &str,
        partition: u32,
        from_offset: u64,
        max_offset: u64,
        max_count: usize,
    ) -> Vec<(u64, EntityId)> {
        if max_count == 0 || from_offset > max_offset {
            return Vec::new();
        }
        let mut map = self.partitions.lock();
        let state = Self::ensure_partition_loaded(&mut map, store, stream, partition);
        state
            .offset_index
            .range(from_offset..=max_offset)
            .take(max_count)
            .map(|(&off, &id)| (off, id))
            .collect()
    }

    /// Reserve `count` contiguous 1-based monotonic offsets on `(stream, partition)`
    /// for an autocommit append. Returns an RAII guard that releases the LSO
    /// fence on commit or drop.
    pub(crate) fn reserve_autocommit(
        &self,
        store: &UnifiedStore,
        stream: &str,
        partition: u32,
        count: u64,
    ) -> AutoCommitOffsetGuard<'_> {
        let reservation = self.reserve_inner(store, stream, partition, count);
        AutoCommitOffsetGuard {
            coordinator: self,
            reservation: Some(reservation),
        }
    }

    /// Reserve `count` contiguous 1-based monotonic offsets inside an explicit
    /// transaction bound to `conn_id`. The offsets remain fenced below LSO
    /// until `finalize_tx(conn_id)` (COMMIT) or `discard_tx(conn_id)` (ROLLBACK).
    pub(crate) fn reserve_transactional(
        &self,
        store: &UnifiedStore,
        conn_id: u64,
        scope: &str,
        stream: &str,
        partition: u32,
        count: u64,
    ) -> OffsetReservation {
        let reservation = self.reserve_inner(store, stream, partition, count);
        self.tx_reservations
            .lock()
            .entry(conn_id)
            .or_default()
            .push((reservation.clone(), scope.to_string()));
        reservation
    }

    fn reserve_inner(
        &self,
        store: &UnifiedStore,
        stream: &str,
        partition: u32,
        count: u64,
    ) -> OffsetReservation {
        assert!(count >= 1, "invariant: reservation requires count >= 1");
        let token = self.next_token.fetch_add(1, Ordering::AcqRel);
        let mut map = self.partitions.lock();
        let state = Self::ensure_partition_loaded(&mut map, store, stream, partition);
        let first_offset = state.allocated_tail.saturating_add(1);
        let last_offset = first_offset.saturating_add(count.saturating_sub(1));
        state.allocated_tail = last_offset;
        state.active_uncommitted.insert((first_offset, token));
        OffsetReservation {
            stream: stream.to_string(),
            partition,
            first_offset,
            count,
            token,
        }
    }

    fn complete_reservation(&self, res: &OffsetReservation, committed: bool, scope: &str) {
        let advanced = {
            let mut map = self.partitions.lock();
            if let Some(state) = map.get_mut(&(res.stream.clone(), res.partition)) {
                let before_lso = state.last_stable_offset();
                state
                    .active_uncommitted
                    .remove(&(res.first_offset, res.token));
                if committed {
                    let last = res.last_offset();
                    if last > state.committed_tail {
                        state.committed_tail = last;
                    }
                } else {
                    let last = res.last_offset();
                    for off in res.first_offset..=last {
                        state.offset_index.remove(&off);
                    }
                }
                state.last_stable_offset() > before_lso
            } else {
                false
            }
        };
        if advanced {
            self.wait_registry.notify(scope, &res.stream);
        }
    }

    /// Release a connection's transactional reservations on `COMMIT` (after MVCC
    /// marks the transaction committed!), advancing LSO and waking waiters.
    pub(crate) fn finalize_tx(&self, conn_id: u64) {
        let Some(entries) = self.tx_reservations.lock().remove(&conn_id) else {
            return;
        };
        let mut to_notify: BTreeSet<(String, String)> = BTreeSet::new();
        {
            let mut map = self.partitions.lock();
            for (res, scope) in entries {
                if let Some(state) = map.get_mut(&(res.stream.clone(), res.partition)) {
                    let before_lso = state.last_stable_offset();
                    state
                        .active_uncommitted
                        .remove(&(res.first_offset, res.token));
                    let last = res.last_offset();
                    if last > state.committed_tail {
                        state.committed_tail = last;
                    }
                    if state.last_stable_offset() > before_lso {
                        to_notify.insert((scope, res.stream));
                    }
                }
            }
        }
        for (scope, stream) in to_notify {
            self.wait_registry.notify(&scope, &stream);
        }
    }

    /// Release a connection's transactional reservations on `ROLLBACK` / conflict
    /// abort (after MVCC marks rows aborted), advancing LSO past aborted slots
    /// without exposing rolled-back data.
    pub(crate) fn discard_tx(&self, conn_id: u64) {
        let Some(entries) = self.tx_reservations.lock().remove(&conn_id) else {
            return;
        };
        let mut to_notify: BTreeSet<(String, String)> = BTreeSet::new();
        {
            let mut map = self.partitions.lock();
            for (res, scope) in entries {
                if let Some(state) = map.get_mut(&(res.stream.clone(), res.partition)) {
                    let before_lso = state.last_stable_offset();
                    state
                        .active_uncommitted
                        .remove(&(res.first_offset, res.token));
                    let last = res.last_offset();
                    for off in res.first_offset..=last {
                        state.offset_index.remove(&off);
                    }
                    if state.last_stable_offset() > before_lso {
                        to_notify.insert((scope, res.stream));
                    }
                }
            }
        }
        for (scope, stream) in to_notify {
            self.wait_registry.notify(&scope, &stream);
        }
    }

    /// Current `read_committed` Last Stable Offset (LSO) for `(stream, partition)`.
    /// Readers must never expose committed offsets above this watermark.
    pub(crate) fn last_stable_offset(
        &self,
        store: &UnifiedStore,
        stream: &str,
        partition: u32,
    ) -> u64 {
        let mut map = self.partitions.lock();
        let state = Self::ensure_partition_loaded(&mut map, store, stream, partition);
        state.last_stable_offset()
    }

    /// Current committed tail offset for `(stream, partition)`.
    pub(crate) fn committed_tail(&self, store: &UnifiedStore, stream: &str, partition: u32) -> u64 {
        let mut map = self.partitions.lock();
        let state = Self::ensure_partition_loaded(&mut map, store, stream, partition);
        state.committed_tail
    }

    /// Drop in-memory partition/group state for a dropped or truncated stream.
    pub(crate) fn drop_stream(&self, stream: &str) {
        self.partitions.lock().retain(|(s, _), _| s != stream);
        self.round_robin.lock().remove(stream);
        self.group_members.lock().retain(|(s, _), _| s != stream);
    }

    /// Drop in-memory member leases for a dropped consumer group.
    pub(crate) fn drop_group(&self, stream: &str, group: &str) {
        self.group_members
            .lock()
            .remove(&(stream.to_string(), group.to_string()));
    }

    /// Refresh `consumer`'s heartbeat lease in `(stream, group)` and return the
    /// deterministic subset of partitions `0..partition_count` assigned to it.
    pub(crate) fn heartbeat_and_assign_partitions(
        &self,
        stream: &str,
        group: &str,
        consumer: &str,
        partition_count: u32,
        now_ms: u64,
    ) -> Vec<u32> {
        let mut groups = self.group_members.lock();
        let members = groups
            .entry((stream.to_string(), group.to_string()))
            .or_default();
        members.retain(|_, expires| *expires > now_ms);
        members.insert(
            consumer.to_string(),
            now_ms.saturating_add(CONSUMER_LEASE_TTL_MS_DEFAULT),
        );
        let active: Vec<&String> = members.keys().collect();
        let member_count = active.len().max(1);
        let Some(rank) = active.iter().position(|id| id.as_str() == consumer) else {
            return Vec::new();
        };
        (0..partition_count)
            .filter(|p| (*p as usize) % member_count == rank)
            .collect()
    }

    /// Return current partition owner consumer for `(stream, group, partition)`
    /// if any active consumer holds a live lease.
    pub(crate) fn partition_owner(
        &self,
        stream: &str,
        group: &str,
        partition: u32,
        now_ms: u64,
    ) -> Option<String> {
        let groups = self.group_members.lock();
        let members = groups.get(&(stream.to_string(), group.to_string()))?;
        let active: Vec<&String> = members
            .iter()
            .filter_map(|(id, expires)| (*expires > now_ms).then_some(id))
            .collect();
        if active.is_empty() {
            return None;
        }
        let idx = (partition as usize) % active.len();
        Some(active[idx].clone())
    }
}
