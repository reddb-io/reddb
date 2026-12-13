//! `QueueLifecycle` Module.
//!
//! Owns queue delivery and retirement policy over a narrow `QueueStore`
//! trait: WORK/FANOUT selection, pending locks, ACK/NACK, retries, DLQ,
//! claim, pop, purge, and move. Storage owns persistence; callers own
//! auth/statement framing.
//!
//! `EffectiveScope` / auth checks stay with the Statement frame at the
//! caller; this Module trusts that callers have already authorised.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::runtime::queue_telemetry::QueueTelemetryCounters;
use crate::storage::queue::lifecycle::{
    DeliveryId, DlqTarget, MessageId, PendingDeliveryView, QueueSide, QueueStore, QueueStoreError,
    QueueTxn, Result,
};
use crate::storage::queue::mode::QueueMode;
use reddb_types::Value;

/// Monotonic clock abstraction. The Module reads "now" through this so
/// unit tests can drive lock-expiry transitions without `std::thread::sleep`.
/// Production wiring uses [`SystemClock`].
pub(crate) trait Clock: Send + Sync {
    fn now(&self) -> Instant;
}

/// Production clock — thin wrapper over [`Instant::now`].
pub(crate) struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> Instant {
        Instant::now()
    }
}

/// Lock duration + retry policy. Constructor takes this so the catalog
/// wiring slice can swap the source without touching the Module surface.
///
/// `max_attempts` is *not* a config field — the retry budget lives on
/// each message and is read at decision time via
/// [`QueueStore::read_max_attempts`], so a single queue can carry
/// per-message overrides instead of being capped at one global value.
#[derive(Debug, Clone)]
pub(crate) struct LifecycleConfig {
    pub(crate) lock_duration: Duration,
    /// Destination queue for retired messages. `None` → drop on retire.
    pub(crate) dlq_target: Option<DlqTarget>,
    /// Delivery semantics. WORK reserves each message for exactly one
    /// consumer; FANOUT delivers every message to every group
    /// independently. Caller supplies — sourced from the queue's
    /// `CollectionDescriptor` in the eventual production wiring.
    pub(crate) mode: QueueMode,
}

impl Default for LifecycleConfig {
    fn default() -> Self {
        Self {
            lock_duration: Duration::from_secs(30),
            dlq_target: None,
            mode: QueueMode::Work,
        }
    }
}

/// Internal outcome of a retirement decision. Kept private — the public
/// `nack` surface returns `Result<()>`. Exposed for tests via a tap so
/// slice 10 (observability wiring) can replace the tap with the real
/// Prometheus / AuditLogger emitters without changing this Module.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RetirementOutcome {
    Requeued,
    MovedToDlq(DlqTarget),
    Dropped,
}

/// What `deliver` returns to the caller — opaque handle plus payload.
#[derive(Debug, Clone)]
pub(crate) struct Delivery {
    pub(crate) delivery_id: DeliveryId,
    pub(crate) payload: Value,
}

/// Non-mutating view of a queue message, returned by [`QueueLifecycle::peek`].
/// Carries the per-message retry budget (sourced via
/// [`QueueStore::read_max_attempts`]) so callers don't need a second lookup
/// to build the peek projection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct QueueMessageView {
    pub(crate) message_id: MessageId,
    pub(crate) payload: Value,
    pub(crate) max_attempts: u32,
}

/// Result of a delivering lifecycle method ([`QueueLifecycle::group_read`],
/// [`QueueLifecycle::claim_delivering`]). Carries the opaque
/// `delivery_id` used by ACK/NACK plus the consumer-facing projection:
///
/// - the opaque `delivery_id` that identifies the pending delivery,
/// - the entity `message_id` clients key on (NOT the opaque `delivery_id`),
/// - the `consumer` echoed back (the lifecycle store keys pending by
///   consumer *group*, not consumer, so the value is the caller-supplied
///   consumer threaded straight through — matching the legacy projection),
/// - the `delivery_count` after this delivery's bump.
///
/// Runtime call sites decide which fields to expose on each public surface.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct DeliveredMessage {
    pub(crate) delivery_id: DeliveryId,
    pub(crate) message_id: MessageId,
    pub(crate) payload: Value,
    pub(crate) consumer: String,
    pub(crate) delivery_count: u32,
}

/// Internal carrier for the shared claim loop ([`QueueLifecycle::claim_inner`]):
/// the opaque handle (consumed by the `Vec<DeliveryId>`-returning
/// [`QueueLifecycle::claim`]) alongside the client-shaped projection
/// (consumed by [`QueueLifecycle::claim_delivering`]).
struct ClaimedDelivery {
    delivery_id: DeliveryId,
    message: DeliveredMessage,
}

/// WORK-mode queue lifecycle.
pub(crate) struct QueueLifecycle<S: QueueStore> {
    store: S,
    config: LifecycleConfig,
    clock: Arc<dyn Clock>,
    outcomes: Mutex<Vec<RetirementOutcome>>,
    /// Optional handle to the runtime-shared Prometheus counters.
    /// `None` in lifecycle unit tests so the Module stays free of
    /// runtime-state dependencies; production wiring (slice 12)
    /// will pass `Some(runtime.queue_telemetry_arc())`.
    telemetry: Option<Arc<QueueTelemetryCounters>>,
}

impl<S: QueueStore> QueueLifecycle<S> {
    pub(crate) fn new(store: S, config: LifecycleConfig) -> Self {
        Self::with_clock(store, config, Arc::new(SystemClock))
    }

    /// Same as [`new`], but with a caller-supplied clock. Used by unit
    /// tests exercising lazy lock-expiry reclaim so deadlines can be
    /// crossed without sleeping.
    pub(crate) fn with_clock(store: S, config: LifecycleConfig, clock: Arc<dyn Clock>) -> Self {
        Self {
            store,
            config,
            clock,
            outcomes: Mutex::new(Vec::new()),
            telemetry: None,
        }
    }

    /// Attach the runtime-shared Prometheus counters. Called by the
    /// production wiring (slice 12 of issue #527); lifecycle unit
    /// tests omit it.
    pub(crate) fn with_telemetry(mut self, telemetry: Arc<QueueTelemetryCounters>) -> Self {
        self.telemetry = Some(telemetry);
        self
    }

    /// Reserve up to `count` available messages from `queue` for `group`
    /// and return their opaque delivery handles + payloads. WORK
    /// semantics: each message is reserved for exactly one consumer
    /// (subsequent `deliver` calls skip messages already pending).
    pub(crate) fn deliver(
        &self,
        txn: &QueueTxn,
        queue: &str,
        group: &str,
        count: usize,
    ) -> Result<Vec<Delivery>> {
        if count == 0 {
            return Ok(Vec::new());
        }
        let now = self.clock.now();
        // Lazy reclaim: release any pending row whose lock deadline has
        // already passed before we scan for available messages. No
        // sweeper, no timer — every deliver pays its own reclaim cost.
        // Developer signal only — high-volume routine event, not
        // paging-grade (slice 10 of issue #527).
        tracing::debug!(
            target: "reddb::queue_lifecycle",
            queue = queue,
            group = group,
            "queue lock reclaim sweep"
        );
        self.store.reclaim_expired(txn, queue, now)?;
        let available = self.available_for(queue, group);
        let mut out = Vec::with_capacity(count.min(available.len()));
        for message_id in available {
            if out.len() >= count {
                break;
            }
            if self.ordering_key_blocked(queue, group, message_id) {
                continue;
            }
            let delivery_id = self.store.mark_pending(
                txn,
                queue,
                message_id,
                group,
                "",
                now + self.config.lock_duration,
            )?;
            let payload = self
                .store
                .read_message(queue, message_id)
                .ok_or_else(|| QueueStoreError::UnknownQueue(queue.to_string()))?;
            out.push(Delivery {
                delivery_id,
                payload,
            });
        }
        self.record_delivered_telemetry(queue, group, out.len());
        Ok(out)
    }

    /// Reserve up to `count` available messages for `(group, consumer)`,
    /// bump each one's `delivery_count`, and return the legacy `GROUP READ`
    /// projection (`message_id, delivery_id, payload, consumer, delivery_count`).
    ///
    /// This is the delivering counterpart to [`deliver`]: same
    /// lazy-reclaim-then-reserve flow, but it additionally increments the
    /// per-message attempt counter (WORK) and surfaces the entity
    /// `message_id`, opaque `delivery_id`, echoed `consumer`, and `delivery_count` columns
    /// clients see today, so the eventual call-site flip preserves the
    /// wire shape exactly. Matches the pre-lifecycle `QUEUE READ` shape:
    ///
    /// - WORK: `delivery_count` is the bumped attempt counter; FANOUT:
    ///   each delivery is the group's first, so `delivery_count` is always
    ///   `1` (matching the legacy `if mode == Fanout { 1 } else { increment }`).
    /// - a message whose bump pushes `delivery_count` past
    ///   `read_max_attempts` is routed through retirement (DLQ when
    ///   `LifecycleConfig::dlq_target` is set, else dropped) and is NOT
    ///   returned — and does not consume a `count` slot, exactly as the
    ///   legacy read-path auto-DLQ does.
    ///
    /// [`deliver`]: Self::deliver
    pub(crate) fn group_read(
        &self,
        txn: &QueueTxn,
        queue: &str,
        group: &str,
        consumer: &str,
        count: usize,
    ) -> Result<Vec<DeliveredMessage>> {
        if count == 0 {
            return Ok(Vec::new());
        }
        let now = self.clock.now();
        self.store.reclaim_expired(txn, queue, now)?;
        let available = self.available_for(queue, group);
        let mut out = Vec::with_capacity(count.min(available.len()));
        let mut available = available.into_iter().peekable();
        while out.len() < count {
            let mut selected = Vec::new();
            // Keep ordered-key transitions sequential. Unkeyed deliveries share
            // one WAL publication: up to 256 messages cost one fsync, not 256.
            while selected.len() < (count - out.len()).min(256) {
                let Some(&message_id) = available.peek() else {
                    break;
                };
                let ordering_key = self.store.read_ordering_key(queue, message_id);
                if ordering_key.is_some() && !selected.is_empty() {
                    break;
                }
                available.next();
                if ordering_key
                    .as_deref()
                    .is_some_and(|key| self.store.ordering_key_in_flight(queue, group, key))
                {
                    continue;
                }
                selected.push(message_id);
                if ordering_key.is_some() {
                    break;
                }
            }
            if selected.is_empty() {
                break;
            }
            let deliveries = self.store.mark_pending_many_for_read(
                txn,
                queue,
                &selected,
                group,
                consumer,
                now + self.config.lock_duration,
                self.config.mode == QueueMode::Work,
            )?;
            assert_eq!(
                deliveries.len(),
                selected.len(),
                "one result per reservation"
            );
            for (message_id, (delivery_id, delivery_count)) in selected.into_iter().zip(deliveries)
            {
                let max_attempts = self.store.read_max_attempts(queue, message_id);
                if delivery_count > max_attempts {
                    self.retire_exhausted(txn, &delivery_id, queue, message_id)?;
                    continue;
                }
                let payload = self
                    .store
                    .read_message(queue, message_id)
                    .ok_or_else(|| QueueStoreError::UnknownQueue(queue.to_string()))?;
                out.push(DeliveredMessage {
                    delivery_id,
                    message_id,
                    payload,
                    consumer: consumer.to_string(),
                    delivery_count,
                });
            }
        }
        self.record_delivered_telemetry(queue, group, out.len());
        Ok(out)
    }

    /// Retire `delivery_id` — the message is consumed and will not be
    /// redelivered. Unknown delivery ids surface `UnknownDelivery`.
    pub(crate) fn ack(&self, txn: &QueueTxn, delivery_id: &str) -> Result<()> {
        self.retire(txn, delivery_id)
    }

    /// Refresh a pending delivery's visibility deadline without changing its
    /// attempt count or ownership. A stale handle is an error: callers must
    /// stop processing rather than assume they still own the delivery.
    pub(crate) fn extend(
        &self,
        txn: &QueueTxn,
        delivery_id: &str,
        deadline: Instant,
    ) -> Result<()> {
        self.store
            .refresh_pending_deadline(txn, delivery_id, deadline)
    }

    /// Apply mode-appropriate retirement: WORK consumes the message
    /// (removes from queue + payload); FANOUT retires only the calling
    /// group's pending row and marks the (msg, group) as acked.
    fn retire(&self, txn: &QueueTxn, delivery_id: &str) -> Result<()> {
        match self.config.mode {
            QueueMode::Work => self.store.ack_pending(txn, delivery_id),
            QueueMode::Fanout => self.store.retire_for_group(txn, delivery_id),
        }
    }

    /// Negative-acknowledge `delivery_id`. The Module picks one of
    /// `Requeued | MovedToDlq | Dropped` based on the attempt counter
    /// against `LifecycleConfig::max_attempts` + `dlq_target` and applies
    /// it. Callers never see the decision — observe outcomes via the test
    /// tap.
    pub(crate) fn nack(&self, txn: &QueueTxn, delivery_id: &str) -> Result<RetirementOutcome> {
        self.nack_with_retry_deadline(txn, delivery_id, None)
    }

    pub(crate) fn nack_with_retry_deadline(
        &self,
        txn: &QueueTxn,
        delivery_id: &str,
        retry_deadline: Option<Instant>,
    ) -> Result<RetirementOutcome> {
        let bumped = self.store.bump_attempt(txn, delivery_id)?;
        let max_attempts = self
            .store
            .read_max_attempts(&bumped.queue, bumped.message_id);
        if bumped.attempts >= max_attempts {
            return self.retire_exhausted(txn, delivery_id, &bumped.queue, bumped.message_id);
        }
        if let Some(deadline) = retry_deadline {
            self.store.mark_pending(
                txn,
                &bumped.queue,
                bumped.message_id,
                &bumped.group,
                &bumped.consumer,
                deadline,
            )?;
        } else {
            self.store.release_pending(txn, delivery_id)?;
        }
        self.record(RetirementOutcome::Requeued);
        Ok(RetirementOutcome::Requeued)
    }

    /// Non-mutating peek — returns up to `count` available messages on
    /// `queue` from the left.
    /// Does **not** mark anything pending, does **not** record tombstones,
    /// does **not** bump attempt counters. The `&QueueTxn` parameter is
    /// kept for shape-consistency with the mutating ops (so the bridge
    /// in PRD #598 doesn't need a different call site convention) but
    /// is intentionally unused here.
    pub(crate) fn peek(&self, queue: &str, count: usize, _txn: &QueueTxn) -> Vec<QueueMessageView> {
        if count == 0 {
            return Vec::new();
        }
        let available = self.store.available_messages(queue, QueueSide::Left);
        available
            .into_iter()
            .take(count)
            .filter_map(|message_id| {
                self.store
                    .read_message(queue, message_id)
                    .map(|payload| QueueMessageView {
                        message_id,
                        payload,
                        max_attempts: self.store.read_max_attempts(queue, message_id),
                    })
            })
            .collect()
    }

    /// Non-mutating read — returns the payload backing `delivery_id` if it
    /// is currently held pending. Mirrors the read-shaped portion of
    /// queue delivery without touching pending state or
    /// the attempts counter. Returns `None` for unknown / already-retired
    /// delivery ids.
    pub(crate) fn read(&self, delivery_id: &str, _txn: &QueueTxn) -> Option<Value> {
        self.store.read_pending_payload(delivery_id)
    }

    /// Claim (steal) every pending delivery on `queue` whose lock has
    /// expired beyond `min_idle_ms`.
    ///
    /// - selection criterion is `(now - lock_deadline) >= min_idle_ms`;
    ///   non-expired locks are skipped silently
    /// - each claimed delivery has its lock refreshed (idempotent
    ///   `mark_pending` on the same `(queue, message_id, group)` key) and
    ///   its attempt counter bumped — claim counts as a delivery attempt
    /// - if the bump pushes attempts past `read_max_attempts`, the
    ///   delivery is routed through nack-style retirement (DLQ when
    ///   `LifecycleConfig::dlq_target` is set, else dropped) and is NOT
    ///   returned to the caller
    ///
    /// `new_consumer` is accepted for shape-consistency with the legacy
    /// the legacy `CLAIM` signature; the lifecycle layer
    /// does not track per-consumer identity (the pending row is keyed by
    /// consumer group, not consumer), so the parameter is intentionally
    /// not persisted here.
    pub(crate) fn claim(
        &self,
        queue: &str,
        new_consumer: &str,
        min_idle_ms: u64,
        txn: &QueueTxn,
    ) -> Result<Vec<DeliveryId>> {
        Ok(self
            .claim_inner(queue, new_consumer, min_idle_ms, txn)?
            .into_iter()
            .map(|c| c.delivery_id)
            .collect())
    }

    /// Delivering counterpart to [`claim`]: identical steal-after-min-idle
    /// semantics, but returns delivery-shaped rows with the opaque
    /// `delivery_id` plus the `CLAIM` projection fields. `new_consumer`
    /// is echoed into each returned `consumer` field (the lifecycle store
    /// keys pending by group, not consumer, so the value is threaded
    /// straight through — matching the legacy `CLAIM` projection). The
    /// `delivery_count` is the attempt counter after the claim's bump.
    ///
    /// [`claim`]: Self::claim
    pub(crate) fn claim_delivering(
        &self,
        queue: &str,
        new_consumer: &str,
        min_idle_ms: u64,
        txn: &QueueTxn,
    ) -> Result<Vec<DeliveredMessage>> {
        Ok(self
            .claim_inner(queue, new_consumer, min_idle_ms, txn)?
            .into_iter()
            .map(|c| c.message)
            .collect())
    }

    /// Shared steal-after-min-idle loop powering both [`claim`] (handles
    /// only) and [`claim_delivering`] (full projection). Selects pending
    /// deliveries whose lock has expired beyond `min_idle_ms`, bumps each
    /// attempt counter, retires the over-budget ones (DLQ/drop, not
    /// returned), and refreshes the lock on the survivors.
    ///
    /// [`claim`]: Self::claim
    /// [`claim_delivering`]: Self::claim_delivering
    fn claim_inner(
        &self,
        queue: &str,
        new_consumer: &str,
        min_idle_ms: u64,
        txn: &QueueTxn,
    ) -> Result<Vec<ClaimedDelivery>> {
        let now = self.clock.now();
        let threshold = Duration::from_millis(min_idle_ms);
        let mut candidates: Vec<PendingDeliveryView> = self
            .store
            .pending_deliveries_for_queue(queue)
            .into_iter()
            .filter(|p| p.deadline <= now && now.duration_since(p.deadline) >= threshold)
            .collect();
        // Stable ordering by deadline keeps the oldest delivery first
        // because all rows in a queue share the same lock duration.
        candidates.sort_by_key(|p| p.deadline);

        let mut claimed = Vec::with_capacity(candidates.len());
        for entry in candidates {
            let bumped = self.store.bump_attempt(txn, &entry.delivery_id)?;
            let max_attempts = self
                .store
                .read_max_attempts(&bumped.queue, bumped.message_id);
            if bumped.attempts > max_attempts {
                self.retire_exhausted(txn, &entry.delivery_id, &bumped.queue, bumped.message_id)?;
                continue;
            }
            let payload = self
                .store
                .read_pending_payload(&entry.delivery_id)
                .ok_or_else(|| QueueStoreError::UnknownDelivery(entry.delivery_id.clone()))?;
            // Refresh the lock on the same (queue, message_id, group) key.
            // `mark_pending` is idempotent on that key — it returns the
            // existing delivery_id and refreshes the deadline.
            let new_deadline = now + self.config.lock_duration;
            self.store.mark_pending(
                txn,
                &entry.queue,
                entry.message_id,
                &entry.group,
                new_consumer,
                new_deadline,
            )?;
            claimed.push(ClaimedDelivery {
                delivery_id: entry.delivery_id.clone(),
                message: DeliveredMessage {
                    delivery_id: entry.delivery_id,
                    message_id: entry.message_id,
                    payload,
                    consumer: new_consumer.to_string(),
                    delivery_count: bumped.attempts,
                },
            });
        }
        Ok(claimed)
    }

    /// Route an over-budget pending delivery through retirement: move to the
    /// configured DLQ when `LifecycleConfig::dlq_target` is set, else drop.
    fn retire_exhausted(
        &self,
        txn: &QueueTxn,
        delivery_id: &str,
        queue: &str,
        message_id: MessageId,
    ) -> Result<RetirementOutcome> {
        let outcome = match &self.config.dlq_target {
            Some(target) => {
                let payload = self
                    .store
                    .read_pending_payload(delivery_id)
                    .ok_or_else(|| QueueStoreError::UnknownDelivery(delivery_id.to_string()))?;
                let ordering_key = self.store.read_ordering_key(queue, message_id);
                self.retire(txn, delivery_id)?;
                self.store
                    .enqueue_dlq(txn, target, payload, ordering_key.as_deref())?;
                RetirementOutcome::MovedToDlq(target.clone())
            }
            None => {
                self.retire(txn, delivery_id)?;
                RetirementOutcome::Dropped
            }
        };
        self.record(outcome.clone());
        Ok(outcome)
    }

    fn available_for(&self, queue: &str, group: &str) -> Vec<MessageId> {
        match self.config.mode {
            QueueMode::Work => self.store.available_messages(queue, QueueSide::Left),
            QueueMode::Fanout => {
                self.store
                    .available_messages_for_group(queue, group, QueueSide::Left)
            }
        }
    }

    fn record_delivered_telemetry(&self, queue: &str, group: &str, count: usize) {
        if count > 0 {
            if let Some(telemetry) = self.telemetry.as_ref() {
                telemetry.record_delivered(queue, group, self.config.mode.as_str(), count as u64);
            }
        }
    }

    /// Atomically remove every pending and available message from
    /// `queue`. Records one tombstone per removed message id via
    /// `txn.record_pending_tombstone(...)`, in the same shape
    /// `ack_pending` uses. Returns the count of message ids purged.
    /// Mirrors legacy `QUEUE PURGE` semantics; failure modes
    /// propagate and no partial purge is observable.
    pub(crate) fn purge(&self, queue: &str, txn: &QueueTxn) -> Result<usize> {
        self.store.purge_queue(txn, queue)
    }

    /// Destructive read: pop up to `count` messages from `queue`,
    /// scanning from `side`, retiring each through the MVCC tombstone
    /// path. Returns `(message_id, payload)` pairs in scan order.
    /// Backing operation for `QueueCommand::Pop`.
    pub(crate) fn pop(
        &self,
        queue: &str,
        side: QueueSide,
        count: usize,
        txn: &QueueTxn,
    ) -> Result<Vec<(MessageId, Value)>> {
        self.store.pop_available(txn, queue, side, count)
    }

    /// Retire `(queue, message_id)` through the same MVCC tombstone path
    /// `ack` uses, without going through a pending row.
    pub(crate) fn delete_with_state(
        &self,
        queue: &str,
        message_id: MessageId,
        txn: &QueueTxn,
    ) -> Result<()> {
        self.store.delete_with_state(txn, queue, message_id)
    }

    /// Atomically move up to `count` messages from `source` onto `dest`
    /// (scanning `source` from `side`). Each moved message lands on
    /// `dest` with a fresh `message_id` and is retired on `source` via
    /// the same MVCC tombstone path as `delete_with_state`. Returns the
    /// count actually moved. Lifecycle-side replacement for the inline
    /// MOVE logic in `impl_queue.rs:1017-1053`.
    pub(crate) fn move_between_queues(
        &self,
        source: &str,
        dest: &str,
        side: QueueSide,
        count: usize,
        txn: &QueueTxn,
    ) -> Result<usize> {
        self.store.move_to_queue(txn, source, dest, side, count)
    }

    fn record(&self, outcome: RetirementOutcome) {
        self.outcomes
            .lock()
            .expect("outcomes poisoned")
            .push(outcome);
    }

    fn ordering_key_blocked(&self, queue: &str, group: &str, message_id: MessageId) -> bool {
        self.store
            .read_ordering_key(queue, message_id)
            .is_some_and(|key| self.store.ordering_key_in_flight(queue, group, &key))
    }

    #[cfg(test)]
    pub(crate) fn recorded_outcomes(&self) -> Vec<RetirementOutcome> {
        self.outcomes.lock().expect("outcomes poisoned").clone()
    }

    #[cfg(test)]
    pub(crate) fn store_ref(&self) -> &S {
        &self.store
    }
}

#[cfg(test)]
pub(crate) struct TestClock {
    inner: Mutex<Instant>,
}

#[cfg(test)]
impl TestClock {
    pub(crate) fn new() -> Self {
        Self {
            inner: Mutex::new(Instant::now()),
        }
    }

    pub(crate) fn advance(&self, by: Duration) {
        let mut now = self.inner.lock().expect("clock poisoned");
        *now += by;
    }
}

#[cfg(test)]
impl Clock for TestClock {
    fn now(&self) -> Instant {
        *self.inner.lock().expect("clock poisoned")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::queue::lifecycle::{InMemoryQueueStore, TombstoneRecord};

    fn store_with(messages: &[(MessageId, &str)]) -> InMemoryQueueStore {
        let store = InMemoryQueueStore::new();
        store.seed_queue("q", messages.iter().map(|(id, _)| *id).collect());
        for (id, payload) in messages {
            store.seed_payload("q", *id, Value::text(*payload));
        }
        store
    }

    fn lifecycle(store: InMemoryQueueStore) -> QueueLifecycle<InMemoryQueueStore> {
        QueueLifecycle::new(store, LifecycleConfig::default())
    }

    fn cfg(mode: QueueMode, lock: Duration, dlq: Option<&str>) -> LifecycleConfig {
        LifecycleConfig {
            lock_duration: lock,
            dlq_target: dlq.map(str::to_string),
            mode,
        }
    }

    fn lc_with(
        msgs: &[(MessageId, &str)],
        mode: QueueMode,
        max_attempts: Option<u32>,
        dlq: Option<&str>,
    ) -> QueueLifecycle<InMemoryQueueStore> {
        let store = store_with(msgs);
        if let Some(m) = max_attempts {
            store.seed_max_attempts("q", 1, m);
        }
        QueueLifecycle::new(store, cfg(mode, Duration::from_secs(30), dlq))
    }

    fn lc_clock(
        msgs: &[(MessageId, &str)],
        lock: Duration,
        max_attempts: Option<u32>,
        dlq: Option<&str>,
    ) -> (Arc<TestClock>, QueueLifecycle<InMemoryQueueStore>) {
        let clock = Arc::new(TestClock::new());
        let store = store_with(msgs);
        if let Some(m) = max_attempts {
            store.seed_max_attempts("q", 1, m);
        }
        let lc = QueueLifecycle::with_clock(
            store,
            cfg(QueueMode::Work, lock, dlq),
            clock.clone() as Arc<dyn Clock>,
        );
        (clock, lc)
    }

    fn tombstones(ids: &[MessageId]) -> Vec<TombstoneRecord> {
        ids.iter()
            .map(|&message_id| TombstoneRecord {
                queue: "q".to_string(),
                message_id,
            })
            .collect()
    }

    fn deliver(lc: &QueueLifecycle<InMemoryQueueStore>, group: &str, n: usize) -> Vec<Delivery> {
        lc.deliver(&QueueTxn::new(), "q", group, n)
            .expect("deliver")
    }

    fn gread(
        lc: &QueueLifecycle<InMemoryQueueStore>,
        group: &str,
        consumer: &str,
        n: usize,
    ) -> Vec<DeliveredMessage> {
        lc.group_read(&QueueTxn::new(), "q", group, consumer, n)
            .expect("group_read")
    }

    #[test]
    fn work_deliver_basics_and_edge_cases() {
        let lc = lifecycle(store_with(&[(1, "first"), (2, "second")]));
        assert!(deliver(&lc, "workers", 0).is_empty());
        let a = deliver(&lc, "workers", 1);
        assert_eq!(a.len(), 1);
        assert_eq!(a[0].payload, Value::text("first"));
        assert!(!a[0].delivery_id.is_empty());
        let b = deliver(&lc, "workers", 1);
        assert_eq!(b.len(), 1);
        assert_ne!(a[0].delivery_id, b[0].delivery_id);
        assert_ne!(a[0].payload, b[0].payload);
        assert_eq!(b[0].payload, Value::text("second"));
        assert!(deliver(&lc, "workers", 1).is_empty());

        let lc2 = lifecycle(store_with(&[(1, "a"), (2, "b")]));
        let all = deliver(&lc2, "workers", 10);
        assert_eq!(all.len(), 2);
        assert_eq!(all[0].payload, Value::text("a"));
        assert_eq!(all[1].payload, Value::text("b"));
        assert_ne!(all[0].delivery_id, all[1].delivery_id);

        let empty = lifecycle(InMemoryQueueStore::new());
        assert!(empty
            .deliver(&QueueTxn::new(), "missing", "workers", 5)
            .expect("deliver")
            .is_empty());
    }

    #[test]
    fn work_ordering_key_skip_scan_blocks_same_key_only_for_group() {
        let store = store_with(&[(1, "first-a"), (2, "second-a"), (3, "first-b")]);
        for (id, key) in [(1, "a"), (2, "a"), (3, "b")] {
            store.seed_ordering_key("q", id, key);
        }
        let lc = lifecycle(store);

        let first = gread(&lc, "workers", "alice", 1);
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].payload, Value::text("first-a"));

        let second = gread(&lc, "workers", "bob", 2);
        assert_eq!(second.len(), 1);
        assert_eq!(second[0].payload, Value::text("first-b"));

        lc.ack(&QueueTxn::new(), &first[0].delivery_id)
            .expect("ack first key");
        let unblocked = gread(&lc, "workers", "carol", 1);
        assert_eq!(unblocked.len(), 1);
        assert_eq!(unblocked[0].payload, Value::text("second-a"));
    }

    #[test]
    fn delayed_nack_and_claim_refresh_keep_ordering_key_blocked() {
        let clock = Arc::new(TestClock::new());
        let store = store_with(&[(1, "first-a"), (2, "second-a")]);
        for id in [1, 2] {
            store.seed_ordering_key("q", id, "a");
        }
        store.seed_max_attempts("q", 1, 5);
        let lc = QueueLifecycle::with_clock(store, LifecycleConfig::default(), clock.clone());

        let first = gread(&lc, "workers", "alice", 1);
        assert_eq!(first[0].payload, Value::text("first-a"));
        lc.nack_with_retry_deadline(
            &QueueTxn::new(),
            &first[0].delivery_id,
            Some(clock.now() + Duration::from_millis(100)),
        )
        .expect("delayed nack");
        assert!(
            gread(&lc, "workers", "bob", 1).is_empty(),
            "later same-key message must not overtake delayed retry"
        );
        clock.advance(Duration::from_millis(101));
        let retry = gread(&lc, "workers", "carol", 1);
        assert_eq!(retry.len(), 1);
        assert_eq!(retry[0].payload, Value::text("first-a"));

        let clock = Arc::new(TestClock::new());
        let store = store_with(&[(1, "first-a"), (2, "second-a")]);
        for id in [1, 2] {
            store.seed_ordering_key("q", id, "a");
        }
        store.seed_max_attempts("q", 1, 5);
        let lc = QueueLifecycle::with_clock(
            store,
            cfg(QueueMode::Work, Duration::from_millis(100), None),
            clock.clone(),
        );
        assert_eq!(gread(&lc, "workers", "alice", 1).len(), 1);
        clock.advance(Duration::from_millis(150));
        let claimed = lc
            .claim_delivering("q", "bob", 0, &QueueTxn::new())
            .expect("claim expired");
        assert_eq!(claimed.len(), 1);
        assert_eq!(claimed[0].payload, Value::text("first-a"));
        assert!(
            gread(&lc, "workers", "carol", 1).is_empty(),
            "claimed delivery must keep same-key successor blocked"
        );
    }

    #[test]
    fn fanout_ordering_keys_are_scoped_per_group() {
        let store = store_with(&[(1, "first"), (2, "second")]);
        store.seed_ordering_key("q", 1, "same");
        store.seed_ordering_key("q", 2, "same");
        let lc = QueueLifecycle::new(store, cfg(QueueMode::Fanout, Duration::from_secs(30), None));

        assert_eq!(
            gread(&lc, "_fanout_alice", "alice", 1)[0].payload,
            Value::text("first")
        );
        assert_eq!(
            gread(&lc, "_fanout_bob", "bob", 1)[0].payload,
            Value::text("first")
        );
        assert!(gread(&lc, "_fanout_alice", "alice", 1).is_empty());
    }

    #[test]
    fn ack_retires_message_and_rejects_unknown_id() {
        let lc = lifecycle(store_with(&[(1, "first")]));
        let id = deliver(&lc, "workers", 1)[0].delivery_id.clone();
        lc.ack(&QueueTxn::new(), &id).expect("ack");
        assert!(
            deliver(&lc, "workers", 1).is_empty(),
            "acked message must not redeliver"
        );

        let err = lifecycle(InMemoryQueueStore::new())
            .ack(&QueueTxn::new(), "does-not-exist")
            .unwrap_err();
        assert!(matches!(err, QueueStoreError::UnknownDelivery(_)));
    }

    #[test]
    fn work_nack_requeues_drops_dlqs_and_preserves_attempts() {
        let lc = lc_with(&[(1, "payload")], QueueMode::Work, Some(3), None);
        let first = deliver(&lc, "workers", 1);
        lc.nack(&QueueTxn::new(), &first[0].delivery_id)
            .expect("nack-1");
        let second = deliver(&lc, "workers", 1);
        assert_eq!(second.len(), 1);
        assert_eq!(second[0].payload, Value::text("payload"));
        assert_ne!(second[0].delivery_id, first[0].delivery_id);
        assert_eq!(lc.recorded_outcomes(), vec![RetirementOutcome::Requeued]);

        let lc = lc_with(&[(1, "payload")], QueueMode::Work, Some(3), None);
        for _ in 0..3 {
            let d = deliver(&lc, "workers", 1);
            lc.nack(&QueueTxn::new(), &d[0].delivery_id).expect("nack");
        }
        assert_eq!(
            lc.recorded_outcomes(),
            vec![
                RetirementOutcome::Requeued,
                RetirementOutcome::Requeued,
                RetirementOutcome::Dropped
            ]
        );
        assert!(deliver(&lc, "workers", 1).is_empty());

        let lc = lc_with(
            &[(1, "orders/42")],
            QueueMode::Work,
            Some(2),
            Some("orders.dlq"),
        );
        for _ in 0..2 {
            let d = deliver(&lc, "workers", 1);
            lc.nack(&QueueTxn::new(), &d[0].delivery_id).expect("nack");
        }
        assert_eq!(
            lc.recorded_outcomes(),
            vec![
                RetirementOutcome::Requeued,
                RetirementOutcome::MovedToDlq("orders.dlq".into())
            ]
        );
        let dlq = lc.store.dlq_snapshot();
        assert_eq!(dlq.len(), 1);
        assert_eq!(dlq[0].target, "orders.dlq");
        assert_eq!(dlq[0].original, Value::text("orders/42"));
        assert!(deliver(&lc, "workers", 1).is_empty());

        let lc = lc_with(&[(1, "ephemeral")], QueueMode::Work, Some(1), None);
        let d = deliver(&lc, "workers", 1);
        lc.nack(&QueueTxn::new(), &d[0].delivery_id).expect("nack");
        assert_eq!(lc.recorded_outcomes(), vec![RetirementOutcome::Dropped]);
        assert!(lc.store.dlq_snapshot().is_empty());
        assert!(deliver(&lc, "workers", 1).is_empty());

        let lc = lc_with(&[(1, "p")], QueueMode::Work, Some(3), Some("dlq"));
        let mut ids = Vec::new();
        for _ in 0..3 {
            let d = deliver(&lc, "workers", 1);
            assert_eq!(d.len(), 1);
            ids.push(d[0].delivery_id.clone());
            lc.nack(&QueueTxn::new(), &d[0].delivery_id).expect("nack");
        }
        assert_ne!(ids[0], ids[1]);
        assert_ne!(ids[1], ids[2]);
        assert_eq!(
            lc.recorded_outcomes(),
            vec![
                RetirementOutcome::Requeued,
                RetirementOutcome::Requeued,
                RetirementOutcome::MovedToDlq("dlq".into()),
            ]
        );
        assert_eq!(lc.store.dlq_snapshot().len(), 1);

        let lc = lc_with(&[], QueueMode::Work, Some(3), None);
        assert!(matches!(
            lc.nack(&QueueTxn::new(), "nope").unwrap_err(),
            QueueStoreError::UnknownDelivery(_)
        ));
        assert!(lc.recorded_outcomes().is_empty());
    }

    #[test]
    fn fanout_groups_deliver_ack_and_nack_independently() {
        let lc = lc_with(&[(1, "x"), (2, "y")], QueueMode::Fanout, None, None);
        let a = deliver(&lc, "subs.a", 2);
        let b = deliver(&lc, "subs.b", 2);
        assert_eq!(a.len(), 2);
        assert_eq!(b.len(), 2);
        assert_ne!(a[0].delivery_id, b[0].delivery_id);
        let payloads = |ds: &[Delivery]| ds.iter().map(|d| d.payload.clone()).collect::<Vec<_>>();
        assert_eq!(payloads(&a), payloads(&b));

        let lc = lc_with(&[(1, "shared")], QueueMode::Fanout, None, None);
        let a = deliver(&lc, "subs.a", 1);
        let b = deliver(&lc, "subs.b", 1);
        lc.ack(&QueueTxn::new(), &a[0].delivery_id).expect("ack a");
        assert!(deliver(&lc, "subs.a", 1).is_empty());
        lc.ack(&QueueTxn::new(), &b[0].delivery_id)
            .expect("ack b still valid");

        let lc = lc_with(&[(1, "shared")], QueueMode::Fanout, Some(3), None);
        let a = deliver(&lc, "subs.a", 1);
        let b = deliver(&lc, "subs.b", 1);
        lc.nack(&QueueTxn::new(), &a[0].delivery_id)
            .expect("nack a");
        assert_eq!(lc.recorded_outcomes(), vec![RetirementOutcome::Requeued]);
        let a2 = deliver(&lc, "subs.a", 1);
        assert_eq!(a2.len(), 1);
        assert_eq!(a2[0].payload, Value::text("shared"));
        lc.ack(&QueueTxn::new(), &b[0].delivery_id)
            .expect("ack b's original delivery_id");

        for (dlq_target, payload, expected) in [
            (
                Some("orders.dlq"),
                "orders/42",
                RetirementOutcome::MovedToDlq("orders.dlq".into()),
            ),
            (None, "p", RetirementOutcome::Dropped),
        ] {
            let lc = lc_with(&[(1, payload)], QueueMode::Fanout, Some(1), dlq_target);
            let a = deliver(&lc, "subs.a", 1);
            lc.nack(&QueueTxn::new(), &a[0].delivery_id)
                .expect("nack a");
            assert_eq!(lc.recorded_outcomes(), vec![expected]);
            let dlq = lc.store.dlq_snapshot();
            assert_eq!(dlq.len(), usize::from(dlq_target.is_some()));
            if dlq_target.is_some() {
                assert_eq!(dlq[0].original, Value::text(payload));
            }
            assert!(deliver(&lc, "subs.a", 1).is_empty());
            let b = deliver(&lc, "subs.b", 1);
            assert_eq!(b.len(), 1);
            assert_eq!(b[0].payload, Value::text(payload));
        }
    }

    #[test]
    fn expired_pending_reclaims_lazily_and_survives_module_recreation() {
        let (clock, lc) = lc_clock(&[(1, "only")], Duration::from_millis(100), None, None);
        let first = deliver(&lc, "workers", 1);
        assert_eq!(first[0].payload, Value::text("only"));
        clock.advance(Duration::from_millis(50));
        assert!(deliver(&lc, "workers", 1).is_empty(), "lock still held");
        clock.advance(Duration::from_millis(60));
        let second = deliver(&lc, "workers", 1);
        assert_eq!(second.len(), 1);
        assert_eq!(second[0].payload, Value::text("only"));
        assert_ne!(second[0].delivery_id, first[0].delivery_id);

        let clock = Arc::new(TestClock::new());
        let store = store_with(&[(1, "in-flight")]);
        let make = || {
            QueueLifecycle::with_clock(
                store.clone(),
                cfg(QueueMode::Work, Duration::from_secs(30), None),
                clock.clone(),
            )
        };
        let orig_id = deliver(&make(), "workers", 1)[0].delivery_id.clone();
        clock.advance(Duration::from_secs(5));
        let lc2 = make();
        assert!(
            deliver(&lc2, "workers", 1).is_empty(),
            "pending row must survive Module recreation"
        );
        lc2.ack(&QueueTxn::new(), &orig_id)
            .expect("original delivery still ackable");
    }

    #[test]
    fn peek_and_read_are_non_mutating_and_respect_state() {
        let lc = lifecycle(store_with(&[(1, "a"), (2, "b"), (3, "c")]));
        let t = QueueTxn::new();
        let view = lc.peek("q", 2, &t);
        assert_eq!(view.len(), 2);
        assert_eq!(
            (view[0].message_id, &view[0].payload),
            (1, &Value::text("a"))
        );
        assert_eq!(
            (view[1].message_id, &view[1].payload),
            (2, &Value::text("b"))
        );
        assert!(t.recorded_tombstones().is_empty());
        assert!(lc.peek("q", 0, &t).is_empty());
        assert_eq!(lc.peek("q", 10, &t).len(), 3);
        let first = deliver(&lc, "workers", 1);
        assert_eq!(first[0].payload, Value::text("a"));
        let ids: Vec<_> = lc.peek("q", 5, &t).iter().map(|v| v.message_id).collect();
        assert_eq!(ids, vec![2, 3]);
        assert!(lifecycle(InMemoryQueueStore::new())
            .peek("missing", 5, &t)
            .is_empty());

        let store = store_with(&[(1, "a"), (2, "b")]);
        store.seed_max_attempts("q", 1, 7);
        let view = lifecycle(store).peek("q", 2, &QueueTxn::new());
        assert_eq!((view[0].message_id, view[0].max_attempts), (1, 7));
        assert_eq!((view[1].message_id, view[1].max_attempts), (2, 3));

        let lc = lc_with(&[(1, "x"), (2, "y")], QueueMode::Fanout, None, None);
        let view = lc.peek("q", 5, &QueueTxn::new());
        assert_eq!(view.len(), 2);
        assert_eq!(view[0].payload, Value::text("x"));
        assert_eq!(view[1].payload, Value::text("y"));
        assert_eq!(deliver(&lc, "subs.a", 2).len(), 2);
        assert_eq!(deliver(&lc, "subs.b", 2).len(), 2);

        let lc = lifecycle(store_with(&[(1, "payload-1")]));
        let t = QueueTxn::new();
        let id = lc.deliver(&t, "q", "workers", 1).expect("deliver")[0]
            .delivery_id
            .clone();
        let deadline_before = lc.store_ref().read_lock_deadline(&id);
        assert_eq!(lc.read(&id, &t), Some(Value::text("payload-1")));
        assert_eq!(lc.store_ref().read_lock_deadline(&id), deadline_before);
        assert!(t.recorded_tombstones().is_empty());
        assert!(lc.read("does-not-exist", &t).is_none());
        lc.ack(&t, &id).expect("delivery still ackable after read");
        assert!(
            lc.read(&id, &QueueTxn::new()).is_none(),
            "retired delivery must not be readable"
        );
    }

    #[test]
    fn purge_removes_available_and_pending_and_dedups_fanout_tombstones() {
        let t = QueueTxn::new();
        assert_eq!(
            lifecycle(InMemoryQueueStore::new())
                .purge("missing", &t)
                .expect("purge"),
            0
        );
        assert!(t.recorded_tombstones().is_empty());

        let lc = lifecycle(store_with(&[(1, "a"), (2, "b"), (3, "c")]));
        let t = QueueTxn::new();
        assert_eq!(lc.purge("q", &t).expect("purge"), 3);
        assert!(lc
            .store_ref()
            .available_messages("q", QueueSide::Left)
            .is_empty());
        for id in [1, 2, 3] {
            assert!(lc.store_ref().read_message("q", id).is_none());
        }
        assert_eq!(t.recorded_tombstones(), tombstones(&[1, 2, 3]));

        let lc = lifecycle(store_with(&[(1, "first"), (2, "second")]));
        let pending_id = deliver(&lc, "workers", 1)[0].delivery_id.clone();
        let t = QueueTxn::new();
        assert_eq!(lc.purge("q", &t).expect("purge"), 2);
        assert!(lc.store_ref().read_lock_deadline(&pending_id).is_none());
        assert_eq!(t.recorded_tombstones(), tombstones(&[1, 2]));
        let t2 = QueueTxn::new();
        assert_eq!(lc.purge("q", &t2).expect("re-purge"), 0);
        assert!(t2.recorded_tombstones().is_empty());

        let lc = lc_with(
            &[(1, "shared"), (2, "other")],
            QueueMode::Fanout,
            None,
            None,
        );
        let _ = deliver(&lc, "subs.a", 2);
        let _ = deliver(&lc, "subs.b", 2);
        let t = QueueTxn::new();
        assert_eq!(lc.purge("q", &t).expect("purge"), 2);
        assert_eq!(t.recorded_tombstones(), tombstones(&[1, 2]));
        assert!(deliver(&lc, "subs.a", 5).is_empty());
        assert!(deliver(&lc, "subs.b", 5).is_empty());
    }

    #[test]
    fn claim_and_claim_delivering_enforce_idle_budget_and_dlq() {
        let lc = lifecycle(store_with(&[(1, "a")]));
        assert!(lc
            .claim("q", "consumer-x", 0, &QueueTxn::new())
            .expect("claim")
            .is_empty());
        assert!(lc
            .claim("missing", "c", 0, &QueueTxn::new())
            .expect("claim")
            .is_empty());

        let (clock, lc) = lc_clock(&[(1, "payload")], Duration::from_secs(30), None, None);
        let id = deliver(&lc, "workers", 1)[0].delivery_id.clone();
        let orig_deadline = lc.store_ref().read_lock_deadline(&id);
        clock.advance(Duration::from_secs(5));
        assert!(lc
            .claim("q", "consumer-x", 0, &QueueTxn::new())
            .expect("claim")
            .is_empty());
        assert!(lc
            .claim_delivering("q", "x", 0, &QueueTxn::new())
            .expect("claim_delivering")
            .is_empty());
        assert_eq!(lc.store_ref().read_lock_deadline(&id), orig_deadline);

        let (clock, lc) = lc_clock(
            &[(1, "payload")],
            Duration::from_millis(100),
            Some(10),
            None,
        );
        let id = deliver(&lc, "workers", 1)[0].delivery_id.clone();
        let pre = lc
            .store_ref()
            .read_lock_deadline(&id)
            .expect("pre-deadline");
        clock.advance(Duration::from_millis(500));
        let t = QueueTxn::new();
        assert_eq!(
            lc.claim("q", "consumer-x", 100, &t).expect("claim"),
            vec![id.clone()]
        );
        assert!(lc.store_ref().read_lock_deadline(&id).expect("post") > pre);
        assert!(t.recorded_tombstones().is_empty());

        let (clock, lc) = lc_clock(
            &[(1, "payload")],
            Duration::from_millis(100),
            Some(10),
            None,
        );
        let _ = deliver(&lc, "workers", 1);
        clock.advance(Duration::from_millis(500));
        let claimed = lc
            .claim_delivering("q", "consumer-z", 100, &QueueTxn::new())
            .expect("claim_delivering");
        assert_eq!(claimed.len(), 1);
        assert!(!claimed[0].delivery_id.is_empty());
        assert_eq!(
            claimed[0],
            DeliveredMessage {
                delivery_id: claimed[0].delivery_id.clone(),
                message_id: 1,
                payload: Value::text("payload"),
                consumer: "consumer-z".into(),
                delivery_count: 1,
            }
        );

        for (dlq_target, expected) in [
            (None, RetirementOutcome::Dropped),
            (Some("q.dlq"), RetirementOutcome::MovedToDlq("q.dlq".into())),
        ] {
            let (clock, lc) = lc_clock(
                &[(1, "payload")],
                Duration::from_millis(100),
                Some(1),
                dlq_target,
            );
            let id = deliver(&lc, "workers", 1)[0].delivery_id.clone();
            clock.advance(Duration::from_millis(500));
            assert_eq!(
                lc.claim("q", "consumer-x", 100, &QueueTxn::new())
                    .expect("c1"),
                vec![id.clone()]
            );
            clock.advance(Duration::from_millis(500));
            let t = QueueTxn::new();
            assert!(lc.claim("q", "consumer-y", 100, &t).expect("c2").is_empty());
            assert!(lc.store_ref().read_lock_deadline(&id).is_none());
            assert_eq!(lc.recorded_outcomes(), vec![expected]);
            assert_eq!(t.recorded_tombstones().len(), 1);
            let dlq = lc.store_ref().dlq_snapshot();
            assert_eq!(dlq.len(), usize::from(dlq_target.is_some()));
            if let Some(target) = dlq_target {
                assert_eq!(dlq[0].target, target);
                assert_eq!(dlq[0].original, Value::text("payload"));
            }
        }

        let (clock, lc) = lc_clock(&[(1, "payload")], Duration::from_millis(100), Some(1), None);
        let _ = deliver(&lc, "workers", 1);
        clock.advance(Duration::from_millis(500));
        let c1 = lc
            .claim_delivering("q", "cx", 100, &QueueTxn::new())
            .expect("c1");
        assert_eq!((c1.len(), c1[0].delivery_count), (1, 1));
        clock.advance(Duration::from_millis(500));
        assert!(lc
            .claim_delivering("q", "cy", 100, &QueueTxn::new())
            .expect("c2")
            .is_empty());
        assert_eq!(lc.recorded_outcomes(), vec![RetirementOutcome::Dropped]);

        let (clock, lc) = lc_clock(
            &[(1, "a"), (2, "b")],
            Duration::from_millis(100),
            None,
            None,
        );
        assert_eq!(deliver(&lc, "workers", 2).len(), 2);
        clock.advance(Duration::from_millis(150));
        assert!(lc
            .claim("q", "consumer-x", 200, &QueueTxn::new())
            .expect("strict")
            .is_empty());
        assert_eq!(
            lc.claim("q", "consumer-x", 0, &QueueTxn::new())
                .expect("loose")
                .len(),
            2
        );
    }

    #[test]
    fn group_read_projection_redelivery_fanout_and_auto_dlq() {
        let lc = lifecycle(store_with(&[(1, "first"), (2, "second")]));
        let got = gread(&lc, "workers", "consumer-1", 2);
        assert_eq!(got.len(), 2);
        assert!(!got[0].delivery_id.is_empty() && !got[1].delivery_id.is_empty());
        assert_ne!(got[0].delivery_id, got[1].delivery_id);
        assert_eq!(
            got[0],
            DeliveredMessage {
                delivery_id: got[0].delivery_id.clone(),
                message_id: 1,
                payload: Value::text("first"),
                consumer: "consumer-1".into(),
                delivery_count: 1,
            }
        );
        assert_eq!(
            got[1],
            DeliveredMessage {
                delivery_id: got[1].delivery_id.clone(),
                message_id: 2,
                payload: Value::text("second"),
                consumer: "consumer-1".into(),
                delivery_count: 1,
            }
        );

        let lc7 = lifecycle(store_with(&[(7, "payload")]));
        assert_eq!(gread(&lc7, "workers", "c", 1)[0].message_id, 7);
        assert!(gread(&lc7, "workers", "c", 0).is_empty());
        assert!(lifecycle(InMemoryQueueStore::new())
            .group_read(&QueueTxn::new(), "missing", "workers", "c", 5)
            .expect("missing")
            .is_empty());

        let (clock, lc) = lc_clock(&[(1, "only")], Duration::from_millis(100), None, None);
        assert_eq!(gread(&lc, "workers", "c1", 1)[0].delivery_count, 1);
        clock.advance(Duration::from_millis(150));
        let second = gread(&lc, "workers", "c2", 1);
        assert_eq!(
            (
                second[0].message_id,
                second[0].consumer.as_str(),
                second[0].delivery_count
            ),
            (1, "c2", 2)
        );

        let lc = lc_with(&[(1, "shared")], QueueMode::Fanout, None, None);
        let a = gread(&lc, "subs.a", "c-a", 1);
        let b = gread(&lc, "subs.b", "c-b", 1);
        assert_eq!(
            (a[0].message_id, a[0].consumer.as_str(), a[0].delivery_count),
            (1, "c-a", 1)
        );
        assert_eq!(
            (b[0].message_id, b[0].consumer.as_str(), b[0].delivery_count),
            (1, "c-b", 1)
        );

        let (clock, lc) = lc_clock(
            &[(1, "doomed")],
            Duration::from_millis(100),
            Some(1),
            Some("q.dlq"),
        );
        assert_eq!(gread(&lc, "workers", "c", 1)[0].delivery_count, 1);
        clock.advance(Duration::from_millis(150));
        assert!(gread(&lc, "workers", "c", 1).is_empty());
        assert_eq!(
            lc.recorded_outcomes(),
            vec![RetirementOutcome::MovedToDlq("q.dlq".into())]
        );
        let dlq = lc.store_ref().dlq_snapshot();
        assert_eq!(dlq.len(), 1);
        assert_eq!(dlq[0].original, Value::text("doomed"));
    }
}
