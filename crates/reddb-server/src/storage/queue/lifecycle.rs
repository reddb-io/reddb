use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Instant;

use reddb_types::Value;

pub(crate) type QueueId = String;

pub(crate) type MessageId = u64;

pub(crate) type ConsumerGroupId = String;

pub(crate) type DeliveryId = String;

pub(crate) type DlqTarget = String;

pub(crate) use super::deque::QueueSide;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum QueueStoreError {
    UnknownDelivery(DeliveryId),
    UnknownQueue(QueueId),
    Conflict(String),
    NotRecorded,
}

impl std::fmt::Display for QueueStoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::UnknownDelivery(id) => write!(f, "unknown delivery {id}"),
            Self::UnknownQueue(q) => write!(f, "unknown queue {q}"),
            Self::Conflict(message) => write!(f, "serialization conflict: {message}"),
            Self::NotRecorded => write!(f, "the record for the replicas could not be stored"),
        }
    }
}

impl std::error::Error for QueueStoreError {}

pub(crate) type Result<T> = std::result::Result<T, QueueStoreError>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TombstoneRecord {
    pub(crate) queue: QueueId,
    pub(crate) message_id: MessageId,
}

pub(crate) trait QueueTxnContext: Send + Sync {
    fn retire_message(&self, queue: &str, message_id: MessageId) -> Result<()>;
}

pub(crate) struct QueueTxn {
    tombstones: Mutex<Vec<TombstoneRecord>>,
    context: Option<Arc<dyn QueueTxnContext>>,
}

impl QueueTxn {
    pub(crate) fn new() -> Self {
        Self {
            tombstones: Mutex::new(Vec::new()),
            context: None,
        }
    }

    pub(crate) fn with_context(context: Arc<dyn QueueTxnContext>) -> Self {
        Self {
            tombstones: Mutex::new(Vec::new()),
            context: Some(context),
        }
    }

    pub(crate) fn has_context(&self) -> bool {
        self.context.is_some()
    }

    pub(crate) fn record_pending_tombstone(
        &self,
        queue: &str,
        message_id: MessageId,
    ) -> Result<()> {
        self.tombstones
            .lock()
            .expect("queue txn poisoned")
            .push(TombstoneRecord {
                queue: queue.to_string(),
                message_id,
            });
        match &self.context {
            Some(context) => context.retire_message(queue, message_id),
            None => Ok(()),
        }
    }

    pub(crate) fn recorded_tombstones(&self) -> Vec<TombstoneRecord> {
        self.tombstones.lock().expect("queue txn poisoned").clone()
    }
}

impl Default for QueueTxn {
    fn default() -> Self {
        Self::new()
    }
}

pub(crate) trait QueueStore {
    fn available_messages(&self, queue: &str, side: QueueSide) -> Vec<MessageId>;

    fn admits(&self, _queue: &str, _message_id: MessageId) -> bool {
        true
    }

    fn find_pending_by_key(
        &self,
        queue: &str,
        message_id: MessageId,
        group: &str,
    ) -> Option<DeliveryId>;

    fn mark_pending(
        &self,
        txn: &QueueTxn,
        queue: &str,
        message_id: MessageId,
        group: &str,
        consumer: &str,
        deadline: Instant,
    ) -> Result<DeliveryId>;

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
        let delivery = self.mark_pending(txn, queue, message_id, group, consumer, deadline)?;
        let attempts = if count_attempt {
            self.bump_attempt(txn, &delivery)?.attempts
        } else {
            1
        };
        Ok((delivery, attempts))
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
        message_ids
            .iter()
            .map(|&id| {
                self.mark_pending_for_read(txn, queue, id, group, consumer, deadline, count_attempt)
            })
            .collect()
    }

    fn release_pending(&self, txn: &QueueTxn, delivery_id: &str) -> Result<()>;

    fn ack_pending(&self, txn: &QueueTxn, delivery_id: &str) -> Result<()>;

    fn retire_for_group(&self, txn: &QueueTxn, delivery_id: &str) -> Result<()>;

    fn available_messages_for_group(
        &self,
        queue: &str,
        group: &str,
        side: QueueSide,
    ) -> Vec<MessageId>;

    fn bump_attempt(&self, txn: &QueueTxn, delivery_id: &str) -> Result<BumpedAttempt>;

    fn release_failed(&self, txn: &QueueTxn, delivery_id: &str) -> Result<()> {
        self.bump_attempt(txn, delivery_id)?;
        self.release_pending(txn, delivery_id)
    }

    fn read_pending_attempt(&self, delivery_id: &str) -> Result<BumpedAttempt>;

    fn refresh_pending_deadline(
        &self,
        txn: &QueueTxn,
        delivery_id: &str,
        deadline: Instant,
    ) -> Result<()>;

    fn read_max_attempts(&self, queue: &str, message_id: MessageId) -> u32;

    fn promote_dlq(
        &self,
        txn: &QueueTxn,
        delivery_id: &str,
        fanout: bool,
        dlq_target: &str,
    ) -> Result<()>;

    fn enqueue_dlq(
        &self,
        txn: &QueueTxn,
        dlq_target: &str,
        original: Value,
        ordering_key: Option<&str>,
    ) -> Result<()>;

    fn read_lock_deadline(&self, delivery_id: &str) -> Option<Instant>;

    fn read_message(&self, queue: &str, message_id: MessageId) -> Option<Value>;

    fn read_ordering_key(&self, queue: &str, message_id: MessageId) -> Option<String>;

    fn ordering_key_in_flight(&self, queue: &str, group: &str, ordering_key: &str) -> bool;

    fn read_pending_payload(&self, delivery_id: &str) -> Option<Value>;

    fn reclaim_expired(&self, txn: &QueueTxn, queue: &str, now: Instant) -> Result<()>;

    fn purge_queue(&self, txn: &QueueTxn, queue: &str) -> Result<usize>;

    fn pending_deliveries_for_queue(&self, queue: &str) -> Vec<PendingDeliveryView>;

    fn pop_available(
        &self,
        txn: &QueueTxn,
        queue: &str,
        side: QueueSide,
        count: usize,
    ) -> Result<Vec<(MessageId, Value)>>;

    fn delete_with_state(&self, txn: &QueueTxn, queue: &str, message_id: MessageId) -> Result<()>;

    fn move_to_queue(
        &self,
        txn: &QueueTxn,
        source: &str,
        dest: &str,
        side: QueueSide,
        count: usize,
    ) -> Result<usize>;

    fn reclaim_expired_dedup(&self, txn: &QueueTxn, queue: &str, now_ns: u64) -> Result<usize>;

    fn find_dedup(&self, queue: &str, dedup_key: &str, now_ns: u64) -> Result<Option<MessageId>>;

    fn record_dedup(
        &self,
        txn: &QueueTxn,
        queue: &str,
        dedup_key: &str,
        message_id: MessageId,
        expires_at_ns: u64,
    ) -> Result<()>;
}

#[derive(Debug, Clone)]
pub(crate) struct PendingDeliveryView {
    pub(crate) delivery_id: DeliveryId,
    pub(crate) queue: QueueId,
    pub(crate) message_id: MessageId,
    pub(crate) group: ConsumerGroupId,
    pub(crate) deadline: Instant,
}

#[derive(Debug, Clone)]
struct PendingDelivery {
    queue: QueueId,
    message_id: MessageId,
    group: ConsumerGroupId,
    consumer: String,
    deadline: Instant,
    attempts: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct BumpedAttempt {
    pub(crate) attempts: u32,
    pub(crate) queue: QueueId,
    pub(crate) message_id: MessageId,
    pub(crate) group: ConsumerGroupId,
    pub(crate) consumer: String,
}

pub(crate) const DEFAULT_READ_MAX_ATTEMPTS: u32 = 3;

#[derive(Debug, Clone)]
pub(crate) struct DlqRecord {
    pub target: DlqTarget,
    pub original: Value,
    pub ordering_key: Option<String>,
}

#[derive(Default)]
struct State {
    queues: HashMap<QueueId, Vec<MessageId>>,
    pending: HashMap<DeliveryId, PendingDelivery>,
    by_key: HashMap<(QueueId, MessageId, ConsumerGroupId), DeliveryId>,
    payloads: HashMap<(QueueId, MessageId), Value>,
    attempts: HashMap<(QueueId, MessageId, ConsumerGroupId), u32>,
    acked: std::collections::HashSet<(QueueId, MessageId, ConsumerGroupId)>,
    max_attempts: HashMap<(QueueId, MessageId), u32>,
    ordering_keys: HashMap<(QueueId, MessageId), String>,
    dedup: HashMap<(QueueId, String), DedupEntry>,
    dlq: Vec<DlqRecord>,
}

#[derive(Debug, Clone)]
struct DedupEntry {
    message_id: MessageId,
    expires_at_ns: u64,
}

#[derive(Clone)]
pub(crate) struct InMemoryQueueStore {
    state: Arc<Mutex<State>>,
    counter: Arc<AtomicU64>,
}

impl InMemoryQueueStore {
    pub(crate) fn new() -> Self {
        Self {
            state: Arc::new(Mutex::new(State::default())),
            counter: Arc::new(AtomicU64::new(0)),
        }
    }

    pub(crate) fn seed_queue(&self, queue: &str, messages: Vec<MessageId>) {
        let mut state = self.state.lock().expect("state poisoned");
        state.queues.insert(queue.to_string(), messages);
    }

    pub(crate) fn dlq_snapshot(&self) -> Vec<DlqRecord> {
        self.state.lock().expect("state poisoned").dlq.clone()
    }

    pub(crate) fn seed_max_attempts(&self, queue: &str, message_id: MessageId, max_attempts: u32) {
        let mut state = self.state.lock().expect("state poisoned");
        state
            .max_attempts
            .insert((queue.to_string(), message_id), max_attempts);
    }

    pub(crate) fn seed_payload(&self, queue: &str, message_id: MessageId, payload: Value) {
        let mut state = self.state.lock().expect("state poisoned");
        state
            .payloads
            .insert((queue.to_string(), message_id), payload);
    }

    pub(crate) fn seed_ordering_key(&self, queue: &str, message_id: MessageId, key: &str) {
        let mut state = self.state.lock().expect("state poisoned");
        state
            .ordering_keys
            .insert((queue.to_string(), message_id), key.to_string());
    }

    fn next_delivery_id(&self) -> DeliveryId {
        let n = self.counter.fetch_add(1, Ordering::Relaxed);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as u64;
        let mut bytes = [0u8; 16];
        bytes[..8].copy_from_slice(&n.to_le_bytes());
        bytes[8..].copy_from_slice(&nanos.to_le_bytes());
        let hash = blake3::hash(&bytes);
        base32_lower(&hash.as_bytes()[..15])
    }
}

impl QueueStore for InMemoryQueueStore {
    fn available_messages(&self, queue: &str, side: QueueSide) -> Vec<MessageId> {
        let state = self.state.lock().expect("state poisoned");
        let Some(msgs) = state.queues.get(queue) else {
            return Vec::new();
        };
        let pending: std::collections::HashSet<MessageId> = state
            .pending
            .values()
            .filter(|p| p.queue == queue)
            .map(|p| p.message_id)
            .collect();
        let mut out: Vec<MessageId> = msgs
            .iter()
            .copied()
            .filter(|m| !pending.contains(m))
            .collect();
        if matches!(side, QueueSide::Right) {
            out.reverse();
        }
        out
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
        let key = (queue.to_string(), message_id, group.to_string());
        {
            let mut state = self.state.lock().expect("state poisoned");
            if !state.queues.contains_key(queue) {
                return Err(QueueStoreError::UnknownQueue(queue.to_string()));
            }
            if let Some(existing) = state.by_key.get(&key).cloned() {
                if let Some(entry) = state.pending.get_mut(&existing) {
                    entry.consumer = consumer.to_string();
                    entry.deadline = deadline;
                }
                return Ok(existing);
            }
        }
        let delivery_id = self.next_delivery_id();
        let mut state = self.state.lock().expect("state poisoned");
        let attempts = state.attempts.get(&key).copied().unwrap_or(0);
        state.pending.insert(
            delivery_id.clone(),
            PendingDelivery {
                queue: queue.to_string(),
                message_id,
                group: group.to_string(),
                consumer: consumer.to_string(),
                deadline,
                attempts,
            },
        );
        state.by_key.insert(key, delivery_id.clone());
        Ok(delivery_id)
    }

    fn find_pending_by_key(
        &self,
        queue: &str,
        message_id: MessageId,
        group: &str,
    ) -> Option<DeliveryId> {
        let state = self.state.lock().expect("state poisoned");
        state
            .by_key
            .get(&(queue.to_string(), message_id, group.to_string()))
            .cloned()
    }

    fn release_pending(&self, _txn: &QueueTxn, delivery_id: &str) -> Result<()> {
        let mut state = self.state.lock().expect("state poisoned");
        if let Some(entry) = state.pending.remove(delivery_id) {
            let key = (entry.queue, entry.message_id, entry.group);
            state.by_key.remove(&key);
        }
        Ok(())
    }

    fn ack_pending(&self, txn: &QueueTxn, delivery_id: &str) -> Result<()> {
        let mut state = self.state.lock().expect("state poisoned");
        let entry = state
            .pending
            .remove(delivery_id)
            .ok_or_else(|| QueueStoreError::UnknownDelivery(delivery_id.to_string()))?;
        let key = (entry.queue.clone(), entry.message_id, entry.group);
        state.by_key.remove(&key);
        state.attempts.remove(&key);
        if let Some(msgs) = state.queues.get_mut(&entry.queue) {
            msgs.retain(|m| *m != entry.message_id);
        }
        state
            .payloads
            .remove(&(entry.queue.clone(), entry.message_id));
        state
            .ordering_keys
            .remove(&(entry.queue.clone(), entry.message_id));
        drop(state);
        txn.record_pending_tombstone(&entry.queue, entry.message_id)
    }

    fn retire_for_group(&self, _txn: &QueueTxn, delivery_id: &str) -> Result<()> {
        let mut state = self.state.lock().expect("state poisoned");
        let entry = state
            .pending
            .remove(delivery_id)
            .ok_or_else(|| QueueStoreError::UnknownDelivery(delivery_id.to_string()))?;
        let key = (entry.queue, entry.message_id, entry.group);
        state.by_key.remove(&key);
        state.attempts.remove(&key);
        state.acked.insert(key);
        Ok(())
    }

    fn available_messages_for_group(
        &self,
        queue: &str,
        group: &str,
        side: QueueSide,
    ) -> Vec<MessageId> {
        let state = self.state.lock().expect("state poisoned");
        let Some(msgs) = state.queues.get(queue) else {
            return Vec::new();
        };
        let pending: std::collections::HashSet<MessageId> = state
            .pending
            .values()
            .filter(|p| p.queue == queue && p.group == group)
            .map(|p| p.message_id)
            .collect();
        let mut out: Vec<MessageId> = msgs
            .iter()
            .copied()
            .filter(|m| !pending.contains(m))
            .filter(|m| {
                !state
                    .acked
                    .contains(&(queue.to_string(), *m, group.to_string()))
            })
            .collect();
        if matches!(side, QueueSide::Right) {
            out.reverse();
        }
        out
    }

    fn bump_attempt(&self, _txn: &QueueTxn, delivery_id: &str) -> Result<BumpedAttempt> {
        let mut state = self.state.lock().expect("state poisoned");
        let entry = state
            .pending
            .get_mut(delivery_id)
            .ok_or_else(|| QueueStoreError::UnknownDelivery(delivery_id.to_string()))?;
        entry.attempts += 1;
        let count = entry.attempts;
        let queue = entry.queue.clone();
        let message_id = entry.message_id;
        let group = entry.group.clone();
        let consumer = entry.consumer.clone();
        let key = (queue.clone(), message_id, group.clone());
        state.attempts.insert(key, count);
        Ok(BumpedAttempt {
            attempts: count,
            queue,
            message_id,
            group,
            consumer,
        })
    }

    fn read_pending_attempt(&self, delivery_id: &str) -> Result<BumpedAttempt> {
        let state = self.state.lock().expect("state poisoned");
        let entry = state
            .pending
            .get(delivery_id)
            .ok_or_else(|| QueueStoreError::UnknownDelivery(delivery_id.to_string()))?;
        Ok(BumpedAttempt {
            attempts: entry.attempts,
            queue: entry.queue.clone(),
            message_id: entry.message_id,
            group: entry.group.clone(),
            consumer: entry.consumer.clone(),
        })
    }

    fn refresh_pending_deadline(
        &self,
        _txn: &QueueTxn,
        delivery_id: &str,
        deadline: Instant,
    ) -> Result<()> {
        let mut state = self.state.lock().expect("state poisoned");
        let pending = state
            .pending
            .get_mut(delivery_id)
            .ok_or_else(|| QueueStoreError::UnknownDelivery(delivery_id.to_string()))?;
        pending.deadline = deadline;
        Ok(())
    }

    fn read_max_attempts(&self, queue: &str, message_id: MessageId) -> u32 {
        let state = self.state.lock().expect("state poisoned");
        state
            .max_attempts
            .get(&(queue.to_string(), message_id))
            .copied()
            .unwrap_or(DEFAULT_READ_MAX_ATTEMPTS)
    }

    fn promote_dlq(
        &self,
        txn: &QueueTxn,
        delivery_id: &str,
        fanout: bool,
        target: &str,
    ) -> Result<()> {
        let pending = self.read_pending_attempt(delivery_id)?;
        let payload = self
            .read_pending_payload(delivery_id)
            .ok_or_else(|| QueueStoreError::UnknownDelivery(delivery_id.to_string()))?;
        let key = self.read_ordering_key(&pending.queue, pending.message_id);
        if fanout {
            self.retire_for_group(txn, delivery_id)?;
        } else {
            self.ack_pending(txn, delivery_id)?;
        }
        self.enqueue_dlq(txn, target, payload, key.as_deref())
    }

    fn enqueue_dlq(
        &self,
        _txn: &QueueTxn,
        dlq_target: &str,
        original: Value,
        ordering_key: Option<&str>,
    ) -> Result<()> {
        let mut state = self.state.lock().expect("state poisoned");
        state.dlq.push(DlqRecord {
            target: dlq_target.to_string(),
            original,
            ordering_key: ordering_key.map(str::to_string),
        });
        Ok(())
    }

    fn read_lock_deadline(&self, delivery_id: &str) -> Option<Instant> {
        let state = self.state.lock().expect("state poisoned");
        state.pending.get(delivery_id).map(|p| p.deadline)
    }

    fn read_message(&self, queue: &str, message_id: MessageId) -> Option<Value> {
        let state = self.state.lock().expect("state poisoned");
        state
            .payloads
            .get(&(queue.to_string(), message_id))
            .cloned()
    }

    fn read_ordering_key(&self, queue: &str, message_id: MessageId) -> Option<String> {
        let state = self.state.lock().expect("state poisoned");
        state
            .ordering_keys
            .get(&(queue.to_string(), message_id))
            .cloned()
    }

    fn ordering_key_in_flight(&self, queue: &str, group: &str, ordering_key: &str) -> bool {
        let state = self.state.lock().expect("state poisoned");
        state.pending.values().any(|pending| {
            pending.queue == queue
                && pending.group == group
                && state
                    .ordering_keys
                    .get(&(pending.queue.clone(), pending.message_id))
                    .is_some_and(|key| key == ordering_key)
        })
    }

    fn read_pending_payload(&self, delivery_id: &str) -> Option<Value> {
        let state = self.state.lock().expect("state poisoned");
        let entry = state.pending.get(delivery_id)?;
        state
            .payloads
            .get(&(entry.queue.clone(), entry.message_id))
            .cloned()
    }

    fn reclaim_expired(&self, _txn: &QueueTxn, queue: &str, now: Instant) -> Result<()> {
        let mut state = self.state.lock().expect("state poisoned");
        let expired: Vec<DeliveryId> = state
            .pending
            .iter()
            .filter(|(_, p)| p.queue == queue && p.deadline <= now)
            .map(|(id, _)| id.clone())
            .collect();
        for id in expired {
            if let Some(entry) = state.pending.remove(&id) {
                let key = (entry.queue, entry.message_id, entry.group);
                state.by_key.remove(&key);
            }
        }
        Ok(())
    }

    fn purge_queue(&self, txn: &QueueTxn, queue: &str) -> Result<usize> {
        let mut message_ids: Vec<MessageId> = {
            let state = self.state.lock().expect("state poisoned");
            let mut ids: Vec<MessageId> = state.queues.get(queue).cloned().unwrap_or_default();
            for pending in state.pending.values() {
                if pending.queue == queue && !ids.contains(&pending.message_id) {
                    ids.push(pending.message_id);
                }
            }
            ids
        };
        message_ids.sort_unstable();
        message_ids.dedup();

        {
            let mut state = self.state.lock().expect("state poisoned");
            let pending_to_remove: Vec<DeliveryId> = state
                .pending
                .iter()
                .filter(|(_, p)| p.queue == queue)
                .map(|(id, _)| id.clone())
                .collect();
            for id in pending_to_remove {
                if let Some(entry) = state.pending.remove(&id) {
                    let key = (entry.queue, entry.message_id, entry.group);
                    state.by_key.remove(&key);
                    state.attempts.remove(&key);
                }
            }
            state.acked.retain(|(q, _, _)| q != queue);
            state.queues.remove(queue);
            state.payloads.retain(|(q, _), _| q != queue);
            state.ordering_keys.retain(|(q, _), _| q != queue);
        }

        for message_id in &message_ids {
            txn.record_pending_tombstone(queue, *message_id)?;
        }
        Ok(message_ids.len())
    }

    fn pending_deliveries_for_queue(&self, queue: &str) -> Vec<PendingDeliveryView> {
        let state = self.state.lock().expect("state poisoned");
        state
            .pending
            .iter()
            .filter(|(_, p)| p.queue == queue)
            .map(|(id, p)| PendingDeliveryView {
                delivery_id: id.clone(),
                queue: p.queue.clone(),
                message_id: p.message_id,
                group: p.group.clone(),
                deadline: p.deadline,
            })
            .collect()
    }

    fn pop_available(
        &self,
        txn: &QueueTxn,
        queue: &str,
        side: QueueSide,
        count: usize,
    ) -> Result<Vec<(MessageId, Value)>> {
        if count == 0 {
            return Ok(Vec::new());
        }
        let mut popped: Vec<(MessageId, Value)> = Vec::new();
        {
            let mut state = self.state.lock().expect("state poisoned");
            let pending_ids: std::collections::HashSet<MessageId> = state
                .pending
                .values()
                .filter(|p| p.queue == queue)
                .map(|p| p.message_id)
                .collect();
            let Some(ids) = state.queues.get(queue).cloned() else {
                return Ok(Vec::new());
            };
            let iter: Box<dyn Iterator<Item = MessageId>> = match side {
                QueueSide::Left => Box::new(ids.into_iter()),
                QueueSide::Right => Box::new(ids.into_iter().rev()),
            };
            let mut to_remove: Vec<MessageId> = Vec::new();
            for mid in iter {
                if popped.len() >= count {
                    break;
                }
                if pending_ids.contains(&mid) {
                    continue;
                }
                let Some(payload) = state.payloads.get(&(queue.to_string(), mid)).cloned() else {
                    continue;
                };
                popped.push((mid, payload));
                to_remove.push(mid);
            }
            if !to_remove.is_empty() {
                if let Some(queue_ids) = state.queues.get_mut(queue) {
                    queue_ids.retain(|id| !to_remove.contains(id));
                }
                for mid in &to_remove {
                    state.payloads.remove(&(queue.to_string(), *mid));
                    state.max_attempts.remove(&(queue.to_string(), *mid));
                }
            }
        }
        for (mid, _) in &popped {
            txn.record_pending_tombstone(queue, *mid)?;
        }
        Ok(popped)
    }

    fn delete_with_state(&self, txn: &QueueTxn, queue: &str, message_id: MessageId) -> Result<()> {
        let removed = {
            let mut state = self.state.lock().expect("state poisoned");
            let key = (queue.to_string(), message_id);
            let was_present = state
                .queues
                .get(queue)
                .map(|ids| ids.contains(&message_id))
                .unwrap_or(false)
                || state.payloads.contains_key(&key);
            if let Some(queue_ids) = state.queues.get_mut(queue) {
                queue_ids.retain(|id| *id != message_id);
            }
            state.payloads.remove(&key);
            state.max_attempts.remove(&key);
            was_present
        };
        if removed {
            txn.record_pending_tombstone(queue, message_id)?;
        }
        Ok(())
    }

    fn move_to_queue(
        &self,
        txn: &QueueTxn,
        source: &str,
        dest: &str,
        side: QueueSide,
        count: usize,
    ) -> Result<usize> {
        if count == 0 {
            return Ok(0);
        }
        let popped = self.pop_available(txn, source, side, count)?;
        if popped.is_empty() {
            return Ok(0);
        }
        let moved = popped.len();
        {
            let mut state = self.state.lock().expect("state poisoned");
            let assignments: Vec<(MessageId, Value)> = popped
                .into_iter()
                .map(|(_, payload)| (self.counter.fetch_add(1, Ordering::Relaxed), payload))
                .collect();
            let dest_ids = state.queues.entry(dest.to_string()).or_default();
            for (id, _) in &assignments {
                dest_ids.push(*id);
            }
            for (id, payload) in assignments {
                state.payloads.insert((dest.to_string(), id), payload);
            }
        }
        Ok(moved)
    }

    fn reclaim_expired_dedup(&self, _txn: &QueueTxn, queue: &str, now_ns: u64) -> Result<usize> {
        let mut state = self.state.lock().expect("state poisoned");
        let before = state.dedup.len();
        state
            .dedup
            .retain(|(q, _), entry| q != queue || entry.expires_at_ns > now_ns);
        Ok(before.saturating_sub(state.dedup.len()))
    }

    fn find_dedup(&self, queue: &str, dedup_key: &str, now_ns: u64) -> Result<Option<MessageId>> {
        let state = self.state.lock().expect("state poisoned");
        Ok(state
            .dedup
            .get(&(queue.to_string(), dedup_key.to_string()))
            .filter(|entry| entry.expires_at_ns > now_ns)
            .map(|entry| entry.message_id))
    }

    fn record_dedup(
        &self,
        _txn: &QueueTxn,
        queue: &str,
        dedup_key: &str,
        message_id: MessageId,
        expires_at_ns: u64,
    ) -> Result<()> {
        let mut state = self.state.lock().expect("state poisoned");
        if !state.queues.contains_key(queue) {
            return Err(QueueStoreError::UnknownQueue(queue.to_string()));
        }
        state.dedup.insert(
            (queue.to_string(), dedup_key.to_string()),
            DedupEntry {
                message_id,
                expires_at_ns,
            },
        );
        Ok(())
    }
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
    use std::time::Duration;

    fn deadline_in(ms: u64) -> Instant {
        Instant::now() + Duration::from_millis(ms)
    }

    fn txn() -> QueueTxn {
        QueueTxn::new()
    }

    #[test]
    fn pop_available_drains_and_records_tombstones() {
        let store = InMemoryQueueStore::new();
        store.seed_queue("q", vec![10, 20, 30]);
        for &id in &[10u64, 20, 30] {
            store.seed_payload("q", id, Value::Null);
        }
        let t = txn();
        let popped = store.pop_available(&t, "q", QueueSide::Left, 2).unwrap();
        assert_eq!(
            popped.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            vec![10, 20]
        );
        assert_eq!(store.available_messages("q", QueueSide::Left), vec![30]);
        let stones = t.recorded_tombstones();
        assert_eq!(stones.len(), 2);
        assert_eq!(stones[0].message_id, 10);
        assert_eq!(stones[1].message_id, 20);
    }

    #[test]
    fn pop_available_skips_pending_messages() {
        let store = InMemoryQueueStore::new();
        store.seed_queue("q", vec![10, 20]);
        for &id in &[10u64, 20] {
            store.seed_payload("q", id, Value::Null);
        }
        let t = txn();
        store
            .mark_pending(&t, "q", 10, "g", "c", deadline_in(1000))
            .unwrap();
        let popped = store.pop_available(&t, "q", QueueSide::Left, 10).unwrap();
        assert_eq!(
            popped.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            vec![20]
        );
    }

    #[test]
    fn delete_with_state_retires_and_records_tombstone() {
        let store = InMemoryQueueStore::new();
        store.seed_queue("q", vec![10, 20]);
        store.seed_payload("q", 10, Value::Null);
        store.seed_payload("q", 20, Value::Null);
        let t = txn();
        store.delete_with_state(&t, "q", 10).unwrap();
        assert_eq!(store.available_messages("q", QueueSide::Left), vec![20]);
        let stones = t.recorded_tombstones();
        assert_eq!(stones.len(), 1);
        assert_eq!(stones[0].message_id, 10);
        store.delete_with_state(&t, "q", 10).unwrap();
        assert_eq!(t.recorded_tombstones().len(), 1);
    }

    #[test]
    fn move_to_queue_transfers_payloads_and_retires_source() {
        let store = InMemoryQueueStore::new();
        store.seed_queue("src", vec![100, 200]);
        store.seed_payload("src", 100, Value::Boolean(true));
        store.seed_payload("src", 200, Value::Boolean(false));
        let t = txn();
        let moved = store
            .move_to_queue(&t, "src", "dst", QueueSide::Left, 5)
            .unwrap();
        assert_eq!(moved, 2);
        assert!(store.available_messages("src", QueueSide::Left).is_empty());
        let dst_ids = store.available_messages("dst", QueueSide::Left);
        assert_eq!(dst_ids.len(), 2);
        assert_eq!(
            store.read_message("dst", dst_ids[0]),
            Some(Value::Boolean(true))
        );
        assert_eq!(
            store.read_message("dst", dst_ids[1]),
            Some(Value::Boolean(false))
        );
        let stones = t.recorded_tombstones();
        assert_eq!(stones.len(), 2);
    }

    #[test]
    fn dedup_key_lookup_survives_message_retirement_until_window_expires() {
        let store = InMemoryQueueStore::new();
        store.seed_queue("q", vec![10]);
        store.seed_payload("q", 10, Value::text("first"));
        let t = txn();

        store
            .record_dedup(&t, "q", "retry-1", 10, 2_000)
            .expect("record dedup");
        assert_eq!(
            store
                .find_dedup("q", "retry-1", 1_000)
                .expect("dedup lookup"),
            Some(10)
        );

        let delivery = store
            .mark_pending(&t, "q", 10, "workers", "alice", deadline_in(1000))
            .expect("mark pending");
        store.ack_pending(&t, &delivery).expect("ack original");
        assert_eq!(
            store
                .find_dedup("q", "retry-1", 1_500)
                .expect("dedup lookup"),
            Some(10),
            "consuming the original message must not remove the dedup outcome",
        );

        assert_eq!(store.reclaim_expired_dedup(&t, "q", 2_000).unwrap(), 1);
        assert_eq!(
            store
                .find_dedup("q", "retry-1", 2_001)
                .expect("dedup lookup"),
            None
        );
    }

    #[test]
    fn delivery_id_is_opaque_base32() {
        let store = InMemoryQueueStore::new();
        store.seed_queue("q", vec![1]);
        let t = txn();
        let id = store
            .mark_pending(&t, "q", 1, "g", "c", deadline_in(1000))
            .expect("mark");
        assert!(!id.is_empty(), "delivery_id is empty");
        assert!(
            id.chars().all(|c| matches!(c, 'a'..='z' | '2'..='7')),
            "delivery_id {id} not base32-lower"
        );
    }

    #[test]
    fn delivery_ids_are_unique() {
        let store = InMemoryQueueStore::new();
        store.seed_queue("q", vec![1, 2]);
        let t = txn();
        let a = store
            .mark_pending(&t, "q", 1, "g", "c", deadline_in(1000))
            .unwrap();
        let b = store
            .mark_pending(&t, "q", 2, "g", "c", deadline_in(1000))
            .unwrap();
        assert_ne!(a, b);
    }

    #[test]
    fn mark_pending_is_idempotent_on_same_key() {
        let store = InMemoryQueueStore::new();
        store.seed_queue("q", vec![1]);
        let t = txn();
        let a = store
            .mark_pending(&t, "q", 1, "g", "c", deadline_in(1000))
            .unwrap();
        let b = store
            .mark_pending(&t, "q", 1, "g", "c", deadline_in(2000))
            .unwrap();
        assert_eq!(
            a, b,
            "same (queue, msg, group) should return same delivery_id"
        );
    }

    #[test]
    fn release_pending_is_noop_on_unknown_id() {
        let store = InMemoryQueueStore::new();
        let t = txn();
        assert!(store.release_pending(&t, "does-not-exist").is_ok());
    }

    #[test]
    fn bump_attempt_returns_new_count() {
        let store = InMemoryQueueStore::new();
        store.seed_queue("q", vec![1]);
        let t = txn();
        let id = store
            .mark_pending(&t, "q", 1, "g", "c", deadline_in(1000))
            .unwrap();
        let first = store.bump_attempt(&t, &id).unwrap();
        assert_eq!(first.attempts, 1);
        assert_eq!(first.queue, "q");
        assert_eq!(first.message_id, 1);
        assert_eq!(store.bump_attempt(&t, &id).unwrap().attempts, 2);
        assert_eq!(store.bump_attempt(&t, &id).unwrap().attempts, 3);
    }

    #[test]
    fn ack_and_delete_records_one_pending_tombstone_per_call() {
        let store = InMemoryQueueStore::new();
        store.seed_queue("q", vec![1, 2, 3]);
        store.seed_payload("q", 1, Value::text("p1"));
        store.seed_payload("q", 2, Value::text("p2"));
        store.seed_payload("q", 3, Value::text("p3"));
        let t = txn();

        let d1 = store
            .mark_pending(&t, "q", 1, "g", "c", deadline_in(1000))
            .unwrap();
        let d2 = store
            .mark_pending(&t, "q", 2, "g", "c", deadline_in(1000))
            .unwrap();
        let d3 = store
            .mark_pending(&t, "q", 3, "g", "c", deadline_in(1000))
            .unwrap();
        assert!(
            t.recorded_tombstones().is_empty(),
            "mark_pending must not record tombstones"
        );

        store.ack_pending(&t, &d1).unwrap();
        store.ack_pending(&t, &d2).unwrap();
        assert_eq!(
            t.recorded_tombstones(),
            vec![
                TombstoneRecord {
                    queue: "q".to_string(),
                    message_id: 1
                },
                TombstoneRecord {
                    queue: "q".to_string(),
                    message_id: 2
                },
            ],
            "each ack_pending must record exactly one tombstone, in order",
        );

        store.release_pending(&t, &d3).unwrap();
        assert_eq!(
            t.recorded_tombstones().len(),
            2,
            "release_pending must not record"
        );
        let d3 = store
            .mark_pending(&t, "q", 3, "g", "c", deadline_in(1000))
            .unwrap();
        store.bump_attempt(&t, &d3).unwrap();
        assert_eq!(
            t.recorded_tombstones().len(),
            2,
            "bump_attempt must not record"
        );
        store.retire_for_group(&t, &d3).unwrap();
        assert_eq!(
            t.recorded_tombstones().len(),
            2,
            "retire_for_group must not record"
        );
        store
            .reclaim_expired(&t, "q", Instant::now() + Duration::from_secs(60))
            .unwrap();
        assert_eq!(
            t.recorded_tombstones().len(),
            2,
            "reclaim_expired must not record"
        );
    }

    #[test]
    fn read_max_attempts_defaults_to_three_when_not_seeded() {
        let store = InMemoryQueueStore::new();
        assert_eq!(
            store.read_max_attempts("q", 1),
            DEFAULT_READ_MAX_ATTEMPTS,
            "unseeded message must return the crate-wide default",
        );
        assert_eq!(DEFAULT_READ_MAX_ATTEMPTS, 3);
    }

    #[test]
    fn seed_max_attempts_overrides_default_per_message() {
        let store = InMemoryQueueStore::new();
        store.seed_max_attempts("q", 1, 7);
        store.seed_max_attempts("q", 2, 1);
        assert_eq!(store.read_max_attempts("q", 1), 7);
        assert_eq!(store.read_max_attempts("q", 2), 1);
        assert_eq!(
            store.read_max_attempts("other", 1),
            DEFAULT_READ_MAX_ATTEMPTS
        );
    }

    #[test]
    fn bump_attempt_unknown_id_errors() {
        let store = InMemoryQueueStore::new();
        let t = txn();
        let err = store.bump_attempt(&t, "nope").unwrap_err();
        assert!(matches!(err, QueueStoreError::UnknownDelivery(_)));
    }

    #[test]
    fn enqueue_dlq_records_original() {
        let store = InMemoryQueueStore::new();
        let t = txn();
        store
            .enqueue_dlq(
                &t,
                "orders.dlq",
                Value::text("payload-1"),
                Some("account-7"),
            )
            .unwrap();
        store
            .enqueue_dlq(&t, "orders.dlq", Value::Integer(42), None)
            .unwrap();
        let snap = store.dlq_snapshot();
        assert_eq!(snap.len(), 2);
        assert_eq!(snap[0].target, "orders.dlq");
        assert_eq!(snap[0].original, Value::text("payload-1"));
        assert_eq!(snap[0].ordering_key.as_deref(), Some("account-7"));
        assert_eq!(snap[1].original, Value::Integer(42));
        assert_eq!(snap[1].ordering_key, None);
    }

    #[test]
    fn available_messages_skips_pending() {
        let store = InMemoryQueueStore::new();
        store.seed_queue("q", vec![1, 2, 3]);
        let t = txn();
        let _ = store
            .mark_pending(&t, "q", 2, "g", "c", deadline_in(1000))
            .unwrap();
        let avail = store.available_messages("q", QueueSide::Left);
        assert_eq!(avail, vec![1, 3]);
        let avail_right = store.available_messages("q", QueueSide::Right);
        assert_eq!(avail_right, vec![3, 1]);
    }

    #[test]
    fn release_returns_message_to_available() {
        let store = InMemoryQueueStore::new();
        store.seed_queue("q", vec![1]);
        let t = txn();
        let id = store
            .mark_pending(&t, "q", 1, "g", "c", deadline_in(1000))
            .unwrap();
        assert!(store.available_messages("q", QueueSide::Left).is_empty());
        store.release_pending(&t, &id).unwrap();
        assert_eq!(store.available_messages("q", QueueSide::Left), vec![1]);
    }

    #[test]
    fn read_lock_deadline_reflects_pending_state() {
        let store = InMemoryQueueStore::new();
        store.seed_queue("q", vec![1]);
        let t = txn();
        let dl = deadline_in(1000);
        let id = store.mark_pending(&t, "q", 1, "g", "c", dl).unwrap();
        assert_eq!(store.read_lock_deadline(&id), Some(dl));
        store.release_pending(&t, &id).unwrap();
        assert_eq!(store.read_lock_deadline(&id), None);
    }

    #[test]
    fn mark_pending_refreshes_deadline_on_repeat() {
        let store = InMemoryQueueStore::new();
        store.seed_queue("q", vec![1]);
        let t = txn();
        let d1 = deadline_in(1000);
        let d2 = deadline_in(5000);
        let id = store.mark_pending(&t, "q", 1, "g", "c", d1).unwrap();
        let id2 = store.mark_pending(&t, "q", 1, "g", "c", d2).unwrap();
        assert_eq!(id, id2);
        assert_eq!(store.read_lock_deadline(&id), Some(d2));
    }

    #[test]
    fn mark_pending_unknown_queue_errors() {
        let store = InMemoryQueueStore::new();
        let t = txn();
        let err = store
            .mark_pending(&t, "missing", 1, "g", "c", deadline_in(1000))
            .unwrap_err();
        assert!(matches!(err, QueueStoreError::UnknownQueue(_)));
    }

    #[test]
    fn base32_lower_roundtrip_shape() {
        let s = base32_lower(&[0u8; 15]);
        assert_eq!(s.len(), 24);
        assert!(s.chars().all(|c| matches!(c, 'a'..='z' | '2'..='7')));
    }
}
