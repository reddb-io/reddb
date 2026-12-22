//! Cache-line-padded (`#[repr(align(64))]`) even/odd work-stealing striped
//! queue partitions and zero-fsync volatile delivery leases (`M-11`).
//!
//! Used when a Work queue is configured with `LEASE_DURABILITY VOLATILE`:
//! - `QUEUE PUSH` / `QUEUE PUSH BATCH` remain 100% WAL/`fdatasync`-durable.
//! - `QUEUE ACK` / `QUEUE ACK BATCH` remain 100% WAL/`fdatasync`-durable.
//! - `QUEUE READ` and `QUEUE EXTEND` run purely in lock-striped RAM across
//!   `S = effective_vcpus.ceil().clamp(2, 16).next_power_of_two().min(16)`
//!   64-byte-aligned partitions with zero `vault_publication_lock` contention,
//!   zero `red.queue.meta` writes, and zero `fdatasync` calls.
//! - On broker crash (`SIGKILL`) and restart, volatile leases clear and all
//!   un-ACKed durable messages are immediately redeliverable (at-least-once).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use parking_lot::{Mutex, RwLock};

use crate::storage::profile::DeployProfile;
use crate::storage::queue::lifecycle::{DeliveryId, MessageId, QueueStoreError};
use crate::storage::UnifiedStore;

const GIB: u64 = 1 << 30;
const VOLATILE_PREFIX: &str = "vl_";
const VOLATILE_FANOUT_PREFIX: &str = "vf_";

// A pool can be recreated even within one process. Scope its cheap local
// sequence to this incarnation without persisting volatile lease state.
fn new_generation() -> u128 {
    u128::from_be_bytes(*crate::crypto::uuid::Uuid::new_v4().as_bytes())
}

fn valid_lease_suffix(suffix: &str) -> bool {
    suffix.len() == 48 && suffix.bytes().all(|b| b.is_ascii_hexdigit())
}

/// Snapshot of a live volatile lease returned by lookup/ack/extend helpers.
#[derive(Debug, Clone)]
pub(crate) struct VolatileLeaseSnapshot {
    pub message_id: MessageId,
    pub position: u64,
    pub delivery_id: DeliveryId,
    pub group: String,
    pub consumer: String,
    pub delivered_at_ns: u64,
    pub lock_deadline_ns: u64,
    pub attempts: u32,
}

/// Result of claiming up to `count` volatile leases from striped partitions.
#[derive(Debug)]
pub(crate) struct VolatileClaimBatch {
    pub claims: Vec<VolatileLeaseSnapshot>,
    pub has_delayed: bool,
    pub has_ordering_keys: bool,
    pub truncated: bool,
}

/// Outcome of NACKing a live volatile lease.
#[derive(Debug, Clone)]
pub(crate) enum VolatileNackResult {
    Requeued {
        message_id: MessageId,
        group: String,
        attempts: u32,
    },
    Exhausted {
        message_id: MessageId,
        group: String,
        attempts: u32,
    },
}

#[derive(Debug, Default)]
struct StripeState {
    /// Ready un-leased messages owned by this stripe, ordered by `(position, id)`.
    ready: BTreeMap<(u64, MessageId), ()>,
    id_to_pos: HashMap<MessageId, u64>,
    /// Currently in-flight volatile leases owned by this stripe.
    leases: HashMap<MessageId, VolatileLeaseSnapshot>,
    /// Ordered `(lock_deadline_ns, message_id)` for O(1) lazy expiry reclaim.
    deadlines: BTreeMap<(u64, MessageId), ()>,
    /// Per-`(group, message_id)` persisted-in-RAM attempt counter across retries/expiries.
    attempts: HashMap<(String, MessageId), u32>,
}

impl StripeState {
    fn head_pos(&self) -> u64 {
        self.ready
            .first_key_value()
            .map_or(u64::MAX, |((pos, _), _)| *pos)
    }

    fn earliest_deadline(&self) -> u64 {
        self.deadlines
            .first_key_value()
            .map_or(u64::MAX, |((dl, _), _)| *dl)
    }

    fn insert_ready(&mut self, pos: u64, id: MessageId, max_per_stripe: usize) -> bool {
        if self.leases.contains_key(&id) {
            return true;
        }
        if let Some(old_pos) = self.id_to_pos.insert(id, pos) {
            self.ready.remove(&(old_pos, id));
        }
        if self.ready.len() < max_per_stripe {
            self.ready.insert((pos, id), ());
            true
        } else if let Some((&(last_pos, last_id), _)) = self.ready.last_key_value() {
            if (pos, id) < (last_pos, last_id) {
                self.ready.remove(&(last_pos, last_id));
                self.id_to_pos.remove(&last_id);
                self.ready.insert((pos, id), ());
            } else {
                self.id_to_pos.remove(&id);
            }
            false
        } else {
            false
        }
    }

    fn reclaim_expired(&mut self, now_ns: u64, max_per_stripe: usize) -> bool {
        let mut truncated = false;
        while let Some((&(deadline, msg_id), _)) = self.deadlines.first_key_value() {
            if deadline > now_ns {
                break;
            }
            self.deadlines.remove(&(deadline, msg_id));
            if let Some(lease) = self.leases.remove(&msg_id) {
                let entry = self.attempts.entry((lease.group, msg_id)).or_insert(0);
                *entry = (*entry).max(lease.attempts);
                if !self.insert_ready(lease.position, msg_id, max_per_stripe) {
                    truncated = true;
                }
            }
        }
        truncated
    }
}

/// Single cache-line-isolated partition stripe (zero false sharing across cores).
#[repr(align(64))]
struct PaddedStripe {
    head_position: AtomicU64,
    earliest_deadline_ns: AtomicU64,
    state: Mutex<StripeState>,
}

impl PaddedStripe {
    fn new() -> Self {
        Self {
            head_position: AtomicU64::new(u64::MAX),
            earliest_deadline_ns: AtomicU64::new(u64::MAX),
            state: Mutex::new(StripeState::default()),
        }
    }

    fn sync_head(&self, guard: &StripeState) {
        self.head_position
            .store(guard.head_pos(), Ordering::Relaxed);
        self.earliest_deadline_ns
            .store(guard.earliest_deadline(), Ordering::Relaxed);
    }
}

struct QueueStripePool {
    stripes: Box<[PaddedStripe]>,
    stripe_mask: usize,
    max_per_stripe: usize,
    seeded: AtomicBool,
    has_delayed: AtomicBool,
    has_ordering_keys: AtomicBool,
    truncated: AtomicBool,
    generation: u128,
    delivery_seq: AtomicU64,
    seed_lock: Mutex<()>,
}

impl QueueStripePool {
    fn new(stripe_count: usize, max_ready_per_queue: usize) -> Self {
        debug_assert!(stripe_count.is_power_of_two());
        let stripes = (0..stripe_count)
            .map(|_| PaddedStripe::new())
            .collect::<Vec<_>>()
            .into_boxed_slice();
        let max_per_stripe = (max_ready_per_queue / stripe_count).max(256);
        Self {
            stripes,
            stripe_mask: stripe_count - 1,
            max_per_stripe,
            seeded: AtomicBool::new(false),
            has_delayed: AtomicBool::new(false),
            has_ordering_keys: AtomicBool::new(false),
            truncated: AtomicBool::new(false),
            generation: new_generation(),
            delivery_seq: AtomicU64::new(1),
            seed_lock: Mutex::new(()),
        }
    }

    #[inline]
    fn stripe_idx(&self, message_id: MessageId) -> usize {
        (message_id as usize) & self.stripe_mask
    }

    fn mint_delivery_id(&self, stripe_idx: usize, message_id: MessageId) -> DeliveryId {
        let seq = self.delivery_seq.fetch_add(1, Ordering::Relaxed);
        format!(
            "{VOLATILE_PREFIX}{stripe_idx:x}_{message_id:x}_{:032x}{seq:016x}",
            self.generation
        )
    }

    fn clear(&self) {
        let _seed_guard = self.seed_lock.lock();
        self.seeded.store(false, Ordering::Release);
        self.has_delayed.store(false, Ordering::Relaxed);
        self.has_ordering_keys.store(false, Ordering::Relaxed);
        self.truncated.store(false, Ordering::Relaxed);
        for stripe in &self.stripes {
            let mut st = stripe.state.lock();
            *st = StripeState::default();
            stripe.head_position.store(u64::MAX, Ordering::Relaxed);
            stripe
                .earliest_deadline_ns
                .store(u64::MAX, Ordering::Relaxed);
        }
    }

    fn total_tracked_messages(&self) -> usize {
        let mut total = 0usize;
        for stripe in &self.stripes {
            let st = stripe.state.lock();
            total = total
                .saturating_add(st.ready.len())
                .saturating_add(st.leases.len());
        }
        total
    }
}

/// Per-`(queue, group)` in-RAM volatile lease state for `MODE FANOUT` +
/// `LEASE_DURABILITY VOLATILE`. Each consumer group owns its own lock so
/// independent Fanout groups read, extend, and ACK in full parallelism.
#[derive(Debug, Default)]
struct FanoutGroupVolatileState {
    leases: HashMap<MessageId, VolatileLeaseSnapshot>,
    deadlines: BTreeMap<(u64, MessageId), ()>,
    by_delivery: HashMap<DeliveryId, MessageId>,
    attempts: HashMap<MessageId, u32>,
}

impl FanoutGroupVolatileState {
    fn reclaim_expired(&mut self, now_ns: u64) {
        while let Some((&(deadline, msg_id), _)) = self.deadlines.first_key_value() {
            if deadline > now_ns {
                break;
            }
            self.deadlines.remove(&(deadline, msg_id));
            if let Some(lease) = self.leases.remove(&msg_id) {
                self.by_delivery.remove(&lease.delivery_id);
                let entry = self.attempts.entry(msg_id).or_insert(0);
                *entry = (*entry).max(lease.attempts);
            }
        }
    }
}

/// Process-local registry of cache-line-padded striped volatile queue pools
/// (Work mode) and per-group volatile Fanout lease tables (Fanout mode).
pub(crate) struct QueueVolatileRegistry {
    queues: RwLock<HashMap<String, Arc<QueueStripePool>>>,
    fanout_groups: RwLock<HashMap<(String, String), Arc<Mutex<FanoutGroupVolatileState>>>>,
    fanout_generation: u128,
    fanout_delivery_seq: AtomicU64,
    stripe_count: usize,
    max_ready_per_queue: usize,
}

impl QueueVolatileRegistry {
    pub(crate) fn new(
        memory_budget_bytes: u64,
        effective_vcpus: f64,
        profile: DeployProfile,
    ) -> Self {
        let max_ready_per_queue = if matches!(profile, DeployProfile::Serverless) {
            4_096
        } else if memory_budget_bytes <= 2 * GIB {
            65_536
        } else {
            262_144
        };
        let raw_cores = (effective_vcpus.ceil().max(1.0) as usize).clamp(2, 16);
        let stripe_count = raw_cores.next_power_of_two().min(16);
        Self {
            queues: RwLock::new(HashMap::new()),
            fanout_groups: RwLock::new(HashMap::new()),
            fanout_generation: new_generation(),
            fanout_delivery_seq: AtomicU64::new(1),
            stripe_count,
            max_ready_per_queue,
        }
    }

    /// Return true when `delivery_id` was minted by a volatile Fanout lease.
    pub(crate) fn is_fanout_delivery_id(delivery_id: &str) -> bool {
        let Some(rest) = delivery_id.strip_prefix(VOLATILE_FANOUT_PREFIX) else {
            return false;
        };
        let mut parts = rest.split('_');
        parts
            .next()
            .is_some_and(|s| u64::from_str_radix(s, 16).is_ok())
            && parts.next().is_some_and(valid_lease_suffix)
            && parts.next().is_none()
    }

    fn fanout_group_slot(&self, queue: &str, group: &str) -> Arc<Mutex<FanoutGroupVolatileState>> {
        if let Some(existing) = self
            .fanout_groups
            .read()
            .get(&(queue.to_string(), group.to_string()))
        {
            return Arc::clone(existing);
        }
        let mut map = self.fanout_groups.write();
        Arc::clone(
            map.entry((queue.to_string(), group.to_string()))
                .or_insert_with(|| Arc::new(Mutex::new(FanoutGroupVolatileState::default()))),
        )
    }

    fn mint_fanout_delivery_id(&self, message_id: MessageId) -> DeliveryId {
        let seq = self.fanout_delivery_seq.fetch_add(1, Ordering::Relaxed);
        format!(
            "{VOLATILE_FANOUT_PREFIX}{message_id:x}_{:032x}{seq:016x}",
            self.fanout_generation
        )
    }

    pub(crate) fn stripe_count(&self) -> usize {
        self.stripe_count
    }

    /// Parse a volatile delivery handle minted by [`QueueStripePool::mint_delivery_id`]
    /// into `(stripe_idx, message_id)` in O(1) without touching any lock.
    pub(crate) fn parse_delivery_id(delivery_id: &str) -> Option<(usize, MessageId)> {
        let rest = delivery_id.strip_prefix(VOLATILE_PREFIX)?;
        let mut parts = rest.split('_');
        let stripe = usize::from_str_radix(parts.next()?, 16).ok()?;
        let msg_id = u64::from_str_radix(parts.next()?, 16).ok()?;
        if !valid_lease_suffix(parts.next()?) || parts.next().is_some() {
            return None;
        }
        Some((stripe, msg_id))
    }

    fn pool(&self, queue: &str) -> Arc<QueueStripePool> {
        if let Some(existing) = self.queues.read().get(queue) {
            return Arc::clone(existing);
        }
        let mut map = self.queues.write();
        Arc::clone(map.entry(queue.to_string()).or_insert_with(|| {
            Arc::new(QueueStripePool::new(
                self.stripe_count,
                self.max_ready_per_queue,
            ))
        }))
    }

    pub(crate) fn invalidate_queue(&self, queue: &str) {
        if let Some(pool) = self.queues.read().get(queue).cloned() {
            pool.clear();
        }
        let fanout_slots: Vec<_> = self
            .fanout_groups
            .read()
            .iter()
            .filter(|((q, _), _)| q == queue)
            .map(|(_, slot)| Arc::clone(slot))
            .collect();
        for slot in fanout_slots {
            *slot.lock() = FanoutGroupVolatileState::default();
        }
    }

    pub(crate) fn invalidate_fanout_group(&self, queue: &str, group: &str) {
        if let Some(slot) = self
            .fanout_groups
            .read()
            .get(&(queue.to_string(), group.to_string()))
            .cloned()
        {
            *slot.lock() = FanoutGroupVolatileState::default();
        }
    }

    pub(crate) fn invalidate_all(&self) {
        let pools: Vec<_> = self.queues.read().values().cloned().collect();
        for pool in pools {
            pool.clear();
        }
        let fanout_slots: Vec<_> = self.fanout_groups.read().values().cloned().collect();
        for slot in fanout_slots {
            *slot.lock() = FanoutGroupVolatileState::default();
        }
    }

    pub(crate) fn is_seeded(&self, store: &UnifiedStore, queue: &str) -> bool {
        let Some(pool) = self.queues.read().get(queue).cloned() else {
            return false;
        };
        if !pool.seeded.load(Ordering::Acquire) {
            return false;
        }
        let any_ready = pool
            .stripes
            .iter()
            .any(|s| s.head_position.load(Ordering::Relaxed) != u64::MAX);
        if !any_ready {
            // If resident storage holds messages that aren't tracked as ready
            // or leased (e.g. raw bypass insert or pre-record race), re-seed.
            let resident = store.get_collection(queue).map_or(0, |m| m.count());
            if resident > 0 && pool.total_tracked_messages() < resident {
                return false;
            }
        }
        true
    }

    pub(crate) fn seed_queue(
        &self,
        queue: &str,
        ordered: Vec<(MessageId, u64)>,
        has_delayed: bool,
        has_ordering_keys: bool,
    ) {
        let pool = self.pool(queue);
        let _seed_guard = pool.seed_lock.lock();
        if has_delayed {
            pool.has_delayed.store(true, Ordering::Relaxed);
        }
        if has_ordering_keys {
            pool.has_ordering_keys.store(true, Ordering::Relaxed);
        }
        let mut buckets: Vec<Vec<(u64, MessageId)>> = vec![Vec::new(); pool.stripes.len()];
        for (id, pos) in ordered {
            buckets[pool.stripe_idx(id)].push((pos, id));
        }
        let mut truncated = false;
        for (idx, items) in buckets.into_iter().enumerate() {
            let stripe = &pool.stripes[idx];
            let mut st = stripe.state.lock();
            for (pos, id) in items {
                if !st.insert_ready(pos, id, pool.max_per_stripe) {
                    truncated = true;
                }
            }
            stripe.sync_head(&st);
        }
        if truncated {
            pool.truncated.store(true, Ordering::Relaxed);
        }
        pool.seeded.store(true, Ordering::Release);
    }

    /// Record durably pushed `(position, message_id)` pairs into their
    /// even/odd stripes (`id & mask`), touching at most one stripe lock at a time.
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
        let Some(pool) = self.queues.read().get(queue).cloned() else {
            return;
        };
        if !pool.seeded.load(Ordering::Acquire) {
            return;
        }
        if has_delayed {
            pool.has_delayed.store(true, Ordering::Relaxed);
        }
        if has_ordering_key {
            pool.has_ordering_keys.store(true, Ordering::Relaxed);
        }
        if items.len() == 1 {
            let (pos, id) = items[0];
            let stripe = &pool.stripes[pool.stripe_idx(id)];
            let mut st = stripe.state.lock();
            if !st.insert_ready(pos, id, pool.max_per_stripe) {
                pool.truncated.store(true, Ordering::Relaxed);
            }
            stripe.sync_head(&st);
            return;
        }
        let mut buckets: Vec<Vec<(u64, MessageId)>> = vec![Vec::new(); pool.stripes.len()];
        for &(pos, id) in items {
            buckets[pool.stripe_idx(id)].push((pos, id));
        }
        for (idx, bucket) in buckets.into_iter().enumerate() {
            if bucket.is_empty() {
                continue;
            }
            let stripe = &pool.stripes[idx];
            let mut st = stripe.state.lock();
            for (pos, id) in bucket {
                if !st.insert_ready(pos, id, pool.max_per_stripe) {
                    pool.truncated.store(true, Ordering::Relaxed);
                }
            }
            stripe.sync_head(&st);
        }
    }

    /// Contention-adaptive work-stealing k-way FIFO claim across cache-line-padded stripes:
    /// - Reclaims any stripe whose lock-free `earliest_deadline_ns <= now_ns` first.
    /// - Pass 1 uses non-blocking `try_lock()` in global min-head order, claiming
    ///   each stripe up to the next unskipped stripe's head position so uncontended
    ///   batches stay strictly FIFO while contended workers skip busy stripes and
    ///   drain uncontended stripes in bulk with zero lock convoy.
    /// - Pass 2 uses blocking `lock()` only on skipped stripes if `< count`
    ///   messages were claimed in Pass 1.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn claim_batch(
        &self,
        queue: &str,
        group: &str,
        consumer: &str,
        count: usize,
        now_ns: u64,
        lock_deadline_ns: u64,
    ) -> Option<VolatileClaimBatch> {
        let pool = self.queues.read().get(queue).cloned()?;
        if !pool.seeded.load(Ordering::Acquire) {
            return None;
        }
        let s = pool.stripes.len();
        let home = fnv1a_usize(consumer.as_bytes()) & pool.stripe_mask;

        let mut skipped = [false; 16];
        let mut any_skipped = false;

        // Lock-free expiry check: only touch stripes with an expired lease.
        for (idx, stripe) in pool.stripes.iter().enumerate() {
            if stripe.earliest_deadline_ns.load(Ordering::Relaxed) <= now_ns {
                if let Some(mut st) = stripe.state.try_lock() {
                    if st.reclaim_expired(now_ns, pool.max_per_stripe) {
                        pool.truncated.store(true, Ordering::Relaxed);
                    }
                    stripe.sync_head(&st);
                } else {
                    skipped[idx] = true;
                    any_skipped = true;
                }
            }
        }

        let mut heads: [u64; 16] = [u64::MAX; 16];
        for (idx, slot) in heads.iter_mut().enumerate().take(s) {
            *slot = pool.stripes[idx].head_position.load(Ordering::Relaxed);
        }

        let mut claims = Vec::with_capacity(count);
        let max_iters = count.saturating_mul(4).max(s * 4);

        // Pass 1: non-blocking `try_lock()` k-way FIFO merge (zero convoy under concurrency).
        for _ in 0..max_iters {
            if claims.len() >= count {
                break;
            }
            let mut best_idx: Option<usize> = None;
            let mut best_key: (u64, usize) = (u64::MAX, usize::MAX);
            let mut second_head: u64 = u64::MAX;
            for (idx, &h) in heads.iter().enumerate().take(s) {
                if skipped[idx] || h == u64::MAX {
                    continue;
                }
                let dist = idx.wrapping_sub(home) & pool.stripe_mask;
                let key = (h, dist);
                if key < best_key {
                    if best_idx.is_some() {
                        second_head = second_head.min(best_key.0);
                    }
                    best_key = key;
                    best_idx = Some(idx);
                } else if h < second_head {
                    second_head = h;
                }
            }
            let Some(idx) = best_idx else {
                break;
            };
            let stripe = &pool.stripes[idx];
            let Some(mut st) = stripe.state.try_lock() else {
                skipped[idx] = true;
                any_skipped = true;
                continue;
            };
            if st.reclaim_expired(now_ns, pool.max_per_stripe) {
                pool.truncated.store(true, Ordering::Relaxed);
            }
            let need = count - claims.len();
            claim_from_stripe_until(
                &pool,
                idx,
                &mut st,
                group,
                consumer,
                need,
                second_head,
                now_ns,
                lock_deadline_ns,
                &mut claims,
            );
            stripe.sync_head(&st);
            heads[idx] = st.head_pos();
        }

        // Pass 2: blocking fallback only for stripes that were contended in Pass 1.
        if claims.len() < count && any_skipped {
            for (idx, slot) in heads.iter_mut().enumerate().take(s) {
                if skipped[idx] {
                    let stripe = &pool.stripes[idx];
                    if stripe.earliest_deadline_ns.load(Ordering::Relaxed) <= now_ns {
                        let mut st = stripe.state.lock();
                        if st.reclaim_expired(now_ns, pool.max_per_stripe) {
                            pool.truncated.store(true, Ordering::Relaxed);
                        }
                        stripe.sync_head(&st);
                    }
                    *slot = stripe.head_position.load(Ordering::Relaxed);
                } else {
                    *slot = u64::MAX;
                }
            }
            for _ in 0..max_iters {
                if claims.len() >= count {
                    break;
                }
                let mut best_idx: Option<usize> = None;
                let mut best_key: (u64, usize) = (u64::MAX, usize::MAX);
                let mut second_head: u64 = u64::MAX;
                for (idx, &h) in heads.iter().enumerate().take(s) {
                    if !skipped[idx] || h == u64::MAX {
                        continue;
                    }
                    let dist = idx.wrapping_sub(home) & pool.stripe_mask;
                    let key = (h, dist);
                    if key < best_key {
                        if best_idx.is_some() {
                            second_head = second_head.min(best_key.0);
                        }
                        best_key = key;
                        best_idx = Some(idx);
                    } else if h < second_head {
                        second_head = h;
                    }
                }
                let Some(idx) = best_idx else {
                    break;
                };
                let stripe = &pool.stripes[idx];
                let mut st = stripe.state.lock();
                if st.reclaim_expired(now_ns, pool.max_per_stripe) {
                    pool.truncated.store(true, Ordering::Relaxed);
                }
                let need = count - claims.len();
                claim_from_stripe_until(
                    &pool,
                    idx,
                    &mut st,
                    group,
                    consumer,
                    need,
                    second_head,
                    now_ns,
                    lock_deadline_ns,
                    &mut claims,
                );
                stripe.sync_head(&st);
                heads[idx] = st.head_pos();
            }
        }

        // Present claimed batch in ascending FIFO position order.
        if claims.len() > 1 {
            claims.sort_unstable_by_key(|c| (c.position, c.message_id));
        }

        Some(VolatileClaimBatch {
            claims,
            has_delayed: pool.has_delayed.load(Ordering::Relaxed),
            has_ordering_keys: pool.has_ordering_keys.load(Ordering::Relaxed),
            truncated: pool.truncated.load(Ordering::Relaxed),
        })
    }

    /// Roll back a tentatively claimed message (e.g. delayed `available_at_ns > now`,
    /// missing entity, or fallback to durable ordering-key/DLQ path).
    pub(crate) fn release_unconsumed_claim(
        &self,
        queue: &str,
        claim: &VolatileLeaseSnapshot,
        requeue_ready: bool,
    ) {
        let Some(pool) = self.queues.read().get(queue).cloned() else {
            return;
        };
        let stripe = &pool.stripes[pool.stripe_idx(claim.message_id)];
        let mut st = stripe.state.lock();
        if let Some(existing) = st.leases.get(&claim.message_id) {
            if existing.delivery_id == claim.delivery_id {
                let removed = st.leases.remove(&claim.message_id).expect("checked");
                st.deadlines
                    .remove(&(removed.lock_deadline_ns, removed.message_id));
                if requeue_ready
                    && !st.insert_ready(removed.position, removed.message_id, pool.max_per_stripe)
                {
                    pool.truncated.store(true, Ordering::Relaxed);
                }
                stripe.sync_head(&st);
            }
        }
    }

    /// Resolve a live volatile delivery handle on `queue` in O(1) (locks only its stripe).
    pub(crate) fn resolve_delivery(
        &self,
        queue: &str,
        delivery_id: &str,
        now_ns: u64,
    ) -> Option<VolatileLeaseSnapshot> {
        let (stripe_idx, msg_id) = Self::parse_delivery_id(delivery_id)?;
        let pool = self.queues.read().get(queue).cloned()?;
        if stripe_idx >= pool.stripes.len() {
            return None;
        }
        let stripe = &pool.stripes[stripe_idx];
        let mut st = stripe.state.lock();
        if st.reclaim_expired(now_ns, pool.max_per_stripe) {
            pool.truncated.store(true, Ordering::Relaxed);
        }
        stripe.sync_head(&st);
        st.leases
            .get(&msg_id)
            .filter(|lease| lease.delivery_id == delivery_id)
            .cloned()
    }

    /// Validate that every `(group, message_id)` in a batch currently holds a
    /// live volatile lease without duplicates.
    pub(crate) fn validate_ack_by_keys(
        &self,
        queue: &str,
        group: &str,
        message_ids: &[MessageId],
        now_ns: u64,
    ) -> Result<(), QueueStoreError> {
        let pool = self.queues.read().get(queue).cloned().ok_or_else(|| {
            QueueStoreError::UnknownDelivery(format!("no volatile leases for queue '{queue}'"))
        })?;
        let mut seen = HashSet::with_capacity(message_ids.len());
        let mut by_stripe: Vec<Vec<MessageId>> = vec![Vec::new(); pool.stripes.len()];
        for &mid in message_ids {
            if message_ids.len() > 1 && !seen.insert(mid) {
                return Err(QueueStoreError::UnknownDelivery(format!(
                    "duplicate delivery for message: {mid}"
                )));
            }
            by_stripe[pool.stripe_idx(mid)].push(mid);
        }
        for (idx, mids) in by_stripe.into_iter().enumerate() {
            if mids.is_empty() {
                continue;
            }
            let stripe = &pool.stripes[idx];
            let mut st = stripe.state.lock();
            if st.reclaim_expired(now_ns, pool.max_per_stripe) {
                pool.truncated.store(true, Ordering::Relaxed);
            }
            stripe.sync_head(&st);
            for mid in mids {
                let valid = st
                    .leases
                    .get(&mid)
                    .is_some_and(|lease| lease.group == group);
                if !valid {
                    return Err(QueueStoreError::UnknownDelivery(format!(
                        "no pending delivery for message '{mid}'"
                    )));
                }
            }
        }
        Ok(())
    }

    /// Remove volatile leases & attempts after durable WAL deletion succeeds.
    pub(crate) fn commit_ack_by_keys(&self, queue: &str, message_ids: &[MessageId]) {
        let Some(pool) = self.queues.read().get(queue).cloned() else {
            return;
        };
        let mut by_stripe: Vec<Vec<MessageId>> = vec![Vec::new(); pool.stripes.len()];
        for &mid in message_ids {
            by_stripe[pool.stripe_idx(mid)].push(mid);
        }
        for (idx, mids) in by_stripe.into_iter().enumerate() {
            if mids.is_empty() {
                continue;
            }
            let stripe = &pool.stripes[idx];
            let mut st = stripe.state.lock();
            for mid in mids {
                if let Some(removed) = st.leases.remove(&mid) {
                    st.deadlines.remove(&(removed.lock_deadline_ns, mid));
                }
                if let Some(pos) = st.id_to_pos.remove(&mid) {
                    st.ready.remove(&(pos, mid));
                }
                st.attempts.retain(|(_, m), _| *m != mid);
            }
            stripe.sync_head(&st);
        }
    }

    /// Extend a live volatile lease's lock deadline in RAM (zero WAL/fsync).
    pub(crate) fn extend_delivery(
        &self,
        queue: &str,
        delivery_id: &str,
        new_deadline_ns: u64,
        now_ns: u64,
    ) -> Option<VolatileLeaseSnapshot> {
        let (stripe_idx, msg_id) = Self::parse_delivery_id(delivery_id)?;
        let pool = self.queues.read().get(queue).cloned()?;
        if stripe_idx >= pool.stripes.len() {
            return None;
        }
        let stripe = &pool.stripes[stripe_idx];
        let mut st = stripe.state.lock();
        if st.reclaim_expired(now_ns, pool.max_per_stripe) {
            pool.truncated.store(true, Ordering::Relaxed);
        }
        let existing = st.leases.get_mut(&msg_id)?;
        if existing.delivery_id != delivery_id {
            return None;
        }
        let old_deadline = existing.lock_deadline_ns;
        existing.lock_deadline_ns = new_deadline_ns;
        let updated = existing.clone();
        st.deadlines.remove(&(old_deadline, msg_id));
        st.deadlines.insert((new_deadline_ns, msg_id), ());
        stripe.sync_head(&st);
        Some(updated)
    }

    /// Process a NACK on a live volatile lease (requeue or signal DLQ/drop).
    pub(crate) fn nack_delivery(
        &self,
        queue: &str,
        delivery_id: &str,
        max_attempts: u32,
        now_ns: u64,
        mark_delayed: bool,
    ) -> Option<VolatileNackResult> {
        let (stripe_idx, msg_id) = Self::parse_delivery_id(delivery_id)?;
        let pool = self.queues.read().get(queue).cloned()?;
        if stripe_idx >= pool.stripes.len() {
            return None;
        }
        let stripe = &pool.stripes[stripe_idx];
        let mut st = stripe.state.lock();
        if st.reclaim_expired(now_ns, pool.max_per_stripe) {
            pool.truncated.store(true, Ordering::Relaxed);
        }
        let matches = st
            .leases
            .get(&msg_id)
            .is_some_and(|l| l.delivery_id == delivery_id);
        if !matches {
            stripe.sync_head(&st);
            return None;
        }
        // Terminal NACK only plans retirement. The durable publisher removes
        // the lease after the source and destination commit together.
        let lease = st.leases.get(&msg_id).expect("checked");
        let next_attempts = lease.attempts.saturating_add(1);
        if next_attempts >= max_attempts {
            return Some(VolatileNackResult::Exhausted {
                message_id: msg_id,
                group: lease.group.clone(),
                attempts: next_attempts,
            });
        }
        let lease = st.leases.remove(&msg_id).expect("checked");
        st.deadlines.remove(&(lease.lock_deadline_ns, msg_id));
        st.attempts
            .insert((lease.group.clone(), msg_id), next_attempts);
        if mark_delayed {
            pool.has_delayed.store(true, Ordering::Relaxed);
        }
        if !st.insert_ready(lease.position, msg_id, pool.max_per_stripe) {
            pool.truncated.store(true, Ordering::Relaxed);
        }
        stripe.sync_head(&st);
        Some(VolatileNackResult::Requeued {
            message_id: msg_id,
            group: lease.group,
            attempts: next_attempts,
        })
    }

    /// Snapshot live volatile pending leases for `QUEUE PENDING`.
    pub(crate) fn pending_entries(
        &self,
        queue: &str,
        group: Option<&str>,
        now_ns: u64,
    ) -> Vec<VolatileLeaseSnapshot> {
        let Some(pool) = self.queues.read().get(queue).cloned() else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for stripe in &pool.stripes {
            let mut st = stripe.state.lock();
            if st.reclaim_expired(now_ns, pool.max_per_stripe) {
                pool.truncated.store(true, Ordering::Relaxed);
            }
            stripe.sync_head(&st);
            for lease in st.leases.values() {
                if group.is_none_or(|g| lease.group == g) {
                    out.push(lease.clone());
                }
            }
        }
        out
    }

    /// Check whether `message_id` currently holds a live volatile lease (so
    /// `QUEUE POP` never steals an in-flight leased message).
    pub(crate) fn is_leased(&self, queue: &str, message_id: MessageId, now_ns: u64) -> bool {
        let Some(pool) = self.queues.read().get(queue).cloned() else {
            return false;
        };
        let stripe = &pool.stripes[pool.stripe_idx(message_id)];
        let mut st = stripe.state.lock();
        if st.reclaim_expired(now_ns, pool.max_per_stripe) {
            pool.truncated.store(true, Ordering::Relaxed);
        }
        stripe.sync_head(&st);
        st.leases.contains_key(&message_id)
    }

    // ------------------------------------------------------------------
    // Zero-Fsync Per-Group Volatile Fanout Leases (`MODE FANOUT` + `VOLATILE`)
    // ------------------------------------------------------------------

    /// Atomically reclaim expired leases for `(queue, group)`, invoke `select`
    /// with the active in-flight `MessageId` set, and register volatile leases
    /// for all selected `(message_id, position)` candidates.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn fanout_claim_with<F, T>(
        &self,
        queue: &str,
        group: &str,
        consumer: &str,
        now_ns: u64,
        lock_deadline_ns: u64,
        select: F,
    ) -> Option<(Vec<VolatileLeaseSnapshot>, T)>
    where
        F: FnOnce(&HashSet<MessageId>) -> Option<(Vec<(MessageId, u64)>, T)>,
    {
        let slot = self.fanout_group_slot(queue, group);
        let mut st = slot.lock();
        st.reclaim_expired(now_ns);
        let active: HashSet<MessageId> = st.leases.keys().copied().collect();
        let (selected, meta) = select(&active)?;
        let mut claims = Vec::with_capacity(selected.len());
        for (message_id, position) in selected {
            if st.leases.contains_key(&message_id) {
                continue;
            }
            let delivery_id = self.mint_fanout_delivery_id(message_id);
            let lease = VolatileLeaseSnapshot {
                message_id,
                position,
                delivery_id: delivery_id.clone(),
                group: group.to_string(),
                consumer: consumer.to_string(),
                delivered_at_ns: now_ns,
                lock_deadline_ns,
                attempts: st
                    .attempts
                    .get(&message_id)
                    .copied()
                    .unwrap_or(0)
                    .saturating_add(1),
            };
            st.deadlines.insert((lock_deadline_ns, message_id), ());
            st.by_delivery.insert(delivery_id, message_id);
            st.leases.insert(message_id, lease.clone());
            claims.push(lease);
        }
        Some((claims, meta))
    }

    /// Release an unconsumed tentative Fanout volatile claim (e.g., delayed
    /// message or fallback to ordering-key durable path).
    pub(crate) fn fanout_release_unconsumed(
        &self,
        queue: &str,
        group: &str,
        claim: &VolatileLeaseSnapshot,
    ) {
        let Some(slot) = self
            .fanout_groups
            .read()
            .get(&(queue.to_string(), group.to_string()))
            .cloned()
        else {
            return;
        };
        let mut st = slot.lock();
        if st
            .leases
            .get(&claim.message_id)
            .is_some_and(|l| l.delivery_id == claim.delivery_id)
        {
            let removed = st.leases.remove(&claim.message_id).expect("checked");
            st.deadlines
                .remove(&(removed.lock_deadline_ns, removed.message_id));
            st.by_delivery.remove(&removed.delivery_id);
        }
    }

    /// Validate that every `message_id` holds a live volatile Fanout lease for `(queue, group)`.
    pub(crate) fn fanout_validate_ack_by_keys(
        &self,
        queue: &str,
        group: &str,
        message_ids: &[MessageId],
        now_ns: u64,
    ) -> Result<(), QueueStoreError> {
        let slot = self
            .fanout_groups
            .read()
            .get(&(queue.to_string(), group.to_string()))
            .cloned()
            .ok_or_else(|| {
                QueueStoreError::UnknownDelivery(format!(
                    "no volatile fanout leases for queue '{queue}' group '{group}'"
                ))
            })?;
        let mut seen = HashSet::with_capacity(message_ids.len());
        let mut st = slot.lock();
        st.reclaim_expired(now_ns);
        for &mid in message_ids {
            if message_ids.len() > 1 && !seen.insert(mid) {
                return Err(QueueStoreError::UnknownDelivery(format!(
                    "duplicate delivery for message: {mid}"
                )));
            }
            if !st.leases.contains_key(&mid) {
                return Err(QueueStoreError::UnknownDelivery(format!(
                    "no pending delivery for message '{mid}'"
                )));
            }
        }
        Ok(())
    }

    /// Resolve a live volatile Fanout `delivery_id` on `queue`.
    pub(crate) fn fanout_resolve_delivery(
        &self,
        queue: &str,
        delivery_id: &str,
        now_ns: u64,
    ) -> Option<VolatileLeaseSnapshot> {
        if !Self::is_fanout_delivery_id(delivery_id) {
            return None;
        }
        let slots: Vec<_> = self
            .fanout_groups
            .read()
            .iter()
            .filter(|((q, _), _)| q == queue)
            .map(|(_, slot)| Arc::clone(slot))
            .collect();
        for slot in slots {
            let mut st = slot.lock();
            st.reclaim_expired(now_ns);
            if let Some(&mid) = st.by_delivery.get(delivery_id) {
                if let Some(lease) = st.leases.get(&mid) {
                    if lease.delivery_id == delivery_id {
                        return Some(lease.clone());
                    }
                }
            }
        }
        None
    }

    /// Retire volatile Fanout leases after durable watermark/ACK commit succeeds.
    pub(crate) fn fanout_commit_ack_by_keys(
        &self,
        queue: &str,
        group: &str,
        message_ids: &[MessageId],
    ) {
        let Some(slot) = self
            .fanout_groups
            .read()
            .get(&(queue.to_string(), group.to_string()))
            .cloned()
        else {
            return;
        };
        let mut st = slot.lock();
        for &mid in message_ids {
            if let Some(removed) = st.leases.remove(&mid) {
                st.deadlines.remove(&(removed.lock_deadline_ns, mid));
                st.by_delivery.remove(&removed.delivery_id);
            }
            st.attempts.remove(&mid);
        }
    }

    /// Extend a live volatile Fanout lease deadline purely in RAM (zero WAL/fsync).
    pub(crate) fn fanout_extend_delivery(
        &self,
        queue: &str,
        delivery_id: &str,
        new_deadline_ns: u64,
        now_ns: u64,
    ) -> Option<VolatileLeaseSnapshot> {
        if !Self::is_fanout_delivery_id(delivery_id) {
            return None;
        }
        let slots: Vec<_> = self
            .fanout_groups
            .read()
            .iter()
            .filter(|((q, _), _)| q == queue)
            .map(|(_, slot)| Arc::clone(slot))
            .collect();
        for slot in slots {
            let mut st = slot.lock();
            st.reclaim_expired(now_ns);
            let Some(&mid) = st.by_delivery.get(delivery_id) else {
                continue;
            };
            let Some(existing) = st.leases.get_mut(&mid) else {
                continue;
            };
            if existing.delivery_id != delivery_id {
                continue;
            }
            let old_deadline = existing.lock_deadline_ns;
            existing.lock_deadline_ns = new_deadline_ns;
            let updated = existing.clone();
            st.deadlines.remove(&(old_deadline, mid));
            st.deadlines.insert((new_deadline_ns, mid), ());
            return Some(updated);
        }
        None
    }

    /// NACK a live volatile Fanout lease (requeue immediately or hold delayed lease,
    /// or signal exhaustion so caller retires it for that group only).
    pub(crate) fn fanout_nack_delivery(
        &self,
        queue: &str,
        delivery_id: &str,
        max_attempts: u32,
        now_ns: u64,
        retry_delay_ns: u64,
    ) -> Option<VolatileNackResult> {
        if !Self::is_fanout_delivery_id(delivery_id) {
            return None;
        }
        let slots: Vec<_> = self
            .fanout_groups
            .read()
            .iter()
            .filter(|((q, _), _)| q == queue)
            .map(|(_, slot)| Arc::clone(slot))
            .collect();
        for slot in slots {
            let mut st = slot.lock();
            st.reclaim_expired(now_ns);
            let Some(&mid) = st.by_delivery.get(delivery_id) else {
                continue;
            };
            let matches = st
                .leases
                .get(&mid)
                .is_some_and(|l| l.delivery_id == delivery_id);
            if !matches {
                continue;
            }
            let prior = st.attempts.get(&mid).copied().unwrap_or(0);
            let next_attempts = prior.saturating_add(1);
            if next_attempts >= max_attempts {
                let lease = st.leases.get(&mid).expect("checked");
                return Some(VolatileNackResult::Exhausted {
                    message_id: mid,
                    group: lease.group.clone(),
                    attempts: next_attempts,
                });
            }
            st.attempts.insert(mid, next_attempts);
            if retry_delay_ns > 0 {
                let lease = st.leases.get_mut(&mid).expect("checked");
                let old_deadline = lease.lock_deadline_ns;
                let new_deadline = now_ns.saturating_add(retry_delay_ns);
                lease.lock_deadline_ns = new_deadline;
                let group = lease.group.clone();
                st.deadlines.remove(&(old_deadline, mid));
                st.deadlines.insert((new_deadline, mid), ());
                return Some(VolatileNackResult::Requeued {
                    message_id: mid,
                    group,
                    attempts: next_attempts,
                });
            }
            let lease = st.leases.remove(&mid).expect("checked");
            st.deadlines.remove(&(lease.lock_deadline_ns, mid));
            st.by_delivery.remove(&lease.delivery_id);
            return Some(VolatileNackResult::Requeued {
                message_id: mid,
                group: lease.group,
                attempts: next_attempts,
            });
        }
        None
    }

    /// Snapshot live volatile Fanout leases for `QUEUE PENDING`.
    pub(crate) fn fanout_pending_entries(
        &self,
        queue: &str,
        group: &str,
        now_ns: u64,
    ) -> Vec<VolatileLeaseSnapshot> {
        let Some(slot) = self
            .fanout_groups
            .read()
            .get(&(queue.to_string(), group.to_string()))
            .cloned()
        else {
            return Vec::new();
        };
        let mut st = slot.lock();
        st.reclaim_expired(now_ns);
        st.leases.values().cloned().collect()
    }
}

#[allow(clippy::too_many_arguments)]
fn claim_from_stripe_until(
    pool: &QueueStripePool,
    stripe_idx: usize,
    st: &mut StripeState,
    group: &str,
    consumer: &str,
    need: usize,
    max_pos: u64,
    now_ns: u64,
    lock_deadline_ns: u64,
    out: &mut Vec<VolatileLeaseSnapshot>,
) {
    for _ in 0..need {
        let Some((&(position, _), _)) = st.ready.first_key_value() else {
            break;
        };
        if position > max_pos {
            break;
        }
        let Some(((position, message_id), _)) = st.ready.pop_first() else {
            break;
        };
        st.id_to_pos.remove(&message_id);
        let prior = st
            .attempts
            .get(&(group.to_string(), message_id))
            .copied()
            .unwrap_or(0);
        let attempts = prior.saturating_add(1);
        let delivery_id = pool.mint_delivery_id(stripe_idx, message_id);
        let lease = VolatileLeaseSnapshot {
            message_id,
            position,
            delivery_id,
            group: group.to_string(),
            consumer: consumer.to_string(),
            delivered_at_ns: now_ns,
            lock_deadline_ns,
            attempts,
        };
        st.deadlines.insert((lock_deadline_ns, message_id), ());
        st.leases.insert(message_id, lease.clone());
        out.push(lease);
    }
}

fn fnv1a_usize(bytes: &[u8]) -> usize {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in bytes {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash as usize
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn padded_stripe_is_cache_line_aligned() {
        assert!(std::mem::align_of::<PaddedStripe>() >= 64);
        assert!(std::mem::size_of::<PaddedStripe>() >= 64);
    }

    #[test]
    fn stripe_count_scales_as_power_of_two_from_vcpus() {
        assert_eq!(
            QueueVolatileRegistry::new(2 * GIB, 1.0, DeployProfile::Embedded).stripe_count(),
            2
        );
        assert_eq!(
            QueueVolatileRegistry::new(3 * GIB, 3.0, DeployProfile::Embedded).stripe_count(),
            4
        );
        assert_eq!(
            QueueVolatileRegistry::new(16 * GIB, 8.0, DeployProfile::Cluster).stripe_count(),
            8
        );
        assert_eq!(
            QueueVolatileRegistry::new(32 * GIB, 32.0, DeployProfile::Cluster).stripe_count(),
            16
        );
    }

    #[test]
    fn uncontended_claims_preserve_fifo_and_work_steal_across_stripes() {
        let reg = QueueVolatileRegistry::new(3 * GIB, 3.0, DeployProfile::Embedded);
        // Seed 8 messages across all 4 stripes (ids 1..=8).
        let ordered: Vec<(u64, u64)> = (1..=8).map(|i| (i, 100 + i)).collect();
        reg.seed_queue("q", ordered, false, false);

        // Single-message reads must return strict global FIFO via head_position ordering.
        let c1 = reg.claim_batch("q", "g", "c0", 1, 1_000, 10_000).unwrap();
        assert_eq!(c1.claims.len(), 1);
        assert_eq!(c1.claims[0].message_id, 1);
        assert_eq!(c1.claims[0].attempts, 1);

        let c2 = reg.claim_batch("q", "g", "c0", 1, 1_000, 10_000).unwrap();
        assert_eq!(c2.claims[0].message_id, 2);

        // Batch read steals across all remaining stripes and returns ascending positions.
        let rest = reg.claim_batch("q", "g", "c1", 10, 1_000, 10_000).unwrap();
        let ids: Vec<u64> = rest.claims.iter().map(|c| c.message_id).collect();
        assert_eq!(ids, vec![3, 4, 5, 6, 7, 8]);
    }

    #[test]
    fn expiry_extend_nack_and_ack_lifecycle_work_without_wal() {
        let reg = QueueVolatileRegistry::new(3 * GIB, 4.0, DeployProfile::Embedded);
        reg.seed_queue("q", vec![(10, 1), (11, 2)], false, false);

        let b1 = reg.claim_batch("q", "workers", "c0", 2, 100, 500).unwrap();
        assert_eq!(b1.claims.len(), 2);
        let d10 = b1.claims[0].delivery_id.clone();
        let d11 = b1.claims[1].delivery_id.clone();

        // Extend message 10 past t=500 -> stays leased at t=600 while message 11 expires.
        let ext = reg.extend_delivery("q", &d10, 1_200, 200).unwrap();
        assert_eq!(ext.lock_deadline_ns, 1_200);

        let reclaimed = reg
            .claim_batch("q", "workers", "c1", 2, 600, 1_600)
            .unwrap();
        assert_eq!(reclaimed.claims.len(), 1);
        assert_eq!(reclaimed.claims[0].message_id, 11);
        assert_eq!(reclaimed.claims[0].attempts, 2);
        let d11_v2 = reclaimed.claims[0].delivery_id.clone();

        // Stale delivery_id d11 is rejected; fresh d11_v2 resolves.
        assert!(reg.resolve_delivery("q", &d11, 601).is_none());
        assert!(reg.resolve_delivery("q", &d11_v2, 601).is_some());

        // NACK message 11 at max_attempts=3 -> attempts becomes 3 -> Exhausted!
        let nack = reg.nack_delivery("q", &d11_v2, 3, 602, false).unwrap();
        assert!(matches!(
            nack,
            VolatileNackResult::Exhausted {
                message_id: 11,
                attempts: 3,
                ..
            }
        ));

        assert!(reg.resolve_delivery("q", &d11_v2, 603).is_some());
        reg.commit_ack_by_keys("q", &[11]);

        // Validate & commit ACK for message 10.
        reg.validate_ack_by_keys("q", "workers", &[10], 605)
            .expect("valid ack");
        reg.commit_ack_by_keys("q", &[10]);
        assert!(!reg.is_leased("q", 10, 606));
        assert!(reg.pending_entries("q", Some("workers"), 606).is_empty());
    }

    #[test]
    fn concurrent_striped_work_stealing_zero_duplicates_zero_loss() {
        let reg = Arc::new(QueueVolatileRegistry::new(
            4 * GIB,
            4.0,
            DeployProfile::Embedded,
        ));
        let total = 2_000u64;
        let ordered: Vec<(u64, u64)> = (1..=total).map(|i| (i, i)).collect();
        reg.seed_queue("qconc", ordered, false, false);

        let seen = Arc::new(Mutex::new(HashSet::<u64>::with_capacity(total as usize)));
        let dups = Arc::new(Mutex::new(Vec::<u64>::new()));

        let mut handles = Vec::new();
        for cid in 0..8 {
            let r = Arc::clone(&reg);
            let s = Arc::clone(&seen);
            let d = Arc::clone(&dups);
            handles.push(std::thread::spawn(move || loop {
                let batch = r
                    .claim_batch("qconc", "g", &format!("c{cid}"), 16, 1_000, 60_000)
                    .unwrap();
                if batch.claims.is_empty() {
                    break;
                }
                let ids: Vec<u64> = batch.claims.iter().map(|c| c.message_id).collect();
                r.validate_ack_by_keys("qconc", "g", &ids, 1_001)
                    .expect("valid ack");
                r.commit_ack_by_keys("qconc", &ids);
                let mut g = s.lock();
                for id in ids {
                    if !g.insert(id) {
                        d.lock().push(id);
                    }
                }
            }));
        }
        for h in handles {
            h.join().expect("worker joined");
        }
        assert!(dups.lock().is_empty());
        assert_eq!(seen.lock().len(), total as usize);
    }
}
