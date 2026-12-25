//! Two-level reentrant publication fence (`B-106`).
//!
//! Coordinates per-collection concurrent foreground writes against global
//! exclusive barriers (checkpoints, DDL, multi-collection transactions,
//! compaction, and logical replication):
//!
//! - **Level 1 (`GlobalBarrier`)**: reader-sharded `RwLock` (16 cache-line-
//!   padded stripes on 64-bit targets, 1 on 32-bit targets). Single-collection
//!   foreground writers acquire a shared read lease on their thread-local
//!   barrier stripe (zero cross-core cache-line bounce), while global exclusive
//!   barriers lock all stripes in strict ascending order `0..BARRIER_SLOTS`.
//! - **Level 2 (`CollectionStripes`)**: 128 cache-line-padded `ReentrantMutex`
//!   stripes hashed by canonical collection name. Writers targeting the same
//!   collection serialize their `SegmentManager -> WAL enqueue ->
//!   checkpoint_durable_rows` publication order (`B-33`), while writers
//!   targeting distinct collections execute concurrently.
//!
//! ## Lock Ordering & Deadlock Freedom
//!
//! Canonical hierarchy:
//! `global_barrier (shared) -> collection_stripe -> SegmentManager -> WAL lane`.
//!
//! 1. Exclusive global acquirers always lock `barrier_slots[0..BARRIER_SLOTS]`
//!    in ascending index order (never colliding with each other).
//! 2. Shared collection acquirers lock at most ONE `barrier_slot` (their own
//!    thread-local slot) followed by at most ONE `collection_stripe`. Nested
//!    reentry into a different collection stripe while already holding a shared
//!    collection fence is forbidden (`assert_eq!`).
//! 3. Upgrading a held shared collection fence to an exclusive global barrier
//!    on the same thread is forbidden (`assert_eq!` on `lock()`, immediate
//!    `None` on `try_lock()` / `try_lock_for()`), eliminating read->write
//!    upgrade deadlocks by construction.

use std::cell::RefCell;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

#[cfg(target_pointer_width = "64")]
const BARRIER_SLOTS: usize = 16;
#[cfg(not(target_pointer_width = "64"))]
const BARRIER_SLOTS: usize = 1;

#[cfg(target_pointer_width = "64")]
const COLLECTION_STRIPES: usize = 128;
#[cfg(not(target_pointer_width = "64"))]
const COLLECTION_STRIPES: usize = 1;

static NEXT_FENCE_ID: AtomicU64 = AtomicU64::new(1);
static NEXT_THREAD_BARRIER_SLOT: AtomicUsize = AtomicUsize::new(0);

#[cfg_attr(target_pointer_width = "64", repr(align(128)))]
#[cfg_attr(not(target_pointer_width = "64"), repr(align(64)))]
struct PaddedBarrierSlot(parking_lot::RwLock<()>);

#[cfg_attr(target_pointer_width = "64", repr(align(128)))]
#[cfg_attr(not(target_pointer_width = "64"), repr(align(64)))]
struct PaddedCollectionStripe(parking_lot::ReentrantMutex<()>);

#[derive(Clone, Copy, Debug)]
struct ThreadFenceState {
    fence_id: u64,
    exclusive_depth: u32,
    shared_depth: u32,
    active_stripe: Option<usize>,
}

thread_local! {
    static THREAD_BARRIER_SLOT: usize =
        NEXT_THREAD_BARRIER_SLOT.fetch_add(1, Ordering::Relaxed) & (BARRIER_SLOTS - 1);
    static THREAD_FENCES: RefCell<Vec<ThreadFenceState>> = const { RefCell::new(Vec::new()) };
}

/// Deterministic FNV-1a stripe selector for a canonical collection name.
#[inline]
pub(crate) fn collection_stripe_index(collection: &str) -> usize {
    if COLLECTION_STRIPES == 1 {
        return 0;
    }
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &byte in collection.as_bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    let mixed = hash ^ (hash >> 32) ^ (hash >> 16);
    (mixed as usize) & (COLLECTION_STRIPES - 1)
}

/// Two-level reentrant publication fence coordinating concurrent single-
/// collection writes with global exclusive checkpoint/DDL barriers.
pub(crate) struct PublicationFence {
    fence_id: u64,
    barrier_slots: Box<[PaddedBarrierSlot]>,
    collection_stripes: Box<[PaddedCollectionStripe]>,
}

/// Not for main: whether this thread holds the lock of any store.
pub(crate) fn any_owned() -> bool {
    THREAD_FENCES.with(|cell| {
        cell.borrow()
            .iter()
            .any(|entry| entry.exclusive_depth > 0 || entry.shared_depth > 0)
    })
}

/// Not for main: write down who asks for a topology lock with a store locked.
pub(crate) fn note_order(at: &std::panic::Location<'_>) {
    static SEEN: std::sync::Mutex<Vec<(u32, u32)>> = std::sync::Mutex::new(Vec::new());
    if !any_owned() {
        return;
    }
    let mut seen = SEEN.lock().unwrap_or_else(|e| e.into_inner());
    match seen.iter_mut().find(|(line, _)| *line == at.line()) {
        Some((_, count)) if *count >= 6 => return,
        Some((_, count)) => *count += 1,
        None => seen.push((at.line(), 1)),
    }
    drop(seen);
    let trace = std::backtrace::Backtrace::force_capture().to_string();
    let frames: Vec<String> = trace
        .lines()
        .filter_map(|line| line.trim().split_once(": ").map(|(_, name)| name))
        .filter(|name| name.contains("reddb") && !name.contains("note_order"))
        .map(|name| name.replace("reddb_server::", "").replace("{{closure}}", "{}"))
        .take(14)
        .collect();
    let text = format!("{}:{} <- {}", at.file(), at.line(), frames.join(" <- "));
    let mut hash = std::collections::hash_map::DefaultHasher::new();
    std::hash::Hash::hash(&text, &mut hash);
    let name = format!("/tmp/order/{:x}", std::hash::Hasher::finish(&hash));
    let _ = std::fs::create_dir_all("/tmp/order");
    let _ = std::fs::write(name, text + "
");
}

impl std::fmt::Debug for PublicationFence {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PublicationFence")
            .field("fence_id", &self.fence_id)
            .field("barrier_slots", &self.barrier_slots.len())
            .field("collection_stripes", &self.collection_stripes.len())
            .finish()
    }
}

impl Default for PublicationFence {
    fn default() -> Self {
        Self::new()
    }
}

impl PublicationFence {
    pub(crate) fn new() -> Self {
        let barrier_slots = (0..BARRIER_SLOTS)
            .map(|_| PaddedBarrierSlot(parking_lot::RwLock::new(())))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        let collection_stripes = (0..COLLECTION_STRIPES)
            .map(|_| PaddedCollectionStripe(parking_lot::ReentrantMutex::new(())))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self {
            fence_id: NEXT_FENCE_ID.fetch_add(1, Ordering::Relaxed),
            barrier_slots,
            collection_stripes,
        }
    }

    #[inline]
    fn thread_state(&self) -> (u32, u32, Option<usize>) {
        let fence_id = self.fence_id;
        THREAD_FENCES.with(|cell| {
            let fences = cell.borrow();
            for entry in fences.iter() {
                if entry.fence_id == fence_id {
                    return (
                        entry.exclusive_depth,
                        entry.shared_depth,
                        entry.active_stripe,
                    );
                }
            }
            (0, 0, None)
        })
    }

    #[inline]
    fn push_exclusive(&self) {
        let fence_id = self.fence_id;
        THREAD_FENCES.with(|cell| {
            let mut fences = cell.borrow_mut();
            if let Some(entry) = fences.iter_mut().find(|e| e.fence_id == fence_id) {
                entry.exclusive_depth = entry
                    .exclusive_depth
                    .checked_add(1)
                    .expect("PublicationFence exclusive reentrancy overflow");
            } else {
                fences.push(ThreadFenceState {
                    fence_id,
                    exclusive_depth: 1,
                    shared_depth: 0,
                    active_stripe: None,
                });
            }
        });
    }

    #[inline]
    fn push_shared(&self, stripe: usize) {
        let fence_id = self.fence_id;
        THREAD_FENCES.with(|cell| {
            let mut fences = cell.borrow_mut();
            if let Some(entry) = fences.iter_mut().find(|e| e.fence_id == fence_id) {
                entry.shared_depth = entry
                    .shared_depth
                    .checked_add(1)
                    .expect("PublicationFence shared reentrancy overflow");
                entry.active_stripe = Some(stripe);
            } else {
                fences.push(ThreadFenceState {
                    fence_id,
                    exclusive_depth: 0,
                    shared_depth: 1,
                    active_stripe: Some(stripe),
                });
            }
        });
    }

    #[inline]
    fn pop_exclusive(fence_id: u64) {
        THREAD_FENCES.with(|cell| {
            let mut fences = cell.borrow_mut();
            if let Some(idx) = fences.iter().position(|e| e.fence_id == fence_id) {
                let entry = &mut fences[idx];
                debug_assert!(entry.exclusive_depth > 0);
                entry.exclusive_depth -= 1;
                if entry.exclusive_depth == 0 && entry.shared_depth == 0 {
                    fences.swap_remove(idx);
                }
            }
        });
    }

    #[inline]
    fn pop_shared(fence_id: u64) {
        THREAD_FENCES.with(|cell| {
            let mut fences = cell.borrow_mut();
            if let Some(idx) = fences.iter().position(|e| e.fence_id == fence_id) {
                let entry = &mut fences[idx];
                debug_assert!(entry.shared_depth > 0);
                entry.shared_depth -= 1;
                if entry.shared_depth == 0 {
                    entry.active_stripe = None;
                    if entry.exclusive_depth == 0 {
                        fences.swap_remove(idx);
                    }
                }
            }
        });
    }

    /// Acquire the global exclusive publication barrier (reentrant for the
    /// current thread).
    ///
    /// # Panics
    ///
    /// Panics if the current thread currently holds a shared per-collection
    /// fence (`shared_depth > 0`), preventing silent read->write upgrade
    /// deadlocks.
    pub(crate) fn lock(&self) -> PublicationFenceGuard<'_> {
        let (exclusive_depth, shared_depth, _) = self.thread_state();
        assert_eq!(
            shared_depth, 0,
            "PublicationFence: illegal upgrade from shared collection fence to exclusive global barrier"
        );
        if exclusive_depth > 0 {
            self.push_exclusive();
            return PublicationFenceGuard {
                fence_id: self.fence_id,
                kind: GuardKind::ExclusiveReentrant,
                released: false,
            };
        }
        let mut guards: [Option<parking_lot::RwLockWriteGuard<'_, ()>>; BARRIER_SLOTS] =
            std::array::from_fn(|_| None);
        for (idx, slot) in self.barrier_slots.iter().enumerate() {
            guards[idx] = Some(slot.0.write());
        }
        self.push_exclusive();
        PublicationFenceGuard {
            fence_id: self.fence_id,
            kind: GuardKind::ExclusiveOuter(guards),
            released: false,
        }
    }

    /// Non-blocking attempt to acquire the global exclusive publication
    /// barrier (reentrant when already exclusively owned by the current thread;
    /// returns `None` immediately when the current thread holds a shared
    /// collection fence or any barrier slot is contended).
    pub(crate) fn try_lock(&self) -> Option<PublicationFenceGuard<'_>> {
        let (exclusive_depth, shared_depth, _) = self.thread_state();
        if shared_depth > 0 {
            return None;
        }
        if exclusive_depth > 0 {
            self.push_exclusive();
            return Some(PublicationFenceGuard {
                fence_id: self.fence_id,
                kind: GuardKind::ExclusiveReentrant,
                released: false,
            });
        }
        let mut guards: [Option<parking_lot::RwLockWriteGuard<'_, ()>>; BARRIER_SLOTS] =
            std::array::from_fn(|_| None);
        for (idx, slot) in self.barrier_slots.iter().enumerate() {
            let Some(guard) = slot.0.try_write() else {
                for acquired in guards[..idx].iter_mut().rev() {
                    drop(acquired.take());
                }
                return None;
            };
            guards[idx] = Some(guard);
        }
        self.push_exclusive();
        Some(PublicationFenceGuard {
            fence_id: self.fence_id,
            kind: GuardKind::ExclusiveOuter(guards),
            released: false,
        })
    }

    /// Timed attempt to acquire the global exclusive publication barrier
    /// (reentrant when already exclusively owned; returns `None` immediately if
    /// the current thread holds a shared collection fence or the deadline
    /// expires before all barrier stripes are acquired).
    pub(crate) fn try_lock_for(&self, timeout: Duration) -> Option<PublicationFenceGuard<'_>> {
        let (exclusive_depth, shared_depth, _) = self.thread_state();
        if shared_depth > 0 {
            return None;
        }
        if exclusive_depth > 0 {
            self.push_exclusive();
            return Some(PublicationFenceGuard {
                fence_id: self.fence_id,
                kind: GuardKind::ExclusiveReentrant,
                released: false,
            });
        }
        let deadline = Instant::now() + timeout;
        let mut guards: [Option<parking_lot::RwLockWriteGuard<'_, ()>>; BARRIER_SLOTS] =
            std::array::from_fn(|_| None);
        for (idx, slot) in self.barrier_slots.iter().enumerate() {
            let Some(guard) = slot.0.try_write_until(deadline) else {
                for acquired in guards[..idx].iter_mut().rev() {
                    drop(acquired.take());
                }
                return None;
            };
            guards[idx] = Some(guard);
        }
        self.push_exclusive();
        Some(PublicationFenceGuard {
            fence_id: self.fence_id,
            kind: GuardKind::ExclusiveOuter(guards),
            released: false,
        })
    }

    /// Acquire a per-collection publication fence that runs concurrently with
    /// other collections while still serializing writes to the same collection
    /// and excluding global exclusive barriers.
    ///
    /// - If the current thread already holds the global exclusive barrier, this
    ///   reenters the exclusive guard at O(1) cost.
    /// - If the current thread already holds a shared fence for the same
    ///   collection stripe, this reenters the shared guard at O(1) cost.
    /// - Acquiring a different collection stripe while already holding a shared
    ///   collection fence is forbidden (`assert_eq!`) to prevent AB-BA
    ///   deadlocks across collections.
    pub(crate) fn lock_collection(&self, collection: &str) -> PublicationFenceGuard<'_> {
        let (exclusive_depth, shared_depth, active_stripe) = self.thread_state();
        if exclusive_depth > 0 {
            self.push_exclusive();
            return PublicationFenceGuard {
                fence_id: self.fence_id,
                kind: GuardKind::ExclusiveReentrant,
                released: false,
            };
        }
        let stripe = collection_stripe_index(collection);
        if shared_depth > 0 {
            assert_eq!(
                active_stripe,
                Some(stripe),
                "PublicationFence: cannot lock collection '{collection}' (stripe {stripe}) while already holding shared collection stripe {active_stripe:?}"
            );
            self.push_shared(stripe);
            return PublicationFenceGuard {
                fence_id: self.fence_id,
                kind: GuardKind::SharedReentrant,
                released: false,
            };
        }
        let barrier_slot = THREAD_BARRIER_SLOT.with(|&slot| slot);
        let barrier_guard = self.barrier_slots[barrier_slot].0.read();
        let stripe_guard = self.collection_stripes[stripe].0.lock();
        self.push_shared(stripe);
        PublicationFenceGuard {
            fence_id: self.fence_id,
            kind: GuardKind::SharedOuter {
                stripe_guard: Some(stripe_guard),
                barrier_guard: Some(barrier_guard),
            },
            released: false,
        }
    }

    /// True when the current thread holds either the global exclusive barrier
    /// or a per-collection shared publication fence.
    #[inline]
    pub(crate) fn is_owned_by_current_thread(&self) -> bool {
        let (exclusive_depth, shared_depth, _) = self.thread_state();
        exclusive_depth > 0 || shared_depth > 0
    }

    /// True when the current thread holds the global exclusive barrier.
    #[inline]
    pub(crate) fn is_exclusively_owned_by_current_thread(&self) -> bool {
        let (exclusive_depth, _, _) = self.thread_state();
        exclusive_depth > 0
    }

    /// True when the current thread holds a per-collection shared publication
    /// fence (and not the global exclusive barrier).
    #[inline]
    pub(crate) fn is_shared_owned_by_current_thread(&self) -> bool {
        let (exclusive_depth, shared_depth, _) = self.thread_state();
        exclusive_depth == 0 && shared_depth > 0
    }
}

enum GuardKind<'a> {
    ExclusiveOuter([Option<parking_lot::RwLockWriteGuard<'a, ()>>; BARRIER_SLOTS]),
    ExclusiveReentrant,
    // Field order matters: `stripe_guard` drops BEFORE `barrier_guard`
    // (reverse of acquisition order `barrier_guard -> stripe_guard`).
    SharedOuter {
        stripe_guard: Option<parking_lot::ReentrantMutexGuard<'a, ()>>,
        barrier_guard: Option<parking_lot::RwLockReadGuard<'a, ()>>,
    },
    SharedReentrant,
}

/// RAII guard for [`PublicationFence`].
pub(crate) struct PublicationFenceGuard<'a> {
    fence_id: u64,
    kind: GuardKind<'a>,
    released: bool,
}

impl<'a> PublicationFenceGuard<'a> {
    #[inline]
    pub(crate) fn is_exclusive(&self) -> bool {
        matches!(
            self.kind,
            GuardKind::ExclusiveOuter(_) | GuardKind::ExclusiveReentrant
        )
    }

    /// Release the guard using fair unlocking semantics for any underlying
    /// `parking_lot` locks owned by this outermost guard frame.
    pub(crate) fn unlock_fair(mut self) {
        self.released = true;
        match &mut self.kind {
            GuardKind::ExclusiveOuter(guards) => {
                PublicationFence::pop_exclusive(self.fence_id);
                for slot in guards.iter_mut().rev() {
                    if let Some(guard) = slot.take() {
                        parking_lot::RwLockWriteGuard::unlock_fair(guard);
                    }
                }
            }
            GuardKind::ExclusiveReentrant => {
                PublicationFence::pop_exclusive(self.fence_id);
            }
            GuardKind::SharedOuter {
                stripe_guard,
                barrier_guard,
            } => {
                PublicationFence::pop_shared(self.fence_id);
                if let Some(guard) = stripe_guard.take() {
                    parking_lot::ReentrantMutexGuard::unlock_fair(guard);
                }
                if let Some(guard) = barrier_guard.take() {
                    parking_lot::RwLockReadGuard::unlock_fair(guard);
                }
            }
            GuardKind::SharedReentrant => {
                PublicationFence::pop_shared(self.fence_id);
            }
        }
    }
}

impl Drop for PublicationFenceGuard<'_> {
    fn drop(&mut self) {
        if self.released {
            return;
        }
        self.released = true;
        match &mut self.kind {
            GuardKind::ExclusiveOuter(guards) => {
                PublicationFence::pop_exclusive(self.fence_id);
                for slot in guards.iter_mut().rev() {
                    drop(slot.take());
                }
            }
            GuardKind::ExclusiveReentrant => {
                PublicationFence::pop_exclusive(self.fence_id);
            }
            GuardKind::SharedOuter {
                stripe_guard,
                barrier_guard,
            } => {
                PublicationFence::pop_shared(self.fence_id);
                drop(stripe_guard.take());
                drop(barrier_guard.take());
            }
            GuardKind::SharedReentrant => {
                PublicationFence::pop_shared(self.fence_id);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Barrier};

    fn distinct_collection_names(count: usize) -> Vec<String> {
        let mut names = Vec::with_capacity(count);
        let mut stripes = std::collections::HashSet::new();
        for idx in 0..10_000 {
            let candidate = format!("b106_col_{idx}");
            let stripe = collection_stripe_index(&candidate);
            if COLLECTION_STRIPES == 1 || stripes.insert(stripe) {
                names.push(candidate);
                if names.len() == count {
                    return names;
                }
            }
        }
        panic!("could not find {count} distinct collection stripe names");
    }

    #[test]
    fn b106_publication_fence_reentrancy_exclusion_and_upgrade_guard() {
        let fence = Arc::new(PublicationFence::new());
        let cols = distinct_collection_names(4);

        // 1. Exclusive reentrancy + exclusive -> collection reentrancy.
        assert!(!fence.is_owned_by_current_thread());
        assert!(!fence.is_exclusively_owned_by_current_thread());
        assert!(!fence.is_shared_owned_by_current_thread());
        {
            let outer = fence.lock();
            assert!(outer.is_exclusive());
            assert!(fence.is_owned_by_current_thread());
            assert!(fence.is_exclusively_owned_by_current_thread());
            assert!(!fence.is_shared_owned_by_current_thread());

            let nested_excl = fence.try_lock().expect("reentrant exclusive try_lock");
            assert!(nested_excl.is_exclusive());
            let nested_timed = fence
                .try_lock_for(Duration::from_millis(5))
                .expect("reentrant exclusive try_lock_for");
            assert!(nested_timed.is_exclusive());
            let nested_col = fence.lock_collection(&cols[0]);
            assert!(nested_col.is_exclusive());
            let nested_col_other = fence.lock_collection(&cols[1]);
            assert!(nested_col_other.is_exclusive());

            drop(nested_col_other);
            drop(nested_col);
            drop(nested_timed);
            drop(nested_excl);
            assert!(fence.is_exclusively_owned_by_current_thread());
            outer.unlock_fair();
        }
        assert!(!fence.is_owned_by_current_thread());

        // 2. Shared collection reentrancy + upgrade guard + try_lock returns None.
        {
            let shared = fence.lock_collection(&cols[0]);
            assert!(!shared.is_exclusive());
            assert!(fence.is_owned_by_current_thread());
            assert!(!fence.is_exclusively_owned_by_current_thread());
            assert!(fence.is_shared_owned_by_current_thread());

            // Same collection reentrancy succeeds.
            let nested = fence.lock_collection(&cols[0]);
            assert!(!nested.is_exclusive());
            drop(nested);
            assert!(fence.is_shared_owned_by_current_thread());

            // Non-blocking exclusive attempts return None cleanly.
            assert!(fence.try_lock().is_none());
            assert!(fence.try_lock_for(Duration::from_millis(2)).is_none());

            // Blocking upgrade from shared -> exclusive MUST panic rather than deadlock.
            let upgrade = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _illegal = fence.lock();
            }));
            assert!(
                upgrade.is_err(),
                "upgrading shared collection fence to exclusive barrier must panic"
            );

            // Locking a different collection stripe while holding shared MUST panic (on 64-bit).
            if COLLECTION_STRIPES > 1 {
                let cross_col = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    let _illegal = fence.lock_collection(&cols[1]);
                }));
                assert!(
                    cross_col.is_err(),
                    "locking a second collection stripe under shared fence must panic"
                );
            }

            shared.unlock_fair();
        }
        assert!(!fence.is_owned_by_current_thread());

        // 3. Parallel overlap across distinct collections proved via Barrier.
        if COLLECTION_STRIPES > 1 {
            let barrier = Arc::new(Barrier::new(cols.len()));
            std::thread::scope(|scope| {
                for col in &cols {
                    let fence = Arc::clone(&fence);
                    let barrier = Arc::clone(&barrier);
                    scope.spawn(move || {
                        let _guard = fence.lock_collection(col);
                        assert!(fence.is_owned_by_current_thread());
                        assert!(!fence.is_exclusively_owned_by_current_thread());
                        // All 4 threads MUST be inside `lock_collection` simultaneously
                        // for this barrier to release!
                        barrier.wait();
                    });
                }
            });
        }

        // 4. Mutual exclusion between shared collection holders and exclusive barrier.
        let entered = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));
        let entered_w = Arc::clone(&entered);
        let release_w = Arc::clone(&release);
        let fence_w = Arc::clone(&fence);
        let col_name = cols[0].clone();
        let holder = std::thread::spawn(move || {
            let _guard = fence_w.lock_collection(&col_name);
            entered_w.wait();
            release_w.wait();
        });
        entered.wait();
        assert!(
            fence.try_lock().is_none(),
            "exclusive try_lock must fail while a collection fence is held"
        );
        assert!(
            fence.try_lock_for(Duration::from_millis(10)).is_none(),
            "exclusive try_lock_for must time out while a collection fence is held"
        );
        release.wait();
        holder.join().expect("holder thread");

        let exclusive = fence
            .try_lock()
            .expect("exclusive try_lock succeeds after collection fence drops");
        assert!(fence.is_exclusively_owned_by_current_thread());
        drop(exclusive);
        assert!(!fence.is_owned_by_current_thread());
    }
}
