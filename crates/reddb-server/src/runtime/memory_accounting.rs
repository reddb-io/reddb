//! Live usage reporting into the shared accounting pool — ADR 0073 §2.
//!
//! Every governed pool already owns a counter for its own footprint: the page
//! cache knows its resident slot count, the blob cache its `bytes_in_use`, the
//! segments their resident estimates and retained lifetimes, the WAL queue its
//! buffered bytes.
//! This module is the seam that reads those counters and stores them into the
//! one shared pool, so `red.stats` can show per-pool `share_bytes` /
//! `used_bytes` against a single total.
//!
//! Storage pools use **pull, not push**. The alternative — every subsystem holding an
//! `Arc<MemoryAccounting>` and updating it inline — would thread the pool into
//! the page-cache hit path and the segment insert path, which is exactly the
//! per-operation cost ADR 0073 §3 forbids. Instead the pools keep the atomics
//! they already maintain and a reader samples them. A refresh is a handful of
//! resident-counter reads under the segment publication locks. Direct output
//! scans sample once before entering storage callbacks, never once per row.
//!
//! This sampler reports usage. `memory_admission` applies the growth checks
//! against the shared budget (ADR 0073 §4).
//!
//! Query buffers are the exception: their owned reservations charge capacity
//! before allocation and return it after the last owner drops. Never overwrite
//! that pool with a sampled estimate.
//!
//! While an admission fits for sure, it takes the last count instead of a new
//! one: see [`RedDBRuntime::last_count_will_do`].

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use crate::runtime::RedDBRuntime;
use crate::storage::memory_pools::MemoryPool;

/// When the pools were counted last. Whoever holds the lock counts them.
pub(super) struct LastCount {
    counting: parking_lot::Mutex<()>,
    epoch: Instant,
    /// Milliseconds after `epoch`, plus one. 0: not counted yet.
    began: AtomicU64,
    /// How many counts have begun.
    counts: AtomicU64,
    /// The caches at the last count: the only pools that grow without booking.
    caches: AtomicU64,
}

impl Default for LastCount {
    fn default() -> Self {
        Self {
            counting: parking_lot::Mutex::new(()),
            epoch: Instant::now(),
            began: AtomicU64::new(0),
            counts: AtomicU64::new(0),
            caches: AtomicU64::new(0),
        }
    }
}

impl LastCount {
    fn now(&self) -> u64 {
        self.epoch.elapsed().as_millis() as u64 + 1
    }

    fn is_younger_than(&self, age: Duration) -> bool {
        let began = self.began.load(Ordering::Acquire);
        began != 0 && self.now().saturating_sub(began) < age.as_millis() as u64
    }
}

impl RedDBRuntime {
    /// Whether an admission of `bytes` may use the last count of the pools.
    /// A count visits every table, so its price grows with their number. It is
    /// needed for a refusal, not for what fits anyway.
    ///
    /// What an old count can miss is little. Buffers of answers and the growth
    /// of writes are booked at once, before they are allocated, and what a
    /// write booked stays until a count has seen its rows. Only the caches grow
    /// without booking, each up to its share. So one caller counts again every
    /// 10 ms while the others go on, and all wait once 100 ms have passed.
    ///
    /// With less than a quarter of the budget free, the growth of the caches
    /// since that count is added, a sixteenth stays free for what a reader
    /// builds beside a table, and all wait after 20 ms. What does not fit then
    /// is counted exactly.
    ///
    /// The sixteenth also covers the one thing of a write that is not booked:
    /// a segment lists its row ids, and the list doubles when it is full. Right
    /// after that it has room for twice the rows, 16 bytes for each, however
    /// often it has doubled since the last count. That is 1.6 MB with the
    /// 100,000 rows that a segment takes, against 16 MiB free with a budget of
    /// 256 MiB.
    pub(super) fn last_count_will_do(&self, bytes: u64) -> bool {
        const COUNT_AGAIN: Duration = Duration::from_millis(10);
        const TOO_OLD: Duration = Duration::from_millis(100);
        const TOO_OLD_WITH_LITTLE_ROOM: Duration = Duration::from_millis(20);
        let last = &self.inner.memory_count;
        let accounting = self.memory_accounting();
        let fits = || {
            if accounting.has_plenty_of_room(bytes) {
                return Some(TOO_OLD);
            }
            let caches = last.caches.load(Ordering::Acquire);
            let grown = self.cache_bytes().saturating_sub(caches);
            accounting
                .has_room_for_sure(bytes.saturating_add(grown))
                .then_some(TOO_OLD_WITH_LITTLE_ROOM)
        };
        let Some(too_old) = fits() else {
            return false;
        };
        if last.is_younger_than(COUNT_AGAIN) {
            return true;
        }
        if !last.is_younger_than(too_old) {
            return false;
        }
        if let Some(_counting) = last.counting.try_lock() {
            if !last.is_younger_than(COUNT_AGAIN) {
                self.count_memory();
                return fits().is_some();
            }
        }
        true
    }

    /// The pools that grow without booking. Reads counters only.
    fn cache_bytes(&self) -> u64 {
        let db = self.db();
        let store = db.store();
        [
            store.page_cache_bytes_in_use(),
            self.result_blob_cache().ram_bytes_in_use(),
            store.wal_buffer_bytes_in_use(),
            db.hypertables().clock_proof_bytes_in_use(),
            db.doc_bitmap_cache_bytes_in_use(),
            db.vector_sq8_cache_bytes_in_use(),
            db.catalog_copy.bytes_in_use(),
            self.snapshot_manager().serializable_bytes(),
        ]
        .into_iter()
        .fold(0, u64::saturating_add)
    }

    /// Bytes of the rows in memory, for the decision to write them out before
    /// `limit` is reached. Counts every table only when the rows of the last
    /// count and all that is booked since could reach it.
    ///
    /// The list of row ids isn't booked (see [`Self::last_count_will_do`]): up
    /// to 16 bytes for each row are missing. A row takes at least 128, so an
    /// eighth of the limit covers them.
    pub(super) fn segment_bytes_below(&self, limit: u64, growth: u64) -> u64 {
        if self.last_count_will_do(growth) {
            let booked = self.inner.memory_reservations.lock().reserved_bytes;
            let most = self
                .memory_accounting()
                .used_bytes(MemoryPool::SegmentArena)
                .saturating_add(booked);
            if most.saturating_add(growth) < limit - limit / 8 {
                return most;
            }
        }
        self.db().store().segment_memory_bytes()
    }

    #[cfg(test)]
    pub(super) fn cache_growth_for_test(&self) -> u64 {
        let caches = self.inner.memory_count.caches.load(Ordering::Acquire);
        self.cache_bytes().saturating_sub(caches)
    }

    /// Nobody can count until the answer is dropped. The last count stays
    /// recent for the test, however slow the machine is.
    #[cfg(test)]
    pub(super) fn hold_the_memory_count_for_test(&self) -> parking_lot::MutexGuard<'_, ()> {
        let last = &self.inner.memory_count;
        let counting = last.counting.lock();
        last.began.store(last.now() + 3_600_000, Ordering::Release);
        counting
    }

    /// Whether the last count is still exact: no write is booked and no pool
    /// has changed.
    pub(super) fn nothing_changed_since_last_count(&self) -> bool {
        if self
            .inner
            .accounting_has_pending_reservations
            .load(Ordering::Acquire)
        {
            return false;
        }
        let last = self
            .inner
            .last_accounting_fingerprint
            .load(Ordering::Acquire);
        last != 0 && last == self.accounting_state_fingerprint()
    }

    /// Sample every governed pool and store its footprint into the shared
    /// accounting. Called before the `red.stats` budget section is rendered.
    ///
    /// Samples store/segment inventories without scanning entity payloads.
    /// Maintenance publication can delay a sample. Output admission must call
    /// this outside storage callbacks and use the short ledger during a scan.
    ///
    /// Callers that wait together share a count: one that began after a caller
    /// asked is as fresh as its own would be.
    pub fn refresh_memory_accounting(&self) {
        let last = &self.inner.memory_count;
        let asked = last.counts.load(Ordering::Acquire);
        let _counting = last.counting.lock();
        if last.counts.load(Ordering::Acquire) == asked {
            self.count_memory();
        }
    }

    /// Lock-free atomic fingerprint of every non-query storage/cache pool.
    /// When this fingerprint is unchanged and no mutation reservation is
    /// pending, the last exact accounting sample is guaranteed still valid.
    #[inline]
    pub(super) fn accounting_state_fingerprint(&self) -> u64 {
        let store = self.db().store();
        let mut h: u64 = 0xcbf2_9ce4_8422_2325;
        let mix = |h: &mut u64, v: u64| {
            *h ^= v;
            *h = h.wrapping_mul(0x0000_0100_0000_01b3);
        };
        mix(&mut h, store.next_entity_id_snapshot());
        mix(&mut h, self.index_store_ref().indexed_mutation_generation());
        mix(&mut h, self.ddl_epoch());
        mix(&mut h, store.page_cache_bytes_in_use());
        mix(&mut h, self.result_blob_cache().ram_bytes_in_use());
        mix(&mut h, store.wal_buffer_bytes_in_use());
        mix(&mut h, self.db().hypertables().clock_proof_bytes_in_use());
        mix(&mut h, self.db().doc_bitmap_cache_bytes_in_use());
        mix(&mut h, self.db().vector_sq8_cache_bytes_in_use());
        mix(&mut h, self.db().catalog_copy.bytes_in_use());
        mix(&mut h, self.snapshot_manager().serializable_bytes());
        // Never emit 0 so 0 remains the "never refreshed" sentinel.
        if h == 0 {
            1
        } else {
            h
        }
    }

    /// Caller holds the lock of `memory_count`, so an older count cannot
    /// overwrite this one. A reservation returns its headroom only if it was
    /// completed before the count began: only then the count has surely seen
    /// its writes. Writers book and complete meanwhile, without waiting.
    fn count_memory(&self) {
        let last = &self.inner.memory_count;
        let began = last.now();
        last.counts.fetch_add(1, Ordering::AcqRel);
        let seen_bytes = {
            #[cfg_attr(not(test), allow(unused_mut))]
            let mut reservations = self.inner.memory_reservations.lock();
            #[cfg(test)]
            {
                reservations.samples += 1;
            }
            reservations.completed_bytes
        };
        let fingerprint_before = self.accounting_state_fingerprint();
        last.caches.store(self.cache_bytes(), Ordering::Release);
        let accounting = self.memory_accounting();
        let store = self.db().store();

        accounting.report(MemoryPool::PageCache, store.page_cache_bytes_in_use());
        accounting.report(
            MemoryPool::BlobCacheL1,
            self.result_blob_cache().ram_bytes_in_use(),
        );
        // With the rows: the lists live as long as an open transaction needs
        // them, as the older versions of rows do.
        accounting.report(
            MemoryPool::SegmentArena,
            store
                .segment_memory_bytes()
                .saturating_add(self.snapshot_manager().serializable_bytes()),
        );
        accounting.report(
            MemoryPool::IndexMemory,
            self.index_store_ref()
                .memory_bytes()
                .saturating_add(self.db().hypertables().clock_proof_bytes_in_use())
                .saturating_add(self.db().doc_bitmap_cache_bytes_in_use())
                .saturating_add(self.db().vector_sq8_cache_bytes_in_use())
                .saturating_add(self.db().catalog_copy.bytes_in_use()),
        );
        // Paged stores keep a resident group-commit writer and queue; embedded
        // single-file stores append WAL payloads synchronously to the artifact
        // and retain no live WAL buffer between mutations.
        accounting.report(MemoryPool::WalBuffers, store.wal_buffer_bytes_in_use());
        accounting.observe_total_used(accounting.total_used_bytes());
        let mut reservations = self.inner.memory_reservations.lock();
        assert!(
            reservations.completed_bytes <= reservations.reserved_bytes,
            "invariant: only completed reservations can be reconciled"
        );
        reservations.reserved_bytes -= seen_bytes;
        reservations.completed_bytes -= seen_bytes;
        let non_query = crate::storage::memory_pools::MEMORY_POOLS
            .iter()
            .filter(|pool| **pool != MemoryPool::QueryBuffers)
            .map(|pool| accounting.used_bytes(*pool))
            .fold(reservations.reserved_bytes, u64::saturating_add);
        accounting.reconcile_non_query_admission(non_query);
        self.inner
            .accounting_has_pending_reservations
            .store(reservations.reserved_bytes != 0, Ordering::Release);
        drop(reservations);
        let fingerprint_after = self.accounting_state_fingerprint();
        let published = if fingerprint_before == fingerprint_after {
            fingerprint_after
        } else {
            0
        };
        self.inner
            .last_accounting_fingerprint
            .store(published, Ordering::Release);
        last.began.store(began, Ordering::Release);
    }
}
