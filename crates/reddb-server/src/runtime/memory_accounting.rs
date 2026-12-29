use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use crate::runtime::RedDBRuntime;
use crate::storage::memory_pools::MemoryPool;

pub(super) struct LastCount {
    counting: parking_lot::Mutex<()>,
    epoch: Instant,
    began: AtomicU64,
    counts: AtomicU64,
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
        ]
        .into_iter()
        .fold(0, u64::saturating_add)
    }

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

    #[cfg(test)]
    pub(super) fn hold_the_memory_count_for_test(&self) -> parking_lot::MutexGuard<'_, ()> {
        let last = &self.inner.memory_count;
        let counting = last.counting.lock();
        last.began.store(last.now() + 3_600_000, Ordering::Release);
        counting
    }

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

    pub fn refresh_memory_accounting(&self) {
        let last = &self.inner.memory_count;
        let asked = last.counts.load(Ordering::Acquire);
        let _counting = last.counting.lock();
        if last.counts.load(Ordering::Acquire) == asked {
            self.count_memory();
        }
    }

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
        if h == 0 {
            1
        } else {
            h
        }
    }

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
        accounting.report(MemoryPool::SegmentArena, store.segment_memory_bytes());
        accounting.report(
            MemoryPool::IndexMemory,
            self.index_store_ref()
                .memory_bytes()
                .saturating_add(self.db().hypertables().clock_proof_bytes_in_use())
                .saturating_add(self.db().doc_bitmap_cache_bytes_in_use())
                .saturating_add(self.db().vector_sq8_cache_bytes_in_use())
                .saturating_add(self.db().catalog_copy.bytes_in_use()),
        );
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
