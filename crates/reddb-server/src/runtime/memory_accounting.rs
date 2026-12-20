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

use crate::runtime::RedDBRuntime;
use crate::storage::memory_pools::MemoryPool;

impl RedDBRuntime {
    /// Sample every governed pool and store its footprint into the shared
    /// accounting. Called before the `red.stats` budget section is rendered.
    ///
    /// Samples store/segment inventories without scanning entity payloads.
    /// Maintenance publication can delay a sample. Output admission must call
    /// this outside storage callbacks and use the short ledger during a scan.
    pub fn refresh_memory_accounting(&self) {
        let mut reservations = self.inner.memory_reservations.lock();
        self.refresh_memory_accounting_with_reservations(&mut reservations);
    }

    /// Lock-free atomic fingerprint of every non-query storage/cache pool.
    /// When this fingerprint is unchanged and no mutation reservation is
    /// pending, the last exact accounting sample is guaranteed still valid.
    #[inline]
    pub(super) fn accounting_state_fingerprint(&self) -> u64 {
        use std::sync::atomic::Ordering;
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
        // Never emit 0 so 0 remains the "never refreshed" sentinel.
        if h == 0 {
            1
        } else {
            h
        }
    }

    /// Caller holds the reservation mutex across sampling and publication. A
    /// completed guard cannot return headroom until this sample sees its writes;
    /// an older sampler cannot overwrite this sample after headroom is returned.
    pub(super) fn refresh_memory_accounting_with_reservations(
        &self,
        reservations: &mut super::memory_admission::MemoryReservations,
    ) {
        use std::sync::atomic::Ordering;
        #[cfg(test)]
        {
            reservations.samples += 1;
        }
        let fingerprint_before = self.accounting_state_fingerprint();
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
                .saturating_add(self.db().vector_sq8_cache_bytes_in_use()),
        );
        // Paged stores keep a resident group-commit writer and queue; embedded
        // single-file stores append WAL payloads synchronously to the artifact
        // and retain no live WAL buffer between mutations.
        accounting.report(MemoryPool::WalBuffers, store.wal_buffer_bytes_in_use());
        accounting.observe_total_used(accounting.total_used_bytes());
        assert!(
            reservations.completed_bytes <= reservations.reserved_bytes,
            "invariant: only completed reservations can be reconciled"
        );
        reservations.reserved_bytes -= reservations.completed_bytes;
        reservations.completed_bytes = 0;
        let non_query = crate::storage::memory_pools::MEMORY_POOLS
            .iter()
            .filter(|pool| **pool != MemoryPool::QueryBuffers)
            .map(|pool| accounting.used_bytes(*pool))
            .fold(reservations.reserved_bytes, u64::saturating_add);
        accounting.reconcile_non_query_admission(non_query);
        self.inner
            .accounting_has_pending_reservations
            .store(reservations.reserved_bytes != 0, Ordering::Release);
        let fingerprint_after = self.accounting_state_fingerprint();
        let published = if fingerprint_before == fingerprint_after {
            fingerprint_after
        } else {
            0
        };
        self.inner
            .last_accounting_fingerprint
            .store(published, Ordering::Release);
    }
}
