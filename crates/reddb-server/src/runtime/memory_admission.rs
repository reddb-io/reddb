//! Admission enforcement over the shared memory accounting pool.

use crate::api::{RedDBError, RedDBResult};
use crate::storage::memory_pools::{MemoryPool, MEMORY_POOLS};
use crate::storage::unified::entity::UnifiedEntity;
use reddb_types::Value;

// Keep each replica's publication well inside the mutation journal, leaving
// room for a large statement and writes between maintenance ticks without
// growing cluster checkpoint pauses when the standalone journal cap rises.
pub(super) const CLUSTER_DELTA_ROWS: usize = 2_048;
const _: () =
    assert!(CLUSTER_DELTA_ROWS <= crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX / 4);
const CLUSTER_DELTA_WAL_BYTES: u64 = 256 * 1024 * 1024;

// Use an eighth of the WAL cap (32 MiB at the normal row threshold) for large
// rows so checkpoints stay well within the 30 s HTTP handler deadline even on
// slow storage. Scale the first cut by the same node rank as the row trigger to
// stagger catalog syncs (16 MiB to ~37 MiB across nodes).
fn cluster_large_delta_bytes(threshold: usize) -> u64 {
    (CLUSTER_DELTA_WAL_BYTES / 8) * threshold as u64 / CLUSTER_DELTA_ROWS as u64
}

/// Owned by the maintenance thread. Sampling the WAL also sees overwrites
/// that do not advance the count of distinct rows. No clock on the write path.
pub(super) struct ClusterCheckpointWindow {
    first: std::time::Instant,
    changed: std::time::Instant,
    wal: u64,
    repair_deferred: bool,
}

impl ClusterCheckpointWindow {
    fn ready(
        pending: &mut Option<Self>,
        now: std::time::Instant,
        threshold: usize,
        rows: usize,
        wal: u64,
        quiet: Option<std::time::Duration>,
        repairing: bool,
    ) -> bool {
        use std::time::Duration;
        // Leave half the byte budget for the burst following the row trigger.
        // Mixed receipts and attachments can otherwise exceed 200 MiB while
        // the normal quiet window is still waiting for writes to stop.
        let large_delta = rows != 0
            && wal >= cluster_large_delta_bytes(threshold)
            // Preserve a normal quiet window once the row trigger is met,
            // unless the burst has already consumed half the WAL cap.
            && (rows < threshold || wal >= CLUSTER_DELTA_WAL_BYTES / 2)
            && wal / rows as u64 > CLUSTER_DELTA_WAL_BYTES / 2 / CLUSTER_DELTA_ROWS as u64;
        if rows < threshold && wal < CLUSTER_DELTA_WAL_BYTES && !large_delta {
            *pending = None;
            return false;
        }
        let window = pending.get_or_insert(Self {
            first: now,
            changed: now,
            wal,
            repair_deferred: false,
        });
        let age = now.duration_since(window.first);
        // The first heartbeat can precede the first backfill. Remember the
        // outage until this window drains, even if the age cap falls in that gap.
        window.repair_deferred |= repairing;
        if window.wal != wal || quiet.is_none() || repairing {
            window.changed = now;
            window.wal = wal;
        }
        // Let a burst finish before admitting catalog I/O. Continuous traffic
        // may spend at most another eighth of the journal. Preserve the
        // stagger between replicas and bound the wait under repeated updates.
        wal >= CLUSTER_DELTA_WAL_BYTES
            || (large_delta && !window.repair_deferred)
            || rows >= threshold.saturating_add(CLUSTER_DELTA_ROWS / 2)
            || quiet.is_some_and(|period| now.duration_since(window.changed) >= period)
            || (rows >= threshold
                && age >= Duration::from_secs(if window.repair_deferred { 60 } else { 30 }))
    }
}

/// Reservations stay charged until a sample taken after their operation finishes.
/// The mutex serializes sampling and admission, never the mutation itself.
#[derive(Debug, Default)]
pub(super) struct MemoryReservations {
    pub(super) reserved_bytes: u64,
    pub(super) completed_bytes: u64,
    #[cfg(test)]
    pub(super) samples: usize,
}

/// Keep this guard through all storage/index writes, including failure cleanup.
/// Dropping it does not sample storage or immediately return headroom: an error
/// or panic can leave resident allocations behind.
#[derive(Debug)]
#[must_use = "hold the reservation until the operation finishes"]
pub(crate) struct MemoryReservation<'runtime> {
    reservations: &'runtime parking_lot::Mutex<MemoryReservations>,
    bytes: u64,
}

/// Ownership may cross the DML callback until its captured WAL is published.
pub(super) struct OwnedMemoryReservation {
    runtime: crate::RedDBRuntime,
    bytes: u64,
}

/// Unlike mutation reservations, these bytes have exactly one owned allocation
/// and can be returned immediately after that allocation is freed. Keep only
/// the accounting Arc: a queued response must not retain the entire runtime.
pub(crate) struct QueryBufferReservation {
    accounting: std::sync::Arc<crate::storage::memory_pools::MemoryAccounting>,
    bytes: u64,
}

impl QueryBufferReservation {
    /// Grow a live executor workspace using only the shared admission ledger.
    /// The caller samples outside storage locks and reserves before allocation.
    pub(super) fn try_grow(&mut self, additional: usize) -> bool {
        let Ok(additional) = u64::try_from(additional) else {
            return false;
        };
        let Some(total) = self.bytes.checked_add(additional) else {
            return false;
        };
        if !self.accounting.try_charge_query_buffer(additional) {
            return false;
        }
        self.bytes = total;
        true
    }

    /// Release scratch that has been freed, retaining the charge for live owners.
    pub(super) fn shrink_to(&mut self, retained_bytes: usize) {
        let retained_bytes = u64::try_from(retained_bytes)
            .expect("invariant: a smaller reservation fits the original byte counter");
        assert!(
            retained_bytes <= self.bytes,
            "a reservation cannot grow by shrinking"
        );
        let released = self.bytes - retained_bytes;
        self.bytes = retained_bytes;
        self.accounting.release_query_buffer(released);
    }
}

impl Drop for QueryBufferReservation {
    fn drop(&mut self) {
        self.accounting.release_query_buffer(self.bytes);
    }
}

impl MemoryReservation<'_> {
    pub(super) fn into_owned(mut self, runtime: &crate::RedDBRuntime) -> OwnedMemoryReservation {
        assert!(std::ptr::eq(
            self.reservations,
            &runtime.inner.memory_reservations
        ));
        OwnedMemoryReservation {
            runtime: runtime.clone(),
            bytes: std::mem::take(&mut self.bytes),
        }
    }
}

impl Drop for OwnedMemoryReservation {
    fn drop(&mut self) {
        let mut reservations = self.runtime.inner.memory_reservations.lock();
        reservations.completed_bytes += self.bytes;
        assert!(reservations.completed_bytes <= reservations.reserved_bytes);
    }
}

impl Drop for MemoryReservation<'_> {
    fn drop(&mut self) {
        let mut reservations = self.reservations.lock();
        reservations.completed_bytes += self.bytes;
        assert!(
            reservations.completed_bytes <= reservations.reserved_bytes,
            "invariant: completed reservations are a subset of reserved bytes"
        );
    }
}

/// Amortize pool sampling across small post-images while keeping every byte
/// reserved before publication. At most one quantum of unused slack is held.
pub(super) struct MutationMemoryReservations<'runtime> {
    runtime: &'runtime crate::RedDBRuntime,
    guards: Vec<MemoryReservation<'runtime>>,
    available_bytes: u64,
}

impl<'runtime> MutationMemoryReservations<'runtime> {
    pub(super) fn new(runtime: &'runtime crate::RedDBRuntime) -> Self {
        Self {
            runtime,
            guards: Vec::new(),
            available_bytes: 0,
        }
    }

    pub(super) fn admit(
        &mut self,
        applied: &crate::application::entity::AppliedEntityMutation,
    ) -> RedDBResult<()> {
        let growth = self.runtime.estimate_entity_mutation_growth(applied);
        self.admit_growth(growth, "update")
    }

    pub(super) fn admit_growth(&mut self, growth: u64, operation: &str) -> RedDBResult<()> {
        const RESERVATION_QUANTUM_BYTES: u64 = 64 * 1024;
        if growth > self.available_bytes {
            let needed = growth - self.available_bytes;
            // Extra slack is optional. If it does not fit, apply the ordinary
            // reclamation/denial path only to the bytes this mutation needs.
            let guard = match self
                .runtime
                .try_reserve_memory_growth(needed.max(RESERVATION_QUANTUM_BYTES))
            {
                Some(guard) => guard,
                None => self.runtime.admit_non_evictable_growth(
                    MemoryPool::SegmentArena,
                    operation,
                    needed,
                )?,
            };
            self.available_bytes += guard.bytes;
            self.guards.push(guard);
        }
        self.available_bytes -= growth;
        Ok(())
    }

    pub(super) fn into_owned(self) -> Vec<std::rc::Rc<OwnedMemoryReservation>> {
        self.guards
            .into_iter()
            .map(|guard| std::rc::Rc::new(guard.into_owned(self.runtime)))
            .collect()
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum CheckpointBoundary {
    Statement,
    LargeUpdateChunk,
    Growth,
}

const MAX_PRESSURE_TICKS: usize = 64;
const FIELD_BASE_BYTES: u64 = 64;
const INDEX_ENTRY_BYTES: u64 = 96;

impl crate::RedDBRuntime {
    pub(super) fn try_reserve_query_buffer(&self, bytes: usize) -> Option<QueryBufferReservation> {
        self.refresh_memory_accounting();
        self.try_reserve_query_buffer_from_sample(bytes)
    }

    /// Lock-free fast path for small materialized read results (`<= 64 KiB`)
    /// when no storage/index/cache/DDL state has changed since the last exact
    /// accounting sample and no mutation reservations are pending. Falls back
    /// to a full [`Self::try_reserve_query_buffer`] refresh whenever anything
    /// changed or headroom is tight.
    pub(super) fn try_reserve_query_buffer_for_result(
        &self,
        bytes: usize,
    ) -> Option<QueryBufferReservation> {
        use std::sync::atomic::Ordering;
        const SMALL_RESULT_FAST_MAX_BYTES: usize = 64 * 1024;
        if bytes <= SMALL_RESULT_FAST_MAX_BYTES
            && !self
                .inner
                .accounting_has_pending_reservations
                .load(Ordering::Acquire)
        {
            let cached = self
                .inner
                .last_accounting_fingerprint
                .load(Ordering::Acquire);
            if cached != 0 && cached == self.accounting_state_fingerprint() {
                if let Some(reservation) = self.try_reserve_query_buffer_from_sample(bytes) {
                    return Some(reservation);
                }
            }
        }
        self.try_reserve_query_buffer(bytes)
    }

    /// For storage callbacks after their caller has sampled outside the scan.
    /// The ledger includes all concurrent query owners and mutation reservations;
    /// it never waits for storage or the sampler/publication mutex.
    pub(super) fn try_reserve_query_buffer_from_sample(
        &self,
        bytes: usize,
    ) -> Option<QueryBufferReservation> {
        let bytes = u64::try_from(bytes).ok()?;
        if !self.memory_accounting().try_charge_query_buffer(bytes) {
            return None;
        }
        Some(QueryBufferReservation {
            accounting: std::sync::Arc::clone(&self.inner.memory_accounting),
            bytes,
        })
    }

    pub(crate) fn admit_entity_mutation(
        &self,
        applied: &crate::application::entity::AppliedEntityMutation,
    ) -> RedDBResult<MemoryReservation<'_>> {
        self.admit_non_evictable_growth(
            MemoryPool::SegmentArena,
            "update",
            self.estimate_entity_mutation_growth(applied),
        )
    }

    fn estimate_entity_mutation_growth(
        &self,
        applied: &crate::application::entity::AppliedEntityMutation,
    ) -> u64 {
        let entity_bytes = crate::storage::unified::memory_size::entity_bytes(&applied.entity)
            .saturating_add(
                crate::storage::unified::memory_size::entity_zone_growth_bytes(&applied.entity),
            );
        let key_growth = match &applied.entity.data {
            crate::storage::EntityData::Row(row) => {
                crate::storage::unified::memory_size::key_lookup_growth_bytes(row.get_field("key"))
                    .saturating_add(
                        crate::storage::unified::memory_size::queue_dedup_growth_bytes(
                            row.get_field("kind"),
                            row.get_field("queue"),
                            row.get_field("dedup_key"),
                        ),
                    )
            }
            _ => 0,
        };
        // Reserve the full replacement, including in-place PATCH: the old
        // payload remains resident until publication and another writer may
        // replace it before we do. A stale pre-image must never grant credit.
        let index_growth = self.index_store_ref().estimate_update_growth(
            &applied.collection,
            &applied.pre_mutation_fields,
            &applied.entity,
            applied.replaced_entity.is_some(),
        );
        (entity_bytes as u64)
            .saturating_add(key_growth as u64)
            .saturating_add(index_growth)
    }

    pub(crate) fn admit_non_evictable_growth(
        &self,
        pool: MemoryPool,
        operation: &str,
        growth_bytes: u64,
    ) -> RedDBResult<MemoryReservation<'_>> {
        self.admit_non_evictable_growth_lazy(pool, || operation.to_string(), growth_bytes)
    }

    pub(crate) fn admit_non_evictable_growth_lazy(
        &self,
        pool: MemoryPool,
        operation: impl FnOnce() -> String,
        growth_bytes: u64,
    ) -> RedDBResult<MemoryReservation<'_>> {
        let reservation = self.try_reserve_memory_growth(growth_bytes);
        if pool == MemoryPool::SegmentArena {
            self.drain_committed_writes_under_pressure(growth_bytes)?;
        }
        if let Some(reservation) = reservation {
            return Ok(reservation);
        }
        if pool == MemoryPool::SegmentArena {
            if let Some(reservation) = self.try_reserve_memory_growth(growth_bytes) {
                return Ok(reservation);
            }
        }

        let accounting = self.memory_accounting();
        let used = accounting.total_used_bytes();
        if pool == MemoryPool::SegmentArena {
            let store = self.db().store();
            if store.reclaimable_segment_bytes() > 0 || self.try_reclaim_history_tick() {
                let before = used;
                let mut reclaimed = 0;
                for _ in 0..MAX_PRESSURE_TICKS {
                    let history_tick_ran = self.try_reclaim_history_tick();
                    let pressure_advanced = store.pressure_consolidation_tick();
                    let maintenance_advanced = store.run_maintenance().is_ok();
                    if !history_tick_ran && !pressure_advanced && !maintenance_advanced {
                        break;
                    }
                    let reservation = self.try_reserve_memory_growth(growth_bytes);
                    let after = accounting.total_used_bytes();
                    reclaimed = before.saturating_sub(after);
                    if let Some(reservation) = reservation {
                        accounting.record_pressure_reclamation(reclaimed);
                        return Ok(reservation);
                    }
                }
                accounting.record_pressure_reclamation(reclaimed);
            }
        }

        self.refresh_memory_accounting();
        accounting.record_admission_denied();
        let op = operation();
        Err(RedDBError::InvalidOperation(
            self.didactic_budget_error(&op, growth_bytes),
        ))
    }

    /// Drain before admitting a new mutation, never after acknowledging it or
    /// inside an unfinished WAL capture. Keep checkpoint workspace below the
    /// shared ceiling by starting at three quarters of the resident arena share.
    /// A checkpoint is also taken here when a large collection's changes are
    /// about to outgrow a delta.
    /// Before an autocommit statement: a checkpoint may be due by memory or
    /// by write volume.
    pub(super) fn checkpoint_before_statement(&self) -> RedDBResult<()> {
        self.checkpoint_when_due(0, CheckpointBoundary::Statement)
    }

    /// While a statement admits the growth of its own rows: by memory only.
    /// By volume there too, one UPDATE of 24,000 rows took six checkpoints
    /// between its chunks: 24 s instead of 10.6, with every other writer
    /// held through each of them.
    pub(super) fn drain_committed_writes_under_pressure(
        &self,
        growth_bytes: u64,
    ) -> RedDBResult<()> {
        self.checkpoint_when_due(growth_bytes, CheckpointBoundary::Growth)
    }

    pub(super) fn checkpoint_when_due(
        &self,
        growth_bytes: u64,
        boundary: CheckpointBoundary,
    ) -> RedDBResult<()> {
        let store = self.inner.db.snapshot().store();
        if self.inner.db.snapshot().options().read_only
            || self.inner.lifecycle.phase() != super::lifecycle::Phase::Ready
            || !store.is_paged()
            // A preflighted bulk UPDATE keeps the reentrant publication lock
            // across its durable chunks. Only the boundary before the next
            // capture can checkpoint under that lock, never row admission.
            || (boundary != CheckpointBoundary::LargeUpdateChunk
                && store.vault_publication_lock.is_owned_by_current_thread())
            || crate::storage::UnifiedStore::deferred_store_wal_capture_active()
            || self.current_xid().is_some()
        {
            return Ok(());
        }
        let threshold = store
            .config()
            .resident_memory_bytes_max
            .map(|limit| self.memory_accounting().working_set_target(limit))
            .map(|limit| limit.saturating_sub(limit / 4));
        let memory = threshold.is_some_and(|threshold| {
            self.memory_accounting()
                .used_bytes(MemoryPool::SegmentArena)
                .saturating_add(growth_bytes)
                >= threshold
        });
        // By volume too: see `collection_outgrowing_its_delta`.
        let outgrowing = if memory || boundary == CheckpointBoundary::Growth {
            None
        } else {
            store.collection_outgrowing_its_delta()
        };
        if !memory && outgrowing.is_none() {
            return Ok(());
        }
        // Never wait while a caller may hold row/index locks. A competing
        // publisher can complete first; ordinary admission remains authoritative.
        let Some(_publication) = store.vault_publication_lock.try_lock() else {
            return Ok(());
        };
        match (&outgrowing, threshold) {
            (Some(collection), _) => {
                if let Some(seconds_apart) = store.note_volume_checkpoint() {
                    tracing::warn!(
                        target: "reddb::checkpoint",
                        collection = %collection,
                        seconds_apart,
                        "checkpoints by write volume are close together"
                    );
                }
            }
            (None, Some(threshold)) => {
                if store.segment_memory_bytes().saturating_add(growth_bytes) < threshold {
                    return Ok(());
                }
            }
            (None, None) => return Ok(()),
        }
        // A checkpoint by volume may leave a table a scan holds for later,
        // as a periodic one may: copying it would hold this statement and
        // every other writer for the whole table. One by memory pressure may
        // not: it is taken to make resident rows evictable, and a deferred
        // table keeps every changed row resident and its WAL uncut.
        self.checkpoint_for_pressure(outgrowing.is_some())
    }

    fn checkpoint_for_pressure(&self, by_volume: bool) -> RedDBResult<()> {
        let deferral = if by_volume
            && self.reader_deferral_available()
            && crate::storage::unified::store::volume_checkpoint_deferral_enabled()
        {
            crate::storage::unified::store::ReaderDeferral::Allowed
        } else {
            crate::storage::unified::store::ReaderDeferral::Never
        };
        self.checkpoint_local_with(deferral, None)
    }

    /// Run on the runtime's single maintenance worker. Enter through normal
    /// checkpoint admission, with no statement, range or publication lock held.
    pub(super) fn checkpoint_pending_delta(&self, threshold: usize) -> RedDBResult<bool> {
        // Allocator pressure must not wait for cluster quiescence or a repair.
        self.checkpoint_delta_if_due(threshold, None, &mut None, || {
            Some(std::time::Duration::ZERO)
        })
    }

    pub(super) fn checkpoint_cluster_delta(
        &self,
        threshold: usize,
        pending: &mut Option<ClusterCheckpointWindow>,
        quiet: impl FnOnce() -> Option<std::time::Duration>,
    ) -> RedDBResult<bool> {
        self.checkpoint_delta_if_due(
            threshold,
            Some(cluster_large_delta_bytes(threshold)),
            pending,
            quiet,
        )
    }

    fn checkpoint_delta_if_due(
        &self,
        threshold: usize,
        wal_limit: Option<u64>,
        pending: &mut Option<ClusterCheckpointWindow>,
        quiet: impl FnOnce() -> Option<std::time::Duration>,
    ) -> RedDBResult<bool> {
        let db = self.db();
        if self.inner.lifecycle.phase() != super::lifecycle::Phase::Ready
            || db.options().read_only
            || db.options().auto_checkpoint_pages == 0
            || !self.reader_deferral_available()
        {
            return Ok(false);
        }
        let Some((rows, wal)) = db.store().checkpoint_delta_progress(threshold, wal_limit) else {
            *pending = None;
            return Ok(false);
        };
        let started = std::time::Instant::now();
        let quiet = quiet();
        #[cfg(not(target_family = "wasm"))]
        let repairing = quiet.is_none()
            && self.cluster_coordinator().is_some_and(|coord| {
                !coord.supervisor().has_valid_cluster_lease() || coord.checkpoint_recovery_pending()
            });
        #[cfg(target_family = "wasm")]
        let repairing = false;
        if !ClusterCheckpointWindow::ready(pending, started, threshold, rows, wal, quiet, repairing)
        {
            return Ok(false);
        }
        let waited_ms = pending
            .take()
            .map(|w| started.duration_since(w.first).as_millis() as u64);
        if !self.hardware_governor().should_shed_background() {
            self.try_reclaim_history_burst();
        }
        self.checkpoint_for_pressure(true)?;
        tracing::info!(
            target: "reddb::checkpoint",
            elapsed_ms = started.elapsed().as_millis() as u64,
            waited_ms,
            rows,
            wal,
            "background checkpoint completed"
        );
        Ok(true)
    }

    pub(super) fn try_reserve_memory_growth(
        &self,
        growth_bytes: u64,
    ) -> Option<MemoryReservation<'_>> {
        let mut reservations = self.inner.memory_reservations.lock();
        self.refresh_memory_accounting_with_reservations(&mut reservations);
        if !self
            .memory_accounting()
            .try_reserve_mutation_growth(growth_bytes)
        {
            return None;
        }
        reservations.reserved_bytes += growth_bytes;
        self.inner
            .accounting_has_pending_reservations
            .store(true, std::sync::atomic::Ordering::Release);
        Some(MemoryReservation {
            reservations: &self.inner.memory_reservations,
            bytes: growth_bytes,
        })
    }

    fn didactic_budget_error(&self, _operation: &str, growth_bytes: u64) -> String {
        let accounting = self.memory_accounting();
        let budget = accounting.budget().resolved_bytes;
        let reserved = self.inner.memory_reservations.lock().reserved_bytes;
        let used = accounting.total_used_bytes().saturating_add(reserved);
        let shortfall = used.saturating_add(growth_bytes).saturating_sub(budget);
        let percent_used = used.saturating_mul(100).checked_div(budget).unwrap_or(100);
        let mut pools = accounting.snapshot();
        pools.sort_by_key(|usage| std::cmp::Reverse(usage.used_bytes));
        let consumers = pools
            .iter()
            .take(3)
            .map(|usage| {
                format!(
                    "{} {}",
                    didactic_pool_name(usage.pool),
                    format_mib(usage.used_bytes)
                )
            })
            .collect::<Vec<_>>()
            .join(", ");

        format!(
            "operation needs ~{shortfall} bytes over budget {budget} ({percent_used}% used); \
             largest consumers: {consumers}; {reserved} bytes reserved - raise the budget or reclaim (see red.stats budget)"
        )
    }
}

pub(crate) fn estimate_columnar_rows_growth(schema: &[String], rows: &[Vec<Value>]) -> u64 {
    let kind_slot = schema.iter().position(|s| s == "kind");
    let queue_slot = schema.iter().position(|s| s == "queue");
    let dedup_slot = schema.iter().position(|s| s == "dedup_key");
    let key_slot = schema.iter().position(|s| s == "key");
    let base_per_row = entity_base_bytes()
        .saturating_add((schema.len() as u64).saturating_mul(std::mem::size_of::<Value>() as u64));
    let mut total = 0u64;
    for row in rows {
        let mut row_bytes = base_per_row;
        if kind_slot.is_some() || queue_slot.is_some() || dedup_slot.is_some() {
            row_bytes = row_bytes.saturating_add(
                crate::storage::unified::memory_size::queue_dedup_growth_bytes(
                    kind_slot.and_then(|i| row.get(i)),
                    queue_slot.and_then(|i| row.get(i)),
                    dedup_slot.and_then(|i| row.get(i)),
                ) as u64,
            );
        }
        if let Some(i) = key_slot {
            row_bytes = row_bytes.saturating_add(
                crate::storage::unified::memory_size::key_lookup_growth_bytes(row.get(i)) as u64,
            );
        }
        for val in row {
            row_bytes =
                row_bytes
                    .saturating_add(
                        crate::storage::unified::memory_size::value_heap_bytes(val) as u64
                    )
                    .saturating_add(
                        crate::storage::unified::memory_size::zone_growth_bytes(val) as u64
                    );
        }
        total = total.saturating_add(row_bytes);
    }
    total
}

pub(crate) fn estimate_row_growth(fields: &[(String, Value)]) -> u64 {
    let field = |name: &str| {
        fields
            .iter()
            .find(|(field, _)| field == name)
            .map(|(_, value)| value)
    };
    entity_base_bytes()
        .saturating_add(
            crate::storage::unified::memory_size::queue_dedup_growth_bytes(
                field("kind"),
                field("queue"),
                field("dedup_key"),
            ) as u64,
        )
        .saturating_add(
            crate::storage::unified::memory_size::key_lookup_growth_bytes(
                fields
                    .iter()
                    .find(|(name, _)| name == "key")
                    .map(|(_, value)| value),
            ) as u64,
        )
        .saturating_add(estimate_value_fields_bytes(fields))
        .saturating_add(
            fields
                .iter()
                .map(|(_, value)| {
                    crate::storage::unified::memory_size::zone_growth_bytes(value) as u64
                })
                .fold(0, u64::saturating_add),
        )
}

pub(crate) fn estimate_timeseries_point_growth(
    metric: &str,
    tags: &std::collections::HashMap<String, String>,
    fields: &[(String, Value)],
) -> u64 {
    entity_base_bytes()
        .saturating_add(64)
        .saturating_add(metric.len() as u64)
        .saturating_add(
            tags.iter()
                .map(|(name, value)| {
                    FIELD_BASE_BYTES
                        .saturating_add(name.len() as u64)
                        .saturating_add(value.len() as u64)
                })
                .fold(0, u64::saturating_add),
        )
        .saturating_add(estimate_value_fields_bytes(fields))
}

pub(crate) fn estimate_index_growth(rows: &[Vec<(String, Value)>], columns: &[String]) -> u64 {
    estimate_index_growth_iter(rows.iter().map(Vec::as_slice), columns)
}

pub(crate) fn estimate_index_growth_for_entities(
    rows: &[(crate::storage::unified::EntityId, Vec<(String, Value)>)],
    columns: &[String],
) -> u64 {
    estimate_index_growth_iter(rows.iter().map(|(_, fields)| fields.as_slice()), columns)
}

/// Streaming equivalent of [`estimate_index_growth_for_entities`] for one
/// entity's projected column values (no `Vec<(String, Value)>` materialization).
#[inline]
pub(crate) fn estimate_index_entry_growth_values<'a>(
    values: impl IntoIterator<Item = &'a Value>,
) -> u64 {
    values.into_iter().fold(INDEX_ENTRY_BYTES, |acc, value| {
        acc.saturating_add(estimate_value_bytes(value))
    })
}

fn estimate_index_growth_iter<'a>(
    rows: impl Iterator<Item = &'a [(String, Value)]>,
    columns: &[String],
) -> u64 {
    rows.map(|fields| {
        INDEX_ENTRY_BYTES.saturating_add(
            columns
                .iter()
                .filter_map(|column| {
                    fields
                        .iter()
                        .find(|(name, _)| name == column)
                        .map(|(_, value)| estimate_value_bytes(value))
                })
                .fold(0, u64::saturating_add),
        )
    })
    .fold(0, u64::saturating_add)
}

fn estimate_value_bytes(value: &Value) -> u64 {
    (crate::storage::unified::memory_size::value_heap_bytes(value) as u64).max(16)
}

fn entity_base_bytes() -> u64 {
    std::mem::size_of::<UnifiedEntity>() as u64
}

fn estimate_value_fields_bytes(fields: &[(String, Value)]) -> u64 {
    fields
        .iter()
        .map(|(name, value)| {
            FIELD_BASE_BYTES
                .saturating_add(name.len() as u64)
                .saturating_add(estimate_value_bytes(value))
        })
        .fold(0, u64::saturating_add)
}

fn didactic_pool_name(pool: MemoryPool) -> &'static str {
    match pool {
        MemoryPool::SegmentArena => "segments",
        MemoryPool::PageCache => "page-cache",
        MemoryPool::IndexMemory => "indexes",
        MemoryPool::BlobCacheL1 => "blob-l1",
        MemoryPool::WalBuffers => "wal-buffers",
        MemoryPool::QueryBuffers => "query-buffers",
    }
}

fn format_mib(bytes: u64) -> String {
    let mib_tenths = bytes.saturating_mul(10) / (1 << 20);
    format!("{}.{} MiB", mib_tenths / 10, mib_tenths % 10)
}

#[allow(dead_code)]
fn _assert_all_pools_named() {
    for pool in MEMORY_POOLS {
        let _ = didactic_pool_name(pool);
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn failure_detection_and_mirror_repair_are_not_wal_idle_time() {
        use super::ClusterCheckpointWindow;
        use std::time::{Duration, Instant};
        let start = Instant::now();
        let mut pending = None;
        let mut ready = |ms, quiet| {
            ClusterCheckpointWindow::ready(
                &mut pending,
                start + Duration::from_millis(ms),
                1024,
                1100,
                80 * 1024 * 1024,
                quiet,
                false,
            )
        };
        let quiet = Some(Duration::from_millis(2250));
        assert!(!ready(0, quiet));
        assert!(!ready(1000, quiet));
        assert!(!ready(2100, None));
        assert!(!ready(4349, quiet));
        assert!(ready(4350, quiet));
        assert!(ready(30000, None));
    }

    #[test]
    fn returning_peer_does_not_open_a_checkpoint_gap_before_the_first_transfer() {
        use super::ClusterCheckpointWindow;
        use std::time::{Duration, Instant};
        let start = Instant::now();
        let mut pending = None;
        let mut ready = |ms, recovering: bool| {
            ClusterCheckpointWindow::ready(
                &mut pending,
                start + Duration::from_millis(ms),
                1024,
                1100,
                80 * 1024 * 1024,
                (!recovering).then_some(Duration::from_millis(2250)),
                recovering,
            )
        };
        assert!(!ready(0, false));
        assert!(!ready(29900, true)); // Member still missing.
        assert!(!ready(30060, false)); // Heartbeat, no transfer yet.
        assert!(!ready(30180, true)); // First transfer.
        assert!(!ready(32429, false));
        assert!(ready(32430, false));
    }

    #[test]
    fn cluster_attachment_deltas_cut_early_and_stagger_the_first_publication() {
        use std::time::Instant;
        let now = Instant::now();
        let ready = |threshold, rows, wal| {
            ClusterCheckpointWindow::ready(&mut None, now, threshold, rows, wal, None, false)
        };
        let first = CLUSTER_DELTA_ROWS / 2;
        let mib = 1024 * 1024;
        // Continuous writes. None of the nodes should have had to accumulate
        // 64+ MiB on slow storage where large-row checkpoints threaten the 30 s
        // HTTP handler deadline.
        assert!(!ready(first, 160, 16 * mib - 1));
        assert!(ready(first, 160, 16 * mib));
        assert!(!ready(CLUSTER_DELTA_ROWS, 160, 16 * mib));
        assert!(ready(CLUSTER_DELTA_ROWS, 320, 32 * mib));
        assert!(ready(first, 1278, 225_663_863));
        // The lower sampling limit must not admit ordinary rows or an empty WAL delta.
        assert!(!ready(first, 256, 16 * mib));
        assert!(!ready(first, 0, 16 * mib));
    }

    #[test]
    fn mixed_receipts_and_attachments_do_not_wait_for_quiet_after_the_byte_cut() {
        let ready = |rows, wal| {
            ClusterCheckpointWindow::ready(
                &mut None,
                std::time::Instant::now(),
                CLUSTER_DELTA_ROWS,
                rows,
                wal,
                None,
                false,
            )
        };
        let cut = 32 * 1024 * 1024;
        assert!(!ready(440, cut - 1));
        assert!(ready(440, cut));
        assert!(!ready(512, cut));
        // 100 KiB receipt batches (~370 rows) cut by 32 MiB instead of accumulating
        // past 64 MiB and stalling overlapping writers past the 30 s HTTP deadline.
        assert!(ready(320, cut));
        // Samples from the two checkpoints overlapping the 100 kB receipt
        // timeout and the 200 kB document timeout, respectively.
        assert!(ready(2881, 216_232_461));
        assert!(ready(2309, 223_483_732));
    }

    #[test]
    fn cluster_attachment_deltas_preserve_repair_priority_and_wal_cap() {
        use std::time::{Duration, Instant};
        let start = Instant::now();
        let mut pending = None;
        let mut ready = |seconds, wal, repairing| {
            ClusterCheckpointWindow::ready(
                &mut pending,
                start + Duration::from_secs(seconds),
                CLUSTER_DELTA_ROWS,
                90,
                wal,
                None,
                repairing,
            )
        };
        assert!(!ready(0, 32 * 1024 * 1024, true));
        assert!(!ready(1, 33 * 1024 * 1024, false));
        assert!(!ready(61, 34 * 1024 * 1024, true));
        assert!(!ready(62, 35 * 1024 * 1024, false));
        assert!(ready(63, CLUSTER_DELTA_WAL_BYTES, true));
    }

    #[test]
    fn cluster_attachment_deltas_publish_below_the_row_trigger_and_reopen() {
        use crate::api::DurabilityMode;
        let dir = tempfile::tempdir().unwrap();
        let options = RedDBOptions::persistent(dir.path().join("attachments.rdb"))
            .with_storage_profile(crate::StorageDeployPreset::Cluster.selection())
            .unwrap()
            .with_durability_mode(DurabilityMode::WalDurableGrouped);
        let rt = RedDBRuntime::with_options(options.clone()).unwrap();
        rt.execute_query("CREATE TABLE attachments (id INTEGER PRIMARY KEY, payload TEXT)")
            .unwrap();
        rt.execute_query("INSERT INTO attachments (id, payload) VALUES (1, 'initial')")
            .unwrap();
        rt.checkpoint().unwrap();

        // Scale down the row trigger so one incompressible attachment crosses
        // the byte trigger without writing a large fixture.
        let mut state = 0x1234_5678_u32;
        let text: String = (0..512 * 1024)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 17;
                state ^= state << 5;
                char::from(b'!' + (state % 90) as u8)
            })
            .collect();
        let payload = Value::text(text);
        rt.execute_query_with_params(
            "INSERT INTO attachments (id, payload) VALUES (2, $1)",
            std::slice::from_ref(&payload),
        )
        .unwrap();
        assert!(!rt.checkpoint_pending_delta(8).unwrap());
        assert!(rt.checkpoint_cluster_delta(8, &mut None, || None).unwrap());
        assert!(!rt.checkpoint_cluster_delta(8, &mut None, || None).unwrap());
        drop(rt);

        let reopened = RedDBRuntime::with_options(options).unwrap();
        let result = reopened
            .execute_query("SELECT payload FROM attachments WHERE id = 2")
            .unwrap();
        assert_eq!(result.result.records.len(), 1);
        assert_eq!(result.result.records[0].get("payload"), Some(&payload));
    }

    #[test]
    fn cluster_wal_limit_triggers_below_the_distinct_row_threshold() {
        use crate::api::DurabilityMode;
        use std::time::Instant;

        let dir = tempfile::tempdir().unwrap();
        let options = RedDBOptions::persistent(dir.path().join("small-range.rdb"))
            .with_storage_profile(crate::StorageDeployPreset::Cluster.selection())
            .unwrap()
            .with_durability_mode(DurabilityMode::WalDurableGrouped);
        let rt = RedDBRuntime::with_options(options).unwrap();
        rt.execute_query("CREATE TABLE attachments (id INTEGER PRIMARY KEY, payload TEXT)")
            .unwrap();
        rt.execute_query("INSERT INTO attachments (id, payload) VALUES (1, 'initial')")
            .unwrap();
        rt.checkpoint().unwrap();
        for n in 1..=4 {
            rt.execute_query(&format!(
                "UPDATE attachments SET payload = 'v{n}' WHERE id = 1"
            ))
            .unwrap();
        }

        // Use the current WAL size as a small, exact limit for the storage check.
        let store = rt.db().store();
        let (rows, wal) = store.checkpoint_delta_progress(0, None).unwrap();
        assert!(rows < CLUSTER_DELTA_ROWS && wal > 0);
        let progress = |limit| store.checkpoint_delta_progress(CLUSTER_DELTA_ROWS, limit);
        assert_eq!(progress(None), None);
        assert_eq!(progress(Some(wal + 1)), None);
        assert_eq!(progress(Some(wal)), Some((rows, wal)));
        assert!(ClusterCheckpointWindow::ready(
            &mut None,
            Instant::now(),
            CLUSTER_DELTA_ROWS,
            rows,
            CLUSTER_DELTA_WAL_BYTES,
            None,
            true,
        ));
    }

    #[test]
    fn repair_can_delay_age_only_checkpoint_but_never_resource_limits() {
        use super::{ClusterCheckpointWindow, CLUSTER_DELTA_ROWS};
        use std::time::{Duration, Instant};
        let start = Instant::now();
        let mut pending = None;
        let threshold = CLUSTER_DELTA_ROWS / 2;
        let mut ready = |ms, repairing: bool, rows, wal| {
            ClusterCheckpointWindow::ready(
                &mut pending,
                start + Duration::from_millis(ms),
                threshold,
                rows,
                wal,
                (!repairing).then_some(Duration::from_millis(2250)),
                repairing,
            )
        };
        assert!(!ready(0, false, threshold, 1));
        assert!(!ready(30000, true, threshold, 1));
        assert!(!ready(32249, false, threshold, 1));
        assert!(ready(32250, false, threshold, 1));
        assert!(ready(33000, true, CLUSTER_DELTA_ROWS, 1));
        assert!(ready(34000, true, threshold, 256 * 1024 * 1024));
        assert!(!ready(59999, true, threshold, 2));
        assert!(ready(60000, true, threshold, 2));
    }

    #[test]
    fn cluster_checkpoint_window_waits_for_wal_quiet_but_caps_rows_bytes_and_age() {
        use super::{ClusterCheckpointWindow, CLUSTER_DELTA_ROWS};
        use std::time::{Duration, Instant};
        let start = Instant::now();
        let threshold = CLUSTER_DELTA_ROWS / 2;
        let mut pending = None;
        let mut ready = |millis, rows, wal| {
            ClusterCheckpointWindow::ready(
                &mut pending,
                start + Duration::from_millis(millis),
                threshold,
                rows,
                wal,
                Some(Duration::from_secs(1)),
                false,
            )
        };
        assert!(!ready(0, threshold, 1));
        assert!(!ready(800, threshold, 2));
        assert!(!ready(1799, threshold, 2));
        assert!(ready(1800, threshold, 2));
        assert!(!ready(2000, CLUSTER_DELTA_ROWS - 1, 3));
        assert!(ready(2100, CLUSTER_DELTA_ROWS, 4));
        assert!(ready(2200, threshold, 256 * 1024 * 1024));
        assert!(!ready(29999, threshold, 5));
        assert!(ready(30000, threshold, 6));
    }

    use super::*;
    use crate::{RedDBOptions, RedDBRuntime};

    #[test]
    fn concurrent_growth_cannot_spend_the_same_headroom() {
        let runtime =
            RedDBRuntime::with_options(RedDBOptions::in_memory().with_memory_budget(128 * 1024))
                .expect("runtime");
        runtime.refresh_memory_accounting();
        let headroom = runtime.memory_accounting().budget().resolved_bytes
            - runtime.memory_accounting().total_used_bytes();
        let barrier = std::sync::Barrier::new(2);
        let admitted = std::sync::atomic::AtomicUsize::new(0);
        std::thread::scope(|scope| {
            for _ in 0..2 {
                scope.spawn(|| {
                    barrier.wait();
                    let reservation = runtime.admit_non_evictable_growth(
                        MemoryPool::SegmentArena,
                        "concurrent growth",
                        headroom,
                    );
                    if reservation.is_ok() {
                        admitted.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                    barrier.wait();
                    drop(reservation);
                });
            }
        });
        assert_eq!(
            admitted.load(std::sync::atomic::Ordering::Relaxed),
            1,
            "only one writer may reserve the available headroom"
        );
        let _reservation = runtime
            .admit_non_evictable_growth(MemoryPool::SegmentArena, "released growth", headroom)
            .expect("unused reservations are reusable");
    }

    fn runtime_with_headroom() -> (RedDBRuntime, u64) {
        let runtime =
            RedDBRuntime::with_options(RedDBOptions::in_memory().with_memory_budget(128 * 1024))
                .expect("runtime");
        runtime.refresh_memory_accounting();
        let headroom = runtime.memory_accounting().budget().resolved_bytes
            - runtime.memory_accounting().total_used_bytes();
        (runtime, headroom)
    }

    #[test]
    fn sampling_preserves_active_reservations_across_pools() {
        let (runtime, headroom) = runtime_with_headroom();
        let segment_bytes = headroom / 2;
        let segment = runtime
            .admit_non_evictable_growth(MemoryPool::SegmentArena, "segment", segment_bytes)
            .expect("segment reservation");
        let index = runtime
            .admit_non_evictable_growth(MemoryPool::IndexMemory, "index", headroom - segment_bytes)
            .expect("index uses only remaining headroom");
        std::thread::scope(|scope| {
            scope.spawn(|| {
                for _ in 0..16 {
                    runtime.refresh_memory_accounting();
                }
            });
            scope.spawn(|| {
                for _ in 0..16 {
                    assert!(runtime
                        .admit_non_evictable_growth(
                            MemoryPool::IndexMemory,
                            "no remaining headroom",
                            1,
                        )
                        .is_err());
                }
            });
        });
        drop(segment);
        let replacement = runtime
            .admit_non_evictable_growth(
                MemoryPool::SegmentArena,
                "reuse only completed segment",
                segment_bytes,
            )
            .expect("completed reservation can be reconciled while index remains active");
        assert!(runtime
            .admit_non_evictable_growth(MemoryPool::IndexMemory, "index is still reserved", 1,)
            .is_err());
        drop((index, replacement));
        let _reservation = runtime
            .admit_non_evictable_growth(MemoryPool::SegmentArena, "all released", headroom)
            .expect("all unused headroom returns");
    }

    #[test]
    fn failed_growth_is_resampled_before_its_reservation_returns() {
        let (runtime, _) = runtime_with_headroom();
        let store = runtime.db().store();
        store.create_collection("partial").expect("collection");
        runtime.refresh_memory_accounting();
        let budget = runtime.memory_accounting().budget().resolved_bytes;
        let before = runtime.memory_accounting().total_used_bytes();
        let result: RedDBResult<()> = (|| {
            let _reservation = runtime.admit_non_evictable_growth(
                MemoryPool::SegmentArena,
                "partial operation",
                budget - before,
            )?;
            store
                .insert_auto(
                    "partial",
                    UnifiedEntity::vector(
                        crate::storage::EntityId::new(0),
                        "partial",
                        vec![1.0; 1024],
                    ),
                )
                .expect("resident write before error");
            Err(RedDBError::InvalidOperation(
                "failure after write".to_string(),
            ))
        })();
        assert!(result.is_err());
        assert!(
            runtime
                .admit_non_evictable_growth(
                    MemoryPool::SegmentArena,
                    "old headroom",
                    budget - before,
                )
                .is_err(),
            "a failed operation can still leave resident data"
        );
        let after = runtime.memory_accounting().total_used_bytes();
        assert!(after > before);
        let _reservation = runtime
            .admit_non_evictable_growth(
                MemoryPool::IndexMemory,
                "actual remaining headroom",
                budget - after,
            )
            .expect("completed reservation is replaced by resident usage, not leaked");
    }

    #[test]
    fn unwinding_releases_unused_reservations() {
        let (runtime, headroom) = runtime_with_headroom();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _reservation = runtime
                .admit_non_evictable_growth(MemoryPool::SegmentArena, "unwinding", headroom)
                .expect("reservation");
            panic!("operation failed");
        }));
        assert!(result.is_err());
        let _reservation = runtime
            .admit_non_evictable_growth(MemoryPool::SegmentArena, "after unwind", headroom)
            .expect("unwinding cannot leak an unused reservation");
    }

    #[test]
    fn timeseries_index_admission_keeps_the_segment_reservation() {
        let (runtime, _) = runtime_with_headroom();
        runtime
            .execute_query("CREATE TIMESERIES samples")
            .expect("timeseries");
        runtime
            .execute_query("CREATE INDEX body_idx ON samples (body) USING HASH")
            .expect("index");
        // This test isolates nested mutation reservations. Initialize the
        // durable result-cache format before measuring the exact headroom so
        // the read used to prove the rejected write stayed atomic does not
        // consume unrelated metadata bytes inside that accounting window.
        runtime
            .execute_query("SELECT * FROM samples")
            .expect("initialize read metadata");
        runtime.refresh_memory_accounting();
        let headroom = runtime.memory_accounting().budget().resolved_bytes
            - runtime.memory_accounting().total_used_bytes();
        let fields = vec![("body".to_string(), Value::text("pending"))];
        let segment_bytes =
            estimate_timeseries_point_growth("cpu", &std::collections::HashMap::new(), &fields);
        let index_bytes =
            estimate_index_growth(std::slice::from_ref(&fields), &["body".to_string()]);
        let held = runtime
            .admit_non_evictable_growth(
                MemoryPool::IndexMemory,
                "competing writer",
                headroom - segment_bytes - index_bytes / 2,
            )
            .expect("leave enough for the segment alone");
        let sql = "INSERT INTO samples (metric, value, body) VALUES ('cpu', 1.0, 'pending')";
        let error = runtime
            .execute_query(sql)
            .expect_err("combined segment and index must fit");
        assert!(error.to_string().contains("bytes reserved"), "{error}");
        assert!(runtime
            .execute_query("SELECT * FROM samples")
            .expect("read after denial")
            .result
            .records
            .is_empty());
        // The failed nested admission releases its segment reservation while
        // the other writer remains active.
        let _remaining = runtime
            .admit_non_evictable_growth(
                MemoryPool::SegmentArena,
                "returned segment",
                segment_bytes + index_bytes / 2,
            )
            .expect("failed insert releases its unused reservation");
        drop((_remaining, held));
        runtime
            .execute_query(sql)
            .expect("same insert fits after competing writer finishes");
        assert_eq!(
            runtime
                .execute_query("SELECT * FROM samples")
                .expect("read after insert")
                .result
                .records
                .len(),
            1
        );
    }

    #[test]
    fn row_indexes_must_fit_before_single_or_batch_insert() {
        for batch_size in [1, 3] {
            for explicit_indexes in [false, true] {
                let (runtime, _) = runtime_with_headroom();
                runtime
                    .execute_query("CREATE TABLE indexed_rows (id INT, body TEXT)")
                    .expect("table");
                if explicit_indexes {
                    runtime
                        .execute_query("CREATE INDEX id_hash ON indexed_rows (id) USING HASH")
                        .expect("id index");
                    runtime
                        .execute_query("CREATE INDEX body_hash ON indexed_rows (body) USING HASH")
                        .expect("body index");
                }
                runtime.refresh_memory_accounting();
                let headroom = runtime.memory_budget().resolved_bytes
                    - runtime.memory_accounting().total_used_bytes();
                let fields = vec![
                    ("id".to_string(), Value::Integer(1)),
                    ("body".to_string(), Value::text("payload")),
                ];
                let row_bytes = estimate_row_growth(&fields) * batch_size;
                let held = runtime
                    .admit_non_evictable_growth(
                        MemoryPool::SegmentArena,
                        "competing operation",
                        headroom - row_bytes,
                    )
                    .expect("leave room for rows but no indexes");
                let rows = (1..=batch_size)
                    .map(|id| format!("({id}, 'payload')"))
                    .collect::<Vec<_>>()
                    .join(", ");
                let sql = format!("INSERT INTO indexed_rows (id, body) VALUES {rows}");
                assert!(runtime.execute_query(&sql).is_err(),
                    "index growth must be reserved: batch={batch_size}, explicit={explicit_indexes}");
                assert!(runtime
                    .execute_query("SELECT * FROM indexed_rows")
                    .expect("read after rejection")
                    .result
                    .records
                    .is_empty());
                if !explicit_indexes {
                    assert!(
                        runtime
                            .index_store_ref()
                            .list_indices("indexed_rows")
                            .is_empty(),
                        "rejection must precede implicit index creation"
                    );
                }
                drop(held);
                runtime
                    .execute_query(&sql)
                    .expect("retry after competing reservation finishes");
                assert_eq!(
                    runtime
                        .execute_query("SELECT * FROM indexed_rows")
                        .expect("read after retry")
                        .result
                        .records
                        .len(),
                    batch_size as usize
                );
            }
        }
    }

    #[test]
    fn auto_index_disabled_does_not_reserve_a_phantom_index() {
        let runtime = RedDBRuntime::with_options(
            RedDBOptions::in_memory()
                .with_memory_budget(128 * 1024)
                .with_auto_index_id(false),
        )
        .expect("runtime");
        runtime
            .execute_query("CREATE TABLE unindexed_rows (id INT)")
            .expect("table");
        runtime.refresh_memory_accounting();
        let headroom =
            runtime.memory_budget().resolved_bytes - runtime.memory_accounting().total_used_bytes();
        let row_bytes = estimate_row_growth(&[("id".to_string(), Value::Integer(1))]);
        let _held = runtime
            .admit_non_evictable_growth(
                MemoryPool::SegmentArena,
                "competing operation",
                headroom - row_bytes,
            )
            .expect("leave exactly the row estimate");
        runtime
            .execute_query("INSERT INTO unindexed_rows (id) VALUES (1)")
            .expect("no index growth when auto-indexing is disabled");
        assert!(runtime
            .index_store_ref()
            .list_indices("unindexed_rows")
            .is_empty());
    }

    #[test]
    fn key_lookup_growth_must_fit_before_row_insert() {
        let runtime = RedDBRuntime::with_options(
            RedDBOptions::in_memory()
                .with_memory_budget(128 * 1024)
                .with_auto_index_id(false),
        )
        .expect("runtime");
        let ops = crate::runtime::impl_kv::KvAtomicOps::new(&runtime);
        let model = crate::catalog::CollectionModel::KV;
        ops.set(model, "keyed_rows", "seed", Value::Integer(0), None, false)
            .expect("keyed collection");
        runtime.refresh_memory_accounting();
        let headroom =
            runtime.memory_budget().resolved_bytes - runtime.memory_accounting().total_used_bytes();
        let value = Value::text("wanted");
        let fields = vec![
            ("key".to_string(), value.clone()),
            ("value".to_string(), Value::Integer(7)),
        ];
        let lookup_bytes =
            crate::storage::unified::memory_size::key_lookup_growth_bytes(Some(&value)) as u64;
        let row_without_lookup = estimate_row_growth(&fields) - lookup_bytes;
        let held = runtime
            .admit_non_evictable_growth(
                MemoryPool::SegmentArena,
                "competing operation",
                headroom - row_without_lookup,
            )
            .expect("leave space for the row but not its key lookup");
        let result = ops.set(
            model,
            "keyed_rows",
            "wanted",
            Value::Integer(7),
            None,
            false,
        );
        assert!(result
            .expect_err("key lookup growth exceeds remaining headroom")
            .to_string()
            .contains("over budget"));
        assert_eq!(
            ops.get(model, "keyed_rows", "wanted")
                .expect("read after rejection"),
            None
        );
        drop(held);
        ops.set(
            model,
            "keyed_rows",
            "wanted",
            Value::Integer(7),
            None,
            false,
        )
        .expect("retry after releasing headroom");
        assert_eq!(
            ops.get(model, "keyed_rows", "wanted")
                .expect("read after retry"),
            Some(Value::Integer(7))
        );
    }

    #[test]
    fn deleted_rows_in_the_growing_segment_remain_writable_under_pressure() {
        let mut runtime = RedDBRuntime::with_options(
            RedDBOptions::in_memory().with_memory_budget(2 * 1024 * 1024),
        )
        .expect("bounded runtime");
        // Pressure must make progress without racing the 200-ms background tick.
        drop(runtime.background_tasks.take());
        runtime
            .execute_query("CREATE TABLE growing_churn (id INTEGER, payload TEXT)")
            .expect("table");
        runtime
            .vcs_set_versioned("growing_churn", false)
            .expect("no retained history");
        let manager = runtime
            .db()
            .store()
            .get_collection("growing_churn")
            .expect("manager");
        for cycle in 0..96 {
            let deleted = runtime.execute_query("DELETE FROM growing_churn WHERE id >= 0");
            assert!(
                deleted.is_ok(),
                "cycle {cycle}: {deleted:?}; manager={:?}",
                manager.stats()
            );
            let payload = format!("cycle{cycle:03}_{}", "x".repeat(2048));
            let values = (1..=32)
                .map(|id| format!("({id}, '{payload}')"))
                .collect::<Vec<_>>()
                .join(",");
            let result = runtime.execute_query(&format!(
                "INSERT INTO growing_churn (id,payload) VALUES {values}"
            ));
            assert!(
                result.is_ok(),
                "cycle {cycle}: {result:?}; manager={:?}",
                manager.stats()
            );
            let count = runtime
                .execute_query("SELECT COUNT(*) AS n FROM growing_churn")
                .expect("visible rows");
            assert_eq!(count.result.records[0].get("n"), Some(&Value::Integer(32)));
            drop(count);
            runtime.invalidate_result_cache();
        }
        // Pressure reclaims only enough to admit the next operation. Finish
        // the paced cursor before checking that no obsolete versions remain.
        for _ in 0..64 {
            runtime.try_reclaim_history_tick();
            runtime.db().store().pressure_consolidation_tick();
            runtime
                .db()
                .store()
                .run_maintenance()
                .expect("settle consolidation");
        }
        assert_eq!(manager.count(), 32);
        let selected = runtime
            .execute_query("SELECT payload FROM growing_churn WHERE id = 1")
            .expect("latest live payload");
        assert_eq!(selected.result.records.len(), 1);
        assert_eq!(
            selected.result.records[0].get("payload"),
            Some(&Value::text(format!("cycle095_{}", "x".repeat(2048))))
        );
    }

    #[test]
    fn retained_memory_pressure_cannot_admit_growth_larger_than_the_budget() {
        let budget = 128 * 1024;
        let runtime =
            RedDBRuntime::with_options(RedDBOptions::in_memory().with_memory_budget(budget))
                .expect("runtime");
        let store = runtime.db().store();
        store.create_collection("pressure").expect("collection");
        let manager = store.get_collection("pressure").expect("manager");
        let ids = manager
            .bulk_insert(
                (1..=10)
                    .map(|id| {
                        UnifiedEntity::vector(
                            crate::storage::EntityId::new(id),
                            "pressure",
                            vec![1.0; 256],
                        )
                    })
                    .collect(),
            )
            .expect("bulk");
        manager.force_seal().expect("seal");
        for id in ids.iter().take(8) {
            manager.delete(*id).expect("delete");
        }
        assert!(manager.reclaimable_bytes() > 0);
        let result =
            runtime.admit_non_evictable_growth(MemoryPool::SegmentArena, "test growth", budget);
        assert!(
            result.is_err(),
            "reclamation cannot make budget plus live data fit"
        );
        assert!(
            manager.stats().consolidation.runs_completed > 0,
            "pressure ran consolidation"
        );
        let _reservation = runtime
            .admit_non_evictable_growth(MemoryPool::SegmentArena, "small growth", 1)
            .expect("small growth still fits after reclamation");
    }
}
