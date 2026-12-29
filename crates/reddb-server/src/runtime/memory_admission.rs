use crate::api::{RedDBError, RedDBResult};
use crate::storage::memory_pools::{MemoryPool, MEMORY_POOLS};
use crate::storage::unified::entity::UnifiedEntity;
use reddb_types::Value;

pub(super) const CLUSTER_DELTA_ROWS: usize = 2_048;
const _: () =
    assert!(CLUSTER_DELTA_ROWS <= crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX / 4);
const CLUSTER_BURST_ROW_CAP_MAX: usize =
    crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX / 2;
const CLUSTER_REPAIR_ROW_CAP_MAX: usize =
    crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX * 3 / 4;
const CLUSTER_DELTA_WAL_BYTES: u64 = 256 * 1024 * 1024;
const CLUSTER_CHECKPOINT_MIN_COOLDOWN: std::time::Duration = std::time::Duration::from_secs(10);
const CLUSTER_CHECKPOINT_MAX_COOLDOWN: std::time::Duration = std::time::Duration::from_secs(30);
const CLUSTER_CHECKPOINT_COOLDOWN_DUTY_FACTOR: u32 = 5;

pub(super) fn cluster_normal_row_cap(threshold: usize) -> usize {
    threshold
        .saturating_mul(4)
        .min(CLUSTER_BURST_ROW_CAP_MAX)
        .max(threshold)
}

pub(super) fn cluster_repair_row_cap(threshold: usize) -> usize {
    threshold
        .saturating_mul(6)
        .min(CLUSTER_REPAIR_ROW_CAP_MAX)
        .max(cluster_normal_row_cap(threshold))
}

pub(super) fn cluster_checkpoint_cooldown(elapsed: std::time::Duration) -> std::time::Duration {
    elapsed
        .saturating_mul(CLUSTER_CHECKPOINT_COOLDOWN_DUTY_FACTOR)
        .clamp(
            CLUSTER_CHECKPOINT_MIN_COOLDOWN,
            CLUSTER_CHECKPOINT_MAX_COOLDOWN,
        )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum BackgroundCheckpointSource {
    WalCap,
    LargeDelta,
    RowCap,
    RepairRowCap,
    QuietWindow,
    AgeCap,
    AllocatorPressure,
    AllocatorPressureCritical,
}

impl BackgroundCheckpointSource {
    pub(super) const fn as_str(self) -> &'static str {
        match self {
            Self::WalCap => "wal_cap",
            Self::LargeDelta => "large_delta",
            Self::RowCap => "row_cap",
            Self::RepairRowCap => "repair_row_cap",
            Self::QuietWindow => "quiet_window",
            Self::AgeCap => "age_cap",
            Self::AllocatorPressure => "allocator_pressure",
            Self::AllocatorPressureCritical => "allocator_pressure_critical",
        }
    }
}

fn cluster_large_delta_bytes(threshold: usize) -> u64 {
    (CLUSTER_DELTA_WAL_BYTES / 8) * threshold as u64 / CLUSTER_DELTA_ROWS as u64
}

#[derive(Debug, Clone, Copy)]
struct ActiveCheckpointWindow {
    first: std::time::Instant,
    changed: std::time::Instant,
    wal: u64,
    repair_deferred: bool,
}

pub(super) struct ClusterCheckpointWindow {
    active: Option<ActiveCheckpointWindow>,
    cooldown_until: Option<std::time::Instant>,
}

impl ClusterCheckpointWindow {
    fn clear_active(pending: &mut Option<Self>, now: std::time::Instant) {
        if let Some(window) = pending.as_mut() {
            window.active = None;
            if window.cooldown_until.is_none_or(|until| now >= until) {
                *pending = None;
            }
        }
    }

    pub(super) fn record_completed(
        pending: &mut Option<Self>,
        finished_at: std::time::Instant,
        elapsed: std::time::Duration,
    ) {
        let cooldown = cluster_checkpoint_cooldown(elapsed);
        *pending = Some(Self {
            active: None,
            cooldown_until: Some(finished_at + cooldown),
        });
    }

    #[cfg(test)]
    fn evaluate(
        pending: &mut Option<Self>,
        now: std::time::Instant,
        threshold: usize,
        rows: usize,
        wal: u64,
        quiet: Option<std::time::Duration>,
        repairing: bool,
    ) -> Option<BackgroundCheckpointSource> {
        Self::evaluate_with_snapshot_install(
            pending, now, threshold, rows, wal, quiet, repairing, false,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn evaluate_with_snapshot_install(
        pending: &mut Option<Self>,
        now: std::time::Instant,
        threshold: usize,
        rows: usize,
        wal: u64,
        quiet: Option<std::time::Duration>,
        repairing: bool,
        defer_row_cap: bool,
    ) -> Option<BackgroundCheckpointSource> {
        use std::time::Duration;
        let large_delta = rows != 0
            && wal >= cluster_large_delta_bytes(threshold)
            && (rows < threshold || wal >= CLUSTER_DELTA_WAL_BYTES / 2)
            && wal / rows as u64 > CLUSTER_DELTA_WAL_BYTES / 2 / CLUSTER_DELTA_ROWS as u64;
        if rows < threshold && wal < CLUSTER_DELTA_WAL_BYTES && !large_delta {
            Self::clear_active(pending, now);
            return None;
        }
        let state = pending.get_or_insert(Self {
            active: None,
            cooldown_until: None,
        });
        let in_cooldown = state.cooldown_until.is_some_and(|until| now < until);
        if !in_cooldown {
            state.cooldown_until = None;
        }
        let active = state.active.get_or_insert(ActiveCheckpointWindow {
            first: now,
            changed: now,
            wal,
            repair_deferred: false,
        });
        let age = now.duration_since(active.first);
        let effective_repairing = repairing || defer_row_cap;
        active.repair_deferred |= effective_repairing;
        if active.wal != wal || quiet.is_none() || effective_repairing {
            active.changed = now;
            active.wal = wal;
        }

        if wal >= CLUSTER_DELTA_WAL_BYTES {
            return Some(BackgroundCheckpointSource::WalCap);
        }
        if large_delta && !active.repair_deferred {
            return Some(BackgroundCheckpointSource::LargeDelta);
        }
        let repair_row_cap = cluster_repair_row_cap(threshold);
        if !defer_row_cap && rows >= repair_row_cap {
            return Some(
                if active.repair_deferred || effective_repairing || in_cooldown {
                    BackgroundCheckpointSource::RepairRowCap
                } else {
                    BackgroundCheckpointSource::RowCap
                },
            );
        }
        if in_cooldown || defer_row_cap {
            return None;
        }
        let normal_row_cap = cluster_normal_row_cap(threshold);
        if !active.repair_deferred && !effective_repairing && rows >= normal_row_cap {
            return Some(BackgroundCheckpointSource::RowCap);
        }
        if quiet.is_some_and(|period| now.duration_since(active.changed) >= period) {
            return Some(BackgroundCheckpointSource::QuietWindow);
        }
        if rows >= threshold
            && age >= Duration::from_secs(if active.repair_deferred { 60 } else { 30 })
        {
            return Some(BackgroundCheckpointSource::AgeCap);
        }
        None
    }

    #[cfg(test)]
    fn ready(
        pending: &mut Option<Self>,
        now: std::time::Instant,
        threshold: usize,
        rows: usize,
        wal: u64,
        quiet: Option<std::time::Duration>,
        repairing: bool,
    ) -> bool {
        Self::evaluate(pending, now, threshold, rows, wal, quiet, repairing).is_some()
    }
}

#[derive(Debug, Default)]
pub(super) struct MemoryReservations {
    pub(super) reserved_bytes: u64,
    pub(super) completed_bytes: u64,
    #[cfg(test)]
    pub(super) samples: usize,
}

#[derive(Debug)]
#[must_use = "hold the reservation until the operation finishes"]
pub(crate) struct MemoryReservation<'runtime> {
    reservations: &'runtime parking_lot::Mutex<MemoryReservations>,
    bytes: u64,
}

pub(super) struct OwnedMemoryReservation {
    runtime: crate::RedDBRuntime,
    bytes: u64,
}

pub(crate) struct QueryBufferReservation {
    accounting: std::sync::Arc<crate::storage::memory_pools::MemoryAccounting>,
    bytes: u64,
}

impl QueryBufferReservation {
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
        self.runtime
            .db()
            .store()
            .ensure_entity_replicable(&applied.entity)?;
        let growth = self.runtime.estimate_entity_mutation_growth(applied);
        self.runtime
            .check_memory_line(&applied.collection, growth)?;
        self.admit_growth(growth, "update")
    }

    pub(super) fn admit_growth(&mut self, growth: u64, operation: &str) -> RedDBResult<()> {
        const RESERVATION_QUANTUM_BYTES: u64 = 64 * 1024;
        if growth > self.available_bytes {
            let needed = growth - self.available_bytes;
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
    PostCommit,
    LargeUpdateChunk,
    Growth,
}

const VOLUME_CHECKPOINT_WAIT_MAX: std::time::Duration = std::time::Duration::from_secs(10);
const MAX_PRESSURE_TICKS: usize = 64;
const FIELD_BASE_BYTES: u64 = 64;
const INDEX_ENTRY_BYTES: u64 = 96;

impl crate::RedDBRuntime {
    pub(super) fn try_reserve_query_buffer(&self, bytes: usize) -> Option<QueryBufferReservation> {
        if !self.last_count_will_do(bytes as u64) {
            self.refresh_memory_accounting();
        }
        self.try_reserve_query_buffer_from_sample(bytes)
    }

    pub(super) fn try_reserve_query_buffer_for_result(
        &self,
        bytes: usize,
    ) -> Option<QueryBufferReservation> {
        const SMALL_RESULT_FAST_MAX_BYTES: usize = 64 * 1024;
        if bytes <= SMALL_RESULT_FAST_MAX_BYTES
            && !self.memory_accounting().has_plenty_of_room(bytes as u64)
            && self.nothing_changed_since_last_count()
        {
            if let Some(reservation) = self.try_reserve_query_buffer_from_sample(bytes) {
                return Some(reservation);
            }
        }
        self.try_reserve_query_buffer(bytes)
    }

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
        self.db()
            .store()
            .ensure_entity_replicable(&applied.entity)?;
        let growth = self.estimate_entity_mutation_growth(applied);
        self.check_memory_line(&applied.collection, growth)?;
        self.admit_non_evictable_growth(MemoryPool::SegmentArena, "update", growth)
    }

    fn estimate_entity_mutation_growth(
        &self,
        applied: &crate::application::entity::AppliedEntityMutation,
    ) -> u64 {
        self.estimate_new_version_growth(
            &applied.collection,
            &applied.pre_mutation_fields,
            &applied.entity,
            applied.replaced_entity.is_some(),
        )
    }

    pub(super) fn try_reserve_new_version(
        &self,
        collection: &str,
        version: &crate::storage::UnifiedEntity,
    ) -> Option<MemoryReservation<'_>> {
        let growth = self.estimate_new_version_growth(collection, &[], version, true);
        if !self.is_below_memory_line(collection, growth) {
            return None;
        }
        self.try_reserve_memory_growth(growth)
    }

    fn estimate_new_version_growth(
        &self,
        collection: &str,
        before: &[(String, Value)],
        entity: &crate::storage::UnifiedEntity,
        versioned: bool,
    ) -> u64 {
        let entity_bytes = crate::storage::unified::memory_size::entity_bytes(entity)
            .saturating_add(crate::storage::unified::memory_size::entity_zone_growth_bytes(entity));
        let key_growth = match &entity.data {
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
        let index_growth = self
            .index_store_ref()
            .estimate_update_growth(collection, before, entity, versioned);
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
}

thread_local! {
    static ACTIVE_WRITE_COLLECTION: std::cell::RefCell<Option<ActiveWrite>> =
        const { std::cell::RefCell::new(None) };
}

struct ActiveWrite {
    runtime: usize,
    collection: String,
    rows: usize,
}

pub(super) struct ActiveWriteCollectionGuard {
    previous: Option<ActiveWrite>,
    _announced: crate::storage::unified::store::AnnouncedRowsScope,
}

impl Drop for ActiveWriteCollectionGuard {
    fn drop(&mut self) {
        ACTIVE_WRITE_COLLECTION.with(|cell| {
            *cell.borrow_mut() = self.previous.take();
        });
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) enum WritePaceScope<'a> {
    None,
    Collection(&'a str),
    Collections(&'a [String]),
    Any,
}

impl WritePaceScope<'_> {
    fn matches(&self, collection: &str) -> bool {
        match self {
            Self::None => false,
            Self::Collection(name) => *name == collection,
            Self::Collections(names) => names.iter().any(|name| name == collection),
            Self::Any => true,
        }
    }
}

impl crate::RedDBRuntime {
    pub(super) fn with_active_write_collection<T>(
        &self,
        collection: &str,
        f: impl FnOnce() -> T,
    ) -> T {
        let _guard = self.begin_active_write(collection, 0);
        f()
    }

    pub(super) fn begin_active_write(
        &self,
        collection: &str,
        rows: usize,
    ) -> ActiveWriteCollectionGuard {
        let announced = crate::storage::unified::store::AnnouncedRowsScope::enter();
        let write = ActiveWrite {
            runtime: std::sync::Arc::as_ptr(&self.inner) as usize,
            collection: collection.to_owned(),
            rows: if announced.inside_one_with_rows() {
                0
            } else {
                rows
            },
        };
        ActiveWriteCollectionGuard {
            previous: ACTIVE_WRITE_COLLECTION.with(|cell| cell.borrow_mut().replace(write)),
            _announced: announced,
        }
    }

    fn take_rows_to_announce(&self) -> Option<(String, usize)> {
        ACTIVE_WRITE_COLLECTION.with(|cell| {
            cell.borrow_mut()
                .as_mut()
                .filter(|write| {
                    write.rows > crate::storage::unified::store::ROWS_NOT_ANNOUNCED
                        && write.runtime == std::sync::Arc::as_ptr(&self.inner) as usize
                })
                .map(|write| (write.collection.clone(), std::mem::take(&mut write.rows)))
        })
    }

    pub(crate) fn checkpoint_before_statement(&self) -> RedDBResult<()> {
        self.checkpoint_when_due(0, CheckpointBoundary::Statement)
    }

    pub(super) fn checkpoint_before_statement_for(
        &self,
        scope: WritePaceScope<'_>,
    ) -> RedDBResult<()> {
        self.checkpoint_when_due_for(0, CheckpointBoundary::Statement, Some(scope))
    }

    pub(super) fn checkpoint_after_commit_for(&self, scope: WritePaceScope<'_>) -> RedDBResult<()> {
        self.checkpoint_when_due_for(0, CheckpointBoundary::PostCommit, Some(scope))
    }

    pub(super) fn checkpoint_memory_pressure_only(&self) -> RedDBResult<()> {
        self.checkpoint_when_due_for(0, CheckpointBoundary::Growth, Some(WritePaceScope::None))
    }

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
        self.checkpoint_when_due_for(growth_bytes, boundary, None)
    }

    fn checkpoint_when_due_for(
        &self,
        growth_bytes: u64,
        boundary: CheckpointBoundary,
        explicit_scope: Option<WritePaceScope<'_>>,
    ) -> RedDBResult<()> {
        let store = self.inner.db.snapshot().store();
        if self.inner.db.snapshot().options().read_only
            || self.inner.lifecycle.phase() != super::lifecycle::Phase::Ready
            || !store.is_paged()
            || (boundary != CheckpointBoundary::LargeUpdateChunk
                && store.vault_publication_lock.is_owned_by_current_thread())
            || crate::storage::UnifiedStore::deferred_store_wal_capture_active()
            || self.current_xid().is_some()
        {
            return Ok(());
        }
        let deadline = std::time::Instant::now() + VOLUME_CHECKPOINT_WAIT_MAX;
        self.take_checkpoint_when_due(
            &store,
            growth_bytes,
            boundary,
            explicit_scope,
            deadline,
            None,
        )?;
        if boundary != CheckpointBoundary::Statement {
            return Ok(());
        }
        let Some((collection, rows)) = self.take_rows_to_announce() else {
            return Ok(());
        };
        let left = || deadline.saturating_duration_since(std::time::Instant::now());
        loop {
            let saved = store.saved_point(&collection);
            if store.admit_rows(&collection, rows, left()) {
                break;
            }
            let without_room = Some((collection.as_str(), rows, &saved));
            if !left().is_zero() {
                self.take_checkpoint_when_due(
                    &store,
                    growth_bytes,
                    boundary,
                    explicit_scope,
                    deadline,
                    without_room,
                )?;
            }
            drop(store.vault_publication_lock.try_lock_for(left()));
            if left().is_zero() || !store.checkpoint_makes_room(&collection, &saved) {
                if !store.admit_rows(&collection, rows, std::time::Duration::ZERO) {
                    store.announce_rows_without_room(&collection, rows);
                    #[cfg(test)]
                    store.note_room_event(&collection, "goes on without room");
                }
                break;
            }
        }
        Ok(())
    }

    fn take_checkpoint_when_due(
        &self,
        store: &std::sync::Arc<crate::storage::UnifiedStore>,
        growth_bytes: u64,
        boundary: CheckpointBoundary,
        explicit_scope: Option<WritePaceScope<'_>>,
        deadline: std::time::Instant,
        without_room: Option<(&str, usize, &crate::storage::unified::store::SavedPoint)>,
    ) -> RedDBResult<()> {
        let left = || deadline.saturating_duration_since(std::time::Instant::now());
        let touches = |name: &str| {
            if let Some(scope) = explicit_scope {
                return scope.matches(name);
            }
            ACTIVE_WRITE_COLLECTION.with(|cell| {
                cell.borrow().as_ref().is_none_or(|write| {
                    write.runtime != std::sync::Arc::as_ptr(&self.inner) as usize
                        || write.collection == name
                })
            })
        };
        if matches!(
            boundary,
            CheckpointBoundary::Statement | CheckpointBoundary::PostCommit
        ) {
            store.pace_in_flight_volume_deltas(touches, left());
        }
        let threshold = store
            .config()
            .resident_memory_bytes_max
            .map(|limit| self.memory_accounting().working_set_target(limit))
            .map(|limit| limit.saturating_sub(limit / 4));
        let segment_used = if boundary == CheckpointBoundary::PostCommit {
            threshold.map_or(0, |threshold| {
                self.segment_bytes_below(threshold, growth_bytes)
            })
        } else {
            self.memory_accounting()
                .used_bytes(MemoryPool::SegmentArena)
        };
        let projected_segment = segment_used.saturating_add(growth_bytes);
        let memory = threshold.is_some_and(|threshold| projected_segment >= threshold);
        let tight_memory_headroom =
            threshold.is_some_and(|threshold| projected_segment >= threshold / 3);
        let mut outgrowing = if memory || boundary == CheckpointBoundary::Growth {
            None
        } else if let Some((collection, ..)) = without_room {
            store.collection_without_room(collection)
        } else {
            store.collection_outgrowing_its_delta()
        };
        if !memory && outgrowing.is_none() {
            return Ok(());
        }
        let eligible_off_lock_volume = !memory
            && !tight_memory_headroom
            && matches!(
                boundary,
                CheckpointBoundary::Statement | CheckpointBoundary::PostCommit
            )
            && self.reader_deferral_available()
            && store.wal_bytes() < store.reader_deferral_wal_bytes_max()
            && !self.cluster_repair_active()
            && !self.cluster_degraded_or_installing_active();
        if eligible_off_lock_volume && outgrowing.as_ref().is_some_and(|t| t.first_publication) {
            if let Some(bg) = self.background_tasks.as_ref().filter(|bg| !bg.is_stopped()) {
                if let Some(trigger) = outgrowing.take() {
                    if let Some(handoff) = trigger.into_handoff(std::sync::Arc::clone(store)) {
                        match bg.enqueue_first_publication(&self.inner, handoff) {
                            Ok(()) => {
                                store.note_first_publication_handoff_enqueued();
                                return Ok(());
                            }
                            Err(returned_handoff) => {
                                drop(returned_handoff);
                                store.note_first_publication_inline_fallback();
                                return Ok(());
                            }
                        }
                    }
                }
            } else {
                store.note_first_publication_inline_fallback();
            }
        } else if eligible_off_lock_volume
            && outgrowing.as_ref().is_some_and(|t| !t.first_publication)
        {
            if let Some(bg) = self.background_tasks.as_ref().filter(|bg| !bg.is_stopped()) {
                if let Some(trigger) = outgrowing.take() {
                    if trigger.headroom_critical
                        && store.is_volume_delta_in_flight(&trigger.collection)
                    {
                        let collection = trigger.collection.clone();
                        drop(trigger);
                        if touches(&collection) {
                            store.wait_for_in_flight_volume_delta(&collection, left());
                        } else {
                            store.note_volume_delta_pace_skipped_unrelated();
                        }
                        return Ok(());
                    }
                    if !trigger.headroom_critical {
                        match trigger.try_into_volume_delta_handoff(std::sync::Arc::clone(store)) {
                            Ok(handoff) => match bg.enqueue_volume_delta(&self.inner, handoff) {
                                Ok(()) => return Ok(()),
                                Err(returned_handoff) => {
                                    drop(returned_handoff);
                                    store.note_volume_delta_inline_fallback();
                                    return Ok(());
                                }
                            },
                            Err(returned_trigger) => {
                                drop(returned_trigger);
                                return Ok(());
                            }
                        }
                    }
                    outgrowing = Some(trigger);
                    store.note_volume_delta_inline_fallback();
                }
            } else {
                store.note_volume_delta_inline_fallback();
            }
        }
        let _admission = if matches!(
            boundary,
            CheckpointBoundary::Statement | CheckpointBoundary::PostCommit
        ) {
            self.index_store_ref().admit_checkpoint()
        } else {
            None
        };
        let lock_wait_started = std::time::Instant::now();
        let _publication = if memory
            && matches!(
                boundary,
                CheckpointBoundary::Statement | CheckpointBoundary::PostCommit
            ) {
            let Some(guard) = store
                .vault_publication_lock
                .try_lock_for(std::time::Duration::from_secs(10))
            else {
                return Ok(());
            };
            guard
        } else if let Some((collection, rows, saved)) = without_room {
            let Some(guard) = store.vault_publication_lock.try_lock_for(left()) else {
                return Ok(());
            };
            if store.admit_rows(collection, rows, std::time::Duration::ZERO)
                || store.checkpoint_makes_room(collection, saved)
            {
                return Ok(());
            }
            guard
        } else {
            let Some(guard) = store.vault_publication_lock.try_lock() else {
                return Ok(());
            };
            guard
        };
        let lock_wait_us = lock_wait_started.elapsed().as_micros() as u64;
        let lock_hold_started = std::time::Instant::now();
        struct OuterLockTimingGuard<'a> {
            store: &'a crate::storage::UnifiedStore,
            wait_us: u64,
            hold_started: std::time::Instant,
        }
        impl Drop for OuterLockTimingGuard<'_> {
            fn drop(&mut self) {
                self.store.record_publication_lock_timings(
                    self.wait_us,
                    self.hold_started.elapsed().as_micros() as u64,
                );
            }
        }
        let _outer_timing = OuterLockTimingGuard {
            store,
            wait_us: lock_wait_us,
            hold_started: lock_hold_started,
        };
        if let Some(trigger) = outgrowing.as_mut() {
            trigger.mark_started();
        }
        match (outgrowing.as_ref(), threshold) {
            (Some(trigger), _) => {
                if let Some(seconds_apart) = store.note_volume_checkpoint() {
                    tracing::warn!(
                        target: "reddb::checkpoint",
                        collection = %trigger.collection,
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
        #[cfg(test)]
        if let Some((collection, ..)) = without_room {
            store.note_room_event(collection, "takes the checkpoint itself");
        }
        let by_volume = outgrowing.is_some();
        let is_volume_delta = outgrowing.as_ref().is_some_and(|t| !t.first_publication);
        let result = if is_volume_delta {
            self.checkpoint_for_volume_delta(|| {})
        } else {
            self.checkpoint_for_pressure(by_volume)
        };
        drop(_publication);
        drop(_admission);
        drop(_outer_timing);
        if result.is_ok() && (!by_volume || tight_memory_headroom) {
            self.refresh_memory_accounting();
            let accounting = self.memory_accounting();
            super::allocator_pressure::release_unused_pages_now(
                accounting.total_used_bytes(),
                accounting.budget().resolved_bytes,
            );
        }
        result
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

    pub(crate) fn checkpoint_for_volume_delta(
        &self,
        on_cut_complete: impl FnOnce(),
    ) -> RedDBResult<()> {
        let deferral = if self.reader_deferral_available()
            && crate::storage::unified::store::volume_checkpoint_deferral_enabled()
        {
            crate::storage::unified::store::ReaderDeferral::Allowed
        } else {
            crate::storage::unified::store::ReaderDeferral::Never
        };
        self.checkpoint_local_with_options(deferral, None, true, on_cut_complete)
    }

    pub(super) fn execute_off_lock_first_publication(
        &self,
        handoffs: Vec<crate::storage::unified::store::FirstPublicationHandoff>,
        stopped: &std::sync::atomic::AtomicBool,
    ) {
        use std::sync::atomic::Ordering;
        if stopped.load(Ordering::Acquire) {
            return;
        }
        let db = self.inner.db.snapshot();
        let store = db.store();
        if db.options().read_only
            || self.inner.lifecycle.phase() != super::lifecycle::Phase::Ready
            || !store.is_paged()
            || !self.reader_deferral_available()
            || self.cluster_repair_active()
            || self.cluster_degraded_or_installing_active()
        {
            return;
        }
        let mut active: Vec<crate::storage::unified::store::FirstPublicationHandoff> = handoffs
            .into_iter()
            .filter(|handoff| {
                store
                    .get_collection(&handoff.collection)
                    .is_some_and(|manager| manager.backing_root_page().unwrap_or(0) == 0)
            })
            .collect();
        if active.is_empty() {
            return;
        }
        for handoff in &mut active {
            handoff.mark_started();
            if let Some(seconds_apart) = store.note_volume_checkpoint() {
                tracing::warn!(
                    target: "reddb::checkpoint",
                    collection = %handoff.collection,
                    seconds_apart,
                    "checkpoints by write volume are close together"
                );
            }
        }
        let started = std::time::Instant::now();
        if let Err(error) = self.checkpoint_for_pressure(true) {
            tracing::warn!(
                target: "reddb::checkpoint",
                %error,
                elapsed_ms = started.elapsed().as_millis() as u64,
                "off-lock first publication checkpoint failed"
            );
        } else {
            let paced = store.paced_primary_telemetry();
            let fp = store.first_publication_telemetry();
            self.refresh_memory_accounting();
            let accounting = self.memory_accounting();
            let budget = accounting.budget().resolved_bytes;
            if budget <= 512 * 1024 * 1024
                || accounting.total_used_bytes() >= budget.saturating_sub(budget / 4)
            {
                super::allocator_pressure::release_unused_pages_now(
                    accounting.total_used_bytes(),
                    budget,
                );
            }
            tracing::info!(
                target: "reddb::checkpoint",
                elapsed_ms = started.elapsed().as_millis() as u64,
                collections = active.len(),
                eligible = paced.eligible,
                staged_collections = paced.staged_collections,
                catchup_passes = paced.catchup_passes,
                catchup_rows_applied = paced.catchup_rows_applied,
                max_changed_ids = paced.max_changed_ids,
                cut_accepted = paced.cut_accepted,
                cut_aborted_journal_lost = paced.cut_aborted_journal_lost,
                cut_aborted_delta_limit = paced.cut_aborted_delta_limit,
                cut_aborted_pass_budget = paced.cut_aborted_pass_budget,
                cut_aborted_identity_or_state = paced.cut_aborted_identity_or_state,
                cut_aborted_uncommitted_xmin = paced.cut_aborted_uncommitted_xmin,
                final_cut_lock_hold_us_max = paced.final_cut_lock_hold_us_max,
                watermark_drains = fp.watermark_drains,
                last_fallback_reason = paced.last_fallback_reason.unwrap_or("none"),
                "off-lock first publication completed"
            );
        }
    }

    pub(super) fn execute_off_lock_volume_delta(
        &self,
        handoffs: Vec<crate::storage::unified::store::VolumeDeltaHandoff>,
        stopped: &std::sync::atomic::AtomicBool,
    ) {
        use std::sync::atomic::Ordering;
        if stopped.load(Ordering::Acquire) || handoffs.is_empty() {
            return;
        }
        let db = self.inner.db.snapshot();
        let store = db.store();
        if db.options().read_only
            || self.inner.lifecycle.phase() != super::lifecycle::Phase::Ready
            || !store.is_paged()
            || !self.reader_deferral_available()
            || self.cluster_repair_active()
            || self.cluster_degraded_or_installing_active()
        {
            return;
        }
        let collections_count = handoffs.len();
        for handoff in &handoffs {
            if let Some(seconds_apart) = store.note_volume_checkpoint() {
                tracing::warn!(
                    target: "reddb::checkpoint",
                    collection = %handoff.collection,
                    seconds_apart,
                    "checkpoints by write volume are close together"
                );
            }
            self.remove_dead_versions_before_checkpoint(&handoff.collection);
        }
        let mut active_handoffs = Some(handoffs);
        let started = std::time::Instant::now();
        if let Err(error) = self.checkpoint_for_volume_delta(|| {
            if let Some(mut handoffs) = active_handoffs.take() {
                for handoff in &mut handoffs {
                    handoff.mark_completed();
                }
                drop(handoffs);
            }
        }) {
            tracing::warn!(
                target: "reddb::checkpoint",
                %error,
                elapsed_ms = started.elapsed().as_millis() as u64,
                "off-lock volume delta checkpoint failed"
            );
        } else {
            if let Some(mut handoffs) = active_handoffs.take() {
                for handoff in &mut handoffs {
                    handoff.mark_completed();
                }
                drop(handoffs);
            }
            self.refresh_memory_accounting();
            let accounting = self.memory_accounting();
            let budget = accounting.budget().resolved_bytes;
            if budget <= 512 * 1024 * 1024
                || accounting.total_used_bytes() >= budget.saturating_sub(budget / 4)
            {
                super::allocator_pressure::release_unused_pages_now(
                    accounting.total_used_bytes(),
                    budget,
                );
            }
            let vd = store.volume_delta_telemetry();
            tracing::info!(
                target: "reddb::checkpoint",
                elapsed_ms = started.elapsed().as_millis() as u64,
                collections = collections_count,
                off_lock_prepared = vd.off_lock_prepared,
                off_lock_consumed = vd.off_lock_consumed,
                off_lock_catchup_passes = vd.off_lock_catchup_passes,
                off_lock_catchup_rows = vd.off_lock_catchup_rows,
                off_lock_tail_rows = vd.off_lock_tail_rows,
                off_lock_aborted = vd.off_lock_aborted,
                headroom_waits = vd.handoff_headroom_waits,
                pace_skipped_unrelated = vd.pace_skipped_unrelated,
                trigger_rows_early = vd.trigger_rows_early,
                trigger_rows_standard = vd.trigger_rows_standard,
                trigger_dirty_bytes = vd.trigger_dirty_bytes,
                trigger_refs_handoff = vd.trigger_refs_handoff,
                trigger_refs_critical = vd.trigger_refs_critical,
                trigger_headroom_critical = vd.trigger_headroom_critical,
                headroom_wait_ms_max = vd.handoff_headroom_wait_ms_max,
                lock_hold_ms_last = vd.lock_hold_ms_last,
                lock_hold_ms_max = vd.lock_hold_ms_max,
                collections_ms_last = vd.collections_ms_last,
                publication_ms_last = vd.publication_ms_last,
                wal_truncation_ms_last = vd.wal_truncation_ms_last,
                sparse_validate_ms_last = vd.sparse_validate_ms_last,
                sparse_data_ms_last = vd.sparse_data_ms_last,
                sparse_postings_ms_last = vd.sparse_postings_ms_last,
                bulk_trees = vd.sparse_posting_bulk_trees,
                sorted_trees = vd.sparse_posting_sorted_trees,
                "off-lock volume delta checkpoint completed"
            );
        }
    }

    #[cfg(not(target_family = "wasm"))]
    pub(super) fn cluster_repair_active(&self) -> bool {
        self.cluster_coordinator().is_some_and(|coord| {
            !coord.supervisor().has_valid_cluster_lease() || coord.checkpoint_recovery_pending()
        })
    }

    #[cfg(target_family = "wasm")]
    pub(super) fn cluster_repair_active(&self) -> bool {
        false
    }

    #[cfg(not(target_family = "wasm"))]
    pub(super) fn cluster_degraded_or_installing_active(&self) -> bool {
        self.cluster_coordinator().is_some_and(|coord| {
            coord.snapshot_install_active() || coord.catalog_has_degraded_ranges()
        })
    }

    #[cfg(target_family = "wasm")]
    pub(super) fn cluster_degraded_or_installing_active(&self) -> bool {
        false
    }

    pub(super) fn checkpoint_pending_delta(&self, threshold: usize) -> RedDBResult<bool> {
        self.checkpoint_delta_if_due(
            threshold,
            None,
            &mut None,
            || Some(std::time::Duration::ZERO),
            Some(BackgroundCheckpointSource::AllocatorPressure),
        )
    }

    pub(super) fn checkpoint_pending_delta_proactive(
        &self,
        threshold: usize,
        wal_limit: u64,
    ) -> RedDBResult<bool> {
        self.checkpoint_delta_if_due(
            threshold,
            Some(wal_limit),
            &mut None,
            || Some(std::time::Duration::ZERO),
            Some(BackgroundCheckpointSource::AllocatorPressure),
        )
    }

    pub(super) fn checkpoint_pending_delta_critical(&self, threshold: usize) -> RedDBResult<bool> {
        self.checkpoint_delta_if_due(
            threshold,
            None,
            &mut None,
            || Some(std::time::Duration::ZERO),
            Some(BackgroundCheckpointSource::AllocatorPressureCritical),
        )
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
            None,
        )
    }

    fn checkpoint_delta_if_due(
        &self,
        threshold: usize,
        wal_limit: Option<u64>,
        pending: &mut Option<ClusterCheckpointWindow>,
        quiet: impl FnOnce() -> Option<std::time::Duration>,
        pressure_source: Option<BackgroundCheckpointSource>,
    ) -> RedDBResult<bool> {
        let db = self.db();
        if self.inner.lifecycle.phase() != super::lifecycle::Phase::Ready
            || db.options().read_only
            || db.options().auto_checkpoint_pages == 0
            || !self.reader_deferral_available()
        {
            return Ok(false);
        }
        let started = std::time::Instant::now();
        let Some((rows, wal)) = db.store().checkpoint_delta_progress(threshold, wal_limit) else {
            ClusterCheckpointWindow::clear_active(pending, started);
            return Ok(false);
        };
        let (source, waited_ms, repairing, repair_deferred) = if let Some(source) = pressure_source
        {
            (source, Some(0u64), self.cluster_repair_active(), false)
        } else {
            let quiet = quiet();
            let defer_row_cap = self.cluster_degraded_or_installing_active();
            let repairing = (quiet.is_none() && self.cluster_repair_active()) || defer_row_cap;
            let Some(source) = ClusterCheckpointWindow::evaluate_with_snapshot_install(
                pending,
                started,
                threshold,
                rows,
                wal,
                quiet,
                repairing,
                defer_row_cap,
            ) else {
                return Ok(false);
            };
            let (waited_ms, repair_deferred) =
                pending
                    .as_ref()
                    .and_then(|w| w.active)
                    .map_or((None, false), |a| {
                        (
                            Some(started.duration_since(a.first).as_millis() as u64),
                            a.repair_deferred,
                        )
                    });
            (source, waited_ms, repairing, repair_deferred)
        };
        if !self.hardware_governor().should_shed_background() {
            self.try_reclaim_history_burst();
        }
        self.checkpoint_for_pressure(true)?;
        let elapsed = started.elapsed();
        if pressure_source.is_none() {
            ClusterCheckpointWindow::record_completed(pending, std::time::Instant::now(), elapsed);
        }
        tracing::info!(
            target: "reddb::checkpoint",
            source = source.as_str(),
            elapsed_ms = elapsed.as_millis() as u64,
            waited_ms,
            rows,
            threshold,
            wal,
            repair_active = repairing,
            repair_deferred,
            "background checkpoint completed"
        );
        Ok(true)
    }

    pub(super) fn try_reserve_memory_growth(
        &self,
        growth_bytes: u64,
    ) -> Option<MemoryReservation<'_>> {
        let uncounted = self.inner.memory_reservations.lock().completed_bytes;
        if uncounted > self.memory_accounting().budget().resolved_bytes / 64
            || !self.last_count_will_do(growth_bytes)
        {
            self.refresh_memory_accounting();
        }
        let mut reservations = self.inner.memory_reservations.lock();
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
        assert!(!ready(29900, true));
        assert!(!ready(30060, false));
        assert!(!ready(30180, true));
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
        assert!(!ready(first, 160, 16 * mib - 1));
        assert!(ready(first, 160, 16 * mib));
        assert!(!ready(CLUSTER_DELTA_ROWS, 160, 16 * mib));
        assert!(ready(CLUSTER_DELTA_ROWS, 320, 32 * mib));
        assert!(ready(first, 1278, 225_663_863));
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
        assert!(ready(320, cut));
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
        use super::{
            cluster_repair_row_cap, BackgroundCheckpointSource, ClusterCheckpointWindow,
            CLUSTER_DELTA_ROWS,
        };
        use std::time::{Duration, Instant};
        let start = Instant::now();
        let mut pending = None;
        let threshold = CLUSTER_DELTA_ROWS / 2;
        let repair_cap = cluster_repair_row_cap(threshold);
        let mut eval = |ms, repairing: bool, rows, wal| {
            ClusterCheckpointWindow::evaluate(
                &mut pending,
                start + Duration::from_millis(ms),
                threshold,
                rows,
                wal,
                (!repairing).then_some(Duration::from_millis(2250)),
                repairing,
            )
        };
        assert_eq!(eval(0, false, threshold, 1), None);
        assert_eq!(eval(30000, true, threshold, 1), None);
        assert_eq!(eval(32249, false, threshold, 1), None);
        assert_eq!(
            eval(32250, false, threshold, 1),
            Some(BackgroundCheckpointSource::QuietWindow)
        );
        assert_eq!(eval(33000, true, repair_cap - 1, 5 * 1024 * 1024), None);
        assert_eq!(
            eval(33000, true, repair_cap, 1),
            Some(BackgroundCheckpointSource::RepairRowCap)
        );
        assert_eq!(
            eval(34000, true, threshold, 256 * 1024 * 1024),
            Some(BackgroundCheckpointSource::WalCap)
        );
        assert_eq!(eval(59999, true, threshold, 2), None);
        assert_eq!(
            eval(60000, true, threshold, 2),
            Some(BackgroundCheckpointSource::AgeCap)
        );
    }

    #[test]
    fn cluster_checkpoint_window_waits_for_wal_quiet_but_caps_rows_bytes_and_age() {
        use super::{
            cluster_normal_row_cap, BackgroundCheckpointSource, ClusterCheckpointWindow,
            CLUSTER_DELTA_ROWS,
        };
        use std::time::{Duration, Instant};
        let start = Instant::now();
        let threshold = CLUSTER_DELTA_ROWS / 2;
        let normal_cap = cluster_normal_row_cap(threshold);
        let mut pending = None;
        let mut eval = |millis, rows, wal| {
            ClusterCheckpointWindow::evaluate(
                &mut pending,
                start + Duration::from_millis(millis),
                threshold,
                rows,
                wal,
                Some(Duration::from_secs(1)),
                false,
            )
        };
        assert_eq!(eval(0, threshold, 1), None);
        assert_eq!(eval(800, threshold, 2), None);
        assert_eq!(eval(1799, threshold, 2), None);
        assert_eq!(
            eval(1800, threshold, 2),
            Some(BackgroundCheckpointSource::QuietWindow)
        );
        assert_eq!(eval(2000, normal_cap - 1, 3), None);
        assert_eq!(
            eval(2100, normal_cap, 4),
            Some(BackgroundCheckpointSource::RowCap)
        );
        assert_eq!(
            eval(2200, threshold, 256 * 1024 * 1024),
            Some(BackgroundCheckpointSource::WalCap)
        );
        assert_eq!(eval(29999, threshold, 5), None);
        assert_eq!(
            eval(30000, threshold, 6),
            Some(BackgroundCheckpointSource::AgeCap)
        );
    }

    #[test]
    fn b35b_continuous_burst_and_active_repair_do_not_storm_at_small_wal() {
        use super::{
            cluster_normal_row_cap, cluster_repair_row_cap, BackgroundCheckpointSource,
            ClusterCheckpointWindow, CLUSTER_DELTA_ROWS, CLUSTER_DELTA_WAL_BYTES,
        };
        use std::time::{Duration, Instant};

        let start = Instant::now();
        let threshold = CLUSTER_DELTA_ROWS;
        let normal_cap = cluster_normal_row_cap(threshold);
        let repair_cap = cluster_repair_row_cap(threshold);
        let mut pending = None;

        assert_eq!(
            ClusterCheckpointWindow::evaluate(
                &mut pending,
                start + Duration::from_millis(2_500),
                threshold,
                3_072,
                3_200_000,
                None,
                false,
            ),
            None
        );
        assert_eq!(
            ClusterCheckpointWindow::evaluate(
                &mut pending,
                start + Duration::from_millis(5_000),
                threshold,
                6_000,
                7_100_000,
                None,
                false,
            ),
            None
        );
        assert_eq!(
            ClusterCheckpointWindow::evaluate(
                &mut pending,
                start + Duration::from_millis(8_000),
                threshold,
                normal_cap,
                9_500_000,
                None,
                false,
            ),
            Some(BackgroundCheckpointSource::RowCap)
        );

        let mut repair_pending = None;
        assert_eq!(
            ClusterCheckpointWindow::evaluate(
                &mut repair_pending,
                start + Duration::from_secs(3),
                threshold,
                normal_cap,
                9_500_000,
                None,
                true,
            ),
            None
        );
        assert_eq!(
            ClusterCheckpointWindow::evaluate(
                &mut repair_pending,
                start + Duration::from_secs(6),
                threshold,
                repair_cap,
                14_000_000,
                None,
                true,
            ),
            Some(BackgroundCheckpointSource::RepairRowCap)
        );
        assert_eq!(
            ClusterCheckpointWindow::evaluate(
                &mut repair_pending,
                start + Duration::from_secs(7),
                threshold,
                threshold,
                CLUSTER_DELTA_WAL_BYTES,
                None,
                true,
            ),
            Some(BackgroundCheckpointSource::WalCap)
        );
    }

    #[test]
    fn b35b_post_checkpoint_cooldown_paces_slow_publications_while_preserving_safety_caps() {
        use super::{
            cluster_checkpoint_cooldown, cluster_normal_row_cap, cluster_repair_row_cap,
            BackgroundCheckpointSource, ClusterCheckpointWindow, CLUSTER_DELTA_ROWS,
            CLUSTER_DELTA_WAL_BYTES,
        };
        use std::time::{Duration, Instant};

        let t0 = Instant::now();
        let threshold = CLUSTER_DELTA_ROWS;
        let normal_cap = cluster_normal_row_cap(threshold);
        let repair_cap = cluster_repair_row_cap(threshold);

        let slow_elapsed = Duration::from_millis(2_237);
        let cooldown = cluster_checkpoint_cooldown(slow_elapsed);
        assert_eq!(cooldown, Duration::from_millis(11_185));

        let mut pending = None;
        ClusterCheckpointWindow::record_completed(&mut pending, t0, slow_elapsed);

        assert_eq!(
            ClusterCheckpointWindow::evaluate(
                &mut pending,
                t0 + Duration::from_secs(3),
                threshold,
                3_072,
                4_000_000,
                Some(Duration::ZERO),
                false,
            ),
            None
        );
        assert_eq!(
            ClusterCheckpointWindow::evaluate(
                &mut pending,
                t0 + Duration::from_secs(8),
                threshold,
                normal_cap,
                7_100_000,
                None,
                false,
            ),
            None
        );

        assert_eq!(
            ClusterCheckpointWindow::evaluate(
                &mut pending,
                t0 + Duration::from_secs(9),
                threshold,
                repair_cap,
                14_000_000,
                None,
                false,
            ),
            Some(BackgroundCheckpointSource::RepairRowCap)
        );
        assert_eq!(
            ClusterCheckpointWindow::evaluate(
                &mut pending,
                t0 + Duration::from_secs(9),
                threshold,
                threshold,
                CLUSTER_DELTA_WAL_BYTES,
                None,
                false,
            ),
            Some(BackgroundCheckpointSource::WalCap)
        );
        assert_eq!(
            ClusterCheckpointWindow::evaluate(
                &mut pending,
                t0 + Duration::from_secs(9),
                threshold,
                320,
                32 * 1024 * 1024,
                None,
                false,
            ),
            Some(BackgroundCheckpointSource::LargeDelta)
        );

        assert_eq!(
            ClusterCheckpointWindow::evaluate(
                &mut pending,
                t0 + Duration::from_secs(12),
                threshold,
                normal_cap,
                9_000_000,
                None,
                false,
            ),
            Some(BackgroundCheckpointSource::RowCap)
        );
    }

    #[test]
    fn b37_receiver_snapshot_install_defers_repair_row_cap_until_complete_or_wal_cap() {
        use std::time::{Duration, Instant};

        let threshold = CLUSTER_DELTA_ROWS;
        let repair_cap = cluster_repair_row_cap(threshold);
        let t0 = Instant::now();
        let mut pending = None;

        assert_eq!(
            ClusterCheckpointWindow::evaluate_with_snapshot_install(
                &mut pending,
                t0,
                threshold,
                repair_cap + 6_000,
                178 * 1024 * 1024,
                None,
                true,
                true,
            ),
            None
        );
        assert_eq!(
            ClusterCheckpointWindow::evaluate_with_snapshot_install(
                &mut pending,
                t0 + Duration::from_secs(70),
                threshold,
                repair_cap + 6_000,
                178 * 1024 * 1024,
                None,
                true,
                true,
            ),
            None
        );
        assert_eq!(
            ClusterCheckpointWindow::evaluate_with_snapshot_install(
                &mut pending,
                t0 + Duration::from_secs(71),
                threshold,
                repair_cap + 6_000,
                CLUSTER_DELTA_WAL_BYTES,
                None,
                true,
                true,
            ),
            Some(BackgroundCheckpointSource::WalCap)
        );
        assert_eq!(
            ClusterCheckpointWindow::evaluate_with_snapshot_install(
                &mut pending,
                t0 + Duration::from_secs(72),
                threshold,
                repair_cap + 6_000,
                178 * 1024 * 1024,
                None,
                false,
                false,
            ),
            Some(BackgroundCheckpointSource::RepairRowCap)
        );
    }

    #[test]
    fn b37_pt2_surviving_hot_mirror_defers_row_cap_while_cluster_degraded_until_recovered_or_wal_cap(
    ) {
        use std::time::{Duration, Instant};

        let threshold = CLUSTER_DELTA_ROWS;
        let normal_cap = cluster_normal_row_cap(threshold);
        let repair_cap = cluster_repair_row_cap(threshold);
        let t0 = Instant::now();
        let mut pending = None;

        assert_eq!(
            ClusterCheckpointWindow::evaluate_with_snapshot_install(
                &mut pending,
                t0,
                threshold,
                normal_cap + 1_000,
                6 * 1024 * 1024,
                None,
                true,
                true,
            ),
            None
        );
        assert_eq!(
            ClusterCheckpointWindow::evaluate_with_snapshot_install(
                &mut pending,
                t0 + Duration::from_secs(75),
                threshold,
                repair_cap + 4_000,
                24 * 1024 * 1024,
                None,
                true,
                true,
            ),
            None
        );
        assert_eq!(
            ClusterCheckpointWindow::evaluate_with_snapshot_install(
                &mut pending,
                t0 + Duration::from_secs(76),
                threshold,
                repair_cap + 4_000,
                CLUSTER_DELTA_WAL_BYTES,
                None,
                true,
                true,
            ),
            Some(BackgroundCheckpointSource::WalCap)
        );
        assert_eq!(
            ClusterCheckpointWindow::evaluate_with_snapshot_install(
                &mut pending,
                t0 + Duration::from_secs(77),
                threshold,
                normal_cap + 1_000,
                6 * 1024 * 1024,
                None,
                false,
                false,
            ),
            Some(BackgroundCheckpointSource::AgeCap)
        );
    }

    #[test]
    fn b35b_proactive_pressure_requires_meaningful_delta_while_critical_fires_at_one_row() {
        use crate::api::DurabilityMode;
        let dir = tempfile::tempdir().unwrap();
        let options = RedDBOptions::persistent(dir.path().join("b35b-pressure.rdb"))
            .with_storage_profile(crate::StorageDeployPreset::Cluster.selection())
            .unwrap()
            .with_durability_mode(DurabilityMode::WalDurableGrouped);
        let mut rt = RedDBRuntime::with_options(options).unwrap();
        rt.stop_background_tasks_for_test();
        rt.execute_query("CREATE TABLE items (id INTEGER PRIMARY KEY, body TEXT)")
            .unwrap();
        rt.execute_query("INSERT INTO items (id, body) VALUES (0, 'seed')")
            .unwrap();
        rt.checkpoint().unwrap();

        for id in 1..=5 {
            rt.execute_query(&format!(
                "INSERT INTO items (id, body) VALUES ({id}, 'small')"
            ))
            .unwrap();
        }
        assert!(!rt
            .checkpoint_pending_delta_proactive(512, 8 * 1024 * 1024)
            .unwrap());
        assert!(rt.checkpoint_pending_delta_critical(1).unwrap());
        assert!(!rt.checkpoint_pending_delta_critical(1).unwrap());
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
    fn sealed_tombstones_make_room_for_growth_under_pressure() {
        let budget = 128 * 1024;
        let mut runtime =
            RedDBRuntime::with_options(RedDBOptions::in_memory().with_memory_budget(budget))
                .expect("runtime");
        drop(runtime.background_tasks.take());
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
                            vec![id as f32; 256],
                        )
                    })
                    .collect(),
            )
            .expect("bulk");
        manager.force_seal().expect("seal");
        for id in &ids[..8] {
            manager.delete(*id).expect("delete");
        }
        assert!(manager.reclaimable_bytes() > 0);
        let before = manager.stats().consolidation;
        runtime.refresh_memory_accounting();
        let accounting = runtime.memory_accounting();
        let counters = accounting.enforcement_snapshot();
        let used = accounting.total_used_bytes();
        let growth = budget.checked_sub(used).expect("seed fits") + 1024;
        assert!(runtime.try_reserve_memory_growth(growth).is_none());

        let reservation = runtime
            .admit_non_evictable_growth(MemoryPool::SegmentArena, "test growth", growth)
            .expect("pressure should recover the missing KiB");
        let after = manager.stats().consolidation;
        let now = accounting.enforcement_snapshot();
        assert!(after.runs_completed > before.runs_completed);
        assert_eq!(after.tombstones_reclaimed - before.tombstones_reclaimed, 8);
        assert!(after.bytes_reclaimed > before.bytes_reclaimed);
        assert!(now.pressure_reclamations_triggered > counters.pressure_reclamations_triggered);
        assert!(now.pressure_bytes_reclaimed > counters.pressure_bytes_reclaimed);
        runtime.refresh_memory_accounting();
        let held = accounting.total_used_bytes() + growth;
        eprintln!(
            "used={used}, request={growth}, held={held}/{budget}, tombstones={}, reclaimed={}",
            after.tombstones_reclaimed - before.tombstones_reclaimed,
            now.pressure_bytes_reclaimed - counters.pressure_bytes_reclaimed,
        );
        assert!(held <= budget);
        assert_eq!(manager.count(), 2);
        for id in 1..=10 {
            let row = manager.get(crate::storage::EntityId::new(id));
            if id <= 8 {
                assert!(row.is_none(), "deleted row {id}");
            } else {
                let row = row.expect("surviving row");
                assert_eq!(row.id.raw(), id);
                assert_eq!(
                    row.data.as_vector().expect("vector").dense,
                    vec![id as f32; 256]
                );
            }
        }
        drop(reservation);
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

    #[test]
    fn b35c_first_publication_try_lock_miss_recovers_after_backoff_without_30s_stall() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut options = RedDBOptions::persistent(dir.path().join("first_pub_hysteresis.rdb"))
            .with_memory_budget(256 * 1024 * 1024)
            .with_bounded_disk_residency(true)
            .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped);
        options.group_commit.window_us_override = Some(0);
        let mut runtime = RedDBRuntime::with_options(options).expect("runtime");
        runtime.stop_background_tasks_for_test();
        runtime
            .execute_query("CREATE TABLE big_unbacked (id INTEGER PRIMARY KEY, v INTEGER)")
            .expect("create table");
        let store = runtime.db().store();
        let manager = store.get_collection("big_unbacked").expect("collection");

        let rows = 33_000u64;
        let schema = manager.column_schema();
        let mut batch = Vec::with_capacity(rows as usize);
        for i in 1..=rows {
            let mut entity = UnifiedEntity::new(
                crate::storage::EntityId::new(1000 + i),
                crate::storage::EntityKind::TableRow {
                    table: std::sync::Arc::from("big_unbacked"),
                    row_id: i,
                },
                crate::storage::EntityData::Row(crate::storage::RowData {
                    columns: vec![Value::Integer(i as i64), Value::Integer((i % 97) as i64)],
                    named: None,
                    schema: schema.clone(),
                }),
            );
            entity.xmin = 1;
            entity.set_logical_id(entity.id);
            batch.push(entity);
        }
        manager.bulk_insert(batch).expect("seed unbacked rows");
        assert!(
            !manager.has_backing(),
            "collection must start without paged backing"
        );

        let hold_store = std::sync::Arc::clone(&store);
        let (locked_tx, locked_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let holder = std::thread::spawn(move || {
            let _guard = hold_store.vault_publication_lock.lock();
            locked_tx.send(()).expect("signal locked");
            release_rx.recv().expect("wait release");
        });
        locked_rx.recv().expect("holder acquired lock");

        runtime
            .checkpoint_before_statement()
            .expect("contended check returns Ok");
        let after_busy = store.first_publication_telemetry();
        assert_eq!(after_busy.asked, 1);
        assert_eq!(after_busy.busy, 1);
        assert_eq!(after_busy.installed, 0);
        assert!(!manager.has_backing());

        std::thread::sleep(std::time::Duration::from_millis(8));
        runtime
            .checkpoint_before_statement()
            .expect("backoff suppresses immediate retry");
        let during_backoff = store.first_publication_telemetry();
        assert_eq!(
            during_backoff.asked, 1,
            "must not spin during busy backoff window"
        );
        assert_eq!(during_backoff.busy, 1);

        release_tx.send(()).expect("release holder");
        holder.join().expect("join holder");
        std::thread::sleep(std::time::Duration::from_millis(65));

        runtime
            .checkpoint_before_statement()
            .expect("post-backoff first publication");
        let after_install = store.first_publication_telemetry();
        assert_eq!(after_install.asked, 2);
        assert_eq!(after_install.busy, 1);
        assert_eq!(after_install.installed, 1);
        assert!(
            manager.has_backing(),
            "first publication must install backing after bounded backoff instead of 30s stall"
        );
    }

    #[test]
    fn a_checkpoint_at_the_memory_limit_lets_the_statements_inside_finish_first() {
        const LONG: std::time::Duration = std::time::Duration::from_secs(20);
        let dir = tempfile::tempdir().expect("tempdir");
        let mut runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(dir.path().join("limit.rdb"))
                .with_memory_budget(64 * 1024 * 1024)
                .with_bounded_disk_residency(true)
                .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped)
                .with_auto_checkpoint(0),
        )
        .expect("runtime");
        runtime.stop_background_tasks_for_test();
        runtime
            .execute_query("CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)")
            .expect("table");
        let store = runtime.db().store();
        let manager = store.get_collection("notes").expect("notes");
        let schema = manager.column_schema();
        let body = "x".repeat(8 * 1024);
        let rows = (1..=4_000u64).map(|id| {
            let mut entity = UnifiedEntity::new(
                crate::storage::EntityId::new(1_000 + id),
                crate::storage::EntityKind::TableRow {
                    table: std::sync::Arc::from("notes"),
                    row_id: id,
                },
                crate::storage::EntityData::Row(crate::storage::RowData {
                    columns: vec![Value::Integer(id as i64), Value::text(body.clone())],
                    named: None,
                    schema: schema.clone(),
                }),
            );
            entity.xmin = 1;
            entity.set_logical_id(entity.id);
            entity
        });
        manager.bulk_insert(rows.collect()).expect("rows");
        assert!(!manager.has_backing(), "no checkpoint yet");

        let index_store = runtime.index_store_ref();
        let (marked, is_marked) = std::sync::mpsc::channel();
        let saved_first = std::thread::scope(|scope| {
            let statement = scope.spawn(|| {
                let _inside = index_store.begin_indexed_mutation("notes");
                marked.send(()).expect("test waits");
                let started = std::time::Instant::now();
                while !index_store.checkpoint_closed_the_gate() && !manager.has_backing() {
                    assert!(started.elapsed() < LONG, "no checkpoint began");
                    std::thread::sleep(std::time::Duration::from_millis(1));
                }
                let _fence = store.vault_publication_lock.lock();
                manager.has_backing()
            });
            is_marked.recv_timeout(LONG).expect("the statement marks");
            runtime
                .checkpoint_after_commit_for(WritePaceScope::None)
                .expect("checkpoint");
            statement.join().expect("statement")
        });
        assert!(
            manager.has_backing(),
            "the memory limit asks for a checkpoint"
        );
        assert!(
            !saved_first,
            "the statement waited for a checkpoint that waited for it"
        );
    }

    #[test]
    fn m14_stage1_off_lock_first_publication_handoff_and_tail_latency_showdown() {
        fn run_workload(
            off_lock_handoff: bool,
        ) -> (
            u64,
            u64,
            u64,
            u64,
            u64,
            u64,
            u64,
            std::path::PathBuf,
            tempfile::TempDir,
        ) {
            let dir = tempfile::tempdir().expect("tempdir");
            let path = dir.path().join(if off_lock_handoff {
                "m14_off_lock.rdb"
            } else {
                "m14_inline.rdb"
            });
            let mut options = RedDBOptions::persistent(&path)
                .with_memory_budget(256 * 1024 * 1024)
                .with_bounded_disk_residency(true)
                .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped)
                .with_auto_checkpoint(0);
            options.group_commit.window_us_override = Some(0);
            let mut runtime = RedDBRuntime::with_options(options.clone()).expect("runtime");
            if !off_lock_handoff {
                runtime.stop_background_tasks_for_test();
            }
            runtime
                .execute_query(
                    "CREATE TABLE accounts (id INTEGER PRIMARY KEY, tenant INTEGER, balance INTEGER, payload TEXT)",
                )
                .expect("create accounts");
            runtime
                .execute_query("CREATE INDEX idx_accounts_tenant ON accounts (tenant)")
                .expect("create tenant index");

            let initial_rows = 16_000i64;
            for chunk_start in (0..initial_rows).step_by(500) {
                let values = (chunk_start..chunk_start + 500)
                    .map(|id| format!("({id}, {}, {}, 'seed-{id}')", id % 32, id * 10))
                    .collect::<Vec<_>>()
                    .join(",");
                runtime
                    .execute_query(&format!(
                        "INSERT INTO accounts (id, tenant, balance, payload) VALUES {values}"
                    ))
                    .expect("seed batch");
            }

            let threads = 8usize;
            let batches_per_thread = 50usize;
            let started_all = std::time::Instant::now();
            let mut handles = Vec::with_capacity(threads);
            for t in 0..threads {
                let rt = runtime.clone();
                handles.push(
                    std::thread::Builder::new()
                        .stack_size(8 * 1024 * 1024)
                        .spawn(move || {
                            let mut lats_us = Vec::with_capacity(batches_per_thread);
                            for b in 0..batches_per_thread {
                                let base = initial_rows + ((t * batches_per_thread + b) * 100) as i64;
                                let values = (0..100i64)
                                    .map(|j| {
                                        let id = base + j;
                                        format!("({id}, {}, {}, 'batch-{id}')", id % 32, id * 10)
                                    })
                                    .collect::<Vec<_>>()
                                    .join(",");
                                let sql = format!(
                                    "INSERT INTO accounts (id, tenant, balance, payload) VALUES {values}"
                                );
                                let t0 = std::time::Instant::now();
                                rt.execute_query(&sql).expect("concurrent batch insert");
                                lats_us.push(t0.elapsed().as_micros() as u64);
                            }
                            lats_us
                        })
                        .expect("spawn writer"),
                );
            }
            let mut all_lats = Vec::with_capacity(threads * batches_per_thread);
            for h in handles {
                all_lats.extend(h.join().expect("join writer"));
            }
            let total_ms = started_all.elapsed().as_millis() as u64;
            all_lats.sort_unstable();
            let p50 = all_lats[all_lats.len() / 2];
            let p95 = all_lats[(all_lats.len() * 95) / 100];
            let p99 = all_lats[(all_lats.len() * 99) / 100];
            let max_lat = *all_lats.last().unwrap_or(&0);

            let store = runtime.db().store();
            let manager = store.get_collection("accounts").expect("accounts");
            let wait_deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
            while (!manager.has_backing()
                || (off_lock_handoff && store.first_publication_telemetry().installed == 0))
                && std::time::Instant::now() < wait_deadline
            {
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            assert!(
                manager.has_backing(),
                "off_lock={off_lock_handoff}: paged backing must install"
            );

            let fp = store.first_publication_telemetry();
            let pp = store.paced_primary_telemetry();
            eprintln!(
                "[m14_stage1 off_lock={off_lock_handoff}] total_ms={total_ms} p50_ms={:.2} p95_ms={:.2} p99_ms={:.2} max_ms={:.2} fp={fp:?} pp={pp:?}",
                p50 as f64 / 1000.0,
                p95 as f64 / 1000.0,
                p99 as f64 / 1000.0,
                max_lat as f64 / 1000.0
            );
            if off_lock_handoff {
                assert!(
                    fp.handoff_enqueued >= 1,
                    "expected off-lock handoff to be enqueued: {fp:?}"
                );
                assert!(
                    fp.installed >= 1,
                    "expected off-lock first publication to install backing: {fp:?}"
                );
                assert!(
                    pp.staged_collections >= 1 && pp.cut_accepted >= 1,
                    "expected off-lock staged cut to be accepted: {pp:?}"
                );
            }

            drop(manager);
            drop(store);

            runtime.checkpoint().expect("final checkpoint");
            runtime.graceful_shutdown(true).expect("graceful shutdown");
            drop(runtime);

            let scrub = crate::storage::compact::scrub_paged(&path).expect("scrub");
            assert!(
                scrub.trees.findings.is_empty(),
                "scrub findings: {:?}",
                scrub.trees.findings
            );
            assert!(scrub.assets_verified);
            assert_eq!(scrub.unclassified_pages, 0);

            let reopened = RedDBRuntime::with_options(options).expect("reopen");
            let count = reopened
                .execute_query("SELECT COUNT(*) AS c FROM accounts")
                .expect("count after reopen");
            assert_eq!(
                count.result.records[0].get("c"),
                Some(&Value::Integer(56_000))
            );
            let t0_count = reopened
                .execute_query("SELECT COUNT(*) AS c FROM accounts WHERE tenant = 7")
                .expect("tenant index count");
            assert_eq!(
                t0_count.result.records[0].get("c"),
                Some(&Value::Integer(56_000 / 32))
            );
            reopened.graceful_shutdown(true).expect("reopened shutdown");
            drop(reopened);

            (
                p50,
                p95,
                p99,
                max_lat,
                total_ms,
                fp.outer_lock_hold_us_max,
                pp.final_cut_lock_hold_us_max,
                path,
                dir,
            )
        }

        let (
            _ctrl_p50,
            _ctrl_p95,
            ctrl_p99,
            _ctrl_max,
            _ctrl_ms,
            ctrl_lock_max,
            _ctrl_cut,
            _p1,
            _d1,
        ) = run_workload(false);
        let (_st1_p50, _st1_p95, st1_p99, _st1_max, _st1_ms, st1_lock_max, _st1_cut, _p2, _d2) =
            run_workload(true);
        eprintln!(
            "[m14_stage1 delta] p99: {:.2}ms -> {:.2}ms ({:.2}x), outer_lock_hold_max: {:.2}ms -> {:.2}ms",
            ctrl_p99 as f64 / 1000.0,
            st1_p99 as f64 / 1000.0,
            ctrl_p99 as f64 / st1_p99.max(1) as f64,
            ctrl_lock_max as f64 / 1000.0,
            st1_lock_max as f64 / 1000.0,
        );
    }

    #[test]
    fn m14_c3_published_batch_writes_showdown() {
        let _ = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::INFO)
            .with_test_writer()
            .try_init();

        fn dir_file_sizes(dir: &std::path::Path) -> Vec<(String, u64)> {
            let mut out = Vec::new();
            if let Ok(rd) = std::fs::read_dir(dir) {
                for entry in rd.flatten() {
                    if let Ok(meta) = entry.metadata() {
                        out.push((entry.file_name().to_string_lossy().into_owned(), meta.len()));
                    }
                }
            }
            out.sort();
            out
        }

        fn run_case(label: &str, threads: usize, batches_per_thread: usize, payload_len: usize) {
            let dir = tempfile::tempdir().expect("tempdir");
            let path = dir.path().join("c3.rdb");
            let mut options = RedDBOptions::persistent(&path)
                .with_memory_budget(4 * 1024 * 1024 * 1024)
                .with_bounded_disk_residency(true)
                .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped)
                .with_auto_checkpoint(0);
            options.group_commit.window_us_override = Some(0);
            let runtime = RedDBRuntime::with_options(options.clone()).expect("runtime");
            runtime
                .execute_query(
                    "CREATE TABLE accounts (id INTEGER PRIMARY KEY, tenant INTEGER, balance INTEGER, payload TEXT)",
                )
                .expect("create accounts");
            runtime
                .execute_query("CREATE INDEX idx_accounts_tenant ON accounts (tenant)")
                .expect("create tenant index");

            let pad = "x".repeat(payload_len);
            let initial_rows = 56_000i64;
            for chunk_start in (0..initial_rows).step_by(1000) {
                let values = (chunk_start..chunk_start + 1000)
                    .map(|id| format!("({id}, {}, {}, '{pad}-{id}')", id % 32, id * 10))
                    .collect::<Vec<_>>()
                    .join(",");
                runtime
                    .execute_query(&format!(
                        "INSERT INTO accounts (id, tenant, balance, payload) VALUES {values}"
                    ))
                    .expect("seed batch");
            }
            runtime.checkpoint().expect("initial publish checkpoint");
            let store = runtime.db().store();
            let manager = store.get_collection("accounts").expect("accounts");
            assert!(
                manager.has_backing(),
                "accounts must be published before c3"
            );
            let files_before = dir_file_sizes(dir.path());
            let fp_before = store.first_publication_telemetry();
            let pp_before = store.paced_primary_telemetry();
            let total_rows = threads * batches_per_thread * 100;

            let started_all = std::time::Instant::now();
            let mut handles = Vec::with_capacity(threads);
            for t in 0..threads {
                let rt = runtime.clone();
                let pad_t = pad.clone();
                handles.push(
                    std::thread::Builder::new()
                        .stack_size(8 * 1024 * 1024)
                        .spawn(move || {
                            let mut lats_us = Vec::with_capacity(batches_per_thread);
                            for b in 0..batches_per_thread {
                                let base = initial_rows + ((t * batches_per_thread + b) * 100) as i64;
                                let values = (0..100i64)
                                    .map(|j| {
                                        let id = base + j;
                                        format!("({id}, {}, {}, '{pad_t}-{id}')", id % 32, id * 10)
                                    })
                                    .collect::<Vec<_>>()
                                    .join(",");
                                let sql = format!(
                                    "INSERT INTO accounts (id, tenant, balance, payload) VALUES {values}"
                                );
                                let t0 = std::time::Instant::now();
                                rt.execute_query(&sql).expect("c3 batch insert");
                                lats_us.push(t0.elapsed().as_micros() as u64);
                            }
                            lats_us
                        })
                        .expect("spawn writer"),
                );
            }
            let mut all_lats = Vec::with_capacity(threads * batches_per_thread);
            for h in handles {
                all_lats.extend(h.join().expect("join writer"));
            }
            let total_us = started_all.elapsed().as_micros().max(1) as u64;
            all_lats.sort_unstable();
            let p50 = all_lats[all_lats.len() / 2];
            let p95 = all_lats[(all_lats.len() * 95) / 100];
            let p99 = all_lats[(all_lats.len() * 99) / 100];
            let max_lat = *all_lats.last().unwrap_or(&0);
            let rows_per_s = (total_rows as f64) / (total_us as f64 / 1_000_000.0);

            let files_after = dir_file_sizes(dir.path());
            let fp_after = store.first_publication_telemetry();
            let pp_after = store.paced_primary_telemetry();
            let vd_after = store.volume_delta_telemetry();
            let rdb_before = files_before
                .iter()
                .find(|(n, _)| n == "c3.rdb")
                .map_or(0, |(_, s)| *s);
            let rdb_after = files_after
                .iter()
                .find(|(n, _)| n == "c3.rdb")
                .map_or(0, |(_, s)| *s);
            store.wait_for_in_flight_volume_delta("accounts", std::time::Duration::from_secs(30));
            let vd_final = store.volume_delta_telemetry();
            eprintln!(
                "[c3 {label}] rows={total_rows} t={threads} elapsed_ms={:.1} rows/s={rows_per_s:.0} p50={:.2}ms p95={:.2}ms p99={:.2}ms max={:.2}ms rdb_mb={:.2}->{:.2} (+{:.2}MB) lock_hold_total_ms={:.1} lock_hold_max_ms={:.1} fp_delta=({},{}) pp_delta=({},{}) vd={vd_after:?} vd_final={vd_final:?}",
                total_us as f64 / 1000.0,
                p50 as f64 / 1000.0,
                p95 as f64 / 1000.0,
                p99 as f64 / 1000.0,
                max_lat as f64 / 1000.0,
                rdb_before as f64 / (1024.0 * 1024.0),
                rdb_after as f64 / (1024.0 * 1024.0),
                rdb_after.saturating_sub(rdb_before) as f64 / (1024.0 * 1024.0),
                fp_after.outer_lock_hold_us_total.saturating_sub(fp_before.outer_lock_hold_us_total) as f64 / 1000.0,
                fp_after.outer_lock_hold_us_max as f64 / 1000.0,
                fp_after.asked - fp_before.asked,
                fp_after.installed - fp_before.installed,
                pp_after.staged_collections - pp_before.staged_collections,
                pp_after.cut_accepted - pp_before.cut_accepted,
            );
            eprintln!("[c3 {label}] files_before={files_before:?}");
            eprintln!("[c3 {label}] files_after ={files_after:?}");
            if total_rows >= 28_000 {
                assert!(
                    vd_final.off_lock_prepared >= 1 && vd_final.off_lock_consumed >= 1,
                    "{label}: expected off-lock sparse delta prep to be consumed without journal overflow: {vd_final:?}"
                );
                assert_eq!(
                    vd_final.off_lock_aborted, 0,
                    "{label}: unexpected off-lock sparse delta abort: {vd_final:?}"
                );
            }
            drop(manager);
            drop(store);
            runtime.checkpoint().expect("final c3 checkpoint");
            runtime.graceful_shutdown(true).expect("shutdown");
            drop(runtime);

            let scrub = crate::storage::compact::scrub_paged(&path).expect("scrub c3");
            assert!(
                scrub.trees.findings.is_empty(),
                "{label}: scrub findings: {:?}",
                scrub.trees.findings
            );
            assert!(scrub.assets_verified);
            assert_eq!(scrub.unclassified_pages, 0);

            let reopened = RedDBRuntime::with_options(options).expect("reopen c3");
            let expected_total = initial_rows + total_rows as i64;
            let count = reopened
                .execute_query("SELECT COUNT(*) AS c FROM accounts")
                .expect("count after reopen");
            assert_eq!(
                count.result.records[0].get("c"),
                Some(&Value::Integer(expected_total))
            );
            let tenant_count = reopened
                .execute_query("SELECT COUNT(*) AS c FROM accounts WHERE tenant = 7")
                .expect("tenant count after reopen");
            assert_eq!(
                tenant_count.result.records[0].get("c"),
                Some(&Value::Integer(expected_total / 32))
            );
            reopened.graceful_shutdown(true).expect("reopened shutdown");
        }

        run_case("control_below_delta_9600", 8, 12, 96);
        run_case("c3_28k_w8", 8, 35, 96);
        run_case("c3_40k_w16", 16, 25, 96);
    }

    #[test]
    fn m14_c3_concurrent_update_delete_supersedes_off_lock_delta_and_edge_budget_safe() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("c3_edge.rdb");
        let mut options = RedDBOptions::persistent(&path)
            .with_memory_budget(256 * 1024 * 1024)
            .with_bounded_disk_residency(true)
            .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped)
            .with_auto_checkpoint(0);
        options.group_commit.window_us_override = Some(0);
        let runtime = RedDBRuntime::with_options(options.clone()).expect("runtime");
        runtime
            .execute_query(
                "CREATE TABLE items (id INTEGER PRIMARY KEY, grp INTEGER, val INTEGER, note TEXT)",
            )
            .expect("create items");
        runtime
            .execute_query("CREATE INDEX idx_items_grp ON items (grp)")
            .expect("create grp index");

        let base_rows = 34_000i64;
        for chunk in (0..base_rows).step_by(1000) {
            let values = (chunk..chunk + 1000)
                .map(|id| format!("({id}, {}, {}, 'base-{id}')", id % 16, id))
                .collect::<Vec<_>>()
                .join(",");
            runtime
                .execute_query(&format!(
                    "INSERT INTO items (id, grp, val, note) VALUES {values}"
                ))
                .expect("seed base");
        }
        runtime.checkpoint().expect("publish base");

        let mut handles = Vec::new();
        for t in 0..4usize {
            let rt = runtime.clone();
            handles.push(
                std::thread::Builder::new()
                    .stack_size(8 * 1024 * 1024)
                    .spawn(move || {
                        for b in 0..65usize {
                            let start = base_rows + ((t * 65 + b) * 100) as i64;
                            let values = (0..100i64)
                                .map(|j| {
                                    let id = start + j;
                                    format!("({id}, {}, {}, 'new-{id}')", id % 16, id)
                                })
                                .collect::<Vec<_>>()
                                .join(",");
                            rt.execute_query(&format!(
                                "INSERT INTO items (id, grp, val, note) VALUES {values}"
                            ))
                            .expect("concurrent insert");
                        }
                    })
                    .expect("spawn inserter"),
            );
        }
        let rt_mut = runtime.clone();
        handles.push(
            std::thread::Builder::new()
                .stack_size(8 * 1024 * 1024)
                .spawn(move || {
                    for id in 0..200i64 {
                        rt_mut
                            .execute_query(&format!(
                                "UPDATE items SET grp = 99, val = val + 1000000 WHERE id = {id}"
                            ))
                            .expect("concurrent update base");
                    }
                    for id in 200..300i64 {
                        rt_mut
                            .execute_query(&format!("DELETE FROM items WHERE id = {id}"))
                            .expect("concurrent delete base");
                    }
                })
                .expect("spawn mutator"),
        );
        for h in handles {
            h.join().expect("join worker");
        }

        let store = runtime.db().store();
        store.wait_for_in_flight_volume_delta("items", std::time::Duration::from_secs(30));
        let mut vd = store.volume_delta_telemetry();
        let concurrent_rows = base_rows + 26_000;
        let mut rows = concurrent_rows;
        while vd.off_lock_consumed == 0 && rows < concurrent_rows + 60_000 {
            let values = (rows..rows + 1000)
                .map(|id| format!("({id}, {}, {id}, 'more-{id}')", id % 16))
                .collect::<Vec<_>>()
                .join(",");
            runtime
                .execute_query(&format!(
                    "INSERT INTO items (id, grp, val, note) VALUES {values}"
                ))
                .expect("insert without other writers");
            rows += 1000;
            store.wait_for_in_flight_volume_delta("items", std::time::Duration::from_secs(30));
            vd = store.volume_delta_telemetry();
        }
        assert!(
            vd.off_lock_prepared >= 1 && vd.off_lock_consumed >= 1,
            "edge 256 MiB budget must still run bounded off-lock sparse delta cleanly: {vd:?}"
        );
        drop(store);

        runtime.checkpoint().expect("final edge checkpoint");
        runtime.graceful_shutdown(true).expect("shutdown edge");
        drop(runtime);

        let scrub = crate::storage::compact::scrub_paged(&path).expect("scrub edge");
        assert!(
            scrub.trees.findings.is_empty(),
            "{:?}",
            scrub.trees.findings
        );
        assert!(scrub.assets_verified);
        assert_eq!(scrub.unclassified_pages, 0);

        let reopened = RedDBRuntime::with_options(options).expect("reopen edge");
        let total = reopened
            .execute_query("SELECT COUNT(*) AS c FROM items")
            .expect("count items");
        assert_eq!(
            total.result.records[0].get("c"),
            Some(&Value::Integer(rows - 100))
        );
        let updated = reopened
            .execute_query("SELECT COUNT(*) AS c FROM items WHERE grp = 99")
            .expect("count updated grp");
        assert_eq!(
            updated.result.records[0].get("c"),
            Some(&Value::Integer(200))
        );
        let deleted = reopened
            .execute_query("SELECT id FROM items WHERE id = 250")
            .expect("check deleted id");
        assert!(deleted.result.records.is_empty());
        reopened.graceful_shutdown(true).expect("shutdown reopened");
    }

    #[test]
    fn m14_stage1b_high_concurrency_16w_first_publication_never_aborts_to_full_rebuild() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("m14_stage1b_16w.rdb");
        let mut options = RedDBOptions::persistent(&path)
            .with_memory_budget(4 * 1024 * 1024 * 1024)
            .with_bounded_disk_residency(true)
            .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped)
            .with_auto_checkpoint(0);
        options.group_commit.window_us_override = Some(0);
        let runtime = RedDBRuntime::with_options(options.clone()).expect("runtime");

        runtime
            .execute_query(
                "CREATE TABLE orders (id INTEGER PRIMARY KEY, tenant INTEGER, balance INTEGER, payload TEXT)",
            )
            .expect("create orders");
        runtime
            .execute_query("CREATE INDEX idx_orders_tenant ON orders (tenant)")
            .expect("create tenant index");

        let initial_rows = 16_000i64;
        for chunk_start in (0..initial_rows).step_by(500) {
            let values = (chunk_start..chunk_start + 500)
                .map(|id| format!("({id}, {}, {}, 'seed-{id}')", id % 32, id * 10))
                .collect::<Vec<_>>()
                .join(",");
            runtime
                .execute_query(&format!(
                    "INSERT INTO orders (id, tenant, balance, payload) VALUES {values}"
                ))
                .expect("seed batch");
        }

        let threads = 16usize;
        let batches_per_thread = 25usize;
        let started_all = std::time::Instant::now();
        let mut handles = Vec::with_capacity(threads);
        for t in 0..threads {
            let rt = runtime.clone();
            handles.push(
                std::thread::Builder::new()
                    .stack_size(8 * 1024 * 1024)
                    .spawn(move || {
                        let mut lats_us = Vec::with_capacity(batches_per_thread);
                        for b in 0..batches_per_thread {
                            let base = initial_rows + ((t * batches_per_thread + b) * 100) as i64;
                            let values = (0..100i64)
                                .map(|j| {
                                    let id = base + j;
                                    format!("({id}, {}, {}, 'batch-{id}')", id % 32, id * 10)
                                })
                                .collect::<Vec<_>>()
                                .join(",");
                            let sql = format!(
                                "INSERT INTO orders (id, tenant, balance, payload) VALUES {values}"
                            );
                            let t0 = std::time::Instant::now();
                            rt.execute_query(&sql).expect("concurrent 16w batch insert");
                            lats_us.push(t0.elapsed().as_micros() as u64);
                        }
                        lats_us
                    })
                    .expect("spawn writer"),
            );
        }

        let mut all_lats = Vec::with_capacity(threads * batches_per_thread);
        for h in handles {
            all_lats.extend(h.join().expect("join writer"));
        }
        let total_ms = started_all.elapsed().as_millis() as u64;
        all_lats.sort_unstable();
        let p50 = all_lats[all_lats.len() / 2];
        let p95 = all_lats[(all_lats.len() * 95) / 100];
        let p99 = all_lats[(all_lats.len() * 99) / 100];
        let max_lat = *all_lats.last().unwrap_or(&0);

        let store = runtime.db().store();
        let manager = store.get_collection("orders").expect("orders");
        let wait_deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        while (!manager.has_backing() || store.first_publication_telemetry().installed == 0)
            && std::time::Instant::now() < wait_deadline
        {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }

        let fp = store.first_publication_telemetry();
        let pp = store.paced_primary_telemetry();
        eprintln!(
            "[m14_stage1b_16w] total_ms={total_ms} p50_ms={:.2} p95_ms={:.2} p99_ms={:.2} max_ms={:.2} fp={fp:?} pp={pp:?}",
            p50 as f64 / 1000.0,
            p95 as f64 / 1000.0,
            p99 as f64 / 1000.0,
            max_lat as f64 / 1000.0
        );
        assert!(manager.has_backing(), "orders must install paged backing");
        assert!(fp.installed >= 1, "expected installed >= 1: {fp:?}");
        assert!(
            pp.staged_collections >= 1 && pp.cut_accepted >= 1,
            "16w flood must converge via fused off-lock staging without falling back to full rebuild: {pp:?}"
        );
        assert_eq!(
            pp.cut_aborted_journal_lost, 0,
            "headroom pacing must prevent mutation journal overflow: {pp:?}"
        );
        assert_eq!(
            pp.cut_aborted_delta_limit, 0,
            "headroom pacing must prevent delta limit abort: {pp:?}"
        );
        assert_eq!(
            pp.cut_aborted_pass_budget, 0,
            "catch-up must converge cleanly without aborting: {pp:?}"
        );
        drop(manager);
        drop(store);

        runtime.checkpoint().expect("final checkpoint");
        runtime.graceful_shutdown(true).expect("graceful shutdown");
        drop(runtime);

        let scrub = crate::storage::compact::scrub_paged(&path).expect("scrub paged");
        assert!(
            scrub.trees.findings.is_empty(),
            "scrub findings: {:?}",
            scrub.trees.findings
        );
        assert!(scrub.assets_verified);
        assert_eq!(scrub.unclassified_pages, 0);

        let reopened = RedDBRuntime::with_options(options).expect("reopen");
        let cnt = reopened
            .execute_query("SELECT COUNT(*) AS c FROM orders")
            .expect("count orders");
        assert_eq!(
            cnt.result.records[0].get("c"),
            Some(&Value::Integer(56_000))
        );
        let tenant0 = reopened
            .execute_query("SELECT COUNT(*) AS c FROM orders WHERE tenant = 0")
            .expect("tenant index count");
        assert_eq!(
            tenant0.result.records[0].get("c"),
            Some(&Value::Integer(56_000 / 32))
        );
        reopened.graceful_shutdown(true).expect("shutdown reopened");
    }

    #[test]
    fn b46b_tight_budget_concurrent_large_row_table_load_stays_bounded() {
        fn payload_8k(seed: usize) -> String {
            const HEX: &[u8; 16] = b"0123456789abcdef";
            let mut x = (seed as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0xBF58_476D_1CE4_E5B9;
            let mut out = String::with_capacity(8192);
            for _ in 0..512 {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                let mut v = x;
                for _ in 0..16 {
                    out.push(HEX[(v & 0xF) as usize] as char);
                    v >>= 4;
                }
            }
            out
        }

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("tight_table_8k.rdb");
        let budget = 64 * 1024 * 1024u64;
        let mut options = RedDBOptions::persistent(&path)
            .with_memory_budget(budget)
            .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped)
            .with_auto_checkpoint(0);
        options.group_commit.window_us_override = Some(0);
        let runtime = RedDBRuntime::with_options(options.clone()).expect("runtime");
        runtime
            .execute_query("CREATE TABLE big_rows (id INTEGER PRIMARY KEY, grp INTEGER, body TEXT)")
            .expect("create big_rows");

        let store = runtime.db().store();
        let resident_max = store
            .config()
            .resident_memory_bytes_max
            .expect("automatic disk residency active");
        let peak_live_seg = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
        let workers = 4usize;
        let batches_per_worker = 30usize;
        let rows_per_batch = 40usize;
        let mut handles = Vec::with_capacity(workers);
        for w in 0..workers {
            let rt = runtime.clone();
            let st = std::sync::Arc::clone(&store);
            let peak = std::sync::Arc::clone(&peak_live_seg);
            handles.push(
                std::thread::Builder::new()
                    .stack_size(8 * 1024 * 1024)
                    .spawn(move || {
                        let mut sql = String::with_capacity(rows_per_batch * 8300 + 128);
                        for b in 0..batches_per_worker {
                            sql.clear();
                            sql.push_str("INSERT INTO big_rows (id, grp, body) VALUES ");
                            for j in 0..rows_per_batch {
                                if j > 0 {
                                    sql.push(',');
                                }
                                let id = w * batches_per_worker * rows_per_batch
                                    + b * rows_per_batch
                                    + j
                                    + 1;
                                let body = payload_8k(id);
                                use std::fmt::Write as _;
                                let _ = write!(&mut sql, "({id},{},'{body}')", id % 32);
                            }
                            rt.execute_query(&sql).expect("insert big_rows batch");
                            peak.fetch_max(
                                st.segment_memory_bytes(),
                                std::sync::atomic::Ordering::Relaxed,
                            );
                        }
                    })
                    .expect("spawn worker"),
            );
        }
        for h in handles {
            h.join().expect("join worker");
        }

        let mgr = store.get_collection("big_rows").expect("big_rows");
        let peak_seg = peak_live_seg.load(std::sync::atomic::Ordering::Relaxed);
        eprintln!(
            "b46b tight_table_8k backed={} peak_live_seg_mib={:.2} resident_max_mib={:.2}",
            mgr.has_backing(),
            peak_seg as f64 / (1024.0 * 1024.0),
            resident_max as f64 / (1024.0 * 1024.0),
        );
        assert!(
            mgr.has_backing(),
            "big_rows must page to disk under 64 MiB cap"
        );
        let allowed_peak = resident_max + (workers as u64) * 2 * 1024 * 1024;
        assert!(
            peak_seg <= allowed_peak,
            "concurrent 8 KiB table load exceeded bounded SegmentArena peak: peak={peak_seg}, allowed={allowed_peak}, resident_max={resident_max}"
        );
        drop(mgr);
        drop(store);

        runtime.checkpoint().expect("final checkpoint");
        runtime.graceful_shutdown(true).expect("shutdown");
        drop(runtime);

        let scrub = crate::storage::compact::scrub_paged(&path).expect("scrub paged");
        assert!(
            scrub.trees.findings.is_empty(),
            "scrub findings: {:?}",
            scrub.trees.findings
        );
        assert!(scrub.assets_verified);
        assert_eq!(scrub.unclassified_pages, 0);

        let reopened = RedDBRuntime::with_options(options).expect("reopen");
        let cnt = reopened
            .execute_query("SELECT COUNT(*) AS c FROM big_rows")
            .expect("count big_rows");
        assert_eq!(
            cnt.result.records[0].get("c"),
            Some(&Value::Integer(
                (workers * batches_per_worker * rows_per_batch) as i64
            ))
        );
        reopened.graceful_shutdown(true).expect("shutdown reopened");
    }

    #[test]
    fn m14_c3_56k_8k_20k_crossover_bounded_lock_hold_and_zero_republish() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("m14_c3_crossover.rdb");
        let mut options = RedDBOptions::persistent(&path)
            .with_memory_budget(4 * 1024 * 1024 * 1024)
            .with_bounded_disk_residency(true)
            .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped)
            .with_auto_checkpoint(0);
        options.group_commit.window_us_override = Some(0);
        let runtime = RedDBRuntime::with_options(options.clone()).expect("runtime");

        runtime
            .execute_query(
                "CREATE TABLE m14_orders (id INTEGER PRIMARY KEY, tenant_id INTEGER, amount INTEGER, payload TEXT)",
            )
            .expect("create m14_orders");

        let pad = "x".repeat(256);
        let mut expected_sum: i64 = 0;
        let mut insert_range = |first: i64, last: i64| -> Vec<(u64, i64)> {
            let mut lats = Vec::new();
            for batch in (first..=last).step_by(100) {
                let end = (batch + 99).min(last);
                let mut rows = String::with_capacity(100 * 290);
                for id in batch..=end {
                    if id > batch {
                        rows.push(',');
                    }
                    let tenant = id % 20;
                    let amt = (id * 37) % 10_000;
                    expected_sum += amt;
                    use std::fmt::Write as _;
                    let _ = write!(&mut rows, "({id},{tenant},{amt},'{pad}')");
                }
                let t0 = std::time::Instant::now();
                runtime
                    .execute_query(&format!(
                        "INSERT INTO m14_orders (id, tenant_id, amount, payload) VALUES {rows}"
                    ))
                    .expect("insert crossover batch");
                lats.push((t0.elapsed().as_micros() as u64, batch));
            }
            lats
        };

        let _ = insert_range(1, 56_000);
        runtime.checkpoint().expect("initial 56k checkpoint");
        let _ = crate::storage::unified::store::take_republished_collections();

        let store = runtime.db().store();
        let mgr = store.get_collection("m14_orders").expect("m14_orders");
        assert!(
            mgr.has_backing(),
            "m14_orders must be published before crossover"
        );
        let vd_before = store.volume_delta_telemetry();

        let _ = insert_range(56_001, 64_000);
        let mut crossover_lats = insert_range(64_001, 84_000);
        store.wait_for_in_flight_volume_delta("m14_orders", std::time::Duration::from_secs(30));
        let vd_after = store.volume_delta_telemetry();
        let republished = crate::storage::unified::store::take_republished_collections();

        crossover_lats.sort_unstable_by_key(|(lat, _)| *lat);
        let p50 = crossover_lats[crossover_lats.len() / 2].0;
        let p95 = crossover_lats[(crossover_lats.len() * 95) / 100].0;
        let p99 = crossover_lats[(crossover_lats.len() * 99) / 100].0;
        let (max_us, max_id) = *crossover_lats.last().unwrap_or(&(0, 0));
        eprintln!(
            "[m14_c3_crossover] p50={:.2}ms p95={:.2}ms p99={:.2}ms max={:.2}ms (id={max_id}) vd_after={vd_after:?} republished={republished:?}",
            p50 as f64 / 1000.0,
            p95 as f64 / 1000.0,
            p99 as f64 / 1000.0,
            max_us as f64 / 1000.0,
        );

        assert!(
            !republished.iter().any(|entry| entry.starts_with("m14_orders:")),
            "published m14_orders crossover must never trigger a whole-collection republish: {republished:?}"
        );
        assert!(
            vd_after.off_lock_prepared > vd_before.off_lock_prepared
                && vd_after.off_lock_consumed > vd_before.off_lock_consumed,
            "crossover must execute off-lock sparse delta prep and consume it: before={vd_before:?} after={vd_after:?}"
        );
        assert_eq!(
            vd_after.off_lock_aborted, vd_before.off_lock_aborted,
            "crossover must not abort off-lock sparse delta: {vd_after:?}"
        );
        assert!(
            vd_after.sparse_deltas_applied > vd_before.sparse_deltas_applied,
            "sparse delta phase telemetry must always record applied deltas: {vd_after:?}"
        );
        assert!(
            vd_after.sparse_posting_bulk_trees > vd_before.sparse_posting_bulk_trees,
            "monotonic PK and red.count posting trees must use bulk_insert_sorted tail fast path: {vd_after:?}"
        );
        assert!(
            vd_after.checkpoints_total > vd_before.checkpoints_total,
            "checkpoint phase telemetry must record every checkpoint regardless of 200ms log threshold: {vd_after:?}"
        );

        drop(mgr);
        drop(store);
        runtime.checkpoint().expect("final crossover checkpoint");
        runtime.graceful_shutdown(true).expect("shutdown crossover");
        drop(runtime);

        let scrub = crate::storage::compact::scrub_paged(&path).expect("scrub crossover");
        assert!(
            scrub.trees.findings.is_empty(),
            "scrub findings: {:?}",
            scrub.trees.findings
        );
        assert!(scrub.assets_verified);
        assert_eq!(scrub.unclassified_pages, 0);

        let reopened = RedDBRuntime::with_options(options).expect("reopen crossover");
        let summary = reopened
            .execute_query("SELECT COUNT(*) AS c, SUM(amount) AS s FROM m14_orders")
            .expect("verify count and sum after reopen");
        assert_eq!(
            summary.result.records[0].get("c"),
            Some(&Value::Integer(84_000))
        );
        assert_eq!(
            summary.result.records[0].get("s"),
            Some(&Value::Integer(expected_sum))
        );
        reopened.graceful_shutdown(true).expect("shutdown reopened");
    }

    #[test]
    fn b78d_volume_delta_releases_handoff_inside_finish_cut_before_post_cut_work() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("b78d_handoff.rdb");
        let options = RedDBOptions::persistent(&path)
            .with_memory_budget(2 * 1024 * 1024 * 1024)
            .with_bounded_disk_residency(true);
        let runtime = std::sync::Arc::new(
            RedDBRuntime::with_options(options).expect("open b78d handoff runtime"),
        );

        runtime
            .execute_query("CREATE TABLE b78d_t (id INT PRIMARY KEY, v INT)")
            .expect("create table");
        runtime
            .execute_query("INSERT INTO b78d_t (id, v) VALUES (1, 10), (2, 20)")
            .expect("seed rows");
        runtime.checkpoint().expect("initial publish");
        runtime
            .execute_query("INSERT INTO b78d_t (id, v) VALUES (3, 30), (4, 40)")
            .expect("delta rows");

        let store = runtime.db().store();
        let handoff = store
            .claim_volume_delta_handoff_for_test("b78d_t")
            .expect("claim volume delta handoff");
        assert!(store.is_volume_delta_in_flight("b78d_t"));
        let completed_before = store.volume_delta_telemetry().completed;

        let (cut_ready_tx, cut_ready_rx) = std::sync::mpsc::channel();
        let (cut_resume_tx, cut_resume_rx) = std::sync::mpsc::channel();
        let rt_worker = std::sync::Arc::clone(&runtime);
        let worker = std::thread::spawn(move || {
            crate::runtime::impl_catalog_accessors::checkpoint_cut_test::install_cut_barrier(
                cut_ready_tx,
                cut_resume_rx,
            );
            let stopped = std::sync::atomic::AtomicBool::new(false);
            rt_worker.execute_off_lock_volume_delta(vec![handoff], &stopped);
        });

        cut_ready_rx
            .recv_timeout(std::time::Duration::from_secs(15))
            .expect("worker reached after_data_cut");

        assert!(
            !store.is_volume_delta_in_flight("b78d_t"),
            "VolumeDeltaHandoff must release inside finish_cut before post-cut work"
        );
        assert_eq!(
            store.volume_delta_telemetry().completed,
            completed_before + 1
        );

        let wait_started = std::time::Instant::now();
        store.wait_for_in_flight_volume_delta("b78d_t", std::time::Duration::from_secs(5));
        assert!(
            wait_started.elapsed() < std::time::Duration::from_millis(200),
            "writer wait must return immediately once finish_cut completes"
        );

        cut_resume_tx.send(()).expect("resume worker");
        worker.join().expect("join volume delta worker");

        let check = runtime
            .execute_query("SELECT COUNT(*) AS c, SUM(v) AS s FROM b78d_t")
            .expect("verify rows after volume delta");
        assert_eq!(check.result.records[0].get("c"), Some(&Value::Integer(4)));
        assert_eq!(check.result.records[0].get("s"), Some(&Value::Integer(100)));
        runtime.graceful_shutdown(true).expect("shutdown");
    }

    #[test]
    fn b78d_volume_delta_skips_hypertable_revalidation_and_preserves_sql_exactness() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("b78d_hypertable.rdb");
        let options = RedDBOptions::persistent(&path)
            .with_memory_budget(2 * 1024 * 1024 * 1024)
            .with_bounded_disk_residency(true);
        let runtime = RedDBRuntime::with_options(options).expect("open b78d hypertable runtime");

        runtime
            .execute_query("CREATE HYPERTABLE b78d_metrics TIME_COLUMN ts CHUNK_INTERVAL '1m'")
            .expect("create columnar hypertable");

        let minute_ns: i64 = 60_000_000_000;
        let t0: i64 = 1_797_721_200_000_000_000;
        let mut expected_sum: i64 = 0;
        let mut expected_count: i64 = 0;

        for chunk_idx in 0..3i64 {
            let mut vals = Vec::new();
            for j in 0..20i64 {
                let ts = t0 + chunk_idx * minute_ns + j * 1_000_000_000;
                let v = (chunk_idx + 1) * 10 + j;
                expected_sum += v;
                expected_count += 1;
                vals.push(format!("({ts}, {v})"));
            }
            runtime
                .execute_query(&format!(
                    "INSERT INTO b78d_metrics (ts, value) VALUES {}",
                    vals.join(",")
                ))
                .expect("seed hypertable chunk");
        }
        let reval_before_explicit =
            crate::runtime::impl_timeseries::revalidate_sealed_projections_calls_for_test();
        runtime
            .checkpoint()
            .expect("explicit checkpoint seals chunks");
        let reval_after_explicit =
            crate::runtime::impl_timeseries::revalidate_sealed_projections_calls_for_test();
        assert!(
            reval_after_explicit > reval_before_explicit,
            "explicit checkpoint must still run revalidate_sealed_projections"
        );
        let sealed_before = runtime.columnar_chunk_count("b78d_metrics");
        assert!(
            sealed_before >= 2,
            "explicit checkpoint should seal closed chunks, got {sealed_before}"
        );

        for chunk_idx in 3..5i64 {
            let mut vals = Vec::new();
            for j in 0..20i64 {
                let ts = t0 + chunk_idx * minute_ns + j * 1_000_000_000;
                let v = (chunk_idx + 1) * 10 + j;
                expected_sum += v;
                expected_count += 1;
                vals.push(format!("({ts}, {v})"));
            }
            runtime
                .execute_query(&format!(
                    "INSERT INTO b78d_metrics (ts, value) VALUES {}",
                    vals.join(",")
                ))
                .expect("append streaming hypertable chunk");
        }

        let store = runtime.db().store();
        let handoff = store
            .claim_volume_delta_handoff_for_test("b78d_metrics")
            .expect("claim hypertable volume delta");
        let reval_before_vd =
            crate::runtime::impl_timeseries::revalidate_sealed_projections_calls_for_test();
        let scans_before_vd =
            crate::runtime::impl_timeseries::verified_projection_full_scans_for_test();
        let stopped = std::sync::atomic::AtomicBool::new(false);
        runtime.execute_off_lock_volume_delta(vec![handoff], &stopped);
        let reval_after_vd =
            crate::runtime::impl_timeseries::revalidate_sealed_projections_calls_for_test();
        let scans_after_vd =
            crate::runtime::impl_timeseries::verified_projection_full_scans_for_test();

        assert_eq!(
            reval_after_vd, reval_before_vd,
            "volume delta must skip revalidate_sealed_projections"
        );
        assert_eq!(
            scans_after_vd, scans_before_vd,
            "volume delta must perform zero verified_projection full scans"
        );
        assert_eq!(
            runtime.columnar_chunk_count("b78d_metrics"),
            sealed_before,
            "volume delta must skip seal_hypertable_chunks_for_checkpoint"
        );

        let agg = runtime
            .execute_query("SELECT COUNT(*) AS c, SUM(value) AS s FROM b78d_metrics")
            .expect("exact SQL agg after volume delta");
        assert_eq!(
            agg.result.records[0].get("c"),
            Some(&Value::Integer(expected_count))
        );
        assert_eq!(
            agg.result.records[0].get("s"),
            Some(&Value::Integer(expected_sum))
        );

        let late_ts = t0 + 500_000_000;
        runtime
            .execute_query(&format!(
                "INSERT INTO b78d_metrics (ts, value) VALUES ({late_ts}, 777)"
            ))
            .expect("insert late row into previously sealed window");
        expected_count += 1;
        expected_sum += 777;

        let agg_late = runtime
            .execute_query("SELECT COUNT(*) AS c, SUM(value) AS s FROM b78d_metrics")
            .expect("exact SQL agg with late row");
        assert_eq!(
            agg_late.result.records[0].get("c"),
            Some(&Value::Integer(expected_count))
        );
        assert_eq!(
            agg_late.result.records[0].get("s"),
            Some(&Value::Integer(expected_sum))
        );

        runtime
            .checkpoint()
            .expect("explicit checkpoint after stream");
        assert!(
            runtime.columnar_chunk_count("b78d_metrics") > sealed_before,
            "explicit checkpoint must resume sealing newly closed chunks"
        );
        let agg_final = runtime
            .execute_query("SELECT COUNT(*) AS c, SUM(value) AS s FROM b78d_metrics")
            .expect("exact SQL agg after explicit re-seal");
        assert_eq!(
            agg_final.result.records[0].get("c"),
            Some(&Value::Integer(expected_count))
        );
        assert_eq!(
            agg_final.result.records[0].get("s"),
            Some(&Value::Integer(expected_sum))
        );

        runtime.graceful_shutdown(true).expect("shutdown");
    }

    #[test]
    fn b78d_heavy_sorted_delta_cooldown_and_tight_ram_safety() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path_srv = dir.path().join("b78d_srv.rdb");
        let rt_srv = RedDBRuntime::with_options(
            RedDBOptions::persistent(&path_srv)
                .with_memory_budget(2 * 1024 * 1024 * 1024)
                .with_bounded_disk_residency(true),
        )
        .expect("open server runtime");

        rt_srv
            .execute_query("CREATE TABLE b78d_pace (id INT PRIMARY KEY, v INT)")
            .expect("create table");
        let mut next_id = 1i64;
        for _ in 0..175 {
            let values = (0..200)
                .map(|_| {
                    let id = next_id;
                    next_id += 1;
                    format!("({id}, {})", id % 100)
                })
                .collect::<Vec<_>>()
                .join(",");
            rt_srv
                .execute_query(&format!("INSERT INTO b78d_pace (id, v) VALUES {values}"))
                .expect("seed batch");
        }
        rt_srv.checkpoint().expect("publish base");

        let store_srv = rt_srv.db().store();
        store_srv.record_sparse_delta_phases_for_test(5, 10, 250, 2, 0);
        assert!(
            !store_srv.heavy_sorted_cooldown_active_for_test(),
            "pure bulk_trees delta must never activate heavy sorted cooldown"
        );
        store_srv.record_recent_first_publication_for_test("b78d_pace");

        for _ in 0..65 {
            let values = (0..200)
                .map(|_| {
                    let id = next_id;
                    next_id += 1;
                    format!("({id}, {})", id % 100)
                })
                .collect::<Vec<_>>()
                .join(",");
            rt_srv
                .execute_query(&format!("INSERT INTO b78d_pace (id, v) VALUES {values}"))
                .expect("delta batch");
        }
        store_srv.reset_delta_sample_clock_for_test();
        assert!(
            store_srv.collection_outgrowing_its_delta().is_none(),
            "recent first publication on <= SHORT_COPY_ROWS must suppress redundant volume delta under ample headroom"
        );
        store_srv.record_sparse_delta_phases_for_test(10, 40, 940, 0, 1);
        assert!(store_srv.heavy_sorted_cooldown_active_for_test());
        store_srv.reset_delta_sample_clock_for_test();
        assert!(
            store_srv.collection_outgrowing_its_delta().is_none(),
            "heavy sorted delta cooldown must suppress redundant volume-only triggers under ample headroom"
        );

        let path_tight = dir.path().join("b78d_tight.rdb");
        let rt_tight = RedDBRuntime::with_options(
            RedDBOptions::persistent(&path_tight)
                .with_memory_budget(256 * 1024 * 1024)
                .with_bounded_disk_residency(true),
        )
        .expect("open tight runtime");
        rt_tight
            .execute_query("CREATE TABLE b78d_tight_t (id INT PRIMARY KEY, v INT)")
            .expect("create tight table");
        let mut tid = 1i64;
        for _ in 0..175 {
            let values = (0..200)
                .map(|_| {
                    let id = tid;
                    tid += 1;
                    format!("({id}, {})", id % 100)
                })
                .collect::<Vec<_>>()
                .join(",");
            rt_tight
                .execute_query(&format!("INSERT INTO b78d_tight_t (id, v) VALUES {values}"))
                .expect("seed tight batch");
        }
        rt_tight.checkpoint().expect("publish tight base");
        let store_tight = rt_tight.db().store();
        store_tight.record_sparse_delta_phases_for_test(10, 40, 940, 0, 1);
        store_tight.record_recent_first_publication_for_test("b78d_tight_t");
        assert!(store_tight.heavy_sorted_cooldown_active_for_test());
        for _ in 0..65 {
            let values = (0..200)
                .map(|_| {
                    let id = tid;
                    tid += 1;
                    format!("({id}, {})", id % 100)
                })
                .collect::<Vec<_>>()
                .join(",");
            rt_tight
                .execute_query(&format!("INSERT INTO b78d_tight_t (id, v) VALUES {values}"))
                .expect("delta tight batch");
        }
        store_tight.reset_delta_sample_clock_for_test();
        let tight_due_or_flushed = store_tight.collection_outgrowing_its_delta().is_some()
            || store_tight.volume_delta_telemetry().checkpoints_total > 1;
        assert!(
            tight_due_or_flushed,
            "tight <= 512 MiB budget must never defer volume checkpoints behind heavy-sorted cooldown"
        );

        rt_srv.graceful_shutdown(true).expect("shutdown srv");
        rt_tight.graceful_shutdown(true).expect("shutdown tight");
    }

    fn insert_pacing_rows(rt: &RedDBRuntime, table: &str, first: usize, count: usize) {
        for start in (first..first + count).step_by(200) {
            let values = (start..(start + 200).min(first + count))
                .map(|id| format!("({id}, {})", id % 100))
                .collect::<Vec<_>>()
                .join(",");
            rt.execute_query(&format!("INSERT INTO {table} (id, v) VALUES {values}"))
                .expect("insert pacing rows");
        }
    }

    fn pacing_runtime(path: &std::path::Path) -> RedDBRuntime {
        RedDBRuntime::with_options(
            RedDBOptions::persistent(path)
                .with_memory_budget(2 * 1024 * 1024 * 1024)
                .with_bounded_disk_residency(true),
        )
        .expect("open pacing database")
    }

    fn verify_pacing_reopen(
        rt: RedDBRuntime,
        path: &std::path::Path,
        tables: &[(&str, i64)],
        check_kv: bool,
    ) {
        rt.checkpoint().expect("final checkpoint");
        rt.graceful_shutdown(true).expect("shutdown");
        drop(rt);
        let reopened = pacing_runtime(path);
        for (table, expected) in tables {
            let count = reopened
                .execute_query(&format!("SELECT COUNT(*) AS c FROM {table}"))
                .expect("count after reopen");
            assert_eq!(
                count.result.records[0].get("c"),
                Some(&Value::Integer(*expected)),
                "{table}"
            );
        }
        if check_kv {
            let kv = reopened
                .execute_query("KV GET side_kv.k1")
                .expect("read side_kv");
            assert!(!kv.result.records.is_empty());
        }
        reopened
            .graceful_shutdown(true)
            .expect("shutdown after reopen");
        drop(reopened);
        let report = crate::storage::compact::scrub_paged(path).expect("scrub after reopen");
        assert!(
            report.trees.findings.is_empty(),
            "{:?}",
            report.trees.findings
        );
        assert_eq!(report.unclassified_pages, 0);
        assert!(report.assets_verified);
    }

    #[test]
    fn b114c_per_collection_pacing_does_not_block_unrelated_collections() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("b114c_pacing.rdb");
        let rt = pacing_runtime(&path);
        for name in ["hot_tbl", "side_tbl"] {
            rt.execute_query(&format!("CREATE TABLE {name} (id INT PRIMARY KEY, v INT)"))
                .expect("create table");
        }
        insert_pacing_rows(&rt, "hot_tbl", 1, 33_000);
        rt.checkpoint().expect("publish hot_tbl");
        let store = rt.db().store();

        let hold = store
            .claim_volume_delta_handoff_for_test("hot_tbl")
            .expect("hold");
        insert_pacing_rows(&rt, "hot_tbl", 33_001, 13_000);
        drop(hold);
        store.record_recent_first_publication_for_test("hot_tbl");
        store.reset_delta_sample_clock_for_test();
        assert!(store.collection_outgrowing_its_delta().is_none());

        let hold = store
            .claim_volume_delta_handoff_for_test("hot_tbl")
            .expect("hold");
        insert_pacing_rows(&rt, "hot_tbl", 46_001, 1_000);
        drop(hold);
        store.record_recent_first_publication_for_test("hot_tbl");
        store.record_sparse_delta_phases_for_test(5, 10, 940, 0, 1);
        store.reset_delta_sample_clock_for_test();
        let before = store.volume_delta_telemetry();
        let trigger = store
            .collection_outgrowing_its_delta()
            .expect("early reference handoff");
        assert_eq!(trigger.collection, "hot_tbl");
        assert_eq!(trigger.pending_rows, 14_000);
        assert!(!trigger.first_publication && !trigger.headroom_critical);
        assert_eq!(
            store.volume_delta_telemetry().trigger_refs_handoff,
            before.trigger_refs_handoff + 1
        );
        let handoff = trigger
            .try_into_volume_delta_handoff(store.clone())
            .ok()
            .expect("claim worker");

        insert_pacing_rows(&rt, "hot_tbl", 47_001, 400);
        let before = store.volume_delta_telemetry();
        assert_eq!(before.handoff_headroom_waits, 0);
        rt.execute_query("INSERT INTO side_tbl (id, v) VALUES (1, 10)")
            .expect("side insert");
        rt.execute_query("BEGIN").expect("side begin");
        rt.execute_query("INSERT INTO side_tbl (id, v) VALUES (2, 20)")
            .expect("side transaction");
        rt.execute_query("COMMIT").expect("side commit");
        rt.execute_query("KV PUT side_kv.k1 = 'v1'")
            .expect("side put");
        let after = store.volume_delta_telemetry();
        assert!(store.is_volume_delta_in_flight("hot_tbl"));
        assert_eq!(after.handoff_headroom_waits, before.handoff_headroom_waits);
        assert!(after.pace_skipped_unrelated >= before.pace_skipped_unrelated + 3);

        insert_pacing_rows(&rt, "side_tbl", 3, 2_000);
        store.reset_delta_sample_clock_for_test();
        let trigger = store
            .collection_outgrowing_its_delta()
            .expect("critical references");
        assert!(trigger.headroom_critical);
        assert!(store.volume_delta_telemetry().trigger_refs_critical > after.trigger_refs_critical);
        drop(trigger);
        assert_eq!(store.volume_delta_telemetry().handoff_headroom_waits, 0);

        std::thread::scope(|scope| {
            let writer = scope.spawn(|| {
                rt.execute_query("INSERT INTO hot_tbl (id, v) VALUES (47401, 1)")
                    .expect("same-table writer");
            });
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(8);
            while store.volume_delta_telemetry().handoff_headroom_waits == 0
                && !writer.is_finished()
                && std::time::Instant::now() < deadline
            {
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            let waited = store.volume_delta_telemetry().handoff_headroom_waits > 0;
            let blocked = !writer.is_finished();
            drop(handoff);
            writer.join().expect("writer join");
            assert!(
                waited && blocked,
                "same-table writer must wait for the handoff"
            );
        });
        drop(store);
        verify_pacing_reopen(rt, &path, &[("hot_tbl", 47_401), ("side_tbl", 2_002)], true);
    }

    fn table_with_changes(
        rt: &RedDBRuntime,
        changed: usize,
    ) -> crate::storage::unified::store::VolumeDeltaHandoff {
        rt.execute_query("CREATE TABLE loaded (id INT PRIMARY KEY, v INT)")
            .expect("create table");
        insert_pacing_rows(rt, "loaded", 1, 40_000);
        rt.checkpoint().expect("first save");
        let claim = rt
            .db()
            .store()
            .claim_volume_delta_handoff_for_test("loaded")
            .expect("claim");
        insert_pacing_rows(rt, "loaded", 40_001, changed);
        claim
    }

    fn insert_at_once(rt: &RedDBRuntime, first: usize, rows: usize) -> RedDBResult<()> {
        let values: Vec<_> = (first..first + rows)
            .map(|id| format!("({id}, 1)"))
            .collect();
        rt.execute_query(&format!(
            "INSERT INTO loaded (id, v) VALUES {}",
            values.join(",")
        ))
        .map(drop)
    }

    fn wait_until(what: &str, done: impl Fn() -> bool) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        while !done() {
            assert!(std::time::Instant::now() < deadline, "{what}");
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
    }

    #[test]
    fn inserts_at_the_same_time_leave_room_for_a_checkpoint_of_their_rows() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("announced.rdb");
        let rt = pacing_runtime(&path);
        let store = rt.db().store();
        let claim = table_with_changes(&rt, 14_000);
        std::thread::scope(|scope| {
            let publication = store.vault_publication_lock.lock();
            let waits = store.volume_delta_telemetry().handoff_headroom_waits;
            let writers: Vec<_> = (0..8)
                .map(|n| {
                    let rt = &rt;
                    scope.spawn(move || insert_at_once(rt, 54_001 + n * 500, 500))
                })
                .collect();
            std::thread::sleep(std::time::Duration::from_secs(2));
            assert_eq!(store.announced_rows_for_test("loaded"), 1_000);
            assert_eq!(
                store.volume_delta_telemetry().handoff_headroom_waits - waits,
                6
            );
            drop(publication);
            wait_until("two statements have room", || {
                writers.iter().filter(|writer| writer.is_finished()).count() == 2
            });
            assert!(store.next_checkpoint_is_a_delta_for_test("loaded"));
            drop(claim);
            for writer in writers {
                writer.join().expect("writer").expect("insert");
            }
        });
        assert!(store.next_checkpoint_is_a_delta_for_test("loaded"));
        assert_eq!(store.announced_rows_for_test("loaded"), 0);
        drop(store);
        verify_pacing_reopen(rt, &path, &[("loaded", 58_000)], false);
    }

    #[test]
    fn statements_wait_for_the_rows_others_have_announced() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        for (clients, rows) in [(16, 1_000), (8, 5_000), (48, 500)] {
            let dir = tempfile::tempdir().expect("tempdir");
            let path = dir.path().join("announced-only.rdb");
            let rt = pacing_runtime(&path);
            let store = rt.db().store();
            drop(table_with_changes(&rt, 200));
            let (lost, ended) = (AtomicUsize::new(0), AtomicBool::new(false));
            let first_loss = std::sync::Mutex::new(Vec::new());
            std::thread::scope(|scope| {
                let publication = store.vault_publication_lock.lock();
                let writers: Vec<_> = (0..clients)
                    .map(|n| {
                        let rt = &rt;
                        scope.spawn(move || insert_at_once(rt, 40_201 + n * rows, rows))
                    })
                    .collect();
                wait_until("announced rows", || {
                    store.announced_rows_for_test("loaded") == 15_000
                });
                std::thread::sleep(std::time::Duration::from_millis(500));
                assert_eq!(store.announced_rows_for_test("loaded"), 15_000);
                let watch = scope.spawn(|| {
                    while !ended.load(Ordering::Acquire) {
                        if !store.next_checkpoint_is_a_delta_for_test("loaded") {
                            store.note_room_event("loaded", "the changes do not fit");
                            if lost.fetch_add(1, Ordering::AcqRel) == 0 {
                                *first_loss.lock().expect("events") = store.room_events_for_test();
                            }
                        }
                        std::thread::sleep(std::time::Duration::from_micros(200));
                    }
                });
                drop(publication);
                let done: Vec<_> = writers.into_iter().map(|writer| writer.join()).collect();
                ended.store(true, Ordering::Release);
                for insert in done {
                    insert.expect("writer").expect("insert");
                }
                watch.join().expect("watch");
            });
            assert_eq!(
                lost.load(Ordering::Acquire),
                0,
                "{clients} clients with {rows} rows: times the changes did not fit; until the first:\n{}",
                first_loss.lock().expect("events").join("\n")
            );
            assert_eq!(store.announced_rows_for_test("loaded"), 0);
            drop(store);
            let total = 40_200 + clients * rows;
            verify_pacing_reopen(rt, &path, &[("loaded", total as i64)], false);
        }
    }

    #[test]
    fn statements_larger_than_half_of_the_room_do_not_wait_for_each_other() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("large-together.rdb");
        let rt = pacing_runtime(&path);
        let store = rt.db().store();
        drop(table_with_changes(&rt, 200));
        let start = std::sync::Barrier::new(8);
        let started = std::time::Instant::now();
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    start.wait();
                    for _ in 0..20 {
                        let _write = rt.begin_active_write("loaded", 10_000);
                        rt.checkpoint_before_statement().expect("room");
                        assert_eq!(store.announced_rows_for_test("loaded"), 7_680);
                    }
                });
            }
        });
        let took = started.elapsed();
        assert!(took < std::time::Duration::from_secs(1), "{took:?}");
        let outer = rt.begin_active_write("loaded", 10_000);
        rt.checkpoint_before_statement().expect("room");
        let started = std::time::Instant::now();
        let inner = rt.begin_active_write("loaded", 10_000);
        rt.checkpoint_before_statement().expect("no wait");
        assert!(started.elapsed() < std::time::Duration::from_secs(1));
        assert_eq!(store.announced_rows_for_test("loaded"), 7_680);
        drop(inner);
        drop(outer);
        assert_eq!(store.announced_rows_for_test("loaded"), 0);
        drop(store);
        verify_pacing_reopen(rt, &path, &[("loaded", 40_200)], false);
    }

    #[test]
    fn a_statement_that_goes_on_without_room_is_counted() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("without-room.rdb");
        let rt = pacing_runtime(&path);
        let store = rt.db().store();
        let claim = table_with_changes(&rt, 14_200);
        insert_pacing_rows(&rt, "loaded", 54_201, 100);
        {
            let _write = rt.begin_active_write("loaded", 2_000);
            let started = std::time::Instant::now();
            rt.checkpoint_before_statement().expect("goes on");
            assert!(started.elapsed() >= std::time::Duration::from_secs(9));
            assert_eq!(store.announced_rows_for_test("loaded"), 2_000);
        }
        assert_eq!(store.announced_rows_for_test("loaded"), 0);
        drop(claim);
        drop(store);
        verify_pacing_reopen(rt, &path, &[("loaded", 54_300)], false);
    }

    #[test]
    fn a_load_by_eight_clients_copies_its_table_only_for_the_first_save() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("load.rdb");
        let rt = pacing_runtime(&path);
        let store = rt.db().store();
        drop(table_with_changes(&rt, 200));
        let saved = store.saved_point("loaded");
        let (next, lost, ended) = (
            AtomicUsize::new(0),
            AtomicUsize::new(0),
            AtomicBool::new(false),
        );
        std::thread::scope(|scope| {
            let watch = scope.spawn(|| {
                while !ended.load(Ordering::Acquire) {
                    if !store.next_checkpoint_is_a_delta_for_test("loaded") {
                        lost.fetch_add(1, Ordering::AcqRel);
                    }
                    std::thread::sleep(std::time::Duration::from_micros(200));
                }
            });
            let writers: Vec<_> = (0..8)
                .map(|_| {
                    scope.spawn(|| loop {
                        let n = next.fetch_add(1, Ordering::AcqRel);
                        if n >= 240 {
                            break;
                        }
                        insert_at_once(&rt, 40_201 + n * 500, 500).expect("insert");
                    })
                })
                .collect();
            for writer in writers {
                writer.join().expect("writer");
            }
            ended.store(true, Ordering::Release);
            watch.join().expect("watch");
        });
        assert_eq!(
            lost.load(Ordering::Acquire),
            0,
            "times the changes did not fit"
        );
        assert_eq!(store.announced_rows_for_test("loaded"), 0);
        assert!(store.saved_point("loaded") != saved, "no save");
        drop(store);
        verify_pacing_reopen(rt, &path, &[("loaded", 160_200)], false);
    }

    #[test]
    fn an_insert_larger_than_the_list_of_changes_does_not_wait_for_itself() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("large.rdb");
        let rt = pacing_runtime(&path);
        let store = rt.db().store();
        drop(table_with_changes(&rt, 200));
        let waits = store.volume_delta_telemetry().handoff_headroom_waits;
        insert_at_once(&rt, 40_201, 20_000).expect("large insert");
        assert_eq!(store.volume_delta_telemetry().handoff_headroom_waits, waits);
        assert_eq!(store.announced_rows_for_test("loaded"), 0);
        insert_at_once(&rt, 60_201, 500).expect("next insert");
        drop(store);
        verify_pacing_reopen(rt, &path, &[("loaded", 60_700)], false);
    }

    #[test]
    fn a_statement_that_fails_or_panics_takes_back_the_rows_it_announced() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("failed.rdb");
        let rt = pacing_runtime(&path);
        let store = rt.db().store();
        let claim = table_with_changes(&rt, 200);
        insert_at_once(&rt, 39_900, 500).expect_err("keys that exist");
        assert_eq!(store.announced_rows_for_test("loaded"), 0);
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _write = rt.begin_active_write("loaded", 500);
            rt.checkpoint_before_statement().expect("room");
            assert_eq!(store.announced_rows_for_test("loaded"), 500);
            panic!("a fault in the statement");
        }));
        assert!(panicked.is_err());
        assert_eq!(store.announced_rows_for_test("loaded"), 0);
        {
            let _outer = rt.begin_active_write("loaded", 500);
            rt.checkpoint_before_statement().expect("room");
            drop(rt.begin_active_write("other", 100));
            assert_eq!(store.announced_rows_for_test("loaded"), 500);
        }
        assert_eq!(store.announced_rows_for_test("loaded"), 0);
        drop(claim);
        drop(store);
        verify_pacing_reopen(rt, &path, &[("loaded", 40_200)], false);
    }

    #[test]
    fn an_insert_in_a_transaction_or_of_one_row_announces_nothing() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("transaction.rdb");
        let rt = pacing_runtime(&path);
        let store = rt.db().store();
        let claim = table_with_changes(&rt, 14_200);
        let waits = store.volume_delta_telemetry().handoff_headroom_waits;
        rt.execute_query("BEGIN").expect("begin");
        insert_at_once(&rt, 54_201, 2_000).expect("insert in a transaction");
        assert_eq!(store.announced_rows_for_test("loaded"), 0);
        assert_eq!(store.volume_delta_telemetry().handoff_headroom_waits, waits);
        rt.execute_query("ROLLBACK").expect("rollback");
        drop(claim);
        rt.checkpoint().expect("checkpoint");
        let write = rt.begin_active_write("loaded", 1);
        rt.checkpoint_before_statement().expect("room");
        assert_eq!(store.announced_rows_for_test("loaded"), 0);
        drop(write);
        drop(store);
        verify_pacing_reopen(rt, &path, &[("loaded", 54_200)], false);
    }

    #[test]
    fn b114c_early_handoff_uses_rows_and_payload_after_light_sorted_work() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("b114c_triggers.rdb");
        let rt = pacing_runtime(&path);
        rt.execute_query("CREATE TABLE light_pk (id INT PRIMARY KEY, v INT)")
            .expect("create light_pk");
        insert_pacing_rows(&rt, "light_pk", 1, 66_000);
        rt.checkpoint().expect("publish light_pk");
        let store = rt.db().store();
        let hold = store
            .claim_volume_delta_handoff_for_test("light_pk")
            .expect("hold");
        insert_pacing_rows(&rt, "light_pk", 66_001, 8_400);
        drop(hold);
        store.expire_heavy_sorted_cooldown_for_test();
        store.record_sparse_delta_phases_for_test(5, 10, 5, 0, 1);
        assert!(!store.heavy_sorted_cooldown_active_for_test());
        let before = store.volume_delta_telemetry();
        store.reset_delta_sample_clock_for_test();
        let trigger = store
            .collection_outgrowing_its_delta()
            .expect("8,192-row trigger");
        assert_eq!(trigger.collection, "light_pk");
        assert!(!trigger.headroom_critical);
        assert_eq!(
            store.volume_delta_telemetry().trigger_rows_early,
            before.trigger_rows_early + 1
        );
        drop(trigger);
        rt.checkpoint().expect("checkpoint after light_pk");

        rt.execute_query("CREATE TABLE wide_tbl (id INT PRIMARY KEY, body TEXT)")
            .expect("create wide_tbl");
        for start in (1..=33_000).step_by(200) {
            let values = (start..start + 200)
                .map(|id| format!("({id}, 's')"))
                .collect::<Vec<_>>()
                .join(",");
            rt.execute_query(&format!("INSERT INTO wide_tbl (id, body) VALUES {values}"))
                .expect("seed wide_tbl");
        }
        rt.checkpoint().expect("publish wide_tbl");
        let hold = store
            .claim_volume_delta_handoff_for_test("wide_tbl")
            .expect("hold");
        let mut state: u64 = 0x9e37_79b9_7f4a_7c15;
        let alphabet = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
        let payload: String = (0..24 * 1024)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                alphabet[(state & 63) as usize] as char
            })
            .collect();
        rt.execute_query("BEGIN").expect("begin wide");
        for start in (33_001..=35_200).step_by(25) {
            let values = (start..start + 25)
                .map(|id| format!("({id}, '{payload}')"))
                .collect::<Vec<_>>()
                .join(",");
            rt.execute_query(&format!("INSERT INTO wide_tbl (id, body) VALUES {values}"))
                .expect("insert wide");
        }
        rt.execute_query("COMMIT").expect("commit wide");
        drop(hold);
        store.record_recent_first_publication_for_test("wide_tbl");
        let before = store.volume_delta_telemetry();
        store.reset_delta_sample_clock_for_test();
        let trigger = store
            .collection_outgrowing_its_delta()
            .expect("32 MiB trigger");
        assert_eq!(trigger.collection, "wide_tbl");
        assert!(!trigger.headroom_critical);
        assert_eq!(
            store.volume_delta_telemetry().trigger_dirty_bytes,
            before.trigger_dirty_bytes + 1
        );
        drop(trigger);
        drop(store);
        verify_pacing_reopen(
            rt,
            &path,
            &[("light_pk", 74_400), ("wide_tbl", 35_200)],
            false,
        );
    }
}
