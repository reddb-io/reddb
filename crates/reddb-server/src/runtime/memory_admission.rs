use crate::api::{RedDBError, RedDBResult};
use crate::storage::memory_pools::{MemoryPool, MEMORY_POOLS};
use crate::storage::unified::entity::UnifiedEntity;
use crate::storage::unified::memory_size;
use crate::storage::unified::store::{
    AnnouncedRowsScope, FirstPublicationHandoff, ReaderDeferral, SavedPoint, VolumeDeltaHandoff,
    ROWS_NOT_ANNOUNCED,
};
use reddb_types::Value;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

pub(super) const CLUSTER_DELTA_ROWS: usize = 2_048;
const _: () =
    assert!(CLUSTER_DELTA_ROWS <= crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX / 4);
const CLUSTER_BURST_ROW_CAP_MAX: usize =
    crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX / 2;
const CLUSTER_REPAIR_ROW_CAP_MAX: usize =
    crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX * 3 / 4;
const CLUSTER_DELTA_WAL_BYTES: u64 = 256 * 1024 * 1024;
const CLUSTER_CHECKPOINT_MIN_COOLDOWN: Duration = Duration::from_secs(10);
const CLUSTER_CHECKPOINT_MAX_COOLDOWN: Duration = Duration::from_secs(30);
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

pub(super) fn cluster_checkpoint_cooldown(elapsed: Duration) -> Duration {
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
    first: Instant,
    changed: Instant,
    wal: u64,
    repair_deferred: bool,
}

pub(super) struct ClusterCheckpointWindow {
    active: Option<ActiveCheckpointWindow>,
    cooldown_until: Option<Instant>,
}

impl ClusterCheckpointWindow {
    fn clear_active(pending: &mut Option<Self>, now: Instant) {
        if let Some(window) = pending.as_mut() {
            window.active = None;
            if window.cooldown_until.is_none_or(|until| now >= until) {
                *pending = None;
            }
        }
    }

    pub(super) fn record_completed(
        pending: &mut Option<Self>,
        finished_at: Instant,
        elapsed: Duration,
    ) {
        *pending = Some(Self {
            active: None,
            cooldown_until: Some(finished_at + cluster_checkpoint_cooldown(elapsed)),
        });
    }

    #[allow(clippy::too_many_arguments)]
    fn evaluate_with_snapshot_install(
        pending: &mut Option<Self>,
        now: Instant,
        threshold: usize,
        rows: usize,
        wal: u64,
        quiet: Option<Duration>,
        repairing: bool,
        defer_row_cap: bool,
    ) -> Option<BackgroundCheckpointSource> {
        use BackgroundCheckpointSource as Src;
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
            return Some(Src::WalCap);
        }
        if large_delta && !active.repair_deferred {
            return Some(Src::LargeDelta);
        }
        if !defer_row_cap && rows >= cluster_repair_row_cap(threshold) {
            return Some(
                if active.repair_deferred || effective_repairing || in_cooldown {
                    Src::RepairRowCap
                } else {
                    Src::RowCap
                },
            );
        }
        if in_cooldown || defer_row_cap {
            return None;
        }
        if !active.repair_deferred
            && !effective_repairing
            && rows >= cluster_normal_row_cap(threshold)
        {
            return Some(Src::RowCap);
        }
        if quiet.is_some_and(|period| now.duration_since(active.changed) >= period) {
            return Some(Src::QuietWindow);
        }
        (rows >= threshold
            && age >= Duration::from_secs(if active.repair_deferred { 60 } else { 30 }))
        .then_some(Src::AgeCap)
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

#[derive(Debug)]
pub(crate) struct QueryBufferReservation {
    accounting: Arc<crate::storage::memory_pools::MemoryAccounting>,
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

fn complete_memory_reservation(reservations: &parking_lot::Mutex<MemoryReservations>, bytes: u64) {
    let mut reservations = reservations.lock();
    reservations.completed_bytes += bytes;
    assert!(
        reservations.completed_bytes <= reservations.reserved_bytes,
        "invariant: completed reservations are a subset of reserved bytes"
    );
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
        complete_memory_reservation(&self.runtime.inner.memory_reservations, self.bytes);
    }
}

impl Drop for MemoryReservation<'_> {
    fn drop(&mut self) {
        complete_memory_reservation(self.reservations, self.bytes);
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
        let growth = self.runtime.prepare_entity_mutation_growth(applied)?;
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

const VOLUME_CHECKPOINT_WAIT_MAX: Duration = Duration::from_secs(10);
const MAX_PRESSURE_TICKS: usize = 64;
const FIELD_BASE_BYTES: u64 = 64;
const INDEX_ENTRY_BYTES: u64 = 96;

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
    _announced: AnnouncedRowsScope,
}

impl Drop for ActiveWriteCollectionGuard {
    fn drop(&mut self) {
        ACTIVE_WRITE_COLLECTION.with(|cell| *cell.borrow_mut() = self.previous.take());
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

struct OuterLockTimingGuard<'a> {
    store: &'a crate::storage::UnifiedStore,
    wait_us: u64,
    hold_started: Instant,
}

impl Drop for OuterLockTimingGuard<'_> {
    fn drop(&mut self) {
        self.store.record_publication_lock_timings(
            self.wait_us,
            self.hold_started.elapsed().as_micros() as u64,
        );
    }
}

fn warn_close_volume_checkpoint(store: &crate::storage::UnifiedStore, collection: &str) {
    if let Some(seconds_apart) = store.note_volume_checkpoint() {
        tracing::warn!(
            target: "reddb::checkpoint",
            collection = %collection,
            seconds_apart,
            "checkpoints by write volume are close together"
        );
    }
}

fn finish_volume_delta_handoffs(slot: &mut Option<Vec<VolumeDeltaHandoff>>) {
    if let Some(mut handoffs) = slot.take() {
        for handoff in &mut handoffs {
            handoff.mark_completed();
        }
        drop(handoffs);
    }
}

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
        self.memory_accounting()
            .try_charge_query_buffer(bytes)
            .then(|| QueryBufferReservation {
                accounting: Arc::clone(&self.inner.memory_accounting),
                bytes,
            })
    }

    fn prepare_entity_mutation_growth(
        &self,
        applied: &crate::application::entity::AppliedEntityMutation,
    ) -> RedDBResult<u64> {
        self.db()
            .store()
            .ensure_entity_replicable(&applied.entity)?;
        let growth = self.estimate_new_version_growth(
            &applied.collection,
            &applied.pre_mutation_fields,
            &applied.entity,
            applied.replaced_entity.is_some(),
        );
        self.check_memory_line(&applied.collection, growth)?;
        Ok(growth)
    }

    pub(crate) fn admit_entity_mutation(
        &self,
        applied: &crate::application::entity::AppliedEntityMutation,
    ) -> RedDBResult<MemoryReservation<'_>> {
        let growth = self.prepare_entity_mutation_growth(applied)?;
        self.admit_non_evictable_growth(MemoryPool::SegmentArena, "update", growth)
    }

    pub(super) fn try_reserve_new_version(
        &self,
        collection: &str,
        version: &crate::storage::UnifiedEntity,
    ) -> Option<MemoryReservation<'_>> {
        let growth = self.estimate_new_version_growth(collection, &[], version, true);
        self.is_below_memory_line(collection, growth)
            .then(|| self.try_reserve_memory_growth(growth))
            .flatten()
    }

    fn estimate_new_version_growth(
        &self,
        collection: &str,
        before: &[(String, Value)],
        entity: &crate::storage::UnifiedEntity,
        versioned: bool,
    ) -> u64 {
        let entity_bytes = memory_size::entity_bytes(entity)
            .saturating_add(memory_size::entity_zone_growth_bytes(entity));
        let key_growth = match &entity.data {
            crate::storage::EntityData::Row(row) => memory_size::key_lookup_growth_bytes(
                row.get_field("key"),
            )
            .saturating_add(memory_size::queue_dedup_growth_bytes(
                row.get_field("kind"),
                row.get_field("queue"),
                row.get_field("dedup_key"),
            )),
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
        let before = accounting.total_used_bytes();
        if pool == MemoryPool::SegmentArena {
            let store = self.db().store();
            if store.reclaimable_segment_bytes() > 0 || self.try_reclaim_history_tick() {
                let mut reclaimed = 0;
                for _ in 0..MAX_PRESSURE_TICKS {
                    if !(self.try_reclaim_history_tick()
                        | store.pressure_consolidation_tick()
                        | store.run_maintenance().is_ok())
                    {
                        break;
                    }
                    let reservation = self.try_reserve_memory_growth(growth_bytes);
                    reclaimed = before.saturating_sub(accounting.total_used_bytes());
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
        let announced = AnnouncedRowsScope::enter();
        let write = ActiveWrite {
            runtime: Arc::as_ptr(&self.inner) as usize,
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
                    write.rows > ROWS_NOT_ANNOUNCED
                        && write.runtime == Arc::as_ptr(&self.inner) as usize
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
        let db = self.inner.db.snapshot();
        let store = db.store();
        if db.options().read_only
            || self.inner.lifecycle.phase() != super::lifecycle::Phase::Ready
            || !store.is_paged()
            || (boundary != CheckpointBoundary::LargeUpdateChunk
                && store.vault_publication_lock.is_owned_by_current_thread())
            || crate::storage::UnifiedStore::deferred_store_wal_capture_active()
            || self.current_xid().is_some()
        {
            return Ok(());
        }
        drop(db);
        let deadline = Instant::now() + VOLUME_CHECKPOINT_WAIT_MAX;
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
        let left = || deadline.saturating_duration_since(Instant::now());
        loop {
            let saved = store.saved_point(&collection);
            if store.admit_rows(&collection, rows, left()) {
                break;
            }
            if !left().is_zero() {
                self.take_checkpoint_when_due(
                    &store,
                    growth_bytes,
                    boundary,
                    explicit_scope,
                    deadline,
                    Some((collection.as_str(), rows, &saved)),
                )?;
            }
            drop(store.vault_publication_lock.try_lock_for(left()));
            if left().is_zero() || !store.checkpoint_makes_room(&collection, &saved) {
                if !store.admit_rows(&collection, rows, Duration::ZERO) {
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
        store: &Arc<crate::storage::UnifiedStore>,
        growth_bytes: u64,
        boundary: CheckpointBoundary,
        explicit_scope: Option<WritePaceScope<'_>>,
        deadline: Instant,
        without_room: Option<(&str, usize, &SavedPoint)>,
    ) -> RedDBResult<()> {
        let left = || deadline.saturating_duration_since(Instant::now());
        let touches = |name: &str| {
            if let Some(scope) = explicit_scope {
                return scope.matches(name);
            }
            ACTIVE_WRITE_COLLECTION.with(|cell| {
                cell.borrow().as_ref().is_none_or(|write| {
                    write.runtime != Arc::as_ptr(&self.inner) as usize || write.collection == name
                })
            })
        };
        let statement_or_commit = matches!(
            boundary,
            CheckpointBoundary::Statement | CheckpointBoundary::PostCommit
        );
        if statement_or_commit {
            store.pace_in_flight_volume_deltas(touches, left());
        }
        let threshold = store
            .config()
            .resident_memory_bytes_max
            .map(|limit| self.memory_accounting().working_set_target(limit))
            .map(|limit| limit.saturating_sub(limit / 4));
        let segment_used = if boundary == CheckpointBoundary::PostCommit {
            threshold.map_or(0, |t| self.segment_bytes_below(t, growth_bytes))
        } else {
            self.memory_accounting()
                .used_bytes(MemoryPool::SegmentArena)
        };
        let projected_segment = segment_used.saturating_add(growth_bytes);
        let memory = threshold.is_some_and(|t| projected_segment >= t);
        let tight_memory_headroom = threshold.is_some_and(|t| projected_segment >= t / 3);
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
            && statement_or_commit
            && self.reader_deferral_available()
            && store.wal_bytes() < store.reader_deferral_wal_bytes_max()
            && !self.cluster_repair_active()
            && !self.cluster_degraded_or_installing_active();
        if let Some(first_pub) = eligible_off_lock_volume
            .then(|| outgrowing.as_ref().map(|t| t.first_publication))
            .flatten()
        {
            match self.background_tasks.as_ref().filter(|bg| !bg.is_stopped()) {
                Some(bg) => {
                    let trigger = outgrowing.take().unwrap();
                    if first_pub {
                        if let Some(handoff) = trigger.into_handoff(Arc::clone(store)) {
                            match bg.enqueue_first_publication(&self.inner, handoff) {
                                Ok(()) => store.note_first_publication_handoff_enqueued(),
                                Err(h) => {
                                    drop(h);
                                    store.note_first_publication_inline_fallback();
                                }
                            }
                            return Ok(());
                        }
                    } else if trigger.headroom_critical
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
                    } else if !trigger.headroom_critical {
                        if let Ok(handoff) =
                            trigger.try_into_volume_delta_handoff(Arc::clone(store))
                        {
                            if let Err(h) = bg.enqueue_volume_delta(&self.inner, handoff) {
                                drop(h);
                                store.note_volume_delta_inline_fallback();
                            }
                        }
                        return Ok(());
                    } else {
                        outgrowing = Some(trigger);
                        store.note_volume_delta_inline_fallback();
                    }
                }
                None if first_pub => store.note_first_publication_inline_fallback(),
                None => store.note_volume_delta_inline_fallback(),
            }
        }
        let _admission = statement_or_commit
            .then(|| self.index_store_ref().admit_checkpoint())
            .flatten();
        let lock_wait_started = Instant::now();
        let Some(_publication) = (if memory && statement_or_commit {
            store
                .vault_publication_lock
                .try_lock_for(Duration::from_secs(10))
        } else if without_room.is_some() {
            store.vault_publication_lock.try_lock_for(left())
        } else {
            store.vault_publication_lock.try_lock()
        }) else {
            return Ok(());
        };
        if let Some((collection, rows, saved)) = without_room {
            if store.admit_rows(collection, rows, Duration::ZERO)
                || store.checkpoint_makes_room(collection, saved)
            {
                return Ok(());
            }
        }
        let _outer_timing = OuterLockTimingGuard {
            store,
            wait_us: lock_wait_started.elapsed().as_micros() as u64,
            hold_started: Instant::now(),
        };
        if let Some(trigger) = outgrowing.as_mut() {
            trigger.mark_started();
        }
        match (outgrowing.as_ref(), threshold) {
            (Some(trigger), _) => warn_close_volume_checkpoint(store, &trigger.collection),
            (None, Some(t)) if store.segment_memory_bytes().saturating_add(growth_bytes) >= t => {}
            (None, _) => return Ok(()),
        }
        #[cfg(test)]
        if let Some((collection, ..)) = without_room {
            store.note_room_event(collection, "takes the checkpoint itself");
        }
        let by_volume = outgrowing.is_some();
        let result = if outgrowing.as_ref().is_some_and(|t| !t.first_publication) {
            self.checkpoint_for_volume_delta(|| {})
        } else {
            self.checkpoint_for_pressure(by_volume)
        };
        drop(_publication);
        drop(_admission);
        drop(_outer_timing);
        if result.is_ok() && (!by_volume || tight_memory_headroom) {
            self.release_unused_pages_if_tight(true);
        }
        result
    }

    fn release_unused_pages_if_tight(&self, force: bool) {
        self.refresh_memory_accounting();
        let accounting = self.memory_accounting();
        let (budget, used) = (
            accounting.budget().resolved_bytes,
            accounting.total_used_bytes(),
        );
        if force || budget <= 512 * 1024 * 1024 || used >= budget.saturating_sub(budget / 4) {
            super::allocator_pressure::release_unused_pages_now(used, budget);
        }
    }

    fn volume_deferral(&self, allow: bool) -> ReaderDeferral {
        if allow
            && self.reader_deferral_available()
            && crate::storage::unified::store::volume_checkpoint_deferral_enabled()
        {
            ReaderDeferral::Allowed
        } else {
            ReaderDeferral::Never
        }
    }

    fn checkpoint_for_pressure(&self, by_volume: bool) -> RedDBResult<()> {
        self.checkpoint_local_with(self.volume_deferral(by_volume), None)
    }

    pub(crate) fn checkpoint_for_volume_delta(
        &self,
        on_cut_complete: impl FnOnce(),
    ) -> RedDBResult<()> {
        self.checkpoint_local_with_options(self.volume_deferral(true), None, true, on_cut_complete)
    }

    fn off_lock_checkpoint_store(
        &self,
        stopped: &AtomicBool,
    ) -> Option<Arc<crate::storage::UnifiedStore>> {
        if stopped.load(Ordering::Acquire) {
            return None;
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
            return None;
        }
        Some(store)
    }

    pub(super) fn execute_off_lock_first_publication(
        &self,
        handoffs: Vec<FirstPublicationHandoff>,
        stopped: &AtomicBool,
    ) {
        let Some(store) = self.off_lock_checkpoint_store(stopped) else {
            return;
        };
        let mut active: Vec<FirstPublicationHandoff> = handoffs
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
            warn_close_volume_checkpoint(&store, &handoff.collection);
        }
        let started = Instant::now();
        if let Err(error) = self.checkpoint_for_pressure(true) {
            tracing::warn!(
                target: "reddb::checkpoint",
                %error,
                elapsed_ms = started.elapsed().as_millis() as u64,
                "off-lock first publication checkpoint failed"
            );
        } else {
            let (paced, fp) = (
                store.paced_primary_telemetry(),
                store.first_publication_telemetry(),
            );
            self.release_unused_pages_if_tight(false);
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
        handoffs: Vec<VolumeDeltaHandoff>,
        stopped: &AtomicBool,
    ) {
        if handoffs.is_empty() {
            return;
        }
        let Some(store) = self.off_lock_checkpoint_store(stopped) else {
            return;
        };
        let collections_count = handoffs.len();
        for handoff in &handoffs {
            warn_close_volume_checkpoint(&store, &handoff.collection);
            self.remove_dead_versions_before_checkpoint(&handoff.collection);
        }
        let mut active_handoffs = Some(handoffs);
        let started = Instant::now();
        if let Err(error) =
            self.checkpoint_for_volume_delta(|| finish_volume_delta_handoffs(&mut active_handoffs))
        {
            tracing::warn!(
                target: "reddb::checkpoint",
                %error,
                elapsed_ms = started.elapsed().as_millis() as u64,
                "off-lock volume delta checkpoint failed"
            );
        } else {
            finish_volume_delta_handoffs(&mut active_handoffs);
            self.release_unused_pages_if_tight(false);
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

    fn checkpoint_pressure_delta(
        &self,
        threshold: usize,
        wal_limit: Option<u64>,
        source: BackgroundCheckpointSource,
    ) -> RedDBResult<bool> {
        self.checkpoint_delta_if_due(
            threshold,
            wal_limit,
            &mut None,
            || Some(Duration::ZERO),
            Some(source),
        )
    }

    pub(super) fn checkpoint_pending_delta(&self, threshold: usize) -> RedDBResult<bool> {
        self.checkpoint_pressure_delta(
            threshold,
            None,
            BackgroundCheckpointSource::AllocatorPressure,
        )
    }

    pub(super) fn checkpoint_pending_delta_proactive(
        &self,
        threshold: usize,
        wal_limit: u64,
    ) -> RedDBResult<bool> {
        self.checkpoint_pressure_delta(
            threshold,
            Some(wal_limit),
            BackgroundCheckpointSource::AllocatorPressure,
        )
    }

    pub(super) fn checkpoint_pending_delta_critical(&self, threshold: usize) -> RedDBResult<bool> {
        self.checkpoint_pressure_delta(
            threshold,
            None,
            BackgroundCheckpointSource::AllocatorPressureCritical,
        )
    }

    pub(super) fn checkpoint_cluster_delta(
        &self,
        threshold: usize,
        pending: &mut Option<ClusterCheckpointWindow>,
        quiet: impl FnOnce() -> Option<Duration>,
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
        quiet: impl FnOnce() -> Option<Duration>,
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
        let started = Instant::now();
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
            ClusterCheckpointWindow::record_completed(pending, Instant::now(), elapsed);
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
            .store(true, Ordering::Release);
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
            .map(|u| {
                format!(
                    "{} {}",
                    didactic_pool_name(u.pool),
                    format_mib(u.used_bytes)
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

fn sum_u64(iter: impl Iterator<Item = u64>) -> u64 {
    iter.fold(0, u64::saturating_add)
}

pub(crate) fn estimate_columnar_rows_growth(schema: &[String], rows: &[Vec<Value>]) -> u64 {
    let slot = |name: &str| schema.iter().position(|s| s == name);
    let (kind_slot, queue_slot, dedup_slot, key_slot) =
        (slot("kind"), slot("queue"), slot("dedup_key"), slot("key"));
    let base_per_row = entity_base_bytes()
        .saturating_add((schema.len() as u64).saturating_mul(std::mem::size_of::<Value>() as u64));
    sum_u64(rows.iter().map(|row| {
        let mut row_bytes = base_per_row;
        if kind_slot.is_some() || queue_slot.is_some() || dedup_slot.is_some() {
            row_bytes = row_bytes.saturating_add(memory_size::queue_dedup_growth_bytes(
                kind_slot.and_then(|i| row.get(i)),
                queue_slot.and_then(|i| row.get(i)),
                dedup_slot.and_then(|i| row.get(i)),
            ) as u64);
        }
        if let Some(i) = key_slot {
            row_bytes =
                row_bytes.saturating_add(memory_size::key_lookup_growth_bytes(row.get(i)) as u64);
        }
        row_bytes.saturating_add(sum_u64(row.iter().map(|val| {
            (memory_size::value_heap_bytes(val) as u64)
                .saturating_add(memory_size::zone_growth_bytes(val) as u64)
        })))
    }))
}

pub(crate) fn estimate_row_growth(fields: &[(String, Value)]) -> u64 {
    let field = |name: &str| fields.iter().find(|(k, _)| k == name).map(|(_, v)| v);
    entity_base_bytes()
        .saturating_add(memory_size::queue_dedup_growth_bytes(
            field("kind"),
            field("queue"),
            field("dedup_key"),
        ) as u64)
        .saturating_add(memory_size::key_lookup_growth_bytes(field("key")) as u64)
        .saturating_add(estimate_value_fields_bytes(fields))
        .saturating_add(sum_u64(
            fields
                .iter()
                .map(|(_, v)| memory_size::zone_growth_bytes(v) as u64),
        ))
}

pub(crate) fn estimate_timeseries_point_growth(
    metric: &str,
    tags: &std::collections::HashMap<String, String>,
    fields: &[(String, Value)],
) -> u64 {
    entity_base_bytes()
        .saturating_add(64)
        .saturating_add(metric.len() as u64)
        .saturating_add(sum_u64(tags.iter().map(|(k, v)| {
            FIELD_BASE_BYTES
                .saturating_add(k.len() as u64)
                .saturating_add(v.len() as u64)
        })))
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
    values.into_iter().fold(INDEX_ENTRY_BYTES, |acc, v| {
        acc.saturating_add(estimate_value_bytes(v))
    })
}

fn estimate_index_growth_iter<'a>(
    rows: impl Iterator<Item = &'a [(String, Value)]>,
    columns: &[String],
) -> u64 {
    sum_u64(rows.map(|fields| {
        INDEX_ENTRY_BYTES.saturating_add(sum_u64(columns.iter().filter_map(|col| {
            fields
                .iter()
                .find(|(name, _)| name == col)
                .map(|(_, value)| estimate_value_bytes(value))
        })))
    }))
}

fn estimate_value_bytes(value: &Value) -> u64 {
    (memory_size::value_heap_bytes(value) as u64).max(16)
}

fn entity_base_bytes() -> u64 {
    std::mem::size_of::<UnifiedEntity>() as u64
}

fn estimate_value_fields_bytes(fields: &[(String, Value)]) -> u64 {
    sum_u64(fields.iter().map(|(name, value)| {
        FIELD_BASE_BYTES
            .saturating_add(name.len() as u64)
            .saturating_add(estimate_value_bytes(value))
    }))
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
    use super::BackgroundCheckpointSource::*;
    use super::*;
    use crate::api::DurabilityMode;
    use crate::storage::unified::SegmentManager;
    use crate::storage::UnifiedStore;
    use crate::{RedDBOptions, RedDBRuntime};
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicU64, AtomicUsize};
    use std::sync::{mpsc, Barrier};
    use tempfile::TempDir;

    const MIB: u64 = 1024 * 1024;
    const GIB: u64 = 1024 * MIB;

    struct WindowEval {
        start: Instant,
        threshold: usize,
        pending: Option<ClusterCheckpointWindow>,
    }

    impl WindowEval {
        fn new(threshold: usize) -> Self {
            Self {
                start: Instant::now(),
                threshold,
                pending: None,
            }
        }

        fn eval(
            &mut self,
            dt: Duration,
            rows: usize,
            wal: u64,
            quiet_ms: Option<u64>,
            rep: bool,
            defer: bool,
        ) -> Option<BackgroundCheckpointSource> {
            ClusterCheckpointWindow::evaluate_with_snapshot_install(
                &mut self.pending,
                self.start + dt,
                self.threshold,
                rows,
                wal,
                quiet_ms.map(Duration::from_millis),
                rep,
                defer,
            )
        }

        fn check_ms(
            &mut self,
            cases: &[(
                u64,
                usize,
                u64,
                Option<u64>,
                bool,
                Option<BackgroundCheckpointSource>,
            )],
        ) {
            for &(ms, rows, wal, q, rep, want) in cases {
                assert_eq!(
                    self.eval(Duration::from_millis(ms), rows, wal, q, rep, false),
                    want
                );
            }
        }

        fn check_s(
            &mut self,
            cases: &[(
                u64,
                usize,
                u64,
                Option<u64>,
                bool,
                Option<BackgroundCheckpointSource>,
            )],
        ) {
            for &(s, rows, wal, q, rep, want) in cases {
                assert_eq!(
                    self.eval(Duration::from_secs(s), rows, wal, q, rep, false),
                    want
                );
            }
        }

        fn check_inst(
            &mut self,
            cases: &[(u64, usize, u64, bool, Option<BackgroundCheckpointSource>)],
        ) {
            for &(s, rows, wal, defer, want) in cases {
                assert_eq!(
                    self.eval(Duration::from_secs(s), rows, wal, None, defer, defer),
                    want
                );
            }
        }
    }

    fn ready_once(threshold: usize, rows: usize, wal: u64, rep: bool) -> bool {
        WindowEval::new(threshold)
            .eval(Duration::ZERO, rows, wal, None, rep, false)
            .is_some()
    }

    fn cluster_options(dir: &TempDir, name: &str) -> RedDBOptions {
        RedDBOptions::persistent(dir.path().join(name))
            .with_storage_profile(crate::StorageDeployPreset::Cluster.selection())
            .unwrap()
            .with_durability_mode(DurabilityMode::WalDurableGrouped)
    }

    fn headroom(rt: &RedDBRuntime) -> u64 {
        rt.refresh_memory_accounting();
        rt.memory_accounting().budget().resolved_bytes - rt.memory_accounting().total_used_bytes()
    }

    fn runtime_with_headroom() -> (RedDBRuntime, u64) {
        let rt =
            RedDBRuntime::with_options(RedDBOptions::in_memory().with_memory_budget(128 * 1024))
                .expect("");
        let room = headroom(&rt);
        (rt, room)
    }

    fn runtime_no_auto_index() -> RedDBRuntime {
        RedDBRuntime::with_options(
            RedDBOptions::in_memory()
                .with_memory_budget(128 * 1024)
                .with_auto_index_id(false),
        )
        .expect("")
    }

    fn admit_seg(rt: &RedDBRuntime, bytes: u64) -> RedDBResult<MemoryReservation<'_>> {
        rt.admit_non_evictable_growth(MemoryPool::SegmentArena, "test", bytes)
    }

    fn admit_idx(rt: &RedDBRuntime, bytes: u64) -> RedDBResult<MemoryReservation<'_>> {
        rt.admit_non_evictable_growth(MemoryPool::IndexMemory, "test", bytes)
    }

    fn pressure_tombstone_fixture(stop_bg: bool) -> (RedDBRuntime, Arc<SegmentManager>) {
        let mut rt =
            RedDBRuntime::with_options(RedDBOptions::in_memory().with_memory_budget(128 * 1024))
                .expect("");
        if stop_bg {
            drop(rt.background_tasks.take());
        }
        let store = rt.db().store();
        store.create_collection("pressure").expect("");
        let mgr = store.get_collection("pressure").expect("");
        let ids = mgr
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
            .expect("");
        mgr.force_seal().expect("");
        ids[..8].iter().for_each(|id| {
            mgr.delete(*id).expect("");
        });
        assert!(mgr.reclaimable_bytes() > 0);
        (rt, mgr)
    }

    fn grouped_fixture(
        file: &str,
        budget: u64,
        bounded: bool,
        auto_ckpt: Option<u32>,
        zero_window: bool,
    ) -> (TempDir, PathBuf, RedDBOptions, RedDBRuntime) {
        let dir = tempfile::tempdir().expect("");
        let path = dir.path().join(file);
        let mut opts = RedDBOptions::persistent(&path)
            .with_memory_budget(budget)
            .with_durability_mode(DurabilityMode::WalDurableGrouped);
        if bounded {
            opts = opts.with_bounded_disk_residency(true);
        }
        if let Some(pages) = auto_ckpt {
            opts = opts.with_auto_checkpoint(pages);
        }
        if zero_window {
            opts.group_commit.window_us_override = Some(0);
        }
        let rt = RedDBRuntime::with_options(opts.clone()).expect("");
        (dir, path, opts, rt)
    }

    fn seed_unbacked_rows(
        rt: &mut RedDBRuntime,
        table: &str,
        ddl: &str,
        count: u64,
        cols: impl Fn(u64) -> Vec<Value>,
    ) -> (Arc<UnifiedStore>, Arc<SegmentManager>) {
        rt.stop_background_tasks_for_test();
        rt.exec(ddl);
        let store = rt.db().store();
        let mgr = store.get_collection(table).expect("");
        let schema = mgr.column_schema();
        mgr.bulk_insert(
            (1..=count)
                .map(|id| {
                    let mut e = UnifiedEntity::new(
                        crate::storage::EntityId::new(1_000 + id),
                        crate::storage::EntityKind::TableRow {
                            table: Arc::from(table),
                            row_id: id,
                        },
                        crate::storage::EntityData::Row(crate::storage::RowData {
                            columns: cols(id),
                            named: None,
                            schema: schema.clone(),
                        }),
                    );
                    e.xmin = 1;
                    e.set_logical_id(e.id);
                    e
                })
                .collect(),
        )
        .expect("");
        assert!(!mgr.has_backing());
        (store, mgr)
    }

    fn rand_text(len: usize, mut seed: u64) -> String {
        const ALPHA: &[u8; 64] =
            b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
        seed = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0xBF58_476D_1CE4_E5B9;
        (0..len)
            .map(|_| {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                ALPHA[(seed & 63) as usize] as char
            })
            .collect()
    }

    fn exec_batches(
        rt: &RedDBRuntime,
        head: &str,
        range: std::ops::Range<i64>,
        step: usize,
        mut row: impl FnMut(i64) -> String,
    ) {
        for start in range.clone().step_by(step) {
            let end = (start + step as i64).min(range.end);
            let values = (start..end).map(&mut row).collect::<Vec<_>>().join(",");
            rt.exec(&format!("{head} VALUES {values}"));
        }
    }

    fn spawn_8mb<T: Send + 'static>(
        f: impl FnOnce() -> T + Send + 'static,
    ) -> std::thread::JoinHandle<T> {
        std::thread::Builder::new()
            .stack_size(8 * 1024 * 1024)
            .spawn(f)
            .expect("")
    }

    fn assert_count(rt: &RedDBRuntime, from: &str, expected: i64) {
        assert_eq!(
            rt.exec(&format!("SELECT COUNT(*) AS c FROM {from}"))
                .result
                .records[0]
                .get("c"),
            Some(&Value::Integer(expected))
        );
    }

    fn assert_count_sum(rt: &RedDBRuntime, sql: &str, count: i64, sum: i64) {
        let res = rt.exec(sql);
        assert_eq!(res.result.records[0].get("c"), Some(&Value::Integer(count)));
        assert_eq!(res.result.records[0].get("s"), Some(&Value::Integer(sum)));
    }

    fn assert_scrub_clean(path: &Path) {
        let scrub = crate::storage::compact::scrub_paged(path).expect("");
        assert!(scrub.trees.findings.is_empty());
        assert!(scrub.assets_verified);
        assert_eq!(scrub.unclassified_pages, 0);
    }

    fn verify_scrub_reopen(
        rt: RedDBRuntime,
        path: &Path,
        opts: RedDBOptions,
        check: impl FnOnce(&RedDBRuntime),
    ) {
        rt.checkpoint().expect("");
        rt.graceful_shutdown(true).expect("");
        drop(rt);
        assert_scrub_clean(path);
        let reopened = RedDBRuntime::with_options(opts).expect("");
        check(&reopened);
        reopened.graceful_shutdown(true).expect("");
    }

    fn setup_accounts_table(
        rt: &RedDBRuntime,
        table: &str,
        initial_rows: i64,
        chunk: usize,
        prefix: &str,
    ) {
        rt.exec(&format!("CREATE TABLE {table} (id INTEGER PRIMARY KEY, tenant INTEGER, balance INTEGER, payload TEXT)"));
        rt.exec(&format!(
            "CREATE INDEX idx_{table}_tenant ON {table} (tenant)"
        ));
        let head = format!("INSERT INTO {table} (id, tenant, balance, payload)");
        exec_batches(rt, &head, 0..initial_rows, chunk, |id| {
            format!("({id}, {}, {}, '{prefix}-{id}')", id % 32, id * 10)
        });
    }

    fn run_account_workers(
        rt: &RedDBRuntime,
        table: &str,
        initial_rows: i64,
        threads: usize,
        batches: usize,
        prefix: &str,
    ) {
        let handles: Vec<_> = (0..threads)
            .map(|t| {
                let (rt, table, prefix) = (rt.clone(), table.to_owned(), prefix.to_owned());
                spawn_8mb(move || {
                    let head = format!("INSERT INTO {table} (id, tenant, balance, payload)");
                    for b in 0..batches {
                        let base = initial_rows + ((t * batches + b) * 100) as i64;
                        exec_batches(&rt, &head, base..base + 100, 100, |id| {
                            format!("({id}, {}, {}, '{prefix}-{id}')", id % 32, id * 10)
                        });
                    }
                })
            })
            .collect();
        handles.into_iter().for_each(|h| h.join().expect(""));
    }

    #[allow(clippy::too_many_arguments)]
    fn run_first_pub_workload(
        file: &str,
        table: &str,
        budget: u64,
        off_lock: bool,
        threads: usize,
        batches: usize,
        tenant: i64,
        check_enqueued: bool,
        check_no_aborts: bool,
    ) {
        let (_dir, path, opts, mut rt) = grouped_fixture(file, budget, true, Some(0), true);
        if !off_lock {
            rt.stop_background_tasks_for_test();
        }
        setup_accounts_table(&rt, table, 16_000, 500, "seed");
        run_account_workers(&rt, table, 16_000, threads, batches, "batch");
        let store = rt.db().store();
        let mgr = store.get_collection(table).expect("");
        let deadline = Instant::now() + Duration::from_secs(30);
        while (!mgr.has_backing()
            || (off_lock && store.first_publication_telemetry().installed == 0))
            && Instant::now() < deadline
        {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(mgr.has_backing());
        let (fp, pp) = (
            store.first_publication_telemetry(),
            store.paced_primary_telemetry(),
        );
        if off_lock {
            if check_enqueued {
                assert!(fp.handoff_enqueued >= 1);
            }
            assert!(fp.installed >= 1);
            assert!(pp.staged_collections >= 1 && pp.cut_accepted >= 1);
        }
        if check_no_aborts {
            assert_eq!(
                (
                    pp.cut_aborted_journal_lost,
                    pp.cut_aborted_delta_limit,
                    pp.cut_aborted_pass_budget
                ),
                (0, 0, 0)
            );
        }
        drop((mgr, store));
        verify_scrub_reopen(rt, &path, opts, |r| {
            assert_count(r, table, 56_000);
            assert_count(r, &format!("{table} WHERE tenant = {tenant}"), 56_000 / 32);
        });
    }

    fn insert_pacing_rows(rt: &RedDBRuntime, table: &str, first: usize, count: usize) {
        let head = format!("INSERT INTO {table} (id, v)");
        exec_batches(rt, &head, first as i64..(first + count) as i64, 200, |id| {
            format!("({id}, {})", id % 100)
        });
    }

    fn pacing_runtime_with_budget(path: &Path, budget: u64) -> RedDBRuntime {
        RedDBRuntime::with_options(
            RedDBOptions::persistent(path)
                .with_memory_budget(budget)
                .with_bounded_disk_residency(true),
        )
        .expect("")
    }

    fn pacing_fixture(name: &str) -> (TempDir, PathBuf, RedDBRuntime) {
        let dir = tempfile::tempdir().expect("");
        let path = dir.path().join(name);
        let rt = pacing_runtime_with_budget(&path, 2 * GIB);
        (dir, path, rt)
    }

    fn verify_pacing_reopen(rt: RedDBRuntime, path: &Path, tables: &[(&str, i64)], check_kv: bool) {
        rt.checkpoint().expect("");
        rt.graceful_shutdown(true).expect("");
        drop(rt);
        let reopened = pacing_runtime_with_budget(path, 2 * GIB);
        for (table, expected) in tables {
            assert_count(&reopened, table, *expected);
        }
        if check_kv {
            assert!(!reopened.exec("KV GET side_kv.k1").result.records.is_empty());
        }
        reopened.graceful_shutdown(true).expect("");
        drop(reopened);
        assert_scrub_clean(path);
    }

    fn with_loaded_table(
        name: &str,
        changed: usize,
        expected: i64,
        f: impl FnOnce(&RedDBRuntime, &Arc<UnifiedStore>, VolumeDeltaHandoff),
    ) {
        let (_dir, path, rt) = pacing_fixture(name);
        rt.exec("CREATE TABLE loaded (id INT PRIMARY KEY, v INT)");
        insert_pacing_rows(&rt, "loaded", 1, 40_000);
        rt.checkpoint().expect("");
        let store = rt.db().store();
        let claim = store
            .claim_volume_delta_handoff_for_test("loaded")
            .expect("");
        insert_pacing_rows(&rt, "loaded", 40_001, changed);
        f(&rt, &store, claim);
        drop(store);
        verify_pacing_reopen(rt, &path, &[("loaded", expected)], false);
    }

    fn insert_at_once(rt: &RedDBRuntime, first: usize, rows: usize) -> RedDBResult<()> {
        let values = (first..first + rows)
            .map(|id| format!("({id}, 1)"))
            .collect::<Vec<_>>()
            .join(",");
        rt.execute_query(&format!("INSERT INTO loaded (id, v) VALUES {values}"))
            .map(drop)
    }

    fn wait_until(done: impl Fn() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(60);
        while !done() {
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    #[test]
    fn failure_detection_and_mirror_repair_are_not_wal_idle_time() {
        let mut w = WindowEval::new(1024);
        for (ms, q, want) in [
            (0, Some(2250), false),
            (1000, Some(2250), false),
            (2100, None, false),
            (4349, Some(2250), false),
            (4350, Some(2250), true),
            (30000, None, true),
        ] {
            assert_eq!(
                w.eval(Duration::from_millis(ms), 1100, 80 * MIB, q, false, false)
                    .is_some(),
                want
            );
        }
    }

    #[test]
    fn returning_peer_does_not_open_a_checkpoint_gap_before_the_first_transfer() {
        let mut w = WindowEval::new(1024);
        for (ms, rec, want) in [
            (0, false, false),
            (29900, true, false),
            (30060, false, false),
            (30180, true, false),
            (32429, false, false),
            (32430, false, true),
        ] {
            assert_eq!(
                w.eval(
                    Duration::from_millis(ms),
                    1100,
                    80 * MIB,
                    (!rec).then_some(2250),
                    rec,
                    false
                )
                .is_some(),
                want
            );
        }
    }

    #[test]
    fn cluster_attachment_deltas_cut_early_and_stagger_the_first_publication() {
        let first = CLUSTER_DELTA_ROWS / 2;
        for (thr, rows, wal, want) in [
            (first, 160, 16 * MIB - 1, false),
            (first, 160, 16 * MIB, true),
            (CLUSTER_DELTA_ROWS, 160, 16 * MIB, false),
            (CLUSTER_DELTA_ROWS, 320, 32 * MIB, true),
            (first, 1278, 225_663_863, true),
            (first, 256, 16 * MIB, false),
            (first, 0, 16 * MIB, false),
        ] {
            assert_eq!(ready_once(thr, rows, wal, false), want);
        }
    }

    #[test]
    fn mixed_receipts_and_attachments_do_not_wait_for_quiet_after_the_byte_cut() {
        let cut = 32 * MIB;
        for (rows, wal, want) in [
            (440, cut - 1, false),
            (440, cut, true),
            (512, cut, false),
            (320, cut, true),
            (2881, 216_232_461, true),
            (2309, 223_483_732, true),
        ] {
            assert_eq!(ready_once(CLUSTER_DELTA_ROWS, rows, wal, false), want);
        }
    }

    #[test]
    fn cluster_attachment_deltas_preserve_repair_priority_and_wal_cap() {
        let mut w = WindowEval::new(CLUSTER_DELTA_ROWS);
        for (s, wal, rep, want) in [
            (0, 32 * MIB, true, false),
            (1, 33 * MIB, false, false),
            (61, 34 * MIB, true, false),
            (62, 35 * MIB, false, false),
            (63, CLUSTER_DELTA_WAL_BYTES, true, true),
        ] {
            assert_eq!(
                w.eval(Duration::from_secs(s), 90, wal, None, rep, false)
                    .is_some(),
                want
            );
        }
    }

    #[test]
    fn cluster_attachment_deltas_publish_below_the_row_trigger_and_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let options = cluster_options(&dir, "attachments.rdb");
        let rt = RedDBRuntime::with_options(options.clone()).unwrap();
        rt.exec("CREATE TABLE attachments (id INTEGER PRIMARY KEY, payload TEXT)");
        rt.exec("INSERT INTO attachments (id, payload) VALUES (1, 'initial')");
        rt.checkpoint().unwrap();
        let payload = Value::text(rand_text(512 * 1024, 0x1234_5678));
        rt.exec_params(
            "INSERT INTO attachments (id, payload) VALUES (2, $1)",
            std::slice::from_ref(&payload),
        );
        assert!(!rt.checkpoint_pending_delta(8).unwrap());
        assert!(rt.checkpoint_cluster_delta(8, &mut None, || None).unwrap());
        assert!(!rt.checkpoint_cluster_delta(8, &mut None, || None).unwrap());
        drop(rt);
        let reopened = RedDBRuntime::with_options(options).unwrap();
        let res = reopened.exec("SELECT payload FROM attachments WHERE id = 2");
        assert_eq!(res.result.records.len(), 1);
        assert_eq!(res.result.records[0].get("payload"), Some(&payload));
    }

    #[test]
    fn cluster_wal_limit_triggers_below_the_distinct_row_threshold() {
        let dir = tempfile::tempdir().unwrap();
        let rt = RedDBRuntime::with_options(cluster_options(&dir, "small-range.rdb")).unwrap();
        rt.exec("CREATE TABLE attachments (id INTEGER PRIMARY KEY, payload TEXT)");
        rt.exec("INSERT INTO attachments (id, payload) VALUES (1, 'initial')");
        rt.checkpoint().unwrap();
        for n in 1..=4 {
            rt.exec(&format!(
                "UPDATE attachments SET payload = 'v{n}' WHERE id = 1"
            ));
        }
        let store = rt.db().store();
        let (rows, wal) = store.checkpoint_delta_progress(0, None).unwrap();
        assert!(rows < CLUSTER_DELTA_ROWS && wal > 0);
        let progress = |limit| store.checkpoint_delta_progress(CLUSTER_DELTA_ROWS, limit);
        assert_eq!(progress(None), None);
        assert_eq!(progress(Some(wal + 1)), None);
        assert_eq!(progress(Some(wal)), Some((rows, wal)));
        assert!(ready_once(
            CLUSTER_DELTA_ROWS,
            rows,
            CLUSTER_DELTA_WAL_BYTES,
            true
        ));
    }

    #[test]
    fn repair_can_delay_age_only_checkpoint_but_never_resource_limits() {
        let t = CLUSTER_DELTA_ROWS / 2;
        let rcap = cluster_repair_row_cap(t);
        WindowEval::new(t).check_ms(&[
            (0, t, 1, Some(2250), false, None),
            (30000, t, 1, None, true, None),
            (32249, t, 1, Some(2250), false, None),
            (32250, t, 1, Some(2250), false, Some(QuietWindow)),
            (33000, rcap - 1, 5 * MIB, None, true, None),
            (33000, rcap, 1, None, true, Some(RepairRowCap)),
            (34000, t, 256 * MIB, None, true, Some(WalCap)),
            (59999, t, 2, None, true, None),
            (60000, t, 2, None, true, Some(AgeCap)),
        ]);
    }

    #[test]
    fn cluster_checkpoint_window_waits_for_wal_quiet_but_caps_rows_bytes_and_age() {
        let t = CLUSTER_DELTA_ROWS / 2;
        let ncap = cluster_normal_row_cap(t);
        WindowEval::new(t).check_ms(&[
            (0, t, 1, Some(1000), false, None),
            (800, t, 2, Some(1000), false, None),
            (1799, t, 2, Some(1000), false, None),
            (1800, t, 2, Some(1000), false, Some(QuietWindow)),
            (2000, ncap - 1, 3, Some(1000), false, None),
            (2100, ncap, 4, Some(1000), false, Some(RowCap)),
            (2200, t, 256 * MIB, Some(1000), false, Some(WalCap)),
            (29999, t, 5, Some(1000), false, None),
            (30000, t, 6, Some(1000), false, Some(AgeCap)),
        ]);
    }

    #[test]
    fn b35b_continuous_burst_and_active_repair_do_not_storm_at_small_wal() {
        let t = CLUSTER_DELTA_ROWS;
        let (ncap, rcap) = (cluster_normal_row_cap(t), cluster_repair_row_cap(t));
        WindowEval::new(t).check_ms(&[
            (2_500, 3_072, 3_200_000, None, false, None),
            (5_000, 6_000, 7_100_000, None, false, None),
            (8_000, ncap, 9_500_000, None, false, Some(RowCap)),
        ]);
        WindowEval::new(t).check_s(&[
            (3, ncap, 9_500_000, None, true, None),
            (6, rcap, 14_000_000, None, true, Some(RepairRowCap)),
            (7, t, CLUSTER_DELTA_WAL_BYTES, None, true, Some(WalCap)),
        ]);
    }

    #[test]
    fn b35b_post_checkpoint_cooldown_paces_slow_publications_while_preserving_safety_caps() {
        let t = CLUSTER_DELTA_ROWS;
        let (ncap, rcap) = (cluster_normal_row_cap(t), cluster_repair_row_cap(t));
        let slow = Duration::from_millis(2_237);
        assert_eq!(
            cluster_checkpoint_cooldown(slow),
            Duration::from_millis(11_185)
        );
        let mut w = WindowEval::new(t);
        ClusterCheckpointWindow::record_completed(&mut w.pending, w.start, slow);
        w.check_s(&[
            (3, 3_072, 4_000_000, Some(0), false, None),
            (8, ncap, 7_100_000, None, false, None),
            (9, rcap, 14_000_000, None, false, Some(RepairRowCap)),
            (9, t, CLUSTER_DELTA_WAL_BYTES, None, false, Some(WalCap)),
            (9, 320, 32 * MIB, None, false, Some(LargeDelta)),
            (12, ncap, 9_000_000, None, false, Some(RowCap)),
        ]);
    }

    #[test]
    fn b37_receiver_snapshot_install_defers_repair_row_cap_until_complete_or_wal_cap() {
        let r = cluster_repair_row_cap(CLUSTER_DELTA_ROWS) + 6_000;
        WindowEval::new(CLUSTER_DELTA_ROWS).check_inst(&[
            (0, r, 178 * MIB, true, None),
            (70, r, 178 * MIB, true, None),
            (71, r, CLUSTER_DELTA_WAL_BYTES, true, Some(WalCap)),
            (72, r, 178 * MIB, false, Some(RepairRowCap)),
        ]);
    }

    #[test]
    fn b37_pt2_surviving_hot_mirror_defers_row_cap_while_cluster_degraded_until_recovered_or_wal_cap(
    ) {
        let n = cluster_normal_row_cap(CLUSTER_DELTA_ROWS) + 1_000;
        let r = cluster_repair_row_cap(CLUSTER_DELTA_ROWS) + 4_000;
        WindowEval::new(CLUSTER_DELTA_ROWS).check_inst(&[
            (0, n, 6 * MIB, true, None),
            (75, r, 24 * MIB, true, None),
            (76, r, CLUSTER_DELTA_WAL_BYTES, true, Some(WalCap)),
            (77, n, 6 * MIB, false, Some(AgeCap)),
        ]);
    }

    #[test]
    fn b35b_proactive_pressure_requires_meaningful_delta_while_critical_fires_at_one_row() {
        let dir = tempfile::tempdir().unwrap();
        let mut rt =
            RedDBRuntime::with_options(cluster_options(&dir, "b35b-pressure.rdb")).unwrap();
        rt.stop_background_tasks_for_test();
        rt.exec("CREATE TABLE items (id INTEGER PRIMARY KEY, body TEXT)");
        rt.exec("INSERT INTO items (id, body) VALUES (0, 'seed')");
        rt.checkpoint().unwrap();
        (1..=5).for_each(|id| {
            rt.exec(&format!(
                "INSERT INTO items (id, body) VALUES ({id}, 'small')"
            ));
        });
        assert!(!rt.checkpoint_pending_delta_proactive(512, 8 * MIB).unwrap());
        assert!(rt.checkpoint_pending_delta_critical(1).unwrap());
        assert!(!rt.checkpoint_pending_delta_critical(1).unwrap());
    }

    #[test]
    fn concurrent_growth_cannot_spend_the_same_headroom() {
        let (rt, room) = runtime_with_headroom();
        let (barrier, admitted) = (Barrier::new(2), AtomicUsize::new(0));
        std::thread::scope(|scope| {
            for _ in 0..2 {
                scope.spawn(|| {
                    barrier.wait();
                    let res = admit_seg(&rt, room);
                    if res.is_ok() {
                        admitted.fetch_add(1, Ordering::Relaxed);
                    }
                    barrier.wait();
                    drop(res);
                });
            }
        });
        assert_eq!(admitted.load(Ordering::Relaxed), 1);
        let _res = admit_seg(&rt, room).expect("");
    }

    #[test]
    fn sampling_preserves_active_reservations_across_pools() {
        let (rt, room) = runtime_with_headroom();
        let seg_bytes = room / 2;
        let segment = admit_seg(&rt, seg_bytes).expect("");
        let index = admit_idx(&rt, room - seg_bytes).expect("");
        std::thread::scope(|scope| {
            scope.spawn(|| (0..16).for_each(|_| rt.refresh_memory_accounting()));
            scope.spawn(|| (0..16).for_each(|_| assert!(admit_idx(&rt, 1).is_err())));
        });
        drop(segment);
        let replacement = admit_seg(&rt, seg_bytes).expect("");
        assert!(admit_idx(&rt, 1).is_err());
        drop((index, replacement));
        let _res = admit_seg(&rt, room).expect("");
    }

    #[test]
    fn failed_growth_is_resampled_before_its_reservation_returns() {
        let (rt, _) = runtime_with_headroom();
        let store = rt.db().store();
        store.create_collection("partial").expect("");
        let room = headroom(&rt);
        let budget = rt.memory_accounting().budget().resolved_bytes;
        let before = budget - room;
        let result: RedDBResult<()> = (|| {
            let _res = admit_seg(&rt, room)?;
            store
                .insert_auto(
                    "partial",
                    UnifiedEntity::vector(
                        crate::storage::EntityId::new(0),
                        "partial",
                        vec![1.0; 1024],
                    ),
                )
                .expect("");
            Err(RedDBError::invalid_op("failure after write"))
        })();
        assert!(result.is_err());
        assert!(admit_seg(&rt, room).is_err());
        let after = rt.memory_accounting().total_used_bytes();
        assert!(after > before);
        let _res = admit_idx(&rt, budget - after).expect("");
    }

    #[test]
    fn unwinding_releases_unused_reservations() {
        let (rt, room) = runtime_with_headroom();
        assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _res = admit_seg(&rt, room).expect("");
            panic!();
        }))
        .is_err());
        let _res = admit_seg(&rt, room).expect("");
    }

    #[test]
    fn timeseries_index_admission_keeps_the_segment_reservation() {
        let (rt, _) = runtime_with_headroom();
        rt.exec("CREATE TIMESERIES samples");
        rt.exec("CREATE INDEX body_idx ON samples (body) USING HASH");
        rt.exec("SELECT * FROM samples");
        let room = headroom(&rt);
        let fields = vec![("body".to_string(), Value::text("pending"))];
        let seg_bytes =
            estimate_timeseries_point_growth("cpu", &std::collections::HashMap::new(), &fields);
        let idx_bytes = estimate_index_growth(std::slice::from_ref(&fields), &["body".to_string()]);
        let held = admit_idx(&rt, room - seg_bytes - idx_bytes / 2).expect("");
        let sql = "INSERT INTO samples (metric, value, body) VALUES ('cpu', 1.0, 'pending')";
        assert!(rt.exec_err(sql).to_string().contains("bytes reserved"));
        assert!(rt.rows("SELECT * FROM samples").is_empty());
        let _rem = admit_seg(&rt, seg_bytes + idx_bytes / 2).expect("");
        drop((_rem, held));
        rt.exec(sql);
        assert_eq!(rt.rows("SELECT * FROM samples").len(), 1);
    }

    #[test]
    fn row_indexes_must_fit_before_single_or_batch_insert() {
        for batch_size in [1, 3] {
            for explicit_indexes in [false, true] {
                let (rt, _) = runtime_with_headroom();
                rt.exec("CREATE TABLE indexed_rows (id INT, body TEXT)");
                if explicit_indexes {
                    rt.exec("CREATE INDEX id_hash ON indexed_rows (id) USING HASH");
                    rt.exec("CREATE INDEX body_hash ON indexed_rows (body) USING HASH");
                }
                let room = headroom(&rt);
                let fields = vec![
                    ("id".to_string(), Value::Integer(1)),
                    ("body".to_string(), Value::text("payload")),
                ];
                let held =
                    admit_seg(&rt, room - estimate_row_growth(&fields) * batch_size).expect("");
                let rows = (1..=batch_size)
                    .map(|id| format!("({id}, 'payload')"))
                    .collect::<Vec<_>>()
                    .join(", ");
                let sql = format!("INSERT INTO indexed_rows (id, body) VALUES {rows}");
                assert!(rt.execute_query(&sql).is_err());
                assert!(rt.rows("SELECT * FROM indexed_rows").is_empty());
                if !explicit_indexes {
                    assert!(rt.index_store_ref().list_indices("indexed_rows").is_empty());
                }
                drop(held);
                rt.exec(&sql);
                assert_eq!(
                    rt.rows("SELECT * FROM indexed_rows").len(),
                    batch_size as usize
                );
            }
        }
    }

    #[test]
    fn auto_index_disabled_does_not_reserve_a_phantom_index() {
        let rt = runtime_no_auto_index();
        rt.exec("CREATE TABLE unindexed_rows (id INT)");
        let row_bytes = estimate_row_growth(&[("id".to_string(), Value::Integer(1))]);
        let _held = admit_seg(&rt, headroom(&rt) - row_bytes).expect("");
        rt.exec("INSERT INTO unindexed_rows (id) VALUES (1)");
        assert!(rt
            .index_store_ref()
            .list_indices("unindexed_rows")
            .is_empty());
    }

    #[test]
    fn key_lookup_growth_must_fit_before_row_insert() {
        let rt = runtime_no_auto_index();
        let ops = crate::runtime::impl_kv::KvAtomicOps::new(&rt);
        let model = crate::catalog::CollectionModel::KV;
        ops.set(model, "keyed_rows", "seed", Value::Integer(0), None, false)
            .expect("");
        let room = headroom(&rt);
        let value = Value::text("wanted");
        let fields = vec![
            ("key".to_string(), value.clone()),
            ("value".to_string(), Value::Integer(7)),
        ];
        let row_without_lookup = estimate_row_growth(&fields)
            - memory_size::key_lookup_growth_bytes(Some(&value)) as u64;
        let held = admit_seg(&rt, room - row_without_lookup).expect("");
        assert!(ops
            .set(
                model,
                "keyed_rows",
                "wanted",
                Value::Integer(7),
                None,
                false
            )
            .expect_err("key lookup growth exceeds remaining headroom")
            .to_string()
            .contains("over budget"));
        assert_eq!(ops.get(model, "keyed_rows", "wanted").expect(""), None);
        drop(held);
        ops.set(
            model,
            "keyed_rows",
            "wanted",
            Value::Integer(7),
            None,
            false,
        )
        .expect("");
        assert_eq!(
            ops.get(model, "keyed_rows", "wanted").expect(""),
            Some(Value::Integer(7))
        );
    }

    #[test]
    fn deleted_rows_in_the_growing_segment_remain_writable_under_pressure() {
        let mut rt =
            RedDBRuntime::with_options(RedDBOptions::in_memory().with_memory_budget(2 * MIB))
                .expect("");
        drop(rt.background_tasks.take());
        rt.exec("CREATE TABLE growing_churn (id INTEGER, payload TEXT)");
        rt.vcs_set_versioned("growing_churn", false).expect("");
        let mgr = rt.db().store().get_collection("growing_churn").expect("");
        for cycle in 0..96 {
            let deleted = rt.execute_query("DELETE FROM growing_churn WHERE id >= 0");
            assert!(deleted.is_ok(), "{cycle} {deleted:?} {:?}", mgr.stats());
            let payload = format!("cycle{cycle:03}_{}", "x".repeat(2048));
            let values = (1..=32)
                .map(|id| format!("({id}, '{payload}')"))
                .collect::<Vec<_>>()
                .join(",");
            let res = rt.execute_query(&format!(
                "INSERT INTO growing_churn (id,payload) VALUES {values}"
            ));
            assert!(res.is_ok(), "{cycle} {res:?} {:?}", mgr.stats());
            assert_count(&rt, "growing_churn", 32);
            rt.invalidate_result_cache();
        }
        for _ in 0..64 {
            rt.try_reclaim_history_tick();
            rt.db().store().pressure_consolidation_tick();
            rt.db().store().run_maintenance().expect("");
        }
        assert_eq!(mgr.count(), 32);
        let selected = rt.exec("SELECT payload FROM growing_churn WHERE id = 1");
        assert_eq!(selected.result.records.len(), 1);
        assert_eq!(
            selected.result.records[0].get("payload"),
            Some(&Value::text(format!("cycle095_{}", "x".repeat(2048))))
        );
    }

    #[test]
    fn sealed_tombstones_make_room_for_growth_under_pressure() {
        let budget = 128 * 1024;
        let (rt, mgr) = pressure_tombstone_fixture(true);
        let before = mgr.stats().consolidation;
        let growth = headroom(&rt) + 1024;
        let accounting = rt.memory_accounting();
        let counters = accounting.enforcement_snapshot();
        assert!(rt.try_reserve_memory_growth(growth).is_none());

        let reservation = admit_seg(&rt, growth).expect("");
        let (after, now) = (mgr.stats().consolidation, accounting.enforcement_snapshot());
        assert!(after.runs_completed > before.runs_completed);
        assert_eq!(after.tombstones_reclaimed - before.tombstones_reclaimed, 8);
        assert!(after.bytes_reclaimed > before.bytes_reclaimed);
        assert!(now.pressure_reclamations_triggered > counters.pressure_reclamations_triggered);
        assert!(now.pressure_bytes_reclaimed > counters.pressure_bytes_reclaimed);
        rt.refresh_memory_accounting();
        assert!(accounting.total_used_bytes() + growth <= budget);
        assert_eq!(mgr.count(), 2);
        for id in 1..=10 {
            let row = mgr.get(crate::storage::EntityId::new(id));
            if id <= 8 {
                assert!(row.is_none());
            } else {
                let row = row.expect("");
                assert_eq!(row.id.raw(), id);
                assert_eq!(row.data.as_vector().expect("").dense, vec![id as f32; 256]);
            }
        }
        drop(reservation);
    }

    #[test]
    fn retained_memory_pressure_cannot_admit_growth_larger_than_the_budget() {
        let (rt, mgr) = pressure_tombstone_fixture(false);
        assert!(admit_seg(&rt, 128 * 1024).is_err());
        assert!(mgr.stats().consolidation.runs_completed > 0);
        let _res = admit_seg(&rt, 1).expect("");
    }

    #[test]
    fn b35c_first_publication_try_lock_miss_recovers_after_backoff_without_30s_stall() {
        let (_dir, _path, _opts, mut rt) =
            grouped_fixture("first_pub_hysteresis.rdb", 256 * MIB, true, None, true);
        let (store, mgr) = seed_unbacked_rows(
            &mut rt,
            "big_unbacked",
            "CREATE TABLE big_unbacked (id INTEGER PRIMARY KEY, v INTEGER)",
            33_000,
            |i| vec![Value::Integer(i as i64), Value::Integer((i % 97) as i64)],
        );
        let hold_store = Arc::clone(&store);
        let ((locked_tx, locked_rx), (release_tx, release_rx)) = (mpsc::channel(), mpsc::channel());
        let holder = std::thread::spawn(move || {
            let _guard = hold_store.vault_publication_lock.lock();
            locked_tx.send(()).expect("");
            release_rx.recv().expect("");
        });
        locked_rx.recv().expect("");

        rt.checkpoint_before_statement().expect("");
        let fp = store.first_publication_telemetry();
        assert_eq!((fp.asked, fp.busy, fp.installed), (1, 1, 0));
        assert!(!mgr.has_backing());
        std::thread::sleep(Duration::from_millis(8));
        rt.checkpoint_before_statement().expect("");
        let fp = store.first_publication_telemetry();
        assert_eq!((fp.asked, fp.busy), (1, 1));
        release_tx.send(()).expect("");
        holder.join().expect("");
        std::thread::sleep(Duration::from_millis(65));

        rt.checkpoint_before_statement().expect("");
        let fp = store.first_publication_telemetry();
        assert_eq!((fp.asked, fp.busy, fp.installed), (2, 1, 1));
        assert!(mgr.has_backing());
    }

    #[test]
    fn a_checkpoint_at_the_memory_limit_lets_the_statements_inside_finish_first() {
        const LONG: Duration = Duration::from_secs(20);
        let (_dir, _path, _opts, mut rt) =
            grouped_fixture("limit.rdb", 64 * MIB, true, Some(0), false);
        let body = "x".repeat(8 * 1024);
        let (store, mgr) = seed_unbacked_rows(
            &mut rt,
            "notes",
            "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)",
            4_000,
            |id| vec![Value::Integer(id as i64), Value::text(body.clone())],
        );
        let index_store = rt.index_store_ref();
        let (marked, is_marked) = mpsc::channel();
        let saved_first = std::thread::scope(|scope| {
            let statement = scope.spawn(|| {
                let _inside = index_store.begin_indexed_mutation("notes");
                marked.send(()).expect("");
                let started = Instant::now();
                while !index_store.checkpoint_closed_the_gate() && !mgr.has_backing() {
                    assert!(started.elapsed() < LONG);
                    std::thread::sleep(Duration::from_millis(1));
                }
                let _fence = store.vault_publication_lock.lock();
                mgr.has_backing()
            });
            is_marked.recv_timeout(LONG).expect("");
            rt.checkpoint_after_commit_for(WritePaceScope::None)
                .expect("");
            statement.join().expect("")
        });
        assert!(mgr.has_backing());
        assert!(!saved_first);
    }

    #[test]
    fn m14_stage1_off_lock_first_publication_handoff_and_tail_latency_showdown() {
        run_first_pub_workload(
            "m14_inline.rdb",
            "accounts",
            256 * MIB,
            false,
            8,
            50,
            7,
            false,
            false,
        );
        run_first_pub_workload(
            "m14_off_lock.rdb",
            "accounts",
            256 * MIB,
            true,
            8,
            50,
            7,
            true,
            false,
        );
    }

    #[test]
    fn m14_c3_published_batch_writes_showdown() {
        let _ = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::INFO)
            .with_test_writer()
            .try_init();
        for (threads, batches) in [(8, 12), (8, 35), (16, 25)] {
            let (_dir, path, opts, rt) = grouped_fixture("c3.rdb", 4 * GIB, true, Some(0), true);
            let pad = "x".repeat(96);
            setup_accounts_table(&rt, "accounts", 56_000, 1000, &pad);
            rt.checkpoint().expect("");
            let store = rt.db().store();
            assert!(store.get_collection("accounts").expect("").has_backing());
            let total_rows = threads * batches * 100;
            run_account_workers(&rt, "accounts", 56_000, threads, batches, &pad);
            store.wait_for_in_flight_volume_delta("accounts", Duration::from_secs(30));
            let vd = store.volume_delta_telemetry();
            if total_rows >= 28_000 {
                assert!(vd.off_lock_prepared >= 1 && vd.off_lock_consumed >= 1);
                assert_eq!(vd.off_lock_aborted, 0);
            }
            drop(store);
            let expected = 56_000 + total_rows as i64;
            verify_scrub_reopen(rt, &path, opts, |r| {
                assert_count(r, "accounts", expected);
                assert_count(r, "accounts WHERE tenant = 7", expected / 32);
            });
        }
    }

    #[test]
    fn m14_c3_concurrent_update_delete_supersedes_off_lock_delta_and_edge_budget_safe() {
        let (_dir, path, opts, rt) = grouped_fixture("c3_edge.rdb", 256 * MIB, true, Some(0), true);
        rt.exec("CREATE TABLE items (id INTEGER PRIMARY KEY, grp INTEGER, val INTEGER, note TEXT)");
        rt.exec("CREATE INDEX idx_items_grp ON items (grp)");
        let head = "INSERT INTO items (id, grp, val, note)";
        let base_rows = 34_000i64;
        exec_batches(&rt, head, 0..base_rows, 1000, |id| {
            format!("({id}, {}, {id}, 'base-{id}')", id % 16)
        });
        rt.checkpoint().expect("");
        let mut handles: Vec<_> = (0..4usize)
            .map(|t| {
                let rt = rt.clone();
                spawn_8mb(move || {
                    for b in 0..65usize {
                        let start = base_rows + ((t * 65 + b) * 100) as i64;
                        exec_batches(&rt, head, start..start + 100, 100, |id| {
                            format!("({id}, {}, {id}, 'new-{id}')", id % 16)
                        });
                    }
                })
            })
            .collect();
        let rt_mut = rt.clone();
        handles.push(spawn_8mb(move || {
            (0..200i64).for_each(|id| {
                rt_mut.exec(&format!(
                    "UPDATE items SET grp = 99, val = val + 1000000 WHERE id = {id}"
                ));
            });
            (200..300i64).for_each(|id| {
                rt_mut.exec(&format!("DELETE FROM items WHERE id = {id}"));
            });
        }));
        handles.into_iter().for_each(|h| h.join().expect(""));

        let store = rt.db().store();
        store.wait_for_in_flight_volume_delta("items", Duration::from_secs(30));
        let mut vd = store.volume_delta_telemetry();
        let mut rows = base_rows + 26_000;
        while vd.off_lock_consumed == 0 && rows < base_rows + 86_000 {
            exec_batches(&rt, head, rows..rows + 1000, 1000, |id| {
                format!("({id}, {}, {id}, 'more-{id}')", id % 16)
            });
            rows += 1000;
            store.wait_for_in_flight_volume_delta("items", Duration::from_secs(30));
            vd = store.volume_delta_telemetry();
        }
        assert!(vd.off_lock_prepared >= 1 && vd.off_lock_consumed >= 1);
        drop(store);
        verify_scrub_reopen(rt, &path, opts, |r| {
            assert_count(r, "items", rows - 100);
            assert_count(r, "items WHERE grp = 99", 200);
            assert!(r
                .exec("SELECT id FROM items WHERE id = 250")
                .result
                .records
                .is_empty());
        });
    }

    #[test]
    fn m14_stage1b_high_concurrency_16w_first_publication_never_aborts_to_full_rebuild() {
        run_first_pub_workload(
            "m14_stage1b_16w.rdb",
            "orders",
            4 * GIB,
            true,
            16,
            25,
            0,
            false,
            true,
        );
    }

    #[test]
    fn b46b_tight_budget_concurrent_large_row_table_load_stays_bounded() {
        let (_dir, path, opts, rt) =
            grouped_fixture("tight_table_8k.rdb", 64 * MIB, false, Some(0), true);
        rt.exec("CREATE TABLE big_rows (id INTEGER PRIMARY KEY, grp INTEGER, body TEXT)");
        let store = rt.db().store();
        let resident_max = store.config().resident_memory_bytes_max.expect("");
        let peak_live_seg = Arc::new(AtomicU64::new(0));
        let (workers, batches, per_batch) = (4usize, 30usize, 40usize);
        let handles: Vec<_> = (0..workers)
            .map(|w| {
                let (rt, st, peak) = (rt.clone(), Arc::clone(&store), Arc::clone(&peak_live_seg));
                spawn_8mb(move || {
                    for b in 0..batches {
                        let base = (w * batches * per_batch + b * per_batch + 1) as i64;
                        exec_batches(
                            &rt,
                            "INSERT INTO big_rows (id, grp, body)",
                            base..base + per_batch as i64,
                            per_batch,
                            |id| format!("({id},{},'{}')", id % 32, rand_text(8192, id as u64)),
                        );
                        peak.fetch_max(st.segment_memory_bytes(), Ordering::Relaxed);
                    }
                })
            })
            .collect();
        handles.into_iter().for_each(|h| h.join().expect(""));
        assert!(store.get_collection("big_rows").expect("").has_backing());
        assert!(peak_live_seg.load(Ordering::Relaxed) <= resident_max + (workers as u64) * 2 * MIB);
        drop(store);
        verify_scrub_reopen(rt, &path, opts, |r| {
            assert_count(r, "big_rows", (workers * batches * per_batch) as i64);
        });
    }

    #[test]
    fn m14_c3_56k_8k_20k_crossover_bounded_lock_hold_and_zero_republish() {
        let (_dir, path, opts, rt) =
            grouped_fixture("m14_c3_crossover.rdb", 4 * GIB, true, Some(0), true);
        rt.exec("CREATE TABLE m14_orders (id INTEGER PRIMARY KEY, tenant_id INTEGER, amount INTEGER, payload TEXT)");
        let (pad, mut expected_sum) = ("x".repeat(256), 0i64);
        let head = "INSERT INTO m14_orders (id, tenant_id, amount, payload)";
        let mut insert_range = |range: std::ops::Range<i64>| {
            exec_batches(&rt, head, range, 100, |id| {
                let amt = (id * 37) % 10_000;
                expected_sum += amt;
                format!("({id},{},{amt},'{pad}')", id % 20)
            });
        };
        insert_range(1..56_001);
        rt.checkpoint().expect("");
        let _ = crate::storage::unified::store::take_republished_collections();
        let store = rt.db().store();
        assert!(store.get_collection("m14_orders").expect("").has_backing());
        let vd_before = store.volume_delta_telemetry();
        insert_range(56_001..84_001);
        store.wait_for_in_flight_volume_delta("m14_orders", Duration::from_secs(30));
        let vd_after = store.volume_delta_telemetry();
        assert!(
            !crate::storage::unified::store::take_republished_collections()
                .iter()
                .any(|e| e.starts_with("m14_orders:"))
        );
        assert!(
            vd_after.off_lock_prepared > vd_before.off_lock_prepared
                && vd_after.off_lock_consumed > vd_before.off_lock_consumed
        );
        assert_eq!(vd_after.off_lock_aborted, vd_before.off_lock_aborted);
        assert!(vd_after.sparse_deltas_applied > vd_before.sparse_deltas_applied);
        assert!(vd_after.sparse_posting_bulk_trees > vd_before.sparse_posting_bulk_trees);
        assert!(vd_after.checkpoints_total > vd_before.checkpoints_total);
        drop(store);
        verify_scrub_reopen(rt, &path, opts, |r| {
            assert_count_sum(
                r,
                "SELECT COUNT(*) AS c, SUM(amount) AS s FROM m14_orders",
                84_000,
                expected_sum,
            );
        });
    }

    #[test]
    fn b78d_volume_delta_releases_handoff_inside_finish_cut_before_post_cut_work() {
        let (_dir, _path, rt) = pacing_fixture("b78d_handoff.rdb");
        let rt = Arc::new(rt);
        rt.exec("CREATE TABLE b78d_t (id INT PRIMARY KEY, v INT)");
        rt.exec("INSERT INTO b78d_t (id, v) VALUES (1, 10), (2, 20)");
        rt.checkpoint().expect("");
        rt.exec("INSERT INTO b78d_t (id, v) VALUES (3, 30), (4, 40)");
        let store = rt.db().store();
        let handoff = store
            .claim_volume_delta_handoff_for_test("b78d_t")
            .expect("");
        assert!(store.is_volume_delta_in_flight("b78d_t"));
        let completed_before = store.volume_delta_telemetry().completed;

        let ((ready_tx, ready_rx), (resume_tx, resume_rx)) = (mpsc::channel(), mpsc::channel());
        let rt_worker = Arc::clone(&rt);
        let worker = std::thread::spawn(move || {
            crate::runtime::impl_catalog_accessors::checkpoint_cut_test::install_cut_barrier(
                ready_tx, resume_rx,
            );
            rt_worker.execute_off_lock_volume_delta(vec![handoff], &AtomicBool::new(false));
        });
        ready_rx.recv_timeout(Duration::from_secs(15)).expect("");
        assert!(!store.is_volume_delta_in_flight("b78d_t"));
        assert_eq!(
            store.volume_delta_telemetry().completed,
            completed_before + 1
        );
        let started = Instant::now();
        store.wait_for_in_flight_volume_delta("b78d_t", Duration::from_secs(5));
        assert!(started.elapsed() < Duration::from_millis(200));

        resume_tx.send(()).expect("");
        worker.join().expect("");
        assert_count_sum(&rt, "SELECT COUNT(*) AS c, SUM(v) AS s FROM b78d_t", 4, 100);
        rt.graceful_shutdown(true).expect("");
    }

    #[test]
    fn b78d_volume_delta_skips_hypertable_revalidation_and_preserves_sql_exactness() {
        let (_dir, _path, rt) = pacing_fixture("b78d_hypertable.rdb");
        rt.exec("CREATE HYPERTABLE b78d_metrics TIME_COLUMN ts CHUNK_INTERVAL '1m'");
        let (minute_ns, t0) = (60_000_000_000i64, 1_797_721_200_000_000_000i64);
        let (mut expected_sum, mut expected_count) = (0i64, 0i64);
        let mut insert_chunks = |range: std::ops::Range<i64>| {
            for c in range {
                exec_batches(
                    &rt,
                    "INSERT INTO b78d_metrics (ts, value)",
                    0..20,
                    20,
                    |j| {
                        let v = (c + 1) * 10 + j;
                        expected_sum += v;
                        expected_count += 1;
                        format!("({}, {v})", t0 + c * minute_ns + j * 1_000_000_000)
                    },
                );
            }
        };
        insert_chunks(0..3);
        let reval = crate::runtime::impl_timeseries::revalidate_sealed_projections_calls_for_test;
        let scans = crate::runtime::impl_timeseries::verified_projection_full_scans_for_test;
        let reval_before = reval();
        rt.checkpoint().expect("");
        assert!(reval() > reval_before);
        let sealed_before = rt.columnar_chunk_count("b78d_metrics");
        assert!(sealed_before >= 2);
        insert_chunks(3..5);

        let handoff = rt
            .db()
            .store()
            .claim_volume_delta_handoff_for_test("b78d_metrics")
            .expect("");
        let (reval_vd, scans_vd) = (reval(), scans());
        rt.execute_off_lock_volume_delta(vec![handoff], &AtomicBool::new(false));
        assert_eq!(
            (reval(), scans(), rt.columnar_chunk_count("b78d_metrics")),
            (reval_vd, scans_vd, sealed_before)
        );
        let sql = "SELECT COUNT(*) AS c, SUM(value) AS s FROM b78d_metrics";
        assert_count_sum(&rt, sql, expected_count, expected_sum);

        rt.exec(&format!(
            "INSERT INTO b78d_metrics (ts, value) VALUES ({}, 777)",
            t0 + 500_000_000
        ));
        (expected_count, expected_sum) = (expected_count + 1, expected_sum + 777);
        assert_count_sum(&rt, sql, expected_count, expected_sum);
        rt.checkpoint().expect("");
        assert!(rt.columnar_chunk_count("b78d_metrics") > sealed_before);
        assert_count_sum(&rt, sql, expected_count, expected_sum);
        rt.graceful_shutdown(true).expect("");
    }

    #[test]
    fn b78d_heavy_sorted_delta_cooldown_and_tight_ram_safety() {
        let dir = tempfile::tempdir().expect("");
        let seed = |file: &str, budget: u64, table: &str| {
            let rt = pacing_runtime_with_budget(&dir.path().join(file), budget);
            rt.exec(&format!("CREATE TABLE {table} (id INT PRIMARY KEY, v INT)"));
            insert_pacing_rows(&rt, table, 1, 35_000);
            rt.checkpoint().expect("");
            rt
        };
        let rt_srv = seed("b78d_srv.rdb", 2 * GIB, "b78d_pace");
        let store_srv = rt_srv.db().store();
        store_srv.record_sparse_delta_phases_for_test(5, 10, 250, 2, 0);
        assert!(!store_srv.heavy_sorted_cooldown_active_for_test());
        store_srv.record_recent_first_publication_for_test("b78d_pace");
        insert_pacing_rows(&rt_srv, "b78d_pace", 35_001, 13_000);
        store_srv.reset_delta_sample_clock_for_test();
        assert!(store_srv.collection_outgrowing_its_delta().is_none());
        store_srv.record_sparse_delta_phases_for_test(10, 40, 940, 0, 1);
        assert!(store_srv.heavy_sorted_cooldown_active_for_test());
        store_srv.reset_delta_sample_clock_for_test();
        assert!(store_srv.collection_outgrowing_its_delta().is_none());

        let rt_tight = seed("b78d_tight.rdb", 256 * MIB, "b78d_tight_t");
        let store_tight = rt_tight.db().store();
        store_tight.record_sparse_delta_phases_for_test(10, 40, 940, 0, 1);
        store_tight.record_recent_first_publication_for_test("b78d_tight_t");
        assert!(store_tight.heavy_sorted_cooldown_active_for_test());
        insert_pacing_rows(&rt_tight, "b78d_tight_t", 35_001, 13_000);
        store_tight.reset_delta_sample_clock_for_test();
        assert!(
            store_tight.collection_outgrowing_its_delta().is_some()
                || store_tight.volume_delta_telemetry().checkpoints_total > 1
        );
        rt_srv.graceful_shutdown(true).expect("");
        rt_tight.graceful_shutdown(true).expect("");
    }

    #[test]
    fn b114c_per_collection_pacing_does_not_block_unrelated_collections() {
        let (_dir, path, rt) = pacing_fixture("b114c_pacing.rdb");
        for name in ["hot_tbl", "side_tbl"] {
            rt.exec(&format!("CREATE TABLE {name} (id INT PRIMARY KEY, v INT)"));
        }
        insert_pacing_rows(&rt, "hot_tbl", 1, 33_000);
        rt.checkpoint().expect("");
        let store = rt.db().store();
        let hold_insert = |first: usize, count: usize| {
            let hold = store
                .claim_volume_delta_handoff_for_test("hot_tbl")
                .expect("");
            insert_pacing_rows(&rt, "hot_tbl", first, count);
            drop(hold);
            store.record_recent_first_publication_for_test("hot_tbl");
        };
        hold_insert(33_001, 13_000);
        store.reset_delta_sample_clock_for_test();
        assert!(store.collection_outgrowing_its_delta().is_none());

        hold_insert(46_001, 1_000);
        store.record_sparse_delta_phases_for_test(5, 10, 940, 0, 1);
        store.reset_delta_sample_clock_for_test();
        let before = store.volume_delta_telemetry();
        let trigger = store.collection_outgrowing_its_delta().expect("");
        assert_eq!(
            (trigger.collection.as_str(), trigger.pending_rows),
            ("hot_tbl", 14_000)
        );
        assert!(!trigger.first_publication && !trigger.headroom_critical);
        assert_eq!(
            store.volume_delta_telemetry().trigger_refs_handoff,
            before.trigger_refs_handoff + 1
        );
        let handoff = trigger
            .try_into_volume_delta_handoff(store.clone())
            .ok()
            .expect("");
        insert_pacing_rows(&rt, "hot_tbl", 47_001, 400);
        let before = store.volume_delta_telemetry();
        assert_eq!(before.handoff_headroom_waits, 0);
        for sql in [
            "INSERT INTO side_tbl (id, v) VALUES (1, 10)",
            "BEGIN",
            "INSERT INTO side_tbl (id, v) VALUES (2, 20)",
            "COMMIT",
            "KV PUT side_kv.k1 = 'v1'",
        ] {
            rt.exec(sql);
        }
        let after = store.volume_delta_telemetry();
        assert!(store.is_volume_delta_in_flight("hot_tbl"));
        assert_eq!(after.handoff_headroom_waits, before.handoff_headroom_waits);
        assert!(after.pace_skipped_unrelated >= before.pace_skipped_unrelated + 3);
        insert_pacing_rows(&rt, "side_tbl", 3, 2_000);
        store.reset_delta_sample_clock_for_test();
        let trigger = store.collection_outgrowing_its_delta().expect("");
        assert!(trigger.headroom_critical);
        assert!(store.volume_delta_telemetry().trigger_refs_critical > after.trigger_refs_critical);
        drop(trigger);
        assert_eq!(store.volume_delta_telemetry().handoff_headroom_waits, 0);
        std::thread::scope(|scope| {
            let writer = scope.spawn(|| {
                rt.exec("INSERT INTO hot_tbl (id, v) VALUES (47401, 1)");
            });
            let deadline = Instant::now() + Duration::from_secs(8);
            while store.volume_delta_telemetry().handoff_headroom_waits == 0
                && !writer.is_finished()
                && Instant::now() < deadline
            {
                std::thread::sleep(Duration::from_millis(1));
            }
            let (waited, blocked) = (
                store.volume_delta_telemetry().handoff_headroom_waits > 0,
                !writer.is_finished(),
            );
            drop(handoff);
            writer.join().expect("");
            assert!(waited && blocked);
        });
        drop(store);
        verify_pacing_reopen(rt, &path, &[("hot_tbl", 47_401), ("side_tbl", 2_002)], true);
    }

    #[test]
    fn inserts_at_the_same_time_leave_room_for_a_checkpoint_of_their_rows() {
        with_loaded_table("announced.rdb", 14_000, 58_000, |rt, store, claim| {
            std::thread::scope(|scope| {
                let publication = store.vault_publication_lock.lock();
                let waits = store.volume_delta_telemetry().handoff_headroom_waits;
                let writers: Vec<_> = (0..8)
                    .map(|n| scope.spawn(move || insert_at_once(rt, 54_001 + n * 500, 500)))
                    .collect();
                std::thread::sleep(Duration::from_secs(2));
                assert_eq!(store.announced_rows_for_test("loaded"), 1_000);
                assert_eq!(
                    store.volume_delta_telemetry().handoff_headroom_waits - waits,
                    6
                );
                drop(publication);
                wait_until(|| writers.iter().filter(|w| w.is_finished()).count() == 2);
                assert!(store.next_checkpoint_is_a_delta_for_test("loaded"));
                drop(claim);
                writers
                    .into_iter()
                    .for_each(|w| w.join().expect("").expect(""));
            });
            assert!(store.next_checkpoint_is_a_delta_for_test("loaded"));
            assert_eq!(store.announced_rows_for_test("loaded"), 0);
        });
    }

    #[test]
    fn statements_wait_for_the_rows_others_have_announced() {
        for (clients, rows) in [(16, 1_000), (8, 5_000), (48, 500)] {
            with_loaded_table(
                "announced-only.rdb",
                200,
                (40_200 + clients * rows) as i64,
                |rt, store, claim| {
                    drop(claim);
                    let (lost, ended) = (AtomicUsize::new(0), AtomicBool::new(false));
                    let first_loss = std::sync::Mutex::new(Vec::new());
                    std::thread::scope(|scope| {
                        let publication = store.vault_publication_lock.lock();
                        let writers: Vec<_> = (0..clients)
                            .map(|n| {
                                scope.spawn(move || insert_at_once(rt, 40_201 + n * rows, rows))
                            })
                            .collect();
                        wait_until(|| store.announced_rows_for_test("loaded") == 15_000);
                        std::thread::sleep(Duration::from_millis(500));
                        assert_eq!(store.announced_rows_for_test("loaded"), 15_000);
                        let watch = scope.spawn(|| {
                            while !ended.load(Ordering::Acquire) {
                                if !store.next_checkpoint_is_a_delta_for_test("loaded") {
                                    store.note_room_event("loaded", "the changes do not fit");
                                    if lost.fetch_add(1, Ordering::AcqRel) == 0 {
                                        *first_loss.lock().expect("") =
                                            store.room_events_for_test();
                                    }
                                }
                                std::thread::sleep(Duration::from_micros(200));
                            }
                        });
                        drop(publication);
                        let done: Vec<_> = writers.into_iter().map(|w| w.join()).collect();
                        ended.store(true, Ordering::Release);
                        done.into_iter().for_each(|i| i.expect("").expect(""));
                        watch.join().expect("");
                    });
                    assert_eq!(
                        lost.load(Ordering::Acquire),
                        0,
                        "{clients} {rows} {}",
                        first_loss.lock().expect("").join("\n")
                    );
                    assert_eq!(store.announced_rows_for_test("loaded"), 0);
                },
            );
        }
    }

    #[test]
    fn statements_larger_than_half_of_the_room_do_not_wait_for_each_other() {
        with_loaded_table("large-together.rdb", 200, 40_200, |rt, store, claim| {
            drop(claim);
            let (start, started) = (Barrier::new(8), Instant::now());
            std::thread::scope(|scope| {
                for _ in 0..8 {
                    scope.spawn(|| {
                        start.wait();
                        for _ in 0..20 {
                            let _w = rt.begin_active_write("loaded", 10_000);
                            rt.checkpoint_before_statement().expect("");
                            assert_eq!(store.announced_rows_for_test("loaded"), 7_680);
                        }
                    });
                }
            });
            assert!(started.elapsed() < Duration::from_secs(1));
            let outer = rt.begin_active_write("loaded", 10_000);
            rt.checkpoint_before_statement().expect("");
            let started = Instant::now();
            let inner = rt.begin_active_write("loaded", 10_000);
            rt.checkpoint_before_statement().expect("");
            assert!(started.elapsed() < Duration::from_secs(1));
            assert_eq!(store.announced_rows_for_test("loaded"), 7_680);
            drop((inner, outer));
            assert_eq!(store.announced_rows_for_test("loaded"), 0);
        });
    }

    #[test]
    fn a_statement_that_goes_on_without_room_is_counted() {
        with_loaded_table("without-room.rdb", 14_200, 54_300, |rt, store, claim| {
            insert_pacing_rows(rt, "loaded", 54_201, 100);
            {
                let _w = rt.begin_active_write("loaded", 2_000);
                let started = Instant::now();
                rt.checkpoint_before_statement().expect("");
                assert!(started.elapsed() >= Duration::from_secs(9));
                assert_eq!(store.announced_rows_for_test("loaded"), 2_000);
            }
            assert_eq!(store.announced_rows_for_test("loaded"), 0);
            drop(claim);
        });
    }

    #[test]
    fn a_load_by_eight_clients_copies_its_table_only_for_the_first_save() {
        with_loaded_table("load.rdb", 200, 160_200, |rt, store, claim| {
            drop(claim);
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
                        std::thread::sleep(Duration::from_micros(200));
                    }
                });
                let writers: Vec<_> = (0..8)
                    .map(|_| {
                        scope.spawn(|| loop {
                            let n = next.fetch_add(1, Ordering::AcqRel);
                            if n >= 240 {
                                break;
                            }
                            insert_at_once(rt, 40_201 + n * 500, 500).expect("");
                        })
                    })
                    .collect();
                writers.into_iter().for_each(|w| w.join().expect(""));
                ended.store(true, Ordering::Release);
                watch.join().expect("");
            });
            assert_eq!(lost.load(Ordering::Acquire), 0);
            assert_eq!(store.announced_rows_for_test("loaded"), 0);
            assert!(store.saved_point("loaded") != saved);
        });
    }

    #[test]
    fn an_insert_larger_than_the_list_of_changes_does_not_wait_for_itself() {
        with_loaded_table("large.rdb", 200, 60_700, |rt, store, claim| {
            drop(claim);
            let waits = store.volume_delta_telemetry().handoff_headroom_waits;
            insert_at_once(rt, 40_201, 20_000).expect("");
            assert_eq!(store.volume_delta_telemetry().handoff_headroom_waits, waits);
            assert_eq!(store.announced_rows_for_test("loaded"), 0);
            insert_at_once(rt, 60_201, 500).expect("");
        });
    }

    #[test]
    fn a_statement_that_fails_or_panics_takes_back_the_rows_it_announced() {
        with_loaded_table("failed.rdb", 200, 40_200, |rt, store, claim| {
            insert_at_once(rt, 39_900, 500).expect_err("keys that exist");
            assert_eq!(store.announced_rows_for_test("loaded"), 0);
            assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _w = rt.begin_active_write("loaded", 500);
                rt.checkpoint_before_statement().expect("");
                assert_eq!(store.announced_rows_for_test("loaded"), 500);
                panic!();
            }))
            .is_err());
            assert_eq!(store.announced_rows_for_test("loaded"), 0);
            {
                let _outer = rt.begin_active_write("loaded", 500);
                rt.checkpoint_before_statement().expect("");
                drop(rt.begin_active_write("other", 100));
                assert_eq!(store.announced_rows_for_test("loaded"), 500);
            }
            assert_eq!(store.announced_rows_for_test("loaded"), 0);
            drop(claim);
        });
    }

    #[test]
    fn an_insert_in_a_transaction_or_of_one_row_announces_nothing() {
        with_loaded_table("transaction.rdb", 14_200, 54_200, |rt, store, claim| {
            let waits = store.volume_delta_telemetry().handoff_headroom_waits;
            rt.exec("BEGIN");
            insert_at_once(rt, 54_201, 2_000).expect("");
            assert_eq!(store.announced_rows_for_test("loaded"), 0);
            assert_eq!(store.volume_delta_telemetry().handoff_headroom_waits, waits);
            rt.exec("ROLLBACK");
            drop(claim);
            rt.checkpoint().expect("");
            let write = rt.begin_active_write("loaded", 1);
            rt.checkpoint_before_statement().expect("");
            assert_eq!(store.announced_rows_for_test("loaded"), 0);
            drop(write);
        });
    }

    #[test]
    fn b114c_early_handoff_uses_rows_and_payload_after_light_sorted_work() {
        let (_dir, path, rt) = pacing_fixture("b114c_triggers.rdb");
        rt.exec("CREATE TABLE light_pk (id INT PRIMARY KEY, v INT)");
        insert_pacing_rows(&rt, "light_pk", 1, 66_000);
        rt.checkpoint().expect("");
        let store = rt.db().store();
        let hold = store
            .claim_volume_delta_handoff_for_test("light_pk")
            .expect("");
        insert_pacing_rows(&rt, "light_pk", 66_001, 8_400);
        drop(hold);
        store.expire_heavy_sorted_cooldown_for_test();
        store.record_sparse_delta_phases_for_test(5, 10, 5, 0, 1);
        assert!(!store.heavy_sorted_cooldown_active_for_test());
        let before = store.volume_delta_telemetry();
        store.reset_delta_sample_clock_for_test();
        let trigger = store.collection_outgrowing_its_delta().expect("");
        assert_eq!(trigger.collection, "light_pk");
        assert!(!trigger.headroom_critical);
        assert_eq!(
            store.volume_delta_telemetry().trigger_rows_early,
            before.trigger_rows_early + 1
        );
        drop(trigger);
        rt.checkpoint().expect("");

        rt.exec("CREATE TABLE wide_tbl (id INT PRIMARY KEY, body TEXT)");
        exec_batches(
            &rt,
            "INSERT INTO wide_tbl (id, body)",
            1..33_001,
            200,
            |id| format!("({id}, 's')"),
        );
        rt.checkpoint().expect("");
        let hold = store
            .claim_volume_delta_handoff_for_test("wide_tbl")
            .expect("");
        let payload = rand_text(24 * 1024, 1);
        rt.exec("BEGIN");
        exec_batches(
            &rt,
            "INSERT INTO wide_tbl (id, body)",
            33_001..35_201,
            25,
            |id| format!("({id}, '{payload}')"),
        );
        rt.exec("COMMIT");
        drop(hold);
        store.record_recent_first_publication_for_test("wide_tbl");
        let before = store.volume_delta_telemetry();
        store.reset_delta_sample_clock_for_test();
        let trigger = store.collection_outgrowing_its_delta().expect("");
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
