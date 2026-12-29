use super::commit::StoreWalAction;
use super::*;

enum SparseCheckpointValue {
    Cached,
    Wal(super::checkpoint_wal::WalRowReference),
    Verified(Vec<u8>),
    VerifiedPrekeyed {
        key: Vec<u8>,
        value: Vec<u8>,
    },
    VerifiedPreencoded {
        key: Vec<u8>,
        cell: Vec<u8>,
        overflow_proofs: Vec<(u32, [u8; 32])>,
    },
    Projected(Vec<u8>),
}

pub(super) struct PreencodedSparseCell {
    pub(super) cell: Vec<u8>,
    pub(super) overflow_proofs: Vec<(u32, [u8; 32])>,
}

pub(super) enum PreverifiedRowPayload {
    Raw(Vec<u8>),
    Preencoded(PreencodedSparseCell),
}

pub(super) struct PreverifiedSparseRow {
    pub(super) key: Vec<u8>,
    pub(super) payload: PreverifiedRowPayload,
    pub(super) is_insert: bool,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct Declined {
    pub(super) reason: &'static str,
    pub(super) reader: bool,
}

thread_local! {
    static DECLINED: std::cell::Cell<Option<Declined>> = const { std::cell::Cell::new(None) };
    #[cfg(test)]
    pub(super) static BATCH_PAGE_READS: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
}

const READER_PIN_WAIT: std::time::Duration = std::time::Duration::from_millis(50);

pub(super) fn readers_leave(mut pinned: impl FnMut() -> bool) -> bool {
    let deadline = std::time::Instant::now() + READER_PIN_WAIT;
    while pinned() {
        if std::time::Instant::now() >= deadline {
            return false;
        }
        #[cfg(windows)]
        std::thread::yield_now();
        #[cfg(not(windows))]
        std::thread::sleep(std::time::Duration::from_micros(200));
    }
    std::sync::atomic::fence(std::sync::atomic::Ordering::Acquire);
    true
}

pub(super) fn declined<T>(reason: &'static str) -> Result<Option<T>, StoreError> {
    refused(reason);
    Ok(None)
}

pub(super) fn declined_by_reader<T>(reason: &'static str) -> Result<Option<T>, StoreError> {
    refuse(Declined {
        reason,
        reader: true,
    });
    Ok(None)
}

pub(super) fn refused(reason: &'static str) -> bool {
    refuse(Declined {
        reason,
        reader: false,
    })
}

pub(super) fn refuse(declined: Declined) -> bool {
    DECLINED.with(|slot| slot.set(slot.get().or(Some(declined))));
    false
}

pub(super) fn take_declined() -> Option<Declined> {
    DECLINED.with(std::cell::Cell::take)
}

const UNCUT_CHECKPOINTS_MAX: u32 = 3;
const UNCUT_AGE_MAX: std::time::Duration = std::time::Duration::from_secs(15 * 60);
const READER_DEFERRAL_WAL_BYTES_MAX: u64 = 256 * 1024 * 1024;
pub(crate) const DEFERRING_READER_PATIENCE: std::time::Duration = std::time::Duration::from_secs(5);
const DEFERRABLE_READER_WAIT: std::time::Duration = READER_PIN_WAIT;
const DUE_READER_WAIT: std::time::Duration = std::time::Duration::from_secs(1);

#[cfg(test)]
thread_local! {
    static READER_DEFERRAL_WAL_BYTES_MAX_OVERRIDE: std::cell::Cell<u64> =
        const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(crate) fn set_reader_deferral_wal_bytes_max_for_test(bytes: u64) {
    READER_DEFERRAL_WAL_BYTES_MAX_OVERRIDE.with(|max| max.set(bytes));
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum ReaderDeferral {
    #[default]
    Never,
    Allowed,
}

#[derive(Clone, Debug)]
pub(in crate::storage::unified) struct PublicationDeferral {
    pub(super) checkpoints: u32,
    pub(super) since: std::time::Instant,
    pub(super) last: std::time::Instant,
}

impl PublicationDeferral {
    pub(super) fn first() -> Self {
        let now = std::time::Instant::now();
        Self {
            checkpoints: 1,
            since: now,
            last: now,
        }
    }

    pub(super) fn again(&self) -> Self {
        Self {
            checkpoints: self.checkpoints.saturating_add(1),
            since: self.since,
            last: std::time::Instant::now(),
        }
    }
}

const VOLUME_CHECKPOINT_DEFERRAL_BACKOFF: std::time::Duration = std::time::Duration::from_secs(30);

pub(crate) fn volume_checkpoint_deferral_enabled() -> bool {
    #[cfg(test)]
    if let Some(enabled) = VOLUME_DEFERRAL_FOR_TEST.with(std::cell::Cell::get) {
        return enabled;
    }
    let value = std::env::var("RED_CHECKPOINT_DEFER_BY_VOLUME")
        .or_else(|_| std::env::var("REDDB_CHECKPOINT_DEFER_BY_VOLUME"))
        .ok();
    volume_deferral_setting(value.as_deref())
}

pub(crate) fn volume_deferral_setting(value: Option<&str>) -> bool {
    matches!(
        value.map(str::trim).map(str::to_ascii_lowercase).as_deref(),
        Some("1" | "true" | "on" | "yes")
    )
}

#[cfg(test)]
thread_local! {
    static VOLUME_DEFERRAL_FOR_TEST: std::cell::Cell<Option<bool>> =
        const { std::cell::Cell::new(None) };
}

#[cfg(test)]
pub(crate) fn set_volume_deferral_for_test(enabled: Option<bool>) {
    VOLUME_DEFERRAL_FOR_TEST.with(|slot| slot.set(enabled));
}

#[derive(Clone, Copy)]
struct UncutStreak {
    checkpoints: u32,
    since: std::time::Instant,
}

#[derive(Default)]
pub(in crate::storage::unified) struct ReaderDeferrals {
    deferrals_total: std::sync::atomic::AtomicU64,
    forced_total: std::sync::atomic::AtomicU64,
    collections: std::sync::atomic::AtomicU64,
    wal_bytes: std::sync::atomic::AtomicU64,
    uncut: parking_lot::Mutex<Option<UncutStreak>>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CheckpointDeferralStats {
    pub deferrals_total: u64,
    pub forced_publications_total: u64,
    pub deferred_collections: u64,
    pub retained_wal_bytes: u64,
}

const DEFERRABLE_READER_WAIT_TOTAL: std::time::Duration = std::time::Duration::from_millis(500);
const DUE_READER_WAIT_TOTAL: std::time::Duration = std::time::Duration::from_secs(3);

#[derive(Clone, Copy, Debug)]
pub(super) struct ReaderWaits {
    step: std::time::Duration,
    until: std::time::Instant,
}

impl ReaderWaits {
    pub(super) fn new(due: bool) -> Self {
        let total = if due {
            DUE_READER_WAIT_TOTAL
        } else {
            DEFERRABLE_READER_WAIT_TOTAL
        };
        Self {
            step: deferrable_backing_wait(due),
            until: std::time::Instant::now() + total,
        }
    }

    pub(super) fn next(&self) -> std::time::Duration {
        let wait = self.step.min(
            self.until
                .saturating_duration_since(std::time::Instant::now()),
        );
        #[cfg(test)]
        reader_deferral_tests::record_reader_wait(*self, wait);
        wait
    }
}

pub(super) fn deferrable_backing_wait(due: bool) -> std::time::Duration {
    if due {
        DUE_READER_WAIT
    } else {
        DEFERRABLE_READER_WAIT
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct PostingLimits {
    pub(super) entries: usize,
    pub(super) bytes: usize,
}

impl PostingLimits {
    const ENTRY_BYTES: usize = 128;

    pub(super) fn for_memory(limit: Option<u64>) -> Self {
        const MIB: u64 = 1024 * 1024;
        let bytes = (limit.unwrap_or(0) / 32).clamp(16 * MIB, 64 * MIB) as usize;
        Self {
            entries: bytes / Self::ENTRY_BYTES,
            bytes,
        }
    }

    fn rows(self, trees: usize, entry_bytes: usize) -> usize {
        self.entries.min(self.bytes / entry_bytes.max(1)) / trees.max(1)
    }
}

pub(super) fn delta_fits(changed: usize, indexes: usize, limits: PostingLimits) -> bool {
    changed <= crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX
        && changed.saturating_mul(indexes) <= limits.entries
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct DeltaRoom {
    early: usize,
    due: usize,
    writers_wait: usize,
    rows: usize,
}

impl DeltaRoom {
    fn of(rows: usize) -> Self {
        let share = |of_a_full_journal: usize| {
            rows * of_a_full_journal / crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX
        };
        let early = share(OFF_LOCK_DELTA_TRIGGER_ROWS);
        let reserve = crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX
            - DELTA_HANDOFF_HEADROOM_LIMIT;
        let writers_wait = rows.saturating_sub(reserve).max(early);
        Self {
            early,
            due: share(DELTA_CHECKPOINT_ROWS).min(writers_wait),
            writers_wait,
            rows,
        }
    }
}

pub(crate) const MAINTENANCE_ROWS_PER_CHECKPOINT: usize = 2_048;
pub(crate) const MAINTENANCE_PACED_FROM_ROWS: u64 = 32_768;
const STATEMENT_ROWS_RESERVED: usize = 1_024;
pub(crate) const ROWS_NOT_ANNOUNCED: usize = 8;
const MAINTENANCE_ROWS_FLOOR: usize = 256;
const MAINTENANCE_PERIOD_MAX: std::time::Duration = std::time::Duration::from_secs(30 * 60);

pub(crate) const DELTA_CHECKPOINT_ROWS: usize = 12_288;
pub(crate) const OFF_LOCK_DELTA_TRIGGER_ROWS: usize =
    crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX / 2;
pub(crate) const OFF_LOCK_DELTA_TRIGGER_BYTES: usize = 32 * 1024 * 1024;
pub(crate) const OFF_LOCK_DELTA_BYTES_MIN_ROWS: usize =
    super::impl_pages::CHECKPOINT_BATCH_ROWS * 4;
const SHORT_COPY_ROWS: u64 = 2 * MAINTENANCE_PACED_FROM_ROWS;
const COPIED_ROWS_PER_UPDATED_ROW: u64 = 12;
const DELTA_SAMPLE_MS: u64 = 5;
const CHECKPOINT_READER_WAIT_REPORTED_FROM_MS: u64 = 100;
const ROW_REFERENCES_FLOOR_BYTES: usize =
    crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX * 256;
const VOLUME_CHECKPOINT_WARNING_MS: u64 = 30_000;
const VOLUME_WARNING_EVERY_MS: u64 = 60_000;
const HEAVY_SORTED_DELTA_POSTINGS_MS: u64 = 200;
const VOLUME_DELTA_HEAVY_SORTED_COOLDOWN: std::time::Duration = std::time::Duration::from_secs(30);
const FIRST_PUBLICATION_BUSY_BACKOFF_BASE_MS: u64 = 50;
const FIRST_PUBLICATION_BUSY_BACKOFF_MAX_MS: u64 = 500;

pub(crate) const DELTA_HANDOFF_HEADROOM_LIMIT: usize =
    crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX - 2_048;

pub(crate) const FIRST_PUB_DRAIN_THRESHOLD: usize =
    crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX / 2;

pub(crate) const FIRST_PUB_MAX_DRAINED_IDS: usize =
    crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX * 8;

fn revisions_delta(current: &[(u64, u64)], before: &[(u64, u64)]) -> u64 {
    current
        .iter()
        .map(|&(segment, revision)| {
            let prev = before
                .iter()
                .find_map(|&(s, r)| (s == segment).then_some(r))
                .unwrap_or(0);
            revision.saturating_sub(prev)
        })
        .sum()
}

struct ActiveFirstPubStaging {
    staging_thread: std::thread::ThreadId,
    manager: std::sync::Weak<SegmentManager>,
    base_revisions: Vec<(u64, u64)>,
    watermark_revisions: Vec<(u64, u64)>,
    drained_ids: Vec<EntityId>,
    journal_lost: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum VolumeTriggerReason {
    RowsEarly,
    RowsStandard,
    DirtyBytes,
    RefsHandoff,
    RefsCritical,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct VolumeDeltaTelemetry {
    pub handoff_enqueued: u64,
    pub handoff_coalesced: u64,
    pub handoff_inline_fallback: u64,
    pub handoff_headroom_waits: u64,
    pub handoff_headroom_wait_ms_max: u64,
    pub handoff_headroom_wait_ms_total: u64,
    pub pace_skipped_unrelated: u64,
    pub trigger_rows_early: u64,
    pub trigger_rows_standard: u64,
    pub trigger_dirty_bytes: u64,
    pub trigger_refs_handoff: u64,
    pub trigger_refs_critical: u64,
    pub trigger_headroom_critical: u64,
    pub completed: u64,
    pub off_lock_prepared: u64,
    pub off_lock_consumed: u64,
    pub off_lock_catchup_passes: u64,
    pub off_lock_catchup_rows: u64,
    pub off_lock_tail_rows: u64,
    pub off_lock_aborted: u64,
    pub off_lock_overflow_pages_prewritten: u64,
    pub off_lock_overflow_pages_attached: u64,
    pub off_lock_overflow_pages_reclaimed: u64,
    pub checkpoints_total: u64,
    pub lock_hold_ms_last: u64,
    pub lock_hold_ms_max: u64,
    pub lock_hold_ms_total: u64,
    pub wal_sync_ms_last: u64,
    pub collections_ms_last: u64,
    pub catalog_ms_last: u64,
    pub indexes_ms_last: u64,
    pub publication_ms_last: u64,
    pub wal_truncation_ms_last: u64,
    pub bases_ms_last: u64,
    pub sparse_deltas_applied: u64,
    pub sparse_validate_ms_last: u64,
    pub sparse_data_ms_last: u64,
    pub sparse_postings_ms_last: u64,
    pub sparse_posting_bulk_trees: u64,
    pub sparse_posting_sorted_trees: u64,
    pub pub_proofs_ms_last: u64,
    pub pub_catalog_switch_ms_last: u64,
    pub pub_release_ms_last: u64,
}

#[derive(Default)]
enum PrewriteEpochState {
    #[default]
    Idle,
    Streaming {
        epoch: u64,
        cancel_requested: bool,
    },
    Ready {
        epoch: u64,
        page_ids: Vec<u32>,
    },
    Failed {
        epoch: u64,
    },
}

#[derive(Default)]
pub(in crate::storage::unified) struct VolumeDeltaTracker {
    in_flight: std::collections::HashSet<String>,
    announced_rows: HashMap<String, usize>,
    announced_rows_ended: u64,
    next_staging_id: u64,
    staging_first_pubs: HashMap<u64, ActiveFirstPubStaging>,
    prewrite: PrewriteEpochState,
    cur_sparse_validate_ms: u64,
    cur_sparse_data_ms: u64,
    cur_sparse_postings_ms: u64,
    last_heavy_sorted_delta_at: Option<std::time::Instant>,
    long_entries: HashMap<String, usize>,
    telemetry: VolumeDeltaTelemetry,
}

#[derive(Default)]
pub(in crate::storage::unified) struct VolumeDeltaCoordinator {
    in_flight_count: std::sync::atomic::AtomicUsize,
    staging_in_flight_count: std::sync::atomic::AtomicUsize,
    state: parking_lot::Mutex<VolumeDeltaTracker>,
    changed: parking_lot::Condvar,
    #[cfg(test)]
    room_events: parking_lot::Mutex<Vec<String>>,
}

impl VolumeDeltaTelemetry {
    fn note_headroom_wait(&mut self, waited: std::time::Duration) {
        let waited_ms = waited.as_millis() as u64;
        self.handoff_headroom_wait_ms_max = self.handoff_headroom_wait_ms_max.max(waited_ms);
        self.handoff_headroom_wait_ms_total = self
            .handoff_headroom_wait_ms_total
            .saturating_add(waited_ms);
    }
}

impl VolumeDeltaCoordinator {
    #[inline]
    pub(super) fn has_in_flight(&self) -> bool {
        self.in_flight_count
            .load(std::sync::atomic::Ordering::Acquire)
            != 0
    }

    #[inline]
    pub(super) fn has_in_flight_staging(&self) -> bool {
        self.staging_in_flight_count
            .load(std::sync::atomic::Ordering::Acquire)
            != 0
    }

    pub(super) fn in_flight_collections(&self) -> Vec<String> {
        self.state.lock().in_flight.iter().cloned().collect()
    }

    pub(super) fn register_first_pub_staging(
        &self,
        manager: &Arc<SegmentManager>,
        snapshot_revisions: Vec<(u64, u64)>,
    ) -> u64 {
        let mut state = self.state.lock();
        state.next_staging_id = state.next_staging_id.wrapping_add(1).max(1);
        let staging_id = state.next_staging_id;
        state.staging_first_pubs.insert(
            staging_id,
            ActiveFirstPubStaging {
                staging_thread: std::thread::current().id(),
                manager: Arc::downgrade(manager),
                base_revisions: snapshot_revisions.clone(),
                watermark_revisions: snapshot_revisions,
                drained_ids: Vec::new(),
                journal_lost: false,
            },
        );
        self.staging_in_flight_count.store(
            state.staging_first_pubs.len(),
            std::sync::atomic::Ordering::Release,
        );
        staging_id
    }

    pub(super) fn unregister_first_pub_staging(&self, staging_id: u64) {
        let mut state = self.state.lock();
        if state.staging_first_pubs.remove(&staging_id).is_some() {
            self.staging_in_flight_count.store(
                state.staging_first_pubs.len(),
                std::sync::atomic::Ordering::Release,
            );
        }
    }

    fn drain_entry(entry: &mut ActiveFirstPubStaging, min_delta: usize) -> bool {
        if entry.journal_lost {
            return false;
        }
        let Some(manager) = entry.manager.upgrade() else {
            return false;
        };
        let next_revisions = manager.checkpoint_revisions();
        if revisions_delta(&next_revisions, &entry.watermark_revisions) < min_delta as u64 {
            return false;
        }
        let Some(ids) = manager.checkpoint_mutations_since(&entry.watermark_revisions) else {
            entry.journal_lost = true;
            return false;
        };
        if entry.drained_ids.len().saturating_add(ids.len()) > FIRST_PUB_MAX_DRAINED_IDS {
            entry.journal_lost = true;
            return false;
        }
        entry.drained_ids.extend(ids);
        entry.watermark_revisions = next_revisions;
        true
    }

    pub(super) fn try_drain_first_pub_staging(&self) -> u64 {
        let Some(mut state) = self.state.try_lock() else {
            return 0;
        };
        let current_thread = std::thread::current().id();
        let mut drained_count = 0u64;
        for entry in state.staging_first_pubs.values_mut() {
            if entry.staging_thread == current_thread {
                continue;
            }
            if Self::drain_entry(entry, FIRST_PUB_DRAIN_THRESHOLD) {
                drained_count += 1;
            }
        }
        drained_count
    }

    pub(super) fn drain_first_pub_staging_for(&self, staging_id: u64, min_delta: usize) -> bool {
        let mut state = self.state.lock();
        let Some(entry) = state.staging_first_pubs.get_mut(&staging_id) else {
            return false;
        };
        Self::drain_entry(entry, min_delta)
    }

    pub(super) fn collect_first_pub_mutations(
        &self,
        staging_id: u64,
        expected_base_revisions: &[(u64, u64)],
        manager: &Arc<SegmentManager>,
    ) -> Option<(Vec<EntityId>, bool)> {
        let state = self.state.lock();
        let entry = state.staging_first_pubs.get(&staging_id)?;
        if entry.journal_lost || entry.base_revisions.as_slice() != expected_base_revisions {
            return None;
        }
        let tail = manager.checkpoint_mutations_since(&entry.watermark_revisions)?;
        if entry.drained_ids.len().saturating_add(tail.len()) > FIRST_PUB_MAX_DRAINED_IDS {
            return None;
        }
        let used_drain = !entry.drained_ids.is_empty();
        if !used_drain {
            return Some((tail, false));
        }
        let mut combined = Vec::with_capacity(entry.drained_ids.len() + tail.len());
        combined.extend_from_slice(&entry.drained_ids);
        combined.extend(tail);
        Some((combined, true))
    }

    pub(super) fn reset_first_pub_staging_to(
        &self,
        staging_id: u64,
        next_revisions: Vec<(u64, u64)>,
    ) {
        let mut state = self.state.lock();
        if let Some(entry) = state.staging_first_pubs.get_mut(&staging_id) {
            entry.drained_ids.clear();
            entry.base_revisions = next_revisions.clone();
            entry.watermark_revisions = next_revisions;
            entry.journal_lost = false;
        }
    }

    fn announced_rows_ended(&self) -> u64 {
        self.state.lock().announced_rows_ended
    }

    fn announce_rows(
        self: &Arc<Self>,
        collection: &str,
        rows: usize,
        room: usize,
        ended: u64,
    ) -> Result<AnnouncedRows, NoRoom> {
        let mut state = self.state.lock();
        let others = state.announced_rows.get(collection).copied().unwrap_or(0);
        let since = usize::try_from(state.announced_rows_ended - ended).unwrap_or(usize::MAX);
        if rows > room {
            return Err(NoRoom::ForChanges);
        }
        if others.saturating_add(since) > room - rows {
            return Err(if since > 0 {
                NoRoom::CountAgain
            } else {
                NoRoom::ForAnnounced
            });
        }
        if let Some(announced) = state.announced_rows.get_mut(collection) {
            *announced += rows;
        } else {
            state.announced_rows.insert(collection.to_owned(), rows);
        }
        Ok(AnnouncedRows {
            coordinator: Arc::clone(self),
            collection: collection.to_owned(),
            rows,
        })
    }

    fn take_back_announced_rows(&self, collection: &str, rows: usize) {
        let mut state = self.state.lock();
        if let Some(announced) = state.announced_rows.get_mut(collection) {
            *announced = announced.saturating_sub(rows);
            if *announced == 0 {
                state.announced_rows.remove(collection);
            }
        }
        state.announced_rows_ended += rows as u64;
        drop(state);
        self.changed.notify_all();
    }

    fn wait_for_announced_rows(&self, collection: &str, ended: u64, max_wait: std::time::Duration) {
        let mut state = self.state.lock();
        let in_flight = state.in_flight.contains(collection);
        state.telemetry.handoff_headroom_waits += 1;
        let started = std::time::Instant::now();
        let deadline = started + max_wait;
        while state.announced_rows_ended == ended
            && state.in_flight.contains(collection) == in_flight
            && !self.changed.wait_until(&mut state, deadline).timed_out()
        {}
        state.telemetry.note_headroom_wait(started.elapsed());
    }

    pub(super) fn try_claim(&self, collection: &str) -> bool {
        let mut state = self.state.lock();
        if state.in_flight.contains(collection) {
            state.telemetry.handoff_coalesced += 1;
            return false;
        }
        state.in_flight.insert(collection.to_owned());
        self.in_flight_count
            .store(state.in_flight.len(), std::sync::atomic::Ordering::Release);
        state.telemetry.handoff_enqueued += 1;
        true
    }

    pub(super) fn is_in_flight(&self, collection: &str) -> bool {
        if !self.has_in_flight() {
            return false;
        }
        self.state.lock().in_flight.contains(collection)
    }

    pub(super) fn note_entry_bytes(&self, collection: &str, entry_bytes: Option<usize>) {
        let Some(bytes) = entry_bytes else {
            return;
        };
        let mut state = self.state.lock();
        if bytes > PostingLimits::ENTRY_BYTES {
            state.long_entries.insert(collection.to_owned(), bytes);
        } else {
            state.long_entries.remove(collection);
        }
    }

    fn entry_bytes(&self, collection: &str) -> usize {
        let state = self.state.lock();
        let long = state.long_entries.get(collection).copied();
        long.unwrap_or(PostingLimits::ENTRY_BYTES)
    }

    pub(super) fn note_coalesced(&self) {
        self.state.lock().telemetry.handoff_coalesced += 1;
    }

    pub(super) fn note_inline_fallback(&self) {
        self.state.lock().telemetry.handoff_inline_fallback += 1;
    }

    pub(super) fn note_off_lock_prepared(&self) {
        self.state.lock().telemetry.off_lock_prepared += 1;
    }

    pub(super) fn note_off_lock_catchup(&self, added_rows: usize) {
        let mut state = self.state.lock();
        state.telemetry.off_lock_catchup_passes += 1;
        state.telemetry.off_lock_catchup_rows = state
            .telemetry
            .off_lock_catchup_rows
            .saturating_add(added_rows as u64);
    }

    pub(super) fn note_off_lock_consumed(&self, tail_rows: usize) {
        let mut state = self.state.lock();
        state.telemetry.off_lock_consumed += 1;
        state.telemetry.off_lock_tail_rows = state
            .telemetry
            .off_lock_tail_rows
            .saturating_add(tail_rows as u64);
    }

    pub(super) fn note_off_lock_aborted(&self) {
        self.state.lock().telemetry.off_lock_aborted += 1;
    }

    pub(super) fn note_off_lock_overflow_prewritten(&self, pages: usize) {
        let mut state = self.state.lock();
        state.telemetry.off_lock_overflow_pages_prewritten = state
            .telemetry
            .off_lock_overflow_pages_prewritten
            .saturating_add(pages as u64);
    }

    pub(super) fn note_off_lock_overflow_attached(&self, pages: usize) {
        let mut state = self.state.lock();
        state.telemetry.off_lock_overflow_pages_attached = state
            .telemetry
            .off_lock_overflow_pages_attached
            .saturating_add(pages as u64);
    }

    pub(super) fn note_off_lock_overflow_reclaimed(&self, pages: usize) {
        let mut state = self.state.lock();
        state.telemetry.off_lock_overflow_pages_reclaimed = state
            .telemetry
            .off_lock_overflow_pages_reclaimed
            .saturating_add(pages as u64);
    }

    pub(super) fn is_prewrite_idle(&self) -> bool {
        matches!(self.state.lock().prewrite, PrewriteEpochState::Idle)
    }

    pub(super) fn begin_prewrite_streaming(&self, epoch: u64) -> bool {
        let mut state = self.state.lock();
        if !matches!(state.prewrite, PrewriteEpochState::Idle) {
            return false;
        }
        state.prewrite = PrewriteEpochState::Streaming {
            epoch,
            cancel_requested: false,
        };
        true
    }

    pub(super) fn is_prewrite_cancel_requested(&self, epoch: u64) -> bool {
        !matches!(
            self.state.lock().prewrite,
            PrewriteEpochState::Streaming {
                epoch: active,
                cancel_requested: false,
            } if active == epoch
        )
    }

    pub(super) fn finish_prewrite_streaming(&self, epoch: u64, page_ids: Vec<u32>) {
        let mut state = self.state.lock();
        if matches!(state.prewrite, PrewriteEpochState::Streaming { epoch: active, .. } if active == epoch)
        {
            state.prewrite = PrewriteEpochState::Ready { epoch, page_ids };
            self.changed.notify_all();
        }
    }

    pub(super) fn fail_prewrite_streaming(&self, epoch: u64) {
        let mut state = self.state.lock();
        if matches!(state.prewrite, PrewriteEpochState::Streaming { epoch: active, .. } if active == epoch)
        {
            state.prewrite = PrewriteEpochState::Failed { epoch };
            self.changed.notify_all();
        }
    }

    pub(super) fn take_ready_prewrite_waiting(
        &self,
    ) -> Result<Option<(u64, Vec<u32>)>, StoreError> {
        let mut state = self.state.lock();
        loop {
            match &mut state.prewrite {
                PrewriteEpochState::Streaming {
                    cancel_requested, ..
                } => {
                    *cancel_requested = true;
                    self.changed.wait(&mut state);
                }
                PrewriteEpochState::Idle => return Ok(None),
                PrewriteEpochState::Ready { .. } => {
                    let PrewriteEpochState::Ready { epoch, page_ids } =
                        std::mem::replace(&mut state.prewrite, PrewriteEpochState::Idle)
                    else {
                        unreachable!();
                    };
                    return Ok(Some((epoch, page_ids)));
                }
                PrewriteEpochState::Failed { epoch } => {
                    return Err(StoreError::Io(std::io::Error::other(format!(
                        "off-lock overflow prewrite epoch {epoch} failed; recovery required"
                    ))));
                }
            }
        }
    }

    pub(super) fn begin_checkpoint_phase_accum(&self) {
        let mut state = self.state.lock();
        state.cur_sparse_validate_ms = 0;
        state.cur_sparse_data_ms = 0;
        state.cur_sparse_postings_ms = 0;
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn record_checkpoint_phases(
        &self,
        held_ms: u64,
        wal_sync_ms: u64,
        collections_ms: u64,
        catalog_ms: u64,
        indexes_ms: u64,
        publication_ms: u64,
        wal_truncation_ms: u64,
        bases_ms: u64,
    ) {
        let mut state = self.state.lock();
        let sv = state.cur_sparse_validate_ms;
        let sd = state.cur_sparse_data_ms;
        let sp = state.cur_sparse_postings_ms;
        let t = &mut state.telemetry;
        t.checkpoints_total = t.checkpoints_total.saturating_add(1);
        t.lock_hold_ms_last = held_ms;
        t.lock_hold_ms_max = t.lock_hold_ms_max.max(held_ms);
        t.lock_hold_ms_total = t.lock_hold_ms_total.saturating_add(held_ms);
        t.wal_sync_ms_last = wal_sync_ms;
        t.collections_ms_last = collections_ms;
        t.catalog_ms_last = catalog_ms;
        t.indexes_ms_last = indexes_ms;
        t.publication_ms_last = publication_ms;
        t.wal_truncation_ms_last = wal_truncation_ms;
        t.bases_ms_last = bases_ms;
        t.sparse_validate_ms_last = sv;
        t.sparse_data_ms_last = sd;
        t.sparse_postings_ms_last = sp;
    }

    pub(super) fn record_publication_phases(
        &self,
        proofs_ms: u64,
        catalog_switch_ms: u64,
        release_ms: u64,
    ) {
        let mut state = self.state.lock();
        let t = &mut state.telemetry;
        t.pub_proofs_ms_last = proofs_ms;
        t.pub_catalog_switch_ms_last = catalog_switch_ms;
        t.pub_release_ms_last = release_ms;
    }

    pub(super) fn record_sparse_delta_phases(
        &self,
        validate_ms: u64,
        data_ms: u64,
        postings_ms: u64,
        bulk_trees: u64,
        sorted_trees: u64,
    ) {
        let mut state = self.state.lock();
        state.cur_sparse_validate_ms = state.cur_sparse_validate_ms.saturating_add(validate_ms);
        state.cur_sparse_data_ms = state.cur_sparse_data_ms.saturating_add(data_ms);
        state.cur_sparse_postings_ms = state.cur_sparse_postings_ms.saturating_add(postings_ms);
        let t = &mut state.telemetry;
        t.sparse_deltas_applied = t.sparse_deltas_applied.saturating_add(1);
        t.sparse_posting_bulk_trees = t.sparse_posting_bulk_trees.saturating_add(bulk_trees);
        t.sparse_posting_sorted_trees = t.sparse_posting_sorted_trees.saturating_add(sorted_trees);
        if sorted_trees > 0 && postings_ms >= HEAVY_SORTED_DELTA_POSTINGS_MS {
            state.last_heavy_sorted_delta_at = Some(std::time::Instant::now());
        }
    }

    pub(super) fn heavy_sorted_cooldown_active(&self) -> bool {
        self.state
            .lock()
            .last_heavy_sorted_delta_at
            .is_some_and(|at| at.elapsed() < VOLUME_DELTA_HEAVY_SORTED_COOLDOWN)
    }

    fn record_trigger_reason(&self, reason: VolumeTriggerReason, headroom_critical: bool) {
        let mut state = self.state.lock();
        let t = &mut state.telemetry;
        match reason {
            VolumeTriggerReason::RowsEarly => {
                t.trigger_rows_early = t.trigger_rows_early.saturating_add(1);
            }
            VolumeTriggerReason::RowsStandard => {
                t.trigger_rows_standard = t.trigger_rows_standard.saturating_add(1);
            }
            VolumeTriggerReason::DirtyBytes => {
                t.trigger_dirty_bytes = t.trigger_dirty_bytes.saturating_add(1);
            }
            VolumeTriggerReason::RefsHandoff => {
                t.trigger_refs_handoff = t.trigger_refs_handoff.saturating_add(1);
            }
            VolumeTriggerReason::RefsCritical => {
                t.trigger_refs_critical = t.trigger_refs_critical.saturating_add(1);
            }
        }
        if headroom_critical {
            t.trigger_headroom_critical = t.trigger_headroom_critical.saturating_add(1);
        }
    }

    pub(super) fn note_pace_skipped_unrelated(&self) {
        let mut state = self.state.lock();
        state.telemetry.pace_skipped_unrelated =
            state.telemetry.pace_skipped_unrelated.saturating_add(1);
    }

    pub(super) fn release(&self, collection: &str, completed: bool) {
        let mut state = self.state.lock();
        state.in_flight.remove(collection);
        self.in_flight_count
            .store(state.in_flight.len(), std::sync::atomic::Ordering::Release);
        if completed {
            state.telemetry.completed += 1;
        }
        self.changed.notify_all();
    }

    pub(crate) fn wait_while_in_flight(&self, collection: &str, max_wait: std::time::Duration) {
        let mut state = self.state.lock();
        if !state.in_flight.contains(collection) {
            return;
        }
        state.telemetry.handoff_headroom_waits += 1;
        let started = std::time::Instant::now();
        let deadline = started + max_wait;
        while state.in_flight.contains(collection) {
            let Some(remaining) = deadline.checked_duration_since(std::time::Instant::now()) else {
                break;
            };
            if remaining.is_zero() {
                break;
            }
            if self.changed.wait_for(&mut state, remaining).timed_out() {
                break;
            }
        }
        state.telemetry.note_headroom_wait(started.elapsed());
    }

    pub(crate) fn telemetry(&self) -> VolumeDeltaTelemetry {
        self.state.lock().telemetry
    }
}

thread_local! {
    static ANNOUNCED_ROWS: std::cell::RefCell<Option<AnnouncedRows>> =
        const { std::cell::RefCell::new(None) };
}

pub(crate) struct SavedPoint(Option<(Vec<(u64, u64)>, Option<Arc<Vec<EntityId>>>)>);

impl PartialEq for SavedPoint {
    fn eq(&self, other: &Self) -> bool {
        match (&self.0, &other.0) {
            (Some((segments, rows)), Some((others, other_rows))) => {
                segments == others
                    && match (rows, other_rows) {
                        (Some(rows), Some(others)) => Arc::ptr_eq(rows, others),
                        (rows, others) => rows.is_none() && others.is_none(),
                    }
            }
            (saved, other) => saved.is_none() && other.is_none(),
        }
    }
}

enum NoRoom {
    ForChanges,
    ForAnnounced,
    CountAgain,
}

struct AnnouncedRows {
    coordinator: Arc<VolumeDeltaCoordinator>,
    collection: String,
    rows: usize,
}

impl Drop for AnnouncedRows {
    fn drop(&mut self) {
        if self.rows > 0 {
            self.coordinator
                .take_back_announced_rows(&self.collection, self.rows);
        }
    }
}

pub(crate) struct AnnouncedRowsScope(Option<AnnouncedRows>);

impl AnnouncedRowsScope {
    pub(crate) fn enter() -> Self {
        Self(ANNOUNCED_ROWS.with(|slot| slot.borrow_mut().take()))
    }

    pub(crate) fn inside_one_with_rows(&self) -> bool {
        self.0.as_ref().is_some_and(|announced| announced.rows > 0)
    }
}

impl Drop for AnnouncedRowsScope {
    fn drop(&mut self) {
        let ended =
            ANNOUNCED_ROWS.with(|slot| std::mem::replace(&mut *slot.borrow_mut(), self.0.take()));
        drop(ended);
    }
}

pub(crate) struct VolumeDeltaHandoff {
    store: Arc<UnifiedStore>,
    pub collection: String,
    completed: bool,
}

impl VolumeDeltaHandoff {
    pub(crate) fn mark_completed(&mut self) {
        self.completed = true;
    }
}

impl Drop for VolumeDeltaHandoff {
    fn drop(&mut self) {
        self.store
            .volume_deltas
            .release(&self.collection, self.completed);
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct FirstPublicationTelemetry {
    pub asked: u64,
    pub busy: u64,
    pub installed: u64,
    pub handoff_enqueued: u64,
    pub handoff_coalesced: u64,
    pub handoff_inline_fallback: u64,
    pub watermark_drains: u64,
    pub outer_lock_wait_us_max: u64,
    pub outer_lock_hold_us_max: u64,
    pub outer_lock_hold_us_total: u64,
}

#[derive(Debug, Default)]
struct FirstPublicationState {
    attempts: u8,
    last_attempt_ms: u64,
    busy_misses: u32,
    next_retry_after_ms: u64,
    in_flight_claims: u32,
}

#[derive(Debug, Default)]
pub(in crate::storage::unified) struct FirstPublicationTracker {
    collections: HashMap<String, FirstPublicationState>,
    telemetry: FirstPublicationTelemetry,
}

impl FirstPublicationTracker {
    fn busy_backoff_ms(busy_misses: u32) -> u64 {
        let shift = busy_misses.saturating_sub(1).min(4);
        FIRST_PUBLICATION_BUSY_BACKOFF_BASE_MS
            .saturating_mul(1u64 << shift)
            .min(FIRST_PUBLICATION_BUSY_BACKOFF_MAX_MS)
    }

    fn try_claim(&mut self, collection: &str, now_ms: u64) -> Option<(u8, u32)> {
        let state = self.collections.entry(collection.to_owned()).or_default();
        if state.in_flight_claims > 0 {
            self.telemetry.handoff_coalesced += 1;
            return None;
        }
        if state.attempts >= 2
            || (state.attempts > 0
                && now_ms.saturating_sub(state.last_attempt_ms) < VOLUME_CHECKPOINT_WARNING_MS)
            || now_ms < state.next_retry_after_ms
        {
            return None;
        }
        state.in_flight_claims = 1;
        self.telemetry.asked += 1;
        Some((state.attempts, state.busy_misses))
    }

    fn note_busy(&mut self, collection: &str, now_ms: u64) -> (u32, u64) {
        let state = self.collections.entry(collection.to_owned()).or_default();
        state.in_flight_claims = state.in_flight_claims.saturating_sub(1);
        state.busy_misses = state.busy_misses.saturating_add(1);
        let backoff_ms = Self::busy_backoff_ms(state.busy_misses);
        state.next_retry_after_ms = now_ms.saturating_add(backoff_ms);
        self.telemetry.busy += 1;
        (state.busy_misses, backoff_ms)
    }

    fn note_started(&mut self, collection: &str, now_ms: u64) -> u8 {
        let state = self.collections.entry(collection.to_owned()).or_default();
        state.attempts = state.attempts.saturating_add(1);
        state.last_attempt_ms = now_ms;
        state.busy_misses = 0;
        state.next_retry_after_ms = 0;
        state.attempts
    }

    fn note_finished(&mut self, collection: &str, installed: bool) -> FirstPublicationTelemetry {
        if let Some(state) = self.collections.get_mut(collection) {
            state.in_flight_claims = state.in_flight_claims.saturating_sub(1);
        }
        if installed {
            self.telemetry.installed += 1;
        }
        self.telemetry
    }

    fn acquire_staging_claim(&mut self, collection: &str) {
        let state = self.collections.entry(collection.to_owned()).or_default();
        state.in_flight_claims = state.in_flight_claims.saturating_add(1);
    }

    fn release_staging_claim(&mut self, collection: &str) {
        if let Some(state) = self.collections.get_mut(collection) {
            state.in_flight_claims = state.in_flight_claims.saturating_sub(1);
        }
    }

    fn recently_first_published(&self, collection: &str, now_ms: u64, window_ms: u64) -> bool {
        self.collections.get(collection).is_some_and(|state| {
            state.attempts > 0 && now_ms.saturating_sub(state.last_attempt_ms) < window_ms
        })
    }

    fn record_lock_timings(&mut self, wait_us: u64, hold_us: u64) {
        self.telemetry.outer_lock_wait_us_max = self.telemetry.outer_lock_wait_us_max.max(wait_us);
        self.telemetry.outer_lock_hold_us_max = self.telemetry.outer_lock_hold_us_max.max(hold_us);
        self.telemetry.outer_lock_hold_us_total = self
            .telemetry
            .outer_lock_hold_us_total
            .saturating_add(hold_us);
    }
}

pub(super) struct StagingFirstPublicationGuard {
    tracker: Arc<parking_lot::Mutex<FirstPublicationTracker>>,
    coordinator: Arc<VolumeDeltaCoordinator>,
    collection: String,
    staging_id: u64,
}

impl StagingFirstPublicationGuard {
    pub(super) fn drain_if_needed(&self) {
        if self
            .coordinator
            .drain_first_pub_staging_for(self.staging_id, FIRST_PUB_DRAIN_THRESHOLD / 2)
        {
            self.tracker.lock().telemetry.watermark_drains += 1;
        }
    }

    pub(super) fn collect_mutations(
        &self,
        expected_base_revisions: &[(u64, u64)],
        manager: &Arc<SegmentManager>,
    ) -> Option<(Vec<EntityId>, bool)> {
        self.coordinator.collect_first_pub_mutations(
            self.staging_id,
            expected_base_revisions,
            manager,
        )
    }

    pub(super) fn reset_to_revisions(&self, next_revisions: &[(u64, u64)]) {
        self.coordinator
            .reset_first_pub_staging_to(self.staging_id, next_revisions.to_vec());
    }
}

impl Drop for StagingFirstPublicationGuard {
    fn drop(&mut self) {
        self.coordinator
            .unregister_first_pub_staging(self.staging_id);
        self.tracker.lock().release_staging_claim(&self.collection);
    }
}

pub(crate) struct FirstPublicationHandoff {
    store: Arc<UnifiedStore>,
    pub collection: String,
    started: bool,
}

impl FirstPublicationHandoff {
    pub(crate) fn mark_started(&mut self) {
        if self.started {
            return;
        }
        self.started = true;
        let now = crate::utils::now_unix_millis();
        let attempt = self
            .store
            .first_publications
            .lock()
            .note_started(&self.collection, now);
        tracing::debug!(
            target: "reddb::checkpoint",
            collection = %self.collection,
            attempt,
            "first_publication_handoff_started: off-lock worker beginning initial paged backing"
        );
    }
}

impl Drop for FirstPublicationHandoff {
    fn drop(&mut self) {
        if !self.started {
            let now = crate::utils::now_unix_millis();
            let (busy_misses, retry_in_ms) = self
                .store
                .first_publications
                .lock()
                .note_busy(&self.collection, now);
            tracing::debug!(
                target: "reddb::checkpoint",
                collection = %self.collection,
                busy_misses,
                retry_in_ms,
                "first_publication_handoff_deferred: released unstarted off-lock claim"
            );
            return;
        }
        let installed = self
            .store
            .get_collection(&self.collection)
            .is_some_and(|manager| manager.backing_root_page().unwrap_or(0) != 0);
        let telemetry = self
            .store
            .first_publications
            .lock()
            .note_finished(&self.collection, installed);
        tracing::info!(
            target: "reddb::checkpoint",
            collection = %self.collection,
            installed,
            asked = telemetry.asked,
            busy = telemetry.busy,
            installed_total = telemetry.installed,
            handoff_enqueued = telemetry.handoff_enqueued,
            handoff_coalesced = telemetry.handoff_coalesced,
            handoff_inline_fallback = telemetry.handoff_inline_fallback,
            outer_lock_wait_us_max = telemetry.outer_lock_wait_us_max,
            outer_lock_hold_us_max = telemetry.outer_lock_hold_us_max,
            outer_lock_hold_us_total = telemetry.outer_lock_hold_us_total,
            "first_publication_handoff_finished"
        );
    }
}

pub(crate) struct VolumeCheckpointTrigger<'a> {
    store: &'a UnifiedStore,
    pub collection: String,
    pub first_publication: bool,
    pub pending_rows: usize,
    pub headroom_critical: bool,
    started: bool,
    handed_off: bool,
}

impl VolumeCheckpointTrigger<'_> {
    pub(crate) fn into_handoff(
        mut self,
        store: Arc<UnifiedStore>,
    ) -> Option<FirstPublicationHandoff> {
        if !self.first_publication || self.started || self.handed_off {
            return None;
        }
        self.handed_off = true;
        let collection = std::mem::take(&mut self.collection);
        Some(FirstPublicationHandoff {
            store,
            collection,
            started: false,
        })
    }

    pub(crate) fn try_into_volume_delta_handoff(
        mut self,
        store: Arc<UnifiedStore>,
    ) -> Result<VolumeDeltaHandoff, Self> {
        if self.first_publication || self.started || self.handed_off {
            return Err(self);
        }
        if !store.volume_deltas.try_claim(&self.collection) {
            return Err(self);
        }
        self.handed_off = true;
        let collection = std::mem::take(&mut self.collection);
        Ok(VolumeDeltaHandoff {
            store,
            collection,
            completed: false,
        })
    }

    pub(crate) fn mark_started(&mut self) {
        if !self.first_publication || self.started || self.handed_off {
            return;
        }
        self.started = true;
        let now = crate::utils::now_unix_millis();
        let attempt = self
            .store
            .first_publications
            .lock()
            .note_started(&self.collection, now);
        tracing::debug!(
            collection = %self.collection,
            attempt,
            "first_publication_started: acquired vault_publication_lock for initial paged backing"
        );
    }
}

impl Drop for VolumeCheckpointTrigger<'_> {
    fn drop(&mut self) {
        if !self.first_publication || self.handed_off {
            return;
        }
        if !self.started {
            let now = crate::utils::now_unix_millis();
            let (busy_misses, retry_in_ms) = self
                .store
                .first_publications
                .lock()
                .note_busy(&self.collection, now);
            tracing::debug!(
                collection = %self.collection,
                busy_misses,
                retry_in_ms,
                "first_publication_busy: vault_publication_lock held, backing off without 30s lockout"
            );
            return;
        }
        let installed = self
            .store
            .get_collection(&self.collection)
            .is_some_and(|manager| manager.backing_root_page().unwrap_or(0) != 0);
        let telemetry = self
            .store
            .first_publications
            .lock()
            .note_finished(&self.collection, installed);
        tracing::debug!(
            collection = %self.collection,
            installed,
            asked = telemetry.asked,
            busy = telemetry.busy,
            installed_total = telemetry.installed,
            handoff_enqueued = telemetry.handoff_enqueued,
            handoff_coalesced = telemetry.handoff_coalesced,
            handoff_inline_fallback = telemetry.handoff_inline_fallback,
            outer_lock_wait_us_max = telemetry.outer_lock_wait_us_max,
            outer_lock_hold_us_max = telemetry.outer_lock_hold_us_max,
            outer_lock_hold_us_total = telemetry.outer_lock_hold_us_total,
            "first_publication_finished"
        );
    }
}

pub(in crate::storage::unified) struct MaintenanceSpend {
    since: std::time::Instant,
    rows: usize,
    mutations: u64,
    reported: bool,
    pending: Option<PendingRows>,
}

impl MaintenanceSpend {
    fn new() -> Self {
        Self {
            since: std::time::Instant::now(),
            rows: 0,
            mutations: 0,
            reported: false,
            pending: None,
        }
    }
}

#[cfg(test)]
thread_local! {
    static PENDING_ROW_COUNTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

struct PendingRows {
    segments: Vec<(u64, u64)>,
    deferred: Arc<Vec<EntityId>>,
    mutations: u64,
    removed: usize,
    rows: Option<usize>,
}

impl UnifiedStore {
    pub(super) fn posting_limits(&self) -> PostingLimits {
        PostingLimits::for_memory(self.config.resident_memory_bytes_max)
    }

    fn delta_room(&self, collection: &str) -> DeltaRoom {
        let trees = self
            .key_indices
            .read()
            .get(collection)
            .map_or(1, |keys| keys.secondary.len() + usize::from(keys.indexed));
        let entry_bytes = self.volume_deltas.entry_bytes(collection);
        DeltaRoom::of(self.posting_limits().rows(trees, entry_bytes).clamp(
            super::impl_pages::CHECKPOINT_BATCH_ROWS,
            crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX,
        ))
    }

    pub(crate) fn maintenance_allowance(&self, collection: &str) -> usize {
        self.maintenance_allowance_up_to(collection, usize::MAX)
    }

    pub(crate) fn maintenance_allowance_up_to(&self, collection: &str, wanted: usize) -> usize {
        if self.pager.is_none() {
            return usize::MAX;
        }
        let collection = Self::canonical_collection(collection);
        let Some(manager) = self.get_collection(collection) else {
            return usize::MAX;
        };
        if manager.count() as u64 <= MAINTENANCE_PACED_FROM_ROWS {
            return usize::MAX;
        }
        if self.volume_deltas.is_in_flight(collection) {
            return 0;
        }
        let mut all = self.maintenance_spent.lock();
        let period = all
            .entry(collection.to_string())
            .or_insert_with(MaintenanceSpend::new);
        let Some(mut pending) =
            self.checkpoint_pending_rows_at_most(collection, &manager, &mut period.pending, false)
        else {
            return usize::MAX;
        };
        if period.since.elapsed() >= MAINTENANCE_PERIOD_MAX {
            period.since = std::time::Instant::now();
            period.rows = 0;
            period.reported = false;
        }
        let spent = period.rows;
        let by_statements = self
            .checkpoint_mutations(collection, &manager)
            .saturating_sub(period.mutations);
        let following = usize::try_from(by_statements)
            .unwrap_or(usize::MAX)
            .saturating_sub(spent);
        let room = self.delta_room(collection);
        let share = |pending: usize| {
            let delta = room
                .rows
                .saturating_sub(STATEMENT_ROWS_RESERVED)
                .saturating_sub(pending);
            MAINTENANCE_ROWS_PER_CHECKPOINT
                .saturating_sub(spent)
                .max(following.min(room.due.saturating_sub(pending)))
                .min(delta)
                .max(MAINTENANCE_ROWS_FLOOR.saturating_sub(spent))
        };
        if share(pending) < wanted.min(share(0)) {
            let Some(counted) = self.checkpoint_pending_rows_at_most(
                collection,
                &manager,
                &mut period.pending,
                true,
            ) else {
                return usize::MAX;
            };
            pending = counted;
        }
        let allowance = share(pending).min(wanted);
        if allowance == 0 && !period.reported {
            period.reported = true;
            tracing::info!(
                target: "reddb::maintenance",
                collection,
                rows = period.rows,
                "maintenance waits for the next checkpoint"
            );
        }
        allowance
    }

    pub(crate) fn collection_outgrowing_its_delta(&self) -> Option<VolumeCheckpointTrigger<'_>> {
        self.outgrowing_collection(None)
    }

    pub(crate) fn collection_without_room(
        &self,
        collection: &str,
    ) -> Option<VolumeCheckpointTrigger<'_>> {
        self.outgrowing_collection(Some(Self::canonical_collection(collection)))
    }

    fn outgrowing_collection(
        &self,
        without_room: Option<&str>,
    ) -> Option<VolumeCheckpointTrigger<'_>> {
        use std::sync::atomic::Ordering;
        self.pager.as_ref()?;
        let now = crate::utils::now_unix_millis();
        let last = self.delta_sampled_ms.load(Ordering::Relaxed);
        if without_room.is_none()
            && (now.saturating_sub(last) < DELTA_SAMPLE_MS
                || self
                    .delta_sampled_ms
                    .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
                    .is_err())
        {
            return None;
        }
        let large: Vec<(String, Arc<SegmentManager>)> = self
            .resident
            .collections
            .read()
            .iter()
            .filter(|(name, _)| without_room.is_none_or(|one| one == name.as_str()))
            .filter(|(_, manager)| manager.count() as u64 > MAINTENANCE_PACED_FROM_ROWS)
            .map(|(name, manager)| (name.clone(), Arc::clone(manager)))
            .collect();
        if large.is_empty() {
            return None;
        }
        let ref_bytes = self
            .checkpoint_durable_rows
            .read()
            .references
            .memory_bytes();
        let ref_limit = self.row_references_limit();
        let references_handoff_due = ref_bytes >= (ref_limit / 32) * 21;
        let references_critical = ref_bytes >= (ref_limit / 4) * 3;
        let wal_bytes = self.wal_bytes();
        let wal_deferral_half = self.reader_deferral_wal_bytes_max() / 2;
        let segment_bytes = self.segment_memory_bytes();
        let heavy_sorted_cooldown = self.volume_deltas.heavy_sorted_cooldown_active();
        let recently_deferred: std::collections::HashSet<String> = self
            .checkpoint_versions
            .read()
            .iter()
            .filter(|(_, version)| {
                version
                    .publication_deferral
                    .as_ref()
                    .is_some_and(|deferral| {
                        deferral.last.elapsed() < VOLUME_CHECKPOINT_DEFERRAL_BACKOFF
                    })
            })
            .map(|(name, _)| name.clone())
            .collect();
        large.into_iter().find_map(|(name, manager)| {
            if recently_deferred.contains(name.as_str()) {
                return None;
            }
            if self.config.resident_memory_bytes_max.is_some()
                && manager.backing_root_page().unwrap_or(0) == 0
            {
                return self
                    .first_publication_due(&name, now)
                    .then(|| VolumeCheckpointTrigger {
                        store: self,
                        collection: name,
                        first_publication: true,
                        pending_rows: 0,
                        headroom_critical: false,
                        started: false,
                        handed_off: false,
                    });
            }
            let maintained = self
                .maintenance_spent
                .lock()
                .get(&name)
                .map_or(0, |period| period.rows);
            let mutations = self
                .checkpoint_mutations(&name, &manager)
                .saturating_add(maintained as u64);
            let resident_limit = self.config.resident_memory_bytes_max;
            let server_off_lock_headroom =
                resident_limit.is_some_and(|limit| limit > 512 * 1024 * 1024);
            let count = manager.count() as u64;
            let room = self.delta_room(&name);
            let dirty_bytes_handoff_due = server_off_lock_headroom
                && mutations >= OFF_LOCK_DELTA_BYTES_MIN_ROWS as u64
                && self
                    .checkpoint_durable_rows
                    .read()
                    .dirty_bytes_by_collection
                    .get(&name)
                    .is_some_and(|&bytes| bytes >= OFF_LOCK_DELTA_TRIGGER_BYTES as u64);
            let ample_server_headroom = server_off_lock_headroom
                && !references_handoff_due
                && !dirty_bytes_handoff_due
                && mutations < room.writers_wait as u64
                && wal_bytes < wal_deferral_half
                && resident_limit.is_some_and(|limit| segment_bytes < limit / 4);
            if ample_server_headroom && without_room.is_none() {
                if heavy_sorted_cooldown {
                    return None;
                }
                if count <= SHORT_COPY_ROWS
                    && self.first_publications.lock().recently_first_published(
                        &name,
                        now,
                        VOLUME_CHECKPOINT_WARNING_MS,
                    )
                {
                    return None;
                }
            }
            let (due, trigger_reason) = if references_critical {
                (
                    super::impl_pages::CHECKPOINT_BATCH_ROWS,
                    VolumeTriggerReason::RefsCritical,
                )
            } else if references_handoff_due {
                (
                    super::impl_pages::CHECKPOINT_BATCH_ROWS,
                    VolumeTriggerReason::RefsHandoff,
                )
            } else if dirty_bytes_handoff_due {
                (
                    OFF_LOCK_DELTA_BYTES_MIN_ROWS,
                    VolumeTriggerReason::DirtyBytes,
                )
            } else if server_off_lock_headroom && !heavy_sorted_cooldown {
                (room.early, VolumeTriggerReason::RowsEarly)
            } else {
                (room.due, VolumeTriggerReason::RowsStandard)
            };
            let due = if without_room.is_some() {
                due.min(super::impl_pages::CHECKPOINT_BATCH_ROWS)
            } else {
                due
            };
            if mutations < due as u64 {
                return None;
            }
            let in_flight = self.volume_deltas.is_in_flight(&name);
            let threshold = if in_flight && !references_critical {
                room.writers_wait
            } else {
                due
            };
            if (in_flight && mutations < room.writers_wait as u64)
                || self
                    .checkpoint_row_bound(&name, &manager)
                    .is_some_and(|rows| rows < threshold)
            {
                if in_flight {
                    self.volume_deltas.note_coalesced();
                }
                return None;
            }
            let pending_rows = {
                let mut all = self.maintenance_spent.lock();
                let last = &mut all
                    .entry(name.clone())
                    .or_insert_with(MaintenanceSpend::new)
                    .pending;
                let mut at_most =
                    |exact| self.checkpoint_pending_rows_at_most(&name, &manager, last, exact);
                if at_most(false)? < due {
                    return None;
                }
                at_most(true).filter(|&rows| rows >= due)?
            };
            if !manager.backing_is_free() {
                return None;
            }
            let headroom_critical = references_critical || pending_rows >= room.writers_wait;
            if self.volume_deltas.is_in_flight(&name) && !headroom_critical {
                self.volume_deltas.note_coalesced();
                return None;
            }
            self.volume_deltas
                .record_trigger_reason(trigger_reason, headroom_critical);
            Some(VolumeCheckpointTrigger {
                store: self,
                collection: name,
                first_publication: false,
                pending_rows,
                headroom_critical,
                started: false,
                handed_off: false,
            })
        })
    }

    pub(crate) fn await_readers_of_changed_collections(
        &self,
        patience: std::time::Duration,
    ) -> Option<String> {
        if self.pager.is_none() || self.config.resident_memory_bytes_max.is_none() {
            return None;
        }
        let changed: Vec<(String, Arc<SegmentManager>)> = self
            .resident
            .collections
            .read()
            .iter()
            .filter(|(name, manager)| {
                manager.count() as u64 > MAINTENANCE_PACED_FROM_ROWS
                    && self.checkpoint_mutations(name, manager) > 0
            })
            .map(|(name, manager)| (name.clone(), Arc::clone(manager)))
            .collect();
        let started = std::time::Instant::now();
        loop {
            let Some((read, _)) = changed
                .iter()
                .find(|(_, manager)| !manager.backing_is_free())
            else {
                let waited_ms = started.elapsed().as_millis() as u64;
                if waited_ms >= CHECKPOINT_READER_WAIT_REPORTED_FROM_MS {
                    tracing::info!(
                        waited_ms,
                        "checkpoint waited for scans to end before holding writers"
                    );
                }
                return None;
            };
            if started.elapsed() >= patience {
                tracing::info!(
                    collection = %read,
                    waited_ms = started.elapsed().as_millis() as u64,
                    "checkpoint begins while a scan still holds a collection"
                );
                return Some(read.clone());
            }
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
    }

    pub(crate) fn chunks_checkpoint_by_volume(&self, collection: &str, rows: usize) -> bool {
        if self.pager.is_none() || self.config.resident_memory_bytes_max.is_none() {
            return false;
        }
        let Some(manager) = self.get_collection(collection) else {
            return false;
        };
        let stored = manager.count() as u64;
        stored > SHORT_COPY_ROWS
            || (stored > MAINTENANCE_PACED_FROM_ROWS
                && (rows as u64).saturating_mul(COPIED_ROWS_PER_UPDATED_ROW) <= stored)
    }

    fn first_publication_due(&self, collection: &str, now: u64) -> bool {
        let Some((prior_attempts, prior_busy)) =
            self.first_publications.lock().try_claim(collection, now)
        else {
            return false;
        };
        tracing::debug!(
            collection,
            prior_attempts,
            prior_busy,
            "first_publication_due: claiming initial paged backing publication"
        );
        true
    }

    pub(super) fn claim_staging_first_publication(
        &self,
        collection: &str,
        manager: &Arc<SegmentManager>,
        snapshot_revisions: Vec<(u64, u64)>,
    ) -> StagingFirstPublicationGuard {
        self.first_publications
            .lock()
            .acquire_staging_claim(collection);
        let staging_id = self
            .volume_deltas
            .register_first_pub_staging(manager, snapshot_revisions);
        StagingFirstPublicationGuard {
            tracker: Arc::clone(&self.first_publications),
            coordinator: Arc::clone(&self.volume_deltas),
            collection: collection.to_owned(),
            staging_id,
        }
    }

    pub(crate) fn first_publication_telemetry(&self) -> FirstPublicationTelemetry {
        self.first_publications.lock().telemetry
    }

    pub(crate) fn note_first_publication_handoff_enqueued(&self) {
        self.first_publications.lock().telemetry.handoff_enqueued += 1;
    }

    pub(crate) fn note_first_publication_inline_fallback(&self) {
        self.first_publications
            .lock()
            .telemetry
            .handoff_inline_fallback += 1;
    }

    pub(crate) fn volume_delta_telemetry(&self) -> VolumeDeltaTelemetry {
        self.volume_deltas.telemetry()
    }

    pub(crate) fn note_volume_delta_inline_fallback(&self) {
        self.volume_deltas.note_inline_fallback();
    }

    pub(crate) fn wait_for_in_flight_volume_delta(
        &self,
        collection: &str,
        max_wait: std::time::Duration,
    ) {
        self.volume_deltas
            .wait_while_in_flight(collection, max_wait);
    }

    pub(crate) fn is_volume_delta_in_flight(&self, collection: &str) -> bool {
        self.volume_deltas.is_in_flight(collection)
    }

    pub(crate) fn claim_delta_for_maintenance(
        self: &Arc<Self>,
        collection: &str,
    ) -> Option<VolumeDeltaHandoff> {
        let manager = self.get_collection(collection)?;
        let deferred = self
            .checkpoint_versions
            .read()
            .get(collection)
            .and_then(|version| version.publication_deferral.as_ref())
            .is_some_and(|deferral| deferral.last.elapsed() < VOLUME_CHECKPOINT_DEFERRAL_BACKOFF);
        if deferred
            || !manager.backing_is_free()
            || self.volume_deltas.heavy_sorted_cooldown_active()
            || !self.volume_deltas.try_claim(collection)
        {
            return None;
        }
        Some(VolumeDeltaHandoff {
            store: Arc::clone(self),
            collection: collection.to_owned(),
            completed: false,
        })
    }

    #[cfg(test)]
    pub(crate) fn claim_volume_delta_handoff_for_test(
        self: &Arc<Self>,
        collection: &str,
    ) -> Option<VolumeDeltaHandoff> {
        if !self.volume_deltas.try_claim(collection) {
            return None;
        }
        Some(VolumeDeltaHandoff {
            store: Arc::clone(self),
            collection: collection.to_owned(),
            completed: false,
        })
    }

    #[cfg(test)]
    pub(crate) fn record_sparse_delta_phases_for_test(
        &self,
        validate_ms: u64,
        data_ms: u64,
        postings_ms: u64,
        bulk_trees: u64,
        sorted_trees: u64,
    ) {
        self.volume_deltas.record_sparse_delta_phases(
            validate_ms,
            data_ms,
            postings_ms,
            bulk_trees,
            sorted_trees,
        );
    }

    #[cfg(test)]
    pub(crate) fn reset_delta_sample_clock_for_test(&self) {
        self.delta_sampled_ms
            .store(0, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(crate) fn record_recent_first_publication_for_test(&self, collection: &str) {
        let now = crate::utils::now_unix_millis();
        self.first_publications.lock().note_started(collection, now);
    }

    #[cfg(test)]
    pub(crate) fn expire_heavy_sorted_cooldown_for_test(&self) {
        self.volume_deltas.state.lock().last_heavy_sorted_delta_at =
            std::time::Instant::now().checked_sub(VOLUME_DELTA_HEAVY_SORTED_COOLDOWN);
    }

    #[cfg(test)]
    pub(crate) fn heavy_sorted_cooldown_active_for_test(&self) -> bool {
        self.volume_deltas.heavy_sorted_cooldown_active()
    }

    pub(crate) fn note_volume_delta_pace_skipped_unrelated(&self) {
        self.volume_deltas.note_pace_skipped_unrelated();
    }

    pub(crate) fn admit_rows(
        &self,
        collection: &str,
        rows: usize,
        max_wait: std::time::Duration,
    ) -> bool {
        if rows <= ROWS_NOT_ANNOUNCED || ANNOUNCED_ROWS.with(|slot| slot.borrow().is_some()) {
            return true;
        }
        let collection = Self::canonical_collection(collection);
        let Some(manager) = self.get_collection(collection) else {
            return true;
        };
        if manager.count() as u64 <= MAINTENANCE_PACED_FROM_ROWS {
            return true;
        }
        let started = std::time::Instant::now();
        loop {
            let ended = self.volume_deltas.announced_rows_ended();
            let limit = self.announced_rows_limit(collection);
            let room = self
                .rows_of_next_delta(collection, &manager)
                .map(|changed| limit.saturating_sub(changed));
            let rows = rows.min(limit / 2);
            let refused = match self.volume_deltas.announce_rows(
                collection,
                rows,
                room.unwrap_or(usize::MAX),
                ended,
            ) {
                Ok(announced) => {
                    ANNOUNCED_ROWS.with(|slot| *slot.borrow_mut() = Some(announced));
                    #[cfg(test)]
                    if let Some(room) = room {
                        self.note_room_event(collection, &format!("has room {room} for {rows}"));
                    }
                    return true;
                }
                Err(refused) => refused,
            };
            let left = max_wait.saturating_sub(started.elapsed());
            if left.is_zero() {
                return false;
            }
            match refused {
                NoRoom::CountAgain => {}
                NoRoom::ForAnnounced => {
                    self.volume_deltas
                        .wait_for_announced_rows(collection, ended, left);
                }
                NoRoom::ForChanges if self.volume_deltas.is_in_flight(collection) => {
                    self.volume_deltas.wait_while_in_flight(collection, left);
                }
                NoRoom::ForChanges => return false,
            }
        }
    }

    pub(crate) fn announce_rows_without_room(&self, collection: &str, rows: usize) {
        if ANNOUNCED_ROWS.with(|slot| slot.borrow().is_some()) {
            return;
        }
        let collection = Self::canonical_collection(collection);
        let rows = rows.min(self.announced_rows_limit(collection) / 2);
        let ended = self.volume_deltas.announced_rows_ended();
        if let Ok(announced) = self
            .volume_deltas
            .announce_rows(collection, rows, usize::MAX, ended)
        {
            ANNOUNCED_ROWS.with(|slot| *slot.borrow_mut() = Some(announced));
        }
    }

    fn announced_rows_limit(&self, collection: &str) -> usize {
        let room = self.delta_room(collection);
        room.rows
            .saturating_sub(STATEMENT_ROWS_RESERVED)
            .max(room.writers_wait)
    }

    pub(crate) fn checkpoint_makes_room(&self, collection: &str, saved: &SavedPoint) -> bool {
        let collection = Self::canonical_collection(collection);
        self.volume_deltas.is_in_flight(collection) || self.saved_point(collection) != *saved
    }

    #[cfg(test)]
    pub(crate) fn note_room_event(&self, collection: &str, what: &str) {
        let collection = Self::canonical_collection(collection);
        let manager = self.get_collection(collection).expect("collection");
        let event = format!(
            "{:?} {what}: {} mutations, bound {:?}, {} announced, checkpoint in flight {}, base free {}, saved {:?}, now {:?}",
            std::thread::current().id(),
            self.checkpoint_mutations(collection, &manager),
            self.checkpoint_row_bound(collection, &manager),
            self.announced_rows_for_test(collection),
            self.volume_deltas.is_in_flight(collection),
            manager.backing_is_free(),
            self.saved_point(collection)
                .0
                .map(|(segments, rows)| (segments, rows.map(|rows| Arc::as_ptr(&rows)))),
            manager.checkpoint_revisions(),
        );
        self.volume_deltas.room_events.lock().push(event);
    }

    #[cfg(test)]
    pub(crate) fn room_events_for_test(&self) -> Vec<String> {
        self.volume_deltas.room_events.lock().clone()
    }

    pub(crate) fn saved_point(&self, collection: &str) -> SavedPoint {
        let versions = self.checkpoint_versions.read();
        SavedPoint(
            versions
                .get(Self::canonical_collection(collection))
                .map(|saved| (saved.segments.clone(), saved.deferred_rows.clone())),
        )
    }

    fn rows_of_next_delta(&self, collection: &str, manager: &Arc<SegmentManager>) -> Option<usize> {
        if manager.backing_root_page().unwrap_or(0) == 0 {
            return None;
        }
        if let Some(rows) = self.checkpoint_row_bound(collection, manager) {
            return Some(rows);
        }
        usize::try_from(self.checkpoint_mutations(collection, manager))
            .ok()
            .filter(|&rows| rows <= crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX)
    }

    pub(super) fn announced_rows_arrived(&self, collection: &str, rows: usize) {
        ANNOUNCED_ROWS.with(|slot| {
            if let Some(announced) = slot.borrow_mut().as_mut().filter(|announced| {
                announced.rows > 0
                    && announced.collection == collection
                    && Arc::ptr_eq(&announced.coordinator, &self.volume_deltas)
            }) {
                let arrived = rows.min(announced.rows);
                announced.rows -= arrived;
                self.volume_deltas
                    .take_back_announced_rows(collection, arrived);
            }
        });
    }

    #[cfg(test)]
    pub(crate) fn announced_rows_for_test(&self, collection: &str) -> usize {
        let state = self.volume_deltas.state.lock();
        state.announced_rows.get(collection).copied().unwrap_or(0)
    }

    #[cfg(test)]
    pub(crate) fn next_checkpoint_is_a_delta_for_test(&self, collection: &str) -> bool {
        let manager = self.get_collection(collection).expect("collection");
        loop {
            let before = self.saved_point(collection);
            if self.checkpoint_pending_rows(collection, &manager).is_some() {
                return true;
            }
            if self.saved_point(collection) == before {
                return false;
            }
        }
    }

    pub(crate) fn pace_in_flight_volume_deltas(
        &self,
        touches: impl Fn(&str) -> bool,
        max_wait: std::time::Duration,
    ) {
        if self.volume_deltas.has_in_flight() {
            for name in self.volume_deltas.in_flight_collections() {
                if !touches(&name) {
                    self.volume_deltas.note_pace_skipped_unrelated();
                    continue;
                }
                let Some(manager) = self.get_collection(&name) else {
                    continue;
                };
                let writers_wait = self.delta_room(&name).writers_wait;
                if self.checkpoint_mutations(&name, &manager) >= writers_wait as u64
                    && (self
                        .checkpoint_durable_rows
                        .read()
                        .references
                        .memory_bytes()
                        >= (self.row_references_limit() / 4) * 3
                        || self
                            .checkpoint_row_bound(&name, &manager)
                            .is_none_or(|rows| rows >= writers_wait))
                {
                    self.volume_deltas.wait_while_in_flight(&name, max_wait);
                }
            }
        }
        if self.volume_deltas.has_in_flight_staging() {
            let drained = self.volume_deltas.try_drain_first_pub_staging();
            if drained > 0 {
                self.first_publications.lock().telemetry.watermark_drains += drained;
            }
        }
    }

    pub(crate) fn record_publication_lock_timings(&self, wait_us: u64, hold_us: u64) {
        self.first_publications
            .lock()
            .record_lock_timings(wait_us, hold_us);
    }

    fn checkpoint_row_bound(&self, name: &str, manager: &Arc<SegmentManager>) -> Option<usize> {
        let (segments, deferred) = {
            let versions = self.checkpoint_versions.read();
            let previous = versions.get(name)?;
            if !previous.manager.ptr_eq(&Arc::downgrade(manager)) {
                return None;
            }
            (
                previous.segments.clone(),
                previous.deferred_rows.as_ref()?.len(),
            )
        };
        Some(
            manager
                .checkpoint_row_bound(&segments)?
                .saturating_add(deferred),
        )
    }

    fn checkpoint_mutations(&self, collection: &str, manager: &Arc<SegmentManager>) -> u64 {
        let before: HashMap<u64, u64> = {
            let versions = self.checkpoint_versions.read();
            let Some(previous) = versions.get(collection) else {
                return 0;
            };
            previous.segments.iter().copied().collect()
        };
        manager
            .checkpoint_revisions()
            .into_iter()
            .map(|(segment, revision)| {
                revision.saturating_sub(before.get(&segment).copied().unwrap_or(0))
            })
            .sum()
    }

    pub(crate) fn mutations_since_checkpoint(&self, collection: &str) -> u64 {
        let collection = Self::canonical_collection(collection);
        self.get_collection(collection)
            .map_or(0, |manager| self.checkpoint_mutations(collection, &manager))
    }

    pub(crate) fn note_volume_checkpoint(&self) -> Option<u64> {
        use std::sync::atomic::Ordering;
        let now = crate::utils::now_unix_millis();
        let previous = self.volume_checkpoint_ms.swap(now, Ordering::Relaxed);
        let apart = now.saturating_sub(previous);
        if previous == 0 || apart >= VOLUME_CHECKPOINT_WARNING_MS {
            return None;
        }
        let warned = self.volume_warned_ms.load(Ordering::Relaxed);
        if now.saturating_sub(warned) < VOLUME_WARNING_EVERY_MS {
            return None;
        }
        self.volume_warned_ms.store(now, Ordering::Relaxed);
        Some(apart / 1_000)
    }

    pub(crate) fn charge_maintenance(&self, collection: &str, rows: usize, before: u64) {
        if rows == 0 || self.pager.is_none() {
            return;
        }
        let collection = Self::canonical_collection(collection);
        let mutations = self
            .mutations_since_checkpoint(collection)
            .saturating_sub(before);
        let mut all = self.maintenance_spent.lock();
        let period = all
            .entry(collection.to_string())
            .or_insert_with(MaintenanceSpend::new);
        period.rows = period.rows.saturating_add(rows);
        period.mutations = period.mutations.saturating_add(mutations);
    }

    fn checkpoint_pending_rows_at_most(
        &self,
        collection: &str,
        manager: &Arc<SegmentManager>,
        last: &mut Option<PendingRows>,
        exact: bool,
    ) -> Option<usize> {
        let mutations = self.checkpoint_mutations(collection, manager);
        let removed = manager.backing_removed_count();
        let (segments, deferred) = {
            let versions = self.checkpoint_versions.read();
            let previous = versions.get(collection)?;
            let deferred = previous.deferred_rows.as_ref()?;
            if !previous.manager.ptr_eq(&Arc::downgrade(manager)) {
                return None;
            }
            if let Some(last) = last.as_ref().filter(|last| {
                last.segments == previous.segments && Arc::ptr_eq(&last.deferred, deferred)
            }) {
                let rows = last.rows?;
                let since = usize::try_from(mutations.saturating_sub(last.mutations))
                    .unwrap_or(usize::MAX)
                    .saturating_add(removed.saturating_sub(last.removed));
                if since == 0 || !exact {
                    return Some(rows.saturating_add(since));
                }
            }
            (previous.segments.clone(), Arc::clone(deferred))
        };
        let rows = self.checkpoint_pending_rows(collection, manager);
        *last = Some(PendingRows {
            segments,
            deferred,
            mutations,
            removed,
            rows,
        });
        rows
    }

    fn checkpoint_pending_rows(
        &self,
        collection: &str,
        manager: &Arc<SegmentManager>,
    ) -> Option<usize> {
        let (segments, deferred) = {
            let versions = self.checkpoint_versions.read();
            let previous = versions.get(collection)?;
            if !previous.manager.ptr_eq(&Arc::downgrade(manager)) {
                return None;
            }
            (
                previous.segments.clone(),
                Arc::clone(previous.deferred_rows.as_ref()?),
            )
        };
        #[cfg(test)]
        PENDING_ROW_COUNTS.with(|counts| counts.set(counts.get() + 1));
        let mut rows: std::collections::HashSet<EntityId> = manager
            .checkpoint_mutations_since(&segments)?
            .into_iter()
            .collect();
        rows.extend(deferred.iter().copied());
        rows.extend(manager.backing_removed_rows());
        Some(rows.len())
    }
}

impl super::commit::DeferredStoreWalActions {
    pub(crate) fn touched_collections(&self, out: &mut Vec<String>) {
        let mut push_unique = |name: &str| {
            if !out.iter().any(|existing| existing == name) {
                out.push(name.to_owned());
            }
        };
        for action in &self.actions {
            match action {
                StoreWalAction::CreateCollection { name }
                | StoreWalAction::DropCollection { name }
                | StoreWalAction::UpsertEntityRecord {
                    collection: name, ..
                }
                | StoreWalAction::DeleteEntityRecord {
                    collection: name, ..
                }
                | StoreWalAction::BulkUpsertEntityRecords {
                    collection: name, ..
                }
                | StoreWalAction::RefreshCollection {
                    collection: name, ..
                }
                | StoreWalAction::BulkStampXmax {
                    collection: name, ..
                }
                | StoreWalAction::BulkDeleteEntityRecords {
                    collection: name, ..
                } => push_unique(name),
                StoreWalAction::SetAuxMetadata { .. } => {}
            }
        }
    }
}

#[derive(Default)]
pub(super) struct DurableRows {
    rows: HashMap<(String, EntityId), Vec<u8>>,
    bytes: usize,
    collection_rows: HashMap<String, usize>,
    dirty_bytes_by_collection: HashMap<String, u64>,
    references: super::checkpoint_wal::WalRowReferences,
}

impl DurableRows {
    pub(super) fn record_dirty_bytes(&mut self, collection: &str, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let entry = self
            .dirty_bytes_by_collection
            .entry(collection.to_owned())
            .or_insert(0);
        *entry = entry.saturating_add(bytes);
    }

    pub(super) fn has_cached_rows(&self) -> bool {
        !self.rows.is_empty()
    }

    pub(super) fn get_cached_row(&self, collection: &str, id: EntityId) -> Option<&Vec<u8>> {
        self.rows.get(&(collection.to_owned(), id))
    }

    pub(super) fn get_reference(
        &self,
        collection: &str,
        id: EntityId,
    ) -> Option<super::checkpoint_wal::WalRowReference> {
        self.references.get(collection, id)
    }

    pub(super) fn memory_bytes(&self) -> usize {
        self.bytes + self.references.memory_bytes()
    }

    fn bytes_after_insert(&self, key: &(String, EntityId), capacity: usize) -> usize {
        let previous = self.rows.get(key);
        self.bytes
            .saturating_sub(previous.map_or(0, Vec::capacity))
            .saturating_add(capacity)
            .saturating_add(if previous.is_none() {
                key.0.len() + 128
            } else {
                0
            })
            .saturating_add(if self.collection_rows.contains_key(&key.0) {
                0
            } else {
                key.0.len() + 128
            })
    }

    fn forget_collection(&mut self, collection: &str) {
        if self.collection_rows.remove(collection).is_none() {
            return;
        }
        let mut reclaimed = collection.len() + 128;
        self.rows.retain(|(name, _), record| {
            if name != collection {
                return true;
            }
            reclaimed += record.capacity() + name.len() + 128;
            false
        });
        self.rows.shrink_to_fit();
        self.collection_rows.shrink_to_fit();
        self.bytes = self.bytes.saturating_sub(reclaimed);
    }

    fn remember(&mut self, collection: &str, record: Vec<u8>, limit: usize) {
        let frame = match reddb_file::decode_native_entity_record_frame(&record) {
            Ok(frame) => frame,
            Err(_) => return,
        };
        let entity = frame.map_or(record.as_slice(), |frame| frame.entity);
        let Ok(Some(id)) = super::checkpoint_wal::table_row_id(entity) else {
            return;
        };
        let key = (collection.to_owned(), id);
        let standalone_bytes = record
            .capacity()
            .saturating_add(2 * (collection.len() + 128));
        if standalone_bytes > limit {
            return;
        }
        if !self.rows.contains_key(&key)
            && self.collection_rows.get(collection).copied().unwrap_or(0) == 1024
        {
            self.forget_collection(collection);
        }
        let mut bytes = self.bytes_after_insert(&key, record.capacity());
        if bytes > limit {
            self.forget_collection(collection);
            bytes = self.bytes_after_insert(&key, record.capacity());
            if bytes > limit {
                let references = std::mem::take(&mut self.references);
                let dirty_bytes_by_collection = std::mem::take(&mut self.dirty_bytes_by_collection);
                *self = Self {
                    dirty_bytes_by_collection,
                    references,
                    ..Self::default()
                };
                bytes = standalone_bytes;
            }
        }
        if self.rows.insert(key, record).is_none() {
            *self
                .collection_rows
                .entry(collection.to_owned())
                .or_default() += 1;
        }
        self.bytes = bytes;
    }

    fn remember_preparsed(&mut self, collection: &str, id: EntityId, record: &[u8], limit: usize) {
        let standalone_bytes = record.len().saturating_add(2 * (collection.len() + 128));
        if standalone_bytes > limit {
            return;
        }
        let key = (collection.to_owned(), id);
        if !self.rows.contains_key(&key)
            && self.collection_rows.get(collection).copied().unwrap_or(0) == 1024
        {
            self.forget_collection(collection);
        }
        let owned = record.to_vec();
        let cap = owned.capacity();
        let standalone_cap = cap.saturating_add(2 * (collection.len() + 128));
        if standalone_cap > limit {
            return;
        }
        let mut bytes = self.bytes_after_insert(&key, cap);
        if bytes > limit {
            self.forget_collection(collection);
            bytes = self.bytes_after_insert(&key, cap);
            if bytes > limit {
                let references = std::mem::take(&mut self.references);
                let dirty_bytes_by_collection = std::mem::take(&mut self.dirty_bytes_by_collection);
                *self = Self {
                    dirty_bytes_by_collection,
                    references,
                    ..Self::default()
                };
                bytes = standalone_cap;
            }
        }
        if self.rows.insert(key, owned).is_none() {
            *self
                .collection_rows
                .entry(collection.to_owned())
                .or_default() += 1;
        }
        self.bytes = bytes;
    }
}

fn without_excluded_deletions(
    entity: &UnifiedEntity,
    excluded: &std::collections::HashSet<u64>,
) -> Option<UnifiedEntity> {
    let on_branch = entity.branch_version().is_some_and(|branch| {
        branch
            .deletions
            .iter()
            .any(|(_, xid)| excluded.contains(xid))
    });
    let on_main = excluded.contains(&entity.xmax);
    (on_main || on_branch).then(|| {
        let mut normalized = entity.clone();
        if on_main {
            normalized.xmax = 0;
        }
        normalized.retain_branch_deletions(|xid| !excluded.contains(&xid));
        normalized
    })
}

impl UnifiedStore {
    pub(super) fn delta_not_ready(
        &self,
        collection: &str,
        manager: &SegmentManager,
        changed: &[EntityId],
        excluded: &std::collections::HashSet<u64>,
        pending: &std::collections::HashSet<EntityId>,
        has_deferred: bool,
    ) -> Option<&'static str> {
        let indexes = self
            .key_indices
            .read()
            .get(collection)
            .map_or(0, |keys| keys.secondary.len());
        if !delta_fits(changed.len(), indexes, self.posting_limits()) {
            return Some("more changed rows than a delta takes");
        }
        if !self
            .btree_indices
            .read()
            .get(collection)
            .is_some_and(|tree| tree.has_page_proofs() && tree.root_page_id() != 0)
        {
            return Some("no published tree to apply a delta to");
        }
        let points = changed.iter().find_map(|&id| {
            manager.get_with(id, |entity| {
                matches!(&entity.data, EntityData::TimeSeries(_))
            })
        });
        if points == Some(true) {
            let max = manager
                .backing_source()
                .and_then(|base| base.max_entity_id())
                .map(|id| id.raw());
            if has_deferred
                || manager.backing_removed_count() != 0
                || changed.iter().any(|&id| {
                    pending.contains(&id)
                        || manager.get_with(id, |entity| {
                            super::checkpoint_cold_append::can_append_point(entity, max, excluded)
                        }) != Some(true)
                })
            {
                return Some("point changes are not an append above the published IDs");
            }
        }
        let mut key = (collection.to_owned(), EntityId::new(0));
        let mut without_proof = |rows: &[EntityId], excluded: &std::collections::HashSet<u64>| {
            let retained = self.checkpoint_durable_rows.read();
            rows.iter()
                .copied()
                .filter(|&id| {
                    key.1 = id;
                    !retained.rows.contains_key(&key)
                        && retained.references.get(collection, id).is_none()
                        && manager
                            .get_with(id, |row| row.xmin == 0 || !excluded.contains(&row.xmin))
                            .unwrap_or(false)
                })
                .collect::<Vec<_>>()
        };
        let missing = without_proof(changed, &Default::default());
        if missing.is_empty() {
            return None;
        }

        let excluded = self
            .snapshot_manager
            .get()
            .map(|snapshots| snapshots.checkpoint_excluded_state().1)
            .unwrap_or_default();
        let missing = without_proof(&missing, &excluded);
        (!self.published_as_they_are(collection, manager, &missing, &excluded))
            .then_some("a changed row has no retained WAL record")
    }

    fn published_as_they_are(
        &self,
        collection: &str,
        manager: &SegmentManager,
        rows: &[EntityId],
        excluded: &std::collections::HashSet<u64>,
    ) -> bool {
        if rows.is_empty() {
            return true;
        }
        let Some(tree) = self.btree_indices.read().get(collection).cloned() else {
            return false;
        };
        let dense_rows = self.dense_checkpoint_rows(collection);
        let mut published = tree.sorted_probe();
        rows.iter().all(|&id| {
            let metadata = manager.get_metadata(id);
            let image = manager.get_with(id, |entity| {
                let normalized = without_excluded_deletions(entity, excluded);
                serialize_paged_entity_record_with_compression(
                    normalized.as_ref().unwrap_or(entity),
                    metadata.as_ref(),
                    self.format_version(),
                    dense_rows.as_ref().and_then(|select| select(entity)),
                )
            });
            image.is_none_or(|image| {
                published
                    .get(&id.raw().to_be_bytes(), usize::MAX)
                    .is_ok_and(|existing| existing.as_ref() == Some(&image))
            })
        })
    }

    pub(crate) fn checkpoint_delta_progress(
        &self,
        threshold: usize,
        wal_limit: Option<u64>,
    ) -> Option<(usize, u64)> {
        let rows = self
            .checkpoint_durable_rows
            .try_read()?
            .references
            .row_count();
        let required_bytes = if rows < threshold { wal_limit? } else { 0 };
        let wal = self.wal_bytes();
        if wal < required_bytes {
            return None;
        }
        if self.checkpoint_versions.read().values().any(|v| {
            v.publication_deferral
                .as_ref()
                .is_some_and(|d| d.last.elapsed() < VOLUME_CHECKPOINT_DEFERRAL_BACKOFF)
        }) {
            return None;
        }
        Some((rows, wal))
    }

    fn checkpoint_rows_budget(&self) -> usize {
        let slots = self
            .config
            .page_cache_slots
            .unwrap_or_else(|| crate::storage::engine::PagerConfig::default().cache_size);
        (slots.saturating_mul(crate::storage::engine::PAGE_SIZE) / 32)
            .clamp(16 * 1024, 8 * 1024 * 1024)
    }

    fn row_references_limit(&self) -> usize {
        (self.checkpoint_rows_budget() / 2).max(ROW_REFERENCES_FLOOR_BYTES)
    }

    pub(super) fn remember_replayed_rows(
        &self,
        references: super::checkpoint_wal::CheckpointWalBatch,
    ) {
        if self.pager.is_none() || self.commit.is_none() {
            return;
        }
        let limit = self.row_references_limit();
        self.checkpoint_durable_rows
            .write()
            .references
            .remember(references, limit);
    }

    pub(super) fn carry_replayed_rows_past_tail_cut(&self, generation: u64) {
        self.checkpoint_durable_rows
            .write()
            .references
            .carry_past_tail_cut(generation);
    }

    pub(super) fn remember_checkpoint_rows(
        &self,
        actions: Vec<StoreWalAction>,
        references: super::checkpoint_wal::CheckpointWalBatch,
    ) {
        if self.pager.is_none() || self.commit.is_none() {
            return;
        }
        let limit = self.checkpoint_rows_budget();
        let confirms_removals =
            self.config.resident_memory_bytes_max.is_some() && !self.is_read_only();
        let mut removed: Vec<(String, EntityId)> = Vec::new();
        let total_records: usize = actions
            .iter()
            .map(|a| match a {
                StoreWalAction::UpsertEntityRecord { .. } => 1,
                StoreWalAction::BulkUpsertEntityRecords { records, .. } => records.len(),
                _ => 0,
            })
            .sum();
        let skip_row_retention =
            total_records > crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX;
        {
            let mut retained = self.checkpoint_durable_rows.write();
            retained
                .references
                .remember(references, self.row_references_limit());
            let limit = limit / 2;
            for action in actions {
                match action {
                    StoreWalAction::UpsertEntityRecord { collection, record } => {
                        retained.record_dirty_bytes(&collection, record.len() as u64);
                        if !skip_row_retention {
                            retained.remember(&collection, record, limit);
                        }
                    }
                    StoreWalAction::BulkUpsertEntityRecords {
                        collection,
                        records,
                    } => {
                        let batch_bytes: u64 =
                            records.iter().map(|record| record.len() as u64).sum();
                        retained.record_dirty_bytes(&collection, batch_bytes);
                        if !skip_row_retention {
                            for record in records {
                                retained.remember(&collection, record, limit);
                            }
                        }
                    }
                    StoreWalAction::DeleteEntityRecord {
                        collection,
                        entity_id,
                    } if confirms_removals => removed.push((collection, EntityId::new(entity_id))),
                    StoreWalAction::BulkDeleteEntityRecords {
                        collection,
                        entity_ids,
                    } if confirms_removals => {
                        for entity_id in entity_ids {
                            removed.push((collection.clone(), EntityId::new(entity_id)));
                        }
                    }
                    _ => {}
                }
            }
        }
        removed.sort_unstable_by(|left, right| left.0.cmp(&right.0));
        for removals in removed.chunk_by(|left, right| left.0 == right.0) {
            if let Some(manager) = self.get_collection(&removals[0].0) {
                let ids: Vec<EntityId> = removals.iter().map(|(_, id)| *id).collect();
                manager.confirm_logged_removals(&ids);
            }
        }
    }

    pub(super) fn remember_precomputed_checkpoint_rows(
        &self,
        collection: &str,
        action_bytes: &[u8],
        row_refs: &[super::checkpoint_wal::PrecomputedWalRowRef],
        references: super::checkpoint_wal::CheckpointWalBatch,
    ) {
        if self.pager.is_none() || self.commit.is_none() {
            return;
        }
        let limit = self.checkpoint_rows_budget() / 2;
        let skip_row_retention =
            row_refs.len() > crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX;
        let mut retained = self.checkpoint_durable_rows.write();
        retained.record_dirty_bytes(collection, action_bytes.len() as u64);
        let retained_all_refs = retained
            .references
            .remember(references, self.row_references_limit());
        if !skip_row_retention && !retained_all_refs {
            for row in row_refs {
                let end = row.offset + row.length as usize;
                if let Some(slice) = action_bytes.get(row.offset..end) {
                    retained.remember_preparsed(collection, row.entity_id, slice, limit);
                }
            }
        }
    }

    pub(crate) fn checkpoint_deferred_rows(
        &self,
    ) -> crate::storage::unified::hash_index::DeferredRowsByCollection {
        self.checkpoint_versions
            .read()
            .iter()
            .filter(|(_, version)| {
                version.has_unprojected_rows || version.publication_deferral.is_some()
            })
            .map(|(name, version)| {
                let rows = if version.publication_deferral.is_some() {
                    None
                } else {
                    version
                        .deferred_rows
                        .as_ref()
                        .map(|rows| rows.iter().copied().collect())
                };
                (name.clone(), rows)
            })
            .collect()
    }

    pub(crate) fn wal_bytes(&self) -> u64 {
        self.commit.as_ref().map_or(0, |commit| commit.wal_len())
    }

    pub(crate) fn reader_deferral_wal_bytes_max(&self) -> u64 {
        #[cfg(test)]
        {
            let bytes = READER_DEFERRAL_WAL_BYTES_MAX_OVERRIDE.with(std::cell::Cell::get);
            if bytes != 0 {
                return bytes;
            }
        }
        self.config
            .resident_memory_bytes_max
            .map_or(READER_DEFERRAL_WAL_BYTES_MAX, |limit| {
                READER_DEFERRAL_WAL_BYTES_MAX.min(limit / 4)
            })
    }

    pub(super) fn reader_wal_has_room(&self) -> bool {
        self.commit.is_some() && self.wal_bytes() < self.reader_deferral_wal_bytes_max()
    }

    pub(super) fn deferral_due(&self) -> bool {
        self.reader_deferrals.uncut.lock().is_some_and(|streak| {
            streak.checkpoints >= UNCUT_CHECKPOINTS_MAX || streak.since.elapsed() >= UNCUT_AGE_MAX
        })
    }

    pub(super) fn may_defer_for_reader(&self, deferral: ReaderDeferral) -> bool {
        deferral == ReaderDeferral::Allowed && self.reader_wal_has_room()
    }

    pub(crate) fn checkpoint_may_defer_without_waiting(&self, deferral: ReaderDeferral) -> bool {
        self.may_defer_for_reader(deferral) && !self.deferral_due()
    }

    pub(crate) fn checkpoint_deferred_collections(&self) -> Vec<String> {
        let mut deferred: Vec<String> = self
            .checkpoint_versions
            .read()
            .iter()
            .filter(|(_, version)| version.publication_deferral.is_some())
            .map(|(name, _)| name.clone())
            .collect();
        deferred.sort();
        deferred
    }

    pub(super) fn note_reader_deferral(&self) {
        self.reader_deferrals
            .deferrals_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn note_forced_publication(&self) {
        self.reader_deferrals
            .forced_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn note_deferral_state(&self, collections: usize, wal_bytes: u64) {
        self.reader_deferrals
            .collections
            .store(collections as u64, Ordering::Relaxed);
        self.reader_deferrals
            .wal_bytes
            .store(wal_bytes, Ordering::Relaxed);
        let mut uncut = self.reader_deferrals.uncut.lock();
        *uncut = (collections > 0).then(|| match *uncut {
            Some(streak) => UncutStreak {
                checkpoints: streak.checkpoints.saturating_add(1),
                since: streak.since,
            },
            None => UncutStreak {
                checkpoints: 1,
                since: std::time::Instant::now(),
            },
        });
    }

    pub(crate) fn checkpoint_deferral_stats(&self) -> CheckpointDeferralStats {
        let deferrals = &self.reader_deferrals;
        CheckpointDeferralStats {
            deferrals_total: deferrals.deferrals_total.load(Ordering::Relaxed),
            forced_publications_total: deferrals.forced_total.load(Ordering::Relaxed),
            deferred_collections: deferrals.collections.load(Ordering::Relaxed),
            retained_wal_bytes: deferrals.wal_bytes.load(Ordering::Relaxed),
        }
    }

    pub(super) fn keep_checkpoint_rows_of(&self, kept: &std::collections::HashSet<&str>) {
        let mut retained = self.checkpoint_durable_rows.write();
        let published: Vec<String> = retained
            .collection_rows
            .keys()
            .filter(|name| !kept.contains(name.as_str()))
            .cloned()
            .collect();
        for name in published {
            retained.forget_collection(&name);
        }
        retained.references.retain_collections(kept);
    }

    pub(crate) fn lock_for_saved_answer(
        &self,
        rows: usize,
    ) -> Option<super::publication_fence::PublicationFenceGuard<'_>> {
        let wait = std::time::Duration::from_micros((rows / 10).clamp(1_000, 100_000) as u64);
        let wait = if cfg!(debug_assertions) {
            wait.max(std::time::Duration::from_millis(200))
        } else {
            wait
        };
        self.vault_publication_lock.try_lock_for(wait)
    }

    pub(crate) fn published_segments(&self, collection: &str) -> Option<Vec<(u64, u64)>> {
        self.checkpoint_versions
            .read()
            .get(collection)
            .map(|version| version.segments.clone())
    }

    pub(crate) fn projection_tree(
        &self,
        collection: &str,
        manager: &SegmentManager,
    ) -> Option<Arc<dyn reddb_engine::storage::collection_read::CollectionRead + Send + Sync>> {
        let trees = self.btree_indices.read();
        let versions = self.checkpoint_versions.read();
        let version = versions.get(collection)?;
        if !std::ptr::eq(version.manager.as_ptr(), manager)
            || version.format_version != self.format_version()
            || version.has_unprojected_rows
            || version.publication_deferral.is_some()
            || !version.pending_vault.is_empty()
            || !version
                .deferred_rows
                .as_ref()
                .is_some_and(|ids| ids.is_empty())
            || version.segments != manager.checkpoint_revisions()
        {
            return None;
        }
        let tree = trees.get(collection)?;
        Some(Arc::new(
            reddb_engine::storage::collection_read::PagedCollection::new(Arc::clone(tree)),
        ))
    }

    pub(crate) fn take_primary_changes(&self, collection: &str) -> Option<PrimaryChanges> {
        self.checkpoint_versions
            .write()
            .get_mut(collection)?
            .primary_changes
            .take()
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn sparse_checkpoint_tree(
        &self,
        collection: &str,
        manager: &Arc<SegmentManager>,
        tree: &Arc<BTree>,
        previous: &CheckpointVersion,
        current: &mut CheckpointVersion,
        backing_wait: Option<std::time::Duration>,
        prepared_delta: Option<&super::checkpoint_cold_append::PreparedSparseDelta>,
        adopted_prewrite: Option<(u64, &mut std::collections::HashSet<u32>)>,
    ) -> Result<Option<Arc<BTree>>, StoreError> {
        if manager.has_backing() {
            return self.sparse_cold_row_tree(
                collection,
                manager,
                tree,
                previous,
                current,
                backing_wait,
                prepared_delta,
                adopted_prewrite,
            );
        }
        if self.key_indices.read().contains_key(collection) {
            return declined("the collection has no base yet and its indexes are published");
        }
        if Arc::strong_count(tree) != 1 || tree.has_retirement_readers() {
            return declined_by_reader("a reader holds the data tree");
        }
        self.apply_sparse_checkpoint_tree(
            collection,
            manager,
            tree,
            previous,
            current,
            &Default::default(),
        )
    }

    pub(super) fn apply_sparse_checkpoint_tree(
        &self,
        collection: &str,
        manager: &Arc<SegmentManager>,
        tree: &Arc<BTree>,
        previous: &CheckpointVersion,
        current: &mut CheckpointVersion,
        logged_removals: &std::collections::HashSet<EntityId>,
    ) -> Result<Option<Arc<BTree>>, StoreError> {
        self.apply_sparse_checkpoint_tree_with(
            collection,
            manager,
            tree,
            previous,
            current,
            logged_removals,
            None,
            None,
            None,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn apply_sparse_checkpoint_tree_with(
        &self,
        collection: &str,
        manager: &Arc<SegmentManager>,
        tree: &Arc<BTree>,
        previous: &CheckpointVersion,
        current: &mut CheckpointVersion,
        logged_removals: &std::collections::HashSet<EntityId>,
        base_max_id: Option<u64>,
        precomputed_ids: Option<&std::collections::BTreeSet<EntityId>>,
        mut preverified_rows: Option<&mut HashMap<EntityId, PreverifiedSparseRow>>,
        mut remaining_prewritten_pages: Option<&mut std::collections::HashSet<u32>>,
    ) -> Result<Option<Arc<BTree>>, StoreError> {
        if previous.untracked_visibility_revision != current.untracked_visibility_revision {
            return declined("untracked visibility changed");
        }
        let Some(deferred) = previous.deferred_rows.as_ref() else {
            return declined("the previous checkpoint recorded no deferred rows");
        };
        let owned_ids;
        let ids: &std::collections::BTreeSet<EntityId> = if let Some(pre) = precomputed_ids {
            pre
        } else {
            let Some(ids) = manager.checkpoint_mutations_since(&previous.segments) else {
                return declined("the mutation journal no longer reaches the previous checkpoint");
            };
            let mut set: std::collections::BTreeSet<_> = ids.into_iter().collect();
            set.extend(deferred.iter().copied());
            set.extend(
                previous
                    .pending_vault
                    .symmetric_difference(&current.pending_vault)
                    .copied(),
            );
            owned_ids = set;
            &owned_ids
        };
        if ids.len() > crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX {
            return declined("more changed rows than a delta takes");
        }
        let dense_rows = self.dense_checkpoint_rows(collection);
        let retained = self.checkpoint_durable_rows.read();
        let has_cached_rows = !retained.rows.is_empty();
        let mut wal_reader = super::checkpoint_wal::CheckpointWalReader::new(self, false);
        let verified_budget = self.checkpoint_rows_budget();
        let mut verified_bytes = 0_usize;
        let mut upserts = Vec::with_capacity(ids.len());
        let mut inserts_only = true;
        let mut appended_points = 0;
        let mut changes = tree.sealed_primary_image().map(|before| PrimaryChanges {
            before,
            after: None,
            shifted_from: logged_removals.iter().map(EntityId::raw).min(),
            replacements: Vec::new(),
        });
        let mut projected_bytes = 0_usize;
        let mut deferred = Vec::new();
        let mut published = tree.sorted_probe();
        for &id in ids {
            if logged_removals.contains(&id) {
                continue;
            }
            if let Some(pre) = preverified_rows.as_mut().and_then(|map| map.remove(&id)) {
                inserts_only &= pre.is_insert;
                if let Some(delta) = &mut changes {
                    if pre.is_insert {
                        delta.shifted_from =
                            Some(delta.shifted_from.map_or(id.raw(), |old| old.min(id.raw())));
                    } else {
                        delta.replacements.push(id.raw());
                    }
                }
                match pre.payload {
                    PreverifiedRowPayload::Raw(bytes) => {
                        upserts.push((
                            id,
                            SparseCheckpointValue::VerifiedPrekeyed {
                                key: pre.key,
                                value: bytes,
                            },
                        ));
                    }
                    PreverifiedRowPayload::Preencoded(cell) => {
                        let valid_prewritten = cell.overflow_proofs.is_empty()
                            || (self.ownership_active_epoch.load(Ordering::Acquire) != 0
                                && remaining_prewritten_pages.as_ref().is_some_and(|set| {
                                    cell.overflow_proofs
                                        .iter()
                                        .all(|(pid, _)| set.contains(pid))
                                }));
                        if !valid_prewritten || !pre.is_insert {
                            return declined(
                                "prewritten overflow pages are no longer active for this epoch",
                            );
                        }
                        upserts.push((
                            id,
                            SparseCheckpointValue::VerifiedPreencoded {
                                key: pre.key,
                                cell: cell.cell,
                                overflow_proofs: cell.overflow_proofs,
                            },
                        ));
                    }
                }
                continue;
            }
            let existing = if base_max_id.is_some_and(|max_id| id.raw() > max_id) {
                None
            } else {
                let key = id.raw().to_be_bytes();
                published
                    .get(&key, usize::MAX)
                    .map_err(|error| StoreError::Io(std::io::Error::other(error.to_string())))?
            };
            let metadata = manager.get_metadata(id);
            let cached = if has_cached_rows {
                retained.rows.get(&(collection.to_owned(), id))
            } else {
                None
            };
            let reference = retained.references.get(collection, id);
            let plain_record = reference.map_or_else(
                || {
                    cached.is_some_and(|bytes| {
                        reddb_file::NativeEntityRecordFrame::has_plain_header(bytes)
                    })
                },
                |proof| proof.plain_record,
            );
            let mut defer = false;
            let row = manager.get_with(id, |entity| {
                if matches!(&entity.data, EntityData::TimeSeries(_)) {
                    appended_points += 1;
                }
                if current.pending_vault.contains(&id)
                    || current.excluded_xids.contains(&entity.xmin)
                {
                    defer = true;
                    return None;
                }
                let record = |entity: &UnifiedEntity| {
                    if plain_record {
                        reddb_engine::storage::metadata_codec::serialize_entity_record(
                            entity,
                            metadata.as_ref(),
                            self.format_version(),
                        )
                    } else {
                        Self::serialize_entity_record(
                            entity,
                            metadata.as_ref(),
                            self.format_version(),
                        )
                    }
                };
                let raw = record(entity);
                let normalized = without_excluded_deletions(entity, &current.excluded_xids);
                let committed = normalized.as_ref().map(record);
                let compression = dense_rows.as_ref().and_then(|select| select(entity));
                let projected = if let Some(normalized) = normalized {
                    defer = true;
                    Some(serialize_paged_entity_record_with_compression(
                        &normalized,
                        metadata.as_ref(),
                        self.format_version(),
                        compression,
                    ))
                } else if plain_record || compression.is_some() {
                    let encoded = serialize_paged_entity_record_with_compression(
                        entity,
                        metadata.as_ref(),
                        self.format_version(),
                        compression,
                    );
                    (encoded != raw).then_some(encoded)
                } else {
                    None
                };
                let paged_proof = plain_record && compression.is_none();
                Some((raw, projected, paged_proof, committed))
            });
            if defer {
                deferred.push(id);
            }
            let Some(row) = row else {
                if existing.is_some() {
                    return declined("a removed row is still published");
                }
                continue;
            };
            let Some((raw, projected, paged_proof, committed)) = row else {
                if existing.is_some() {
                    return declined("a removed row is still published");
                }
                continue;
            };
            if existing.as_ref() == Some(projected.as_ref().unwrap_or(&raw)) {
                continue;
            }
            let alternatives = || {
                let paged = projected.as_ref().filter(|_| paged_proof);
                paged.into_iter().chain(committed.as_ref())
            };
            let source =
                if cached == Some(&raw) || alternatives().any(|bytes| cached == Some(bytes)) {
                    if projected.is_none()
                        && verified_bytes.saturating_add(raw.capacity()) <= verified_budget
                    {
                        verified_bytes = verified_bytes.saturating_add(raw.capacity());
                        SparseCheckpointValue::Verified(raw)
                    } else {
                        SparseCheckpointValue::Cached
                    }
                } else if let (Some(_), Some(reference)) = (&self.commit, reference) {
                    let mut proven = wal_reader.checkpoint_row_matches(reference, &raw)?;
                    for bytes in alternatives() {
                        proven = proven || wal_reader.checkpoint_row_matches(reference, bytes)?;
                    }
                    if !proven {
                        return declined("a changed row differs from its WAL record");
                    }
                    if projected.is_none()
                        && verified_bytes.saturating_add(raw.capacity()) <= verified_budget
                    {
                        verified_bytes = verified_bytes.saturating_add(raw.capacity());
                        SparseCheckpointValue::Verified(raw)
                    } else {
                        SparseCheckpointValue::Wal(reference)
                    }
                } else {
                    return declined("a changed row has no retained WAL record");
                };
            let source = if let Some(projected) = projected {
                projected_bytes = projected_bytes.saturating_add(projected.capacity());
                if projected_bytes > 8 * 1024 * 1024 {
                    return declined("normalized rows exceed 8 MiB");
                }
                SparseCheckpointValue::Projected(projected)
            } else {
                source
            };
            inserts_only &= existing.is_none();
            if let Some(delta) = &mut changes {
                if existing.is_none() {
                    delta.shifted_from =
                        Some(delta.shifted_from.map_or(id.raw(), |old| old.min(id.raw())));
                } else {
                    delta.replacements.push(id.raw());
                }
            }
            upserts.push((id, source));
        }
        drop(published);
        let append_points = appended_points != 0;
        if append_points
            && (appended_points != ids.len()
                || upserts.len() != ids.len()
                || !inserts_only
                || !deferred.is_empty()
                || !logged_removals.is_empty()
                || !base_max_id.is_some_and(|max| ids.first().is_some_and(|id| id.raw() > max)))
        {
            return declined("points must append above the published IDs");
        }
        if manager.checkpoint_revisions() != current.segments {
            return declined("rows changed while the checkpoint read them");
        }
        #[cfg(test)]
        super::impl_pages::checkpoint_kill_point(&format!("compared:{collection}"));
        current.has_unprojected_rows = !deferred.is_empty();
        current.deferred_rows = Some(Arc::new(deferred));
        #[cfg(debug_assertions)]
        let root_before = tree.root_page_id();
        let protected = self.ownership_active_epoch.load(Ordering::Acquire) != 0;
        let tree = Arc::clone(tree);
        let apply = |items: &[(Vec<u8>, Vec<u8>)]| -> Result<(), StoreError> {
            if protected && inserts_only && items.len() > 1 {
                tree.bulk_insert_sorted(items)
            } else {
                tree.upsert_batch_sorted(items)
            }
            .map_err(|error| StoreError::Io(std::io::Error::other(error.to_string())))?;
            #[cfg(debug_assertions)]
            if std::env::var_os("REDDB_TEST_EXIT_AFTER_SPARSE_BATCH").is_some() {
                self.pager
                    .as_ref()
                    .expect("paged checkpoint")
                    .sync()
                    .map_err(|error| StoreError::Io(std::io::Error::other(error.to_string())))?;
                std::process::exit(193);
            }
            Ok(())
        };
        #[cfg(test)]
        let apply = |items: &[(Vec<u8>, Vec<u8>)]| {
            BATCH_PAGE_READS.with(|reads| {
                let Some(before) = reads.get() else {
                    return apply(items);
                };
                let (result, work) = reddb_engine::storage::scan_metrics::capture(|| apply(items));
                reads.set(Some(before + work.logical_page_reads));
                result
            })
        };
        let apply = |items: &mut [(Vec<u8>, Vec<u8>)]| -> Result<(), StoreError> {
            if append_points {
                let capabilities = reddb_engine::storage::metadata_codec::pack_checkpoint_records(
                    items,
                    self.format_version(),
                    None,
                )?;
                self.fence_required_capabilities(capabilities)?;
            }
            apply(items)
        };
        let apply_preencoded_raw = |items: &[(Vec<u8>, Vec<u8>)],
                                    proofs: &[(u32, [u8; 32])],
                                    remaining: Option<&mut std::collections::HashSet<u32>>|
         -> Result<(), StoreError> {
            if !proofs.is_empty() {
                tree.attach_prewritten_page_proofs(proofs)
                    .map_err(|error| StoreError::Io(std::io::Error::other(error.to_string())))?;
            }
            let refs: Vec<(&[u8], &[u8])> = items
                .iter()
                .map(|(k, v)| (k.as_slice(), v.as_slice()))
                .collect();
            tree.bulk_insert_preencoded_sorted(&refs)
                .map_err(|error| StoreError::Io(std::io::Error::other(error.to_string())))?;
            if !proofs.is_empty() {
                if let Some(set) = remaining {
                    for &(pid, _) in proofs {
                        set.remove(&pid);
                    }
                }
                self.volume_deltas
                    .note_off_lock_overflow_attached(proofs.len());
            }
            #[cfg(debug_assertions)]
            if std::env::var_os("REDDB_TEST_EXIT_AFTER_SPARSE_BATCH").is_some() {
                self.pager
                    .as_ref()
                    .expect("paged checkpoint")
                    .sync()
                    .map_err(|error| StoreError::Io(std::io::Error::other(error.to_string())))?;
                std::process::exit(193);
            }
            Ok(())
        };
        #[cfg(test)]
        let apply_preencoded =
            |items: &[(Vec<u8>, Vec<u8>)],
             proofs: &[(u32, [u8; 32])],
             remaining: Option<&mut std::collections::HashSet<u32>>| {
                BATCH_PAGE_READS.with(|reads| {
                    let Some(before) = reads.get() else {
                        return apply_preencoded_raw(items, proofs, remaining);
                    };
                    let (result, work) = reddb_engine::storage::scan_metrics::capture(|| {
                        apply_preencoded_raw(items, proofs, remaining)
                    });
                    reads.set(Some(before + work.logical_page_reads));
                    result
                })
            };
        #[cfg(not(test))]
        let apply_preencoded = apply_preencoded_raw;
        let (batch_rows_cap, batch_bytes_cap) = if append_points {
            (
                super::impl_pages::CHECKPOINT_BATCH_ROWS,
                super::impl_pages::CHECKPOINT_BATCH_BYTES,
            )
        } else if verified_budget >= 8 * 1024 * 1024 {
            (
                crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX,
                8 * 1024 * 1024,
            )
        } else {
            (4_096, 4 * 1024 * 1024)
        };
        let mut batch = Vec::with_capacity(upserts.len().min(batch_rows_cap));
        let mut batch_bytes = 0_usize;
        let mut preencoded_batch: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        let mut preencoded_proofs: Vec<(u32, [u8; 32])> = Vec::new();
        for (id, source) in upserts {
            if let SparseCheckpointValue::VerifiedPreencoded {
                key,
                cell,
                overflow_proofs,
            } = source
            {
                if !batch.is_empty() {
                    apply(&mut batch)?;
                    batch.clear();
                    batch_bytes = 0;
                }
                if !preencoded_batch.is_empty() && preencoded_batch.len() >= batch_rows_cap {
                    apply_preencoded(
                        &preencoded_batch,
                        &preencoded_proofs,
                        remaining_prewritten_pages.as_deref_mut(),
                    )?;
                    preencoded_batch.clear();
                    preencoded_proofs.clear();
                }
                preencoded_batch.push((key, cell));
                preencoded_proofs.extend(overflow_proofs);
                continue;
            }
            if !preencoded_batch.is_empty() {
                apply_preencoded(
                    &preencoded_batch,
                    &preencoded_proofs,
                    remaining_prewritten_pages.as_deref_mut(),
                )?;
                preencoded_batch.clear();
                preencoded_proofs.clear();
            }
            let (key, value) = match source {
                SparseCheckpointValue::Cached => (
                    id.raw().to_be_bytes().to_vec(),
                    retained
                        .rows
                        .get(&(collection.to_owned(), id))
                        .expect("validated retained image")
                        .clone(),
                ),
                SparseCheckpointValue::Wal(reference) => (
                    id.raw().to_be_bytes().to_vec(),
                    wal_reader
                        .checkpoint_row_bytes(reference)
                        .map_err(StoreError::Io)?,
                ),
                SparseCheckpointValue::Verified(value)
                | SparseCheckpointValue::Projected(value) => {
                    (id.raw().to_be_bytes().to_vec(), value)
                }
                SparseCheckpointValue::VerifiedPrekeyed { key, value } => (key, value),
                SparseCheckpointValue::VerifiedPreencoded { .. } => unreachable!(),
            };
            let bytes = key.len() + value.len();
            if !batch.is_empty()
                && (batch_bytes.saturating_add(bytes) > batch_bytes_cap
                    || batch.len() >= batch_rows_cap)
            {
                apply(&mut batch)?;
                batch.clear();
                batch_bytes = 0;
            }
            batch_bytes += bytes;
            batch.push((key, value));
        }
        if !preencoded_batch.is_empty() {
            apply_preencoded(
                &preencoded_batch,
                &preencoded_proofs,
                remaining_prewritten_pages,
            )?;
        }
        if !batch.is_empty() {
            apply(&mut batch)?;
        }
        drop(wal_reader);
        drop(retained);
        #[cfg(debug_assertions)]
        if tree.root_page_id() != root_before
            && std::env::var("REDDB_TEST_CHECKPOINT_EXIT_AFTER_SPARSE_ROOT_CHANGE")
                .is_ok_and(|target| target == collection)
        {
            self.pager
                .as_ref()
                .expect("paged projection")
                .sync()
                .map_err(|error| StoreError::Io(std::io::Error::other(error.to_string())))?;
            std::process::exit(176);
        }
        if let (Some(delta), Some(prior)) = (&mut changes, &previous.primary_changes) {
            delta.prepend(prior);
        }
        current.primary_changes = changes;
        Ok(Some(tree))
    }
}

#[cfg(test)]
#[path = "checkpoint_reader_deferral_test.rs"]
mod reader_deferral_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_bound_on_pending_rows_is_never_below_the_rows() {
        let dir = tempfile::tempdir().unwrap();
        let mut rt = crate::RedDBRuntime::with_options(
            crate::RedDBOptions::persistent(dir.path().join("pending.rdb"))
                .with_bounded_disk_residency(true)
                .with_memory_budget(64 * 1024 * 1024),
        )
        .unwrap();
        rt.stop_background_tasks_for_test();
        let run = |sql: &str| rt.execute_query(sql).map(|_| ()).unwrap();
        let store = rt.db().store();
        let last = std::cell::RefCell::new(None);
        let pending = || {
            let manager = store.get_collection("pending").unwrap();
            let rows = store.checkpoint_pending_rows("pending", &manager).unwrap();
            let mut last = last.borrow_mut();
            let mut at_most = |exact| {
                store
                    .checkpoint_pending_rows_at_most("pending", &manager, &mut last, exact)
                    .unwrap()
            };
            let bound = at_most(false);
            assert!(rows <= bound, "{rows} rows, bound {bound}");
            assert_eq!(at_most(true), rows);
            assert_eq!(at_most(false), rows);
            rows
        };
        run("CREATE TABLE pending (id INTEGER PRIMARY KEY, n INTEGER)");
        let values: Vec<_> = (0..400).map(|id| format!("({id}, 0)")).collect();
        run(&format!(
            "INSERT INTO pending (id, n) VALUES {}",
            values.join(",")
        ));
        rt.checkpoint().unwrap();
        assert_eq!(pending(), 0);
        for _ in 0..2 {
            run("UPDATE pending SET n = n + 1 WHERE id < 100");
            assert!(pending() >= 200);
        }
        run("DELETE FROM pending WHERE id >= 300");
        run("INSERT INTO pending (id, n) VALUES (400, 0)");
        pending();
        let mut cursor = store.mvcc_reclaim_cursor("pending".into()).unwrap();
        let mut reclaimed = 0;
        while !cursor.finished() {
            reclaimed += store
                .reclaim_mvcc_tick(
                    &mut cursor,
                    &rt.snapshot_manager(),
                    rt.mvcc_vacuum_cutoff_xid(),
                    64,
                    64,
                )
                .unwrap();
            pending();
        }
        assert_eq!(reclaimed, 300);
        rt.checkpoint().unwrap();
        assert_eq!(pending(), 0);
    }

    #[test]
    fn a_delta_takes_fewer_rows_with_more_indexes_and_never_none() {
        const MIB: u64 = 1024 * 1024;
        let full = crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX;
        assert_eq!(
            DeltaRoom::of(full),
            DeltaRoom {
                early: OFF_LOCK_DELTA_TRIGGER_ROWS,
                due: DELTA_CHECKPOINT_ROWS,
                writers_wait: DELTA_HANDOFF_HEADROOM_LIMIT,
                rows: full,
            }
        );
        for memory in [None, Some(256 * MIB), Some(1024 * MIB), Some(4096 * MIB)] {
            let limits = PostingLimits::for_memory(memory);
            assert!((131_072..=524_288).contains(&limits.entries));
            let mut before = usize::MAX;
            for trees in 0..64 {
                let rows = limits.rows(trees, PostingLimits::ENTRY_BYTES);
                assert!(rows <= before);
                before = rows;
                assert!(delta_fits(rows.min(full), trees, limits));
                let room = DeltaRoom::of(rows.min(full));
                assert!(0 < room.early && room.early <= room.due);
                assert!(room.due <= room.writers_wait && room.writers_wait < room.rows);
                assert!(room.rows - room.writers_wait >= room.rows.min(4_096) / 2);
            }
        }
    }

    fn update_a_table_with_indexes(
        indexes: usize,
        sparse: usize,
        memory: u64,
        text_bytes: usize,
        updates: usize,
    ) -> (usize, Vec<String>) {
        use crate::storage::unified::store::take_republished_collections;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("indexed.rdb");
        let options = crate::RedDBOptions::persistent(&path)
            .with_bounded_disk_residency(true)
            .with_memory_budget(memory)
            .with_auto_checkpoint(0);
        let mut rt = crate::RedDBRuntime::with_options(options.clone()).unwrap();
        rt.stop_background_tasks_for_test();
        let text = |id: usize| format!("{id:0>width$}", width = text_bytes);
        let columns: Vec<_> = (0..indexes).map(|n| format!("c{n}")).collect();
        let marks: Vec<_> = (0..sparse).map(|n| format!("m{n}")).collect();
        let all_columns = [columns.as_slice(), marks.as_slice()].concat();
        rt.execute_query(&format!(
            "CREATE TABLE indexed (id INTEGER PRIMARY KEY, n INTEGER, {} TEXT)",
            all_columns.join(" TEXT, ")
        ))
        .unwrap();
        for mark in &marks {
            rt.execute_query(&format!(
                "CREATE INDEX with_{mark} ON indexed (c0, {mark}) USING HASH"
            ))
            .unwrap();
        }
        let marked = |id: usize| id % 100 == 0;
        let rows = MAINTENANCE_PACED_FROM_ROWS as usize + 1_000;
        for start in (0..rows).step_by(500) {
            let values: Vec<_> = (start..(start + 500).min(rows))
                .map(|id| {
                    let texts = format!(", '{}'", text(id)).repeat(indexes);
                    let mark = if marked(id) { ", 'x'" } else { ", NULL" };
                    format!("({id}, 0{texts}{})", mark.repeat(sparse))
                })
                .collect();
            rt.execute_query(&format!(
                "INSERT INTO indexed (id, n, {}) VALUES {}",
                all_columns.join(", "),
                values.join(", ")
            ))
            .unwrap();
        }
        for column in &columns {
            rt.execute_query(&format!(
                "CREATE INDEX by_{column} ON indexed ({column}) USING BTREE"
            ))
            .unwrap();
        }
        rt.checkpoint().unwrap();
        take_republished_collections();

        let store = rt.db().store();
        let manager = store.get_collection("indexed").unwrap();
        if sparse > 0 {
            let trees = store.key_indices.read()["indexed"].secondary.len();
            assert!(trees >= 2 * indexes + sparse, "{trees} trees");
            assert!(trees * DELTA_CHECKPOINT_ROWS > 131_072, "{trees} trees");
        }
        let mut checkpoints = 0;
        let mut pending = store.checkpoint_mutations("indexed", &manager);
        for start in (0..updates).step_by(100) {
            store.reset_delta_sample_clock_for_test();
            rt.execute_query(&format!(
                "UPDATE indexed SET n = n + 1 WHERE id >= {start} AND id < {}",
                start + 100
            ))
            .unwrap();
            let now = store.checkpoint_mutations("indexed", &manager);
            checkpoints += usize::from(now < pending);
            pending = now;
        }
        let copied: Vec<_> = take_republished_collections()
            .into_iter()
            .filter(|collection| collection.starts_with("indexed:"))
            .collect();

        let answers = |rt: &crate::RedDBRuntime| {
            let one = |sql: &str| {
                let answer = rt.execute_query(sql).unwrap();
                assert_eq!(answer.result.records.len(), 1, "{sql}");
                answer.result.records[0].get("n").unwrap().display_string()
            };
            assert_eq!(one("SELECT COUNT(*) AS n FROM indexed"), rows.to_string());
            assert_eq!(one("SELECT SUM(n) AS n FROM indexed"), updates.to_string());
            for column in &columns {
                for (id, n) in [(7, "1"), (updates - 1, "1"), (updates, "0")] {
                    let sql = format!("SELECT n FROM indexed WHERE {column} = '{}'", text(id));
                    assert_eq!(one(&sql), n);
                }
            }
            for mark in &marks {
                for (id, n) in [(0, "1"), (updates - 100, "1"), (updates, "0")] {
                    assert!(marked(id));
                    let sql = format!(
                        "SELECT n FROM indexed WHERE c0 = '{}' AND {mark} = 'x'",
                        text(id)
                    );
                    assert_eq!(one(&sql), n, "{sql}");
                }
            }
        };
        answers(&rt);
        assert!(rt.graceful_shutdown(false).unwrap().final_checkpoint);
        drop(manager);
        drop(store);
        drop(rt);
        let mut rt = crate::RedDBRuntime::with_options(options).unwrap();
        rt.stop_background_tasks_for_test();
        answers(&rt);
        assert!(rt.graceful_shutdown(false).unwrap().final_checkpoint);
        drop(rt);
        b114b2_assert_scrub_clean(&path);
        (checkpoints, copied)
    }

    #[test]
    fn updates_of_a_table_with_fourteen_index_trees_never_copy_it() {
        updates_never_copy_it(12, 256);
    }

    #[test]
    fn updates_of_a_table_with_twenty_four_index_trees_never_copy_it() {
        updates_never_copy_it(22, 256);
    }

    #[test]
    fn updates_of_a_table_with_twenty_four_index_trees_and_more_memory_never_copy_it() {
        updates_never_copy_it(22, 2_048);
    }

    fn updates_never_copy_it(sparse: usize, mebibytes: u64) {
        let memory = mebibytes * 1024 * 1024;
        let (checkpoints, copied) = update_a_table_with_indexes(1, sparse, memory, 8, 8_000);
        assert!(copied.is_empty(), "{copied:?}");
        assert!(checkpoints >= 1, "no checkpoint by volume");
    }

    #[test]
    fn long_index_keys_copy_a_table_once_at_most() {
        let (checkpoints, copied) =
            update_a_table_with_indexes(2, 0, 256 * 1024 * 1024, 500, 13_000);
        assert!(checkpoints >= 2, "{checkpoints} checkpoints by volume");
        assert!(copied.len() <= 1, "{copied:?}");
    }

    #[test]
    fn transactions_do_not_count_the_rows_of_a_delta_again_and_again() {
        let dir = tempfile::tempdir().unwrap();
        let options = crate::RedDBOptions::persistent(dir.path().join("counted.rdb"))
            .with_bounded_disk_residency(true)
            .with_memory_budget(256 * 1024 * 1024)
            .with_auto_checkpoint(0);
        let mut rt = crate::RedDBRuntime::with_options(options).unwrap();
        rt.stop_background_tasks_for_test();
        let run = |sql: &str| rt.execute_query(sql).map(|_| ()).unwrap();
        run("CREATE TABLE counted (id INTEGER PRIMARY KEY, n INTEGER)");
        let rows = MAINTENANCE_PACED_FROM_ROWS as usize + 1_000;
        for start in (0..rows).step_by(500) {
            let values: Vec<_> = (start..(start + 500).min(rows))
                .map(|id| format!("({id}, 0)"))
                .collect();
            run(&format!(
                "INSERT INTO counted (id, n) VALUES {}",
                values.join(", ")
            ));
        }
        rt.checkpoint().unwrap();

        let store = rt.db().store();
        let manager = store.get_collection("counted").unwrap();
        let counts = || PENDING_ROW_COUNTS.with(|counts| counts.get());
        let before = counts();
        let (mut checkpoints, mut samples, mut updated) = (0, 0, 0);
        let mut pending = store.checkpoint_mutations("counted", &manager);
        while checkpoints == 0 && updated < 12_000 {
            run("BEGIN");
            run(&format!(
                "UPDATE counted SET n = n + 1 WHERE id >= {updated} AND id < {}",
                updated + 50
            ));
            store.reset_delta_sample_clock_for_test();
            run("COMMIT");
            updated += 50;
            let now = store.checkpoint_mutations("counted", &manager);
            checkpoints += usize::from(now < pending);
            samples += usize::from(now >= DELTA_CHECKPOINT_ROWS as u64);
            pending = now;
        }
        let counted = counts() - before;
        assert_eq!(checkpoints, 1, "no checkpoint after {updated} updates");
        assert!(samples >= 20, "{samples} samples could have counted");
        assert!(
            counted <= samples / 2,
            "{samples} samples counted the rows {counted} times"
        );
    }

    #[test]
    fn b129_vector_metadata_paces_at_distinct_row_limit() {
        let dir = tempfile::tempdir().unwrap();
        let name = "pacing_vectors";
        const BASE: usize = 80_000 - DELTA_HANDOFF_HEADROOM_LIMIT;
        for metadata in [false, true] {
            let path = dir.path().join(format!("vectors-{metadata}.rdb"));
            let options = crate::RedDBOptions::persistent(&path)
                .with_bounded_disk_residency(true)
                .with_memory_budget(2 * 1024 * 1024 * 1024)
                .with_auto_checkpoint(0);
            let mut rt = crate::RedDBRuntime::with_options(options.clone()).unwrap();
            rt.stop_background_tasks_for_test();
            let store = rt.db().store();
            store.create_collection(name).unwrap();
            for start in (0..BASE).step_by(512) {
                let rows = (start..(start + 512).min(BASE))
                    .map(|n| {
                        UnifiedEntity::vector(store.next_entity_id(), name, vec![n as f32, 1.0])
                    })
                    .collect();
                store.bulk_insert(name, rows).unwrap();
            }
            rt.checkpoint().unwrap();
            let manager = store.get_collection(name).unwrap();
            let mut added = 0;
            let mut last = None;
            for pending in [
                OFF_LOCK_DELTA_TRIGGER_ROWS,
                DELTA_HANDOFF_HEADROOM_LIMIT - 1,
                DELTA_HANDOFF_HEADROOM_LIMIT,
            ] {
                while added < pending {
                    let _publication = store.vault_publication_lock.lock();
                    UnifiedStore::begin_deferred_store_wal_capture();
                    for _ in added..(added + 256).min(pending) {
                        let row = rt.db().vector(name).dense(vec![added as f32, 1.0]);
                        let row = if metadata {
                            row.metadata("kind", "sample")
                        } else {
                            row
                        };
                        last = Some(row.save().unwrap());
                        added += 1;
                    }
                    store
                        .append_deferred_store_wal_actions(
                            UnifiedStore::take_deferred_store_wal_capture(),
                        )
                        .unwrap();
                }
                let revisions = pending as u64 * if metadata { 2 } else { 1 };
                assert_eq!(store.checkpoint_mutations(name, &manager), revisions);
                store.reset_delta_sample_clock_for_test();
                let trigger = store
                    .collection_outgrowing_its_delta()
                    .expect("volume trigger");
                let critical = pending == DELTA_HANDOFF_HEADROOM_LIMIT;
                assert_eq!(trigger.pending_rows, pending);
                assert_eq!(trigger.headroom_critical, critical);
                let handoff = trigger
                    .try_into_volume_delta_handoff(store.clone())
                    .ok()
                    .unwrap();
                let waits = || store.volume_delta_telemetry().handoff_headroom_waits;
                let before = waits();
                store.pace_in_flight_volume_deltas(|n| n == "unrelated", std::time::Duration::ZERO);
                assert_eq!(waits(), before);
                store.pace_in_flight_volume_deltas(|n| n == name, std::time::Duration::ZERO);
                assert_eq!(
                    waits() - before,
                    u64::from(critical),
                    "metadata={metadata}, pending={pending}"
                );
                if metadata && pending == OFF_LOCK_DELTA_TRIGGER_ROWS {
                    let saved = store
                        .checkpoint_versions
                        .write()
                        .get_mut(name)
                        .unwrap()
                        .deferred_rows
                        .take();
                    store.pace_in_flight_volume_deltas(|n| n == name, std::time::Duration::ZERO);
                    assert_eq!(waits() - before, 1);
                    store
                        .checkpoint_versions
                        .write()
                        .get_mut(name)
                        .unwrap()
                        .deferred_rows = saved;
                }
                drop(handoff);
            }
            assert!(rt.graceful_shutdown(false).unwrap().final_checkpoint);
            drop(manager);
            drop(store);
            drop(rt);
            let mut rt = crate::RedDBRuntime::with_options(options).unwrap();
            rt.stop_background_tasks_for_test();
            let store = rt.db().store();
            assert_eq!(store.get_collection(name).unwrap().count(), 80_000);
            assert_eq!(
                store
                    .get_metadata(name, last.unwrap())
                    .is_some_and(|m| m.get("kind").is_some()),
                metadata
            );
            assert!(rt.graceful_shutdown(false).unwrap().final_checkpoint);
            drop(store);
            drop(rt);
            b114b2_assert_scrub_clean(&path);
        }
    }

    #[test]
    fn physical_changes_only_shift_groups_from_first_insert_or_removal() {
        let changes = PrimaryChanges {
            before: (1, [0; 32]),
            after: None,
            replacements: vec![0, 50, 90],
            shifted_from: Some(120),
        };
        assert!(!changes.unchanged(None, 10));
        assert!(changes.unchanged(Some(10), 49));
        assert!(!changes.unchanged(Some(49), 50));
        assert!(changes.unchanged(Some(50), 70));
        assert!(!changes.unchanged(Some(70), 100));
        assert!(changes.unchanged(Some(100), 119));
        assert!(!changes.unchanged(Some(119), 120));
        assert!(!changes.unchanged(Some(120), 160));
    }

    fn record(id: u64, payload_bytes: usize) -> Vec<u8> {
        let mut entity = UnifiedEntity::table_row(
            EntityId::new(id),
            "rows",
            id,
            vec![Value::text("p".repeat(payload_bytes))],
        );
        entity.created_at = 0;
        entity.updated_at = 0;
        UnifiedStore::serialize_entity_record(&entity, None, STORE_VERSION_V11)
    }

    #[test]
    fn row_capacity_eviction_keeps_accepting_exact_wal_images() {
        let mut retained = DurableRows::default();
        let limit = 8 * 1024 * 1024;
        for id in 1..=1025 {
            retained.remember("rows", record(id, 16), limit);
            assert!(retained.rows.len() <= 1024);
            assert!(retained.memory_bytes() <= limit);
        }
        assert!(!retained
            .rows
            .contains_key(&("rows".into(), EntityId::new(1))));
        assert_eq!(
            retained.rows.get(&("rows".into(), EntityId::new(1025))),
            Some(&record(1025, 16))
        );
    }

    #[test]
    fn byte_capacity_and_oversized_images_do_not_disable_later_retention() {
        let mut retained = DurableRows::default();
        let limit = 16 * 1024;
        for id in 1..=200 {
            retained.remember("rows", record(id, 256), limit);
            assert!(retained.memory_bytes() <= limit);
        }
        assert!(retained.rows.len() < 200, "byte pressure must evict images");
        assert_eq!(
            retained.rows.get(&("rows".into(), EntityId::new(200))),
            Some(&record(200, 256))
        );
        let mut oversized = record(201, limit);
        oversized.reserve_exact(limit + 1);
        assert!(oversized.capacity() > limit);
        retained.remember("rows", oversized, limit);
        assert!(retained.memory_bytes() <= limit);
        assert!(!retained
            .rows
            .contains_key(&("rows".into(), EntityId::new(201))));
        retained.remember("rows", record(202, 16), limit);
        assert_eq!(
            retained.rows.get(&("rows".into(), EntityId::new(202))),
            Some(&record(202, 16))
        );
    }

    #[test]
    fn unrelated_row_pressure_preserves_earlier_exact_images() {
        let mut retained = DurableRows::default();
        let limit = 8 * 1024 * 1024;
        let expected = record(1, 4096);
        retained.remember("payload", expected.clone(), limit);
        for id in 1..=1100 {
            retained.remember("noise", record(id, 16), limit);
            assert_eq!(
                retained.rows.get(&("payload".into(), EntityId::new(1))),
                Some(&expected),
                "unrelated row pressure discarded the earlier WAL proof"
            );
            assert!(retained.memory_bytes() <= limit);
        }
    }

    #[test]
    fn unrelated_byte_pressure_and_oversized_images_preserve_earlier_proofs() {
        let mut retained = DurableRows::default();
        let limit = 16 * 1024;
        let expected = record(1, 16);
        retained.remember("payload", expected.clone(), limit);
        for id in 1..=200 {
            retained.remember("noise", record(id, 256), limit);
            assert_eq!(
                retained.rows.get(&("payload".into(), EntityId::new(1))),
                Some(&expected)
            );
            assert!(retained.memory_bytes() <= limit);
        }
        let mut oversized = record(201, 16);
        oversized.reserve_exact(limit + 1);
        retained.remember("noise", oversized, limit);
        assert_eq!(
            retained.rows.get(&("payload".into(), EntityId::new(1))),
            Some(&expected)
        );
        assert!(retained.memory_bytes() <= limit);
    }

    #[test]
    fn first_publication_tracker_busy_backoff_hysteresis_and_attempt_cap() {
        let mut tracker = FirstPublicationTracker::default();
        let t0 = 1_000_000u64;

        assert_eq!(tracker.try_claim("accounts", t0), Some((0, 0)));
        assert_eq!(tracker.try_claim("accounts", t0), None);
        assert_eq!(tracker.telemetry.asked, 1);

        let expected_backoffs = [50u64, 100, 200, 400, 500, 500];
        let mut now = t0;
        for (idx, &expected) in expected_backoffs.iter().enumerate() {
            let (misses, backoff) = tracker.note_busy("accounts", now);
            assert_eq!(misses, (idx + 1) as u32);
            assert_eq!(backoff, expected);
            assert_eq!(tracker.try_claim("accounts", now), None);
            assert_eq!(tracker.try_claim("accounts", now + expected - 1), None);
            now += expected;
            assert_eq!(
                tracker.try_claim("accounts", now),
                Some((0, (idx + 1) as u32))
            );
        }
        assert_eq!(tracker.telemetry.busy, expected_backoffs.len() as u64);

        assert_eq!(tracker.note_started("accounts", now), 1);
        let after_first = tracker.note_finished("accounts", false);
        assert_eq!(after_first.installed, 0);

        assert_eq!(tracker.try_claim("accounts", now + 500), None);
        assert_eq!(
            tracker.try_claim("accounts", now + VOLUME_CHECKPOINT_WARNING_MS - 1),
            None
        );
        let t2 = now + VOLUME_CHECKPOINT_WARNING_MS;
        assert_eq!(tracker.try_claim("accounts", t2), Some((1, 0)));
        assert_eq!(tracker.note_started("accounts", t2), 2);
        let after_second = tracker.note_finished("accounts", true);
        assert_eq!(after_second.installed, 1);

        assert_eq!(
            tracker.try_claim("accounts", t2 + VOLUME_CHECKPOINT_WARNING_MS * 2),
            None
        );
    }

    #[test]
    fn overlapping_staging_first_publication_guards_keep_isolated_watermarks() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("overlapping_guards.rdb");
        let store = UnifiedStore::open_with_config(
            &path,
            UnifiedStoreConfig {
                resident_memory_bytes_max: Some(64 * 1024 * 1024),
                ..UnifiedStoreConfig::default()
            },
        )
        .expect("open store");
        let insert_range = |start: u64, end: u64| {
            let entities: Vec<_> = (start..end)
                .map(|id| {
                    UnifiedEntity::table_row(
                        EntityId::new(id),
                        "items",
                        id,
                        vec![Value::Integer(id as i64)],
                    )
                })
                .collect();
            store.bulk_insert("items", entities).expect("bulk insert");
        };

        insert_range(1, 501);
        let manager = store.get_collection("items").expect("items");
        let rev_500 = manager.checkpoint_revisions();
        let guard1 = store.claim_staging_first_publication("items", &manager, rev_500.clone());

        insert_range(501, 1_501);
        let rev_1500 = manager.checkpoint_revisions();
        let guard2 = store.claim_staging_first_publication("items", &manager, rev_1500.clone());

        let (mut ids2, _) = guard2
            .collect_mutations(&rev_1500, &manager)
            .expect("guard2 collect");
        ids2.sort_unstable();
        assert!(ids2.is_empty(), "expected 0 mutations for guard2");

        let (mut ids1, _) = guard1
            .collect_mutations(&rev_500, &manager)
            .expect("guard1 collect");
        ids1.sort_unstable();
        assert_eq!(ids1.len(), 1_000, "guard1 must retain all 1,000 rows");
        assert_eq!(ids1[0], EntityId::new(501));
        assert_eq!(ids1[999], EntityId::new(1_500));

        drop(guard2);
        let (ids1_after, _) = guard1
            .collect_mutations(&rev_500, &manager)
            .expect("guard1 survives guard2 drop");
        assert_eq!(ids1_after.len(), 1_000);

        assert!(guard1.collect_mutations(&rev_1500, &manager).is_none());

        drop(guard1);
        assert!(!store.volume_deltas.has_in_flight_staging());
    }

    fn b114b2_incompressible_body(seed: u64) -> String {
        let mut out = [0u8; 9_216];
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"b114b2-body-");
        hasher.update(&seed.to_le_bytes());
        hasher.finalize_xof().fill(&mut out);
        const B64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let mut s = String::with_capacity((out.len() / 3) * 4);
        for tri in out.chunks_exact(3) {
            let n = (u32::from(tri[0]) << 16) | (u32::from(tri[1]) << 8) | u32::from(tri[2]);
            s.push(B64[((n >> 18) & 0x3f) as usize] as char);
            s.push(B64[((n >> 12) & 0x3f) as usize] as char);
            s.push(B64[((n >> 6) & 0x3f) as usize] as char);
            s.push(B64[(n & 0x3f) as usize] as char);
        }
        s
    }

    fn b114b2_open_runtime(path: &std::path::Path) -> crate::RedDBRuntime {
        let mut rt = crate::RedDBRuntime::with_options(
            crate::RedDBOptions::persistent(path.to_owned())
                .with_bounded_disk_residency(true)
                .with_memory_budget(256 * 1024 * 1024)
                .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped)
                .with_auto_checkpoint(0),
        )
        .expect("open disk runtime");
        rt.stop_background_tasks_for_test();
        rt
    }

    fn b114b2_insert_blobs(rt: &crate::RedDBRuntime, range: std::ops::Range<u64>) {
        let ids: Vec<u64> = range.collect();
        for chunk in ids.chunks(32) {
            let mut sql = String::from("INSERT INTO blobs (id, body) VALUES ");
            for (idx, &id) in chunk.iter().enumerate() {
                if idx > 0 {
                    sql.push_str(", ");
                }
                let body = b114b2_incompressible_body(id);
                sql.push_str(&format!("({id}, '{body}')"));
            }
            rt.execute_query(&sql).expect("insert blobs");
        }
    }

    fn b114b2_assert_scrub_clean(path: &std::path::Path) {
        let report = crate::storage::compact::scrub_paged(path).expect("scrub_paged");
        assert!(
            report.trees.findings.is_empty(),
            "expected 0 scrub tree findings, got {:?}",
            report.trees.findings
        );
        assert_eq!(
            report.unclassified_pages, 0,
            "expected 0 unclassified pages after off-lock overflow prewrite"
        );
    }

    #[test]
    fn b114b2_offlock_overflow_prewrite_attaches_and_reopens_clean() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("b114b2_attach.rdb");

        {
            let rt = b114b2_open_runtime(&path);
            rt.execute_query("CREATE TABLE blobs (id INTEGER PRIMARY KEY, body TEXT)")
                .expect("create table");
            b114b2_insert_blobs(&rt, 1..41);
            rt.checkpoint().expect("seed checkpoint");

            b114b2_insert_blobs(&rt, 41..641);
            rt.checkpoint().expect("delta checkpoint");

            let telemetry = rt.db().store().volume_delta_telemetry();
            assert!(
                telemetry.off_lock_overflow_pages_prewritten >= 600,
                "expected >= 600 off-lock prewritten overflow pages, got {:?}",
                telemetry
            );
            assert_eq!(
                telemetry.off_lock_overflow_pages_attached,
                telemetry.off_lock_overflow_pages_prewritten,
                "every prewritten overflow page should attach cleanly when nothing is superseded: {:?}",
                telemetry
            );
            assert_eq!(
                telemetry.off_lock_overflow_pages_reclaimed, 0,
                "expected 0 reclaimed pages on clean attach: {:?}",
                telemetry
            );
            assert_eq!(
                rt.db()
                    .store()
                    .ownership_active_epoch
                    .load(Ordering::Acquire),
                0
            );
            rt.graceful_shutdown(false).expect("shutdown");
        }

        {
            let rt = b114b2_open_runtime(&path);
            let cnt = rt
                .execute_query("SELECT COUNT(*) AS c FROM blobs")
                .expect("count")
                .result
                .records[0]
                .get("c")
                .cloned();
            assert_eq!(cnt, Some(Value::Integer(640)));
            for id in [1u64, 40, 41, 320, 640] {
                let body = rt
                    .execute_query(&format!("SELECT body FROM blobs WHERE id = {id}"))
                    .expect("point select")
                    .result
                    .records[0]
                    .get("body")
                    .cloned();
                assert_eq!(body, Some(Value::text(b114b2_incompressible_body(id))));
            }
            rt.graceful_shutdown(false).expect("shutdown");
        }
        b114b2_assert_scrub_clean(&path);
    }

    #[test]
    fn b114b2_superseded_and_registry_reclaimed_prewritten_pages_stay_clean() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("b114b2_reclaim.rdb");

        {
            let rt = b114b2_open_runtime(&path);
            rt.execute_query("CREATE TABLE blobs (id INTEGER PRIMARY KEY, body TEXT)")
                .expect("create table");
            b114b2_insert_blobs(&rt, 1..41);
            rt.checkpoint().expect("seed checkpoint");

            b114b2_insert_blobs(&rt, 41..641);
            let store = rt.db().store();
            let prepared = store
                .prepare_paced_primary(16 * 1024 * 1024)
                .expect("prepare_paced_primary")
                .expect("expected prepared sparse delta");
            let prewritten_a = store
                .volume_delta_telemetry()
                .off_lock_overflow_pages_prewritten;
            assert!(prewritten_a >= 600, "prewritten_a={prewritten_a}");
            assert_ne!(store.ownership_active_epoch.load(Ordering::Acquire), 0);

            for id in 50u64..60 {
                let updated = b114b2_incompressible_body(10_000 + id);
                rt.execute_query(&format!(
                    "UPDATE blobs SET body = '{updated}' WHERE id = {id}"
                ))
                .expect("supersede row");
            }
            b114b2_insert_blobs(&rt, 641..646);

            store
                .persist_checkpoint(
                    false,
                    Some(&prepared),
                    ReaderDeferral::Never,
                    None,
                    &HashMap::new(),
                )
                .expect("flush superseded delta");

            let tel_a = store.volume_delta_telemetry();
            assert!(
                tel_a.off_lock_overflow_pages_attached >= 590,
                "expected >= 590 attached pages: {:?}",
                tel_a
            );
            assert!(
                tel_a.off_lock_overflow_pages_reclaimed >= 10,
                "expected >= 10 superseded prewritten pages reclaimed: {:?}",
                tel_a
            );
            assert_eq!(store.ownership_active_epoch.load(Ordering::Acquire), 0);

            b114b2_insert_blobs(&rt, 646..1246);
            let prepared_b = store
                .prepare_paced_primary(16 * 1024 * 1024)
                .expect("prepare_b")
                .expect("expected prepared_b");
            let prewritten_b_total = store
                .volume_delta_telemetry()
                .off_lock_overflow_pages_prewritten;
            assert!(prewritten_b_total >= prewritten_a + 600);

            store.flush_paged_registry().expect("flush_paged_registry");
            let tel_after_ddl = store.volume_delta_telemetry();
            assert_eq!(store.ownership_active_epoch.load(Ordering::Acquire), 0);
            assert!(
                tel_after_ddl.off_lock_overflow_pages_reclaimed
                    >= tel_a.off_lock_overflow_pages_reclaimed + 600,
                "expected flush_paged_registry to reclaim >= 600 prewritten pages: {:?}",
                tel_after_ddl
            );

            store
                .persist_checkpoint(
                    false,
                    Some(&prepared_b),
                    ReaderDeferral::Never,
                    None,
                    &HashMap::new(),
                )
                .expect("flush with invalidated prepared_b");
            rt.checkpoint().expect("final clean checkpoint");
            rt.graceful_shutdown(false).expect("shutdown");
        }

        {
            let rt = b114b2_open_runtime(&path);
            let cnt = rt
                .execute_query("SELECT COUNT(*) AS c FROM blobs")
                .expect("count")
                .result
                .records[0]
                .get("c")
                .cloned();
            assert_eq!(cnt, Some(Value::Integer(1245)));
            for id in 50u64..60 {
                let body = rt
                    .execute_query(&format!("SELECT body FROM blobs WHERE id = {id}"))
                    .expect("verify superseded row")
                    .result
                    .records[0]
                    .get("body")
                    .cloned();
                assert_eq!(
                    body,
                    Some(Value::text(b114b2_incompressible_body(10_000 + id)))
                );
            }
            for id in [41u64, 645, 646, 1245] {
                let body = rt
                    .execute_query(&format!("SELECT body FROM blobs WHERE id = {id}"))
                    .expect("verify tail/fallback row")
                    .result
                    .records[0]
                    .get("body")
                    .cloned();
                assert_eq!(body, Some(Value::text(b114b2_incompressible_body(id))));
            }
            rt.graceful_shutdown(false).expect("shutdown");
        }
        b114b2_assert_scrub_clean(&path);
    }

    #[test]
    fn a_catalog_change_gets_past_a_checkpoint_that_prepares_large_rows() {
        use std::sync::mpsc;
        let dir = tempfile::tempdir().expect("tempdir");
        let rt = b114b2_open_runtime(&dir.path().join("prepare.rdb"));
        rt.execute_query("CREATE TABLE blobs (id INTEGER PRIMARY KEY, body TEXT)")
            .expect("create table");
        b114b2_insert_blobs(&rt, 1..41);
        rt.checkpoint().expect("first checkpoint");
        b114b2_insert_blobs(&rt, 41..641);
        let store = rt.db().store();
        let (writing, about_to_write) = mpsc::channel();
        let (done, finished) = mpsc::channel();
        let (preparing, prepared) = (Arc::clone(&store), done.clone());
        let preparation = std::thread::spawn(move || {
            let waiting = Arc::clone(&preparing);
            super::super::checkpoint_cold_append::BEFORE_OVERFLOW_PAGES.set(Some(Box::new(
                move || {
                    writing.send(()).unwrap();
                    let epoch = waiting.ownership_active_epoch.load(Ordering::Acquire);
                    while !waiting.volume_deltas.is_prewrite_cancel_requested(epoch) {
                        std::thread::yield_now();
                    }
                },
            )));
            preparing
                .prepare_paced_primary(16 * 1024 * 1024)
                .expect("preparation");
            prepared.send(()).unwrap();
        });
        about_to_write
            .recv_timeout(std::time::Duration::from_secs(60))
            .expect("the checkpoint prepares its large rows");
        let change = std::thread::spawn(move || {
            store.flush_paged_registry().expect("catalog change");
            done.send(()).unwrap();
        });
        for _ in 0..2 {
            finished
                .recv_timeout(std::time::Duration::from_secs(30))
                .expect("the checkpoint and the catalog change wait for each other");
        }
        preparation.join().unwrap();
        change.join().unwrap();
        assert_eq!(
            rt.db()
                .store()
                .ownership_active_epoch
                .load(Ordering::Acquire),
            0
        );
        rt.checkpoint().expect("next checkpoint");
        rt.graceful_shutdown(false).expect("shutdown");
        drop(rt);
        b114b2_assert_scrub_clean(&dir.path().join("prepare.rdb"));
    }

    fn with_prepared_large_rows(
        path: &std::path::Path,
    ) -> (crate::RedDBRuntime, Option<super::super::PreparedPrimary>) {
        let rt = b114b2_open_runtime(path);
        rt.execute_query("CREATE TABLE blobs (id INTEGER PRIMARY KEY, body TEXT)")
            .expect("create table");
        rt.execute_query("CREATE TABLE fresh (id INTEGER PRIMARY KEY, n INTEGER)")
            .expect("create table");
        b114b2_insert_blobs(&rt, 1..41);
        rt.checkpoint().expect("first checkpoint");
        b114b2_insert_blobs(&rt, 41..641);
        let store = rt.db().store();
        let prepared = store
            .prepare_paced_primary(16 * 1024 * 1024)
            .expect("preparation");
        assert_ne!(store.ownership_active_epoch.load(Ordering::Acquire), 0);
        (rt, prepared)
    }

    fn assert_saves_and_keeps(rt: crate::RedDBRuntime, path: &std::path::Path, fresh: usize) {
        rt.checkpoint().expect("last checkpoint");
        for (table, rows) in [("blobs", 640), ("fresh", fresh)] {
            let found = rt
                .execute_query(&format!("SELECT id FROM {table}"))
                .expect("read back");
            assert_eq!(found.result.records.len(), rows, "{table}");
        }
        assert_eq!(
            rt.db()
                .store()
                .ownership_active_epoch
                .load(Ordering::Acquire),
            0
        );
        rt.graceful_shutdown(false).expect("shutdown");
        drop(rt);
        b114b2_assert_scrub_clean(path);
    }

    #[test]
    fn a_table_is_copied_while_another_checkpoint_has_large_rows_prepared() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("copy.rdb");
        let (rt, prepared) = with_prepared_large_rows(&path);
        let rows: Vec<String> = (0..2_000).map(|id| format!("({id}, {id})")).collect();
        rt.execute_query(&format!(
            "INSERT INTO fresh (id, n) VALUES {}",
            rows.join(", ")
        ))
        .expect("fill the other table");
        let store = rt.db().store();
        let copied = store.paced_primary_telemetry.lock().staged_collections;
        rt.checkpoint().expect("a checkpoint that copies a table");
        assert_eq!(
            store.paced_primary_telemetry.lock().staged_collections,
            copied + 1
        );
        drop((prepared, store));
        assert_saves_and_keeps(rt, &path, 2_000);
    }

    #[test]
    fn a_count_is_built_while_a_checkpoint_has_large_rows_prepared() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("count.rdb");
        let (rt, prepared) = with_prepared_large_rows(&path);
        let store = rt.db().store();
        store.unregister_secondary_index("blobs", "\0reddb/visibility-count-v1");
        store
            .register_count_index_deferred("blobs")
            .expect("ask for a new count");
        let mut build = store
            .start_count_build("blobs")
            .expect("count build")
            .expect("the table has no count");
        while !build.step(&store).expect("count batch") {}
        drop((build, prepared, store));
        assert_saves_and_keeps(rt, &path, 0);
    }

    #[test]
    fn b114b2_crash_recovery_reclaims_unfinished_prewritten_overflow_epoch() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("b114b2_crash.rdb");

        {
            let rt = b114b2_open_runtime(&path);
            rt.execute_query("CREATE TABLE blobs (id INTEGER PRIMARY KEY, body TEXT)")
                .expect("create table");
            b114b2_insert_blobs(&rt, 1..41);
            rt.checkpoint().expect("seed checkpoint");

            b114b2_insert_blobs(&rt, 41..641);
            let store = rt.db().store();
            let _prepared = store
                .prepare_paced_primary(16 * 1024 * 1024)
                .expect("prepare_paced_primary")
                .expect("expected prepared sparse delta");

            let tel = store.volume_delta_telemetry();
            assert!(
                tel.off_lock_overflow_pages_prewritten >= 600,
                "expected >= 600 prewritten overflow pages: {:?}",
                tel
            );
            assert_ne!(
                store.ownership_active_epoch.load(Ordering::Acquire),
                0,
                "prewrite ownership epoch must be active before simulated crash"
            );
        }

        {
            let rt = b114b2_open_runtime(&path);
            let cnt = rt
                .execute_query("SELECT COUNT(*) AS c FROM blobs")
                .expect("count after recovery")
                .result
                .records[0]
                .get("c")
                .cloned();
            assert_eq!(cnt, Some(Value::Integer(640)));
            for id in [1u64, 40, 41, 320, 640] {
                let body = rt
                    .execute_query(&format!("SELECT body FROM blobs WHERE id = {id}"))
                    .expect("verify recovered row")
                    .result
                    .records[0]
                    .get("body")
                    .cloned();
                assert_eq!(body, Some(Value::text(b114b2_incompressible_body(id))));
            }
            rt.checkpoint().expect("post-recovery checkpoint");
            rt.graceful_shutdown(false).expect("shutdown");
        }
        b114b2_assert_scrub_clean(&path);
    }
}
