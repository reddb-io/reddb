use super::checkpoint_wal::{
    CheckpointWalBatch, PrecomputedWalRowRef, WalRowReference, WalRowReferences,
};
use super::commit::StoreWalAction;
use super::impl_pages::{CHECKPOINT_BATCH_BYTES, CHECKPOINT_BATCH_ROWS};
use super::*;
use crate::storage::unified::hash_index::DeferredRowsByCollection;
use crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX;
use parking_lot::{Condvar, Mutex};
use reddb_engine::storage::collection_read::{CollectionRead, PagedCollection};
use std::cell::{Cell, RefCell};
use std::collections::{BTreeSet, HashSet};
use std::sync::atomic::AtomicUsize;
use std::time::{Duration, Instant};

fn io_err(error: impl std::fmt::Display) -> StoreError {
    StoreError::Io(std::io::Error::other(error.to_string()))
}

fn sat_add(dst: &mut u64, n: u64) {
    *dst = dst.saturating_add(n);
}

enum SparseCheckpointValue {
    Cached,
    Wal(WalRowReference),
    Verified(Vec<u8>),
    Prekeyed(Vec<u8>, Vec<u8>),
    Preencoded(Vec<u8>, Vec<u8>, Vec<(u32, [u8; 32])>),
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
    static DECLINED: Cell<Option<Declined>> = const { Cell::new(None) };
    #[cfg(test)]
    pub(super) static BATCH_PAGE_READS: Cell<Option<u64>> = const { Cell::new(None) };
    #[cfg(test)]
    static READER_DEFERRAL_WAL_BYTES_MAX_OVERRIDE: Cell<u64> = const { Cell::new(0) };
    #[cfg(test)]
    static VOLUME_DEFERRAL_FOR_TEST: Cell<Option<bool>> = const { Cell::new(None) };
    static ANNOUNCED_ROWS: RefCell<Option<AnnouncedRows>> = const { RefCell::new(None) };
    #[cfg(test)]
    static PENDING_ROW_COUNTS: Cell<usize> = const { Cell::new(0) };
}

const READER_PIN_WAIT: Duration = Duration::from_millis(50);

pub(super) fn readers_leave(mut pinned: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + READER_PIN_WAIT;
    while pinned() {
        if Instant::now() >= deadline {
            return false;
        }
        #[cfg(windows)]
        std::thread::yield_now();
        #[cfg(not(windows))]
        std::thread::sleep(Duration::from_micros(200));
    }
    std::sync::atomic::fence(Ordering::Acquire);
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
    DECLINED.with(|s| s.set(s.get().or(Some(declined))));
    false
}

pub(super) fn take_declined() -> Option<Declined> {
    DECLINED.with(Cell::take)
}

const UNCUT_CHECKPOINTS_MAX: u32 = 3;
const UNCUT_AGE_MAX: Duration = Duration::from_secs(15 * 60);
const READER_DEFERRAL_WAL_BYTES_MAX: u64 = 256 * 1024 * 1024;
pub(crate) const DEFERRING_READER_PATIENCE: Duration = Duration::from_secs(5);
const DEFERRABLE_READER_WAIT: Duration = READER_PIN_WAIT;
const DUE_READER_WAIT: Duration = Duration::from_secs(1);
const VOLUME_CHECKPOINT_DEFERRAL_BACKOFF: Duration = Duration::from_secs(30);
const DEFERRABLE_READER_WAIT_TOTAL: Duration = Duration::from_millis(500);
const DUE_READER_WAIT_TOTAL: Duration = Duration::from_secs(3);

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
    pub(super) since: Instant,
    pub(super) last: Instant,
}

impl PublicationDeferral {
    pub(super) fn first() -> Self {
        let now = Instant::now();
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
            last: Instant::now(),
        }
    }
}

pub(crate) fn volume_checkpoint_deferral_enabled() -> bool {
    #[cfg(test)]
    if let Some(enabled) = VOLUME_DEFERRAL_FOR_TEST.with(Cell::get) {
        return enabled;
    }
    let v = std::env::var("RED_CHECKPOINT_DEFER_BY_VOLUME")
        .or_else(|_| std::env::var("REDDB_CHECKPOINT_DEFER_BY_VOLUME"))
        .ok();
    volume_deferral_setting(v.as_deref())
}

pub(crate) fn volume_deferral_setting(value: Option<&str>) -> bool {
    matches!(
        value.map(str::trim).map(str::to_ascii_lowercase).as_deref(),
        Some("1" | "true" | "on" | "yes")
    )
}

#[cfg(test)]
pub(crate) fn set_volume_deferral_for_test(enabled: Option<bool>) {
    VOLUME_DEFERRAL_FOR_TEST.with(|s| s.set(enabled));
}

#[derive(Clone, Copy)]
struct UncutStreak {
    checkpoints: u32,
    since: Instant,
}

#[derive(Default)]
pub(in crate::storage::unified) struct ReaderDeferrals {
    deferrals_total: AtomicU64,
    forced_total: AtomicU64,
    collections: AtomicU64,
    wal_bytes: AtomicU64,
    uncut: Mutex<Option<UncutStreak>>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CheckpointDeferralStats {
    pub deferrals_total: u64,
    pub forced_publications_total: u64,
    pub deferred_collections: u64,
    pub retained_wal_bytes: u64,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct ReaderWaits {
    step: Duration,
    until: Instant,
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
            until: Instant::now() + total,
        }
    }
    pub(super) fn next(&self) -> Duration {
        let wait = self
            .step
            .min(self.until.saturating_duration_since(Instant::now()));
        #[cfg(test)]
        reader_deferral_tests::record_reader_wait(*self, wait);
        wait
    }
}

pub(super) fn deferrable_backing_wait(due: bool) -> Duration {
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
    changed <= CHECKPOINT_MUTATIONS_MAX && changed.saturating_mul(indexes) <= limits.entries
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
        let share = |full: usize| rows * full / CHECKPOINT_MUTATIONS_MAX;
        let early = share(OFF_LOCK_DELTA_TRIGGER_ROWS);
        let reserve = CHECKPOINT_MUTATIONS_MAX - DELTA_HANDOFF_HEADROOM_LIMIT;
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
const MAINTENANCE_PERIOD_MAX: Duration = Duration::from_secs(30 * 60);

pub(crate) const DELTA_CHECKPOINT_ROWS: usize = 12_288;
pub(crate) const OFF_LOCK_DELTA_TRIGGER_ROWS: usize = CHECKPOINT_MUTATIONS_MAX / 2;
pub(crate) const OFF_LOCK_DELTA_TRIGGER_BYTES: usize = 32 * 1024 * 1024;
pub(crate) const OFF_LOCK_DELTA_BYTES_MIN_ROWS: usize = CHECKPOINT_BATCH_ROWS * 4;
const SHORT_COPY_ROWS: u64 = 2 * MAINTENANCE_PACED_FROM_ROWS;
const COPIED_ROWS_PER_UPDATED_ROW: u64 = 12;
const DELTA_SAMPLE_MS: u64 = 5;
const CHECKPOINT_READER_WAIT_REPORTED_FROM_MS: u64 = 100;
const ROW_REFERENCES_FLOOR_BYTES: usize = CHECKPOINT_MUTATIONS_MAX * 256;
const VOLUME_CHECKPOINT_WARNING_MS: u64 = 30_000;
const VOLUME_WARNING_EVERY_MS: u64 = 60_000;
const HEAVY_SORTED_DELTA_POSTINGS_MS: u64 = 200;
const VOLUME_DELTA_HEAVY_SORTED_COOLDOWN: Duration = Duration::from_secs(30);
const FIRST_PUBLICATION_BUSY_BACKOFF_BASE_MS: u64 = 50;
const FIRST_PUBLICATION_BUSY_BACKOFF_MAX_MS: u64 = 500;
pub(crate) const DELTA_HANDOFF_HEADROOM_LIMIT: usize = CHECKPOINT_MUTATIONS_MAX - 2_048;
pub(crate) const FIRST_PUB_DRAIN_THRESHOLD: usize = CHECKPOINT_MUTATIONS_MAX / 2;
pub(crate) const FIRST_PUB_MAX_DRAINED_IDS: usize = CHECKPOINT_MUTATIONS_MAX * 8;

fn revisions_delta(cur: &[(u64, u64)], before: &[(u64, u64)]) -> u64 {
    cur.iter()
        .map(|&(seg, rev)| {
            rev.saturating_sub(
                before
                    .iter()
                    .find_map(|&(s, r)| (s == seg).then_some(r))
                    .unwrap_or(0),
            )
        })
        .sum()
}

struct ActiveFirstPubStaging {
    thread: std::thread::ThreadId,
    mgr: std::sync::Weak<SegmentManager>,
    base: Vec<(u64, u64)>,
    mark: Vec<(u64, u64)>,
    drained: Vec<EntityId>,
    lost: bool,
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
    Streaming(u64, bool),
    Ready(u64, Vec<u32>),
    Failed(u64),
}

#[derive(Default)]
pub(in crate::storage::unified) struct VolumeDeltaTracker {
    in_flight: HashSet<String>,
    announced_rows: HashMap<String, usize>,
    announced_rows_ended: u64,
    next_staging_id: u64,
    staging_first_pubs: HashMap<u64, ActiveFirstPubStaging>,
    prewrite: PrewriteEpochState,
    cur_sparse_validate_ms: u64,
    cur_sparse_data_ms: u64,
    cur_sparse_postings_ms: u64,
    last_heavy_sorted_delta_at: Option<Instant>,
    long_entries: HashMap<String, usize>,
    telemetry: VolumeDeltaTelemetry,
}

#[derive(Default)]
pub(in crate::storage::unified) struct VolumeDeltaCoordinator {
    in_flight_count: AtomicUsize,
    staging_in_flight_count: AtomicUsize,
    state: Mutex<VolumeDeltaTracker>,
    changed: Condvar,
    #[cfg(test)]
    room_events: Mutex<Vec<String>>,
}

macro_rules! vd_note {
    ($($name:ident => $field:ident),* $(,)?) => {
        $(pub(super) fn $name(&self) { self.inc(|t| &mut t.$field, 1); })*
    };
    (count; $($name:ident => $field:ident),* $(,)?) => {
        $(pub(super) fn $name(&self, n: usize) { self.inc(|t| &mut t.$field, n); })*
    };
}

impl VolumeDeltaCoordinator {
    fn bump(&self, f: impl FnOnce(&mut VolumeDeltaTelemetry)) {
        f(&mut self.state.lock().telemetry);
    }
    fn inc(&self, f: impl FnOnce(&mut VolumeDeltaTelemetry) -> &mut u64, n: usize) {
        sat_add(f(&mut self.state.lock().telemetry), n as u64);
    }
    #[inline]
    pub(super) fn has_in_flight(&self) -> bool {
        self.in_flight_count.load(Ordering::Acquire) != 0
    }
    #[inline]
    pub(super) fn has_in_flight_staging(&self) -> bool {
        self.staging_in_flight_count.load(Ordering::Acquire) != 0
    }
    pub(super) fn in_flight_collections(&self) -> Vec<String> {
        self.state.lock().in_flight.iter().cloned().collect()
    }
    pub(super) fn register_first_pub_staging(
        &self,
        mgr: &Arc<SegmentManager>,
        revs: Vec<(u64, u64)>,
    ) -> u64 {
        let mut s = self.state.lock();
        s.next_staging_id = s.next_staging_id.wrapping_add(1).max(1);
        let id = s.next_staging_id;
        let e = ActiveFirstPubStaging {
            thread: std::thread::current().id(),
            mgr: Arc::downgrade(mgr),
            base: revs.clone(),
            mark: revs,
            drained: Vec::new(),
            lost: false,
        };
        s.staging_first_pubs.insert(id, e);
        let len = s.staging_first_pubs.len();
        self.staging_in_flight_count.store(len, Ordering::Release);
        id
    }
    pub(super) fn unregister_first_pub_staging(&self, id: u64) {
        let mut s = self.state.lock();
        if s.staging_first_pubs.remove(&id).is_some() {
            let len = s.staging_first_pubs.len();
            self.staging_in_flight_count.store(len, Ordering::Release);
        }
    }
    fn drain_entry(e: &mut ActiveFirstPubStaging, min_delta: usize) -> bool {
        if e.lost {
            return false;
        }
        let Some(mgr) = e.mgr.upgrade() else {
            return false;
        };
        let next = mgr.checkpoint_revisions();
        if revisions_delta(&next, &e.mark) < min_delta as u64 {
            return false;
        }
        let Some(ids) = mgr.checkpoint_mutations_since(&e.mark) else {
            e.lost = true;
            return false;
        };
        if e.drained.len().saturating_add(ids.len()) > FIRST_PUB_MAX_DRAINED_IDS {
            e.lost = true;
            return false;
        }
        e.drained.extend(ids);
        e.mark = next;
        true
    }
    pub(super) fn try_drain_first_pub_staging(&self) -> u64 {
        let Some(mut s) = self.state.try_lock() else {
            return 0;
        };
        let tid = std::thread::current().id();
        let mut drained = 0u64;
        for e in s.staging_first_pubs.values_mut() {
            if e.thread != tid && Self::drain_entry(e, FIRST_PUB_DRAIN_THRESHOLD) {
                drained += 1;
            }
        }
        drained
    }
    pub(super) fn drain_first_pub_staging_for(&self, id: u64, min_delta: usize) -> bool {
        let mut s = self.state.lock();
        s.staging_first_pubs
            .get_mut(&id)
            .is_some_and(|e| Self::drain_entry(e, min_delta))
    }
    pub(super) fn collect_first_pub_mutations(
        &self,
        id: u64,
        base: &[(u64, u64)],
        mgr: &Arc<SegmentManager>,
    ) -> Option<(Vec<EntityId>, bool)> {
        let s = self.state.lock();
        let e = s.staging_first_pubs.get(&id)?;
        if e.lost || e.base.as_slice() != base {
            return None;
        }
        let tail = mgr.checkpoint_mutations_since(&e.mark)?;
        if e.drained.len().saturating_add(tail.len()) > FIRST_PUB_MAX_DRAINED_IDS {
            return None;
        }
        if e.drained.is_empty() {
            return Some((tail, false));
        }
        let mut all = Vec::with_capacity(e.drained.len() + tail.len());
        all.extend_from_slice(&e.drained);
        all.extend(tail);
        Some((all, true))
    }
    pub(super) fn reset_first_pub_staging_to(&self, id: u64, next: Vec<(u64, u64)>) {
        if let Some(e) = self.state.lock().staging_first_pubs.get_mut(&id) {
            e.drained.clear();
            (e.base, e.mark, e.lost) = (next.clone(), next, false);
        }
    }
    fn announced_rows_ended(&self) -> u64 {
        self.state.lock().announced_rows_ended
    }
    fn announce_rows(
        self: &Arc<Self>,
        c: &str,
        rows: usize,
        room: usize,
        ended: u64,
    ) -> Result<AnnouncedRows, NoRoom> {
        let mut s = self.state.lock();
        let others = s.announced_rows.get(c).copied().unwrap_or(0);
        let since = usize::try_from(s.announced_rows_ended - ended).unwrap_or(usize::MAX);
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
        *s.announced_rows.entry(c.to_owned()).or_default() += rows;
        Ok(AnnouncedRows {
            coordinator: Arc::clone(self),
            collection: c.to_owned(),
            rows,
        })
    }
    fn take_back_announced_rows(&self, c: &str, rows: usize) {
        let mut s = self.state.lock();
        if let Some(a) = s.announced_rows.get_mut(c) {
            *a = a.saturating_sub(rows);
            if *a == 0 {
                s.announced_rows.remove(c);
            }
        }
        s.announced_rows_ended += rows as u64;
        drop(s);
        self.changed.notify_all();
    }
    fn wait_headroom(
        &self,
        max_wait: Duration,
        skip_ready: bool,
        mut waiting: impl FnMut(&VolumeDeltaTracker) -> bool,
    ) {
        let mut s = self.state.lock();
        if skip_ready && !waiting(&s) {
            return;
        }
        s.telemetry.handoff_headroom_waits += 1;
        let started = Instant::now();
        let deadline = started + max_wait;
        if !max_wait.is_zero() {
            while waiting(&s) && !self.changed.wait_until(&mut s, deadline).timed_out() {}
        }
        let ms = started.elapsed().as_millis() as u64;
        let t = &mut s.telemetry;
        t.handoff_headroom_wait_ms_max = t.handoff_headroom_wait_ms_max.max(ms);
        sat_add(&mut t.handoff_headroom_wait_ms_total, ms);
    }
    fn wait_for_announced_rows(&self, c: &str, ended: u64, max_wait: Duration) {
        let mut in_flight = None;
        self.wait_headroom(max_wait, false, |s| {
            let was = *in_flight.get_or_insert_with(|| s.in_flight.contains(c));
            s.announced_rows_ended == ended && s.in_flight.contains(c) == was
        });
    }
    pub(super) fn try_claim(&self, c: &str) -> bool {
        let mut s = self.state.lock();
        if !s.in_flight.insert(c.to_owned()) {
            s.telemetry.handoff_coalesced += 1;
            return false;
        }
        self.in_flight_count
            .store(s.in_flight.len(), Ordering::Release);
        s.telemetry.handoff_enqueued += 1;
        true
    }
    pub(super) fn is_in_flight(&self, c: &str) -> bool {
        self.has_in_flight() && self.state.lock().in_flight.contains(c)
    }
    pub(super) fn note_entry_bytes(&self, c: &str, bytes: Option<usize>) {
        let Some(b) = bytes else {
            return;
        };
        let mut s = self.state.lock();
        if b > PostingLimits::ENTRY_BYTES {
            s.long_entries.insert(c.to_owned(), b);
        } else {
            s.long_entries.remove(c);
        }
    }
    fn entry_bytes(&self, c: &str) -> usize {
        let s = self.state.lock();
        s.long_entries
            .get(c)
            .copied()
            .unwrap_or(PostingLimits::ENTRY_BYTES)
    }
    vd_note!(
        note_coalesced => handoff_coalesced,
        note_inline_fallback => handoff_inline_fallback,
        note_off_lock_prepared => off_lock_prepared,
        note_off_lock_aborted => off_lock_aborted,
        note_pace_skipped_unrelated => pace_skipped_unrelated,
    );
    vd_note!(
        count;
        note_off_lock_overflow_prewritten => off_lock_overflow_pages_prewritten,
        note_off_lock_overflow_attached => off_lock_overflow_pages_attached,
        note_off_lock_overflow_reclaimed => off_lock_overflow_pages_reclaimed,
    );
    pub(super) fn note_off_lock_catchup(&self, rows: usize) {
        self.bump(|t| {
            t.off_lock_catchup_passes += 1;
            sat_add(&mut t.off_lock_catchup_rows, rows as u64);
        });
    }
    pub(super) fn note_off_lock_consumed(&self, rows: usize) {
        self.bump(|t| {
            t.off_lock_consumed += 1;
            sat_add(&mut t.off_lock_tail_rows, rows as u64);
        });
    }
    pub(super) fn is_prewrite_idle(&self) -> bool {
        matches!(self.state.lock().prewrite, PrewriteEpochState::Idle)
    }
    pub(super) fn begin_prewrite_streaming(&self, epoch: u64) -> bool {
        let mut s = self.state.lock();
        if !matches!(s.prewrite, PrewriteEpochState::Idle) {
            return false;
        }
        s.prewrite = PrewriteEpochState::Streaming(epoch, false);
        true
    }
    pub(super) fn is_prewrite_cancel_requested(&self, epoch: u64) -> bool {
        !matches!(self.state.lock().prewrite, PrewriteEpochState::Streaming(a, false) if a == epoch)
    }
    fn end_prewrite_streaming(&self, epoch: u64, next: PrewriteEpochState) {
        let mut s = self.state.lock();
        if matches!(s.prewrite, PrewriteEpochState::Streaming(a, _) if a == epoch) {
            s.prewrite = next;
            self.changed.notify_all();
        }
    }
    pub(super) fn finish_prewrite_streaming(&self, epoch: u64, page_ids: Vec<u32>) {
        self.end_prewrite_streaming(epoch, PrewriteEpochState::Ready(epoch, page_ids));
    }
    pub(super) fn fail_prewrite_streaming(&self, epoch: u64) {
        self.end_prewrite_streaming(epoch, PrewriteEpochState::Failed(epoch));
    }
    pub(super) fn take_ready_prewrite_waiting(
        &self,
    ) -> Result<Option<(u64, Vec<u32>)>, StoreError> {
        let mut s = self.state.lock();
        loop {
            match &mut s.prewrite {
                PrewriteEpochState::Streaming(_, cancel) => {
                    *cancel = true;
                    self.changed.wait(&mut s);
                }
                PrewriteEpochState::Idle => return Ok(None),
                PrewriteEpochState::Ready(..) => {
                    let PrewriteEpochState::Ready(epoch, pages) =
                        std::mem::replace(&mut s.prewrite, PrewriteEpochState::Idle)
                    else {
                        unreachable!();
                    };
                    return Ok(Some((epoch, pages)));
                }
                PrewriteEpochState::Failed(epoch) => {
                    return Err(io_err(format!(
                        "off-lock overflow prewrite epoch {epoch} failed; recovery required"
                    )));
                }
            }
        }
    }
    pub(super) fn begin_checkpoint_phase_accum(&self) {
        let mut s = self.state.lock();
        s.cur_sparse_validate_ms = 0;
        s.cur_sparse_data_ms = 0;
        s.cur_sparse_postings_ms = 0;
    }
    #[allow(clippy::too_many_arguments)]
    pub(super) fn record_checkpoint_phases(
        &self,
        held: u64,
        wal: u64,
        colls: u64,
        cat: u64,
        idxs: u64,
        pub_ms: u64,
        trunc: u64,
        bases: u64,
    ) {
        let mut s = self.state.lock();
        let (sv, sd, sp) = (
            s.cur_sparse_validate_ms,
            s.cur_sparse_data_ms,
            s.cur_sparse_postings_ms,
        );
        let t = &mut s.telemetry;
        sat_add(&mut t.checkpoints_total, 1);
        t.lock_hold_ms_last = held;
        t.lock_hold_ms_max = t.lock_hold_ms_max.max(held);
        sat_add(&mut t.lock_hold_ms_total, held);
        t.wal_sync_ms_last = wal;
        t.collections_ms_last = colls;
        t.catalog_ms_last = cat;
        t.indexes_ms_last = idxs;
        t.publication_ms_last = pub_ms;
        t.wal_truncation_ms_last = trunc;
        t.bases_ms_last = bases;
        t.sparse_validate_ms_last = sv;
        t.sparse_data_ms_last = sd;
        t.sparse_postings_ms_last = sp;
    }
    pub(super) fn record_publication_phases(&self, proofs: u64, switch: u64, release: u64) {
        self.bump(|t| {
            t.pub_proofs_ms_last = proofs;
            t.pub_catalog_switch_ms_last = switch;
            t.pub_release_ms_last = release;
        });
    }
    pub(super) fn record_sparse_delta_phases(
        &self,
        val: u64,
        data: u64,
        post: u64,
        bulk: u64,
        sorted: u64,
    ) {
        let mut s = self.state.lock();
        sat_add(&mut s.cur_sparse_validate_ms, val);
        sat_add(&mut s.cur_sparse_data_ms, data);
        sat_add(&mut s.cur_sparse_postings_ms, post);
        let t = &mut s.telemetry;
        sat_add(&mut t.sparse_deltas_applied, 1);
        sat_add(&mut t.sparse_posting_bulk_trees, bulk);
        sat_add(&mut t.sparse_posting_sorted_trees, sorted);
        if sorted > 0 && post >= HEAVY_SORTED_DELTA_POSTINGS_MS {
            s.last_heavy_sorted_delta_at = Some(Instant::now());
        }
    }
    pub(super) fn heavy_sorted_cooldown_active(&self) -> bool {
        let at = self.state.lock().last_heavy_sorted_delta_at;
        at.is_some_and(|at| at.elapsed() < VOLUME_DELTA_HEAVY_SORTED_COOLDOWN)
    }
    fn record_trigger(&self, slot: fn(&mut VolumeDeltaTelemetry) -> &mut u64, critical: bool) {
        self.bump(|t| {
            sat_add(slot(t), 1);
            if critical {
                sat_add(&mut t.trigger_headroom_critical, 1);
            }
        });
    }
    pub(super) fn release(&self, c: &str, completed: bool) {
        let mut s = self.state.lock();
        s.in_flight.remove(c);
        self.in_flight_count
            .store(s.in_flight.len(), Ordering::Release);
        if completed {
            s.telemetry.completed += 1;
        }
        self.changed.notify_all();
    }
    pub(crate) fn wait_while_in_flight(&self, c: &str, max_wait: Duration) {
        self.wait_headroom(max_wait, true, |s| s.in_flight.contains(c));
    }
    pub(crate) fn telemetry(&self) -> VolumeDeltaTelemetry {
        self.state.lock().telemetry
    }
}

pub(crate) struct SavedPoint(Option<(Vec<(u64, u64)>, Option<Arc<Vec<EntityId>>>)>);

impl PartialEq for SavedPoint {
    fn eq(&self, other: &Self) -> bool {
        match (&self.0, &other.0) {
            (Some((s1, r1)), Some((s2, r2))) => {
                s1 == s2 && r1.as_ref().map(Arc::as_ptr) == r2.as_ref().map(Arc::as_ptr)
            }
            (a, b) => a.is_none() && b.is_none(),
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
        self.0.as_ref().is_some_and(|a| a.rows > 0)
    }
}

impl Drop for AnnouncedRowsScope {
    fn drop(&mut self) {
        let ended = ANNOUNCED_ROWS.with(|s| std::mem::replace(&mut *s.borrow_mut(), self.0.take()));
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
    fn busy_backoff_ms(misses: u32) -> u64 {
        let shift = misses.saturating_sub(1).min(4);
        FIRST_PUBLICATION_BUSY_BACKOFF_BASE_MS
            .saturating_mul(1u64 << shift)
            .min(FIRST_PUBLICATION_BUSY_BACKOFF_MAX_MS)
    }
    fn try_claim(&mut self, c: &str, now: u64) -> Option<(u8, u32)> {
        let s = self.collections.entry(c.to_owned()).or_default();
        if s.in_flight_claims > 0 {
            self.telemetry.handoff_coalesced += 1;
            return None;
        }
        if s.attempts >= 2
            || (s.attempts > 0
                && now.saturating_sub(s.last_attempt_ms) < VOLUME_CHECKPOINT_WARNING_MS)
            || now < s.next_retry_after_ms
        {
            return None;
        }
        s.in_flight_claims = 1;
        self.telemetry.asked += 1;
        Some((s.attempts, s.busy_misses))
    }
    fn note_busy(&mut self, c: &str, now: u64) -> (u32, u64) {
        let s = self.collections.entry(c.to_owned()).or_default();
        s.in_flight_claims = s.in_flight_claims.saturating_sub(1);
        s.busy_misses = s.busy_misses.saturating_add(1);
        let backoff = Self::busy_backoff_ms(s.busy_misses);
        s.next_retry_after_ms = now.saturating_add(backoff);
        self.telemetry.busy += 1;
        (s.busy_misses, backoff)
    }
    fn note_started(&mut self, c: &str, now: u64) -> u8 {
        let s = self.collections.entry(c.to_owned()).or_default();
        s.attempts = s.attempts.saturating_add(1);
        s.last_attempt_ms = now;
        (s.busy_misses, s.next_retry_after_ms) = (0, 0);
        s.attempts
    }
    fn note_finished(&mut self, c: &str, installed: bool) -> FirstPublicationTelemetry {
        self.release_staging_claim(c);
        if installed {
            self.telemetry.installed += 1;
        }
        self.telemetry
    }
    fn acquire_staging_claim(&mut self, c: &str) {
        let s = self.collections.entry(c.to_owned()).or_default();
        s.in_flight_claims = s.in_flight_claims.saturating_add(1);
    }
    fn release_staging_claim(&mut self, c: &str) {
        if let Some(s) = self.collections.get_mut(c) {
            s.in_flight_claims = s.in_flight_claims.saturating_sub(1);
        }
    }
    fn recently_first_published(&self, c: &str, now: u64, window: u64) -> bool {
        self.collections
            .get(c)
            .is_some_and(|s| s.attempts > 0 && now.saturating_sub(s.last_attempt_ms) < window)
    }
    fn record_lock_timings(&mut self, wait_us: u64, hold_us: u64) {
        let t = &mut self.telemetry;
        t.outer_lock_wait_us_max = t.outer_lock_wait_us_max.max(wait_us);
        t.outer_lock_hold_us_max = t.outer_lock_hold_us_max.max(hold_us);
        sat_add(&mut t.outer_lock_hold_us_total, hold_us);
    }
}

pub(super) struct StagingFirstPublicationGuard {
    tracker: Arc<Mutex<FirstPublicationTracker>>,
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
        if !self.started {
            self.started = true;
            self.store.start_first_publication(&self.collection, true);
        }
    }
}

impl Drop for FirstPublicationHandoff {
    fn drop(&mut self) {
        self.store
            .finish_first_publication(&self.collection, self.started, true);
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
        Some(FirstPublicationHandoff {
            store,
            collection: std::mem::take(&mut self.collection),
            started: false,
        })
    }
    pub(crate) fn try_into_volume_delta_handoff(
        mut self,
        store: Arc<UnifiedStore>,
    ) -> Result<VolumeDeltaHandoff, Self> {
        if self.first_publication
            || self.started
            || self.handed_off
            || !store.volume_deltas.try_claim(&self.collection)
        {
            return Err(self);
        }
        self.handed_off = true;
        Ok(VolumeDeltaHandoff {
            store,
            collection: std::mem::take(&mut self.collection),
            completed: false,
        })
    }
    pub(crate) fn mark_started(&mut self) {
        if self.first_publication && !self.started && !self.handed_off {
            self.started = true;
            self.store.start_first_publication(&self.collection, false);
        }
    }
}

impl Drop for VolumeCheckpointTrigger<'_> {
    fn drop(&mut self) {
        if self.first_publication && !self.handed_off {
            self.store
                .finish_first_publication(&self.collection, self.started, false);
        }
    }
}

pub(in crate::storage::unified) struct MaintenanceSpend {
    since: Instant,
    rows: usize,
    mutations: u64,
    reported: bool,
    pending: Option<PendingRows>,
}

impl MaintenanceSpend {
    fn new() -> Self {
        Self {
            since: Instant::now(),
            rows: 0,
            mutations: 0,
            reported: false,
            pending: None,
        }
    }
}

struct PendingRows {
    segments: Vec<(u64, u64)>,
    deferred: Arc<Vec<EntityId>>,
    mutations: u64,
    removed: usize,
    rows: Option<usize>,
}

fn is_recently_deferred(version: &CheckpointVersion) -> bool {
    version
        .publication_deferral
        .as_ref()
        .is_some_and(|d| d.last.elapsed() < VOLUME_CHECKPOINT_DEFERRAL_BACKOFF)
}

fn record_primary_change(changes: &mut Option<PrimaryChanges>, id: EntityId, is_insert: bool) {
    if let Some(d) = changes {
        if is_insert {
            d.shifted_from = Some(d.shifted_from.map_or(id.raw(), |old| old.min(id.raw())));
        } else {
            d.replacements.push(id.raw());
        }
    }
}

fn count_batch_page_reads<T>(f: impl FnOnce() -> T) -> T {
    #[cfg(test)]
    {
        BATCH_PAGE_READS.with(|reads| {
            let Some(before) = reads.get() else {
                return f();
            };
            let (result, work) = reddb_engine::storage::scan_metrics::capture(f);
            reads.set(Some(before + work.logical_page_reads));
            result
        })
    }
    #[cfg(not(test))]
    {
        f()
    }
}

impl UnifiedStore {
    fn start_first_publication(&self, c: &str, handoff: bool) {
        let attempt = self
            .first_publications
            .lock()
            .note_started(c, crate::utils::now_unix_millis());
        tracing::debug!(target: "reddb::checkpoint", collection = %c, attempt, handoff, "first_publication_started");
    }
    fn finish_first_publication(&self, c: &str, started: bool, handoff: bool) {
        if !started {
            let (busy_misses, retry_in_ms) = self
                .first_publications
                .lock()
                .note_busy(c, crate::utils::now_unix_millis());
            tracing::debug!(
                target: "reddb::checkpoint", collection = %c, busy_misses, retry_in_ms, handoff,
                "first_publication_deferred"
            );
            return;
        }
        let installed = self
            .get_collection(c)
            .is_some_and(|m| m.backing_root_page().unwrap_or(0) != 0);
        let t = self.first_publications.lock().note_finished(c, installed);
        macro_rules! log_fp {
            ($m:ident, $c:ident, $inst:ident, $t:ident, $msg:tt $(, target: $tgt:tt)?) => {
                tracing::$m!(
                    $(target: $tgt,)?
                    collection = %$c, installed = $inst, asked = $t.asked, busy = $t.busy,
                    installed_total = $t.installed, handoff_enqueued = $t.handoff_enqueued,
                    handoff_coalesced = $t.handoff_coalesced,
                    handoff_inline_fallback = $t.handoff_inline_fallback,
                    outer_lock_wait_us_max = $t.outer_lock_wait_us_max,
                    outer_lock_hold_us_max = $t.outer_lock_hold_us_max,
                    outer_lock_hold_us_total = $t.outer_lock_hold_us_total,
                    $msg
                );
            };
        }
        if handoff {
            log_fp!(info, c, installed, t, "first_publication_handoff_finished", target: "reddb::checkpoint");
        } else {
            log_fp!(debug, c, installed, t, "first_publication_finished");
        }
    }
    fn large_collections(
        &self,
        mut keep: impl FnMut(&str, &Arc<SegmentManager>) -> bool,
    ) -> Vec<(String, Arc<SegmentManager>)> {
        self.resident
            .collections
            .read()
            .iter()
            .filter(|(n, m)| m.count() as u64 > MAINTENANCE_PACED_FROM_ROWS && keep(n, m))
            .map(|(n, m)| (n.clone(), Arc::clone(m)))
            .collect()
    }
    fn trigger(
        &self,
        collection: String,
        first_publication: bool,
        pending_rows: usize,
        headroom_critical: bool,
    ) -> VolumeCheckpointTrigger<'_> {
        VolumeCheckpointTrigger {
            store: self,
            collection,
            first_publication,
            pending_rows,
            headroom_critical,
            started: false,
            handed_off: false,
        }
    }
    fn make_handoff(self: &Arc<Self>, c: &str) -> VolumeDeltaHandoff {
        VolumeDeltaHandoff {
            store: Arc::clone(self),
            collection: c.to_owned(),
            completed: false,
        }
    }
    pub(super) fn posting_limits(&self) -> PostingLimits {
        PostingLimits::for_memory(self.config.resident_memory_bytes_max)
    }
    fn delta_room(&self, c: &str) -> DeltaRoom {
        let trees = self
            .key_indices
            .read()
            .get(c)
            .map_or(1, |k| k.secondary.len() + usize::from(k.indexed));
        let entry = self.volume_deltas.entry_bytes(c);
        DeltaRoom::of(
            self.posting_limits()
                .rows(trees, entry)
                .clamp(CHECKPOINT_BATCH_ROWS, CHECKPOINT_MUTATIONS_MAX),
        )
    }
    pub(crate) fn maintenance_allowance(&self, collection: &str) -> usize {
        self.maintenance_allowance_up_to(collection, usize::MAX)
    }
    pub(crate) fn maintenance_allowance_up_to(&self, collection: &str, wanted: usize) -> usize {
        if self.pager.is_none() {
            return usize::MAX;
        }
        let c = Self::canonical_collection(collection);
        let Some(mgr) = self.get_collection(c) else {
            return usize::MAX;
        };
        if mgr.count() as u64 <= MAINTENANCE_PACED_FROM_ROWS {
            return usize::MAX;
        }
        if self.volume_deltas.is_in_flight(c) {
            return 0;
        }
        let mut all = self.maintenance_spent.lock();
        let p = all
            .entry(c.to_string())
            .or_insert_with(MaintenanceSpend::new);
        let Some(mut pending) =
            self.checkpoint_pending_rows_at_most(c, &mgr, &mut p.pending, false)
        else {
            return usize::MAX;
        };
        if p.since.elapsed() >= MAINTENANCE_PERIOD_MAX {
            (p.since, p.rows, p.reported) = (Instant::now(), 0, false);
        }
        let spent = p.rows;
        let by_stmt = self
            .checkpoint_mutations(c, &mgr)
            .saturating_sub(p.mutations);
        let following = usize::try_from(by_stmt)
            .unwrap_or(usize::MAX)
            .saturating_sub(spent);
        let room = self.delta_room(c);
        let share = |pend: usize| {
            let delta = room
                .rows
                .saturating_sub(STATEMENT_ROWS_RESERVED)
                .saturating_sub(pend);
            MAINTENANCE_ROWS_PER_CHECKPOINT
                .saturating_sub(spent)
                .max(following.min(room.due.saturating_sub(pend)))
                .min(delta)
                .max(MAINTENANCE_ROWS_FLOOR.saturating_sub(spent))
        };
        if share(pending) < wanted.min(share(0)) {
            let Some(counted) = self.checkpoint_pending_rows_at_most(c, &mgr, &mut p.pending, true)
            else {
                return usize::MAX;
            };
            pending = counted;
        }
        let allowance = share(pending).min(wanted);
        if allowance == 0 && !p.reported {
            p.reported = true;
            tracing::info!(target: "reddb::maintenance", collection = c, rows = p.rows, "maintenance waits for the next checkpoint");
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
    fn ref_bytes(&self) -> usize {
        self.checkpoint_durable_rows
            .read()
            .references
            .memory_bytes()
    }
    fn refs_critical(&self, bytes: usize) -> bool {
        bytes >= (self.row_references_limit() / 4) * 3
    }
    fn outgrowing_collection(
        &self,
        without_room: Option<&str>,
    ) -> Option<VolumeCheckpointTrigger<'_>> {
        self.pager.as_ref()?;
        let now = crate::utils::now_unix_millis();
        let last = self.delta_sampled_ms.load(Ordering::Relaxed);
        let sampled = || {
            let clk = &self.delta_sampled_ms;
            clk.compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
        };
        if without_room.is_none() && (now.saturating_sub(last) < DELTA_SAMPLE_MS || !sampled()) {
            return None;
        }
        let large = self.large_collections(|n, _| without_room.is_none_or(|one| one == n));
        if large.is_empty() {
            return None;
        }
        let vd = &self.volume_deltas;
        let rb = self.ref_bytes();
        let refs_due = rb >= (self.row_references_limit() / 32) * 21;
        let refs_crit = self.refs_critical(rb);
        let wal_bytes = self.wal_bytes();
        let wal_half = self.reader_deferral_wal_bytes_max() / 2;
        let seg_bytes = self.segment_memory_bytes();
        let cooldown = vd.heavy_sorted_cooldown_active();
        let mem_limit = self.config.resident_memory_bytes_max;
        let server_hr = mem_limit.is_some_and(|l| l > 512 * 1024 * 1024);
        let deferred: HashSet<String> = {
            let vers = self.checkpoint_versions.read();
            vers.iter()
                .filter(|(_, v)| is_recently_deferred(v))
                .map(|(n, _)| n.clone())
                .collect()
        };
        large.into_iter().find_map(|(name, mgr)| {
            if deferred.contains(name.as_str()) {
                return None;
            }
            if mem_limit.is_some() && mgr.backing_root_page().unwrap_or(0) == 0 {
                return self
                    .first_publication_due(&name, now)
                    .then(|| self.trigger(name, true, 0, false));
            }
            let maint = self
                .maintenance_spent
                .lock()
                .get(&name)
                .map_or(0, |p| p.rows);
            let muts = self
                .checkpoint_mutations(&name, &mgr)
                .saturating_add(maint as u64);
            let room = self.delta_room(&name);
            let dirty = {
                let d = self.checkpoint_durable_rows.read();
                d.dirty_bytes_by_collection.get(&name).copied().unwrap_or(0)
            };
            let dirty_due = server_hr
                && muts >= OFF_LOCK_DELTA_BYTES_MIN_ROWS as u64
                && dirty >= OFF_LOCK_DELTA_TRIGGER_BYTES as u64;
            let ample = server_hr
                && !refs_due
                && !dirty_due
                && muts < room.writers_wait as u64
                && wal_bytes < wal_half
                && mem_limit.is_some_and(|l| seg_bytes < l / 4);
            if ample && without_room.is_none() {
                let fp_recent = || {
                    let fp = self.first_publications.lock();
                    fp.recently_first_published(&name, now, VOLUME_CHECKPOINT_WARNING_MS)
                };
                if cooldown || (mgr.count() as u64 <= SHORT_COPY_ROWS && fp_recent()) {
                    return None;
                }
            }
            const BMIN: usize = OFF_LOCK_DELTA_BYTES_MIN_ROWS;
            let (due, slot): (usize, fn(&mut VolumeDeltaTelemetry) -> &mut u64) = if refs_crit {
                (CHECKPOINT_BATCH_ROWS, |t| &mut t.trigger_refs_critical)
            } else if refs_due {
                (CHECKPOINT_BATCH_ROWS, |t| &mut t.trigger_refs_handoff)
            } else if dirty_due {
                (BMIN, |t| &mut t.trigger_dirty_bytes)
            } else if server_hr && !cooldown {
                (room.early, |t| &mut t.trigger_rows_early)
            } else {
                (room.due, |t| &mut t.trigger_rows_standard)
            };
            let due = if without_room.is_some() {
                due.min(CHECKPOINT_BATCH_ROWS)
            } else {
                due
            };
            if muts < due as u64 {
                return None;
            }
            let in_flight = vd.is_in_flight(&name);
            let thresh = if in_flight && !refs_crit {
                room.writers_wait
            } else {
                due
            };
            let under_bound = self
                .checkpoint_row_bound(&name, &mgr)
                .is_some_and(|r| r < thresh);
            if (in_flight && muts < room.writers_wait as u64) || under_bound {
                if in_flight {
                    vd.note_coalesced();
                }
                return None;
            }
            let pending = {
                let mut all = self.maintenance_spent.lock();
                let sp = all
                    .entry(name.clone())
                    .or_insert_with(MaintenanceSpend::new);
                let mut at =
                    |ex| self.checkpoint_pending_rows_at_most(&name, &mgr, &mut sp.pending, ex);
                if at(false)? < due {
                    return None;
                }
                at(true).filter(|&r| r >= due)?
            };
            if !mgr.backing_is_free() {
                return None;
            }
            let critical = refs_crit || pending >= room.writers_wait;
            if vd.is_in_flight(&name) && !critical {
                vd.note_coalesced();
                return None;
            }
            vd.record_trigger(slot, critical);
            Some(self.trigger(name, false, pending, critical))
        })
    }
    pub(crate) fn await_readers_of_changed_collections(
        &self,
        patience: Duration,
    ) -> Option<String> {
        if self.pager.is_none() || self.config.resident_memory_bytes_max.is_none() {
            return None;
        }
        let changed = self.large_collections(|n, m| self.checkpoint_mutations(n, m) > 0);
        let started = Instant::now();
        loop {
            let Some((read, _)) = changed.iter().find(|(_, m)| !m.backing_is_free()) else {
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
                let waited_ms = started.elapsed().as_millis() as u64;
                tracing::info!(collection = %read, waited_ms, "checkpoint begins while a scan still holds a collection");
                return Some(read.clone());
            }
            std::thread::sleep(Duration::from_millis(2));
        }
    }
    pub(crate) fn chunks_checkpoint_by_volume(&self, collection: &str, rows: usize) -> bool {
        if self.pager.is_none() || self.config.resident_memory_bytes_max.is_none() {
            return false;
        }
        let Some(mgr) = self.get_collection(collection) else {
            return false;
        };
        let stored = mgr.count() as u64;
        stored > SHORT_COPY_ROWS
            || (stored > MAINTENANCE_PACED_FROM_ROWS
                && (rows as u64).saturating_mul(COPIED_ROWS_PER_UPDATED_ROW) <= stored)
    }
    fn first_publication_due(&self, c: &str, now: u64) -> bool {
        let Some((prior_attempts, prior_busy)) = self.first_publications.lock().try_claim(c, now)
        else {
            return false;
        };
        tracing::debug!(
            collection = c,
            prior_attempts,
            prior_busy,
            "first_publication_due: claiming initial paged backing publication"
        );
        true
    }
    pub(super) fn claim_staging_first_publication(
        &self,
        c: &str,
        mgr: &Arc<SegmentManager>,
        revs: Vec<(u64, u64)>,
    ) -> StagingFirstPublicationGuard {
        self.first_publications.lock().acquire_staging_claim(c);
        let staging_id = self.volume_deltas.register_first_pub_staging(mgr, revs);
        StagingFirstPublicationGuard {
            tracker: Arc::clone(&self.first_publications),
            coordinator: Arc::clone(&self.volume_deltas),
            collection: c.to_owned(),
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
        let mut fp = self.first_publications.lock();
        fp.telemetry.handoff_inline_fallback += 1;
    }
    pub(crate) fn volume_delta_telemetry(&self) -> VolumeDeltaTelemetry {
        self.volume_deltas.telemetry()
    }
    pub(crate) fn note_volume_delta_inline_fallback(&self) {
        self.volume_deltas.note_inline_fallback();
    }
    pub(crate) fn wait_for_in_flight_volume_delta(&self, c: &str, max_wait: Duration) {
        self.volume_deltas.wait_while_in_flight(c, max_wait);
    }
    pub(crate) fn is_volume_delta_in_flight(&self, c: &str) -> bool {
        self.volume_deltas.is_in_flight(c)
    }
    pub(crate) fn claim_delta_for_maintenance(
        self: &Arc<Self>,
        c: &str,
    ) -> Option<VolumeDeltaHandoff> {
        let mgr = self.get_collection(c)?;
        let def = self
            .checkpoint_versions
            .read()
            .get(c)
            .is_some_and(is_recently_deferred);
        let vd = &self.volume_deltas;
        (!def && mgr.backing_is_free() && !vd.heavy_sorted_cooldown_active() && vd.try_claim(c))
            .then(|| self.make_handoff(c))
    }
    #[cfg(test)]
    pub(crate) fn claim_volume_delta_handoff_for_test(
        self: &Arc<Self>,
        c: &str,
    ) -> Option<VolumeDeltaHandoff> {
        self.volume_deltas
            .try_claim(c)
            .then(|| self.make_handoff(c))
    }
    #[cfg(test)]
    pub(crate) fn record_sparse_delta_phases_for_test(
        &self,
        v: u64,
        d: u64,
        p: u64,
        b: u64,
        s: u64,
    ) {
        self.volume_deltas.record_sparse_delta_phases(v, d, p, b, s);
    }
    #[cfg(test)]
    pub(crate) fn reset_delta_sample_clock_for_test(&self) {
        self.delta_sampled_ms.store(0, Ordering::Relaxed);
    }
    #[cfg(test)]
    pub(crate) fn record_recent_first_publication_for_test(&self, c: &str) {
        let now = crate::utils::now_unix_millis();
        self.first_publications.lock().note_started(c, now);
    }
    #[cfg(test)]
    pub(crate) fn expire_heavy_sorted_cooldown_for_test(&self) {
        let past = Instant::now().checked_sub(VOLUME_DELTA_HEAVY_SORTED_COOLDOWN);
        self.volume_deltas.state.lock().last_heavy_sorted_delta_at = past;
    }
    #[cfg(test)]
    pub(crate) fn heavy_sorted_cooldown_active_for_test(&self) -> bool {
        self.volume_deltas.heavy_sorted_cooldown_active()
    }
    pub(crate) fn note_volume_delta_pace_skipped_unrelated(&self) {
        self.volume_deltas.note_pace_skipped_unrelated();
    }
    pub(crate) fn admit_rows(&self, collection: &str, rows: usize, max_wait: Duration) -> bool {
        if rows <= ROWS_NOT_ANNOUNCED || ANNOUNCED_ROWS.with(|s| s.borrow().is_some()) {
            return true;
        }
        let c = Self::canonical_collection(collection);
        let Some(mgr) = self.get_collection(c) else {
            return true;
        };
        if mgr.count() as u64 <= MAINTENANCE_PACED_FROM_ROWS {
            return true;
        }
        let (vd, started) = (&self.volume_deltas, Instant::now());
        loop {
            let ended = vd.announced_rows_ended();
            let lim = self.announced_rows_limit(c);
            let room = self
                .rows_of_next_delta(c, &mgr)
                .map(|n| lim.saturating_sub(n));
            let rows = rows.min(lim / 2);
            let refused = match vd.announce_rows(c, rows, room.unwrap_or(usize::MAX), ended) {
                Ok(a) => {
                    ANNOUNCED_ROWS.with(|s| *s.borrow_mut() = Some(a));
                    #[cfg(test)]
                    if let Some(room) = room {
                        self.note_room_event(c, &format!("has room {room} for {rows}"));
                    }
                    return true;
                }
                Err(r) => r,
            };
            let left = max_wait.saturating_sub(started.elapsed());
            if left.is_zero() {
                return false;
            }
            match refused {
                NoRoom::CountAgain => {}
                NoRoom::ForAnnounced => vd.wait_for_announced_rows(c, ended, left),
                NoRoom::ForChanges if vd.is_in_flight(c) => vd.wait_while_in_flight(c, left),
                NoRoom::ForChanges => return false,
            }
        }
    }
    pub(crate) fn announce_rows_without_room(&self, collection: &str, rows: usize) {
        if ANNOUNCED_ROWS.with(|s| s.borrow().is_some()) {
            return;
        }
        let c = Self::canonical_collection(collection);
        let rows = rows.min(self.announced_rows_limit(c) / 2);
        let ended = self.volume_deltas.announced_rows_ended();
        if let Ok(a) = self.volume_deltas.announce_rows(c, rows, usize::MAX, ended) {
            ANNOUNCED_ROWS.with(|s| *s.borrow_mut() = Some(a));
        }
    }
    fn announced_rows_limit(&self, c: &str) -> usize {
        let r = self.delta_room(c);
        r.rows
            .saturating_sub(STATEMENT_ROWS_RESERVED)
            .max(r.writers_wait)
    }
    pub(crate) fn checkpoint_makes_room(&self, collection: &str, saved: &SavedPoint) -> bool {
        let c = Self::canonical_collection(collection);
        self.volume_deltas.is_in_flight(c) || self.saved_point(c) != *saved
    }
    #[cfg(test)]
    pub(crate) fn note_room_event(&self, collection: &str, what: &str) {
        let c = Self::canonical_collection(collection);
        let mgr = self.get_collection(c).expect("");
        let ev = format!(
            "{:?} {what}: {} mutations, bound {:?}, {} announced, checkpoint in flight {}, base free {}, saved {:?}, now {:?}",
            std::thread::current().id(),
            self.checkpoint_mutations(c, &mgr),
            self.checkpoint_row_bound(c, &mgr),
            self.announced_rows_for_test(c),
            self.volume_deltas.is_in_flight(c),
            mgr.backing_is_free(),
            self.saved_point(c).0.map(|(s, r)| (s, r.map(|r| Arc::as_ptr(&r)))),
            mgr.checkpoint_revisions()
        );
        self.volume_deltas.room_events.lock().push(ev);
    }
    #[cfg(test)]
    pub(crate) fn room_events_for_test(&self) -> Vec<String> {
        self.volume_deltas.room_events.lock().clone()
    }
    pub(crate) fn saved_point(&self, collection: &str) -> SavedPoint {
        let vers = self.checkpoint_versions.read();
        let c = Self::canonical_collection(collection);
        SavedPoint(
            vers.get(c)
                .map(|v| (v.segments.clone(), v.deferred_rows.clone())),
        )
    }
    fn rows_of_next_delta(&self, c: &str, mgr: &Arc<SegmentManager>) -> Option<usize> {
        if mgr.backing_root_page().unwrap_or(0) == 0 {
            return None;
        }
        self.checkpoint_row_bound(c, mgr).or_else(|| {
            usize::try_from(self.checkpoint_mutations(c, mgr))
                .ok()
                .filter(|&r| r <= CHECKPOINT_MUTATIONS_MAX)
        })
    }
    pub(super) fn announced_rows_arrived(&self, c: &str, rows: usize) {
        ANNOUNCED_ROWS.with(|slot| {
            if let Some(a) = slot.borrow_mut().as_mut().filter(|a| {
                a.rows > 0 && a.collection == c && Arc::ptr_eq(&a.coordinator, &self.volume_deltas)
            }) {
                let arrived = rows.min(a.rows);
                a.rows -= arrived;
                self.volume_deltas.take_back_announced_rows(c, arrived);
            }
        });
    }
    #[cfg(test)]
    pub(crate) fn announced_rows_for_test(&self, c: &str) -> usize {
        let s = self.volume_deltas.state.lock();
        s.announced_rows.get(c).copied().unwrap_or(0)
    }
    #[cfg(test)]
    pub(crate) fn next_checkpoint_is_a_delta_for_test(&self, c: &str) -> bool {
        let mgr = self.get_collection(c).expect("collection");
        loop {
            let before = self.saved_point(c);
            if self.checkpoint_pending_rows(c, &mgr).is_some() {
                return true;
            }
            if self.saved_point(c) == before {
                return false;
            }
        }
    }
    pub(crate) fn pace_in_flight_volume_deltas(
        &self,
        touches: impl Fn(&str) -> bool,
        max_wait: Duration,
    ) {
        let vd = &self.volume_deltas;
        if vd.has_in_flight() {
            for name in vd.in_flight_collections() {
                if !touches(&name) {
                    vd.note_pace_skipped_unrelated();
                    continue;
                }
                let Some(mgr) = self.get_collection(&name) else {
                    continue;
                };
                let wait_at = self.delta_room(&name).writers_wait;
                let high = self.refs_critical(self.ref_bytes())
                    || self
                        .checkpoint_row_bound(&name, &mgr)
                        .is_none_or(|r| r >= wait_at);
                if self.checkpoint_mutations(&name, &mgr) >= wait_at as u64 && high {
                    vd.wait_while_in_flight(&name, max_wait);
                }
            }
        }
        if vd.has_in_flight_staging() {
            let drained = vd.try_drain_first_pub_staging();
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
    fn matched_checkpoint_version(
        &self,
        name: &str,
        mgr: &Arc<SegmentManager>,
    ) -> Option<(Vec<(u64, u64)>, Arc<Vec<EntityId>>)> {
        let vers = self.checkpoint_versions.read();
        let prev = vers.get(name)?;
        if !prev.manager.ptr_eq(&Arc::downgrade(mgr)) {
            return None;
        }
        Some((
            prev.segments.clone(),
            Arc::clone(prev.deferred_rows.as_ref()?),
        ))
    }
    fn checkpoint_row_bound(&self, name: &str, mgr: &Arc<SegmentManager>) -> Option<usize> {
        let (segs, def) = self.matched_checkpoint_version(name, mgr)?;
        Some(mgr.checkpoint_row_bound(&segs)?.saturating_add(def.len()))
    }
    fn checkpoint_mutations(&self, c: &str, mgr: &Arc<SegmentManager>) -> u64 {
        let before: HashMap<u64, u64> = {
            let vers = self.checkpoint_versions.read();
            let Some(prev) = vers.get(c) else {
                return 0;
            };
            prev.segments.iter().copied().collect()
        };
        let revs = mgr.checkpoint_revisions();
        revs.into_iter()
            .map(|(s, r)| r.saturating_sub(before.get(&s).copied().unwrap_or(0)))
            .sum()
    }
    pub(crate) fn mutations_since_checkpoint(&self, collection: &str) -> u64 {
        let c = Self::canonical_collection(collection);
        self.get_collection(c)
            .map_or(0, |m| self.checkpoint_mutations(c, &m))
    }
    pub(crate) fn note_volume_checkpoint(&self) -> Option<u64> {
        let now = crate::utils::now_unix_millis();
        let prev = self.volume_checkpoint_ms.swap(now, Ordering::Relaxed);
        let apart = now.saturating_sub(prev);
        let warned = self.volume_warned_ms.load(Ordering::Relaxed);
        if prev == 0
            || apart >= VOLUME_CHECKPOINT_WARNING_MS
            || now.saturating_sub(warned) < VOLUME_WARNING_EVERY_MS
        {
            return None;
        }
        self.volume_warned_ms.store(now, Ordering::Relaxed);
        Some(apart / 1_000)
    }
    pub(crate) fn charge_maintenance(&self, collection: &str, rows: usize, before: u64) {
        if rows == 0 || self.pager.is_none() {
            return;
        }
        let c = Self::canonical_collection(collection);
        let muts = self.mutations_since_checkpoint(c).saturating_sub(before);
        let mut all = self.maintenance_spent.lock();
        let p = all
            .entry(c.to_string())
            .or_insert_with(MaintenanceSpend::new);
        p.rows = p.rows.saturating_add(rows);
        sat_add(&mut p.mutations, muts);
    }
    fn checkpoint_pending_rows_at_most(
        &self,
        c: &str,
        mgr: &Arc<SegmentManager>,
        last: &mut Option<PendingRows>,
        exact: bool,
    ) -> Option<usize> {
        let mutations = self.checkpoint_mutations(c, mgr);
        let removed = mgr.backing_removed_count();
        let (segments, deferred) = {
            let vers = self.checkpoint_versions.read();
            let prev = vers.get(c)?;
            let def = prev.deferred_rows.as_ref()?;
            if !prev.manager.ptr_eq(&Arc::downgrade(mgr)) {
                return None;
            }
            let cached = last
                .as_ref()
                .filter(|l| l.segments == prev.segments && Arc::ptr_eq(&l.deferred, def));
            if let Some(l) = cached {
                let rows = l.rows?;
                let dm =
                    usize::try_from(mutations.saturating_sub(l.mutations)).unwrap_or(usize::MAX);
                let since = dm.saturating_add(removed.saturating_sub(l.removed));
                if since == 0 || !exact {
                    return Some(rows.saturating_add(since));
                }
            }
            (prev.segments.clone(), Arc::clone(def))
        };
        let rows = self.checkpoint_pending_rows(c, mgr);
        *last = Some(PendingRows {
            segments,
            deferred,
            mutations,
            removed,
            rows,
        });
        rows
    }
    fn checkpoint_pending_rows(&self, c: &str, mgr: &Arc<SegmentManager>) -> Option<usize> {
        let (segs, def) = self.matched_checkpoint_version(c, mgr)?;
        #[cfg(test)]
        PENDING_ROW_COUNTS.with(|n| n.set(n.get() + 1));
        let mut rows: HashSet<_> = mgr.checkpoint_mutations_since(&segs)?.into_iter().collect();
        rows.extend(def.iter().copied());
        rows.extend(mgr.backing_removed_rows());
        Some(rows.len())
    }
}

impl super::commit::DeferredStoreWalActions {
    pub(crate) fn touched_collections(&self, out: &mut Vec<String>) {
        use StoreWalAction as A;
        for a in &self.actions {
            let name = match a {
                A::CreateCollection { name } | A::DropCollection { name } => name,
                A::UpsertEntityRecord { collection: n, .. }
                | A::DeleteEntityRecord { collection: n, .. }
                | A::BulkUpsertEntityRecords { collection: n, .. }
                | A::RefreshCollection { collection: n, .. }
                | A::BulkStampXmax { collection: n, .. }
                | A::BulkDeleteEntityRecords { collection: n, .. } => n,
                A::SetAuxMetadata { .. } => continue,
            };
            if !out.iter().any(|e| e == name) {
                out.push(name.to_owned());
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
    references: WalRowReferences,
}

impl DurableRows {
    pub(super) fn record_dirty_bytes(&mut self, c: &str, bytes: u64) {
        if bytes != 0 {
            let e = self
                .dirty_bytes_by_collection
                .entry(c.to_owned())
                .or_insert(0);
            sat_add(e, bytes);
        }
    }
    pub(super) fn has_cached_rows(&self) -> bool {
        !self.rows.is_empty()
    }
    pub(super) fn get_cached_row(&self, c: &str, id: EntityId) -> Option<&Vec<u8>> {
        self.rows.get(&(c.to_owned(), id))
    }
    pub(super) fn get_reference(&self, c: &str, id: EntityId) -> Option<WalRowReference> {
        self.references.get(c, id)
    }
    pub(super) fn memory_bytes(&self) -> usize {
        self.bytes + self.references.memory_bytes()
    }
    fn bytes_after_insert(&self, key: &(String, EntityId), cap: usize) -> usize {
        let prev = self.rows.get(key);
        let ov = key.0.len() + 128;
        let extra = usize::from(prev.is_none()) * ov
            + usize::from(!self.collection_rows.contains_key(&key.0)) * ov;
        self.bytes
            .saturating_sub(prev.map_or(0, Vec::capacity))
            .saturating_add(cap)
            .saturating_add(extra)
    }
    fn forget_collection(&mut self, c: &str) {
        if self.collection_rows.remove(c).is_none() {
            return;
        }
        let mut reclaimed = c.len() + 128;
        self.rows.retain(|(name, _), rec| {
            if name != c {
                return true;
            }
            reclaimed += rec.capacity() + name.len() + 128;
            false
        });
        self.rows.shrink_to_fit();
        self.collection_rows.shrink_to_fit();
        self.bytes = self.bytes.saturating_sub(reclaimed);
    }
    fn insert_record(&mut self, c: &str, id: EntityId, rec: Vec<u8>, limit: usize) {
        let cap = rec.capacity();
        let standalone = cap.saturating_add(2 * (c.len() + 128));
        if standalone > limit {
            return;
        }
        let key = (c.to_owned(), id);
        let at_cap = self.collection_rows.get(c).copied().unwrap_or(0) == 1024;
        if !self.rows.contains_key(&key) && at_cap {
            self.forget_collection(c);
        }
        let mut bytes = self.bytes_after_insert(&key, cap);
        if bytes > limit {
            self.forget_collection(c);
            bytes = self.bytes_after_insert(&key, cap);
            if bytes > limit {
                let references = std::mem::take(&mut self.references);
                let dirty_bytes_by_collection = std::mem::take(&mut self.dirty_bytes_by_collection);
                *self = Self {
                    dirty_bytes_by_collection,
                    references,
                    ..Self::default()
                };
                bytes = standalone;
            }
        }
        if self.rows.insert(key, rec).is_none() {
            *self.collection_rows.entry(c.to_owned()).or_default() += 1;
        }
        self.bytes = bytes;
    }
    fn remember(&mut self, c: &str, rec: Vec<u8>, limit: usize) {
        let Ok(frame) = reddb_file::decode_native_entity_record_frame(&rec) else {
            return;
        };
        let entity = frame.map_or(rec.as_slice(), |f| f.entity);
        if let Ok(Some(id)) = super::checkpoint_wal::table_row_id(entity) {
            self.insert_record(c, id, rec, limit);
        }
    }
    fn remember_preparsed(&mut self, c: &str, id: EntityId, rec: &[u8], limit: usize) {
        if rec.len().saturating_add(2 * (c.len() + 128)) <= limit {
            self.insert_record(c, id, rec.to_vec(), limit);
        }
    }
}

fn without_excluded_deletions(e: &UnifiedEntity, excl: &HashSet<u64>) -> Option<UnifiedEntity> {
    let on_br = e
        .branch_version()
        .is_some_and(|b| b.deletions.iter().any(|(_, x)| excl.contains(x)));
    let on_main = excl.contains(&e.xmax);
    (on_main || on_br).then(|| {
        let mut norm = e.clone();
        if on_main {
            norm.set_xmax(0);
        }
        norm.retain_branch_deletions(|x| !excl.contains(&x));
        norm
    })
}

impl UnifiedStore {
    pub(super) fn delta_not_ready(
        &self,
        c: &str,
        mgr: &SegmentManager,
        changed: &[EntityId],
        excl: &HashSet<u64>,
        pending: &HashSet<EntityId>,
        has_def: bool,
    ) -> Option<&'static str> {
        let idxs = self
            .key_indices
            .read()
            .get(c)
            .map_or(0, |k| k.secondary.len());
        if !delta_fits(changed.len(), idxs, self.posting_limits()) {
            return Some("more changed rows than a delta takes");
        }
        let has_tree = self
            .btree_indices
            .read()
            .get(c)
            .is_some_and(|t| t.has_page_proofs() && t.root_page_id() != 0);
        if !has_tree {
            return Some("no published tree to apply a delta to");
        }
        let is_ts = changed
            .iter()
            .find_map(|&id| mgr.get_with(id, |e| matches!(&e.data, EntityData::TimeSeries(_))));
        if is_ts == Some(true) {
            let max = mgr
                .backing_source()
                .and_then(|b| b.max_entity_id())
                .map(|id| id.raw());
            let bad = has_def
                || mgr.backing_removed_count() != 0
                || changed.iter().any(|&id| {
                    pending.contains(&id)
                        || mgr.get_with(id, |e| {
                            super::checkpoint_cold_append::can_append_point(e, max, excl)
                        }) != Some(true)
                });
            if bad {
                return Some("point changes are not an append above the published IDs");
            }
        }
        let mut key = (c.to_owned(), EntityId::new(0));
        let mut without_proof = |rows: &[EntityId], ex: &HashSet<u64>| -> Vec<_> {
            let ret = self.checkpoint_durable_rows.read();
            rows.iter()
                .copied()
                .filter(|&id| {
                    key.1 = id;
                    !ret.rows.contains_key(&key)
                        && ret.references.get(c, id).is_none()
                        && mgr
                            .get_with(id, |r| r.xmin == 0 || !ex.contains(&r.xmin))
                            .unwrap_or(false)
                })
                .collect()
        };
        let missing = without_proof(changed, &Default::default());
        if missing.is_empty() {
            return None;
        }
        let ex = self
            .snapshot_manager
            .get()
            .map(|s| s.checkpoint_excluded_state().1)
            .unwrap_or_default();
        let missing = without_proof(&missing, &ex);
        (!self.published_as_they_are(c, mgr, &missing, &ex))
            .then_some("a changed row has no retained WAL record")
    }
    fn published_as_they_are(
        &self,
        c: &str,
        mgr: &SegmentManager,
        rows: &[EntityId],
        excl: &HashSet<u64>,
    ) -> bool {
        if rows.is_empty() {
            return true;
        }
        let Some(tree) = self.btree_indices.read().get(c).cloned() else {
            return false;
        };
        let (dense, fv, mut pub_p) = (
            self.dense_checkpoint_rows(c),
            self.format_version(),
            tree.sorted_probe(),
        );
        rows.iter().all(|&id| {
            let meta = mgr.get_metadata(id);
            let img = mgr.get_with(id, |e| {
                let norm = without_excluded_deletions(e, excl);
                let comp = dense.as_ref().and_then(|s| s(e));
                serialize_paged_entity_record_with_compression(
                    norm.as_ref().unwrap_or(e),
                    meta.as_ref(),
                    fv,
                    comp,
                )
            });
            img.is_none_or(|img| {
                pub_p
                    .get(&id.raw().to_be_bytes(), usize::MAX)
                    .is_ok_and(|x| x.as_ref() == Some(&img))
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
        let req = if rows < threshold { wal_limit? } else { 0 };
        let wal = self.wal_bytes();
        if wal < req
            || self
                .checkpoint_versions
                .read()
                .values()
                .any(is_recently_deferred)
        {
            return None;
        }
        Some((rows, wal))
    }
    fn checkpoint_rows_budget(&self) -> usize {
        let slots = self
            .config
            .page_cache_slots
            .unwrap_or_else(|| PagerConfig::default().cache_size);
        let bytes = slots.saturating_mul(crate::storage::engine::PAGE_SIZE) / 32;
        bytes.clamp(16 * 1024, 8 * 1024 * 1024)
    }
    fn row_references_limit(&self) -> usize {
        (self.checkpoint_rows_budget() / 2).max(ROW_REFERENCES_FLOOR_BYTES)
    }
    pub(super) fn remember_replayed_rows(&self, references: CheckpointWalBatch) {
        if self.pager.is_some() && self.commit.is_some() {
            let lim = self.row_references_limit();
            self.checkpoint_durable_rows
                .write()
                .references
                .remember(references, lim);
        }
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
        references: CheckpointWalBatch,
    ) {
        use StoreWalAction as A;
        if self.pager.is_none() || self.commit.is_none() {
            return;
        }
        let limit = self.checkpoint_rows_budget() / 2;
        let confirm = self.config.resident_memory_bytes_max.is_some() && !self.is_read_only();
        let mut removed: Vec<(String, EntityId)> = Vec::new();
        let total: usize = actions
            .iter()
            .map(|a| match a {
                A::UpsertEntityRecord { .. } => 1,
                A::BulkUpsertEntityRecords { records, .. } => records.len(),
                _ => 0,
            })
            .sum();
        let skip = total > CHECKPOINT_MUTATIONS_MAX;
        {
            let mut ret = self.checkpoint_durable_rows.write();
            ret.references
                .remember(references, self.row_references_limit());
            for action in actions {
                match action {
                    A::UpsertEntityRecord {
                        collection: c,
                        record: r,
                    } => {
                        ret.record_dirty_bytes(&c, r.len() as u64);
                        if !skip {
                            ret.remember(&c, r, limit);
                        }
                    }
                    A::BulkUpsertEntityRecords {
                        collection: c,
                        records,
                    } => {
                        ret.record_dirty_bytes(&c, records.iter().map(|r| r.len() as u64).sum());
                        if !skip {
                            for r in records {
                                ret.remember(&c, r, limit);
                            }
                        }
                    }
                    A::DeleteEntityRecord {
                        collection: c,
                        entity_id: id,
                    } if confirm => {
                        removed.push((c, EntityId::new(id)));
                    }
                    A::BulkDeleteEntityRecords {
                        collection: c,
                        entity_ids,
                    } if confirm => {
                        removed.extend(
                            entity_ids
                                .into_iter()
                                .map(|id| (c.clone(), EntityId::new(id))),
                        );
                    }
                    _ => {}
                }
            }
        }
        removed.sort_unstable_by(|l, r| l.0.cmp(&r.0));
        for grp in removed.chunk_by(|l, r| l.0 == r.0) {
            if let Some(mgr) = self.get_collection(&grp[0].0) {
                let ids: Vec<_> = grp.iter().map(|(_, id)| *id).collect();
                mgr.confirm_logged_removals(&ids);
            }
        }
    }
    pub(super) fn remember_precomputed_checkpoint_rows(
        &self,
        c: &str,
        bytes: &[u8],
        row_refs: &[PrecomputedWalRowRef],
        references: CheckpointWalBatch,
    ) {
        self.remember_precomputed_with_extra_checkpoint_rows(
            c,
            bytes,
            row_refs,
            Vec::new(),
            references,
        );
    }
    pub(super) fn remember_precomputed_with_extra_checkpoint_rows(
        &self,
        c: &str,
        bytes: &[u8],
        row_refs: &[PrecomputedWalRowRef],
        extra_actions: Vec<StoreWalAction>,
        references: CheckpointWalBatch,
    ) {
        use StoreWalAction as A;
        if self.pager.is_none() || self.commit.is_none() {
            return;
        }
        let limit = self.checkpoint_rows_budget() / 2;
        let confirm = self.config.resident_memory_bytes_max.is_some() && !self.is_read_only();
        let extra_total: usize = extra_actions
            .iter()
            .map(|a| match a {
                A::UpsertEntityRecord { .. } => 1,
                A::BulkUpsertEntityRecords { records, .. } => records.len(),
                _ => 0,
            })
            .sum();
        let skip = row_refs.len().saturating_add(extra_total) > CHECKPOINT_MUTATIONS_MAX;
        let mut removed: Vec<(String, EntityId)> = Vec::new();
        {
            let mut ret = self.checkpoint_durable_rows.write();
            ret.record_dirty_bytes(c, bytes.len() as u64);
            let all_refs = ret
                .references
                .remember(references, self.row_references_limit());
            if !skip && !all_refs {
                for r in row_refs {
                    if let Some(s) = bytes.get(r.offset..r.offset + r.length as usize) {
                        ret.remember_preparsed(c, r.entity_id, s, limit);
                    }
                }
            }
            for action in extra_actions {
                match action {
                    A::UpsertEntityRecord { collection, record } => {
                        ret.record_dirty_bytes(&collection, record.len() as u64);
                        if !skip && !all_refs {
                            ret.remember(&collection, record, limit);
                        }
                    }
                    A::BulkUpsertEntityRecords {
                        collection,
                        records,
                    } => {
                        ret.record_dirty_bytes(
                            &collection,
                            records.iter().map(|r| r.len() as u64).sum(),
                        );
                        if !skip && !all_refs {
                            for record in records {
                                ret.remember(&collection, record, limit);
                            }
                        }
                    }
                    A::DeleteEntityRecord {
                        collection,
                        entity_id: id,
                    } if confirm => {
                        removed.push((collection, EntityId::new(id)));
                    }
                    A::BulkDeleteEntityRecords {
                        collection,
                        entity_ids,
                    } if confirm => {
                        removed.extend(
                            entity_ids
                                .into_iter()
                                .map(|id| (collection.clone(), EntityId::new(id))),
                        );
                    }
                    _ => {}
                }
            }
        }
        if !removed.is_empty() {
            removed.sort_unstable_by(|l, r| l.0.cmp(&r.0));
            for grp in removed.chunk_by(|l, r| l.0 == r.0) {
                if let Some(mgr) = self.get_collection(&grp[0].0) {
                    let ids: Vec<_> = grp.iter().map(|(_, id)| *id).collect();
                    mgr.confirm_logged_removals(&ids);
                }
            }
        }
    }
    pub(crate) fn checkpoint_deferred_rows(&self) -> DeferredRowsByCollection {
        let vers = self.checkpoint_versions.read();
        vers.iter()
            .filter(|(_, v)| v.has_unprojected_rows || v.publication_deferral.is_some())
            .map(|(n, v)| {
                let def = v
                    .deferred_rows
                    .as_ref()
                    .filter(|_| v.publication_deferral.is_none());
                (n.clone(), def.map(|r| r.iter().copied().collect()))
            })
            .collect()
    }
    pub(crate) fn wal_bytes(&self) -> u64 {
        self.commit.as_ref().map_or(0, |c| c.wal_len())
    }
    pub(crate) fn reader_deferral_wal_bytes_max(&self) -> u64 {
        #[cfg(test)]
        {
            let b = READER_DEFERRAL_WAL_BYTES_MAX_OVERRIDE.with(Cell::get);
            if b != 0 {
                return b;
            }
        }
        let max = READER_DEFERRAL_WAL_BYTES_MAX;
        self.config
            .resident_memory_bytes_max
            .map_or(max, |l| max.min(l / 4))
    }
    pub(super) fn reader_wal_has_room(&self) -> bool {
        self.commit.is_some() && self.wal_bytes() < self.reader_deferral_wal_bytes_max()
    }
    pub(super) fn deferral_due(&self) -> bool {
        let u = *self.reader_deferrals.uncut.lock();
        u.is_some_and(|s| {
            s.checkpoints >= UNCUT_CHECKPOINTS_MAX || s.since.elapsed() >= UNCUT_AGE_MAX
        })
    }
    pub(super) fn may_defer_for_reader(&self, deferral: ReaderDeferral) -> bool {
        deferral == ReaderDeferral::Allowed && self.reader_wal_has_room()
    }
    pub(crate) fn checkpoint_may_defer_without_waiting(&self, deferral: ReaderDeferral) -> bool {
        self.may_defer_for_reader(deferral) && !self.deferral_due()
    }
    pub(crate) fn checkpoint_deferred_collections(&self) -> Vec<String> {
        let vers = self.checkpoint_versions.read();
        let mut out: Vec<_> = vers
            .iter()
            .filter(|(_, v)| v.publication_deferral.is_some())
            .map(|(n, _)| n.clone())
            .collect();
        out.sort();
        out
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
        let d = &self.reader_deferrals;
        d.collections.store(collections as u64, Ordering::Relaxed);
        d.wal_bytes.store(wal_bytes, Ordering::Relaxed);
        let mut uncut = d.uncut.lock();
        *uncut = (collections > 0).then(|| match *uncut {
            Some(s) => UncutStreak {
                checkpoints: s.checkpoints.saturating_add(1),
                since: s.since,
            },
            None => UncutStreak {
                checkpoints: 1,
                since: Instant::now(),
            },
        });
    }
    pub(crate) fn checkpoint_deferral_stats(&self) -> CheckpointDeferralStats {
        let d = &self.reader_deferrals;
        CheckpointDeferralStats {
            deferrals_total: d.deferrals_total.load(Ordering::Relaxed),
            forced_publications_total: d.forced_total.load(Ordering::Relaxed),
            deferred_collections: d.collections.load(Ordering::Relaxed),
            retained_wal_bytes: d.wal_bytes.load(Ordering::Relaxed),
        }
    }
    pub(super) fn keep_checkpoint_rows_of(&self, kept: &HashSet<&str>) {
        let mut ret = self.checkpoint_durable_rows.write();
        let drops: Vec<_> = ret
            .collection_rows
            .keys()
            .filter(|n| !kept.contains(n.as_str()))
            .cloned()
            .collect();
        for n in drops {
            ret.forget_collection(&n);
        }
        ret.references.retain_collections(kept);
    }
    pub(crate) fn lock_for_saved_answer(
        &self,
        rows: usize,
    ) -> Option<super::publication_fence::PublicationFenceGuard<'_>> {
        let mut w = Duration::from_micros((rows / 10).clamp(1_000, 100_000) as u64);
        if cfg!(debug_assertions) {
            w = w.max(Duration::from_millis(200));
        }
        self.vault_publication_lock.try_lock_for(w)
    }
    pub(crate) fn published_segments(&self, collection: &str) -> Option<Vec<(u64, u64)>> {
        self.checkpoint_versions
            .read()
            .get(collection)
            .map(|v| v.segments.clone())
    }
    pub(crate) fn projection_tree(
        &self,
        c: &str,
        mgr: &SegmentManager,
    ) -> Option<Arc<dyn CollectionRead + Send + Sync>> {
        let trees = self.btree_indices.read();
        let vers = self.checkpoint_versions.read();
        let v = vers.get(c)?;
        if !std::ptr::eq(v.manager.as_ptr(), mgr)
            || v.format_version != self.format_version()
            || v.has_unprojected_rows
            || v.publication_deferral.is_some()
            || !v.pending_vault.is_empty()
            || !v.deferred_rows.as_ref().is_some_and(|ids| ids.is_empty())
            || v.segments != mgr.checkpoint_revisions()
        {
            return None;
        }
        Some(Arc::new(PagedCollection::new(Arc::clone(trees.get(c)?))))
    }
    pub(crate) fn take_primary_changes(&self, collection: &str) -> Option<PrimaryChanges> {
        self.checkpoint_versions
            .write()
            .get_mut(collection)?
            .primary_changes
            .take()
    }
    fn maybe_exit_after_sparse_batch(&self) -> Result<(), StoreError> {
        #[cfg(debug_assertions)]
        if std::env::var_os("REDDB_TEST_EXIT_AFTER_SPARSE_BATCH").is_some() {
            self.pager
                .as_ref()
                .expect("paged checkpoint")
                .sync()
                .map_err(io_err)?;
            std::process::exit(193);
        }
        Ok(())
    }
    #[allow(clippy::too_many_arguments)]
    pub(super) fn sparse_checkpoint_tree(
        &self,
        c: &str,
        mgr: &Arc<SegmentManager>,
        tree: &Arc<BTree>,
        prev: &CheckpointVersion,
        cur: &mut CheckpointVersion,
        wait: Option<Duration>,
        prep: Option<&super::checkpoint_cold_append::PreparedSparseDelta>,
        prewrite: Option<(u64, &mut HashSet<u32>)>,
    ) -> Result<Option<Arc<BTree>>, StoreError> {
        if mgr.has_backing() {
            return self.sparse_cold_row_tree(c, mgr, tree, prev, cur, wait, prep, prewrite);
        }
        if self.key_indices.read().contains_key(c) {
            return declined("the collection has no base yet and its indexes are published");
        }
        if Arc::strong_count(tree) != 1 || tree.has_retirement_readers() {
            return declined_by_reader("a reader holds the data tree");
        }
        self.apply_sparse_checkpoint_tree(c, mgr, tree, prev, cur, &Default::default())
    }
    pub(super) fn apply_sparse_checkpoint_tree(
        &self,
        c: &str,
        mgr: &Arc<SegmentManager>,
        tree: &Arc<BTree>,
        prev: &CheckpointVersion,
        cur: &mut CheckpointVersion,
        removed: &HashSet<EntityId>,
    ) -> Result<Option<Arc<BTree>>, StoreError> {
        self.apply_sparse_checkpoint_tree_with(
            c, mgr, tree, prev, cur, removed, None, None, None, None,
        )
    }
    #[allow(clippy::too_many_arguments)]
    pub(super) fn apply_sparse_checkpoint_tree_with(
        &self,
        c: &str,
        mgr: &Arc<SegmentManager>,
        tree: &Arc<BTree>,
        prev: &CheckpointVersion,
        cur: &mut CheckpointVersion,
        removed: &HashSet<EntityId>,
        base_max: Option<u64>,
        pre_ids: Option<&BTreeSet<EntityId>>,
        mut pre_rows: Option<&mut HashMap<EntityId, PreverifiedSparseRow>>,
        mut rem_pages: Option<&mut HashSet<u32>>,
    ) -> Result<Option<Arc<BTree>>, StoreError> {
        use reddb_engine::storage::metadata_codec as mc;
        use SparseCheckpointValue as Sv;
        if prev.untracked_visibility_revision != cur.untracked_visibility_revision {
            return declined("untracked visibility changed");
        }
        let Some(prev_def) = prev.deferred_rows.as_ref() else {
            return declined("the previous checkpoint recorded no deferred rows");
        };
        let owned_ids;
        let ids: &BTreeSet<EntityId> = if let Some(pre) = pre_ids {
            pre
        } else {
            let Some(muts) = mgr.checkpoint_mutations_since(&prev.segments) else {
                return declined("the mutation journal no longer reaches the previous checkpoint");
            };
            let mut set: BTreeSet<_> = muts.into_iter().collect();
            set.extend(prev_def.iter().copied());
            set.extend(
                prev.pending_vault
                    .symmetric_difference(&cur.pending_vault)
                    .copied(),
            );
            owned_ids = set;
            &owned_ids
        };
        if ids.len() > CHECKPOINT_MUTATIONS_MAX {
            return declined("more changed rows than a delta takes");
        }
        let (fv, dense) = (self.format_version(), self.dense_checkpoint_rows(c));
        let ret = self.checkpoint_durable_rows.read();
        let has_cached = !ret.rows.is_empty();
        let mut wr = super::checkpoint_wal::CheckpointWalReader::new(self, false);
        let v_cap = self.checkpoint_rows_budget();
        let (mut v_bytes, mut p_bytes, mut pts, mut ins_only) = (0usize, 0usize, 0usize, true);
        let mut ups = Vec::with_capacity(ids.len());
        let mut chg = tree.sealed_primary_image().map(|before| PrimaryChanges {
            before,
            after: None,
            shifted_from: removed.iter().map(EntityId::raw).min(),
            replacements: Vec::new(),
        });
        let (mut deferred, mut pub_p) = (Vec::new(), tree.sorted_probe());
        for &id in ids {
            if removed.contains(&id) {
                continue;
            }
            if let Some(pre) = pre_rows.as_mut().and_then(|m| m.remove(&id)) {
                ins_only &= pre.is_insert;
                record_primary_change(&mut chg, id, pre.is_insert);
                let val = match pre.payload {
                    PreverifiedRowPayload::Raw(b) => Sv::Prekeyed(pre.key, b),
                    PreverifiedRowPayload::Preencoded(cell) => {
                        let active = self.ownership_active_epoch.load(Ordering::Acquire) != 0;
                        let ok_p = cell.overflow_proofs.is_empty()
                            || (active
                                && rem_pages.as_ref().is_some_and(|s| {
                                    cell.overflow_proofs.iter().all(|(p, _)| s.contains(p))
                                }));
                        if !ok_p || !pre.is_insert {
                            return declined(
                                "prewritten overflow pages are no longer active for this epoch",
                            );
                        }
                        Sv::Preencoded(pre.key, cell.cell, cell.overflow_proofs)
                    }
                };
                ups.push((id, val));
                continue;
            }
            let existing = if base_max.is_some_and(|m| id.raw() > m) {
                None
            } else {
                pub_p
                    .get(&id.raw().to_be_bytes(), usize::MAX)
                    .map_err(io_err)?
            };
            let meta = mgr.get_metadata(id);
            let cached = has_cached
                .then(|| ret.rows.get(&(c.to_owned(), id)))
                .flatten();
            let wal_ref = ret.references.get(c, id);
            let plain = wal_ref.map_or_else(
                || cached.is_some_and(|b| reddb_file::NativeEntityRecordFrame::has_plain_header(b)),
                |p| p.plain_record,
            );
            let mut defer = false;
            let row = mgr.get_with(id, |e| {
                if matches!(&e.data, EntityData::TimeSeries(_)) {
                    pts += 1;
                }
                if cur.pending_vault.contains(&id) || cur.excluded_xids.contains(&e.xmin) {
                    defer = true;
                    return None;
                }
                let m = meta.as_ref();
                let rec = |e: &UnifiedEntity| {
                    if plain {
                        mc::serialize_entity_record(e, m, fv)
                    } else {
                        Self::serialize_entity_record(e, m, fv)
                    }
                };
                let raw = rec(e);
                let norm = without_excluded_deletions(e, &cur.excluded_xids);
                let committed = norm.as_ref().map(rec);
                let comp = dense.as_ref().and_then(|s| s(e));
                let paged = |ent: &UnifiedEntity| {
                    serialize_paged_entity_record_with_compression(ent, m, fv, comp)
                };
                let projected = if let Some(n) = norm {
                    defer = true;
                    Some(paged(&n))
                } else if plain || comp.is_some() {
                    let enc = paged(e);
                    (enc != raw).then_some(enc)
                } else {
                    None
                };
                Some((raw, projected, plain && comp.is_none(), committed))
            });
            if defer {
                deferred.push(id);
            }
            let Some(Some((raw, projected, paged_proof, committed))) = row else {
                if existing.is_some() {
                    return declined("a removed row is still published");
                }
                continue;
            };
            if existing.as_ref() == Some(projected.as_ref().unwrap_or(&raw)) {
                continue;
            }
            let alts = || {
                projected
                    .as_ref()
                    .filter(|_| paged_proof)
                    .into_iter()
                    .chain(committed.as_ref())
            };
            let fallback = if cached == Some(&raw) || alts().any(|b| cached == Some(b)) {
                Sv::Cached
            } else if let (Some(_), Some(r)) = (&self.commit, wal_ref) {
                let mut ok = wr.checkpoint_row_matches(r, &raw)?;
                for b in alts() {
                    ok = ok || wr.checkpoint_row_matches(r, b)?;
                }
                if !ok {
                    return declined("a changed row differs from its WAL record");
                }
                Sv::Wal(r)
            } else {
                return declined("a changed row has no retained WAL record");
            };
            let src = if let Some(p) = projected {
                p_bytes = p_bytes.saturating_add(p.capacity());
                if p_bytes > 8 * 1024 * 1024 {
                    return declined("normalized rows exceed 8 MiB");
                }
                Sv::Projected(p)
            } else if v_bytes.saturating_add(raw.capacity()) <= v_cap {
                v_bytes = v_bytes.saturating_add(raw.capacity());
                Sv::Verified(raw)
            } else {
                fallback
            };
            ins_only &= existing.is_none();
            record_primary_change(&mut chg, id, existing.is_none());
            ups.push((id, src));
        }
        drop(pub_p);
        let append_pts = pts != 0;
        let bad_pts = pts != ids.len()
            || ups.len() != ids.len()
            || !ins_only
            || !deferred.is_empty()
            || !removed.is_empty()
            || base_max.is_none_or(|m| ids.first().is_none_or(|id| id.raw() <= m));
        if append_pts && bad_pts {
            return declined("points must append above the published IDs");
        }
        if mgr.checkpoint_revisions() != cur.segments {
            return declined("rows changed while the checkpoint read them");
        }
        #[cfg(test)]
        super::impl_pages::checkpoint_kill_point(&format!("compared:{c}"));
        cur.has_unprojected_rows = !deferred.is_empty();
        cur.deferred_rows = Some(Arc::new(deferred));
        #[cfg(debug_assertions)]
        let root_before = tree.root_page_id();
        let protected = self.ownership_active_epoch.load(Ordering::Acquire) != 0;
        let tree = Arc::clone(tree);
        let flush_batch =
            |b: &mut Vec<(Vec<u8>, Vec<u8>)>, bb: &mut usize| -> Result<(), StoreError> {
                if b.is_empty() {
                    return Ok(());
                }
                if append_pts {
                    self.fence_required_capabilities(mc::pack_checkpoint_records(b, fv, None)?)?;
                }
                count_batch_page_reads(|| {
                    let res = if protected && ins_only && b.len() > 1 {
                        tree.bulk_insert_sorted(b)
                    } else {
                        tree.upsert_batch_sorted(b)
                    };
                    res.map_err(io_err)?;
                    self.maybe_exit_after_sparse_batch()
                })?;
                b.clear();
                *bb = 0;
                Ok(())
            };
        let flush_pre = |items: &mut Vec<(Vec<u8>, Vec<u8>)>,
                         proofs: &mut Vec<(u32, [u8; 32])>,
                         rem: Option<&mut HashSet<u32>>|
         -> Result<(), StoreError> {
            if items.is_empty() {
                return Ok(());
            }
            count_batch_page_reads(|| {
                if !proofs.is_empty() {
                    tree.attach_prewritten_page_proofs(proofs).map_err(io_err)?;
                }
                let refs: Vec<_> = items
                    .iter()
                    .map(|(k, v)| (k.as_slice(), v.as_slice()))
                    .collect();
                tree.bulk_insert_preencoded_sorted(&refs).map_err(io_err)?;
                if !proofs.is_empty() {
                    if let Some(s) = rem {
                        for &(pid, _) in proofs.iter() {
                            s.remove(&pid);
                        }
                    }
                    self.volume_deltas
                        .note_off_lock_overflow_attached(proofs.len());
                }
                self.maybe_exit_after_sparse_batch()
            })?;
            items.clear();
            proofs.clear();
            Ok(())
        };
        let (rows_cap, bytes_cap) = if append_pts {
            (CHECKPOINT_BATCH_ROWS, CHECKPOINT_BATCH_BYTES)
        } else if v_cap >= 8 * 1024 * 1024 {
            (CHECKPOINT_MUTATIONS_MAX, 8 * 1024 * 1024)
        } else {
            (4_096, 4 * 1024 * 1024)
        };
        let mut batch = Vec::with_capacity(ups.len().min(rows_cap));
        let (mut b_bytes, mut pre_b, mut pre_p) = (0usize, Vec::new(), Vec::new());
        let id_key = |id: EntityId| id.raw().to_be_bytes().to_vec();
        for (id, src) in ups {
            if let Sv::Preencoded(k, cell, proofs) = src {
                flush_batch(&mut batch, &mut b_bytes)?;
                if pre_b.len() >= rows_cap {
                    flush_pre(&mut pre_b, &mut pre_p, rem_pages.as_deref_mut())?;
                }
                pre_b.push((k, cell));
                pre_p.extend(proofs);
                continue;
            }
            flush_pre(&mut pre_b, &mut pre_p, rem_pages.as_deref_mut())?;
            let (k, v) = match src {
                Sv::Cached => (
                    id_key(id),
                    ret.rows
                        .get(&(c.to_owned(), id))
                        .expect("validated")
                        .clone(),
                ),
                Sv::Wal(r) => (
                    id_key(id),
                    wr.checkpoint_row_bytes(r).map_err(StoreError::Io)?,
                ),
                Sv::Verified(v) | Sv::Projected(v) => (id_key(id), v),
                Sv::Prekeyed(k, v) => (k, v),
                Sv::Preencoded(..) => unreachable!(),
            };
            let n = k.len() + v.len();
            if !batch.is_empty()
                && (b_bytes.saturating_add(n) > bytes_cap || batch.len() >= rows_cap)
            {
                flush_batch(&mut batch, &mut b_bytes)?;
            }
            b_bytes += n;
            batch.push((k, v));
        }
        flush_pre(&mut pre_b, &mut pre_p, rem_pages)?;
        flush_batch(&mut batch, &mut b_bytes)?;
        drop((wr, ret));
        #[cfg(debug_assertions)]
        if tree.root_page_id() != root_before
            && std::env::var("REDDB_TEST_CHECKPOINT_EXIT_AFTER_SPARSE_ROOT_CHANGE")
                .is_ok_and(|t| t == c)
        {
            self.pager
                .as_ref()
                .expect("paged projection")
                .sync()
                .map_err(io_err)?;
            std::process::exit(176);
        }
        if let (Some(d), Some(p)) = (&mut chg, &prev.primary_changes) {
            d.prepend(p);
        }
        cur.primary_changes = chg;
        Ok(Some(tree))
    }
}

#[cfg(test)]
#[path = "checkpoint_reader_deferral_test.rs"]
mod reader_deferral_tests;

#[cfg(test)]
mod tests {
    use super::*;
    const SAMPLE_BLOBS: &[(u64, u64)] = &[(1, 1), (40, 40), (41, 41), (320, 320), (640, 640)];
    fn temp_path(name: &str) -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(name);
        (dir, path)
    }
    fn eid(id: u64) -> EntityId {
        EntityId::new(id)
    }
    fn epoch(s: &UnifiedStore) -> u64 {
        s.ownership_active_epoch.load(Ordering::Acquire)
    }
    fn ov_pages(s: &UnifiedStore) -> (u64, u64, u64) {
        let t = s.volume_delta_telemetry();
        (
            t.off_lock_overflow_pages_prewritten,
            t.off_lock_overflow_pages_attached,
            t.off_lock_overflow_pages_reclaimed,
        )
    }
    fn open_paged_opts(
        path: &Path,
        mib: u64,
        auto_cp_zero: bool,
        grouped: bool,
    ) -> crate::RedDBOptions {
        let mut o = crate::RedDBOptions::persistent(path.to_owned())
            .with_bounded_disk_residency(true)
            .with_memory_budget(mib * 1024 * 1024);
        if auto_cp_zero {
            o = o.with_auto_checkpoint(0);
        }
        if grouped {
            o = o.with_durability_mode(DurabilityMode::WalDurableGrouped);
        }
        o
    }
    fn open_paged_rt(path: &Path, mib: u64, grouped: bool) -> crate::RedDBRuntime {
        let o = open_paged_opts(path, mib, true, grouped);
        let mut rt = crate::RedDBRuntime::with_options(o).unwrap();
        rt.stop_background_tasks_for_test();
        rt
    }
    fn shutdown_scrub(rt: crate::RedDBRuntime, path: &Path, assert_final: bool) {
        let res = rt.graceful_shutdown(false).unwrap();
        if assert_final {
            assert!(res.final_checkpoint);
        }
        drop(rt);
        b114b2_assert_scrub_clean(path);
    }
    fn insert_id_n(rt: &crate::RedDBRuntime, t: &str, rows: usize, step: usize, same: bool) {
        for s in (0..rows).step_by(step) {
            let vs: Vec<_> = (s..(s + step).min(rows))
                .map(|id| format!("({id}, {})", if same { id } else { 0 }))
                .collect();
            rt.exec(&format!("INSERT INTO {t} (id, n) VALUES {}", vs.join(", ")));
        }
    }
    #[test]
    fn the_bound_on_pending_rows_is_never_below_the_rows() {
        let (_dir, path) = temp_path("pending.rdb");
        let o = open_paged_opts(&path, 64, false, false);
        let mut rt = crate::RedDBRuntime::with_options(o).unwrap();
        rt.stop_background_tasks_for_test();
        let run = |sql: &str| rt.execute_query(sql).map(|_| ()).unwrap();
        let st = rt.db().store();
        let last = RefCell::new(None);
        let pending = || {
            let mgr = st.get_collection("pending").unwrap();
            let rows = st.checkpoint_pending_rows("pending", &mgr).unwrap();
            let mut l = last.borrow_mut();
            let mut at = |ex| {
                st.checkpoint_pending_rows_at_most("pending", &mgr, &mut l, ex)
                    .unwrap()
            };
            assert!(rows <= at(false));
            assert_eq!(at(true), rows);
            assert_eq!(at(false), rows);
            rows
        };
        run("CREATE TABLE pending (id INTEGER PRIMARY KEY, n INTEGER)");
        insert_id_n(&rt, "pending", 400, 400, false);
        rt.checkpoint().unwrap();
        assert_eq!(pending(), 0);
        for _ in 0..2 {
            run("UPDATE pending SET n = n + 1 WHERE id < 100");
            assert!(pending() >= 200);
        }
        run("DELETE FROM pending WHERE id >= 300");
        run("INSERT INTO pending (id, n) VALUES (400, 0)");
        pending();
        let mut cur = st.mvcc_reclaim_cursor("pending".into()).unwrap();
        let (snap, cut, mut rec) = (rt.snapshot_manager(), rt.mvcc_vacuum_cutoff_xid(), 0);
        while !cur.finished() {
            rec += st.reclaim_mvcc_tick(&mut cur, &snap, cut, 64, 64).unwrap();
            pending();
        }
        assert_eq!(rec, 300);
        rt.checkpoint().unwrap();
        assert_eq!(pending(), 0);
    }
    #[test]
    fn a_delta_takes_fewer_rows_with_more_indexes_and_never_none() {
        const MIB: u64 = 1024 * 1024;
        let full = CHECKPOINT_MUTATIONS_MAX;
        let exp = DeltaRoom {
            early: OFF_LOCK_DELTA_TRIGGER_ROWS,
            due: DELTA_CHECKPOINT_ROWS,
            writers_wait: DELTA_HANDOFF_HEADROOM_LIMIT,
            rows: full,
        };
        assert_eq!(DeltaRoom::of(full), exp);
        for mem in [None, Some(256 * MIB), Some(1024 * MIB), Some(4096 * MIB)] {
            let lim = PostingLimits::for_memory(mem);
            assert!((131_072..=524_288).contains(&lim.entries));
            let mut before = usize::MAX;
            for trees in 0..64 {
                let rows = lim.rows(trees, PostingLimits::ENTRY_BYTES);
                assert!(rows <= before && delta_fits(rows.min(full), trees, lim));
                before = rows;
                let r = DeltaRoom::of(rows.min(full));
                assert!(0 < r.early && r.early <= r.due);
                assert!(r.due <= r.writers_wait && r.writers_wait < r.rows);
                assert!(r.rows - r.writers_wait >= r.rows.min(4_096) / 2);
            }
        }
    }
    fn update_a_table_with_indexes(
        indexes: usize,
        sparse: usize,
        mib: u64,
        text_bytes: usize,
        updates: usize,
    ) -> (usize, Vec<String>) {
        use crate::storage::unified::store::take_republished_collections;
        let (_dir, path) = temp_path("indexed.rdb");
        let rt = open_paged_rt(&path, mib, false);
        let text = |id: usize| format!("{id:0>width$}", width = text_bytes);
        let cols: Vec<_> = (0..indexes).map(|n| format!("c{n}")).collect();
        let marks: Vec<_> = (0..sparse).map(|n| format!("m{n}")).collect();
        let all = [cols.as_slice(), marks.as_slice()].concat();
        rt.exec(&format!(
            "CREATE TABLE indexed (id INTEGER PRIMARY KEY, n INTEGER, {} TEXT)",
            all.join(" TEXT, ")
        ));
        for m in &marks {
            rt.exec(&format!(
                "CREATE INDEX with_{m} ON indexed (c0, {m}) USING HASH"
            ));
        }
        let marked = |id: usize| id % 100 == 0;
        let rows = MAINTENANCE_PACED_FROM_ROWS as usize + 1_000;
        let col_list = all.join(", ");
        for s in (0..rows).step_by(500) {
            let vs: Vec<_> = (s..(s + 500).min(rows))
                .map(|id| {
                    let t = format!(", '{}'", text(id)).repeat(indexes);
                    let m = if marked(id) { ", 'x'" } else { ", NULL" }.repeat(sparse);
                    format!("({id}, 0{t}{m})")
                })
                .collect();
            rt.exec(&format!(
                "INSERT INTO indexed (id, n, {col_list}) VALUES {}",
                vs.join(", ")
            ));
        }
        for c in &cols {
            rt.exec(&format!("CREATE INDEX by_{c} ON indexed ({c}) USING BTREE"));
        }
        rt.checkpoint().unwrap();
        take_republished_collections();
        let st = rt.db().store();
        let mgr = st.get_collection("indexed").unwrap();
        if sparse > 0 {
            let trees = st.key_indices.read()["indexed"].secondary.len();
            assert!(trees >= 2 * indexes + sparse && trees * DELTA_CHECKPOINT_ROWS > 131_072);
        }
        let (mut cps, mut pending) = (0, st.checkpoint_mutations("indexed", &mgr));
        for s in (0..updates).step_by(100) {
            st.reset_delta_sample_clock_for_test();
            rt.exec(&format!(
                "UPDATE indexed SET n = n + 1 WHERE id >= {s} AND id < {}",
                s + 100
            ));
            let now = st.checkpoint_mutations("indexed", &mgr);
            cps += usize::from(now < pending);
            pending = now;
        }
        let copied: Vec<_> = take_republished_collections()
            .into_iter()
            .filter(|c| c.starts_with("indexed:"))
            .collect();
        let answers = |rt: &crate::RedDBRuntime| {
            let one = |sql: &str| {
                let a = rt.exec(sql);
                assert_eq!(a.result.records.len(), 1);
                a.result.records[0].get("n").unwrap().display_string()
            };
            assert_eq!(one("SELECT COUNT(*) AS n FROM indexed"), rows.to_string());
            assert_eq!(one("SELECT SUM(n) AS n FROM indexed"), updates.to_string());
            for c in &cols {
                for (id, n) in [(7, "1"), (updates - 1, "1"), (updates, "0")] {
                    let sql = format!("SELECT n FROM indexed WHERE {c} = '{}'", text(id));
                    assert_eq!(one(&sql), n);
                }
            }
            for m in &marks {
                for (id, n) in [(0, "1"), (updates - 100, "1"), (updates, "0")] {
                    assert!(marked(id));
                    let sql = format!(
                        "SELECT n FROM indexed WHERE c0 = '{}' AND {m} = 'x'",
                        text(id)
                    );
                    assert_eq!(one(&sql), n);
                }
            }
        };
        answers(&rt);
        assert!(rt.graceful_shutdown(false).unwrap().final_checkpoint);
        drop((mgr, st, rt));
        let rt = open_paged_rt(&path, mib, false);
        answers(&rt);
        shutdown_scrub(rt, &path, true);
        (cps, copied)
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
    fn updates_never_copy_it(sparse: usize, mib: u64) {
        let (cps, copied) = update_a_table_with_indexes(1, sparse, mib, 8, 8_000);
        assert!(copied.is_empty() && cps >= 1);
    }
    #[test]
    fn long_index_keys_copy_a_table_once_at_most() {
        let (cps, copied) = update_a_table_with_indexes(2, 0, 256, 500, 13_000);
        assert!(cps >= 2 && copied.len() <= 1);
    }
    #[test]
    fn transactions_do_not_count_the_rows_of_a_delta_again_and_again() {
        let (_dir, path) = temp_path("counted.rdb");
        let rt = open_paged_rt(&path, 256, false);
        let run = |sql: &str| rt.execute_query(sql).map(|_| ()).unwrap();
        run("CREATE TABLE counted (id INTEGER PRIMARY KEY, n INTEGER)");
        insert_id_n(
            &rt,
            "counted",
            MAINTENANCE_PACED_FROM_ROWS as usize + 1_000,
            500,
            false,
        );
        rt.checkpoint().unwrap();
        let st = rt.db().store();
        let mgr = st.get_collection("counted").unwrap();
        let before = PENDING_ROW_COUNTS.with(Cell::get);
        let (mut cps, mut samples, mut upd) = (0, 0, 0);
        let mut pending = st.checkpoint_mutations("counted", &mgr);
        while cps == 0 && upd < 12_000 {
            run("BEGIN");
            run(&format!(
                "UPDATE counted SET n = n + 1 WHERE id >= {upd} AND id < {}",
                upd + 50
            ));
            st.reset_delta_sample_clock_for_test();
            run("COMMIT");
            upd += 50;
            let now = st.checkpoint_mutations("counted", &mgr);
            cps += usize::from(now < pending);
            samples += usize::from(now >= DELTA_CHECKPOINT_ROWS as u64);
            pending = now;
        }
        let counted = PENDING_ROW_COUNTS.with(Cell::get) - before;
        assert_eq!(cps, 1);
        assert!(samples >= 20 && counted <= samples / 2);
    }
    #[test]
    fn b129_vector_metadata_paces_at_distinct_row_limit() {
        let dir = tempfile::tempdir().unwrap();
        let name = "pacing_vectors";
        const BASE: usize = 80_000 - DELTA_HANDOFF_HEADROOM_LIMIT;
        let targets = [
            OFF_LOCK_DELTA_TRIGGER_ROWS,
            DELTA_HANDOFF_HEADROOM_LIMIT - 1,
            DELTA_HANDOFF_HEADROOM_LIMIT,
        ];
        for meta in [false, true] {
            let path = dir.path().join(format!("vectors-{meta}.rdb"));
            let rt = open_paged_rt(&path, 2_048, false);
            let st = rt.db().store();
            st.create_collection(name).unwrap();
            for s in (0..BASE).step_by(512) {
                let rows = (s..(s + 512).min(BASE))
                    .map(|n| UnifiedEntity::vector(st.next_entity_id(), name, vec![n as f32, 1.0]))
                    .collect();
                st.bulk_insert(name, rows).unwrap();
            }
            rt.checkpoint().unwrap();
            let mgr = st.get_collection(name).unwrap();
            let (mut added, mut last) = (0, None);
            for pending in targets {
                while added < pending {
                    let _pub = st.vault_publication_lock.lock();
                    UnifiedStore::begin_deferred_store_wal_capture();
                    for _ in added..(added + 256).min(pending) {
                        let r = rt.db().vector(name).dense(vec![added as f32, 1.0]);
                        let r = if meta {
                            r.metadata("kind", "sample")
                        } else {
                            r
                        };
                        last = Some(r.save().unwrap());
                        added += 1;
                    }
                    let acts = UnifiedStore::take_deferred_store_wal_capture();
                    st.append_deferred_store_wal_actions(acts).unwrap();
                }
                let exp_mut = pending as u64 * if meta { 2 } else { 1 };
                assert_eq!(st.checkpoint_mutations(name, &mgr), exp_mut);
                st.reset_delta_sample_clock_for_test();
                let trig = st.collection_outgrowing_its_delta().unwrap();
                let crit = pending == DELTA_HANDOFF_HEADROOM_LIMIT;
                assert_eq!((trig.pending_rows, trig.headroom_critical), (pending, crit));
                let handoff = trig.try_into_volume_delta_handoff(st.clone()).ok().unwrap();
                let waits = || st.volume_delta_telemetry().handoff_headroom_waits;
                let before = waits();
                st.pace_in_flight_volume_deltas(|n| n == "unrelated", Duration::ZERO);
                assert_eq!(waits(), before);
                st.pace_in_flight_volume_deltas(|n| n == name, Duration::ZERO);
                assert_eq!(waits() - before, u64::from(crit));
                if meta && pending == OFF_LOCK_DELTA_TRIGGER_ROWS {
                    let mut vs = st.checkpoint_versions.write();
                    let saved = vs.get_mut(name).unwrap().deferred_rows.take();
                    drop(vs);
                    st.pace_in_flight_volume_deltas(|n| n == name, Duration::ZERO);
                    assert_eq!(waits() - before, 1);
                    st.checkpoint_versions
                        .write()
                        .get_mut(name)
                        .unwrap()
                        .deferred_rows = saved;
                }
                drop(handoff);
            }
            assert!(rt.graceful_shutdown(false).unwrap().final_checkpoint);
            drop((mgr, st, rt));
            let rt = open_paged_rt(&path, 2_048, false);
            let st = rt.db().store();
            assert_eq!(st.get_collection(name).unwrap().count(), 80_000);
            let has_kind = st
                .get_metadata(name, last.unwrap())
                .is_some_and(|m| m.get("kind").is_some());
            assert_eq!(has_kind, meta);
            drop(st);
            shutdown_scrub(rt, &path, true);
        }
    }
    #[test]
    fn physical_changes_only_shift_groups_from_first_insert_or_removal() {
        let c = PrimaryChanges {
            before: (1, [0; 32]),
            after: None,
            replacements: vec![0, 50, 90],
            shifted_from: Some(120),
        };
        assert!(!c.unchanged(None, 10));
        assert!(c.unchanged(Some(10), 49));
        assert!(!c.unchanged(Some(49), 50));
        assert!(c.unchanged(Some(50), 70));
        assert!(!c.unchanged(Some(70), 100));
        assert!(c.unchanged(Some(100), 119));
        assert!(!c.unchanged(Some(119), 120));
        assert!(!c.unchanged(Some(120), 160));
    }
    fn record(id: u64, payload_bytes: usize) -> Vec<u8> {
        let v = vec![Value::text("p".repeat(payload_bytes))];
        let mut e = UnifiedEntity::table_row(eid(id), "rows", id, v);
        (e.created_at, e.updated_at) = (0, 0);
        UnifiedStore::serialize_entity_record(&e, None, STORE_VERSION_V11)
    }
    fn oversized_rec(id: u64, payload: usize, limit: usize) -> Vec<u8> {
        let mut r = record(id, payload);
        r.reserve_exact(limit + 1);
        r
    }
    #[test]
    fn row_capacity_eviction_keeps_accepting_exact_wal_images() {
        let (mut ret, lim) = (DurableRows::default(), 8 * 1024 * 1024);
        for id in 1..=1025 {
            ret.remember("rows", record(id, 16), lim);
            assert!(ret.rows.len() <= 1024 && ret.memory_bytes() <= lim);
        }
        assert!(!ret.rows.contains_key(&("rows".into(), eid(1))));
        let last = record(1025, 16);
        assert_eq!(ret.get_cached_row("rows", eid(1025)), Some(&last));
    }
    #[test]
    fn byte_capacity_and_oversized_images_do_not_disable_later_retention() {
        let (mut ret, lim) = (DurableRows::default(), 16 * 1024);
        for id in 1..=200 {
            ret.remember("rows", record(id, 256), lim);
            assert!(ret.memory_bytes() <= lim);
        }
        assert!(ret.rows.len() < 200);
        let r200 = record(200, 256);
        assert_eq!(ret.get_cached_row("rows", eid(200)), Some(&r200));
        let big = oversized_rec(201, lim, lim);
        assert!(big.capacity() > lim);
        ret.remember("rows", big, lim);
        assert!(ret.memory_bytes() <= lim && !ret.rows.contains_key(&("rows".into(), eid(201))));
        ret.remember("rows", record(202, 16), lim);
        let r202 = record(202, 16);
        assert_eq!(ret.get_cached_row("rows", eid(202)), Some(&r202));
    }
    fn check_unrelated_pressure(lim: usize, payload: usize, n: u64, sz: usize, oversized: bool) {
        let (mut ret, exp) = (DurableRows::default(), record(1, payload));
        ret.remember("payload", exp.clone(), lim);
        for id in 1..=n {
            ret.remember("noise", record(id, sz), lim);
            assert_eq!(ret.get_cached_row("payload", eid(1)), Some(&exp));
            assert!(ret.memory_bytes() <= lim);
        }
        if oversized {
            ret.remember("noise", oversized_rec(n + 1, 16, lim), lim);
            assert_eq!(ret.get_cached_row("payload", eid(1)), Some(&exp));
            assert!(ret.memory_bytes() <= lim);
        }
    }
    #[test]
    fn unrelated_row_pressure_preserves_earlier_exact_images() {
        check_unrelated_pressure(8 * 1024 * 1024, 4096, 1100, 16, false);
    }
    #[test]
    fn unrelated_byte_pressure_and_oversized_images_preserve_earlier_proofs() {
        check_unrelated_pressure(16 * 1024, 16, 200, 256, true);
    }
    #[test]
    fn first_publication_tracker_busy_backoff_hysteresis_and_attempt_cap() {
        let (mut tr, t0, c) = (FirstPublicationTracker::default(), 1_000_000u64, "accounts");
        assert_eq!(tr.try_claim(c, t0), Some((0, 0)));
        assert_eq!(tr.try_claim(c, t0), None);
        assert_eq!(tr.telemetry.asked, 1);
        let backoffs = [50u64, 100, 200, 400, 500, 500];
        let mut now = t0;
        for (i, &exp) in backoffs.iter().enumerate() {
            assert_eq!(tr.note_busy(c, now), ((i + 1) as u32, exp));
            assert_eq!(tr.try_claim(c, now), None);
            assert_eq!(tr.try_claim(c, now + exp - 1), None);
            now += exp;
            assert_eq!(tr.try_claim(c, now), Some((0, (i + 1) as u32)));
        }
        assert_eq!(tr.telemetry.busy, backoffs.len() as u64);
        assert_eq!(tr.note_started(c, now), 1);
        assert_eq!(tr.note_finished(c, false).installed, 0);
        assert_eq!(tr.try_claim(c, now + 500), None);
        let w = VOLUME_CHECKPOINT_WARNING_MS;
        assert_eq!(tr.try_claim(c, now + w - 1), None);
        let t2 = now + w;
        assert_eq!(tr.try_claim(c, t2), Some((1, 0)));
        assert_eq!(tr.note_started(c, t2), 2);
        assert_eq!(tr.note_finished(c, true).installed, 1);
        assert_eq!(tr.try_claim(c, t2 + w * 2), None);
    }
    #[test]
    fn overlapping_staging_first_publication_guards_keep_isolated_watermarks() {
        let (_dir, path) = temp_path("overlapping_guards.rdb");
        let cfg = UnifiedStoreConfig {
            resident_memory_bytes_max: Some(64 * 1024 * 1024),
            ..Default::default()
        };
        let st = UnifiedStore::open_with_config(&path, cfg).unwrap();
        let ins = |a: u64, b: u64| {
            let row = |id| {
                UnifiedEntity::table_row(eid(id), "items", id, vec![Value::Integer(id as i64)])
            };
            st.bulk_insert("items", (a..b).map(row).collect()).unwrap();
        };
        ins(1, 501);
        let mgr = st.get_collection("items").unwrap();
        let r500 = mgr.checkpoint_revisions();
        let g1 = st.claim_staging_first_publication("items", &mgr, r500.clone());
        ins(501, 1_501);
        let r1500 = mgr.checkpoint_revisions();
        let g2 = st.claim_staging_first_publication("items", &mgr, r1500.clone());
        let (mut ids2, _) = g2.collect_mutations(&r1500, &mgr).unwrap();
        ids2.sort_unstable();
        assert!(ids2.is_empty());
        let (mut ids1, _) = g1.collect_mutations(&r500, &mgr).unwrap();
        ids1.sort_unstable();
        assert_eq!(ids1.len(), 1_000);
        assert_eq!((ids1[0], ids1[999]), (eid(501), eid(1_500)));
        drop(g2);
        assert_eq!(g1.collect_mutations(&r500, &mgr).unwrap().0.len(), 1_000);
        assert!(g1.collect_mutations(&r1500, &mgr).is_none());
        drop(g1);
        assert!(!st.volume_deltas.has_in_flight_staging());
    }
    fn b114b2_incompressible_body(seed: u64) -> String {
        let mut out = [0u8; 9_216];
        let mut h = blake3::Hasher::new();
        h.update(b"b114b2-body-");
        h.update(&seed.to_le_bytes());
        h.finalize_xof().fill(&mut out);
        const B64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let mut s = String::with_capacity((out.len() / 3) * 4);
        for tri in out.chunks_exact(3) {
            let n = (u32::from(tri[0]) << 16) | (u32::from(tri[1]) << 8) | u32::from(tri[2]);
            for shift in [18, 12, 6, 0] {
                s.push(B64[((n >> shift) & 0x3f) as usize] as char);
            }
        }
        s
    }
    fn b114b2_insert_blobs(rt: &crate::RedDBRuntime, range: std::ops::Range<u64>) {
        let ids: Vec<u64> = range.collect();
        for ch in ids.chunks(32) {
            let vs: Vec<_> = ch
                .iter()
                .map(|&id| format!("({id}, '{}')", b114b2_incompressible_body(id)))
                .collect();
            rt.exec(&format!(
                "INSERT INTO blobs (id, body) VALUES {}",
                vs.join(", ")
            ));
        }
    }
    fn b114b2_seed_blobs(rt: &crate::RedDBRuntime) {
        rt.exec("CREATE TABLE blobs (id INTEGER PRIMARY KEY, body TEXT)");
        b114b2_insert_blobs(rt, 1..41);
        rt.checkpoint().unwrap();
        b114b2_insert_blobs(rt, 41..641);
    }
    fn seeded_blobs_rt(path: &Path) -> crate::RedDBRuntime {
        let rt = open_paged_rt(path, 256, true);
        b114b2_seed_blobs(&rt);
        rt
    }
    fn prepare_16m(s: &UnifiedStore) -> super::super::PreparedPrimary {
        s.prepare_paced_primary(16 * 1024 * 1024).unwrap().unwrap()
    }
    fn b114b2_assert_scrub_clean(path: &Path) {
        let r = crate::storage::compact::scrub_paged(path).unwrap();
        assert!(r.trees.findings.is_empty() && r.unclassified_pages == 0);
    }
    fn b114b2_verify_reopened(path: &Path, count: i64, checks: &[(u64, u64)], cp: bool) {
        let rt = open_paged_rt(path, 256, true);
        let cnt = rt.rows("SELECT COUNT(*) AS c FROM blobs")[0]
            .get("c")
            .cloned();
        assert_eq!(cnt, Some(Value::Integer(count)));
        for &(id, seed) in checks {
            let got = rt.rows(&format!("SELECT body FROM blobs WHERE id = {id}"))[0]
                .get("body")
                .cloned();
            assert_eq!(got, Some(Value::text(b114b2_incompressible_body(seed))));
        }
        if cp {
            rt.checkpoint().unwrap();
        }
        shutdown_scrub(rt, path, false);
    }
    fn persist_prepared(s: &UnifiedStore, p: &super::super::PreparedPrimary) {
        s.persist_checkpoint(false, Some(p), ReaderDeferral::Never, None, &HashMap::new())
            .unwrap();
    }
    #[test]
    fn b114b2_offlock_overflow_prewrite_attaches_and_reopens_clean() {
        let (_dir, path) = temp_path("b114b2_attach.rdb");
        {
            let rt = seeded_blobs_rt(&path);
            rt.checkpoint().unwrap();
            let s = rt.db().store();
            let (pre, att, rec) = ov_pages(&s);
            assert!(pre >= 600);
            assert_eq!((att, rec, epoch(&s)), (pre, 0, 0));
            rt.graceful_shutdown(false).unwrap();
        }
        b114b2_verify_reopened(&path, 640, SAMPLE_BLOBS, false);
    }
    #[test]
    fn b114b2_superseded_and_registry_reclaimed_prewritten_pages_stay_clean() {
        let (_dir, path) = temp_path("b114b2_reclaim.rdb");
        {
            let rt = seeded_blobs_rt(&path);
            let s = rt.db().store();
            let prep_a = prepare_16m(&s);
            let pre_a = ov_pages(&s).0;
            assert!(pre_a >= 600 && epoch(&s) != 0);
            for id in 50u64..60 {
                let body = b114b2_incompressible_body(10_000 + id);
                rt.exec(&format!("UPDATE blobs SET body = '{body}' WHERE id = {id}"));
            }
            b114b2_insert_blobs(&rt, 641..646);
            persist_prepared(&s, &prep_a);
            let (_, att_a, rec_a) = ov_pages(&s);
            assert!(att_a >= 590 && rec_a >= 10);
            assert_eq!(epoch(&s), 0);
            b114b2_insert_blobs(&rt, 646..1246);
            let prep_b = prepare_16m(&s);
            assert!(ov_pages(&s).0 >= pre_a + 600);
            s.flush_paged_registry().unwrap();
            assert_eq!(epoch(&s), 0);
            assert!(ov_pages(&s).2 >= rec_a + 600);
            persist_prepared(&s, &prep_b);
            rt.checkpoint().unwrap();
            rt.graceful_shutdown(false).unwrap();
        }
        let mut checks: Vec<_> = (50u64..60).map(|id| (id, 10_000 + id)).collect();
        checks.extend([(41, 41), (645, 645), (646, 646), (1245, 1245)]);
        b114b2_verify_reopened(&path, 1245, &checks, false);
    }
    #[test]
    fn a_catalog_change_gets_past_a_checkpoint_that_prepares_large_rows() {
        use std::sync::mpsc;
        let (_dir, path) = temp_path("prepare.rdb");
        let rt = seeded_blobs_rt(&path);
        let s = rt.db().store();
        let ((wr_tx, wr_rx), (done_tx, done_rx)) = (mpsc::channel(), mpsc::channel());
        let (ps, pd) = (Arc::clone(&s), done_tx.clone());
        let prep = std::thread::spawn(move || {
            let w = Arc::clone(&ps);
            let hook = Box::new(move || {
                wr_tx.send(()).unwrap();
                let ep = epoch(&w);
                while !w.volume_deltas.is_prewrite_cancel_requested(ep) {
                    std::thread::yield_now();
                }
            });
            super::super::checkpoint_cold_append::BEFORE_OVERFLOW_PAGES.set(Some(hook));
            ps.prepare_paced_primary(16 * 1024 * 1024).unwrap();
            pd.send(()).unwrap();
        });
        wr_rx.recv_timeout(Duration::from_secs(60)).unwrap();
        let chg = std::thread::spawn(move || {
            s.flush_paged_registry().unwrap();
            done_tx.send(()).unwrap();
        });
        for _ in 0..2 {
            done_rx.recv_timeout(Duration::from_secs(30)).unwrap();
        }
        (prep.join().unwrap(), chg.join().unwrap());
        assert_eq!(epoch(&rt.db().store()), 0);
        rt.checkpoint().unwrap();
        shutdown_scrub(rt, &path, false);
    }
    fn with_prepared_large_rows(
        path: &Path,
    ) -> (crate::RedDBRuntime, Option<super::super::PreparedPrimary>) {
        let rt = open_paged_rt(path, 256, true);
        rt.exec("CREATE TABLE fresh (id INTEGER PRIMARY KEY, n INTEGER)");
        b114b2_seed_blobs(&rt);
        let s = rt.db().store();
        let prep = s.prepare_paced_primary(16 * 1024 * 1024).unwrap();
        assert_ne!(epoch(&s), 0);
        (rt, prep)
    }
    fn assert_saves_and_keeps(rt: crate::RedDBRuntime, path: &Path, fresh: usize) {
        rt.checkpoint().unwrap();
        for (t, rows) in [("blobs", 640), ("fresh", fresh)] {
            let n = rt.exec(&format!("SELECT id FROM {t}")).result.records.len();
            assert_eq!(n, rows);
        }
        assert_eq!(epoch(&rt.db().store()), 0);
        shutdown_scrub(rt, path, false);
    }
    #[test]
    fn a_table_is_copied_while_another_checkpoint_has_large_rows_prepared() {
        let (_dir, path) = temp_path("copy.rdb");
        let (rt, prep) = with_prepared_large_rows(&path);
        insert_id_n(&rt, "fresh", 2_000, 2_000, true);
        let s = rt.db().store();
        let staged = || s.paced_primary_telemetry.lock().staged_collections;
        let copied = staged();
        rt.checkpoint().unwrap();
        assert_eq!(staged(), copied + 1);
        drop((prep, s));
        assert_saves_and_keeps(rt, &path, 2_000);
    }
    #[test]
    fn a_count_is_built_while_a_checkpoint_has_large_rows_prepared() {
        let (_dir, path) = temp_path("count.rdb");
        let (rt, prep) = with_prepared_large_rows(&path);
        let s = rt.db().store();
        s.unregister_secondary_index("blobs", "\0reddb/visibility-count-v1");
        s.register_count_index_deferred("blobs").unwrap();
        let mut build = s.start_count_build("blobs").unwrap().unwrap();
        while !build.step(&s).unwrap() {}
        drop((build, prep, s));
        assert_saves_and_keeps(rt, &path, 0);
    }
    #[test]
    fn b114b2_crash_recovery_reclaims_unfinished_prewritten_overflow_epoch() {
        let (_dir, path) = temp_path("b114b2_crash.rdb");
        {
            let rt = seeded_blobs_rt(&path);
            let s = rt.db().store();
            let _prep = prepare_16m(&s);
            assert!(ov_pages(&s).0 >= 600 && epoch(&s) != 0);
        }
        b114b2_verify_reopened(&path, 640, SAMPLE_BLOBS, true);
    }
}
